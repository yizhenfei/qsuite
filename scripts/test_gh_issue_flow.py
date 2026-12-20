#!/usr/bin/env python3
"""Offline unit tests for scripts/gh-issue-flow.sh using a fake `gh` shim."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parent / "gh-issue-flow.sh"

FAKE_GH_SCRIPT = r"""#!/usr/bin/env python3
from __future__ import annotations

import json
import os
from pathlib import Path
import sys


def load_state(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def save_state(path: Path, state: dict) -> None:
    path.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")


def strip_repo_flags(argv: list[str]) -> list[str]:
    out: list[str] = []
    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok in ("-R", "--repo"):
            i += 2
            continue
        if tok.startswith("--repo="):
            i += 1
            continue
        out.append(tok)
        i += 1
    return out


def main() -> int:
    state_path = Path(os.environ["FAKE_GH_STATE"])
    state = load_state(state_path)
    args = strip_repo_flags(sys.argv[1:])

    if args[:2] == ["repo", "view"]:
        print(json.dumps({
            "nameWithOwner": state["repo"],
            "owner": {"login": state["owner"]},
            "assignableUsers": [{"login": u} for u in state["trusted"]],
        }))
        return 0

    if args[:2] == ["label", "create"]:
        name = args[2]
        color = ""
        desc = ""
        i = 3
        while i < len(args):
            if args[i] == "--color":
                color = args[i + 1]
                i += 2
            elif args[i] == "--description":
                desc = args[i + 1]
                i += 2
            else:
                i += 1
        state.setdefault("labels", {})[name] = {"color": color, "description": desc}
        save_state(state_path, state)
        return 0

    if args[:2] == ["issue", "list"]:
        items = [issue for issue in state["issues"].values() if issue["state"] == "OPEN"]
        items.sort(key=lambda item: item["number"])
        print(json.dumps(items, ensure_ascii=False))
        return 0

    if args[:2] == ["issue", "view"]:
        num = str(args[2])
        if num not in state["issues"]:
            print(f"issue #{num} not found", file=sys.stderr)
            return 1
        print(json.dumps(state["issues"][num], ensure_ascii=False))
        return 0

    if args[:2] == ["issue", "edit"]:
        num = str(args[2])
        issue = state["issues"][num]
        names = [item["name"] for item in issue["labels"]]
        i = 3
        while i < len(args):
            if args[i] == "--remove-label":
                target = args[i + 1]
                names = [n for n in names if n != target]
                i += 2
            elif args[i] == "--add-label":
                target = args[i + 1]
                if target not in names:
                    names.append(target)
                i += 2
            else:
                i += 1
        issue["labels"] = [{"name": n} for n in names]
        save_state(state_path, state)
        return 0

    if args[:2] == ["issue", "comment"]:
        num = str(args[2])
        body = ""
        if "--body-file" in args:
            idx = args.index("--body-file")
            source = args[idx + 1]
            body = sys.stdin.read() if source == "-" else Path(source).read_text(encoding="utf-8")
        state["issues"][num]["comments"].append({"body": body})
        save_state(state_path, state)
        return 0

    if args[:2] == ["issue", "close"]:
        num = str(args[2])
        state["issues"][num]["state"] = "CLOSED"
        save_state(state_path, state)
        return 0

    if args[:2] == ["issue", "reopen"]:
        num = str(args[2])
        state["issues"][num]["state"] = "OPEN"
        save_state(state_path, state)
        return 0

    print(f"unexpected fake gh args: {args!r}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
"""


def make_issue(
    number: int,
    title: str,
    labels: list[str],
    *,
    author: str = "alice",
    state: str = "OPEN",
    comments: list[str] | None = None,
) -> dict:
    return {
        "number": number,
        "title": title,
        "state": state,
        "labels": [{"name": label} for label in labels],
        "author": {"login": author},
        "comments": [{"body": body} for body in (comments or [])],
        "updatedAt": f"2026-12-20T00:{number:02d}:00Z",
        "url": f"https://github.com/yizhenfei/qsuite/issues/{number}",
    }


class GhIssueFlowTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="test-gh-flow-"))
        self.fake_bin = self.tmpdir / "bin"
        self.fake_bin.mkdir()
        gh_path = self.fake_bin / "gh"
        gh_path.write_text(FAKE_GH_SCRIPT, encoding="utf-8")
        gh_path.chmod(gh_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

        self.state_path = self.tmpdir / "state.json"
        design_dir = self.tmpdir / "docs" / "design"
        design_dir.mkdir(parents=True)
        (design_dir / "sample.md").write_text("# Sample Design\n\nContent.\n", encoding="utf-8")
        (design_dir / "empty.md").write_text("   \n", encoding="utf-8")
        (self.tmpdir / "docs" / "other.md").write_text("# Not under design\n", encoding="utf-8")

        self.reset_state({})

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def reset_state(self, issues: dict[str, dict]) -> None:
        state = {
            "repo": "yizhenfei/qsuite",
            "owner": "alice",
            "trusted": ["alice"],
            "labels": {},
            "issues": issues,
        }
        self.state_path.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")

    def read_state(self) -> dict:
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def run_flow(self, *args: str, input_text: str | None = None) -> subprocess.CompletedProcess:
        env = os.environ.copy()
        env["PATH"] = f"{self.fake_bin}:{env.get('PATH', '')}"
        env["FAKE_GH_STATE"] = str(self.state_path)
        return subprocess.run(
            ["bash", str(SCRIPT), *args],
            cwd=self.tmpdir,
            env=env,
            input=input_text,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

    def issue_labels(self, num: int) -> list[str]:
        return [item["name"] for item in self.read_state()["issues"][str(num)]["labels"]]

    def test_sync_labels_registers_all_managed_labels(self) -> None:
        res = self.run_flow("sync-labels")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("Synced 10 labels", res.stdout)
        labels = set(self.read_state()["labels"].keys())
        self.assertEqual(
            labels,
            {
                "bug",
                "enhancement",
                "regression",
                "status:needs-design",
                "status:design-review",
                "status:ready-for-rd",
                "status:in-progress",
                "status:ready-for-qa",
                "status:reopened",
                "status:needs-human",
            },
        )

    def test_queue_priority_stage_filters_and_review_role(self) -> None:
        self.reset_state({
            "1": make_issue(1, "Design request", ["enhancement", "status:needs-design"]),
            "2": make_issue(2, "Ready bug", ["bug", "status:ready-for-rd"]),
            "3": make_issue(3, "Reopened bug", ["bug", "status:reopened"]),
            "4": make_issue(4, "Waiting review", ["enhancement", "status:design-review"], comments=[
                "<!-- issue-flow: design-proposal doc=docs/design/sample.md -->\nSummary"
            ]),
            "5": make_issue(5, "Needs human", ["bug", "status:needs-human"]),
            "6": make_issue(6, "Ready QA", ["bug", "status:ready-for-qa"]),
        })

        res_rd = self.run_flow("queue", "--role", "rd", "--json")
        self.assertEqual(res_rd.returncode, 0, res_rd.stderr)
        self.assertEqual([item["number"] for item in json.loads(res_rd.stdout)], [3, 2, 1])

        res_design = self.run_flow("queue", "--role", "rd", "--stage", "design", "--json")
        self.assertEqual(res_design.returncode, 0, res_design.stderr)
        self.assertEqual([item["number"] for item in json.loads(res_design.stdout)], [1])

        res_impl = self.run_flow("queue", "--role", "rd", "--stage", "impl", "--json")
        self.assertEqual(res_impl.returncode, 0, res_impl.stderr)
        self.assertEqual([item["number"] for item in json.loads(res_impl.stdout)], [3, 2])

        res_bad_stage = self.run_flow("queue", "--role", "qa", "--stage", "design")
        self.assertNotEqual(res_bad_stage.returncode, 0)
        self.assertIn("--stage is only valid with --role rd", res_bad_stage.stderr)

        res_review = self.run_flow("queue", "--role", "review", "--json")
        self.assertEqual(res_review.returncode, 0, res_review.stderr)
        review_rows = json.loads(res_review.stdout)
        self.assertEqual([item["number"] for item in review_rows], [4, 5])
        self.assertEqual(review_rows[0]["design_doc"], "docs/design/sample.md")
        self.assertEqual(review_rows[0]["kind"], "enhancement")
        self.assertFalse(review_rows[0]["design_approved"])

    def test_enhancement_full_lifecycle_and_guardrails(self) -> None:
        self.reset_state({
            "10": make_issue(10, "Add new operator", ["enhancement", "status:needs-design"]),
            "11": make_issue(11, "Fix crash", ["bug", "status:ready-for-rd"]),
        })

        # 1. Claim enhancement in design phase
        res = self.run_flow("claim", "10")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("design phase", res.stdout)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:in-progress"])

        # 2. Guardrail: ready-for-qa blocked before design-approved
        blocked = self.run_flow("ready-for-qa", "10", "--commit", "abc1234", "--skip-commit-check", "--body", "done")
        self.assertNotEqual(blocked.returncode, 0)
        self.assertIn("design-approved", blocked.stderr)

        # Bug issue does NOT require design approval
        bug_rqa = self.run_flow("ready-for-qa", "11", "--commit", "abc1234", "--skip-commit-check", "--body", "fixed")
        self.assertEqual(bug_rqa.returncode, 0, bug_rqa.stderr)

        # 3. Invalid doc paths rejected by submit-design
        for bad_doc in ("../escape.md", "docs/other.md", "docs/design/missing.md", "docs/design/empty.md"):
            bad = self.run_flow("submit-design", "10", "--doc", bad_doc, "--body", "proposal")
            self.assertNotEqual(bad.returncode, 0, f"expected failure for {bad_doc}")

        # 4. Valid submit-design -> status:design-review
        sub = self.run_flow("submit-design", "10", "--doc", "./docs/design/sample.md", "--body", "Design summary")
        self.assertEqual(sub.returncode, 0, sub.stderr)
        self.assertIn("doc=docs/design/sample.md", sub.stdout)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:design-review"])
        last_comment = self.read_state()["issues"]["10"]["comments"][-1]["body"]
        self.assertIn("<!-- issue-flow: design-proposal doc=docs/design/sample.md -->", last_comment)

        # 5. Claim blocked on status:design-review unless --force
        claim_blocked = self.run_flow("claim", "10")
        self.assertNotEqual(claim_blocked.returncode, 0)
        self.assertIn("status:design-review", claim_blocked.stderr)

        # 6. approve-design --claim -> status:in-progress + design-approved marker
        appr = self.run_flow("approve-design", "10", "--claim")
        self.assertEqual(appr.returncode, 0, appr.stderr)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:in-progress"])
        appr_comment = self.read_state()["issues"]["10"]["comments"][-1]["body"]
        self.assertIn("<!-- issue-flow: design-approved doc=docs/design/sample.md -->", appr_comment)

        # 7. A newer design-proposal revokes prior approval until re-approved
        sub2 = self.run_flow("submit-design", "10", "--doc", "docs/design/sample.md", "--body", "Revised summary")
        self.assertEqual(sub2.returncode, 0, sub2.stderr)
        blocked_again = self.run_flow("ready-for-qa", "10", "--commit", "def5678", "--skip-commit-check", "--body", "done")
        self.assertNotEqual(blocked_again.returncode, 0)

        # 8. Re-approve without --claim -> status:ready-for-rd, then ready-for-qa -> verify-pass closes
        appr2 = self.run_flow("approve-design", "10", "--body", "LGTM")
        self.assertEqual(appr2.returncode, 0, appr2.stderr)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:ready-for-rd"])

        rqa = self.run_flow("ready-for-qa", "10", "--commit", "def5678", "--skip-commit-check", "--body", "implemented")
        self.assertEqual(rqa.returncode, 0, rqa.stderr)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:ready-for-qa"])

        vpass = self.run_flow("verify-pass", "10", "--commit", "def5678", "--skip-commit-check", "--body", "verified")
        self.assertEqual(vpass.returncode, 0, vpass.stderr)
        self.assertEqual(self.read_state()["issues"]["10"]["state"], "CLOSED")
        self.assertEqual(self.issue_labels(10), ["enhancement"])

    def test_skip_design_check_and_approve_requires_proposal(self) -> None:
        self.reset_state({
            "20": make_issue(20, "Small enhancement", ["enhancement", "status:needs-design"]),
        })
        appr_fail = self.run_flow("approve-design", "20")
        self.assertNotEqual(appr_fail.returncode, 0)
        self.assertIn("design-proposal", appr_fail.stderr)

        waived = self.run_flow(
            "ready-for-qa",
            "20",
            "--commit",
            "aaa1111",
            "--skip-commit-check",
            "--skip-design-check",
            "--body",
            "explicitly waived",
        )
        self.assertEqual(waived.returncode, 0, waived.stderr)
        self.assertEqual(self.issue_labels(20), ["enhancement", "status:ready-for-qa"])

    def test_smart_release_targets(self) -> None:
        self.reset_state({
            "30": make_issue(30, "Unapproved enh", ["enhancement", "status:in-progress"]),
            "31": make_issue(31, "Approved enh", ["enhancement", "status:in-progress"], comments=[
                "<!-- issue-flow: design-proposal doc=docs/design/sample.md -->\nP",
                "<!-- issue-flow: design-approved doc=docs/design/sample.md -->\nA",
            ]),
            "32": make_issue(32, "Rejected enh", ["enhancement", "status:in-progress"], comments=[
                "<!-- issue-flow: design-approved doc=docs/design/sample.md -->\nA",
                "<!-- issue-flow: verify-fail commit=abc1234 round=1 -->\nFail",
            ]),
            "33": make_issue(33, "Explicit override", ["enhancement", "status:in-progress"]),
        })

        self.assertEqual(self.run_flow("release", "30").returncode, 0)
        self.assertEqual(self.issue_labels(30), ["enhancement", "status:needs-design"])

        self.assertEqual(self.run_flow("release", "31").returncode, 0)
        self.assertEqual(self.issue_labels(31), ["enhancement", "status:ready-for-rd"])

        self.assertEqual(self.run_flow("release", "32").returncode, 0)
        self.assertEqual(self.issue_labels(32), ["enhancement", "status:reopened"])

        self.assertEqual(self.run_flow("release", "33", "--to", "status:design-review").returncode, 0)
        self.assertEqual(self.issue_labels(33), ["enhancement", "status:design-review"])


if __name__ == "__main__":
    unittest.main()
