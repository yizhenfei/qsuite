"""Offline unit tests for scripts/gh-issue-flow.sh using a fake `gh` shim."""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "gh-issue-flow.sh"

FAKE_GH_SCRIPT = r"""#!/usr/bin/env python3
from __future__ import annotations

from email.utils import formatdate
import fcntl
import json
import os
from pathlib import Path
import sys
from urllib.parse import unquote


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


def label_data(state, name):
    data = state.get("labels", {}).get(name)
    if data is None:
        return {"name": name}
    return {"name": name, **data, "id": data.get("node_id", name)}


def hydrate_issue(state, issue):
    return {**issue, "labels": [label_data(state, item["name"]) for item in issue["labels"]]}


def api_reply(args, status, body):
    if "--include" in args or "-i" in args:
        reason = {200: "OK", 201: "Created", 404: "Not Found", 422: "Unprocessable Entity"}.get(status, "Error")
        sys.stdout.write(f"HTTP/2.0 {status} {reason}\r\nContent-Type: application/json\r\nDate: {formatdate(usegmt=True)}\r\n\r\n")
    print(json.dumps(body))
    if status >= 400:
        print(f"gh: {body.get('message', 'API error')} (HTTP {status})", file=sys.stderr)
        return 1
    return 0


def api_call(state_path, state, args):
    method = "GET"
    fields = {}
    endpoint = None
    i = 1
    while i < len(args):
        arg = args[i]
        if arg in ("-X", "--method"):
            method = args[i + 1]
            i += 2
        elif arg in ("-f", "--raw-field", "-F", "--field"):
            key, value = args[i + 1].split("=", 1)
            fields[key] = value
            if method == "GET":
                method = "POST"
            i += 2
        elif arg in ("-H", "--header"):
            i += 2
        elif arg.startswith("-"):
            i += 1
        else:
            endpoint = arg
            i += 1
    labels = state.setdefault("labels", {})
    if endpoint == "graphql":
        query = fields.get("query", "")
        node_id = fields.get("id")
        found = next(((name, label) for name, label in labels.items() if label.get("node_id") == node_id), None)
        if found is None:
            api_reply(args, 200, {"errors": [{"type": "NOT_FOUND", "message": "Could not resolve Label node"}]})
            print("GraphQL: Could not resolve Label node", file=sys.stderr)
            return 1
        name, label = found
        if "deleteLabel" in query:
            del labels[name]
            for issue in state["issues"].values():
                issue["labels"] = [item for item in issue["labels"] if item["name"] != name]
            save_state(state_path, state)
            return api_reply(args, 200, {"data": {"deleteLabel": {"clientMutationId": None}}})
        if "updateLabel" in query:
            label["description"] = fields["description"]
            save_state(state_path, state)
            return api_reply(args, 200, {"data": {"updateLabel": {"label": {"id": node_id, "name": name, "description": label["description"]}}}})
        raise ValueError(f"Unexpected GraphQL query {query!r}")
    prefix = f"repos/{state['repo']}/labels"
    if endpoint == prefix and method == "POST":
        name = fields["name"]
        if any(key.lower() == name.lower() for key in labels):
            return api_reply(args, 422, {"message": "Validation Failed", "errors": [{"resource": "Label", "field": "name", "code": "already_exists"}]})
        index = state.get("next_label_id", 1)
        state["next_label_id"] = index + 1
        labels[name] = {"name": name, "node_id": f"LA_{index}", "color": fields.get("color", ""), "description": fields.get("description", "")}
        save_state(state_path, state)
        return api_reply(args, 201, labels[name])
    if endpoint and endpoint.startswith(prefix + "/") and method == "GET":
        name = unquote(endpoint[len(prefix) + 1:])
        data = next((label for key, label in labels.items() if key.lower() == name.lower()), None)
        return api_reply(args, 200, data) if data is not None else api_reply(args, 404, {"message": "Not Found"})
    raise ValueError(f"Unexpected API args {args!r}")


def handle(state_path, state, args) -> int:
    failure = state.get("fail_next")
    if failure:
        failure = {"prefix": failure} if isinstance(failure, list) else failure
        prefix = failure["prefix"]
        if args[:len(prefix)] == prefix:
            del state["fail_next"]
            save_state(state_path, state)
            print(failure.get("stderr", "injected failure"), file=sys.stderr)
            return failure.get("code", 1)
    if args[:1] == ["api"]:
        return api_call(state_path, state, args)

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
        for i, arg in enumerate(args):
            if arg in ("--label", "-l"):
                items = [issue for issue in items if args[i + 1] in [label["name"] for label in issue["labels"]]]
        items.sort(key=lambda item: item["number"])
        if "--limit" in args:
            items = items[:int(args[args.index("--limit") + 1])]
        print(json.dumps([hydrate_issue(state, issue) for issue in items], ensure_ascii=False))
        return 0

    if args[:2] == ["issue", "view"]:
        num = str(args[2])
        if num not in state["issues"]:
            print(f"issue #{num} not found", file=sys.stderr)
            return 1
        print(json.dumps(hydrate_issue(state, state["issues"][num]), ensure_ascii=False))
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
        comment_id = state.get("next_comment_id", 100000)
        state["next_comment_id"] = comment_id + 1
        state["issues"][num]["comments"].append({"body": body, "id": f"IC_{comment_id}", "author": {"login": "alice"}})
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


def main() -> int:
    state_path = Path(os.environ["FAKE_GH_STATE"])
    with state_path.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return handle(state_path, load_state(state_path), strip_repo_flags(sys.argv[1:]))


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
        "comments": [{"body": body, "id": f"IC_{number}_{index}", "author": {"login": "alice"}} for index, body in enumerate(comments or [])],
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
            check=False,
            capture_output=True,
        )

    def issue_labels(self, num: int) -> list[str]:
        return [item["name"] for item in self.read_state()["issues"][str(num)]["labels"]]

    def save_state(self, state):
        self.state_path.write_text(json.dumps(state), encoding="utf-8")

    def ready_qa(self, *numbers):
        self.reset_state({str(n): make_issue(n, "Ready", ["bug", "status:ready-for-qa"], comments=[
            "<!-- issue-flow: ready-for-qa commit=abc1234 -->\nReady"
        ]) for n in numbers})

    def claim_qa(self, number):
        result = self.run_flow("qa-claim", str(number))
        self.assertEqual(result.returncode, 0, result.stderr)
        token = result.stdout.strip()
        self.assertTrue(token)
        self.assertEqual(len(token.split()), 1)
        return token

    def qa_verify(self, number, token, action="verify-pass", **kwargs):
        return self.run_flow(action, str(number), "--claim", token, "--commit", "abc1234",
                             "--skip-commit-check", "--body", "Independent evidence", **kwargs)

    def expire_qa(self, number):
        state = self.read_state()
        fields = state["labels"][f"qa-lock:{number}"]["description"].split()
        self.assertEqual(fields[0], "qsuite-qa-v1")
        fields[1] = "1"
        state["labels"][f"qa-lock:{number}"]["description"] = " ".join(fields)
        self.save_state(state)

    def assert_no_qa_ops(self):
        self.assertFalse(any(name.startswith("qa-op:") for name in self.read_state()["labels"]))

    def test_qa_claim_filters_queue_and_supports_parallel_issues(self):
        self.ready_qa(1, 2)
        token1 = self.claim_qa(1)
        queue = self.run_flow("queue", "--role", "qa", "--json")
        self.assertEqual(queue.returncode, 0, queue.stderr)
        self.assertEqual([row["number"] for row in json.loads(queue.stdout)], [2])
        token2 = self.claim_qa(2)
        self.assertNotEqual(token1, token2)
        self.assertIn("qa-lock:1", self.issue_labels(1))
        self.assertIn("status:ready-for-qa", self.issue_labels(1))
        self.assertEqual(self.run_flow("qa-claim", "1").returncode, 3)
        self.assertNotEqual(self.run_flow("qa-release", "2", "--claim", token1).returncode, 0)
        release = self.run_flow("qa-release", "1", "--claim", token1)
        self.assertEqual(release.returncode, 0, release.stderr)
        self.assertNotIn("qa-lock:1", self.read_state()["labels"])
        self.assertEqual(self.issue_labels(1), ["bug", "status:ready-for-qa"])
        self.assert_no_qa_ops()

    def test_qa_real_concurrent_claim_has_one_winner(self):
        self.ready_qa(1)
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.run_flow("qa-claim", "1"), range(4)))
        self.assertEqual(sorted(r.returncode for r in results), [0, 3, 3, 3],
                         [(r.stdout, r.stderr) for r in results])
        token = next(r.stdout.strip() for r in results if r.returncode == 0)
        self.assertEqual(self.qa_verify(1, token).returncode, 0)
        self.assertEqual(self.read_state()["issues"]["1"]["state"], "CLOSED")
        self.assertEqual(self.issue_labels(1), ["bug"])
        self.assert_no_qa_ops()

    def test_qa_renew_and_expired_claim_replacement_rejects_old_owner(self):
        self.ready_qa(1)
        old = self.claim_qa(1)
        renew = self.run_flow("qa-renew", "1", "--claim", old)
        self.assertEqual(renew.returncode, 0, renew.stderr)
        old_id = self.read_state()["labels"]["qa-lock:1"]["node_id"]
        self.expire_qa(1)
        queue = self.run_flow("queue", "--role", "qa", "--json")
        self.assertEqual(queue.returncode, 0, queue.stderr)
        self.assertEqual([row["number"] for row in json.loads(queue.stdout)], [1])
        new = self.claim_qa(1)
        self.assertNotEqual(new, old)
        self.assertNotEqual(old_id, self.read_state()["labels"]["qa-lock:1"]["node_id"])
        for action in ("qa-renew", "qa-release"):
            self.assertNotEqual(self.run_flow(action, "1", "--claim", old).returncode, 0)
        self.assertNotEqual(self.qa_verify(1, old).returncode, 0)
        self.assertEqual(self.qa_verify(1, new).returncode, 0)
        self.assert_no_qa_ops()

    def test_qa_missing_wrong_and_expired_credentials_cannot_write(self):
        self.ready_qa(1)
        missing = self.run_flow("verify-pass", "1", "--commit", "abc1234", "--skip-commit-check", "--body", "x")
        self.assertNotEqual(missing.returncode, 0)
        token = self.claim_qa(1)
        before = self.read_state()["issues"]["1"]
        self.assertNotEqual(self.qa_verify(1, "wrong").returncode, 0)
        self.expire_qa(1)
        self.assertNotEqual(self.qa_verify(1, token).returncode, 0)
        self.assertEqual(before, self.read_state()["issues"]["1"])
        self.assert_no_qa_ops()

    def test_qa_same_commit_resubmission_invalidates_claim(self):
        self.ready_qa(1)
        token = self.claim_qa(1)
        state = self.read_state()
        state["issues"]["1"]["comments"].append({
            "id": "IC_new_round", "author": {"login": "alice"},
            "body": "<!-- issue-flow: ready-for-qa commit=abc1234 -->\nRetest"})
        self.save_state(state)
        before = state["issues"]["1"]
        self.assertNotEqual(self.qa_verify(1, token).returncode, 0)
        self.assertEqual(before, self.read_state()["issues"]["1"])
        self.assert_no_qa_ops()

    def test_qa_stdin_body_and_commit_check(self):
        self.ready_qa(1)
        token = self.claim_qa(1)
        wrong_sha = self.run_flow("verify-pass", "1", "--claim", token, "--commit", "def5678",
                                  "--skip-commit-check", "--body", "evidence")
        self.assertNotEqual(wrong_sha.returncode, 0)
        result = self.run_flow("verify-pass", "1", "--claim", token, "--commit", "abc1234",
                               "--skip-commit-check", "--body-file", "-", input_text="stdin evidence\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("stdin evidence", self.read_state()["issues"]["1"]["comments"][-1]["body"])
        self.assertEqual(self.read_state()["issues"]["1"]["state"], "CLOSED")

    def test_qa_second_rejection_escalates_and_retry_does_not_duplicate(self):
        self.ready_qa(1)
        first = self.claim_qa(1)
        state = self.read_state()
        state["fail_next"] = {"prefix": ["issue", "edit", "1"]}
        self.save_state(state)
        failed = self.qa_verify(1, first, "verify-fail")
        self.assertNotEqual(failed.returncode, 0)
        retry = self.qa_verify(1, first, "verify-fail")
        self.assertEqual(retry.returncode, 0, retry.stderr)
        self.assertIn("status:reopened", self.issue_labels(1))
        comments = self.read_state()["issues"]["1"]["comments"]
        self.assertEqual(sum("issue-flow: verify-fail" in c["body"] for c in comments), 1)
        ready = self.run_flow("ready-for-qa", "1", "--commit", "abc1234", "--skip-commit-check", "--body", "new fix")
        self.assertEqual(ready.returncode, 0, ready.stderr)
        second = self.claim_qa(1)
        self.assertEqual(self.qa_verify(1, second, "verify-fail").returncode, 0)
        self.assertIn("status:needs-human", self.issue_labels(1))
        self.assertEqual(sum("issue-flow: verify-fail" in c["body"] for c in self.read_state()["issues"]["1"]["comments"]), 2)
        self.assert_no_qa_ops()

    def test_qa_claim_network_failure_and_invalid_state(self):
        self.ready_qa(1)
        state = self.read_state()
        state["fail_next"] = {"prefix": ["api"], "stderr": "network unavailable"}
        self.save_state(state)
        failed = self.run_flow("qa-claim", "1")
        self.assertNotEqual(failed.returncode, 0)
        self.assertNotEqual(failed.returncode, 3)
        self.assertIn("network unavailable", failed.stderr)
        state = self.read_state()
        state["issues"]["1"]["state"] = "CLOSED"
        self.save_state(state)
        self.assertNotEqual(self.run_flow("qa-claim", "1").returncode, 0)
        self.assertNotIn("qa-lock:1", self.read_state()["labels"])
        self.assert_no_qa_ops()

    def test_qa_dry_run_preserves_state(self):
        self.ready_qa(1)
        before = self.read_state()
        for args in (("qa-claim", "1", "--dry-run"), ("--dry-run", "qa-claim", "1")):
            result = self.run_flow(*args)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(before, self.read_state())
        token = self.claim_qa(1)
        before = self.read_state()
        for action in ("qa-renew", "qa-release"):
            result = self.run_flow(action, "1", "--claim", token, "--dry-run")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(before, self.read_state())
        result = self.run_flow("verify-pass", "1", "--claim", token, "--commit", "abc1234",
                               "--skip-commit-check", "--body", "evidence", "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(before, self.read_state())

    def test_qa_verification_requires_a_descendant_of_the_submission(self):
        def git(*args):
            return subprocess.check_output(
                ["git", "-c", "user.email=qa@example.org", "-c", "user.name=Test",
                 "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args],
                cwd=self.tmpdir, text=True,
            ).strip()

        git("init", "-q")
        for message in ("baseline", "submission", "subsequent change"):
            git("commit", "--allow-empty", "-m", message)
        target = git("rev-parse", "--short=12", "HEAD~1")
        self.reset_state({"1": make_issue(1, "Ready", ["bug", "status:ready-for-qa"],
                                         comments=[f"<!-- issue-flow: ready-for-qa commit={target} -->"])})
        token = self.claim_qa(1)
        args = ["verify-pass", "1", "--claim", token, "--body", "tested", "--commit"]
        self.assertNotEqual(self.run_flow(*args, "HEAD~2").returncode, 0)
        self.assertEqual(len(self.read_state()["issues"]["1"]["comments"]), 1)
        passed = self.run_flow(*args, "HEAD")
        self.assertEqual(passed.returncode, 0, passed.stderr)
        self.assertIn(f"commit={git('rev-parse', '--short=12', 'HEAD')}",
                      self.read_state()["issues"]["1"]["comments"][-1]["body"])

    def test_qa_untrusted_or_quoted_markers_do_not_control_qa(self):
        self.ready_qa(1)
        state = self.read_state()
        comments = state["issues"]["1"]["comments"]
        comments.extend([
            {"id": "IC_fake1", "author": {"login": "outsider"},
             "body": "<!-- issue-flow: ready-for-qa commit=0123456 -->"},
            {"id": "IC_fake2", "author": {"login": "outsider"},
             "body": "<!-- issue-flow: verify-fail commit=abc1234 -->"},
            {"id": "IC_quote", "author": {"login": "alice"},
             "body": "Example:\n<!-- issue-flow: verify-fail commit=abc1234 -->"},
        ])
        self.save_state(state)
        token = self.claim_qa(1)
        result = self.qa_verify(1, token, "verify-fail")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.issue_labels(1), ["bug", "status:reopened"])

    def test_qa_active_claim_blocks_other_workflow_writes(self):
        self.ready_qa(1)
        self.claim_qa(1)
        before = self.read_state()["issues"]["1"]
        commands = [
            ("claim", "1", "--force"),
            ("ready-for-qa", "1", "--commit", "abc1234", "--skip-commit-check", "--body", "replace"),
            ("release", "1"),
            ("needs-human", "1", "--body", "blocked"),
        ]
        for command in commands:
            with self.subTest(command=command[0]):
                result = self.run_flow(*command)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(before, self.read_state()["issues"]["1"])
        self.assert_no_qa_ops()

    def test_qa_pending_pass_recovers_after_expiry(self):
        self.ready_qa(1)
        token = self.claim_qa(1)
        state = self.read_state()
        state["fail_next"] = {"prefix": ["issue", "close", "1"]}
        self.save_state(state)
        self.assertNotEqual(self.qa_verify(1, token).returncode, 0)
        self.assertEqual(self.read_state()["issues"]["1"]["state"], "OPEN")
        for action in ("qa-renew", "qa-release"):
            with self.subTest(action=action):
                result = self.run_flow(action, "1", "--claim", token)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("Traceback", result.stderr)
        self.expire_qa(1)
        recovered = self.run_flow("qa-claim", "1")
        self.assertEqual(recovered.returncode, 4, recovered.stderr)
        state = self.read_state()
        self.assertEqual(state["issues"]["1"]["state"], "CLOSED")
        self.assertEqual(sum("issue-flow: verify-pass" in c["body"] for c in state["issues"]["1"]["comments"]), 1)
        self.assertEqual(self.issue_labels(1), ["bug"])
        self.assertNotIn("qa-lock:1", state["labels"])
        self.assert_no_qa_ops()

    def test_qa_operation_recovers_expiry_and_preserves_unknown_label(self):
        for description in ("qsuite-op-v1 1", "unrecognized owner resource"):
            with self.subTest(description=description):
                self.ready_qa(1)
                state = self.read_state()
                state["labels"]["qa-op:1"] = {
                    "name": "qa-op:1", "node_id": "LA_abandoned", "color": "888888", "description": description}
                self.save_state(state)
                result = self.run_flow("qa-claim", "1")
                if description == "qsuite-op-v1 1":
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn("qa-lock:1", self.read_state()["labels"])
                    self.assert_no_qa_ops()
                else:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(state, self.read_state())

    def test_qa_expired_claim_concurrent_takeover_keeps_tokens_private(self):
        self.ready_qa(1)
        old = self.claim_qa(1)
        self.expire_qa(1)
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.run_flow("qa-claim", "1"), range(4)))
        self.assertEqual(sorted(r.returncode for r in results), [0, 3, 3, 3],
                         [(r.stdout, r.stderr) for r in results])
        token = next(r.stdout.strip() for r in results if r.returncode == 0)
        self.assertNotEqual(old, token)
        raw_state = self.state_path.read_text()
        self.assertNotIn(old, raw_state)
        self.assertNotIn(token, raw_state)
        self.assertEqual(self.qa_verify(1, token).returncode, 0)
        self.assert_no_qa_ops()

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

        token = self.claim_qa(10)
        vpass = self.run_flow("verify-pass", "10", "--claim", token, "--commit", "def5678", "--skip-commit-check", "--body", "verified")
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
