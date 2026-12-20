"""Offline unit tests for scripts/gh-issue-flow.sh using a fake `gh` shim."""

from __future__ import annotations

import hashlib
import json
import os
import re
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
import re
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
        "body": "",
        "state": state,
        "labels": [{"name": label} for label in labels],
        "author": {"login": author},
        "comments": [{"body": body, "id": f"IC_{number}_{index}", "author": {"login": "alice"}} for index, body in enumerate(comments or [])],
        "updatedAt": f"2026-12-20T00:{number:02d}:00Z",
        "url": f"https://github.com/yizhenfei/qsuite/issues/{number}",
    }


TECHNICAL = """## 背景与影响
Plan and acceptance
## 调查与验证
Replay fixture passed
## 推荐方案
Preserve existing contract and add an opt-in switch.
## 验收与回退
Compare unchanged output, then disable the switch."""
MANUAL = TECHNICAL + """
## 决策边界
目标冲突
## 可选方案
- Preserve coverage with higher variance
- Explicit cutoff with fewer matches
## 无法自主决定的原因
Neither tested choice preserves both goals.
## 请你决定
Keep old behavior?"""
RESPONSE = "\n## 用户意见落实\nRetain the original behavior and verify the additional requirements."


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

        self.thread_id = "test-review"
        subprocess.run(["git", "init", "-q"], cwd=self.tmpdir, check=True)
        self.reset_state({})
        bound = self.run_flow("review-bind")
        self.assertEqual(bound.returncode, 0, bound.stderr)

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

    def commit_sample(self):
        def git(*args):
            return subprocess.check_output(
                ["git", "-c", "user.email=qa@example.org", "-c", "user.name=Test",
                 "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args],
                cwd=self.tmpdir, text=True,
            ).strip()

        git("add", "docs/design/sample.md")
        git("commit", "--allow-empty", "-qm", "Test submission")
        self.submission = git("rev-parse", "HEAD")
        return self.submission

    def test_commit_validation_cannot_be_disabled(self):
        for action in ("ready-for-qa", "verify-pass", "verify-fail"):
            with self.subTest(action=action):
                required = ("--branch", "codex/test") if action == "ready-for-qa" else ("--claim", "test")
                result = self.run_flow(action, "1", *required, "--commit", "HEAD", "--body", "test",
                                       "--skip-commit-check")
                self.assertEqual(result.returncode, 2)
                self.assertIn("unrecognized arguments: --skip-commit-check", result.stderr)

    def legacy_handoff(self, number):
        state = self.read_state()
        issue = state['issues'][str(number)]
        issue['labels'] = [item for item in issue['labels'] if not item['name'].startswith('status:')]
        issue['labels'].append({'name': 'status:ready-for-qa'})
        revs = re.findall(r'design-proposal .*?rev=([0-9a-f]{12})', '\n'.join(c['body'] for c in issue['comments']))
        suffix = ' design_rev=' + revs[-1] if revs else ''
        issue['comments'].append({'id': f'IC_legacy_{len(issue["comments"])}', 'author': {'login': 'alice'},
                                  'body': f'<!-- issue-flow: ready-for-qa commit={self.commit_sample()}' + suffix + ' -->'})
        self.save_state(state)
        return subprocess.CompletedProcess([], 0, '', '')

    def run_flow(self, *args: str, input_text: str | None = None) -> subprocess.CompletedProcess:
        env = os.environ.copy()
        env["PATH"] = f"{self.fake_bin}:{env.get('PATH', '')}"
        env["FAKE_GH_STATE"] = str(self.state_path)
        env.pop("CODEX_THREAD_ID", None)
        if self.thread_id is not None:
            env["CODEX_THREAD_ID"] = self.thread_id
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
        self.commit_sample()
        self.reset_state({str(n): make_issue(n, "Ready", ["bug", "status:ready-for-qa"], comments=[
            f"<!-- issue-flow: ready-for-qa commit={self.submission} -->\nReady"
        ]) for n in numbers})

    def claim_qa(self, number):
        result = self.run_flow("qa-claim", str(number))
        self.assertEqual(result.returncode, 0, result.stderr)
        token = result.stdout.strip()
        self.assertTrue(token)
        self.assertEqual(len(token.split()), 1)
        return token

    def qa_verify(self, number, token, action="verify-pass", **kwargs):
        return self.run_flow(action, str(number), "--claim", token, "--commit", "HEAD",
                             "--body", "Independent evidence", **kwargs)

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
        missing = self.run_flow("verify-pass", "1", "--commit", "HEAD", "--body", "x")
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
            "body": f"<!-- issue-flow: ready-for-qa commit={self.submission} -->\nRetest"})
        self.save_state(state)
        before = state["issues"]["1"]
        self.assertNotEqual(self.qa_verify(1, token).returncode, 0)
        self.assertEqual(before, self.read_state()["issues"]["1"])
        self.assert_no_qa_ops()

    def test_qa_stdin_body_and_commit_check(self):
        self.ready_qa(1)
        token = self.claim_qa(1)
        wrong_sha = self.run_flow("verify-pass", "1", "--claim", token, "--commit", "def5678",
                                  "--body", "evidence")
        self.assertNotEqual(wrong_sha.returncode, 0)
        result = self.run_flow("verify-pass", "1", "--claim", token, "--commit", "HEAD",
                               "--body-file", "-", input_text="stdin evidence\n")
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
        ready = self.legacy_handoff(1)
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
        result = self.run_flow("verify-pass", "1", "--claim", token, "--commit", "HEAD",
                               "--body", "evidence", "--dry-run")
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
            ("ready-for-qa", "1", "--branch", "codex/test", "--commit", "HEAD", "--body", "replace"),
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

    def design_issue(self, number=10):
        self.reset_state({str(number): make_issue(number, "Enhancement", ["enhancement", "status:needs-design"])})
        result = self.run_flow("claim", str(number))
        self.assertEqual(result.returncode, 0, result.stderr)

    def proposal(self, number=10, autonomous=False):
        body = TECHNICAL if autonomous else MANUAL
        if any("issue-flow: design-re" in row["body"] for row in self.read_state()["issues"][str(number)]["comments"]):
            body += RESPONSE
        args = ["submit-design", str(number), "--doc", "docs/design/sample.md", "--body", body]
        if autonomous:
            args.extend(["--autonomous", "--reason", "Existing contract unchanged; reversible implementation"])
        result = self.run_flow(*args)
        self.assertEqual(result.returncode, 0, result.stderr)
        revision = re.search(r"rev=([0-9a-f]{12})", result.stdout)
        self.assertIsNotNone(revision, result.stdout)
        return revision[1]

    def design_row(self, role, number=10):
        result = self.run_flow("queue", "--role", role, "--json")
        self.assertEqual(result.returncode, 0, result.stderr)
        return next(row for row in json.loads(result.stdout) if row["number"] == number)

    def add_comment(self, number, body, author="alice"):
        state = self.read_state()
        comments = state["issues"][str(number)]["comments"]
        comments.append({"body": body, "id": f"IC_external_{len(comments)}", "author": {"login": author}})
        self.save_state(state)

    def test_routing_requires_real_evidence_and_a_named_decision(self):
        self.design_issue()
        submit = ("submit-design", "10", "--doc", "docs/design/sample.md")
        for invalid in (
            "Please decide", TECHNICAL, MANUAL.replace("目标冲突", "新增功能"),
            MANUAL.replace("## 调查与验证", "## 调查计划"),
            MANUAL.replace("Keep old behavior?", "TODO"),
            MANUAL.replace("- Explicit cutoff with fewer matches", "one option"),
        ):
            with self.subTest(invalid=invalid):
                self.assertNotEqual(self.run_flow(*submit, "--body", invalid).returncode, 0)
        for report in (MANUAL, "trust me", TECHNICAL.replace("Replay fixture passed", "TODO")):
            self.assertNotEqual(self.run_flow(*submit, "--body", report, "--autonomous",
                                             "--reason", "Already decided").returncode, 0)
        self.assertNotEqual(self.run_flow("needs-human", "10", "--body", "No idea").returncode, 0)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:in-progress"])
        self.assertEqual(self.read_state()["issues"]["10"]["comments"], [])

    def test_bound_incomplete_return_blocks_stale_approval_and_preserves_feedback(self):
        self.design_issue()
        rev = self.proposal()
        args = ("reassess-design", "10", "--rev", rev)
        note = "Keep original behavior.\nAlso document the benchmark."
        self.thread_id = "rd"
        self.assertNotEqual(self.run_flow(*args, "--body", note).returncode, 0)
        self.assertNotEqual(self.run_flow(*args, "--migrate-legacy").returncode, 0)
        self.thread_id = "test-review"
        self.assertNotEqual(self.run_flow(*args, "--rev", "0" * 12, "--body", note).returncode, 0)
        self.inject_next(["issue", "edit", "10"])
        self.assertNotEqual(self.run_flow(*args, "--body", note).returncode, 0)
        self.assertNotEqual(self.run_flow("approve-design", "10", "--rev", rev, "--body", "old").returncode, 0)
        result = self.run_flow(*args, "--body", note)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.read_state()["issues"]["10"]["comments"]), 2)
        row = self.design_row("rd")
        self.assertTrue(row["reassessment"])
        self.assertEqual(row["review_feedback"][0]["text"], note)
        self.assertFalse(row["design_approved"])
        self.assertEqual(self.run_flow("claim", "10").returncode, 0)
        self.assertNotEqual(self.run_flow("submit-design", "10", "--doc", "docs/design/sample.md",
                            "--autonomous", "--reason", "checked", "--body", TECHNICAL).returncode, 0)
        self.assertNotEqual(rev, self.proposal(autonomous=True))
        self.assertEqual(self.run_flow("release", "10").returncode, 0)
        self.assertEqual(self.design_row("rd")["approval_source"], "autonomous")

    def test_legacy_migration_is_versioned_nonapproving_and_preserves_user_edits(self):
        self.design_issue()
        first = self.proposal()
        note = "Keep daily returns.\n\n- Add five-day turnover.\n- Budgeted backfill."
        self.assertEqual(self.run_flow("revise-design", "10", "--rev", first, "--body", note).returncode, 0)
        self.assertEqual(self.run_flow("claim", "10").returncode, 0)
        second = self.proposal()
        state = self.read_state()
        old = state["issues"]["10"]["comments"]
        old[-1]["body"] = old[-1]["body"].replace(" policy=rd2", "")
        self.save_state(state)
        self.thread_id = "operator"
        cmd = ("reassess-design", "10", "--rev", second, "--migrate-legacy")
        self.assertEqual(self.run_flow(*cmd, "--dry-run").returncode, 0)
        self.assertEqual(self.read_state(), state)
        self.assertNotEqual(self.run_flow(*cmd, "--rev", first).returncode, 0)
        result = self.run_flow(*cmd)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotEqual(self.run_flow(*cmd).returncode, 0)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:needs-design"])
        comments = self.read_state()["issues"]["10"]["comments"]
        self.assertEqual(comments[:-1], old)
        self.assertNotIn("design-approved", comments[-1]["body"])
        self.assertIn("Budgeted backfill.", comments[-1]["body"])
        row = self.design_row("rd")
        self.assertEqual(row["review_feedback"][0]["text"], note)
        self.assertFalse(row["requires_human"])
        self.assertFalse(row["design_approved"])
        self.assertEqual(row["design_version"], second)
        self.assertEqual(self.run_flow("claim", "10").returncode, 0)
        self.assertNotEqual(second, self.proposal(autonomous=True))
        self.assertEqual(self.run_flow("release", "10").returncode, 0)
        self.assertEqual(self.design_row("rd")["approval_source"], "autonomous")

    def test_reassessment_rejects_out_of_scope_and_active_qa(self):
        self.design_issue()
        rev = self.proposal()
        original = self.read_state()["issues"]["10"]
        for extra in ("bug", "release", "qa-lock:10", "status:needs-human", "status:in-progress"):
            with self.subTest(label=extra):
                self.reset_state({"10": dict(original, labels=[*original["labels"], {"name": extra}])})
                before = self.read_state()["issues"]
                result = self.run_flow("reassess-design", "10", "--rev", rev, "--body", "Missing options")
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(before, self.read_state()["issues"])


    def test_enhancement_autonomous_lifecycle_and_design_metadata(self):
        self.design_issue()
        self.proposal(autonomous=True)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:in-progress"])
        self.assertEqual(self.run_flow("release", "10").returncode, 0)
        row = self.design_row("rd")
        self.assertTrue(row["design_approved"])
        self.assertEqual(row["approval_source"], "autonomous")
        self.assertRegex(row["design_sha256"], r"^[0-9a-f]{64}$")
        self.assertRegex(row["design_version"], r"^[0-9a-f]{12}$")
        self.assertEqual(self.run_flow("claim", "10").returncode, 0)
        ready = self.legacy_handoff(10)
        self.assertEqual(ready.returncode, 0, ready.stderr)
        token = self.claim_qa(10)
        passed = self.run_flow("verify-pass", "10", "--claim", token, "--commit", "HEAD",
                               "--body", "Independent verification")
        self.assertEqual(passed.returncode, 0, passed.stderr)
        self.assertEqual(self.read_state()["issues"]["10"]["state"], "CLOSED")

    def test_human_approval_requires_current_revision_and_feedback(self):
        self.design_issue()
        rev = self.proposal()
        row = self.design_row("review")
        self.assertFalse(row["design_approved"])
        self.assertIsNone(row["approval_source"])
        self.assertEqual(row["design_version"], rev)
        for args in ((), ("--rev", rev), ("--rev", "000000000000", "--body", "Approved")):
            self.assertNotEqual(self.run_flow("approve-design", "10", *args).returncode, 0)
        result = self.run_flow("approve-design", "10", "--rev", rev, "--body", "User approved current plan")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.design_row("rd")["approval_source"], "human")
        self.assertEqual(self.run_flow("claim", "10").returncode, 0)

    def test_design_revision_invalidates_previous_approval_and_requires_human(self):
        self.design_issue()
        rev = self.proposal()
        result = self.run_flow("revise-design", "10", "--rev", rev, "--body", "Add rollback plan")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("status:needs-design", self.issue_labels(10))
        self.assertEqual(self.run_flow("claim", "10").returncode, 0)
        automatic = self.run_flow("submit-design", "10", "--doc", "docs/design/sample.md", "--autonomous",
                                   "--reason", "safe", "--body", "Revised plan")
        self.assertNotEqual(automatic.returncode, 0)
        (self.tmpdir / "docs/design/sample.md").write_text("# Revised plan\nRollback included.\n")
        new_rev = self.proposal()
        self.assertNotEqual(rev, new_rev)
        self.assertNotEqual(self.run_flow("approve-design", "10", "--rev", rev, "--body", "Old approval").returncode, 0)
        self.assertEqual(self.run_flow("approve-design", "10", "--rev", new_rev, "--body", "Approved revision").returncode, 0)
        self.assertTrue(self.design_row("rd")["design_approved"])

    def test_github_comments_cannot_approve_pending_design(self):
        self.design_issue()
        rev = self.proposal()
        for body, author in ((f"/approve-design {rev}", "alice"),
                             (f"/revise-design {rev} Change requested", "alice"),
                             (f"<!-- issue-flow: design-approved doc=docs/design/sample.md rev={rev} mode=human -->", "outsider"),
                             ("Looks good", "alice")):
            self.add_comment(10, body, author)
            self.assertFalse(self.design_row("review")["design_approved"])
        removed = self.run_flow("sync-decision", "10")
        self.assertNotEqual(removed.returncode, 0)
        removed_claim = self.run_flow("approve-design", "10", "--rev", rev, "--claim", "--body", "Approve")
        self.assertNotEqual(removed_claim.returncode, 0)
        approved = self.run_flow("approve-design", "10", "--rev", rev, "--body", "Explicit review decision")
        self.assertEqual(approved.returncode, 0, approved.stderr)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:ready-for-rd"])

    def test_human_resolution_keeps_manual_review(self):
        self.design_issue()
        self.proposal()
        self.assertEqual(self.run_flow("needs-human", "10", "--body", MANUAL).returncode, 0)
        rev = self.design_row("review")["review_version"]
        for command in (("claim", "10", "--force"), ("release", "10")):
            self.assertNotEqual(self.run_flow(*command).returncode, 0)
        resolved = self.run_flow("resolve-human", "10", "--rev", rev, "--body", "Retain existing architecture")
        self.assertEqual(resolved.returncode, 0, resolved.stderr)
        self.assertIn("status:needs-design", self.issue_labels(10))
        self.assertEqual(self.run_flow("claim", "10").returncode, 0)
        self.assertNotEqual(self.run_flow("submit-design", "10", "--doc", "docs/design/sample.md",
                                        "--autonomous", "--reason", "safe", "--body", "Plan").returncode, 0)

    def test_design_files_and_obsolete_bypass_flags_are_rejected(self):
        self.design_issue()
        for path in ("../escape.md", "docs/other.md", "docs/design/missing.md", "docs/design/empty.md"):
            self.assertNotEqual(self.run_flow("submit-design", "10", "--doc", path, "--body", "Plan").returncode, 0)
        for flag in ("--skip-doc-check", "--skip-design-check"):
            command = ("submit-design", "10", "--doc", "docs/design/sample.md") if flag == "--skip-doc-check" else (
                "ready-for-qa", "10", "--branch", "codex/test", "--commit", "HEAD")
            self.assertNotEqual(self.run_flow(*command, flag, "--body", "bypass").returncode, 0)
        self.proposal(autonomous=True)
        (self.tmpdir / "docs/design/sample.md").write_text("# Changed after approval\n")
        self.commit_sample()
        result = self.run_flow("ready-for-qa", "10", "--branch", "codex/test", "--commit", "HEAD", "--body", "Done")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("status:in-progress", self.issue_labels(10))

    def test_manual_pending_cannot_be_forced_back_to_development(self):
        self.design_issue()
        self.proposal()
        for command in (("claim", "10", "--force"), ("release", "10"),
                        ("submit-design", "10", "--doc", "docs/design/sample.md", "--autonomous",
                         "--reason", "safe", "--body", "replace", "--force")):
            result = self.run_flow(*command)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("status:design-review", self.issue_labels(10))
        rd = self.run_flow("queue", "--role", "rd", "--json")
        self.assertEqual(json.loads(rd.stdout), [])

    def test_real_commit_must_contain_the_approved_document(self):
        def git(*args):
            return subprocess.check_output(
                ["git", "-c", "user.email=rd@example.org", "-c", "user.name=Test",
                 "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args],
                cwd=self.tmpdir, text=True,
            ).strip()

        git("init", "-q")
        git("add", "docs/design/sample.md")
        git("commit", "-qm", "Initial design")
        old_commit = git("rev-parse", "HEAD")
        self.design_issue()
        (self.tmpdir / "docs/design/sample.md").write_text("# Updated approved design\n")
        self.proposal(autonomous=True)
        git("add", "docs/design/sample.md")
        git("commit", "-qm", "Approved design")
        approved_commit = git("rev-parse", "HEAD")
        origin = self.tmpdir / 'origin.git'
        git('init', '--bare', '-q', str(origin))
        git('remote', 'add', 'origin', str(origin))
        git('push', 'origin', old_commit + ':refs/heads/main')
        git('push', 'origin', 'HEAD:refs/heads/codex/approved')
        args = ("ready-for-qa", "10", "--branch", "codex/approved", "--body", "Tested implementation", "--commit")
        rejected = self.run_flow(*args, old_commit)
        self.assertNotEqual(rejected.returncode, 0)
        passed = self.run_flow(*args, approved_commit)
        self.assertEqual(passed.returncode, 0, passed.stderr)
        self.assertIn("status:ready-for-qa", self.issue_labels(10))

    def test_bug_human_resolution_returns_to_fix_queue(self):
        self.reset_state({"11": make_issue(11, "Bug decision", ["bug", "status:needs-human"])})
        rev = self.design_row("review", 11)["review_version"]
        resolved = self.run_flow("resolve-human", "11", "--rev", rev, "--body", "Restore existing contract")
        self.assertEqual(resolved.returncode, 0, resolved.stderr)
        self.assertEqual(self.issue_labels(11), ["bug", "status:ready-for-rd"])
        ready = self.legacy_handoff(11)
        self.assertEqual(ready.returncode, 0, ready.stderr)

    def test_autonomous_submission_dry_run_does_not_write(self):
        self.design_issue()
        before = self.read_state()
        result = self.run_flow("submit-design", "10", "--doc", "docs/design/sample.md", "--autonomous",
                               "--reason", "Existing contract", "--body", TECHNICAL, "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.read_state(), before)

    def test_legacy_approval_requires_trusted_matching_pair(self):
        for approved_doc, author, expected in (("sample.md", "alice", True), ("other.md", "alice", False),
                                                ("sample.md", "outsider", False)):
            with self.subTest(approved_doc=approved_doc, author=author):
                self.reset_state({"10": make_issue(10, "Legacy", ["enhancement", "status:in-progress"])})
                self.add_comment(10, "<!-- issue-flow: design-proposal doc=docs/design/sample.md -->")
                self.add_comment(10, f"<!-- issue-flow: design-approved doc=docs/design/{approved_doc} -->", author)
                result = self.run_flow("release", "10")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.design_row("rd")["design_approved"], expected)

    def test_rd_finds_available_work_beyond_many_waiting_issues(self):
        issues = {str(n): make_issue(n, "Waiting", ["enhancement",
                  "status:design-review" if n % 2 else "status:needs-human"]) for n in range(1, 131)}
        issues["131"] = make_issue(131, "Available", ["enhancement", "status:needs-design"])
        self.reset_state(issues)
        untouched = self.read_state()["issues"]
        waiting = {key: value for key, value in untouched.items() if key != "131"}
        queue = self.run_flow("queue", "--role", "rd", "--limit", "1", "--json")
        self.assertEqual(queue.returncode, 0, queue.stderr)
        self.assertEqual([row["number"] for row in json.loads(queue.stdout)], [131])
        self.assertEqual(self.run_flow("claim", "131").returncode, 0)
        self.proposal(131, autonomous=True)
        ready = self.legacy_handoff(131)
        self.assertEqual(ready.returncode, 0, ready.stderr)
        after = self.read_state()["issues"]
        self.assertEqual(waiting, {key: value for key, value in after.items() if key != "131"})
        self.assertEqual(self.issue_labels(131), ["enhancement", "status:ready-for-qa"])

    def test_multiline_review_feedback_stays_on_its_own_issue(self):
        self.reset_state({str(n): make_issue(n, "Review", ["enhancement", "status:needs-design"])
                          for n in (10, 11)})
        revisions = {}
        for number in (10, 11):
            self.assertEqual(self.run_flow("claim", str(number)).returncode, 0)
            revisions[number] = self.proposal(number)
        feedback = "意见一，请补充回滚方案。\n\n意见二，请验证取消恢复。"
        untouched = self.read_state()["issues"]["11"]
        result = self.run_flow("revise-design", "10", "--rev", revisions[10],
                               "--body-file", "-", input_text=feedback)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(feedback, self.read_state()["issues"]["10"]["comments"][-1]["body"])
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:needs-design"])
        self.assertEqual(self.read_state()["issues"]["11"], untouched)
        self.assertFalse(self.design_row("review", 11)["design_approved"])
        self.assertEqual(self.run_flow("approve-design", "11", "--rev", revisions[11],
                                       "--body-file", "-", input_text="同意当前方案。\n请保留现有语义。").returncode, 0)
        self.assertEqual(self.issue_labels(11), ["enhancement", "status:ready-for-rd"])

    def test_manual_decisions_require_the_bound_review_thread(self):
        self.design_issue()
        rev = self.proposal()
        self.assertEqual(self.run_flow("review-unbind").returncode, 0)
        for thread in ("test-review", "other-review", None):
            self.thread_id = thread
            self.assertNotEqual(self.run_flow("approve-design", "10", "--rev", rev, "--body", "Approve").returncode, 0)
            self.assertNotEqual(self.run_flow("revise-design", "10", "--rev", rev, "--body", "Revise").returncode, 0)
        self.thread_id = "test-review"
        self.assertEqual(self.run_flow("review-bind").returncode, 0)
        self.thread_id = "other-review"
        self.assertNotEqual(self.run_flow("review-bind").returncode, 0)
        self.assertNotEqual(self.run_flow("review-unbind").returncode, 0)
        self.assertNotEqual(self.run_flow("approve-design", "10", "--rev", rev, "--body", "Approve").returncode, 0)
        self.thread_id = None
        self.assertNotEqual(self.run_flow("review-unbind").returncode, 0)
        self.thread_id = "test-review"
        self.assertEqual(self.run_flow("approve-design", "10", "--rev", rev, "--body", "Approve").returncode, 0)

    def test_resolve_human_requires_review_thread_and_current_revision(self):
        self.reset_state({"11": make_issue(11, "Decision", ["bug", "status:needs-human"])})
        rev = self.design_row("review", 11)["review_version"]
        self.assertNotEqual(self.run_flow("resolve-human", "11", "--body", "Decision").returncode, 0)
        self.assertNotEqual(self.run_flow("resolve-human", "11", "--rev", "000000000000", "--body", "Decision").returncode, 0)
        for thread in ("another-thread", None):
            self.thread_id = thread
            self.assertNotEqual(self.run_flow("resolve-human", "11", "--rev", rev, "--body", "Decision").returncode, 0)
        self.thread_id = "test-review"
        self.assertEqual(self.run_flow("resolve-human", "11", "--rev", rev, "--body", "Decision").returncode, 0)

    def test_autonomous_changed_content_or_reason_creates_new_revision(self):
        self.design_issue()
        first = self.proposal(autonomous=True)
        changed_reason = self.run_flow("submit-design", "10", "--doc", "docs/design/sample.md",
                                       "--autonomous", "--reason", "New evidence confirms existing contract",
                                       "--body", TECHNICAL)
        self.assertEqual(changed_reason.returncode, 0, changed_reason.stderr)
        second = re.search(r"rev=([0-9a-f]{12})", changed_reason.stdout)[1]
        self.assertNotEqual(first, second)
        (self.tmpdir / "docs/design/sample.md").write_text("# Updated design\nAdditional verification.\n")
        third = self.proposal(autonomous=True)
        self.assertNotEqual(second, third)
        missing_reason = self.run_flow("submit-design", "10", "--doc", "docs/design/sample.md",
                                       "--autonomous", "--body", "Plan")
        self.assertNotEqual(missing_reason.returncode, 0)

    def test_untrusted_author_cannot_self_approve_with_allow_untrusted(self):
        self.reset_state({"10": make_issue(10, "External", ["enhancement", "status:needs-design"],
                                          author="outsider")})
        claim = self.run_flow("claim", "10", "--allow-untrusted")
        self.assertEqual(claim.returncode, 0, claim.stderr)
        before = self.read_state()
        submit = self.run_flow("submit-design", "10", "--doc", "docs/design/sample.md",
                               "--allow-untrusted", "--autonomous", "--reason", "Existing contract",
                               "--body", "Plan")
        self.assertNotEqual(submit.returncode, 0)
        self.assertEqual(self.read_state(), before)

    def inbox(self, *args):
        result = self.run_flow("review-inbox", "--json", *args)
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = json.loads(result.stdout)
        self.assertIsInstance(rows, list)
        return rows

    def test_review_inbox_full_reports_and_read_only_thread_access(self):
        self.reset_state({
            "10": make_issue(10, "Design review", ["enhancement", "status:needs-design"]),
            "11": make_issue(11, "Architecture conflict", ["bug", "status:in-progress"]),
            "12": make_issue(12, "QA rejected twice", ["bug", "status:needs-human"], comments=[
                "<!-- issue-flow: verify-fail commit=abc1234 round=1 -->\nFirst failure",
                "<!-- issue-flow: verify-fail commit=abc1234 round=2 escalated=needs-human -->\nSecond QA report\n\nDetailed reproducible evidence",
            ]),
            "13": make_issue(13, "SRE design decision", ["enhancement", "status:needs-human"]),
        })
        state = self.read_state()
        state["issues"]["13"]["body"] = "SRE original report\n\nProposed architecture options and acceptance"
        self.save_state(state)
        self.assertEqual(self.run_flow("claim", "10").returncode, 0)
        rev = self.proposal(10)
        decision = MANUAL + "\n\nObserved conflict\n\nOption A keeps topology.\nOption B adds infrastructure."
        self.assertEqual(self.run_flow("needs-human", "11", "--body-file", "-", input_text=decision).returncode, 0)
        self.add_comment(11, "<!-- issue-flow: needs-human -->\nUNTRUSTED_POLLUTION", "outsider")
        before = self.read_state()
        self.thread_id = "unbound-observer"
        rows = self.inbox()
        self.assertEqual({row["number"] for row in rows}, {10, 11, 12, 13})
        expected = {10: "Plan and acceptance", 11: decision,
                    12: "Second QA report\n\nDetailed reproducible evidence",
                    13: "SRE original report\n\nProposed architecture options and acceptance"}
        for row in rows:
            with self.subTest(number=row["number"]):
                self.assertRegex(row["review_version"], r"^[0-9a-f]{12}$")
                relative = Path(row["review_file"])
                self.assertFalse(relative.is_absolute())
                self.assertNotIn("..", relative.parts)
                self.assertEqual(relative, Path(f"docs/decisions/pending/issue-{row['number']}.md"))
                content = (self.tmpdir / relative).read_text()
                for value in (f"#{row['number']}", row["review_version"],
                              before["issues"][str(row["number"])]["url"], expected[row["number"]]):
                    self.assertIn(value, content)
                self.assertNotIn("UNTRUSTED_POLLUTION", content)
        self.assertEqual(next(row["review_version"] for row in rows if row["number"] == 10), rev)
        index = (self.tmpdir / "docs/decisions/pending/index.md").read_text()
        for number in (10, 11, 12, 13):
            self.assertIn(f"issue-{number}.md", index)
        self.assertEqual(before, self.read_state())
        self.assertNotEqual(self.run_flow("approve-design", "10", "--rev", rev, "--body", "Approve").returncode, 0)

    def test_review_inbox_refresh_removes_only_resolved_generated_entries(self):
        self.reset_state({str(n): make_issue(n, "Needs review", ["enhancement", "status:needs-design"])
                          for n in (10, 11)})
        revisions = {}
        for number in (10, 11):
            self.assertEqual(self.run_flow("claim", str(number)).returncode, 0)
            revisions[number] = self.proposal(number)
        rows = self.inbox()
        directory = self.tmpdir / "docs/decisions/pending"
        private = directory / "my-notes.md"
        private.write_text("Private review notes remain intact")
        other = directory / "issue-999.md"
        other.write_text("Manually maintained decision file")
        self.assertEqual(self.run_flow("approve-design", "10", "--rev", revisions[10],
                                      "--body", "Approved current plan").returncode, 0)
        rows = self.inbox()
        self.assertEqual([row["number"] for row in rows], [11])
        self.assertFalse((directory / "issue-10.md").exists())
        self.assertTrue((directory / "issue-11.md").exists())
        self.assertEqual(private.read_text(), "Private review notes remain intact")
        self.assertEqual(other.read_text(), "Manually maintained decision file")
        self.assertNotIn("issue-10.md", (directory / "index.md").read_text())

    def test_review_inbox_dry_run_does_not_materialize_files(self):
        self.design_issue()
        self.proposal()
        before = self.read_state()
        self.inbox("--dry-run")
        self.assertFalse((self.tmpdir / "docs/decisions").exists())
        self.assertEqual(before, self.read_state())

    def inject_next(self, prefix):
        state = self.read_state()
        state["fail_next"] = {"prefix": prefix}
        self.save_state(state)

    def test_design_and_approval_retries_complete_without_duplicate_comments(self):
        self.design_issue()
        self.inject_next(["issue", "edit", "10"])
        args = ("submit-design", "10", "--doc", "docs/design/sample.md", "--body", MANUAL)
        failed = self.run_flow(*args)
        self.assertNotEqual(failed.returncode, 0)
        first = self.read_state()["issues"]["10"]["comments"]
        self.assertEqual(len(first), 1)
        completed = self.run_flow(*args)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertEqual(self.read_state()["issues"]["10"]["comments"], first)
        rev = self.design_row("review")["design_version"]
        self.inject_next(["issue", "edit", "10"])
        approve = ("approve-design", "10", "--rev", rev, "--body", "Approved exact version")
        self.assertNotEqual(self.run_flow(*approve).returncode, 0)
        comments = self.read_state()["issues"]["10"]["comments"]
        self.assertEqual(len(comments), 2)
        retried = self.run_flow(*approve)
        self.assertEqual(retried.returncode, 0, retried.stderr)
        self.assertEqual(self.read_state()["issues"]["10"]["comments"], comments)
        self.assertEqual(self.issue_labels(10), ["enhancement", "status:ready-for-rd"])

    def test_changed_document_or_summary_after_partial_submission_gets_new_version(self):
        for change_document in (False, True):
            with self.subTest(change_document=change_document):
                self.design_issue()
                self.inject_next(["issue", "edit", "10"])
                args = ["submit-design", "10", "--doc", "docs/design/sample.md", "--body", MANUAL]
                self.assertNotEqual(self.run_flow(*args).returncode, 0)
                original = self.read_state()["issues"]["10"]["comments"][0]["body"]
                old_rev = re.search(r"rev=([0-9a-f]{12})", original)[1]
                if change_document:
                    (self.tmpdir / "docs/design/sample.md").write_text("# Changed plan\nNew design content.\n")
                else:
                    args[-1] = MANUAL + "\nChanged plan summary"
                retry = self.run_flow(*args)
                self.assertEqual(retry.returncode, 0, retry.stderr)
                new_rev = re.search(r"rev=([0-9a-f]{12})", retry.stdout)[1]
                self.assertNotEqual(old_rev, new_rev)
                self.assertEqual(len(self.read_state()["issues"]["10"]["comments"]), 2)
                self.assertFalse(self.design_row("review")["design_approved"])

    def test_linked_worktree_shares_review_binding_but_rejects_another_thread(self):
        subprocess.run(["git", "-c", "user.email=test@example.org", "-c", "user.name=Test",
                        "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null",
                        "commit", "--allow-empty", "-qm", "Initialize linked worktree test"],
                       cwd=self.tmpdir, check=True)
        with tempfile.TemporaryDirectory(prefix="test-linked-review-") as linked_parent:
            linked = Path(linked_parent) / "work"
            subprocess.run(["git", "worktree", "add", "--detach", "-q", str(linked)],
                           cwd=self.tmpdir, check=True)
            origin = self.tmpdir
            try:
                self.tmpdir = linked
                self.assertEqual(self.run_flow("review-bind").returncode, 0)
                self.thread_id = "other-linked-review"
                self.assertNotEqual(self.run_flow("review-bind").returncode, 0)
                self.assertNotEqual(self.run_flow("review-unbind").returncode, 0)
                self.thread_id = "test-review"
                self.assertEqual(self.run_flow("review-unbind").returncode, 0)
                self.tmpdir = origin
                self.assertNotEqual(self.run_flow("approve-design", "10", "--rev", "000000000000",
                                                "--body", "Unbound").returncode, 0)
                self.assertEqual(self.run_flow("review-bind").returncode, 0)
            finally:
                self.tmpdir = origin
                self.thread_id = "test-review"
                subprocess.run(["git", "worktree", "remove", "--force", str(linked)],
                               cwd=origin, check=True)

    def test_symlink_design_outside_design_directory_is_rejected(self):
        self.design_issue()
        path = self.tmpdir / "docs/design/link.md"
        path.symlink_to(self.tmpdir / "docs/other.md")
        before = self.read_state()
        result = self.run_flow("submit-design", "10", "--doc", "docs/design/link.md",
                               "--autonomous", "--reason", "Existing contract", "--body", "Plan")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(before, self.read_state())

    def test_edited_review_mirror_never_changes_github_or_overwrites_edits(self):
        self.design_issue()
        self.proposal()
        self.inbox()
        mirror = self.tmpdir / "docs/decisions/pending/issue-10.md"
        original = mirror.read_text()
        modified = original + "\nManual review notes, never a GitHub approval.\n"
        mirror.write_text(modified)
        before = self.read_state()
        attempted = self.run_flow("review-inbox", "--json")
        self.assertNotEqual(attempted.returncode, 0)
        self.assertEqual(mirror.read_text(), modified)
        self.assertEqual(before, self.read_state())
        self.assertFalse(self.design_row("review")["design_approved"])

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

        self.assertNotEqual(self.run_flow("release", "33", "--to", "status:design-review").returncode, 0)
        self.assertEqual(self.issue_labels(33), ["enhancement", "status:in-progress"])



    def test_branch_submission_exact_prepare_and_promote(self):
        def git(*args):
            return subprocess.check_output(['git', *args], cwd=self.tmpdir, text=True).strip()
        git('config', 'user.name', 'QA')
        git('config', 'user.email', 'qa@example.org')
        git('config', 'commit.gpgsign', 'false')
        (self.tmpdir / '.git/info/exclude').write_text('/*\n!/docs/\n')
        (self.tmpdir / "scripts").mkdir()
        (self.tmpdir / "scripts/release_manager.py").write_text("manager")
        git('add', '-f', 'docs', 'scripts/release_manager.py')
        git('commit', '-qm', 'baseline')
        git('branch', '-M', 'main')
        remote = self.tmpdir / 'origin.git'
        git('init', '--bare', '-q', str(remote))
        git('remote', 'add', 'origin', str(remote))
        git('push', 'origin', 'main')
        git('checkout', '-qb', 'codex/fix')
        (self.tmpdir / 'docs/design/sample.md').write_text('# New source version\n')
        (self.tmpdir / "source.rs").write_text("fn change() {}")
        git('add', '-f', 'docs/design/sample.md', 'source.rs')
        git('commit', '-qm', 'fix')
        target = git('rev-parse', 'HEAD')
        git('push', 'origin', 'codex/fix')
        self.reset_state({'1': make_issue(1, 'Fix', ['bug', 'status:in-progress'])})
        ready = self.run_flow('ready-for-qa', '1', '--branch', 'codex/fix', '--commit', target,
                              '--body', 'Source tested')
        self.assertEqual(ready.returncode, 0, ready.stderr)
        self.assertIn('risk=normal', self.read_state()['issues']['1']['comments'][-1]['body'])
        token = self.claim_qa(1)
        state = self.read_state()
        ready_comment = state['issues']['1']['comments'][-1]
        revision = hashlib.sha256(f"{ready_comment['id']}:{target}".encode()).hexdigest()[:32]
        state['issues']['1']['comments'].append({'id': 'IC_abandoned_result', 'author': {'login': 'alice'},
            'body': f'<!-- issue-flow: verify-pass commit={"f" * 40} qa={revision} base={target} risk=normal -->\nOld verifier disappeared'})
        self.save_state(state)
        self.expire_qa(1)
        token = self.claim_qa(1)
        self.assertIn('qa-invalidated', self.read_state()['issues']['1']['comments'][-1]['body'])
        self.assertEqual(self.read_state()['issues']['1']['state'], 'OPEN')
        prepared = self.run_flow('qa-prepare', '1', '--claim', token)
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        merged = prepared.stdout.strip()
        returned = self.run_flow('qa-resubmit', '1', '--claim', token, '--body', 'Integration requires RD update')
        self.assertEqual(returned.returncode, 0, returned.stderr)
        self.assertIn('status:reopened', self.issue_labels(1))
        self.assertFalse(any('verify-fail' in c['body'] for c in self.read_state()['issues']['1']['comments']))
        claimed = self.run_flow("claim", "1")
        self.assertEqual(claimed.returncode, 0, claimed.stderr)
        ready = self.run_flow('ready-for-qa', '1', '--branch', 'codex/fix', '--commit', target,
                              '--release-risk', 'normal', '--body', 'RD resubmission')
        self.assertEqual(ready.returncode, 0, ready.stderr)
        token = self.claim_qa(1)
        prepared = self.run_flow('qa-prepare', '1', '--claim', token)
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        merged = prepared.stdout.strip()
        before = git('ls-remote', 'origin', 'refs/heads/main').split()[0]
        dry = self.run_flow('verify-pass', '1', '--claim', token, '--commit', merged,
                            '--release-risk', 'normal', '--body', 'Dry verification', '--dry-run')
        self.assertEqual(dry.returncode, 0, dry.stderr)
        self.assertEqual(git('ls-remote', 'origin', 'refs/heads/main').split()[0], before)
        self.assertEqual(self.read_state()['issues']['1']['state'], 'OPEN')
        passed = self.run_flow('verify-pass', '1', '--claim', token, '--commit', merged,
                               '--body', 'Exact merge independently verified')
        self.assertEqual(passed.returncode, 0, passed.stderr)
        self.assertEqual(git('ls-remote', 'origin', 'refs/heads/main').split()[0], merged)
        report = self.read_state()['issues']['1']['comments'][-1]['body']
        self.assertIn('risk=normal', report)
        self.assertIn('base=', report)
        self.assertEqual(self.read_state()['issues']['1']['state'], 'CLOSED')
        if __package__:
            from .release_gate import inspect_range
        else:
            from release_gate import inspect_range
        gate = inspect_range(self.tmpdir, before, merged, lambda n: self.read_state()["issues"][str(n)], {"alice"})
        self.assertEqual(gate["issues"], [1])
        self.assertEqual(gate["risk"], "normal")
        self.assertFalse(gate["docs_only"])


    def test_bound_review_cannot_close_a_baseline_before_qa(self):
        issue = make_issue(38, "Release (baseline_qa_required)", ["release", "status:needs-human"])
        issue["body"] = f"<!-- qsuite-release: deploy base={'b' * 64} target={'a' * 64} block=- -->\nRisk"
        self.reset_state({"38": issue})
        rev = self.inbox()[0]["review_version"]
        opts = ["38", "--rev", rev, "--body", "I approve this exact deployment"]
        blocked = self.run_flow("approve-release", *opts)
        self.assertNotEqual(blocked.returncode, 0)
        self.assertIn("Independent QA", blocked.stderr)
        self.assertEqual(self.read_state()["issues"]["38"]["state"], "OPEN")
        issue["comments"].append({"id": "QA", "author": issue["author"],
                                  "body": f"<!-- issue-flow: release-baseline-qa rev={rev} -->\nEvidence"})
        self.reset_state({"38": issue})
        result = self.run_flow("approve-release", *opts)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_release_ruling_is_separate_and_requires_human_review(self):
        issue = make_issue(37, "Release decision", ["release", "status:needs-human"])
        issue["body"] = f"<!-- qsuite-release: deploy base={'b' * 64} target={'a' * 64} block=- -->\nRisk"
        self.reset_state({"37": issue})
        rev = self.inbox()[0]["review_version"]
        opts = ["37", "--rev", rev, "--body", "I approve this exact deployment"]
        self.assertNotEqual(self.run_flow("resolve-human", *opts).returncode, 0)
        self.thread_id = "periodic-release-worker"
        self.assertNotEqual(self.run_flow("approve-release", *opts).returncode, 0)
        self.thread_id = "test-review"
        self.assertNotEqual(self.run_flow("approve-release", *opts, "--rev", "f" * 12).returncode, 0)
        self.assertEqual(self.read_state()["issues"]["37"]["state"], "OPEN")
        result = self.run_flow("approve-release", *opts)
        self.assertEqual(result.returncode, 0, result.stderr)
        final = self.read_state()["issues"]["37"]
        self.assertIn(f"release-approved rev={rev}", final["comments"][-1]["body"])
        self.assertEqual(final["state"], "CLOSED")
        self.assertEqual(self.issue_labels(37), ["release"])

    def test_claim_uses_git_common_dir_lock_and_rejects_in_progress(self):
        issue = make_issue(38, "Bug to claim", ["bug", "status:ready-for-rd"])
        self.reset_state({"38": issue})
        subprocess.run(["git", "init", "-q", "-b", "main", str(self.tmpdir)], check=True)
        first = self.run_flow("claim", "38")
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertIn("Claimed #38", first.stdout)
        self.assertTrue((self.tmpdir / ".git" / "gh-issue-flow-claim.lock").is_file())
        second = self.run_flow("claim", "38")
        self.assertNotEqual(second.returncode, 0)
        self.assertIn("already status:in-progress", second.stderr)


class QaPromotionTest(unittest.TestCase):
    def test_exact_integration_publish_and_stale_base_rejection(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("qa_promotion", SCRIPT.with_name("qa_promotion.py"))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            remote, work = root / "origin.git", root / "qa"
            subprocess.run(["git", "init", "--bare", "-q", str(remote)], check=True)
            subprocess.run(["git", "init", "-q", "-b", "main", str(work)], check=True)
            old = Path.cwd()
            os.chdir(work)
            try:
                module.git("config", "user.name", "QA")
                module.git("config", "user.email", "qa@example.org")
                module.git("config", "commit.gpgsign", "false")
                module.git("remote", "add", "origin", str(remote))
                module.git("commit", "--allow-empty", "-qm", "baseline")
                module.git("push", "origin", "main")
                base = module.full("HEAD")
                module.git("checkout", "-qb", "codex/fix")
                Path("change.txt").write_text("fixed")
                module.git("add", "change.txt")
                module.git("commit", "-qm", "fix")
                source = module.full("HEAD")
                module.git("push", "origin", "codex/fix")
                with self.assertRaises(module.PromotionError):
                    module.prepare(12, 'main', base)
                module.git('branch', 'codex/already-main', base)
                module.git('push', 'origin', 'codex/already-main')
                with self.assertRaises(module.PromotionError):
                    module.prepare(12, 'codex/already-main', base)
                module.git('config', 'remote.origin.pushurl', str(root / 'wrong.git'))
                with self.assertRaises(module.PromotionError):
                    module.remote_identity('owner/repo')
                module.git('config', '--unset', 'remote.origin.pushurl')
                merged = module.prepare(12, "codex/fix", source)
                self.assertEqual(module.validate(12, "codex/fix", source, merged), base)
                self.assertEqual(module.git("show", "-s", "--format=%P", merged).split(), [base, source])
                advanced = module.git('commit-tree', module.git('show', '-s', '--format=%T', base),
                                      '-p', base, '-m', 'concurrent QA merge')
                module.git('push', 'origin', advanced + ':refs/heads/main')
                with self.assertRaises(module.PromotionError):
                    module.validate(12, 'codex/fix', source, merged)
                merged = module.prepare(12, 'codex/fix', source)
                module.publish(12, "codex/fix", source, merged)
                module.git('checkout', '--detach', source)
                module.publish(12, "codex/fix", source, merged)
                self.assertEqual(module.fetch(), merged)
                Path("change.txt").write_text("unverified")
                with self.assertRaises(module.PromotionError):
                    module.validate(12, "codex/fix", source, merged)
            finally:
                os.chdir(old)

if __name__ == "__main__":
    unittest.main()
