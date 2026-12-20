import argparse
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

if __package__:
    from . import release_manager as manager
else:
    import release_manager as manager

checks = manager.release_verification


class CandidateTest(unittest.TestCase):
    def git(self, *args):
        return subprocess.check_output(
            ["git", "-C", self.root, *args], text=True, stderr=subprocess.PIPE
        ).strip()

    def add(self, path, body, message="Direct change"):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(body)
        self.git("add", path)
        self.git("commit", "-qm", message)
        return self.git("rev-parse", "HEAD")

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.git("init", "-q")
        self.git("config", "user.email", "test@example.org")
        self.git("config", "user.name", "Test")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "core.hooksPath", "/dev/null")
        self.legacy = self.add("existing.rs", "old\n")
        self.introduction = self.add("scripts/release_manager.py", "manager\n")
        self.base = self.add(
            "scripts/qa-check.sh",
            (
                "set -eu\n"
                'test "$CARGO_TARGET_DIR" = "$CARGO_BUILD_BUILD_DIR"\n'
                'test ! -e "$HOME/.config/qsuite"\n'
                'test -z "${GH_TOKEN:-}${QSUITE_RELEASE_TOKEN:-}${SSH_AUTH_SOCK:-}"\n'
                'test "$1" = guards || test "$1" = web\n'
                "if test -f failure; then exit 29; fi\n"
                "if test -f dirty; then echo mutated > changed; fi\n"
            ),
        )
        self.state = {"sha": self.base[:12], "busy": False, "blocked": False, "image_matches": True}
        self.issues = {}
        self.reviews = []
        self.commits = {}
        self.ci = {}
        self.attempt = 1
        self.checked = []
        self.submissions = manager.submissions
        original = manager.command

        def local(*args, **kw):
            if args[0] != "git":
                self.fail(f"Unexpected external command {args[0]}")
            return original(*args, **kw)

        for name, replacement in {
            "ROOT": self.root,
            "command": local,
            "fetch_main": lambda: self.git("rev-parse", "HEAD"),
            "get_issue": self.issues.__getitem__,
            "trusted_logins": lambda: {"tester"},
            "release_requests": lambda: self.reviews,
            "green_run": self.green,
            "submissions": lambda trusted: self.commits,
        }.items():
            self.enterContext(patch.object(manager, name, replacement))
        self.enterContext(patch.object(manager.release_runtime, "deployed_state", return_value=self.state))

    def green(self, target, *, details=None):
        self.checked.append(target)
        if details is not None:
            details["ci_attempt"] = self.attempt
        run = self.ci.get(target, 1)
        if run == "failure":
            raise manager.FailedCI("CI failed")
        return run

    def verify(self, target, suite=(), base=None):
        args = argparse.Namespace(base=base or self.base, target=target, suite=suite, body_file="unused")
        with patch.object(manager, "read_body", return_value="Checked actual diff and regression scope."):
            return manager.verify_candidate(args)

    def review(self, target, *, approve=False, baseline=False):
        number = 10 + len(self.reviews)
        item = {
            "number": number,
            "title": "Review",
            "author": {"login": "tester"},
            "comments": [],
            "body": manager.key_for("deploy", self.base, target) + "\nScope",
            "state": "CLOSED" if approve else "OPEN",
            "stateReason": "COMPLETED" if approve else None,
        }
        for action, include in (("release-approved", approve), ("release-baseline-qa", baseline)):
            if include:
                item["comments"].append(
                    {
                        "author": item["author"],
                        "body": f"<!-- issue-flow: {action} rev={manager.revision(item)} -->\nEvidence",
                    }
                )
        self.reviews.append(item)
        self.issues[number] = item
        return number

    def test_direct_change_runs_fixed_checks_in_a_clean_detached_tree(self):
        head = self.add("settings.toml", "feature = true\n")
        (self.root / "unrelated").write_text("WIP")
        initial = manager.plan()
        self.assertEqual(initial["status"], "ready")
        self.assertEqual(initial["direct"], [head])
        self.assertEqual(initial["suites"], ["guards"])
        with patch.dict(os.environ, GH_TOKEN="hidden", QSUITE_RELEASE_TOKEN="hidden", SSH_AUTH_SOCK="hidden"):
            verified = self.verify(head, ["web"])
        self.assertEqual(verified["suites"], ["guards", "web"])
        self.assertEqual(manager.plan()["status"], "ready")
        self.assertEqual((self.root / "unrelated").read_text(), "WIP")
        self.assertEqual(self.git("worktree", "list", "--porcelain").count("worktree "), 1)
        self.assertEqual(manager.state_file("verification").stat().st_mode & 0o777, 0o600)
        self.attempt = 2
        self.assertEqual(manager.plan()["status"], "ready")
        self.attempt = 1
        self.ci[head] = 2
        self.assertEqual(manager.plan()["status"], "ready")

    def test_failed_or_dirty_run_is_not_releasable(self):
        failed = self.add("failure", "test failure")
        with self.assertRaises(subprocess.CalledProcessError):
            self.verify(failed)
        self.assertEqual(manager.plan()["status"], "verification_failed")
        with self.assertRaises(ValueError):
            manager.deploy(failed)
        self.git("rm", "failure")
        dirty = self.add("dirty", "modifies working copy")
        with self.assertRaisesRegex(ValueError, "clean detached"):
            self.verify(dirty)
        self.assertEqual(manager.plan()["status"], "verification_failed")
        self.assertFalse((self.root / "changed").exists())
        self.assertEqual(self.git("worktree", "list", "--porcelain").count("worktree "), 1)

    def test_new_target_does_not_inherit_old_manual_verification_failure(self):
        failed = self.add("failure", "test failure")
        with self.assertRaises(subprocess.CalledProcessError):
            self.verify(failed, ["web"])
        self.assertEqual(manager.plan()["status"], "verification_failed")
        self.git("rm", "failure")
        better = self.add("fixed", "repair")
        result = manager.plan()
        self.assertEqual(result["target"], better)
        self.assertEqual(result["status"], "ready")
        self.assertEqual(result["suites"], ["guards"])

    def test_direct_ordinary_merge_inspects_side_including_hidden_failed_source(self):
        self.git("checkout", "-qb", "work")
        source = self.add("lib.rs", "feature\n")
        self.git("checkout", "--detach", self.base)
        self.git("merge", "--no-ff", "-m", "Plain merge", "work")
        candidate = manager.plan()
        self.assertEqual(candidate["status"], "ready")
        self.assertEqual(candidate["suites"], ["rust"])
        self.commits[source] = 91
        invalid = manager.plan()
        self.assertEqual(invalid["status"], "blocked")
        self.assertIn("#91", invalid["reason"])

    def test_direct_refs_cannot_relabel_a_failed_issue(self):
        self.issues[9] = {
            "number": 9,
            "labels": [],
            "comments": [{"author": {"login": "tester"}, "body": "<!-- issue-flow: verify-fail qa=one -->"}],
        }
        bad = self.add("file", "failed change", "updated (#9)")
        self.add("later", "later change")
        plan = manager.plan()
        self.assertEqual((plan["status"], plan["target"]), ("blocked", bad))
        self.assertFalse(self.checked)

    def test_newer_malformed_marker_cannot_use_direct_path_or_lose_older_prefix(self):
        a = self.add("A", "good")
        self.verify(a)
        b = self.add("B", "invalid", "QSuite-QA: not-an-issue")
        c = self.add("C", "later")
        candidate = manager.plan()
        self.assertEqual((candidate["status"], candidate["target"], candidate["head"]), ("ready", a, c))
        self.assertEqual(candidate["deferred"][0]["target"], b)
        self.assertNotIn(c, self.checked)
        with self.assertRaises(ValueError):
            manager.deploy(c)
        self.state.update(busy=True, blocked=True, blocked_target=c)
        with self.assertRaisesRegex(ValueError, "Malformed"):
            manager.plan(pinned=c, previous=self.state["sha"])

    def test_sensitive_middle_commit_does_not_get_skipped_or_block_a(self):
        a = self.add("A", "good")
        b = self.add("crates/data/src/lib.rs", 'let sql = "ALTER TABLE t DROP COLUMN x";')
        c = self.add("C", "later")
        first = manager.plan()
        self.assertEqual((first["status"], first["target"]), ("ready", a))
        self.assertEqual([d["target"] for d in first["deferred"]], [c, b])
        self.state.update(busy=True, blocked=True, blocked_target=a)
        self.assertEqual(manager.plan(pinned=a, previous=self.state["sha"])["target"], a)
        self.state.update(busy=False, blocked=False, sha=a[:12])
        selected = manager.plan()
        self.assertEqual((selected["status"], selected["target"]), ("needs_review", c))
        self.assertEqual(selected["direct"], [b, c])

    def test_ci_failure_and_pending_fall_back_to_latest_green_ancestor(self):
        a = self.add("A", "good")
        b = self.add("B", "no green CI")
        c = self.add("C", "no green CI either")
        self.ci[b] = "failure"
        self.ci[c] = None
        result = manager.plan()
        self.assertEqual((result["status"], result["target"]), ("ready", a))
        self.assertEqual([d["status"] for d in result["deferred"]], ["waiting_ci", "ci_failed"])
        self.ci[a] = "failure"
        self.assertEqual(manager.plan()["status"], "waiting_ci")
        self.state.update(busy=True, blocked=True, blocked_target=c)
        self.assertEqual(manager.plan(pinned=c, previous=self.state["sha"])["status"], "waiting_ci")

    def test_approval_and_verification_do_not_follow_unrelated_changes(self):
        a = self.add("deploy/service", "new image")
        self.assertEqual(manager.plan()["status"], "needs_review")
        self.review(a, approve=True)
        self.assertEqual(manager.plan()["status"], "ready")
        b = self.add("B", "new change")
        result = manager.plan()
        self.assertEqual((result["target"], result["status"], result["full_image"]), (a, "ready", True))
        self.assertEqual(result["deferred"][0]["target"], b)
        self.assertEqual(result["deferred"][0]["status"], "needs_review")
        with self.assertRaises(ValueError):
            self.verify(b)
        self.state["sha"] = a[:12]
        self.assertEqual(manager.plan()["status"], "ready")
        with self.assertRaises(ValueError):
            self.verify(b, base=self.base)

    def test_degraded_never_retries_failed_target_and_selects_newer_fix(self):
        a = self.add("A", "bad")
        self.state.update(
            blocked=True,
            blocked_target=a,
            block_id="d" * 32,
            mode="degraded",
            failures=1,
            image_matches=False,
            image_id_matches=True,
        )
        degraded = manager.plan()
        self.assertEqual(degraded["status"], "degraded")
        self.assertEqual(degraded["target"], a)
        self.assertTrue(degraded["auto_heal_allowed"])
        with self.assertRaises(ValueError):
            manager.deploy(a)
        b = self.add("B", "fix")
        heal = manager.plan()
        self.assertEqual((heal["status"], heal["target"]), ("ready", b))
        self.assertTrue(heal["auto_heal"])
        self.assertEqual(heal["recovering_from"], a)
        self.assertEqual(heal["prior_failures"], 1)

    def test_earlier_approval_does_not_survive_a_change_to_the_production_baseline(self):
        a = self.add("A", "new")
        b = self.add("B", "risk noticed by manager")
        self.review(b, approve=True)
        self.state["sha"] = a[:12]
        result = manager.plan()
        self.assertEqual(result["target"], b)
        self.assertEqual(result["status"], "needs_review")
        self.assertIsNone(result["review"])

    def test_manual_escalation_cannot_be_lost_on_another_push(self):
        a = self.add("A", "needs a decision")
        self.review(a)
        b = self.add("B", "another change")
        self.assertEqual(manager.plan()["status"], "needs_review")
        self.assertEqual(manager.plan()["target"], b)

    def test_bootstrap_is_bounded_even_if_main_has_advanced(self):
        self.base = self.legacy
        self.state["sha"] = self.legacy[:12]
        head = self.add("direct", "new")
        first = manager.plan()
        self.assertEqual(first["status"], "baseline_qa_required")
        self.assertEqual(first["target"], self.introduction)
        self.assertEqual(first["legacy"], [self.introduction])
        self.review(self.introduction, approve=True, baseline=True)
        self.assertEqual(manager.plan()["status"], "ready")
        self.state["sha"] = self.introduction[:12]
        self.assertEqual(manager.plan()["target"], head)
        self.assertFalse(manager.plan()["legacy"])

    def test_docs_and_empty_commits_need_no_verification(self):
        self.add("docs/guide.md", "Documentation")
        self.git("commit", "--allow-empty", "-qm", "Empty")
        self.assertEqual(manager.plan()["status"], "docs_only")
        self.assertFalse(self.checked)

    def test_verification_suites_cover_mixed_changes_and_reject_command_input(self):
        self.assertEqual(
            checks.required(["web/file.tsx", "lib.rs", "tools/jq_reconcile/a.py", "other"]),
            ["guards", "reconcile", "rust", "web"],
        )
        with self.assertRaises(ValueError):
            list(checks.commands(["; fake"]))
        joint_build = [
            "cargo",
            "build",
            "--locked",
            "--bin",
            "qsuited",
            "--bin",
            "qworker",
            "--bin",
            "qdata",
            "--bin",
            "qsuite",
        ]
        for suites in (["reconcile"], ["reconcile", "web", "rust"]):
            commands = list(checks.commands(suites))
            self.assertEqual(commands[-2], joint_build)
            self.assertEqual(commands[-1], ["bash", "scripts/qa-check.sh", "reconcile"])
            if "rust" in suites:
                self.assertLess(
                    commands.index(["bash", "scripts/qa-check.sh", "rust"]), commands.index(joint_build)
                )

    def test_trusted_qa_sources_are_found_across_pages(self):
        marker = f"<!-- issue-flow: ready-for-qa commit={self.base} branch=rd risk=normal -->"
        row = {"user": {"login": "tester"}, "issue_url": "issues/13", "body": marker}
        with patch.object(manager, "gh_json", return_value=[[dict(row, user={"login": "untrusted"})], [row]]):
            result = self.submissions({"tester"})
        self.assertEqual(result, {self.base: 13})
        with patch.object(manager, "gh_json", return_value=[]), self.assertRaises(ValueError):
            self.submissions({"tester"})
