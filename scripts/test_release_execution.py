import contextlib
import copy
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

try:
    from . import release_manager as manager
except ImportError:
    import release_manager as manager


class ReleaseExecutionTest(unittest.TestCase):
    target = "a" * 64
    previous = "b" * 12

    def good(self, ready=True, severity="ok"):
        return {"ready": ready, "severity": severity, "findings": [], "elapsed_secs": 0}

    @contextlib.contextmanager
    def harness(self):
        records = {}
        release = Mock()
        candidate = {"status": "ready", "target": self.target, "deployed": self.previous, "full_image": False}

        @contextlib.contextmanager
        def lock(previous, target, *, allow_heal=False):
            self.assertEqual((previous, target), (self.previous, self.target))
            self.lock_calls.append(allow_heal)
            yield release

        @contextlib.contextmanager
        def tree(target):
            self.assertEqual(target, self.target)
            yield Path("/isolated/candidate")

        def save(name, payload):
            records[name] = copy.deepcopy(payload)

        def deployment(*args, **kwargs):
            records["staged"] = {"target": self.target, "before": {"active": [{"task_id": 7}]}}

        release.deploy.side_effect = deployment
        self.lock_calls = []
        release.block.return_value = {
            "blocked": True,
            "mode": "degraded",
            "failures": 1,
            "block_id": "1" * 32,
        }
        with contextlib.ExitStack() as stack:
            self.plan = stack.enter_context(patch.object(manager, "plan", return_value=candidate))
            self.observe = stack.enter_context(
                patch.object(manager, "observe", return_value={"status": "no_history"})
            )
            self.snapshot = stack.enter_context(
                patch.object(manager, "snapshot_before", return_value={"active": [{"task_id": 7}]})
            )
            self.followup = stack.enter_context(patch.object(manager, "followup", return_value=self.good()))
            stack.enter_context(patch.object(manager, "checkout", side_effect=tree))
            stack.enter_context(patch.object(manager.release_runtime, "release_lock", side_effect=lock))
            stack.enter_context(patch.object(manager, "save", side_effect=save))
            stack.enter_context(patch.object(manager, "load", side_effect=lambda key: records.get(key)))
            self.clock = stack.enter_context(patch.object(manager.time, "monotonic", side_effect=[0, 121]))
            stack.enter_context(patch.object(manager.time, "sleep"))
            yield release, records, candidate

    def test_ineligible_or_changed_candidate_never_deploys(self):
        for status in ("needs_review", "waiting_ci", "baseline_qa_required", "paused"):
            with self.harness() as (release, _records, candidate):
                candidate["status"] = status
                with self.assertRaises(ValueError):
                    manager.deploy(self.target)
                release.deploy.assert_not_called()
        with self.harness() as (release, _records, candidate):
            with self.assertRaises(ValueError):
                manager.deploy("c" * 64)
            release.deploy.assert_not_called()

    def test_ordinary_running_task_does_not_block_and_next_version_is_checked(self):
        with self.harness() as (release, records, candidate):
            self.plan.side_effect = [candidate, {"status": "ready", "target": "c" * 64}]
            result = manager.deploy(self.target)
            self.assertEqual(result["status"], "released")
            self.assertFalse(result["healed"])
            self.assertEqual(result["next"]["target"], "c" * 64)
            self.assertEqual(self.lock_calls, [False])
            release.complete.assert_called_once()
            self.snapshot.assert_called_once_with(self.previous, allow_degraded=False)
            self.assertEqual(records["current"]["before"]["active"], [{"task_id": 7}])
            self.assertEqual(records["current"]["prior_failures"], 0)

    def test_preflight_or_fresh_snapshot_failure_keeps_candidate_unreleased(self):
        with self.harness() as (release, _records, _candidate):
            self.snapshot.side_effect = ValueError("baseline changed")
            with self.assertRaises(ValueError):
                manager.deploy(self.target)
            release.deploy.assert_not_called()
        with self.harness() as (release, _records, _candidate):
            release.deploy.side_effect = None
            with self.assertRaises(RuntimeError):
                manager.deploy(self.target)
            release.complete.assert_not_called()

    def test_timeout_and_critical_recovery_degrade_then_pause_on_second_failure(self):
        for report in (self.good(False, "observing"), self.good(False, "critical")):
            with self.harness() as (release, _records, _candidate):
                self.followup.return_value = report
                result = manager.deploy(self.target)
                self.assertEqual(result["status"], "degraded")
                self.assertEqual(result["failures"], 1)
                self.assertTrue(result["auto_heal_allowed"])
                release.block.assert_called_once_with("recovery")
                release.complete.assert_not_called()
        with self.harness() as (release, _records, candidate):
            candidate.update(auto_heal=True, prior_failures=1)
            self.observe.return_value = {"status": "degraded", "failures": 1, "target": "d" * 64}
            release.block.return_value = {
                "blocked": True,
                "mode": "paused",
                "failures": 2,
                "block_id": "2" * 32,
            }
            self.followup.return_value = self.good(False, "critical")
            result = manager.deploy(self.target)
            self.assertEqual(result["status"], "paused")
            self.assertEqual(result["failures"], 2)
            self.assertFalse(result["auto_heal_allowed"])
            self.assertEqual(self.lock_calls, [True])
            self.snapshot.assert_called_once_with(self.previous, allow_degraded=True)
            self.assertIn("previous_incident", result)

    def test_auto_heal_success_clears_block_and_records_prior_failure(self):
        with self.harness() as (release, records, candidate):
            candidate.update(auto_heal=True, prior_failures=1)
            self.observe.return_value = {"status": "degraded", "failures": 1, "target": "d" * 64}
            result = manager.deploy(self.target)
            self.assertEqual(result["status"], "released")
            self.assertTrue(result["healed"])
            self.assertEqual(result["previous_incident"]["status"], "degraded")
            self.assertEqual(records["current"]["prior_failures"], 1)
            release.complete.assert_called_once()

    def test_deploy_observes_before_planning(self):
        with self.harness() as (release, _records, _candidate):
            order = []
            self.observe.side_effect = lambda enforce=False: (order.append("observe"), {"status": "paused"})[1]
            self.plan.side_effect = lambda: (order.append("plan"), {"status": "ready"})[1]
            with self.assertRaises(RuntimeError):
                manager.deploy(self.target)
            self.assertEqual(order, ["observe"])
            release.deploy.assert_not_called()

    def test_nonready_at_ninety_seconds_continues_until_ready(self):
        with self.harness() as (release, _records, _candidate):
            self.clock.side_effect = [0, 90]
            self.followup.side_effect = [self.good(False, "observing"), self.good()]
            self.assertEqual(manager.deploy(self.target)["status"], "released")
            release.complete.assert_called_once()
            release.block.assert_not_called()

    def test_collection_exception_does_not_complete_deployment(self):
        with self.harness() as (release, records, _candidate):
            self.followup.side_effect = OSError("collector unavailable")
            with self.assertRaises(OSError):
                manager.deploy(self.target)
            release.complete.assert_not_called()
            self.assertEqual(records["current"]["target"], self.target)

    def test_recheck_refreshes_pre_switch_snapshot_only_when_eligible(self):
        with (
            patch.object(manager, "plan", return_value={"status": "ready", "target": self.target}) as plan,
            patch.object(manager, "snapshot_before", return_value={"active": [7]}) as snapshot,
            patch.object(manager, "save") as save,
        ):
            manager.recheck(self.target, self.previous)
            plan.assert_called_once_with(pinned=self.target, previous=self.previous)
            snapshot.assert_called_once_with(self.previous, allow_degraded=False)
            save.assert_called_once_with("staged", {"target": self.target, "before": {"active": [7]}})
            plan.return_value = {"status": "waiting_ci", "target": self.target}
            with self.assertRaises(ValueError):
                manager.recheck(self.target, self.previous)
            self.assertEqual(snapshot.call_count, 1)

    def test_resume_requires_exact_approved_block_and_fresh_snapshot(self):
        approved = {
            "status": "resume_ready",
            "base": "b" * 64,
            "target": self.target,
            "block_id": "f" * 32,
            "deployed": self.previous,
            "review": 42,
            "image_matches": True,
        }
        with (
            patch.object(manager, "plan", return_value=approved),
            patch.object(manager, "snapshot_before") as snapshot,
            patch.object(manager.release_runtime, "clear_block", return_value={"ok": True, "mode": "ok"}) as clear,
            patch.object(manager, "save") as save,
        ):
            with self.assertRaises(ValueError):
                manager.resume(self.target, "e" * 32)
            clear.assert_not_called()
            res = manager.resume(self.target, "f" * 32)
            self.assertEqual(res["mode"], "ok")
            snapshot.assert_called_once_with(self.previous, allow_degraded=False)
            clear.assert_called_once_with(self.target, "f" * 32)
            self.assertEqual(save.call_args.args[1]["target"], "b" * 64)
            self.assertEqual(save.call_args.args[1]["acknowledged_block"], "f" * 32)
            self.assertEqual(save.call_args.args[1]["prior_failures"], 0)

    def test_observe_runs_without_new_candidate_and_enforces_critical_timeout(self):
        record = {"target": self.target, "prior_failures": 0}
        state = {"busy": False, "blocked": False, "sha": self.target[:12], "image_matches": True}
        with (
            patch.object(manager, "load", return_value=record),
            patch.object(manager.release_runtime, "deployed_state", return_value=state),
            patch.object(
                manager, "followup", return_value=dict(self.good(False, "observing"), elapsed_secs=121)
            ),
            patch.object(manager, "save") as save,
            patch.object(manager.release_runtime, "pause_current", return_value={"block_id": "a" * 32}) as pause,
            patch.object(manager, "plan", side_effect=AssertionError("should not select a candidate")),
        ):
            result = manager.observe(enforce=True)
            self.assertEqual(result["severity"], "critical")
            self.assertEqual(result["status"], "degraded")
            self.assertEqual(result["failures"], 1)
            self.assertTrue(result["auto_heal_allowed"])
            pause.assert_called_once_with(self.target, failures=1)
            save.assert_called_once()
        record_after_heal = {"target": self.target, "prior_failures": 1}
        with (
            patch.object(manager, "load", return_value=record_after_heal),
            patch.object(manager.release_runtime, "deployed_state", return_value=state),
            patch.object(
                manager, "followup", return_value=dict(self.good(False, "observing"), elapsed_secs=121)
            ),
            patch.object(manager, "save"),
            patch.object(manager.release_runtime, "pause_current", return_value={"block_id": "b" * 32}) as pause,
        ):
            result = manager.observe(enforce=True)
            self.assertEqual(result["status"], "paused")
            self.assertEqual(result["failures"], 2)
            self.assertFalse(result["auto_heal_allowed"])
            pause.assert_called_once_with(self.target, failures=2)

    def test_checkout_is_pinned_and_cleanup_runs_on_exception(self):
        with tempfile.TemporaryDirectory() as temp:
            repo = Path(temp) / "repo"
            repo.mkdir()
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            subprocess.run(
                [
                    "git",
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.org",
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "core.hooksPath=/dev/null",
                    "commit",
                    "--allow-empty",
                    "-qm",
                    "base",
                ],
                cwd=repo,
                check=True,
            )
            sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
            with patch.object(manager, "ROOT", repo):
                with self.assertRaisesRegex(RuntimeError, "test failure"), manager.checkout(sha) as tree:
                    self.assertTrue(tree.is_dir())
                    self.assertEqual(
                        subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=tree, text=True).strip(),
                        sha,
                    )
                    raise RuntimeError("test failure")
                self.assertFalse(tree.exists())
                listing = subprocess.check_output(
                    ["git", "worktree", "list", "--porcelain"], cwd=repo, text=True
                )
                self.assertEqual(listing.count("worktree "), 1)


if __name__ == "__main__":
    unittest.main()
