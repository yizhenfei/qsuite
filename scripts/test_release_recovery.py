import copy
import json
import plistlib
import subprocess
import unittest
from itertools import pairwise
from pathlib import Path
from unittest.mock import patch

if __package__:
    from . import release_recovery as recovery
    from .sre_probe import STAGES, safe_enum
    from .test_sre_probe import PHASES
else:
    import release_recovery as recovery
    from sre_probe import STAGES, safe_enum
    from test_sre_probe import PHASES


def task(**changes):
    value = {
        "task_id": 1,
        "status": "running",
        "kind": "backtest",
        "run_epoch": 1,
        "stage": "执行",
        "progress_unit": "交易日",
        "progress_done": 10,
        "progress_total": 100,
        "commit_seq": 3,
        "wait_reason": None,
    }
    return dict(value, **changes)


def snap(*tasks, workers=True):
    return {
        "now": 1000,
        "host": {"health": True, "running": True, "started_at": "a"},
        "active": list(tasks),
        "failed": [],
        "completed": [],
        "coverage": {"gaps": []},
        "workers": [{"active_task_ids": [1]}] if workers else [],
    }


class RecoveryTest(unittest.TestCase):
    def test_cross_stage_reset_is_not_a_restart(self):
        for kind, phases in PHASES.items():
            for previous, current in pairwise(phases):
                with self.subTest(kind=kind, stage=current):
                    before = snap(task(kind=kind, stage=safe_enum(previous, STAGES)))
                    after = snap(
                        task(
                            kind=kind,
                            stage=safe_enum(current, STAGES),
                            run_epoch=2,
                            progress_done=0,
                        )
                    )
                    result = recovery.evaluate(before, after, elapsed=300)
                    self.assertEqual(result["severity"], "ok", result)
                    self.assertEqual(result["pending_task_ids"], [])

    def test_native_stop_timeouts_cover_grace_and_teardown(self):
        deploy = Path(__file__).resolve().parents[1] / "deploy"
        launch = plistlib.loads((deploy / "com.qsuite.qsuited.plist").read_bytes())
        self.assertEqual(launch["ExitTimeOut"], 330)
        self.assertIn(
            "TimeoutStopSec=330", (deploy / "qsuited.service").read_text().splitlines()
        )

    def test_active_tasks_do_not_block_release(self):
        before = snap(task())
        result = recovery.evaluate(before, copy.deepcopy(before), elapsed=10)
        self.assertTrue(result["ready"])
        self.assertEqual(result["severity"], "observing")
        self.assertEqual(result["pending_task_ids"], [1])
        self.assertEqual(
            recovery.evaluate(snap(workers=False), snap(workers=False), elapsed=0)["severity"], "ok"
        )

    def test_workers_observation_is_required_only_for_work_depending_on_workers(self):
        for tasks, ready in (
            ([], True),
            ([task(wait_reason="provider")], True),
            ([task(wait_reason="worker")], False),
            ([task(wait_reason="waiting_for_workers")], False),
            ([task()], False),
        ):
            with self.subTest(tasks=tasks):
                sample = snap(*tasks, workers=False)
                sample["coverage"]["gaps"] = ["workers_unavailable"]
                self.assertEqual(recovery.evaluate(sample, sample, elapsed=10)["ready"], ready)

    def test_progress_and_legitimate_terminal_control(self):
        before = snap(task())
        after = snap(task(progress_done=20))
        self.assertEqual(recovery.evaluate(before, after, elapsed=300)["severity"], "ok")
        for original, final in (("running", "completed"), ("pausing", "paused"), ("cancelling", "cancelled")):
            with self.subTest(status=final):
                before = snap(task(status=original))
                after = snap(workers=False)
                after["tracked"] = [task(status=final)]
                after["tracked_checked"] = [1]
                result = recovery.evaluate(before, after, elapsed=400)
                self.assertTrue(result["ready"])
                self.assertFalse(result["pending_task_ids"])

    def test_missing_and_failed_tasks_have_evidence(self):
        before = snap(task())
        after = snap(workers=False)
        self.assertEqual(recovery.evaluate(before, after, elapsed=300)["severity"], "observing")
        after["tracked_checked"] = [1]
        result = recovery.evaluate(before, after, elapsed=300)
        self.assertEqual(result["severity"], "warning")
        self.assertEqual(result["affected_task_ids"], [1])
        after["failed"] = [task(status="failed", error_kind="memory")]
        self.assertEqual(
            recovery.evaluate(before, after, elapsed=300)["findings"][0]["code"], "task_recovery_failed"
        )

    def test_sample_gap_never_implies_task_loss(self):
        after = snap(workers=False)
        after["coverage"]["gaps"] = ["database_unavailable"]
        after["tracked_checked"] = [1]
        result = recovery.evaluate(snap(task()), after, elapsed=1200)
        self.assertFalse(result["ready"])
        self.assertNotIn("task_missing", [f["code"] for f in result["findings"]])

    def test_checkpoint_rollback_and_long_wait_are_not_completion(self):
        result = recovery.evaluate(snap(task()), snap(task(commit_seq=2)), elapsed=10)
        self.assertTrue(result["ready"])
        self.assertIn("checkpoint_regressed", [f["code"] for f in result["findings"]])
        result = recovery.evaluate(snap(task()), snap(task(wait_reason="provider")), elapsed=1200)
        self.assertIn("recovery_waiting", [f["code"] for f in result["findings"]])
        self.assertNotIn("task_recovery_failed", [f["code"] for f in result["findings"]])
        result = recovery.evaluate(snap(task()), snap(task(run_epoch=2, progress_done=0)), elapsed=100)
        self.assertIn("task_restarted_from_zero", [f["code"] for f in result["findings"]])

    def test_single_task_alert_needs_triage_and_system_alert_stops_releases(self):
        sample = snap(task())
        alert = {"severity": "critical", "target_kind": "task", "target_id": 1, "reason": "task_stalled"}
        sample["alerts"] = {"active": [alert]}
        report = recovery.evaluate(snap(task()), sample, elapsed=60)
        self.assertTrue(report["ready"])
        self.assertEqual(report["severity"], "warning")
        self.assertEqual(report["affected_task_ids"], [1])
        alert.update(target_kind="autoscaler", target_id=None, reason="cloud_op_failed")
        self.assertFalse(recovery.evaluate(snap(task()), sample, elapsed=60)["ready"])

    def test_service_workers_and_systemic_failures_pause(self):
        before = snap(task(), task(task_id=2))
        after = snap(workers=False)
        after["failed"] = [task(status="failed"), task(task_id=2, status="failed")]
        result = recovery.evaluate(before, after, elapsed=120)
        self.assertEqual(result["severity"], "critical")
        self.assertFalse(result["ready"])
        after = snap(task(), workers=False)
        self.assertTrue(recovery.evaluate(snap(task()), after, elapsed=100)["ready"])
        self.assertEqual(recovery.evaluate(snap(task()), after, elapsed=600)["severity"], "warning")
        after = snap()
        after["host"]["health"] = False
        self.assertEqual(recovery.evaluate(snap(), after, elapsed=120)["severity"], "critical")

    def test_baseline_is_small_private_and_json_serializable(self):
        before = snap(task(secret="DO_NOT_KEEP", title="PRIVATE"))
        before["host"]["address"] = "PRIVATE"
        result = recovery.baseline(before)
        self.assertNotIn("PRIVATE", json.dumps(result))
        self.assertNotIn("DO_NOT_KEEP", json.dumps(result))
        self.assertTrue(recovery.evaluate(result, snap(task(progress_done=20)), elapsed=100)["ready"])

    def test_benign_coverage_gaps_and_cold_start_do_not_block(self):
        before = snap(task())
        after = snap(task(status="queued", run_epoch=2), workers=False)
        after["coverage"]["gaps"] = [
            "minute_coverage_incomplete",
            "scheduler_parallelism_unknown",
            "autoscaler_events_truncated",
        ]
        result = recovery.evaluate(before, after, elapsed=90)
        self.assertTrue(result["ready"])
        self.assertIn(1, result["pending_task_ids"])
        for gap in ("database_unavailable", "workers_unavailable", "health_unavailable"):
            after["coverage"]["gaps"] = [gap]
            self.assertFalse(recovery.evaluate(before, after, elapsed=90)["ready"])

    def test_baseline_discards_bulk_history_and_missing_start_is_allowed(self):
        data = snap(task())
        data["completed"] = [task(task_id=i, status="completed", title="PRIVATE") for i in range(1000)]
        data["failed"] = data["completed"]
        compressed = recovery.baseline(data)
        self.assertLess(len(json.dumps(compressed)), 1500)
        after = snap(task(progress_done=20))
        after["host"]["started_at"] = None
        self.assertTrue(recovery.evaluate(compressed, after, elapsed=10)["ready"])

    def test_snapshot_looks_up_missing_terminal_tasks_without_token_or_raw_error(self):
        data = snap(workers=False)
        response = subprocess.CompletedProcess([], 0, '[{"task_id":1,"status":"paused"}]', "")
        with (
            patch.object(recovery.sre_inspect, "production", return_value=data),
            patch.object(recovery.subprocess, "run", return_value=response) as run,
        ):
            result = recovery.snapshot([1])
        self.assertEqual(result["tracked_checked"], [1])
        self.assertEqual(result["tracked"][0]["status"], "paused")
        self.assertNotIn("1]", json.dumps(run.call_args.args))
        failure = subprocess.TimeoutExpired(["SECRET"], 1)
        with (
            patch.object(recovery.sre_inspect, "production", return_value=snap(workers=False)),
            patch.object(recovery.subprocess, "run", side_effect=failure),
        ):
            result = recovery.snapshot([1])
        self.assertIn("tracked_tasks_unavailable", result["coverage"]["gaps"])
        self.assertNotIn("SECRET", json.dumps(result))


if __name__ == "__main__":
    unittest.main()
