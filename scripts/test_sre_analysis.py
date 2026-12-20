import copy
import unittest

try:
    from .sre_inspect import analyze
except ImportError:
    from sre_inspect import analyze


class SreAnalysisTest(unittest.TestCase):
    now = 1800000000

    def task(self, **changes):
        result = {
            "task_id": 1,
            "kind": "backtest",
            "strategy_build_id": 1,
            "binding_group": 0,
            "run_epoch": 1,
            "status": "running",
            "stage": "执行",
            "wait_reason": None,
            "progress_done": 5,
            "progress_total": 100,
            "progress_unit": "交易日",
            "commit_seq": 1,
            "started_at": self.now - 300,
            "created_at": self.now - 300,
            "updated_at": self.now,
            "checkpoint_at": self.now - 300,
            "total_wall_ms": 0,
            "total_core_secs": 0,
        }
        result.update(changes)
        return result

    def snapshot(self, offset=0, **changes):
        result = {
            "now": self.now + offset,
            "active": [self.task(updated_at=self.now + offset)],
            "failed": [],
            "completed": [],
            "metrics": [],
            "alerts": {},
            "autoscaler": [],
            "cloud_ops": [],
            "coverage": {"gaps": []},
            "host": {},
            "workers": [],
            "scheduler": {},
        }
        result.update(changes)
        return result

    def codes(self, report):
        return {finding["code"] for finding in report["findings"]}

    def sequence(self, snapshots):
        state = {}
        reports = []
        for snapshot in snapshots:
            report, state = analyze(snapshot, state)
            reports.append(report)
        return reports, state

    def test_stall_requires_twenty_minutes_of_business_inactivity(self):
        reports, _ = self.sequence([self.snapshot(t) for t in (0, 600, 1200)])
        self.assertNotIn("no_progress", self.codes(reports[0]))
        self.assertNotIn("no_progress", self.codes(reports[1]))
        self.assertIn("no_progress", self.codes(reports[2]))

    def test_context_changes_restart_observation(self):
        for change in (
            {"run_epoch": 2},
            {"progress_done": 3},
            {"stage": "归档"},
            {"commit_seq": 2},
            {"wait_reason": "memory"},
        ):
            with self.subTest(change=change):
                reports, _ = self.sequence(
                    [self.snapshot(), self.snapshot(600), self.snapshot(1200, active=[self.task(**change)])]
                )
                self.assertNotIn("no_progress", self.codes(reports[-1]))
                self.assertNotIn("long_wait", self.codes(reports[-1]))
        reports, _ = self.sequence([self.snapshot(), self.snapshot(1000), self.snapshot(1600)])
        self.assertNotIn("no_progress", self.codes(reports[-1]))
        reports, _ = self.sequence(
            [
                self.snapshot(host={"started_at": self.now - 50}),
                self.snapshot(600, host={"started_at": self.now - 50}),
                self.snapshot(1200, host={"started_at": self.now + 1000}),
            ]
        )
        self.assertNotIn("no_progress", self.codes(reports[-1]))

    def test_provider_wait_is_not_misclassified_as_stall(self):
        reports, _ = self.sequence(
            [self.snapshot(t, active=[self.task(wait_reason="provider")]) for t in (0, 600, 1200)]
        )
        self.assertIn("long_wait", self.codes(reports[-1]))
        self.assertNotIn("no_progress", self.codes(reports[-1]))

    def test_failed_task_is_reported_once_per_run(self):
        failed = self.task(status="failed", finished_at=self.now, error_kind="timeout")
        reports, state = self.sequence([self.snapshot(t, active=[], failed=[failed]) for t in (0, 600)])
        self.assertIn("task_failed", self.codes(reports[0]))
        self.assertNotIn("task_failed", self.codes(reports[1]))
        changed = dict(failed, run_epoch=2)
        report, _ = analyze(self.snapshot(1200, active=[], failed=[changed]), state)
        self.assertIn("task_failed", self.codes(report))

    def test_slow_completed_task_needs_five_comparable_prior_samples(self):
        completed = [
            self.task(
                task_id=i,
                status="completed",
                progress_done=100,
                started_at=self.now - 7000 + i * 300,
                finished_at=self.now - 6900 + i * 300,
                total_wall_ms=100000,
            )
            for i in range(2, 7)
        ]
        slow = self.task(
            task_id=9,
            status="completed",
            progress_done=100,
            started_at=self.now - 350,
            finished_at=self.now - 50,
            total_wall_ms=300000,
        )
        report, _ = analyze(self.snapshot(active=[], completed=completed + [slow]), {})
        self.assertIn("slow_task", self.codes(report))
        report, _ = analyze(self.snapshot(active=[], completed=completed[:4] + [slow]), {})
        self.assertNotIn("slow_task", self.codes(report))

    def test_legacy_binding_gap_and_separate_slow_groups(self):
        completed = [
            self.task(
                task_id=group * 10 + i,
                status="completed",
                binding_group=group,
                progress_done=100,
                finished_at=self.now - (6 - i) * 500,
                total_wall_ms=300000 if i == 6 else 100000,
            )
            for group in (1, 2)
            for i in range(1, 7)
        ]
        report, _ = analyze(self.snapshot(active=[], completed=completed), {})
        self.assertEqual([(f["samples"], f["count"]) for f in report["findings"]], [(5, 1)] * 2)
        for task in completed:
            task.pop("binding_group")
        report, _ = analyze(self.snapshot(active=[], completed=completed), {})
        self.assertEqual(report["findings"], [])
        self.assertEqual(report["coverage"]["backtest_binding_unknown"], 12)
        for task in completed:
            task["kind"] = "combine"
        report, _ = analyze(self.snapshot(active=[], completed=completed), {})
        self.assertEqual(report["findings"][0]["count"], 2)

    def low_sample(self, offset=0, **changes):
        snapshot = self.snapshot(offset)
        snapshot["scheduler"] = {
            "unassigned": 1000,
            "worker_queued": 0,
            "available_threads": 8,
            "parallelism": 8,
            "memory_wait_core_secs": 0,
            "forecast_core_secs": 0,
        }
        snapshot["metrics"] = [
            {
                "bucket_utc": (self.now + offset) // 60 * 60 - i * 60,
                "sample_secs": 60,
                "nodes": 1,
                "capacity_thread_secs": 600,
                "busy_thread_secs": 60,
                "memory_wait_ms": 0,
            }
            for i in range(1, 21)
        ]
        snapshot.update(changes)
        return snapshot

    def test_low_utilization_needs_sustained_real_parallel_backlog(self):
        reports, _ = self.sequence([self.low_sample(t) for t in (0, 600, 1200)])
        self.assertNotIn("low_utilization", self.codes(reports[0]))
        self.assertNotIn("low_utilization", self.codes(reports[1]))
        self.assertIn("low_utilization", self.codes(reports[-1]))
        for changes in (
            {"unassigned": 0, "forecast_core_secs": 1000},
            {"parallelism": 1},
            {"memory_wait_core_secs": 1000},
        ):
            with self.subTest(changes=changes):
                samples = [self.low_sample(t) for t in (0, 600, 1200)]
                for sample in samples:
                    sample["scheduler"].update(changes)
                reports, _ = self.sequence(samples)
                self.assertNotIn("low_utilization", self.codes(reports[-1]))
        samples = [self.low_sample(t) for t in (0, 600, 1200)]
        for sample in samples:
            sample["metrics"].pop()
        reports, _ = self.sequence(samples)
        self.assertNotIn("low_utilization", self.codes(reports[-1]))

    def test_incomplete_sample_does_not_imply_recovery(self):
        reports, _ = self.sequence(
            [
                self.snapshot(host={"disk_free_ratio": 0.04}),
                self.snapshot(600, coverage={"gaps": ["disk_unavailable"]}),
                self.snapshot(1200, host={"disk_free_ratio": 0.5}),
            ]
        )
        self.assertEqual(reports[1]["recovered"], [])
        self.assertIn("low_disk_free_ratio", reports[2]["recovered"])

    def test_related_failures_grouped_and_retry_chain_detected(self):
        tasks = [
            self.task(
                task_id=i + 2,
                source_task_id=i + 1,
                status="failed",
                error_kind="memory",
                finished_at=self.now - 30,
            )
            for i in range(3)
        ]
        report, _ = self.sequence([self.snapshot(active=[], failed=tasks)])
        self.assertEqual(self.codes(report[0]), {"task_failed", "repeated_retry"})
        self.assertEqual(next(f["count"] for f in report[0]["findings"] if f["code"] == "task_failed"), 3)

    def test_running_alarm_not_restored_by_failure_or_skipped_sample(self):
        samples = [self.snapshot(i) for i in (0, 600, 1200)]
        reports, _ = self.sequence(
            [
                *samples,
                self.snapshot(
                    1800, active=[], failed=[self.task(status="failed", finished_at=self.now + 1800)]
                ),
            ]
        )
        self.assertFalse(reports[-1]["recovered"])
        reports, _ = self.sequence([*samples, self.snapshot(1800, active=[self.task(progress_done=9)])])
        self.assertTrue(reports[-1]["recovered"])
        self.assertFalse(reports[1]["summary"]["hour"]["due"])

    def test_worsening_critical_and_clock_windows(self):
        first = self.snapshot(host={"disk_free_ratio": 0.08})
        second = self.snapshot(600, host={"disk_free_ratio": 0.03})
        reports, state = self.sequence([first, second])
        self.assertEqual(reports[1]["findings"][0]["change"], "worsening")
        self.assertTrue(reports[0]["summary"]["day"]["due"])
        self.assertFalse(reports[1]["summary"]["day"]["due"])
        self.assertTrue(analyze(self.snapshot(86400), state)[0]["summary"]["day"]["due"])

    def test_baseline_excludes_other_strategy_builds_and_restored_runs(self):
        peers = [
            self.task(
                task_id=i,
                status="completed",
                progress_done=100,
                finished_at=self.now - (10 + i) * 100,
                strategy_build_id=2,
                total_wall_ms=100000,
            )
            for i in range(2, 7)
        ]
        current = self.task(
            task_id=20,
            status="completed",
            strategy_build_id=3,
            progress_done=100,
            finished_at=self.now,
            total_wall_ms=600000,
        )
        report, _ = analyze(self.snapshot(active=[], completed=peers + [current]), {})
        self.assertNotIn("slow_task", self.codes(report))
        current.update(strategy_build_id=2, run_epoch=2)
        report, _ = analyze(self.snapshot(active=[], completed=peers + [current]), {})
        self.assertNotIn("slow_task", self.codes(report))
        running = self.task(task_id=30, strategy_build_id=2, started_at=self.now - 400)
        report, _ = analyze(self.snapshot(active=[running], completed=peers), {})
        self.assertIn("running_over_baseline", self.codes(report))

    def test_input_snapshot_is_not_mutated(self):
        snapshot = self.snapshot()
        original = copy.deepcopy(snapshot)
        analyze(snapshot, {})
        self.assertEqual(snapshot, original)


if __name__ == "__main__":
    unittest.main()
