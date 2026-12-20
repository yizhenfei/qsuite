import json
import sqlite3
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

try:
    from . import sre_probe
    from .sre_inspect import analyze
    from .sre_probe import collect_db
except ImportError:
    import sre_probe
    from sre_inspect import analyze
    from sre_probe import collect_db


PHASES = {
    "seed": (
        "扫描候选",
        "queued",
        "curating",
        "selecting",
        "evaluating",
        "deduping",
        "admitting",
        "completed",
        "cancelled",
        "failed",
    ),
    "curation": (
        "准备范围",
        "排队等待执行",
        "准备治理环境",
        "加载历史代表因子",
        "校验公式静态结构",
        "评估股票域因子",
        "评估 ETF 域因子",
        "等待算力节点接入",
        "服务重启待自动续跑",
        "已暂停",
        "已取消",
        "执行失败",
        "已完成",
    ),
}


class SreProbeTest(unittest.TestCase):
    now = 1797768000

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "live.sqlite"
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA wal_autocheckpoint=0")
        schema = Path(__file__).resolve().parents[1] / "crates/qsuite-storage/src/tasks/schema.sql"
        self.db.executescript(schema.read_text())
        self.db.commit()

    def at(self, offset=0):
        return datetime.fromtimestamp(self.now + offset, UTC).isoformat()

    def task(self, task_id, status="running", age=-600, **extra):
        row = {
            "task_id": task_id,
            "kind": "backtest",
            "title": "SECRET_TITLE_123",
            "priority": 2,
            "status": status,
            "created_at": self.at(age),
            "enqueued_at": self.at(age),
            "started_at": self.at(age),
            "updated_at": self.at(age),
            "run_epoch": 1,
            "progress_done": 5,
            "progress_total": 100,
            "progress_unit": "交易日",
        }
        if status in ("failed", "completed"):
            row["finished_at"] = self.at(age)
        row.update(extra)
        self.db.execute(
            f"INSERT INTO tasks({','.join(row)}) VALUES({','.join('?' for _ in row)})", tuple(row.values())
        )
        self.db.commit()

    def backtests(self):
        self.db.execute(
            "CREATE TABLE backtest_tasks(task_id INTEGER PRIMARY KEY, strategy_build_id INTEGER, "
            "request_json TEXT)"
        )
        for i in range(1, 7):
            age = -20 - 500 * (6 - i)
            duration = 100 if i < 6 else 300
            self.task(
                i, "completed", age, stage="保存报告", progress_done=100, started_at=self.at(age - duration)
            )
            self.db.execute("INSERT INTO backtest_tasks VALUES(?,10,NULL)", (i,))
            self.db.execute(
                "INSERT INTO task_stats(task_id,total_wall_ms,updated_at) VALUES(?,?,?)",
                (i, duration * 1000, self.at(age)),
            )
        self.db.commit()

    def bindings(self, pairs, task_id=None):
        request = json.dumps(
            {
                "params": {"SECRET_PARAM": "SECRET_VALUE"},
                "factor_bindings": [
                    {
                        "slot": slot,
                        "factor_id": factor,
                        "factor_kind": "lgbm",
                        "factor_name": f"SECRET_DISPLAY_{task_id}",
                    }
                    for slot, factor in pairs
                ],
            }
        )
        self.db.execute(
            "UPDATE backtest_tasks SET request_json=? WHERE task_id=coalesce(?,task_id)",
            (request, task_id),
        )
        self.db.commit()

    def inspect_backtests(self, previous=None):
        snapshot = dict(collect_db(self.path, self.now), now=self.now)
        report, state = analyze(snapshot, previous or {})
        serialized = json.dumps([snapshot, report, state])
        for field in ("SECRET_", "request_json", "factor_id", "factor_bindings", "76543210"):
            self.assertNotIn(field, serialized)
        self.assertNotIn("binding_group", json.dumps(state))
        return snapshot, report, state

    def test_slow_backtests_compare_exact_bindings_with_or_without_timing(self):
        self.backtests()
        for timing in (False, True):
            if timing:
                self.db.execute(
                    "UPDATE task_stats SET stage_durations_json=?,biz_counters_json=?",
                    ('{"engine_exec_ms":1}', '{"mounted_factor_count":1,"market_cache_status":"hit"}'),
                )
            with self.subTest(timing=timing):
                self.bindings([("SECRET_SLOT", 76543210)])
                self.bindings([("SECRET_SLOT", 2)], 6)
                snapshot, report, _ = self.inspect_backtests()
                groups = [task["binding_group"] for task in snapshot["completed"]]
                self.assertEqual(groups[1:].count(groups[0]), 0)
                self.assertEqual(report["coverage"]["new_completed_compared"], 0)
                self.assertEqual(report["findings"], [])
                self.bindings([("SECRET_SLOT", 76543210)], 6)
                _, report, _ = self.inspect_backtests()
                (event,) = report["findings"]
                self.assertEqual((event["code"], event["samples"], event["ratio"]), ("slow_task", 5, 3))
                self.bindings([("SECRET_SLOT", 2)], 1)
                self.assertEqual(self.inspect_backtests()[1]["findings"], [])
        self.bindings([])
        _, report, _ = self.inspect_backtests()
        self.assertEqual(report["coverage"]["backtest_binding_unknown"], 6)
        self.assertEqual(report["findings"], [])

    def test_slots_are_order_independent_and_empty_is_explicit(self):
        self.backtests()
        self.bindings([("SECRET_X", 1), ("SECRET_Y", 2)])
        self.bindings([("SECRET_Y", 2), ("SECRET_X", 1)], 6)
        self.assertEqual(self.inspect_backtests()[1]["findings"][0]["samples"], 5)
        self.bindings([("SECRET_X", 2), ("SECRET_Y", 1)], 6)
        self.assertEqual(self.inspect_backtests()[1]["findings"], [])
        self.bindings([])
        snapshot, report, _ = self.inspect_backtests()
        self.assertEqual(snapshot["completed"][0]["binding_group"], 0)
        self.assertEqual(report["findings"][0]["ratio"], 3)
        self.db.execute("UPDATE tasks SET run_epoch=2 WHERE task_id=1")
        self.db.commit()
        self.assertEqual(self.inspect_backtests()[1]["findings"], [])

    def test_unknown_requests_never_form_a_baseline(self):
        self.backtests()
        requests = [
            None,
            "{}",
            "[]",
            "{",
            '{"factor_bindings":null}',
            '{"factor_bindings":{}}',
            '{"factor_bindings":[],"factor_bindings":[]}',
            "[" * 2000 + "]" * 2000,
            '{"factor_bindings":[{"slot":"x","factor_id":1,"factor_id":2}]}',
            '{"factor_bindings":[],"extra":NaN}',
            json.dumps({"factor_bindings": [], "params": "界" * 22000}, ensure_ascii=False),
        ]
        for items in (
            [None],
            [{}],
            [{"slot": " ", "factor_id": 1}],
            [{"slot": "x", "factor_id": 1}] * 2,
            [{"slot": str(i), "factor_id": i + 1} for i in range(257)],
            *([{"slot": "x", "factor_id": value}] for value in (None, True, 0, -1, 1.0, "1", 2**63)),
        ):
            requests.append(json.dumps({"factor_bindings": items}))
        for index, raw in enumerate(requests):
            with self.subTest(index=index):
                self.db.execute("UPDATE backtest_tasks SET request_json=?", (raw,))
                self.db.commit()
                _, report, _ = self.inspect_backtests()
                self.assertEqual(report["coverage"]["backtest_binding_unknown"], 6)
                self.assertIn("backtest_binding_unknown", report["coverage"]["gaps"])
                self.assertEqual(report["findings"], [])
                self.assertEqual(report["summary"]["day"]["throughput"][0]["count"], 6)
        self.db.execute("ALTER TABLE backtest_tasks DROP COLUMN request_json")
        self.db.commit()
        snapshot, report, _ = self.inspect_backtests()
        self.assertEqual(snapshot["completed"][0]["strategy_build_id"], 10)
        self.assertEqual(report["coverage"]["backtest_binding_unknown"], 6)
        self.assertEqual(report["findings"], [])

    def test_budget_favors_recent_completions_independent_of_task_id(self):
        self.db.execute(
            "CREATE TABLE backtest_tasks(task_id INTEGER PRIMARY KEY, strategy_build_id INTEGER, "
            "request_json TEXT)"
        )

        def request(size, factor):
            raw = json.dumps(
                {"factor_bindings": [{"slot": "SECRET_SLOT", "factor_id": factor}], "params": {}}
            )
            return raw.ljust(size)

        for i in range(1, 258):
            age = -604700 if i == 1 else -10 - (257 - i) * 500
            duration = 300 if i == 257 else 100
            self.task(
                i, "completed", age, stage="保存报告", progress_done=100, started_at=self.at(age - duration)
            )
            self.db.execute(
                "INSERT INTO backtest_tasks VALUES(?,10,?)",
                (i, request(139 if i == 257 else 65536, 1 if i >= 252 else 2)),
            )
            self.db.execute(
                "INSERT INTO task_stats(task_id,total_wall_ms,updated_at) VALUES(?,?,?)",
                (i, duration * 1000, self.at(age)),
            )

        for timing in (False, True):
            if timing:
                self.db.execute(
                    "UPDATE task_stats SET stage_durations_json=?,biz_counters_json=?",
                    ('{"engine_exec_ms":1}', '{"mounted_factor_count":1,"market_cache_status":"hit"}'),
                )
            for excess in (0, 1):
                with self.subTest(timing=timing, excess=excess):
                    self.db.execute(
                        "UPDATE backtest_tasks SET request_json=? WHERE task_id=1",
                        (request(65397 + excess, 2),),
                    )
                    self.db.commit()
                    snapshot, report, state = self.inspect_backtests()
                    unknown = [t["task_id"] for t in snapshot["completed"] if t["binding_group"] is None]
                    self.assertEqual(unknown, [1] if excess else [])
                    (event,) = report["findings"]
                    self.assertEqual((event["samples"], event["ratio"]), (5, 3))
                    self.now += 300
                    try:
                        _, later, _ = self.inspect_backtests(state)
                        self.assertEqual(later["coverage"]["backtest_binding_unknown"], 0)
                        self.assertEqual(later["findings"], [])
                    finally:
                        self.now -= 300

    def test_incomplete_backtests_are_rechecked_until_comparable(self):
        self.backtests()
        self.bindings([("SECRET_SLOT", 1)])
        for missing in (6, 1):
            with self.subTest(missing=missing):
                self.db.execute("UPDATE backtest_tasks SET request_json=NULL WHERE task_id=?", (missing,))
                self.db.commit()
                _, report, state = self.inspect_backtests()
                self.assertEqual(report["findings"], [])
                self.bindings([("SECRET_SLOT", 1)], missing)
                self.now += 300
                _, report, state = self.inspect_backtests(state)
                self.assertEqual([(f["samples"], f["ratio"]) for f in report["findings"]], [(5, 3)])
                _, report, _ = self.inspect_backtests(state)
                self.assertEqual(report["findings"], [])

    def test_active_request_has_priority_and_missing_peer_recovers_once(self):
        self.backtests()
        self.task(7)
        self.db.execute("INSERT INTO backtest_tasks VALUES(7,10,NULL)")
        self.bindings([("SECRET_SLOT", 1)])
        size = self.db.execute("SELECT length(request_json) FROM backtest_tasks LIMIT 1").fetchone()[0]
        with patch.object(sre_probe, "BINDING_READ_BUDGET", 6 * size):
            snapshot, report, state = self.inspect_backtests()
            self.assertIsNotNone(snapshot["active"][0]["binding_group"])
            self.assertIsNone(snapshot["completed"][-1]["binding_group"])
            self.assertEqual(report["findings"], [])
        self.now += 300
        _, report, state = self.inspect_backtests(state)
        self.assertEqual([(f["samples"], f["ratio"]) for f in report["findings"]], [(5, 3)])
        self.assertEqual(self.inspect_backtests(state)[1]["findings"], [])

    def test_binding_groups_span_batches_with_bounded_parsing(self):
        self.backtests()
        self.db.executemany("INSERT INTO backtest_tasks VALUES(?,10,NULL)", ((i,) for i in range(7, 503)))
        self.bindings([("SECRET_X", 1)])
        self.bindings([("SECRET_X", 2)], 501)
        rows = [{"task_id": i, "kind": "backtest"} for i in range(1, 503)]
        gaps = []
        metadata = sre_probe.backtest_metadata(self.db, rows, gaps)
        self.assertEqual(metadata[1], metadata[502])
        self.assertNotEqual(metadata[501], metadata[1])
        self.assertEqual(gaps, [])
        size = self.db.execute(
            "SELECT length(CAST(request_json AS BLOB)) FROM backtest_tasks WHERE task_id=1"
        ).fetchone()[0]
        with patch.object(sre_probe, "BINDING_READ_BUDGET", size):
            metadata = sre_probe.backtest_metadata(self.db, rows[::-1], gaps)
        self.assertIsNotNone(metadata[502][1])
        self.assertEqual(metadata[1], (10, None, None))
        self.assertIn("backtest_binding_budget", gaps)

    def test_active_backtest_lost_baseline_does_not_imply_recovery(self):
        self.backtests()
        self.db.execute("UPDATE tasks SET status='running',finished_at=NULL,progress_done=10 WHERE task_id=6")
        self.bindings([("SECRET_SLOT", 1)])
        self.bindings([("SECRET_SLOT", 2)], 6)
        _, report, _ = self.inspect_backtests()
        self.assertEqual(report["findings"], [])
        self.bindings([("SECRET_SLOT", 1)], 6)
        _, report, state = self.inspect_backtests()
        (event,) = report["findings"]
        self.assertEqual((event["code"], event["samples"]), ("running_over_baseline", 5))
        self.bindings([], 1)
        _, report, state = self.inspect_backtests(state)
        self.assertEqual(report["findings"], [])
        self.assertEqual(report["recovered"], [])
        self.assertIn(event["key"], state["signals"])
        self.db.execute("UPDATE backtest_tasks SET request_json=NULL WHERE task_id=6")
        self.db.commit()
        _, report, state = self.inspect_backtests(state)
        self.assertEqual(report["coverage"]["backtest_binding_unknown"], 1)
        self.assertEqual(report["recovered"], [])
        self.assertIn(event["key"], state["signals"])

    def test_live_wal_rows_are_visible_without_mutation(self):
        self.task(11)
        self.db.execute(
            "INSERT INTO task_checkpoints VALUES(11,1,7,NULL,?,NULL,?)",
            ('{"SECRET_CURSOR":true}', self.at(-100)),
        )
        self.db.commit()
        before = "\n".join(self.db.iterdump())
        result = collect_db(self.path, self.now)
        row = next(row for row in result["active"] if row["task_id"] == 11)
        self.assertEqual(row["commit_seq"], 7)
        self.assertEqual(row["checkpoint_at"], self.now - 100)
        self.assertEqual(row["started_at"], self.now - 600)
        self.assertEqual(before, "\n".join(self.db.iterdump()))
        self.assertTrue(Path(str(self.path) + "-wal").exists())

    def test_stage_round_trip_and_comparable_samples(self):
        if __package__:
            from .sre_inspect import comparable
        else:
            from sre_inspect import comparable

        expected = {}
        for kind, phases in PHASES.items():
            for stage in phases:
                task_id = len(expected) + 1
                expected[task_id] = stage
                self.task(
                    task_id,
                    "completed",
                    kind=kind,
                    stage=stage,
                    progress_unit="因子",
                    finished_at=self.at(-10),
                    progress_done=100,
                    wait_reason="provider",
                )
        rows = collect_db(self.path, self.now)["completed"]
        self.assertEqual(len(rows), len(expected))
        for row in rows:
            with self.subTest(stage=expected[row["task_id"]]):
                self.assertEqual(row["stage"], expected[row["task_id"]])
                self.assertEqual(row["wait_reason"], "provider")
                self.assertIsNotNone(comparable(row))

    def test_absent_database_is_never_created(self):
        missing = Path(self.tmp.name) / "not-created.sqlite"
        with self.assertRaises((sqlite3.Error, OSError)):
            collect_db(missing, self.now)
        self.assertFalse(missing.exists())

    def test_time_windows_and_running_epoch(self):
        self.task(1, run_epoch=3)
        self.task(2, "failed", -60)
        self.task(3, "failed", -90000)
        self.task(4, "completed", -100000)
        self.task(5, "completed", -700000)
        result = collect_db(self.path, self.now)
        self.assertEqual([r["task_id"] for r in result["active"]], [1])
        self.assertEqual(result["active"][0]["run_epoch"], 3)
        self.assertEqual([r["task_id"] for r in result["failed"]], [2])
        self.assertEqual([r["task_id"] for r in result["completed"]], [4])

    def test_sensitive_strings_do_not_leave_probe(self):
        self.task(
            1,
            "failed",
            error_message="Bearer SECRET_TOKEN /private/secret.db",
            stage="SECRET_STAGE",
            progress_unit="SECRET_UNIT",
        )
        self.db.execute(
            "INSERT INTO cloud_instance_ops VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                "secret-id",
                1,
                "create",
                "provider-secret",
                "spot",
                "instance-secret",
                "private-ip-secret",
                "failed",
                "SECRET_CLOUD_ERROR",
                self.at(-30),
                self.at(-30),
            ),
        )
        self.db.commit()
        result = collect_db(self.path, self.now)
        serialized = json.dumps(result, ensure_ascii=False)
        for text in (
            "SECRET_",
            "/private/secret.db",
            "provider-secret",
            "instance-secret",
            "private-ip-secret",
            "secret-id",
        ):
            self.assertNotIn(text, serialized)
        self.assertIn("error_kind", result["failed"][0])
        self.assertIn("error_hash", result["failed"][0])

    def test_metrics_aggregate_capacity_and_optional_tables_report_gaps(self):
        bucket = self.now // 60 * 60 - 60
        stamp = datetime.fromtimestamp(bucket, UTC).isoformat()
        for worker, capacity, busy in (("a", 240, 60), ("b", 120, 60)):
            self.db.execute(
                "INSERT INTO worker_metrics VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("1m", worker, stamp, "remote", 60, capacity, busy, 600, 2, 100, 500, 2, 4, 5, 10),
            )
        self.db.commit()
        result = collect_db(self.path, self.now)
        metric = next(row for row in result["metrics"] if row["bucket_utc"] == bucket)
        self.assertEqual(metric["nodes"], 2)
        self.assertEqual(metric["capacity_thread_secs"], 360)
        self.assertEqual(metric["busy_thread_secs"], 120)
        self.assertEqual(metric["sample_secs"], 120)
        for table in (
            "worker_metrics",
            "task_stats",
            "task_checkpoints",
            "task_events",
            "system_alerts",
            "autoscaler_events",
            "cloud_instance_ops",
        ):
            self.db.execute(f"DROP TABLE {table}")
        self.db.commit()
        reduced = collect_db(self.path, self.now)
        self.assertTrue(reduced["coverage"]["gaps"])
        self.assertEqual(reduced["metrics"], [])


if __name__ == "__main__":
    unittest.main()
