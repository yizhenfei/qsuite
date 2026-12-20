import json
import sqlite3
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path

try:
    from .sre_probe import collect_db
except ImportError:
    from sre_probe import collect_db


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
