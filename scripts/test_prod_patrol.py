"""Offline unit tests for scripts/prod-patrol.py."""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT = Path(__file__).with_name("prod-patrol.py").resolve()
SCHEMA_SQL = REPO_ROOT / "crates" / "qsuite-storage" / "src" / "tasks" / "schema.sql"


def _load_patrol() -> Any:
    spec = importlib.util.spec_from_file_location("prod_patrol", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


PATROL = _load_patrol()


class ProdPatrolTest(unittest.TestCase):
    def test_parse_rfc3339_variants(self) -> None:
        self.assertEqual(
            PATROL.parse_rfc3339("2026-12-23T04:54:54.487834623Z"),
            datetime(2026, 12, 23, 4, 54, 54, 487834, tzinfo=timezone.utc),
        )
        self.assertEqual(
            PATROL.parse_rfc3339("2026-12-23T04:33:00.002+00:00"),
            datetime(2026, 12, 23, 4, 33, 0, 2000, tzinfo=timezone.utc),
        )
        self.assertEqual(
            PATROL.parse_rfc3339("2026-12-23T12:00:00+08:00"),
            datetime(2026, 12, 23, 4, 0, 0, tzinfo=timezone.utc),
        )
        self.assertIsNone(PATROL.parse_rfc3339(None))
        self.assertIsNone(PATROL.parse_rfc3339("not-a-timestamp"))

    def test_healthy_snapshot_has_no_findings(self) -> None:
        raw = {
            "collected_at_utc": "2026-12-23T05:00:00Z",
            "host_metrics": {
                "mem_total_mb": 30000,
                "mem_available_mb": 18000,
                "disks": {
                    "/": {"total_gb": 40, "used_gb": 15, "avail_gb": 25, "used_pct": 38.0},
                    "/data": {"total_gb": 200, "used_gb": 110, "avail_gb": 90, "used_pct": 55.0},
                },
                "containers": {
                    "qsuited": {"status": "Up 2 hours (healthy)"},
                    "qsuite-registry": {"status": "Up 2 hours"},
                },
            },
            "db": {
                "active_tasks": [
                    {
                        "task_id": 10,
                        "kind": "mining",
                        "status": "running",
                        "stage": "生成候选",
                        "wait_reason": None,
                        "updated_at": "2026-12-23T04:58:00Z",
                    }
                ],
                "worker_metrics_1m": [
                    {
                        "worker_id": "1",
                        "worker_kind": "local",
                        "sample_secs": 1800,
                        "capacity_thread_secs": 12600.0,
                        "busy_thread_secs": 10000.0,
                        "avg_remaining_core_secs": 5000.0,
                        "memory_used_mb_peak": 10000,
                        "memory_limit_mb": 22000,
                        "cache_hits": 8500,
                        "cache_requests": 10000,
                        "memory_wait_ms": 0,
                        "completed_core_secs": 9000.0,
                    },
                    {
                        "worker_id": "2",
                        "worker_kind": "remote",
                        "sample_secs": 1800,
                        "capacity_thread_secs": 28800.0,
                        "busy_thread_secs": 22000.0,
                        "avg_remaining_core_secs": 4000.0,
                        "memory_used_mb_peak": 25000,
                        "memory_limit_mb": 58000,
                        "cache_hits": 9500,
                        "cache_requests": 10000,
                        "memory_wait_ms": 0,
                        "completed_core_secs": 21000.0,
                    },
                ],
            },
        }
        report = PATROL.analyze_patrol_snapshot(raw, host="qsuite-prod")
        self.assertEqual(report["summary"]["status"], "healthy")
        self.assertEqual(report["findings"], [])

    def test_detects_all_major_anomaly_classes(self) -> None:
        raw = {
            "collected_at_utc": "2026-12-23T05:00:00Z",
            "host_metrics": {
                "mem_total_mb": 30000,
                "mem_available_mb": 1024,
                "disks": {"/data": {"total_gb": 200, "used_gb": 188, "avail_gb": 12, "used_pct": 94.0}},
                "containers": {"qsuited": {"status": "Up 1 hour"}},
            },
            "db": {
                "active_tasks": [
                    {
                        "task_id": 1,
                        "kind": "factor_set",
                        "status": "running",
                        "stage": "滚动切片筛选",
                        "wait_reason": None,
                        "updated_at": "2026-12-23T04:30:00Z",
                    },
                    {
                        "task_id": 2,
                        "kind": "mining",
                        "status": "cancelling",
                        "stage": "停止中",
                        "wait_reason": None,
                        "updated_at": "2026-12-23T04:50:00Z",
                    },
                    {
                        "task_id": 3,
                        "kind": "mining",
                        "status": "running",
                        "stage": "生成候选",
                        "wait_reason": "provider",
                        "wait_started_at": "2026-12-23T04:40:00Z",
                        "updated_at": "2026-12-23T04:59:00Z",
                    },
                ],
                "task_events": {"1": [{"created_at": "2026-12-23T04:32:00Z"}]},
                "recent_tasks": [
                    {
                        "task_id": 4,
                        "kind": "factor_set",
                        "status": "failed",
                        "error_message": "InsufficientMemory: missing peak=160365 MiB",
                        "finished_at": "2026-12-23T04:50:00Z",
                        "updated_at": "2026-12-23T04:50:00Z",
                    },
                    {
                        "task_id": 5,
                        "kind": "mining",
                        "status": "completed",
                        "run_epoch": 2,
                        "finished_at": "2026-12-23T04:55:00Z",
                        "updated_at": "2026-12-23T04:55:00Z",
                    },
                ],
                "active_alerts": [
                    {
                        "alert_id": 10,
                        "target_kind": "autoscaler",
                        "target_id": "aliyun",
                        "alert_reason": "cloud_create_failed",
                        "severity": "critical",
                        "occurrence_count": 5,
                        "detail_json": '{"error":"InvalidAccountStatus.NotEnoughBalance"}',
                    }
                ],
                "cloud_instance_ops": [
                    {
                        "op_id": "a",
                        "op_kind": "create",
                        "cloud_instance_id": "i-spot-1",
                        "status": "confirmed",
                        "created_at": "2026-12-23T04:40:00Z",
                        "updated_at": "2026-12-23T04:40:05Z",
                    },
                    {
                        "op_id": "b",
                        "op_kind": "delete",
                        "cloud_instance_id": "i-spot-1",
                        "status": "confirmed",
                        "created_at": "2026-12-23T04:47:00Z",
                        "updated_at": "2026-12-23T04:47:05Z",
                    },
                    {
                        "op_id": "c",
                        "op_kind": "create",
                        "cloud_instance_id": None,
                        "status": "failed",
                        "error_message": "InvalidAccountStatus.NotEnoughBalance",
                        "created_at": "2026-12-23T04:50:00Z",
                        "updated_at": "2026-12-23T04:50:01Z",
                    },
                ],
                "worker_metrics_1m": [
                    {
                        "worker_id": "1",
                        "worker_kind": "local",
                        "sample_secs": 600,
                        "capacity_thread_secs": 4200.0,
                        "busy_thread_secs": 4000.0,
                        "avg_remaining_core_secs": 10000.0,
                        "memory_used_mb_peak": 21000,
                        "memory_limit_mb": 22000,
                        "cache_hits": 200,
                        "cache_requests": 1000,
                        "memory_wait_ms": 90000,
                        "completed_core_secs": 1000.0,
                    },
                    {
                        "worker_id": "2",
                        "worker_kind": "remote",
                        "sample_secs": 600,
                        "capacity_thread_secs": 9600.0,
                        "busy_thread_secs": 500.0,
                        "avg_remaining_core_secs": 0.0,
                        "memory_used_mb_peak": 5000,
                        "memory_limit_mb": 58000,
                        "cache_hits": 900,
                        "cache_requests": 1000,
                        "memory_wait_ms": 0,
                        "completed_core_secs": 200.0,
                    },
                ],
                "mining_round_metrics": [
                    {
                        "job_id": 99,
                        "task_kind": "mining",
                        "rounds": 4,
                        "min_active_ms": 1_000_000,
                        "max_active_ms": 4_000_000,
                        "generated": 20,
                        "accepted": 2,
                        "rejected_syntax": 12,
                        "latest_recorded_at": "2026-12-23T04:59:00Z",
                    }
                ],
            },
        }
        report = PATROL.analyze_patrol_snapshot(raw, host="qsuite-prod")
        self.assertEqual(report["summary"]["status"], "critical")
        by_fp = {f["fingerprint"]: f for f in report["findings"]}
        expected_tiers = {
            "host-container-down:qsuite-registry": "L2",
            "host-disk-high:data": "L2",
            "host-memory-low": "L2",
            "task-stalled:factor_set:nostage": None,
            "task-stuck-transition:mining:cancelling": "L1",
            "task-long-wait:mining:provider": "L2",
            "task-failed:factor_set:insufficient_memory": "L1",
            "task-restarted:mining": "L1",
            "alert:autoscaler:cloud_create_failed": "L2",
            "cloud-op-failed:not_enough_balance": "L2",
            "cloud-boot-timeout-loop": "L1",
            "worker-memory-wait:local": "L1",
            "worker-memory-pressure:local": "L1",
            "worker-low-cache-hit:local": "L1",
            "worker-remote-underutilized": "L1",
            "mining-round-degraded:mining": "L1",
        }
        for fp, tier in expected_tiers.items():
            if tier is None:
                self.assertTrue(any(k.startswith("task-stalled:factor_set:") for k in by_fp), by_fp.keys())
            else:
                self.assertIn(fp, by_fp)
                self.assertEqual(by_fp[fp]["suggested_tier"], tier, fp)

    def test_cli_local_db_read_only_with_real_schema(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "qsuite.db"
            conn = sqlite3.connect(str(db_path))
            try:
                conn.executescript(SCHEMA_SQL.read_text(encoding="utf-8"))
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS task_resource_waits (
                        task_id INTEGER NOT NULL,
                        run_epoch INTEGER NOT NULL,
                        chunk_key TEXT NOT NULL,
                        elapsed_wait_ms INTEGER NOT NULL,
                        last_reason TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS mining_round_metrics (
                        id INTEGER PRIMARY KEY,
                        job_id INTEGER NOT NULL,
                        round_no INTEGER NOT NULL,
                        recorded_at TEXT NOT NULL,
                        generated INTEGER NOT NULL DEFAULT 0,
                        accepted INTEGER NOT NULL DEFAULT 0,
                        rejected_syntax INTEGER NOT NULL DEFAULT 0,
                        quality_failed INTEGER NOT NULL DEFAULT 0,
                        too_correlated INTEGER NOT NULL DEFAULT 0,
                        active_ms INTEGER NOT NULL DEFAULT 0
                    );
                    """
                )
                now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.123456789Z")
                conn.execute(
                    """
                    INSERT INTO tasks(task_id, kind, title, priority, status, stage, progress_done,
                                      progress_total, run_epoch, state_version, created_at, enqueued_at,
                                      updated_at)
                    VALUES (1, 'factor_set', 'test', 0, 'failed', '筛选', 0, 8, 1, 1, ?, ?, ?)
                    """,
                    (now_str, now_str, now_str),
                )
                conn.execute(
                    "UPDATE tasks SET error_message = ?, finished_at = ? WHERE task_id = 1",
                    ("InsufficientMemory: test", now_str),
                )
                conn.commit()
            finally:
                conn.close()

            proc = subprocess.run(
                [sys.executable, str(SCRIPT), "--local-db", str(db_path), "--pretty"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            doc = json.loads(proc.stdout)
            self.assertEqual(doc["summary"]["status"], "degraded")
            fps = {f["fingerprint"] for f in doc["findings"]}
            self.assertIn("task-failed:factor_set:insufficient_memory", fps)


if __name__ == "__main__":
    unittest.main()
