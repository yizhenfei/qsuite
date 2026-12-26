from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

AGENT_DIR = Path(__file__).resolve().parent.parent
if str(AGENT_DIR) not in sys.path:
    sys.path.insert(0, str(AGENT_DIR))

import observer  # noqa: E402


def _healthy_sample(build_id: str = "aabbccddeeff-linux-x86_64") -> dict[str, Any]:
    return {
        "sampled_at": "2026-12-26T12:00:00Z",
        "container": {
            "exists": True,
            "running": True,
            "status": "running",
            "restart_count": 0,
            "oom_killed": False,
            "exit_code": 0,
            "started_at": "2026-12-26T11:55:00Z",
        },
        "health": {
            "reachable": True,
            "http_status": 200,
            "status": "ok",
            "build_id": build_id,
            "protocol_version": 24,
            "latency_ms": 12,
        },
        "logs": {
            "panic_count": 0,
            "sqlite_corrupt_count": 0,
            "fatal_count": 0,
            "http_5xx_count": 0,
            "worker_426_count": 0,
        },
        "sqlite": {
            "db_exists": True,
            "quick_check": "ok",
            "schema_migrations": {"factor": 35, "jobs": 21, "backtest": 12},
            "worker_metrics": {
                "active_workers": 2,
                "sample_secs_total": 120,
                "latest_bucket_utc": "2026-12-26T11:59",
            },
            "tasks": {"by_status": {"running": 1}, "running": 1, "queued": 0, "failed_since_deploy": 0},
            "task_events": {"by_kind": {"status": 2}, "failed_transitions": 0},
            "system_alerts": {"active_total": 0, "active_since_deploy": 0, "active": []},
            "errors": [],
        },
        "host": {
            "memory": {"total_bytes": 16 * 1024**3, "available_bytes": 8 * 1024**3, "used_pct": 50.0},
            "data_disk": {"mount": "/data", "total_bytes": 200 * 1024**3, "free_bytes": 100 * 1024**3, "used_pct": 50.0},
        },
    }


def test_evaluate_sample_healthy() -> None:
    sample = _healthy_sample()
    res = observer.evaluate_sample(
        sample,
        expected_build_id="aabbccddeeff-linux-x86_64",
        has_migration=True,
    )
    assert res["verdict"] == "healthy"
    assert res["reasons"] == []


def test_evaluate_sample_hard_rollback_triggers() -> None:
    # 1. Container stopped
    s1 = _healthy_sample()
    s1["container"]["running"] = False
    assert observer.evaluate_sample(s1)["verdict"] == "hard_rollback"

    # 2. Container OOMKilled
    s2 = _healthy_sample()
    s2["container"]["oom_killed"] = True
    assert observer.evaluate_sample(s2)["verdict"] == "hard_rollback"

    # 3. Container restarted
    s3 = _healthy_sample()
    s3["container"]["restart_count"] = 1
    assert observer.evaluate_sample(s3)["verdict"] == "hard_rollback"

    # 4. /api/health build_id mismatch
    s4 = _healthy_sample(build_id="oldoldoldold-linux-x86_64")
    r4 = observer.evaluate_sample(s4, expected_build_id="newnewnewnew-linux-x86_64")
    assert r4["verdict"] == "hard_rollback"
    assert any("health_build_id_mismatch" in r for r in r4["reasons"])

    # 5. Panic / SQLITE_CORRUPT / FATAL / 5xx burst
    for field in ("panic_count", "sqlite_corrupt_count", "fatal_count"):
        s = _healthy_sample()
        s["logs"][field] = 1
        assert observer.evaluate_sample(s)["verdict"] == "hard_rollback"

    s_5xx = _healthy_sample()
    s_5xx["logs"]["http_5xx_count"] = 5
    assert observer.evaluate_sample(s_5xx)["verdict"] == "hard_rollback"

    # 6. Migration quick_check failure
    s_qc = _healthy_sample()
    s_qc["sqlite"]["quick_check"] = "rowid 42 out of order"
    r_qc = observer.evaluate_sample(s_qc, has_migration=True)
    assert r_qc["verdict"] == "hard_rollback"
    assert any("sqlite_quick_check_failed" in r for r in r_qc["reasons"])


def test_evaluate_sample_needs_review_grey_zones() -> None:
    # Low-count 5xx
    s1 = _healthy_sample()
    s1["logs"]["http_5xx_count"] = 2
    r1 = observer.evaluate_sample(s1)
    assert r1["verdict"] == "needs_review"

    # Active system alerts since deploy
    s2 = _healthy_sample()
    s2["sqlite"]["system_alerts"]["active_since_deploy"] = 1
    assert observer.evaluate_sample(s2)["verdict"] == "needs_review"

    # Failed tasks since deploy
    s3 = _healthy_sample()
    s3["sqlite"]["tasks"]["failed_since_deploy"] = 1
    assert observer.evaluate_sample(s3)["verdict"] == "needs_review"

    # Worker 426 not yet converged
    s4 = _healthy_sample()
    s4["logs"]["worker_426_count"] = 3
    s4["sqlite"]["worker_metrics"]["active_workers"] = 0
    r4 = observer.evaluate_sample(s4)
    assert r4["verdict"] == "needs_review"
    assert any("worker_426_not_converged" in r for r in r4["reasons"])

    # High disk usage
    s5 = _healthy_sample()
    s5["host"]["data_disk"]["used_pct"] = 92.5
    assert observer.evaluate_sample(s5)["verdict"] == "needs_review"

    # SSH transport failure -> needs_review (do not blindly hard rollback on transient SSH)
    r6 = observer.evaluate_sample({"ssh_error": "Connection timed out"})
    assert r6["verdict"] == "needs_review"


def test_observe_release_fail_fast_and_jsonl_logging(tmp_path: Path) -> None:
    run_dir = tmp_path / "run-1"
    samples = [
        _healthy_sample(),
        {**_healthy_sample(), "logs": {**_healthy_sample()["logs"], "panic_count": 1}},
        _healthy_sample(),
    ]
    calls = 0
    sleeps: list[float] = []

    def mock_ssh(cmd, **kwargs):
        nonlocal calls
        assert cmd[:4] == ["ssh", "-T", "-o", "BatchMode=yes"]
        payload = json.dumps(samples[calls])
        calls += 1
        return subprocess.CompletedProcess(cmd, 0, stdout=payload, stderr="")

    res = observer.observe_release(
        host="qsuite-prod",
        expected_build_id="aabbccddeeff-linux-x86_64",
        rounds=3,
        interval_secs=5.0,
        run_dir=run_dir,
        ssh_runner=mock_ssh,
        sleep_fn=sleeps.append,
    )
    assert res["verdict"] == "hard_rollback"
    # Fail-fast stopped after round 2; did not run round 3!
    assert res["rounds_completed"] == 2
    assert calls == 2
    assert sleeps == [5.0]

    obs_path = run_dir / "observations.jsonl"
    assert obs_path.is_file()
    lines = [json.loads(ln) for ln in obs_path.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == 2
    assert lines[0]["verdict"] == "healthy"
    assert lines[1]["verdict"] == "hard_rollback"


def test_probe_sqlite_readonly_on_real_schema(tmp_path: Path) -> None:
    db_path = tmp_path / "qsuite.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE schema_migrations(namespace TEXT, version INTEGER, name TEXT, checksum_sha256 TEXT, applied_at TEXT);
        INSERT INTO schema_migrations VALUES ('factor', 35, 'v35', 'abc', '2026-12-26T10:00:00Z');
        INSERT INTO schema_migrations VALUES ('jobs', 21, 'v21', 'def', '2026-12-26T10:00:00Z');

        CREATE TABLE worker_metrics(granularity TEXT, worker_id TEXT, bucket_utc TEXT, sample_secs INTEGER);
        INSERT INTO worker_metrics VALUES ('1m', 'w1', '2026-12-26T12:01', 60);
        INSERT INTO worker_metrics VALUES ('1m', 'w2', '2026-12-26T12:02', 60);

        CREATE TABLE tasks(task_id INTEGER PRIMARY KEY, status TEXT, updated_at TEXT);
        INSERT INTO tasks VALUES (1, 'running', '2026-12-26T12:01:00Z');
        INSERT INTO tasks VALUES (2, 'failed', '2026-12-26T11:00:00Z');

        CREATE TABLE task_events(event_id INTEGER PRIMARY KEY, event_kind TEXT, to_status TEXT, created_at TEXT);
        INSERT INTO task_events VALUES (1, 'status', 'running', '2026-12-26T12:01:00Z');

        CREATE TABLE system_alerts(alert_id INTEGER PRIMARY KEY, severity TEXT, alert_reason TEXT, target_kind TEXT, target_id TEXT, occurrence_count INTEGER, status TEXT, last_seen_at TEXT);
        INSERT INTO system_alerts VALUES (1, 'warning', 'old_alert', 'worker', 'w0', 1, 'active', '2026-12-26T10:00:00Z');
        """
    )
    conn.commit()
    conn.close()

    info = observer.probe_sqlite_readonly(
        db_path, deploy_ts="2026-12-26T12:00:00Z", has_migration=True
    )
    assert info["db_exists"] is True
    assert info["quick_check"] == "ok"
    assert info["schema_migrations"] == {"factor": 35, "jobs": 21}
    assert info["worker_metrics"]["active_workers"] == 2
    assert info["worker_metrics"]["sample_secs_total"] == 120
    assert info["tasks"]["running"] == 1
    assert info["tasks"]["failed_since_deploy"] == 0
    assert info["system_alerts"]["active_total"] == 1
    assert info["system_alerts"]["active_since_deploy"] == 0
    assert info["errors"] == []
