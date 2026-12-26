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
            "probe_error": False,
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
            "probe_error": False,
            "panic_count": 0,
            "sqlite_corrupt_count": 0,
            "fatal_count": 0,
            "http_5xx_count": 0,
            "worker_426_count": 0,
        },
        "sqlite": {
            "db_path": "/data/qsuite/db/qsuite.db",
            "db_exists": True,
            "quick_check": "ok",
            "quick_check_probe_error": False,
            "schema_migrations": {"factor": 35, "jobs": 21, "backtest": 12},
            "worker_metrics": {
                "active_workers": 2,
                "sample_secs_total": 120,
                "latest_bucket_utc": "2026-12-26T12:01",
            },
            "tasks": {"by_status": {"running": 1}, "running": 1, "queued": 0, "failed_since_deploy": 0},
            "task_events": {"by_kind": {"status": 2}, "failed_transitions": 0, "max_event_id": 10},
            "system_alerts": {"active_total": 0, "active_since_deploy": 0, "active": []},
            "errors": [],
        },
        "host": {
            "memory": {"total_bytes": 16 * 1024**3, "available_bytes": 8 * 1024**3, "used_pct": 50.0},
            "data_disk": {"mount": "/data", "total_bytes": 200 * 1024**3, "free_bytes": 100 * 1024**3, "used_pct": 50.0},
        },
    }


def test_default_db_path_uses_db_subdir_and_missing_db_is_needs_review() -> None:
    assert observer.default_db_path("/data/qsuite") == Path("/data/qsuite/db/qsuite.db")

    # Missing DB must NEVER silently return healthy even when has_migration=False.
    s = _healthy_sample()
    s["sqlite"]["db_exists"] = False
    res = observer.evaluate_sample(s, has_migration=False)
    assert res["verdict"] == "needs_review"
    assert any("sqlite_db_missing" in r for r in res["reasons"])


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
    # 1. Genuine container stopped (probe_error=False)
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

    # 6. Genuine migration quick_check corruption result
    s_qc = _healthy_sample()
    s_qc["sqlite"]["quick_check"] = "rowid 42 out of order"
    r_qc = observer.evaluate_sample(s_qc, has_migration=True)
    assert r_qc["verdict"] == "hard_rollback"
    assert any("sqlite_quick_check_failed" in r for r in r_qc["reasons"])


def test_insufficient_evidence_always_needs_review_not_hard_rollback_or_healthy() -> None:
    # 1. docker inspect timeout/error -> needs_review (NEVER false hard_rollback!)
    s_ins = _healthy_sample()
    s_ins["container"] = {
        "exists": False,
        "probe_error": True,
        "running": False,
        "status": "inspect_error",
        "restart_count": 0,
        "oom_killed": False,
        "error": "Command timed out after 5 seconds",
    }
    r_ins = observer.evaluate_sample(s_ins)
    assert r_ins["verdict"] == "needs_review"
    assert any("container_inspect_probe_error" in r for r in r_ins["reasons"])

    # 2. docker logs command failure -> needs_review (NEVER false healthy!)
    s_logs = _healthy_sample()
    s_logs["logs"] = {"probe_error": True, "error": "docker logs exit 1"}
    r_logs = observer.evaluate_sample(s_logs)
    assert r_logs["verdict"] == "needs_review"
    assert any("log_probe_error" in r for r in r_logs["reasons"])

    # 3. SQLite quick_check timeout (probe error) -> needs_review (NEVER false hard_rollback!)
    s_qc_err = _healthy_sample()
    s_qc_err["sqlite"]["quick_check_probe_error"] = True
    s_qc_err["sqlite"]["quick_check"] = "error: interrupted"
    r_qc_err = observer.evaluate_sample(s_qc_err, has_migration=True)
    assert r_qc_err["verdict"] == "needs_review"
    assert any("sqlite_quick_check_probe_error" in r for r in r_qc_err["reasons"])

    # 4. SSH TimeoutExpired caught cleanly -> structured needs_review
    def timeout_ssh(cmd, **kwargs):
        raise subprocess.TimeoutExpired(cmd=cmd, timeout=30)

    res_timeout = observer.observe_release(
        host="qsuite-prod",
        rounds=1,
        ssh_runner=timeout_ssh,
    )
    assert res_timeout["verdict"] == "needs_review"
    assert any("ssh_probe_error" in r for r in res_timeout["reasons"])


def test_evaluate_sample_needs_review_grey_zones() -> None:
    # Low-count 5xx
    s1 = _healthy_sample()
    s1["logs"]["http_5xx_count"] = 2
    assert observer.evaluate_sample(s1)["verdict"] == "needs_review"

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
    assert res["rounds_completed"] == 2
    assert calls == 2
    assert sleeps == [5.0]

    obs_path = run_dir / "observations.jsonl"
    assert obs_path.is_file()
    lines = [json.loads(ln) for ln in obs_path.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == 2
    assert lines[0]["verdict"] == "healthy"
    assert lines[1]["verdict"] == "hard_rollback"


def test_probe_sqlite_readonly_timestamp_boundaries_and_hash_path(tmp_path: Path) -> None:
    # Include '#' in directory name to prove percent-encoded SQLite URI works cleanly.
    db_dir = tmp_path / "dir#1" / "db"
    db_dir.mkdir(parents=True)
    db_path = db_dir / "qsuite.db"

    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE schema_migrations(namespace TEXT, version INTEGER, name TEXT, checksum_sha256 TEXT, applied_at TEXT);
        INSERT INTO schema_migrations VALUES ('factor', 35, 'v35', 'abc', '2026-12-26T10:00:00Z');
        INSERT INTO schema_migrations VALUES ('jobs', 21, 'v21', 'def', '2026-12-26T10:00:00Z');

        CREATE TABLE worker_metrics(granularity TEXT, worker_id TEXT, bucket_utc TEXT, sample_secs INTEGER);
        -- Same minute as deploy_ts (12:00:35Z): MUST BE EXCLUDED!
        INSERT INTO worker_metrics VALUES ('1m', 'w_old', '2026-12-26T12:00', 60);

        CREATE TABLE tasks(task_id INTEGER PRIMARY KEY, status TEXT, updated_at TEXT);
        INSERT INTO tasks VALUES (1, 'running', '2026-12-26T12:01:00Z');
        -- Pre-deploy failure (before deploy_ts): excluded.
        INSERT INTO tasks VALUES (2, 'failed', '2026-12-26T11:59:59.999Z');
        -- Same-second fractional failure AFTER deploy_ts=12:00:00Z: MUST BE DETECTED despite ASCII '.' < 'Z'!
        INSERT INTO tasks VALUES (3, 'failed', '2026-12-26T12:00:00.250000Z');

        CREATE TABLE task_events(event_id INTEGER PRIMARY KEY, event_kind TEXT, to_status TEXT, created_at TEXT);
        INSERT INTO task_events VALUES (10, 'status', 'failed', '2026-12-26T11:59:59.999Z');
        INSERT INTO task_events VALUES (11, 'status', 'failed', '2026-12-26T12:00:00.250000Z');

        CREATE TABLE system_alerts(alert_id INTEGER PRIMARY KEY, severity TEXT, alert_reason TEXT, target_kind TEXT, target_id TEXT, occurrence_count INTEGER, status TEXT, last_seen_at TEXT);
        INSERT INTO system_alerts VALUES (1, 'warning', 'old_alert', 'worker', 'w0', 1, 'active', '2026-12-26T10:00:00Z');
        """
    )
    conn.commit()
    conn.close()

    # 1. Verify same-minute worker_metrics excluded AND same-second fractional failure captured.
    info = observer.probe_sqlite_readonly(
        db_path, deploy_ts="2026-12-26T12:00:00Z", has_migration=True
    )
    assert info["db_exists"] is True
    assert info["quick_check"] == "ok"
    assert info["schema_migrations"] == {"factor": 35, "jobs": 21}
    assert info["worker_metrics"]["active_workers"] == 0
    assert info["tasks"]["failed_since_deploy"] == 1
    assert info["task_events"]["failed_transitions"] == 1
    assert info["task_events"]["max_event_id"] == 11
    assert info["system_alerts"]["active_since_deploy"] == 0
    assert info["errors"] == []

    # 2. Verify baseline_event_id cursor filters exact post-deploy events.
    info_cursor = observer.probe_sqlite_readonly(
        db_path, deploy_ts="2026-12-26T12:00:00Z", baseline_event_id=10
    )
    assert info_cursor["task_events"]["failed_transitions"] == 1

    # 3. Once next-minute bucket 12:01 arrives, worker_metrics reports active_workers=1.
    conn2 = sqlite3.connect(db_path)
    conn2.execute("INSERT INTO worker_metrics VALUES ('1m', 'w_new', '2026-12-26T12:01', 60)")
    conn2.commit()
    conn2.close()
    info2 = observer.probe_sqlite_readonly(db_path, deploy_ts="2026-12-26T12:00:35Z")
    assert info2["worker_metrics"]["active_workers"] == 1
    assert info2["worker_metrics"]["latest_bucket_utc"] == "2026-12-26T12:01"


def test_observer_zero_byte_db_never_healthy_and_exclusive_lock_is_needs_review(
    tmp_path: Path,
) -> None:
    # 1. 0-byte db/qsuite.db MUST NEVER return healthy (both migration & non-migration)!
    zero_db = tmp_path / "zero" / "db" / "qsuite.db"
    zero_db.parent.mkdir(parents=True)
    zero_db.write_bytes(b"")

    zero_info = observer.probe_sqlite_readonly(zero_db, has_migration=False)
    assert zero_info["db_exists"] is True
    assert zero_info["db_size_bytes"] == 0
    assert zero_info["db_empty"] is True

    for has_mig in (False, True):
        sample = _healthy_sample()
        sample["sqlite"] = zero_info
        verdict = observer.evaluate_sample(sample, has_migration=has_mig)
        assert verdict["verdict"] == "hard_rollback"
        assert any("sqlite_db_empty" in r for r in verdict["reasons"])

    # 2. Exclusive SQLite lock during migration probe -> MUST be needs_review (NEVER hard_rollback!)
    locked_db = tmp_path / "locked" / "db" / "qsuite.db"
    locked_db.parent.mkdir(parents=True)
    writer = sqlite3.connect(locked_db, isolation_level=None)
    writer.execute("CREATE TABLE schema_migrations(namespace TEXT, version INTEGER)")
    writer.execute("INSERT INTO schema_migrations VALUES ('factor', 35)")
    # Acquire an EXCLUSIVE lock so any reader blocks until timeout!
    writer.execute("BEGIN EXCLUSIVE")
    try:
        locked_info = observer.probe_sqlite_readonly(
            locked_db,
            has_migration=True,
            query_timeout_secs=0.05,
        )
    finally:
        writer.execute("ROLLBACK")
        writer.close()

    assert locked_info["probe_blocked"] is True
    assert locked_info["quick_check_corrupt"] is False
    assert locked_info["errors"]

    sample_locked = _healthy_sample()
    sample_locked["sqlite"] = locked_info
    verdict_locked = observer.evaluate_sample(sample_locked, has_migration=True)
    assert verdict_locked["verdict"] == "needs_review"
    assert any("sqlite_quick_check_probe_error" in r or "sqlite_probe_errors" in r for r in verdict_locked["reasons"])
