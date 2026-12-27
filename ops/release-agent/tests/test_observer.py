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

    # 1. Verify default light mode with has_migration=True skips PRAGMA quick_check,
    # excludes same-minute worker_metrics, captures same-second fractional failure, and populates meta + core probes.
    info = observer.probe_sqlite_readonly(
        db_path, deploy_ts="2026-12-26T12:00:00Z", has_migration=True
    )
    assert info["db_exists"] is True
    assert info["check_mode"] == "light"
    assert info["integrity_probe"] == "ok"
    assert info["quick_check"] is None
    assert info["meta"]["page_count"] > 0
    assert info["meta"]["page_size"] > 0
    assert info["core_table_probes"]["schema_migrations"]["ok"] is True
    assert info["core_table_probes"]["tasks"]["max_rowid"] == 3
    assert info["schema_migrations"] == {"factor": 35, "jobs": 21}
    assert info["worker_metrics"]["active_workers"] == 0
    assert info["tasks"]["failed_since_deploy"] == 1
    assert info["task_events"]["failed_transitions"] == 1
    assert info["task_events"]["max_event_id"] == 11
    assert info["system_alerts"]["active_since_deploy"] == 0
    assert info["system_alerts"]["db_integrity_error_since_deploy"] == 0
    assert info["errors"] == []

    # Verify explicit quick-check-once runs PRAGMA quick_check with dedicated timeout.
    info_qc = observer.probe_sqlite_readonly(
        db_path,
        deploy_ts="2026-12-26T12:00:00Z",
        has_migration=True,
        sqlite_check_mode="quick-check-once",
    )
    assert info_qc["check_mode"] == "quick-check-once"
    assert info_qc["quick_check"] == "ok"
    assert info_qc["integrity_probe"] == "ok"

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
    assert any(
        "sqlite_probe_timeout" in r
        or "sqlite_quick_check_probe_error" in r
        or "sqlite_probe_errors" in r
        for r in verdict_locked["reasons"]
    )


def test_light_mode_corrupt_header_db_integrity_alert_and_expect_schema(tmp_path: Path) -> None:
    # 1. Corrupt SQLite header (<100 bytes / bad magic) -> hard_rollback
    bad_db = tmp_path / "corrupt.db"
    bad_db.write_bytes(b"not a valid sqlite file" * 8)
    bad_info = observer.probe_sqlite_readonly(bad_db, has_migration=True)
    assert bad_info["sqlite_corrupt"] is True
    assert bad_info["integrity_probe"] == "corrupt"
    s_bad = _healthy_sample()
    s_bad["sqlite"] = bad_info
    v_bad = observer.evaluate_sample(s_bad, has_migration=True)
    assert v_bad["verdict"] == "hard_rollback"
    assert any("sqlite_corrupt_detected" in r for r in v_bad["reasons"])

    # 2. db_integrity_error system_alert since deploy -> hard_rollback
    s_alert = _healthy_sample()
    s_alert["sqlite"]["system_alerts"] = {
        "active_total": 1,
        "active_since_deploy": 1,
        "db_integrity_error_since_deploy": 1,
        "active": [
            {
                "severity": "critical",
                "alert_reason": "db_integrity_error",
                "target_kind": "storage",
                "target_id": "sqlite",
                "occurrence_count": 1,
                "last_seen_at": "2026-12-26T12:01:00Z",
            }
        ],
    }
    v_alert = observer.evaluate_sample(s_alert)
    assert v_alert["verdict"] == "hard_rollback"
    assert any("sqlite_db_integrity_alert_since_deploy" in r for r in v_alert["reasons"])

    # 3. expect_schema assertion & empty schema_migrations on migration release -> hard_rollback
    s_ok = _healthy_sample()
    s_ok["sqlite"]["quick_check"] = None
    assert (
        observer.evaluate_sample(
            s_ok,
            has_migration=True,
            expect_schema={"factor": 35, "jobs": 21},
        )["verdict"]
        == "healthy"
    )
    v_mismatch = observer.evaluate_sample(
        s_ok,
        has_migration=True,
        expect_schema={"factor": 36},
    )
    assert v_mismatch["verdict"] == "hard_rollback"
    assert any("sqlite_schema_version_mismatch" in r for r in v_mismatch["reasons"])

    s_empty_mig = _healthy_sample()
    s_empty_mig["sqlite"]["quick_check"] = None
    s_empty_mig["sqlite"]["schema_migrations"] = {}
    v_empty_mig = observer.evaluate_sample(s_empty_mig, has_migration=True)
    assert v_empty_mig["verdict"] == "hard_rollback"
    assert any("sqlite_schema_migrations_missing" in r for r in v_empty_mig["reasons"])


def test_quick_check_once_runs_only_round_1_and_updates_progress(tmp_path: Path) -> None:
    run_dir = tmp_path / "run-qc"
    progress_file = tmp_path / "current_release.json"
    captured_cfgs: list[dict[str, Any]] = []

    def mock_ssh(cmd, **kwargs):
        import base64

        cfg = json.loads(base64.b64decode(cmd[-1]).decode("utf-8"))
        captured_cfgs.append(cfg)
        sample = _healthy_sample()
        sample["sqlite"]["check_mode"] = cfg["sqlite_check_mode"]
        sample["sqlite"]["quick_check"] = "ok" if cfg["run_quick_check"] else None
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(sample), stderr="")

    res = observer.observe_release(
        host="qsuite-prod",
        expected_build_id="aabbccddeeff-linux-x86_64",
        has_migration=True,
        sqlite_check_mode="quick-check-once",
        quick_check_timeout_secs=25.0,
        rounds=3,
        interval_secs=0.0,
        run_dir=run_dir,
        progress_file=progress_file,
        release_id="rel-qc-1",
        target_sha="a" * 64,
        from_sha="b" * 64,
        ssh_runner=mock_ssh,
    )
    assert res["verdict"] == "healthy"
    assert res["check_mode"] == "quick-check-once"
    assert [c["run_quick_check"] for c in captured_cfgs] == [True, False, False]
    assert [c["sqlite_check_mode"] for c in captured_cfgs] == [
        "quick-check-once",
        "light",
        "light",
    ]
    assert captured_cfgs[0]["quick_check_timeout_secs"] == 25.0

    obs_lines = [
        json.loads(ln)
        for ln in (run_dir / "observations.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert [ln["check_mode"] for ln in obs_lines] == ["quick-check-once", "light", "light"]

    prog = json.loads(progress_file.read_text(encoding="utf-8"))
    assert prog["stage"] == "observing"
    assert prog["observation"] == {"round": 3, "total_rounds": 3, "last_verdict": "healthy"}
    assert prog["target_short"] == "a" * 12
    assert prog["from_short"] == "b" * 12


def test_observe_release_needs_review_marks_halted_and_remote_progress_error_non_fatal(
    tmp_path: Path,
) -> None:
    progress_file = tmp_path / "current_release.json"
    calls = 0

    def mock_ssh(cmd, **kwargs):
        nonlocal calls
        calls += 1
        # Probe calls have 1 arg after `-`; remote progress writes have 2 args after `-`.
        if len(cmd) >= 2 and cmd[-2] == "/data/qsuite":
            return subprocess.CompletedProcess(cmd, 255, stdout="", stderr="ssh write transient error")
        sample = _healthy_sample()
        sample["sqlite"]["quick_check"] = None
        sample["logs"]["http_5xx_count"] = 2
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(sample), stderr="")

    res = observer.observe_release(
        host="qsuite-prod",
        expected_build_id="aabbccddeeff-linux-x86_64",
        rounds=2,
        interval_secs=0.0,
        update_remote_progress=True,
        progress_file=progress_file,
        release_id="rel-review-1",
        target_sha="c" * 64,
        from_sha="d" * 64,
        ssh_runner=mock_ssh,
    )
    assert res["verdict"] == "needs_review"
    assert res["progress_warnings"]
    prog = json.loads(progress_file.read_text(encoding="utf-8"))
    assert prog["stage"] == "halted"
    assert prog["finished_at"] is not None
    assert prog["observation"] == {"round": 2, "total_rounds": 2, "last_verdict": "needs_review"}
    assert "http_5xx_detected" in (prog["summary"] or "")


def test_next_utc_minute_prefix_and_parse_expect_schema() -> None:
    assert observer.next_utc_minute_prefix("2026-12-26T12:00:35Z") == "2026-12-26T12:01"
    assert observer.next_utc_minute_prefix("2026-12-26T23:59:59.999Z") == "2026-12-27T00:00"
    assert observer.next_utc_minute_prefix("") == ""
    assert observer.parse_expect_schema(["factor=35", "jobs=21"]) == {"factor": 35, "jobs": 21}


def test_maintenance_events_db_integrity_error_triggers_hard_rollback(tmp_path: Path) -> None:
    db_path = tmp_path / "qsuite.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        PRAGMA journal_mode=WAL;
        CREATE TABLE schema_migrations (namespace TEXT, version INTEGER);
        INSERT INTO schema_migrations VALUES ('factor', 36);
        CREATE TABLE maintenance_events (
            id INTEGER PRIMARY KEY,
            event_type TEXT NOT NULL,
            status TEXT NOT NULL,
            title TEXT NOT NULL,
            summary TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            is_storage_alert INTEGER NOT NULL DEFAULT 0
        );
        -- Pre-deploy pending integrity alert (should NOT trigger)
        INSERT INTO maintenance_events VALUES (
            1, 'db_integrity_error', 'pending', 'old', 'old', '{}',
            '2026-12-27T00:00:00Z', '2026-12-27T00:00:00Z', 1
        );
        -- Post-deploy resolved integrity alert (should NOT trigger)
        INSERT INTO maintenance_events VALUES (
            2, 'db_integrity_error', 'resolved', 'fixed', 'fixed', '{}',
            '2026-12-27T02:00:00Z', '2026-12-27T02:05:00Z', 1
        );
        -- Post-deploy pending non-integrity storage alert (should NOT trigger hard_rollback)
        INSERT INTO maintenance_events VALUES (
            3, 'disk_low_space', 'pending', 'disk', 'disk', '{}',
            '2026-12-27T02:01:00Z', '2026-12-27T02:01:00Z', 1
        );
        """
    )
    conn.commit()

    # Control: none of the above trigger hard_rollback.
    info_clean = observer.probe_sqlite_readonly(
        db_path, deploy_ts="2026-12-27T01:00:00Z", sqlite_check_mode="light"
    )
    assert info_clean["maintenance_events"]["db_integrity_error_since_deploy"] == 0
    s_clean = _healthy_sample()
    s_clean["sqlite"] = info_clean
    assert observer.evaluate_sample(s_clean)["verdict"] == "healthy"

    # Insert real StorageMaintenanceWorker db_integrity_error after deploy.
    conn.execute(
        """
        INSERT INTO maintenance_events VALUES (
            4, 'db_integrity_error', 'pending', 'SQLite integrity check failed',
            'corrupt btree', '{}', '2026-12-27T02:10:00Z', '2026-12-27T02:10:00Z', 1
        )
        """
    )
    conn.commit()
    conn.close()

    info_bad = observer.probe_sqlite_readonly(
        db_path, deploy_ts="2026-12-27T01:00:00Z", sqlite_check_mode="light"
    )
    assert info_bad["maintenance_events"]["db_integrity_error_since_deploy"] == 1
    s_bad = _healthy_sample()
    s_bad["sqlite"] = info_bad
    verdict = observer.evaluate_sample(s_bad)
    assert verdict["verdict"] == "hard_rollback"
    assert any("sqlite_db_integrity_alert_since_deploy" in r for r in verdict["reasons"])


def test_system_alerts_db_integrity_error_beyond_limit_20_triggers_hard_rollback(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "qsuite.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        PRAGMA journal_mode=WAL;
        CREATE TABLE schema_migrations (namespace TEXT, version INTEGER);
        INSERT INTO schema_migrations VALUES ('factor', 36);
        CREATE TABLE system_alerts (
            alert_id INTEGER PRIMARY KEY,
            severity TEXT,
            alert_reason TEXT,
            target_kind TEXT,
            target_id TEXT,
            occurrence_count INTEGER,
            status TEXT,
            last_seen_at TEXT
        );
        """
    )
    # 24 newer non-integrity alerts push db_integrity_error past ORDER BY last_seen_at DESC LIMIT 20.
    conn.execute(
        "INSERT INTO system_alerts VALUES (1, 'critical', 'db_integrity_error', 'db', 'qsuite', 1, 'active', '2026-12-27T01:00:01Z')"
    )
    for idx in range(2, 26):
        conn.execute(
            "INSERT INTO system_alerts VALUES (?, 'warn', 'task_stalled', 'task', ?, 1, 'active', ?)",
            (idx, f"t-{idx}", f"2026-12-27T01:00:{idx:02d}Z"),
        )
    conn.commit()
    conn.close()

    info = observer.probe_sqlite_readonly(
        db_path, deploy_ts="2026-12-27T01:00:00Z", sqlite_check_mode="light"
    )
    assert len(info["system_alerts"]["active"]) == 20
    assert info["system_alerts"]["db_integrity_error_since_deploy"] == 1
    sample = _healthy_sample()
    sample["sqlite"] = info
    verdict = observer.evaluate_sample(sample)
    assert verdict["verdict"] == "hard_rollback"
    assert any("sqlite_db_integrity_alert_since_deploy" in r for r in verdict["reasons"])


def test_split_min_max_rowid_uses_search_not_scan(tmp_path: Path) -> None:
    db_path = tmp_path / "qsuite.db"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE tasks (task_id INTEGER PRIMARY KEY, status TEXT)")
    conn.executemany(
        "INSERT INTO tasks VALUES (?, 'completed')", [(i,) for i in range(1, 200)]
    )
    conn.commit()
    plan = conn.execute(
        'EXPLAIN QUERY PLAN SELECT (SELECT MIN(rowid) FROM "tasks"), (SELECT MAX(rowid) FROM "tasks")'
    ).fetchall()
    conn.close()
    plan_text = "\n".join(str(r[-1]) for r in plan)
    assert "SEARCH tasks" in plan_text
    assert "SCAN tasks" not in plan_text
    assert 'SELECT MIN(rowid), MAX(rowid) FROM' not in observer.REMOTE_PROBE_SCRIPT


def test_quick_check_once_round1_needs_review_is_sticky(tmp_path: Path) -> None:
    progress_file = tmp_path / "current_release.json"
    call_idx = 0

    def mock_ssh(cmd, **kwargs):
        nonlocal call_idx
        call_idx += 1
        sample = _healthy_sample()
        if call_idx == 1:
            sample["sqlite"]["check_mode"] = "quick-check-once"
            sample["sqlite"]["quick_check"] = "error: interrupted"
            sample["sqlite"]["quick_check_probe_error"] = True
            sample["sqlite"]["probe_timeout"] = True
            sample["sqlite"]["probe_blocked"] = True
            sample["sqlite"]["errors"] = ["quick_check: interrupted"]
        else:
            sample["sqlite"]["check_mode"] = "light"
            sample["sqlite"]["quick_check"] = None
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(sample), stderr="")

    res = observer.observe_release(
        host="qsuite-prod",
        expected_build_id="aabbccddeeff-linux-x86_64",
        sqlite_check_mode="quick-check-once",
        rounds=3,
        interval_secs=0.0,
        progress_file=progress_file,
        release_id="rel-sticky-1",
        target_sha="a" * 64,
        from_sha="b" * 64,
        ssh_runner=mock_ssh,
    )
    assert res["verdict"] == "needs_review"
    assert any("sqlite_quick_check_probe_error" in r for r in res["reasons"])
    prog = json.loads(progress_file.read_text(encoding="utf-8"))
    assert prog["stage"] == "halted"
    assert prog["observation"]["last_verdict"] == "needs_review"

    # Control: Round 1 quick_check=="ok" with transient worker_426 converges to healthy on Round 2.
    call_idx = 0

    def mock_ssh_converges(cmd, **kwargs):
        nonlocal call_idx
        call_idx += 1
        sample = _healthy_sample()
        if call_idx == 1:
            sample["sqlite"]["check_mode"] = "quick-check-once"
            sample["sqlite"]["quick_check"] = "ok"
            sample["logs"]["worker_426_count"] = 2
            sample["sqlite"]["worker_metrics"]["active_workers"] = 0
        else:
            sample["sqlite"]["check_mode"] = "light"
            sample["sqlite"]["quick_check"] = None
            sample["sqlite"]["worker_metrics"]["active_workers"] = 2
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(sample), stderr="")

    res_ok = observer.observe_release(
        host="qsuite-prod",
        expected_build_id="aabbccddeeff-linux-x86_64",
        sqlite_check_mode="quick-check-once",
        rounds=2,
        interval_secs=0.0,
        ssh_runner=mock_ssh_converges,
    )
    assert res_ok["verdict"] == "healthy"


def test_quick_check_busy_timeout_matches_quick_check_budget(
    tmp_path: Path, monkeypatch
) -> None:
    import threading
    import time

    db_path = tmp_path / "lock_test.db"
    init_conn = sqlite3.connect(db_path)
    init_conn.execute("PRAGMA journal_mode=DELETE;")
    init_conn.execute("CREATE TABLE schema_migrations (namespace TEXT, version INTEGER)")
    init_conn.execute("INSERT INTO schema_migrations VALUES ('factor', 36)")
    init_conn.commit()
    init_conn.close()

    real_connect = sqlite3.connect

    def _run_with_lock(
        *, query_timeout: float, qc_timeout: float, lock_hold_secs: float
    ) -> dict[str, Any]:
        observed_busy_after: list[int] = []

        class _LockInjectConn(sqlite3.Connection):
            def execute(self, sql: str, *args, **kwargs):
                if sql.strip().upper().startswith("PRAGMA QUICK_CHECK"):
                    locked = threading.Event()

                    def _hold_exclusive() -> None:
                        w = real_connect(db_path, isolation_level=None)
                        try:
                            w.execute("BEGIN EXCLUSIVE;")
                            locked.set()
                            time.sleep(lock_hold_secs)
                        finally:
                            try:
                                w.execute("ROLLBACK;")
                            finally:
                                w.close()

                    t = threading.Thread(target=_hold_exclusive, daemon=True)
                    t.start()
                    assert locked.wait(timeout=2.0)
                    try:
                        return super().execute(sql, *args, **kwargs)
                    finally:
                        t.join(timeout=2.0)
                if sql.strip().upper().startswith("SELECT NAMESPACE, MAX(VERSION)"):
                    observed_busy_after.append(
                        int(super().execute("PRAGMA busy_timeout;").fetchone()[0])
                    )
                return super().execute(sql, *args, **kwargs)

        def _connect_proxy(*args, **kwargs):
            kwargs["factory"] = _LockInjectConn
            return real_connect(*args, **kwargs)

        monkeypatch.setattr(observer.sqlite3, "connect", _connect_proxy)
        info = observer.probe_sqlite_readonly(
            db_path,
            sqlite_check_mode="quick-check-once",
            run_quick_check=True,
            query_timeout_secs=query_timeout,
            quick_check_timeout_secs=qc_timeout,
        )
        assert observed_busy_after == [int(round(query_timeout * 1000))]
        return info

    # Case A: query_timeout=0.5s, quick_check_timeout=0.01s, lock held 0.15s -> MUST time out (needs_review).
    info_short_qc = _run_with_lock(
        query_timeout=0.5, qc_timeout=0.01, lock_hold_secs=0.15
    )
    assert info_short_qc["quick_check_probe_error"] is True
    assert info_short_qc["probe_timeout"] is True
    assert info_short_qc["quick_check"] != "ok"

    # Case B: query_timeout=0.03s, quick_check_timeout=0.5s, lock held 0.08s -> MUST wait and pass ("ok").
    info_long_qc = _run_with_lock(
        query_timeout=0.03, qc_timeout=0.5, lock_hold_secs=0.08
    )
    assert info_long_qc["quick_check"] == "ok"
    assert info_long_qc["quick_check_probe_error"] is False


def test_expect_schema_enforces_exact_equality() -> None:
    sample = _healthy_sample()
    sample["sqlite"]["schema_migrations"] = {"factor": 36, "jobs": 21}

    # Exact match -> healthy
    ok = observer.evaluate_sample(sample, expect_schema={"factor": 36, "jobs": 21})
    assert ok["verdict"] == "healthy"

    # Actual > expected (36 != 35) -> hard_rollback (exact match, not >=)
    higher = observer.evaluate_sample(sample, expect_schema={"factor": 35})
    assert higher["verdict"] == "hard_rollback"
    assert any(
        "sqlite_schema_version_mismatch" in r and "expected=35" in r
        for r in higher["reasons"]
    )

    # Actual < expected (36 != 37) -> hard_rollback
    lower = observer.evaluate_sample(sample, expect_schema={"factor": 37})
    assert lower["verdict"] == "hard_rollback"


def test_missing_sqlite_section_always_needs_review() -> None:
    for has_mig in (False, True):
        sample = _healthy_sample()
        sample["sqlite"] = {}
        verdict = observer.evaluate_sample(sample, has_migration=has_mig)
        assert verdict["verdict"] == "needs_review"
        assert any("sqlite_probe_missing" in r for r in verdict["reasons"])
