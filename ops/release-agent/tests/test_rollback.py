from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

AGENT_DIR = Path(__file__).resolve().parent.parent
if str(AGENT_DIR) not in sys.path:
    sys.path.insert(0, str(AGENT_DIR))

import rollback  # noqa: E402


def _seed_valid_qsuite_db(path: Path, item_value: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.executescript(
        f"""
        CREATE TABLE schema_migrations(namespace TEXT, version INTEGER, name TEXT, checksum_sha256 TEXT, applied_at TEXT);
        INSERT INTO schema_migrations VALUES ('factor', 35, 'v35', 'abc', '2026-12-26T10:00:00Z');
        CREATE TABLE factors(id INTEGER PRIMARY KEY, label TEXT);
        INSERT INTO factors VALUES (1, '{item_value}');
        """
    )
    conn.commit()
    conn.close()


def _preflight_payload(
    *,
    rollback_mode: str = "ledger_rollback_from_target",
    prev_short: str = "111111111111",
    target_short: str = "222222222222",
    registry_ok: bool = True,
    evidence_exists: bool = False,
    backup_exists: bool = True,
    backup_contained: bool = True,
    backup_size: int = 4096,
    backup_ino: int = 98765,
    backup_error: str = "",
    live_db_size: int = 4096,
    free_bytes: int = 50_000,
) -> dict[str, Any]:
    bk_name = f"pre-release-{prev_short}-to-{target_short}.db"
    bk_path = f"/data/qsuite/backups/{bk_name}"
    return {
        "rollback_mode": rollback_mode,
        "restore_sha": prev_short + "0" * 52,
        "latest_succeeded_short": target_short if rollback_mode == "ledger_rollback_from_target" else prev_short,
        "latest_succeeded_prev_short": prev_short if rollback_mode == "ledger_rollback_from_target" else "000000000000",
        "registry_ok": registry_ok,
        "registry_errors": [] if registry_ok else [f"qsuite:{prev_short}: 404"],
        "allowed_backups_root": "/data/qsuite/backups",
        "evidence_dir": "/data/qsuite/backups/rolled-back-rel-99",
        "evidence_exists": evidence_exists,
        "backup_path": bk_path,
        "backup_real_path": bk_path,
        "backup_rel_in_backups": bk_name,
        "backup_exists": backup_exists,
        "backup_is_reg": backup_exists,
        "backup_contained": backup_contained,
        "backup_size_bytes": backup_size,
        "backup_ino": backup_ino,
        "backup_error": backup_error,
        "db_path": "/data/qsuite/db/qsuite.db",
        "live_db_size_bytes": live_db_size,
        "disk_root": "/data",
        "free_bytes": free_bytes,
    }


def test_rollback_no_migration_when_c_in_ledger_calls_deploy_rollback(tmp_path: Path) -> None:
    events: list[str] = []

    def mock_runner(cmd, **kwargs):
        if cmd[0] == "ssh":
            remote = cmd[-1]
            if remote.startswith("python3 - "):
                events.append("step1_preflight")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps(_preflight_payload(rollback_mode="ledger_rollback_from_target")), stderr=""
                )
            if "/api/health" in remote:
                events.append("step3_verify_health")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps({"status": "ok", "build_id": "111111111111-linux-x86_64"}),
                    stderr="",
                )
        if cmd[0].endswith("deploy-prod.sh"):
            assert "--rollback" in cmd
            assert "--after-db-restore" not in cmd
            assert "--health-timeout" in cmd
            assert "180" in cmd
            events.append("step2_deploy_rollback")
            return subprocess.CompletedProcess(cmd, 0, stdout="rollback ok\n", stderr="")
        raise AssertionError(f"unexpected command: {cmd}")

    res = rollback.rollback_release(
        host="qsuite-prod",
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=False,
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "rolled_back"
    assert res["rollback_mode"] == "ledger_rollback_from_target"
    assert res["verified_build_id"] == "111111111111-linux-x86_64"
    assert events == ["step1_preflight", "step2_deploy_rollback", "step3_verify_health"]


def test_rollback_b_to_c_failed_before_ledger_restores_b_directly_not_a(tmp_path: Path) -> None:
    """A->B succeeded in ledger, B->C failed before C written as succeeded:
    MUST restore B directly and NEVER invoke `deploy-prod.sh --rollback` (which would roll back to A).
    """
    events: list[str] = []

    def mock_runner(cmd, **kwargs):
        if cmd[0].endswith("deploy-prod.sh"):
            raise AssertionError("MUST NOT call deploy-prod.sh --rollback when latest succeeded is B!")
        if cmd[0] == "ssh":
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                events.append("step3_disk_recheck")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps({"backup_size_bytes": 4096, "live_db_size_bytes": 4096, "free_bytes": 50_000}),
                    stderr="",
                )
            if remote.startswith("python3 - "):
                events.append("step1_preflight")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(_preflight_payload(rollback_mode="direct_restore_to_baseline")),
                    stderr="",
                )
            if ":/backups:ro" in remote:
                events.append("step2_pre_stop_quick_check")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps({"ok": True, "rows": ["ok"]}), stderr=""
                )
            if "docker compose -f docker-compose.yml stop qsuited" in remote:
                events.append("step4_stop_qsuited")
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            if ":/data/qsuite" in remote and "docker run --rm" in remote:
                assert "db/qsuite.db" in remote
                assert "pre-release-111111111111-to-222222222222.db" in remote
                events.append("step5_container_restore")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        {
                            "ok": True,
                            "db_path": "/data/qsuite/db/qsuite.db",
                            "evidence_dir": "/data/qsuite/backups/rolled-back-rel-bc-fail",
                            "mode_octal": "0o600",
                            "quick_check": "ok",
                        }
                    ),
                    stderr="",
                )
            if remote.startswith("bash -s -- "):
                events.append("step6_direct_restore_to_b")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout="direct_restore_ok:111111111111-linux-x86_64\n", stderr=""
                )
            if "/api/health" in remote:
                events.append("step7_verify_health")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps({"status": "ok", "build_id": "111111111111-linux-x86_64"}),
                    stderr="",
                )
        raise AssertionError(f"unexpected command: {cmd}")

    res = rollback.rollback_release(
        host="qsuite-prod",
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        release_id="rel-bc-fail",
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "rolled_back"
    assert res["rollback_mode"] == "direct_restore_to_baseline"
    assert res["verified_build_id"] == "111111111111-linux-x86_64"
    assert events == [
        "step1_preflight",
        "step2_pre_stop_quick_check",
        "step3_disk_recheck",
        "step4_stop_qsuited",
        "step5_container_restore",
        "step6_direct_restore_to_b",
        "step7_verify_health",
    ]


def test_rollback_with_migration_c_in_ledger_7step_happy_path(tmp_path: Path) -> None:
    events: list[str] = []

    def mock_runner(cmd, **kwargs):
        if cmd[0] == "ssh":
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                events.append("step3_disk_recheck")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps({"backup_size_bytes": 4096, "live_db_size_bytes": 5000, "free_bytes": 50_000}),
                    stderr="",
                )
            if remote.startswith("python3 - "):
                events.append("step1_preflight")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(_preflight_payload(rollback_mode="ledger_rollback_from_target")),
                    stderr="",
                )
            if ":/backups:ro" in remote:
                assert "127.0.0.1:5000/qsuite:111111111111" in remote
                events.append("step2_pre_stop_quick_check")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps({"ok": True, "rows": ["ok"]}), stderr=""
                )
            if "docker compose -f docker-compose.yml stop qsuited" in remote:
                events.append("step4_stop_qsuited")
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            if ":/data/qsuite" in remote and "docker run --rm" in remote:
                assert "db/qsuite.db" in remote
                assert "98765" in remote  # exact inode passed to Step 5
                events.append("step5_container_restore")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        {
                            "ok": True,
                            "db_path": "/data/qsuite/db/qsuite.db",
                            "evidence_dir": "/data/qsuite/backups/rolled-back-rel-99",
                            "moved_files": ["qsuite.db", "qsuite.db-wal", "qsuite.db-shm"],
                            "mode_octal": "0o600",
                            "quick_check": "ok",
                        }
                    ),
                    stderr="",
                )
            if "/api/health" in remote:
                events.append("step7_verify_health")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps({"status": "ok", "build_id": "111111111111-linux-x86_64"}),
                    stderr="",
                )
        if cmd[0].endswith("deploy-prod.sh"):
            assert "--rollback" in cmd
            assert "--after-db-restore" in cmd
            assert "180" in cmd
            events.append("step6_deploy_after_restore")
            return subprocess.CompletedProcess(cmd, 0, stdout="ok\n", stderr="")
        raise AssertionError(f"unexpected command: {cmd}")

    res = rollback.rollback_release(
        host="qsuite-prod",
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        release_id="rel-99",
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "rolled_back"
    assert res["rollback_mode"] == "ledger_rollback_from_target"
    assert res["verified_build_id"] == "111111111111-linux-x86_64"
    assert len(res["steps"]) == 7
    assert events == [
        "step1_preflight",
        "step2_pre_stop_quick_check",
        "step3_disk_recheck",
        "step4_stop_qsuited",
        "step5_container_restore",
        "step6_deploy_after_restore",
        "step7_verify_health",
    ]


def test_rollback_halts_before_stop_on_ledger_mismatch_registry_or_existing_evidence(tmp_path: Path) -> None:
    def make_runner(payload: dict[str, Any]):
        def _run(cmd, **kwargs):
            if cmd[0] == "ssh" and cmd[-1].startswith("python3 - "):
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
            raise AssertionError(f"must halt at step 1 without calling {cmd}")
        return _run

    # 1. Ledger mismatch
    r1 = rollback.rollback_release(
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        repo_root=tmp_path,
        runner=make_runner(_preflight_payload(rollback_mode="mismatch")),
    )
    assert r1["status"] == "halted" and r1["halted_at_step"] == 1 and r1["qsuited_stopped"] is False

    # 2. Missing registry image for target B
    r2 = rollback.rollback_release(
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        repo_root=tmp_path,
        runner=make_runner(_preflight_payload(registry_ok=False)),
    )
    assert r2["status"] == "halted" and r2["halted_at_step"] == 1 and r2["qsuited_stopped"] is False

    # 3. Duplicate release_id evidence dir already exists
    r3 = rollback.rollback_release(
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        release_id="rel-dup",
        repo_root=tmp_path,
        runner=make_runner(_preflight_payload(evidence_exists=True)),
    )
    assert r3["status"] == "halted" and r3["halted_at_step"] == 1 and r3["qsuited_stopped"] is False


def test_rollback_migration_corrupt_backup_and_low_disk_halt_before_stop(tmp_path: Path) -> None:
    # Step 2 corrupt backup halts before stop
    def runner_step2_fail(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(
                cmd, 2, stdout=json.dumps({"ok": False, "error": "missing core tables"}), stderr=""
            )
        raise AssertionError(f"must halt at step 2 without calling {cmd}")

    r2 = rollback.rollback_release(
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        repo_root=tmp_path,
        runner=runner_step2_fail,
    )
    assert r2["status"] == "halted" and r2["halted_at_step"] == 2 and r2["qsuited_stopped"] is False

    # Step 3 fresh disk check halts when free < 1.5 * max(db, backup)
    def runner_step3_fail(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and "--step3-disk-check" in remote:
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps({"backup_size_bytes": 20_000, "live_db_size_bytes": 10_000, "free_bytes": 29_999}),
                stderr="",
            )
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps({"ok": True, "rows": ["ok"]}), stderr="")
        raise AssertionError(f"must halt at step 3 without calling {cmd}")

    r3 = rollback.rollback_release(
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        repo_root=tmp_path,
        runner=runner_step3_fail,
    )
    assert r3["status"] == "halted" and r3["halted_at_step"] == 3 and r3["qsuited_stopped"] is False


def test_pre_stop_argument_validation_blocks_bad_timeout_and_traversal() -> None:
    def never_called(cmd, **kwargs):
        raise AssertionError(f"must reject bad args before SSH: {cmd}")

    with pytest.raises(ValueError, match="health_timeout"):
        rollback.rollback_release(prev_short="111111111111", health_timeout=0, runner=never_called)

    for bad_rid in ("../escape", "a/b", ".leading-dot", "bad..id", "has space"):
        with pytest.raises(ValueError, match="release_id"):
            rollback.rollback_release(
                prev_short="111111111111",
                target_short="222222222222",
                release_id=bad_rid,
                runner=never_called,
            )

    with pytest.raises(ValueError, match="db_path"):
        rollback.rollback_release(
            prev_short="111111111111",
            compose_dir="/data/qsuite",
            db_path="/etc/passwd",
            runner=never_called,
        )


def test_verify_backup_file_local_rejects_empty_escape_and_handles_hash_uri(tmp_path: Path) -> None:
    backups_dir = tmp_path / "backups"
    backups_dir.mkdir()

    # 1. Empty 0-byte file rejected
    empty_file = backups_dir / "empty.db"
    empty_file.write_bytes(b"")
    r_empty = rollback.verify_backup_file_local(backups_dir, empty_file)
    assert r_empty["ok"] is False and "empty" in r_empty["error"]

    # 2. Empty SQLite DB (valid header, zero tables) rejected
    empty_sqlite = backups_dir / "empty-sqlite.db"
    conn = sqlite3.connect(empty_sqlite)
    conn.execute("CREATE TABLE dummy(x INT)")
    conn.commit()
    conn.close()
    r_no_tables = rollback.verify_backup_file_local(backups_dir, empty_sqlite)
    assert r_no_tables["ok"] is False and "missing core tables" in r_no_tables["error"]

    # 3. Symlink escaping backups_dir rejected
    outside = tmp_path / "outside.db"
    _seed_valid_qsuite_db(outside, "escaped")
    escaped_link = backups_dir / "escape.db"
    escaped_link.symlink_to(outside)
    r_esc = rollback.verify_backup_file_local(backups_dir, escaped_link)
    assert r_esc["ok"] is False and "escapes" in r_esc["error"]

    # 4. Valid backup with '#' and '?' in filename verified safely without URI truncation
    weird_name = backups_dir / "pre-release-111#222?v1.db"
    _seed_valid_qsuite_db(weird_name, "good_data")
    r_ok = rollback.verify_backup_file_local(backups_dir, weird_name)
    assert r_ok["ok"] is True
    assert r_ok["tables_verified"] == ["factors", "schema_migrations"]
    # Ensure no truncated prefix file was created!
    assert not (backups_dir / "pre-release-111").exists()


def test_restore_db_in_dir_uses_db_subdir_and_refuses_evidence_clobber(tmp_path: Path) -> None:
    data_dir = tmp_path / "qsuite"
    db_dir = data_dir / "db"
    backups_dir = data_dir / "backups"
    db_dir.mkdir(parents=True)
    backups_dir.mkdir(parents=True)

    backup_db = backups_dir / "pre-release-111111111111-to-222222222222.db"
    _seed_valid_qsuite_db(backup_db, "pre_migration_data")

    live_db = db_dir / "qsuite.db"
    _seed_valid_qsuite_db(live_db, "post_migration_data")
    (db_dir / "qsuite.db-wal").write_bytes(b"wal-evidence")
    (db_dir / "qsuite.db-shm").write_bytes(b"shm-evidence")
    orig_st = os.stat(live_db)

    base_ts = 1_700_000_000
    for i in range(3):
        old_dir = backups_dir / f"rolled-back-old-{i}"
        old_dir.mkdir()
        (old_dir / "qsuite.db").write_bytes(b"old")
        os.utime(old_dir, (base_ts + i, base_ts + i))

    chown_calls: list[tuple[Path, int, int]] = []
    res = rollback.restore_db_in_dir(
        data_dir,
        backup_db,
        release_id="current-rel",
        keep_rolled_back=2,
        chown_fn=lambda p, u, g: chown_calls.append((p, u, g)),
    )
    assert res["ok"] is True
    assert res["db_path"] == str(live_db)
    assert res["mode_octal"] == "0o600"
    assert (os.stat(live_db).st_mode & 0o777) == 0o600
    assert chown_calls[0][1:] == (orig_st.st_uid, orig_st.st_gid)

    evidence = backups_dir / "rolled-back-current-rel"
    assert (evidence / "qsuite.db").is_file()
    assert (evidence / "qsuite.db-wal").read_bytes() == b"wal-evidence"
    assert (evidence / "qsuite.db-shm").read_bytes() == b"shm-evidence"
    assert not (db_dir / "qsuite.db-wal").exists()
    assert not (db_dir / "qsuite.db-shm").exists()

    # Restored db/qsuite.db has pre-migration data.
    check_conn = sqlite3.connect(live_db)
    val = check_conn.execute("SELECT label FROM factors").fetchone()[0]
    check_conn.close()
    assert val == "pre_migration_data"

    # rolled-back-* GC kept strictly 2.
    assert len(res["gc_kept"]) == 2
    assert "rolled-back-current-rel" in res["gc_kept"]
    assert "rolled-back-old-2" in res["gc_kept"]
    assert set(res["gc_deleted"]) == {"rolled-back-old-0", "rolled-back-old-1"}

    # Re-running with the SAME release_id MUST fail rather than clobbering existing evidence!
    with pytest.raises(FileExistsError):
        rollback.restore_db_in_dir(
            data_dir,
            backup_db,
            release_id="current-rel",
            keep_rolled_back=2,
            chown_fn=lambda p, u, g: None,
        )
