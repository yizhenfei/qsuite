from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

AGENT_DIR = Path(__file__).resolve().parent.parent
if str(AGENT_DIR) not in sys.path:
    sys.path.insert(0, str(AGENT_DIR))

import rollback  # noqa: E402


def test_rollback_no_migration_fast_path(tmp_path: Path) -> None:
    invocations: list[list[str]] = []

    def mock_runner(cmd, **kwargs):
        invocations.append(list(cmd))
        if cmd[0].endswith("deploy-prod.sh"):
            assert "--rollback" in cmd
            assert "--after-db-restore" not in cmd
            assert "--health-timeout" in cmd
            assert "180" in cmd
            return subprocess.CompletedProcess(cmd, 0, stdout="rollback ok\n", stderr="")
        if cmd[0] == "ssh" and "/api/health" in cmd[-1]:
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
        has_migration=False,
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "rolled_back"
    assert res["path"] == "no_migration_fast_rollback"
    assert res["verified_build_id"] == "111111111111-linux-x86_64"
    assert len(invocations) == 2


def test_rollback_with_migration_7step_happy_path(tmp_path: Path) -> None:
    events: list[str] = []

    def mock_runner(cmd, **kwargs):
        if cmd[0] == "ssh":
            remote = cmd[-1]
            if remote.startswith("python3 - "):
                events.append("step1_locate")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        {
                            "backup_path": "/data/qsuite/backups/pre-release-111111111111-to-222222222222.db",
                            "exists": True,
                            "backup_size_bytes": 1000,
                            "live_db_size_bytes": 1200,
                            "disk_root": "/data",
                            "free_bytes": 5000,
                        }
                    ),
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
                assert "127.0.0.1:5000/qsuite:111111111111" in remote
                events.append("step5_container_restore")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        {
                            "ok": True,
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
    assert res["path"] == "migration_7step_restore"
    assert res["verified_build_id"] == "111111111111-linux-x86_64"
    assert res["evidence_dir"] == "/data/qsuite/backups/rolled-back-rel-99"
    assert len(res["steps"]) == 7
    assert events == [
        "step1_locate",
        "step2_pre_stop_quick_check",
        "step4_stop_qsuited",
        "step5_container_restore",
        "step6_deploy_after_restore",
        "step7_verify_health",
    ]


def test_rollback_migration_corrupt_backup_halts_before_stopping_qsuited(tmp_path: Path) -> None:
    stopped = False

    def mock_runner(cmd, **kwargs):
        nonlocal stopped
        remote = cmd[-1]
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    {
                        "backup_path": "/data/qsuite/backups/pre-release-111111111111-to-222222222222.db",
                        "exists": True,
                        "backup_size_bytes": 1000,
                        "live_db_size_bytes": 1000,
                        "disk_root": "/data",
                        "free_bytes": 10000,
                    }
                ),
                stderr="",
            )
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(
                cmd,
                2,
                stdout=json.dumps({"ok": False, "rows": ["database disk image is malformed"]}),
                stderr="",
            )
        if "stop qsuited" in remote:
            stopped = True
        raise AssertionError(f"must halt at step 2 without calling {cmd}")

    res = rollback.rollback_release(
        host="qsuite-prod",
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "halted"
    assert res["halted_at_step"] == 2
    assert res["qsuited_stopped"] is False
    assert stopped is False


def test_rollback_migration_insufficient_disk_halts_before_stopping_qsuited(tmp_path: Path) -> None:
    def mock_runner(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    {
                        "backup_path": "/data/qsuite/backups/pre-release-111111111111-to-222222222222.db",
                        "exists": True,
                        "backup_size_bytes": 10_000,
                        "live_db_size_bytes": 10_000,
                        "disk_root": "/data",
                        "free_bytes": 14_999,  # Strictly < 1.5 * 10_000 = 15_000
                    }
                ),
                stderr="",
            )
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps({"ok": True, "rows": ["ok"]}), stderr=""
            )
        raise AssertionError(f"must halt at step 3 without calling {cmd}")

    res = rollback.rollback_release(
        host="qsuite-prod",
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "halted"
    assert res["halted_at_step"] == 3
    assert res["qsuited_stopped"] is False


def test_rollback_migration_missing_backup_halts_at_step1(tmp_path: Path) -> None:
    def mock_runner(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    {
                        "backup_path": "/data/qsuite/backups/pre-release-111111111111-to-222222222222.db",
                        "exists": False,
                        "backup_size_bytes": 0,
                        "live_db_size_bytes": 1000,
                        "disk_root": "/data",
                        "free_bytes": 100_000,
                    }
                ),
                stderr="",
            )
        raise AssertionError(f"must halt at step 1 without calling {cmd}")

    res = rollback.rollback_release(
        host="qsuite-prod",
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "halted"
    assert res["halted_at_step"] == 1
    assert res["qsuited_stopped"] is False


def test_restore_db_in_dir_preserves_evidence_owner_mode_and_gc_keep_2(tmp_path: Path) -> None:
    data_dir = tmp_path / "qsuite"
    backups_dir = data_dir / "backups"
    backups_dir.mkdir(parents=True)

    # Create valid pre-migration backup DB
    backup_db = backups_dir / "pre-release-prev-to-new.db"
    conn = sqlite3.connect(backup_db)
    conn.execute("CREATE TABLE items(val TEXT)")
    conn.execute("INSERT INTO items VALUES ('pre_migration_data')")
    conn.commit()
    conn.close()

    # Create current (migrated/broken) DB + WAL + SHM
    live_db = data_dir / "qsuite.db"
    conn2 = sqlite3.connect(live_db)
    conn2.execute("CREATE TABLE items(val TEXT)")
    conn2.execute("INSERT INTO items VALUES ('post_migration_data')")
    conn2.commit()
    conn2.close()
    (data_dir / "qsuite.db-wal").write_bytes(b"wal-evidence")
    (data_dir / "qsuite.db-shm").write_bytes(b"shm-evidence")

    orig_st = os.stat(live_db)

    # Seed 3 historical rolled-back-* directories so GC must keep only 2 (newest old + current)
    base_ts = 1_700_000_000
    for i in range(3):
        old_dir = backups_dir / f"rolled-back-old-{i}"
        old_dir.mkdir()
        (old_dir / "qsuite.db").write_bytes(b"old")
        os.utime(old_dir, (base_ts + i, base_ts + i))

    chown_calls: list[tuple[Path, int, int]] = []

    def spy_chown(path: Path, uid: int, gid: int) -> None:
        chown_calls.append((path, uid, gid))

    res = rollback.restore_db_in_dir(
        data_dir,
        backup_db,
        release_id="current-rel",
        keep_rolled_back=2,
        chown_fn=spy_chown,
    )
    assert res["ok"] is True
    assert res["quick_check"] == "ok"
    assert res["mode_octal"] == "0o600"
    assert (os.stat(live_db).st_mode & 0o777) == 0o600
    assert len(chown_calls) == 1
    assert chown_calls[0][1:] == (orig_st.st_uid, orig_st.st_gid)

    # Original files moved to evidence directory (never rm'd); WAL/SHM cleared from data_dir.
    evidence = backups_dir / "rolled-back-current-rel"
    assert (evidence / "qsuite.db").is_file()
    assert (evidence / "qsuite.db-wal").read_bytes() == b"wal-evidence"
    assert (evidence / "qsuite.db-shm").read_bytes() == b"shm-evidence"
    assert not (data_dir / "qsuite.db-wal").exists()
    assert not (data_dir / "qsuite.db-shm").exists()

    # Restored live DB has pre-migration data.
    check_conn = sqlite3.connect(live_db)
    val = check_conn.execute("SELECT val FROM items").fetchone()[0]
    check_conn.close()
    assert val == "pre_migration_data"

    # rolled-back-* GC kept at most 2: current-rel + old-2; evicted old-0 and old-1.
    assert len(res["gc_kept"]) == 2
    assert "rolled-back-current-rel" in res["gc_kept"]
    assert "rolled-back-old-2" in res["gc_kept"]
    assert set(res["gc_deleted"]) == {"rolled-back-old-0", "rolled-back-old-1"}
    assert not (backups_dir / "rolled-back-old-0").exists()
    assert not (backups_dir / "rolled-back-old-1").exists()
