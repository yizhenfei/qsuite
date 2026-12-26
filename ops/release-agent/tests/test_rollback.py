from __future__ import annotations

import io
import json
import os
import sqlite3
import subprocess
import sys
import urllib.error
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
    ledger_has_migration: bool = False,
    effective_has_migration: bool = True,
    sha_conflict_error: str = "",
    registry_ok: bool = True,
    registry_errors: list[str] | None = None,
    db_path_error: str = "",
    evidence_lexists: bool = False,
    backup_exists: bool = True,
    backup_contained: bool = True,
    backup_size: int = 4096,
    backup_dev: int = 100,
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
        "resolved_target_short": target_short,
        "resolved_target_sha": target_short + "0" * 52,
        "latest_succeeded_short": target_short if rollback_mode == "ledger_rollback_from_target" else prev_short,
        "latest_succeeded_prev_short": prev_short if rollback_mode == "ledger_rollback_from_target" else "000000000000",
        "sha_conflict_error": sha_conflict_error,
        "ledger_has_migration": ledger_has_migration,
        "effective_has_migration": effective_has_migration,
        "registry_ok": registry_ok,
        "registry_errors": registry_errors if registry_errors is not None else ([] if registry_ok else [f"qsuite:{prev_short}: 404"]),
        "db_path": "/data/qsuite/db/qsuite.db",
        "db_path_error": db_path_error,
        "allowed_backups_root": "/data/qsuite/backups",
        "evidence_dir": "/data/qsuite/backups/rolled-back-rel-99",
        "evidence_lexists": evidence_lexists,
        "expected_backup_name": bk_name,
        "backup_path": bk_path,
        "backup_real_path": bk_path,
        "backup_exists": backup_exists,
        "backup_is_reg": backup_exists,
        "backup_contained": backup_contained,
        "backup_size_bytes": backup_size,
        "backup_dev": backup_dev,
        "backup_ino": backup_ino,
        "backup_error": backup_error,
        "live_db_size_bytes": live_db_size,
        "disk_root": "/data",
        "free_bytes": free_bytes,
    }


def _step2_ok_payload(sha256: str = "a" * 64, dev: int = 100, ino: int = 98765, size: int = 4096) -> str:
    return json.dumps(
        {
            "ok": True,
            "rows": ["ok"],
            "sha256": sha256,
            "st_dev": dev,
            "st_ino": ino,
            "size_bytes": size,
            "table_counts": {"schema_migrations": 1, "factors": 1},
        }
    )


def _step3_ok_payload(size: int = 4096, dev: int = 100, ino: int = 98765, live: int = 4096, free: int = 50_000) -> str:
    return json.dumps(
        {
            "backup_size_bytes": size,
            "backup_dev": dev,
            "backup_ino": ino,
            "backup_is_symlink": False,
            "live_db_size_bytes": live,
            "free_bytes": free,
        }
    )


def test_rollback_no_migration_when_c_in_ledger_calls_deploy_rollback(tmp_path: Path) -> None:
    events: list[str] = []

    def mock_runner(cmd, **kwargs):
        if cmd[0] == "ssh":
            remote = cmd[-1]
            if remote.startswith("python3 - "):
                events.append("step1_preflight")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        _preflight_payload(
                            rollback_mode="ledger_rollback_from_target",
                            effective_has_migration=False,
                        )
                    ),
                    stderr="",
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


def test_rollback_b_to_c_failed_forces_migration_from_ledger_even_when_flag_omitted(tmp_path: Path) -> None:
    """When C failed with has_migration=true in ledger and caller omits --has-migration,
    rollback MUST still force Path B DB restore and restore B directly (never jump to A).
    """
    events: list[str] = []
    sha = "b" * 64

    def mock_runner(cmd, **kwargs):
        if cmd[0].endswith("deploy-prod.sh"):
            raise AssertionError("MUST NOT call deploy-prod.sh --rollback when latest succeeded is B!")
        if cmd[0] == "ssh":
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                events.append("step3_disk_recheck")
                return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(), stderr="")
            if remote.startswith("python3 - "):
                events.append("step1_preflight")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        _preflight_payload(
                            rollback_mode="direct_restore_to_baseline",
                            ledger_has_migration=True,
                            effective_has_migration=True,
                        )
                    ),
                    stderr="",
                )
            if ":/backups:ro" in remote:
                events.append("step2_pre_stop_quick_check")
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "docker compose -f docker-compose.yml stop qsuited" in remote:
                events.append("step4_stop_qsuited")
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            if ":/data/qsuite" in remote and "docker run --rm" in remote:
                assert sha in remote
                assert "db/qsuite.db" in remote
                events.append("step5_container_restore")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        {
                            "ok": True,
                            "db_path": "/data/qsuite/db/qsuite.db",
                            "restored_sha256": sha,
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
        has_migration=False,  # Intentionally omitted by caller!
        release_id="rel-bc-fail",
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "rolled_back"
    assert res["path"] == "migration_7step_restore"
    assert res["rollback_mode"] == "direct_restore_to_baseline"
    assert res["verified_sha256"] == sha
    assert res["steps"][0]["forced_migration_from_ledger"] is True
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
    sha = "c" * 64

    def mock_runner(cmd, **kwargs):
        if cmd[0] == "ssh":
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                events.append("step3_disk_recheck")
                return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(live=5000), stderr="")
            if remote.startswith("python3 - "):
                events.append("step1_preflight")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps(_preflight_payload(rollback_mode="ledger_rollback_from_target")), stderr=""
                )
            if ":/backups:ro" in remote:
                assert "127.0.0.1:5000/qsuite:111111111111" in remote
                events.append("step2_pre_stop_quick_check")
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "docker compose -f docker-compose.yml stop qsuited" in remote:
                events.append("step4_stop_qsuited")
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            if ":/data/qsuite" in remote and "docker run --rm" in remote:
                assert sha in remote
                events.append("step5_container_restore")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        {
                            "ok": True,
                            "db_path": "/data/qsuite/db/qsuite.db",
                            "restored_sha256": sha,
                            "evidence_dir": "/data/qsuite/backups/rolled-back-rel-99",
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
    assert res["verified_sha256"] == sha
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


def test_all_pre_stop_argument_failures_return_status_halted_not_failed(capsys) -> None:
    """All 8 illegal release_id classes, non-positive timeout, SHA/build_id conflicts,
    and db_path escapes MUST return status='halted' before SSH (never 'failed').
    """
    def never_called(cmd, **kwargs):
        raise AssertionError(f"must halt at step 0 without SSH: {cmd}")

    # Non-positive health_timeout
    for bad_timeout in (0, -5):
        r = rollback.rollback_release(
            prev_short="111111111111",
            target_short="222222222222",
            health_timeout=bad_timeout,
            runner=never_called,
        )
        assert r["status"] == "halted" and r["halted_at_step"] == 0 and r["qsuited_stopped"] is False

    # CLI exit code is 2 and JSON status is "halted"
    rc = rollback.main(["--prev-short", "111111111111", "--health-timeout", "0", "--json"])
    assert rc == 2
    cli_doc = json.loads(capsys.readouterr().out)
    assert cli_doc["status"] == "halted"

    # All 8 classes of illegal release_id
    illegal_ids = [
        "",               # 1. empty
        "../escape",      # 2. parent traversal
        "foo/bar",        # 3. forward slash
        "foo\\bar",       # 4. backslash
        ".hidden",        # 5. leading dot
        "-leading-dash",  # 6. leading hyphen
        "has space",      # 7. whitespace / metacharacter
        "a" * 129,        # 8. overlong (> 128 chars)
        "rel\x00null",    # bonus: null byte
        "rel..mid",       # bonus: embedded ..
    ]
    for bad_rid in illegal_ids:
        r = rollback.rollback_release(
            prev_short="111111111111",
            target_short="222222222222",
            release_id=bad_rid,
            runner=never_called,
        )
        assert r["status"] == "halted", f"expected halted for release_id={bad_rid!r}, got {r}"
        assert r["qsuited_stopped"] is False

    # Long/short SHA conflict and wrong prev_build_id caught at Step 0
    r_prev_sha = rollback.rollback_release(
        prev_short="111111111111",
        prev_sha="aaaaaaaaaaaa" + "0" * 52,
        target_short="222222222222",
        runner=never_called,
    )
    assert r_prev_sha["status"] == "halted" and "conflicts" in r_prev_sha["reason"]

    r_target_sha = rollback.rollback_release(
        prev_short="111111111111",
        target_short="222222222222",
        target_sha="bbbbbbbbbbbb" + "0" * 52,
        runner=never_called,
    )
    assert r_target_sha["status"] == "halted" and "conflicts" in r_target_sha["reason"]

    r_build_id = rollback.rollback_release(
        prev_short="111111111111",
        prev_build_id="999999999999-linux-x86_64",
        target_short="222222222222",
        runner=never_called,
    )
    assert r_build_id["status"] == "halted" and "prev_build_id" in r_build_id["reason"]

    # db_path escaping compose_dir or pointing inside backups/
    for bad_db in ("/etc/passwd", "/data/qsuite/backups/pre-release-111111111111-to-222222222222.db"):
        r_db = rollback.rollback_release(
            prev_short="111111111111",
            target_short="222222222222",
            compose_dir="/data/qsuite",
            db_path=bad_db,
            runner=never_called,
        )
        assert r_db["status"] == "halted" and r_db["qsuited_stopped"] is False


def test_step1_preflight_script_blocks_symlink_wrong_backup_null_ledger_dangling_evidence(
    tmp_path: Path,
) -> None:
    """Execute the ACTUAL remote Step 1 preflight script logic against local temp dirs
    to test symlink backups, A->B backup mismatch, null ledger backup, dangling evidence
    symlink, and db_path parent symlink escape!
    """
    compose_dir = tmp_path / "qsuite"
    backups_dir = compose_dir / "backups"
    db_dir = compose_dir / "db"
    backups_dir.mkdir(parents=True)
    db_dir.mkdir(parents=True)

    sha_a = "aaaaaaaaaaaa" + "0" * 52
    sha_b = "111111111111" + "0" * 52
    sha_c = "222222222222" + "0" * 52

    _seed_valid_qsuite_db(db_dir / "qsuite.db", "live")
    bk_ab = backups_dir / "pre-release-aaaaaaaaaaaa-to-111111111111.db"
    _seed_valid_qsuite_db(bk_ab, "backup_a")

    def run_local_preflight(
        *,
        has_migration: bool = True,
        explicit_backup: str | None = None,
        release_id: str = "rel-test",
        db_relpath: str = "db/qsuite.db",
    ) -> dict[str, Any]:
        # Run _step1_preflight_remote locally by intercepting ssh and executing python3 locally.
        def local_ssh_runner(cmd, **kwargs):
            # cmd = ["ssh", ..., host, "python3 - '<b64>'"]
            remote_cmd = cmd[-1]
            b64_arg = remote_cmd.split()[-1].strip("'")
            return subprocess.run(
                [sys.executable, "-", b64_arg],
                input=kwargs.get("input"),
                capture_output=True,
                text=True,
                check=False,
            )

        return rollback._step1_preflight_remote(
            host="local",
            compose_dir=str(compose_dir),
            db_relpath=db_relpath,
            prev_short=sha_b[:12],
            target_short=sha_c[:12],
            prev_sha=sha_b,
            target_sha=sha_c,
            release_id=release_id,
            has_migration=has_migration,
            explicit_backup=explicit_backup,
            runner=local_ssh_runner,
        )

    # Ledger: A->B succeeded, B->C failed with has_migration=true and pre_migration_backup=null
    ledger = compose_dir / "release-history.jsonl"
    ledger.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "action": "deploy",
                        "target_sha": sha_b,
                        "short_sha": sha_b[:12],
                        "prev_sha": sha_a,
                        "has_migration": True,
                        "pre_migration_backup": str(bk_ab),
                        "result": "succeeded",
                    }
                ),
                json.dumps(
                    {
                        "action": "deploy",
                        "target_sha": sha_c,
                        "short_sha": sha_c[:12],
                        "prev_sha": sha_b,
                        "has_migration": True,
                        "pre_migration_backup": None,
                        "result": "failed",
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    # 1. C failed record has null pre_migration_backup -> MUST refuse stale file on disk!
    stale_bc = backups_dir / "pre-release-111111111111-to-222222222222.db"
    _seed_valid_qsuite_db(stale_bc, "stale_leftover")
    pre_null = run_local_preflight(has_migration=False)
    assert pre_null["rollback_mode"] == "direct_restore_to_baseline"
    assert pre_null["ledger_has_migration"] is True
    assert pre_null["effective_has_migration"] is True
    assert "missing/null pre_migration_backup" in pre_null["backup_error"]

    # 2. Update ledger to point to valid B->C backup, but replace it with a symlink to A->B!
    ledger.write_text(
        json.dumps(
            {
                "action": "deploy",
                "target_sha": sha_b,
                "short_sha": sha_b[:12],
                "prev_sha": sha_a,
                "has_migration": True,
                "pre_migration_backup": str(bk_ab),
                "result": "succeeded",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    stale_bc.unlink()
    stale_bc.symlink_to(bk_ab)
    pre_sym = run_local_preflight(has_migration=True)
    assert "symlink" in pre_sym["backup_error"]

    # 3. Explicitly passing A->B backup when recovering B from C MUST be rejected!
    pre_wrong = run_local_preflight(has_migration=True, explicit_backup=str(bk_ab))
    assert "does not match required canonical name" in pre_wrong["backup_error"]

    # 4. Dangling symlink at rolled-back-<release_id> MUST be caught by os.path.lexists!
    dangling = backups_dir / "rolled-back-rel-dangling"
    dangling.symlink_to(tmp_path / "nonexistent-target")
    assert not dangling.exists()
    pre_dang = run_local_preflight(has_migration=True, release_id="rel-dangling")
    assert pre_dang["evidence_lexists"] is True

    # 5. Symlinked db_path parent directory MUST be caught in Step 1 preflight!
    outside_dir = tmp_path / "outside-db"
    outside_dir.mkdir()
    sym_db_dir = compose_dir / "db_link"
    sym_db_dir.symlink_to(outside_dir)
    pre_db_sym = run_local_preflight(has_migration=True, db_relpath="db_link/qsuite.db")
    assert "symlink" in pre_db_sym["db_path_error"]


def test_verify_registry_tag_integrity_detects_truncated_blob_and_missing_worker() -> None:
    class FakeResp(io.BytesIO):
        def __init__(self, body: bytes, headers: dict[str, str]):
            super().__init__(body)
            self.headers = headers

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    manifest = {
        "config": {"digest": "sha256:cfg", "size": 128},
        "layers": [{"digest": "sha256:layer1", "size": 4096}],
    }

    class TruncatedBlobOpener:
        def open(self, req, timeout=5):
            url = req.full_url
            if "/v2/qsuite-worker/" in url:
                raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)
            if "/manifests/" in url:
                return FakeResp(json.dumps(manifest).encode("utf-8"), {"Docker-Content-Digest": "sha256:m1"})
            if "sha256:cfg" in url:
                return FakeResp(b"x", {"Content-Range": "bytes 0-0/128"})
            if "sha256:layer1" in url:
                # Manifest claims 4096 bytes, actual blob is only 1 byte!
                return FakeResp(b"x", {"Content-Range": "bytes 0-0/1"})
            raise AssertionError(f"unexpected URL {url}")

    opener = TruncatedBlobOpener()
    with pytest.raises(RuntimeError, match="size mismatch"):
        rollback.verify_registry_tag_integrity("qsuite", "111111111111", opener=opener)

    with pytest.raises(urllib.error.HTTPError):
        rollback.verify_registry_tag_integrity("qsuite-worker", "111111111111", opener=opener)


def test_step3_halts_when_backup_inode_or_size_swapped_after_step2(tmp_path: Path) -> None:
    def mock_runner(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and "--step3-disk-check" in remote:
            # Inode mutated after Step 2!
            return subprocess.CompletedProcess(
                cmd, 0, stdout=_step3_ok_payload(ino=55555), stderr=""
            )
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(ino=98765), stderr="")
        raise AssertionError(f"must halt at step 3 without calling {cmd}")

    res = rollback.rollback_release(
        prev_short="111111111111",
        target_short="222222222222",
        has_migration=True,
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "halted" and res["halted_at_step"] == 3 and res["qsuited_stopped"] is False


def test_verify_backup_file_local_rejects_empty_factors_symlink_wrong_name_and_handles_hash_uri(
    tmp_path: Path,
) -> None:
    backups_dir = tmp_path / "backups"
    backups_dir.mkdir()

    # 1. Empty 0-byte file rejected
    empty_file = backups_dir / "empty.db"
    empty_file.write_bytes(b"")
    assert rollback.verify_backup_file_local(backups_dir, empty_file)["ok"] is False

    # 2. Blank initialized DB with schema_migrations > 0 but EMPTY factors table (0 rows) rejected!
    blank_init_db = backups_dir / "blank-init.db"
    conn = sqlite3.connect(blank_init_db)
    conn.executescript(
        """
        CREATE TABLE schema_migrations(namespace TEXT, version INTEGER);
        INSERT INTO schema_migrations VALUES ('factor', 35);
        CREATE TABLE factors(id INTEGER PRIMARY KEY, label TEXT);
        """
    )
    conn.commit()
    conn.close()
    r_blank = rollback.verify_backup_file_local(backups_dir, blank_init_db)
    assert r_blank["ok"] is False and "factors is empty" in r_blank["error"]

    # 3. Symlink backup rejected even when pointing inside backups_dir
    good_db = backups_dir / "pre-release-111111111111-to-222222222222.db"
    _seed_valid_qsuite_db(good_db, "good_data")
    sym_db = backups_dir / "sym.db"
    sym_db.symlink_to(good_db)
    assert rollback.verify_backup_file_local(backups_dir, sym_db)["ok"] is False

    # 4. Canonical filename mismatch rejected
    r_name = rollback.verify_backup_file_local(
        backups_dir, good_db, expected_filename="pre-release-aaaaaaaaaaaa-to-bbbbbbbbbbbb.db"
    )
    assert r_name["ok"] is False and "filename mismatch" in r_name["error"]

    # 5. Valid backup with '#' and '?' verified safely and returns sha256 + (dev, ino, size)
    weird_name = backups_dir / "pre-release-111#222?v1.db"
    _seed_valid_qsuite_db(weird_name, "good_data")
    r_ok = rollback.verify_backup_file_local(backups_dir, weird_name)
    assert r_ok["ok"] is True
    assert r_ok["sha256"] == rollback.sha256_file(weird_name)
    assert r_ok["table_counts"] == {"schema_migrations": 1, "factors": 1}
    assert not (backups_dir / "pre-release-111").exists()


def test_restore_db_in_dir_sha256_tamper_protection_dangling_symlink_and_gc(tmp_path: Path) -> None:
    data_dir = tmp_path / "qsuite"
    db_dir = data_dir / "db"
    backups_dir = data_dir / "backups"
    db_dir.mkdir(parents=True)
    backups_dir.mkdir(parents=True)

    backup_a = backups_dir / "pre-release-111111111111-to-222222222222.db"
    _seed_valid_qsuite_db(backup_a, "data_A")
    verified_a = rollback.verify_backup_file_local(backups_dir, backup_a)
    assert verified_a["ok"] is True

    live_db = db_dir / "qsuite.db"
    _seed_valid_qsuite_db(live_db, "live_C")
    (db_dir / "qsuite.db-wal").write_bytes(b"wal-evidence")
    (db_dir / "qsuite.db-shm").write_bytes(b"shm-evidence")
    orig_st = os.stat(live_db)

    # 1. Replace backup_a IN-PLACE with same-size different content -> sha256 mismatch MUST abort
    #    BEFORE moving or modifying live_db!
    backup_b = backups_dir / "alt.db"
    _seed_valid_qsuite_db(backup_b, "data_B")
    assert backup_b.stat().st_size == backup_a.stat().st_size
    backup_a.write_bytes(backup_b.read_bytes())  # Same path, same inode, same size, DIFFERENT sha256!
    with pytest.raises(RuntimeError, match="sha256 mismatch"):
        rollback.restore_db_in_dir(
            data_dir,
            backup_a,
            release_id="rel-tampered",
            expected_sha256=verified_a["sha256"],
            expected_dev=verified_a["st_dev"],
            expected_ino=verified_a["st_ino"],
            expected_size=verified_a["size_bytes"],
            chown_fn=lambda p, u, g: None,
        )
    # Live DB and WAL/SHM MUST remain 100% untouched and no evidence dir created!
    assert (db_dir / "qsuite.db-wal").read_bytes() == b"wal-evidence"
    assert (db_dir / "qsuite.db-shm").read_bytes() == b"shm-evidence"
    assert not (backups_dir / "rolled-back-rel-tampered").exists()
    conn_live = sqlite3.connect(rollback.sqlite_ro_uri(live_db, immutable=True), uri=True)
    assert conn_live.execute("SELECT label FROM factors").fetchone()[0] == "live_C"
    conn_live.close()

    # 2. Dangling symlink at evidence dir MUST be rejected!
    dangling = backups_dir / "rolled-back-rel-dangling"
    dangling.symlink_to(tmp_path / "missing-target")
    verified_b = rollback.verify_backup_file_local(backups_dir, backup_a)
    with pytest.raises(FileExistsError):
        rollback.restore_db_in_dir(
            data_dir,
            backup_a,
            release_id="rel-dangling",
            expected_sha256=verified_b["sha256"],
            chown_fn=lambda p, u, g: None,
        )

    # 3. Happy path with matching sha256 + rolled-back-* keep-2 GC
    base_ts = 1_700_000_000
    for i in range(3):
        old_dir = backups_dir / f"rolled-back-old-{i}"
        old_dir.mkdir()
        (old_dir / "qsuite.db").write_bytes(b"old")
        os.utime(old_dir, (base_ts + i, base_ts + i))

    chown_calls: list[tuple[Path, int, int]] = []
    res = rollback.restore_db_in_dir(
        data_dir,
        backup_a,
        release_id="current-rel",
        expected_sha256=verified_b["sha256"],
        expected_dev=verified_b["st_dev"],
        expected_ino=verified_b["st_ino"],
        expected_size=verified_b["size_bytes"],
        keep_rolled_back=2,
        chown_fn=lambda p, u, g: chown_calls.append((p, u, g)),
    )
    assert res["ok"] is True
    assert res["restored_sha256"] == verified_b["sha256"]
    assert res["mode_octal"] == "0o600"
    assert chown_calls[0][1:] == (orig_st.st_uid, orig_st.st_gid)

    conn_after = sqlite3.connect(live_db)
    assert conn_after.execute("SELECT label FROM factors").fetchone()[0] == "data_B"
    conn_after.close()
    assert len(res["gc_kept"]) == 2
    assert "rolled-back-current-rel" in res["gc_kept"]
    assert "rolled-back-old-2" in res["gc_kept"]
    assert set(res["gc_deleted"]) == {"rolled-back-old-0", "rolled-back-old-1"}
