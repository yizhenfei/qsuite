from __future__ import annotations

import base64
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

SHA_A = "aaaaaaaaaaaa" + "0" * 52
SHA_B = "111111111111" + "0" * 52
SHA_B_COLLIDE = "111111111111" + "f" * 52  # Same 12-char prefix as B, different full SHA!
SHA_C = "222222222222" + "0" * 52
SHA_D = "333333333333" + "0" * 52


STOPPED_FILES = [[100, 8765, 4096, 1, "e" * 64], None, None]


def _stop_receipt(cmd):
    token = cmd[-1].split("QSUITE_STOP_SERVICE_BEGIN:%s\\n' ")[1].split()[0].strip("'")
    payload = json.dumps(dict(token=token, stopped_files=STOPPED_FILES)).encode()
    return subprocess.CompletedProcess(cmd, 0, stdout=payload, stderr=f"QSUITE_STOP_SERVICE_BEGIN:{token}\n".encode())


@pytest.fixture(autouse=True)
def _isolated_migration_gate(tmp_path, monkeypatch):
    gate = tmp_path / "gate"
    gate.write_text(f"#!{sys.executable}\nimport json,sys\nd=json.load(sys.stdin)\nprint(d['stage'],d['nonce'])\n")
    gate.chmod(0o700)
    monkeypatch.setenv("QSUITE_MIGRATION_GATE", str(gate))
    monkeypatch.setattr(rollback.migration_snapshot, "versions", lambda _: "26,3,39,12:" + "9" * 64)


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


def _ledger_entry(
    *,
    action: str = "deploy",
    target_sha: str,
    prev_sha: str | None,
    has_migration: bool = False,
    pre_migration_backup: str | None = None,
    result: str = "succeeded",
    short_sha: str | None = None,
    build_id: str | None = None,
) -> dict[str, Any]:
    return {
        "action": action,
        "target_sha": target_sha,
        "short_sha": target_sha[:12] if short_sha is None else short_sha,
        "build_id": f"{target_sha[:12]}-linux-x86_64" if build_id is None else build_id,
        "prev_sha": prev_sha,
        "has_migration": has_migration,
        "pre_migration_backup": pre_migration_backup,
        "result": result,
    }


def _preflight_payload(
    *,
    rollback_mode: str = "ledger_rollback_from_target",
    prev_sha: str = SHA_B,
    target_sha: str = SHA_C,
    release_id: str | None = None,
    ledger_sha256: str = "1" * 64,
    ledger_writable: bool = True,
    ledger_write_error: str = "",
    live_health_reachable: bool = True,
    live_health_build_id: str | None = None,
    ledger_has_migration: bool = False,
    effective_has_migration: bool = True,
    duplicate_rollback_error: str = "",
    sha_conflict_error: str = "",
    registry_ok: bool = True,
    docker_images_ok: bool = True,
    db_path_error: str = "",
    evidence_lexists: bool = False,
    backup_exists: bool = True,
    backup_contained: bool = True,
    backup_size: int = 4096,
    backup_dev: int = 100,
    backup_ino: int = 98765,
    backup_sha256: str = "a" * 64,
    backup_error: str = "",
    live_db_size: int = 4096,
    free_bytes: int = 50_000,
) -> dict[str, Any]:
    prev_short = prev_sha[:12]
    target_short = target_sha[:12]
    rid = release_id if release_id is not None else f"{target_short}-to-{prev_short}"
    bk_name = f"pre-release-{prev_short}-to-{target_short}.db"
    bk_path = f"/data/qsuite/backups/{bk_name}"
    if live_health_build_id is None:
        live_health_build_id = f"{target_short}-linux-x86_64" if live_health_reachable else ""
    return {
        "ledger_sha256": ledger_sha256,
        "ledger_entry_count": 2,
        "ledger_writable": ledger_writable,
        "ledger_write_error": ledger_write_error,
        "live_health_reachable": live_health_reachable,
        "live_health_build_id": live_health_build_id,
        "rollback_mode": rollback_mode,
        "restore_sha": prev_sha,
        "resolved_prev_short": prev_short,
        "resolved_target_short": target_short,
        "resolved_target_sha": target_sha,
        "latest_succeeded_short": target_short if rollback_mode == "ledger_rollback_from_target" else prev_short,
        "latest_succeeded_prev_short": prev_short if rollback_mode == "ledger_rollback_from_target" else SHA_A[:12],
        "sha_conflict_error": sha_conflict_error,
        "duplicate_rollback_error": duplicate_rollback_error,
        "ledger_has_migration": ledger_has_migration,
        "effective_has_migration": effective_has_migration,
        "registry_ok": registry_ok,
        "registry_errors": [] if registry_ok else [f"qsuite-worker:{prev_short}: missing layers"],
        "docker_images_ok": docker_images_ok,
        "docker_image_errors": [] if docker_images_ok else [f"local docker image missing: 127.0.0.1:5000/qsuite-worker:{prev_short}"],
        "db_path": "/data/qsuite/db/qsuite.db",
        "db_path_error": db_path_error,
        "db_parent_chain": [[".", 100, 1], ["db", 100, 2]],
        "backups_parent_chain": [[".", 100, 1], ["backups", 100, 3]],
        "allowed_backups_root": "/data/qsuite/backups",
        "evidence_dir": f"/data/qsuite/backups/rolled-back-{rid}",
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
        "backup_sha256": backup_sha256,
        "backup_error": backup_error,
        "snapshot_context": {
            "ledger_sha": ledger_sha256, "rid": rid, "instance": {"db_dev": 100, "db_ino": 8765},
            "doc": {
                "prev_sha": prev_sha, "target_sha": target_sha, "path": bk_path, "sha256": backup_sha256,
                "source": {}, "schema": "26,3,39,12", "schema_sha256": "9" * 64,
                "target_schema": "26,3,39,12", "target_schema_sha256": "9" * 64, "file": [backup_dev, backup_ino, backup_size, 1, 1],
                "config": "2" * 64, "manifests": ["3" * 64, None], "objects": "4" * 64,
                "attempt": "0" * 32, "release_id": "forward", "role": "final",
                "preparation_id": "b" * 64, "preparation_sha256": "c" * 64,
                "as_of": "2026-01-01T00:00:00Z", "completed_at": "2026-01-01T00:01:00Z",
            },
        },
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


def _step3_ok_payload(
    *,
    release_id: str | None = None,
    ledger_sha256: str = "1" * 64,
    ledger_writable: bool = True,
    live_health_reachable: bool = True,
    live_health_build_id: str | None = None,
    evidence_lexists: bool = False,
    db_parent_chain: list[list[Any]] | None = None,
    backups_parent_chain: list[list[Any]] | None = None,
    docker_images_ok: bool = True,
    db_is_regular: bool = True,
    sidecars_ok: bool = True,
    sidecar_error: str = "",
    backup_sha256: str = "a" * 64,
    size: int = 4096,
    dev: int = 100,
    ino: int = 98765,
    nlink: int = 1,
    live: int = 4096,
    free: int = 50_000,
) -> str:
    rid = release_id if release_id is not None else f"{SHA_C[:12]}-to-{SHA_B[:12]}"
    if live_health_build_id is None:
        live_health_build_id = f"{SHA_C[:12]}-linux-x86_64" if live_health_reachable else ""
    return json.dumps(
        {
            "ledger_sha256": ledger_sha256,
            "ledger_writable": ledger_writable,
            "live_health_reachable": live_health_reachable,
            "live_health_build_id": live_health_build_id,
            "evidence_dir": f"/data/qsuite/backups/rolled-back-{rid}",
            "evidence_lexists": evidence_lexists,
            "db_parent_chain": db_parent_chain if db_parent_chain is not None else [[".", 100, 1], ["db", 100, 2]],
            "db_parent_error": "",
            "backups_parent_chain": backups_parent_chain if backups_parent_chain is not None else [[".", 100, 1], ["backups", 100, 3]],
            "backups_parent_error": "",
            "backup_size_bytes": size,
            "backup_dev": dev,
            "backup_ino": ino,
            "backup_nlink": nlink,
            "backup_sha256": backup_sha256,
            "backup_is_symlink": False,
            "db_is_regular": db_is_regular,
            "sidecars_ok": sidecars_ok,
            "sidecar_error": sidecar_error,
            "docker_images_ok": docker_images_ok,
            "docker_image_errors": [] if docker_images_ok else ["missing worker:B"],
            "live_db_size_bytes": live,
            "disk_root": "/data",
            "free_bytes": free,
        }
    )


def _run_local_step1(
    compose_dir: Path,
    *,
    prev_short: str = SHA_B[:12],
    target_short: str = SHA_C[:12],
    prev_sha: str = SHA_B,
    target_sha: str = SHA_C,
    release_id: str = "rel-test",
    has_migration: bool = True,
    explicit_backup: str | None = None,
    db_relpath: str = "db/qsuite.db",
) -> dict[str, Any]:
    def local_ssh_runner(cmd, **kwargs):
        b64_arg = cmd[-1].split()[-1].strip("'")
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
        prev_prefix=prev_short,
        target_prefix=target_short,
        prev_sha=prev_sha,
        target_sha=target_sha,
        release_id=release_id,
        has_migration=has_migration,
        explicit_backup=explicit_backup,
        runner=local_ssh_runner,
    )


def _run_local_step3(
    compose_dir: Path,
    *,
    backup_real_path: Path,
    release_id: str = "rel-test",
    prev_short: str = SHA_B[:12],
    db_relpath: str = "db/qsuite.db",
) -> dict[str, Any]:
    def local_ssh_runner(cmd, **kwargs):
        parts = cmd[-1].split()
        b64_arg = parts[2].strip("'")
        return subprocess.run(
            [sys.executable, "-", b64_arg],
            input=kwargs.get("input"),
            capture_output=True,
            text=True,
            check=False,
        )

    return rollback._step3_recheck_before_stop(
        host="local",
        compose_dir=str(compose_dir),
        db_relpath=db_relpath,
        backup_real_path=str(backup_real_path),
        release_id=release_id,
        prev_short=prev_short,
        runner=local_ssh_runner,
    )


def test_rollback_passes_locked_target_flags_to_deploy_prod_sh(tmp_path: Path) -> None:
    sha = "c" * 64
    events: list[str] = []

    def mock_runner(cmd, **kwargs):
        if cmd[0] == "ssh":
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                events.append("step3")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=_step3_ok_payload(release_id="r1", backup_sha256=sha), stderr=""
                )
            if remote.startswith("python3 - ") and "print(sys.argv[2])" in kwargs["input"]:
                assert events[-1] == "step7"
                return subprocess.CompletedProcess(cmd, 0, stdout=remote.split()[-1] + "\n", stderr="")
            if remote.startswith("python3 - "):
                events.append("step1")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps(_preflight_payload(release_id="r1", backup_sha256=sha)), stderr=""
                )
            if ":/backups:ro" in remote:
                assert sha in remote  # Step 1 sha256 passed into Step 2!
                events.append("step2")
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "docker compose -f docker-compose.yml stop qsuited" in remote:
                events.append("step4")
                return _stop_receipt(cmd)
            if ":/data/qsuite" in remote and "docker run --rm" in remote:
                events.append("step5")
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        {
                            "ok": True,
                            "db_path": "/data/qsuite/db/qsuite.db",
                            "restored_from": f"/data/qsuite/backups/pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db",
                            "stopped_files": STOPPED_FILES,
                            "moved_files": ["qsuite.db"],
                            "restored_sha256": sha,
                            "evidence_dir": "/data/qsuite/backups/rolled-back-r1",
                            "evidence_path": "/data/qsuite/backups/rolled-back-r1/qsuite.db",
                            "quick_check": "ok",
                        }
                    ),
                    stderr="",
                )
            if "/api/health" in remote:
                events.append("step7")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps({"status": "ok", "build_id": f"{SHA_B[:12]}-linux-x86_64"}), stderr=""
                )
        if cmd[0].endswith("deploy-prod.sh"):
            assert "--rollback" in cmd
            assert "--after-db-restore" in cmd
            assert "--rollback-target" in cmd and SHA_B in cmd
            assert "--rollback-build-id" in cmd and f"{SHA_B[:12]}-linux-x86_64" in cmd
            assert "--rollback-from" in cmd and SHA_C in cmd
            assert "--verified-backup" in cmd and f"/data/qsuite/backups/pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db" in cmd
            env = kwargs["env"]
            Path(env["QSUITE_STOP_MARKER_FILE"] + ".ready").write_bytes(
                rollback.migration_snapshot.start_receipt(env["QSUITE_STOP_SENTINEL_TOKEN"], SHA_B[:12] + "-linux-x86_64"))
            events.append("step6_locked_deploy_rollback")
            return subprocess.CompletedProcess(cmd, 0, stdout="ok\n", stderr="")
        raise AssertionError(f"unexpected command: {cmd}")

    res = rollback.rollback_release(
        prev_short=SHA_B[:12],
        prev_sha=SHA_B,
        target_short=SHA_C[:12],
        target_sha=SHA_C,
        has_migration=True,
        release_id="r1",
        repo_root=tmp_path,
        runner=mock_runner,
    )
    assert res["status"] == "rolled_back"
    assert res["prev_sha"] == SHA_B
    assert events == ["step1", "step2", "step3", "step4", "step5", "step6_locked_deploy_rollback", "step7"]


def test_blocker1_duplicate_rollback_with_new_release_id_and_concurrent_d_halt_before_stop(
    tmp_path: Path,
) -> None:
    # 1. Duplicate rollback after completed rollback to B (even with a brand new release_id) -> halted!
    compose = tmp_path / "qsuite"
    (compose / "backups").mkdir(parents=True)
    (compose / "db").mkdir(parents=True)
    _seed_valid_qsuite_db(compose / "db" / "qsuite.db", "B-current")
    bk_bc = compose / "backups" / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    _seed_valid_qsuite_db(bk_bc, "old-B")
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc), result="failed")),
                json.dumps(_ledger_entry(action="rollback", target_sha=SHA_B, prev_sha=SHA_C, has_migration=True)),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_dup = _run_local_step1(compose, release_id="brand-new-release-id")
    assert "duplicate rollback" in pre_dup["duplicate_rollback_error"]

    # 2. Concurrent deploy D appended between Step 1 and Step 3 -> Step 3 halts before stopping qsuited!
    def runner_d_appended(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and "--step3-disk-check" in remote:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=_step3_ok_payload(ledger_sha256="9" * 64), stderr=""
            )
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps(_preflight_payload(ledger_sha256="1" * 64)), stderr=""
            )
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(), stderr="")
        raise AssertionError(f"must halt at step 3 when ledger changed: {cmd}")

    r_conc = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        repo_root=tmp_path,
        runner=runner_d_appended,
    )
    assert r_conc["status"] == "halted" and r_conc["halted_at_step"] == 3 and r_conc["stopped_service"] is False


def test_blocker2_omitted_or_wrong_target_short_sha_prefix_collision_and_unrecorded_explicit_backup(
    tmp_path: Path,
) -> None:
    compose = tmp_path / "qsuite"
    (compose / "backups").mkdir(parents=True)
    (compose / "db").mkdir(parents=True)
    _seed_valid_qsuite_db(compose / "db" / "qsuite.db", "live-C")
    bk_bc = compose / "backups" / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    _seed_valid_qsuite_db(bk_bc, "backup-B")

    # 1. C failed with has_migration=true; caller OMITS target_short and OMITS --has-migration ->
    #    MUST auto-bind to C and force effective_has_migration=True!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc), result="failed")),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_omit = _run_local_step1(compose, target_short="", target_sha="", has_migration=False)
    assert pre_omit["resolved_target_sha"] == SHA_C
    assert pre_omit["ledger_has_migration"] is True
    assert pre_omit["effective_has_migration"] is True

    # 2. Caller passes WRONG target_short contradicting ledger failed deploy C -> sha_conflict_error!
    pre_wrong_t = _run_local_step1(compose, target_short="999999999999", target_sha="", has_migration=False)
    assert "contradicts ledger failed deploy" in pre_wrong_t["sha_conflict_error"]

    # 3. Full-SHA prefix collision: C.prev_sha shares 12-char prefix with B but differs in tail!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B_COLLIDE, has_migration=True, pre_migration_backup=str(bk_bc), result="failed")),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_collide = _run_local_step1(compose, prev_sha=SHA_B, target_sha=SHA_C)
    assert "does not match full baseline B" in pre_collide["sha_conflict_error"]

    # 4. Ledger entry with mismatched short_sha vs target_sha prefix -> sha_conflict_error!
    (compose / "release-history.jsonl").write_text(
        json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, short_sha="ffffffffffff")) + "\n",
        encoding="utf-8",
    )
    pre_bad_short = _run_local_step1(compose)
    assert "not a strict prefix of target_sha" in pre_bad_short["sha_conflict_error"]

    # 5. C unrecorded in ledger, caller passes explicit --backup-path WITHOUT --has-migration ->
    #    MUST NOT ignore backup (effective_has_migration=True) and must bind backup!
    (compose / "release-history.jsonl").write_text(
        json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)) + "\n",
        encoding="utf-8",
    )
    pre_unrec = _run_local_step1(compose, has_migration=False, explicit_backup=str(bk_bc))
    assert pre_unrec["effective_has_migration"] is True
    assert pre_unrec["backup_sha256"] == rollback.sha256_file(bk_bc)


def test_blocker3_step1_to_step2_same_size_swap_hardlink_db_dir_and_planted_tmp_symlink(
    tmp_path: Path,
) -> None:
    compose = tmp_path / "qsuite"
    backups = compose / "backups"
    db_dir = compose / "db"
    backups.mkdir(parents=True)
    db_dir.mkdir(parents=True)
    _seed_valid_qsuite_db(db_dir / "qsuite.db", "live-C")

    # 1. Hardlink alias BC -> AB MUST be rejected in Step 1 (st_nlink != 1)!
    bk_ab = backups / f"pre-release-{SHA_A[:12]}-to-{SHA_B[:12]}.db"
    bk_bc = backups / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    _seed_valid_qsuite_db(bk_ab, "data-A")
    os.link(bk_ab, bk_bc)
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=True, pre_migration_backup=str(bk_ab))),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc), result="failed")),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_hl = _run_local_step1(compose)
    assert "hardlink aliases" in pre_hl["backup_error"]
    assert rollback.verify_backup_file_local(backups, bk_bc)["ok"] is False

    # 2. Step 1 -> Step 2 same-size replacement caught by Step 2 sha256 check!
    bk_bc.unlink()
    _seed_valid_qsuite_db(bk_bc, "data-B")
    pre_ok = _run_local_step1(compose)
    assert pre_ok["backup_error"] == "" and pre_ok["backup_sha256"]
    # Replace bk_bc in-place with same-size bk_ab bytes!
    assert bk_ab.stat().st_size == bk_bc.stat().st_size
    bk_bc.write_bytes(bk_ab.read_bytes())
    v_swapped = rollback.verify_backup_file_local(
        backups,
        bk_bc,
        expected_filename=bk_bc.name,
        expected_sha256=pre_ok["backup_sha256"],
        expected_dev=pre_ok["backup_dev"],
        expected_ino=pre_ok["backup_ino"],
        expected_size=pre_ok["backup_size_bytes"],
    )
    assert v_swapped["ok"] is False and "sha256 changed" in v_swapped["error"]

    # 3. --db-path pointing to `db` directory MUST be rejected in Step 1 AND restore_db_in_dir!
    pre_dir_db = _run_local_step1(compose, db_relpath="db")
    assert "must be a regular file" in pre_dir_db["db_path_error"]
    with pytest.raises(ValueError, match="regular file"):
        rollback.restore_db_in_dir(compose, bk_bc, release_id="rel-dir-db", db_relpath="db")

    # 4. Pre-planted symlink at predictable restoring filename cannot affect unique O_EXCL restore!
    planted = db_dir / f".qsuite.db.restoring.{os.getpid()}"
    planted.symlink_to(db_dir / "qsuite.db")
    ver_cur = rollback.verify_backup_file_local(backups, bk_bc)
    assert ver_cur["ok"] is True
    res_restore = rollback.restore_db_in_dir(
        compose,
        bk_bc,
        release_id="rel-planted-sym",
        expected_sha256=ver_cur["sha256"],
        expected_dev=ver_cur["st_dev"],
        expected_ino=ver_cur["st_ino"],
        expected_size=ver_cur["size_bytes"],
        chown_fn=lambda p, u, g: None,
    )
    assert res_restore["ok"] is True
    # Evidence preserved original live-C (NOT overwritten by planted symlink)!
    ev_conn = sqlite3.connect(rollback.sqlite_ro_uri(backups / "rolled-back-rel-planted-sym" / "qsuite.db", immutable=True), uri=True)
    assert ev_conn.execute("SELECT label FROM factors").fetchone()[0] == "live-C"
    ev_conn.close()


def test_blocker4_registry_layers_size0_local_docker_step3_dangling_and_halted_json_contract(
    tmp_path: Path, capsys
) -> None:
    class FakeResp(io.BytesIO):
        def __init__(self, body: bytes, headers: dict[str, str]):
            super().__init__(body)
            self.headers = headers

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    # 1. Registry: empty layers rejected AND declared size=0 with actual=4096 rejected!
    class BadManifestOpener:
        def open(self, req, timeout=5):
            url = req.full_url
            if "/v2/worker-nolayers/manifests/" in url:
                return FakeResp(json.dumps({"config": {"digest": "sha256:c", "size": 10}, "layers": []}).encode(), {})
            if "/v2/worker-size0/manifests/" in url:
                return FakeResp(
                    json.dumps({"config": {"digest": "sha256:c", "size": 10}, "layers": [{"digest": "sha256:l", "size": 0}]}).encode(),
                    {},
                )
            if "sha256:c" in url:
                return FakeResp(b"x", {"Content-Range": "bytes 0-0/10"})
            if "sha256:l" in url:
                return FakeResp(b"x", {"Content-Range": "bytes 0-0/4096"})
            raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)

    opener = BadManifestOpener()
    with pytest.raises(RuntimeError, match="non-empty layers"):
        rollback.verify_registry_tag_integrity("worker-nolayers", SHA_B[:12], opener=opener)
    with pytest.raises(RuntimeError, match="non-positive size"):
        rollback.verify_registry_tag_integrity("worker-size0", SHA_B[:12], opener=opener)

    # 2. Local Docker missing worker:B halts at Step 1 before stopping qsuited!
    r_nodocker = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        repo_root=tmp_path,
        runner=lambda cmd, **kw: subprocess.CompletedProcess(
            cmd, 0, stdout=json.dumps(_preflight_payload(docker_images_ok=False)), stderr=""
        ),
    )
    assert r_nodocker["status"] == "halted" and r_nodocker["halted_at_step"] == 1 and r_nodocker["stopped_service"] is False

    # 3. Dangling evidence symlink planted AFTER Step 2 -> caught in Step 3 before stopping!
    def runner_post_step2_dangling(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and "--step3-disk-check" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(evidence_lexists=True), stderr="")
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(), stderr="")
        raise AssertionError(f"must halt at step 3 on post-step2 dangling evidence: {cmd}")

    r_dang = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        repo_root=tmp_path,
        runner=runner_post_step2_dangling,
    )
    assert r_dang["status"] == "halted" and r_dang["halted_at_step"] == 3 and r_dang["stopped_service"] is False

    # 4. Step 1 & Step 3 SSH non-zero exit and bad JSON -> ALL return status="halted" (exit 2), NEVER "failed"!
    for rc_sim, out_sim in ((255, ""), (0, "not-valid-json{")):
        r_s1 = rollback.rollback_release(
            prev_short=SHA_B[:12],
            target_short=SHA_C[:12],
            has_migration=True,
            repo_root=tmp_path,
            runner=lambda cmd, _rc=rc_sim, _out=out_sim, **kw: subprocess.CompletedProcess(cmd, _rc, stdout=_out, stderr="ssh err"),
        )
        assert r_s1["status"] == "halted" and r_s1["halted_at_step"] == 1 and r_s1["stopped_service"] is False

        def runner_s3_bad(cmd, _rc=rc_sim, _out=out_sim, **kwargs):
            remote = cmd[-1]
            if cmd[0] == "ssh" and "--step3-disk-check" in remote:
                return subprocess.CompletedProcess(cmd, _rc, stdout=_out, stderr="ssh err")
            if cmd[0] == "ssh" and remote.startswith("python3 - "):
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
            if cmd[0] == "ssh" and ":/backups:ro" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(), stderr="")
            raise AssertionError(f"must halt at step 3: {cmd}")

        r_s3 = rollback.rollback_release(
            prev_short=SHA_B[:12],
            target_short=SHA_C[:12],
            has_migration=True,
            repo_root=tmp_path,
            runner=runner_s3_bad,
        )
        assert r_s3["status"] == "halted" and r_s3["halted_at_step"] == 3 and r_s3["stopped_service"] is False

    # 5. Non-integer CLI --health-timeout and --keep-rolled-back -> structured JSON status="halted", exit 2!
    for bad_argv in (
        ["--prev-short", SHA_B[:12], "--health-timeout", "abc", "--json"],
        ["--prev-short", SHA_B[:12], "--keep-rolled-back", "xyz", "--json"],
        ["--unknown-flag"],
    ):
        rc = rollback.main(bad_argv)
        assert rc == 2
        doc = json.loads(capsys.readouterr().out)
        assert doc["status"] == "halted"
        assert doc["stopped_service"] is False
        assert doc["error"]


def test_illegal_release_ids_blank_factors_hash_uri_and_direct_restore_happy_path(
    tmp_path: Path,
) -> None:
    def never_called(cmd, **kwargs):
        raise AssertionError(f"must halt at step 0 without SSH: {cmd}")

    # All 8 illegal release_id classes + non-positive timeout return halted JSON
    for bad_rid in ("", "../escape", "foo/bar", "foo\\bar", ".hidden", "-dash", "has space", "a" * 129):
        r = rollback.rollback_release(
            prev_short=SHA_B[:12], target_short=SHA_C[:12], release_id=bad_rid, runner=never_called
        )
        assert r["status"] == "halted" and r["stopped_service"] is False

    # Blank initialized DB (schema_migrations > 0, factors == 0) rejected; '#' and '?' URI accepted
    backups_dir = tmp_path / "backups"
    backups_dir.mkdir()
    blank_db = backups_dir / "blank.db"
    conn = sqlite3.connect(blank_db)
    conn.executescript(
        "CREATE TABLE schema_migrations(namespace TEXT, version INT); INSERT INTO schema_migrations VALUES ('factor', 35);"
        "CREATE TABLE factors(id INTEGER PRIMARY KEY, label TEXT);"
    )
    conn.commit()
    conn.close()
    assert rollback.verify_backup_file_local(backups_dir, blank_db)["ok"] is False

    weird_db = backups_dir / "pre-release-111#222?v1.db"
    _seed_valid_qsuite_db(weird_db, "ok-data")
    assert rollback.verify_backup_file_local(backups_dir, weird_db)["ok"] is True
    assert not (backups_dir / "pre-release-111").exists()

    # direct_restore_to_baseline happy path appends rollback record and never invokes deploy-prod.sh --rollback
    sha = "d" * 64
    events: list[str] = []

    def runner_direct(cmd, **kwargs):
        if cmd[0].endswith("deploy-prod.sh"):
            raise AssertionError("MUST NOT call deploy-prod.sh --rollback on direct_restore_to_baseline")
        remote = cmd[-1]
        if "--step3-disk-check" in remote:
            events.append("step3")
            return subprocess.CompletedProcess(
                cmd, 0, stdout=_step3_ok_payload(release_id="r-dir", backup_sha256=sha), stderr=""
            )
        if remote.startswith("python3 - ") and "print(sys.argv[2])" in kwargs["input"]:
            assert events[-1] == "step7"
            return subprocess.CompletedProcess(cmd, 0, stdout=remote.split()[-1] + "\n", stderr="")
        if remote.startswith("python3 - "):
            events.append("step1")
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(_preflight_payload(release_id="r-dir", rollback_mode="direct_restore_to_baseline", backup_sha256=sha)),
                stderr="",
            )
        if ":/backups:ro" in remote:
            events.append("step2")
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
        if "stop qsuited" in remote:
            events.append("step4")
            return _stop_receipt(cmd)
        if ":/data/qsuite" in remote and "docker run --rm" in remote:
            events.append("step5")
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    {
                        "ok": True,
                        "db_path": "/data/qsuite/db/qsuite.db",
                        "restored_from": f"/data/qsuite/backups/pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db",
                        "stopped_files": STOPPED_FILES,
                        "moved_files": ["qsuite.db"],
                        "restored_sha256": sha,
                        "evidence_dir": "/data/qsuite/backups/rolled-back-r-dir",
                        "evidence_path": "/data/qsuite/backups/rolled-back-r-dir/qsuite.db",
                        "quick_check": "ok",
                    }
                ),
                stderr="",
            )
        if remote.startswith("bash -s -- "):
            raw_in = kwargs.get("input") or b""
            assert (b"release-history.jsonl" if isinstance(raw_in, bytes) else "release-history.jsonl") in raw_in
            cfg = json.loads(base64.b64decode(remote.split()[-1]))
            if b"pull qsuited" in raw_in:
                assert b"up -d qsuited" not in raw_in
                events.append("step6_pull")
                checked = rollback.migration_snapshot.prepared_receipt(cfg["pull_nonce"], cfg["restore_sha"])
                return subprocess.CompletedProcess(cmd, 0, stdout=checked, stderr=b"")
            assert b"up -d qsuited" in raw_in
            events.append("step6_direct_restore")
            receipt = rollback.migration_snapshot.start_receipt(cfg["stop_sentinel_token"], cfg["restore_build_id"])
            return subprocess.CompletedProcess(cmd, 0, stdout=receipt, stderr=b"")
        if "/api/health" in remote:
            events.append("step7")
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps({"status": "ok", "build_id": f"{SHA_B[:12]}-linux-x86_64"}), stderr=""
            )
        raise AssertionError(f"unexpected command: {cmd}")

    res = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        release_id="r-dir",
        repo_root=tmp_path,
        runner=runner_direct,
    )
    assert res["status"] == "rolled_back" and res["rollback_mode"] == "direct_restore_to_baseline"
    assert events == ["step1", "step2", "step3", "step4", "step5", "step6_pull", "step6_direct_restore", "step7"]


def test_r4_invariant1_live_running_version_and_readonly_ledger_gate(
    tmp_path: Path,
) -> None:
    # 1. Read-only (0400) release-history.jsonl detected in Step 1 -> halted before stop!
    compose = tmp_path / "qsuite"
    (compose / "backups").mkdir(parents=True)
    (compose / "db").mkdir(parents=True)
    _seed_valid_qsuite_db(compose / "db" / "qsuite.db", "B-current")
    ledger = compose / "release-history.jsonl"
    ledger.write_text(
        json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)) + "\n",
        encoding="utf-8",
    )
    os.chmod(ledger, 0o400)
    try:
        pre_ro = _run_local_step1(compose, has_migration=False)
        assert pre_ro["ledger_writable"] is False
        assert "read-only" in pre_ro["ledger_write_error"]
    finally:
        os.chmod(ledger, 0o644)

    r_ro = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        repo_root=tmp_path,
        runner=lambda cmd, **kw: subprocess.CompletedProcess(
            cmd,
            0,
            stdout=json.dumps(_preflight_payload(ledger_writable=False, ledger_write_error="read-only")),
            stderr="",
        ),
    )
    assert r_ro["status"] == "halted" and r_ro["halted_at_step"] == 1 and r_ro["stopped_service"] is False

    # 2. Live /api/health already running B across ALL modes (trailing failed, unrecorded C,
    #    ledger_rollback_from_target after failed ledger write + chmod restore + new release_id) -> halted!
    for mode in ("direct_restore_to_baseline", "ledger_rollback_from_target"):
        for has_mig in (False, True):
            r_live_b = rollback.rollback_release(
                prev_short=SHA_B[:12],
                target_short=SHA_C[:12],
                has_migration=has_mig,
                release_id="retry-new-rid",
                repo_root=tmp_path,
                runner=lambda cmd, _m=mode, _hm=has_mig, **kw: subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        _preflight_payload(
                            rollback_mode=_m,
                            effective_has_migration=_hm,
                            live_health_reachable=True,
                            live_health_build_id=f"{SHA_B[:12]}-linux-x86_64",
                        )
                    ),
                    stderr="",
                ),
            )
            assert r_live_b["status"] == "halted"
            assert r_live_b["halted_at_step"] == 1
            assert r_live_b["stopped_service"] is False
            assert "already running target B" in r_live_b["reason"]

    # 3. Unrecorded C (or failed C) when live /api/health is running unexpected version D -> halted!
    r_live_d = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        repo_root=tmp_path,
        runner=lambda cmd, **kw: subprocess.CompletedProcess(
            cmd,
            0,
            stdout=json.dumps(
                _preflight_payload(
                    rollback_mode="direct_restore_to_baseline",
                    live_health_reachable=True,
                    live_health_build_id=f"{SHA_D[:12]}-linux-x86_64",
                )
            ),
            stderr="",
        ),
    )
    assert r_live_d["status"] == "halted"
    assert r_live_d["halted_at_step"] == 1
    assert r_live_d["stopped_service"] is False
    assert "unexpected version" in r_live_d["reason"]


def test_r4_invariant2_contiguous_bc_contradictions_and_zero_truncation_prefix(
    tmp_path: Path, capsys
) -> None:
    compose = tmp_path / "qsuite"
    (compose / "backups").mkdir(parents=True)
    (compose / "db").mkdir(parents=True)
    _seed_valid_qsuite_db(compose / "db" / "qsuite.db", "live-C")
    bk_bc = compose / "backups" / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    _seed_valid_qsuite_db(bk_bc, "backup-B")

    # 1. Two consecutive failed B->C deploys: first has_migration=True + backup,
    #    second has_migration=False + backup=null; caller omits --has-migration -> HALTED!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc), result="failed")),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False, pre_migration_backup=None, result="failed")),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_contra_failed = _run_local_step1(compose, has_migration=False)
    assert "conflicting has_migration" in pre_contra_failed["sha_conflict_error"]

    # 2. Contradictory B->C sequence ending in succeeded (first failed had migration, second succeeded had none) -> HALTED!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc), result="failed")),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False, pre_migration_backup=None, result="succeeded")),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_contra_succ = _run_local_step1(compose, has_migration=False)
    assert "conflicting has_migration" in pre_contra_succ["sha_conflict_error"]

    # 3. Strict zero-truncation prefix check: B[:12] + "9"*52 with --prev-sha B (and same for target) -> HALTED!
    evil_prev = SHA_B[:12] + "9" * 52
    evil_target = SHA_C[:12] + "9" * 52
    for argv in (
        ["--prev-short", evil_prev, "--prev-sha", SHA_B, "--target-short", SHA_C[:12], "--json"],
        ["--prev-short", SHA_B[:12], "--target-short", evil_target, "--target-sha", SHA_C, "--json"],
    ):
        rc = rollback.main(argv)
        assert rc == 2
        doc = json.loads(capsys.readouterr().out)
        assert doc["status"] == "halted" and doc["stopped_service"] is False
        assert "strict prefix" in doc["reason"]

    # 4. 16-char mismatched prefix WITHOUT --prev-sha / --target-sha must NOT be truncated to 12 chars!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc))),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_bad_prev16 = _run_local_step1(compose, prev_short=SHA_B[:12] + "9999", prev_sha="", target_short=SHA_C[:12], target_sha="")
    assert pre_bad_prev16["rollback_mode"] == "mismatch"
    pre_bad_target16 = _run_local_step1(compose, prev_short=SHA_B[:12], prev_sha="", target_short=SHA_C[:12] + "9999", target_sha="")
    assert pre_bad_target16["rollback_mode"] == "mismatch"


def test_r4_invariant3_step3_mandatory_ledger_sha_inplace_overwrite_parent_symlink_and_sidecars(
    tmp_path: Path,
) -> None:
    # 1. Step 3 missing ledger_sha256 MUST halt before stop (never skipped!)
    def runner_missing_ledger_sha(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and "--step3-disk-check" in remote:
            doc = json.loads(_step3_ok_payload())
            del doc["ledger_sha256"]
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(), stderr="")
        raise AssertionError(f"must halt at step 3 when ledger_sha256 missing: {cmd}")

    r_miss = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        repo_root=tmp_path,
        runner=runner_missing_ledger_sha,
    )
    assert r_miss["status"] == "halted" and r_miss["halted_at_step"] == 3 and r_miss["stopped_service"] is False

    # Real local Step 1 + Step 3 execution for filesystem tampering between Step 1/2 and Step 3!
    compose = tmp_path / "qsuite"
    backups = compose / "backups"
    db_dir = compose / "db"
    backups.mkdir(parents=True)
    db_dir.mkdir(parents=True)
    _seed_valid_qsuite_db(db_dir / "qsuite.db", "live-C")
    bk_ab = backups / f"pre-release-{SHA_A[:12]}-to-{SHA_B[:12]}.db"
    bk_bc = backups / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    _seed_valid_qsuite_db(bk_ab, "data-A")
    _seed_valid_qsuite_db(bk_bc, "data-B")
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc))),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    # 2. In-place same-size overwrite of backup AFTER Step 1/2 -> caught by Step 3 fresh sha256!
    pre1 = _run_local_step1(compose)
    assert pre1["backup_sha256"]
    orig_bytes = bk_bc.read_bytes()
    alt_bytes = bk_ab.read_bytes()
    assert len(orig_bytes) == len(alt_bytes)
    with open(bk_bc, "r+b") as fh:
        fh.seek(0)
        fh.write(alt_bytes)
    s3_inplace = _run_local_step3(compose, backup_real_path=bk_bc, release_id="r-ip")
    assert s3_inplace["backup_sha256"] != pre1["backup_sha256"]
    assert s3_inplace["backup_size_bytes"] == pre1["backup_size_bytes"]
    assert s3_inplace["backup_ino"] == pre1["backup_ino"]
    # Restore original bytes
    with open(bk_bc, "r+b") as fh:
        fh.seek(0)
        fh.write(orig_bytes)

    # 3. Replacing db/ or backups/ parent dir with symlink to same real dir -> caught by Step 3!
    real_db_moved = tmp_path / "db_moved_target"
    db_dir.rename(real_db_moved)
    db_dir.symlink_to(real_db_moved)
    s3_db_sym = _run_local_step3(compose, backup_real_path=bk_bc, release_id="r-dbsym")
    assert "must not be a symlink" in s3_db_sym["db_parent_error"]
    db_dir.unlink()
    real_db_moved.rename(db_dir)

    real_bk_moved = tmp_path / "backups_moved_target"
    backups.rename(real_bk_moved)
    backups.symlink_to(real_bk_moved)
    s3_bk_sym = _run_local_step3(
        compose, backup_real_path=real_bk_moved / bk_bc.name, release_id="r-bksym"
    )
    assert "must not be a symlink" in s3_bk_sym["backups_parent_error"]
    backups.unlink()
    real_bk_moved.rename(backups)

    # 4. Dangling symlink at db/qsuite.db-wal or db/qsuite.db-shm -> caught by Step 3!
    for suffix in ("-wal", "-shm"):
        sidecar = db_dir / f"qsuite.db{suffix}"
        sidecar.symlink_to(tmp_path / f"nonexistent{suffix}")
        try:
            s3_sc = _run_local_step3(
                compose, backup_real_path=bk_bc, release_id=f"r-sc{suffix}"
            )
            assert s3_sc["sidecars_ok"] is False
            assert "sidecar must be regular file" in s3_sc["sidecar_error"]
        finally:
            sidecar.unlink()


def test_r4_invariant4_single_service_stopped_state_machine_and_strict_json(
    tmp_path: Path, capsys
) -> None:
    # 1. Step 1 backup_size_bytes="bad" -> halted, stopped_service=False, exit=2!
    def runner_s1_bad_type(cmd, **kwargs):
        doc = _preflight_payload()
        doc["backup_size_bytes"] = "bad"
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")

    r1 = rollback.rollback_release(
        prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_s1_bad_type
    )
    assert r1["status"] == "halted" and r1["stopped_service"] is False and r1["qsuited_stopped"] is False

    # 2. Step 1 missing evidence_dir -> halted, stopped_service=False, exit=2!
    def runner_s1_missing_ev(cmd, **kwargs):
        doc = _preflight_payload()
        del doc["evidence_dir"]
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")

    r2 = rollback.rollback_release(
        prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_s1_missing_ev
    )
    assert r2["status"] == "halted" and r2["stopped_service"] is False and r2["qsuited_stopped"] is False

    # 3. Step 3 backup_size_bytes="bad" -> halted, stopped_service=False, exit=2!
    def runner_s3_bad_type(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and "--step3-disk-check" in remote:
            doc = json.loads(_step3_ok_payload())
            doc["backup_size_bytes"] = "bad"
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(), stderr="")
        raise AssertionError(f"must halt at step 3 on bad type: {cmd}")

    r3 = rollback.rollback_release(
        prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_s3_bad_type
    )
    assert r3["status"] == "halted" and r3["halted_at_step"] == 3 and r3["stopped_service"] is False

    # 4. Path A (no migration, ledger_rollback_from_target): D appended after Step 1 so
    #    deploy-prod.sh --rollback exits 4 with PRE_STOP_HALTED -> halted, stopped_service=False, exit=2!
    def runner_path_a_d_appended(cmd, **kwargs):
        if cmd[0] == "ssh" and cmd[-1].startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    _preflight_payload(
                        rollback_mode="ledger_rollback_from_target",
                        effective_has_migration=False,
                        ledger_has_migration=False,
                    )
                ),
                stderr="",
            )
        if cmd[0].endswith("deploy-prod.sh"):
            return subprocess.CompletedProcess(
                cmd,
                4,
                stdout="",
                stderr="ERROR: 锁定目标不匹配，拒绝重新选版\nPRE_STOP_HALTED: select-rollback rejected before stopping qsuited (rc=4)\n",
            )
        raise AssertionError(f"unexpected command: {cmd}")

    r4 = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=False,
        repo_root=tmp_path,
        runner=runner_path_a_d_appended,
    )
    assert r4["status"] == "halted" and r4["stopped_service"] is False and r4["qsuited_stopped"] is False

    # 5. Path A (no migration, direct_restore_to_baseline): D appended after Step 1 so
    #    direct restore pre-stop guard exits 4 with PRE_STOP_HALTED -> halted, stopped_service=False!
    def runner_path_a_direct_d_appended(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    _preflight_payload(
                        rollback_mode="direct_restore_to_baseline",
                        effective_has_migration=False,
                        ledger_has_migration=False,
                    )
                ),
                stderr="",
            )
        if cmd[0] == "ssh" and remote.startswith("bash -s -- "):
            return subprocess.CompletedProcess(
                cmd,
                4,
                stdout="",
                stderr="PRE_STOP_HALTED: release-history.jsonl changed before direct restore\n",
            )
        raise AssertionError(f"unexpected command: {cmd}")

    r5 = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=False,
        repo_root=tmp_path,
        runner=runner_path_a_direct_d_appended,
    )
    assert r5["status"] == "halted" and r5["stopped_service"] is False and r5["qsuited_stopped"] is False


def test_r5_fix1_fail_closed_when_live_health_unreachable_or_missing_build_id(
    tmp_path: Path,
) -> None:
    # Across all rollback modes & migration settings, unreachable /api/health OR missing/empty
    # build_id MUST halt Fail-Closed BEFORE stopping qsuited (never overwrite B-current!).
    for mode in ("direct_restore_to_baseline", "ledger_rollback_from_target"):
        for has_mig in (False, True):
            for reachable, bid in ((False, ""), (True, ""), (True, "   ")):
                r = rollback.rollback_release(
                    prev_short=SHA_B[:12],
                    target_short=SHA_C[:12],
                    has_migration=has_mig,
                    release_id="retry-unverified",
                    repo_root=tmp_path,
                    runner=lambda cmd, _m=mode, _hm=has_mig, _rc=reachable, _b=bid, **kw: subprocess.CompletedProcess(
                        cmd,
                        0,
                        stdout=json.dumps(
                            _preflight_payload(
                                release_id="retry-unverified",
                                rollback_mode=_m,
                                effective_has_migration=_hm,
                                live_health_reachable=_rc,
                                live_health_build_id=_b,
                            )
                        ),
                        stderr="",
                    ),
                )
                assert r["status"] == "halted"
                assert r["halted_at_step"] == 1
                assert r["stopped_service"] is False
                assert "fail-closed" in r["reason"].lower()

    # Step 3 health probe dropping unreachable or empty build_id MUST also halt Fail-Closed!
    for reachable, bid in ((False, ""), (True, "")):
        def runner_s3_no_health(cmd, _rc=reachable, _b=bid, **kwargs):
            remote = cmd[-1]
            if cmd[0] == "ssh" and "--step3-disk-check" in remote:
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=_step3_ok_payload(live_health_reachable=_rc, live_health_build_id=_b),
                    stderr="",
                )
            if cmd[0] == "ssh" and remote.startswith("python3 - "):
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
            if cmd[0] == "ssh" and ":/backups:ro" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(), stderr="")
            raise AssertionError(f"must halt fail-closed at step 3: {cmd}")

        r3 = rollback.rollback_release(
            prev_short=SHA_B[:12],
            target_short=SHA_C[:12],
            has_migration=True,
            repo_root=tmp_path,
            runner=runner_s3_no_health,
        )
        assert r3["status"] == "halted" and r3["halted_at_step"] == 3 and r3["stopped_service"] is False


def test_r5_fix2_deploy_prod_sh_independently_verifies_live_version_and_ledger_writability(
    tmp_path: Path,
) -> None:
    deploy_script = rollback.REPO_ROOT / "scripts" / "deploy-prod.sh"
    fake_bin = tmp_path / "fakebin"
    fake_bin.mkdir()
    ssh_calls_log = tmp_path / "ssh_calls.log"

    # Fake ssh executes baseline script output directly from env vars and records calls.
    fake_ssh = fake_bin / "ssh"
    fake_ssh.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
echo "$*" >> "$FAKE_SSH_LOG"
if [[ "${FAKE_SSH_RC:-0}" != "0" ]]; then
  echo "ssh: connect to host qsuite-prod: Connection refused" >&2
  exit "${FAKE_SSH_RC}"
fi
cat <<EOF
__LEDGER_START__
${FAKE_LEDGER}
__LEDGER_END__
__LAST_SHA_START__
${FAKE_LAST_SHA}
__LAST_SHA_END__
__HEALTH_START__
${FAKE_HEALTH}
__HEALTH_END__
__LEDGER_WRITABLE_START__
${FAKE_WRITABLE}
__LEDGER_WRITABLE_END__
EOF
""",
        encoding="utf-8",
    )
    os.chmod(fake_ssh, 0o755)

    ledger_text = "\n".join(
        [
            json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
            json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False)),
        ]
    )

    def run_deploy_rb(health: str, writable: str, ssh_rc: int = 0) -> subprocess.CompletedProcess[str]:
        ssh_calls_log.write_text("", encoding="utf-8")
        env = {
            **os.environ,
            "PATH": f"{fake_bin}:{os.environ['PATH']}",
            "FAKE_SSH_LOG": str(ssh_calls_log),
            "FAKE_LEDGER": ledger_text,
            "FAKE_LAST_SHA": SHA_C[:12],
            "FAKE_HEALTH": health,
            "FAKE_WRITABLE": writable,
            "FAKE_SSH_RC": str(ssh_rc),
        }
        return subprocess.run(
            [
                "/bin/bash",
                str(deploy_script),
                "--host",
                "qsuite-prod",
                "--rollback",
                "--rollback-target",
                SHA_B,
                "--rollback-build-id",
                f"{SHA_B[:12]}-linux-x86_64",
                "--rollback-from",
                SHA_C,
            ],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )

    # 1. Live /api/health returns B -> exits 2 with PRE_STOP_HALTED, only 1 SSH call (baseline read, NO cutover)!
    p_b = run_deploy_rb(json.dumps({"status": "ok", "build_id": f"{SHA_B[:12]}-linux-x86_64"}), "1")
    assert p_b.returncode == 2
    assert "PRE_STOP_HALTED" in p_b.stderr
    assert len(ssh_calls_log.read_text(encoding="utf-8").splitlines()) == 1

    # 2. Live /api/health returns D -> exits 2 with PRE_STOP_HALTED, NO cutover!
    p_d = run_deploy_rb(json.dumps({"status": "ok", "build_id": f"{SHA_D[:12]}-linux-x86_64"}), "1")
    assert p_d.returncode == 2
    assert "PRE_STOP_HALTED" in p_d.stderr
    assert len(ssh_calls_log.read_text(encoding="utf-8").splitlines()) == 1

    # 3. Live /api/health empty/unreachable -> exits 2 Fail-Closed with PRE_STOP_HALTED!
    p_empty = run_deploy_rb("", "1")
    assert p_empty.returncode == 2
    assert "PRE_STOP_HALTED" in p_empty.stderr
    assert len(ssh_calls_log.read_text(encoding="utf-8").splitlines()) == 1

    # 4. Ledger read-only -> exits 2 with PRE_STOP_HALTED, NO cutover!
    p_ro = run_deploy_rb(json.dumps({"status": "ok", "build_id": f"{SHA_C[:12]}-linux-x86_64"}), "0:read-only")
    assert p_ro.returncode == 2
    assert "PRE_STOP_HALTED" in p_ro.stderr
    assert len(ssh_calls_log.read_text(encoding="utf-8").splitlines()) == 1

    # 5. Baseline SSH exit 255 -> exits 255 with PRE_STOP_HALTED!
    p_255 = run_deploy_rb("", "1", ssh_rc=255)
    assert p_255.returncode == 255
    assert "PRE_STOP_HALTED" in p_255.stderr


def test_r5_fix3_step5_ok_false_blocks_step6_and_reports_failed(tmp_path: Path) -> None:
    sha = "e" * 64
    for bad_step5 in (
        json.dumps({"ok": False, "error": "corrupt staging db"}),
        json.dumps({"ok": "true", "evidence_dir": "/data/qsuite/backups/rolled-back-r5"}),
        json.dumps({"ok": True, "evidence_dir": "/data/qsuite/backups/rolled-back-r5", "restored_sha256": "0" * 64}),
        json.dumps({"ok": True, "evidence_dir": "/data/qsuite/backups/rolled-back-r5", "quick_check": "corrupt"}),
    ):
        def runner_bad_step5(cmd, _out=bad_step5, **kwargs):
            if cmd[0].endswith("deploy-prod.sh"):
                raise AssertionError("Step 6 MUST NOT run when Step 5 ok is not True!")
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=_step3_ok_payload(release_id="r5", backup_sha256=sha), stderr=""
                )
            if remote.startswith("python3 - "):
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps(_preflight_payload(release_id="r5", backup_sha256=sha)), stderr=""
                )
            if ":/backups:ro" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "stop qsuited" in remote:
                return _stop_receipt(cmd)
            if ":/data/qsuite" in remote and "docker run --rm" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_out, stderr="")
            raise AssertionError(f"unexpected command: {cmd}")

        with pytest.raises(RuntimeError, match="step 5"):
            rollback.rollback_release(
                prev_short=SHA_B[:12],
                target_short=SHA_C[:12],
                has_migration=True,
                release_id="r5",
                repo_root=tmp_path,
                runner=runner_bad_step5,
            )


def test_r5_fix4_pre_stop_spawn_and_ssh255_never_mark_service_stopped(
    tmp_path: Path,
) -> None:
    sha = "f" * 64

    # 1. Step 4 OSError (process never started) & SSH 255 without sentinel -> halted / stopped_service=False!
    for mode in ("oserror", "ssh255"):
        def runner_s4_pre_stop(cmd, _mode=mode, **kwargs):
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(backup_sha256=sha), stderr="")
            if remote.startswith("python3 - "):
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload(backup_sha256=sha)), stderr="")
            if ":/backups:ro" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "stop qsuited" in remote:
                if _mode == "oserror":
                    raise FileNotFoundError("ssh binary not found")
                return subprocess.CompletedProcess(cmd, 255, stdout="", stderr="ssh: connect refused")
            raise AssertionError(f"unexpected command: {cmd}")

        res = rollback.rollback_release(
            prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_s4_pre_stop
        )
        assert res["status"] == "halted" and res["halted_at_step"] == 4 and res["stopped_service"] is False

    # 2. Path A deploy-prod.sh OSError & SSH 255 (reading baseline) -> halted / stopped_service=False!
    for mode in ("oserror", "ssh255"):
        def runner_pa_deploy(cmd, _mode=mode, **kwargs):
            if cmd[0] == "ssh" and cmd[-1].startswith("python3 - "):
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        _preflight_payload(
                            rollback_mode="ledger_rollback_from_target",
                            effective_has_migration=False,
                            ledger_has_migration=False,
                        )
                    ),
                    stderr="",
                )
            if cmd[0].endswith("deploy-prod.sh"):
                if _mode == "oserror":
                    raise FileNotFoundError("deploy-prod.sh not executable")
                return subprocess.CompletedProcess(cmd, 255, stdout="", stderr="ssh: connect refused")
            raise AssertionError(f"unexpected command: {cmd}")

        res = rollback.rollback_release(
            prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=False, repo_root=tmp_path, runner=runner_pa_deploy
        )
        assert res["status"] == "halted" and res["stopped_service"] is False

    # 3. Path A direct restore OSError & SSH 255 -> halted / stopped_service=False!
    for mode in ("oserror", "ssh255"):
        def runner_pa_direct(cmd, _mode=mode, **kwargs):
            remote = cmd[-1]
            if cmd[0] == "ssh" and remote.startswith("python3 - "):
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        _preflight_payload(
                            rollback_mode="direct_restore_to_baseline",
                            effective_has_migration=False,
                            ledger_has_migration=False,
                        )
                    ),
                    stderr="",
                )
            if cmd[0] == "ssh" and remote.startswith("bash -s -- "):
                if _mode == "oserror":
                    raise OSError("ssh spawn failed")
                return subprocess.CompletedProcess(cmd, 255, stdout="", stderr="ssh: connect refused")
            raise AssertionError(f"unexpected command: {cmd}")

        res = rollback.rollback_release(
            prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=False, repo_root=tmp_path, runner=runner_pa_direct
        )
        assert res["status"] == "halted" and res["stopped_service"] is False

    # 4. Step 4 failure AFTER exact random-nonce sentinel MUST raise RuntimeError (post-stop failed)!
    def runner_s4_post_sentinel(cmd, **kwargs):
        remote = cmd[-1]
        if "--step3-disk-check" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(backup_sha256=sha), stderr="")
        if remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload(backup_sha256=sha)), stderr="")
        if ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
        if "stop qsuited" in remote:
            tok = remote.split("QSUITE_STOP_SERVICE_BEGIN:%s\\n' ")[1].split()[0].strip("'")
            return subprocess.CompletedProcess(
                cmd, 255, stdout=b"", stderr=f"\nQSUITE_STOP_SERVICE_BEGIN:{tok}\nconnection reset".encode()
            )
        raise AssertionError(f"unexpected command: {cmd}")

    with pytest.raises(RuntimeError, match="step 4"):
        rollback.rollback_release(
            prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_s4_post_sentinel
        )


def test_r5_fix5_strict_ledger_schema_40char_prefix_unrecorded_tail_and_response_full_sha(
    tmp_path: Path,
) -> None:
    compose = tmp_path / "qsuite"
    (compose / "backups").mkdir(parents=True)
    (compose / "db").mkdir(parents=True)
    _seed_valid_qsuite_db(compose / "db" / "qsuite.db", "live-C")
    bk_bc = compose / "backups" / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    _seed_valid_qsuite_db(bk_bc, "backup-B")

    # 1. Prior B entry in A->B, B->C succeeded with short_sha +1/+4/+52 "9"s -> ALL rejected!
    for suffix in ("9", "9999", "9" * 52):
        (compose / "release-history.jsonl").write_text(
            "\n".join(
                [
                    json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, short_sha=SHA_B[:12] + suffix)),
                    json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc))),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        pre_pb = _run_local_step1(compose)
        assert "prior_baseline" in pre_pb["sha_conflict_error"]

    # 2. Unrecorded C with 16-char corrupted target_short MUST NOT truncate to 12 chars!
    (compose / "release-history.jsonl").write_text(
        json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)) + "\n",
        encoding="utf-8",
    )
    pre_unrec16 = _run_local_step1(
        compose, target_short=SHA_C[:12] + "9999", target_sha="", has_migration=True
    )
    assert "without truncation" in pre_unrec16["sha_conflict_error"]

    # 3. Missing / non-bool has_migration (5 cases) and empty build_id (2 cases) -> ALL rejected!
    for bad_entry in (
        {k: v for k, v in _ledger_entry(target_sha=SHA_C, prev_sha=SHA_B).items() if k != "has_migration"},
        {**_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B), "has_migration": None},
        {**_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B), "has_migration": 1},
        {**_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B), "has_migration": "true"},
        {**_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B), "has_migration": "false"},
        {**_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B), "build_id": ""},
    ):
        (compose / "release-history.jsonl").write_text(
            "\n".join(
                [
                    json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A)),
                    json.dumps(bad_entry),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        pre_bad = _run_local_step1(compose)
        assert pre_bad["sha_conflict_error"] != ""

    # Empty build_id on prior B entry also rejected!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, build_id="")),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc))),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    assert "build_id" in _run_local_step1(compose)["sha_conflict_error"]

    # 4. Legal 39, 40, and 41-char prefixes of 64-char SHAs ALL accepted (40-char NOT misclassified as full SHA)!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc))),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    for plen in (39, 40, 41):
        p_args = rollback.validate_rollback_args(
            prev_short=SHA_B[:plen],
            target_short=SHA_C[:plen],
            prev_sha=None,
            target_sha=None,
            prev_build_id=None,
            health_timeout=60,
            keep_rolled_back=2,
            release_id="r-p40",
            compose_dir="/data/qsuite",
            db_path=None,
        )
        assert p_args[0] == SHA_B[:plen] and p_args[2] == ""
        pre_p = _run_local_step1(
            compose, prev_short=SHA_B[:plen], target_short=SHA_C[:plen], prev_sha="", target_sha=""
        )
        assert pre_p["sha_conflict_error"] == ""
        assert pre_p["rollback_mode"] == "ledger_rollback_from_target"
        assert pre_p["restore_sha"] == SHA_B
        assert pre_p["resolved_target_sha"] == SHA_C

    # 5. Step 1 response full SHA tail mismatch (restore_sha or resolved_target_sha) -> HALTED!
    for field, bad_val in (
        ("restore_sha", SHA_B[:12] + "9" * 52),
        ("resolved_target_sha", SHA_C[:12] + "9" * 52),
    ):
        def runner_bad_resp_sha(cmd, _f=field, _v=bad_val, **kwargs):
            doc = _preflight_payload()
            doc[_f] = _v
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")

        r_tail = rollback.rollback_release(
            prev_short=SHA_B[:12],
            prev_sha=SHA_B,
            target_short=SHA_C[:12],
            target_sha=SHA_C,
            has_migration=True,
            repo_root=tmp_path,
            runner=runner_bad_resp_sha,
        )
        assert r_tail["status"] == "halted" and r_tail["halted_at_step"] == 1 and r_tail["stopped_service"] is False


def test_r5_fix6_missing_live_db_and_spoofed_evidence_dir_halt_before_stop(
    tmp_path: Path,
) -> None:
    compose = tmp_path / "qsuite"
    backups = compose / "backups"
    db_dir = compose / "db"
    backups.mkdir(parents=True)
    db_dir.mkdir(parents=True)
    bk_bc = backups / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    _seed_valid_qsuite_db(bk_bc, "backup-B")
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc))),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    # 1. Live db/qsuite.db missing BEFORE Step 1 -> Step 1 db_path_error!
    pre_missing_db = _run_local_step1(compose)
    assert "does not exist" in pre_missing_db["db_path_error"]

    # 2. Live db/qsuite.db moved away AFTER Step 1/2 -> Step 3 db_is_regular is False!
    _seed_valid_qsuite_db(db_dir / "qsuite.db", "live-C")
    assert _run_local_step1(compose)["db_path_error"] == ""
    (db_dir / "qsuite.db").unlink()
    s3_missing_db = _run_local_step3(compose, backup_real_path=bk_bc, release_id="r-nodb")
    assert s3_missing_db["db_is_regular"] is False

    # 3. Step 1 returns spoofed evidence_dir -> halted at Step 1 before stop!
    def runner_spoof_ev_s1(cmd, **kwargs):
        doc = _preflight_payload(release_id="r-spoof")
        doc["evidence_dir"] = "/tmp/unrelated-nonexistent-ev"
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")

    r_sp1 = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        release_id="r-spoof",
        repo_root=tmp_path,
        runner=runner_spoof_ev_s1,
    )
    assert r_sp1["status"] == "halted" and r_sp1["halted_at_step"] == 1 and r_sp1["stopped_service"] is False
    assert "non-canonical or does not equal" in r_sp1["reason"]

    # 4. Step 3 returns spoofed evidence_dir -> halted at Step 3 before stop!
    def runner_spoof_ev_s3(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and "--step3-disk-check" in remote:
            doc = json.loads(_step3_ok_payload(release_id="r-spoof3"))
            doc["evidence_dir"] = "/tmp/unrelated-nonexistent-ev"
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload(release_id="r-spoof3")), stderr="")
        if cmd[0] == "ssh" and ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(), stderr="")
        raise AssertionError(f"must halt at step 3 on spoofed evidence_dir: {cmd}")

    r_sp3 = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        release_id="r-spoof3",
        repo_root=tmp_path,
        runner=runner_spoof_ev_s3,
    )
    assert r_sp3["status"] == "halted" and r_sp3["halted_at_step"] == 3 and r_sp3["stopped_service"] is False
    assert "non-canonical or does not equal" in r_sp3["reason"]


def test_r6_item1_step5_mandatory_receipt_contract_blocks_step6(tmp_path: Path) -> None:
    sha = "a" * 64
    full_valid = {
        "ok": True,
        "db_path": "/data/qsuite/db/qsuite.db",
        "restored_from": f"/data/qsuite/backups/pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db",
        "stopped_files": STOPPED_FILES,
        "moved_files": ["qsuite.db"],
        "restored_sha256": sha,
        "evidence_dir": "/data/qsuite/backups/rolled-back-r6s5",
        "evidence_path": "/data/qsuite/backups/rolled-back-r6s5/qsuite.db",
        "quick_check": "ok",
    }
    bad_payloads = [
        {"ok": True, "evidence_dir": "/data/qsuite/backups/rolled-back-r6s5"},
        {k: v for k, v in full_valid.items() if k != "restored_sha256"},
        {k: v for k, v in full_valid.items() if k != "stopped_files"},
        {**full_valid, "stopped_files": [None, None, None]},
        {**full_valid, "moved_files": ["qsuite.db", "qsuite.db-wal"]},
        {k: v for k, v in full_valid.items() if k != "quick_check"},
        {k: v for k, v in full_valid.items() if k != "db_path"},
        {k: v for k, v in full_valid.items() if k != "restored_from"},
        {**full_valid, "quick_check": ""},
        {**full_valid, "quick_check": False},
        {**full_valid, "evidence_dir": "/data/qsuite/backups/rolled-back-wrong"},
        {**full_valid, "db_path": "/tmp/wrong.db"},
        {**full_valid, "restored_from": "/data/qsuite/backups/wrong.db"},
    ]
    for bad_doc in bad_payloads:
        def runner_s5(cmd, _doc=bad_doc, **kwargs):
            if cmd[0].endswith("deploy-prod.sh"):
                raise AssertionError(f"Step 6 MUST NOT run for incomplete Step 5 receipt: {_doc}")
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=_step3_ok_payload(release_id="r6s5", backup_sha256=sha), stderr=""
                )
            if remote.startswith("python3 - "):
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps(_preflight_payload(release_id="r6s5", backup_sha256=sha)), stderr=""
                )
            if ":/backups:ro" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "stop qsuited" in remote:
                return _stop_receipt(cmd)
            if ":/data/qsuite" in remote and "docker run --rm" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_doc), stderr="")
            raise AssertionError(f"unexpected command: {cmd}")

        with pytest.raises(RuntimeError, match="step 5"):
            rollback.rollback_release(
                prev_short=SHA_B[:12],
                target_short=SHA_C[:12],
                has_migration=True,
                release_id="r6s5",
                repo_root=tmp_path,
                runner=runner_s5,
            )


def test_r6_item2_sentinel_is_sole_criterion_for_service_stopped(tmp_path: Path) -> None:
    sha = "b" * 64

    # 1. Step 4 cd failure (exit 1, NO QSUITE_STOP_SERVICE_BEGIN sentinel) -> halted / 2 / False!
    def runner_s4_cd_fail(cmd, **kwargs):
        remote = cmd[-1]
        if "--step3-disk-check" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(backup_sha256=sha), stderr="")
        if remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload(backup_sha256=sha)), stderr="")
        if ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
        if "stop qsuited" in remote:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="bash: cd: /data/qsuite: No such file or directory\n")
        raise AssertionError(f"unexpected command: {cmd}")

    r_cd = rollback.rollback_release(
        prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_s4_cd_fail
    )
    assert r_cd["status"] == "halted" and r_cd["halted_at_step"] == 4 and r_cd["stopped_service"] is False

    # 2. Path A deploy-prod.sh exits 1 without sentinel (e.g. DEPLOY_PRE_RELEASE_BACKUP_KEEP=bad or docker tag fail) -> halted / False!
    for err_msg in (
        "DEPLOY_PRE_RELEASE_BACKUP_KEEP 必须为正整数: bad\n",
        "Error response from daemon: docker tag failed\n",
        "Error response from daemon: docker pull failed\n",
    ):
        def runner_pa_exit1(cmd, _err=err_msg, **kwargs):
            if cmd[0] == "ssh" and cmd[-1].startswith("python3 - "):
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        _preflight_payload(
                            rollback_mode="ledger_rollback_from_target",
                            effective_has_migration=False,
                            ledger_has_migration=False,
                        )
                    ),
                    stderr="",
                )
            if cmd[0].endswith("deploy-prod.sh"):
                return subprocess.CompletedProcess(cmd, 1, stdout="", stderr=_err)
            raise AssertionError(f"unexpected command: {cmd}")

        r_pa = rollback.rollback_release(
            prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=False, repo_root=tmp_path, runner=runner_pa_exit1
        )
        assert r_pa["status"] == "halted" and r_pa["stopped_service"] is False

    # 3. Path A direct restore exits 1 without sentinel (e.g. docker tag fail) -> halted / False!
    def runner_pa_direct_exit1(cmd, **kwargs):
        remote = cmd[-1]
        if cmd[0] == "ssh" and remote.startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    _preflight_payload(
                        rollback_mode="direct_restore_to_baseline",
                        effective_has_migration=False,
                        ledger_has_migration=False,
                    )
                ),
                stderr="",
            )
        if cmd[0] == "ssh" and remote.startswith("bash -s -- "):
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="docker tag failed before compose up\n")
        raise AssertionError(f"unexpected command: {cmd}")

    r_dir1 = rollback.rollback_release(
        prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=False, repo_root=tmp_path, runner=runner_pa_direct_exit1
    )
    assert r_dir1["status"] == "halted" and r_dir1["stopped_service"] is False

    # 4. Path A deploy-prod.sh failing AFTER writing out-of-band stop marker -> raises RuntimeError (failed / 1 / True)!
    def runner_pa_after_sentinel(cmd, **kwargs):
        if cmd[0] == "ssh" and cmd[-1].startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    _preflight_payload(
                        rollback_mode="ledger_rollback_from_target",
                        effective_has_migration=False,
                        ledger_has_migration=False,
                    )
                ),
                stderr="",
            )
        if cmd[0].endswith("deploy-prod.sh"):
            env = kwargs["env"]
            Path(env["QSUITE_STOP_MARKER_FILE"]).write_text(env["QSUITE_STOP_SENTINEL_TOKEN"], encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 1, stdout=b"", stderr=b"compose up failed\n")
        raise AssertionError(f"unexpected command: {cmd}")

    with pytest.raises(RuntimeError, match="deploy-prod.sh"):
        rollback.rollback_release(
            prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=False, repo_root=tmp_path, runner=runner_pa_after_sentinel
        )


def test_r6_item3_helper_missing_has_migration_prior_b_tail_collision_and_full_response_schema(
    tmp_path: Path,
) -> None:
    # 1. deploy_prod_helper.py select-rollback MUST reject deleted/non-bool has_migration & contradictory backup!
    helper = rollback.REPO_ROOT / "scripts" / "deploy_prod_helper.py"
    c_no_mig_key = {
        k: v
        for k, v in _ledger_entry(
            target_sha=SHA_C,
            prev_sha=SHA_B,
            has_migration=True,
            pre_migration_backup="/data/qsuite/backups/pre.db",
        ).items()
        if k != "has_migration"
    }
    for bad_c in (
        c_no_mig_key,
        {**c_no_mig_key, "has_migration": "true"},
        {**c_no_mig_key, "has_migration": 1},
        {**c_no_mig_key, "has_migration": False},  # contradicts non-empty pre_migration_backup!
    ):
        ledger_raw = "\n".join(
            [json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A)), json.dumps(bad_c)]
        ) + "\n"
        proc = subprocess.run(
            [sys.executable, str(helper), "select-rollback", "--after-db-restore", "0"],
            input=ledger_raw,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 4, f"expected rc=4 for {bad_c}, got rc={proc.returncode} out={proc.stdout}"

    # 2. Prior B entry has same 12-char prefix as B but corrupted tail (SHA_B_COLLIDE) while caller
    #    passes valid 39-char --prev-short SHA_B[:39] -> MUST halt at Step 1!
    compose = tmp_path / "qsuite"
    (compose / "backups").mkdir(parents=True)
    (compose / "db").mkdir(parents=True)
    _seed_valid_qsuite_db(compose / "db" / "qsuite.db", "live-C")
    bk_bc = compose / "backups" / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    _seed_valid_qsuite_db(bk_bc, "backup-B")
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B_COLLIDE, prev_sha=SHA_A)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=str(bk_bc))),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_prior_tail = _run_local_step1(
        compose, prev_short=SHA_B[:39], prev_sha="", target_short=SHA_C[:12], target_sha=""
    )
    assert "does not match C prev_sha" in pre_prior_tail["sha_conflict_error"]

    # 3. Step 1 response resolved_prev_short with corrupted tail -> HALTED!
    def runner_bad_resolved_prev_short(cmd, **kwargs):
        doc = _preflight_payload()
        doc["resolved_prev_short"] = SHA_B[:12] + "9999"
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")

    r_rps = rollback.rollback_release(
        prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_bad_resolved_prev_short
    )
    assert r_rps["status"] == "halted" and r_rps["halted_at_step"] == 1 and r_rps["stopped_service"] is False

    # 4. With --has-migration=True, deleting OR mutating Step 1 migration booleans or any required field MUST halt (NO short-circuit)!
    for mut_key, mut_val in (
        ("ledger_has_migration", None),
        ("effective_has_migration", None),
        ("ledger_has_migration", "true"),
        ("effective_has_migration", 1),
        ("effective_has_migration", False),
        ("ledger_entry_count", None),
        ("disk_root", None),
        ("registry_errors", "not-a-list"),
    ):
        def runner_mut_s1(cmd, _k=mut_key, _v=mut_val, **kwargs):
            doc = _preflight_payload()
            if _v is None:
                del doc[_k]
            else:
                doc[_k] = _v
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")

        r_mut = rollback.rollback_release(
            prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_mut_s1
        )
        assert r_mut["status"] == "halted" and r_mut["halted_at_step"] == 1 and r_mut["stopped_service"] is False

    # 5. Step 2 missing st_dev/table_counts & Step 3 missing disk_root -> ALL halt before stop!
    def runner_s2_missing_dev(cmd, **kwargs):
        remote = cmd[-1]
        if remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
        if ":/backups:ro" in remote:
            doc = json.loads(_step2_ok_payload())
            del doc["st_dev"]
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")
        raise AssertionError(f"must halt at step 2: {cmd}")

    r_s2 = rollback.rollback_release(
        prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_s2_missing_dev
    )
    assert r_s2["status"] == "halted" and r_s2["halted_at_step"] == 2 and r_s2["stopped_service"] is False

    def runner_s3_missing_disk_root(cmd, **kwargs):
        remote = cmd[-1]
        if "--step3-disk-check" in remote:
            doc = json.loads(_step3_ok_payload())
            del doc["disk_root"]
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")
        if remote.startswith("python3 - "):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_preflight_payload()), stderr="")
        if ":/backups:ro" in remote:
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(), stderr="")
        raise AssertionError(f"must halt at step 3: {cmd}")

    r_s3 = rollback.rollback_release(
        prev_short=SHA_B[:12], target_short=SHA_C[:12], has_migration=True, repo_root=tmp_path, runner=runner_s3_missing_disk_root
    )
    assert r_s3["status"] == "halted" and r_s3["halted_at_step"] == 3 and r_s3["stopped_service"] is False


def test_r7_item1_step5_evidence_path_and_strict_no_normpath_paths(tmp_path: Path) -> None:
    # 1. Local restore_db_in_dir emits exact canonical evidence_path
    compose = tmp_path / "qsuite"
    backups = compose / "backups"
    db_dir = compose / "db"
    backups.mkdir(parents=True)
    db_dir.mkdir(parents=True)
    _seed_valid_qsuite_db(db_dir / "qsuite.db", "live-C")
    bk_bc = backups / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    _seed_valid_qsuite_db(bk_bc, "backup-B")
    res_local = rollback.restore_db_in_dir(
        compose, bk_bc, release_id="r7-ev", chown_fn=lambda p, u, g: None
    )
    assert res_local["evidence_path"] == str(backups / "rolled-back-r7-ev" / "qsuite.db")

    # 2. Step 5 missing/conflicting evidence_path or non-canonical (.., ., //) paths MUST block Step 6!
    sha = "a" * 64
    base_ok = {
        "ok": True,
        "db_path": "/data/qsuite/db/qsuite.db",
        "restored_from": f"/data/qsuite/backups/pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db",
        "stopped_files": STOPPED_FILES,
        "moved_files": ["qsuite.db"],
        "restored_sha256": sha,
        "evidence_dir": "/data/qsuite/backups/rolled-back-r7s5",
        "evidence_path": "/data/qsuite/backups/rolled-back-r7s5/qsuite.db",
        "quick_check": "ok",
    }
    bad_variants = [
        {k: v for k, v in base_ok.items() if k != "evidence_path"},
        {**base_ok, "evidence_path": "/data/qsuite/backups/rolled-back-other/qsuite.db"},
        {**base_ok, "evidence_path": "/data/qsuite/backups/rolled-back-r7s5/./qsuite.db"},
        {**base_ok, "db_path": "/data/qsuite/db/qsuite.db/../qsuite.db"},
        {**base_ok, "evidence_dir": "/data/qsuite/backups//rolled-back-r7s5"},
        {**base_ok, "restored_from": f"/data/qsuite/backups/./pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"},
    ]
    for bad in bad_variants:
        def runner_r7_s5(cmd, _doc=bad, **kwargs):
            if cmd[0].endswith("deploy-prod.sh"):
                raise AssertionError(f"Step 6 MUST NOT run on non-canonical/missing Step 5 receipt: {_doc}")
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=_step3_ok_payload(release_id="r7s5", backup_sha256=sha), stderr=""
                )
            if remote.startswith("python3 - "):
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps(_preflight_payload(release_id="r7s5", backup_sha256=sha)), stderr=""
                )
            if ":/backups:ro" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "stop qsuited" in remote:
                return _stop_receipt(cmd)
            if ":/data/qsuite" in remote and "docker run --rm" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_doc), stderr="")
            raise AssertionError(f"unexpected command: {cmd}")

        with pytest.raises(RuntimeError, match="step 5"):
            rollback.rollback_release(
                prev_short=SHA_B[:12],
                target_short=SHA_C[:12],
                has_migration=True,
                release_id="r7s5",
                repo_root=tmp_path,
                runner=runner_r7_s5,
            )


def test_r7_item2_raw_bytes_whole_line_sentinel_rejects_substring_and_handles_0xff(
    tmp_path: Path,
) -> None:
    sha = "c" * 64

    # 1. Substring sentinel inside an error line BEFORE stop -> halted / 2 / False!
    spoof_bytes = b"ERROR: version mismatch mentions QSUITE_STOP_SERVICE_BEGIN in log\n"
    for mode in ("step4", "path_a_deploy", "path_a_direct"):
        def runner_spoof(cmd, _mode=mode, **kwargs):
            if cmd[0].endswith("deploy-prod.sh"):
                return subprocess.CompletedProcess(cmd, 1, stdout=b"", stderr=spoof_bytes)
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(backup_sha256=sha), stderr="")
            if remote.startswith("python3 - "):
                rb_mode = "direct_restore_to_baseline" if _mode == "path_a_direct" else "ledger_rollback_from_target"
                mig = _mode == "step4"
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        _preflight_payload(
                            rollback_mode=rb_mode,
                            effective_has_migration=mig,
                            ledger_has_migration=mig,
                            backup_sha256=sha,
                        )
                    ),
                    stderr="",
                )
            if ":/backups:ro" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "stop qsuited" in remote or remote.startswith("bash -s -- "):
                return subprocess.CompletedProcess(cmd, 1, stdout=b"", stderr=spoof_bytes)
            raise AssertionError(f"unexpected command: {cmd}")

        res = rollback.rollback_release(
            prev_short=SHA_B[:12],
            target_short=SHA_C[:12],
            has_migration=(mode == "step4"),
            repo_root=tmp_path,
            runner=runner_spoof,
        )
        assert res["status"] == "halted" and res["stopped_service"] is False

    # 2. Exact whole-line 128-bit random nonce sentinel followed by invalid UTF-8 0xff bytes -> failed / 1 / True (NOT halted)!
    for mode in ("step4", "path_a_deploy", "path_a_direct"):
        def runner_0xff(cmd, _mode=mode, **kwargs):
            assert kwargs.get("text") is False or cmd[0] == "ssh"
            if cmd[0].endswith("deploy-prod.sh"):
                assert kwargs.get("text") is False
                tok = kwargs["env"]["QSUITE_STOP_SENTINEL_TOKEN"]
                payload = b"progress" + f"\nQSUITE_STOP_SERVICE_BEGIN:{tok}\n".encode() + b"\xff\xfecrash after stop\n"
                return subprocess.CompletedProcess(cmd, 1, stdout=b"", stderr=payload)
            remote = cmd[-1]
            if "--step3-disk-check" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(backup_sha256=sha), stderr="")
            if remote.startswith("python3 - "):
                rb_mode = "direct_restore_to_baseline" if _mode == "path_a_direct" else "ledger_rollback_from_target"
                mig = _mode == "step4"
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps(
                        _preflight_payload(
                            rollback_mode=rb_mode,
                            effective_has_migration=mig,
                            ledger_has_migration=mig,
                            backup_sha256=sha,
                        )
                    ),
                    stderr="",
                )
            if ":/backups:ro" in remote:
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "stop qsuited" in remote:
                assert kwargs.get("text") is False
                tok = remote.split("QSUITE_STOP_SERVICE_BEGIN:%s\\n' ")[1].split()[0].strip("'")
                payload = b"progress" + f"\nQSUITE_STOP_SERVICE_BEGIN:{tok}\n".encode() + b"\xff\xfecrash after stop\n"
                return subprocess.CompletedProcess(cmd, 1, stdout=b"", stderr=payload)
            if remote.startswith("bash -s -- "):
                assert kwargs.get("text") is False
                import base64
                cfg_b64 = remote.split()[-1].strip("'")
                tok = json.loads(base64.b64decode(cfg_b64).decode("utf-8"))["stop_sentinel_token"]
                payload = b"progress" + f"\nQSUITE_STOP_SERVICE_BEGIN:{tok}\n".encode() + b"\xff\xfecrash after stop\n"
                return subprocess.CompletedProcess(cmd, 1, stdout=b"", stderr=payload)
            raise AssertionError(f"unexpected command: {cmd}")

        with pytest.raises(RuntimeError):
            rollback.rollback_release(
                prev_short=SHA_B[:12],
                target_short=SHA_C[:12],
                has_migration=(mode == "step4"),
                repo_root=tmp_path,
                runner=runner_0xff,
            )


def test_r7_item3_helper_parity_deploy_sh_recheck_and_path_a_schema_parity(
    tmp_path: Path,
) -> None:
    helper = rollback.REPO_ROOT / "scripts" / "deploy_prod_helper.py"

    # 1. deploy_prod_helper.py rejects prior B tail collision AND C missing short_sha / build_id!
    prior_collide = "\n".join(
        [
            json.dumps(_ledger_entry(target_sha=SHA_B_COLLIDE, prev_sha=SHA_A)),
            json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False)),
        ]
    ) + "\n"
    c_no_short = "\n".join(
        [
            json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A)),
            json.dumps({k: v for k, v in _ledger_entry(target_sha=SHA_C, prev_sha=SHA_B).items() if k != "short_sha"}),
        ]
    ) + "\n"
    c_no_bid = "\n".join(
        [
            json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A)),
            json.dumps({k: v for k, v in _ledger_entry(target_sha=SHA_C, prev_sha=SHA_B).items() if k != "build_id"}),
        ]
    ) + "\n"
    for bad_ledger in (prior_collide, c_no_short, c_no_bid):
        proc = subprocess.run(
            [
                sys.executable,
                str(helper),
                "select-rollback",
                "--after-db-restore",
                "0",
                "--locked-target-sha",
                SHA_B,
                "--locked-build-id",
                f"{SHA_B[:12]}-linux-x86_64",
                "--locked-from-sha",
                SHA_C,
            ],
            input=bad_ledger,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 4, f"expected rc=4, got {proc.returncode}: {proc.stderr}"

    # 2. deploy-prod.sh re-validates helper JSON output: rejects prev_sha wrong tail & has_migration="false"!
    sandbox_repo = tmp_path / "repo"
    (sandbox_repo / "scripts").mkdir(parents=True)
    (sandbox_repo / "crates" / "qsuite-worker-proto" / "src").mkdir(parents=True)
    (sandbox_repo / "crates" / "qsuite-worker-proto" / "src" / "lib.rs").write_text(
        "pub const PROTOCOL_VERSION: u32 = 25;\n", encoding="utf-8"
    )
    deploy_copy = sandbox_repo / "scripts" / "deploy-prod.sh"
    deploy_copy.write_text(
        (rollback.REPO_ROOT / "scripts" / "deploy-prod.sh").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    os.chmod(deploy_copy, 0o755)
    helper_copy = sandbox_repo / "scripts" / "deploy_prod_helper.py"
    helper_copy.write_text(
        """#!/usr/bin/env python3
import os, sys
if len(sys.argv) > 1 and sys.argv[1] == "select-rollback":
    print(os.environ["FAKE_HELPER_JSON"])
    sys.exit(0)
if len(sys.argv) > 1 and sys.argv[1] == "resolve-backup-keep":
    print("5")
    sys.exit(0)
if len(sys.argv) > 1 and sys.argv[1] == "extract-protocol-version":
    print("25")
    sys.exit(0)
sys.exit(0)
""",
        encoding="utf-8",
    )
    os.chmod(helper_copy, 0o755)

    fake_bin = tmp_path / "fakebin_r7"
    fake_bin.mkdir()
    ssh_log = tmp_path / "ssh_r7.log"
    fake_ssh = fake_bin / "ssh"
    fake_ssh.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
echo "$*" >> "$FAKE_SSH_LOG"
cat <<EOF
__LEDGER_START__
${FAKE_LEDGER}
__LEDGER_END__
__LAST_SHA_START__
${FAKE_LAST_SHA}
__LAST_SHA_END__
__HEALTH_START__
${FAKE_HEALTH}
__HEALTH_END__
__LEDGER_WRITABLE_START__
1
__LEDGER_WRITABLE_END__
EOF
""",
        encoding="utf-8",
    )
    os.chmod(fake_ssh, 0o755)

    good_ledger = "\n".join(
        [
            json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
            json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False)),
        ]
    )
    bad_helper_payloads = [
        # prev_sha wrong tail!
        {
            "current_sha": SHA_C,
            "current_short": SHA_C[:12],
            "current_build_id": f"{SHA_C[:12]}-linux-x86_64",
            "prev_sha": SHA_B_COLLIDE,
            "prev_short": SHA_B[:12],
            "prev_build_id": f"{SHA_B[:12]}-linux-x86_64",
            "has_migration": False,
            "pre_migration_backup": None,
        },
        # has_migration string "false" instead of strict bool!
        {
            "current_sha": SHA_C,
            "current_short": SHA_C[:12],
            "current_build_id": f"{SHA_C[:12]}-linux-x86_64",
            "prev_sha": SHA_B,
            "prev_short": SHA_B[:12],
            "prev_build_id": f"{SHA_B[:12]}-linux-x86_64",
            "has_migration": "false",
            "pre_migration_backup": None,
        },
    ]
    for bad_hp in bad_helper_payloads:
        ssh_log.write_text("", encoding="utf-8")
        env = {
            **os.environ,
            "PATH": f"{fake_bin}:{os.environ['PATH']}",
            "FAKE_SSH_LOG": str(ssh_log),
            "FAKE_LEDGER": good_ledger,
            "FAKE_LAST_SHA": SHA_C[:12],
            "FAKE_HEALTH": json.dumps({"status": "ok", "build_id": f"{SHA_C[:12]}-linux-x86_64"}),
            "FAKE_HELPER_JSON": json.dumps(bad_hp),
        }
        p = subprocess.run(
            ["/bin/bash", str(deploy_copy), "--host", "qsuite-prod", "--rollback"],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        assert p.returncode == 2
        assert "PRE_STOP_HALTED" in p.stderr
        assert len(ssh_log.read_text(encoding="utf-8").splitlines()) == 1  # ONLY baseline read, NO stop/cutover!

    # 3. Path A (no migration) rejects bad dir chains, empty resolved_target_sha, and non-canonical db_path!
    for mut_field, mut_val in (
        ("db_parent_chain", ["bad"]),
        ("backups_parent_chain", [[123, "bad", True]]),
        ("resolved_target_sha", ""),
        ("db_path", "/data/qsuite/db/qsuite.db/../qsuite.db"),
    ):
        def runner_pa_schema(cmd, _f=mut_field, _v=mut_val, **kwargs):
            doc = _preflight_payload(
                rollback_mode="direct_restore_to_baseline",
                effective_has_migration=False,
                ledger_has_migration=False,
            )
            doc[_f] = _v
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(doc), stderr="")

        r_pa = rollback.rollback_release(
            prev_short=SHA_B[:12],
            target_short=SHA_C[:12],
            has_migration=False,
            repo_root=tmp_path,
            runner=runner_pa_schema,
        )
        assert r_pa["status"] == "halted" and r_pa["halted_at_step"] == 1 and r_pa["stopped_service"] is False


def test_r8_item1_out_of_band_marker_nonce_handles_no_newline_pull_and_3line_spoof_build_id(
    tmp_path: Path,
) -> None:
    # Real deploy-prod.sh execution with mocked ssh/docker proving BOTH round-8 status.py cases!
    sandbox_repo = tmp_path / "repo_r8"
    (sandbox_repo / "scripts").mkdir(parents=True)
    (sandbox_repo / "crates" / "qsuite-worker-proto" / "src").mkdir(parents=True)
    (sandbox_repo / "crates" / "qsuite-worker-proto" / "src" / "lib.rs").write_text(
        "pub const PROTOCOL_VERSION: u32 = 25;\n", encoding="utf-8"
    )
    deploy_copy = sandbox_repo / "scripts" / "deploy-prod.sh"
    deploy_copy.write_text(
        (rollback.REPO_ROOT / "scripts" / "deploy-prod.sh").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    os.chmod(deploy_copy, 0o755)
    helper_copy = sandbox_repo / "scripts" / "deploy_prod_helper.py"
    helper_copy.write_text(
        (rollback.REPO_ROOT / "scripts" / "deploy_prod_helper.py").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    os.chmod(helper_copy, 0o755)

    # Case A: 3-line spoofed build_id with middle line == "QSUITE_STOP_SERVICE_BEGIN" ->
    #   ZERO up calls, ZERO failed ledger appends, marker file NOT written, rollback returns halted/2/False!
    fake_bin = tmp_path / "fakebin_r8"
    fake_bin.mkdir()
    ssh_log = tmp_path / "ssh_r8.log"
    fake_ssh = fake_bin / "ssh"
    fake_ssh.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
echo "$*" >> "$FAKE_SSH_LOG"
case "$FAKE_SCENARIO" in
  spoof_3line_bid)
    cat <<EOF
__LEDGER_START__
${FAKE_LEDGER}
__LEDGER_END__
__LAST_SHA_START__
${FAKE_LAST_SHA}
__LAST_SHA_END__
__HEALTH_START__
${FAKE_HEALTH}
__HEALTH_END__
__LEDGER_WRITABLE_START__
1
__LEDGER_WRITABLE_END__
EOF
    ;;
  pull_no_newline_then_up_fail)
    call_n="$(wc -l < "$FAKE_SSH_LOG")"
    if [[ "$call_n" -eq 1 ]]; then
      cat <<EOF
__LEDGER_START__
${FAKE_LEDGER}
__LEDGER_END__
__LAST_SHA_START__
${FAKE_LAST_SHA}
__LAST_SHA_END__
__HEALTH_START__
${FAKE_HEALTH}
__HEALTH_END__
__LEDGER_WRITABLE_START__
1
__LEDGER_WRITABLE_END__
EOF
    elif [[ "$call_n" -eq 2 ]]; then
      # Extract 9th positional arg (STOP_SENTINEL_TOKEN) passed after bash -s --
      tok="${*: -5:1}"
      # Simulate docker compose pull writing progress WITHOUT trailing newline, then nonce sentinel, then up failing!
      printf 'progress' >&2
      printf '\\nQSUITE_STOP_SERVICE_BEGIN:%s\\n' "$tok" >&2
      echo 'up failed after stop' >&2
      exit 1
    else
      # 3rd SSH call is append_remote_ledger(result="failed")!
      echo "ledger_appended" >> "$FAKE_LEDGER_APPEND_LOG"
      exit 0
    fi
    ;;
esac
""",
        encoding="utf-8",
    )
    os.chmod(fake_ssh, 0o755)

    good_ledger = "\n".join(
        [
            json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
            json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False)),
        ]
    )
    append_log = tmp_path / "append_r8.log"

    # Run Case A: 3-line fake build_id with QSUITE_STOP_SERVICE_BEGIN on middle line!
    ssh_log.write_text("", encoding="utf-8")
    append_log.write_text("", encoding="utf-8")
    spoof_health = json.dumps({"status": "ok", "build_id": "line1\nQSUITE_STOP_SERVICE_BEGIN\nline3"})

    def runner_real_deploy_case_a(cmd, **kwargs):
        if cmd[0] == "ssh" and cmd[-1].startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    _preflight_payload(
                        rollback_mode="ledger_rollback_from_target",
                        effective_has_migration=False,
                        ledger_has_migration=False,
                    )
                ),
                stderr="",
            )
        if cmd[0].endswith("deploy-prod.sh"):
            env = {
                **kwargs["env"],
                "PATH": f"{fake_bin}:{os.environ['PATH']}",
                "FAKE_SCENARIO": "spoof_3line_bid",
                "FAKE_SSH_LOG": str(ssh_log),
                "FAKE_LEDGER_APPEND_LOG": str(append_log),
                "FAKE_LEDGER": good_ledger,
                "FAKE_LAST_SHA": SHA_C[:12],
                "FAKE_HEALTH": spoof_health,
            }
            return subprocess.run(cmd, capture_output=True, text=False, check=False, env=env)
        raise AssertionError(f"unexpected command: {cmd}")

    res_spoof = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=False,
        repo_root=sandbox_repo,
        runner=runner_real_deploy_case_a,
    )
    assert res_spoof["status"] == "halted" and res_spoof["stopped_service"] is False
    assert len(ssh_log.read_text(encoding="utf-8").splitlines()) == 1  # ONLY baseline read, ZERO stop/up!
    assert append_log.read_text(encoding="utf-8") == ""  # ZERO failed ledger append!

    # Run Case B: pull prints "progress" WITHOUT trailing newline, then nonce sentinel, then up exits 1 ->
    #   marker written, ledger appends failed, rollback raises RuntimeError (failed/1/True)!
    ssh_log.write_text("", encoding="utf-8")
    append_log.write_text("", encoding="utf-8")
    ok_c_health = json.dumps({"status": "ok", "build_id": f"{SHA_C[:12]}-linux-x86_64"})

    def runner_real_deploy_case_b(cmd, **kwargs):
        if cmd[0] == "ssh" and cmd[-1].startswith("python3 - "):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    _preflight_payload(
                        rollback_mode="ledger_rollback_from_target",
                        effective_has_migration=False,
                        ledger_has_migration=False,
                    )
                ),
                stderr="",
            )
        if cmd[0].endswith("deploy-prod.sh"):
            env = {
                **kwargs["env"],
                "PATH": f"{fake_bin}:{os.environ['PATH']}",
                "FAKE_SCENARIO": "pull_no_newline_then_up_fail",
                "FAKE_SSH_LOG": str(ssh_log),
                "FAKE_LEDGER_APPEND_LOG": str(append_log),
                "FAKE_LEDGER": good_ledger,
                "FAKE_LAST_SHA": SHA_C[:12],
                "FAKE_HEALTH": ok_c_health,
            }
            return subprocess.run(cmd, capture_output=True, text=False, check=False, env=env)
        raise AssertionError(f"unexpected command: {cmd}")

    with pytest.raises(RuntimeError, match="deploy-prod.sh"):
        rollback.rollback_release(
            prev_short=SHA_B[:12],
            target_short=SHA_C[:12],
            has_migration=False,
            repo_root=sandbox_repo,
            runner=runner_real_deploy_case_b,
        )
    assert "ledger_appended" in append_log.read_text(encoding="utf-8")


def test_r8_item2_deploy_prod_sh_rejects_deleted_or_tampered_helper_pre_migration_backup(
    tmp_path: Path,
) -> None:
    # Both explicit and inferred migration paths: helper deletes pre_migration_backup or replaces it
    # with /not-the-verified-backup.db -> deploy-prod.sh MUST refuse BEFORE docker compose up (0 up calls,
    # no succeeded ledger append), and rollback.py Step 6 raises RuntimeError (failed/1/True)!
    sandbox_repo = tmp_path / "repo_r8_bk"
    (sandbox_repo / "scripts").mkdir(parents=True)
    (sandbox_repo / "crates" / "qsuite-worker-proto" / "src").mkdir(parents=True)
    (sandbox_repo / "crates" / "qsuite-worker-proto" / "src" / "lib.rs").write_text(
        "pub const PROTOCOL_VERSION: u32 = 25;\n", encoding="utf-8"
    )
    deploy_copy = sandbox_repo / "scripts" / "deploy-prod.sh"
    deploy_copy.write_text(
        (rollback.REPO_ROOT / "scripts" / "deploy-prod.sh").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    os.chmod(deploy_copy, 0o755)
    helper_copy = sandbox_repo / "scripts" / "deploy_prod_helper.py"
    helper_copy.write_text(
        """#!/usr/bin/env python3
import os, sys
if len(sys.argv) > 1 and sys.argv[1] == "select-rollback":
    print(os.environ["FAKE_HELPER_JSON"])
    sys.exit(0)
if len(sys.argv) > 1 and sys.argv[1] == "resolve-backup-keep":
    print("5")
    sys.exit(0)
if len(sys.argv) > 1 and sys.argv[1] == "extract-protocol-version":
    print("25")
    sys.exit(0)
sys.exit(0)
""",
        encoding="utf-8",
    )
    os.chmod(helper_copy, 0o755)

    fake_bin = tmp_path / "fakebin_r8_bk"
    fake_bin.mkdir()
    ssh_log = tmp_path / "ssh_r8_bk.log"
    fake_ssh = fake_bin / "ssh"
    fake_ssh.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
echo "$*" >> "$FAKE_SSH_LOG"
cat <<EOF
__LEDGER_START__
${FAKE_LEDGER}
__LEDGER_END__
__LAST_SHA_START__
${FAKE_LAST_SHA}
__LAST_SHA_END__
__HEALTH_START__
{}
__HEALTH_END__
__LEDGER_WRITABLE_START__
1
__LEDGER_WRITABLE_END__
EOF
""",
        encoding="utf-8",
    )
    os.chmod(fake_ssh, 0o755)

    verified_bk = f"/data/qsuite/backups/pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    mig_ledger = "\n".join(
        [
            json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
            json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=True, pre_migration_backup=verified_bk)),
        ]
    )
    base_helper = {
        "current_sha": SHA_C,
        "current_short": SHA_C[:12],
        "current_build_id": f"{SHA_C[:12]}-linux-x86_64",
        "prev_sha": SHA_B,
        "prev_short": SHA_B[:12],
        "prev_build_id": f"{SHA_B[:12]}-linux-x86_64",
        "has_migration": True,
        "pre_migration_backup": verified_bk,
    }
    tampered_helpers = [
        {k: v for k, v in base_helper.items() if k != "pre_migration_backup"},
        {**base_helper, "pre_migration_backup": None},
        {**base_helper, "pre_migration_backup": "/not-the-verified-backup.db"},
    ]
    sha = "a" * 64
    for explicit_flag in (True, False):
        for bad_h in tampered_helpers:
            ssh_log.write_text("", encoding="utf-8")

            def runner_mig_tamper(cmd, _bh=bad_h, **kwargs):
                if cmd[0].endswith("deploy-prod.sh"):
                    assert "--verified-backup" in cmd and verified_bk in cmd
                    env = {
                        **kwargs["env"],
                        "PATH": f"{fake_bin}:{os.environ['PATH']}",
                        "FAKE_SSH_LOG": str(ssh_log),
                        "FAKE_LEDGER": mig_ledger,
                        "FAKE_LAST_SHA": SHA_C[:12],
                        "FAKE_HELPER_JSON": json.dumps(_bh),
                    }
                    return subprocess.run(cmd, capture_output=True, text=False, check=False, env=env)
                remote = cmd[-1]
                if "--step3-disk-check" in remote:
                    return subprocess.CompletedProcess(
                        cmd, 0, stdout=_step3_ok_payload(release_id="r8bk", backup_sha256=sha), stderr=""
                    )
                if remote.startswith("python3 - "):
                    return subprocess.CompletedProcess(
                        cmd,
                        0,
                        stdout=json.dumps(
                            _preflight_payload(
                                release_id="r8bk",
                                ledger_has_migration=True,
                                effective_has_migration=True,
                                backup_sha256=sha,
                            )
                        ),
                        stderr="",
                    )
                if ":/backups:ro" in remote:
                    return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
                if "stop qsuited" in remote:
                    return _stop_receipt(cmd)
                if ":/data/qsuite" in remote and "docker run --rm" in remote:
                    return subprocess.CompletedProcess(
                        cmd,
                        0,
                        stdout=json.dumps(
                            {
                                "ok": True,
                                "db_path": "/data/qsuite/db/qsuite.db",
                                "restored_from": verified_bk,
                                "stopped_files": STOPPED_FILES,
                                "moved_files": ["qsuite.db"],
                                "restored_sha256": sha,
                                "evidence_dir": "/data/qsuite/backups/rolled-back-r8bk",
                                "evidence_path": "/data/qsuite/backups/rolled-back-r8bk/qsuite.db",
                                "quick_check": "ok",
                            }
                        ),
                        stderr="",
                    )
                raise AssertionError(f"unexpected command: {cmd}")

            with pytest.raises(RuntimeError, match="deploy-prod.sh"):
                rollback.rollback_release(
                    prev_short=SHA_B[:12],
                    target_short=SHA_C[:12],
                    has_migration=explicit_flag,
                    release_id="r8bk",
                    repo_root=sandbox_repo,
                    runner=runner_mig_tamper,
                )
            # deploy-prod.sh only performed baseline read (1 SSH call), ZERO docker compose up / ledger append!
            assert len(ssh_log.read_text(encoding="utf-8").splitlines()) == 1


def test_step1_preflight_allows_same_sha_force_redeploy_rollback(tmp_path: Path) -> None:
    compose = tmp_path / "qsuite"
    (compose / "backups").mkdir(parents=True)
    bk_bc = compose / "backups" / f"pre-release-{SHA_B[:12]}-to-{SHA_C[:12]}.db"
    bk_bc.write_bytes(b"backup")
    # Two consecutive same-SHA deploys of C after B (from --force-redeploy) -> valid rollback to B!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False)),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre = _run_local_step1(
        compose,
        prev_short=SHA_B[:12],
        prev_sha=SHA_B,
        target_short=SHA_C[:12],
        target_sha=SHA_C,
    )
    assert not pre["sha_conflict_error"]
    assert pre["rollback_mode"] == "ledger_rollback_from_target"
    assert pre["restore_sha"] == SHA_B

    # Tampered intermediate same-SHA deploy with mismatched prev_sha MUST still fail closed!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_A, has_migration=False)),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False)),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_bad = _run_local_step1(
        compose,
        prev_short=SHA_B[:12],
        prev_sha=SHA_B,
        target_short=SHA_C[:12],
        target_sha=SHA_C,
    )
    assert pre_bad["sha_conflict_error"] is not None
    assert "does not match C prev_sha" in pre_bad["sha_conflict_error"]

    # Unrecognized action ("deploz") on succeeded intermediate entry MUST fail closed (never skipped)!
    (compose / "release-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(_ledger_entry(target_sha=SHA_B, prev_sha=SHA_A, has_migration=False)),
                json.dumps(
                    _ledger_entry(
                        action="deploz",
                        target_sha=SHA_C,
                        prev_sha=SHA_B,
                        has_migration=True,
                        pre_migration_backup=str(bk_bc),
                    )
                ),
                json.dumps(_ledger_entry(target_sha=SHA_C, prev_sha=SHA_B, has_migration=False)),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_deploz = _run_local_step1(
        compose,
        prev_short=SHA_B[:12],
        prev_sha=SHA_B,
        target_short=SHA_C[:12],
        target_sha=SHA_C,
    )
    assert pre_deploz["sha_conflict_error"]
    assert "unrecognized action" in pre_deploz["sha_conflict_error"]
