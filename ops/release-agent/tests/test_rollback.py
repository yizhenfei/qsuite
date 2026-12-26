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

SHA_A = "aaaaaaaaaaaa" + "0" * 52
SHA_B = "111111111111" + "0" * 52
SHA_B_COLLIDE = "111111111111" + "f" * 52  # Same 12-char prefix as B, different full SHA!
SHA_C = "222222222222" + "0" * 52
SHA_D = "333333333333" + "0" * 52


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
    prev_sha: str = SHA_B,
    target_sha: str = SHA_C,
    ledger_sha256: str = "1" * 64,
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
    bk_name = f"pre-release-{prev_short}-to-{target_short}.db"
    bk_path = f"/data/qsuite/backups/{bk_name}"
    return {
        "ledger_sha256": ledger_sha256,
        "ledger_entry_count": 2,
        "rollback_mode": rollback_mode,
        "restore_sha": prev_sha,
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
        "backup_sha256": backup_sha256,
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


def _step3_ok_payload(
    *,
    ledger_sha256: str = "1" * 64,
    evidence_lexists: bool = False,
    docker_images_ok: bool = True,
    db_is_regular: bool = True,
    size: int = 4096,
    dev: int = 100,
    ino: int = 98765,
    nlink: int = 1,
    live: int = 4096,
    free: int = 50_000,
) -> str:
    return json.dumps(
        {
            "ledger_sha256": ledger_sha256,
            "evidence_lexists": evidence_lexists,
            "backup_size_bytes": size,
            "backup_dev": dev,
            "backup_ino": ino,
            "backup_nlink": nlink,
            "backup_is_symlink": False,
            "db_is_regular": db_is_regular,
            "docker_images_ok": docker_images_ok,
            "docker_image_errors": [] if docker_images_ok else ["missing worker:B"],
            "live_db_size_bytes": live,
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
        prev_short=prev_short,
        target_short=target_short,
        prev_sha=prev_sha,
        target_sha=target_sha,
        release_id=release_id,
        has_migration=has_migration,
        explicit_backup=explicit_backup,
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
                return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(), stderr="")
            if remote.startswith("python3 - "):
                events.append("step1")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps(_preflight_payload(backup_sha256=sha)), stderr=""
                )
            if ":/backups:ro" in remote:
                assert sha in remote  # Step 1 sha256 passed into Step 2!
                events.append("step2")
                return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
            if "docker compose -f docker-compose.yml stop qsuited" in remote:
                events.append("step4")
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            if ":/data/qsuite" in remote and "docker run --rm" in remote:
                events.append("step5")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps({"ok": True, "evidence_dir": "/data/qsuite/backups/rolled-back-r1"}), stderr=""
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
                json.dumps({"action": "deploy", "target_sha": SHA_B, "short_sha": SHA_B[:12], "prev_sha": SHA_A, "has_migration": False, "result": "succeeded"}),
                json.dumps({"action": "deploy", "target_sha": SHA_C, "short_sha": SHA_C[:12], "prev_sha": SHA_B, "has_migration": True, "pre_migration_backup": str(bk_bc), "result": "failed"}),
                json.dumps({"action": "rollback", "target_sha": SHA_B, "short_sha": SHA_B[:12], "prev_sha": SHA_C, "has_migration": True, "result": "succeeded"}),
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
                json.dumps({"action": "deploy", "target_sha": SHA_B, "short_sha": SHA_B[:12], "prev_sha": SHA_A, "has_migration": False, "result": "succeeded"}),
                json.dumps({"action": "deploy", "target_sha": SHA_C, "short_sha": SHA_C[:12], "prev_sha": SHA_B, "has_migration": True, "pre_migration_backup": str(bk_bc), "result": "failed"}),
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
                json.dumps({"action": "deploy", "target_sha": SHA_B, "short_sha": SHA_B[:12], "prev_sha": SHA_A, "has_migration": False, "result": "succeeded"}),
                json.dumps({"action": "deploy", "target_sha": SHA_C, "short_sha": SHA_C[:12], "prev_sha": SHA_B_COLLIDE, "has_migration": True, "pre_migration_backup": str(bk_bc), "result": "failed"}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    pre_collide = _run_local_step1(compose, prev_sha=SHA_B, target_sha=SHA_C)
    assert "does not match full baseline B" in pre_collide["sha_conflict_error"]

    # 4. Ledger entry with mismatched short_sha vs target_sha prefix -> sha_conflict_error!
    (compose / "release-history.jsonl").write_text(
        json.dumps({"action": "deploy", "target_sha": SHA_B, "short_sha": "ffffffffffff", "prev_sha": SHA_A, "result": "succeeded"}) + "\n",
        encoding="utf-8",
    )
    pre_bad_short = _run_local_step1(compose)
    assert "does not match target_sha prefix" in pre_bad_short["sha_conflict_error"]

    # 5. C unrecorded in ledger, caller passes explicit --backup-path WITHOUT --has-migration ->
    #    MUST NOT ignore backup (effective_has_migration=True) and must bind backup!
    (compose / "release-history.jsonl").write_text(
        json.dumps({"action": "deploy", "target_sha": SHA_B, "short_sha": SHA_B[:12], "prev_sha": SHA_A, "has_migration": False, "result": "succeeded"}) + "\n",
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
                json.dumps({"action": "deploy", "target_sha": SHA_B, "short_sha": SHA_B[:12], "prev_sha": SHA_A, "has_migration": True, "pre_migration_backup": str(bk_ab), "result": "succeeded"}),
                json.dumps({"action": "deploy", "target_sha": SHA_C, "short_sha": SHA_C[:12], "prev_sha": SHA_B, "has_migration": True, "pre_migration_backup": str(bk_bc), "result": "failed"}),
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
            return subprocess.CompletedProcess(cmd, 0, stdout=_step3_ok_payload(), stderr="")
        if remote.startswith("python3 - "):
            events.append("step1")
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(_preflight_payload(rollback_mode="direct_restore_to_baseline", backup_sha256=sha)),
                stderr="",
            )
        if ":/backups:ro" in remote:
            events.append("step2")
            return subprocess.CompletedProcess(cmd, 0, stdout=_step2_ok_payload(sha256=sha), stderr="")
        if "stop qsuited" in remote:
            events.append("step4")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if ":/data/qsuite" in remote and "docker run --rm" in remote:
            events.append("step5")
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps({"ok": True, "evidence_dir": "/data/qsuite/backups/rolled-back-r-dir"}), stderr=""
            )
        if remote.startswith("bash -s -- "):
            assert "release-history.jsonl" in (kwargs.get("input") or "")
            events.append("step6_direct_restore")
            return subprocess.CompletedProcess(cmd, 0, stdout=f"direct_restore_ok:{SHA_B[:12]}-linux-x86_64\n", stderr="")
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
    assert events == ["step1", "step2", "step3", "step4", "step5", "step6_direct_restore", "step7"]
