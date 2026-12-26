#!/usr/bin/env python3
"""Deterministic production rollback runner (fast image path & 7-step migration recovery).

Path A (``has_migration == False``):
  1. Run ``scripts/deploy-prod.sh --host <host> --rollback --health-timeout 180``.
  2. Independently verify ``/api/health`` reports ``prev_build_id``.

Path B (``has_migration == True``, strict 7-step atomic container procedure):
  1. Locate ``/data/qsuite/backups/pre-release-<prev_short>-to-<target_short>.db``
     (or read ``pre_migration_backup`` from remote ``release-history.jsonl``).
  2. Before stopping ``qsuited``, run an ephemeral read-only container using
     ``127.0.0.1:5000/qsuite:<prev_short>`` to verify ``PRAGMA quick_check == ok``
     (on failure, halt immediately without stopping ``qsuited``).
  3. Pre-check ``/data`` free space ``>= 1.5 * db_size``
     (on insufficient space, halt immediately without stopping ``qsuited``).
  4. ``docker compose stop qsuited`` to halt writes.
  5. One-shot container mounting ``/data/qsuite``:
     - Rename (never ``rm``) original ``qsuite.db{,-wal,-shm}`` into
       ``/data/qsuite/backups/rolled-back-<release_id>/``;
     - Auto-GC ``rolled-back-*`` directories to retain at most the 2 newest;
     - Atomic copy restore of backup -> ``chmod 0600`` + ``chown`` matching original
       ``qsuite.db`` owner read from ``stat`` (never hardcoded UID) -> re-verify
       ``PRAGMA quick_check == ok``.
  6. Run ``scripts/deploy-prod.sh --host <host> --rollback --after-db-restore --health-timeout 180``.
  7. Secondary live verification of ``/api/health`` asserting ``prev_build_id``.
"""

from __future__ import annotations

import argparse
import base64
import json
import math
import os
import shlex
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from state import KEEP_ROLLED_BACK_DIRS, gc_rolled_back_dirs  # noqa: E402

DEFAULT_SSH_HOST = "qsuite-prod"
DEFAULT_COMPOSE_DIR = "/data/qsuite"
DEFAULT_HEALTH_TIMEOUT = 180
DISK_SAFETY_MULTIPLIER = 1.5

SSH_BASE_OPTS: tuple[str, ...] = (
    "-T",
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=15",
    "-o",
    "ServerAliveInterval=15",
    "-o",
    "ServerAliveCountMax=3",
)

# Executed inside Step 2 read-only container (`127.0.0.1:5000/qsuite:<prev_short>`).
CONTAINER_QUICK_CHECK_PY = r"""
import json, sqlite3, sys
db = sys.argv[1]
conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
try:
    conn.execute("PRAGMA query_only = ON;")
    rows = [str(r[0]) for r in conn.execute("PRAGMA quick_check;").fetchall()]
    ok = rows == ["ok"]
    print(json.dumps({"ok": ok, "rows": rows}))
    sys.exit(0 if ok else 2)
finally:
    conn.close()
"""

# Executed inside Step 5 one-shot container mounting `/data/qsuite`.
CONTAINER_RESTORE_PY = r"""
import json, os, shutil, sqlite3, sys
from pathlib import Path

data_dir = Path(sys.argv[1])
backup_path = Path(sys.argv[2])
release_id = sys.argv[3]
keep_rolled_back = int(sys.argv[4])

db_path = data_dir / "qsuite.db"
backups_dir = data_dir / "backups"
evidence_dir = backups_dir / f"rolled-back-{release_id}"

if not backup_path.is_file():
    raise SystemExit(f"backup file not found inside container: {backup_path}")

orig_uid = None
orig_gid = None
if db_path.exists():
    st = os.stat(db_path)
    orig_uid, orig_gid = st.st_uid, st.st_gid

evidence_dir.mkdir(parents=True, exist_ok=True)
moved_files = []
for name in ("qsuite.db", "qsuite.db-wal", "qsuite.db-shm"):
    src = data_dir / name
    if src.exists():
        dst = evidence_dir / name
        os.replace(src, dst)
        moved_files.append(name)

# Auto-GC rolled-back-* directories keeping at most `keep_rolled_back` newest.
candidates = []
for entry in backups_dir.iterdir():
    if entry.is_symlink() or not entry.is_dir():
        continue
    if not entry.name.startswith("rolled-back-"):
        continue
    candidates.append((entry.stat().st_mtime_ns, entry.name, entry))
candidates.sort(key=lambda x: (x[0], x[1]), reverse=True)
kept_set = {evidence_dir.name}
for _, name, _ in candidates:
    if len(kept_set) >= keep_rolled_back:
        break
    kept_set.add(name)
gc_deleted = []
for _, name, path in candidates:
    if name not in kept_set:
        shutil.rmtree(path)
        gc_deleted.append(name)

tmp_db = data_dir / f".qsuite.db.restore.{os.getpid()}"
try:
    shutil.copy2(backup_path, tmp_db)
    os.chmod(tmp_db, 0o600)
    if orig_uid is not None and orig_gid is not None:
        os.chown(tmp_db, orig_uid, orig_gid)
    with open(tmp_db, "rb") as fh:
        os.fsync(fh.fileno())
    os.replace(tmp_db, db_path)
except Exception:
    tmp_db.unlink(missing_ok=True)
    raise

conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
try:
    conn.execute("PRAGMA query_only = ON;")
    rows = [str(r[0]) for r in conn.execute("PRAGMA quick_check;").fetchall()]
finally:
    conn.close()
if rows != ["ok"]:
    raise SystemExit(f"post-restore PRAGMA quick_check failed: {rows!r}")

print(json.dumps({
    "ok": True,
    "evidence_dir": str(evidence_dir),
    "moved_files": moved_files,
    "orig_uid": orig_uid,
    "orig_gid": orig_gid,
    "mode_octal": oct(os.stat(db_path).st_mode & 0o777),
    "gc_kept": [name for _, name, _ in candidates if name in kept_set],
    "gc_deleted": gc_deleted,
    "quick_check": "ok",
}))
"""


def restore_db_in_dir(
    data_dir: Path,
    backup_path: Path,
    release_id: str,
    *,
    keep_rolled_back: int = KEEP_ROLLED_BACK_DIRS,
    chown_fn: Callable[[Path, int, int], None] = os.chown,
) -> dict[str, Any]:
    """Pure-Python equivalent of Step 5 atomic DB restore (directly testable locally)."""
    if not backup_path.is_file():
        raise FileNotFoundError(f"backup file not found: {backup_path}")
    db_path = data_dir / "qsuite.db"
    backups_dir = data_dir / "backups"
    evidence_dir = backups_dir / f"rolled-back-{release_id}"

    orig_uid: int | None = None
    orig_gid: int | None = None
    if db_path.exists():
        st = os.stat(db_path)
        orig_uid, orig_gid = st.st_uid, st.st_gid

    evidence_dir.mkdir(parents=True, exist_ok=True)
    moved_files: list[str] = []
    for name in ("qsuite.db", "qsuite.db-wal", "qsuite.db-shm"):
        src = data_dir / name
        if src.exists():
            os.replace(src, evidence_dir / name)
            moved_files.append(name)

    gc_result = gc_rolled_back_dirs(
        backups_dir, keep=keep_rolled_back, protect={evidence_dir.name}
    )

    tmp_db = data_dir / f".qsuite.db.restore.{os.getpid()}"
    try:
        shutil.copy2(backup_path, tmp_db)
        os.chmod(tmp_db, 0o600)
        if orig_uid is not None and orig_gid is not None:
            chown_fn(tmp_db, orig_uid, orig_gid)
        with open(tmp_db, "rb") as fh:
            os.fsync(fh.fileno())
        os.replace(tmp_db, db_path)
    except Exception:
        tmp_db.unlink(missing_ok=True)
        raise

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
    try:
        conn.execute("PRAGMA query_only = ON;")
        rows = [str(r[0]) for r in conn.execute("PRAGMA quick_check;").fetchall()]
    finally:
        conn.close()
    if rows != ["ok"]:
        raise RuntimeError(f"post-restore PRAGMA quick_check failed: {rows!r}")

    return {
        "ok": True,
        "evidence_dir": str(evidence_dir),
        "moved_files": moved_files,
        "orig_uid": orig_uid,
        "orig_gid": orig_gid,
        "mode_octal": oct(os.stat(db_path).st_mode & 0o777),
        "gc_kept": gc_result["kept"],
        "gc_deleted": gc_result["deleted"],
        "quick_check": "ok",
    }


def _ssh_exec(
    host: str,
    remote_cmd: str,
    *,
    input_text: str | None = None,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> subprocess.CompletedProcess[str]:
    cmd = ["ssh", *SSH_BASE_OPTS, host, remote_cmd]
    return runner(
        cmd,
        input=input_text,
        capture_output=True,
        text=True,
        check=False,
    )


def _verify_live_build_id(
    host: str,
    expected_build_id: str,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    proc = _ssh_exec(
        host,
        "curl --noproxy '*' -fsS --max-time 5 http://127.0.0.1:7878/api/health",
        runner=runner,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise RuntimeError(f"live /api/health probe failed: {detail}")
    doc = json.loads(proc.stdout)
    if not isinstance(doc, dict) or doc.get("status") != "ok":
        raise RuntimeError(f"/api/health status is not ok: {doc!r}")
    actual = doc.get("build_id")
    if actual != expected_build_id:
        raise RuntimeError(
            f"/api/health build_id mismatch after rollback: expected={expected_build_id!r}, actual={actual!r}"
        )
    return doc


def _run_deploy_rollback(
    *,
    repo_root: Path,
    host: str,
    compose_dir: str,
    after_db_restore: bool,
    health_timeout: int,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    script = repo_root / "scripts" / "deploy-prod.sh"
    cmd = [
        str(script),
        "--host",
        host,
        "--compose-dir",
        compose_dir,
        "--rollback",
        "--health-timeout",
        str(health_timeout),
    ]
    if after_db_restore:
        cmd.append("--after-db-restore")
    proc = runner(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise RuntimeError(f"deploy-prod.sh --rollback failed: {detail}")
    return {"cmd": cmd, "stdout_tail": (proc.stdout or "").strip()[-400:]}


def _step1_locate_backup_and_sizes(
    *,
    host: str,
    compose_dir: str,
    prev_short: str,
    target_short: str,
    explicit_backup: str | None,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    cfg = {
        "compose_dir": compose_dir,
        "prev_short": prev_short,
        "target_short": target_short,
        "explicit_backup": explicit_backup or "",
    }
    cfg_b64 = base64.b64encode(json.dumps(cfg).encode("utf-8")).decode("ascii")
    remote_py = r"""
import base64, json, os, shutil, sys
from pathlib import Path

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(cfg["compose_dir"])
backup_path = cfg["explicit_backup"].strip()

if not backup_path:
    ledger = compose_dir / "release-history.jsonl"
    if ledger.is_file():
        for line in reversed(ledger.read_text(encoding="utf-8").splitlines()):
            line = line.strip()
            if not line:
                continue
            try:
                doc = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(doc, dict) and doc.get("result") == "succeeded" and doc.get("pre_migration_backup"):
                backup_path = str(doc["pre_migration_backup"]).strip()
                break

if not backup_path:
    backup_path = str(compose_dir / "backups" / f"pre-release-{cfg['prev_short']}-to-{cfg['target_short']}.db")

bp = Path(backup_path)
exists = bp.is_file()
backup_size = bp.stat().st_size if exists else 0

live_db_size = 0
for name in ("qsuite.db", "qsuite.db-wal", "qsuite.db-shm"):
    p = compose_dir / name
    if p.is_file():
        live_db_size += p.stat().st_size

disk_root = "/data" if os.path.exists("/data") else str(compose_dir)
free_bytes = shutil.disk_usage(disk_root).free

print(json.dumps({
    "backup_path": str(bp),
    "exists": exists,
    "backup_size_bytes": backup_size,
    "live_db_size_bytes": live_db_size,
    "disk_root": disk_root,
    "free_bytes": free_bytes,
}))
"""
    proc = _ssh_exec(
        host,
        f"python3 - {shlex.quote(cfg_b64)}",
        input_text=remote_py,
        runner=runner,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise RuntimeError(f"step 1 locate backup failed: {detail}")
    return json.loads(proc.stdout)


def rollback_release(
    *,
    host: str = DEFAULT_SSH_HOST,
    compose_dir: str = DEFAULT_COMPOSE_DIR,
    prev_short: str,
    target_short: str = "",
    prev_build_id: str | None = None,
    has_migration: bool = False,
    release_id: str | None = None,
    backup_path: str | None = None,
    health_timeout: int = DEFAULT_HEALTH_TIMEOUT,
    keep_rolled_back: int = KEEP_ROLLED_BACK_DIRS,
    repo_root: Path = REPO_ROOT,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Execute deterministic Path A (no migration) or Path B (7-step migration) rollback."""
    prev_short = prev_short.strip()[:12]
    if not prev_short:
        raise ValueError("prev_short must not be empty")
    expected_build_id = prev_build_id or f"{prev_short}-linux-x86_64"
    steps: list[dict[str, Any]] = []

    # -------------------------------------------------------------------------
    # Path A: No migration -> fast image rollback via deploy-prod.sh
    # -------------------------------------------------------------------------
    if not has_migration:
        deploy_out = _run_deploy_rollback(
            repo_root=repo_root,
            host=host,
            compose_dir=compose_dir,
            after_db_restore=False,
            health_timeout=health_timeout,
            runner=runner,
        )
        steps.append({"step": 1, "name": "deploy_rollback", "ok": True, "detail": deploy_out})

        health_doc = _verify_live_build_id(host, expected_build_id, runner=runner)
        steps.append({"step": 2, "name": "verify_prev_build_id", "ok": True, "health": health_doc})
        return {
            "status": "rolled_back",
            "path": "no_migration_fast_rollback",
            "prev_short": prev_short,
            "prev_build_id": expected_build_id,
            "verified_build_id": health_doc.get("build_id"),
            "steps": steps,
        }

    # -------------------------------------------------------------------------
    # Path B: With migration -> STRICT 7-step container atomic recovery
    # -------------------------------------------------------------------------
    rid = release_id or f"{target_short or 'unknown'}-to-{prev_short}"
    prev_image = f"127.0.0.1:5000/qsuite:{prev_short}"

    # Step 1: Locate backup and collect DB + disk sizes (pre-stop)
    loc = _step1_locate_backup_and_sizes(
        host=host,
        compose_dir=compose_dir,
        prev_short=prev_short,
        target_short=target_short or "unknown",
        explicit_backup=backup_path,
        runner=runner,
    )
    if not loc.get("exists"):
        steps.append({"step": 1, "name": "locate_backup", "ok": False, "detail": loc})
        return {
            "status": "halted",
            "path": "migration_7step_restore",
            "halted_at_step": 1,
            "reason": f"pre-migration backup not found: {loc.get('backup_path')}",
            "qsuited_stopped": False,
            "steps": steps,
        }
    resolved_backup = str(loc["backup_path"])
    steps.append({"step": 1, "name": "locate_backup", "ok": True, "backup_path": resolved_backup})

    # Step 2: Pre-stop read-only container PRAGMA quick_check on backup
    backup_parent = str(Path(resolved_backup).parent)
    backup_name = Path(resolved_backup).name
    qc_b64 = base64.b64encode(CONTAINER_QUICK_CHECK_PY.encode("utf-8")).decode("ascii")
    step2_cmd = (
        f"docker run --rm -v {shlex.quote(backup_parent)}:/backups:ro "
        f"--entrypoint python3 {shlex.quote(prev_image)} "
        f"-c \"import base64; exec(base64.b64decode('{qc_b64}').decode())\" "
        f"{shlex.quote(f'/backups/{backup_name}')}"
    )
    qc_proc = _ssh_exec(host, step2_cmd, runner=runner)
    qc_ok = False
    qc_detail: Any = (qc_proc.stderr or qc_proc.stdout).strip()
    if qc_proc.returncode == 0:
        try:
            qc_doc = json.loads(qc_proc.stdout)
            qc_ok = bool(qc_doc.get("ok"))
            qc_detail = qc_doc
        except json.JSONDecodeError:
            qc_ok = False
    if not qc_ok:
        steps.append(
            {
                "step": 2,
                "name": "verify_backup_pre_stop",
                "ok": False,
                "image": prev_image,
                "detail": qc_detail,
            }
        )
        return {
            "status": "halted",
            "path": "migration_7step_restore",
            "halted_at_step": 2,
            "reason": f"pre-stop backup PRAGMA quick_check failed (qsuited left running): {qc_detail}",
            "qsuited_stopped": False,
            "steps": steps,
        }
    steps.append(
        {
            "step": 2,
            "name": "verify_backup_pre_stop",
            "ok": True,
            "image": prev_image,
            "detail": qc_detail,
        }
    )

    # Step 3: Pre-stop /data disk space check (>= 1.5 * db_size)
    backup_size = int(loc.get("backup_size_bytes") or 0)
    live_db_size = int(loc.get("live_db_size_bytes") or 0)
    db_size = max(backup_size, live_db_size)
    required_bytes = math.ceil(db_size * DISK_SAFETY_MULTIPLIER)
    free_bytes = int(loc.get("free_bytes") or 0)
    if free_bytes < required_bytes:
        detail = {
            "free_bytes": free_bytes,
            "db_size_bytes": db_size,
            "required_bytes": required_bytes,
            "multiplier": DISK_SAFETY_MULTIPLIER,
        }
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": detail})
        return {
            "status": "halted",
            "path": "migration_7step_restore",
            "halted_at_step": 3,
            "reason": (
                f"insufficient /data free space (free={free_bytes} < required={required_bytes} "
                f"= 1.5 * {db_size}); qsuited left running"
            ),
            "qsuited_stopped": False,
            "steps": steps,
        }
    steps.append(
        {
            "step": 3,
            "name": "check_disk_space",
            "ok": True,
            "free_bytes": free_bytes,
            "required_bytes": required_bytes,
        }
    )

    # Step 4: Stop qsuited to halt database writes
    stop_cmd = (
        f"cd {shlex.quote(compose_dir)} && "
        "docker compose -f docker-compose.yml stop qsuited"
    )
    stop_proc = _ssh_exec(host, stop_cmd, runner=runner)
    if stop_proc.returncode != 0:
        detail = (stop_proc.stderr or stop_proc.stdout).strip()
        steps.append({"step": 4, "name": "stop_qsuited", "ok": False, "detail": detail})
        raise RuntimeError(f"step 4 docker compose stop qsuited failed: {detail}")
    steps.append({"step": 4, "name": "stop_qsuited", "ok": True})

    # Step 5: One-shot container atomic restore + evidence rename + rolled-back-* GC
    rel_backup = (
        resolved_backup[len(compose_dir) :].lstrip("/")
        if resolved_backup.startswith(compose_dir.rstrip("/") + "/")
        else f"backups/{backup_name}"
    )
    container_backup = f"/data/qsuite/{rel_backup}"
    restore_b64 = base64.b64encode(CONTAINER_RESTORE_PY.encode("utf-8")).decode("ascii")
    step5_cmd = (
        f"docker run --rm -v {shlex.quote(compose_dir)}:/data/qsuite "
        f"--entrypoint python3 {shlex.quote(prev_image)} "
        f"-c \"import base64; exec(base64.b64decode('{restore_b64}').decode())\" "
        f"/data/qsuite {shlex.quote(container_backup)} {shlex.quote(rid)} {keep_rolled_back}"
    )
    restore_proc = _ssh_exec(host, step5_cmd, runner=runner)
    if restore_proc.returncode != 0:
        detail = (restore_proc.stderr or restore_proc.stdout).strip()
        steps.append({"step": 5, "name": "container_restore_db", "ok": False, "detail": detail})
        raise RuntimeError(f"step 5 container DB restore failed: {detail}")
    restore_doc = json.loads(restore_proc.stdout)
    steps.append({"step": 5, "name": "container_restore_db", "ok": True, "detail": restore_doc})

    # Step 6: deploy-prod.sh --rollback --after-db-restore --health-timeout 180
    deploy_out = _run_deploy_rollback(
        repo_root=repo_root,
        host=host,
        compose_dir=compose_dir,
        after_db_restore=True,
        health_timeout=health_timeout,
        runner=runner,
    )
    steps.append(
        {
            "step": 6,
            "name": "deploy_rollback_after_db_restore",
            "ok": True,
            "detail": deploy_out,
        }
    )

    # Step 7: Secondary independent live verification of prev_build_id
    health_doc = _verify_live_build_id(host, expected_build_id, runner=runner)
    steps.append(
        {"step": 7, "name": "verify_prev_build_id", "ok": True, "health": health_doc}
    )

    return {
        "status": "rolled_back",
        "path": "migration_7step_restore",
        "prev_short": prev_short,
        "prev_build_id": expected_build_id,
        "verified_build_id": health_doc.get("build_id"),
        "evidence_dir": restore_doc.get("evidence_dir"),
        "steps": steps,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=DEFAULT_SSH_HOST, help="SSH host alias")
    parser.add_argument(
        "--compose-dir", default=DEFAULT_COMPOSE_DIR, help="Remote compose/data dir"
    )
    parser.add_argument("--prev-short", required=True, help="Previous 12-char short SHA")
    parser.add_argument("--target-short", default="", help="Failed target 12-char short SHA")
    parser.add_argument(
        "--prev-build-id",
        default=None,
        help="Expected previous build_id (default: <prev-short>-linux-x86_64)",
    )
    parser.add_argument(
        "--has-migration",
        action="store_true",
        help="Execute strict 7-step atomic DB restore rollback procedure",
    )
    parser.add_argument(
        "--release-id",
        default=None,
        help="Release ID for evidence directory rolled-back-<release_id>",
    )
    parser.add_argument(
        "--backup-path",
        default=None,
        help="Optional explicit remote pre-migration backup path",
    )
    parser.add_argument(
        "--health-timeout",
        type=int,
        default=DEFAULT_HEALTH_TIMEOUT,
        help="Health check timeout passed to deploy-prod.sh (default: 180)",
    )
    parser.add_argument(
        "--keep-rolled-back",
        type=int,
        default=KEEP_ROLLED_BACK_DIRS,
        help="Number of rolled-back-* evidence dirs to retain (default: 2)",
    )
    parser.add_argument("--json", action="store_true", help="Emit compact JSON output")
    args = parser.parse_args(argv)

    try:
        result = rollback_release(
            host=args.host,
            compose_dir=args.compose_dir,
            prev_short=args.prev_short,
            target_short=args.target_short,
            prev_build_id=args.prev_build_id,
            has_migration=args.has_migration,
            release_id=args.release_id,
            backup_path=args.backup_path,
            health_timeout=args.health_timeout,
            keep_rolled_back=args.keep_rolled_back,
        )
    except Exception as exc:
        err = {"status": "failed", "error": str(exc)}
        if args.json:
            print(json.dumps(err, ensure_ascii=False, separators=(",", ":")))
        else:
            print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    else:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("status") == "rolled_back" else 2


if __name__ == "__main__":
    raise SystemExit(main())
