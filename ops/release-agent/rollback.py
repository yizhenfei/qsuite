#!/usr/bin/env python3
"""Deterministic production rollback runner (fast image path & 7-step migration recovery).

Key safety invariants:
- Default production SQLite path is ``<compose_dir>/db/qsuite.db`` (matching
  ``crates/qsuite-storage/src/layout.rs``), overridable via ``--db-path``.
- All argument validation (``--health-timeout > 0``, strict ``release_id`` whitelist,
  hex SHA checks) and triple pre-flight checks (expected restore target ``B``,
  backup identity/containment/non-empty schema check, private registry integrity for
  ``{qsuite,qsuite-worker}:<B_short>``, non-clobbering evidence dir, and fresh
  ``>= 1.5 * max(db_size, backup_size)`` disk space) run BEFORE stopping ``qsuited``.
- Correctly distinguishes:
  1. ``ledger_rollback_from_target`` (``C`` already recorded as latest ``succeeded``
     with ``prev_sha == B``) -> invokes ``scripts/deploy-prod.sh --rollback``.
  2. ``direct_restore_to_baseline`` (``B->C`` failed before ``C`` was written as
     ``succeeded``, so latest ``succeeded`` is still ``B``) -> restores directly to
     explicit target ``B`` without calling ``--rollback`` (which would jump to ``A``).
  3. Mismatched ledger or missing registry tags -> halts immediately without stopping.
"""

from __future__ import annotations

import argparse
import base64
import json
import math
import os
import re
import shlex
import shutil
import sqlite3
import stat
import subprocess
import sys
import urllib.parse
from pathlib import Path
from typing import Any, Callable

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from state import KEEP_ROLLED_BACK_DIRS, gc_rolled_back_dirs  # noqa: E402

DEFAULT_SSH_HOST = "qsuite-prod"
DEFAULT_COMPOSE_DIR = "/data/qsuite"
DEFAULT_DB_RELPATH = "db/qsuite.db"
DEFAULT_HEALTH_TIMEOUT = 180
DISK_SAFETY_MULTIPLIER = 1.5
REQUIRED_CORE_TABLES: tuple[str, ...] = ("schema_migrations", "factors")

HEX_SHA_RE = re.compile(r"^[0-9a-fA-F]{12,64}$")
SAFE_RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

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


def sqlite_ro_uri(path: str | Path, *, immutable: bool = False) -> str:
    """Percent-encode path for SQLite URI to prevent ``#``/``?`` truncation."""
    quoted = urllib.parse.quote(str(path), safe="/")
    params = "mode=ro&immutable=1" if immutable else "mode=ro"
    return f"file:{quoted}?{params}"


def validate_rollback_args(
    *,
    prev_short: str,
    target_short: str,
    health_timeout: int,
    keep_rolled_back: int,
    release_id: str | None,
    compose_dir: str,
    db_path: str | None,
) -> tuple[str, str, str, str]:
    """Validate all rollback parameters strictly before touching remote state."""
    p_raw = (prev_short or "").strip()
    if not HEX_SHA_RE.fullmatch(p_raw):
        raise ValueError(
            f"prev_short must be 12..64 hex characters, got: {prev_short!r}"
        )
    norm_prev = p_raw[:12].lower()

    t_raw = (target_short or "").strip()
    norm_target = ""
    if t_raw:
        if not HEX_SHA_RE.fullmatch(t_raw):
            raise ValueError(
                f"target_short must be 12..64 hex characters, got: {target_short!r}"
            )
        norm_target = t_raw[:12].lower()
        if norm_target == norm_prev:
            raise ValueError(
                f"target_short ({norm_target}) must differ from prev_short ({norm_prev})"
            )

    if isinstance(health_timeout, bool) or not isinstance(health_timeout, int) or health_timeout <= 0:
        raise ValueError(
            f"health_timeout must be a positive integer, got: {health_timeout!r}"
        )
    if isinstance(keep_rolled_back, bool) or not isinstance(keep_rolled_back, int) or keep_rolled_back < 1:
        raise ValueError(
            f"keep_rolled_back must be an integer >= 1, got: {keep_rolled_back!r}"
        )

    rid = (
        release_id.strip()
        if release_id is not None and release_id.strip()
        else f"{norm_target or 'unknown'}-to-{norm_prev}"
    )
    if (
        not SAFE_RELEASE_ID_RE.fullmatch(rid)
        or ".." in rid
        or "/" in rid
        or "\\" in rid
    ):
        raise ValueError(
            f"invalid release_id (must match {SAFE_RELEASE_ID_RE.pattern} without '..'): {rid!r}"
        )

    comp = compose_dir.rstrip("/") or "/data/qsuite"
    if db_path:
        norm_db = os.path.normpath(db_path)
        comp_prefix = comp + "/"
        if not norm_db.startswith(comp_prefix):
            raise ValueError(
                f"db_path ({db_path!r}) must reside inside compose_dir ({compose_dir!r})"
            )
        db_rel = norm_db[len(comp_prefix) :]
        if not db_rel or ".." in Path(db_rel).parts:
            raise ValueError(f"invalid db_path relative location: {db_path!r}")
    else:
        db_rel = DEFAULT_DB_RELPATH

    return norm_prev, norm_target, rid, db_rel


# Executed inside Step 2 read-only container (`127.0.0.1:5000/qsuite:<prev_short>`).
# Verifies containment, regular non-empty file, exact size, percent-encoded immutable RO open,
# PRAGMA quick_check == ok, and required QSuite core tables (rejecting empty SQLite files).
CONTAINER_QUICK_CHECK_PY = r"""
import json, os, sqlite3, stat, sys, urllib.parse

backups_root = os.path.realpath(sys.argv[1])
rel_backup = sys.argv[2]
expected_size = int(sys.argv[3])
required_tables = [t for t in sys.argv[4].split(",") if t]

candidate = os.path.join(backups_root, rel_backup)
real_p = os.path.realpath(candidate)
if os.path.commonpath([backups_root, real_p]) != backups_root or real_p == backups_root:
    print(json.dumps({"ok": False, "error": f"backup path escapes backups_root: {real_p}"}))
    sys.exit(2)

try:
    st = os.stat(real_p)
except OSError as exc:
    print(json.dumps({"ok": False, "error": f"cannot stat backup: {exc}"}))
    sys.exit(2)

if not stat.S_ISREG(st.st_mode):
    print(json.dumps({"ok": False, "error": "backup is not a regular file"}))
    sys.exit(2)
if st.st_size <= 0:
    print(json.dumps({"ok": False, "error": "backup file is empty (0 bytes)"}))
    sys.exit(2)
if expected_size > 0 and st.st_size != expected_size:
    print(json.dumps({"ok": False, "error": f"backup size changed (expected={expected_size}, actual={st.st_size})"}))
    sys.exit(2)

uri = f"file:{urllib.parse.quote(real_p, safe='/')}?mode=ro&immutable=1"
conn = sqlite3.connect(uri, uri=True, timeout=30)
try:
    conn.execute("PRAGMA query_only = ON;")
    rows = [str(r[0]) for r in conn.execute("PRAGMA quick_check;").fetchall()]
    if rows != ["ok"]:
        print(json.dumps({"ok": False, "rows": rows, "error": "PRAGMA quick_check failed"}))
        sys.exit(2)
    tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    missing = [t for t in required_tables if t not in tables]
    if missing:
        print(json.dumps({"ok": False, "rows": rows, "missing_tables": missing, "error": f"missing core tables: {missing}"}))
        sys.exit(2)
    mig_count = int(conn.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0] or 0)
    if mig_count <= 0:
        print(json.dumps({"ok": False, "rows": rows, "error": "schema_migrations table is empty"}))
        sys.exit(2)
    print(json.dumps({
        "ok": True,
        "rows": rows,
        "real_path": real_p,
        "size_bytes": st.st_size,
        "tables_verified": sorted(required_tables),
        "schema_migrations_count": mig_count,
    }))
finally:
    conn.close()
"""

# Executed inside Step 5 one-shot container mounting `/data/qsuite`.
CONTAINER_RESTORE_PY = r"""
import json, os, shutil, sqlite3, stat, sys, urllib.parse
from pathlib import Path

data_dir = Path(os.path.realpath(sys.argv[1]))
db_relpath = sys.argv[2]
backup_rel_in_backups = sys.argv[3]
release_id = sys.argv[4]
keep_rolled_back = int(sys.argv[5])
expected_size = int(sys.argv[6])
expected_ino = int(sys.argv[7])
required_tables = [t for t in sys.argv[8].split(",") if t]

backups_dir = Path(os.path.realpath(str(data_dir / "backups")))
real_backup = Path(os.path.realpath(str(backups_dir / backup_rel_in_backups)))
if os.path.commonpath([str(backups_dir), str(real_backup)]) != str(backups_dir) or real_backup == backups_dir:
    raise SystemExit(f"backup path escapes backups directory: {real_backup}")

st_bk = os.stat(real_backup)
if not stat.S_ISREG(st_bk.st_mode) or st_bk.st_size <= 0:
    raise SystemExit(f"backup must be a non-empty regular file: {real_backup}")
if expected_size > 0 and st_bk.st_size != expected_size:
    raise SystemExit(f"backup size mismatch before restore: expected={expected_size}, actual={st_bk.st_size}")
if expected_ino > 0 and st_bk.st_ino != expected_ino:
    raise SystemExit(f"backup inode mismatch before restore: expected={expected_ino}, actual={st_bk.st_ino}")

db_path = data_dir / db_relpath
db_parent = db_path.parent
db_parent.mkdir(parents=True, exist_ok=True)
db_name = db_path.name

evidence_dir = backups_dir / f"rolled-back-{release_id}"
try:
    os.mkdir(evidence_dir)
except FileExistsError:
    raise SystemExit(f"evidence directory already exists (refusing to overwrite): {evidence_dir}")

orig_uid = None
orig_gid = None
if db_path.exists():
    st = os.stat(db_path)
    orig_uid, orig_gid = st.st_uid, st.st_gid
else:
    st = os.stat(db_parent)
    orig_uid, orig_gid = st.st_uid, st.st_gid

moved_files = []
for name in (db_name, f"{db_name}-wal", f"{db_name}-shm"):
    src = db_parent / name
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

tmp_db = db_parent / f".{db_name}.restore.{os.getpid()}"
try:
    shutil.copy2(real_backup, tmp_db)
    os.chmod(tmp_db, 0o600)
    if orig_uid is not None and orig_gid is not None:
        os.chown(tmp_db, orig_uid, orig_gid)
    with open(tmp_db, "rb") as fh:
        os.fsync(fh.fileno())
    os.replace(tmp_db, db_path)
except Exception:
    tmp_db.unlink(missing_ok=True)
    raise

uri = f"file:{urllib.parse.quote(str(db_path), safe='/')}?mode=ro"
conn = sqlite3.connect(uri, uri=True, timeout=30)
try:
    conn.execute("PRAGMA query_only = ON;")
    rows = [str(r[0]) for r in conn.execute("PRAGMA quick_check;").fetchall()]
    tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
finally:
    conn.close()
if rows != ["ok"]:
    raise SystemExit(f"post-restore PRAGMA quick_check failed: {rows!r}")
missing = [t for t in required_tables if t not in tables]
if missing:
    raise SystemExit(f"post-restore DB missing core tables: {missing!r}")

print(json.dumps({
    "ok": True,
    "db_path": str(db_path),
    "restored_from": str(real_backup),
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


def verify_backup_file_local(
    backups_root: Path,
    backup_path: Path,
    *,
    required_tables: tuple[str, ...] = REQUIRED_CORE_TABLES,
) -> dict[str, Any]:
    """Local pure-Python equivalent of Step 2 backup verification (for unit tests)."""
    root_real = os.path.realpath(str(backups_root))
    real_p = os.path.realpath(str(backup_path))
    if os.path.commonpath([root_real, real_p]) != root_real or real_p == root_real:
        return {"ok": False, "error": f"backup path escapes backups_root: {real_p}"}
    try:
        st = os.stat(real_p)
    except OSError as exc:
        return {"ok": False, "error": f"cannot stat backup: {exc}"}
    if not stat.S_ISREG(st.st_mode):
        return {"ok": False, "error": "backup is not a regular file"}
    if st.st_size <= 0:
        return {"ok": False, "error": "backup file is empty (0 bytes)"}

    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(sqlite_ro_uri(real_p, immutable=True), uri=True, timeout=30)
        conn.execute("PRAGMA query_only = ON;")
        rows = [str(r[0]) for r in conn.execute("PRAGMA quick_check;").fetchall()]
        if rows != ["ok"]:
            return {"ok": False, "rows": rows, "error": "PRAGMA quick_check failed"}
        tables = {
            str(r[0])
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        missing = [t for t in required_tables if t not in tables]
        if missing:
            return {
                "ok": False,
                "rows": rows,
                "missing_tables": missing,
                "error": f"missing core tables: {missing}",
            }
        mig_count = int(
            conn.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0] or 0
        )
        if mig_count <= 0:
            return {"ok": False, "rows": rows, "error": "schema_migrations table is empty"}
        return {
            "ok": True,
            "rows": rows,
            "real_path": real_p,
            "size_bytes": st.st_size,
            "ino": st.st_ino,
            "tables_verified": sorted(required_tables),
            "schema_migrations_count": mig_count,
        }
    except sqlite3.Error as exc:
        return {"ok": False, "error": str(exc)}
    finally:
        if conn is not None:
            conn.close()


def restore_db_in_dir(
    data_dir: Path,
    backup_path: Path,
    release_id: str,
    *,
    db_relpath: str = DEFAULT_DB_RELPATH,
    keep_rolled_back: int = KEEP_ROLLED_BACK_DIRS,
    required_tables: tuple[str, ...] = REQUIRED_CORE_TABLES,
    chown_fn: Callable[[Path, int, int], None] = os.chown,
) -> dict[str, Any]:
    """Local pure-Python equivalent of Step 5 atomic DB restore against ``db/qsuite.db``."""
    if not SAFE_RELEASE_ID_RE.fullmatch(release_id) or ".." in release_id:
        raise ValueError(f"invalid release_id: {release_id!r}")

    backups_dir = Path(os.path.realpath(str(data_dir / "backups")))
    real_backup = Path(os.path.realpath(str(backup_path)))
    if (
        os.path.commonpath([str(backups_dir), str(real_backup)]) != str(backups_dir)
        or real_backup == backups_dir
    ):
        raise ValueError(f"backup path escapes backups directory: {real_backup}")

    st_bk = os.stat(real_backup)
    if not stat.S_ISREG(st_bk.st_mode) or st_bk.st_size <= 0:
        raise ValueError(f"backup must be a non-empty regular file: {real_backup}")

    db_path = data_dir / db_relpath
    db_parent = db_path.parent
    db_parent.mkdir(parents=True, exist_ok=True)
    db_name = db_path.name

    evidence_dir = backups_dir / f"rolled-back-{release_id}"
    # Atomically refuse to overwrite an existing evidence directory.
    os.mkdir(evidence_dir)

    if db_path.exists():
        st = os.stat(db_path)
    else:
        st = os.stat(db_parent)
    orig_uid, orig_gid = st.st_uid, st.st_gid

    moved_files: list[str] = []
    for name in (db_name, f"{db_name}-wal", f"{db_name}-shm"):
        src = db_parent / name
        if src.exists():
            os.replace(src, evidence_dir / name)
            moved_files.append(name)

    gc_result = gc_rolled_back_dirs(
        backups_dir, keep=keep_rolled_back, protect={evidence_dir.name}
    )

    tmp_db = db_parent / f".{db_name}.restore.{os.getpid()}"
    try:
        shutil.copy2(real_backup, tmp_db)
        os.chmod(tmp_db, 0o600)
        chown_fn(tmp_db, orig_uid, orig_gid)
        with open(tmp_db, "rb") as fh:
            os.fsync(fh.fileno())
        os.replace(tmp_db, db_path)
    except Exception:
        tmp_db.unlink(missing_ok=True)
        raise

    conn = sqlite3.connect(sqlite_ro_uri(db_path), uri=True, timeout=30)
    try:
        conn.execute("PRAGMA query_only = ON;")
        rows = [str(r[0]) for r in conn.execute("PRAGMA quick_check;").fetchall()]
        tables = {
            str(r[0])
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
    finally:
        conn.close()
    if rows != ["ok"]:
        raise RuntimeError(f"post-restore PRAGMA quick_check failed: {rows!r}")
    missing = [t for t in required_tables if t not in tables]
    if missing:
        raise RuntimeError(f"post-restore DB missing core tables: {missing!r}")

    return {
        "ok": True,
        "db_path": str(db_path),
        "restored_from": str(real_backup),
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


def _run_direct_restore_to_baseline(
    *,
    host: str,
    compose_dir: str,
    restore_short: str,
    restore_sha: str,
    restore_build_id: str,
    failed_target_short: str,
    has_migration: bool,
    backup_path: str | None,
    health_timeout: int,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Directly restore qsuited/worker tags to explicit baseline ``B`` when ``B->C`` failed.

    Avoids ``deploy-prod.sh --rollback`` which would mistakenly roll back ``B`` to ``A``.
    """
    cfg = {
        "compose_dir": compose_dir,
        "restore_short": restore_short,
        "restore_sha": restore_sha,
        "restore_build_id": restore_build_id,
        "failed_target_short": failed_target_short,
        "has_migration": has_migration,
        "backup_path": backup_path or "",
        "health_timeout": health_timeout,
    }
    cfg_b64 = base64.b64encode(json.dumps(cfg).encode("utf-8")).decode("ascii")
    remote_script = r"""
set -euo pipefail
CFG_B64="$1"
read -r COMPOSE_DIR RESTORE_SHORT RESTORE_BUILD_ID HEALTH_TIMEOUT < <(
  python3 -c '
import base64, json, sys
c = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
print(c["compose_dir"], c["restore_short"], c["restore_build_id"], c["health_timeout"])
' "${CFG_B64}"
)
cd "${COMPOSE_DIR}"

docker tag "127.0.0.1:5000/qsuite:${RESTORE_SHORT}" "127.0.0.1:5000/qsuite:latest"
docker tag "127.0.0.1:5000/qsuite-worker:${RESTORE_SHORT}" "127.0.0.1:5000/qsuite-worker:latest"
docker push "127.0.0.1:5000/qsuite:latest"
docker push "127.0.0.1:5000/qsuite-worker:latest"

override=$(mktemp)
trap 'rm -f "$override"' EXIT
printf 'services:\n  qsuited:\n    image: 127.0.0.1:5000/qsuite:%s\n' "${RESTORE_SHORT}" > "${override}"
docker compose -f docker-compose.yml -f "${override}" pull qsuited
docker compose -f docker-compose.yml -f "${override}" up -d qsuited

healthy=0
for _ in $(seq 1 "${HEALTH_TIMEOUT}"); do
  running="$(docker inspect --format '{{.State.Running}} {{.RestartCount}}' qsuited 2>/dev/null || echo 'false 1')"
  read -r is_run restarts <<< "${running}"
  if [[ "${is_run}" != "true" || "${restarts}" -gt 0 ]]; then
    echo "qsuited failed during direct baseline restore (running=${is_run}, restarts=${restarts})" >&2
    exit 1
  fi
  if payload="$(curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:7878/api/health 2>/dev/null)"; then
    if python3 -c '
import json, sys
doc = json.loads(sys.argv[2])
sys.exit(0 if isinstance(doc, dict) and doc.get("status") == "ok" and doc.get("build_id") == sys.argv[1] else 1)
' "${RESTORE_BUILD_ID}" "${payload}"; then
      healthy=1
      break
    fi
  fi
  sleep 1
done

if [[ "${healthy}" -ne 1 ]]; then
  echo "qsuited did not reach healthy ${RESTORE_BUILD_ID} within ${HEALTH_TIMEOUT}s" >&2
  exit 1
fi

printf '%s\n' "${RESTORE_SHORT}" > .last_deployed_sha.tmp
mv .last_deployed_sha.tmp .last_deployed_sha
echo "direct_restore_ok:${RESTORE_BUILD_ID}"
"""
    proc = _ssh_exec(
        host,
        f"bash -s -- {shlex.quote(cfg_b64)}",
        input_text=remote_script,
        runner=runner,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise RuntimeError(f"direct restore to baseline {restore_short} failed: {detail}")
    return {"mode": "direct_restore_to_baseline", "stdout_tail": (proc.stdout or "").strip()[-300:]}


def _step1_preflight_remote(
    *,
    host: str,
    compose_dir: str,
    db_relpath: str,
    prev_short: str,
    target_short: str,
    release_id: str,
    has_migration: bool,
    explicit_backup: str | None,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Pre-stop inspection of ledger state, registry images, evidence dir, and backup identity."""
    cfg = {
        "compose_dir": compose_dir,
        "db_relpath": db_relpath,
        "prev_short": prev_short,
        "target_short": target_short,
        "release_id": release_id,
        "has_migration": has_migration,
        "explicit_backup": explicit_backup or "",
    }
    cfg_b64 = base64.b64encode(json.dumps(cfg).encode("utf-8")).decode("ascii")
    remote_py = r"""
import base64, json, os, shutil, stat, sys, urllib.error, urllib.request
from pathlib import Path

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(cfg["compose_dir"])
db_relpath = cfg["db_relpath"]
prev_short = cfg["prev_short"]
target_short = cfg["target_short"]
release_id = cfg["release_id"]
has_migration = bool(cfg["has_migration"])
explicit_backup = cfg["explicit_backup"].strip()

# 1. Read release-history.jsonl
ledger_path = compose_dir / "release-history.jsonl"
entries = []
if ledger_path.is_file():
    for line in ledger_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
            if isinstance(doc, dict):
                entries.append(doc)
        except json.JSONDecodeError:
            continue

latest_succeeded = None
for entry in reversed(entries):
    if entry.get("result") == "succeeded":
        latest_succeeded = entry
        break

# Determine rollback mode from ledger vs desired restore target `prev_short` (B) and failed `target_short` (C).
rollback_mode = "mismatch"
restore_sha = ""
latest_short = ""
latest_prev_short = ""
if latest_succeeded is not None:
    latest_short = str(latest_succeeded.get("short_sha") or str(latest_succeeded.get("target_sha") or "")[:12]).lower()
    latest_prev_sha = str(latest_succeeded.get("prev_sha") or "")
    latest_prev_short = latest_prev_sha[:12].lower() if latest_prev_sha else ""
    if (target_short and latest_short == target_short and latest_prev_short == prev_short) or (
        not target_short and latest_prev_short == prev_short
    ):
        rollback_mode = "ledger_rollback_from_target"
        restore_sha = latest_prev_sha
    elif latest_short == prev_short:
        rollback_mode = "direct_restore_to_baseline"
        restore_sha = str(latest_succeeded.get("target_sha") or "")

# 2. Verify private registry integrity for BOTH qsuite:<prev_short> and qsuite-worker:<prev_short>
ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
registry_ok = True
registry_errors = []

def check_repo_tag(repo, tag):
    base = f"http://127.0.0.1:5000/v2/{repo}"
    req = urllib.request.Request(f"{base}/manifests/{tag}", headers={"Accept": ACCEPT})
    with opener.open(req, timeout=5) as resp:
        doc = json.loads(resp.read().decode("utf-8"))
    if "manifests" in doc:
        amd64 = [
            m["digest"] for m in doc["manifests"]
            if m.get("platform", {}).get("os") == "linux"
            and m.get("platform", {}).get("architecture") == "amd64"
        ]
        if not amd64:
            raise RuntimeError(f"{repo}:{tag} missing linux/amd64 manifest")
        req2 = urllib.request.Request(f"{base}/manifests/{amd64[0]}", headers={"Accept": ACCEPT})
        with opener.open(req2, timeout=5) as resp2:
            doc = json.loads(resp2.read().decode("utf-8"))
    for item in [doc["config"], *(doc.get("layers") or [])]:
        d = item["digest"]
        head = urllib.request.Request(f"{base}/blobs/{d}", method="HEAD")
        with opener.open(head, timeout=5):
            pass

for repo in ("qsuite", "qsuite-worker"):
    try:
        check_repo_tag(repo, prev_short)
    except Exception as exc:
        registry_ok = False
        registry_errors.append(f"{repo}:{prev_short}: {exc}")

# 3. Backup identity, containment, non-empty check & evidence non-clobber check (Path B)
backups_dir = compose_dir / "backups"
allowed_backups_root = os.path.realpath(str(backups_dir)) if backups_dir.exists() else os.path.normpath(str(backups_dir))
evidence_dir = backups_dir / f"rolled-back-{release_id}"
evidence_exists = evidence_dir.exists()

backup_path = ""
backup_real_path = ""
backup_rel_in_backups = ""
backup_exists = False
backup_is_reg = False
backup_contained = False
backup_size = 0
backup_ino = 0
backup_error = ""

if has_migration:
    if explicit_backup:
        backup_path = explicit_backup
    else:
        # Match ONLY entries for prev_short -> target_short (both succeeded and failed!),
        # NEVER pick B's own pre-release-A-to-B.db!
        for entry in reversed(entries):
            e_short = str(entry.get("short_sha") or str(entry.get("target_sha") or "")[:12]).lower()
            e_prev = str(entry.get("prev_sha") or "")[:12].lower()
            e_bk = str(entry.get("pre_migration_backup") or "").strip()
            if e_bk and e_prev == prev_short and (not target_short or e_short == target_short):
                backup_path = e_bk
                break
        if not backup_path:
            if not target_short:
                backup_error = "target_short is required to locate canonical pre-release-<prev>-to-<target>.db backup"
            else:
                backup_path = str(backups_dir / f"pre-release-{prev_short}-to-{target_short}.db")

    if backup_path and not backup_error:
        real_p = os.path.realpath(backup_path)
        backup_real_path = real_p
        try:
            contained = os.path.commonpath([allowed_backups_root, real_p]) == allowed_backups_root and real_p != allowed_backups_root
        except ValueError:
            contained = False
        backup_contained = contained
        if not contained:
            backup_error = f"backup path escapes allowed backups directory {allowed_backups_root}: {real_p}"
        elif os.path.exists(real_p):
            st = os.stat(real_p)
            backup_exists = True
            backup_is_reg = stat.S_ISREG(st.st_mode)
            backup_size = st.st_size
            backup_ino = st.st_ino
            backup_rel_in_backups = os.path.relpath(real_p, allowed_backups_root)
            if not backup_is_reg:
                backup_error = f"backup is not a regular file: {real_p}"
            elif backup_size <= 0:
                backup_error = f"backup file is empty (0 bytes): {real_p}"
        else:
            backup_error = f"pre-migration backup not found: {backup_path}"

# 4. Measure live db/qsuite.db{,-wal,-shm} and /data free bytes
db_path = compose_dir / db_relpath
live_db_size = 0
for suffix in ("", "-wal", "-shm"):
    p = Path(f"{db_path}{suffix}")
    if p.is_file():
        live_db_size += p.stat().st_size

disk_root = "/data" if os.path.exists("/data") else str(compose_dir)
free_bytes = shutil.disk_usage(disk_root).free

print(json.dumps({
    "rollback_mode": rollback_mode,
    "restore_sha": restore_sha,
    "latest_succeeded_short": latest_short,
    "latest_succeeded_prev_short": latest_prev_short,
    "registry_ok": registry_ok,
    "registry_errors": registry_errors,
    "allowed_backups_root": allowed_backups_root,
    "evidence_dir": str(evidence_dir),
    "evidence_exists": evidence_exists,
    "backup_path": backup_path,
    "backup_real_path": backup_real_path,
    "backup_rel_in_backups": backup_rel_in_backups,
    "backup_exists": backup_exists,
    "backup_is_reg": backup_is_reg,
    "backup_contained": backup_contained,
    "backup_size_bytes": backup_size,
    "backup_ino": backup_ino,
    "backup_error": backup_error,
    "db_path": str(db_path),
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
        raise RuntimeError(f"step 1 preflight failed: {detail}")
    return json.loads(proc.stdout)


def _step3_recheck_disk_space(
    *,
    host: str,
    compose_dir: str,
    db_relpath: str,
    backup_real_path: str,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Fresh pre-stop disk and DB size check immediately prior to stopping ``qsuited``."""
    cfg = {
        "compose_dir": compose_dir,
        "db_relpath": db_relpath,
        "backup_real_path": backup_real_path,
    }
    cfg_b64 = base64.b64encode(json.dumps(cfg).encode("utf-8")).decode("ascii")
    remote_py = r"""
import base64, json, os, shutil, sys
from pathlib import Path

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(cfg["compose_dir"])
db_path = compose_dir / cfg["db_relpath"]
bk_path = Path(cfg["backup_real_path"])

backup_size = bk_path.stat().st_size if bk_path.is_file() else 0
live_db_size = 0
for suffix in ("", "-wal", "-shm"):
    p = Path(f"{db_path}{suffix}")
    if p.is_file():
        live_db_size += p.stat().st_size

disk_root = "/data" if os.path.exists("/data") else str(compose_dir)
free_bytes = shutil.disk_usage(disk_root).free
print(json.dumps({
    "backup_size_bytes": backup_size,
    "live_db_size_bytes": live_db_size,
    "disk_root": disk_root,
    "free_bytes": free_bytes,
}))
"""
    proc = _ssh_exec(
        host,
        f"python3 - {shlex.quote(cfg_b64)} --step3-disk-check",
        input_text=remote_py,
        runner=runner,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise RuntimeError(f"step 3 disk check failed: {detail}")
    return json.loads(proc.stdout)


def rollback_release(
    *,
    host: str = DEFAULT_SSH_HOST,
    compose_dir: str = DEFAULT_COMPOSE_DIR,
    db_path: str | None = None,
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
    # Pre-stop upfront validation of all arguments before touching any remote state.
    norm_prev, norm_target, rid, db_relpath = validate_rollback_args(
        prev_short=prev_short,
        target_short=target_short,
        health_timeout=health_timeout,
        keep_rolled_back=keep_rolled_back,
        release_id=release_id,
        compose_dir=compose_dir,
        db_path=db_path,
    )
    expected_build_id = prev_build_id or f"{norm_prev}-linux-x86_64"
    steps: list[dict[str, Any]] = []
    path_label = "migration_7step_restore" if has_migration else "no_migration_fast_rollback"

    # Step 1: Pre-stop triple verification (ledger mode, registry integrity, backup identity)
    pre = _step1_preflight_remote(
        host=host,
        compose_dir=compose_dir,
        db_relpath=db_relpath,
        prev_short=norm_prev,
        target_short=norm_target,
        release_id=rid,
        has_migration=has_migration,
        explicit_backup=backup_path,
        runner=runner,
    )
    rollback_mode = str(pre.get("rollback_mode") or "mismatch")
    if rollback_mode not in {"ledger_rollback_from_target", "direct_restore_to_baseline"}:
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return {
            "status": "halted",
            "path": path_label,
            "halted_at_step": 1,
            "reason": (
                f"ledger target mismatch: expected restore={norm_prev} (from target={norm_target or '*'}), "
                f"but latest succeeded is {pre.get('latest_succeeded_short')!r} "
                f"(prev={pre.get('latest_succeeded_prev_short')!r}); refusing to roll back wrong version"
            ),
            "qsuited_stopped": False,
            "steps": steps,
        }

    if not pre.get("registry_ok", False):
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return {
            "status": "halted",
            "path": path_label,
            "halted_at_step": 1,
            "reason": f"registry verification failed for {norm_prev}: {pre.get('registry_errors')}",
            "qsuited_stopped": False,
            "steps": steps,
        }

    # -------------------------------------------------------------------------
    # Path A: No migration -> fast image rollback (mode-aware)
    # -------------------------------------------------------------------------
    if not has_migration:
        steps.append(
            {
                "step": 1,
                "name": "preflight_triple_check",
                "ok": True,
                "rollback_mode": rollback_mode,
            }
        )
        if rollback_mode == "ledger_rollback_from_target":
            switch_out = _run_deploy_rollback(
                repo_root=repo_root,
                host=host,
                compose_dir=compose_dir,
                after_db_restore=False,
                health_timeout=health_timeout,
                runner=runner,
            )
        else:
            switch_out = _run_direct_restore_to_baseline(
                host=host,
                compose_dir=compose_dir,
                restore_short=norm_prev,
                restore_sha=str(pre.get("restore_sha") or ""),
                restore_build_id=expected_build_id,
                failed_target_short=norm_target,
                has_migration=False,
                backup_path=None,
                health_timeout=health_timeout,
                runner=runner,
            )
        steps.append({"step": 2, "name": "switch_to_prev_image", "ok": True, "detail": switch_out})

        health_doc = _verify_live_build_id(host, expected_build_id, runner=runner)
        steps.append({"step": 3, "name": "verify_prev_build_id", "ok": True, "health": health_doc})
        return {
            "status": "rolled_back",
            "path": path_label,
            "rollback_mode": rollback_mode,
            "prev_short": norm_prev,
            "prev_build_id": expected_build_id,
            "verified_build_id": health_doc.get("build_id"),
            "steps": steps,
        }

    # -------------------------------------------------------------------------
    # Path B: With migration -> STRICT 7-step container atomic recovery
    # -------------------------------------------------------------------------
    if pre.get("evidence_exists", False):
        steps.append({"step": 1, "name": "locate_backup", "ok": False, "detail": pre})
        return {
            "status": "halted",
            "path": path_label,
            "halted_at_step": 1,
            "reason": f"evidence directory already exists (refusing to overwrite): {pre.get('evidence_dir')}",
            "qsuited_stopped": False,
            "steps": steps,
        }

    if (
        pre.get("backup_error")
        or not pre.get("backup_exists")
        or not pre.get("backup_contained")
        or not pre.get("backup_is_reg")
        or int(pre.get("backup_size_bytes") or 0) <= 0
    ):
        steps.append({"step": 1, "name": "locate_backup", "ok": False, "detail": pre})
        return {
            "status": "halted",
            "path": path_label,
            "halted_at_step": 1,
            "reason": str(pre.get("backup_error") or f"invalid backup: {pre.get('backup_path')}"),
            "qsuited_stopped": False,
            "steps": steps,
        }

    allowed_backups_root = str(pre["allowed_backups_root"])
    backup_real_path = str(pre["backup_real_path"])
    backup_rel_in_backups = str(pre["backup_rel_in_backups"])
    expected_backup_size = int(pre["backup_size_bytes"])
    expected_backup_ino = int(pre.get("backup_ino") or 0)
    prev_image = f"127.0.0.1:5000/qsuite:{norm_prev}"

    steps.append(
        {
            "step": 1,
            "name": "locate_backup",
            "ok": True,
            "rollback_mode": rollback_mode,
            "backup_real_path": backup_real_path,
            "backup_size_bytes": expected_backup_size,
        }
    )

    # Step 2: Pre-stop read-only container PRAGMA quick_check + core table check
    qc_b64 = base64.b64encode(CONTAINER_QUICK_CHECK_PY.encode("utf-8")).decode("ascii")
    req_tables_csv = ",".join(REQUIRED_CORE_TABLES)
    step2_cmd = (
        f"docker run --rm -v {shlex.quote(allowed_backups_root)}:/backups:ro "
        f"--entrypoint python3 {shlex.quote(prev_image)} "
        f"-c \"import base64; exec(base64.b64decode('{qc_b64}').decode())\" "
        f"/backups {shlex.quote(backup_rel_in_backups)} {expected_backup_size} {shlex.quote(req_tables_csv)}"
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
            "path": path_label,
            "halted_at_step": 2,
            "reason": f"pre-stop backup verification failed (qsuited left running): {qc_detail}",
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

    # Step 3: Fresh pre-stop /data disk space check (>= 1.5 * max(live_db_size, backup_size))
    disk_recheck = _step3_recheck_disk_space(
        host=host,
        compose_dir=compose_dir,
        db_relpath=db_relpath,
        backup_real_path=backup_real_path,
        runner=runner,
    )
    backup_size = int(disk_recheck.get("backup_size_bytes") or 0)
    live_db_size = int(disk_recheck.get("live_db_size_bytes") or 0)
    db_size = max(backup_size, live_db_size)
    required_bytes = math.ceil(db_size * DISK_SAFETY_MULTIPLIER)
    free_bytes = int(disk_recheck.get("free_bytes") or 0)
    if backup_size <= 0 or free_bytes < required_bytes:
        detail = {
            "free_bytes": free_bytes,
            "live_db_size_bytes": live_db_size,
            "backup_size_bytes": backup_size,
            "db_size_bytes": db_size,
            "required_bytes": required_bytes,
            "multiplier": DISK_SAFETY_MULTIPLIER,
        }
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": detail})
        return {
            "status": "halted",
            "path": path_label,
            "halted_at_step": 3,
            "reason": (
                f"insufficient /data free space (free={free_bytes} < required={required_bytes} "
                f"= 1.5 * max(db={live_db_size}, backup={backup_size})); qsuited left running"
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

    # Step 5: One-shot container atomic restore using the EXACT verified backup file
    restore_b64 = base64.b64encode(CONTAINER_RESTORE_PY.encode("utf-8")).decode("ascii")
    step5_cmd = (
        f"docker run --rm -v {shlex.quote(compose_dir)}:/data/qsuite "
        f"--entrypoint python3 {shlex.quote(prev_image)} "
        f"-c \"import base64; exec(base64.b64decode('{restore_b64}').decode())\" "
        f"/data/qsuite {shlex.quote(db_relpath)} {shlex.quote(backup_rel_in_backups)} "
        f"{shlex.quote(rid)} {keep_rolled_back} {expected_backup_size} {expected_backup_ino} "
        f"{shlex.quote(req_tables_csv)}"
    )
    restore_proc = _ssh_exec(host, step5_cmd, runner=runner)
    if restore_proc.returncode != 0:
        detail = (restore_proc.stderr or restore_proc.stdout).strip()
        steps.append({"step": 5, "name": "container_restore_db", "ok": False, "detail": detail})
        raise RuntimeError(f"step 5 container DB restore failed: {detail}")
    restore_doc = json.loads(restore_proc.stdout)
    steps.append({"step": 5, "name": "container_restore_db", "ok": True, "detail": restore_doc})

    # Step 6: Switch back to prev_short (mode-aware so B->C failure never jumps to A)
    if rollback_mode == "ledger_rollback_from_target":
        switch_out = _run_deploy_rollback(
            repo_root=repo_root,
            host=host,
            compose_dir=compose_dir,
            after_db_restore=True,
            health_timeout=health_timeout,
            runner=runner,
        )
    else:
        switch_out = _run_direct_restore_to_baseline(
            host=host,
            compose_dir=compose_dir,
            restore_short=norm_prev,
            restore_sha=str(pre.get("restore_sha") or ""),
            restore_build_id=expected_build_id,
            failed_target_short=norm_target,
            has_migration=True,
            backup_path=backup_real_path,
            health_timeout=health_timeout,
            runner=runner,
        )
    steps.append(
        {
            "step": 6,
            "name": "switch_to_prev_image_after_db_restore",
            "ok": True,
            "rollback_mode": rollback_mode,
            "detail": switch_out,
        }
    )

    # Step 7: Secondary independent live verification of prev_build_id
    health_doc = _verify_live_build_id(host, expected_build_id, runner=runner)
    steps.append(
        {"step": 7, "name": "verify_prev_build_id", "ok": True, "health": health_doc}
    )

    return {
        "status": "rolled_back",
        "path": path_label,
        "rollback_mode": rollback_mode,
        "prev_short": norm_prev,
        "prev_build_id": expected_build_id,
        "verified_build_id": health_doc.get("build_id"),
        "evidence_dir": restore_doc.get("evidence_dir"),
        "restored_from": backup_real_path,
        "steps": steps,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=DEFAULT_SSH_HOST, help="SSH host alias")
    parser.add_argument(
        "--compose-dir", default=DEFAULT_COMPOSE_DIR, help="Remote compose/data dir"
    )
    parser.add_argument(
        "--db-path",
        default=None,
        help="Override remote SQLite DB path (default: <compose-dir>/db/qsuite.db)",
    )
    parser.add_argument("--prev-short", required=True, help="Target stable 12-char short SHA (B)")
    parser.add_argument("--target-short", default="", help="Failed release 12-char short SHA (C)")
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
        help="Optional explicit remote pre-migration backup path inside <compose-dir>/backups",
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
            db_path=args.db_path,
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
