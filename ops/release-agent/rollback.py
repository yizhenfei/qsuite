#!/usr/bin/env python3
"""Deterministic production rollback runner (fast image path & 7-step migration recovery).

Safety & integrity invariants:
- Default production SQLite path is ``<compose_dir>/db/qsuite.db`` (overridable via
  ``--db-path``, strictly confined inside ``<compose_dir>`` with zero symlink escapes
  and non-overlapping with the backup file).
- All pre-stop checks (parameter validation, long/short SHA & ``prev_build_id``
  consistency, ledger mode & mandatory migration promotion, full registry manifest +
  blob-size verification for both ``qsuite`` and ``qsuite-worker``, ``lexists``
  evidence-dir check catching dangling symlinks, exact non-symlink backup binding
  ``pre-release-<B>-to-<C>.db``, pre-stop read-only ``PRAGMA quick_check`` +
  non-empty ``schema_migrations`` & ``factors`` + ``sha256``/``(dev,ino,size)``,
  and fresh ``>= 1.5 * max(db_size, backup_size)`` disk check) run BEFORE stopping
  ``qsuited`` and uniformly return ``status="halted"`` on failure.
- Step 5 verifies ``restoring_sha256 == verified_sha256`` and unchanged source
  ``(st_dev, st_ino, st_size)`` before replacing ``db/qsuite.db``, restoring original
  files if any post-move error occurs.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
import re
import shlex
import sqlite3
import stat
import subprocess
import sys
import urllib.parse
import urllib.request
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
REQUIRED_NONEMPTY_TABLES: tuple[str, ...] = ("schema_migrations", "factors")

HEX_SHA_RE = re.compile(r"^[0-9a-fA-F]{12,64}$")
FULL_HEX_SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$|^[0-9a-fA-F]{64}$")
SAFE_RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
REGISTRY_ACCEPT = ", ".join(
    [
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    ]
)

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


def sha256_file(path: str | Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def canonical_backup_filename(prev_short: str, target_short: str) -> str:
    return f"pre-release-{prev_short}-to-{target_short}.db"


def _has_symlink_component(root: Path, target: Path) -> bool:
    """Return True if ``target`` or any intermediate path component under ``root`` is a symlink."""
    cur = target
    root_abs = os.path.abspath(str(root))
    while True:
        if os.path.islink(str(cur)):
            return True
        if os.path.abspath(str(cur)) == root_abs:
            return False
        parent = cur.parent
        if parent == cur:
            return False
        cur = parent


def verify_registry_tag_integrity(
    repo: str,
    tag: str,
    *,
    registry_base: str = "http://127.0.0.1:5000",
    opener: Any = None,
) -> dict[str, Any]:
    """Verify manifest existence and exact byte size of every config/layer blob in registry."""
    if opener is None:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    base = f"{registry_base.rstrip('/')}/v2/{repo}"

    def _get_manifest(ref: str) -> tuple[str, dict[str, Any]]:
        req = urllib.request.Request(
            f"{base}/manifests/{ref}", headers={"Accept": REGISTRY_ACCEPT}
        )
        with opener.open(req, timeout=5) as resp:
            digest = resp.headers.get("Docker-Content-Digest", "")
            doc = json.loads(resp.read().decode("utf-8"))
            return digest, doc

    digest, doc = _get_manifest(tag)
    if "manifests" in doc:
        amd64 = [
            m["digest"]
            for m in doc["manifests"]
            if m.get("platform", {}).get("os") == "linux"
            and m.get("platform", {}).get("architecture") == "amd64"
        ]
        if not amd64:
            raise RuntimeError(f"{repo}:{tag} missing linux/amd64 manifest")
        digest, doc = _get_manifest(amd64[0])

    config = doc.get("config")
    if not isinstance(config, dict) or "digest" not in config or "size" not in config:
        raise RuntimeError(f"{repo}:{tag} manifest missing config digest/size")

    checked_blobs = 0
    for item in [config, *(doc.get("layers") or [])]:
        blob_digest = str(item["digest"])
        expected = int(item["size"])
        req = urllib.request.Request(
            f"{base}/blobs/{blob_digest}", headers={"Range": "bytes=0-0"}
        )
        with opener.open(req, timeout=5) as resp:
            cr = resp.headers.get("Content-Range", "")
            if "/" in cr:
                actual = int(cr.split("/")[-1])
            else:
                actual = int(resp.headers.get("Content-Length", "0"))
            body = resp.read()
            if expected > 0 and (len(body) != 1 or actual != expected):
                raise RuntimeError(
                    f"{repo}:{tag} blob {blob_digest} size mismatch "
                    f"(expected={expected}, actual={actual}, read={len(body)})"
                )
        checked_blobs += 1

    return {"repo": repo, "tag": tag, "digest": digest, "blobs_checked": checked_blobs}


def validate_rollback_args(
    *,
    prev_short: str,
    target_short: str,
    prev_sha: str | None,
    target_sha: str | None,
    prev_build_id: str | None,
    health_timeout: int,
    keep_rolled_back: int,
    release_id: str | None,
    compose_dir: str,
    db_path: str | None,
) -> tuple[str, str, str, str, str, str, str]:
    """Validate all rollback parameters strictly before touching remote state."""
    p_raw = (prev_short or "").strip()
    if not HEX_SHA_RE.fullmatch(p_raw):
        raise ValueError(
            f"prev_short must be 12..64 hex characters, got: {prev_short!r}"
        )
    norm_prev = p_raw[:12].lower()

    norm_prev_sha = ""
    if prev_sha is not None and prev_sha.strip():
        ps = prev_sha.strip().lower()
        if not FULL_HEX_SHA_RE.fullmatch(ps):
            raise ValueError(f"prev_sha must be 40 or 64 hex chars, got: {prev_sha!r}")
        if ps[:12] != norm_prev:
            raise ValueError(
                f"prev_sha ({ps[:12]}...) conflicts with prev_short ({norm_prev})"
            )
        norm_prev_sha = ps
    elif len(p_raw) in (40, 64):
        norm_prev_sha = p_raw.lower()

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

    norm_target_sha = ""
    if target_sha is not None and target_sha.strip():
        ts = target_sha.strip().lower()
        if not FULL_HEX_SHA_RE.fullmatch(ts):
            raise ValueError(
                f"target_sha must be 40 or 64 hex chars, got: {target_sha!r}"
            )
        if norm_target and ts[:12] != norm_target:
            raise ValueError(
                f"target_sha ({ts[:12]}...) conflicts with target_short ({norm_target})"
            )
        norm_target = ts[:12]
        if norm_target == norm_prev:
            raise ValueError(
                f"target_sha ({norm_target}) must differ from prev_short ({norm_prev})"
            )
        norm_target_sha = ts
    elif len(t_raw) in (40, 64):
        norm_target_sha = t_raw.lower()

    canonical_build_id = f"{norm_prev}-linux-x86_64"
    if prev_build_id is not None and prev_build_id.strip():
        if prev_build_id.strip() != canonical_build_id:
            raise ValueError(
                f"prev_build_id ({prev_build_id!r}) does not match expected {canonical_build_id!r}"
            )

    if (
        isinstance(health_timeout, bool)
        or not isinstance(health_timeout, int)
        or health_timeout <= 0
    ):
        raise ValueError(
            f"health_timeout must be a positive integer, got: {health_timeout!r}"
        )
    if (
        isinstance(keep_rolled_back, bool)
        or not isinstance(keep_rolled_back, int)
        or keep_rolled_back < 1
    ):
        raise ValueError(
            f"keep_rolled_back must be an integer >= 1, got: {keep_rolled_back!r}"
        )

    if release_id is not None:
        rid = release_id
        if (
            not rid
            or rid != rid.strip()
            or "\x00" in rid
            or not SAFE_RELEASE_ID_RE.fullmatch(rid)
            or ".." in rid
            or "/" in rid
            or "\\" in rid
        ):
            raise ValueError(
                f"invalid release_id (must match {SAFE_RELEASE_ID_RE.pattern} without '..'): {release_id!r}"
            )
    else:
        rid = f"{norm_target or 'unknown'}-to-{norm_prev}"

    comp = compose_dir.rstrip("/") or "/data/qsuite"
    if db_path:
        raw_parts = Path(db_path).parts
        if ".." in raw_parts:
            raise ValueError(f"db_path must not contain '..': {db_path!r}")
        norm_db = os.path.normpath(db_path)
        comp_prefix = comp + "/"
        if not norm_db.startswith(comp_prefix):
            raise ValueError(
                f"db_path ({db_path!r}) must reside inside compose_dir ({compose_dir!r})"
            )
        db_rel = norm_db[len(comp_prefix) :]
        if not db_rel or ".." in Path(db_rel).parts:
            raise ValueError(f"invalid db_path relative location: {db_path!r}")
        if Path(db_rel).parts[0] == "backups":
            raise ValueError(
                f"db_path ({db_path!r}) must not reside inside backups directory"
            )
    else:
        db_rel = DEFAULT_DB_RELPATH

    return (
        norm_prev,
        norm_target,
        norm_prev_sha,
        norm_target_sha,
        canonical_build_id,
        rid,
        db_rel,
    )


# Executed inside Step 2 read-only container (`127.0.0.1:5000/qsuite:<prev_short>`).
# Verifies no symlinks, strict containment, exact filename binding, non-empty regular file,
# percent-encoded immutable RO open, PRAGMA quick_check == ok, non-empty core tables
# (schema_migrations > 0 AND factors > 0), and returns streaming sha256 + (st_dev, st_ino, st_size).
CONTAINER_QUICK_CHECK_PY = r"""
import hashlib, json, os, sqlite3, stat, sys, urllib.parse

backups_root = os.path.realpath(sys.argv[1])
expected_name = sys.argv[2]
expected_size = int(sys.argv[3])
required_tables = [t for t in sys.argv[4].split(",") if t]

if "/" in expected_name or "\\" in expected_name or ".." in expected_name:
    print(json.dumps({"ok": False, "error": f"invalid backup filename: {expected_name}"}))
    sys.exit(2)

candidate = os.path.join(backups_root, expected_name)
if os.path.islink(candidate):
    print(json.dumps({"ok": False, "error": f"backup must not be a symlink: {candidate}"}))
    sys.exit(2)

real_p = os.path.realpath(candidate)
if os.path.commonpath([backups_root, real_p]) != backups_root or real_p != candidate:
    print(json.dumps({"ok": False, "error": f"backup path escapes or differs from canonical path: {real_p}"}))
    sys.exit(2)
if os.path.basename(real_p) != expected_name:
    print(json.dumps({"ok": False, "error": f"backup basename mismatch: {os.path.basename(real_p)} != {expected_name}"}))
    sys.exit(2)

try:
    st = os.lstat(real_p)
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

h = hashlib.sha256()
with open(real_p, "rb") as fh:
    while True:
        chunk = fh.read(1024 * 1024)
        if not chunk:
            break
        h.update(chunk)
digest = h.hexdigest()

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
    table_counts = {}
    for tbl in required_tables:
        cnt = int(conn.execute(f"SELECT COUNT(*) FROM \"{tbl}\"").fetchone()[0] or 0)
        table_counts[tbl] = cnt
        if cnt <= 0:
            print(json.dumps({"ok": False, "rows": rows, "table_counts": table_counts, "error": f"core table {tbl} is empty (0 rows)"}))
            sys.exit(2)
    st_after = os.lstat(real_p)
    if (st_after.st_dev, st_after.st_ino, st_after.st_size) != (st.st_dev, st.st_ino, st.st_size):
        print(json.dumps({"ok": False, "error": "backup file mutated during verification"}))
        sys.exit(2)
    print(json.dumps({
        "ok": True,
        "rows": rows,
        "real_path": real_p,
        "sha256": digest,
        "st_dev": st.st_dev,
        "st_ino": st.st_ino,
        "size_bytes": st.st_size,
        "table_counts": table_counts,
    }))
finally:
    conn.close()
"""

# Executed inside Step 5 one-shot container mounting `/data/qsuite`.
# Cryptographically verifies restoring_sha256 == verified_sha256 and source (dev, ino, size)
# BEFORE moving the live DB, and rolls back moved files if any post-move error occurs.
CONTAINER_RESTORE_PY = r"""
import hashlib, json, os, shutil, sqlite3, stat, sys, urllib.parse
from pathlib import Path

data_dir = Path(os.path.realpath(sys.argv[1]))
db_relpath = sys.argv[2]
expected_backup_name = sys.argv[3]
release_id = sys.argv[4]
keep_rolled_back = int(sys.argv[5])
expected_sha256 = sys.argv[6]
expected_dev = int(sys.argv[7])
expected_ino = int(sys.argv[8])
expected_size = int(sys.argv[9])
required_tables = [t for t in sys.argv[10].split(",") if t]

backups_dir = data_dir / "backups"
if os.path.islink(str(backups_dir)):
    raise SystemExit(f"backups directory must not be a symlink: {backups_dir}")
real_backups = Path(os.path.realpath(str(backups_dir)))

candidate_backup = real_backups / expected_backup_name
if os.path.islink(str(candidate_backup)):
    raise SystemExit(f"backup must not be a symlink: {candidate_backup}")
real_backup = Path(os.path.realpath(str(candidate_backup)))
if os.path.commonpath([str(real_backups), str(real_backup)]) != str(real_backups) or real_backup != candidate_backup:
    raise SystemExit(f"backup path escapes or differs from canonical path: {real_backup}")

st_bk = os.lstat(real_backup)
if not stat.S_ISREG(st_bk.st_mode) or st_bk.st_size <= 0:
    raise SystemExit(f"backup must be a non-empty regular file: {real_backup}")
if expected_size > 0 and st_bk.st_size != expected_size:
    raise SystemExit(f"backup size mismatch before restore: expected={expected_size}, actual={st_bk.st_size}")
if expected_ino > 0 and st_bk.st_ino != expected_ino:
    raise SystemExit(f"backup inode mismatch before restore: expected={expected_ino}, actual={st_bk.st_ino}")
if expected_dev > 0 and st_bk.st_dev != expected_dev:
    raise SystemExit(f"backup device mismatch before restore: expected={expected_dev}, actual={st_bk.st_dev}")

db_path = data_dir / db_relpath
# Reject any symlink component in db_path or its parents under data_dir.
cur = db_path
while True:
    if os.path.islink(str(cur)):
        raise SystemExit(f"db_path or parent is a symlink: {cur}")
    if os.path.abspath(str(cur)) == os.path.abspath(str(data_dir)):
        break
    if cur.parent == cur:
        break
    cur = cur.parent

db_parent = db_path.parent
db_parent.mkdir(parents=True, exist_ok=True)
real_db_parent = os.path.realpath(str(db_parent))
if os.path.commonpath([str(data_dir), real_db_parent]) != str(data_dir):
    raise SystemExit(f"db_path parent escapes data_dir: {real_db_parent}")
if os.path.realpath(str(db_path)) == str(real_backup):
    raise SystemExit("source backup and target db_path point to the same file")

evidence_dir = real_backups / f"rolled-back-{release_id}"
if os.path.lexists(str(evidence_dir)):
    raise SystemExit(f"evidence path already exists (including dangling symlink): {evidence_dir}")

if db_path.exists():
    st_live = os.lstat(db_path)
    if (st_live.st_dev, st_live.st_ino) == (st_bk.st_dev, st_bk.st_ino):
        raise SystemExit("source backup and live db_path share the same inode")
    orig_uid, orig_gid = st_live.st_uid, st_live.st_gid
else:
    st_par = os.lstat(db_parent)
    orig_uid, orig_gid = st_par.st_uid, st_par.st_gid

db_name = db_path.name
tmp_db = db_parent / f".{db_name}.restoring.{os.getpid()}"

# 1. Stream-copy backup -> tmp_db while computing sha256 BEFORE touching live DB!
h = hashlib.sha256()
try:
    with open(real_backup, "rb") as src_fh, open(tmp_db, "wb") as dst_fh:
        while True:
            chunk = src_fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
            dst_fh.write(chunk)
        dst_fh.flush()
        os.fsync(dst_fh.fileno())
    restoring_sha256 = h.hexdigest()
    st_bk_after = os.lstat(real_backup)
    if (st_bk_after.st_dev, st_bk_after.st_ino, st_bk_after.st_size) != (st_bk.st_dev, st_bk.st_ino, st_bk.st_size):
        raise RuntimeError("backup file mutated during copy")
    if expected_sha256 and restoring_sha256 != expected_sha256:
        raise RuntimeError(
            f"restoring sha256 mismatch: expected={expected_sha256}, actual={restoring_sha256}"
        )
    os.chmod(tmp_db, 0o600)
    os.chown(tmp_db, orig_uid, orig_gid)

    # Verify restored staging DB integrity + non-empty core tables BEFORE moving live DB.
    tmp_uri = f"file:{urllib.parse.quote(str(tmp_db), safe='/')}?mode=ro"
    conn = sqlite3.connect(tmp_uri, uri=True, timeout=30)
    try:
        conn.execute("PRAGMA query_only = ON;")
        rows = [str(r[0]) for r in conn.execute("PRAGMA quick_check;").fetchall()]
        tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        missing = [t for t in required_tables if t not in tables]
        if rows != ["ok"] or missing:
            raise RuntimeError(f"staging DB invalid: quick_check={rows!r}, missing={missing!r}")
        for tbl in required_tables:
            cnt = int(conn.execute(f"SELECT COUNT(*) FROM \"{tbl}\"").fetchone()[0] or 0)
            if cnt <= 0:
                raise RuntimeError(f"staging DB core table {tbl} is empty")
    finally:
        conn.close()
except Exception:
    tmp_db.unlink(missing_ok=True)
    raise

# 2. Only after sha256 & integrity pass: move live DB to evidence dir and promote tmp_db.
os.mkdir(evidence_dir)
moved_files = []
try:
    for name in (db_name, f"{db_name}-wal", f"{db_name}-shm"):
        src = db_parent / name
        if src.exists():
            os.replace(src, evidence_dir / name)
            moved_files.append(name)
    os.replace(tmp_db, db_path)
except Exception:
    tmp_db.unlink(missing_ok=True)
    for name in moved_files:
        ev = evidence_dir / name
        if ev.exists() and not (db_parent / name).exists():
            os.replace(ev, db_parent / name)
    try:
        evidence_dir.rmdir()
    except OSError:
        pass
    raise

# 3. Auto-GC rolled-back-* directories keeping at most `keep_rolled_back` newest.
candidates = []
for entry in real_backups.iterdir():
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

# 4. Final quick_check on live db_path
live_uri = f"file:{urllib.parse.quote(str(db_path), safe='/')}?mode=ro"
conn2 = sqlite3.connect(live_uri, uri=True, timeout=30)
try:
    conn2.execute("PRAGMA query_only = ON;")
    rows2 = [str(r[0]) for r in conn2.execute("PRAGMA quick_check;").fetchall()]
finally:
    conn2.close()
if rows2 != ["ok"]:
    raise SystemExit(f"post-restore PRAGMA quick_check failed: {rows2!r}")

print(json.dumps({
    "ok": True,
    "db_path": str(db_path),
    "restored_from": str(real_backup),
    "restored_sha256": restoring_sha256,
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
    expected_filename: str | None = None,
    required_tables: tuple[str, ...] = REQUIRED_NONEMPTY_TABLES,
) -> dict[str, Any]:
    """Local pure-Python equivalent of Step 2 backup verification (for unit tests)."""
    if os.path.islink(str(backup_path)):
        return {"ok": False, "error": f"backup must not be a symlink: {backup_path}"}
    root_real = os.path.realpath(str(backups_root))
    real_p = os.path.realpath(str(backup_path))
    if os.path.commonpath([root_real, real_p]) != root_real or real_p == root_real:
        return {"ok": False, "error": f"backup path escapes backups_root: {real_p}"}
    if expected_filename is not None and os.path.basename(real_p) != expected_filename:
        return {
            "ok": False,
            "error": f"backup filename mismatch: {os.path.basename(real_p)} != {expected_filename}",
        }
    try:
        st = os.lstat(real_p)
    except OSError as exc:
        return {"ok": False, "error": f"cannot stat backup: {exc}"}
    if not stat.S_ISREG(st.st_mode):
        return {"ok": False, "error": "backup is not a regular file"}
    if st.st_size <= 0:
        return {"ok": False, "error": "backup file is empty (0 bytes)"}

    digest = sha256_file(real_p)
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(
            sqlite_ro_uri(real_p, immutable=True), uri=True, timeout=30
        )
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
        table_counts: dict[str, int] = {}
        for tbl in required_tables:
            cnt = int(conn.execute(f'SELECT COUNT(*) FROM "{tbl}"').fetchone()[0] or 0)
            table_counts[tbl] = cnt
            if cnt <= 0:
                return {
                    "ok": False,
                    "rows": rows,
                    "table_counts": table_counts,
                    "error": f"core table {tbl} is empty (0 rows)",
                }
        return {
            "ok": True,
            "rows": rows,
            "real_path": real_p,
            "sha256": digest,
            "st_dev": st.st_dev,
            "st_ino": st.st_ino,
            "size_bytes": st.st_size,
            "tables_verified": sorted(required_tables),
            "table_counts": table_counts,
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
    expected_sha256: str | None = None,
    expected_dev: int | None = None,
    expected_ino: int | None = None,
    expected_size: int | None = None,
    keep_rolled_back: int = KEEP_ROLLED_BACK_DIRS,
    required_tables: tuple[str, ...] = REQUIRED_NONEMPTY_TABLES,
    chown_fn: Callable[[Path, int, int], None] = os.chown,
) -> dict[str, Any]:
    """Local pure-Python equivalent of Step 5 atomic DB restore against ``db/qsuite.db``."""
    if not SAFE_RELEASE_ID_RE.fullmatch(release_id) or ".." in release_id:
        raise ValueError(f"invalid release_id: {release_id!r}")

    real_data = Path(os.path.realpath(str(data_dir)))
    backups_dir = real_data / "backups"
    if os.path.islink(str(backups_dir)):
        raise ValueError(f"backups directory must not be a symlink: {backups_dir}")
    real_backups = Path(os.path.realpath(str(backups_dir)))

    if os.path.islink(str(backup_path)):
        raise ValueError(f"backup must not be a symlink: {backup_path}")
    real_backup = Path(os.path.realpath(str(backup_path)))
    if (
        os.path.commonpath([str(real_backups), str(real_backup)]) != str(real_backups)
        or real_backup == real_backups
    ):
        raise ValueError(f"backup path escapes backups directory: {real_backup}")

    st_bk = os.lstat(real_backup)
    if not stat.S_ISREG(st_bk.st_mode) or st_bk.st_size <= 0:
        raise ValueError(f"backup must be a non-empty regular file: {real_backup}")
    if expected_size is not None and st_bk.st_size != expected_size:
        raise RuntimeError(
            f"backup size mismatch: expected={expected_size}, actual={st_bk.st_size}"
        )
    if expected_ino is not None and st_bk.st_ino != expected_ino:
        raise RuntimeError(
            f"backup inode mismatch: expected={expected_ino}, actual={st_bk.st_ino}"
        )
    if expected_dev is not None and st_bk.st_dev != expected_dev:
        raise RuntimeError(
            f"backup device mismatch: expected={expected_dev}, actual={st_bk.st_dev}"
        )

    db_path = real_data / db_relpath
    if _has_symlink_component(real_data, db_path):
        raise ValueError(f"db_path or parent directory is a symlink: {db_path}")

    db_parent = db_path.parent
    db_parent.mkdir(parents=True, exist_ok=True)
    if os.path.commonpath([str(real_data), os.path.realpath(str(db_parent))]) != str(
        real_data
    ):
        raise ValueError(f"db_path parent escapes data_dir: {db_parent}")
    if os.path.realpath(str(db_path)) == str(real_backup):
        raise ValueError("source backup and target db_path point to the same file")

    evidence_dir = real_backups / f"rolled-back-{release_id}"
    if os.path.lexists(str(evidence_dir)):
        raise FileExistsError(
            f"evidence path already exists (including dangling symlink): {evidence_dir}"
        )

    if db_path.exists():
        st_live = os.lstat(db_path)
        if (st_live.st_dev, st_live.st_ino) == (st_bk.st_dev, st_bk.st_ino):
            raise ValueError("source backup and live db_path share the same inode")
        orig_uid, orig_gid = st_live.st_uid, st_live.st_gid
    else:
        st_par = os.lstat(db_parent)
        orig_uid, orig_gid = st_par.st_uid, st_par.st_gid

    db_name = db_path.name
    tmp_db = db_parent / f".{db_name}.restoring.{os.getpid()}"

    # 1. Copy & cryptographically verify BEFORE touching live DB.
    h = hashlib.sha256()
    try:
        with open(real_backup, "rb") as src_fh, open(tmp_db, "wb") as dst_fh:
            while True:
                chunk = src_fh.read(1024 * 1024)
                if not chunk:
                    break
                h.update(chunk)
                dst_fh.write(chunk)
            dst_fh.flush()
            os.fsync(dst_fh.fileno())
        restoring_sha256 = h.hexdigest()
        st_bk_after = os.lstat(real_backup)
        if (st_bk_after.st_dev, st_bk_after.st_ino, st_bk_after.st_size) != (
            st_bk.st_dev,
            st_bk.st_ino,
            st_bk.st_size,
        ):
            raise RuntimeError("backup file mutated during copy")
        if expected_sha256 is not None and restoring_sha256 != expected_sha256:
            raise RuntimeError(
                f"restoring sha256 mismatch: expected={expected_sha256}, actual={restoring_sha256}"
            )
        os.chmod(tmp_db, 0o600)
        chown_fn(tmp_db, orig_uid, orig_gid)

        conn_stage = sqlite3.connect(sqlite_ro_uri(tmp_db), uri=True, timeout=30)
        try:
            conn_stage.execute("PRAGMA query_only = ON;")
            rows_stage = [
                str(r[0]) for r in conn_stage.execute("PRAGMA quick_check;").fetchall()
            ]
            tables_stage = {
                str(r[0])
                for r in conn_stage.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            missing = [t for t in required_tables if t not in tables_stage]
            if rows_stage != ["ok"] or missing:
                raise RuntimeError(
                    f"staging DB invalid: quick_check={rows_stage!r}, missing={missing!r}"
                )
            for tbl in required_tables:
                cnt = int(
                    conn_stage.execute(f'SELECT COUNT(*) FROM "{tbl}"').fetchone()[0]
                    or 0
                )
                if cnt <= 0:
                    raise RuntimeError(f"staging DB core table {tbl} is empty")
        finally:
            conn_stage.close()
    except Exception:
        tmp_db.unlink(missing_ok=True)
        raise

    # 2. Move live DB to evidence_dir and atomically promote tmp_db.
    os.mkdir(evidence_dir)
    moved_files: list[str] = []
    try:
        for name in (db_name, f"{db_name}-wal", f"{db_name}-shm"):
            src = db_parent / name
            if src.exists():
                os.replace(src, evidence_dir / name)
                moved_files.append(name)
        os.replace(tmp_db, db_path)
    except Exception:
        tmp_db.unlink(missing_ok=True)
        for name in moved_files:
            ev = evidence_dir / name
            if ev.exists() and not (db_parent / name).exists():
                os.replace(ev, db_parent / name)
        try:
            evidence_dir.rmdir()
        except OSError:
            pass
        raise

    gc_result = gc_rolled_back_dirs(
        real_backups, keep=keep_rolled_back, protect={evidence_dir.name}
    )

    conn = sqlite3.connect(sqlite_ro_uri(db_path), uri=True, timeout=30)
    try:
        conn.execute("PRAGMA query_only = ON;")
        rows = [str(r[0]) for r in conn.execute("PRAGMA quick_check;").fetchall()]
    finally:
        conn.close()
    if rows != ["ok"]:
        raise RuntimeError(f"post-restore PRAGMA quick_check failed: {rows!r}")

    return {
        "ok": True,
        "db_path": str(db_path),
        "restored_from": str(real_backup),
        "restored_sha256": restoring_sha256,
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
    """Directly restore qsuited/worker tags to explicit baseline ``B`` when ``B->C`` failed."""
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
        raise RuntimeError(
            f"direct restore to baseline {restore_short} failed: {detail}"
        )
    return {
        "mode": "direct_restore_to_baseline",
        "stdout_tail": (proc.stdout or "").strip()[-300:],
    }


def _step1_preflight_remote(
    *,
    host: str,
    compose_dir: str,
    db_relpath: str,
    prev_short: str,
    target_short: str,
    prev_sha: str,
    target_sha: str,
    release_id: str,
    has_migration: bool,
    explicit_backup: str | None,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Pre-stop inspection of ledger, migration enforcement, registry blobs, db_path, evidence, and backup."""
    cfg = {
        "compose_dir": compose_dir,
        "db_relpath": db_relpath,
        "prev_short": prev_short,
        "target_short": target_short,
        "prev_sha": prev_sha,
        "target_sha": target_sha,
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
real_compose = Path(os.path.realpath(str(compose_dir)))
db_relpath = cfg["db_relpath"]
prev_short = cfg["prev_short"]
target_short = cfg["target_short"]
prev_sha_arg = cfg["prev_sha"]
target_sha_arg = cfg["target_sha"]
release_id = cfg["release_id"]
caller_has_migration = bool(cfg["has_migration"])
explicit_backup = cfg["explicit_backup"].strip()

# 1. Read release-history.jsonl
ledger_path = real_compose / "release-history.jsonl"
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

rollback_mode = "mismatch"
restore_sha = ""
resolved_target_short = target_short
resolved_target_sha = target_sha_arg
latest_short = ""
latest_prev_short = ""
sha_conflict_error = ""

if latest_succeeded is not None:
    latest_target_sha = str(latest_succeeded.get("target_sha") or "").lower()
    latest_short = str(latest_succeeded.get("short_sha") or latest_target_sha[:12]).lower()
    latest_prev_sha = str(latest_succeeded.get("prev_sha") or "").lower()
    latest_prev_short = latest_prev_sha[:12] if latest_prev_sha else ""
    if latest_target_sha and latest_short and latest_target_sha[:12] != latest_short:
        sha_conflict_error = f"ledger latest succeeded target_sha ({latest_target_sha[:12]}) != short_sha ({latest_short})"
    elif (target_short and latest_short == target_short and latest_prev_short == prev_short) or (
        not target_short and latest_prev_short == prev_short
    ):
        rollback_mode = "ledger_rollback_from_target"
        restore_sha = latest_prev_sha
        resolved_target_short = latest_short
        resolved_target_sha = latest_target_sha
    elif latest_short == prev_short:
        rollback_mode = "direct_restore_to_baseline"
        restore_sha = latest_target_sha

if prev_sha_arg and restore_sha and restore_sha.lower() != prev_sha_arg.lower():
    sha_conflict_error = f"prev_sha argument ({prev_sha_arg}) conflicts with ledger restore_sha ({restore_sha})"

# Inspect ALL ledger entries matching target C (prev=B -> target=C), BOTH succeeded AND failed!
matching_target_entries = []
for entry in entries:
    e_tsha = str(entry.get("target_sha") or "").lower()
    e_short = str(entry.get("short_sha") or e_tsha[:12]).lower()
    e_prev = str(entry.get("prev_sha") or "").lower()[:12]
    if e_prev == prev_short and (
        (resolved_target_short and e_short == resolved_target_short)
        or (not resolved_target_short and entry is latest_succeeded)
    ):
        matching_target_entries.append(entry)

latest_target_entry = matching_target_entries[-1] if matching_target_entries else None
if latest_target_entry is not None:
    lt_sha = str(latest_target_entry.get("target_sha") or "").lower()
    lt_short = str(latest_target_entry.get("short_sha") or lt_sha[:12]).lower()
    if lt_sha and lt_short and lt_sha[:12] != lt_short:
        sha_conflict_error = f"target ledger entry target_sha ({lt_sha[:12]}) != short_sha ({lt_short})"
    if target_sha_arg and lt_sha and lt_sha != target_sha_arg.lower():
        sha_conflict_error = f"target_sha argument ({target_sha_arg}) conflicts with ledger target_sha ({lt_sha})"
    if not resolved_target_short:
        resolved_target_short = lt_short

ledger_has_migration = any(bool(e.get("has_migration")) for e in matching_target_entries)
effective_has_migration = caller_has_migration or ledger_has_migration

# 2. Verify private registry manifest + EXACT blob byte sizes for BOTH qsuite and qsuite-worker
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
    config = doc.get("config")
    if not isinstance(config, dict) or "digest" not in config or "size" not in config:
        raise RuntimeError(f"{repo}:{tag} manifest missing config digest/size")
    for item in [config, *(doc.get("layers") or [])]:
        d = item["digest"]
        expected = int(item["size"])
        breq = urllib.request.Request(f"{base}/blobs/{d}", headers={"Range": "bytes=0-0"})
        with opener.open(breq, timeout=5) as bresp:
            cr = bresp.headers.get("Content-Range", "")
            actual = int(cr.split("/")[-1]) if "/" in cr else int(bresp.headers.get("Content-Length", "0"))
            body = bresp.read()
            if expected > 0 and (len(body) != 1 or actual != expected):
                raise RuntimeError(f"{repo}:{tag} blob {d} size mismatch (expected={expected}, actual={actual}, read={len(body)})")

for repo in ("qsuite", "qsuite-worker"):
    try:
        check_repo_tag(repo, prev_short)
    except Exception as exc:
        registry_ok = False
        registry_errors.append(f"{repo}:{prev_short}: {exc}")

# 3. Validate db_path containment & symlink safety under real_compose
db_path = real_compose / db_relpath
db_path_error = ""
cur = db_path
while True:
    if os.path.islink(str(cur)):
        db_path_error = f"db_path or parent directory is a symlink: {cur}"
        break
    if os.path.abspath(str(cur)) == os.path.abspath(str(real_compose)):
        break
    if cur.parent == cur:
        break
    cur = cur.parent
if not db_path_error:
    real_db_parent = os.path.realpath(str(db_path.parent))
    try:
        if os.path.commonpath([str(real_compose), real_db_parent]) != str(real_compose):
            db_path_error = f"db_path parent escapes compose_dir: {real_db_parent}"
    except ValueError:
        db_path_error = f"db_path parent escapes compose_dir: {real_db_parent}"

# 4. Evidence non-clobber check (os.path.lexists catches dangling symlinks too!)
backups_dir = real_compose / "backups"
backups_is_symlink = os.path.islink(str(backups_dir))
allowed_backups_root = os.path.realpath(str(backups_dir)) if backups_dir.exists() else os.path.normpath(str(backups_dir))
evidence_dir = backups_dir / f"rolled-back-{release_id}"
evidence_lexists = os.path.lexists(str(evidence_dir))

# 5. Strict backup identity binding (when effective_has_migration is True)
backup_path = ""
backup_real_path = ""
expected_backup_name = ""
backup_exists = False
backup_is_reg = False
backup_contained = False
backup_size = 0
backup_dev = 0
backup_ino = 0
backup_error = ""

if effective_has_migration:
    if backups_is_symlink:
        backup_error = f"backups directory must not be a symlink: {backups_dir}"
    elif not resolved_target_short:
        backup_error = "cannot determine failed target_short for canonical backup binding"
    else:
        expected_backup_name = f"pre-release-{prev_short}-to-{resolved_target_short}.db"
        ledger_bk = None
        if latest_target_entry is not None:
            raw_bk = latest_target_entry.get("pre_migration_backup")
            ledger_bk = str(raw_bk).strip() if raw_bk else ""
            if not ledger_bk:
                # Ledger explicitly recorded target C without a pre_migration_backup -> NEVER pick stale file on disk!
                backup_error = (
                    f"ledger entry for {resolved_target_short} has missing/null pre_migration_backup; "
                    "refusing to pick up unverified file on disk"
                )

        if not backup_error:
            if explicit_backup:
                backup_path = explicit_backup
                if ledger_bk and os.path.normpath(explicit_backup) != os.path.normpath(ledger_bk):
                    backup_error = (
                        f"explicit backup ({explicit_backup}) conflicts with ledger pre_migration_backup ({ledger_bk})"
                    )
            elif ledger_bk:
                backup_path = ledger_bk
            else:
                backup_path = str(backups_dir / expected_backup_name)

        if backup_path and not backup_error:
            if os.path.islink(backup_path):
                backup_error = f"backup must not be a symlink: {backup_path}"
            elif os.path.basename(backup_path) != expected_backup_name:
                backup_error = (
                    f"backup filename ({os.path.basename(backup_path)}) does not match "
                    f"required canonical name {expected_backup_name}"
                )
            else:
                real_p = os.path.realpath(backup_path)
                backup_real_path = real_p
                canonical_real = os.path.join(allowed_backups_root, expected_backup_name)
                try:
                    contained = (
                        os.path.commonpath([allowed_backups_root, real_p]) == allowed_backups_root
                        and real_p == canonical_real
                    )
                except ValueError:
                    contained = False
                backup_contained = contained
                if not contained:
                    backup_error = (
                        f"backup resolved path ({real_p}) does not match canonical backup {canonical_real}"
                    )
                elif os.path.lexists(real_p):
                    if os.path.islink(real_p):
                        backup_error = f"backup resolved to symlink: {real_p}"
                    else:
                        st = os.lstat(real_p)
                        backup_exists = True
                        backup_is_reg = stat.S_ISREG(st.st_mode)
                        backup_size = st.st_size
                        backup_dev = st.st_dev
                        backup_ino = st.st_ino
                        if not backup_is_reg:
                            backup_error = f"backup is not a regular file: {real_p}"
                        elif backup_size <= 0:
                            backup_error = f"backup file is empty (0 bytes): {real_p}"
                        elif os.path.realpath(str(db_path)) == real_p:
                            backup_error = "backup path and target db_path point to the same file"
                        elif db_path.exists():
                            st_db = os.lstat(db_path)
                            if (st_db.st_dev, st_db.st_ino) == (st.st_dev, st.st_ino):
                                backup_error = "backup and target db_path share the same inode"
                else:
                    backup_error = f"pre-migration backup not found: {backup_path}"

# 6. Measure live db/qsuite.db{,-wal,-shm} and /data free bytes
live_db_size = 0
for suffix in ("", "-wal", "-shm"):
    p = Path(f"{db_path}{suffix}")
    if p.is_file() and not p.is_symlink():
        live_db_size += p.stat().st_size

disk_root = "/data" if os.path.exists("/data") else str(real_compose)
free_bytes = shutil.disk_usage(disk_root).free

print(json.dumps({
    "rollback_mode": rollback_mode,
    "restore_sha": restore_sha,
    "resolved_target_short": resolved_target_short,
    "resolved_target_sha": resolved_target_sha,
    "latest_succeeded_short": latest_short,
    "latest_succeeded_prev_short": latest_prev_short,
    "sha_conflict_error": sha_conflict_error,
    "ledger_has_migration": ledger_has_migration,
    "effective_has_migration": effective_has_migration,
    "registry_ok": registry_ok,
    "registry_errors": registry_errors,
    "db_path": str(db_path),
    "db_path_error": db_path_error,
    "allowed_backups_root": allowed_backups_root,
    "evidence_dir": str(evidence_dir),
    "evidence_lexists": evidence_lexists,
    "expected_backup_name": expected_backup_name,
    "backup_path": backup_path,
    "backup_real_path": backup_real_path,
    "backup_exists": backup_exists,
    "backup_is_reg": backup_is_reg,
    "backup_contained": backup_contained,
    "backup_size_bytes": backup_size,
    "backup_dev": backup_dev,
    "backup_ino": backup_ino,
    "backup_error": backup_error,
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


def _step3_recheck_disk_and_backup(
    *,
    host: str,
    compose_dir: str,
    db_relpath: str,
    backup_real_path: str,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Fresh pre-stop disk, DB size, and backup identity check right before stopping ``qsuited``."""
    cfg = {
        "compose_dir": compose_dir,
        "db_relpath": db_relpath,
        "backup_real_path": backup_real_path,
    }
    cfg_b64 = base64.b64encode(json.dumps(cfg).encode("utf-8")).decode("ascii")
    remote_py = r"""
import base64, json, os, shutil, stat, sys
from pathlib import Path

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(os.path.realpath(cfg["compose_dir"]))
db_path = compose_dir / cfg["db_relpath"]
bk_path = Path(cfg["backup_real_path"])

backup_size = 0
backup_dev = 0
backup_ino = 0
backup_is_symlink = os.path.islink(str(bk_path))
if not backup_is_symlink and bk_path.exists():
    st = os.lstat(bk_path)
    if stat.S_ISREG(st.st_mode):
        backup_size = st.st_size
        backup_dev = st.st_dev
        backup_ino = st.st_ino

live_db_size = 0
for suffix in ("", "-wal", "-shm"):
    p = Path(f"{db_path}{suffix}")
    if p.is_file() and not p.is_symlink():
        live_db_size += p.stat().st_size

disk_root = "/data" if os.path.exists("/data") else str(compose_dir)
free_bytes = shutil.disk_usage(disk_root).free
print(json.dumps({
    "backup_size_bytes": backup_size,
    "backup_dev": backup_dev,
    "backup_ino": backup_ino,
    "backup_is_symlink": backup_is_symlink,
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


def _halted(
    *,
    path: str,
    step: int,
    reason: str,
    steps: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "status": "halted",
        "path": path,
        "halted_at_step": step,
        "reason": reason,
        "qsuited_stopped": False,
        "steps": steps,
    }


def rollback_release(
    *,
    host: str = DEFAULT_SSH_HOST,
    compose_dir: str = DEFAULT_COMPOSE_DIR,
    db_path: str | None = None,
    prev_short: str,
    target_short: str = "",
    prev_sha: str | None = None,
    target_sha: str | None = None,
    prev_build_id: str | None = None,
    has_migration: bool = False,
    release_id: str | None = None,
    backup_path: str | None = None,
    health_timeout: int = DEFAULT_HEALTH_TIMEOUT,
    keep_rolled_back: int = KEEP_ROLLED_BACK_DIRS,
    repo_root: Path = REPO_ROOT,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Execute deterministic Path A (no migration) or Path B (7-step migration) rollback.

    ALL pre-stop validation and preflight failures uniformly return ``status="halted"``
    with ``qsuited_stopped=False``.
    """
    initial_path = (
        "migration_7step_restore" if has_migration else "no_migration_fast_rollback"
    )
    steps: list[dict[str, Any]] = []

    try:
        (
            norm_prev,
            norm_target,
            norm_prev_sha,
            norm_target_sha,
            expected_build_id,
            rid,
            db_relpath,
        ) = validate_rollback_args(
            prev_short=prev_short,
            target_short=target_short,
            prev_sha=prev_sha,
            target_sha=target_sha,
            prev_build_id=prev_build_id,
            health_timeout=health_timeout,
            keep_rolled_back=keep_rolled_back,
            release_id=release_id,
            compose_dir=compose_dir,
            db_path=db_path,
        )
    except ValueError as exc:
        steps.append({"step": 0, "name": "validate_args", "ok": False, "reason": str(exc)})
        return _halted(path=initial_path, step=0, reason=str(exc), steps=steps)

    # Step 1: Pre-stop full triple & integrity preflight
    pre = _step1_preflight_remote(
        host=host,
        compose_dir=compose_dir,
        db_relpath=db_relpath,
        prev_short=norm_prev,
        target_short=norm_target,
        prev_sha=norm_prev_sha,
        target_sha=norm_target_sha,
        release_id=rid,
        has_migration=has_migration,
        explicit_backup=backup_path,
        runner=runner,
    )

    # Mandatory migration enforcement: if ledger marks C has_migration=true (succeeded OR failed),
    # force Path B even if caller omitted --has-migration.
    effective_has_migration = bool(has_migration) or bool(
        pre.get("effective_has_migration") or pre.get("ledger_has_migration")
    )
    path_label = (
        "migration_7step_restore"
        if effective_has_migration
        else "no_migration_fast_rollback"
    )

    if pre.get("sha_conflict_error"):
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return _halted(
            path=path_label, step=1, reason=str(pre["sha_conflict_error"]), steps=steps
        )

    rollback_mode = str(pre.get("rollback_mode") or "mismatch")
    if rollback_mode not in {"ledger_rollback_from_target", "direct_restore_to_baseline"}:
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return _halted(
            path=path_label,
            step=1,
            reason=(
                f"ledger target mismatch: expected restore={norm_prev} (from target={norm_target or '*'}), "
                f"but latest succeeded is {pre.get('latest_succeeded_short')!r} "
                f"(prev={pre.get('latest_succeeded_prev_short')!r}); refusing to roll back wrong version"
            ),
            steps=steps,
        )

    if not pre.get("registry_ok", False):
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return _halted(
            path=path_label,
            step=1,
            reason=f"registry verification failed for {norm_prev}: {pre.get('registry_errors')}",
            steps=steps,
        )

    if pre.get("db_path_error"):
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return _halted(
            path=path_label, step=1, reason=str(pre["db_path_error"]), steps=steps
        )

    # -------------------------------------------------------------------------
    # Path A: No migration (confirmed by BOTH caller and ledger)
    # -------------------------------------------------------------------------
    if not effective_has_migration:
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
                failed_target_short=str(pre.get("resolved_target_short") or norm_target),
                has_migration=False,
                backup_path=None,
                health_timeout=health_timeout,
                runner=runner,
            )
        steps.append(
            {"step": 2, "name": "switch_to_prev_image", "ok": True, "detail": switch_out}
        )

        health_doc = _verify_live_build_id(host, expected_build_id, runner=runner)
        steps.append(
            {"step": 3, "name": "verify_prev_build_id", "ok": True, "health": health_doc}
        )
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
    if pre.get("evidence_lexists", False):
        steps.append({"step": 1, "name": "locate_backup", "ok": False, "detail": pre})
        return _halted(
            path=path_label,
            step=1,
            reason=f"evidence path already exists (including dangling symlink): {pre.get('evidence_dir')}",
            steps=steps,
        )

    if (
        pre.get("backup_error")
        or not pre.get("backup_exists")
        or not pre.get("backup_contained")
        or not pre.get("backup_is_reg")
        or int(pre.get("backup_size_bytes") or 0) <= 0
    ):
        steps.append({"step": 1, "name": "locate_backup", "ok": False, "detail": pre})
        return _halted(
            path=path_label,
            step=1,
            reason=str(pre.get("backup_error") or f"invalid backup: {pre.get('backup_path')}"),
            steps=steps,
        )

    allowed_backups_root = str(pre["allowed_backups_root"])
    backup_real_path = str(pre["backup_real_path"])
    expected_backup_name = str(pre["expected_backup_name"])
    expected_backup_size = int(pre["backup_size_bytes"])
    prev_image = f"127.0.0.1:5000/qsuite:{norm_prev}"

    steps.append(
        {
            "step": 1,
            "name": "locate_backup",
            "ok": True,
            "rollback_mode": rollback_mode,
            "forced_migration_from_ledger": (not has_migration) and effective_has_migration,
            "backup_real_path": backup_real_path,
            "backup_size_bytes": expected_backup_size,
        }
    )

    # Step 2: Pre-stop read-only container PRAGMA quick_check + non-empty core tables + sha256
    qc_b64 = base64.b64encode(CONTAINER_QUICK_CHECK_PY.encode("utf-8")).decode("ascii")
    req_tables_csv = ",".join(REQUIRED_NONEMPTY_TABLES)
    step2_cmd = (
        f"docker run --rm -v {shlex.quote(allowed_backups_root)}:/backups:ro "
        f"--entrypoint python3 {shlex.quote(prev_image)} "
        f"-c \"import base64; exec(base64.b64decode('{qc_b64}').decode())\" "
        f"/backups {shlex.quote(expected_backup_name)} {expected_backup_size} {shlex.quote(req_tables_csv)}"
    )
    qc_proc = _ssh_exec(host, step2_cmd, runner=runner)
    qc_ok = False
    qc_doc: dict[str, Any] = {}
    qc_detail: Any = (qc_proc.stderr or qc_proc.stdout).strip()
    if qc_proc.returncode == 0:
        try:
            parsed = json.loads(qc_proc.stdout)
            if isinstance(parsed, dict):
                qc_doc = parsed
                qc_ok = bool(parsed.get("ok")) and bool(parsed.get("sha256"))
                qc_detail = parsed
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
        return _halted(
            path=path_label,
            step=2,
            reason=f"pre-stop backup verification failed (qsuited left running): {qc_detail}",
            steps=steps,
        )

    verified_sha256 = str(qc_doc["sha256"])
    verified_dev = int(qc_doc.get("st_dev") or pre.get("backup_dev") or 0)
    verified_ino = int(qc_doc.get("st_ino") or pre.get("backup_ino") or 0)
    verified_size = int(qc_doc.get("size_bytes") or expected_backup_size)
    steps.append(
        {
            "step": 2,
            "name": "verify_backup_pre_stop",
            "ok": True,
            "image": prev_image,
            "sha256": verified_sha256,
            "detail": qc_detail,
        }
    )

    # Step 3: Fresh pre-stop /data disk space check + backup identity re-check BEFORE stop
    disk_recheck = _step3_recheck_disk_and_backup(
        host=host,
        compose_dir=compose_dir,
        db_relpath=db_relpath,
        backup_real_path=backup_real_path,
        runner=runner,
    )
    recheck_size = int(disk_recheck.get("backup_size_bytes") or 0)
    recheck_dev = int(disk_recheck.get("backup_dev") or 0)
    recheck_ino = int(disk_recheck.get("backup_ino") or 0)
    if (
        disk_recheck.get("backup_is_symlink")
        or recheck_size != verified_size
        or (verified_ino > 0 and recheck_ino > 0 and recheck_ino != verified_ino)
        or (verified_dev > 0 and recheck_dev > 0 and recheck_dev != verified_dev)
    ):
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": disk_recheck})
        return _halted(
            path=path_label,
            step=3,
            reason=(
                "backup identity (dev/ino/size/symlink) changed after pre-stop verification; "
                "halting before stopping qsuited"
            ),
            steps=steps,
        )

    live_db_size = int(disk_recheck.get("live_db_size_bytes") or 0)
    db_size = max(recheck_size, live_db_size)
    required_bytes = math.ceil(db_size * DISK_SAFETY_MULTIPLIER)
    free_bytes = int(disk_recheck.get("free_bytes") or 0)
    if recheck_size <= 0 or free_bytes < required_bytes:
        detail = {
            "free_bytes": free_bytes,
            "live_db_size_bytes": live_db_size,
            "backup_size_bytes": recheck_size,
            "db_size_bytes": db_size,
            "required_bytes": required_bytes,
            "multiplier": DISK_SAFETY_MULTIPLIER,
        }
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": detail})
        return _halted(
            path=path_label,
            step=3,
            reason=(
                f"insufficient /data free space (free={free_bytes} < required={required_bytes} "
                f"= 1.5 * max(db={live_db_size}, backup={recheck_size})); qsuited left running"
            ),
            steps=steps,
        )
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

    # Step 5: One-shot container atomic restore cryptographically bound to Step 2 sha256
    restore_b64 = base64.b64encode(CONTAINER_RESTORE_PY.encode("utf-8")).decode("ascii")
    step5_cmd = (
        f"docker run --rm -v {shlex.quote(compose_dir)}:/data/qsuite "
        f"--entrypoint python3 {shlex.quote(prev_image)} "
        f"-c \"import base64; exec(base64.b64decode('{restore_b64}').decode())\" "
        f"/data/qsuite {shlex.quote(db_relpath)} {shlex.quote(expected_backup_name)} "
        f"{shlex.quote(rid)} {keep_rolled_back} {shlex.quote(verified_sha256)} "
        f"{verified_dev} {verified_ino} {verified_size} {shlex.quote(req_tables_csv)}"
    )
    restore_proc = _ssh_exec(host, step5_cmd, runner=runner)
    if restore_proc.returncode != 0:
        detail = (restore_proc.stderr or restore_proc.stdout).strip()
        steps.append(
            {"step": 5, "name": "container_restore_db", "ok": False, "detail": detail}
        )
        raise RuntimeError(f"step 5 container DB restore failed: {detail}")
    restore_doc = json.loads(restore_proc.stdout)
    steps.append(
        {"step": 5, "name": "container_restore_db", "ok": True, "detail": restore_doc}
    )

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
            failed_target_short=str(pre.get("resolved_target_short") or norm_target),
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
        "verified_sha256": verified_sha256,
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
    parser.add_argument("--prev-sha", default=None, help="Optional full SHA of B for strict consistency check")
    parser.add_argument("--target-sha", default=None, help="Optional full SHA of C for strict consistency check")
    parser.add_argument(
        "--prev-build-id",
        default=None,
        help="Expected previous build_id (must match <prev-short>-linux-x86_64)",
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
            prev_sha=args.prev_sha,
            target_sha=args.target_sha,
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
