#!/usr/bin/env python3
"""Deterministic production rollback runner (fast image path & 7-step migration recovery).

Safety & integrity invariants:
- Default production SQLite path is ``<compose_dir>/db/qsuite.db`` (overridable via
  ``--db-path``, strictly confined inside ``<compose_dir>``, must be a regular file
  never a directory or symlink, and non-overlapping with the backup file).
- Full-SHA identity everywhere (40/64-char hex, zero 12-char prefix equality); checks
  ledger tail to refuse duplicate rollbacks that would overwrite post-recovery writes
  (``B-current``), and re-verifies ledger fingerprint before stopping so concurrent
  deployments (e.g. ``D``) halt cleanly without re-selecting versions.
- Authoritative migration enforcement: ledger ``has_migration=true`` or explicit
  ``--backup-path`` always forces Path B DB restore even if ``--has-migration`` or
  ``--target-short`` was omitted; missing/null ledger ``pre_migration_backup`` halts.
- Backup anti-tamper: rejects symlinks AND hardlink aliases (``st_nlink != 1``) AND
  earlier-backup inode collisions; locks ``(sha256, dev, ino, size)`` in Step 1 and
  enforces exact match across Step 2, Step 3, and Step 5 exclusive ``O_CREAT|O_EXCL|O_NOFOLLOW``
  restore staging.
- Pre-stop dual-repo checks verify non-empty ``layers``, ``size > 0``, bidirectional
  ``Content-Range`` byte equality, and local Docker engine presence for BOTH
  ``qsuite:<B>`` and ``qsuite-worker:<B>``.
- Unified pre-stop contract: EVERY failure before Step 4 (including argparse errors,
  SSH non-zero exit/timeout, bad JSON, or preflight mismatch) returns structured JSON
  with ``status="halted"`` and ``stopped_service=false`` (exit code 2).
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
import re
import secrets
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


class _PreStopHaltError(Exception):
    """Internal exception raised for pre-stop SSH/JSON/CLI failures."""

    def __init__(self, step: int, reason: str) -> None:
        super().__init__(reason)
        self.step = step
        self.reason = reason


class _HaltingArgumentParser(argparse.ArgumentParser):
    """ArgumentParser that converts CLI parse errors into structured halted JSON."""

    def error(self, message: str) -> None:  # type: ignore[override]
        raise _PreStopHaltError(0, f"invalid CLI arguments: {message}")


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
    """Verify manifest existence, non-empty layers, size > 0, and exact byte size of every blob."""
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

    layers = doc.get("layers")
    if not isinstance(layers, list) or len(layers) == 0:
        raise RuntimeError(f"{repo}:{tag} manifest missing non-empty layers list")

    checked_blobs = 0
    for item in [config, *layers]:
        if not isinstance(item, dict) or "digest" not in item or "size" not in item:
            raise RuntimeError(f"{repo}:{tag} manifest contains malformed blob descriptor")
        blob_digest = str(item["digest"])
        expected = int(item["size"])
        if expected <= 0:
            raise RuntimeError(
                f"{repo}:{tag} blob {blob_digest} declares non-positive size={expected}"
            )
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
            if len(body) != 1 or actual != expected:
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
# Verifies exact Step 1 locked (sha256, dev, ino, size), no symlinks, no hardlink aliases
# (st_nlink == 1), PRAGMA quick_check == ok, and non-empty core tables.
CONTAINER_QUICK_CHECK_PY = r"""
import hashlib, json, os, sqlite3, stat, sys, urllib.parse

backups_root = os.path.realpath(sys.argv[1])
expected_name = sys.argv[2]
expected_sha256 = sys.argv[3]
expected_dev = int(sys.argv[4])
expected_ino = int(sys.argv[5])
expected_size = int(sys.argv[6])
required_tables = [t for t in sys.argv[7].split(",") if t]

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
if st.st_nlink != 1:
    print(json.dumps({"ok": False, "error": f"backup has hardlink aliases (st_nlink={st.st_nlink})"}))
    sys.exit(2)
if st.st_size <= 0:
    print(json.dumps({"ok": False, "error": "backup file is empty (0 bytes)"}))
    sys.exit(2)
if expected_size > 0 and st.st_size != expected_size:
    print(json.dumps({"ok": False, "error": f"backup size changed since step 1 (expected={expected_size}, actual={st.st_size})"}))
    sys.exit(2)
if expected_ino > 0 and st.st_ino != expected_ino:
    print(json.dumps({"ok": False, "error": f"backup inode changed since step 1 (expected={expected_ino}, actual={st.st_ino})"}))
    sys.exit(2)
if expected_dev > 0 and st.st_dev != expected_dev:
    print(json.dumps({"ok": False, "error": f"backup device changed since step 1 (expected={expected_dev}, actual={st.st_dev})"}))
    sys.exit(2)

h = hashlib.sha256()
with open(real_p, "rb") as fh:
    while True:
        chunk = fh.read(1024 * 1024)
        if not chunk:
            break
        h.update(chunk)
digest = h.hexdigest()
if expected_sha256 and digest != expected_sha256:
    print(json.dumps({"ok": False, "error": f"backup sha256 changed since step 1 (expected={expected_sha256}, actual={digest})"}))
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
    table_counts = {}
    for tbl in required_tables:
        cnt = int(conn.execute(f"SELECT COUNT(*) FROM \"{tbl}\"").fetchone()[0] or 0)
        table_counts[tbl] = cnt
        if cnt <= 0:
            print(json.dumps({"ok": False, "rows": rows, "table_counts": table_counts, "error": f"core table {tbl} is empty (0 rows)"}))
            sys.exit(2)
    st_after = os.lstat(real_p)
    if (st_after.st_dev, st_after.st_ino, st_after.st_size, st_after.st_nlink) != (st.st_dev, st.st_ino, st.st_size, 1):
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
# Enforces regular live DB, exclusive O_CREAT|O_EXCL|O_NOFOLLOW random temp file,
# restoring_sha256 == locked_sha256, and atomic live DB rollback on any post-move error.
CONTAINER_RESTORE_PY = r"""
import hashlib, json, os, secrets, shutil, sqlite3, stat, sys, urllib.parse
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
if st_bk.st_nlink != 1:
    raise SystemExit(f"backup has hardlink aliases (st_nlink={st_bk.st_nlink})")
if expected_size > 0 and st_bk.st_size != expected_size:
    raise SystemExit(f"backup size mismatch before restore: expected={expected_size}, actual={st_bk.st_size}")
if expected_ino > 0 and st_bk.st_ino != expected_ino:
    raise SystemExit(f"backup inode mismatch before restore: expected={expected_ino}, actual={st_bk.st_ino}")
if expected_dev > 0 and st_bk.st_dev != expected_dev:
    raise SystemExit(f"backup device mismatch before restore: expected={expected_dev}, actual={st_bk.st_dev}")

db_path = data_dir / db_relpath
cur = db_path
while True:
    if os.path.islink(str(cur)):
        raise SystemExit(f"db_path or parent is a symlink: {cur}")
    if os.path.abspath(str(cur)) == os.path.abspath(str(data_dir)):
        break
    if cur.parent == cur:
        break
    cur = cur.parent

if os.path.lexists(str(db_path)):
    st_live_check = os.lstat(str(db_path))
    if not stat.S_ISREG(st_live_check.st_mode):
        raise SystemExit(f"db_path must be a regular file (not dir/symlink/special): {db_path}")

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

live_dev_ino = None
if os.path.lexists(str(db_path)):
    st_live = os.lstat(db_path)
    live_dev_ino = (st_live.st_dev, st_live.st_ino)
    if live_dev_ino == (st_bk.st_dev, st_bk.st_ino):
        raise SystemExit("source backup and live db_path share the same inode")
    orig_uid, orig_gid = st_live.st_uid, st_live.st_gid
else:
    st_par = os.lstat(db_parent)
    orig_uid, orig_gid = st_par.st_uid, st_par.st_gid

db_name = db_path.name
for sidecar in (f"{db_name}-wal", f"{db_name}-shm"):
    sp = db_parent / sidecar
    if os.path.lexists(str(sp)):
        st_s = os.lstat(str(sp))
        if not stat.S_ISREG(st_s.st_mode):
            raise SystemExit(f"sidecar must be a regular file: {sp}")

# 1. Exclusively create unique staging file with O_CREAT|O_EXCL|O_NOFOLLOW BEFORE touching live DB.
tmp_db = db_parent / f".{db_name}.restoring.{os.getpid()}.{secrets.token_hex(12)}"
open_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
fd = os.open(str(tmp_db), open_flags, 0o600)
h = hashlib.sha256()
try:
    st_tmp = os.fstat(fd)
    if not stat.S_ISREG(st_tmp.st_mode):
        raise RuntimeError("staging temp file is not a regular file")
    if live_dev_ino is not None and (st_tmp.st_dev, st_tmp.st_ino) == live_dev_ino:
        raise RuntimeError("staging temp file collided with live db inode")
    if (st_tmp.st_dev, st_tmp.st_ino) == (st_bk.st_dev, st_bk.st_ino):
        raise RuntimeError("staging temp file collided with backup inode")
    with os.fdopen(fd, "wb") as dst_fh:
        fd = -1
        with open(real_backup, "rb") as src_fh:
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
    if (st_bk_after.st_dev, st_bk_after.st_ino, st_bk_after.st_size, st_bk_after.st_nlink) != (
        st_bk.st_dev, st_bk.st_ino, st_bk.st_size, 1
    ):
        raise RuntimeError("backup file mutated during copy")
    if expected_sha256 and restoring_sha256 != expected_sha256:
        raise RuntimeError(
            f"restoring sha256 mismatch: expected={expected_sha256}, actual={restoring_sha256}"
        )
    os.chmod(tmp_db, 0o600)
    os.chown(tmp_db, orig_uid, orig_gid)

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
    if fd >= 0:
        try:
            os.close(fd)
        except OSError:
            pass
    tmp_db.unlink(missing_ok=True)
    raise

# 2. Only after sha256 & integrity pass: move live DB to evidence dir and promote tmp_db.
os.mkdir(evidence_dir)
moved_files = []
try:
    for name in (db_name, f"{db_name}-wal", f"{db_name}-shm"):
        src = db_parent / name
        if os.path.lexists(str(src)):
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
    expected_sha256: str | None = None,
    expected_dev: int | None = None,
    expected_ino: int | None = None,
    expected_size: int | None = None,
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
    if st.st_nlink != 1:
        return {"ok": False, "error": f"backup has hardlink aliases (st_nlink={st.st_nlink})"}
    if st.st_size <= 0:
        return {"ok": False, "error": "backup file is empty (0 bytes)"}
    if expected_size is not None and st.st_size != expected_size:
        return {"ok": False, "error": f"backup size changed (expected={expected_size}, actual={st.st_size})"}
    if expected_ino is not None and st.st_ino != expected_ino:
        return {"ok": False, "error": f"backup inode changed (expected={expected_ino}, actual={st.st_ino})"}
    if expected_dev is not None and st.st_dev != expected_dev:
        return {"ok": False, "error": f"backup device changed (expected={expected_dev}, actual={st.st_dev})"}

    digest = sha256_file(real_p)
    if expected_sha256 is not None and digest != expected_sha256:
        return {"ok": False, "error": f"backup sha256 changed (expected={expected_sha256}, actual={digest})"}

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
    if st_bk.st_nlink != 1:
        raise ValueError(f"backup has hardlink aliases (st_nlink={st_bk.st_nlink})")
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
    if os.path.lexists(str(db_path)):
        st_live_check = os.lstat(str(db_path))
        if not stat.S_ISREG(st_live_check.st_mode):
            raise ValueError(
                f"db_path must be a regular file (not dir/symlink/special): {db_path}"
            )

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

    live_dev_ino: tuple[int, int] | None = None
    if os.path.lexists(str(db_path)):
        st_live = os.lstat(db_path)
        live_dev_ino = (st_live.st_dev, st_live.st_ino)
        if live_dev_ino == (st_bk.st_dev, st_bk.st_ino):
            raise ValueError("source backup and live db_path share the same inode")
        orig_uid, orig_gid = st_live.st_uid, st_live.st_gid
    else:
        st_par = os.lstat(db_parent)
        orig_uid, orig_gid = st_par.st_uid, st_par.st_gid

    db_name = db_path.name
    for sidecar in (f"{db_name}-wal", f"{db_name}-shm"):
        sp = db_parent / sidecar
        if os.path.lexists(str(sp)) and not stat.S_ISREG(os.lstat(str(sp)).st_mode):
            raise ValueError(f"sidecar must be a regular file: {sp}")

    # 1. Exclusively create unique temp file (O_CREAT|O_EXCL|O_NOFOLLOW) and hash BEFORE touching live DB.
    tmp_db = db_parent / f".{db_name}.restoring.{os.getpid()}.{secrets.token_hex(12)}"
    open_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(str(tmp_db), open_flags, 0o600)
    h = hashlib.sha256()
    try:
        st_tmp = os.fstat(fd)
        if not stat.S_ISREG(st_tmp.st_mode):
            raise RuntimeError("staging temp file is not a regular file")
        if live_dev_ino is not None and (st_tmp.st_dev, st_tmp.st_ino) == live_dev_ino:
            raise RuntimeError("staging temp file collided with live db inode")
        if (st_tmp.st_dev, st_tmp.st_ino) == (st_bk.st_dev, st_bk.st_ino):
            raise RuntimeError("staging temp file collided with backup inode")
        with os.fdopen(fd, "wb") as dst_fh:
            fd = -1
            with open(real_backup, "rb") as src_fh:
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
        if (
            st_bk_after.st_dev,
            st_bk_after.st_ino,
            st_bk_after.st_size,
            st_bk_after.st_nlink,
        ) != (st_bk.st_dev, st_bk.st_ino, st_bk.st_size, 1):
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
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        tmp_db.unlink(missing_ok=True)
        raise

    # 2. Move live DB to evidence_dir and atomically promote tmp_db.
    os.mkdir(evidence_dir)
    moved_files: list[str] = []
    try:
        for name in (db_name, f"{db_name}-wal", f"{db_name}-shm"):
            src = db_parent / name
            if os.path.lexists(str(src)):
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
    locked_target_sha: str,
    locked_build_id: str,
    locked_from_sha: str,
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
        "--rollback-target",
        locked_target_sha,
        "--rollback-build-id",
        locked_build_id,
    ]
    if locked_from_sha:
        cmd.extend(["--rollback-from", locked_from_sha])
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
    failed_target_sha: str,
    failed_target_short: str,
    has_migration: bool,
    backup_path: str | None,
    health_timeout: int,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Directly restore qsuited/worker tags to explicit baseline ``B`` and record rollback in ledger."""
    cfg = {
        "compose_dir": compose_dir,
        "restore_short": restore_short,
        "restore_sha": restore_sha,
        "restore_build_id": restore_build_id,
        "failed_target_sha": failed_target_sha,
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

# Record completed direct rollback in release-history.jsonl so duplicate retries halt cleanly!
python3 - "${CFG_B64}" <<'PY'
import base64, json, sys
from datetime import datetime, timezone
from pathlib import Path

c = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
ledger = Path(c["compose_dir"]) / "release-history.jsonl"
entry = {
    "deployed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "action": "rollback",
    "target_sha": c["restore_sha"],
    "short_sha": c["restore_short"],
    "build_id": c["restore_build_id"],
    "prev_sha": c["failed_target_sha"] or None,
    "full_image": False,
    "has_migration": bool(c["has_migration"]),
    "pre_migration_backup": c["backup_path"] or None,
    "ci_verified": False,
    "result": "succeeded",
}
with open(ledger, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
PY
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
    """Pre-stop full inspection of ledger tail, full-SHA integrity, registry + local Docker images,
    live DB regular-file check, evidence lexists, and backup sha256/hardlink/inode locking."""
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
import base64, hashlib, json, os, re, shutil, stat, subprocess, sys, urllib.error, urllib.request
from pathlib import Path

FULL_HEX_RE = re.compile(r"^[0-9a-f]{40}$|^[0-9a-f]{64}$")

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(cfg["compose_dir"])
real_compose = Path(os.path.realpath(str(compose_dir)))
db_relpath = cfg["db_relpath"]
prev_short = cfg["prev_short"]
target_short_arg = cfg["target_short"]
prev_sha_arg = cfg["prev_sha"].lower()
target_sha_arg = cfg["target_sha"].lower()
release_id = cfg["release_id"]
caller_has_migration = bool(cfg["has_migration"])
explicit_backup = cfg["explicit_backup"].strip()

# 1. Read release-history.jsonl + compute ledger fingerprint
ledger_path = real_compose / "release-history.jsonl"
ledger_raw = b""
entries = []
if ledger_path.is_file():
    ledger_raw = ledger_path.read_bytes()
    for line in ledger_raw.decode("utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
            if isinstance(doc, dict):
                entries.append(doc)
        except json.JSONDecodeError:
            continue

ledger_sha256 = hashlib.sha256(ledger_raw).hexdigest()
ledger_entry_count = len(entries)

# Validate internal SHA consistency helper
def validate_entry_shas(entry, label):
    tsha = str(entry.get("target_sha") or "").strip().lower()
    short = str(entry.get("short_sha") or "").strip().lower()
    psha = str(entry.get("prev_sha") or "").strip().lower()
    bid = str(entry.get("build_id") or "").strip()
    if not FULL_HEX_RE.fullmatch(tsha):
        return f"{label}: invalid or missing full target_sha ({tsha!r})"
    if short and short != tsha[:12]:
        return f"{label}: short_sha ({short}) does not match target_sha prefix ({tsha[:12]})"
    if bid and bid != f"{tsha[:12]}-linux-x86_64":
        return f"{label}: build_id ({bid}) conflicts with target_sha ({tsha[:12]})"
    if psha and not FULL_HEX_RE.fullmatch(psha):
        return f"{label}: invalid full prev_sha ({psha!r})"
    return ""

# Detect short-SHA prefix collisions across ledger entries
prefix_to_fulls = {}
for e in entries:
    for field in ("target_sha", "prev_sha"):
        v = str(e.get(field) or "").strip().lower()
        if FULL_HEX_RE.fullmatch(v):
            prefix_to_fulls.setdefault(v[:12], set()).add(v)

sha_conflict_error = ""
if not prev_sha_arg and len(prefix_to_fulls.get(prev_short, set())) > 1:
    sha_conflict_error = (
        f"ambiguous prev_short ({prev_short}) matches multiple full SHAs in ledger; pass full --prev-sha"
    )
if target_short_arg and not target_sha_arg and len(prefix_to_fulls.get(target_short_arg, set())) > 1:
    sha_conflict_error = (
        f"ambiguous target_short ({target_short_arg}) matches multiple full SHAs in ledger; pass full --target-sha"
    )

# Find latest succeeded entry & trailing entries after it
latest_succeeded_idx = -1
for idx in range(len(entries) - 1, -1, -1):
    if entries[idx].get("result") == "succeeded":
        latest_succeeded_idx = idx
        break

latest_succeeded = entries[latest_succeeded_idx] if latest_succeeded_idx >= 0 else None
trailing_entries = entries[latest_succeeded_idx + 1 :] if latest_succeeded_idx >= 0 else list(entries)

# Also probe live /api/health to detect already-recovered baseline when ledger has no failed tail
live_health_build_id = ""
try:
    opener_h = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener_h.open(urllib.request.Request("http://127.0.0.1:7878/api/health"), timeout=2) as hresp:
        hdoc = json.loads(hresp.read().decode("utf-8"))
        if isinstance(hdoc, dict) and hdoc.get("status") == "ok":
            live_health_build_id = str(hdoc.get("build_id") or "")
except Exception:
    pass

rollback_mode = "mismatch"
restore_sha = ""
resolved_target_short = target_short_arg
resolved_target_sha = target_sha_arg
latest_short = ""
latest_prev_short = ""
duplicate_rollback_error = ""
active_target_entry = None

if not sha_conflict_error and latest_succeeded is not None:
    err_ls = validate_entry_shas(latest_succeeded, "latest_succeeded")
    if err_ls:
        sha_conflict_error = err_ls
    else:
        ls_tsha = str(latest_succeeded.get("target_sha") or "").strip().lower()
        ls_short = ls_tsha[:12]
        ls_psha = str(latest_succeeded.get("prev_sha") or "").strip().lower()
        ls_action = str(latest_succeeded.get("action") or "deploy").strip().lower()
        latest_short = ls_short
        latest_prev_short = ls_psha[:12] if ls_psha else ""

        # Check trailing failed deploy entries after latest_succeeded
        trailing_failed_deploys = [
            e for e in trailing_entries
            if str(e.get("action") or "deploy").strip().lower() == "deploy"
            and e.get("result") == "failed"
        ]
        for idx_f, fe in enumerate(trailing_failed_deploys):
            err_fe = validate_entry_shas(fe, f"trailing_failed_deploy[{idx_f}]")
            if err_fe:
                sha_conflict_error = err_fe
                break

        if not sha_conflict_error:
            # Case 1: latest_succeeded is ALREADY B (either via rollback or original deploy)
            b_matches_ls = (
                (prev_sha_arg and ls_tsha == prev_sha_arg)
                or (not prev_sha_arg and ls_short == prev_short)
            )
            if b_matches_ls:
                if trailing_failed_deploys:
                    # There is an active un-recovered failed deploy after B!
                    distinct_failed_targets = {
                        str(e.get("target_sha") or "").strip().lower()
                        for e in trailing_failed_deploys
                    }
                    if len(distinct_failed_targets) > 1:
                        sha_conflict_error = "multiple conflicting failed deploys after baseline B in ledger"
                    else:
                        fe = trailing_failed_deploys[-1]
                        fe_tsha = str(fe.get("target_sha") or "").strip().lower()
                        fe_psha = str(fe.get("prev_sha") or "").strip().lower()
                        if fe_psha != ls_tsha:
                            sha_conflict_error = (
                                f"failed deploy prev_sha ({fe_psha}) does not match full baseline B target_sha ({ls_tsha})"
                            )
                        elif target_sha_arg and fe_tsha != target_sha_arg:
                            sha_conflict_error = (
                                f"caller target_sha ({target_sha_arg}) contradicts ledger failed deploy ({fe_tsha})"
                            )
                        elif target_short_arg and fe_tsha[:12] != target_short_arg:
                            sha_conflict_error = (
                                f"caller target_short ({target_short_arg}) contradicts ledger failed deploy ({fe_tsha[:12]})"
                            )
                        else:
                            rollback_mode = "direct_restore_to_baseline"
                            restore_sha = ls_tsha
                            resolved_target_sha = fe_tsha
                            resolved_target_short = fe_tsha[:12]
                            active_target_entry = fe
                elif ls_action == "rollback":
                    # Tail is ALREADY a completed rollback to B -> NEVER overwrite B-current!
                    duplicate_rollback_error = (
                        f"ledger tail is already a completed rollback to {ls_short}; refusing duplicate rollback"
                    )
                elif live_health_build_id == f"{ls_short}-linux-x86_64":
                    # No failed deploy C recorded AND production is ALREADY healthy on B!
                    duplicate_rollback_error = (
                        f"production is already healthy on target baseline {ls_short} with no pending failed deploy; "
                        "refusing duplicate rollback that could overwrite new writes"
                    )
                else:
                    # Unrecorded failed cutover while live service is NOT healthy on B
                    rollback_mode = "direct_restore_to_baseline"
                    restore_sha = ls_tsha
            else:
                # Case 2: latest_succeeded is C (deployed over B) -> ledger_rollback_from_target
                if trailing_failed_deploys:
                    # A newer deploy D was attempted after C -> ledger tail moved past C!
                    sha_conflict_error = (
                        "ledger has trailing failed deploy after latest succeeded release; refusing ambiguous rollback"
                    )
                elif not ls_psha:
                    sha_conflict_error = f"latest succeeded entry {ls_short} is missing prev_sha"
                else:
                    prev_matches = (
                        (prev_sha_arg and ls_psha == prev_sha_arg)
                        or (not prev_sha_arg and ls_psha[:12] == prev_short)
                    )
                    target_matches = (
                        (not target_sha_arg or ls_tsha == target_sha_arg)
                        and (not target_short_arg or ls_short == target_short_arg)
                    )
                    if prev_matches and target_matches:
                        # Also verify full-SHA chain link against prior succeeded entry for B if present
                        prior_b_shas = {
                            str(e.get("target_sha") or "").strip().lower()
                            for e in entries[:latest_succeeded_idx]
                            if e.get("result") == "succeeded"
                            and str(e.get("target_sha") or "").strip().lower()[:12] == prev_short
                        }
                        if prior_b_shas and ls_psha not in prior_b_shas:
                            sha_conflict_error = (
                                f"ledger prev_sha ({ls_psha}) does not match prior full SHA for {prev_short} ({sorted(prior_b_shas)})"
                            )
                        else:
                            rollback_mode = "ledger_rollback_from_target"
                            restore_sha = ls_psha
                            resolved_target_sha = ls_tsha
                            resolved_target_short = ls_short
                            active_target_entry = latest_succeeded

# Authoritative migration decision:
# True if caller passed --has-migration OR active ledger release has has_migration=true OR caller passed explicit --backup-path!
ledger_has_migration = bool(active_target_entry.get("has_migration")) if active_target_entry is not None else False
effective_has_migration = caller_has_migration or ledger_has_migration or bool(explicit_backup)

# 2. Strict dual-repo registry check (non-empty layers, size > 0, exact Content-Range) + local Docker image check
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
    layers = doc.get("layers")
    if not isinstance(layers, list) or len(layers) == 0:
        raise RuntimeError(f"{repo}:{tag} manifest missing non-empty layers list")
    for item in [config, *layers]:
        d = item["digest"]
        expected = int(item["size"])
        if expected <= 0:
            raise RuntimeError(f"{repo}:{tag} blob {d} declares non-positive size={expected}")
        breq = urllib.request.Request(f"{base}/blobs/{d}", headers={"Range": "bytes=0-0"})
        with opener.open(breq, timeout=5) as bresp:
            cr = bresp.headers.get("Content-Range", "")
            actual = int(cr.split("/")[-1]) if "/" in cr else int(bresp.headers.get("Content-Length", "0"))
            body = bresp.read()
            if len(body) != 1 or actual != expected:
                raise RuntimeError(f"{repo}:{tag} blob {d} size mismatch (expected={expected}, actual={actual}, read={len(body)})")

for repo in ("qsuite", "qsuite-worker"):
    try:
        check_repo_tag(repo, prev_short)
    except Exception as exc:
        registry_ok = False
        registry_errors.append(f"{repo}:{prev_short}: {exc}")

# Verify BOTH qsuite:<prev_short> and qsuite-worker:<prev_short> exist in local Docker engine before stopping!
docker_images_ok = True
docker_image_errors = []
for repo in ("qsuite", "qsuite-worker"):
    img = f"127.0.0.1:5000/{repo}:{prev_short}"
    dproc = subprocess.run(
        ["docker", "image", "inspect", img],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    if dproc.returncode != 0:
        docker_images_ok = False
        docker_image_errors.append(f"local docker image missing: {img}")

# 3. Validate db_path: no symlink component, confined in real_compose, and MUST be regular file (not dir/symlink!)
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
if not db_path_error and os.path.lexists(str(db_path)):
    st_live_db = os.lstat(str(db_path))
    if not stat.S_ISREG(st_live_db.st_mode):
        db_path_error = f"db_path must be a regular file (not directory/symlink/special): {db_path}"

# 4. Evidence non-clobber check (os.path.lexists catches dangling symlinks too!)
backups_dir = real_compose / "backups"
backups_is_symlink = os.path.islink(str(backups_dir))
allowed_backups_root = os.path.realpath(str(backups_dir)) if backups_dir.exists() else os.path.normpath(str(backups_dir))
evidence_dir = backups_dir / f"rolled-back-{release_id}"
evidence_lexists = os.path.lexists(str(evidence_dir))

# 5. Strict backup identity binding + hardlink ban + Step 1 sha256 locking
backup_path = ""
backup_real_path = ""
expected_backup_name = ""
backup_exists = False
backup_is_reg = False
backup_contained = False
backup_size = 0
backup_dev = 0
backup_ino = 0
backup_sha256 = ""
backup_error = ""

if effective_has_migration:
    if backups_is_symlink:
        backup_error = f"backups directory must not be a symlink: {backups_dir}"
    elif not resolved_target_short:
        backup_error = "cannot determine failed target_short for canonical backup binding"
    else:
        expected_backup_name = f"pre-release-{prev_short}-to-{resolved_target_short}.db"
        ledger_bk = None
        if active_target_entry is not None:
            raw_bk = active_target_entry.get("pre_migration_backup")
            ledger_bk = str(raw_bk).strip() if raw_bk else ""
            if not ledger_bk:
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
                        elif st.st_nlink != 1:
                            backup_error = f"backup file has hardlink aliases (st_nlink={st.st_nlink}); refusing possible alias of earlier backup"
                        elif backup_size <= 0:
                            backup_error = f"backup file is empty (0 bytes): {real_p}"
                        elif os.path.realpath(str(db_path)) == real_p:
                            backup_error = "backup path and target db_path point to the same file"
                        elif os.path.lexists(str(db_path)) and stat.S_ISREG(os.lstat(str(db_path)).st_mode):
                            st_db = os.lstat(str(db_path))
                            if (st_db.st_dev, st_db.st_ino) == (st.st_dev, st.st_ino):
                                backup_error = "backup and target db_path share the same inode"
                        if not backup_error:
                            # Check against earlier ledger backup paths for inode/path collision
                            for e in entries:
                                if e is active_target_entry:
                                    continue
                                eb = str(e.get("pre_migration_backup") or "").strip()
                                if not eb or os.path.normpath(eb) == os.path.normpath(real_p):
                                    continue
                                if os.path.lexists(eb):
                                    try:
                                        st_eb = os.lstat(eb)
                                        if (st_eb.st_dev, st_eb.st_ino) == (st.st_dev, st.st_ino):
                                            backup_error = f"backup shares inode with earlier ledger backup {eb}"
                                            break
                                    except OSError:
                                        pass
                        if not backup_error:
                            h = hashlib.sha256()
                            with open(real_p, "rb") as fh:
                                while True:
                                    chunk = fh.read(1024 * 1024)
                                    if not chunk:
                                        break
                                    h.update(chunk)
                            backup_sha256 = h.hexdigest()
                else:
                    backup_error = f"pre-migration backup not found: {backup_path}"

# 6. Measure live db/qsuite.db{,-wal,-shm} and /data free bytes
live_db_size = 0
for suffix in ("", "-wal", "-shm"):
    p = Path(f"{db_path}{suffix}")
    if os.path.lexists(str(p)):
        st_p = os.lstat(str(p))
        if stat.S_ISREG(st_p.st_mode):
            live_db_size += st_p.st_size

disk_root = "/data" if os.path.exists("/data") else str(real_compose)
free_bytes = shutil.disk_usage(disk_root).free

print(json.dumps({
    "ledger_sha256": ledger_sha256,
    "ledger_entry_count": ledger_entry_count,
    "rollback_mode": rollback_mode,
    "restore_sha": restore_sha,
    "resolved_target_short": resolved_target_short,
    "resolved_target_sha": resolved_target_sha,
    "latest_succeeded_short": latest_short,
    "latest_succeeded_prev_short": latest_prev_short,
    "sha_conflict_error": sha_conflict_error,
    "duplicate_rollback_error": duplicate_rollback_error,
    "ledger_has_migration": ledger_has_migration,
    "effective_has_migration": effective_has_migration,
    "registry_ok": registry_ok,
    "registry_errors": registry_errors,
    "docker_images_ok": docker_images_ok,
    "docker_image_errors": docker_image_errors,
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
    "backup_sha256": backup_sha256,
    "backup_error": backup_error,
    "live_db_size_bytes": live_db_size,
    "disk_root": disk_root,
    "free_bytes": free_bytes,
}))
"""
    try:
        proc = _ssh_exec(
            host,
            f"python3 - {shlex.quote(cfg_b64)}",
            input_text=remote_py,
            runner=runner,
        )
    except (subprocess.SubprocessError, OSError) as exc:
        raise _PreStopHaltError(1, f"step 1 preflight SSH error: {exc}") from exc
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip() or f"ssh exit {proc.returncode}"
        raise _PreStopHaltError(1, f"step 1 preflight SSH failed: {detail}")
    try:
        doc = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise _PreStopHaltError(1, f"step 1 preflight returned invalid JSON: {exc}") from exc
    if not isinstance(doc, dict):
        raise _PreStopHaltError(1, "step 1 preflight payload is not a JSON object")
    return doc


def _step3_recheck_before_stop(
    *,
    host: str,
    compose_dir: str,
    db_relpath: str,
    backup_real_path: str,
    evidence_dir: str,
    prev_short: str,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Fresh pre-stop check of ledger tail, evidence lexists, backup identity, local Docker images,
    live DB regular-file type, and /data disk space immediately before stopping ``qsuited``."""
    cfg = {
        "compose_dir": compose_dir,
        "db_relpath": db_relpath,
        "backup_real_path": backup_real_path,
        "evidence_dir": evidence_dir,
        "prev_short": prev_short,
    }
    cfg_b64 = base64.b64encode(json.dumps(cfg).encode("utf-8")).decode("ascii")
    remote_py = r"""
import base64, hashlib, json, os, shutil, stat, subprocess, sys
from pathlib import Path

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(os.path.realpath(cfg["compose_dir"]))
db_path = compose_dir / cfg["db_relpath"]
bk_path = Path(cfg["backup_real_path"])
evidence_dir = cfg["evidence_dir"]
prev_short = cfg["prev_short"]

ledger_path = compose_dir / "release-history.jsonl"
ledger_raw = ledger_path.read_bytes() if ledger_path.is_file() else b""
ledger_sha256 = hashlib.sha256(ledger_raw).hexdigest()

evidence_lexists = os.path.lexists(evidence_dir) if evidence_dir else False

backup_size = 0
backup_dev = 0
backup_ino = 0
backup_nlink = 0
backup_is_symlink = os.path.islink(str(bk_path)) if str(bk_path) else False
if str(bk_path) and not backup_is_symlink and os.path.lexists(str(bk_path)):
    st = os.lstat(bk_path)
    if stat.S_ISREG(st.st_mode):
        backup_size = st.st_size
        backup_dev = st.st_dev
        backup_ino = st.st_ino
        backup_nlink = st.st_nlink

db_is_regular = True
if os.path.lexists(str(db_path)):
    db_is_regular = stat.S_ISREG(os.lstat(str(db_path)).st_mode)

live_db_size = 0
for suffix in ("", "-wal", "-shm"):
    p = Path(f"{db_path}{suffix}")
    if os.path.lexists(str(p)):
        st_p = os.lstat(str(p))
        if stat.S_ISREG(st_p.st_mode):
            live_db_size += st_p.st_size

docker_images_ok = True
docker_image_errors = []
for repo in ("qsuite", "qsuite-worker"):
    img = f"127.0.0.1:5000/{repo}:{prev_short}"
    dproc = subprocess.run(["docker", "image", "inspect", img], capture_output=True, text=True, timeout=10, check=False)
    if dproc.returncode != 0:
        docker_images_ok = False
        docker_image_errors.append(f"local docker image missing: {img}")

disk_root = "/data" if os.path.exists("/data") else str(compose_dir)
free_bytes = shutil.disk_usage(disk_root).free
print(json.dumps({
    "ledger_sha256": ledger_sha256,
    "evidence_lexists": evidence_lexists,
    "backup_size_bytes": backup_size,
    "backup_dev": backup_dev,
    "backup_ino": backup_ino,
    "backup_nlink": backup_nlink,
    "backup_is_symlink": backup_is_symlink,
    "db_is_regular": db_is_regular,
    "docker_images_ok": docker_images_ok,
    "docker_image_errors": docker_image_errors,
    "live_db_size_bytes": live_db_size,
    "disk_root": disk_root,
    "free_bytes": free_bytes,
}))
"""
    try:
        proc = _ssh_exec(
            host,
            f"python3 - {shlex.quote(cfg_b64)} --step3-disk-check",
            input_text=remote_py,
            runner=runner,
        )
    except (subprocess.SubprocessError, OSError) as exc:
        raise _PreStopHaltError(3, f"step 3 pre-stop check SSH error: {exc}") from exc
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip() or f"ssh exit {proc.returncode}"
        raise _PreStopHaltError(3, f"step 3 pre-stop check SSH failed: {detail}")
    try:
        doc = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise _PreStopHaltError(3, f"step 3 pre-stop check returned invalid JSON: {exc}") from exc
    if not isinstance(doc, dict):
        raise _PreStopHaltError(3, "step 3 pre-stop check payload is not a JSON object")
    return doc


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
        "error": reason,
        "stopped_service": False,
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

    EVERY failure before Step 4 uniformly returns ``status="halted"``,
    ``stopped_service=False``, ``qsuited_stopped=False``.
    """
    initial_path = (
        "migration_7step_restore"
        if (has_migration or bool(backup_path))
        else "no_migration_fast_rollback"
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

    # Step 1: Pre-stop full triple, ledger tail, registry + local Docker & backup lock
    try:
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
    except _PreStopHaltError as exc:
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "reason": exc.reason})
        return _halted(path=initial_path, step=1, reason=exc.reason, steps=steps)

    effective_has_migration = (
        bool(has_migration)
        or bool(backup_path)
        or bool(pre.get("effective_has_migration"))
        or bool(pre.get("ledger_has_migration"))
    )
    path_label = (
        "migration_7step_restore"
        if effective_has_migration
        else "no_migration_fast_rollback"
    )

    if pre.get("duplicate_rollback_error"):
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return _halted(
            path=path_label, step=1, reason=str(pre["duplicate_rollback_error"]), steps=steps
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

    restore_full_sha = str(pre.get("restore_sha") or norm_prev_sha).strip().lower()
    if not FULL_HEX_SHA_RE.fullmatch(restore_full_sha) or restore_full_sha[:12] != norm_prev:
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return _halted(
            path=path_label,
            step=1,
            reason=f"cannot lock valid full restore SHA for {norm_prev} (got {restore_full_sha!r})",
            steps=steps,
        )

    resolved_target_full_sha = str(pre.get("resolved_target_sha") or norm_target_sha).strip().lower()
    resolved_target_short = str(pre.get("resolved_target_short") or norm_target).strip().lower()
    step1_ledger_sha256 = str(pre.get("ledger_sha256") or "")

    if not pre.get("registry_ok", False):
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return _halted(
            path=path_label,
            step=1,
            reason=f"registry verification failed for {norm_prev}: {pre.get('registry_errors')}",
            steps=steps,
        )

    if not pre.get("docker_images_ok", True):
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return _halted(
            path=path_label,
            step=1,
            reason=f"local docker engine missing required rollback images: {pre.get('docker_image_errors')}",
            steps=steps,
        )

    if pre.get("db_path_error"):
        steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
        return _halted(
            path=path_label, step=1, reason=str(pre["db_path_error"]), steps=steps
        )

    # -------------------------------------------------------------------------
    # Path A: No migration (confirmed by caller, ledger, and no explicit backup)
    # -------------------------------------------------------------------------
    if not effective_has_migration:
        steps.append(
            {
                "step": 1,
                "name": "preflight_triple_check",
                "ok": True,
                "rollback_mode": rollback_mode,
                "locked_restore_sha": restore_full_sha,
            }
        )
        if rollback_mode == "ledger_rollback_from_target":
            switch_out = _run_deploy_rollback(
                repo_root=repo_root,
                host=host,
                compose_dir=compose_dir,
                after_db_restore=False,
                health_timeout=health_timeout,
                locked_target_sha=restore_full_sha,
                locked_build_id=expected_build_id,
                locked_from_sha=resolved_target_full_sha,
                runner=runner,
            )
        else:
            switch_out = _run_direct_restore_to_baseline(
                host=host,
                compose_dir=compose_dir,
                restore_short=norm_prev,
                restore_sha=restore_full_sha,
                restore_build_id=expected_build_id,
                failed_target_sha=resolved_target_full_sha,
                failed_target_short=resolved_target_short,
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
            "prev_sha": restore_full_sha,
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
        or not pre.get("backup_sha256")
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
    evidence_dir_str = str(pre["evidence_dir"])
    step1_sha256 = str(pre["backup_sha256"])
    step1_dev = int(pre.get("backup_dev") or 0)
    step1_ino = int(pre.get("backup_ino") or 0)
    step1_size = int(pre["backup_size_bytes"])
    prev_image = f"127.0.0.1:5000/qsuite:{norm_prev}"

    steps.append(
        {
            "step": 1,
            "name": "locate_backup",
            "ok": True,
            "rollback_mode": rollback_mode,
            "locked_restore_sha": restore_full_sha,
            "forced_migration_from_ledger": (not has_migration) and effective_has_migration,
            "backup_real_path": backup_real_path,
            "backup_sha256": step1_sha256,
            "backup_size_bytes": step1_size,
        }
    )

    # Step 2: Pre-stop read-only container check asserting exact Step 1 (sha256, dev, ino, size)
    qc_b64 = base64.b64encode(CONTAINER_QUICK_CHECK_PY.encode("utf-8")).decode("ascii")
    req_tables_csv = ",".join(REQUIRED_NONEMPTY_TABLES)
    step2_cmd = (
        f"docker run --rm -v {shlex.quote(allowed_backups_root)}:/backups:ro "
        f"--entrypoint python3 {shlex.quote(prev_image)} "
        f"-c \"import base64; exec(base64.b64decode('{qc_b64}').decode())\" "
        f"/backups {shlex.quote(expected_backup_name)} {shlex.quote(step1_sha256)} "
        f"{step1_dev} {step1_ino} {step1_size} {shlex.quote(req_tables_csv)}"
    )
    try:
        qc_proc = _ssh_exec(host, step2_cmd, runner=runner)
    except (subprocess.SubprocessError, OSError) as exc:
        steps.append({"step": 2, "name": "verify_backup_pre_stop", "ok": False, "reason": str(exc)})
        return _halted(path=path_label, step=2, reason=f"step 2 SSH error: {exc}", steps=steps)

    qc_ok = False
    qc_doc: dict[str, Any] = {}
    qc_detail: Any = (qc_proc.stderr or qc_proc.stdout).strip()
    if qc_proc.returncode == 0:
        try:
            parsed = json.loads(qc_proc.stdout)
            if isinstance(parsed, dict):
                qc_doc = parsed
                qc_ok = (
                    bool(parsed.get("ok"))
                    and str(parsed.get("sha256") or "") == step1_sha256
                )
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
    verified_dev = int(qc_doc.get("st_dev") or step1_dev)
    verified_ino = int(qc_doc.get("st_ino") or step1_ino)
    verified_size = int(qc_doc.get("size_bytes") or step1_size)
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

    # Step 3: Fresh pre-stop re-check of ledger tail, evidence lexists, backup identity,
    #         local Docker images, live DB type, and /data disk space!
    try:
        recheck = _step3_recheck_before_stop(
            host=host,
            compose_dir=compose_dir,
            db_relpath=db_relpath,
            backup_real_path=backup_real_path,
            evidence_dir=evidence_dir_str,
            prev_short=norm_prev,
            runner=runner,
        )
    except _PreStopHaltError as exc:
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "reason": exc.reason})
        return _halted(path=path_label, step=3, reason=exc.reason, steps=steps)

    if step1_ledger_sha256 and recheck.get("ledger_sha256") and recheck["ledger_sha256"] != step1_ledger_sha256:
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
        return _halted(
            path=path_label,
            step=3,
            reason="release-history.jsonl changed after preflight (concurrent release detected); halting before stop",
            steps=steps,
        )

    if recheck.get("evidence_lexists", False):
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
        return _halted(
            path=path_label,
            step=3,
            reason=f"evidence path appeared after preflight (including dangling symlink): {evidence_dir_str}",
            steps=steps,
        )

    if not recheck.get("docker_images_ok", True):
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
        return _halted(
            path=path_label,
            step=3,
            reason=f"local docker engine missing required rollback images before stop: {recheck.get('docker_image_errors')}",
            steps=steps,
        )

    if not recheck.get("db_is_regular", True):
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
        return _halted(
            path=path_label,
            step=3,
            reason="db_path is not a regular file before stop; halting",
            steps=steps,
        )

    recheck_size = int(recheck.get("backup_size_bytes") or 0)
    recheck_dev = int(recheck.get("backup_dev") or 0)
    recheck_ino = int(recheck.get("backup_ino") or 0)
    recheck_nlink = int(recheck.get("backup_nlink") or 1)
    if (
        recheck.get("backup_is_symlink")
        or recheck_nlink != 1
        or recheck_size != verified_size
        or (verified_ino > 0 and recheck_ino > 0 and recheck_ino != verified_ino)
        or (verified_dev > 0 and recheck_dev > 0 and recheck_dev != verified_dev)
    ):
        steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
        return _halted(
            path=path_label,
            step=3,
            reason=(
                "backup identity (dev/ino/size/nlink/symlink) changed after pre-stop verification; "
                "halting before stopping qsuited"
            ),
            steps=steps,
        )

    live_db_size = int(recheck.get("live_db_size_bytes") or 0)
    db_size = max(recheck_size, live_db_size)
    required_bytes = math.ceil(db_size * DISK_SAFETY_MULTIPLIER)
    free_bytes = int(recheck.get("free_bytes") or 0)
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

    # Step 5: One-shot container atomic restore cryptographically bound to locked sha256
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

    # Step 6: Switch back to locked target B (NEVER re-select version from ledger!)
    if rollback_mode == "ledger_rollback_from_target":
        switch_out = _run_deploy_rollback(
            repo_root=repo_root,
            host=host,
            compose_dir=compose_dir,
            after_db_restore=True,
            health_timeout=health_timeout,
            locked_target_sha=restore_full_sha,
            locked_build_id=expected_build_id,
            locked_from_sha=resolved_target_full_sha,
            runner=runner,
        )
    else:
        switch_out = _run_direct_restore_to_baseline(
            host=host,
            compose_dir=compose_dir,
            restore_short=norm_prev,
            restore_sha=restore_full_sha,
            restore_build_id=expected_build_id,
            failed_target_sha=resolved_target_full_sha,
            failed_target_short=resolved_target_short,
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
        "prev_sha": restore_full_sha,
        "prev_build_id": expected_build_id,
        "verified_build_id": health_doc.get("build_id"),
        "verified_sha256": verified_sha256,
        "evidence_dir": restore_doc.get("evidence_dir"),
        "restored_from": backup_real_path,
        "steps": steps,
    }


def _parse_int_arg(raw: str, name: str) -> int:
    try:
        return int(raw)
    except ValueError as exc:
        raise _PreStopHaltError(0, f"{name} must be an integer, got: {raw!r}") from exc


def main(argv: list[str] | None = None) -> int:
    parser = _HaltingArgumentParser(description=__doc__)
    parser.add_argument("--host", default=DEFAULT_SSH_HOST, help="SSH host alias")
    parser.add_argument(
        "--compose-dir", default=DEFAULT_COMPOSE_DIR, help="Remote compose/data dir"
    )
    parser.add_argument(
        "--db-path",
        default=None,
        help="Override remote SQLite DB path (default: <compose-dir>/db/qsuite.db)",
    )
    parser.add_argument("--prev-short", required=True, help="Target stable 12-char or full SHA (B)")
    parser.add_argument("--target-short", default="", help="Failed release 12-char or full SHA (C)")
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
        default=str(DEFAULT_HEALTH_TIMEOUT),
        help="Health check timeout passed to deploy-prod.sh (default: 180)",
    )
    parser.add_argument(
        "--keep-rolled-back",
        default=str(KEEP_ROLLED_BACK_DIRS),
        help="Number of rolled-back-* evidence dirs to retain (default: 2)",
    )
    parser.add_argument("--json", action="store_true", help="Emit compact JSON output")

    try:
        args = parser.parse_args(argv)
        health_timeout = _parse_int_arg(str(args.health_timeout), "--health-timeout")
        keep_rolled_back = _parse_int_arg(str(args.keep_rolled_back), "--keep-rolled-back")
    except _PreStopHaltError as exc:
        halted = _halted(
            path="pre_stop_validation",
            step=exc.step,
            reason=exc.reason,
            steps=[{"step": 0, "name": "parse_args", "ok": False, "reason": exc.reason}],
        )
        print(json.dumps(halted, ensure_ascii=False, separators=(",", ":")))
        return 2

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
            health_timeout=health_timeout,
            keep_rolled_back=keep_rolled_back,
        )
    except Exception as exc:
        err = {
            "status": "failed",
            "stopped_service": True,
            "qsuited_stopped": True,
            "error": str(exc),
            "reason": str(exc),
        }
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
