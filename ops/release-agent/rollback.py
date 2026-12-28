#!/usr/bin/env python3
"""Deterministic production rollback runner (fast image path & 7-step migration recovery).

Single-invariant safety architecture:
1. ``service_stopped`` state machine: initialized ``False`` and set ``True`` ONLY when
   production container stop/cutover is actually invoked. ANY validation failure,
   malformed remote JSON, type error, SSH error, or pre-stop deploy-prod refusal while
   ``service_stopped == False`` ALWAYS returns ``{"status": "halted", "stopped_service": false, ...}``
   with exit code ``2``.
2. Universal live running-version & ledger-writability gate: across ALL rollback paths
   (fast, migration, direct baseline restore, unrecorded C), Step 1 & Step 3 probe
   ``/api/health`` and refuse to stop/overwrite if production is already running target
   ``B`` or running an unexpected version (e.g. ``D != C``), and verify
   ``release-history.jsonl`` is writable before stopping (never swallowing append errors).
3. Strict full-SHA & prefix matching (zero truncation) + contiguous ``B->C`` ledger scan:
   every ``short_sha`` must be lowercase hex with ``full_sha.startswith(short_sha)``;
   conflicting ``has_migration`` or ``pre_migration_backup`` values across multiple
   records of the same ``B->C`` release immediately halt before stop.
4. Step 3 final pre-stop gate: requires ``ledger_sha256`` match, freshly re-computed
   backup ``sha256`` + ``(dev, ino, size, st_nlink==1)``, real-directory parent chains
   (``db/``, ``backups/`` non-symlink with unchanged ``(dev, ino)``), regular-file live
   DB and ``-wal``/``-shm`` sidecars (rejecting dangling symlinks), ``lexists`` evidence
   non-existence, local Docker dual-image presence, and ``>= 1.5x`` free space.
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
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

sys.path.insert(0, str(REPO_ROOT / "scripts"))
import migration_files  # noqa: E402
import migration_gate  # noqa: E402
import migration_snapshot  # noqa: E402
from state import (  # noqa: E402
    KEEP_ROLLED_BACK_DIRS,
    build_current_release_payload,
    gc_rolled_back_dirs,
    update_remote_current_release,
    utc_now_iso,
    write_current_release,
)

DEFAULT_SSH_HOST = "qsuite-prod"
DEFAULT_COMPOSE_DIR = "/data/qsuite"
DEFAULT_DB_RELPATH = "db/qsuite.db"
DEFAULT_HEALTH_TIMEOUT = 180
DISK_SAFETY_MULTIPLIER = 1.5
REQUIRED_NONEMPTY_TABLES: tuple[str, ...] = ("schema_migrations", "factors")

HEX_PREFIX_RE = re.compile(r"^[0-9a-f]{7,64}$")
FULL_HEX_SHA_RE = re.compile(r"^[0-9a-f]{40}$|^[0-9a-f]{64}$")
SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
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
    """Internal exception raised for pre-stop SSH/JSON/CLI/validation failures."""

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


def _req_int(doc: dict[str, Any], key: str, *, min_value: int = 0) -> int:
    if key not in doc:
        raise ValueError(f"remote payload missing required integer field {key!r}")
    val = doc[key]
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(
            f"remote payload field {key!r} must be an integer, got {type(val).__name__}: {val!r}"
        )
    if val < min_value:
        raise ValueError(f"remote payload field {key!r} must be >= {min_value}, got {val}")
    return val


def _req_bool(doc: dict[str, Any], key: str) -> bool:
    if key not in doc:
        raise ValueError(f"remote payload missing required boolean field {key!r}")
    val = doc[key]
    if not isinstance(val, bool):
        raise ValueError(
            f"remote payload field {key!r} must be a boolean, got {type(val).__name__}: {val!r}"
        )
    return val


def _req_str(doc: dict[str, Any], key: str, *, allow_empty: bool = False) -> str:
    if key not in doc:
        raise ValueError(f"remote payload missing required string field {key!r}")
    val = doc[key]
    if type(val) is not str:
        raise ValueError(
            f"remote payload field {key!r} must be a string, got {type(val).__name__}: {val!r}"
        )
    if not allow_empty and not val.strip():
        raise ValueError(f"remote payload field {key!r} must be non-empty")
    return val


def _req_str_list(doc: dict[str, Any], key: str) -> list[str]:
    if key not in doc:
        raise ValueError(f"remote payload missing required string list {key!r}")
    val = doc[key]
    if type(val) is not list or not all(type(item) is str for item in val):
        raise ValueError(
            f"remote payload field {key!r} must be a list of strings, got {val!r}"
        )
    return val


STOP_SENTINEL_PREFIX_BYTES = b"QSUITE_STOP_SERVICE_BEGIN:"


def _is_strict_canonical_abs_path(path: Any) -> bool:
    """Return True iff ``path`` is a canonical absolute path (no '.', '..', '//', or trailing '/')."""
    if type(path) is not str or not path.startswith("/") or path != path.strip() or "\x00" in path:
        return False
    if "//" in path or (len(path) > 1 and path.endswith("/")):
        return False
    parts = path.split("/")[1:]
    return not any(seg in ("", ".", "..") for seg in parts)


def _to_raw_bytes(data: bytes | str | None) -> bytes:
    if data is None:
        return b""
    if isinstance(data, bytes):
        return data
    return data.encode("utf-8", errors="surrogateescape")


def _has_exact_stop_sentinel_line(
    stdout: bytes | str | None, stderr: bytes | str | None, token: str
) -> bool:
    """Inspect raw bytes BEFORE any UTF-8 decoding for a whole line strictly equal to
    ``b'QSUITE_STOP_SERVICE_BEGIN:<128-bit-hex-token>'``."""
    expected = STOP_SENTINEL_PREFIX_BYTES + token.encode("ascii")
    for stream in (stdout, stderr):
        raw = _to_raw_bytes(stream)
        for line in raw.splitlines():
            if line.endswith(b"\r"):
                line = line[:-1]
            if line == expected:
                return True
    return False


def _decode_safe(data: bytes | str | None) -> str:
    if data is None:
        return ""
    if isinstance(data, bytes):
        return data.decode("utf-8", errors="replace")
    return data


def _validate_short_against_full(name: str, short_val: str, full_sha: str) -> None:
    if not HEX_PREFIX_RE.fullmatch(short_val):
        raise ValueError(
            f"{name} ({short_val!r}) must be 7..64 lowercase hex characters"
        )
    if len(short_val) > len(full_sha) or not full_sha.startswith(short_val):
        raise ValueError(
            f"{name} ({short_val!r}) is not a strict prefix of full SHA ({full_sha!r})"
        )


def _req_dir_chain(doc: dict[str, Any], key: str) -> list[list[Any]]:
    if key not in doc:
        raise ValueError(f"remote payload missing required directory chain {key!r}")
    val = doc[key]
    if not isinstance(val, list) or not val:
        raise ValueError(f"remote payload field {key!r} must be a non-empty list")
    for item in val:
        if (
            not isinstance(item, list)
            or len(item) != 3
            or not isinstance(item[0], str)
            or isinstance(item[1], bool)
            or not isinstance(item[1], int)
            or isinstance(item[2], bool)
            or not isinstance(item[2], int)
        ):
            raise ValueError(f"malformed directory chain item in {key!r}: {item!r}")
    return val


def _check_live_version_gate(
    *,
    live_health_reachable: bool,
    live_health_build_id: str,
    expected_b_build_id: str,
    expected_c_build_id: str,
) -> str | None:
    """Strict Fail-Closed live version gate: MUST prove live service is running expected C."""
    if not live_health_reachable or not live_health_build_id.strip():
        return (
            "live /api/health is unreachable or missing build_id; cannot verify live version "
            f"(expected failed release C {expected_c_build_id or '<unknown>'}); "
            "halting fail-closed before stop for human review"
        )
    if live_health_build_id == expected_b_build_id:
        return (
            f"live qsuited is already running target B ({expected_b_build_id}); "
            "refusing rollback to protect live B / post-recovery writes"
        )
    if not expected_c_build_id:
        return (
            f"live qsuited is running {live_health_build_id!r}, but failed target C is unknown/unrecorded; "
            "refusing blind rollback"
        )
    if live_health_build_id != expected_c_build_id:
        return (
            f"live qsuited is running unexpected version {live_health_build_id!r} "
            f"(expected failed release C {expected_c_build_id!r}); refusing to overwrite live service"
        )
    return None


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
    """Strictly validate all rollback parameters WITHOUT truncating SHA prefixes."""
    p_raw = (prev_short or "").strip()
    if not HEX_PREFIX_RE.fullmatch(p_raw):
        raise ValueError(
            f"prev_short must be 7..64 lowercase hex characters, got: {prev_short!r}"
        )
    prev_prefix = p_raw

    norm_prev_sha = ""
    if prev_sha is not None and prev_sha.strip():
        ps = prev_sha.strip()
        if not FULL_HEX_SHA_RE.fullmatch(ps):
            raise ValueError(
                f"prev_sha must be 40 or 64 lowercase hex chars, got: {prev_sha!r}"
            )
        # Strict prefix check: NEVER slice prev_prefix[:12]!
        if len(prev_prefix) > len(ps) or not ps.startswith(prev_prefix):
            raise ValueError(
                f"prev_short ({prev_prefix!r}) is not a strict prefix of prev_sha ({ps!r})"
            )
        norm_prev_sha = ps

    t_raw = (target_short or "").strip()
    target_prefix = ""
    if t_raw:
        if not HEX_PREFIX_RE.fullmatch(t_raw):
            raise ValueError(
                f"target_short must be 7..64 lowercase hex characters, got: {target_short!r}"
            )
        target_prefix = t_raw

    norm_target_sha = ""
    if target_sha is not None and target_sha.strip():
        ts = target_sha.strip()
        if not FULL_HEX_SHA_RE.fullmatch(ts):
            raise ValueError(
                f"target_sha must be 40 or 64 lowercase hex chars, got: {target_sha!r}"
            )
        if target_prefix and (len(target_prefix) > len(ts) or not ts.startswith(target_prefix)):
            raise ValueError(
                f"target_short ({target_prefix!r}) is not a strict prefix of target_sha ({ts!r})"
            )
        if not target_prefix:
            target_prefix = ts
        norm_target_sha = ts

    if norm_prev_sha and norm_target_sha and norm_prev_sha == norm_target_sha:
        raise ValueError(
            f"target_sha ({norm_target_sha}) must differ from prev_sha ({norm_prev_sha})"
        )
    if target_prefix and prev_prefix == target_prefix:
        raise ValueError(
            f"target_short ({target_prefix}) must differ from prev_short ({prev_prefix})"
        )

    expected_build_id = ""
    if norm_prev_sha:
        expected_build_id = f"{norm_prev_sha[:12]}-linux-x86_64"
    elif len(prev_prefix) >= 12:
        expected_build_id = f"{prev_prefix[:12]}-linux-x86_64"

    if prev_build_id is not None and prev_build_id.strip():
        pb = prev_build_id.strip()
        if expected_build_id and pb != expected_build_id:
            raise ValueError(
                f"prev_build_id ({pb!r}) does not match expected {expected_build_id!r}"
            )
        expected_build_id = pb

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
        rid = f"{(target_prefix[:12] or 'unknown')}-to-{prev_prefix[:12]}"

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
        prev_prefix,
        target_prefix,
        norm_prev_sha,
        norm_target_sha,
        expected_build_id,
        rid,
        db_rel,
    )


# Executed inside Step 2 read-only container (`127.0.0.1:5000/qsuite:<prev_short>`).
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
CONTAINER_RESTORE_PY = (
    (REPO_ROOT / "scripts/migration_files.py").read_text(encoding="utf-8")
    + (REPO_ROOT / "scripts/migration_delta.py").read_text(encoding="utf-8")
) + r"""
import fcntl, hashlib, json, os, secrets, shutil, sqlite3, stat, sys, tempfile, urllib.parse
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
binding = json.load(sys.stdin)
if hashlib.sha256(json.dumps(binding, sort_keys=True, separators=(",", ":")).encode()).hexdigest() != sys.argv[12]:
    raise SystemExit("wrong stopped generation receipt")
stopped_files = binding["stopped_files"]
validate_files(stopped_files, binding["instance"])
if binding["rid"] != release_id:
    raise SystemExit("wrong restore attempt")


def check_ledger():
    path = data_dir / "release-history.jsonl"
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or hashlib.sha256(path.read_bytes()).hexdigest() != binding["ledger_sha"]:
        raise ValueError("release history changed before restore")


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

if not os.path.lexists(str(db_path)):
    raise SystemExit(f"live db_path does not exist (refusing restore without evidence): {db_path}")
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

# Keep QSuite writers and offline GC out until the restore receipt has been produced.
# The read-only bind also prevents SQLite from rebuilding the original SHM on open.
instance = db_parent.parent / "qsuited.lock"
instance_fd = os.open(instance, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
if not stat.S_ISREG(os.fstat(instance_fd).st_mode):
    raise SystemExit("invalid qsuited.lock")
fcntl.flock(instance_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
database_fd = os.open(db_parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
fcntl.flock(database_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
check_identity(db_path, stopped_files)
check_ledger()
view = Path(sys.argv[11]) / db_relpath
if not os.path.samefile(view, db_path):
    raise SystemExit("wrong read-only database view")
for suffix in ("-wal", "-shm"):
    a, b = str(view) + suffix, str(db_path) + suffix
    if os.path.lexists(a) != os.path.lexists(b) or (os.path.lexists(a) and not os.path.samefile(a, b)):
        raise SystemExit("wrong read-only database sidecars")
if os.path.lexists(str(db_path) + "-journal"):
    raise SystemExit("unexpected SQLite rollback journal")
if st_live.st_dev != st_bk.st_dev:
    raise SystemExit("cannot preserve rollback evidence across filesystems")
live_bytes = sum(os.stat(str(db_path) + s).st_size for s in ("", "-wal", "-shm") if os.path.lexists(str(db_path) + s))
shm_path = Path(str(db_path) + "-shm")
shm_bytes = shm_path.stat().st_size if shm_path.exists() else 0
if (shutil.disk_usage(db_parent).free - shm_bytes) * 2 < 3 * max(live_bytes, st_bk.st_size):
    raise SystemExit("insufficient space after stop")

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

    tmp_uri = tmp_db.as_uri() + "?mode=ro&immutable=1"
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
    # Do not substitute a new Step 5 baseline for the inventory taken at stop.
    if stopped_files != raw_files(db_path):
        raise ValueError("stopped generation changed before offline comparison")
    with tempfile.TemporaryFile(dir=db_parent) as original_shm:
        if stopped_files[2]:
            with shm_path.open("rb") as stream:
                shutil.copyfileobj(stream, original_shm)
            original_shm.seek(0)
            if hashlib.file_digest(original_shm, "sha256").hexdigest() != stopped_files[2][-1]:
                raise ValueError("SHM changed after stop")
        check_identity(db_path, stopped_files)
        check_no_delta(view, tmp_db, target_checksums=binding["target_schema_sha256"])
        if stopped_files != raw_files(db_path):
            raise ValueError("changed stopped generation before restore")
except Exception:
    if fd >= 0:
        try:
            os.close(fd)
        except OSError:
            pass
    tmp_db.unlink(missing_ok=True)
    raise

os.mkdir(evidence_dir)
moved_files = []
try:
    check_ledger()
    check_identity(db_path, stopped_files)
    for suffix, entry in zip(SUFFIXES, stopped_files, strict=True):
        name = db_name + suffix
        src = db_parent / name
        if entry is None:
            if os.path.lexists(src):
                raise ValueError("new sidecar before archival")
            continue
        st = src.lstat()
        if entry[:4] != [st.st_dev, st.st_ino, st.st_size, st.st_ctime_ns]:
            raise ValueError("stopped generation changed before archival")
        os.replace(src, evidence_dir / name)
        moved_files.append(name)
    archived = raw_files(evidence_dir / db_name)
    check_moved(stopped_files, archived)
    check_ledger()
    if any(os.path.lexists(str(db_path) + suffix) for suffix in (*SUFFIXES, "-journal")):
        raise ValueError("live database reappeared during archival")
    # Publish without overwriting a path that reappeared after our last check.
    os.link(tmp_db, db_path)
    tmp_db.unlink()
except Exception:
    tmp_db.unlink(missing_ok=True)
    for name in moved_files:
        ev = evidence_dir / name
        if os.path.lexists(ev) and not os.path.lexists(db_parent / name):
            os.replace(ev, db_parent / name)
    try:
        evidence_dir.rmdir()
    except OSError:
        pass
    raise

# Keep the original identity independently of the files a manual resume will inspect.
st = db_path.lstat()
restored = [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]
with os.fdopen(os.open(evidence_dir / "stopped.json", open_flags, 0o600), "w") as receipt:
    os.fchown(receipt.fileno(), orig_uid, orig_gid)
    json.dump(dict(binding=binding, archived=archived, restored=restored), receipt)
    receipt.flush()
    os.fsync(receipt.fileno())
for parent in (evidence_dir, real_backups, db_parent):
    fd = os.open(parent, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)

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

live_uri = db_path.as_uri() + "?mode=ro&immutable=1"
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
    "stopped_files": stopped_files,
    "evidence_dir": str(evidence_dir),
    "evidence_path": str(evidence_dir / db_name),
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
    if not os.path.lexists(str(db_path)):
        raise ValueError(
            f"live db_path does not exist (refusing restore without evidence): {db_path}"
        )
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
            if os.path.lexists(ev) and not os.path.lexists(db_parent / name):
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
        "evidence_path": str(evidence_dir / db_name),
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
    raw_bytes: bool = False,
    runner: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
) -> subprocess.CompletedProcess[Any]:
    cmd = ["ssh", *SSH_BASE_OPTS, host, remote_cmd]
    if raw_bytes:
        return runner(
            cmd,
            input=input_text.encode("utf-8") if input_text is not None else None,
            capture_output=True,
            text=False,
            check=False,
        )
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
    service_already_stopped: bool,
    verified_backup_path: str = "",
    snapshot_context: str = "",
    gate_identity: str = "",
    runner: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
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
        if verified_backup_path:
            cmd.extend(["--verified-backup", verified_backup_path])

    stop_token = secrets.token_hex(16)
    marker_dir = tempfile.mkdtemp(prefix="qsuite-rb-marker-")
    marker_file = Path(marker_dir) / "stopped.marker"
    run_env = {
        **os.environ,
        "QSUITE_STOP_MARKER_FILE": str(marker_file),
        "QSUITE_STOP_SENTINEL_TOKEN": stop_token,
    }
    if after_db_restore:
        run_env.update(QSUITE_SNAPSHOT_CONTEXT=snapshot_context, QSUITE_MIGRATION_GATE_ID=gate_identity)
    try:
        try:
            proc = runner(cmd, capture_output=True, text=False, check=False, env=run_env)
        except (OSError, subprocess.SubprocessError) as exc:
            if not service_already_stopped:
                raise _PreStopHaltError(
                    2, f"failed to invoke deploy-prod.sh before stopping service: {exc}"
                ) from exc
            raise RuntimeError(f"failed to invoke deploy-prod.sh after stop: {exc}") from exc
        if proc.returncode != 0:
            # 1. Check out-of-band marker file (physically isolated from stdout/stderr!)
            marker_hit = (
                marker_file.is_file()
                and marker_file.read_bytes().strip() == stop_token.encode("ascii")
            )
            # 2. Fallback: raw bytes whole-line 128-bit random nonce BEFORE UTF-8 decoding
            sentinel_hit = _has_exact_stop_sentinel_line(proc.stdout, proc.stderr, stop_token)
            detail = (_decode_safe(proc.stderr) or _decode_safe(proc.stdout)).strip() or f"exit {proc.returncode}"
            if not service_already_stopped and not (marker_hit or sentinel_hit):
                raise _PreStopHaltError(
                    2, f"deploy-prod.sh --rollback aborted before stopping service: {detail}"
                )
            raise RuntimeError(f"deploy-prod.sh --rollback failed (exit {proc.returncode})")
        if after_db_restore:
            ready = Path(str(marker_file) + ".ready")
            if not ready.is_file() or ready.read_bytes() != migration_snapshot.start_receipt(stop_token, locked_build_id):
                raise RuntimeError("deploy-prod.sh missing verified startup receipt")
        return {"cmd": cmd, "stdout_tail": _decode_safe(proc.stdout).strip()[-400:]}
    finally:
        shutil.rmtree(marker_dir, ignore_errors=True)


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
    expected_ledger_sha256: str = "",
    snapshot_context: str = "",
    gate: migration_gate.Gate | None = None,
    service_already_stopped: bool = False,
    runner: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
) -> dict[str, Any]:
    """Directly restore qsuited/worker tags to explicit baseline ``B`` and strictly append ledger."""
    expected_c_build_id = (
        f"{failed_target_short}-linux-x86_64" if len(failed_target_short) == 12 else ""
    )
    stop_token = secrets.token_hex(16)
    cfg = {
        "compose_dir": compose_dir,
        "restore_short": restore_short,
        "restore_sha": restore_sha,
        "restore_build_id": restore_build_id,
        "failed_target_sha": failed_target_sha,
        "failed_target_short": failed_target_short,
        "expected_c_build_id": expected_c_build_id,
        "has_migration": has_migration,
        "backup_path": backup_path or "",
        "health_timeout": health_timeout,
        "expected_ledger_sha256": expected_ledger_sha256,
        "service_already_stopped": service_already_stopped,
        "stop_sentinel_token": stop_token,
    }
    if has_migration:
        if not snapshot_context or gate is None:
            raise RuntimeError("direct restore lacks migration evidence")
        context = json.loads(base64.b64decode(snapshot_context, validate=True))
        cfg["pull_nonce"] = gate.check(context["doc"], "rollback", "before_start", context["rid"], context["instance"])
    cfg_b64 = base64.b64encode(json.dumps(cfg).encode("utf-8")).decode("ascii")
    header = r"""
set -euo pipefail
exec 3>&1 1>&2
CFG_B64="$1"
read -r COMPOSE_DIR RESTORE_SHORT RESTORE_BUILD_ID HEALTH_TIMEOUT STOP_SENTINEL_TOKEN PULL_NONCE RESTORE_SHA < <(
  python3 -c '
import base64, json, sys
c = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
print(c["compose_dir"], c["restore_short"], c["restore_build_id"], c["health_timeout"], c["stop_sentinel_token"], c.get("pull_nonce", "-"), c["restore_sha"])
' "${CFG_B64}"
)
[[ "$RESTORE_BUILD_ID" == "${RESTORE_SHORT}-linux-x86_64" && "${RESTORE_SHA:0:12}" == "$RESTORE_SHORT" ]]
[[ "$HEALTH_TIMEOUT" =~ ^[1-9][0-9]*$ && "$STOP_SENTINEL_TOKEN" =~ ^[0-9a-f]{32}$ ]]
[[ "$PULL_NONCE" == - || "$PULL_NONCE" =~ ^[0-9a-f]{32}$ ]]
cd "${COMPOSE_DIR}"
"""
    pull = r"""
# Pre-stop guard when qsuited is still running (Path A): verify ledger unchanged, writable,
# and live /api/health positively matches expected failed release C (Fail-Closed, repr-escaped).
python3 - "${CFG_B64}" <<'PY'
import base64, hashlib, json, os, stat, sys, urllib.request
from pathlib import Path

c = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
if not c.get("service_already_stopped"):
    cdir = Path(c["compose_dir"])
    ledger = cdir / "release-history.jsonl"
    exp = str(c.get("expected_ledger_sha256") or "")
    if exp:
        raw = ledger.read_bytes() if ledger.is_file() else b""
        cur = hashlib.sha256(raw).hexdigest()
        if cur != exp:
            print("PRE_STOP_HALTED: release-history.jsonl changed before direct restore", file=sys.stderr)
            sys.exit(2)
    if os.path.lexists(str(ledger)):
        st = os.lstat(str(ledger))
        if not stat.S_ISREG(st.st_mode) or not (st.st_mode & 0o222):
            print("PRE_STOP_HALTED: release-history.jsonl is not writable", file=sys.stderr)
            sys.exit(2)
        try:
            with open(ledger, "ab"):
                pass
        except OSError as exc:
            print(f"PRE_STOP_HALTED: release-history.jsonl append check failed: {exc!r}", file=sys.stderr)
            sys.exit(2)
    st_d = os.lstat(str(cdir))
    if not (st_d.st_mode & 0o222) or not os.access(str(cdir), os.W_OK):
        print("PRE_STOP_HALTED: compose directory is not writable", file=sys.stderr)
        sys.exit(2)

    exp_c = str(c.get("expected_c_build_id") or "")
    target_b = str(c.get("restore_build_id") or "")
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(urllib.request.Request("http://127.0.0.1:7878/api/health"), timeout=2) as resp:
            doc = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        print(f"PRE_STOP_HALTED: live /api/health unreachable ({exc!r}); refusing fail-closed direct restore", file=sys.stderr)
        sys.exit(2)
    if not isinstance(doc, dict) or not isinstance(doc.get("build_id"), str) or not doc["build_id"].strip():
        print("PRE_STOP_HALTED: live /api/health missing build_id; refusing fail-closed direct restore", file=sys.stderr)
        sys.exit(2)
    bid = doc["build_id"].strip()
    if bid == target_b:
        print(f"PRE_STOP_HALTED: live qsuited is already running target B ({target_b!r}); refusing direct restore", file=sys.stderr)
        sys.exit(2)
    if not exp_c or bid != exp_c:
        print(f"PRE_STOP_HALTED: live qsuited is running {bid!r} (expected {exp_c or 'unknown'!r}); refusing direct restore", file=sys.stderr)
        sys.exit(2)
PY

docker tag "127.0.0.1:5000/qsuite:${RESTORE_SHORT}" "127.0.0.1:5000/qsuite:latest"
docker tag "127.0.0.1:5000/qsuite-worker:${RESTORE_SHORT}" "127.0.0.1:5000/qsuite-worker:latest"
docker push "127.0.0.1:5000/qsuite:latest"
docker push "127.0.0.1:5000/qsuite-worker:latest"

override=$(mktemp)
trap 'rm -f "$override"' EXIT
printf 'services:\n  qsuited:\n    image: 127.0.0.1:5000/qsuite:%s\n' "${RESTORE_SHORT}" > "${override}"
docker compose -f docker-compose.yml -f "${override}" pull qsuited
"""
    up = r"""
printf '\nQSUITE_STOP_SERVICE_BEGIN:%s\n' "${STOP_SENTINEL_TOKEN}" >&2
printf 'services:\n  qsuited:\n    image: 127.0.0.1:5000/qsuite:%s\n' "${RESTORE_SHORT}" |
  docker compose -f docker-compose.yml -f - up -d qsuited
printf 'QSUITE_STARTED:%s:%s\n' "${STOP_SENTINEL_TOKEN}" "${RESTORE_BUILD_ID}" >&3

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

expected_image="$(docker image inspect --format '{{.Id}}' "127.0.0.1:5000/qsuite:${RESTORE_SHORT}")"
[[ "$expected_image" =~ ^sha256:[a-f0-9]{64}$ && "$(docker inspect --format '{{.Image}}' qsuited)" == "$expected_image" ]]
[[ "$(docker inspect --format '{{.State.Running}} {{.RestartCount}}' qsuited)" == "true 0" ]]
printf '%s\n' "${RESTORE_SHORT}" > .last_deployed_sha.tmp
mv .last_deployed_sha.tmp .last_deployed_sha
printf 'QSUITE_READY:%s:%s\n' "${STOP_SENTINEL_TOKEN}" "${RESTORE_BUILD_ID}" >&3
"""
    if has_migration:
        guard = ('checked="$(python3 - "$COMPOSE_DIR" @' +
                 " <<'SNAPSHOT_PY'\n" + f'ENCODED_CONTEXT = "{snapshot_context}"\n' + migration_snapshot.bundle() +
                 '\nsys.argv[1:] = ["rollback",sys.argv[1],"STAGE",sys.argv[2]]\nrun_main()\nSNAPSHOT_PY\n)"\n'
                 '[[ "$checked" == guard-ok:STAGE ]] || exit 1\n')
        prepare = (header + pull + guard.replace("STAGE", "before-start") +
                   """printf 'QSUITE_CHECKED:%s:%s\\n' "$PULL_NONCE" "$RESTORE_SHA" >&3\n""")
        checked = _ssh_exec(host, f"bash -s -- {shlex.quote(cfg_b64)}", input_text=prepare,
                            raw_bytes=True, runner=runner)
        if (checked.returncode or _to_raw_bytes(checked.stdout) !=
                migration_snapshot.prepared_receipt(cfg["pull_nonce"], restore_sha)):
            raise RuntimeError("missing direct rollback preparation receipt")
        gate.check(context["doc"], "rollback", "before_start", context["rid"], context["instance"],
                   checked=_to_raw_bytes(checked.stdout).decode("ascii").removesuffix("\n"))
        remote_script = header + guard.replace("STAGE", "ready") + up
    else:
        remote_script = header + pull + up
    try:
        proc = _ssh_exec(
            host,
            f"bash -s -- {shlex.quote(cfg_b64)}",
            input_text=remote_script,
            raw_bytes=True,
            runner=runner,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        if not service_already_stopped:
            raise _PreStopHaltError(
                2, f"failed to invoke SSH for direct restore before stopping service: {exc}"
            ) from exc
        raise RuntimeError(f"failed to invoke SSH for direct restore after stop: {exc}") from exc
    if proc.returncode != 0:
        # Inspect raw bytes for whole-line 128-bit random nonce BEFORE any UTF-8 decoding!
        has_stop_sentinel = _has_exact_stop_sentinel_line(proc.stdout, proc.stderr, stop_token)
        detail = (_decode_safe(proc.stderr) or _decode_safe(proc.stdout)).strip() or f"exit {proc.returncode}"
        if not service_already_stopped and not has_stop_sentinel:
            raise _PreStopHaltError(
                2, f"direct baseline restore aborted before stopping service: {detail}"
            )
        raise RuntimeError(
            f"direct restore to baseline {restore_short} failed (exit {proc.returncode})"
        )
    if _to_raw_bytes(proc.stdout) != migration_snapshot.start_receipt(stop_token, restore_build_id):
        raise RuntimeError("direct rollback missing verified startup receipt")
    if not has_migration:
        _append_rollback(host, cfg, runner)
    return {
        "mode": "direct_restore_to_baseline",
        "stdout_tail": _decode_safe(proc.stdout).strip()[-300:],
    }


def _append_rollback(host, cfg, runner):
    nonce = secrets.token_hex(16)
    encoded = base64.b64encode(json.dumps(cfg).encode()).decode()
    script = r"""
import base64, fcntl, hashlib, json, os, stat, sys
from datetime import datetime, timezone
from pathlib import Path

c = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
ledger = Path(c["compose_dir"]) / "release-history.jsonl"
if os.path.lexists(str(ledger)):
    st = os.lstat(str(ledger))
    if not stat.S_ISREG(st.st_mode) or not (st.st_mode & 0o222):
        raise PermissionError(f"release-history.jsonl is not writable: {ledger}")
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
    fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    expected = c.get("expected_ledger_sha256")
    if expected and hashlib.sha256(ledger.read_bytes()).hexdigest() != expected:
        raise ValueError("release history changed during rollback")
    fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    fh.flush()
    os.fsync(fh.fileno())
print(sys.argv[2])
"""
    proc = _ssh_exec(host, f"python3 - {encoded} {nonce}", input_text=script, runner=runner)
    if proc.returncode or proc.stdout != nonce + "\n":
        raise RuntimeError("missing rollback ledger receipt")


def _observed_stopped(host):
    """One independent read after a failed operation. Unknown is never a stop confirmation."""
    try:
        proc = _ssh_exec(host, "docker inspect --format '[{{json .Id}},{{json .Image}},{{json .State}},{{json .RestartCount}}]' qsuited")
        if proc.returncode == 0:
            _, _, state, _ = json.loads(proc.stdout)
            if state["Running"] is True:
                return False
            if (state["Running"] is False and state["Status"] == "exited" and state["Pid"] == 0
                    and state["Restarting"] is False):
                return True
    except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError):
        pass
    return None


def _step1_preflight_remote(
    *,
    host: str,
    compose_dir: str,
    db_relpath: str,
    prev_prefix: str,
    target_prefix: str,
    prev_sha: str,
    target_sha: str,
    release_id: str,
    has_migration: bool,
    explicit_backup: str | None,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Pre-stop full inspection of ledger tail, contiguous B->C contradictions, live health,
    ledger writability, registry + local Docker images, parent dir chains, sidecars, and backup lock."""
    cfg = {
        "compose_dir": compose_dir,
        "db_relpath": db_relpath,
        "prev_prefix": prev_prefix,
        "target_prefix": target_prefix,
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
HEX_PREFIX_RE = re.compile(r"^[0-9a-f]{7,64}$")

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(cfg["compose_dir"])
real_compose = Path(os.path.realpath(str(compose_dir)))
db_relpath = cfg["db_relpath"]
prev_prefix = cfg["prev_prefix"]
target_prefix_arg = cfg["target_prefix"]
prev_sha_arg = cfg["prev_sha"]
target_sha_arg = cfg["target_sha"]
release_id = cfg["release_id"]
caller_has_migration = bool(cfg["has_migration"])
explicit_backup = cfg["explicit_backup"].strip()

def check_dir_chain(root_dir, target_path):
    # Verify every directory from root_dir to target_path.parent is a real directory (not symlink).
    chain = []
    rel_parts = Path(os.path.relpath(str(target_path.parent), str(root_dir))).parts
    cur = Path(str(root_dir))
    if not os.path.lexists(str(cur)) or os.path.islink(str(cur)) or not stat.S_ISDIR(os.lstat(str(cur)).st_mode):
        return None, f"root directory is missing or symlink: {cur}"
    st0 = os.lstat(str(cur))
    chain.append([".", st0.st_dev, st0.st_ino])
    for part in rel_parts:
        if part == ".":
            continue
        if part == "..":
            return None, f"parent path escapes root: {target_path}"
        cur = cur / part
        if not os.path.lexists(str(cur)):
            return None, f"parent directory does not exist: {cur}"
        if os.path.islink(str(cur)):
            return None, f"parent directory must not be a symlink: {cur}"
        st = os.lstat(str(cur))
        if not stat.S_ISDIR(st.st_mode):
            return None, f"parent component is not a directory: {cur}"
        chain.append([os.path.relpath(str(cur), str(root_dir)), st.st_dev, st.st_ino])
    return chain, ""

# 1. Read release-history.jsonl + compute ledger sha256 + check writability (file AND parent dir)
ledger_path = real_compose / "release-history.jsonl"
ledger_writable = False
ledger_write_error = ""
st_d = os.lstat(str(real_compose))
dir_writable = bool(st_d.st_mode & 0o222) and os.access(str(real_compose), os.W_OK)
if not dir_writable:
    ledger_write_error = f"compose directory not writable for release-history.jsonl: {real_compose}"
elif os.path.lexists(str(ledger_path)):
    st_l = os.lstat(str(ledger_path))
    if not stat.S_ISREG(st_l.st_mode):
        ledger_write_error = f"release-history.jsonl is not a regular file: {ledger_path}"
    elif not (st_l.st_mode & 0o222):
        ledger_write_error = f"release-history.jsonl is read-only (mode={oct(st_l.st_mode & 0o777)}): {ledger_path}"
    else:
        try:
            with open(ledger_path, "ab"):
                pass
            ledger_writable = True
        except OSError as exc:
            ledger_write_error = f"release-history.jsonl not writable: {exc}"
else:
    ledger_writable = True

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
if any("migration_snapshot" in row and row["migration_snapshot"].get("target_sha") == target_sha_arg
       for row in entries):
    entries = normalize_attempts(entries, target_sha_arg)

def validate_entry_shas(entry, label):
    raw_tsha = entry.get("target_sha")
    if not isinstance(raw_tsha, str) or not FULL_HEX_RE.fullmatch(raw_tsha.strip()):
        return f"{label}: invalid or missing full lowercase target_sha ({raw_tsha!r})"
    tsha = raw_tsha.strip()

    raw_short = entry.get("short_sha")
    if not isinstance(raw_short, str) or not raw_short.strip():
        return f"{label}: missing or non-string short_sha"
    short = raw_short.strip()
    if not HEX_PREFIX_RE.fullmatch(short) or len(short) > len(tsha) or not tsha.startswith(short):
        return f"{label}: short_sha ({short!r}) is not a strict prefix of target_sha ({tsha!r})"

    raw_action = entry.get("action")
    if raw_action is not None and (
        not isinstance(raw_action, str) or raw_action.strip() not in ("deploy", "rollback")
    ):
        return f"{label}: unrecognized action ({raw_action!r}); expected 'deploy' or 'rollback'"

    raw_bid = entry.get("build_id")
    if not isinstance(raw_bid, str) or not raw_bid.strip():
        return f"{label}: missing or empty build_id"
    bid = raw_bid.strip()
    if bid != f"{tsha[:12]}-linux-x86_64":
        return f"{label}: build_id ({bid!r}) conflicts with target_sha ({tsha[:12]!r})"

    if "has_migration" not in entry or not isinstance(entry["has_migration"], bool):
        return f"{label}: has_migration must be a required boolean, got {entry.get('has_migration')!r}"

    raw_psha = entry.get("prev_sha")
    if raw_psha is not None and raw_psha != "":
        if not isinstance(raw_psha, str) or not FULL_HEX_RE.fullmatch(raw_psha.strip()):
            return f"{label}: invalid full lowercase prev_sha ({raw_psha!r})"

    raw_bk = entry.get("pre_migration_backup")
    if raw_bk is not None and not isinstance(raw_bk, str):
        return f"{label}: pre_migration_backup must be a string or null, got {type(raw_bk).__name__}"
    if entry["has_migration"] is False and isinstance(raw_bk, str) and raw_bk.strip():
        return f"{label}: contradictory ledger entry has has_migration=false with non-empty pre_migration_backup ({raw_bk!r})"

    return ""

# Check strict prefix ambiguity across ledger SHAs
all_full_shas = set()
for e in entries:
    for field in ("target_sha", "prev_sha"):
        v = e.get(field)
        if isinstance(v, str) and FULL_HEX_RE.fullmatch(v.strip()):
            all_full_shas.add(v.strip())

sha_conflict_error = ""
if not prev_sha_arg:
    prev_matches_all = [s for s in all_full_shas if s.startswith(prev_prefix)]
    if len(prev_matches_all) > 1:
        sha_conflict_error = f"ambiguous prev_short ({prev_prefix}) matches multiple full SHAs in ledger; pass full --prev-sha"
if not sha_conflict_error and target_prefix_arg and not target_sha_arg:
    target_matches_all = [s for s in all_full_shas if s.startswith(target_prefix_arg)]
    if len(target_matches_all) > 1:
        sha_conflict_error = f"ambiguous target_short ({target_prefix_arg}) matches multiple full SHAs in ledger; pass full --target-sha"

latest_succeeded_idx = -1
for idx in range(len(entries) - 1, -1, -1):
    if entries[idx].get("result") == "succeeded":
        latest_succeeded_idx = idx
        break

latest_succeeded = entries[latest_succeeded_idx] if latest_succeeded_idx >= 0 else None
trailing_entries = entries[latest_succeeded_idx + 1 :] if latest_succeeded_idx >= 0 else list(entries)

# Probe live /api/health (strict non-empty string build_id)
live_health_reachable = False
live_health_build_id = ""
try:
    opener_h = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener_h.open(urllib.request.Request("http://127.0.0.1:7878/api/health"), timeout=2) as hresp:
        hdoc = json.loads(hresp.read().decode("utf-8"))
        if isinstance(hdoc, dict) and isinstance(hdoc.get("build_id"), str) and hdoc["build_id"].strip():
            live_health_reachable = True
            live_health_build_id = hdoc["build_id"].strip()
except Exception:
    pass

rollback_mode = "mismatch"
restore_sha = ""
resolved_target_short = ""
resolved_target_sha = ""
latest_short = ""
latest_prev_short = ""
duplicate_rollback_error = ""
bc_group_entries = []

def check_bc_group_contradictions(group):
    if len(group) <= 1:
        return ""
    mig_set = {e["has_migration"] for e in group}
    if len(mig_set) > 1:
        return "conflicting has_migration values across multiple B->C ledger records"
    bk_set = {str(e.get("pre_migration_backup") or "").strip() for e in group}
    if len(bk_set) > 1:
        return "conflicting pre_migration_backup values across multiple B->C ledger records"
    return ""

if not sha_conflict_error and latest_succeeded is not None:
    err_ls = validate_entry_shas(latest_succeeded, "latest_succeeded")
    if err_ls:
        sha_conflict_error = err_ls
    else:
        ls_tsha = str(latest_succeeded.get("target_sha") or "").strip()
        ls_short = ls_tsha[:12]
        ls_psha = str(latest_succeeded.get("prev_sha") or "").strip()
        ls_action = str(latest_succeeded.get("action") or "deploy").strip().lower()
        latest_short = ls_short
        latest_prev_short = ls_psha[:12] if ls_psha else ""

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
            b_matches_ls = (
                (not prev_sha_arg or ls_tsha == prev_sha_arg)
                and ls_tsha.startswith(prev_prefix)
            )
            if b_matches_ls:
                if trailing_failed_deploys:
                    distinct_failed_targets = {
                        str(e.get("target_sha") or "").strip() for e in trailing_failed_deploys
                    }
                    if len(distinct_failed_targets) > 1:
                        sha_conflict_error = "multiple conflicting failed deploys after baseline B in ledger"
                    else:
                        bad_prev = [
                            str(e.get("prev_sha") or "").strip()
                            for e in trailing_failed_deploys
                            if str(e.get("prev_sha") or "").strip() != ls_tsha
                        ]
                        fe = trailing_failed_deploys[-1]
                        fe_tsha = str(fe.get("target_sha") or "").strip()
                        if bad_prev:
                            sha_conflict_error = (
                                f"failed deploy prev_sha ({bad_prev[0]}) does not match full baseline B target_sha ({ls_tsha})"
                            )
                        elif target_sha_arg and fe_tsha != target_sha_arg:
                            sha_conflict_error = (
                                f"caller target_sha ({target_sha_arg}) contradicts ledger failed deploy ({fe_tsha})"
                            )
                        elif target_prefix_arg and not fe_tsha.startswith(target_prefix_arg):
                            sha_conflict_error = (
                                f"caller target_short ({target_prefix_arg}) contradicts ledger failed deploy ({fe_tsha})"
                            )
                        else:
                            contra = check_bc_group_contradictions(trailing_failed_deploys)
                            if contra:
                                sha_conflict_error = contra
                            else:
                                rollback_mode = "direct_restore_to_baseline"
                                restore_sha = ls_tsha
                                resolved_target_sha = fe_tsha
                                resolved_target_short = fe_tsha[:12]
                                bc_group_entries = trailing_failed_deploys
                elif ls_action == "rollback":
                    duplicate_rollback_error = (
                        f"ledger tail is already a completed rollback to {ls_short}; refusing duplicate rollback"
                    )
                else:
                    # Target C is not yet recorded in release-history.jsonl: NEVER truncate >12-char target_short!
                    if target_sha_arg:
                        rollback_mode = "direct_restore_to_baseline"
                        restore_sha = ls_tsha
                        resolved_target_sha = target_sha_arg
                        resolved_target_short = target_sha_arg[:12]
                    elif target_prefix_arg:
                        if len(target_prefix_arg) != 12:
                            sha_conflict_error = (
                                f"target C is unrecorded in release-history.jsonl; cannot verify "
                                f"{len(target_prefix_arg)}-char target_short ({target_prefix_arg!r}) without truncation"
                            )
                        else:
                            rollback_mode = "direct_restore_to_baseline"
                            restore_sha = ls_tsha
                            resolved_target_short = target_prefix_arg
                    else:
                        rollback_mode = "direct_restore_to_baseline"
                        restore_sha = ls_tsha
            else:
                if trailing_failed_deploys:
                    sha_conflict_error = (
                        "ledger has trailing failed deploy after latest succeeded release; refusing ambiguous rollback"
                    )
                elif not ls_psha:
                    sha_conflict_error = f"latest succeeded entry {ls_short} is missing prev_sha"
                else:
                    prev_matches = (
                        (not prev_sha_arg or ls_psha == prev_sha_arg)
                        and ls_psha.startswith(prev_prefix)
                    )
                    target_matches = (
                        (not target_sha_arg or ls_tsha == target_sha_arg)
                        and (not target_prefix_arg or ls_tsha.startswith(target_prefix_arg))
                    )
                    if prev_matches and target_matches:
                        # 1. Check the immediately preceding succeeded entry before C!
                        #    Same-SHA --force-redeploy creates consecutive target_sha==C, prev_sha==B entries;
                        #    strictly validate each skipped same-SHA redeploy and verify prev_sha matches B.
                        prev_succeeded_idx = -1
                        for idx_prev in range(latest_succeeded_idx - 1, -1, -1):
                            if entries[idx_prev].get("result") != "succeeded":
                                continue
                            pe_cand = entries[idx_prev]
                            err_cand = validate_entry_shas(pe_cand, f"prior_baseline[{idx_prev}]")
                            if err_cand:
                                sha_conflict_error = err_cand
                                break
                            pt_cand = str(pe_cand.get("target_sha") or "").strip()
                            if pt_cand == ls_tsha:
                                cand_action = (
                                    "deploy"
                                    if pe_cand.get("action") is None
                                    else str(pe_cand.get("action")).strip()
                                )
                                if cand_action != "deploy":
                                    sha_conflict_error = (
                                        f"same-SHA entry[{idx_prev}] has non-deploy action ({cand_action!r})"
                                    )
                                    break
                                cand_psha = str(pe_cand.get("prev_sha") or "").strip()
                                if cand_psha != ls_psha:
                                    sha_conflict_error = (
                                        f"same-SHA redeploy entry[{idx_prev}] prev_sha ({cand_psha}) "
                                        f"does not match C prev_sha ({ls_psha})"
                                    )
                                    break
                                continue
                            prev_succeeded_idx = idx_prev
                            break
                        if not sha_conflict_error and prev_succeeded_idx >= 0:
                            pe_imm = entries[prev_succeeded_idx]
                            pt_imm = str(pe_imm.get("target_sha") or "").strip()
                            if pt_imm != ls_psha:
                                sha_conflict_error = (
                                    f"immediately preceding succeeded entry target_sha ({pt_imm}) "
                                    f"does not match C prev_sha ({ls_psha})"
                                )

                        # 2. Also scan ALL prior succeeded entries matching ls_psha, prev_prefix,
                        #    or sharing the 12-char prefix ls_psha[:12] to prevent tail collisions!
                        prior_b_idx = prev_succeeded_idx
                        prior_b_shas = set()
                        if not sha_conflict_error:
                            for idx_p in range(latest_succeeded_idx):
                                pe = entries[idx_p]
                                if pe.get("result") != "succeeded":
                                    continue
                                pt = str(pe.get("target_sha") or "").strip()
                                if pt == ls_psha or pt.startswith(prev_prefix) or pt[:12] == ls_psha[:12]:
                                    err_pb = validate_entry_shas(pe, f"prior_baseline[{idx_p}]")
                                    if err_pb:
                                        sha_conflict_error = err_pb
                                        break
                                    if pt != ls_psha:
                                        sha_conflict_error = (
                                            f"prior baseline entry[{idx_p}] target_sha ({pt}) "
                                            f"conflicts with C prev_sha ({ls_psha})"
                                        )
                                        break
                                    prior_b_idx = idx_p
                                    prior_b_shas.add(pt)
                        if not sha_conflict_error and prior_b_shas and ls_psha not in prior_b_shas:
                            sha_conflict_error = (
                                f"ledger prev_sha ({ls_psha}) does not match prior full SHA for {prev_prefix} ({sorted(prior_b_shas)})"
                            )
                        elif not sha_conflict_error:
                            # Scan ALL entries since prior_b_idx: NEVER silently skip succeeded entries with unknown actions!
                            group = []
                            for idx_g, ge in enumerate(entries[prior_b_idx + 1 : latest_succeeded_idx + 1]):
                                is_succ = ge.get("result") == "succeeded"
                                if is_succ:
                                    err_g = validate_entry_shas(ge, f"bc_group[{idx_g}]")
                                    if err_g:
                                        sha_conflict_error = err_g
                                        break
                                g_act = (
                                    "deploy"
                                    if ge.get("action") is None
                                    else (ge["action"].strip().lower() if isinstance(ge.get("action"), str) else "")
                                )
                                if (
                                    g_act == "deploy"
                                    and str(ge.get("target_sha") or "").strip() == ls_tsha
                                    and str(ge.get("prev_sha") or "").strip() == ls_psha
                                ):
                                    if not is_succ:
                                        err_g = validate_entry_shas(ge, f"bc_group[{idx_g}]")
                                        if err_g:
                                            sha_conflict_error = err_g
                                            break
                                    group.append(ge)
                            if not sha_conflict_error:
                                contra = check_bc_group_contradictions(group)
                                if contra:
                                    sha_conflict_error = contra
                                else:
                                    rollback_mode = "ledger_rollback_from_target"
                                    restore_sha = ls_psha
                                    resolved_target_sha = ls_tsha
                                    resolved_target_short = ls_short
                                    bc_group_entries = group

active_target_entry = bc_group_entries[-1] if bc_group_entries else None
ledger_has_migration = any(bool(e.get("has_migration")) for e in bc_group_entries) or any(
    "migration_snapshot" in row and row["migration_snapshot"].get("target_sha") == resolved_target_sha
    for row in entries)
effective_has_migration = caller_has_migration or ledger_has_migration or bool(explicit_backup)
resolved_prev_short = restore_sha[:12] if FULL_HEX_RE.fullmatch(restore_sha) else (prev_prefix[:12] if len(prev_prefix) >= 12 else "")

# 2. Strict dual-repo registry + local Docker engine check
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

docker_images_ok = True
docker_image_errors = []
if resolved_prev_short:
    for repo in ("qsuite", "qsuite-worker"):
        try:
            check_repo_tag(repo, resolved_prev_short)
        except Exception as exc:
            registry_ok = False
            registry_errors.append(f"{repo}:{resolved_prev_short}: {exc}")
        img = f"127.0.0.1:5000/{repo}:{resolved_prev_short}"
        dproc = subprocess.run(["docker", "image", "inspect", img], capture_output=True, text=True, timeout=10, check=False)
        if dproc.returncode != 0:
            docker_images_ok = False
            docker_image_errors.append(f"local docker image missing: {img}")
else:
    registry_ok = False
    docker_images_ok = False
    registry_errors.append("cannot resolve 12-char prev_short for registry check")

# 3. Validate db_path MUST exist as a regular file, parent dir chain, AND sidecars (-wal / -shm)!
db_path = real_compose / db_relpath
db_parent_chain, db_path_error = check_dir_chain(real_compose, db_path)
if not db_path_error:
    if os.path.islink(str(db_path)):
        db_path_error = f"db_path must not be a symlink: {db_path}"
    elif not os.path.lexists(str(db_path)):
        db_path_error = f"live db_path does not exist (refusing rollback without live DB for evidence): {db_path}"
    elif not stat.S_ISREG(os.lstat(str(db_path)).st_mode):
        db_path_error = f"db_path must be a regular file (not directory/symlink/special): {db_path}"
if not db_path_error:
    for suffix in ("-wal", "-shm"):
        sp = Path(f"{db_path}{suffix}")
        if os.path.lexists(str(sp)):
            if os.path.islink(str(sp)) or not stat.S_ISREG(os.lstat(str(sp)).st_mode):
                db_path_error = f"db sidecar must be a regular file (not symlink/dangling/dir): {sp}"
                break

# 4. Validate backups/ parent directory chain + evidence lexists
backups_dir = real_compose / "backups"
backups_parent_chain, backups_dir_error = check_dir_chain(real_compose, backups_dir / "placeholder")
allowed_backups_root = os.path.realpath(str(backups_dir)) if backups_dir.exists() else os.path.normpath(str(backups_dir))
evidence_dir = backups_dir / f"rolled-back-{release_id}"
evidence_lexists = os.path.lexists(str(evidence_dir))

# 5. Strict backup identity binding + hardlink ban + Step 1 sha256 lock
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
    if backups_dir_error:
        backup_error = backups_dir_error
    elif not resolved_target_short or not resolved_prev_short:
        backup_error = "cannot determine canonical prev/target short SHA for backup binding"
    else:
        expected_backup_name = f"pre-release-{resolved_prev_short}-to-{resolved_target_short}.db"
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
                            for e in entries:
                                if e in bc_group_entries:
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

live_db_size = 0
for suffix in ("", "-wal", "-shm"):
    p = Path(f"{db_path}{suffix}")
    if os.path.lexists(str(p)):
        st_p = os.lstat(str(p))
        if stat.S_ISREG(st_p.st_mode):
            live_db_size += st_p.st_size

snapshot_context = None
snapshot_error = ""
if effective_has_migration and not backup_error and not sha_conflict_error:
    try:
        snapshot_context = rollback_context(real_compose, restore_sha, resolved_target_sha, db_path,
                                            backup_sha256, ledger_sha256, release_id)
    except (KeyError, ValueError, TypeError, OSError, sqlite3.Error, subprocess.SubprocessError) as exc:
        snapshot_error = "migration snapshot rejected: " + (type(exc).__name__ if isinstance(exc, subprocess.SubprocessError) else str(exc))

disk_root = str(db_path.parent if db_path.parent.is_dir() else real_compose)
free_bytes = shutil.disk_usage(disk_root).free

print(json.dumps({
    "ledger_sha256": ledger_sha256,
    "ledger_entry_count": ledger_entry_count,
    "ledger_writable": ledger_writable,
    "ledger_write_error": ledger_write_error,
    "live_health_reachable": live_health_reachable,
    "live_health_build_id": live_health_build_id,
    "rollback_mode": rollback_mode,
    "restore_sha": restore_sha,
    "resolved_prev_short": resolved_prev_short,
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
    "db_parent_chain": db_parent_chain or [],
    "backups_parent_chain": backups_parent_chain or [],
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
    "snapshot_context": snapshot_context,
    "snapshot_error": snapshot_error,
    "live_db_size_bytes": live_db_size,
    "disk_root": disk_root,
    "free_bytes": free_bytes,
}))
"""
    try:
        proc = _ssh_exec(
            host,
            f"python3 - {shlex.quote(cfg_b64)}",
            input_text=migration_snapshot.bundle() + "\n" + remote_py,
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
        raise _PreStopHaltError(
            1, f"step 1 preflight returned invalid JSON: {exc}"
        ) from exc
    if not isinstance(doc, dict):
        raise _PreStopHaltError(1, "step 1 preflight payload is not a JSON object")
    return doc


def _step3_recheck_before_stop(
    *,
    host: str,
    compose_dir: str,
    db_relpath: str,
    backup_real_path: str,
    release_id: str,
    prev_short: str,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Final pre-stop gate: ledger sha256 & writability, live health, backup fresh sha256 +
    (dev,ino,size,nlink), real-dir parent chains, existing regular db + sidecars, canonical
    evidence lexists, local Docker images, and database filesystem free space."""
    cfg = {
        "compose_dir": compose_dir,
        "db_relpath": db_relpath,
        "backup_real_path": backup_real_path,
        "release_id": release_id,
        "prev_short": prev_short,
    }
    cfg_b64 = base64.b64encode(json.dumps(cfg).encode("utf-8")).decode("ascii")
    remote_py = r"""
import base64, hashlib, json, os, shutil, stat, subprocess, sys, urllib.request
from pathlib import Path

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(os.path.realpath(cfg["compose_dir"]))
db_path = compose_dir / cfg["db_relpath"]
bk_path = Path(cfg["backup_real_path"])
release_id = cfg["release_id"]
prev_short = cfg["prev_short"]

def check_dir_chain(root_dir, target_path):
    chain = []
    rel_parts = Path(os.path.relpath(str(target_path.parent), str(root_dir))).parts
    cur = Path(str(root_dir))
    if not os.path.lexists(str(cur)) or os.path.islink(str(cur)) or not stat.S_ISDIR(os.lstat(str(cur)).st_mode):
        return None, f"root directory is missing or symlink: {cur}"
    st0 = os.lstat(str(cur))
    chain.append([".", st0.st_dev, st0.st_ino])
    for part in rel_parts:
        if part == ".":
            continue
        if part == "..":
            return None, f"parent path escapes root: {target_path}"
        cur = cur / part
        if not os.path.lexists(str(cur)):
            return None, f"parent directory does not exist: {cur}"
        if os.path.islink(str(cur)):
            return None, f"parent directory must not be a symlink: {cur}"
        st = os.lstat(str(cur))
        if not stat.S_ISDIR(st.st_mode):
            return None, f"parent component is not a directory: {cur}"
        chain.append([os.path.relpath(str(cur), str(root_dir)), st.st_dev, st.st_ino])
    return chain, ""

ledger_path = compose_dir / "release-history.jsonl"
ledger_raw = ledger_path.read_bytes() if ledger_path.is_file() else b""
ledger_sha256 = hashlib.sha256(ledger_raw).hexdigest()
st_d = os.lstat(str(compose_dir))
dir_writable = bool(st_d.st_mode & 0o222) and os.access(str(compose_dir), os.W_OK)
ledger_writable = False
if dir_writable:
    if os.path.lexists(str(ledger_path)):
        st_l = os.lstat(str(ledger_path))
        if stat.S_ISREG(st_l.st_mode) and bool(st_l.st_mode & 0o222):
            try:
                with open(ledger_path, "ab"):
                    pass
                ledger_writable = True
            except OSError:
                pass
    else:
        ledger_writable = True

live_health_reachable = False
live_health_build_id = ""
try:
    opener_h = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener_h.open(urllib.request.Request("http://127.0.0.1:7878/api/health"), timeout=2) as hresp:
        hdoc = json.loads(hresp.read().decode("utf-8"))
        if isinstance(hdoc, dict) and isinstance(hdoc.get("build_id"), str) and hdoc["build_id"].strip():
            live_health_reachable = True
            live_health_build_id = hdoc["build_id"].strip()
except Exception:
    pass

# Single source of truth for canonical evidence path (identical to Step 5!)
canonical_evidence_dir = compose_dir / "backups" / f"rolled-back-{release_id}"
evidence_lexists = os.path.lexists(str(canonical_evidence_dir))

db_parent_chain, db_parent_error = check_dir_chain(compose_dir, db_path)
backups_parent_chain, backups_parent_error = check_dir_chain(compose_dir, compose_dir / "backups" / "placeholder")

backup_size = 0
backup_dev = 0
backup_ino = 0
backup_nlink = 0
backup_sha256 = ""
backup_is_symlink = os.path.islink(str(bk_path)) if str(bk_path) else False
if str(bk_path) and not backup_is_symlink and os.path.lexists(str(bk_path)):
    st = os.lstat(bk_path)
    if stat.S_ISREG(st.st_mode):
        backup_size = st.st_size
        backup_dev = st.st_dev
        backup_ino = st.st_ino
        backup_nlink = st.st_nlink
        h = hashlib.sha256()
        with open(bk_path, "rb") as fh:
            while True:
                chunk = fh.read(1024 * 1024)
                if not chunk:
                    break
                h.update(chunk)
        backup_sha256 = h.hexdigest()

# Live DB MUST exist AND be a regular file (never allow missing live DB to skip evidence)!
db_is_regular = (
    os.path.lexists(str(db_path))
    and (not os.path.islink(str(db_path)))
    and stat.S_ISREG(os.lstat(str(db_path)).st_mode)
)

sidecars_ok = True
sidecar_error = ""
for suffix in ("-wal", "-shm"):
    sp = Path(f"{db_path}{suffix}")
    if os.path.lexists(str(sp)):
        if os.path.islink(str(sp)) or not stat.S_ISREG(os.lstat(str(sp)).st_mode):
            sidecars_ok = False
            sidecar_error = f"sidecar must be regular file (not symlink/dangling/dir): {sp}"
            break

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

disk_root = str(db_path.parent if db_path.parent.is_dir() else compose_dir)
free_bytes = shutil.disk_usage(disk_root).free
print(json.dumps({
    "ledger_sha256": ledger_sha256,
    "ledger_writable": ledger_writable,
    "live_health_reachable": live_health_reachable,
    "live_health_build_id": live_health_build_id,
    "evidence_dir": str(canonical_evidence_dir),
    "evidence_lexists": evidence_lexists,
    "db_parent_chain": db_parent_chain or [],
    "db_parent_error": db_parent_error,
    "backups_parent_chain": backups_parent_chain or [],
    "backups_parent_error": backups_parent_error,
    "backup_size_bytes": backup_size,
    "backup_dev": backup_dev,
    "backup_ino": backup_ino,
    "backup_nlink": backup_nlink,
    "backup_sha256": backup_sha256,
    "backup_is_symlink": backup_is_symlink,
    "db_is_regular": db_is_regular,
    "sidecars_ok": sidecars_ok,
    "sidecar_error": sidecar_error,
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
        raise _PreStopHaltError(
            3, f"step 3 pre-stop check returned invalid JSON: {exc}"
        ) from exc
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
        "qsuited_stopped": None if step == 4 else False,
        "steps": steps,
    }


def _emit_rollback_progress(
    *,
    stage: str,
    host: str,
    compose_dir: str,
    update_remote_progress: bool,
    progress_file: Path | None,
    release_id: str | None,
    target_sha: str | None,
    target_short: str | None,
    target_build_id: str | None,
    from_sha: str | None,
    from_short: str | None,
    has_migration: bool,
    started_at: str,
    summary: str | None = None,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> None:
    """Non-fatal best-effort update of ``current_release.json`` on rollback settle."""
    if not update_remote_progress and progress_file is None:
        return
    try:
        payload = build_current_release_payload(
            stage=stage,
            action="rollback",
            release_id=release_id,
            target_sha=target_sha,
            target_short=target_short,
            target_build_id=target_build_id,
            from_sha=from_sha,
            from_short=from_short,
            has_migration=has_migration,
            started_at=started_at,
            summary=summary,
        )
    except ValueError:
        return
    if progress_file is not None:
        try:
            write_current_release(progress_file, payload)
        except Exception:
            pass
    if update_remote_progress:
        update_remote_current_release(
            host=host,
            compose_dir=compose_dir,
            payload=payload,
            ssh_runner=runner,
        )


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
    update_remote_progress: bool = False,
    progress_file: Path | None = None,
    started_at: str | None = None,
    repo_root: Path = REPO_ROOT,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Execute deterministic Path A (no migration) or Path B (7-step migration) rollback.

    Single state-machine invariant: ``service_stopped`` starts ``False`` and becomes
    ``True`` ONLY once production service stop/cutover actually begins. Any failure
    while ``service_stopped == False`` ALWAYS returns ``status="halted"``,
    ``stopped_service=False``.
    """
    progress_started = started_at or utc_now_iso()
    try:
        result = _rollback_release_core(
            host=host,
            compose_dir=compose_dir,
            db_path=db_path,
            prev_short=prev_short,
            target_short=target_short,
            prev_sha=prev_sha,
            target_sha=target_sha,
            prev_build_id=prev_build_id,
            has_migration=has_migration,
            release_id=release_id,
            backup_path=backup_path,
            health_timeout=health_timeout,
            keep_rolled_back=keep_rolled_back,
            repo_root=repo_root,
            runner=runner,
        )
    except Exception:
        _emit_rollback_progress(
            stage="halted",
            host=host,
            compose_dir=compose_dir,
            update_remote_progress=update_remote_progress,
            progress_file=progress_file,
            release_id=release_id,
            target_sha=prev_sha,
            target_short=prev_short or None,
            target_build_id=prev_build_id,
            from_sha=target_sha,
            from_short=target_short or None,
            has_migration=has_migration,
            started_at=progress_started,
            summary="rollback failed after stop, preserve the current state",
            runner=runner,
        )
        raise

    settled_stage = "rolled_back" if result.get("status") == "rolled_back" else "halted"
    _emit_rollback_progress(
        stage=settled_stage,
        host=host,
        compose_dir=compose_dir,
        update_remote_progress=update_remote_progress,
        progress_file=progress_file,
        release_id=release_id,
        target_sha=result.get("prev_sha") or prev_sha,
        target_short=result.get("prev_short") or (prev_short or None),
        target_build_id=result.get("prev_build_id") or prev_build_id,
        from_sha=target_sha,
        from_short=target_short or None,
        has_migration=has_migration,
        started_at=progress_started,
        summary=f"rollback halted at step {result.get('halted_at_step')}" if settled_stage == "halted" else None,
        runner=runner,
    )
    if result.get("path") == "migration_7step_restore":
        # Never publish guard state, remote receipts, or command output.
        for step in result["steps"]:
            for field in ("detail", "health", "backup_real_path"):
                step.pop(field, None)
    return result


def _rollback_release_core(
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
    service_stopped = False
    current_step = 0
    path_label = (
        "migration_7step_restore"
        if (has_migration or bool(backup_path))
        else "no_migration_fast_rollback"
    )
    steps: list[dict[str, Any]] = []

    try:
        (
            prev_prefix,
            target_prefix,
            norm_prev_sha,
            norm_target_sha,
            expected_build_id_hint,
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

        # Step 1: Pre-stop full triple, ledger tail, live health, writability, images & backup lock
        current_step = 1
        pre = _step1_preflight_remote(
            host=host,
            compose_dir=compose_dir,
            db_relpath=db_relpath,
            prev_prefix=prev_prefix,
            target_prefix=target_prefix,
            prev_sha=norm_prev_sha,
            target_sha=norm_target_sha,
            release_id=rid,
            has_migration=has_migration,
            explicit_backup=backup_path,
            runner=runner,
        )

        # Unconditional strict schema validation on ALL required Step 1 fields
        # (NEVER short-circuit via CLI flags like --has-migration!).
        step1_ledger_sha256 = _req_str(pre, "ledger_sha256")
        if not SHA256_HEX_RE.fullmatch(step1_ledger_sha256):
            raise ValueError(f"step 1 ledger_sha256 is not a valid 64-char sha256: {step1_ledger_sha256!r}")
        _req_int(pre, "ledger_entry_count", min_value=0)
        ledger_writable = _req_bool(pre, "ledger_writable")
        ledger_write_error = _req_str(pre, "ledger_write_error", allow_empty=True)
        live_health_reachable = _req_bool(pre, "live_health_reachable")
        live_health_build_id = _req_str(pre, "live_health_build_id", allow_empty=True)
        rollback_mode = _req_str(pre, "rollback_mode")
        restore_sha_raw = _req_str(pre, "restore_sha", allow_empty=True).strip()
        resolved_prev_short_raw = _req_str(pre, "resolved_prev_short", allow_empty=True).strip()
        resolved_target_short_raw = _req_str(pre, "resolved_target_short", allow_empty=True).strip()
        resolved_target_sha_raw = _req_str(pre, "resolved_target_sha", allow_empty=True).strip()
        latest_succeeded_short_raw = _req_str(pre, "latest_succeeded_short", allow_empty=True).strip()
        latest_succeeded_prev_short_raw = _req_str(pre, "latest_succeeded_prev_short", allow_empty=True).strip()
        sha_conflict_error = _req_str(pre, "sha_conflict_error", allow_empty=True)
        duplicate_rollback_error = _req_str(pre, "duplicate_rollback_error", allow_empty=True)
        pre_ledger_has_migration = _req_bool(pre, "ledger_has_migration")
        pre_effective_has_migration = _req_bool(pre, "effective_has_migration")
        registry_ok = _req_bool(pre, "registry_ok")
        registry_errors = _req_str_list(pre, "registry_errors")
        docker_images_ok = _req_bool(pre, "docker_images_ok")
        docker_image_errors = _req_str_list(pre, "docker_image_errors")
        step1_db_path = _req_str(pre, "db_path")
        db_path_error = _req_str(pre, "db_path_error", allow_empty=True)
        step1_db_parent_chain = _req_dir_chain(pre, "db_parent_chain") if not db_path_error else pre.get("db_parent_chain")
        if type(step1_db_parent_chain) is not list:
            raise ValueError("step 1 db_parent_chain must be a list")
        step1_backups_parent_chain = _req_dir_chain(pre, "backups_parent_chain")
        allowed_backups_root = _req_str(pre, "allowed_backups_root")
        evidence_dir_str = _req_str(pre, "evidence_dir")
        evidence_lexists = _req_bool(pre, "evidence_lexists")
        expected_backup_name_raw = _req_str(pre, "expected_backup_name", allow_empty=True)
        _req_str(pre, "backup_path", allow_empty=True)
        backup_real_path_raw = _req_str(pre, "backup_real_path", allow_empty=True)
        backup_exists = _req_bool(pre, "backup_exists")
        backup_is_reg = _req_bool(pre, "backup_is_reg")
        backup_contained = _req_bool(pre, "backup_contained")
        step1_size = _req_int(pre, "backup_size_bytes", min_value=0)
        step1_dev = _req_int(pre, "backup_dev", min_value=0)
        step1_ino = _req_int(pre, "backup_ino", min_value=0)
        step1_sha256 = _req_str(pre, "backup_sha256", allow_empty=True)
        backup_error = _req_str(pre, "backup_error", allow_empty=True)
        _req_int(pre, "live_db_size_bytes", min_value=0)
        _req_str(pre, "disk_root")
        _req_int(pre, "free_bytes", min_value=0)

        expected_effective_mig = bool(has_migration) or bool(backup_path) or pre_ledger_has_migration
        if expected_effective_mig and not pre_effective_has_migration:
            raise ValueError(
                "step 1 effective_has_migration is false despite required migration "
                f"(caller={has_migration}, ledger={pre_ledger_has_migration}, backup={bool(backup_path)})"
            )
        effective_has_migration = expected_effective_mig or pre_effective_has_migration
        path_label = (
            "migration_7step_restore"
            if effective_has_migration
            else "no_migration_fast_rollback"
        )

        if duplicate_rollback_error:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label, step=1, reason=duplicate_rollback_error, steps=steps
            )

        if sha_conflict_error:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label, step=1, reason=sha_conflict_error, steps=steps
            )

        if not ledger_writable:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=ledger_write_error or "release-history.jsonl is not writable",
                steps=steps,
            )

        if rollback_mode not in {"ledger_rollback_from_target", "direct_restore_to_baseline"}:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=(
                    f"ledger target mismatch: expected restore={prev_prefix} (from target={target_prefix or '*'}), "
                    f"but latest succeeded is {latest_succeeded_short_raw!r} "
                    f"(prev={latest_succeeded_prev_short_raw!r}); refusing to roll back wrong version"
                ),
                steps=steps,
            )

        restore_full_sha = restore_sha_raw
        if (
            not FULL_HEX_SHA_RE.fullmatch(restore_full_sha)
            or not restore_full_sha.startswith(prev_prefix)
            or (norm_prev_sha and restore_full_sha != norm_prev_sha)
        ):
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=(
                    f"restore_sha ({restore_full_sha!r}) does not strictly match "
                    f"prefix={prev_prefix!r} / full={norm_prev_sha!r}"
                ),
                steps=steps,
            )

        # Strictly validate resolved_prev_short against restore_full_sha (catches wrong tail!)
        if not resolved_prev_short_raw:
            raise ValueError("step 1 resolved_prev_short must be non-empty")
        _validate_short_against_full("resolved_prev_short", resolved_prev_short_raw, restore_full_sha)
        if norm_prev_sha:
            _validate_short_against_full("resolved_prev_short", resolved_prev_short_raw, norm_prev_sha)

        norm_prev = restore_full_sha[:12]
        expected_build_id = f"{norm_prev}-linux-x86_64"
        if expected_build_id_hint and expected_build_id_hint != expected_build_id:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=f"prev_build_id ({expected_build_id_hint!r}) conflicts with resolved {expected_build_id!r}",
                steps=steps,
            )

        resolved_target_full_sha = resolved_target_sha_raw
        resolved_target_short = resolved_target_short_raw
        if not resolved_target_full_sha or not FULL_HEX_SHA_RE.fullmatch(resolved_target_full_sha):
            raise ValueError(
                f"step 1 resolved_target_sha must be a non-empty valid full SHA, got: {resolved_target_full_sha!r}"
            )
        if target_prefix and not resolved_target_full_sha.startswith(target_prefix):
            raise ValueError(
                f"target_short ({target_prefix!r}) is not a strict prefix of resolved_target_sha ({resolved_target_full_sha!r})"
            )
        if norm_target_sha and resolved_target_full_sha != norm_target_sha:
            raise ValueError(
                f"resolved_target_sha ({resolved_target_full_sha!r}) does not equal caller target_sha ({norm_target_sha!r})"
            )
        if not resolved_target_short:
            raise ValueError("step 1 resolved_target_short must be non-empty")
        _validate_short_against_full("resolved_target_short", resolved_target_short, resolved_target_full_sha)
        resolved_target_short = resolved_target_full_sha[:12]

        # Validate latest_succeeded_short & latest_succeeded_prev_short against locked full SHAs
        if rollback_mode == "ledger_rollback_from_target":
            _validate_short_against_full("latest_succeeded_short", latest_succeeded_short_raw, resolved_target_full_sha)
            _validate_short_against_full("latest_succeeded_prev_short", latest_succeeded_prev_short_raw, restore_full_sha)
        else:
            _validate_short_against_full("latest_succeeded_short", latest_succeeded_short_raw, restore_full_sha)
            if latest_succeeded_prev_short_raw and not HEX_PREFIX_RE.fullmatch(latest_succeeded_prev_short_raw):
                raise ValueError(f"invalid latest_succeeded_prev_short: {latest_succeeded_prev_short_raw!r}")

        expected_c_build_id = f"{resolved_target_short}-linux-x86_64"

        # Universal live running version check across ALL paths!
        live_err = _check_live_version_gate(
            live_health_reachable=live_health_reachable,
            live_health_build_id=live_health_build_id,
            expected_b_build_id=expected_build_id,
            expected_c_build_id=expected_c_build_id,
        )
        if live_err:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(path=path_label, step=1, reason=live_err, steps=steps)

        if not registry_ok:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=f"registry verification failed for {norm_prev}: {registry_errors}",
                steps=steps,
            )

        if not docker_images_ok:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=f"local docker engine missing required rollback images: {docker_image_errors}",
                steps=steps,
            )

        if db_path_error:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label, step=1, reason=db_path_error, steps=steps
            )

        # Strict canonical path single source of truth enforced across BOTH Path A and Path B!
        base_compose = os.path.realpath(compose_dir) if os.path.exists(compose_dir) else compose_dir
        expected_canonical_backups = os.path.normpath(os.path.join(base_compose, "backups"))
        expected_canonical_evidence = os.path.normpath(
            os.path.join(expected_canonical_backups, f"rolled-back-{rid}")
        )
        expected_canonical_db_path = os.path.normpath(os.path.join(base_compose, db_relpath))
        if not _is_strict_canonical_abs_path(step1_db_path) or step1_db_path != expected_canonical_db_path:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=(
                    f"step 1 db_path ({step1_db_path!r}) is non-canonical or does not equal "
                    f"expected ({expected_canonical_db_path!r})"
                ),
                steps=steps,
            )
        if not _is_strict_canonical_abs_path(allowed_backups_root) or allowed_backups_root != expected_canonical_backups:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=(
                    f"step 1 allowed_backups_root ({allowed_backups_root!r}) is non-canonical or does not equal "
                    f"expected ({expected_canonical_backups!r})"
                ),
                steps=steps,
            )
        if not _is_strict_canonical_abs_path(evidence_dir_str) or evidence_dir_str != expected_canonical_evidence:
            steps.append({"step": 1, "name": "preflight_triple_check", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=(
                    f"step 1 evidence_dir ({evidence_dir_str!r}) is non-canonical or does not equal "
                    f"expected ({expected_canonical_evidence!r})"
                ),
                steps=steps,
            )

        # ---------------------------------------------------------------------
        # Path A: No migration (confirmed by caller, ledger, and no explicit backup)
        # ---------------------------------------------------------------------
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
            current_step = 2
            try:
                if rollback_mode == "ledger_rollback_from_target":
                    # _run_deploy_rollback raises _PreStopHaltError if deploy-prod.sh rejects before stop!
                    switch_out = _run_deploy_rollback(
                        repo_root=repo_root,
                        host=host,
                        compose_dir=compose_dir,
                        after_db_restore=False,
                        health_timeout=health_timeout,
                        locked_target_sha=restore_full_sha,
                        locked_build_id=expected_build_id,
                        locked_from_sha=resolved_target_full_sha,
                        service_already_stopped=False,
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
                        expected_ledger_sha256=step1_ledger_sha256,
                        service_already_stopped=False,
                        runner=runner,
                    )
                service_stopped = True
            except _PreStopHaltError:
                raise
            except Exception:
                service_stopped = True
                raise
            steps.append(
                {"step": 2, "name": "switch_to_prev_image", "ok": True, "detail": switch_out}
            )

            current_step = 3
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

        # ---------------------------------------------------------------------
        # Path B: With migration -> STRICT 7-step container atomic recovery
        # ---------------------------------------------------------------------
        if evidence_lexists:
            steps.append({"step": 1, "name": "locate_backup", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=f"evidence path already exists (including dangling symlink): {expected_canonical_evidence}",
                steps=steps,
            )

        if (
            backup_error
            or not backup_exists
            or not backup_contained
            or not backup_is_reg
            or step1_size <= 0
            or not SHA256_HEX_RE.fullmatch(step1_sha256)
            or not backup_real_path_raw
            or not expected_backup_name_raw
        ):
            steps.append({"step": 1, "name": "locate_backup", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=backup_error or f"invalid backup: {pre.get('backup_path')}",
                steps=steps,
            )

        backup_real_path = backup_real_path_raw
        expected_backup_name = expected_backup_name_raw
        canonical_bk_name = canonical_backup_filename(norm_prev, resolved_target_short)
        expected_canonical_bk_path = f"{expected_canonical_backups}/{canonical_bk_name}"
        if expected_backup_name != canonical_bk_name:
            steps.append({"step": 1, "name": "locate_backup", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=(
                    f"step 1 expected_backup_name ({expected_backup_name!r}) does not match "
                    f"canonical {canonical_bk_name!r}"
                ),
                steps=steps,
            )
        if not _is_strict_canonical_abs_path(backup_real_path) or backup_real_path != expected_canonical_bk_path:
            steps.append({"step": 1, "name": "locate_backup", "ok": False, "detail": pre})
            return _halted(
                path=path_label,
                step=1,
                reason=f"step 1 backup_real_path ({backup_real_path!r}) is non-canonical or does not equal {expected_canonical_bk_path!r}",
                steps=steps,
            )
        context = pre.get("snapshot_context")
        if not context:
            raise ValueError(pre.get("snapshot_error") or "missing independent pre-cutover snapshot evidence")
        doc = context["doc"]
        if (doc["sha256"] != step1_sha256 or doc["target_sha"] != resolved_target_full_sha
                or doc["prev_sha"] != restore_full_sha or doc["path"] != backup_real_path
                or context["ledger_sha"] != step1_ledger_sha256 or context["rid"] != rid):
            raise ValueError("pre-cutover snapshot does not match the selected migration")
        migration_snapshot.check_source_schema(doc, migration_snapshot.schema_pair(restore_full_sha, resolved_target_full_sha))

        def guard_script():
            encoded = base64.b64encode(json.dumps(context).encode()).decode()
            return f'ENCODED_CONTEXT = "{encoded}"\n' + migration_snapshot.bundle() + "\nrun_main()\n"

        guard_cmd = f"python3 - rollback {shlex.quote(compose_dir)}"
        gate = migration_gate.Gate()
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
        current_step = 2
        qc_b64 = base64.b64encode(CONTAINER_QUICK_CHECK_PY.encode("utf-8")).decode("ascii")
        req_tables_csv = ",".join(REQUIRED_NONEMPTY_TABLES)
        step2_cmd = (
            f"docker run --rm -v {shlex.quote(allowed_backups_root)}:/backups:ro "
            f"--entrypoint python3 {shlex.quote(prev_image)} "
            f"-c \"import base64; exec(base64.b64decode('{qc_b64}').decode())\" "
            f"/backups {shlex.quote(expected_backup_name)} {shlex.quote(step1_sha256)} "
            f"{step1_dev} {step1_ino} {step1_size} {shlex.quote(req_tables_csv)}"
        )
        qc_proc = _ssh_exec(host, step2_cmd, runner=runner)
        qc_ok = False
        qc_doc: dict[str, Any] = {}
        qc_detail = f"invalid verification receipt (exit {qc_proc.returncode})"
        if qc_proc.returncode == 0:
            try:
                parsed = json.loads(qc_proc.stdout)
                if isinstance(parsed, dict):
                    qc_doc = parsed
                    tc = parsed.get("table_counts")
                    tables_valid = (
                        type(tc) is dict
                        and all(
                            tbl in tc and type(tc[tbl]) is int and tc[tbl] > 0
                            for tbl in REQUIRED_NONEMPTY_TABLES
                        )
                    )
                    qc_ok = (
                        parsed.get("ok") is True
                        and parsed.get("rows") == ["ok"]
                        and type(parsed.get("sha256")) is str
                        and parsed["sha256"] == step1_sha256
                        and type(parsed.get("st_dev")) is int
                        and parsed["st_dev"] == step1_dev
                        and type(parsed.get("st_ino")) is int
                        and parsed["st_ino"] == step1_ino
                        and type(parsed.get("size_bytes")) is int
                        and parsed["size_bytes"] == step1_size
                        and tables_valid
                    )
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

        verified_sha256 = _req_str(qc_doc, "sha256")
        verified_dev = _req_int(qc_doc, "st_dev", min_value=0)
        verified_ino = _req_int(qc_doc, "st_ino", min_value=0)
        verified_size = _req_int(qc_doc, "size_bytes", min_value=1)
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

        # Step 3: FINAL PRE-STOP GATE (all fields unconditionally required & validated!)
        current_step = 3
        recheck = _step3_recheck_before_stop(
            host=host,
            compose_dir=compose_dir,
            db_relpath=db_relpath,
            backup_real_path=backup_real_path,
            release_id=rid,
            prev_short=norm_prev,
            runner=runner,
        )

        # Unconditionally validate ALL Step 3 schema fields & types first!
        recheck_ledger_sha256 = _req_str(recheck, "ledger_sha256")
        recheck_ledger_writable = _req_bool(recheck, "ledger_writable")
        s3_health_reachable = _req_bool(recheck, "live_health_reachable")
        s3_health_build_id = _req_str(recheck, "live_health_build_id", allow_empty=True)
        s3_evidence_dir = _req_str(recheck, "evidence_dir")
        s3_evidence_lexists = _req_bool(recheck, "evidence_lexists")
        s3_db_parent_error = _req_str(recheck, "db_parent_error", allow_empty=True)
        s3_bk_parent_error = _req_str(recheck, "backups_parent_error", allow_empty=True)
        if type(recheck.get("db_parent_chain")) is not list:
            raise ValueError("step 3 db_parent_chain must be a list")
        if type(recheck.get("backups_parent_chain")) is not list:
            raise ValueError("step 3 backups_parent_chain must be a list")
        recheck_size = _req_int(recheck, "backup_size_bytes", min_value=0)
        recheck_dev = _req_int(recheck, "backup_dev", min_value=0)
        recheck_ino = _req_int(recheck, "backup_ino", min_value=0)
        recheck_nlink = _req_int(recheck, "backup_nlink", min_value=0)
        recheck_bk_sha = _req_str(recheck, "backup_sha256", allow_empty=True)
        recheck_bk_symlink = _req_bool(recheck, "backup_is_symlink")
        s3_db_is_regular = _req_bool(recheck, "db_is_regular")
        s3_sidecars_ok = _req_bool(recheck, "sidecars_ok")
        s3_sidecar_error = _req_str(recheck, "sidecar_error", allow_empty=True)
        s3_docker_ok = _req_bool(recheck, "docker_images_ok")
        s3_docker_errors = _req_str_list(recheck, "docker_image_errors")
        live_db_size = _req_int(recheck, "live_db_size_bytes", min_value=0)
        _req_str(recheck, "disk_root")
        free_bytes = _req_int(recheck, "free_bytes", min_value=0)

        # 3.1 Mandatory ledger_sha256 + ledger_writable + live health version check
        if not SHA256_HEX_RE.fullmatch(recheck_ledger_sha256) or recheck_ledger_sha256 != step1_ledger_sha256:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason="release-history.jsonl changed after preflight (concurrent release detected); halting before stop",
                steps=steps,
            )

        if not recheck_ledger_writable:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason="release-history.jsonl became unwritable before stop; halting",
                steps=steps,
            )

        s3_live_err = _check_live_version_gate(
            live_health_reachable=s3_health_reachable,
            live_health_build_id=s3_health_build_id,
            expected_b_build_id=expected_build_id,
            expected_c_build_id=expected_c_build_id,
        )
        if s3_live_err:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(path=path_label, step=3, reason=s3_live_err, steps=steps)

        # 3.2 Canonical evidence_dir identity (strict literal equality) + evidence lexists + parent dir chains
        if not _is_strict_canonical_abs_path(s3_evidence_dir) or s3_evidence_dir != expected_canonical_evidence:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason=(
                    f"step 3 evidence_dir ({s3_evidence_dir!r}) is non-canonical or does not equal "
                    f"expected ({expected_canonical_evidence!r})"
                ),
                steps=steps,
            )
        if s3_evidence_lexists:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason=f"evidence path appeared after preflight (including dangling symlink): {expected_canonical_evidence}",
                steps=steps,
            )

        if s3_db_parent_error or s3_bk_parent_error:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason=s3_db_parent_error or s3_bk_parent_error,
                steps=steps,
            )

        s3_db_chain = _req_dir_chain(recheck, "db_parent_chain")
        s3_bk_chain = _req_dir_chain(recheck, "backups_parent_chain")
        if s3_db_chain != step1_db_parent_chain or s3_bk_chain != step1_backups_parent_chain:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason="db/ or backups/ parent directory chain changed (dev/ino or symlink swap) before stop; halting",
                steps=steps,
            )

        # 3.3 Local Docker images + regular db_path + regular sidecars (-wal/-shm)
        if not s3_docker_ok:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason=f"local docker engine missing required rollback images before stop: {s3_docker_errors}",
                steps=steps,
            )

        if not s3_db_is_regular:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason="db_path is not a regular file before stop; halting",
                steps=steps,
            )

        if not s3_sidecars_ok:
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason=s3_sidecar_error or "db -wal/-shm sidecar is symlink or non-regular file",
                steps=steps,
            )

        # 3.4 Backup fresh sha256 + (dev, ino, size, nlink==1, non-symlink)
        if (
            recheck_bk_symlink
            or recheck_nlink != 1
            or recheck_size != verified_size
            or not SHA256_HEX_RE.fullmatch(recheck_bk_sha)
            or recheck_bk_sha != verified_sha256
            or (verified_ino > 0 and recheck_ino != verified_ino)
            or (verified_dev > 0 and recheck_dev != verified_dev)
        ):
            steps.append({"step": 3, "name": "check_disk_space", "ok": False, "detail": recheck})
            return _halted(
                path=path_label,
                step=3,
                reason=(
                    "backup content (sha256) or identity (dev/ino/size/nlink/symlink) changed after "
                    "pre-stop verification; halting before stopping qsuited"
                ),
                steps=steps,
            )

        # 3.5 Fresh database filesystem space >= 1.5 * max(live_db_size, backup_size)
        db_size = max(recheck_size, live_db_size)
        required_bytes = math.ceil(db_size * DISK_SAFETY_MULTIPLIER)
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
                    f"insufficient database filesystem free space (free={free_bytes} < required={required_bytes} "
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

        # =====================================================================
        # CROSS STOP BOUNDARY: raw-bytes whole-line 128-bit random nonce
        # QSUITE_STOP_SERVICE_BEGIN:<token> (with forced leading+trailing \n)
        # checked BEFORE UTF-8 decoding is the SOLE stop criterion!
        # =====================================================================
        current_step = 4
        gate.check(doc, "rollback", "before_stop", rid, context["instance"])
        step4_token = secrets.token_hex(16)
        context["stop_token"] = step4_token
        stop_cmd = (
            f"cd {shlex.quote(compose_dir)} && guard=$(cat) && "
            f'checked=$(printf "%s" "$guard" | {guard_cmd} before-stop @) && '
            'test "$checked" = guard-ok:before-stop && '
            f"printf '\\nQSUITE_STOP_SERVICE_BEGIN:%s\\n' {shlex.quote(step4_token)} >&2 && "
            "docker compose -f docker-compose.yml stop qsuited >&2 && "
            f'printf "%s" "$guard" | {guard_cmd} stopped @'
        )
        try:
            stop_proc = _ssh_exec(host, stop_cmd, input_text=guard_script(), raw_bytes=True, runner=runner)
        except (OSError, subprocess.SubprocessError) as exc:
            raise _PreStopHaltError(
                4, f"step 4 failed to invoke SSH before stopping qsuited: {exc}"
            ) from exc
        has_stop_sentinel = _has_exact_stop_sentinel_line(stop_proc.stdout, stop_proc.stderr, step4_token)
        if stop_proc.returncode != 0 or not has_stop_sentinel:
            # Stdout contains the private inventory, even when SSH later fails.
            detail = f"exit {stop_proc.returncode}"
            cause = re.search(r"post-backup changes in [a-z0-9_]+|unverified migration history",
                              _decode_safe(stop_proc.stderr))
            if cause:
                detail += " " + cause.group()
            if not has_stop_sentinel:
                raise _PreStopHaltError(
                    4, f"step 4 stop boundary unconfirmed (no exact nonce sentinel line): {detail}"
                )
            service_stopped = True
            steps.append({"step": 4, "name": "stop_qsuited", "ok": False, "detail": detail})
            raise RuntimeError(f"step 4 stop or inventory verification failed: {detail}")
        service_stopped = True
        try:
            sealed = json.loads(stop_proc.stdout)
            if sealed["token"] != step4_token:
                raise ValueError("wrong stop attempt")
            migration_files.validate_files(sealed["stopped_files"], context["instance"])
            context["stopped_files"] = sealed["stopped_files"]
        except (ValueError, TypeError, KeyError) as exc:
            raise RuntimeError("step 4 missing or invalid stopped file receipt") from exc
        steps.append({"step": 4, "name": "stop_qsuited", "ok": True})

        # Step 5: One-shot container atomic restore + COMPLETE literal canonical receipt contract!
        current_step = 5
        restore_b64 = base64.b64encode(CONTAINER_RESTORE_PY.encode("utf-8")).decode("ascii")
        gate.check(doc, "rollback", "before_restore", rid, context["instance"])
        step5_cmd = (
            f"cd {shlex.quote(compose_dir)} && guard=$(cat) && "
            f'checked=$(printf "%s" "$guard" | {guard_cmd} before-restore @) && '
            'printf "%s" "$checked" | '
            f"docker run --rm -i -v {shlex.quote(compose_dir)}:/data/qsuite "
            f"-v {shlex.quote(compose_dir)}:/evidence:ro --entrypoint python3 {shlex.quote(prev_image)} "
            f"-c \"import base64; exec(base64.b64decode('{restore_b64}').decode())\" "
            f"/data/qsuite {shlex.quote(db_relpath)} {shlex.quote(expected_backup_name)} "
            f"{shlex.quote(rid)} {keep_rolled_back} {shlex.quote(verified_sha256)} "
            f"{verified_dev} {verified_ino} {verified_size} {shlex.quote(req_tables_csv)} /evidence "
            f"{migration_snapshot.identifier(migration_snapshot.restore_binding(context))} && "
            f'checked=$(printf "%s" "$guard" | {guard_cmd} after-restore @) && '
            'test "$checked" = guard-ok:after-restore'
        )
        restore_proc = _ssh_exec(host, step5_cmd, input_text=guard_script(), runner=runner)
        if restore_proc.returncode != 0:
            detail = f"restore or read-back check failed (exit {restore_proc.returncode})"
            steps.append(
                {"step": 5, "name": "container_restore_db", "ok": False, "detail": detail}
            )
            raise RuntimeError(f"step 5 container DB restore failed: {detail}")
        try:
            restore_doc = json.loads(restore_proc.stdout)
        except json.JSONDecodeError as exc:
            steps.append(
                {"step": 5, "name": "container_restore_db", "ok": False, "detail": str(exc)}
            )
            raise RuntimeError(f"step 5 container DB restore returned invalid JSON: {exc}") from exc

        # Enforce complete mandatory Step 5 receipt contract with ZERO normpath forgiveness!
        if type(restore_doc) is not dict or restore_doc.get("ok") is not True:
            steps.append(
                {"step": 5, "name": "container_restore_db", "ok": False, "detail": restore_doc}
            )
            raise RuntimeError(
                "step 5 container DB restore reported non-ok result (refusing Step 6)"
            )
        expected_files = [Path(db_relpath).name + suffix for suffix, entry in
                          zip(migration_files.SUFFIXES, context["stopped_files"], strict=True) if entry]
        if (restore_doc.get("stopped_files") != context["stopped_files"]
                or restore_doc.get("moved_files") != expected_files):
            raise RuntimeError("step 5 archived file list differs from stopped generation")
        s5_sha = restore_doc.get("restored_sha256")
        if type(s5_sha) is not str or not SHA256_HEX_RE.fullmatch(s5_sha) or s5_sha != verified_sha256:
            steps.append(
                {"step": 5, "name": "container_restore_db", "ok": False, "detail": restore_doc}
            )
            raise RuntimeError(
                f"step 5 missing or mismatched restored_sha256: got {s5_sha!r}, expected {verified_sha256!r}"
            )
        s5_qc = restore_doc.get("quick_check")
        if type(s5_qc) is not str or s5_qc != "ok":
            steps.append(
                {"step": 5, "name": "container_restore_db", "ok": False, "detail": restore_doc}
            )
            raise RuntimeError(f"step 5 missing or non-ok quick_check: {s5_qc!r}")

        db_basename = os.path.basename(db_relpath)
        expected_container_evidence = f"/data/qsuite/backups/rolled-back-{rid}"
        expected_canonical_evidence_path = f"{expected_canonical_evidence}/{db_basename}"
        expected_container_evidence_path = f"{expected_container_evidence}/{db_basename}"
        expected_container_db = f"/data/qsuite/{db_relpath}"
        expected_container_bk = f"/data/qsuite/backups/{expected_backup_name}"

        s5_ev = restore_doc.get("evidence_dir")
        if not _is_strict_canonical_abs_path(s5_ev) or s5_ev not in {
            expected_canonical_evidence,
            expected_container_evidence,
        }:
            steps.append(
                {"step": 5, "name": "container_restore_db", "ok": False, "detail": restore_doc}
            )
            raise RuntimeError(
                f"step 5 missing or non-canonical evidence_dir: got {s5_ev!r}, expected {expected_canonical_evidence!r}"
            )

        s5_ev_path = restore_doc.get("evidence_path")
        expected_ev_path_for_ev = f"{s5_ev}/{db_basename}"
        if (
            not _is_strict_canonical_abs_path(s5_ev_path)
            or s5_ev_path not in {expected_canonical_evidence_path, expected_container_evidence_path}
            or s5_ev_path != expected_ev_path_for_ev
        ):
            steps.append(
                {"step": 5, "name": "container_restore_db", "ok": False, "detail": restore_doc}
            )
            raise RuntimeError(
                f"step 5 missing, conflicting, or non-canonical evidence_path: got {s5_ev_path!r}, expected {expected_ev_path_for_ev!r}"
            )

        # Require host vs container prefix consistency across evidence_dir, db_path, and restored_from
        use_container_prefix = s5_ev == expected_container_evidence and expected_canonical_evidence != expected_container_evidence
        exp_db = expected_container_db if use_container_prefix else expected_canonical_db_path
        exp_bk = expected_container_bk if use_container_prefix else expected_canonical_bk_path

        s5_db = restore_doc.get("db_path")
        if not _is_strict_canonical_abs_path(s5_db) or s5_db != exp_db:
            steps.append(
                {"step": 5, "name": "container_restore_db", "ok": False, "detail": restore_doc}
            )
            raise RuntimeError(
                f"step 5 missing or non-canonical db_path: got {s5_db!r}, expected {exp_db!r}"
            )

        s5_from = restore_doc.get("restored_from")
        if not _is_strict_canonical_abs_path(s5_from) or s5_from != exp_bk:
            steps.append(
                {"step": 5, "name": "container_restore_db", "ok": False, "detail": restore_doc}
            )
            raise RuntimeError(
                f"step 5 missing or non-canonical restored_from: got {s5_from!r}, expected {exp_bk!r}"
            )
        steps.append(
            {"step": 5, "name": "container_restore_db", "ok": True, "detail": restore_doc}
        )

        # Step 6: Switch back to locked target B (passing locked --verified-backup!)
        current_step = 6
        encoded = base64.b64encode(json.dumps(context).encode()).decode()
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
                service_already_stopped=True,
                verified_backup_path=backup_real_path,
                snapshot_context=encoded,
                gate_identity=gate.identity,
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
                snapshot_context=encoded,
                gate=gate,
                health_timeout=health_timeout,
                service_already_stopped=True,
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
        current_step = 7
        health_doc = _verify_live_build_id(host, expected_build_id, runner=runner)
        _append_rollback(host, dict(compose_dir=compose_dir, restore_sha=restore_full_sha,
                                  restore_short=norm_prev, restore_build_id=expected_build_id,
                                  failed_target_sha=resolved_target_full_sha, has_migration=True,
                                  backup_path=backup_real_path, expected_ledger_sha256=step1_ledger_sha256), runner)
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
            "evidence_path": restore_doc.get("evidence_path"),
            "restored_from": backup_real_path,
            "steps": steps,
        }
    except Exception as exc:
        if not service_stopped:
            halt_step = exc.step if isinstance(exc, _PreStopHaltError) else current_step
            reason = exc.reason if isinstance(exc, _PreStopHaltError) else str(exc)
            steps.append({"step": halt_step, "name": "pre_stop_halt", "ok": False, "reason": reason})
            return _halted(path=path_label, step=halt_step, reason=reason, steps=steps)
        raise


def _parse_int_arg(raw: str, name: str) -> int:
    try:
        return int(raw)
    except ValueError as exc:
        raise _PreStopHaltError(0, f"{name} must be an integer, got: {raw!r}") from exc


def main(argv: list[str] | None = None) -> int:
    os.environ.pop("QSUITE_MIGRATION_START_PHASE", None)
    os.environ.pop("QSUITE_MIGRATION_PULL_RECEIPT", None)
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
    parser.add_argument("--prev-short", required=True, help="Target stable prefix or full SHA (B)")
    parser.add_argument("--target-short", default="", help="Failed release prefix or full SHA (C)")
    parser.add_argument("--prev-sha", default=None, help="Optional full SHA of B for strict prefix check")
    parser.add_argument("--target-sha", default=None, help="Optional full SHA of C for strict prefix check")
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
    parser.add_argument(
        "--update-remote-progress",
        action="store_true",
        help="Atomically update <compose-dir>/current_release.json on rollback completion (non-fatal)",
    )
    parser.add_argument(
        "--progress-file",
        type=Path,
        default=None,
        help="Optional local current_release.json path to update on rollback completion",
    )
    parser.add_argument(
        "--started-at",
        default=None,
        help="Optional release start timestamp (UTC RFC3339) preserved in current_release.json",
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
            update_remote_progress=args.update_remote_progress,
            progress_file=args.progress_file,
            started_at=args.started_at,
        )
    except Exception as exc:
        err = {
            "status": "failed",
            "stopped_service": True,
            "qsuited_stopped": _observed_stopped(args.host),
            "error": str(exc),
            "reason": str(exc),
        }
        if args.json:
            print(json.dumps(err, ensure_ascii=False, separators=(",", ":")))
        else:
            print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if result.get("status") == "halted" and result.get("halted_at_step") in (2, 4):
        # The stop nonce describes a boundary witnessed by the client. A lost
        # SSH stream can hide it, even if the remote process already exited.
        result["qsuited_stopped"] = _observed_stopped(args.host)
    if args.json:
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    else:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("status") == "rolled_back" else 2


if __name__ == "__main__":
    raise SystemExit(main())
