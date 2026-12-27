#!/usr/bin/env python3
"""Bounded state, log truncation, and rolling GC utilities (§4.5 retention policy)."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

MAX_BLOCKED_COMMITS = 50
MAX_LOG_BYTES = 10 * 1024 * 1024  # 10 MiB
KEEP_VERIFIED_RUNS = 30
KEEP_INCIDENT_RUNS = 20
HISTORY_ROTATE_BYTES = 5 * 1024 * 1024  # 5 MiB
HISTORY_KEEP_LINES = 2000
KEEP_ROLLED_BACK_DIRS = 2

CURRENT_RELEASE_FILENAME = "current_release.json"
CURRENT_RELEASE_SCHEMA_VERSION = 1

ACTIVE_RELEASE_STAGES: tuple[str, ...] = (
    "preflight",
    "building",
    "backing_up",
    "cutting_over",
    "observing",
    "cli_updating",
)
TERMINAL_RELEASE_STAGES: tuple[str, ...] = (
    "succeeded",
    "rolled_back",
    "halted",
)
RELEASE_STAGES: frozenset[str] = frozenset(ACTIVE_RELEASE_STAGES + TERMINAL_RELEASE_STAGES)
RELEASE_ACTIONS: frozenset[str] = frozenset({"deploy", "rollback"})
OBSERVATION_VERDICTS: frozenset[str] = frozenset({"healthy", "needs_review", "hard_rollback"})

_SSH_PROGRESS_OPTS: tuple[str, ...] = (
    "-T",
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=10",
    "-o",
    "ServerAliveInterval=10",
    "-o",
    "ServerAliveCountMax=2",
)
_SAFE_SHA_RE = re.compile(r"^[0-9a-f]{7,64}$")
_SAFE_RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SAFE_BUILD_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_RFC3339_TS_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$"
)
_SENSITIVE_ID_SUBSTRINGS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "bearer",
    "private_key",
    "credential",
    "authorization",
)
_SENSITIVE_KV_RE = re.compile(
    r"(?i)(?:[A-Za-z0-9_.-]*[_-])?("
    r"password|passwd|pwd|token|secret|api[_-]?key|access[_-]?key|private[_-]?key|"
    r"auth[_-]?token|session[_-]?secret|tushare[_-]?token|authorization|cookie|credential|dsn"
    r")(?:[_-][A-Za-z0-9_.-]*)?([\"']?\s*[:=]\s*)(?:(?:Bearer|Basic|Token|Digest)\s+)?"
    r"(?:\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|[^\s,;)\]}，；。：（）【】《》、！？“”‘’]+)"
)
_AUTH_SCHEME_RE = re.compile(
    r"(?i)\b(Bearer|Basic)(\s+)(?:\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|[^\s,;)\]}\"'，；。：（）【】《》、！？“”‘’]+)"
)
_QUOTED_ABS_PATH_RE = re.compile(
    r"([\"'])(?:file://|~/|/[A-Za-z0-9._~+@%-]|[A-Za-z]:[\\/])[^\"']*\1"
)
_CJK_PUNCT = frozenset("，；。：（）【】《》、！？“”‘’")
_HARD_SPAN_STOPS = frozenset("\r\n,;\"'`<>{}") | _CJK_PUNCT
_MAX_PATH_SPAN_CHARS = 4096

VERIFIED_OUTCOMES: frozenset[str] = frozenset(
    {"verified", "healthy", "up_to_date", "skipped"}
)
INCIDENT_OUTCOMES: frozenset[str] = frozenset(
    {"rolled_back", "rollback", "failed", "halted", "needs_review", "incident"}
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _atomic_write_bytes(path: Path, data: bytes, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.tmp.{os.getpid()}"
    try:
        with open(tmp_path, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        if mode is not None:
            os.chmod(tmp_path, mode)
        os.replace(tmp_path, path)
    except Exception:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def default_release_state() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "last_deployed_sha": None,
        "last_checked_sha": None,
        "last_cli_sync": {},
        "blocked_commits": [],
        "updated_at": None,
    }


def load_release_state(path: Path) -> dict[str, Any]:
    """Load Mac mini ``release-state.json``, returning defaults if absent."""
    if not path.is_file():
        return default_release_state()
    raw = path.read_text(encoding="utf-8")
    doc = json.loads(raw)
    if not isinstance(doc, dict):
        raise ValueError(f"release state must be a JSON object: {path}")
    merged = default_release_state()
    merged.update(doc)
    blocked = merged.get("blocked_commits")
    if not isinstance(blocked, list):
        raise ValueError(f"blocked_commits must be a JSON array: {path}")
    return merged


def save_release_state(
    path: Path,
    state: dict[str, Any],
    *,
    max_blocked: int = MAX_BLOCKED_COMMITS,
) -> dict[str, Any]:
    """Atomically write ``release-state.json`` with FIFO cap on ``blocked_commits``."""
    if max_blocked < 1:
        raise ValueError(f"max_blocked must be >= 1, got {max_blocked}")
    out = default_release_state()
    out.update(state)
    blocked = list(out.get("blocked_commits") or [])
    if len(blocked) > max_blocked:
        blocked = blocked[-max_blocked:]
    out["blocked_commits"] = blocked
    out["updated_at"] = utc_now_iso()
    payload = (json.dumps(out, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    _atomic_write_bytes(path, payload)
    return out


def record_blocked_commit(
    path: Path,
    commit: str,
    reason: str,
    *,
    release_id: str | None = None,
    max_blocked: int = MAX_BLOCKED_COMMITS,
) -> dict[str, Any]:
    """Append or refresh a blocked commit entry and enforce the FIFO rolling cap."""
    commit = commit.strip()
    if not commit:
        raise ValueError("commit must not be empty")
    state = load_release_state(path)
    blocked = [
        entry
        for entry in state.get("blocked_commits", [])
        if not (isinstance(entry, dict) and entry.get("commit") == commit)
    ]
    blocked.append(
        {
            "commit": commit,
            "short_sha": commit[:12],
            "reason": reason,
            "release_id": release_id,
            "blocked_at": utc_now_iso(),
        }
    )
    state["blocked_commits"] = blocked
    return save_release_state(path, state, max_blocked=max_blocked)


def is_commit_blocked(state: dict[str, Any], commit: str) -> bool:
    """Return True if ``commit`` (full or 12-char short SHA) is in ``blocked_commits``."""
    commit = commit.strip()
    if not commit:
        return False
    for entry in state.get("blocked_commits") or []:
        if isinstance(entry, str):
            if entry == commit or (len(commit) == 12 and entry[:12] == commit):
                return True
        elif isinstance(entry, dict):
            stored = str(entry.get("commit") or "")
            stored_short = str(entry.get("short_sha") or stored[:12])
            if stored == commit or (len(commit) == 12 and stored_short == commit):
                return True
    return False


def _decode_utf8_prefix(data: bytes, limit: int) -> bytes:
    if limit <= 0:
        return b""
    chunk = data[:limit]
    return chunk.decode("utf-8", errors="ignore").encode("utf-8")


def _decode_utf8_suffix(data: bytes, limit: int) -> bytes:
    if limit <= 0:
        return b""
    chunk = data[-limit:]
    return chunk.decode("utf-8", errors="ignore").encode("utf-8")


def truncate_log_bytes(
    raw: bytes, *, max_bytes: int = MAX_LOG_BYTES
) -> tuple[bytes, bool, int]:
    """Hard-cap log bytes to ``max_bytes`` while retaining head + tail excerpts."""
    if max_bytes < 64:
        raise ValueError(f"max_bytes must be >= 64, got {max_bytes}")
    original_len = len(raw)
    if original_len <= max_bytes:
        return raw, False, 0

    dropped_est = original_len - max_bytes
    marker = (
        f"\n... [TRUNCATED: dropped ~{dropped_est} bytes; "
        f"original={original_len} bytes, limit={max_bytes} bytes] ...\n"
    ).encode("utf-8")

    if len(marker) >= max_bytes:
        trimmed = _decode_utf8_prefix(marker, max_bytes)
        return trimmed, True, original_len - len(trimmed)

    budget = max_bytes - len(marker)
    head_budget = budget // 2
    tail_budget = budget - head_budget
    head = _decode_utf8_prefix(raw, head_budget)
    tail = _decode_utf8_suffix(raw, tail_budget)
    dropped = max(0, original_len - len(head) - len(tail))
    final_marker = (
        f"\n... [TRUNCATED: dropped {dropped} bytes; "
        f"original={original_len} bytes, limit={max_bytes} bytes] ...\n"
    ).encode("utf-8")
    if len(head) + len(final_marker) + len(tail) > max_bytes:
        overflow = len(head) + len(final_marker) + len(tail) - max_bytes
        if overflow <= len(tail):
            tail = _decode_utf8_suffix(tail, len(tail) - overflow)
        else:
            tail = b""
            head = _decode_utf8_prefix(head, max(0, max_bytes - len(final_marker)))
    result = head + final_marker + tail
    return result, True, dropped


def write_bounded_log(
    log_path: Path,
    content: str | bytes,
    *,
    max_bytes: int = MAX_LOG_BYTES,
) -> dict[str, Any]:
    """Write a run log file capped at ``max_bytes`` (default 10 MiB)."""
    raw = content.encode("utf-8") if isinstance(content, str) else content
    bounded, truncated, dropped = truncate_log_bytes(raw, max_bytes=max_bytes)
    _atomic_write_bytes(log_path, bounded)
    return {
        "path": str(log_path),
        "original_bytes": len(raw),
        "written_bytes": len(bounded),
        "truncated": truncated,
        "dropped_bytes": dropped,
    }


def append_bounded_jsonl(
    log_path: Path,
    record: dict[str, Any],
    *,
    max_bytes: int = MAX_LOG_BYTES,
) -> dict[str, Any]:
    """Append a JSONL record while enforcing a strict ``max_bytes`` cap."""
    if max_bytes < 128:
        raise ValueError(f"max_bytes must be >= 128, got {max_bytes}")
    line_bytes = (
        json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
    ).encode("utf-8")
    existing = log_path.read_bytes() if log_path.is_file() else b""
    combined = existing + line_bytes
    if len(combined) <= max_bytes:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with open(log_path, "ab") as fh:
            fh.write(line_bytes)
        return {
            "path": str(log_path),
            "written_bytes": len(combined),
            "truncated": False,
        }

    # Compact keeping head lines + valid JSON truncation marker + tail lines.
    lines = [ln for ln in combined.splitlines(keepends=True) if ln.strip()]
    marker_stub = (
        json.dumps(
            {"_truncated": True, "limit_bytes": max_bytes, "dropped_lines": 0},
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")

    # Reserve generous room for the actual dropped_lines count digits.
    marker_reserve = len(marker_stub) + 32
    budget = max(0, max_bytes - marker_reserve)
    head_budget = budget // 3
    tail_budget = budget - head_budget

    head_lines: list[bytes] = []
    head_size = 0
    head_idx = 0
    while head_idx < len(lines) and head_size + len(lines[head_idx]) <= head_budget:
        head_lines.append(lines[head_idx])
        head_size += len(lines[head_idx])
        head_idx += 1

    tail_lines: list[bytes] = []
    tail_size = 0
    tail_idx = len(lines) - 1
    while tail_idx >= head_idx and tail_size + len(lines[tail_idx]) <= tail_budget:
        tail_lines.append(lines[tail_idx])
        tail_size += len(lines[tail_idx])
        tail_idx -= 1
    tail_lines.reverse()

    dropped_lines = max(0, tail_idx - head_idx + 1)
    marker = (
        json.dumps(
            {
                "_truncated": True,
                "limit_bytes": max_bytes,
                "dropped_lines": dropped_lines,
            },
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")

    compacted = b"".join(head_lines) + marker + b"".join(tail_lines)
    if len(compacted) > max_bytes:
        # Single huge line fallback: keep only marker (or truncated tail).
        compacted = marker if len(marker) <= max_bytes else marker[:max_bytes]
    _atomic_write_bytes(log_path, compacted)
    return {
        "path": str(log_path),
        "written_bytes": len(compacted),
        "truncated": True,
        "dropped_lines": dropped_lines,
    }


def prepare_run_dir(runs_root: Path, release_id: str) -> Path:
    run_dir = runs_root / release_id
    run_dir.mkdir(parents=True, exist_ok=True)
    return run_dir


def write_run_manifest(run_dir: Path, manifest: dict[str, Any]) -> Path:
    run_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = run_dir / "manifest.json"
    out = dict(manifest)
    out.setdefault("updated_at", utc_now_iso())
    payload = (json.dumps(out, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    _atomic_write_bytes(manifest_path, payload)
    return manifest_path


def _classify_run_dir(run_dir: Path) -> str:
    manifest_path = run_dir / "manifest.json"
    if manifest_path.is_file():
        try:
            doc = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            doc = None
        if isinstance(doc, dict):
            outcome = str(doc.get("outcome") or "").strip().lower()
            if outcome in INCIDENT_OUTCOMES:
                return "incident"
            if outcome in VERIFIED_OUTCOMES:
                return "verified"
    lowered = run_dir.name.lower()
    if any(tok in lowered for tok in ("rollback", "failed", "halted", "incident")):
        return "incident"
    return "verified"


def _dir_size_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for fname in files:
            try:
                total += (Path(root) / fname).stat().st_size
            except OSError:
                continue
    return total


def gc_run_dirs(
    runs_root: Path,
    *,
    keep_verified: int = KEEP_VERIFIED_RUNS,
    keep_incidents: int = KEEP_INCIDENT_RUNS,
    protect: set[str] | None = None,
) -> dict[str, Any]:
    """GC ``runs/<release_id>/`` directories independently for verified vs incident buckets."""
    if keep_verified < 0 or keep_incidents < 0:
        raise ValueError("keep_verified and keep_incidents must be >= 0")
    if not runs_root.is_dir():
        return {
            "runs_root": str(runs_root),
            "kept_verified": [],
            "kept_incidents": [],
            "deleted": [],
            "freed_bytes": 0,
        }

    protected = set(protect or ())
    verified_dirs: list[tuple[int, str, Path]] = []
    incident_dirs: list[tuple[int, str, Path]] = []

    for entry in runs_root.iterdir():
        if entry.is_symlink() or not entry.is_dir():
            continue
        try:
            mtime_ns = entry.stat().st_mtime_ns
        except OSError:
            continue
        bucket = _classify_run_dir(entry)
        item = (mtime_ns, entry.name, entry)
        if bucket == "incident":
            incident_dirs.append(item)
        else:
            verified_dirs.append(item)

    verified_dirs.sort(key=lambda x: (x[0], x[1]), reverse=True)
    incident_dirs.sort(key=lambda x: (x[0], x[1]), reverse=True)

    def _split(
        items: list[tuple[int, str, Path]], limit: int
    ) -> tuple[list[str], list[Path]]:
        kept_names: set[str] = {name for _, name, _ in items if name in protected}
        for _, name, _ in items:
            if len(kept_names) >= limit:
                break
            kept_names.add(name)
        kept_ordered = [name for _, name, _ in items if name in kept_names]
        to_delete = [path for _, name, path in items if name not in kept_names]
        return kept_ordered, to_delete

    kept_verified, del_verified = _split(verified_dirs, keep_verified)
    kept_incidents, del_incidents = _split(incident_dirs, keep_incidents)

    deleted: list[str] = []
    freed_bytes = 0
    for path in del_verified + del_incidents:
        freed_bytes += _dir_size_bytes(path)
        shutil.rmtree(path, ignore_errors=False)
        deleted.append(path.name)

    return {
        "runs_root": str(runs_root),
        "kept_verified": kept_verified,
        "kept_incidents": kept_incidents,
        "deleted": deleted,
        "freed_bytes": freed_bytes,
    }


def rotate_release_history_jsonl(
    path: Path,
    *,
    max_bytes: int = HISTORY_ROTATE_BYTES,
    keep_lines: int = HISTORY_KEEP_LINES,
) -> dict[str, Any]:
    """Rotate ``release-history.jsonl`` to ``.1`` when larger than ``max_bytes``."""
    if max_bytes < 1 or keep_lines < 1:
        raise ValueError("max_bytes and keep_lines must be >= 1")
    if not path.is_file():
        return {
            "path": str(path),
            "rotated": False,
            "size_bytes": 0,
            "kept_lines": 0,
            "archive_path": None,
        }

    st = path.stat()
    size_bytes = st.st_size
    if size_bytes <= max_bytes:
        raw_lines = [
            ln for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()
        ]
        return {
            "path": str(path),
            "rotated": False,
            "size_bytes": size_bytes,
            "kept_lines": len(raw_lines),
            "archive_path": None,
        }

    raw_bytes = path.read_bytes()
    all_lines = [ln for ln in raw_bytes.decode("utf-8").splitlines() if ln.strip()]
    if len(all_lines) <= keep_lines:
        # Idempotent guard: when the active file already has <= keep_lines (e.g. 2000
        # wide records > 5 MiB), there is nothing excess to truncate; never clobber `.1`.
        return {
            "path": str(path),
            "rotated": False,
            "reason": "no_excess_lines",
            "size_bytes": size_bytes,
            "kept_lines": len(all_lines),
            "archive_path": None,
        }

    archive_path = path.with_name(f"{path.name}.1")
    file_mode = st.st_mode & 0o777
    _atomic_write_bytes(archive_path, raw_bytes, mode=file_mode)

    retained = all_lines[-keep_lines:]
    active_bytes = ("\n".join(retained) + ("\n" if retained else "")).encode("utf-8")
    _atomic_write_bytes(path, active_bytes, mode=file_mode)

    return {
        "path": str(path),
        "rotated": True,
        "original_bytes": size_bytes,
        "new_bytes": len(active_bytes),
        "original_lines": len(all_lines),
        "kept_lines": len(retained),
        "archive_path": str(archive_path),
    }


def gc_rolled_back_dirs(
    backups_dir: Path,
    *,
    keep: int = KEEP_ROLLED_BACK_DIRS,
    protect: set[str] | None = None,
) -> dict[str, Any]:
    """Keep at most ``keep`` newest ``rolled-back-*`` evidence directories."""
    if keep < 1:
        raise ValueError(f"keep must be >= 1, got {keep}")
    if not backups_dir.is_dir():
        return {
            "backups_dir": str(backups_dir),
            "kept": [],
            "deleted": [],
            "freed_bytes": 0,
        }

    protected = set(protect or ())
    candidates: list[tuple[int, str, Path]] = []
    for entry in backups_dir.iterdir():
        if entry.is_symlink() or not entry.is_dir():
            continue
        if not entry.name.startswith("rolled-back-"):
            continue
        try:
            mtime_ns = entry.stat().st_mtime_ns
        except OSError:
            continue
        candidates.append((mtime_ns, entry.name, entry))

    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
    kept_set: set[str] = {name for _, name, _ in candidates if name in protected}
    for _, name, _ in candidates:
        if len(kept_set) >= keep:
            break
        kept_set.add(name)

    kept = [name for _, name, _ in candidates if name in kept_set]
    deleted: list[str] = []
    freed_bytes = 0
    for _, name, path in candidates:
        if name in kept_set:
            continue
        freed_bytes += _dir_size_bytes(path)
        shutil.rmtree(path, ignore_errors=False)
        deleted.append(name)

    return {
        "backups_dir": str(backups_dir),
        "kept": kept,
        "deleted": deleted,
        "freed_bytes": freed_bytes,
    }


_REMOTE_WRITE_CURRENT_RELEASE_PY = r'''
import base64, json, os, stat, sys
from pathlib import Path

compose_dir = Path(sys.argv[1])
payload_bytes = base64.b64decode(sys.argv[2])
json.loads(payload_bytes.decode("utf-8"))
if not compose_dir.is_dir():
    raise SystemExit(f"compose_dir does not exist: {compose_dir}")
target = compose_dir / "current_release.json"
if os.path.lexists(str(target)):
    st = os.lstat(str(target))
    if not stat.S_ISREG(st.st_mode):
        raise SystemExit(f"refusing to overwrite non-regular file: {target}")
tmp = compose_dir / f".current_release.json.tmp.{os.getpid()}"
try:
    with open(tmp, "wb") as fh:
        fh.write(payload_bytes)
        fh.flush()
        os.fsync(fh.fileno())
    os.chmod(tmp, 0o644)
    os.replace(tmp, target)
except Exception:
    try:
        tmp.unlink(missing_ok=True)
    except OSError:
        pass
    raise
'''


def _is_cjk_or_non_ascii_word(ch: str) -> bool:
    return ord(ch) >= 128 and ch not in _CJK_PUNCT


def _path_prefix_len_at(text: str, i: int) -> int:
    n = len(text)
    if i >= n:
        return 0
    invalid_next = " \t\r\n()[]{}'\"`,;<>"
    if text[i : i + 7].lower() == "file://":
        return 7
    if (
        text[i] == "~"
        and i + 2 < n
        and text[i + 1] == "/"
        and text[i + 2] not in invalid_next
        and text[i + 2] not in _CJK_PUNCT
    ):
        return 2
    if (
        text[i].isascii()
        and text[i].isalpha()
        and i + 3 < n
        and text[i + 1] == ":"
        and text[i + 2] in ("\\", "/")
        and text[i + 3] not in invalid_next
        and text[i + 3] not in _CJK_PUNCT
    ):
        return 3
    if (
        text[i] == "/"
        and i + 1 < n
        and text[i + 1] != "/"
        and text[i + 1] not in invalid_next
        and text[i + 1] not in _CJK_PUNCT
    ):
        return 1
    return 0


def _is_path_start_boundary(text: str, i: int) -> bool:
    if i == 0:
        return True
    prev = text[i - 1]
    if ord(prev) >= 128:
        return True
    return prev in " \t\r\n([{\"'`=:,;<"


def _is_colon_prose_delim(text: str, i: int) -> bool:
    return text[i] == ":" and (i + 1 == len(text) or text[i + 1] in (" ", "\t", "\r", "\n"))


def _starts_next_path_or_kv_after_ws(text: str, ws_pos: int) -> bool:
    n = len(text)
    nxt = ws_pos
    while nxt < n and text[nxt] in (" ", "\t"):
        nxt += 1
    if nxt >= n:
        return True
    if _path_prefix_len_at(text, nxt) > 0:
        return True
    if text[nxt : nxt + 10] == "[REDACTED]":
        return True
    for conj in ("and", "or"):
        end_c = nxt + len(conj)
        if text[nxt:end_c].lower() == conj and end_c < n and text[end_c] in (" ", "\t"):
            after = end_c
            while after < n and text[after] in (" ", "\t"):
                after += 1
            if after < n and _path_prefix_len_at(text, after) > 0:
                return True
    t_end = nxt
    hit_colon_prose = False
    while t_end < n and text[t_end] not in " \t\r\n,;\"'`<>(){}[]":
        if _is_colon_prose_delim(text, t_end):
            hit_colon_prose = True
            break
        t_end += 1
    tok = text[nxt:t_end]
    if hit_colon_prose:
        has_path_sep = ("/" in tok) or ("\\" in tok)
        has_ext = any(
            tok[k] == "." and k + 1 < len(tok) and tok[k + 1].isascii() and tok[k + 1].isalpha()
            for k in range(1, len(tok))
        )
        if not has_path_sep and not has_ext:
            return True
    if "=" in tok and "?" not in tok:
        return True
    if tok.lower() in ("bearer", "basic") and t_end < n and text[t_end] in (" ", "\t"):
        after = t_end
        while after < n and text[after] in (" ", "\t"):
            after += 1
        if text[after : after + 10] == "[REDACTED]":
            return True
    return False


def _consume_leaf_segment(text: str, pos: int, limit: int) -> int:
    """Consume a single contiguous leaf segment after a path separator (no spaces)."""
    if pos >= limit:
        return pos
    starts_non_ascii = _is_cjk_or_non_ascii_word(text[pos])
    i = pos
    pdepth = 0
    bdepth = 0
    while i < limit:
        c = text[i]
        if c in (" ", "\t") or c in _HARD_SPAN_STOPS or _is_colon_prose_delim(text, i):
            break
        if c == "(":
            pdepth += 1
            i += 1
        elif c == ")":
            if pdepth > 0:
                pdepth -= 1
                i += 1
            else:
                break
        elif c == "[":
            bdepth += 1
            i += 1
        elif c == "]":
            if bdepth > 0:
                bdepth -= 1
                i += 1
            else:
                break
        elif not starts_non_ascii and _is_cjk_or_non_ascii_word(c) and pdepth == 0 and bdepth == 0:
            break
        else:
            i += 1
    return i


def _match_ext_anchor_at_dot(text: str, dot_pos: int, limit: int) -> int:
    if dot_pos <= 0 or dot_pos + 1 >= limit or text[dot_pos] != ".":
        return 0
    prev = text[dot_pos - 1]
    if prev in " \t\r\n/\\:;,'\"`<>({[":
        return 0
    ext_start = dot_pos + 1
    if not (text[ext_start].isascii() and text[ext_start].isalpha()):
        return 0
    ext_end = ext_start
    while ext_end < limit and ext_end - ext_start < 10:
        c = text[ext_end]
        if c.isascii() and (c.isalnum() or (c == "-" and ext_end > ext_start)):
            ext_end += 1
        else:
            break
    while ext_end > ext_start and text[ext_end - 1] == "-":
        ext_end -= 1
    if ext_end == ext_start:
        return 0
    if ext_end < limit:
        nxt = text[ext_end]
        if nxt == ".":
            compound_end = _match_ext_anchor_at_dot(text, ext_end, limit)
            if compound_end > 0:
                return compound_end
            return 0
        if nxt.isascii() and (nxt.isalnum() or nxt == "_"):
            return 0
    end = ext_end
    if end < limit and text[end] in ("?", "#"):
        end += 1
        while end < limit:
            c = text[end]
            if (
                c in (" ", "\t")
                or c in _HARD_SPAN_STOPS
                or _is_cjk_or_non_ascii_word(c)
                or _is_colon_prose_delim(text, end)
                or c in (")", "]")
            ):
                break
            end += 1
    if end + 1 < limit and text[end] == ":" and text[end + 1].isascii() and text[end + 1].isdigit():
        c_end = end + 1
        while c_end < limit and text[c_end].isascii() and text[c_end].isdigit():
            c_end += 1
        if (
            c_end + 1 < limit
            and text[c_end] == ":"
            and text[c_end + 1].isascii()
            and text[c_end + 1].isdigit()
        ):
            c_end += 1
            while c_end < limit and text[c_end].isascii() and text[c_end].isdigit():
                c_end += 1
        end = c_end
    return end


def _is_step_ratio_slash(text: str, slash_pos: int, start: int, limit: int) -> bool:
    left = slash_pos - 1
    if left < start or not (text[left].isascii() and text[left].isdigit()):
        return False
    while left >= start and text[left].isascii() and text[left].isdigit():
        left -= 1
    if (
        left >= start
        and text[left] not in (" ", "\t", "(")
        and not _is_cjk_or_non_ascii_word(text[left])
    ):
        return False
    right = slash_pos + 1
    if right >= limit or not (text[right].isascii() and text[right].isdigit()):
        return False
    while right < limit and text[right].isascii() and text[right].isdigit():
        right += 1
    return (
        right == limit
        or text[right] in (" ", "\t", ")", "]", ",", ";")
        or ord(text[right]) >= 128
    )


def _consume_bare_path_forward_anchor(text: str, start: int, prefix_len: int) -> int:
    n = len(text)
    max_limit = min(n, start + _MAX_PATH_SPAN_CHARS)

    span_end = start + prefix_len
    pdepth = 0
    bdepth = 0
    while span_end < max_limit:
        c = text[span_end]
        if c in _HARD_SPAN_STOPS or _is_colon_prose_delim(text, span_end):
            break
        if c == "(":
            pdepth += 1
            span_end += 1
        elif c == ")":
            if pdepth > 0:
                pdepth -= 1
                span_end += 1
            else:
                break
        elif c == "[":
            bdepth += 1
            span_end += 1
        elif c == "]":
            if bdepth > 0:
                bdepth -= 1
                span_end += 1
            else:
                break
        elif c in (" ", "\t"):
            if pdepth == 0 and bdepth == 0 and _starts_next_path_or_kv_after_ws(text, span_end):
                break
            span_end += 1
        else:
            span_end += 1

    best_end = _consume_leaf_segment(text, start + prefix_len, span_end)
    i = start + prefix_len
    pdepth = 0
    bdepth = 0
    while i < span_end:
        c = text[i]
        if c == "(":
            pdepth += 1
            i += 1
            continue
        if c == ")":
            if pdepth > 0:
                pdepth -= 1
            i += 1
            continue
        if c == "[":
            bdepth += 1
            i += 1
            continue
        if c == "]":
            if bdepth > 0:
                bdepth -= 1
            i += 1
            continue
        if pdepth == 0 and bdepth == 0:
            if c == "\\" or (c == "/" and not _is_step_ratio_slash(text, i, start, span_end)):
                leaf_end = _consume_leaf_segment(text, i + 1, span_end)
                if leaf_end > best_end:
                    best_end = leaf_end
            elif c == ".":
                ext_end = _match_ext_anchor_at_dot(text, i, span_end)
                if ext_end > best_end:
                    best_end = ext_end
                    i = ext_end
                    continue
        i += 1

    return best_end


def _redact_paths_balanced(text: str) -> str:
    """Redact quoted/unquoted POSIX, ~/, file://, and Windows paths including
    multi-space segments, CJK filenames, and balanced inner parens, preserving prose."""
    text = _QUOTED_ABS_PATH_RE.sub(r"\1<path>\1", text)
    out: list[str] = []
    n = len(text)
    i = 0
    while i < n:
        prefix_len = _path_prefix_len_at(text, i) if _is_path_start_boundary(text, i) else 0
        if prefix_len == 0:
            out.append(text[i])
            i += 1
            continue
        out.append("<path>")
        i = _consume_bare_path_forward_anchor(text, i, prefix_len)
    return "".join(out)


def _sanitize_release_summary(raw: str | None) -> str | None:
    if raw is None:
        return None
    text = " ".join(str(raw).split()).strip()
    if not text:
        return None
    text = _SENSITIVE_KV_RE.sub(
        lambda m: f"{m.group(0)[:m.start(2) - m.start(0)]}{m.group(2)}[REDACTED]",
        text,
    )
    text = _AUTH_SCHEME_RE.sub(r"\1\2[REDACTED]", text)
    text = _redact_paths_balanced(text)
    if len(text) > 240:
        text = text[:237] + "..."
    return text


def _validate_safe_identifier(raw: str, name: str, pattern: re.Pattern[str]) -> str:
    val = (raw or "").strip()
    lower = val.lower()
    if (
        not val
        or ".." in val
        or not pattern.fullmatch(val)
        or any(tok in lower for tok in _SENSITIVE_ID_SUBSTRINGS)
    ):
        raise ValueError(
            f"invalid {name} (must match {pattern.pattern} without '..' or sensitive tokens): {raw!r}"
        )
    return val


def _validate_rfc3339_ts(raw: str, name: str) -> str:
    val = (raw or "").strip()
    if not val or not _RFC3339_TS_RE.fullmatch(val):
        raise ValueError(f"invalid {name} (must be RFC3339 timestamp): {raw!r}")
    try:
        datetime.fromisoformat(val.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"invalid {name} (unparseable RFC3339 timestamp): {raw!r}") from exc
    return val


def _normalize_optional_sha(raw: str | None) -> tuple[str | None, str | None]:
    if raw is None:
        return None, None
    val = raw.strip().lower()
    if not val:
        return None, None
    if not _SAFE_SHA_RE.fullmatch(val):
        raise ValueError(f"invalid commit SHA: {raw!r}")
    return val, val[:12]


def build_current_release_payload(
    *,
    stage: str,
    action: str = "deploy",
    release_id: str | None = None,
    target_sha: str | None = None,
    target_short: str | None = None,
    target_build_id: str | None = None,
    from_sha: str | None = None,
    from_short: str | None = None,
    has_migration: bool = False,
    started_at: str | None = None,
    updated_at: str | None = None,
    finished_at: str | None = None,
    observation: dict[str, Any] | None = None,
    summary: str | None = None,
) -> dict[str, Any]:
    """Validate and build a canonical ``current_release.json`` payload."""
    norm_stage = (stage or "").strip()
    if norm_stage not in RELEASE_STAGES:
        raise ValueError(
            f"invalid release stage {stage!r}; expected one of {sorted(RELEASE_STAGES)}"
        )
    norm_action = (action or "").strip()
    if norm_action not in RELEASE_ACTIONS:
        raise ValueError(
            f"invalid release action {action!r}; expected one of {sorted(RELEASE_ACTIONS)}"
        )

    t_sha, t_short_derived = _normalize_optional_sha(target_sha)
    if target_short is not None and target_short.strip():
        _, t_short = _normalize_optional_sha(target_short)
    else:
        t_short = t_short_derived

    f_sha, f_short_derived = _normalize_optional_sha(from_sha)
    if from_short is not None and from_short.strip():
        _, f_short = _normalize_optional_sha(from_short)
    else:
        f_short = f_short_derived

    if target_build_id is not None and target_build_id.strip():
        t_build_id: str | None = _validate_safe_identifier(
            target_build_id, "target_build_id", _SAFE_BUILD_ID_RE
        )
    elif t_short is not None:
        t_build_id = f"{t_short}-linux-x86_64"
    else:
        t_build_id = None

    now = (
        _validate_rfc3339_ts(updated_at, "updated_at")
        if isinstance(updated_at, str) and updated_at.strip()
        else utc_now_iso()
    )
    start_ts = (
        _validate_rfc3339_ts(started_at, "started_at")
        if isinstance(started_at, str) and started_at.strip()
        else now
    )
    if norm_stage in TERMINAL_RELEASE_STAGES:
        finish_ts: str | None = (
            _validate_rfc3339_ts(finished_at, "finished_at")
            if isinstance(finished_at, str) and finished_at.strip()
            else now
        )
    else:
        finish_ts = None

    obs_obj: dict[str, Any] | None = None
    if observation is not None:
        rnd = observation.get("round")
        total = observation.get("total_rounds")
        verdict = observation.get("last_verdict")
        if isinstance(rnd, bool) or not isinstance(rnd, int) or rnd < 0:
            raise ValueError(f"observation.round must be non-negative int, got {rnd!r}")
        if isinstance(total, bool) or not isinstance(total, int) or total < 1:
            raise ValueError(f"observation.total_rounds must be positive int, got {total!r}")
        if verdict is not None and verdict not in OBSERVATION_VERDICTS:
            raise ValueError(
                f"observation.last_verdict must be one of {sorted(OBSERVATION_VERDICTS)}, got {verdict!r}"
            )
        obs_obj = {
            "round": rnd,
            "total_rounds": total,
            "last_verdict": verdict,
        }

    norm_release_id = (
        _validate_safe_identifier(release_id, "release_id", _SAFE_RELEASE_ID_RE)
        if isinstance(release_id, str) and release_id.strip()
        else f"{start_ts.replace(':', '').replace('-', '')}-{t_short or 'unknown'}"
    )

    return {
        "schema_version": CURRENT_RELEASE_SCHEMA_VERSION,
        "release_id": norm_release_id,
        "action": norm_action,
        "stage": norm_stage,
        "target_sha": t_sha,
        "target_short": t_short,
        "target_build_id": t_build_id,
        "from_sha": f_sha,
        "from_short": f_short,
        "has_migration": bool(has_migration),
        "started_at": start_ts,
        "updated_at": now,
        "finished_at": finish_ts,
        "observation": obs_obj,
        "summary": _sanitize_release_summary(summary),
    }


def write_current_release(path: Path, payload: dict[str, Any]) -> dict[str, Any]:
    """Atomically write ``current_release.json`` (mode 0644, fsync + os.replace)."""
    if os.path.lexists(str(path)) and os.path.islink(str(path)):
        raise ValueError(f"refusing to overwrite symlink: {path}")
    validated = build_current_release_payload(
        stage=str(payload.get("stage") or ""),
        action=str(payload.get("action") or "deploy"),
        release_id=payload.get("release_id"),
        target_sha=payload.get("target_sha"),
        target_short=payload.get("target_short"),
        target_build_id=payload.get("target_build_id"),
        from_sha=payload.get("from_sha"),
        from_short=payload.get("from_short"),
        has_migration=bool(payload.get("has_migration", False)),
        started_at=payload.get("started_at"),
        updated_at=payload.get("updated_at"),
        finished_at=payload.get("finished_at"),
        observation=payload.get("observation"),
        summary=payload.get("summary"),
    )
    data = (json.dumps(validated, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    _atomic_write_bytes(path, data, mode=0o644)
    return validated


def update_remote_current_release(
    *,
    host: str,
    compose_dir: str,
    payload: dict[str, Any],
    ssh_runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    timeout_secs: float = 15.0,
) -> tuple[bool, str | None]:
    """Best-effort atomic update of ``<compose_dir>/current_release.json`` over SSH.

    Never raises on transport/remote errors; callers log a warning and continue.
    """
    try:
        validated = build_current_release_payload(
            stage=str(payload.get("stage") or ""),
            action=str(payload.get("action") or "deploy"),
            release_id=payload.get("release_id"),
            target_sha=payload.get("target_sha"),
            target_short=payload.get("target_short"),
            target_build_id=payload.get("target_build_id"),
            from_sha=payload.get("from_sha"),
            from_short=payload.get("from_short"),
            has_migration=bool(payload.get("has_migration", False)),
            started_at=payload.get("started_at"),
            updated_at=payload.get("updated_at"),
            finished_at=payload.get("finished_at"),
            observation=payload.get("observation"),
            summary=payload.get("summary"),
        )
    except ValueError as exc:
        return False, f"invalid current_release payload: {exc}"

    encoded = base64.b64encode(
        (json.dumps(validated, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    ).decode("ascii")
    cmd = ["ssh", *_SSH_PROGRESS_OPTS, host, "python3", "-", compose_dir, encoded]
    try:
        proc = ssh_runner(
            cmd,
            input=_REMOTE_WRITE_CURRENT_RELEASE_PY,
            capture_output=True,
            text=True,
            timeout=timeout_secs,
            check=False,
        )
    except (subprocess.TimeoutExpired, OSError) as exc:
        return False, f"ssh progress update failed: {exc}"
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()[:300]
        return False, f"remote progress update failed: {detail}"
    return True, None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_gc = sub.add_parser("gc-runs", help="GC runs/<release_id>/ directories")
    p_gc.add_argument("--runs-root", type=Path, required=True)
    p_gc.add_argument("--keep-verified", type=int, default=KEEP_VERIFIED_RUNS)
    p_gc.add_argument("--keep-incidents", type=int, default=KEEP_INCIDENT_RUNS)
    p_gc.add_argument("--protect", action="append", default=[])

    p_rot = sub.add_parser(
        "rotate-history", help="Rotate release-history.jsonl if over 5 MiB"
    )
    p_rot.add_argument("--path", type=Path, required=True)
    p_rot.add_argument("--max-bytes", type=int, default=HISTORY_ROTATE_BYTES)
    p_rot.add_argument("--keep-lines", type=int, default=HISTORY_KEEP_LINES)

    p_blk = sub.add_parser("record-blocked", help="Record a blocked commit in state JSON")
    p_blk.add_argument("--state-file", type=Path, required=True)
    p_blk.add_argument("--commit", required=True)
    p_blk.add_argument("--reason", required=True)
    p_blk.add_argument("--release-id", default=None)
    p_blk.add_argument("--max-blocked", type=int, default=MAX_BLOCKED_COMMITS)

    p_show = sub.add_parser("show-state", help="Print release-state.json")
    p_show.add_argument("--state-file", type=Path, required=True)

    p_rel = sub.add_parser(
        "update-release",
        help="Atomically write or push current_release.json progress",
    )
    p_rel.add_argument("--file", type=Path, default=None, help="Local current_release.json path")
    p_rel.add_argument("--host", default=None, help="Remote SSH host alias")
    p_rel.add_argument("--compose-dir", default="/data/qsuite", help="Remote compose dir")
    p_rel.add_argument("--stage", required=True, choices=sorted(RELEASE_STAGES))
    p_rel.add_argument("--action", default="deploy", choices=sorted(RELEASE_ACTIONS))
    p_rel.add_argument("--release-id", default=None)
    p_rel.add_argument("--target-sha", default=None)
    p_rel.add_argument("--target-short", default=None)
    p_rel.add_argument("--target-build-id", default=None)
    p_rel.add_argument("--from-sha", default=None)
    p_rel.add_argument("--from-short", default=None)
    p_rel.add_argument("--has-migration", action="store_true")
    p_rel.add_argument("--started-at", default=None)
    p_rel.add_argument("--round", dest="obs_round", type=int, default=None)
    p_rel.add_argument("--total-rounds", type=int, default=None)
    p_rel.add_argument("--last-verdict", default=None, choices=sorted(OBSERVATION_VERDICTS))
    p_rel.add_argument("--summary", default=None)

    args = parser.parse_args(argv)

    if args.cmd == "gc-runs":
        res = gc_run_dirs(
            args.runs_root,
            keep_verified=args.keep_verified,
            keep_incidents=args.keep_incidents,
            protect=set(args.protect),
        )
    elif args.cmd == "rotate-history":
        res = rotate_release_history_jsonl(
            args.path,
            max_bytes=args.max_bytes,
            keep_lines=args.keep_lines,
        )
    elif args.cmd == "record-blocked":
        res = record_blocked_commit(
            args.state_file,
            args.commit,
            args.reason,
            release_id=args.release_id,
            max_blocked=args.max_blocked,
        )
    elif args.cmd == "show-state":
        res = load_release_state(args.state_file)
    elif args.cmd == "update-release":
        if bool(args.file) == bool(args.host):
            parser.error("specify exactly one of --file or --host")
        obs: dict[str, Any] | None = None
        if args.obs_round is not None or args.total_rounds is not None or args.last_verdict is not None:
            if args.obs_round is None or args.total_rounds is None:
                parser.error("--round and --total-rounds must both be set when recording observation")
            obs = {
                "round": args.obs_round,
                "total_rounds": args.total_rounds,
                "last_verdict": args.last_verdict,
            }
        payload = build_current_release_payload(
            stage=args.stage,
            action=args.action,
            release_id=args.release_id,
            target_sha=args.target_sha,
            target_short=args.target_short,
            target_build_id=args.target_build_id,
            from_sha=args.from_sha,
            from_short=args.from_short,
            has_migration=args.has_migration,
            started_at=args.started_at,
            observation=obs,
            summary=args.summary,
        )
        if args.file is not None:
            res = write_current_release(args.file, payload)
        else:
            ok, err = update_remote_current_release(
                host=args.host,
                compose_dir=args.compose_dir,
                payload=payload,
            )
            res = {"ok": ok, "error": err, "payload": payload}
            if not ok:
                print(json.dumps(res, ensure_ascii=False, separators=(",", ":")))
                return 1
    else:
        return 2

    print(json.dumps(res, ensure_ascii=False, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
