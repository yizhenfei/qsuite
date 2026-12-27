#!/usr/bin/env python3
"""Layered read-only production observer and deterministic release verdict engine.

Collects runtime telemetry over ``ssh -T -o BatchMode=yes <host>`` without
extracting credentials from the production host. All SQLite queries run in
strict read-only mode (percent-encoded ``mode=ro`` URI + ``PRAGMA query_only=ON``)
against ``<compose_dir>/db/qsuite.db`` using ``light`` probes by default
(O(1) header/page/WAL metadata, O(log N) split rowid boundary seeks,
O(tasks_rows) covering-index status summary, and bounded 5000-row
``task_events`` tail scan; optional ``quick-check-once`` runs
``PRAGMA quick_check`` on round 1 only with a dedicated timeout).
"""

from __future__ import annotations

import argparse
import base64
import json
import sqlite3
import subprocess
import sys
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from state import (  # noqa: E402
    MAX_LOG_BYTES,
    append_bounded_jsonl,
    build_current_release_payload,
    update_remote_current_release,
    utc_now_iso,
    write_current_release,
)

DEFAULT_SSH_HOST = "qsuite-prod"
DEFAULT_COMPOSE_DIR = "/data/qsuite"
DEFAULT_DB_RELPATH = Path("db") / "qsuite.db"
SQLITE_QUERY_TIMEOUT_SECS = 0.65
DEFAULT_QUICK_CHECK_TIMEOUT_SECS = 15.0
SQLITE_CHECK_MODES: tuple[str, ...] = ("light", "quick-check-once")
DEFAULT_SQLITE_CHECK_MODE = "light"
TASK_EVENTS_TAIL_LIMIT = 5000
SQLITE_HEADER_MAGIC = b"SQLite format 3\x00"
CORE_BOUNDARY_TABLES: tuple[str, ...] = (
    "schema_migrations",
    "studies",
    "factors",
    "tasks",
    "task_events",
    "system_alerts",
    "worker_metrics",
)
DEFAULT_HARD_5XX_THRESHOLD = 5
DISK_REVIEW_PCT = 90.0
MEM_REVIEW_PCT = 90.0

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


def default_db_path(compose_dir: str | Path) -> Path:
    return Path(compose_dir) / DEFAULT_DB_RELPATH


def sqlite_ro_uri(db_path: str | Path, *, immutable: bool = False) -> str:
    """Build a percent-encoded SQLite read-only URI safe for ``#``/``?`` filenames."""
    quoted = urllib.parse.quote(str(db_path), safe="/")
    params = "mode=ro&immutable=1" if immutable else "mode=ro"
    return f"file:{quoted}?{params}"


def parse_rfc3339_ns(raw: str) -> int | None:
    """Parse an RFC3339 timestamp with optional fractional seconds up to nanoseconds."""
    text = (raw or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    # Split optional fractional seconds to preserve full nanosecond precision.
    tz_pos = max(text.rfind("+"), text.rfind("-"))
    if tz_pos <= 10:
        return None
    main_part = text[:tz_pos]
    tz_part = text[tz_pos:]
    extra_ns = 0
    if "." in main_part:
        sec_part, frac = main_part.split(".", 1)
        digits = "".join(ch for ch in frac if ch.isdigit())
        padded = (digits + "000000000")[:9]
        micro = int(padded[:6])
        extra_ns = int(padded[6:9])
        iso_str = f"{sec_part}.{micro:06d}{tz_part}"
    else:
        iso_str = f"{main_part}{tz_part}"
    try:
        dt = datetime.fromisoformat(iso_str)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt_utc = dt.astimezone(timezone.utc)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = dt_utc - epoch
    return (
        (delta.days * 86400 + delta.seconds) * 1_000_000_000
        + delta.microseconds * 1_000
        + extra_ns
    )


def next_utc_minute_prefix(deploy_ts: str) -> str:
    """Return ``YYYY-MM-DDTHH:MM`` for the next UTC minute strictly after ``deploy_ts``.

    Enables indexed range scan ``bucket_utc >= ?`` on ``idx_worker_metrics_cleanup(granularity, bucket_utc)``
    while strictly excluding the pre-deploy bucket from the same minute as ``deploy_ts``.
    """
    ns = parse_rfc3339_ns(deploy_ts)
    if ns is None:
        return ""
    minute_epoch_secs = ((ns // 1_000_000_000) // 60 + 1) * 60
    dt = datetime.fromtimestamp(minute_epoch_secs, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M")


def parse_expect_schema(raw_items: list[str] | None) -> dict[str, int]:
    """Parse repeatable ``namespace=version`` expectations into a validated dict."""
    expected: dict[str, int] = {}
    for item in raw_items or []:
        text = str(item).strip()
        if not text:
            continue
        if "=" not in text:
            raise ValueError(f"invalid --expect-schema {item!r}; expected namespace=version")
        ns, ver_str = text.split("=", 1)
        ns = ns.strip()
        ver_str = ver_str.strip()
        if not ns or not ver_str.isdigit() or int(ver_str) < 1:
            raise ValueError(f"invalid --expect-schema {item!r}; expected namespace=<positive int>")
        expected[ns] = int(ver_str)
    return expected


# Remote read-only probe script executed via `ssh -T -o BatchMode=yes <host> python3 - <cfg_b64>`.
# Never reads qsuited.toml or secrets; opens SQLite strictly with percent-encoded mode=ro + PRAGMA query_only=ON.
REMOTE_PROBE_SCRIPT = r'''
import base64
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(cfg.get("compose_dir") or "/data/qsuite")
deploy_ts = str(cfg.get("deploy_ts") or "")
baseline_event_id = cfg.get("baseline_event_id")
has_migration = bool(cfg.get("has_migration", False))
sqlite_check_mode = str(cfg.get("sqlite_check_mode") or "light")
run_quick_check = bool(cfg.get("run_quick_check", False))
query_timeout = float(cfg.get("query_timeout_secs", 0.65))
quick_check_timeout = float(cfg.get("quick_check_timeout_secs", 15.0))
health_url = str(cfg.get("health_url") or "http://127.0.0.1:7878/api/health")
container_name = str(cfg.get("container_name") or "qsuited")
db_path = Path(cfg.get("db_path") or str(compose_dir / "db" / "qsuite.db"))
CORE_BOUNDARY_TABLES = (
    "schema_migrations",
    "studies",
    "factors",
    "tasks",
    "task_events",
    "system_alerts",
    "worker_metrics",
)
TASK_EVENTS_TAIL_LIMIT = 5000
SQLITE_HEADER_MAGIC = b"SQLite format 3\x00"

def parse_rfc3339_ns(raw):
    text = (raw or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    tz_pos = max(text.rfind("+"), text.rfind("-"))
    if tz_pos <= 10:
        return None
    main_part, tz_part = text[:tz_pos], text[tz_pos:]
    extra_ns = 0
    if "." in main_part:
        sec_part, frac = main_part.split(".", 1)
        digits = "".join(ch for ch in frac if ch.isdigit())
        padded = (digits + "000000000")[:9]
        micro = int(padded[:6])
        extra_ns = int(padded[6:9])
        iso_str = f"{sec_part}.{micro:06d}{tz_part}"
    else:
        iso_str = f"{main_part}{tz_part}"
    try:
        dt = datetime.fromisoformat(iso_str)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt_utc = dt.astimezone(timezone.utc)
    delta = dt_utc - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000 + extra_ns

deploy_ns = parse_rfc3339_ns(deploy_ts) if deploy_ts else None
deploy_sec_floor = deploy_ts[:19] if len(deploy_ts) >= 19 else deploy_ts
next_minute_prefix = ""
if deploy_ns is not None:
    next_min_secs = ((deploy_ns // 1_000_000_000) // 60 + 1) * 60
    next_minute_prefix = datetime.fromtimestamp(next_min_secs, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M")

result = {
    "sampled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "container": {},
    "health": {},
    "logs": {},
    "sqlite": {},
    "host": {},
}

# 1. docker inspect qsuited (distinguish probe failure/timeout from genuine container exit)
try:
    proc = subprocess.run(
        ["docker", "inspect", "--format", "{{json .}}", container_name],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        raw_ins = json.loads(proc.stdout)
        state = raw_ins.get("State") or {}
        result["container"] = {
            "exists": True,
            "probe_error": False,
            "running": bool(state.get("Running", False)),
            "status": str(state.get("Status") or "unknown"),
            "restart_count": int(raw_ins.get("RestartCount", 0) or 0),
            "oom_killed": bool(state.get("OOMKilled", False)),
            "exit_code": int(state.get("ExitCode", 0) or 0),
            "started_at": str(state.get("StartedAt") or ""),
            "image": str(raw_ins.get("Image") or ""),
        }
    else:
        err_msg = (proc.stderr or proc.stdout).strip()[:300]
        is_not_found = "no such object" in err_msg.lower() or "no such container" in err_msg.lower()
        result["container"] = {
            "exists": False,
            "probe_error": not is_not_found,
            "running": False,
            "status": "missing" if is_not_found else "inspect_error",
            "restart_count": 0,
            "oom_killed": False,
            "error": err_msg,
        }
except Exception as exc:
    result["container"] = {
        "exists": False,
        "probe_error": True,
        "running": False,
        "status": "inspect_error",
        "restart_count": 0,
        "oom_killed": False,
        "error": str(exc)[:300],
    }

# 2. GET /api/health
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
t0 = time.monotonic()
try:
    req = urllib.request.Request(health_url, method="GET")
    with opener.open(req, timeout=3) as resp:
        raw_body = resp.read().decode("utf-8", errors="replace")
        latency_ms = int((time.monotonic() - t0) * 1000)
        doc = json.loads(raw_body)
        result["health"] = {
            "reachable": True,
            "http_status": int(resp.status),
            "status": doc.get("status") if isinstance(doc, dict) else None,
            "build_id": doc.get("build_id") if isinstance(doc, dict) else None,
            "protocol_version": doc.get("protocol_version") if isinstance(doc, dict) else None,
            "latency_ms": latency_ms,
        }
except urllib.error.HTTPError as exc:
    result["health"] = {
        "reachable": True,
        "http_status": int(exc.code),
        "status": None,
        "build_id": None,
        "latency_ms": int((time.monotonic() - t0) * 1000),
        "error": f"HTTP {exc.code}",
    }
except Exception as exc:
    result["health"] = {
        "reachable": False,
        "http_status": None,
        "status": None,
        "build_id": None,
        "latency_ms": int((time.monotonic() - t0) * 1000),
        "error": str(exc)[:300],
    }

# 3. docker logs --since <deploy_ts>
log_cmd = ["docker", "logs", "--tail", "4000"]
if deploy_ts:
    log_cmd.extend(["--since", deploy_ts])
log_cmd.append(container_name)
HTTP_5XX_RE = re.compile(
    r"(?:\bstatus[=:\s]+5\d{2}\b|\bHTTP/1\.[01]\"\s+5\d{2}\b|\b50[0234]\s+(?:Internal Server Error|Bad Gateway|Service Unavailable|Gateway Timeout)\b)"
)
WORKER_426_RE = re.compile(r"\b426\b|Upgrade Required|protocol.*mismatch", re.IGNORECASE)
try:
    lproc = subprocess.run(
        log_cmd,
        capture_output=True,
        text=True,
        timeout=8,
        check=False,
    )
    if lproc.returncode != 0:
        result["logs"] = {
            "probe_error": True,
            "error": (lproc.stderr or lproc.stdout or f"docker logs exit {lproc.returncode}").strip()[:300],
        }
    else:
        combined_logs = (lproc.stdout or "") + "\n" + (lproc.stderr or "")
        panic_lines = []
        corrupt_lines = []
        fatal_lines = []
        http_5xx_count = 0
        worker_426_count = 0
        for line in combined_logs.splitlines():
            if "panicked at" in line:
                panic_lines.append(line[:240])
            if "SQLITE_CORRUPT" in line or "database disk image is malformed" in line:
                corrupt_lines.append(line[:240])
            if re.search(r"\bFATAL\b", line):
                fatal_lines.append(line[:240])
            if HTTP_5XX_RE.search(line):
                http_5xx_count += 1
            if WORKER_426_RE.search(line):
                worker_426_count += 1
        result["logs"] = {
            "probe_error": False,
            "panic_count": len(panic_lines),
            "sqlite_corrupt_count": len(corrupt_lines),
            "fatal_count": len(fatal_lines),
            "http_5xx_count": http_5xx_count,
            "worker_426_count": worker_426_count,
            "panic_samples": panic_lines[:5],
            "corrupt_samples": corrupt_lines[:5],
            "fatal_samples": fatal_lines[:5],
        }
except Exception as exc:
    result["logs"] = {"probe_error": True, "error": str(exc)[:300]}

# 4. SQLite read-only inspection (percent-encoded mode=ro + PRAGMA query_only=ON)
def run_ro_query(conn, sql, params=(), timeout_override=None):
    budget = query_timeout if timeout_override is None else timeout_override
    busy_ms = max(0, int(round(budget * 1000)))
    conn.execute(f"PRAGMA busy_timeout = {busy_ms};")
    deadline = time.monotonic() + budget
    def _guard():
        return 1 if time.monotonic() > deadline else 0
    conn.set_progress_handler(_guard, 1000)
    try:
        cur = conn.execute(sql, params)
        return cur.fetchall()
    finally:
        conn.set_progress_handler(None, 0)
        if timeout_override is not None:
            try:
                conn.execute(f"PRAGMA busy_timeout = {max(0, int(round(query_timeout * 1000)))};")
            except Exception:
                pass

def _is_sqlite_corrupt_err(exc):
    msg = str(exc).lower()
    return any(tok in msg for tok in ("malformed", "not a database", "corrupt", "file is encrypted", "database disk image"))

def _is_sqlite_timeout_err(exc):
    msg = str(exc).lower()
    return any(tok in msg for tok in ("interrupted", "locked", "busy", "timeout"))

wal_path = Path(f"{db_path}-wal")
db_exists = db_path.is_file()
db_size = db_path.stat().st_size if db_exists else 0
wal_size = wal_path.stat().st_size if wal_path.is_file() else 0

sqlite_info = {
    "db_path": str(db_path),
    "db_exists": db_exists,
    "db_size_bytes": db_size,
    "wal_size_bytes": wal_size,
    "db_empty": db_exists and db_size == 0,
    "check_mode": sqlite_check_mode,
    "integrity_probe": "ok",
    "sqlite_corrupt": False,
    "probe_timeout": False,
    "probe_blocked": False,
    "quick_check": None,
    "quick_check_corrupt": False,
    "quick_check_probe_error": False,
    "meta": {},
    "core_table_probes": {},
    "schema_migrations": {},
    "worker_metrics": {},
    "tasks": {},
    "task_events": {},
    "system_alerts": {},
    "maintenance_events": {},
    "errors": [],
}

def _record_sqlite_exc(label, exc):
    if _is_sqlite_corrupt_err(exc):
        sqlite_info["sqlite_corrupt"] = True
        sqlite_info["integrity_probe"] = "corrupt"
        sqlite_info["errors"].append(f"{label}: corrupt: {exc}")
    elif _is_sqlite_timeout_err(exc):
        sqlite_info["probe_blocked"] = True
        sqlite_info["probe_timeout"] = True
        if sqlite_info["integrity_probe"] == "ok":
            sqlite_info["integrity_probe"] = "timeout"
        sqlite_info["errors"].append(f"{label}: {exc}")
    else:
        if sqlite_info["integrity_probe"] == "ok":
            sqlite_info["integrity_probe"] = "error"
        sqlite_info["errors"].append(f"{label}: {exc}")

if db_exists and not sqlite_info["db_empty"]:
    header_ok = True
    try:
        with open(db_path, "rb") as fh:
            hdr = fh.read(16)
        if db_size < 100 or hdr != SQLITE_HEADER_MAGIC:
            header_ok = False
            sqlite_info["sqlite_corrupt"] = True
            sqlite_info["integrity_probe"] = "corrupt"
            sqlite_info["errors"].append(f"header: invalid SQLite header (size={db_size})")
    except Exception as exc:
        header_ok = False
        sqlite_info["probe_blocked"] = True
        sqlite_info["integrity_probe"] = "error"
        sqlite_info["errors"].append(f"header: {exc}")

    conn = None
    if header_ok:
        try:
            uri = f"file:{urllib.parse.quote(str(db_path), safe='/')}?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=query_timeout)
            conn.execute("PRAGMA query_only = ON;")

            # O(1) page / WAL / schema metadata
            try:
                page_count = int(run_ro_query(conn, "PRAGMA page_count;")[0][0])
                page_size = int(run_ro_query(conn, "PRAGMA page_size;")[0][0])
                freelist_count = int(run_ro_query(conn, "PRAGMA freelist_count;")[0][0])
                journal_mode = str(run_ro_query(conn, "PRAGMA journal_mode;")[0][0]).lower()
                schema_version = int(run_ro_query(conn, "PRAGMA schema_version;")[0][0])
                sqlite_info["meta"] = {
                    "page_count": page_count,
                    "page_size": page_size,
                    "freelist_count": freelist_count,
                    "journal_mode": journal_mode,
                    "schema_version": schema_version,
                }
                if page_count <= 0 or page_size <= 0:
                    sqlite_info["sqlite_corrupt"] = True
                    sqlite_info["integrity_probe"] = "corrupt"
                    sqlite_info["errors"].append(
                        f"meta: invalid page_count={page_count} page_size={page_size}"
                    )
            except Exception as exc:
                _record_sqlite_exc("meta", exc)

            tables = set()
            try:
                tables = {
                    row[0]
                    for row in run_ro_query(
                        conn, "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
            except Exception as exc:
                _record_sqlite_exc("sqlite_master", exc)

            # O(log N) boundary B-tree probes on existing core tables (split MIN/MAX so SQLite uses SEARCH, never SCAN)
            for tbl in CORE_BOUNDARY_TABLES:
                if tbl not in tables:
                    continue
                try:
                    try:
                        brows = run_ro_query(
                            conn,
                            f'SELECT (SELECT MIN(rowid) FROM "{tbl}"), (SELECT MAX(rowid) FROM "{tbl}")',
                        )
                        min_id, max_id = brows[0] if brows else (None, None)
                        sqlite_info["core_table_probes"][tbl] = {
                            "ok": True,
                            "min_rowid": min_id,
                            "max_rowid": max_id,
                        }
                    except sqlite3.OperationalError as op_exc:
                        if "no such column: rowid" in str(op_exc).lower():
                            run_ro_query(conn, f'SELECT 1 FROM "{tbl}" LIMIT 1')
                            sqlite_info["core_table_probes"][tbl] = {"ok": True}
                        else:
                            raise
                except Exception as exc:
                    sqlite_info["core_table_probes"][tbl] = {"ok": False, "error": str(exc)[:200]}
                    _record_sqlite_exc(f"boundary[{tbl}]", exc)

            # Optional explicit single-shot quick_check (never in default light mode)
            if run_quick_check:
                try:
                    qc_rows = run_ro_query(
                        conn,
                        "PRAGMA quick_check;",
                        timeout_override=quick_check_timeout,
                    )
                    qc_vals = [str(r[0]) for r in qc_rows]
                    if qc_vals == ["ok"]:
                        sqlite_info["quick_check"] = "ok"
                    else:
                        sqlite_info["quick_check"] = "; ".join(qc_vals[:5])
                        sqlite_info["quick_check_corrupt"] = True
                        sqlite_info["sqlite_corrupt"] = True
                        sqlite_info["integrity_probe"] = "corrupt"
                except Exception as exc:
                    if _is_sqlite_corrupt_err(exc):
                        sqlite_info["quick_check_corrupt"] = True
                        sqlite_info["sqlite_corrupt"] = True
                        sqlite_info["integrity_probe"] = "corrupt"
                        sqlite_info["quick_check"] = f"corrupt: {exc}"
                    else:
                        sqlite_info["probe_blocked"] = True
                        if _is_sqlite_timeout_err(exc):
                            sqlite_info["probe_timeout"] = True
                            if sqlite_info["integrity_probe"] == "ok":
                                sqlite_info["integrity_probe"] = "timeout"
                        elif sqlite_info["integrity_probe"] == "ok":
                            sqlite_info["integrity_probe"] = "error"
                        sqlite_info["quick_check_probe_error"] = True
                        sqlite_info["quick_check"] = f"error: {exc}"
                        sqlite_info["errors"].append(f"quick_check: {exc}")

            if "schema_migrations" in tables:
                try:
                    rows = run_ro_query(
                        conn,
                        "SELECT namespace, MAX(version) FROM schema_migrations GROUP BY namespace ORDER BY namespace",
                    )
                    sqlite_info["schema_migrations"] = {str(r[0]): int(r[1]) for r in rows}
                except Exception as exc:
                    _record_sqlite_exc("schema_migrations", exc)
            if "worker_metrics" in tables:
                try:
                    if next_minute_prefix:
                        # Indexed range scan on idx_worker_metrics_cleanup(granularity, bucket_utc).
                        rows = run_ro_query(
                            conn,
                            "SELECT COUNT(DISTINCT worker_id), COALESCE(SUM(sample_secs), 0), MAX(bucket_utc) "
                            "FROM worker_metrics WHERE granularity='1m' AND bucket_utc >= ?",
                            (next_minute_prefix,),
                        )
                    else:
                        rows = run_ro_query(
                            conn,
                            "SELECT COUNT(DISTINCT worker_id), COALESCE(SUM(sample_secs), 0), MAX(bucket_utc) "
                            "FROM worker_metrics WHERE granularity='1m' "
                            "AND bucket_utc >= strftime('%Y-%m-%dT%H:%M', 'now', '-10 minutes')",
                        )
                    r0 = rows[0] if rows else (0, 0, None)
                    sqlite_info["worker_metrics"] = {
                        "active_workers": int(r0[0] or 0),
                        "sample_secs_total": int(r0[1] or 0),
                        "latest_bucket_utc": r0[2],
                    }
                except Exception as exc:
                    _record_sqlite_exc("worker_metrics", exc)
            if "tasks" in tables:
                try:
                    status_rows = run_ro_query(
                        conn,
                        "SELECT status, COUNT(*) FROM tasks GROUP BY status",
                    )
                    by_status = {str(r[0]): int(r[1]) for r in status_rows}
                    failed_since = 0
                    if deploy_ts:
                        frows = run_ro_query(
                            conn,
                            "SELECT updated_at FROM tasks WHERE status='failed' AND updated_at >= ?",
                            (deploy_sec_floor,),
                        )
                        if deploy_ns is not None:
                            failed_since = sum(
                                1 for r in frows
                                if (ts_ns := parse_rfc3339_ns(str(r[0] or ""))) is not None and ts_ns >= deploy_ns
                            )
                        else:
                            failed_since = sum(1 for r in frows if str(r[0] or "") >= deploy_ts)
                    sqlite_info["tasks"] = {
                        "by_status": by_status,
                        "running": by_status.get("running", 0),
                        "queued": by_status.get("queued", 0),
                        "failed_since_deploy": failed_since,
                    }
                except Exception as exc:
                    _record_sqlite_exc("tasks", exc)
            if "task_events" in tables:
                try:
                    max_ev_rows = run_ro_query(conn, "SELECT COALESCE(MAX(event_id), 0) FROM task_events")
                    max_event_id = int(max_ev_rows[0][0] or 0) if max_ev_rows else 0
                    if baseline_event_id is not None:
                        erows = run_ro_query(
                            conn,
                            "SELECT event_kind, COUNT(*) FROM task_events WHERE event_id > ? GROUP BY event_kind",
                            (int(baseline_event_id),),
                        )
                        fail_ev_rows = run_ro_query(
                            conn,
                            "SELECT COUNT(*) FROM task_events WHERE to_status='failed' AND event_id > ?",
                            (int(baseline_event_id),),
                        )
                        by_kind = {str(r[0]): int(r[1]) for r in erows}
                        failed_transitions = int(fail_ev_rows[0][0] or 0) if fail_ev_rows else 0
                    elif deploy_ts:
                        # Bounded tail scan via PK index (never full-table scan on created_at).
                        ev_rows = run_ro_query(
                            conn,
                            "SELECT event_kind, to_status, created_at FROM task_events "
                            "ORDER BY event_id DESC LIMIT ?",
                            (TASK_EVENTS_TAIL_LIMIT,),
                        )
                        by_kind = {}
                        failed_transitions = 0
                        for kind, to_status, created_at in ev_rows:
                            if deploy_ns is not None:
                                ts_ns = parse_rfc3339_ns(str(created_at or ""))
                                if ts_ns is None or ts_ns < deploy_ns:
                                    continue
                            elif str(created_at or "") < deploy_ts:
                                continue
                            k = str(kind)
                            by_kind[k] = by_kind.get(k, 0) + 1
                            if to_status == "failed":
                                failed_transitions += 1
                    else:
                        ev_rows = run_ro_query(
                            conn,
                            "SELECT event_kind, to_status, created_at FROM task_events "
                            "ORDER BY event_id DESC LIMIT ?",
                            (TASK_EVENTS_TAIL_LIMIT,),
                        )
                        cutoff_ns = (int(time.time()) - 900) * 1_000_000_000
                        by_kind = {}
                        failed_transitions = 0
                        for kind, to_status, created_at in ev_rows:
                            ts_ns = parse_rfc3339_ns(str(created_at or ""))
                            if ts_ns is not None and ts_ns < cutoff_ns:
                                continue
                            k = str(kind)
                            by_kind[k] = by_kind.get(k, 0) + 1
                            if to_status == "failed":
                                failed_transitions += 1
                    sqlite_info["task_events"] = {
                        "by_kind": by_kind,
                        "failed_transitions": failed_transitions,
                        "max_event_id": max_event_id,
                    }
                except Exception as exc:
                    _record_sqlite_exc("task_events", exc)
            if "system_alerts" in tables:
                try:
                    arows = run_ro_query(
                        conn,
                        "SELECT severity, alert_reason, target_kind, target_id, occurrence_count, last_seen_at "
                        "FROM system_alerts WHERE status='active' ORDER BY last_seen_at DESC LIMIT 20",
                    )
                    active_alerts = [
                        {
                            "severity": str(r[0]),
                            "alert_reason": str(r[1]),
                            "target_kind": str(r[2]),
                            "target_id": str(r[3]),
                            "occurrence_count": int(r[4] or 0),
                            "last_seen_at": str(r[5] or ""),
                        }
                        for r in arows
                    ]
                    since_deploy = []
                    for a in active_alerts:
                        if not deploy_ts:
                            since_deploy.append(a)
                        elif deploy_ns is not None:
                            ts_ns = parse_rfc3339_ns(a["last_seen_at"])
                            if ts_ns is not None and ts_ns >= deploy_ns:
                                since_deploy.append(a)
                        elif a["last_seen_at"] >= deploy_ts:
                            since_deploy.append(a)
                    # Unbounded verdict query for db_integrity_error (never truncated by LIMIT 20).
                    integ_rows = run_ro_query(
                        conn,
                        "SELECT last_seen_at FROM system_alerts "
                        "WHERE status='active' AND alert_reason='db_integrity_error'",
                    )
                    db_integrity_since = 0
                    for (last_seen_raw,) in integ_rows:
                        ts_str = str(last_seen_raw or "")
                        if not deploy_ts:
                            db_integrity_since += 1
                        elif deploy_ns is not None:
                            ts_ns = parse_rfc3339_ns(ts_str)
                            if ts_ns is not None and ts_ns >= deploy_ns:
                                db_integrity_since += 1
                        elif ts_str >= deploy_ts:
                            db_integrity_since += 1
                    sqlite_info["system_alerts"] = {
                        "active_total": len(active_alerts),
                        "active_since_deploy": len(since_deploy),
                        "db_integrity_error_since_deploy": db_integrity_since,
                        "active": active_alerts,
                    }
                except Exception as exc:
                    _record_sqlite_exc("system_alerts", exc)
            if "maintenance_events" in tables:
                try:
                    # StorageMaintenanceWorker writes db_integrity_error into maintenance_events
                    # (is_storage_alert=1, status='pending', event_type='db_integrity_error').
                    mrows = run_ro_query(
                        conn,
                        "SELECT created_at, updated_at, title FROM maintenance_events "
                        "WHERE is_storage_alert = 1 AND status = 'pending' "
                        "AND event_type = 'db_integrity_error'",
                    )
                    maint_integrity_since = 0
                    for created_raw, updated_raw, _title in mrows:
                        c_str = str(created_raw or "")
                        u_str = str(updated_raw or "")
                        if not deploy_ts:
                            maint_integrity_since += 1
                        elif deploy_ns is not None:
                            c_ns = parse_rfc3339_ns(c_str)
                            u_ns = parse_rfc3339_ns(u_str)
                            eff_ns = max([v for v in (c_ns, u_ns) if v is not None], default=None)
                            if eff_ns is not None and eff_ns >= deploy_ns:
                                maint_integrity_since += 1
                        elif max(c_str, u_str) >= deploy_ts:
                            maint_integrity_since += 1
                    sqlite_info["maintenance_events"] = {
                        "active_db_integrity_errors": len(mrows),
                        "db_integrity_error_since_deploy": maint_integrity_since,
                    }
                except Exception as exc:
                    _record_sqlite_exc("maintenance_events", exc)
        except Exception as exc:
            if _is_sqlite_corrupt_err(exc):
                sqlite_info["sqlite_corrupt"] = True
                sqlite_info["quick_check_corrupt"] = True
                sqlite_info["integrity_probe"] = "corrupt"
                sqlite_info["quick_check"] = f"corrupt: {exc}"
            else:
                sqlite_info["probe_blocked"] = True
                if _is_sqlite_timeout_err(exc):
                    sqlite_info["probe_timeout"] = True
                    sqlite_info["integrity_probe"] = "timeout"
                else:
                    sqlite_info["integrity_probe"] = "error"
                if run_quick_check and sqlite_info["quick_check"] is None:
                    sqlite_info["quick_check_probe_error"] = True
                sqlite_info["errors"].append(f"open: {exc}")
        finally:
            if conn is not None:
                conn.close()
result["sqlite"] = sqlite_info

# 5. Host memory and /data disk
host_info = {}
try:
    meminfo = {}
    with open("/proc/meminfo", "r", encoding="utf-8") as fh:
        for line in fh:
            if ":" not in line:
                continue
            k, v = line.split(":", 1)
            parts = v.strip().split()
            if parts and parts[0].isdigit():
                meminfo[k] = int(parts[0]) * 1024
    mem_total = meminfo.get("MemTotal", 0)
    mem_avail = meminfo.get("MemAvailable", meminfo.get("MemFree", 0))
    mem_used = max(0, mem_total - mem_avail)
    mem_used_pct = round((mem_used / mem_total) * 100.0, 2) if mem_total > 0 else 0.0
    host_info["memory"] = {
        "total_bytes": mem_total,
        "available_bytes": mem_avail,
        "used_bytes": mem_used,
        "used_pct": mem_used_pct,
    }
except Exception as exc:
    host_info["memory"] = {"error": str(exc)[:200]}

try:
    disk_root = "/data" if os.path.exists("/data") else str(compose_dir)
    du = shutil.disk_usage(disk_root)
    disk_used_pct = round((du.used / du.total) * 100.0, 2) if du.total > 0 else 0.0
    host_info["data_disk"] = {
        "mount": disk_root,
        "total_bytes": du.total,
        "used_bytes": du.used,
        "free_bytes": du.free,
        "used_pct": disk_used_pct,
    }
except Exception as exc:
    host_info["data_disk"] = {"error": str(exc)[:200]}

result["host"] = host_info
print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
'''


def _is_sqlite_corrupt_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(
        tok in msg
        for tok in (
            "malformed",
            "not a database",
            "corrupt",
            "file is encrypted",
            "database disk image",
        )
    )


def _is_sqlite_timeout_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(tok in msg for tok in ("interrupted", "locked", "busy", "timeout"))


def probe_sqlite_readonly(
    db_path: Path,
    *,
    deploy_ts: str = "",
    baseline_event_id: int | None = None,
    has_migration: bool = False,
    sqlite_check_mode: str = DEFAULT_SQLITE_CHECK_MODE,
    run_quick_check: bool | None = None,
    query_timeout_secs: float = SQLITE_QUERY_TIMEOUT_SECS,
    quick_check_timeout_secs: float = DEFAULT_QUICK_CHECK_TIMEOUT_SECS,
) -> dict[str, Any]:
    """Run local read-only SQLite probe (used directly by unit tests and offline checks)."""
    if sqlite_check_mode not in SQLITE_CHECK_MODES:
        raise ValueError(
            f"invalid sqlite_check_mode {sqlite_check_mode!r}; expected one of {SQLITE_CHECK_MODES}"
        )
    do_quick_check = (
        (sqlite_check_mode == "quick-check-once")
        if run_quick_check is None
        else bool(run_quick_check)
    )
    deploy_ns = parse_rfc3339_ns(deploy_ts) if deploy_ts else None
    deploy_sec_floor = deploy_ts[:19] if len(deploy_ts) >= 19 else deploy_ts
    next_minute_prefix = next_utc_minute_prefix(deploy_ts) if deploy_ts else ""

    db_exists = db_path.is_file()
    db_size = db_path.stat().st_size if db_exists else 0
    wal_path = Path(f"{db_path}-wal")
    wal_size = wal_path.stat().st_size if wal_path.is_file() else 0
    db_empty = db_exists and db_size == 0

    info: dict[str, Any] = {
        "db_path": str(db_path),
        "db_exists": db_exists,
        "db_size_bytes": db_size,
        "wal_size_bytes": wal_size,
        "db_empty": db_empty,
        "check_mode": sqlite_check_mode,
        "integrity_probe": "ok",
        "sqlite_corrupt": False,
        "probe_timeout": False,
        "probe_blocked": False,
        "quick_check": None,
        "quick_check_corrupt": False,
        "quick_check_probe_error": False,
        "meta": {},
        "core_table_probes": {},
        "schema_migrations": {},
        "worker_metrics": {},
        "tasks": {},
        "task_events": {},
        "system_alerts": {},
        "maintenance_events": {},
        "errors": [],
    }
    if not db_exists or db_empty:
        return info

    def _record_exc(label: str, exc: Exception) -> None:
        if _is_sqlite_corrupt_error(exc):
            info["sqlite_corrupt"] = True
            info["integrity_probe"] = "corrupt"
            info["errors"].append(f"{label}: corrupt: {exc}")
        elif _is_sqlite_timeout_error(exc):
            info["probe_blocked"] = True
            info["probe_timeout"] = True
            if info["integrity_probe"] == "ok":
                info["integrity_probe"] = "timeout"
            info["errors"].append(f"{label}: {exc}")
        else:
            if info["integrity_probe"] == "ok":
                info["integrity_probe"] = "error"
            info["errors"].append(f"{label}: {exc}")

    try:
        with open(db_path, "rb") as fh:
            hdr = fh.read(16)
        if db_size < 100 or hdr != SQLITE_HEADER_MAGIC:
            info["sqlite_corrupt"] = True
            info["integrity_probe"] = "corrupt"
            info["errors"].append(f"header: invalid SQLite header (size={db_size})")
            return info
    except Exception as exc:
        info["probe_blocked"] = True
        info["integrity_probe"] = "error"
        info["errors"].append(f"header: {exc}")
        return info

    def _run_query(
        conn: sqlite3.Connection,
        sql: str,
        params: tuple[Any, ...] = (),
        timeout_override: float | None = None,
    ) -> list[tuple[Any, ...]]:
        budget = query_timeout_secs if timeout_override is None else timeout_override
        busy_ms = max(0, int(round(budget * 1000)))
        conn.execute(f"PRAGMA busy_timeout = {busy_ms};")
        deadline = time.monotonic() + budget

        def _guard() -> int:
            return 1 if time.monotonic() > deadline else 0

        conn.set_progress_handler(_guard, 1000)
        try:
            return conn.execute(sql, params).fetchall()
        finally:
            conn.set_progress_handler(None, 0)
            if timeout_override is not None:
                try:
                    base_ms = max(0, int(round(query_timeout_secs * 1000)))
                    conn.execute(f"PRAGMA busy_timeout = {base_ms};")
                except Exception:
                    pass

    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(
            sqlite_ro_uri(db_path), uri=True, timeout=query_timeout_secs
        )
        conn.execute("PRAGMA query_only = ON;")

        # O(1) page / WAL / schema metadata
        try:
            page_count = int(_run_query(conn, "PRAGMA page_count;")[0][0])
            page_size = int(_run_query(conn, "PRAGMA page_size;")[0][0])
            freelist_count = int(_run_query(conn, "PRAGMA freelist_count;")[0][0])
            journal_mode = str(_run_query(conn, "PRAGMA journal_mode;")[0][0]).lower()
            schema_version = int(_run_query(conn, "PRAGMA schema_version;")[0][0])
            info["meta"] = {
                "page_count": page_count,
                "page_size": page_size,
                "freelist_count": freelist_count,
                "journal_mode": journal_mode,
                "schema_version": schema_version,
            }
            if page_count <= 0 or page_size <= 0:
                info["sqlite_corrupt"] = True
                info["integrity_probe"] = "corrupt"
                info["errors"].append(
                    f"meta: invalid page_count={page_count} page_size={page_size}"
                )
        except Exception as exc:
            _record_exc("meta", exc)

        tables: set[str] = set()
        try:
            tables = {
                str(r[0])
                for r in _run_query(
                    conn, "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
        except Exception as exc:
            _record_exc("sqlite_master", exc)

        for tbl in CORE_BOUNDARY_TABLES:
            if tbl not in tables:
                continue
            try:
                try:
                    brows = _run_query(
                        conn,
                        f'SELECT (SELECT MIN(rowid) FROM "{tbl}"), (SELECT MAX(rowid) FROM "{tbl}")',
                    )
                    min_id, max_id = brows[0] if brows else (None, None)
                    info["core_table_probes"][tbl] = {
                        "ok": True,
                        "min_rowid": min_id,
                        "max_rowid": max_id,
                    }
                except sqlite3.OperationalError as op_exc:
                    if "no such column: rowid" in str(op_exc).lower():
                        _run_query(conn, f'SELECT 1 FROM "{tbl}" LIMIT 1')
                        info["core_table_probes"][tbl] = {"ok": True}
                    else:
                        raise
            except Exception as exc:
                info["core_table_probes"][tbl] = {"ok": False, "error": str(exc)[:200]}
                _record_exc(f"boundary[{tbl}]", exc)

        if do_quick_check:
            try:
                qc_rows = _run_query(
                    conn,
                    "PRAGMA quick_check;",
                    timeout_override=quick_check_timeout_secs,
                )
                qc_vals = [str(r[0]) for r in qc_rows]
                if qc_vals == ["ok"]:
                    info["quick_check"] = "ok"
                else:
                    info["quick_check"] = "; ".join(qc_vals[:5])
                    info["quick_check_corrupt"] = True
                    info["sqlite_corrupt"] = True
                    info["integrity_probe"] = "corrupt"
            except Exception as exc:
                if _is_sqlite_corrupt_error(exc):
                    info["quick_check_corrupt"] = True
                    info["sqlite_corrupt"] = True
                    info["integrity_probe"] = "corrupt"
                    info["quick_check"] = f"corrupt: {exc}"
                else:
                    info["probe_blocked"] = True
                    if _is_sqlite_timeout_error(exc):
                        info["probe_timeout"] = True
                        if info["integrity_probe"] == "ok":
                            info["integrity_probe"] = "timeout"
                    elif info["integrity_probe"] == "ok":
                        info["integrity_probe"] = "error"
                    info["quick_check_probe_error"] = True
                    info["quick_check"] = f"error: {exc}"
                    info["errors"].append(f"quick_check: {exc}")

        if "schema_migrations" in tables:
            try:
                rows = _run_query(
                    conn,
                    "SELECT namespace, MAX(version) FROM schema_migrations GROUP BY namespace ORDER BY namespace",
                )
                info["schema_migrations"] = {str(r[0]): int(r[1]) for r in rows}
            except Exception as exc:
                _record_exc("schema_migrations", exc)
        if "worker_metrics" in tables:
            try:
                if next_minute_prefix:
                    rows = _run_query(
                        conn,
                        "SELECT COUNT(DISTINCT worker_id), COALESCE(SUM(sample_secs), 0), MAX(bucket_utc) "
                        "FROM worker_metrics WHERE granularity='1m' AND bucket_utc >= ?",
                        (next_minute_prefix,),
                    )
                else:
                    rows = _run_query(
                        conn,
                        "SELECT COUNT(DISTINCT worker_id), COALESCE(SUM(sample_secs), 0), MAX(bucket_utc) "
                        "FROM worker_metrics WHERE granularity='1m'",
                    )
                r0 = rows[0] if rows else (0, 0, None)
                info["worker_metrics"] = {
                    "active_workers": int(r0[0] or 0),
                    "sample_secs_total": int(r0[1] or 0),
                    "latest_bucket_utc": r0[2],
                }
            except Exception as exc:
                _record_exc("worker_metrics", exc)
        if "tasks" in tables:
            try:
                status_rows = _run_query(
                    conn, "SELECT status, COUNT(*) FROM tasks GROUP BY status"
                )
                by_status = {str(r[0]): int(r[1]) for r in status_rows}
                failed_since = 0
                if deploy_ts:
                    frows = _run_query(
                        conn,
                        "SELECT updated_at FROM tasks WHERE status='failed' AND updated_at >= ?",
                        (deploy_sec_floor,),
                    )
                    if deploy_ns is not None:
                        failed_since = sum(
                            1
                            for r in frows
                            if (ts_ns := parse_rfc3339_ns(str(r[0] or ""))) is not None
                            and ts_ns >= deploy_ns
                        )
                    else:
                        failed_since = sum(
                            1 for r in frows if str(r[0] or "") >= deploy_ts
                        )
                info["tasks"] = {
                    "by_status": by_status,
                    "running": by_status.get("running", 0),
                    "queued": by_status.get("queued", 0),
                    "failed_since_deploy": failed_since,
                }
            except Exception as exc:
                _record_exc("tasks", exc)
        if "task_events" in tables:
            try:
                max_ev_rows = _run_query(
                    conn, "SELECT COALESCE(MAX(event_id), 0) FROM task_events"
                )
                max_event_id = int(max_ev_rows[0][0] or 0) if max_ev_rows else 0
                if baseline_event_id is not None:
                    erows = _run_query(
                        conn,
                        "SELECT event_kind, COUNT(*) FROM task_events WHERE event_id > ? GROUP BY event_kind",
                        (int(baseline_event_id),),
                    )
                    fail_rows = _run_query(
                        conn,
                        "SELECT COUNT(*) FROM task_events WHERE to_status='failed' AND event_id > ?",
                        (int(baseline_event_id),),
                    )
                    by_kind = {str(r[0]): int(r[1]) for r in erows}
                    failed_transitions = int(fail_rows[0][0] or 0) if fail_rows else 0
                elif deploy_ts:
                    ev_rows = _run_query(
                        conn,
                        "SELECT event_kind, to_status, created_at FROM task_events "
                        "ORDER BY event_id DESC LIMIT ?",
                        (TASK_EVENTS_TAIL_LIMIT,),
                    )
                    by_kind = {}
                    failed_transitions = 0
                    for kind, to_status, created_at in ev_rows:
                        if deploy_ns is not None:
                            ts_ns = parse_rfc3339_ns(str(created_at or ""))
                            if ts_ns is None or ts_ns < deploy_ns:
                                continue
                        elif str(created_at or "") < deploy_ts:
                            continue
                        k = str(kind)
                        by_kind[k] = by_kind.get(k, 0) + 1
                        if to_status == "failed":
                            failed_transitions += 1
                else:
                    ev_rows = _run_query(
                        conn,
                        "SELECT event_kind, to_status FROM task_events ORDER BY event_id DESC LIMIT ?",
                        (TASK_EVENTS_TAIL_LIMIT,),
                    )
                    by_kind = {}
                    failed_transitions = 0
                    for kind, to_status in ev_rows:
                        k = str(kind)
                        by_kind[k] = by_kind.get(k, 0) + 1
                        if to_status == "failed":
                            failed_transitions += 1
                info["task_events"] = {
                    "by_kind": by_kind,
                    "failed_transitions": failed_transitions,
                    "max_event_id": max_event_id,
                }
            except Exception as exc:
                _record_exc("task_events", exc)
        if "system_alerts" in tables:
            try:
                arows = _run_query(
                    conn,
                    "SELECT severity, alert_reason, target_kind, target_id, occurrence_count, last_seen_at "
                    "FROM system_alerts WHERE status='active' ORDER BY last_seen_at DESC LIMIT 20",
                )
                active = [
                    {
                        "severity": str(r[0]),
                        "alert_reason": str(r[1]),
                        "target_kind": str(r[2]),
                        "target_id": str(r[3]),
                        "occurrence_count": int(r[4] or 0),
                        "last_seen_at": str(r[5] or ""),
                    }
                    for r in arows
                ]
                since = []
                for a in active:
                    if not deploy_ts:
                        since.append(a)
                    elif deploy_ns is not None:
                        ts_ns = parse_rfc3339_ns(a["last_seen_at"])
                        if ts_ns is not None and ts_ns >= deploy_ns:
                            since.append(a)
                    elif a["last_seen_at"] >= deploy_ts:
                        since.append(a)
                # Unbounded verdict query for db_integrity_error (never truncated by LIMIT 20).
                integ_rows = _run_query(
                    conn,
                    "SELECT last_seen_at FROM system_alerts "
                    "WHERE status='active' AND alert_reason='db_integrity_error'",
                )
                db_integrity_since = 0
                for (last_seen_raw,) in integ_rows:
                    ts_str = str(last_seen_raw or "")
                    if not deploy_ts:
                        db_integrity_since += 1
                    elif deploy_ns is not None:
                        ts_ns = parse_rfc3339_ns(ts_str)
                        if ts_ns is not None and ts_ns >= deploy_ns:
                            db_integrity_since += 1
                    elif ts_str >= deploy_ts:
                        db_integrity_since += 1
                info["system_alerts"] = {
                    "active_total": len(active),
                    "active_since_deploy": len(since),
                    "db_integrity_error_since_deploy": db_integrity_since,
                    "active": active,
                }
            except Exception as exc:
                _record_exc("system_alerts", exc)
        if "maintenance_events" in tables:
            try:
                # StorageMaintenanceWorker writes db_integrity_error into maintenance_events
                # (is_storage_alert=1, status='pending', event_type='db_integrity_error').
                mrows = _run_query(
                    conn,
                    "SELECT created_at, updated_at, title FROM maintenance_events "
                    "WHERE is_storage_alert = 1 AND status = 'pending' "
                    "AND event_type = 'db_integrity_error'",
                )
                maint_integrity_since = 0
                for created_raw, updated_raw, _title in mrows:
                    c_str = str(created_raw or "")
                    u_str = str(updated_raw or "")
                    if not deploy_ts:
                        maint_integrity_since += 1
                    elif deploy_ns is not None:
                        c_ns = parse_rfc3339_ns(c_str)
                        u_ns = parse_rfc3339_ns(u_str)
                        eff_ns = max(
                            [v for v in (c_ns, u_ns) if v is not None], default=None
                        )
                        if eff_ns is not None and eff_ns >= deploy_ns:
                            maint_integrity_since += 1
                    elif max(c_str, u_str) >= deploy_ts:
                        maint_integrity_since += 1
                info["maintenance_events"] = {
                    "active_db_integrity_errors": len(mrows),
                    "db_integrity_error_since_deploy": maint_integrity_since,
                }
            except Exception as exc:
                _record_exc("maintenance_events", exc)
    except Exception as exc:
        if _is_sqlite_corrupt_error(exc):
            info["sqlite_corrupt"] = True
            info["quick_check_corrupt"] = True
            info["integrity_probe"] = "corrupt"
            info["quick_check"] = f"corrupt: {exc}"
        else:
            info["probe_blocked"] = True
            if _is_sqlite_timeout_error(exc):
                info["probe_timeout"] = True
                info["integrity_probe"] = "timeout"
            else:
                info["integrity_probe"] = "error"
            if do_quick_check and info["quick_check"] is None:
                info["quick_check_probe_error"] = True
            info["errors"].append(f"open: {exc}")
    finally:
        if conn is not None:
            conn.close()
    return info


def collect_remote_sample(
    *,
    host: str = DEFAULT_SSH_HOST,
    compose_dir: str = DEFAULT_COMPOSE_DIR,
    db_path: str | None = None,
    deploy_ts: str = "",
    baseline_event_id: int | None = None,
    has_migration: bool = False,
    sqlite_check_mode: str = DEFAULT_SQLITE_CHECK_MODE,
    run_quick_check: bool = False,
    query_timeout_secs: float = SQLITE_QUERY_TIMEOUT_SECS,
    quick_check_timeout_secs: float = DEFAULT_QUICK_CHECK_TIMEOUT_SECS,
    ssh_runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Collect one read-only telemetry snapshot from ``host`` via SSH."""
    if sqlite_check_mode not in SQLITE_CHECK_MODES:
        raise ValueError(
            f"invalid sqlite_check_mode {sqlite_check_mode!r}; expected one of {SQLITE_CHECK_MODES}"
        )
    resolved_db = db_path or str(default_db_path(compose_dir))
    cfg = {
        "compose_dir": compose_dir,
        "db_path": resolved_db,
        "deploy_ts": deploy_ts,
        "baseline_event_id": baseline_event_id,
        "has_migration": has_migration,
        "sqlite_check_mode": sqlite_check_mode,
        "run_quick_check": run_quick_check,
        "query_timeout_secs": query_timeout_secs,
        "quick_check_timeout_secs": quick_check_timeout_secs,
    }
    cfg_b64 = base64.b64encode(
        json.dumps(cfg, ensure_ascii=False).encode("utf-8")
    ).decode("ascii")
    cmd = ["ssh", *SSH_BASE_OPTS, host, "python3", "-", cfg_b64]
    ssh_timeout = max(30, int(quick_check_timeout_secs) + 20) if run_quick_check else 30
    try:
        proc = ssh_runner(
            cmd,
            input=REMOTE_PROBE_SCRIPT,
            capture_output=True,
            text=True,
            timeout=ssh_timeout,
            check=False,
        )
    except (subprocess.TimeoutExpired, OSError) as exc:
        return {
            "sampled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "ssh_error": f"ssh timeout or transport error: {exc}",
            "container": {},
            "health": {},
            "logs": {},
            "sqlite": {},
            "host": {},
        }
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()[:400]
        return {
            "sampled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "ssh_error": detail or f"ssh exited with {proc.returncode}",
            "container": {},
            "health": {},
            "logs": {},
            "sqlite": {},
            "host": {},
        }
    try:
        doc = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        return {
            "sampled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "ssh_error": f"invalid probe JSON: {exc}",
            "container": {},
            "health": {},
            "logs": {},
            "sqlite": {},
            "host": {},
        }
    if not isinstance(doc, dict):
        return {
            "sampled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "ssh_error": "probe output is not a JSON object",
            "container": {},
            "health": {},
            "logs": {},
            "sqlite": {},
            "host": {},
        }
    return doc


def evaluate_sample(
    sample: dict[str, Any],
    *,
    expected_build_id: str | None = None,
    has_migration: bool = False,
    sqlite_check_mode: str = DEFAULT_SQLITE_CHECK_MODE,
    expect_quick_check: bool = False,
    expect_schema: dict[str, int] | None = None,
    hard_5xx_threshold: int = DEFAULT_HARD_5XX_THRESHOLD,
    expect_worker_reconnect: bool = False,
    disk_review_pct: float = DISK_REVIEW_PCT,
    mem_review_pct: float = MEM_REVIEW_PCT,
) -> dict[str, Any]:
    """Deterministically evaluate a single observation snapshot.

    Insufficient evidence (SSH timeout, docker inspect/logs failure, missing DB path,
    or SQLite query timeout) ALWAYS produces ``needs_review`` rather than falsely
    triggering ``hard_rollback`` or silently reporting ``healthy``.
    """
    hard_reasons: list[str] = []
    review_reasons: list[str] = []

    if sample.get("ssh_error"):
        review_reasons.append(f"ssh_probe_error: {sample['ssh_error']}")
        return {
            "verdict": "needs_review",
            "reasons": review_reasons,
            "metrics": sample,
        }

    container = sample.get("container") or {}
    health = sample.get("health") or {}
    logs = sample.get("logs") or {}
    sqlite_info = sample.get("sqlite") or {}
    host_info = sample.get("host") or {}

    container_probe_err = bool(container.get("probe_error")) or (
        container.get("status") == "inspect_error"
    )
    if container_probe_err:
        review_reasons.append(
            f"container_inspect_probe_error: {container.get('error', 'docker inspect failed')}"
        )
    else:
        if not container.get("running", False):
            hard_reasons.append(
                f"container_not_running (status={container.get('status', 'unknown')})"
            )
        if container.get("oom_killed", False):
            hard_reasons.append("container_oom_killed")
        restart_count = int(container.get("restart_count") or 0)
        if restart_count > 0:
            hard_reasons.append(f"container_restarted (restart_count={restart_count})")

    if not health.get("reachable", False):
        if container_probe_err:
            review_reasons.append(
                f"health_unreachable_during_probe_error ({health.get('error', 'no response')})"
            )
        else:
            hard_reasons.append(
                f"health_unreachable ({health.get('error', 'no response')})"
            )
    elif health.get("http_status") != 200 or health.get("status") != "ok":
        hard_reasons.append(
            f"health_unhealthy (http_status={health.get('http_status')}, status={health.get('status')})"
        )
    elif expected_build_id and health.get("build_id") != expected_build_id:
        hard_reasons.append(
            f"health_build_id_mismatch (expected={expected_build_id}, actual={health.get('build_id')})"
        )

    if logs.get("probe_error") or logs.get("error"):
        review_reasons.append(
            f"log_probe_error: {logs.get('error', 'docker logs failed')}"
        )
    else:
        panic_count = int(logs.get("panic_count") or 0)
        if panic_count > 0:
            hard_reasons.append(f"log_panic_detected (count={panic_count})")
        corrupt_count = int(logs.get("sqlite_corrupt_count") or 0)
        if corrupt_count > 0:
            hard_reasons.append(f"log_sqlite_corrupt_detected (count={corrupt_count})")
        fatal_count = int(logs.get("fatal_count") or 0)
        if fatal_count > 0:
            hard_reasons.append(f"log_fatal_detected (count={fatal_count})")

        http_5xx = int(logs.get("http_5xx_count") or 0)
        if http_5xx >= hard_5xx_threshold:
            hard_reasons.append(
                f"http_5xx_burst (count={http_5xx}, threshold={hard_5xx_threshold})"
            )
        elif http_5xx > 0:
            review_reasons.append(f"http_5xx_detected (count={http_5xx})")

    # SQLite evidence checks (strict distinction: genuine corruption -> hard_rollback;
    # probe timeout / busy lock / missing evidence -> needs_review)
    sqlite_section_missing = not isinstance(sqlite_info, dict) or (
        "db_exists" not in sqlite_info
    )
    db_exists = sqlite_info.get("db_exists") if isinstance(sqlite_info, dict) else None
    db_empty = bool(sqlite_info.get("db_empty")) or (
        db_exists is True and sqlite_info.get("db_size_bytes") == 0
    )
    sqlite_errors = sqlite_info.get("errors") or []
    sqlite_probe_timeout = bool(sqlite_info.get("probe_timeout"))
    sqlite_probe_blocked = bool(sqlite_info.get("probe_blocked")) or bool(
        sqlite_info.get("quick_check_probe_error")
    )
    sqlite_corrupt = bool(sqlite_info.get("sqlite_corrupt")) or (
        sqlite_info.get("integrity_probe") == "corrupt"
    )

    if sqlite_section_missing:
        review_reasons.append(
            "sqlite_probe_missing (sqlite telemetry section absent from sample)"
        )
    elif db_exists is False:
        review_reasons.append(
            f"sqlite_db_missing (db_path={sqlite_info.get('db_path', 'unknown')})"
        )
    elif db_empty:
        hard_reasons.append(
            f"sqlite_db_empty (0 bytes at {sqlite_info.get('db_path', 'unknown')})"
        )
    else:
        qc = sqlite_info.get("quick_check")
        if sqlite_info.get("quick_check_corrupt"):
            hard_reasons.append(
                f"sqlite_quick_check_failed (result={qc!r})"
            )
        elif sqlite_corrupt:
            hard_reasons.append(
                f"sqlite_corrupt_detected (errors={'; '.join(map(str, sqlite_errors)) or 'integrity_probe=corrupt'})"
            )
        elif sqlite_info.get("quick_check_probe_error"):
            review_reasons.append(
                f"sqlite_quick_check_probe_error ({qc or '; '.join(map(str, sqlite_errors))!r})"
            )
        elif qc is not None and qc != "ok":
            if sqlite_probe_blocked or sqlite_probe_timeout:
                review_reasons.append(
                    f"sqlite_quick_check_probe_error ({qc!r})"
                )
            else:
                hard_reasons.append(f"sqlite_quick_check_failed (result={qc!r})")
        elif expect_quick_check and qc != "ok":
            review_reasons.append(
                f"sqlite_quick_check_probe_error ({qc or 'quick_check missing'!r})"
            )

        if sqlite_probe_timeout:
            review_reasons.append(
                f"sqlite_probe_timeout ({'; '.join(map(str, sqlite_errors)) or 'timeout'})"
            )
        elif sqlite_probe_blocked and not sqlite_info.get("quick_check_probe_error"):
            review_reasons.append(
                f"sqlite_probe_blocked ({'; '.join(map(str, sqlite_errors)) or 'blocked'})"
            )

        schema_versions = sqlite_info.get("schema_migrations") or {}
        if not sqlite_probe_blocked and not sqlite_probe_timeout and not sqlite_errors:
            if has_migration and not schema_versions:
                hard_reasons.append(
                    "sqlite_schema_migrations_missing (has_migration=true but schema_migrations is empty)"
                )
            if expect_schema:
                for ns, exp_ver in sorted(expect_schema.items()):
                    actual_ver = schema_versions.get(ns)
                    if actual_ver is None or int(actual_ver) != int(exp_ver):
                        hard_reasons.append(
                            f"sqlite_schema_version_mismatch (namespace={ns}, expected={exp_ver}, actual={actual_ver!r})"
                        )

    if sqlite_errors and not sqlite_corrupt:
        review_reasons.append(
            f"sqlite_probe_errors: {'; '.join(map(str, sqlite_errors))}"
        )

    tasks_info = sqlite_info.get("tasks") or {}
    failed_since = int(tasks_info.get("failed_since_deploy") or 0)
    if failed_since > 0:
        review_reasons.append(f"tasks_failed_since_deploy (count={failed_since})")

    events_info = sqlite_info.get("task_events") or {}
    failed_transitions = int(events_info.get("failed_transitions") or 0)
    if failed_transitions > 0 and failed_since == 0:
        review_reasons.append(
            f"task_failed_transitions_since_deploy (count={failed_transitions})"
        )

    alerts_info = sqlite_info.get("system_alerts") or {}
    maint_info = sqlite_info.get("maintenance_events") or {}
    sys_db_integrity_alerts = int(alerts_info.get("db_integrity_error_since_deploy") or 0)
    maint_db_integrity_alerts = int(
        maint_info.get("db_integrity_error_since_deploy") or 0
    )
    total_db_integrity_alerts = sys_db_integrity_alerts + maint_db_integrity_alerts
    if total_db_integrity_alerts > 0:
        hard_reasons.append(
            "sqlite_db_integrity_alert_since_deploy "
            f"(count={total_db_integrity_alerts}, "
            f"system_alerts={sys_db_integrity_alerts}, "
            f"maintenance_events={maint_db_integrity_alerts})"
        )
    active_since = int(alerts_info.get("active_since_deploy") or 0)
    if active_since > sys_db_integrity_alerts:
        review_reasons.append(
            f"active_system_alerts_since_deploy (count={active_since})"
        )

    worker_426 = int(logs.get("worker_426_count") or 0) if not logs.get("probe_error") else 0
    wm = sqlite_info.get("worker_metrics") or {}
    active_workers = int(wm.get("active_workers") or 0)
    if (expect_worker_reconnect or worker_426 > 0) and active_workers == 0:
        review_reasons.append(
            f"worker_426_not_converged (log_426={worker_426}, active_workers=0)"
        )

    disk_info = host_info.get("data_disk") or {}
    disk_pct = disk_info.get("used_pct")
    if isinstance(disk_pct, (int, float)) and disk_pct >= disk_review_pct:
        review_reasons.append(
            f"data_disk_high_usage (used_pct={disk_pct}%, threshold={disk_review_pct}%)"
        )

    mem_info = host_info.get("memory") or {}
    mem_pct = mem_info.get("used_pct")
    if isinstance(mem_pct, (int, float)) and mem_pct >= mem_review_pct:
        review_reasons.append(
            f"host_memory_high_usage (used_pct={mem_pct}%, threshold={mem_review_pct}%)"
        )

    if hard_reasons:
        verdict = "hard_rollback"
        reasons = hard_reasons + review_reasons
    elif review_reasons:
        verdict = "needs_review"
        reasons = review_reasons
    else:
        verdict = "healthy"
        reasons = []

    return {
        "verdict": verdict,
        "reasons": reasons,
        "check_mode": sqlite_info.get("check_mode") or sqlite_check_mode,
        "metrics": sample,
    }


def _emit_release_progress(
    *,
    stage: str,
    host: str,
    compose_dir: str,
    update_remote_progress: bool,
    progress_file: Path | None,
    release_id: str | None,
    target_sha: str | None,
    expected_build_id: str | None,
    from_sha: str | None,
    has_migration: bool,
    started_at: str,
    observation: dict[str, Any] | None = None,
    summary: str | None = None,
    ssh_runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> str | None:
    """Non-fatal best-effort current_release.json progress update."""
    if not update_remote_progress and progress_file is None:
        return None
    try:
        payload = build_current_release_payload(
            stage=stage,
            action="deploy",
            release_id=release_id,
            target_sha=target_sha,
            target_build_id=expected_build_id,
            from_sha=from_sha,
            has_migration=has_migration,
            started_at=started_at,
            observation=observation,
            summary=summary,
        )
    except ValueError as exc:
        return f"invalid release progress payload: {exc}"

    warnings: list[str] = []
    if progress_file is not None:
        try:
            write_current_release(progress_file, payload)
        except Exception as exc:
            warnings.append(f"local progress write failed: {exc}")
    if update_remote_progress:
        ok, err = update_remote_current_release(
            host=host,
            compose_dir=compose_dir,
            payload=payload,
            ssh_runner=ssh_runner,
        )
        if not ok and err:
            warnings.append(err)
    return "; ".join(warnings) if warnings else None


def observe_release(
    *,
    host: str = DEFAULT_SSH_HOST,
    compose_dir: str = DEFAULT_COMPOSE_DIR,
    db_path: str | None = None,
    deploy_ts: str = "",
    baseline_event_id: int | None = None,
    expected_build_id: str | None = None,
    has_migration: bool = False,
    sqlite_check_mode: str = DEFAULT_SQLITE_CHECK_MODE,
    query_timeout_secs: float = SQLITE_QUERY_TIMEOUT_SECS,
    quick_check_timeout_secs: float = DEFAULT_QUICK_CHECK_TIMEOUT_SECS,
    expect_schema: dict[str, int] | None = None,
    expect_worker_reconnect: bool = False,
    rounds: int = 3,
    interval_secs: float = 10.0,
    run_dir: Path | None = None,
    max_log_bytes: int = MAX_LOG_BYTES,
    hard_5xx_threshold: int = DEFAULT_HARD_5XX_THRESHOLD,
    update_remote_progress: bool = False,
    progress_file: Path | None = None,
    release_id: str | None = None,
    target_sha: str | None = None,
    from_sha: str | None = None,
    started_at: str | None = None,
    ssh_runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Run multi-round observation with fail-fast on ``hard_rollback``."""
    if rounds < 1:
        raise ValueError(f"rounds must be >= 1, got {rounds}")
    if sqlite_check_mode not in SQLITE_CHECK_MODES:
        raise ValueError(
            f"invalid sqlite_check_mode {sqlite_check_mode!r}; expected one of {SQLITE_CHECK_MODES}"
        )

    round_results: list[dict[str, Any]] = []
    obs_path = (run_dir / "observations.jsonl") if run_dir is not None else None
    progress_started_at = started_at or deploy_ts or utc_now_iso()
    progress_warnings: list[str] = []
    sticky_qc_review_reasons: list[str] = []

    for idx in range(1, rounds + 1):
        round_check_mode = (
            "quick-check-once"
            if (sqlite_check_mode == "quick-check-once" and idx == 1)
            else "light"
        )
        run_qc = round_check_mode == "quick-check-once"
        sample = collect_remote_sample(
            host=host,
            compose_dir=compose_dir,
            db_path=db_path,
            deploy_ts=deploy_ts,
            baseline_event_id=baseline_event_id,
            has_migration=has_migration,
            sqlite_check_mode=round_check_mode,
            run_quick_check=run_qc,
            query_timeout_secs=query_timeout_secs,
            quick_check_timeout_secs=quick_check_timeout_secs,
            ssh_runner=ssh_runner,
        )
        evaluated = evaluate_sample(
            sample,
            expected_build_id=expected_build_id,
            has_migration=has_migration,
            sqlite_check_mode=round_check_mode,
            expect_quick_check=run_qc,
            expect_schema=expect_schema,
            hard_5xx_threshold=hard_5xx_threshold,
            expect_worker_reconnect=expect_worker_reconnect,
        )
        qc_val = (
            (sample.get("sqlite") or {}).get("quick_check")
            if isinstance(sample.get("sqlite"), dict)
            else None
        )
        if run_qc and evaluated["verdict"] == "needs_review" and qc_val != "ok":
            qc_reasons = [
                r
                for r in evaluated["reasons"]
                if r.startswith(
                    (
                        "sqlite_quick_check",
                        "sqlite_probe_",
                        "sqlite_db_missing",
                        "ssh_probe_error",
                    )
                )
            ]
            sticky_qc_review_reasons = qc_reasons or list(evaluated["reasons"])
        entry = {
            "round": idx,
            "check_mode": round_check_mode,
            "verdict": evaluated["verdict"],
            "reasons": evaluated["reasons"],
            "metrics": evaluated["metrics"],
        }
        round_results.append(entry)
        if obs_path is not None:
            append_bounded_jsonl(obs_path, entry, max_bytes=max_log_bytes)

        effective_round_verdict = (
            "needs_review"
            if (evaluated["verdict"] == "healthy" and sticky_qc_review_reasons)
            else evaluated["verdict"]
        )
        warn = _emit_release_progress(
            stage="observing",
            host=host,
            compose_dir=compose_dir,
            update_remote_progress=update_remote_progress,
            progress_file=progress_file,
            release_id=release_id,
            target_sha=target_sha,
            expected_build_id=expected_build_id,
            from_sha=from_sha,
            has_migration=has_migration,
            started_at=progress_started_at,
            observation={
                "round": idx,
                "total_rounds": rounds,
                "last_verdict": effective_round_verdict,
            },
            ssh_runner=ssh_runner,
        )
        if warn:
            progress_warnings.append(warn)

        if evaluated["verdict"] == "hard_rollback":
            break
        if idx < rounds and interval_secs > 0:
            sleep_fn(interval_secs)

    final_entry = round_results[-1]
    if any(r["verdict"] == "hard_rollback" for r in round_results):
        final_verdict = "hard_rollback"
        reasons = list(
            dict.fromkeys(
                reason
                for r in round_results
                if r["verdict"] == "hard_rollback"
                for reason in r["reasons"]
            )
        )
    elif final_entry["verdict"] == "needs_review" or sticky_qc_review_reasons:
        final_verdict = "needs_review"
        reasons = list(
            dict.fromkeys(
                [
                    *sticky_qc_review_reasons,
                    *(
                        final_entry["reasons"]
                        if final_entry["verdict"] == "needs_review"
                        else []
                    ),
                ]
            )
        )
        warn = _emit_release_progress(
            stage="halted",
            host=host,
            compose_dir=compose_dir,
            update_remote_progress=update_remote_progress,
            progress_file=progress_file,
            release_id=release_id,
            target_sha=target_sha,
            expected_build_id=expected_build_id,
            from_sha=from_sha,
            has_migration=has_migration,
            started_at=progress_started_at,
            observation={
                "round": len(round_results),
                "total_rounds": rounds,
                "last_verdict": "needs_review",
            },
            summary="; ".join(reasons[:3]) if reasons else "needs_review",
            ssh_runner=ssh_runner,
        )
        if warn:
            progress_warnings.append(warn)
    else:
        final_verdict = "healthy"
        reasons = []

    res: dict[str, Any] = {
        "verdict": final_verdict,
        "reasons": reasons,
        "check_mode": sqlite_check_mode,
        "metrics": final_entry["metrics"],
        "rounds_completed": len(round_results),
        "rounds_requested": rounds,
        "observations_file": str(obs_path) if obs_path is not None else None,
    }
    if progress_warnings:
        res["progress_warnings"] = progress_warnings
    return res


def _add_common_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--host", default=DEFAULT_SSH_HOST, help="SSH host alias")
    parser.add_argument(
        "--compose-dir", default=DEFAULT_COMPOSE_DIR, help="Remote compose/data dir"
    )
    parser.add_argument(
        "--db-path",
        default=None,
        help="Override remote SQLite DB path (default: <compose-dir>/db/qsuite.db)",
    )
    parser.add_argument(
        "--deploy-ts",
        default="",
        help="RFC3339 UTC timestamp of deploy start for --since log & DB filtering",
    )
    parser.add_argument(
        "--baseline-event-id",
        type=int,
        default=None,
        help="Optional pre-deploy max(task_events.event_id) cursor for exact delta queries",
    )
    parser.add_argument(
        "--expected-build-id",
        default=None,
        help="Expected /api/health build_id to assert",
    )
    parser.add_argument(
        "--has-migration",
        action="store_true",
        help="Enable strict migration verification (schema_migrations & light/quick-check-once)",
    )
    parser.add_argument(
        "--sqlite-check-mode",
        default=DEFAULT_SQLITE_CHECK_MODE,
        choices=SQLITE_CHECK_MODES,
        help="SQLite integrity probe mode: light (default: O(1) meta, O(log N) rowid seeks, covering-index tasks summary) or quick-check-once (round 1 only)",
    )
    parser.add_argument(
        "--query-timeout-secs",
        type=float,
        default=SQLITE_QUERY_TIMEOUT_SECS,
        help="Per-query SQLite timeout in seconds for light probes (default: 0.65)",
    )
    parser.add_argument(
        "--quick-check-timeout-secs",
        type=float,
        default=DEFAULT_QUICK_CHECK_TIMEOUT_SECS,
        help="Dedicated timeout in seconds for quick-check-once PRAGMA quick_check (default: 15.0)",
    )
    parser.add_argument(
        "--expect-schema",
        action="append",
        default=[],
        help="Optional repeatable namespace=version assertion (e.g. factor=36)",
    )
    parser.add_argument(
        "--expect-worker-reconnect",
        action="store_true",
        help="Require active worker_metrics convergence after protocol change",
    )
    parser.add_argument(
        "--hard-5xx-threshold",
        type=int,
        default=DEFAULT_HARD_5XX_THRESHOLD,
        help="HTTP 5xx count threshold for hard_rollback",
    )
    parser.add_argument(
        "--run-dir",
        type=Path,
        default=None,
        help="Optional run directory to append observations.jsonl",
    )
    parser.add_argument(
        "--update-remote-progress",
        action="store_true",
        help="Atomically refresh <compose-dir>/current_release.json over SSH each round (non-fatal)",
    )
    parser.add_argument(
        "--progress-file",
        type=Path,
        default=None,
        help="Optional local current_release.json path to refresh each round",
    )
    parser.add_argument("--release-id", default=None, help="Release ID for current_release.json")
    parser.add_argument("--target-sha", default=None, help="Target commit SHA for current_release.json")
    parser.add_argument("--from-sha", default=None, help="Previous live commit SHA for current_release.json")
    parser.add_argument("--started-at", default=None, help="Release start timestamp (UTC RFC3339)")
    parser.add_argument("--json", action="store_true", help="Emit compact JSON output")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_sample = sub.add_parser("sample", help="Collect and evaluate one snapshot")
    _add_common_args(p_sample)

    p_obs = sub.add_parser(
        "observe", help="Run multi-round observation with fail-fast hard rollback"
    )
    _add_common_args(p_obs)
    p_obs.add_argument("--rounds", type=int, default=3, help="Number of probe rounds")
    p_obs.add_argument(
        "--interval-secs",
        type=float,
        default=10.0,
        help="Seconds to sleep between rounds",
    )

    args = parser.parse_args(argv)
    try:
        expect_schema = parse_expect_schema(args.expect_schema)
    except ValueError as exc:
        parser.error(str(exc))

    common_kwargs: dict[str, Any] = {
        "host": args.host,
        "compose_dir": args.compose_dir,
        "db_path": args.db_path,
        "deploy_ts": args.deploy_ts,
        "baseline_event_id": args.baseline_event_id,
        "expected_build_id": args.expected_build_id,
        "has_migration": args.has_migration,
        "sqlite_check_mode": args.sqlite_check_mode,
        "query_timeout_secs": args.query_timeout_secs,
        "quick_check_timeout_secs": args.quick_check_timeout_secs,
        "expect_schema": expect_schema or None,
        "expect_worker_reconnect": args.expect_worker_reconnect,
        "run_dir": args.run_dir,
        "hard_5xx_threshold": args.hard_5xx_threshold,
        "update_remote_progress": args.update_remote_progress,
        "progress_file": args.progress_file,
        "release_id": args.release_id,
        "target_sha": args.target_sha,
        "from_sha": args.from_sha,
        "started_at": args.started_at,
    }

    if args.cmd == "sample":
        res = observe_release(rounds=1, interval_secs=0.0, **common_kwargs)
    elif args.cmd == "observe":
        res = observe_release(
            rounds=args.rounds,
            interval_secs=args.interval_secs,
            **common_kwargs,
        )
    else:
        return 2

    if args.json:
        print(json.dumps(res, ensure_ascii=False, separators=(",", ":")))
    else:
        print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
