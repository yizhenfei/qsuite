#!/usr/bin/env python3
"""Layered read-only production observer and deterministic release verdict engine.

Collects runtime telemetry over ``ssh -T -o BatchMode=yes <host>`` without
extracting credentials from the production host. All SQLite queries run in
strict read-only mode (``mode=ro`` URI + ``PRAGMA query_only=ON``) with a
hard ``0.65s`` per-query timeout.
"""

from __future__ import annotations

import argparse
import base64
import json
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from state import MAX_LOG_BYTES, append_bounded_jsonl  # noqa: E402

DEFAULT_SSH_HOST = "qsuite-prod"
DEFAULT_COMPOSE_DIR = "/data/qsuite"
SQLITE_QUERY_TIMEOUT_SECS = 0.65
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

# Remote read-only probe script executed via `ssh -T -o BatchMode=yes <host> python3 - <cfg_b64>`.
# Never reads qsuited.toml or secrets; opens SQLite strictly with mode=ro + PRAGMA query_only=ON.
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
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

cfg = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
compose_dir = Path(cfg.get("compose_dir") or "/data/qsuite")
deploy_ts = str(cfg.get("deploy_ts") or "")
has_migration = bool(cfg.get("has_migration", False))
query_timeout = float(cfg.get("query_timeout_secs", 0.65))
health_url = str(cfg.get("health_url") or "http://127.0.0.1:7878/api/health")
container_name = str(cfg.get("container_name") or "qsuited")
db_path = Path(cfg.get("db_path") or str(compose_dir / "qsuite.db"))

result = {
    "sampled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "container": {},
    "health": {},
    "logs": {},
    "sqlite": {},
    "host": {},
}

# 1. docker inspect qsuited
try:
    proc = subprocess.run(
        [
            "docker",
            "inspect",
            "--format",
            "{{json .}}",
            container_name,
        ],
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
            "running": bool(state.get("Running", False)),
            "status": str(state.get("Status") or "unknown"),
            "restart_count": int(raw_ins.get("RestartCount", 0) or 0),
            "oom_killed": bool(state.get("OOMKilled", False)),
            "exit_code": int(state.get("ExitCode", 0) or 0),
            "started_at": str(state.get("StartedAt") or ""),
            "image": str(raw_ins.get("Image") or ""),
        }
    else:
        result["container"] = {
            "exists": False,
            "running": False,
            "status": "missing",
            "restart_count": 0,
            "oom_killed": False,
            "error": (proc.stderr or proc.stdout).strip()[:300],
        }
except Exception as exc:
    result["container"] = {
        "exists": False,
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
    result["logs"] = {"error": str(exc)[:300]}

# 4. SQLite read-only inspection (mode=ro + PRAGMA query_only=ON + per-query 0.65s timeout)
def run_ro_query(conn, sql, params=()):
    deadline = time.monotonic() + query_timeout
    def _guard():
        return 1 if time.monotonic() > deadline else 0
    conn.set_progress_handler(_guard, 1000)
    try:
        cur = conn.execute(sql, params)
        return cur.fetchall()
    finally:
        conn.set_progress_handler(None, 0)

sqlite_info = {
    "db_exists": db_path.is_file(),
    "quick_check": None,
    "schema_migrations": {},
    "worker_metrics": {},
    "tasks": {},
    "task_events": {},
    "system_alerts": {},
    "errors": [],
}
if db_path.is_file():
    conn = None
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=query_timeout)
        conn.execute("PRAGMA query_only = ON;")
        tables = {
            row[0]
            for row in run_ro_query(
                conn, "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if has_migration:
            try:
                qc_rows = run_ro_query(conn, "PRAGMA quick_check;")
                qc_vals = [str(r[0]) for r in qc_rows]
                sqlite_info["quick_check"] = "ok" if qc_vals == ["ok"] else "; ".join(qc_vals[:5])
            except Exception as exc:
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
                sqlite_info["errors"].append(f"schema_migrations: {exc}")
        if "worker_metrics" in tables:
            try:
                cutoff = deploy_ts or ""
                if cutoff:
                    rows = run_ro_query(
                        conn,
                        "SELECT COUNT(DISTINCT worker_id), COALESCE(SUM(sample_secs), 0), MAX(bucket_utc) "
                        "FROM worker_metrics WHERE granularity='1m' AND bucket_utc >= ?",
                        (cutoff[:16],),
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
                sqlite_info["errors"].append(f"worker_metrics: {exc}")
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
                        "SELECT COUNT(*) FROM tasks WHERE status='failed' AND updated_at >= ?",
                        (deploy_ts,),
                    )
                    failed_since = int(frows[0][0] or 0) if frows else 0
                sqlite_info["tasks"] = {
                    "by_status": by_status,
                    "running": by_status.get("running", 0),
                    "queued": by_status.get("queued", 0),
                    "failed_since_deploy": failed_since,
                }
            except Exception as exc:
                sqlite_info["errors"].append(f"tasks: {exc}")
        if "task_events" in tables:
            try:
                if deploy_ts:
                    erows = run_ro_query(
                        conn,
                        "SELECT event_kind, COUNT(*) FROM task_events WHERE created_at >= ? GROUP BY event_kind",
                        (deploy_ts,),
                    )
                    fail_ev_rows = run_ro_query(
                        conn,
                        "SELECT COUNT(*) FROM task_events WHERE to_status='failed' AND created_at >= ?",
                        (deploy_ts,),
                    )
                else:
                    erows = run_ro_query(
                        conn,
                        "SELECT event_kind, COUNT(*) FROM task_events "
                        "WHERE created_at >= strftime('%Y-%m-%dT%H:%M:%SZ', 'now', '-15 minutes') "
                        "GROUP BY event_kind",
                    )
                    fail_ev_rows = run_ro_query(
                        conn,
                        "SELECT COUNT(*) FROM task_events WHERE to_status='failed' "
                        "AND created_at >= strftime('%Y-%m-%dT%H:%M:%SZ', 'now', '-15 minutes')",
                    )
                sqlite_info["task_events"] = {
                    "by_kind": {str(r[0]): int(r[1]) for r in erows},
                    "failed_transitions": int(fail_ev_rows[0][0] or 0) if fail_ev_rows else 0,
                }
            except Exception as exc:
                sqlite_info["errors"].append(f"task_events: {exc}")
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
                since_deploy = [
                    a for a in active_alerts if not deploy_ts or a["last_seen_at"] >= deploy_ts
                ]
                sqlite_info["system_alerts"] = {
                    "active_total": len(active_alerts),
                    "active_since_deploy": len(since_deploy),
                    "active": active_alerts,
                }
            except Exception as exc:
                sqlite_info["errors"].append(f"system_alerts: {exc}")
    except Exception as exc:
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


def probe_sqlite_readonly(
    db_path: Path,
    *,
    deploy_ts: str = "",
    has_migration: bool = False,
    query_timeout_secs: float = SQLITE_QUERY_TIMEOUT_SECS,
) -> dict[str, Any]:
    """Run local read-only SQLite probe (used directly by unit tests and offline checks)."""
    info: dict[str, Any] = {
        "db_exists": db_path.is_file(),
        "quick_check": None,
        "schema_migrations": {},
        "worker_metrics": {},
        "tasks": {},
        "task_events": {},
        "system_alerts": {},
        "errors": [],
    }
    if not db_path.is_file():
        return info

    def _run_query(
        conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()
    ) -> list[tuple[Any, ...]]:
        deadline = time.monotonic() + query_timeout_secs

        def _guard() -> int:
            return 1 if time.monotonic() > deadline else 0

        conn.set_progress_handler(_guard, 1000)
        try:
            return conn.execute(sql, params).fetchall()
        finally:
            conn.set_progress_handler(None, 0)

    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(
            f"file:{db_path}?mode=ro", uri=True, timeout=query_timeout_secs
        )
        conn.execute("PRAGMA query_only = ON;")
        tables = {
            str(r[0])
            for r in _run_query(
                conn, "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if has_migration:
            try:
                qc_rows = _run_query(conn, "PRAGMA quick_check;")
                qc_vals = [str(r[0]) for r in qc_rows]
                info["quick_check"] = (
                    "ok" if qc_vals == ["ok"] else "; ".join(qc_vals[:5])
                )
            except Exception as exc:
                info["quick_check"] = f"error: {exc}"
                info["errors"].append(f"quick_check: {exc}")
        if "schema_migrations" in tables:
            rows = _run_query(
                conn,
                "SELECT namespace, MAX(version) FROM schema_migrations GROUP BY namespace ORDER BY namespace",
            )
            info["schema_migrations"] = {str(r[0]): int(r[1]) for r in rows}
        if "worker_metrics" in tables:
            if deploy_ts:
                rows = _run_query(
                    conn,
                    "SELECT COUNT(DISTINCT worker_id), COALESCE(SUM(sample_secs), 0), MAX(bucket_utc) "
                    "FROM worker_metrics WHERE granularity='1m' AND bucket_utc >= ?",
                    (deploy_ts[:16],),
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
        if "tasks" in tables:
            status_rows = _run_query(
                conn, "SELECT status, COUNT(*) FROM tasks GROUP BY status"
            )
            by_status = {str(r[0]): int(r[1]) for r in status_rows}
            failed_since = 0
            if deploy_ts:
                frows = _run_query(
                    conn,
                    "SELECT COUNT(*) FROM tasks WHERE status='failed' AND updated_at >= ?",
                    (deploy_ts,),
                )
                failed_since = int(frows[0][0] or 0) if frows else 0
            info["tasks"] = {
                "by_status": by_status,
                "running": by_status.get("running", 0),
                "queued": by_status.get("queued", 0),
                "failed_since_deploy": failed_since,
            }
        if "task_events" in tables:
            if deploy_ts:
                erows = _run_query(
                    conn,
                    "SELECT event_kind, COUNT(*) FROM task_events WHERE created_at >= ? GROUP BY event_kind",
                    (deploy_ts,),
                )
                fail_rows = _run_query(
                    conn,
                    "SELECT COUNT(*) FROM task_events WHERE to_status='failed' AND created_at >= ?",
                    (deploy_ts,),
                )
            else:
                erows = _run_query(
                    conn,
                    "SELECT event_kind, COUNT(*) FROM task_events GROUP BY event_kind",
                )
                fail_rows = _run_query(
                    conn,
                    "SELECT COUNT(*) FROM task_events WHERE to_status='failed'",
                )
            info["task_events"] = {
                "by_kind": {str(r[0]): int(r[1]) for r in erows},
                "failed_transitions": int(fail_rows[0][0] or 0) if fail_rows else 0,
            }
        if "system_alerts" in tables:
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
            since = [
                a for a in active if not deploy_ts or a["last_seen_at"] >= deploy_ts
            ]
            info["system_alerts"] = {
                "active_total": len(active),
                "active_since_deploy": len(since),
                "active": active,
            }
    except Exception as exc:
        info["errors"].append(f"open: {exc}")
    finally:
        if conn is not None:
            conn.close()
    return info


def collect_remote_sample(
    *,
    host: str = DEFAULT_SSH_HOST,
    compose_dir: str = DEFAULT_COMPOSE_DIR,
    deploy_ts: str = "",
    has_migration: bool = False,
    query_timeout_secs: float = SQLITE_QUERY_TIMEOUT_SECS,
    ssh_runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Collect one read-only telemetry snapshot from ``host`` via SSH."""
    cfg = {
        "compose_dir": compose_dir,
        "deploy_ts": deploy_ts,
        "has_migration": has_migration,
        "query_timeout_secs": query_timeout_secs,
    }
    cfg_b64 = base64.b64encode(
        json.dumps(cfg, ensure_ascii=False).encode("utf-8")
    ).decode("ascii")
    cmd = ["ssh", *SSH_BASE_OPTS, host, "python3", "-", cfg_b64]
    proc = ssh_runner(
        cmd,
        input=REMOTE_PROBE_SCRIPT,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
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
    hard_5xx_threshold: int = DEFAULT_HARD_5XX_THRESHOLD,
    expect_worker_reconnect: bool = False,
    disk_review_pct: float = DISK_REVIEW_PCT,
    mem_review_pct: float = MEM_REVIEW_PCT,
) -> dict[str, Any]:
    """Deterministically evaluate a single observation snapshot."""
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

    # --- Hard rollback red-lines ---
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

    panic_count = int(logs.get("panic_count") or 0)
    if panic_count > 0:
        hard_reasons.append(f"log_panic_detected (count={panic_count})")
    corrupt_count = int(logs.get("sqlite_corrupt_count") or 0)
    if corrupt_count > 0:
        hard_reasons.append(f"log_sqlite_corrupt_detected (count={corrupt_count})")
    fatal_count = int(logs.get("fatal_count") or 0)
    if fatal_count > 0:
        hard_reasons.append(f"log_fatal_detected (count={fatal_count})")

    if has_migration:
        qc = sqlite_info.get("quick_check")
        if qc != "ok":
            hard_reasons.append(f"sqlite_quick_check_failed (result={qc!r})")

    http_5xx = int(logs.get("http_5xx_count") or 0)
    if http_5xx >= hard_5xx_threshold:
        hard_reasons.append(
            f"http_5xx_burst (count={http_5xx}, threshold={hard_5xx_threshold})"
        )
    elif http_5xx > 0:
        review_reasons.append(f"http_5xx_detected (count={http_5xx})")

    # --- Grey-zone / needs_review checks ---
    if logs.get("error"):
        review_reasons.append(f"log_probe_error: {logs['error']}")

    sqlite_errors = sqlite_info.get("errors") or []
    if sqlite_errors:
        review_reasons.append(f"sqlite_probe_errors: {'; '.join(map(str, sqlite_errors))}")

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
    active_since = int(alerts_info.get("active_since_deploy") or 0)
    if active_since > 0:
        review_reasons.append(f"active_system_alerts_since_deploy (count={active_since})")

    worker_426 = int(logs.get("worker_426_count") or 0)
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
        "metrics": sample,
    }


def observe_release(
    *,
    host: str = DEFAULT_SSH_HOST,
    compose_dir: str = DEFAULT_COMPOSE_DIR,
    deploy_ts: str = "",
    expected_build_id: str | None = None,
    has_migration: bool = False,
    expect_worker_reconnect: bool = False,
    rounds: int = 3,
    interval_secs: float = 10.0,
    run_dir: Path | None = None,
    max_log_bytes: int = MAX_LOG_BYTES,
    hard_5xx_threshold: int = DEFAULT_HARD_5XX_THRESHOLD,
    ssh_runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Run multi-round observation with fail-fast on ``hard_rollback``."""
    if rounds < 1:
        raise ValueError(f"rounds must be >= 1, got {rounds}")

    round_results: list[dict[str, Any]] = []
    obs_path = (run_dir / "observations.jsonl") if run_dir is not None else None

    for idx in range(1, rounds + 1):
        sample = collect_remote_sample(
            host=host,
            compose_dir=compose_dir,
            deploy_ts=deploy_ts,
            has_migration=has_migration,
            ssh_runner=ssh_runner,
        )
        evaluated = evaluate_sample(
            sample,
            expected_build_id=expected_build_id,
            has_migration=has_migration,
            hard_5xx_threshold=hard_5xx_threshold,
            expect_worker_reconnect=expect_worker_reconnect,
        )
        entry = {
            "round": idx,
            "verdict": evaluated["verdict"],
            "reasons": evaluated["reasons"],
            "metrics": evaluated["metrics"],
        }
        round_results.append(entry)
        if obs_path is not None:
            append_bounded_jsonl(obs_path, entry, max_bytes=max_log_bytes)
        if evaluated["verdict"] == "hard_rollback":
            break
        if idx < rounds and interval_secs > 0:
            sleep_fn(interval_secs)

    # Aggregate verdict: any hard_rollback -> hard_rollback;
    # otherwise last round's verdict (plus any non-converged needs_review).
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
    elif final_entry["verdict"] == "needs_review":
        final_verdict = "needs_review"
        reasons = list(final_entry["reasons"])
    else:
        final_verdict = "healthy"
        reasons = []

    return {
        "verdict": final_verdict,
        "reasons": reasons,
        "metrics": final_entry["metrics"],
        "rounds_completed": len(round_results),
        "rounds_requested": rounds,
        "observations_file": str(obs_path) if obs_path is not None else None,
    }


def _add_common_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--host", default=DEFAULT_SSH_HOST, help="SSH host alias")
    parser.add_argument(
        "--compose-dir", default=DEFAULT_COMPOSE_DIR, help="Remote compose/data dir"
    )
    parser.add_argument(
        "--deploy-ts",
        default="",
        help="RFC3339 UTC timestamp of deploy start for --since log & DB filtering",
    )
    parser.add_argument(
        "--expected-build-id",
        default=None,
        help="Expected /api/health build_id to assert",
    )
    parser.add_argument(
        "--has-migration",
        action="store_true",
        help="Enable PRAGMA quick_check and strict migration verification",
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

    if args.cmd == "sample":
        res = observe_release(
            host=args.host,
            compose_dir=args.compose_dir,
            deploy_ts=args.deploy_ts,
            expected_build_id=args.expected_build_id,
            has_migration=args.has_migration,
            expect_worker_reconnect=args.expect_worker_reconnect,
            rounds=1,
            interval_secs=0.0,
            run_dir=args.run_dir,
            hard_5xx_threshold=args.hard_5xx_threshold,
        )
    elif args.cmd == "observe":
        res = observe_release(
            host=args.host,
            compose_dir=args.compose_dir,
            deploy_ts=args.deploy_ts,
            expected_build_id=args.expected_build_id,
            has_migration=args.has_migration,
            expect_worker_reconnect=args.expect_worker_reconnect,
            rounds=args.rounds,
            interval_secs=args.interval_secs,
            run_dir=args.run_dir,
            hard_5xx_threshold=args.hard_5xx_threshold,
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
