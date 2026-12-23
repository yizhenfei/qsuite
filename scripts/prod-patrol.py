#!/usr/bin/env python3
"""Read-only production patrol snapshot collector and anomaly analyzer for QSuite."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

DEFAULT_DB_PATH = "/data/qsuite/db/qsuite.db"
EXPECTED_CONTAINERS = ("qsuited", "qsuite-registry")

_RFC3339_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})?$"
)
_EXTERNAL_ERROR_RE = re.compile(
    r"(NotEnoughBalance|InvalidAccountStatus|OperationDenied|NoStock|"
    r"InsufficientBalance|quota|rate.?limit|402|429|capacity_capped)",
    re.IGNORECASE,
)
_SLUG_RE = re.compile(r"[^a-z0-9]+")

# Self-contained stdlib collector executed via `ssh <host> python3 -` or locally.
REMOTE_COLLECTOR = r'''
import json
import os
import re
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone

LOG_RE = re.compile(
    r"(ERROR|WARN|panic|InsufficientMemory|OOM|manifest unknown|404|timeout|disconnected)",
    re.IGNORECASE,
)


def run_cmd(args, timeout=15):
    try:
        res = subprocess.run(
            args, capture_output=True, text=True, timeout=timeout, check=False
        )
        return res.returncode, res.stdout, res.stderr
    except Exception as exc:
        return -1, "", str(exc)


def collect_host(window_minutes):
    host = {}
    try:
        with open("/proc/loadavg", "r", encoding="utf-8") as fh:
            parts = fh.read().strip().split()
        host["loadavg"] = [float(parts[0]), float(parts[1]), float(parts[2])]
    except Exception:
        try:
            host["loadavg"] = list(os.getloadavg())
        except Exception:
            host["loadavg"] = None

    rc, out, _ = run_cmd(["free", "-m"])
    if rc == 0:
        for line in out.splitlines():
            if line.startswith("Mem:"):
                cols = line.split()
                if len(cols) >= 7:
                    host["mem_total_mb"] = int(cols[1])
                    host["mem_used_mb"] = int(cols[2])
                    host["mem_available_mb"] = int(cols[6])
                break

    disks = {}
    rc, out, _ = run_cmd(["df", "-k", "/", "/data"])
    if rc == 0:
        for line in out.splitlines()[1:]:
            cols = line.split()
            if len(cols) >= 6:
                mount = cols[5]
                total_kb = int(cols[1])
                used_kb = int(cols[2])
                avail_kb = int(cols[3])
                pct_str = cols[4].rstrip("%")
                try:
                    pct = float(pct_str)
                except ValueError:
                    pct = (used_kb / total_kb * 100.0) if total_kb > 0 else 0.0
                disks[mount] = {
                    "total_gb": round(total_kb / (1024 * 1024), 2),
                    "used_gb": round(used_kb / (1024 * 1024), 2),
                    "avail_gb": round(avail_kb / (1024 * 1024), 2),
                    "used_pct": pct,
                }
    host["disks"] = disks

    containers = {}
    rc, out, _ = run_cmd(["docker", "ps", "--format", "{{.Names}}\t{{.Status}}"])
    if rc == 0:
        for line in out.splitlines():
            if "\t" in line:
                name, status = line.split("\t", 1)
                containers[name.strip()] = {"status": status.strip()}
    rc, out, _ = run_cmd(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}",
        ],
        timeout=20,
    )
    if rc == 0:
        for line in out.splitlines():
            cols = line.split("\t")
            if len(cols) >= 4:
                name = cols[0].strip()
                entry = containers.setdefault(name, {})
                entry["cpu_pct"] = cols[1].strip()
                entry["mem_usage"] = cols[2].strip()
                entry["mem_pct"] = cols[3].strip()
    host["containers"] = containers

    log_tails = {}
    since = f"{max(1, int(window_minutes))}m"
    for cname in ("qsuited", "qsuite-registry"):
        rc, out, err = run_cmd(
            ["docker", "logs", "--since", since, cname], timeout=15
        )
        if rc == 0:
            combined = (out + "\n" + err).splitlines()
            matches = [ln[:400] for ln in combined if LOG_RE.search(ln)]
            log_tails[cname] = matches[-40:]
    host["log_tails"] = log_tails
    return host


def table_exists(conn, name):
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone()
    return row is not None


def collect_db(db_path, window_minutes, now_utc):
    uri = f"file:{db_path}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=10.0)
    conn.row_factory = sqlite3.Row
    try:
        # Subtract an extra minute to avoid '+' vs 'Z' ASCII cutoff edge cases;
        # the analyzer applies exact RFC3339 filtering.
        sql_cutoff = (
            now_utc - timedelta(minutes=window_minutes + 2)
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
        cloud_cutoff = (
            now_utc - timedelta(minutes=max(window_minutes, 120) + 2)
        ).strftime("%Y-%m-%dT%H:%M:%SZ")

        data = {
            "active_tasks": [],
            "task_events": {},
            "task_resource_waits": [],
            "recent_tasks": [],
            "task_retries": [],
            "active_alerts": [],
            "recent_resolved_alerts": [],
            "cloud_instance_ops": [],
            "autoscaler_events": [],
            "worker_metrics_1m": [],
            "task_stats": [],
            "mining_round_metrics": [],
        }

        if table_exists(conn, "tasks"):
            active_rows = conn.execute(
                """
                SELECT task_id, kind, title, study_id, status, stage, wait_reason,
                       wait_started_at, progress_done, progress_total, progress_unit,
                       run_epoch, updated_at, started_at, enqueued_at
                FROM tasks
                WHERE status IN ('queued', 'running', 'pausing', 'cancelling')
                ORDER BY task_id ASC
                """
            ).fetchall()
            data["active_tasks"] = [dict(r) for r in active_rows]

            if table_exists(conn, "task_events"):
                for row in active_rows:
                    tid = row["task_id"]
                    evs = conn.execute(
                        """
                        SELECT event_id, task_id, run_epoch, event_kind, from_status,
                               to_status, stage, wait_reason, created_at
                        FROM task_events
                        WHERE task_id = ?
                        ORDER BY event_id DESC
                        LIMIT 3
                        """,
                        (tid,),
                    ).fetchall()
                    data["task_events"][str(tid)] = [dict(e) for e in evs]

            recent_rows = conn.execute(
                """
                SELECT task_id, kind, title, study_id, status, stage, wait_reason,
                       run_epoch, stop_reason, error_message, updated_at, finished_at
                FROM tasks
                WHERE (updated_at >= ? OR (finished_at IS NOT NULL AND finished_at >= ?))
                  AND (status IN ('failed', 'cancelled') OR run_epoch > 1)
                ORDER BY task_id DESC
                LIMIT 100
                """,
                (sql_cutoff, sql_cutoff),
            ).fetchall()
            data["recent_tasks"] = [dict(r) for r in recent_rows]

        if table_exists(conn, "task_resource_waits"):
            rows = conn.execute(
                """
                SELECT task_id, run_epoch, chunk_key, elapsed_wait_ms, last_reason, updated_at
                FROM task_resource_waits
                WHERE elapsed_wait_ms > 0 AND updated_at >= ?
                ORDER BY elapsed_wait_ms DESC
                LIMIT 50
                """,
                (sql_cutoff,),
            ).fetchall()
            data["task_resource_waits"] = [dict(r) for r in rows]

        if table_exists(conn, "task_retries"):
            rows = conn.execute(
                """
                SELECT r.source_task_id, r.op_id, r.task_id, t.kind, t.created_at
                FROM task_retries r
                JOIN tasks t ON t.task_id = r.task_id
                WHERE t.created_at >= ?
                ORDER BY r.task_id DESC
                LIMIT 100
                """,
                (sql_cutoff,),
            ).fetchall()
            data["task_retries"] = [dict(r) for r in rows]

        if table_exists(conn, "system_alerts"):
            active_alerts = conn.execute(
                """
                SELECT alert_id, target_kind, target_id, alert_reason, severity,
                       status, occurrence_count, first_seen_at, last_seen_at,
                       resolved_at, detail_json
                FROM system_alerts
                WHERE status = 'active'
                ORDER BY last_seen_at DESC
                LIMIT 100
                """
            ).fetchall()
            data["active_alerts"] = [dict(r) for r in active_alerts]

            resolved_alerts = conn.execute(
                """
                SELECT alert_id, target_kind, target_id, alert_reason, severity,
                       status, occurrence_count, first_seen_at, last_seen_at,
                       resolved_at, detail_json
                FROM system_alerts
                WHERE status != 'active'
                  AND occurrence_count >= 2
                  AND last_seen_at >= ?
                ORDER BY last_seen_at DESC
                LIMIT 50
                """,
                (sql_cutoff,),
            ).fetchall()
            data["recent_resolved_alerts"] = [dict(r) for r in resolved_alerts]

        if table_exists(conn, "cloud_instance_ops"):
            rows = conn.execute(
                """
                SELECT op_id, config_version, op_kind, provider, billing_kind,
                       instance_type, cloud_instance_id, status, error_message,
                       created_at, updated_at
                FROM cloud_instance_ops
                WHERE created_at >= ? OR updated_at >= ?
                ORDER BY created_at DESC
                LIMIT 200
                """,
                (cloud_cutoff, cloud_cutoff),
            ).fetchall()
            data["cloud_instance_ops"] = [dict(r) for r in rows]

        if table_exists(conn, "autoscaler_events"):
            rows = conn.execute(
                """
                SELECT event_id, action, reason, demand_core_secs,
                       existing_capacity_core_secs, gap_core_secs, gap_duration_secs,
                       target_delta, related_task_ids_json, instance_ids_json, created_at
                FROM autoscaler_events
                WHERE created_at >= ?
                ORDER BY event_id DESC
                LIMIT 100
                """,
                (sql_cutoff,),
            ).fetchall()
            data["autoscaler_events"] = [dict(r) for r in rows]

        if table_exists(conn, "worker_metrics"):
            rows = conn.execute(
                """
                SELECT worker_id, worker_kind,
                       COUNT(*) AS bucket_count,
                       SUM(sample_secs) AS sample_secs,
                       SUM(capacity_thread_secs) AS capacity_thread_secs,
                       SUM(busy_thread_secs) AS busy_thread_secs,
                       AVG(remaining_core_secs_weighted) AS avg_remaining_core_secs,
                       MAX(remaining_core_secs_weighted) AS max_remaining_core_secs,
                       MAX(inflight_chunks_peak) AS inflight_chunks_peak,
                       MAX(memory_used_mb_peak) AS memory_used_mb_peak,
                       MAX(memory_limit_mb) AS memory_limit_mb,
                       SUM(cache_hits) AS cache_hits,
                       SUM(cache_requests) AS cache_requests,
                       SUM(memory_wait_ms) AS memory_wait_ms,
                       SUM(completed_core_secs) AS completed_core_secs,
                       MAX(bucket_utc) AS latest_bucket_utc
                FROM worker_metrics
                WHERE granularity = '1m' AND bucket_utc >= ?
                GROUP BY worker_id, worker_kind
                ORDER BY worker_kind, worker_id
                """,
                (sql_cutoff,),
            ).fetchall()
            data["worker_metrics_1m"] = [dict(r) for r in rows]

        if table_exists(conn, "task_stats"):
            rows = conn.execute(
                """
                SELECT s.task_id, t.kind, t.title, t.status, s.total_core_secs,
                       s.total_wall_ms, s.stage_durations_json, s.is_finalized, s.updated_at
                FROM task_stats s
                JOIN tasks t ON t.task_id = s.task_id
                WHERE s.updated_at >= ?
                ORDER BY s.total_wall_ms DESC, s.total_core_secs DESC
                LIMIT 20
                """,
                (sql_cutoff,),
            ).fetchall()
            data["task_stats"] = [dict(r) for r in rows]

        if table_exists(conn, "mining_round_metrics"):
            rows = conn.execute(
                """
                SELECT m.job_id,
                       COALESCE(t.kind, 'mining') AS task_kind,
                       COUNT(*) AS rounds,
                       MIN(m.active_ms) AS min_active_ms,
                       MAX(m.active_ms) AS max_active_ms,
                       SUM(m.generated) AS generated,
                       SUM(m.accepted) AS accepted,
                       SUM(m.rejected_syntax) AS rejected_syntax,
                       SUM(m.quality_failed) AS quality_failed,
                       SUM(m.too_correlated) AS too_correlated,
                       MAX(m.recorded_at) AS latest_recorded_at
                FROM mining_round_metrics m
                LEFT JOIN tasks t ON t.task_id = m.job_id
                WHERE m.recorded_at >= ?
                GROUP BY m.job_id
                ORDER BY m.job_id DESC
                """,
                (sql_cutoff,),
            ).fetchall()
            data["mining_round_metrics"] = [dict(r) for r in rows]

        return data
    finally:
        conn.close()


def main():
    db_path = sys.argv[1]
    window_minutes = int(sys.argv[2])
    include_host = "--no-host" not in sys.argv[3:]
    now_utc = datetime.now(timezone.utc)
    payload = {
        "collected_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "host_metrics": collect_host(window_minutes) if include_host else {},
        "db": collect_db(db_path, window_minutes, now_utc),
    }
    print(json.dumps(payload, ensure_ascii=False))


if __name__ == "__main__":
    main()
'''


def parse_rfc3339(ts: str | None) -> datetime | None:
    """Parse RFC3339 timestamps including Z, ±HH:MM offsets, and nanoseconds."""
    if not ts or not isinstance(ts, str):
        return None
    raw = ts.strip()
    match = _RFC3339_RE.match(raw)
    if not match:
        return None
    date_part, time_part, frac_part, tz_part = match.groups()
    if frac_part:
        frac = frac_part[:6].ljust(6, "0")
        iso = f"{date_part}T{time_part}.{frac}"
    else:
        iso = f"{date_part}T{time_part}"
    if not tz_part or tz_part == "Z":
        iso += "+00:00"
    else:
        iso += tz_part
    try:
        parsed = datetime.fromisoformat(iso)
    except ValueError:
        return None
    return parsed.astimezone(timezone.utc)


def _slug(text: str | None, fallback: str = "unknown") -> str:
    if not text:
        return fallback
    val = _SLUG_RE.sub("_", text.lower()).strip("_")
    return val[:40] or fallback


def _age_minutes(ts: str | None, now_utc: datetime) -> float | None:
    dt = parse_rfc3339(ts)
    if dt is None:
        return None
    return max(0.0, (now_utc - dt).total_seconds() / 60.0)


def _normalize_error_signature(error_message: str | None) -> str:
    if not error_message:
        return "unspecified"
    low = error_message.lower()
    if "insufficientmemory" in low or "insufficient memory" in low or "out of memory" in low:
        return "insufficient_memory"
    if "invalid factor spec" in low or "invalid or reserved step name" in low:
        return "invalid_factor_spec"
    if "panic" in low or "unwrap()" in low:
        return "panic"
    if "timeout" in low or "timed out" in low:
        return "timeout"
    if "disconnected" in low or "connection reset" in low or "broken pipe" in low:
        return "worker_disconnected"
    if _EXTERNAL_ERROR_RE.search(error_message):
        if "notenoughbalance" in low:
            return "not_enough_balance"
        return "http_provider"
    prefix = re.sub(r"\d+", "N", low)
    return _slug(prefix[:48], "other")


def _is_external_error(text: str | None) -> bool:
    return bool(text and _EXTERNAL_ERROR_RE.search(text))


def _make_finding(
    fingerprint: str,
    severity: str,
    category: str,
    suggested_tier: str,
    summary: str,
    evidence: dict[str, Any],
) -> dict[str, Any]:
    return {
        "fingerprint": fingerprint,
        "severity": severity,
        "category": category,
        "suggested_tier": suggested_tier,
        "summary": summary,
        "evidence": evidence,
    }


def _analyze_host(host_metrics: dict[str, Any], findings: list[dict[str, Any]]) -> None:
    if not host_metrics:
        return
    containers = host_metrics.get("containers") or {}
    for cname in EXPECTED_CONTAINERS:
        info = containers.get(cname)
        status = (info or {}).get("status", "")
        if not info or not status.lower().startswith("up"):
            findings.append(
                _make_finding(
                    f"host-container-down:{cname}",
                    "P0",
                    "host",
                    "L2",
                    f"Container {cname} is missing or not running ({status or 'missing'})",
                    {"container": cname, "status": status or "missing"},
                )
            )
    disks = host_metrics.get("disks") or {}
    for mount, info in disks.items():
        used_pct = float(info.get("used_pct") or 0.0)
        if used_pct >= 85.0:
            sev = "P0" if used_pct >= 92.0 else "P1"
            findings.append(
                _make_finding(
                    f"host-disk-high:{_slug(mount, 'root')}",
                    sev,
                    "host",
                    "L2",
                    f"Disk usage on {mount} is {used_pct:.1f}% ({info.get('avail_gb')} GiB free)",
                    {"mount": mount, **info},
                )
            )
    avail_mb = host_metrics.get("mem_available_mb")
    if isinstance(avail_mb, (int, float)) and avail_mb < 2048:
        findings.append(
            _make_finding(
                "host-memory-low",
                "P1",
                "host",
                "L2",
                f"Host available memory is low: {int(avail_mb)} MiB",
                {
                    "mem_available_mb": avail_mb,
                    "mem_total_mb": host_metrics.get("mem_total_mb"),
                },
            )
        )


def _has_active_capacity_block(active_alerts: list[dict[str, Any]]) -> bool:
    for alert in active_alerts:
        reason = str(alert.get("alert_reason") or "")
        detail = str(alert.get("detail_json") or "")
        if reason == "capacity_capped" or _is_external_error(detail):
            return True
    return False


def _analyze_active_tasks(
    db: dict[str, Any],
    now_utc: datetime,
    stall_minutes: int,
    wait_minutes: int,
    findings: list[dict[str, Any]],
) -> None:
    active_tasks = db.get("active_tasks") or []
    task_events = db.get("task_events") or {}
    active_alerts = db.get("active_alerts") or []
    capacity_blocked = _has_active_capacity_block(active_alerts)

    mining_latest: dict[int, datetime] = {}
    for row in db.get("mining_round_metrics") or []:
        dt = parse_rfc3339(row.get("latest_recorded_at"))
        if dt is not None:
            mining_latest[int(row["job_id"])] = dt

    for task in active_tasks:
        tid = task["task_id"]
        kind = str(task.get("kind") or "unknown")
        status = str(task.get("status") or "")
        stage = task.get("stage")
        wait_reason = task.get("wait_reason")
        upd_age = _age_minutes(task.get("updated_at"), now_utc)

        if status in ("pausing", "cancelling") and upd_age is not None and upd_age >= 5.0:
            findings.append(
                _make_finding(
                    f"task-stuck-transition:{kind}:{status}",
                    "P1",
                    "stall",
                    "L1",
                    f"Task #{tid} ({kind}) stuck in '{status}' for {upd_age:.1f}m",
                    {"task_id": tid, "kind": kind, "status": status, "age_min": round(upd_age, 1)},
                )
            )
            continue

        if wait_reason:
            wait_age = _age_minutes(task.get("wait_started_at") or task.get("updated_at"), now_utc)
            if wait_age is not None and wait_age >= wait_minutes:
                tier = "L2" if wait_reason == "provider" or (wait_reason == "worker" and capacity_blocked) else "L1"
                findings.append(
                    _make_finding(
                        f"task-long-wait:{kind}:{_slug(wait_reason)}",
                        "P1",
                        "stall",
                        tier,
                        f"Task #{tid} ({kind}) waiting on '{wait_reason}' for {wait_age:.1f}m",
                        {
                            "task_id": tid,
                            "kind": kind,
                            "wait_reason": wait_reason,
                            "wait_age_min": round(wait_age, 1),
                            "stage": stage,
                        },
                    )
                )
                continue

        if status == "queued":
            q_age = _age_minutes(task.get("enqueued_at") or task.get("updated_at"), now_utc)
            if q_age is not None and q_age >= 15.0:
                tier = "L2" if capacity_blocked else "L1"
                findings.append(
                    _make_finding(
                        f"task-long-wait:{kind}:queued",
                        "P1",
                        "stall",
                        tier,
                        f"Task #{tid} ({kind}) queued for {q_age:.1f}m",
                        {"task_id": tid, "kind": kind, "queued_min": round(q_age, 1)},
                    )
                )
            continue

        if status == "running" and upd_age is not None and upd_age >= stall_minutes:
            latest_activity_dt = parse_rfc3339(task.get("updated_at"))
            for ev in task_events.get(str(tid)) or []:
                ev_dt = parse_rfc3339(ev.get("created_at"))
                if ev_dt and (latest_activity_dt is None or ev_dt > latest_activity_dt):
                    latest_activity_dt = ev_dt
            m_dt = mining_latest.get(int(tid))
            if m_dt and (latest_activity_dt is None or m_dt > latest_activity_dt):
                latest_activity_dt = m_dt
            idle_min = (
                max(0.0, (now_utc - latest_activity_dt).total_seconds() / 60.0)
                if latest_activity_dt is not None
                else upd_age
            )
            if idle_min >= stall_minutes:
                findings.append(
                    _make_finding(
                        f"task-stalled:{kind}:{_slug(stage, 'nostage')}",
                        "P1",
                        "stall",
                        "L1",
                        f"Task #{tid} ({kind}) running with no progress for {idle_min:.1f}m (stage={stage or '-'})",
                        {
                            "task_id": tid,
                            "kind": kind,
                            "stage": stage,
                            "idle_min": round(idle_min, 1),
                            "progress_done": task.get("progress_done"),
                            "progress_total": task.get("progress_total"),
                        },
                    )
                )


def _analyze_incidents(
    db: dict[str, Any],
    now_utc: datetime,
    window_minutes: int,
    findings: list[dict[str, Any]],
) -> dict[str, Any]:
    cutoff = now_utc - timedelta(minutes=window_minutes)
    recent_tasks = db.get("recent_tasks") or []
    task_retries = db.get("task_retries") or []

    failed_groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    restarted_by_kind: dict[str, list[dict[str, Any]]] = {}
    filtered_failed: list[dict[str, Any]] = []
    filtered_restarted: list[dict[str, Any]] = []

    for task in recent_tasks:
        ts_dt = parse_rfc3339(task.get("finished_at") or task.get("updated_at"))
        if ts_dt is None or ts_dt < cutoff:
            continue
        kind = str(task.get("kind") or "unknown")
        status = str(task.get("status") or "")
        if status == "failed":
            filtered_failed.append(task)
            sig = _normalize_error_signature(task.get("error_message"))
            failed_groups.setdefault((kind, sig), []).append(task)
        elif int(task.get("run_epoch") or 0) >= 2:
            filtered_restarted.append(task)
            restarted_by_kind.setdefault(kind, []).append(task)

    for (kind, sig), items in sorted(failed_groups.items()):
        sample_err = str(items[0].get("error_message") or "")[:240]
        is_ext = sig in {"not_enough_balance", "http_provider"} or _is_external_error(sample_err)
        findings.append(
            _make_finding(
                f"task-failed:{kind}:{sig}",
                "P1",
                "stability",
                "L2" if is_ext else "L1",
                f"{len(items)} {kind} task(s) failed with signature '{sig}'",
                {
                    "kind": kind,
                    "signature": sig,
                    "task_ids": [t["task_id"] for t in items[:10]],
                    "sample_error": sample_err,
                },
            )
        )

    retries_recent = []
    for retry in task_retries:
        dt = parse_rfc3339(retry.get("created_at"))
        if dt is not None and dt >= cutoff:
            retries_recent.append(retry)
            kind = str(retry.get("kind") or "unknown")
            restarted_by_kind.setdefault(kind, []).append(retry)

    for kind, items in sorted(restarted_by_kind.items()):
        tids = sorted({int(x["task_id"]) for x in items})
        findings.append(
            _make_finding(
                f"task-restarted:{kind}",
                "P2",
                "interruption",
                "L1",
                f"{len(tids)} {kind} task(s) restarted or retried in window (run_epoch >= 2 or task_retries)",
                {"kind": kind, "task_ids": tids[:10], "count": len(tids)},
            )
        )

    return {
        "failed_tasks": filtered_failed[:20],
        "restarted_tasks": filtered_restarted[:20],
        "retries_in_window": len(retries_recent),
    }


def _analyze_alerts(db: dict[str, Any], findings: list[dict[str, Any]]) -> None:
    for alert in db.get("active_alerts") or []:
        target_kind = str(alert.get("target_kind") or "system")
        reason = str(alert.get("alert_reason") or "unknown")
        detail = str(alert.get("detail_json") or "")
        severity = "P0" if str(alert.get("severity") or "").lower() == "critical" else "P1"
        is_ext = reason == "capacity_capped" or _is_external_error(detail)
        findings.append(
            _make_finding(
                f"alert:{_slug(target_kind)}:{_slug(reason)}",
                severity,
                "capacity" if target_kind == "autoscaler" else "stability",
                "L2" if is_ext else "L1",
                f"Active alert [{target_kind}] {reason} (x{alert.get('occurrence_count', 1)})",
                {
                    "alert_id": alert.get("alert_id"),
                    "target_kind": target_kind,
                    "target_id": alert.get("target_id"),
                    "alert_reason": reason,
                    "occurrence_count": alert.get("occurrence_count"),
                    "detail": detail[:300],
                },
            )
        )


def _analyze_cloud_ops(
    db: dict[str, Any],
    now_utc: datetime,
    window_minutes: int,
    findings: list[dict[str, Any]],
) -> dict[str, Any]:
    ops = db.get("cloud_instance_ops") or []
    cutoff = now_utc - timedelta(minutes=window_minutes)
    failed_by_sig: dict[str, list[dict[str, Any]]] = {}
    creates: dict[str, datetime] = {}
    deletes: dict[str, datetime] = {}

    for op in ops:
        c_dt = parse_rfc3339(op.get("created_at"))
        u_dt = parse_rfc3339(op.get("updated_at")) or c_dt
        status = str(op.get("status") or "").lower()
        op_kind = str(op.get("op_kind") or "").lower()
        inst_id = op.get("cloud_instance_id")

        if status in ("failed", "error") and u_dt is not None and u_dt >= cutoff:
            err = str(op.get("error_message") or "")
            sig = _normalize_error_signature(err)
            failed_by_sig.setdefault(sig, []).append(op)

        if inst_id and c_dt is not None:
            if op_kind == "create":
                if inst_id not in creates or c_dt < creates[inst_id]:
                    creates[inst_id] = c_dt
            elif op_kind == "delete":
                if inst_id not in deletes or c_dt > deletes[inst_id]:
                    deletes[inst_id] = c_dt

    for sig, items in sorted(failed_by_sig.items()):
        err = str(items[0].get("error_message") or "")[:240]
        is_ext = sig in {"not_enough_balance", "http_provider"} or _is_external_error(err)
        findings.append(
            _make_finding(
                f"cloud-op-failed:{sig}",
                "P1",
                "capacity",
                "L2" if is_ext else "L1",
                f"{len(items)} cloud instance op(s) failed ({sig})",
                {"signature": sig, "count": len(items), "sample_error": err},
            )
        )

    boot_loops = []
    for inst_id, c_dt in creates.items():
        d_dt = deletes.get(inst_id)
        if d_dt is None:
            continue
        life_secs = (d_dt - c_dt).total_seconds()
        if 300.0 <= life_secs <= 600.0 and d_dt >= cutoff:
            boot_loops.append({"cloud_instance_id": inst_id, "lifetime_secs": round(life_secs, 1)})

    if boot_loops:
        findings.append(
            _make_finding(
                "cloud-boot-timeout-loop",
                "P1",
                "capacity",
                "L1",
                f"{len(boot_loops)} Spot instance(s) created and deleted within 5-10m (possible boot_timeout loop)",
                {"instances": boot_loops[:10]},
            )
        )

    recent_autoscaler = [
        ev
        for ev in db.get("autoscaler_events") or []
        if (dt := parse_rfc3339(ev.get("created_at"))) is not None and dt >= cutoff
    ]
    return {
        "recent_ops_count": len(ops),
        "failed_ops_count": sum(len(v) for v in failed_by_sig.values()),
        "boot_timeout_candidates": boot_loops,
        "recent_autoscaler_events": recent_autoscaler[:15],
    }


def _analyze_workers(
    db: dict[str, Any], findings: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    raw_workers = db.get("worker_metrics_1m") or []
    summary_workers: list[dict[str, Any]] = []
    local_busy_high = False
    remote_utils: list[float] = []

    mem_wait_kinds: dict[str, list[dict[str, Any]]] = {}
    mem_pressure_kinds: dict[str, list[dict[str, Any]]] = {}
    low_cache_kinds: dict[str, list[dict[str, Any]]] = {}

    for w in raw_workers:
        wkind = str(w.get("worker_kind") or "unknown")
        sample_secs = float(w.get("sample_secs") or 0.0)
        cap_s = float(w.get("capacity_thread_secs") or 0.0)
        busy_s = float(w.get("busy_thread_secs") or 0.0)
        util = (busy_s / cap_s) if cap_s > 0 else 0.0
        cache_hits = int(w.get("cache_hits") or 0)
        cache_reqs = int(w.get("cache_requests") or 0)
        hit_rate = (cache_hits / cache_reqs) if cache_reqs > 0 else None
        mem_used = int(w.get("memory_used_mb_peak") or 0)
        mem_limit = int(w.get("memory_limit_mb") or 0)
        mem_ratio = (mem_used / mem_limit) if mem_limit > 0 else 0.0
        mem_wait_ms = int(w.get("memory_wait_ms") or 0)
        rem_core_s = float(w.get("avg_remaining_core_secs") or 0.0)

        entry = {
            "worker_id": w["worker_id"],
            "worker_kind": wkind,
            "sample_secs": int(sample_secs),
            "utilization": round(util, 3),
            "completed_core_secs": round(float(w.get("completed_core_secs") or 0.0), 1),
            "cache_hit_rate": round(hit_rate, 3) if hit_rate is not None else None,
            "cache_requests": cache_reqs,
            "memory_used_mb_peak": mem_used,
            "memory_limit_mb": mem_limit,
            "memory_ratio": round(mem_ratio, 3),
            "memory_wait_ms": mem_wait_ms,
            "avg_remaining_core_secs": round(rem_core_s, 1),
        }
        summary_workers.append(entry)

        if wkind == "local" and util >= 0.85 and rem_core_s > 0:
            local_busy_high = True
        if wkind == "remote" and sample_secs >= 300:
            remote_utils.append(util)

        if mem_wait_ms >= 30_000 or (sample_secs > 0 and mem_wait_ms >= sample_secs * 100.0):
            mem_wait_kinds.setdefault(wkind, []).append(entry)
        if mem_limit > 0 and mem_ratio >= 0.90:
            mem_pressure_kinds.setdefault(wkind, []).append(entry)
        if sample_secs >= 300 and cache_reqs >= 500 and hit_rate is not None and hit_rate < 0.60:
            low_cache_kinds.setdefault(wkind, []).append(entry)

    for wkind, items in sorted(mem_wait_kinds.items()):
        findings.append(
            _make_finding(
                f"worker-memory-wait:{wkind}",
                "P1",
                "performance",
                "L1",
                f"{len(items)} {wkind} worker(s) experiencing elevated memory_wait_ms",
                {"worker_kind": wkind, "workers": items[:5]},
            )
        )
    for wkind, items in sorted(mem_pressure_kinds.items()):
        findings.append(
            _make_finding(
                f"worker-memory-pressure:{wkind}",
                "P1",
                "performance",
                "L1",
                f"{len(items)} {wkind} worker(s) peaked at >= 90% memory limit",
                {"worker_kind": wkind, "workers": items[:5]},
            )
        )
    for wkind, items in sorted(low_cache_kinds.items()):
        findings.append(
            _make_finding(
                f"worker-low-cache-hit:{wkind}",
                "P2",
                "performance",
                "L1",
                f"{len(items)} {wkind} worker(s) have cache hit rate < 60%",
                {"worker_kind": wkind, "workers": items[:5]},
            )
        )
    if local_busy_high and remote_utils and (sum(remote_utils) / len(remote_utils)) < 0.20:
        findings.append(
            _make_finding(
                "worker-remote-underutilized",
                "P1",
                "performance",
                "L1",
                "Local worker saturated (>=85%) with backlog while remote workers average <20% utilization",
                {
                    "remote_count": len(remote_utils),
                    "remote_avg_utilization": round(sum(remote_utils) / len(remote_utils), 3),
                },
            )
        )
    return summary_workers


def _analyze_mining_rounds(db: dict[str, Any], findings: list[dict[str, Any]]) -> None:
    degraded: dict[str, list[dict[str, Any]]] = {}
    for row in db.get("mining_round_metrics") or []:
        kind = str(row.get("task_kind") or "mining")
        rounds = int(row.get("rounds") or 0)
        min_active_ms = row.get("min_active_ms")
        max_active_ms = row.get("max_active_ms")
        avg_round_ms = 0.0
        if (
            rounds >= 2
            and min_active_ms is not None
            and max_active_ms is not None
            and float(max_active_ms) >= float(min_active_ms)
        ):
            avg_round_ms = (float(max_active_ms) - float(min_active_ms)) / (rounds - 1)
        generated = int(row.get("generated") or 0)
        rejected_syntax = int(row.get("rejected_syntax") or 0)
        syntax_ratio = (rejected_syntax / generated) if generated > 0 else 0.0
        if (rounds >= 2 and avg_round_ms >= 900_000) or (
            rounds >= 3 and generated > 0 and syntax_ratio >= 0.50
        ):
            degraded.setdefault(kind, []).append(
                {
                    "job_id": row["job_id"],
                    "rounds": rounds,
                    "avg_round_ms": int(avg_round_ms),
                    "syntax_reject_ratio": round(syntax_ratio, 3),
                    "generated": generated,
                    "rejected_syntax": rejected_syntax,
                }
            )
    for kind, items in sorted(degraded.items()):
        findings.append(
            _make_finding(
                f"mining-round-degraded:{kind}",
                "P2",
                "performance",
                "L1",
                f"{len(items)} {kind} task(s) show slow rounds (avg >=15m) or high syntax rejection (>=50%)",
                {"kind": kind, "tasks": items[:5]},
            )
        )


def analyze_patrol_snapshot(
    raw: dict[str, Any],
    *,
    host: str,
    window_minutes: int = 60,
    stall_minutes: int = 15,
    wait_minutes: int = 10,
) -> dict[str, Any]:
    """Pure analyzer converting collected production telemetry into structured findings."""
    collected_at = raw.get("collected_at_utc")
    now_utc = parse_rfc3339(collected_at) or datetime.now(timezone.utc)
    host_metrics = raw.get("host_metrics") or {}
    db = raw.get("db") or {}

    findings: list[dict[str, Any]] = []
    _analyze_host(host_metrics, findings)
    _analyze_active_tasks(db, now_utc, stall_minutes, wait_minutes, findings)
    recent_incidents = _analyze_incidents(db, now_utc, window_minutes, findings)
    _analyze_alerts(db, findings)
    elastic_compute = _analyze_cloud_ops(db, now_utc, window_minutes, findings)
    worker_efficiency = _analyze_workers(db, findings)
    _analyze_mining_rounds(db, findings)

    counts = {"P0": 0, "P1": 0, "P2": 0}
    for f in findings:
        sev = f["severity"]
        counts[sev] = counts.get(sev, 0) + 1
    if counts["P0"] > 0:
        overall = "critical"
    elif counts["P1"] > 0 or counts["P2"] > 0:
        overall = "degraded"
    else:
        overall = "healthy"

    return {
        "collected_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "host": host,
        "window_minutes": window_minutes,
        "summary": {
            "status": overall,
            "finding_counts": counts,
            "active_task_count": len(db.get("active_tasks") or []),
            "active_alert_count": len(db.get("active_alerts") or []),
            "active_workers": len(worker_efficiency),
        },
        "host_metrics": host_metrics,
        "active_tasks": db.get("active_tasks") or [],
        "recent_incidents": recent_incidents,
        "alerts": {
            "active": db.get("active_alerts") or [],
            "recent_resolved_recurring": db.get("recent_resolved_alerts") or [],
        },
        "elastic_compute": elastic_compute,
        "worker_efficiency": worker_efficiency,
        "stage_hotspots": (db.get("task_stats") or [])[:10],
        "findings": findings,
    }


def collect_raw_snapshot(
    *,
    host: str,
    db_path: str,
    window_minutes: int,
    local_db: str | None = None,
) -> dict[str, Any]:
    """Execute the self-contained read-only collector remotely via SSH or on a local DB."""
    if local_db is not None:
        cmd = [sys.executable, "-", local_db, str(window_minutes), "--no-host"]
    else:
        cmd = ["ssh", host, "python3", "-", db_path, str(window_minutes)]
    res = subprocess.run(
        cmd,
        input=REMOTE_COLLECTOR,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(
            f"patrol collector failed (rc={res.returncode}): {res.stderr.strip() or res.stdout.strip()}"
        )
    return json.loads(res.stdout)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Collect a read-only QSuite production patrol snapshot as JSON."
    )
    parser.add_argument("--host", default="qsuite-prod", help="SSH host alias (default: qsuite-prod)")
    parser.add_argument("--db-path", default=DEFAULT_DB_PATH, help="Remote SQLite DB path")
    parser.add_argument(
        "--local-db",
        default=None,
        help="Inspect a local SQLite DB read-only instead of SSH (for tests/debugging)",
    )
    parser.add_argument("--window-minutes", type=int, default=60, help="Lookback window in minutes")
    parser.add_argument("--stall-minutes", type=int, default=15, help="Stalled running task threshold")
    parser.add_argument("--wait-minutes", type=int, default=10, help="Long wait_reason threshold")
    parser.add_argument("--pretty", action="store_true", help="Pretty-print JSON output")
    args = parser.parse_args(argv)

    raw = collect_raw_snapshot(
        host=args.host,
        db_path=args.db_path,
        window_minutes=max(1, args.window_minutes),
        local_db=args.local_db,
    )
    report = analyze_patrol_snapshot(
        raw,
        host="local" if args.local_db else args.host,
        window_minutes=max(1, args.window_minutes),
        stall_minutes=max(1, args.stall_minutes),
        wait_minutes=max(1, args.wait_minutes),
    )
    print(json.dumps(report, ensure_ascii=False, indent=2 if args.pretty else None))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
