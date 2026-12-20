import hashlib
import json
import math
import re
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path

TASK_KINDS = {"mining", "seed", "combine", "curation", "backtest", "factor_set", "gru", "factor_eval", "segment_eval"}
STATUSES = {"queued", "running", "pausing", "paused", "cancelling", "cancelled", "completed", "failed"}
STAGES = {
    "生成候选",
    "准备指纹",
    "训练与评测",
    "gru_preparing",
    "gru_training",
    "gru_predicting",
    "gru_evaluating",
    "扫描候选",
    "准备范围",
    "样本准备",
    "准备数据",
    "单因子评测",
    "排队等待执行",
    "因子信号生成",
    "行情数据装载",
    "策略回测循环",
    "保存报告",
    "训练",
    "评估",
    "归档",
    "补齐截面指纹",
    "正交去重",
    "queued",
    "curating",
    "selecting",
    "evaluating",
    "deduping",
    "admitting",
    "completed",
    "cancelled",
    "failed",
    "准备治理环境",
    "加载历史代表因子",
    "校验公式静态结构",
    "评估股票域因子",
    "评估 ETF 域因子",
    "等待算力节点接入",
    "服务重启待自动续跑",
    "已暂停",
    "已取消",
    "执行失败",
    "已完成",
    "样本段补评",
}
UNITS = {"轮", "因子", "试验", "折", "交易日", "天", "模型", "rounds", "factors", "folds", "days"}
WAITS = {
    "worker",
    "memory",
    "slot",
    "temporary_disk",
    "provider",
    "backoff",
    "waiting_for_workers",
    "capacity",
    "data_fetch",
    "memory_pressure",
    "等待模型请求额度",  # Pre-provider rows still visible across upgrades.
}
ALERT_REASONS = {
    "task_stalled",
    "worker_offline",
    "high_memory_pressure",
    "request_repeated_failure",
    "capacity_capped",
    "cloud_op_failed",
}
SCALE_REASONS = {
    "no_demand",
    "within_target",
    "disabled",
    "at_capacity",
    "incompatible",
    "no_speedup",
    "cold_start",
    "debouncing",
    "scale_up",
    "scale_down",
    "reconciling",
    "backoff",
    "ownership_mismatch",
}
EVENTS = {
    "status",
    "stage",
    "checkpoint",
    "created",
    "submitted",
    "started",
    "status_changed",
    "stage_changed",
    "priority_changed",
    "wait",
    "resumed",
    "retry",
    "pause",
    "resume",
    "cancel",
    "migration_reconcile",
    "llm_reconcile_discard_and_resume",
    "llm_reconcile_abort",
}
TIME_FIELDS = ("created_at", "updated_at", "started_at", "enqueued_at", "finished_at", "wait_started_at")
TASK_SCALARS = ("task_id", "source_task_id", "run_epoch", "progress_done", "progress_total")
METRIC_FIELDS = (
    "sample_secs",
    "capacity_thread_secs",
    "busy_thread_secs",
    "remaining_core_secs_weighted",
    "inflight_chunks_peak",
    "memory_wait_ms",
    "completed_core_secs",
    "cache_hits",
    "cache_requests",
    "memory_used_mb_peak",
    "memory_limit_mb",
)


def safe_enum(value, choices):
    return None if value is None else value if value in choices else "unknown"


def scalar(value):
    return (
        value
        if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
        else None
    )


def epoch(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return int(parsed.timestamp())
    except (ValueError, OverflowError):
        return None


def error_signature(value):
    if not value:
        return None, None
    text = str(value)
    lower = re.sub(r"\boom\b", "out of memory", text.lower())
    kind = next(
        (
            kind
            for words, kind in (
                (("insufficientmemory", "out of memory", "memory limit", "内存不足", "内存超限"), "memory"),
                (("timed out", "timeout", "deadline", "超时"), "timeout"),
                (("cancelled", "canceled"), "cancelled"),
                (("connection", "network", "socket", "broken pipe"), "network"),
                (("permission", "unauthorized", "forbidden"), "permission"),
                (("disk", "no space", "磁盘空间不足"), "storage"),
                (("panic", "assertion"), "internal"),
            )
            if any(word in lower for word in words)
        ),
        "unknown",
    )
    return kind, hashlib.sha256(text.encode()).hexdigest()[:24]


MAX_REQUEST_BYTES = 64 * 1024
BINDING_READ_BUDGET = 16 * 1024 * 1024
MAX_BINDINGS = 256


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate key")
    return result


def reject_constant(_):
    raise ValueError("non-finite number")


def binding_group(raw, groups):
    """Return (snapshot-local group, count). Never retain request text in the index."""
    try:
        request = json.loads(
            raw.decode("utf-8"), object_pairs_hook=unique_object, parse_constant=reject_constant
        )
        items = request.get("factor_bindings") if isinstance(request, dict) else None
        if not isinstance(items, list) or len(items) > MAX_BINDINGS:
            return None, None
        if not items:
            return 0, 0
        slots = {}
        for item in items:
            if not isinstance(item, dict):
                return None, None
            slot, factor = item.get("slot"), item.get("factor_id")
            if not isinstance(slot, str) or not slot.strip() or slot in slots:
                return None, None
            if type(factor) is not int or not 0 < factor < 2**63:
                return None, None
            slots[slot] = factor
        key = json.dumps(sorted(slots.items()), ensure_ascii=False).encode("utf-8")
        digest = hashlib.sha256(key).digest()
        return groups.setdefault(digest, len(groups) + 1), len(items)
    except (ValueError, RecursionError):
        return None, None


def backtest_metadata(conn, selected, gaps):
    metadata = {}
    groups = {}
    remaining = BINDING_READ_BUDGET
    ids = [r["task_id"] for r in selected if r["kind"] == "backtest"]
    if not ids:
        return metadata
    try:
        columns = {r[1] for r in conn.execute("PRAGMA table_info(backtest_tasks)")}
        if not {"task_id", "strategy_build_id"} <= columns:
            gaps.append("strategy_build_unavailable")
            return metadata
        # SQLite may return IN rows in primary-key order. Reserve bytes in selection order
        # (active first, then newest completions), without buffering or sorting request blobs.
        size = "NULL"
        if "request_json" in columns:
            size = "CASE WHEN typeof(request_json)='text' THEN length(CAST(request_json AS BLOB)) END"
        for offset in range(0, len(ids), 500):
            batch = ids[offset : offset + 500]
            marks = ",".join("?" for _ in batch)
            sql = f"SELECT task_id, strategy_build_id, {size} FROM backtest_tasks WHERE task_id IN ({marks})"
            sizes = {}
            for task_id, build, length in conn.execute(sql, batch):
                metadata[task_id] = (scalar(build), None, None)
                sizes[task_id] = length
            admitted = []
            for task_id in batch:
                length = sizes.get(task_id)
                if length is None or length > MAX_REQUEST_BYTES:
                    continue
                if length > remaining:
                    if "backtest_binding_budget" not in gaps:
                        gaps.append("backtest_binding_budget")
                    continue
                remaining -= length
                admitted.append(task_id)
            if admitted:
                marks = ",".join("?" for _ in admitted)
                sql = f"SELECT task_id, CAST(request_json AS BLOB) FROM backtest_tasks WHERE task_id IN ({marks})"
                for task_id, raw in conn.execute(sql, admitted):
                    metadata[task_id] = (metadata[task_id][0], *binding_group(raw, groups))
    except sqlite3.Error:
        gaps.append("strategy_build_unavailable")
    return metadata


def collect_db(path, now):
    result = {key: [] for key in ("active", "failed", "completed", "metrics", "autoscaler", "cloud_ops")}
    result["alerts"] = {"active": [], "resolved": []}
    gaps = []
    result["coverage"] = {"gaps": gaps, "task_events": {"items": [], "window_secs": 3600}}
    deadline = time.monotonic() + 8
    conn = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=1)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
    try:
        conn.execute("BEGIN")
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        if "tasks" not in tables:
            raise ValueError("required_tasks_table_missing")
        columns = {}
        for table in (
            "tasks",
            "task_checkpoints",
            "task_stats",
            "worker_metrics",
            "system_alerts",
            "autoscaler_events",
            "cloud_instance_ops",
            "task_events",
        ):
            if table not in tables:
                gaps.append(table + "_missing")
            else:
                columns[table] = {r[1] for r in conn.execute("PRAGMA table_info(" + table + ")")}

        projected = {
            "tasks": (
                *TASK_SCALARS,
                *TIME_FIELDS,
                "kind",
                "status",
                "stage",
                "wait_reason",
                "progress_unit",
                "error_message",
            ),
            "task_checkpoints": ("task_id", "commit_seq", "updated_at"),
            "task_stats": (
                "task_id",
                "total_core_secs",
                "total_wall_ms",
                "stage_durations_json",
                "biz_counters_json",
            ),
            "worker_metrics": ("bucket_utc", "granularity", *METRIC_FIELDS),
            "system_alerts": (
                "target_kind",
                "target_id",
                "alert_reason",
                "severity",
                "status",
                "first_seen_at",
                "last_seen_at",
                "resolved_at",
                "occurrence_count",
            ),
            "autoscaler_events": (
                "created_at",
                "action",
                "reason",
                "demand_core_secs",
                "existing_capacity_core_secs",
                "gap_core_secs",
                "gap_duration_secs",
                "target_delta",
            ),
            "cloud_instance_ops": ("updated_at", "op_kind", "status"),
            "task_events": ("task_id", "run_epoch", "event_kind", "created_at"),
        }

        def rows(table, limit, where="", args=(), order="rowid DESC", cutoff=None):
            if table not in columns:
                return []
            try:
                fields = ",".join(
                    key if key in columns[table] else "NULL AS " + key for key in projected[table]
                )
                if any(key not in columns[table] for key in projected[table]):
                    gaps.append(table + "_columns_missing")
                if "error_message" in columns[table] and table == "tasks":
                    fields = fields.replace("error_message", "substr(error_message,1,1024) AS error_message")
                selected = list(
                    conn.execute(
                        "SELECT "
                        + fields
                        + " FROM "
                        + table
                        + (" WHERE " + where if where else "")
                        + " ORDER BY "
                        + order
                        + " LIMIT ?",
                        (*args, limit + 1),
                    )
                )
            except sqlite3.Error:
                gaps.append(table + "_query_unavailable")
                return []
            if len(selected) > limit and (
                cutoff is None or (epoch(selected[-1]["created_at"]) or now) >= cutoff
            ):
                gaps.append(table + "_truncated")
            return [dict(row) for row in selected[:limit]]

        def side(table, task_ids):
            if table not in columns or not task_ids:
                return {}
            marks = ",".join("?" for _ in task_ids)
            return {
                r["task_id"]: r
                for r in rows(table, len(task_ids), "task_id IN (" + marks + ")", tuple(task_ids))
            }

        active = rows(
            "tasks", 1000, "status IN ('queued','running','pausing','cancelling')", order="task_id DESC"
        )
        history = rows(
            "tasks",
            10000,
            "status IN ('failed','completed') AND julianday(finished_at) BETWEEN julianday(?, 'unixepoch') AND julianday(?, 'unixepoch')",
            (now - 604800, now + 1),
            order="finished_at DESC, task_id DESC",
        )
        selected = active + [
            r
            for r in history
            if (epoch(r.get("finished_at")) or 0) >= now - (86400 if r.get("status") == "failed" else 604800)
        ]
        checkpoints = {}
        for offset in range(0, len(active), 500):
            checkpoints.update(
                side("task_checkpoints", [r["task_id"] for r in active[offset : offset + 500]])
            )
        stats = {}
        for offset in range(0, len(selected), 500):
            stats.update(side("task_stats", [r["task_id"] for r in selected[offset : offset + 500]]))
        metadata = backtest_metadata(conn, selected, gaps)
        for raw in selected:
            task = {key: scalar(raw.get(key)) for key in TASK_SCALARS}
            task.update({key: epoch(raw.get(key)) for key in TIME_FIELDS})
            for key, choices in (
                ("kind", TASK_KINDS),
                ("status", STATUSES),
                ("stage", STAGES),
                ("wait_reason", WAITS),
                ("progress_unit", UNITS),
            ):
                task[key] = safe_enum(raw.get(key), choices)
            checkpoint = checkpoints.get(raw["task_id"], {})
            task["commit_seq"] = scalar(checkpoint.get("commit_seq"))
            task["checkpoint_at"] = epoch(checkpoint.get("updated_at"))
            stat = stats.get(raw["task_id"], {})
            task.update({key: scalar(stat.get(key)) for key in ("total_core_secs", "total_wall_ms")})
            if task["kind"] == "backtest":
                build, group, size = metadata.get(raw["task_id"], (None, None, None))
                task["strategy_build_id"] = build
                task["binding_group"] = group
                try:
                    counters = json.loads(stat.get("biz_counters_json") or "{}")
                    mounted = counters.get("mounted_factor_count") if isinstance(counters, dict) else None
                    if mounted is not None and (type(mounted) is not int or mounted != size):
                        task["binding_group"] = None
                    timing = json.loads(stat.get("stage_durations_json") or "{}")
                    if isinstance(timing, dict) and isinstance(counters, dict) and timing:
                        task["stage_ms"] = {
                            k: scalar(timing.get(k))
                            for k in (
                                "factor_signal_ms",
                                "market_load_ms",
                                "engine_exec_ms",
                                "worker_total_ms",
                            )
                        }
                        task["mounted_factor_count"] = scalar(counters.get("mounted_factor_count"))
                        task["market_cache_status"] = safe_enum(
                            counters.get("market_cache_status"), ("hit", "miss", "single_flight_shared")
                        )
                        task["factor_cache_hits"] = scalar(counters.get("factor_cache_hits"))
                except (TypeError, ValueError, RecursionError):
                    gaps.append("timing_invalid")
            task["error_kind"], task["error_hash"] = error_signature(raw.get("error_message"))
            key = (
                "active" if raw["status"] in ("queued", "running", "pausing", "cancelling") else raw["status"]
            )
            result[key].append(task)

        for table, limit, span in (
            ("worker_metrics", 16000, 3900),
            ("system_alerts", 2000, 86400),
            ("autoscaler_events", 1000, 3600),
            ("cloud_instance_ops", 1000, 3600),
            ("task_events", 10000, 3600),
        ):
            if table == "task_events":
                data = rows(table, limit, cutoff=now - span)
            elif table == "system_alerts":
                data = rows(
                    table,
                    limit,
                    "status='active' OR julianday(resolved_at)>=julianday(?,'unixepoch')",
                    (now - span,),
                    order="status='active' DESC, last_seen_at DESC",
                )
            else:
                stamp_field = {
                    "worker_metrics": "bucket_utc",
                    "autoscaler_events": "created_at",
                    "cloud_instance_ops": "updated_at",
                }[table]
                cutoff = datetime.fromtimestamp(now - span, UTC).strftime("%Y-%m-%dT%H:%M:%S")
                prefix = "granularity='1m' AND " if table == "worker_metrics" else ""
                data = rows(
                    table, limit, prefix + stamp_field + ">=?", (cutoff,), order=stamp_field + " DESC"
                )
            if table == "worker_metrics":
                buckets = {}
                for raw in data:
                    stamp = epoch(raw.get("bucket_utc"))
                    if raw.get("granularity") != "1m" or stamp is None or not now - span <= stamp <= now:
                        continue
                    item = buckets.setdefault(
                        stamp, {"bucket_utc": stamp, "nodes": 0, **dict.fromkeys(METRIC_FIELDS, 0)}
                    )
                    item["nodes"] += 1
                    for key in METRIC_FIELDS:
                        val = scalar(raw.get(key))
                        if val is not None:
                            item[key] += val
                result["metrics"] = [buckets[key] for key in sorted(buckets)]
            elif table == "system_alerts":
                for raw in data:
                    stamp = epoch(raw.get("resolved_at")) or epoch(raw.get("last_seen_at"))
                    if raw.get("status") != "active" and (stamp is None or stamp < now - span):
                        continue
                    item = {
                        key: epoch(raw.get(key)) for key in ("first_seen_at", "last_seen_at", "resolved_at")
                    }
                    item.update(
                        target_kind=safe_enum(raw.get("target_kind"), {"task", "worker", "autoscaler"}),
                        target_id=int(raw["target_id"])
                        if raw.get("target_kind") == "task" and str(raw.get("target_id", "")).isdigit()
                        else None,
                        reason=safe_enum(raw.get("alert_reason"), ALERT_REASONS),
                        severity=safe_enum(raw.get("severity"), {"info", "warning", "critical", "error"}),
                        status=safe_enum(raw.get("status"), {"active", "resolved"}),
                        occurrence_count=scalar(raw.get("occurrence_count")),
                    )
                    if raw.get("status") in result["alerts"]:
                        result["alerts"][raw["status"]].append(item)
            elif table == "autoscaler_events":
                for raw in data:
                    stamp = epoch(raw.get("created_at"))
                    if stamp is None or not now - span <= stamp <= now:
                        continue
                    result["autoscaler"].append(
                        {
                            "created_at": stamp,
                            "action": safe_enum(raw.get("action"), {"create", "delete", "hold"}),
                            "reason": safe_enum(raw.get("reason"), SCALE_REASONS),
                            **{
                                key: scalar(raw.get(key))
                                for key in (
                                    "demand_core_secs",
                                    "existing_capacity_core_secs",
                                    "gap_core_secs",
                                    "gap_duration_secs",
                                    "target_delta",
                                )
                            },
                        }
                    )
            elif table == "cloud_instance_ops":
                counts = {}
                for raw in data:
                    stamp = epoch(raw.get("updated_at"))
                    if stamp is None or not now - span <= stamp <= now:
                        continue
                    pair = (
                        safe_enum(raw.get("op_kind"), {"create", "delete"}),
                        safe_enum(
                            raw.get("status"),
                            {
                                "pending",
                                "submitted",
                                "succeeded",
                                "failed",
                                "completed",
                                "running",
                                "cancelled",
                            },
                        ),
                    )
                    counts[pair] = counts.get(pair, 0) + 1
                result["cloud_ops"] = [
                    {"op_kind": key[0], "status": key[1], "count": count} for key, count in counts.items()
                ]
            else:
                grouped = {}
                for raw in data:
                    stamp = epoch(raw.get("created_at"))
                    if stamp is None or not now - span <= stamp <= now:
                        continue
                    key = (
                        scalar(raw.get("task_id")),
                        scalar(raw.get("run_epoch")),
                        safe_enum(raw.get("event_kind"), EVENTS),
                    )
                    item = grouped.setdefault(
                        key,
                        {
                            "task_id": key[0],
                            "run_epoch": key[1],
                            "event_kind": key[2],
                            "count": 0,
                            "last_at": stamp,
                        },
                    )
                    item["count"] += 1
                    item["last_at"] = max(item["last_at"], stamp)
                result["coverage"]["task_events"]["items"] = list(grouped.values())
        if "worker_metrics" in columns:
            try:
                cutoff = datetime.fromtimestamp(now - 86400, UTC).strftime("%Y-%m-%dT%H:%M:%S")
                daily = conn.execute(
                    "SELECT count(distinct bucket_utc),sum(capacity_thread_secs),sum(busy_thread_secs),sum(completed_core_secs),sum(memory_wait_ms) FROM worker_metrics WHERE granularity='1m' AND bucket_utc>=?",
                    (cutoff,),
                ).fetchone()
                result["worker_24h"] = dict(
                    zip(
                        (
                            "samples",
                            "capacity_thread_secs",
                            "busy_thread_secs",
                            "completed_core_secs",
                            "memory_wait_ms",
                        ),
                        map(scalar, daily),
                        strict=True,
                    )
                )
            except sqlite3.Error:
                gaps.append("daily_metrics_unavailable")
        result["coverage"]["counts"] = {
            key: len(result[key])
            for key in ("active", "failed", "completed", "metrics", "autoscaler", "cloud_ops")
        }
        result["coverage"]["gaps"] = sorted(set(gaps))
        return result
    finally:
        conn.rollback()
        conn.close()
