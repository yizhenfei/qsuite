import argparse
import fcntl
import hashlib
import json
import os
import shlex
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
import tomllib
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import urlsplit

if __package__:
    from .sre_probe import collect_db
else:
    from sre_probe import collect_db

ROOT = Path(__file__).resolve().parent
WINDOW = 1200
MAX_GAP = 900
DAY = 86400
SSH = [
    "ssh",
    "-T",
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=8",
    "-o",
    "StrictHostKeyChecking=yes",
    "-o",
    "ForwardAgent=no",
    "-o",
    "ClearAllForwardings=yes",
]
REMOTE = """
import sys
now = int(time.time())
data = collect_host(sys.stdin.read().strip())
try:
    data.update(collect_db("/data/qsuite/db/qsuite.db", now))
except (sqlite3.Error, ValueError, OSError):
    data.update(active=[], failed=[], completed=[], metrics=[], alerts={"active": [], "resolved": []},
                autoscaler=[], cloud_ops=[], coverage={"gaps": ["database_unavailable"]})
data["coverage"]["gaps"].extend(data.pop("gaps"))
print(json.dumps(dict(data, now=now), allow_nan=False, separators=(",", ":")))
"""


def client_token():
    supplied = os.environ.get("QSUITE_SRE_READ_TOKEN")
    if supplied:
        return supplied
    path = Path.home() / ".config/qsuite/client.toml"
    try:
        if path.is_symlink() or path.stat().st_mode & 0o077 or path.stat().st_uid != os.getuid():
            return ""
        profile = tomllib.loads(path.read_text(encoding="utf-8"))
        default = profile["profiles"][profile["default_profile"]]
        url = urlsplit(default["url"])
        config = subprocess.run([*SSH, "-G", "aliyun"], capture_output=True, text=True, check=True, timeout=5)
        hostname = next(
            line.split()[1] for line in config.stdout.splitlines() if line.startswith("hostname ")
        )
        if (
            url.hostname == hostname
            and url.scheme in ("http", "https")
            and url.port == 7878
            and url.path in ("", "/")
            and not (url.username or url.password or url.query or url.fragment)
        ):
            return default["token"] if isinstance(default.get("token"), str) else ""
    except (OSError, ValueError, KeyError, TypeError, StopIteration, subprocess.SubprocessError):
        pass
    return ""


def production():
    source = "\n".join((ROOT / file).read_text(encoding="utf-8") for file in ("sre_probe.py", "sre_host.py"))
    program = source + "\n" + REMOTE
    command = "python3 -I -B -c " + shlex.quote("import sys; exec(sys.stdin.read(int(sys.stdin.readline())))")
    payload = f"{len(program)}\n{program}{client_token()}"
    result = subprocess.run(
        [*SSH, "aliyun", command],
        input=payload,
        text=True,
        capture_output=True,
        check=True,
        timeout=45,
        env={k: v for k, v in os.environ.items() if k != "QSUITE_SRE_READ_TOKEN"},
    )
    return json.loads(result.stdout)


def window_metrics(metrics, now, minutes):
    end = now // 60 * 60
    rows = [r for r in metrics if end - minutes * 60 <= r["bucket_utc"] < end]
    capacity = sum(r["capacity_thread_secs"] for r in rows)
    busy = sum(r["busy_thread_secs"] for r in rows)
    hits = sum(r.get("cache_hits", 0) for r in rows)
    requests = sum(r.get("cache_requests", 0) for r in rows)
    complete = {r["bucket_utc"] for r in rows} == set(range(end - minutes * 60, end, 60)) and all(
        r["nodes"] > 0 and r["sample_secs"] == r["nodes"] * 60 and r["capacity_thread_secs"] > 0 for r in rows
    )
    return {
        "minutes": minutes,
        "samples": len(rows),
        "complete": complete,
        "busy_ratio": round(busy / capacity, 5) if capacity else None,
        "capacity_thread_secs": capacity,
        "busy_thread_secs": busy,
        "cache_hit_ratio": round(hits / requests, 5) if requests else None,
        "memory_used_mb_peak": max((r.get("memory_used_mb_peak", 0) for r in rows), default=None),
        "inflight_chunks_peak": max((r.get("inflight_chunks_peak", 0) for r in rows), default=None),
        "completed_core_secs": round(sum(r.get("completed_core_secs", 0) for r in rows), 2),
        "memory_wait_ms": sum(r.get("memory_wait_ms", 0) for r in rows),
        "low_all_minutes": complete
        and all(r["busy_thread_secs"] < 0.4 * r["capacity_thread_secs"] for r in rows),
    }


def task_ref(task):
    return f"{task['task_id']}/{task['run_epoch']}"


def observation(task):
    return [
        task.get(field)
        for field in (
            "status",
            "stage",
            "progress_unit",
            "progress_total",
            "progress_done",
            "commit_seq",
            "wait_reason",
            "wait_started_at",
        )
    ]


def comparable(task):
    total = task.get("progress_total")
    if (
        not total
        or total <= 0
        or task.get("run_epoch") != 1
        or task.get("kind") in ("unknown", None)
        or task.get("stage") == "unknown"
        or task.get("progress_unit") in (None, "unknown")
        or task.get("progress_done") != total
    ):
        return None
    ms = task.get("total_wall_ms")
    if not ms and task.get("started_at") and task.get("finished_at"):
        ms = 1000 * (task["finished_at"] - task["started_at"])
    if not ms or ms <= 0:
        return None
    return comparison_group(task), total, ms / total


def comparison_group(task):
    binding = None
    if task["kind"] == "backtest":
        binding = task.get("binding_group")
        if type(binding) is not int or binding < 0 or type(task.get("strategy_build_id")) is not int:
            return None
    return (
        task["kind"],
        task.get("progress_unit"),
        task.get("strategy_build_id"),
        task.get("mounted_factor_count"),
        task.get("market_cache_status"),
        binding,
    )


def slow_tasks(completed, now, seen, active):
    history = defaultdict(list)
    checked = 0
    found = []
    insufficient = 0
    unconfirmed = set()
    for task in sorted(completed, key=lambda t: t["finished_at"]):
        sample = comparable(task)
        if not sample or not now - 7 * DAY <= task["finished_at"] <= now:
            continue
        group, units, cost = sample
        fresh = task["finished_at"] >= now - DAY and task_ref(task) not in seen
        if group is None:
            if fresh:
                unconfirmed.add(task_ref(task))
            continue
        if fresh:
            peers = [
                v
                for n, v, end in history[group]
                if 0.8 * units <= n <= 1.25 * units and end < task["finished_at"]
            ]
            if len(peers) < 5 and task["kind"] == "backtest":
                insufficient += 1
                unconfirmed.add(task_ref(task))
            if len(peers) >= 5:
                checked += 1
                baseline = statistics.median(peers)
                if cost * units >= 60_000 and cost > baseline * 2:
                    found.append(
                        {
                            "code": "slow_task",
                            "task": task,
                            "samples": len(peers),
                            "ratio": round(cost / baseline, 3),
                            "ms_per_unit": round(cost, 3),
                            "median_ms_per_unit": round(baseline, 3),
                        }
                    )
        history[group].append((units, cost, task["finished_at"]))
    for task in active:
        units = task.get("progress_total")
        if (
            task.get("run_epoch") != 1
            or task["status"] != "running"
            or task.get("wait_reason")
            or not task.get("started_at")
            or not units
            or units < 1
            or task.get("progress_unit") in (None, "unknown")
        ):
            continue
        group = comparison_group(task)
        if group is None:
            unconfirmed.add(task_ref(task))
            continue
        peers = [
            v for n, v, end in history[group] if 0.8 * units <= n <= 1.25 * units and end < task["started_at"]
        ]
        if len(peers) < 5 and task["kind"] == "backtest":
            insufficient += 1
            unconfirmed.add(task_ref(task))
        elapsed = now - task["started_at"]
        if len(peers) >= 5 and elapsed >= 60:
            baseline = statistics.median(peers) * units / 1000
            if elapsed > 2 * baseline:
                found.append(
                    {
                        "code": "running_over_baseline",
                        "task": task,
                        "samples": len(peers),
                        "elapsed_secs": elapsed,
                        "expected_full_secs": round(baseline, 2),
                    }
                )
    return found, checked, insufficient, unconfirmed


def analyze(snapshot, previous):
    now = snapshot["now"]
    host = snapshot.get("host", {})
    coverage = snapshot["coverage"].copy()
    gaps = set(coverage.get("gaps", []))
    last = previous.get("time", 0)
    continuity = (
        bool(last) and 0 <= now - last <= MAX_GAP and previous.get("started_at") == host.get("started_at")
    )
    active = [row.copy() for row in snapshot["active"]]
    failed, completed = snapshot["failed"], snapshot["completed"]
    metrics = snapshot["metrics"]
    short = window_metrics(metrics, now, 20)
    if not short["complete"] and (metrics or snapshot.get("workers")):
        gaps.add("minute_coverage_incomplete")
    current = {
        "time": now,
        "started_at": host.get("started_at"),
        "restart_count": host.get("restart_count"),
        "observations": {},
        "signals": {},
        "deploy_sha": host.get("deploy_sha"),
    }
    findings = []
    terminal_groups = defaultdict(list)

    def flag(code, key=None, **fields):
        key = code if key is None else f"{code}:{key}"
        old = previous.get("signals", {}).get(key, {})
        since = old.get("since", now) if continuity else now
        level = int(fields.get("severity") == "critical") + int(fields.get("unchanged_secs", 0) >= 3600)
        current["signals"][key] = {"since": since, "level": level}
        change = "ongoing" if old and continuity else "new"
        if change == "ongoing" and level > old.get("level", 0):
            change = "worsening"
        findings.append({"code": code, "key": key, "first_seen": since, "change": change, **fields})

    for task in active:
        key = task_ref(task)
        earlier = previous.get("observations", {}).get(key)
        signature = observation(task)
        changed = not continuity or not earlier or earlier["values"] != signature
        since = now if changed else earlier["since"]
        current["observations"][key] = {"values": signature, "since": since}
        task["unchanged_secs"] = now - since
        if now - since < WINDOW:
            continue
        if task["status"] in ("cancelling", "pausing"):
            code = "control_pending"
        elif task["status"] == "queued":
            code = "long_queue"
        else:
            code = "long_wait" if task.get("wait_reason") else "no_progress"
        flag(
            code,
            key,
            task_id=task["task_id"],
            run_epoch=task["run_epoch"],
            unchanged_secs=now - since,
            stage=task.get("stage"),
            wait_reason=task.get("wait_reason"),
        )

    seen = set(previous.get("terminal", []))
    recent = [t for t in failed + completed if now - DAY <= t["finished_at"] <= now]
    for task in failed:
        if task_ref(task) not in seen:
            terminal_groups[("task_failed", task["kind"], task.get("error_kind"))].append({"task": task})
    unknown = sum(
        task["kind"] == "backtest" and comparison_group(task) is None for task in completed + active
    )
    if unknown:
        gaps.add("backtest_binding_unknown")
    coverage["backtest_binding_unknown"] = unknown
    slower, checked, insufficient, unconfirmed = slow_tasks(completed, now, seen, active)
    # A transient coverage gap must not consume the one opportunity to report a slow run.
    current["terminal"] = [task_ref(t) for t in recent if task_ref(t) not in unconfirmed]
    coverage["backtest_insufficient_peers"] = insufficient
    for event in slower:
        task = event["task"]
        if event["code"] == "running_over_baseline":
            flag(event.pop("code"), task_ref(task), **event)
        else:
            terminal_groups[("slow_task", *comparison_group(task))].append(event)
    for key, items in terminal_groups.items():
        items.sort(key=lambda item: (item.get("ratio", 0), item["task"]["finished_at"]), reverse=True)
        evidence = [entry["task"] for entry in items]
        findings.append(
            {
                **items[0],
                "code": key[0],
                "change": "new",
                "count": len(items),
                "first_finished": min(t["finished_at"] for t in evidence),
                "last_finished": max(t["finished_at"] for t in evidence),
                "examples": [task_ref(t) for t in evidence[:10]],
            }
        )
    coverage["new_completed_compared"] = checked
    events = coverage.pop("task_events", {}).get("items", [])
    event_counts = Counter()
    for event in events:
        event_counts[event["event_kind"]] += event["count"]
    coverage["events_1h"] = dict(event_counts)
    roots = {}
    retries = defaultdict(list)
    history = sorted(active + recent, key=lambda row: row["task_id"])
    for task in history:
        parent = task.get("source_task_id")
        if parent and (task.get("created_at") or 0) >= now - 3600:
            root = roots.get(parent, parent)
            roots[task["task_id"]] = root
            retries[root].append(task)
    for root, children in retries.items():
        if len(children) >= 3 and any(t["status"] == "failed" for t in children):
            flag(
                "repeated_retry",
                root,
                source_task_id=root,
                count=len(children),
                examples=[task_ref(t) for t in children[-5:]],
            )

    scheduler = snapshot.get("scheduler", {})
    has_work = (
        (scheduler.get("unassigned") or 0) + (scheduler.get("worker_queued") or 0) > 0
        and (scheduler.get("available_threads") or 0) > 0
        and (scheduler.get("parallelism") or 0) > 1
        and scheduler.get("memory_wait_core_secs") == 0
    )
    if has_work:
        start = previous.get("backlog_since", now) if continuity else now
        current["backlog_since"] = start
        if (
            now - start >= WINDOW
            and short["low_all_minutes"]
            and not short["memory_wait_ms"]
            and not any(g.startswith(("worker", "scheduler_", "minute_")) for g in gaps)
        ):
            flag("low_utilization", busy_ratio=short["busy_ratio"], backlog_secs=now - start)

    for alert in snapshot.get("alerts", {}).get("active", []):
        flag(
            "system_alert",
            f"{alert['reason']}:{alert['target_kind']}:{alert['target_id']}",
            alert=alert,
            severity=alert["severity"],
        )
    if host.get("running") is False or host.get("health") is False or "health_unavailable" in gaps:
        flag("service_unhealthy", severity="critical")
    if host.get("oom_killed"):
        flag("container_oom", severity="critical")
    if (
        last
        and host.get("started_at")
        and previous.get("started_at")
        and host["started_at"] != previous["started_at"]
    ):
        findings.append(
            {
                "code": "service_restarted",
                "change": "new",
                "deployment_changed": host.get("deploy_sha") != previous.get("deploy_sha"),
            }
        )
    for ratio in ("disk_free_ratio", "mem_available_ratio"):
        value = host.get(ratio)
        if value is not None and value < 0.1:
            flag("low_" + ratio, ratio=round(value, 4), severity="critical" if value < 0.05 else "warning")
    for op in snapshot.get("cloud_ops", []):
        if op["status"] == "failed":
            flag("cloud_operation_failed", op["op_kind"], operation=op)

    coverage.update(gaps=sorted(gaps), continuous=continuity)
    daily = snapshot.get("worker_24h", {}).copy()
    if daily.get("capacity_thread_secs") and daily.get("busy_thread_secs") is not None:
        daily["busy_ratio"] = round(daily["busy_thread_secs"] / daily["capacity_thread_secs"], 5)
    summary = {
        "active": dict(Counter(t["status"] for t in active)),
        "worker_24h": daily,
        "worker_20m": short,
        "worker_1h": window_metrics(metrics, now, 60),
        "autoscaler_1h": dict(Counter(row["reason"] for row in snapshot.get("autoscaler", []))),
    }
    for period, seconds in (("hour", 3600), ("day", DAY)):
        rows = [t for t in recent if t["finished_at"] >= now - seconds]
        work = defaultdict(list)
        for task in rows:
            if task["status"] == "completed":
                sample = comparable(task)
                if sample:
                    work[(task["kind"], task["progress_unit"])].append(sample[2])
        summary[period] = {
            "due": now // seconds != last // seconds,
            "throughput": [
                {
                    "kind": k,
                    "unit": u,
                    "count": len(costs),
                    "median_ms_per_unit": round(statistics.median(costs), 3),
                }
                for (k, u), costs in work.items()
            ],
            "completed": dict(Counter(t["kind"] for t in rows if t["status"] == "completed")),
            "failed": dict(Counter(t["kind"] for t in rows if t["status"] == "failed")),
        }
    recovered = []
    terminal_ok = {task_ref(t) for t in completed}
    uncertain = {
        "low_disk_free_ratio": ("disk_",),
        "low_mem_available_ratio": ("memory_",),
        "container_oom": ("container_",),
        "service_unhealthy": ("container_", "health_"),
        "system_alert": ("system_alerts_",),
        "cloud_operation_failed": ("cloud_instance_ops_",),
        "low_utilization": ("worker", "scheduler_", "minute_"),
    }
    for key, old in previous.get("signals", {}).items():
        if key in current["signals"]:
            continue
        code, _, ref = key.partition(":")
        if (code == "running_over_baseline" and ref in unconfirmed and ref not in terminal_ok) or any(
            gap.startswith(uncertain.get(code, ("tasks_",))) for gap in gaps
        ):
            current["signals"][key] = old
            continue
        if code in ("control_pending", "long_queue", "no_progress", "long_wait", "running_over_baseline"):
            if ref not in current["observations"] and ref not in terminal_ok:
                continue
            if not continuity:
                continue
        if code not in ("repeated_retry", "cloud_operation_failed"):
            recovered.append(key)
    recovered.sort()
    findings.sort(key=lambda f: (f.get("severity") != "critical", f.get("change") == "ongoing"))
    coverage["finding_count"] = len(findings)
    return {
        "now": now,
        "coverage": coverage,
        "host": host,
        "summary": summary,
        "workers": snapshot.get("workers", []),
        "scheduler": scheduler,
        "tasks": active,
        "findings": findings,
        "recovered": recovered,
        "cloud_ops": snapshot.get("cloud_ops", []),
        "autoscaler_recent": snapshot.get("autoscaler", [])[:10],
    }, current


def emit(report):
    print(json.dumps(report, allow_nan=False, ensure_ascii=False, separators=(",", ":")))


def inspect(args, state_path=None):
    previous = {}
    corrupt = False
    if state_path and state_path.is_file():
        try:
            previous = json.loads(state_path.read_bytes())
            if (
                not isinstance(previous, dict)
                or previous.get("version") != 1
                or not isinstance(previous.get("time"), int)
                or not isinstance(previous.get("terminal"), list)
                or not isinstance(previous.get("observations"), dict)
                or not all(isinstance(t, str) for t in previous.get("terminal", []))
                or not isinstance(previous.get("signals"), dict)
                or not isinstance(previous.get("backlog_since", 0), int)
                or not all(
                    isinstance(x, dict)
                    and isinstance(x.get("since"), int)
                    and isinstance(x.get("level"), int)
                    for x in previous["signals"].values()
                )
                or not all(
                    isinstance(x, dict)
                    and isinstance(x.get("since"), int)
                    and isinstance(x.get("values"), list)
                    for x in previous["observations"].values()
                )
            ):
                raise ValueError()
        except (ValueError, UnicodeError):
            previous = {}
            corrupt = True
    if args.production:
        snapshot = production()
    else:
        now = int(time.time())
        snapshot = dict(collect_db(args.db, now), now=now)
    if corrupt:
        snapshot["coverage"]["gaps"].append("observation_history_reset")
    report, state = analyze(snapshot, previous)
    if any(
        gap.startswith(("tasks_query", "tasks_columns", "database_")) for gap in report["coverage"]["gaps"]
    ):
        emit(dict(report, status="error"))
        return 1
    if state_path:
        with tempfile.TemporaryDirectory(dir=state_path.parent) as scratch:
            temporary = Path(scratch) / "state.json"
            temporary.touch(mode=0o600)
            temporary.write_text(json.dumps(dict(state, version=1), allow_nan=False), encoding="utf-8")
            os.replace(temporary, state_path)
    report["status"] = "partial" if report["coverage"]["gaps"] else "ok"
    emit(report)
    return 0


def main():
    parser = argparse.ArgumentParser(description="One read-only task inspection. Emits a JSON report.")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument(
        "--production", action="store_true", help="Inspect aliyun over SSH. Optional QSUITE_SRE_READ_TOKEN."
    )
    source.add_argument(
        "--db", type=Path, help="Read a local offline SQLite fixture without SSH or credentials"
    )
    parser.add_argument("--state-dir", type=Path, default=ROOT.parent / ".dev-home/sre")
    parser.add_argument("--no-state", action="store_true", help="Single diagnostic sample without history")
    args = parser.parse_args()
    try:
        if args.no_state:
            return inspect(args)
        prefix = (
            "aliyun" if args.production else hashlib.sha256(str(args.db.resolve()).encode()).hexdigest()[:20]
        )
        args.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        with (args.state_dir / (prefix + ".lock")).open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                emit({"status": "busy", "findings": [], "coverage": {"gaps": ["inspection_in_progress"]}})
                return 3
            return inspect(args, args.state_dir / (prefix + ".json"))
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        emit({"status": "error", "findings": [], "coverage": {"gaps": [type(error).__name__]}})
        return 1


if __name__ == "__main__":
    sys.exit(main())
