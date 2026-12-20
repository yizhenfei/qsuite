import http.client
import json
import math
import os
import re
import subprocess
from pathlib import Path


def _host_number(value):
    return (
        value
        if isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
        else None
    )


def collect_host(token=None):
    gaps = []
    host = dict.fromkeys(
        (
            "health",
            "running",
            "restart_count",
            "oom_killed",
            "started_at",
            "deploy_sha",
            "disk_free_ratio",
            "mem_available_ratio",
            "wal_bytes",
        )
    )

    def get(path, name):
        conn = http.client.HTTPConnection("127.0.0.1", 7878, timeout=5)
        try:
            headers = {"Authorization": "Bearer " + token} if token and name != "health" else {}
            conn.request("GET", path, headers=headers)
            response = conn.getresponse()
            payload = response.read(2 * 1024 * 1024 + 1)
            if response.status != 200 or len(payload) > 2 * 1024 * 1024:
                gaps.append(name + "_unavailable")
                return None
            data = json.loads(payload)
            if not isinstance(data, dict):
                raise TypeError()
            return data
        except (OSError, ValueError, TypeError, http.client.HTTPException):
            gaps.append(name + "_unavailable")
            return None
        finally:
            conn.close()

    health = get("/api/health", "health")
    if health is not None:
        host["health"] = health.get("status") == "ok"
    workers_data = get("/api/workers?summary=true", "workers")
    auto = get("/api/autoscaler", "scheduler")
    workers = []
    numeric = (
        "worker_id",
        "effective_threads",
        "busy_threads",
        "inflight_chunks",
        "remaining_core_secs",
        "memory_used_mb",
        "memory_limit_mb",
        "memory_reserved_mb",
    )
    if workers_data is not None and not isinstance(workers_data.get("nodes"), list):
        gaps.append("workers_invalid")
    if workers_data is not None:
        for raw in workers_data.get("nodes", []) if isinstance(workers_data.get("nodes"), list) else []:
            if not isinstance(raw, dict):
                continue
            item = {key: _host_number(raw.get(key)) for key in numeric}
            item["state"] = raw.get("state") if raw.get("state") in ("active", "draining") else None
            ids = raw.get("active_task_ids")
            item["active_task_ids"] = (
                [i for i in ids if isinstance(i, int) and not isinstance(i, bool) and i > 0]
                if isinstance(ids, list)
                else []
            )
            workers.append(item)
    decision = auto.get("decision") if auto else None
    raw = decision.get("demand") if isinstance(decision, dict) else None
    if auto is not None and not isinstance(raw, dict):
        gaps.append("scheduler_invalid")
    names = (
        "unassigned",
        "worker_queued",
        "in_flight_remaining",
        "forecast_core_secs",
        "available_threads",
        "memory_wait_core_secs",
    )
    scheduler = {key: _host_number(raw.get(key)) if isinstance(raw, dict) else None for key in names}
    scheduler["parallelism"] = None
    if isinstance(raw, dict):
        work = raw.get("work")
        if (
            isinstance(work, list)
            and work
            and all(
                isinstance(w, dict)
                and _host_number(w.get("core_secs")) is not None
                and isinstance(w.get("parallelism"), int)
                and not isinstance(w["parallelism"], bool)
                and w["parallelism"] > 0
                for w in work
            )
        ):
            backlog = (scheduler["unassigned"] or 0) + (scheduler["worker_queued"] or 0)
            if (
                backlog > 0
                and all(
                    scheduler[key] == 0
                    for key in ("in_flight_remaining", "forecast_core_secs", "memory_wait_core_secs")
                )
                and math.isclose(sum(w["core_secs"] for w in work), backlog, rel_tol=1e-6, abs_tol=1e-6)
            ):
                scheduler["parallelism"] = sum(w["parallelism"] for w in work)
    if (
        scheduler["parallelism"] is None
        and (scheduler["unassigned"] or 0) + (scheduler["worker_queued"] or 0) > 0
    ):
        gaps.append("scheduler_parallelism_unknown")
    try:
        fields = "{{json .State.Running}}\n{{json .State.OOMKilled}}\n{{json .State.StartedAt}}\n{{json .RestartCount}}"
        result = subprocess.run(
            ["docker", "inspect", "--format", fields, "qsuited"], capture_output=True, timeout=5, check=False
        )
        if result.returncode or len(result.stdout) > 65536:
            raise ValueError()
        running, oom, started_line, restart_line = result.stdout.decode().strip().split("\n")
        state = {
            "Running": json.loads(running),
            "OOMKilled": json.loads(oom),
            "StartedAt": json.loads(started_line),
        }
        restart = json.loads(restart_line)
        host["running"] = state.get("Running") if isinstance(state.get("Running"), bool) else None
        host["oom_killed"] = state.get("OOMKilled") if isinstance(state.get("OOMKilled"), bool) else None
        host["restart_count"] = _host_number(restart)
        started = state.get("StartedAt")
        host["started_at"] = (
            started
            if isinstance(started, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT[\d:.]+Z", started)
            else None
        )
    except (OSError, ValueError, TypeError, AttributeError, subprocess.TimeoutExpired):
        gaps.append("container_unavailable")
    try:
        with Path("/data/qsuite/.last_deployed_sha").open() as deployed:
            sha = deployed.read(100).strip()
        host["deploy_sha"] = sha if re.fullmatch(r"[0-9a-fA-F]{7,64}", sha) else None
        if host["deploy_sha"] is None:
            gaps.append("deploy_sha_unavailable")
    except (OSError, UnicodeError):
        gaps.append("deploy_sha_unavailable")
    try:
        disk = os.statvfs("/data/qsuite")
        host["disk_free_ratio"] = disk.f_bavail / disk.f_blocks if disk.f_blocks else None
    except OSError:
        gaps.append("disk_unavailable")
    try:
        values = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            parts = line.split()
            if parts[0] in ("MemTotal:", "MemAvailable:"):
                values[parts[0]] = int(parts[1])
        host["mem_available_ratio"] = values["MemAvailable:"] / values["MemTotal:"]
    except (OSError, ValueError, KeyError, ZeroDivisionError, IndexError):
        gaps.append("memory_unavailable")
    try:
        host["wal_bytes"] = os.stat("/data/qsuite/db/qsuite.db-wal").st_size
    except FileNotFoundError:
        host["wal_bytes"] = 0 if Path("/data/qsuite/db/qsuite.db").is_file() else None
        if host["wal_bytes"] is None:
            gaps.append("wal_unavailable")
    except OSError:
        gaps.append("wal_unavailable")
    return {"host": host, "workers": workers, "scheduler": scheduler, "gaps": gaps}
