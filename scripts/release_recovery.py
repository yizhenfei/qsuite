import json
import os
import shlex
import subprocess

if __package__:
    from . import sre_inspect
else:
    import sre_inspect

TASK_FIELDS = (
    "task_id",
    "kind",
    "status",
    "run_epoch",
    "stage",
    "wait_reason",
    "progress_done",
    "progress_total",
    "progress_unit",
    "commit_seq",
    "checkpoint_at",
    "error_kind",
    "error_hash",
)


def snapshot(task_ids=()):
    data = sre_inspect.production()
    existing = {t["task_id"] for key in ("active", "failed", "completed") for t in data.get(key, [])}
    missing = sorted(
        {int(i) for i in task_ids if isinstance(i, int) and not isinstance(i, bool) and i > 0} - existing
    )
    data["tracked"] = []
    if not missing:
        return data
    source = (sre_inspect.ROOT / "sre_probe.py").read_text()
    program = (
        source
        + """
ids = json.loads(sys.stdin.read())
with sqlite3.connect('file:/data/qsuite/db/qsuite.db?mode=ro', uri=True, timeout=1) as db:
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA query_only=ON')
    db.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
    db.execute('BEGIN')
    found = []
    for task_id in ids:
        row = db.execute('SELECT task_id,kind,status,run_epoch,stage,wait_reason,progress_done,progress_total,progress_unit FROM tasks WHERE task_id=?', (task_id,)).fetchone()
        if row:
            item = dict(row)
            for key, allowed in (('kind', TASK_KINDS),('status', STATUSES),('stage',STAGES),('wait_reason',WAITS),('progress_unit',UNITS)):
                item[key] = safe_enum(item[key],allowed)
            found.append(item)
    db.rollback()
print(json.dumps(found, allow_nan=False))
"""
    )
    program = 'import sys\ndeadline = __import__("time").monotonic() + 5\n' + program
    command = "python3 -I -B -c " + shlex.quote("import sys; exec(sys.stdin.read(int(sys.stdin.readline())))")
    try:
        result = subprocess.run(
            [*sre_inspect.SSH, "aliyun", command],
            input=f"{len(program)}\n{program}{json.dumps(missing)}",
            capture_output=True,
            text=True,
            check=True,
            timeout=12,
            env={k: v for k, v in os.environ.items() if k != "QSUITE_SRE_READ_TOKEN"},
        )
        data["tracked"] = json.loads(result.stdout)
        data["tracked_checked"] = missing
    except (OSError, ValueError, subprocess.SubprocessError):
        data.setdefault("coverage", {}).setdefault("gaps", []).append("tracked_tasks_unavailable")
    return data


def baseline(data):
    result = {
        "now": data.get("now"),
        "host": {
            k: data.get("host", {}).get(k)
            for k in ("health", "running", "started_at", "restart_count", "deploy_sha", "oom_killed")
        },
        "coverage": {"gaps": list(data.get("coverage", {}).get("gaps", []))},
        "workers": [{"active_task_ids": list(w.get("active_task_ids", []))} for w in data.get("workers", [])],
    }
    result["active"] = [{k: t.get(k) for k in TASK_FIELDS} for t in data.get("active", [])]
    return result


def evaluate(before, after, *, elapsed):
    gaps = list(after.get("coverage", {}).get("gaps", []))
    host = after.get("host", {})
    findings, affected, pending = [], [], []
    severity = "ok"
    rank = {"ok": 0, "observing": 1, "warning": 2, "critical": 3}

    def finding(code, level, task=None, **evidence):
        nonlocal severity
        if rank[level] > rank[severity]:
            severity = level
        item = {"code": code, "severity": level, "evidence": evidence}
        if task is not None:
            item["task_id"] = task["task_id"]
            affected.append(task["task_id"])
        findings.append(item)

    unavailable = host.get("health") is not True or host.get("running") is not True
    if unavailable:
        finding("service_unavailable", "critical" if elapsed >= 120 else "observing")
    for alert in after.get("alerts", {}).get("active", []):
        if alert.get("severity") in ("critical", "error"):
            if alert.get("target_kind") == "task" and isinstance(alert.get("target_id"), int):
                finding("task_alert", "warning", {"task_id": alert["target_id"]}, reason=alert.get("reason"))
            else:
                finding("critical_system_alert", "critical", reason=alert.get("reason"))
    if host.get("oom_killed"):
        finding("container_oom", "critical")
    task_gaps = any(g.startswith(("database_", "tasks_", "tracked_tasks_")) for g in gaps)
    if gaps:
        finding("observation_incomplete", "observing", gaps=gaps)
    rows = {
        t["task_id"]: t for key in ("active", "failed", "completed", "tracked") for t in after.get(key, [])
    }
    tracked_checked = set(after.get("tracked_checked", []))
    old_tasks = before.get("active", [])
    old_active = [t for t in old_tasks if t.get("status") in ("running", "queued", "pausing", "cancelling")]
    losses = 0
    needs_workers = False
    for old in old_active:
        task = rows.get(old["task_id"])
        if task_gaps:
            pending.append(old["task_id"])
            continue
        if task is None:
            if old["task_id"] in tracked_checked:
                level = "warning" if elapsed >= 120 else "observing"
                finding("task_missing", level, old, previous_status=old["status"])
                losses += elapsed >= 120
            else:
                finding("task_status_unknown", "observing", old)
            pending.append(old["task_id"])
            continue
        if (
            task.get("status") == "completed"
            or (task.get("status") == "paused" and old["status"] == "pausing")
            or (task.get("status") == "cancelled" and old["status"] == "cancelling")
        ):
            continue
        if task.get("status") in ("failed", "cancelled"):
            finding(
                "task_recovery_failed",
                "warning",
                old,
                status=task["status"],
                error_kind=task.get("error_kind"),
            )
            losses += 1
            continue
        needs_workers |= task.get("status") in ("running", "queued") and task.get("wait_reason") in (
            None, "", "worker", "waiting_for_workers", "capacity",
        )
        same_stage = task.get("stage") == old.get("stage") and task.get("progress_unit") == old.get(
            "progress_unit"
        )
        cp_old, cp_new = old.get("commit_seq"), task.get("commit_seq")
        old_done, new_done = old.get("progress_done"), task.get("progress_done")
        if same_stage and cp_old is not None and cp_new is not None and cp_new < cp_old:
            finding("checkpoint_regressed", "warning", old, before=cp_old, after=cp_new)
        elif (
            same_stage
            and old_done
            and new_done == 0
            and (task.get("run_epoch") or 0) > (old.get("run_epoch") or 0)
        ):
            finding("task_restarted_from_zero", "warning", old, before=old_done, after=new_done)
        progressed = (
            not same_stage
            or (cp_old is not None and cp_new is not None and cp_new > cp_old)
            or (isinstance(old_done, int) and isinstance(new_done, int) and new_done > old_done)
        )
        if not progressed:
            pending.append(old["task_id"])
            if elapsed >= 1200:
                code = "recovery_waiting" if task.get("wait_reason") else "recovery_no_progress"
                finding(code, "warning", old, wait_reason=task.get("wait_reason"), elapsed_secs=elapsed)
    if losses >= 2 and losses * 2 >= len(old_active):
        finding(
            "systemic_task_recovery_failure", "critical", failed_tasks=losses, original_tasks=len(old_active)
        )
    missing_workers = bool(before.get("workers")) and needs_workers and not after.get("workers")
    if missing_workers and "workers_unavailable" not in gaps:
        finding("workers_not_reconnected", "warning" if elapsed >= 600 else "observing")
    readiness_gaps = any(
        g.startswith(("database_", "tasks_", "tracked_tasks_", "container_", "health_"))
        or (needs_workers and g.startswith("workers_"))
        for g in gaps
    )
    ready = not unavailable and not readiness_gaps and severity != "critical"
    if pending and severity == "ok":
        severity = "observing"
    return {
        "severity": severity,
        "ready": ready,
        "findings": findings,
        "affected_task_ids": sorted(set(affected)),
        "pending_task_ids": sorted(set(pending)),
        "gaps": gaps,
    }
