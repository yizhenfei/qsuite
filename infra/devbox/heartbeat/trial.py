"""Fixed 72-hour network window. Never extend a deadline on restart."""

import json
import re
import time
from datetime import datetime
from pathlib import Path

DURATION = 72 * 3600


def settings(data):
    path = data / "tools-trial.json"
    if not path.is_file():
        return {}
    try:
        cfg = json.loads(path.read_text())
        if (
            type(cfg["begin"]) in (int, float)
            and type(cfg["end"]) in (int, float)
            and 0 < cfg["end"] - cfg["begin"] <= DURATION
        ):
            return cfg
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return {}


def enabled(data):
    cfg = settings(data)
    return bool(
        cfg
        and cfg["begin"] <= time.time() < cfg["end"]
        and not cfg.get("restored")
        and not cfg.get("revoked")
    )


def cache(name):
    return Path.home() / ".cache/qsuite-agents" / name


def note(data, name):
    if not enabled(data):
        return ""
    return (
        "\n当前为限时工具试用。允许直接访问任务所需的公开依赖和文档，可将工具缓存设在 "
        + str(cache(name))
        + "。禁外发私有数据、凭据或日志。工单、Git 写入、生产和审批仍限原角色入口。网络权限随试用结束收回。"
    )


def roots_match(actual, roots, project):
    # Codex may omit the implicit cwd and append its managed visualization root.
    if not isinstance(actual, list) or not all(isinstance(p, str) for p in actual):
        return False
    required = set(roots) - {project}
    extras = set(actual) - set(roots)
    visualization = Path.home() / ".codex" / "visualizations"

    def managed(path):
        try:
            parts = Path(path).relative_to(visualization).parts
            return (
                len(parts) == 4
                and all(p.isdigit() for p in parts[:3])
                and bool(re.fullmatch(r"[0-9a-f-]{36}", parts[3]))
            )
        except ValueError:
            return False

    return required <= set(actual) and all(managed(p) for p in extras)


def apply(c, j, on):
    tid = j["thread"]
    roots = [j["project"]]
    folder = cache(j["name"])
    if on:
        if not folder.is_dir() or folder.resolve() != folder:
            raise RuntimeError("unsafe cache")
        roots.append(str(folder))
    c.call(
        "thread/settings/update",
        threadId=tid,
        approvalsReviewer="auto_review",
        approvalPolicy="on-request",
        sandboxPolicy={
            "type": "workspaceWrite",
            "networkAccess": on,
            "writableRoots": roots,
        },
    )
    rv = c.call("thread/resume", threadId=tid, excludeTurns=True)
    p = rv["sandbox"]
    if (
        rv["thread"]["id"] != tid
        or rv["thread"]["cwd"] != j["project"]
        or p.get("type") != "workspaceWrite"
        or p.get("networkAccess") is not on
        or (str(folder) in p.get("writableRoots", [])) != on
        or not roots_match(p.get("writableRoots", []), roots, j["project"])
        or rv.get("approvalsReviewer") != "auto_review"
        or rv.get("approvalPolicy") != "on-request"
    ):
        raise RuntimeError("sandbox readback mismatch")
    return rv


def counters(h, role, tid, stats, begin=0):
    # Incremental category counts only. Store no command, path, arguments or output.
    entry = stats.setdefault(
        role,
        {"offset": 0, "usage": {}, "denials": 0, "escalations": 0, "network_turns": 0},
    )
    file = next((h.HOME / ".codex/sessions").glob("**/*" + tid + ".jsonl"), None)
    if not file:
        return
    if not entry["offset"] and not begin:
        entry["offset"] = file.stat().st_size
        return
    with file.open("rb") as f:
        if f.seek(0, 2) >= entry["offset"]:
            f.seek(entry["offset"])
        else:
            f.seek(0)
        for _ in range(6000):
            raw = f.readline()
            if not raw.endswith(b"\n"):
                break
            entry["offset"] = f.tell()
            if len(raw) > 1000000:
                continue
            try:
                record = json.loads(raw)
                payload = record["payload"]
                if (
                    begin
                    and datetime.fromisoformat(record["timestamp"]).timestamp() < begin
                ):
                    continue
                if (
                    record["type"] == "turn_context"
                    and payload.get("sandbox_policy", {}).get("network_access") is True
                ):
                    entry["network_turns"] += 1
                if record["type"] != "response_item":
                    continue
                kind = payload["type"]
                if (
                    kind == "function_call" and payload.get("name") == "exec_command"
                ) or (kind == "custom_tool_call" and payload.get("name") == "exec"):
                    a = (
                        json.loads(payload["arguments"])
                        if kind == "function_call"
                        else {}
                    )
                    text = (
                        a.get("cmd", "")
                        if kind == "function_call"
                        else payload.get("input", "")
                    )
                    if "exec_command" not in text and kind == "custom_tool_call":
                        continue
                    elevated = (
                        a.get("sandbox_permissions") == "require_escalated"
                        or "require_escalated" in text
                    )
                    if elevated:
                        entry["escalations"] += 1
                    tools = sorted(
                        set(
                            re.findall(
                                r"(?<![\w-])(qsuite-ops|qsuite-release|cargo|rustfmt|git|gh|npm|uv|curl|wget|ssh|docker|python3|node|pytest|shellcheck)(?![\w-])",
                                text,
                            )
                        )
                    ) or ["other"]
                    for name in tools:
                        entry["usage"][name] = entry["usage"].get(name, 0) + 1
                        if elevated:
                            by = entry.setdefault("extra_requests", {})
                            by[name] = by.get(name, 0) + 1
                    entry["recent_categories"] = tools
                if kind in (
                    "function_call_output",
                    "custom_tool_call_output",
                ) and re.search(
                    r"permission denied|sandbox denied|not permitted|qsuite-(ops|release).*denied|read-only file system|sandbox_permissions.*reject",
                    payload.get("output", ""),
                    re.IGNORECASE,
                ):
                    entry["denials"] += 1
                    for name in entry.get("recent_categories", ["other"]):
                        by = entry.setdefault("possible_denials", {})
                        by[name] = by.get(name, 0) + 1
            except (KeyError, ValueError, AttributeError, TypeError):
                continue


def maintain(h):
    data = h.DATA
    cfg = settings(data)
    if not cfg and (data / "tools-trial.json").exists():
        # Corrupt trial intent must trigger revocation for idle roles as well.
        cfg = {"begin": 0, "end": 1, "revoked": True}
    if not cfg or cfg.get("restored"):
        return
    on = enabled(data)
    applied = set(cfg.get("applied", [])) if cfg.get("mode") == on else set()
    if applied != set(h.QSUITE_ROLES):
        with h.Client(h.ensure_server()) as c:
            for name, tid in h.QSUITE_ROLES.items():
                if name in applied:
                    continue
                try:
                    j = h.get_job(name)
                    if j["thread"] != tid or j["project"] != h.PROJECT:
                        continue
                    thread = c.call("thread/read", threadId=tid)["thread"]
                    if thread["cwd"] != j["project"] or thread["id"] != tid:
                        continue
                    if thread["status"]["type"] == "notLoaded":
                        c.call(
                            "thread/resume",
                            threadId=tid,
                            excludeTurns=True,
                            sandbox="workspace-write",
                            approvalPolicy="on-request",
                            approvalsReviewer="auto_review",
                        )
                    apply(c, j, on)
                    applied.add(name)
                except h.SCHEDULER_ERRORS as e:
                    print("permission maintenance deferred", name, type(e).__name__)
        cfg.update(mode=on, applied=sorted(applied))
        if not on and applied == set(h.QSUITE_ROLES):
            cfg["restored"] = h.stamp(time.time())
        h.atomic(data / "tools-trial.json", cfg)
    log = data / "tools-usage.json"
    stats = json.loads(log.read_text()) if log.exists() else {}
    if not on or time.time() - stats.get("at", 0) >= 60:
        for name, tid in h.QSUITE_ROLES.items():
            counters(h, name, tid, stats, cfg["begin"])
        stats["at"] = int(time.time())
        h.atomic(log, stats)


def command(h, action, hours=72):
    """Persist intent before applying it; revocation retries on every tick."""
    path = h.DATA / "tools-trial.json"
    if action == "start":
        if not 1 <= hours <= 72:
            raise ValueError("trial must be between 1 and 72 hours")
        old = settings(h.DATA)
        if path.exists() and not old.get("restored"):
            raise ValueError("revoke or finish the existing trial first")
        now = time.time()
        for name in h.QSUITE_ROLES:
            cache(name).mkdir(mode=0o700, parents=True, exist_ok=True)
        h.atomic(h.DATA / "tools-usage.json", {})
        h.atomic(path, {"begin": now, "end": now + hours * 3600})
        maintain(h)
    elif action == "revoke":
        cfg = settings(h.DATA)
        if cfg:
            cfg["revoked"] = True
            cfg.pop("restored", None)
            cfg.pop("mode", None)
            h.atomic(path, cfg)
            maintain(h)
    elif action == "stats":
        log = h.DATA / "tools-usage.json"
        print(log.read_text() if log.exists() else "{}")
        return
    print(json.dumps({"enabled": enabled(h.DATA), "trial": settings(h.DATA)}, indent=2))
