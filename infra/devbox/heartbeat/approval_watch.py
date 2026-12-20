"""Observe only approval waits. Persist state locally; notify one dedicated Codex chat."""

from __future__ import annotations

import fcntl
import json
import os
import shlex
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import heartbeat as h

INBOX = h.CONFIG["threads"]["alerts"]
PROJECT = h.PROJECT
THRESHOLD = h.CONFIG["approval_timeout_seconds"]
PAST_LIMIT = 128
ROLE_NAME = {
    "release": "Release Manager · 生产发布",
    "rd": "RD · 开发与提测",
    **{f"rd{i}": f"RD {i} · 开发与提测" for i in range(2, 9)},
    "qa": "QA · 独立回归验收",
    "sre": "SRE · 生产巡检",
}
ACTIONS = frozenset(
    [
        "who",
        "fetch",
        "tree-add",
        "tree-remove",
        "deps",
        "build",
        "build-release",
        "check-pkg",
        "test-pkg",
        "test",
        "quick",
        "web",
        "isolation",
        "reconcile",
        "reconcile-release",
        "queue",
        "issues",
        "issue",
        "search",
        "fingerprints",
        "inspect-once",
        "inspect",
        "preview-qa",
        "preview-sre",
        "qa-claim",
        "qa-renew",
        "qa-release",
        "verify-pass",
        "verify-fail",
        "qa-blocked",
        "sre-create",
        "sre-comment",
        "qa-prepare",
        "qa-resubmit",
        "qa-attest",
        "qa-human",
        "rd-status",
        "rd-claim",
        "rd-release",
        "rd-human",
        "rd-tree",
        "rd-merge",
        "rd-commit",
        "rd-design",
        "rd-ready",
        "rd-check",
    ]
)
PROGRAM = {
    "qsuite-release": "QSuite 发布工具",
    "git": "Git 操作",
    "gh": "GitHub 命令",
    "ssh": "SSH 连接",
    "scp": "远程文件传输",
    "curl": "网络请求",
    "wget": "网络请求",
    "sudo": "管理员权限",
    "systemctl": "系统服务",
    "rm": "文件删除",
    "cargo": "Rust 构建或测试",
    "npm": "Node 依赖或构建",
    "uv": "Python 项目命令",
    "docker": "容器命令",
    "python": "Python 命令",
    "python3": "Python 命令",
}
UNKNOWN = "待审批操作未公开，请查看原对话"


class Observer(h.Client):
    def call(self, method, **params):
        if method == "initialize":
            params["capabilities"] = {"experimentalApi": True}
        return super().call(method, **params)


def command_type(command):
    """Return a fixed category only. Do not copy user arguments into logs or messages."""
    try:
        words = shlex.split(command or "")
        if (
            len(words) == 3
            and Path(words[0]).name in {"bash", "sh", "zsh"}
            and words[1] in {"-lc", "-c"}
        ):
            words = shlex.split(words[2])
        if not words:
            return "命令执行"
        if (
            words[0] == "/usr/local/bin/qsuite-ops"
            and len(words) > 1
            and words[1] in ACTIONS
        ):
            return "QSuite " + words[1]
        return PROGRAM.get(Path(words[0]).name, "命令执行")
    except (ValueError, TypeError, AttributeError):
        return "命令执行"


def describe(client, thread, turn):
    try:
        items = client.call(
            "thread/items/list",
            threadId=thread,
            turnId=turn,
            limit=12,
            sortDirection="desc",
            deferImages=True,
            deferOutput={"commandExecution": True, "mcpToolCall": True},
        )["data"]
        for entry in items:
            item = entry["item"]
            if (
                item.get("status") != "inProgress"
                or entry.get("completedAtMs") is not None
            ):
                continue
            kind = item.get("type")
            if kind == "commandExecution":
                return command_type(item.get("command"))
            if kind in ("mcpToolCall", "dynamicToolCall"):
                return "外部工具调用"
            if kind == "fileChange":
                return "文件修改"
    except h.SCHEDULER_ERRORS:
        pass
    return UNKNOWN


def empty():
    return {"version": 1, "open": {}, "outbox": [], "history": []}


def state_path():
    return h.DATA / "approval-watch.json"


def load():
    p = state_path()
    if not p.exists():
        return empty()
    data = json.loads(p.read_text())
    if data["version"] != 1:
        raise ValueError("unknown alert state")
    return data


def save(data):
    h.atomic(state_path(), data)


def log(data, event, wait, now, **extra):
    row = {
        "at": h.stamp(now),
        "event": event,
        "role": wait["role"],
        "thread": h.QSUITE_ROLES[wait["role"]],
        "id": wait["id"],
        "turn": wait["turn"],
        "category": wait["category"],
        "seconds": max(0, int(now - wait["since"])),
        **extra,
    }
    data["history"] = (data["history"] + [row])[-PAST_LIMIT:]
    print(json.dumps(row, ensure_ascii=False), flush=True)


def enqueue(data, w, kind, now):
    data["outbox"].append(
        {
            "role": w["role"],
            "turn": w["turn"],
            "id": w["id"],
            "category": w["category"],
            "since": w["since"],
            "kind": kind,
            "at": now,
            "attempts": 0,
            "next": 0,
        }
    )


def clear(data, name, now):
    w = data["open"].pop(name, None)
    if w:
        log(data, "approval_cleared", w, now)
        if w["alerted"]:
            pending = [
                e
                for e in data["outbox"]
                if e["id"] == w["id"] and e["kind"] == "waiting"
            ]
            if pending and (
                not pending[0]["attempts"] or pending[0].get("accepted") is False
            ):
                data["outbox"].remove(pending[0])
                log(data, "stale_alert_suppressed", w, now)
            else:
                enqueue(data, w, "cleared", now)


def observe(data, name, turn, category, now):
    """A gap between two approval waits in the same turn starts a new interval."""
    old = data["open"].get(name)
    if old and (not turn or old["turn"] != turn):
        clear(data, name, now)
        old = None
    if not turn:
        return
    if not old:
        old = {
            "role": name,
            "turn": turn,
            "id": uuid.uuid4().hex[:16],
            "since": now,
            "category": category,
            "alerted": False,
        }
        data["open"][name] = old
        log(data, "approval_wait", old, now)
    if old["category"] == UNKNOWN and category != UNKNOWN:
        old["category"] = category
    if now - old["since"] >= THRESHOLD and not old["alerted"]:
        old["alerted"] = True
        enqueue(data, old, "waiting", now)
        log(data, "approval_timeout", old, now)


def read_wait(client, job):
    tid = job["thread"]
    t = client.call("thread/read", threadId=tid, includeTurns=False)["thread"]
    if t["id"] != tid or t["cwd"] != PROJECT or t.get("ephemeral"):
        raise RuntimeError("unexpected thread")
    status = t["status"]
    if status["type"] == "idle":
        return None, None
    if status["type"] != "active":
        raise RuntimeError("unknown live state")
    if "waitingOnApproval" not in status["activeFlags"]:
        return None, None
    turns = client.call(
        "thread/turns/list",
        threadId=tid,
        limit=1,
        itemsView="notLoaded",
        sortDirection="desc",
    )["data"]
    if not turns or turns[0]["status"] != "inProgress":
        raise RuntimeError("no matching live turn")
    key = str(uuid.UUID(turns[0]["id"]))
    return key, describe(client, tid, key)


def marker(event):
    return "[approval-" + event["kind"] + " " + event["id"] + "]"


def notice(event, *, drill=False):
    label = ROLE_NAME[event["role"]]
    elapsed = max(0, int(event["at"] - event["since"])) // 60
    if drill:
        return (
            marker(event)
            + "\n【告警演练】模拟 "
            + label
            + f" 等待审批 {elapsed} 分钟，验证通知送达。实际任务没有被本次演练阻塞，无需处理。"
            "仅回复「告警演练成功，无需处理」，不要调用工具。"
        )
    status = (
        f"审批等待超时，已等待 {elapsed} 分钟。请打开「{label}（DevBox）」查看待审批项。"
        if event["kind"] == "waiting"
        else f"已不再等待审批，等待约 {elapsed} 分钟。审批结果与业务进度请查看原对话。"
    )
    return (
        marker(event)
        + "\n"
        + label
        + " · "
        + status
        + " 起始时间 "
        + h.stamp(event["since"])
        + "。操作线索："
        + event["category"]
        + "。仅展示这条消息，不调用工具、不审批、不发送其他消息。"
    )


def was_received(client, event):
    """Check for an already submitted user message before any retry."""
    turns = client.call(
        "thread/turns/list",
        threadId=INBOX,
        limit=12,
        itemsView="full",
        sortDirection="desc",
    )["data"]
    return any(h.marker_match(t, marker(event)) for t in turns)


def flush(client, data, now, *, drill=False):
    if not data["outbox"]:
        return
    eligible = [x for x in data["outbox"] if x["next"] <= now]
    if not eligible:
        return
    e = eligible[0]
    t = client.call("thread/read", threadId=INBOX, includeTurns=False)["thread"]
    if (
        t["id"] != INBOX
        or t["cwd"] != PROJECT
        or t.get("ephemeral")
        or INBOX in h.QSUITE_ROLES.values()
    ):
        raise RuntimeError("invalid inbox")
    if e["attempts"] and was_received(client, e):
        data["outbox"].remove(e)
        log(data, "approval_notice_received", e, now, kind=e["kind"])
        save(data)
        return
    if t["status"]["type"] not in ("idle", "notLoaded"):
        return
    if e["attempts"] and e.get("accepted") is not False:
        # Never blindly re-send a potentially delivered notification. The next
        # role must still be able to alert if receipt verification is delayed.
        if now >= e["sent"] + 120:
            log(data, "approval_notice_unconfirmed", e, now, kind=e["kind"])
            data["outbox"].remove(e)
            save(data)
        else:
            e["next"] = now + 15
            data["outbox"].remove(e)
            data["outbox"].append(e)
            save(data)
        return
    e["attempts"] += 1
    e["sent"] = now
    e["next"] = now + min(300, 30 * 2 ** min(4, e["attempts"] - 1))
    e["accepted"] = None
    save(data)
    r = h.codex(
        "queue",
        "--remote",
        "unix://",
        "--resume",
        "--thread",
        INBOX,
        "--message",
        notice(e, drill=drill),
        cwd=PROJECT,
        timeout=25,
    )
    e["accepted"] = r.returncode == 0
    if e["accepted"]:
        e["next"] = now + 10
    else:
        data["outbox"].remove(e)
        data["outbox"].append(e)
    log(
        data,
        "approval_notice_queued" if e["accepted"] else "approval_notice_retry",
        e,
        now,
        kind=e["kind"],
        attempt=e["attempts"],
        rc=r.returncode,
    )
    save(data)


def scan(client, data):
    for name, tid in h.QSUITE_ROLES.items():
        if name not in ROLE_NAME:
            continue
        try:
            j = h.get_job(name)
            if j["thread"] != tid or j["project"] != PROJECT:
                raise RuntimeError("changed binding")
            if not (j["enabled"] or j.get("pending") or name in data["open"]):
                continue
            turn, detail = read_wait(client, j)
            observe(data, name, turn, detail, time.time())
        except h.SCHEDULER_ERRORS as exc:
            print(
                name, "approval check unavailable", type(exc).__name__, file=sys.stderr
            )


def watch():
    os.umask(0o077)
    with (h.DATA / "approval-watch.lock").open("a") as fd:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        data = load()
        before = json.dumps(data, sort_keys=True)
        info = h.daemon_info()
        if info.get("status") != "running":
            return
        with Observer(info["socketPath"]) as c:
            scan(c, data)
            if json.dumps(data, sort_keys=True) != before:
                save(data)
            flush(c, data, time.time())


if __name__ == "__main__":
    try:
        watch()
    except h.SCHEDULER_ERRORS as exc:
        sys.exit("approval watch: " + type(exc).__name__)
