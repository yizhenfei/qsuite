"""Small, single-user scheduler for existing Codex SSH conversations."""

import argparse
import contextlib
import fcntl
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime
from pathlib import Path

# Local status commands and offline tests do not open a transport.
try:
    from websockets.exceptions import WebSocketException
except ModuleNotFoundError as error:
    if error.name != "websockets":
        raise
    TRANSPORT_ERRORS = ()
else:
    TRANSPORT_ERRORS = (WebSocketException,)

SCHEDULER_ERRORS = (
    OSError,
    RuntimeError,
    ValueError,
    KeyError,
    TypeError,
    IndexError,
    subprocess.SubprocessError,
    *TRANSPORT_ERRORS,
)

HOME = Path.home()
DATA = HOME / ".local/state/heartbeat"
JOBS = DATA / "jobs"
LOGS = DATA / "events"
CODEX = HOME / ".local/bin/codex"


def stamp(timestamp):
    if not timestamp:
        return "-"
    return datetime.fromtimestamp(timestamp).astimezone().isoformat(timespec="seconds")


def atomic(path, obj):
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            json.dump(obj, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
            os.replace(tmp, path)
            d = os.open(path.parent, os.O_DIRECTORY)
            try:
                os.fsync(d)
            finally:
                os.close(d)
        finally:
            tmp.unlink(missing_ok=True)


@contextlib.contextmanager
def locked():
    for d in (DATA, JOBS, LOGS):
        d.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (DATA / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def valid_name(value):
    if not re.fullmatch(r"[a-z][a-z0-9_-]{0,39}", value):
        raise ValueError("名称应以小写字母开头，仅允许小写字母、数字、_ 或 -")
    return value


def file_for(name):
    return JOBS / (valid_name(name) + ".json")


def get_job(name):
    file = file_for(name)
    if not file.is_file():
        raise ValueError("任务不存在 " + name)
    job = json.loads(file.read_text())
    if job["name"] != name or job["thread"] != str(uuid.UUID(job["thread"])):
        raise ValueError("任务配置不匹配")
    return job


def save(job):
    atomic(file_for(job["name"]), job)


def record(job, kind, **details):
    now = time.time()
    row = {"at": stamp(now), "event": kind, **details}
    job["last"] = row
    save(job)
    path = LOGS / (job["name"] + ".jsonl")
    if path.exists() and path.stat().st_size > 2_000_000:
        os.replace(path, path.with_suffix(".previous"))
    with path.open("a") as f:
        print(json.dumps(row, ensure_ascii=False), file=f)
    print(job["name"], json.dumps(row, ensure_ascii=False), flush=True)


def codex(*args, **kw):
    return subprocess.run(
        [str(CODEX), *args],
        text=True,
        check=False,
        capture_output=True,
        stdin=subprocess.DEVNULL,
        timeout=kw.pop("timeout", 20),
        **kw,
    )


def daemon_info():
    r = codex("app-server", "daemon", "version", timeout=10)
    if r.returncode and not r.stdout.strip():
        return {"status": "unreachable"}
    return json.loads(r.stdout)


def ensure_server():
    info = daemon_info()
    if info.get("status") != "running":
        if os.environ.get("HEARTBEAT_TIMER") == "1":
            # Start outside the short-lived timer cgroup. Reload checks the existing
            # server and never terminates an agent session.
            r = subprocess.run(
                ["systemctl", "--user", "reload-or-restart", "devbox-codex.service"],
                timeout=85,
                check=False,
                capture_output=True,
            )
        else:
            r = codex("app-server", "daemon", "start", timeout=60)
        if r.returncode:
            raise RuntimeError("Codex daemon 启动失败")
        info = daemon_info()
    if info.get("status") != "running":
        raise RuntimeError("Codex daemon 未就绪")
    return info["socketPath"]


class Client:
    def __init__(self, path):
        self.path = path

    def __enter__(self):
        if not TRANSPORT_ERRORS:
            raise RuntimeError("WebSocket transport requires the locked heartbeat environment")
        from websockets.sync.client import unix_connect

        self.ws = unix_connect(
            self.path,
            uri="ws://localhost",
            proxy=None,
            open_timeout=6,
            close_timeout=1,
            max_size=32 * 1024 * 1024,
        )
        self.idx = 0
        try:
            self.call(
                "initialize",
                capabilities={"experimentalApi": True},
                clientInfo={"name": "devbox_heartbeat", "version": "1.0"},
            )
            self.ws.send('{"method":"initialized"}')
        except Exception:
            self.ws.close()
            raise
        return self

    def __exit__(self, *args):
        self.ws.close()

    def call(self, method, **params):
        self.idx += 1
        self.ws.send(json.dumps({"id": self.idx, "method": method, "params": params}))
        deadline = time.monotonic() + 12
        while True:
            r = json.loads(self.ws.recv(timeout=max(0, deadline - time.monotonic())))
            if r.get("id") == self.idx and "method" not in r:
                if "error" in r:
                    raise RuntimeError(f"{method} error {r['error'].get('code')}")
                return r["result"]
            if time.monotonic() >= deadline:
                raise TimeoutError(method)

    def snapshot(self, job):
        ident = job["thread"]
        t = self.call("thread/read", threadId=ident)["thread"]
        if (
            t["id"] != ident
            or Path(t["cwd"]).resolve(strict=True) != Path(job["project"])
            or t.get("ephemeral")
        ):
            raise RuntimeError("线程或工作区校验失败")
        turns = self.call(
            "thread/turns/list",
            threadId=ident,
            limit=12 if job.get("pending") else 1,
            itemsView="summary",
            sortDirection="desc",
        )["data"]
        if not turns:
            raise RuntimeError("该对话没有可核对的历史")
        return t["status"]["type"], turns


def marker_match(turn, marker):
    return any(
        c.get("type") == "text" and c.get("text", "").startswith(marker)
        for item in turn.get("items", [])
        if item["type"] == "userMessage"
        for c in item["content"]
    )


def observe(job, turns, now):
    pending = job.get("pending")
    if not pending:
        return
    match = next((u for u in turns if marker_match(u, pending["marker"])), None)
    if match is None:
        if now - pending["at"] > 120 and not pending.get("uncertain"):
            pending["uncertain"] = True
            record(job, "delivery_unconfirmed", marker=pending["marker"])
        return
    if match["status"] == "inProgress":
        if not pending.get("turn"):
            pending["turn"] = match["id"]
            record(job, "running", turn=match["id"])
        return
    if match["status"] not in ("completed", "failed", "interrupted"):
        return
    job["pending"] = None
    if match["status"] == "completed":
        job["completed"] += 1
    else:
        job["failures"] += 1
    job["result"] = {"turn": match["id"], "status": match["status"], "at": stamp(now)}
    record(job, match["status"], turn=match["id"], marker=pending["marker"])


def load_config(path):
    config = json.loads(path.read_text())
    if (
        not isinstance(config.get("project"), str)
        or not Path(config["project"]).is_absolute()
    ):
        raise ValueError("project must be an absolute path")
    threads = config.get("threads")
    required = {"rd", "qa", "sre", "release", "alerts"}
    if not isinstance(threads, dict):
        raise ValueError("threads must be a mapping")
    keys = set(threads)
    extras = keys - required
    if not required <= keys or not all(re.fullmatch(r"rd[2-8]", k) for k in extras):
        raise ValueError("invalid role bindings")
    nums = sorted(int(k[2:]) for k in extras)
    if nums != list(range(2, 2 + len(nums))):
        raise ValueError("numbered RD roles must be contiguous starting at rd2")
    ordered = (
        "rd",
        *(f"rd{i}" for i in range(2, 2 + len(nums))),
        "qa",
        "sre",
        "release",
        "alerts",
    )
    roles = {role: str(uuid.UUID(threads[role])) for role in ordered}
    if len(set(roles.values())) != len(roles):
        raise ValueError("threads must be distinct")
    for key in ("interval_seconds", "approval_timeout_seconds"):
        if type(config[key]) is not int or config[key] < 30:
            raise ValueError("invalid " + key)
    return {**config, "threads": roles}


CONFIG = load_config(
    Path(
        os.environ.get("HEARTBEAT_CONFIG", str(Path(__file__).with_name("devbox.json")))
    )
)
PROJECT = CONFIG["project"]
QSUITE_ROLES = {k: v for k, v in CONFIG["threads"].items() if k != "alerts"}
QSUITE_REVIEWER = "auto_review"


def is_dev_role(role):
    return role == "qa" or role == "rd" or bool(re.fullmatch(r"rd[2-8]", role))


def role_cache(role):
    return HOME / ".cache/qsuite-agents" / role


def roots_match(actual, roots, project):
    # Codex may omit the implicit cwd and append its managed visualization root.
    if not isinstance(actual, list) or not all(isinstance(p, str) for p in actual):
        return False
    required = set(roots) - {project}
    extras = set(actual) - set(roots)
    visualization = HOME / ".codex" / "visualizations"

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


def role_policy(job):
    name = job["name"]
    if is_dev_role(name):
        (role_cache(name) / "target").mkdir(mode=0o700, parents=True, exist_ok=True)
        return "danger-full-access", "never", {"type": "dangerFullAccess"}
    if name == "sre":
        return (
            "workspace-write",
            "on-request",
            {
                "type": "workspaceWrite",
                "networkAccess": True,
                "writableRoots": [job["project"]],
            },
        )
    return (
        "workspace-write",
        "on-request",
        {
            "type": "workspaceWrite",
            "networkAccess": False,
            "writableRoots": [job["project"]],
        },
    )


def apply_sandbox(client, job):
    tid = job["thread"]
    _, approval_policy, sandbox_policy = role_policy(job)
    client.call(
        "thread/settings/update",
        threadId=tid,
        approvalsReviewer=QSUITE_REVIEWER,
        approvalPolicy=approval_policy,
        sandboxPolicy=sandbox_policy,
    )
    rv = client.call("thread/resume", threadId=tid, excludeTurns=True)
    p = rv.get("sandbox", {})
    if (
        rv["thread"]["id"] != tid
        or rv["thread"]["cwd"] != job["project"]
        or rv.get("approvalPolicy") != approval_policy
        or p.get("type") != sandbox_policy["type"]
    ):
        raise RuntimeError("远程角色权限异常，停止本次投递")
    if sandbox_policy["type"] == "workspaceWrite":
        if rv.get("approvalsReviewer") != QSUITE_REVIEWER:
            raise RuntimeError("DevBox 自动审核未生效，停止本次投递")
        if p.get("networkAccess") is not sandbox_policy[
            "networkAccess"
        ] or not roots_match(
            p.get("writableRoots", []),
            sandbox_policy["writableRoots"],
            job["project"],
        ):
            raise RuntimeError("远程角色权限异常，停止本次投递")
    return rv


def check_role(job, client):
    name = job["name"]
    if name not in QSUITE_ROLES and job["thread"] not in QSUITE_ROLES.values():
        return
    if QSUITE_ROLES.get(name) != job["thread"] or job["project"] != PROJECT:
        raise RuntimeError("QSuite 角色绑定不匹配")
    sandbox_mode, approval_policy, _ = role_policy(job)
    client.call(
        "thread/resume",
        threadId=job["thread"],
        excludeTurns=True,
        sandbox=sandbox_mode,
        approvalPolicy=approval_policy,
        approvalsReviewer=QSUITE_REVIEWER,
    )
    result = apply_sandbox(client, job)
    if result["thread"]["status"]["type"] != "idle":
        raise RuntimeError("角色会话状态变化，本轮跳过")


def envelope(job):
    # The canonical scheduled prompt is just the second paragraph of heartbeat.md.
    # Local CLI mappings are host-specific, not part of the role's workflow.
    if job["name"] not in QSUITE_ROLES:
        return job["prompt"]
    path = Path(__file__).resolve().parent / "env" / (job["name"] + ".md")
    return job["prompt"] + "\n\n【DevBox 工具映射】\n" + load_prompt(path)


def dispatch(job, client, now, manual=False):
    due = manual or (job["enabled"] and job["next"] <= now)
    if due and job["enabled"]:
        # Drop missed intervals, including time while the host was off.
        job["next"] = now + job["seconds"]
        save(job)
    if not (due or job.get("pending")):
        return
    state, turns = client.snapshot(job)
    observe(job, turns, now)
    if not due:
        return
    if job.get("pending") or state == "active" or turns[0]["status"] == "inProgress":
        record(job, "skip_busy", state=state)
        return
    if state not in ("idle", "notLoaded"):
        raise RuntimeError(f"Codex 状态异常 {state}")
    if job["limit"] and job["sent"] >= job["limit"]:
        job["enabled"] = False
        record(job, "limit_reached")
        return
    check_role(job, client)
    instruction = envelope(job)
    marker = "[heartbeat " + job["name"] + " " + uuid.uuid4().hex[:16] + "]"
    job["pending"] = {"marker": marker, "at": now}
    job["sent"] += 1
    if job["limit"] and job["sent"] >= job["limit"]:
        job["enabled"] = False
    # Persist before the external operation. Never auto-resend an ambiguous delivery.
    record(job, "dispatch", marker=marker)
    r = codex(
        "queue",
        "--remote",
        "unix://",
        "--resume",
        "--thread",
        job["thread"],
        "--message",
        marker + "\n" + instruction,
        cwd=job["project"],
        timeout=32,
    )
    if r.returncode:
        job["failures"] += 1
        record(job, "queue_error", rc=r.returncode, marker=marker)
        raise RuntimeError("队列调用失败，需检查投递状态")
    record(job, "queued", marker=marker, warning=bool(r.stderr.strip()))


def alert_state():
    path = DATA / "approval-watch.json"
    if not path.exists():
        return {"open": {}, "history": [], "outbox": []}
    return json.loads(path.read_text())


def approval_wait(role):
    wait = alert_state()["open"].get(role)
    if not wait:
        return None
    return {
        **wait,
        "seconds": max(0, int(time.time() - wait["since"])),
        "since": stamp(wait["since"]),
    }


def view(j):
    pending = j.get("pending")
    flag = "enabled" if j["enabled"] else "paused"
    return {
        "name": j["name"],
        "schedule": flag,
        "interval_s": j["seconds"],
        "next": stamp(j["next"]) if j["enabled"] else "-",
        "thread": j["thread"],
        "project": j["project"],
        "attempts": j["sent"],
        "completed": j["completed"],
        "failures": j["failures"],
        "limit": j["limit"],
        "pending": pending,
        "approval_wait": approval_wait(j["name"]),
        "last_result": j.get("result"),
        "last": j.get("last"),
    }


def tick():
    todo = []
    now = time.time()
    for file in sorted(JOBS.glob("*.json")):
        try:
            j = get_job(file.stem)
            if j.get("pending") or (j["enabled"] and j["next"] <= now):
                todo.append(j)
        except SCHEDULER_ERRORS as e:
            print("invalid job", file.name, type(e).__name__, file=sys.stderr)
    if not todo:
        return
    for j in todo:
        try:
            with Client(ensure_server()) as c:
                dispatch(j, c, time.time())
        except SCHEDULER_ERRORS as e:
            if j["enabled"] and j["next"] <= time.time():
                j["next"] = time.time() + j["seconds"]
            record(
                j,
                "scheduler_error",
                error=type(e).__name__,
                detail=str(e)[:120] if type(e) == RuntimeError else "",
            )


def interval(value):
    m = re.fullmatch(r"([1-9][0-9]{0,6})([smhd])", value)
    if not m:
        raise ValueError("周期格式示例 10m、1h、1d")
    seconds = int(m[1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[m[2]]
    if seconds < 30:
        raise ValueError("周期至少 30 秒")
    return seconds


def load_prompt(path):
    prompt = path.read_text().strip()
    if not 0 < len(prompt.encode()) <= 48000:
        raise ValueError("提示词须为 1 至 48000 字节")
    return prompt


def configure(j, every=None, prompt_file=None):
    if j["enabled"] or j["pending"]:
        raise ValueError("暂停并等上一轮完成后再修改")
    if every is None and prompt_file is None:
        raise ValueError("请指定周期或提示词")
    if every is not None:
        j["seconds"] = interval(every)
    if prompt_file is not None:
        j["prompt"] = load_prompt(prompt_file)
    record(
        j,
        "updated_paused",
        seconds=j["seconds"],
        prompt_changed=prompt_file is not None,
    )


def parse():
    p = argparse.ArgumentParser(description="DevBox 固定对话调度。add 后默认暂停。")
    sub = p.add_subparsers(dest="cmd", required=True)
    for s in ["list", "doctor", "tick"]:
        sub.add_parser(s)
    alerts = sub.add_parser("alerts", help="审批等待和脱敏告警历史")
    alerts.add_argument("--history", action="store_true")
    alerts.add_argument("-n", type=int, default=15)
    a = sub.add_parser("set")
    a.add_argument("name")
    a.add_argument("--every")
    a.add_argument("--prompt-file", type=Path)
    a = sub.add_parser("add")
    a.add_argument("name")
    a.add_argument("--thread", required=True, type=uuid.UUID)
    a.add_argument("--project", required=True, type=Path)
    a.add_argument("--prompt-file", required=True, type=Path)
    a.add_argument("--every", default=str(CONFIG["interval_seconds"]) + "s")
    a.add_argument("--limit", type=int, default=0, help="最多投递轮数，0 表示不限制")
    for s in ["run", "status", "pause", "resume", "remove", "logs", "acknowledge"]:
        a = sub.add_parser(s)
        a.add_argument("name")
        if s == "logs":
            a.add_argument("-n", type=int, default=15)
        if s == "acknowledge":
            a.add_argument("--marker", required=True)
    return p.parse_args()


def main():
    os.umask(0o077)
    a = parse()
    if a.cmd == "alerts":
        data = alert_state()
        if a.history:
            for row in data["history"][-max(1, a.n) :]:
                print(json.dumps(row, ensure_ascii=False))
        else:
            waits = {role: approval_wait(role) for role in data["open"]}
            print(
                json.dumps(
                    {"waiting": waits, "notifications_pending": len(data["outbox"])},
                    ensure_ascii=False,
                    indent=2,
                )
            )
        return
    if a.cmd == "doctor":
        with Client(ensure_server()) as c:
            print("Codex app-server OK", c.path)
        return
    with locked():
        if a.cmd == "tick":
            tick()
            return
        if a.cmd == "list":
            for path in sorted(JOBS.glob("*.json")):
                j = view(get_job(path.stem))
                print(
                    j["name"],
                    j["schedule"],
                    str(j["interval_s"]) + "s",
                    j["next"],
                    "pending" if j["pending"] else "-",
                    j["completed"],
                    j["thread"],
                )
            return
        path = file_for(a.name)
        if a.cmd == "logs":
            log = LOGS / (a.name + ".jsonl")
            if not log.exists():
                raise ValueError("尚无运行记录")
            print("\n".join(log.read_text().splitlines()[-max(1, a.n) :]))
            return
        if a.cmd == "add":
            if path.exists() or any(
                get_job(p.stem)["thread"] == str(a.thread) for p in JOBS.glob("*.json")
            ):
                raise ValueError("任务名或对话已绑定")
            if a.limit < 0:
                raise ValueError("投递次数不能为负数")
            seconds = interval(a.every)
            prompt = load_prompt(a.prompt_file)
            j = {
                "name": a.name,
                "project": str(a.project.resolve(strict=True)),
                "prompt": prompt,
                "thread": str(a.thread),
                "seconds": seconds,
                "enabled": False,
                "next": 0,
                "pending": None,
                "sent": 0,
                "completed": 0,
                "failures": 0,
                "limit": a.limit,
            }
            with Client(ensure_server()) as c:
                c.snapshot(j)
            record(j, "created_paused")
            return
        j = get_job(a.name)
        if a.cmd == "status":
            print(json.dumps(view(j), ensure_ascii=False, indent=2))
        elif a.cmd == "set":
            configure(j, a.every, a.prompt_file)
        elif a.cmd == "pause":
            j["enabled"] = False
            record(j, "paused")
        elif a.cmd == "resume":
            if j["limit"] and j["sent"] >= j["limit"]:
                raise ValueError("已达到运行次数上限")
            if not j["enabled"]:
                j["enabled"] = True
                j["next"] = time.time() + j["seconds"]
                record(j, "resumed", next=stamp(j["next"]))
        elif a.cmd == "run":
            with Client(ensure_server()) as c:
                dispatch(j, c, time.time(), manual=True)
        elif a.cmd == "remove":
            if j["enabled"] or j["pending"]:
                raise ValueError("请先暂停调度并等待本轮结束")
            record(j, "removed")
            path.unlink()
        elif a.cmd == "acknowledge":
            if (
                j["enabled"]
                or not j.get("pending")
                or j["pending"]["marker"] != a.marker
            ):
                raise ValueError("仅可核销已暂停任务的指定待确认轮次")
            with Client(ensure_server()) as c:
                state, turns = c.snapshot(j)
                if (
                    state not in ("idle", "notLoaded")
                    or turns[0]["status"] == "inProgress"
                ):
                    raise ValueError("对话仍在执行")
            j["pending"] = None
            record(j, "acknowledged", marker=a.marker)


if __name__ == "__main__":
    try:
        main()
    except BlockingIOError:
        sys.exit("调度操作正在进行，请稍后重试")
    except SCHEDULER_ERRORS as exc:
        sys.exit(str(exc))
