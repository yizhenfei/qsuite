"""Bound SRE read-only production inspection gateway. No general shell or writes."""

import errno
import hashlib
import json
import os
import stat
import subprocess
import sys
import uuid
from pathlib import Path

from settings import CONFIG, PINS, SCRIPT_ROOT

HOME = Path(CONFIG["home"])
ROOT = Path(CONFIG["project"])
STATE = HOME / ".local/state/qsuite-ops"
SRE = CONFIG["threads"]["sre"]
PIN = PINS
PERM = {"sre": {"who", "inspect", "inspect-once"}}
PROXY = CONFIG["proxy"]
ENV = {
    "HOME": str(HOME),
    "PATH": "/usr/local/bin:/usr/bin:/bin",
    "LANG": "C.UTF-8",
    "LC_ALL": "C.UTF-8",
    "HTTPS_PROXY": PROXY,
    "HTTP_PROXY": PROXY,
    "NO_PROXY": "localhost,127.0.0.1,::1",
}


class Denied(Exception):
    pass


def require(ok, msg="invalid arguments"):
    if not ok:
        raise Denied(msg)


def checked_dir(path):
    require(path.resolve() == path and path.is_dir(), "directory missing or symlinked")
    return path


def private(path):
    require(path.resolve() == path, "unexpected directory link")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    return checked_dir(path)


def secure_read(path, maxlen=50000):
    require(path.resolve() == path, "refusing symlink")
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as f:
        st = os.fstat(f.fileno())
        require(
            stat.S_ISREG(st.st_mode) and st.st_size <= maxlen and st.st_nlink == 1,
            "unsafe file",
        )
        data = f.read(maxlen + 1)
        require(len(data) <= maxlen)
        return data


def role_for(tid):
    require(tid and str(uuid.UUID(tid)) == tid, "missing Codex thread")
    require(tid == SRE, "unbound Codex thread")
    return "sre"


def running(role, tid):
    job = json.loads(
        secure_read(HOME / ".local/state/heartbeat/jobs" / (role + ".json"), 150000)
    )
    require(
        job["thread"] == tid
        and job["project"] == str(ROOT)
        and job["enabled"] is True
        and job["pending"]
        and job["pending"]["marker"].startswith("[heartbeat " + role + " "),
        "writes require the active, bound heartbeat",
    )


def pinned(names):
    for name in names:
        for file in (SCRIPT_ROOT / name, ROOT / "scripts" / name):
            require(
                hashlib.sha256(secure_read(file, 300000)).hexdigest() == PIN[name],
                "script drift: " + name,
            )


def run(argv, *, stdin=None, cwd=ROOT, seconds=120, capture=False, env=ENV):
    return subprocess.run(
        argv,
        cwd=cwd,
        env=env,
        input=stdin,
        stdin=None if stdin is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE if capture else None,
        timeout=seconds,
        check=False,
    )


def dispatch(args):
    require(args, "missing command")
    tid = os.environ.get("CODEX_THREAD_ID", "")
    role = role_for(tid)
    require(
        Path.cwd() == ROOT and ROOT.resolve() == ROOT, "run from configured project"
    )
    op, *tail = args
    require(op in PERM[role], "action not allowed for role " + role)
    require(not tail)
    if op == "who":
        print("qsuite-ops", role, "scoped to production read")
        return 0
    private(STATE)
    pinned(["sre_inspect.py", "sre_host.py", "sre_probe.py"])
    if op == "inspect":
        running(role, tid)
    cmd = [
        "/usr/bin/python3",
        "-I",
        "-B",
        "-c",
        "import sys;sys.path.insert(0,"
        + repr(str(SCRIPT_ROOT))
        + ");import sre_inspect as p;p.client_token=lambda:'';sys.exit(p.main())",
        "--production",
    ]
    cmd += (
        ["--no-state"]
        if op == "inspect-once"
        else ["--state-dir", str(private(STATE / "sre"))]
    )
    r = run(cmd, capture=True, seconds=65)
    payload = json.loads(r.stdout)
    if op == "inspect-once":
        print(
            json.dumps(
                {
                    "status": payload["status"],
                    "gaps": payload.get("coverage", {}).get("gaps", []),
                    "findings": len(payload.get("findings", [])),
                }
            )
        )
    else:
        print(json.dumps(payload, ensure_ascii=False))
    return r.returncode


def main(args):
    os.umask(0o077)
    try:
        raise SystemExit(dispatch(args))
    except (
        Denied,
        OSError,
        ValueError,
        KeyError,
        IndexError,
        subprocess.SubprocessError,
    ) as e:
        if isinstance(e, Denied):
            detail = str(e)
        elif isinstance(e, OSError) and e.errno is not None:
            code = errno.errorcode.get(e.errno, str(e.errno))
            detail = f"{type(e).__name__}({code})"
            if code in ("EROFS", "EACCES", "EPERM"):
                detail += " (check .rules and restart codex app-server)"
        else:
            detail = type(e).__name__
        print("qsuite-ops denied:", detail, file=sys.stderr)
        raise SystemExit(64)
