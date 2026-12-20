"""Host-scoped QSuite actions. The command never dispatches a free-form shell."""

import errno
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import uuid
from pathlib import Path

from settings import CONFIG, PINS, SCRIPT_ROOT, rd_roles

HOME = Path(CONFIG["home"])
ROOT = Path(CONFIG["project"])
STATE = HOME / ".local/state/qsuite-ops"
REPO = CONFIG["repo"]
URL = "https://github.com/" + REPO
GH = CONFIG["gh"]
RECONCILE_ENV = CONFIG["reconcile_env"]
PRIMARY = CONFIG["threads"]["rd"]
SECONDARY = CONFIG["threads"].get("rd2")
QA = CONFIG["threads"]["qa"]
SRE = CONFIG["threads"]["sre"]
RD_THREADS = {CONFIG["threads"][name]: name for name in rd_roles(CONFIG["threads"])}
RD = os.environ.get("CODEX_THREAD_ID", "")
PIN = PINS
COMMON = {"who"}
DEV = {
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
}
READ = {"issues", "issue", "search", "fingerprints"}
RD_ACTIONS = {
    "rd-claim",
    "rd-release",
    "rd-human",
    "rd-tree",
    "rd-merge",
    "rd-commit",
    "rd-design",
    "rd-ready",
    "rd-check",
}
PERM = {
    role: COMMON
    | READ
    | (DEV - {"tree-add", "tree-remove"})
    | RD_ACTIONS
    | {"queue", "rd-status"}
    for role in RD_THREADS.values()
}
QA_ACTIONS = {
    "qa-claim",
    "qa-renew",
    "qa-release",
    "verify-pass",
    "verify-fail",
    "qa-blocked",
    "qa-prepare",
    "qa-resubmit",
    "qa-human",
    "qa-attest",
}
SRE_ACTIONS = {"sre-create", "sre-comment"}
PERM.update(
    {
        "qa": COMMON | READ | DEV | QA_ACTIONS | {"queue", "preview-qa"},
        "sre": COMMON | READ | SRE_ACTIONS | {"inspect", "inspect-once", "preview-sre"},
    }
)
PROXY = CONFIG["proxy"]
ENV = {
    "HOME": str(HOME),
    "PATH": str(Path(GH).parent) + ":/usr/bin:/bin",
    "LANG": "C.UTF-8",
    "LC_ALL": "C.UTF-8",
    "GH_HOST": "github.com",
    "GH_REPO": REPO,
    "GH_PROMPT_DISABLED": "1",
    "GH_NO_UPDATE_NOTIFIER": "1",
    "GH_CONFIG_DIR": str(HOME / ".config/gh"),
    "GIT_TERMINAL_PROMPT": "0",
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_GLOBAL": "/dev/null",
    "GIT_PAGER": "cat",
    "GIT_CONFIG_COUNT": "4",
    "GIT_CONFIG_KEY_0": "core.hooksPath",
    "GIT_CONFIG_VALUE_0": "/dev/null",
    "GIT_CONFIG_KEY_1": "core.fsmonitor",
    "GIT_CONFIG_VALUE_1": "false",
    "GIT_CONFIG_KEY_2": "credential.helper",
    "GIT_CONFIG_VALUE_2": "",
    "GIT_CONFIG_KEY_3": "credential.https://github.com.helper",
    "GIT_CONFIG_VALUE_3": "!" + GH + " auth git-credential",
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
    roles = {**RD_THREADS, QA: "qa", SRE: "sre"}
    require(tid in roles, "unbound Codex thread")
    return roles[tid]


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


def output(argv, **kwargs):
    res = run(argv, capture=True, **kwargs)
    require(res.returncode == 0, "prerequisite command failed")
    return res.stdout.decode().strip()


def git_config():
    require(
        (ROOT / ".git").is_dir() and (ROOT / ".git").resolve() == ROOT / ".git",
        "unexpected git directory",
    )
    keys = output(
        ["/usr/bin/git", "config", "--no-includes", "--local", "--name-only", "--list"]
    ).splitlines()
    allowed = {
        "core.repositoryformatversion",
        "core.filemode",
        "core.bare",
        "core.logallrefupdates",
        "extensions.objectformat",
        "remote.origin.url",
        "remote.origin.fetch",
        "branch.main.remote",
        "branch.main.merge",
        "user.name",
        "user.email",
    }
    require(
        all(
            k in allowed or re.fullmatch(r"branch\.[-.a-zA-Z0-9_/]+\.(merge|remote)", k)
            for k in keys
        ),
        "unexpected repository configuration",
    )
    require(
        output(["/usr/bin/git", "remote", "get-url", "origin"]) in (URL, URL + ".git"),
        "origin mismatch",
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
    if op == "who":
        require(not tail)
        print("qsuite-ops", role, "scoped to", REPO)
        return 0
    private(STATE)
    pinned(["gh-issue-flow.sh", "qa_promotion.py"])
    git_config()
    if op in RD_ACTIONS | QA_ACTIONS | SRE_ACTIONS or op == "inspect":
        running(role, tid)
    if role in RD_THREADS.values():
        from rd import handle

        return handle(op, tail)
    if op in DEV:
        from build_ops import develop

        if op == "test":
            from qa_scope import run_verified_test

            require(len(tail) == 1)
            return run_verified_test(tail[0], lambda: develop(tid, op, tail))
        return develop(tid, op, tail)
    from issues import handle

    return handle(role, op, tail)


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
        print(
            "qsuite-ops denied:",
            detail,
            file=sys.stderr,
        )
        raise SystemExit(64)
