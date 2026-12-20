"""Bound QSuite RD issue workflow. No general GitHub, release or QA write interface."""

import fcntl
import json
import os
import re
import tempfile
from pathlib import Path

from build_ops import GIT, develop, get_tree, git_action, tree_path
from issues import FLOW, assert_issue, number, read_command, report, text_arg
from ops import (
    DEV,
    RD,
    RD_THREADS,
    READ,
    ROOT,
    STATE,
    URL,
    output,
    private,
    require,
    run,
    secure_read,
)

WORK = STATE / RD
ACTIVE = WORK / "owned.json"
CLOSE = re.compile(
    r"(?i)\b(?:close[sd]?|fix(?:es|ed)?|resolve[sd]?)\s*:?\s*(?:[\w.-]+/[\w.-]+)?#\d+"
)


def branch(n):
    return "codex/rd-" + number(n)


def label(n):
    return "rd" + number(n)


def git(tree, *args):
    return output([GIT, "-C", str(tree), *args])


def git_run(tree, *args):
    r = run([GIT, "-C", str(tree), *args])
    require(r.returncode == 0, "Git operation failed; check branch before retrying")


def write(item):
    with tempfile.NamedTemporaryFile("w", dir=WORK, delete=False) as f:
        json.dump(item, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, ACTIVE)


def saved():
    return json.loads(secure_read(ACTIVE)) if ACTIVE.exists() else None


def status_of(issue):
    flags = [i["name"] for i in issue["labels"] if i["name"].startswith("status:")]
    require(len(flags) == 1, "ambiguous issue state")
    return flags[0]


def peer_issues():
    # Each worker has separate state, but retained local branches stay with
    # their owner across release, design review and QA resubmission.
    held = set()
    for tid in RD_THREADS:
        if tid == RD:
            continue
        other = STATE / tid
        saved_job = other / "owned.json"
        try:
            held.add(number(json.loads(secure_read(saved_job))["number"]))
        except FileNotFoundError:
            pass
        for flag in other.glob("tree-rd*"):
            m = re.fullmatch(r"tree-rd([1-9][0-9]{0,8})", flag.name)
            if (
                m
                and (
                    ROOT / ".dev-home" / "ops-trees" / tid / flag.name[5:] / ".git"
                ).is_file()
            ):
                held.add(m[1])
    return held


def own(n):
    require(n not in peer_issues(), "issue belongs to another RD")
    rec = saved()
    require(rec and rec["number"] == n and rec["claimed"], "no matching RD claim")
    require(
        status_of(assert_issue(n)) == "status:in-progress",
        "ticket no longer in progress",
    )
    return rec


def queue():
    rows = json.loads(output([*FLOW, "queue", "--role", "rd", "--json"]))
    require(isinstance(rows, list))
    held = peer_issues()
    return [row for row in rows if str(row["number"]) not in held]


def claim(n):
    number(n)
    # Serialize only rival claims for the same ticket, not builds or unrelated tickets.
    with (private(STATE / "rd-claim-locks") / (n + ".lock")).open("a") as guard:
        try:
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("RD busy: refresh the queue and pick another issue")
            return 3
        if n in peer_issues():
            print("assigned to another RD; refresh queue")
            return 3
        return claim_under_lock(n)


def claim_under_lock(n):
    require(not saved(), "inspect rd-status before claiming another issue")
    picked = next((i for i in queue() if i["number"] == int(n)), None)
    require(
        picked
        and picked["kind"] in ("enhancement", "bug")
        and picked["status"]
        in ("status:ready-for-rd", "status:reopened", "status:needs-design"),
        "issue not in trusted RD queue",
    )
    r = run([*FLOW, "claim", n])
    if not r.returncode:
        write(
            {
                "number": n,
                "kind": picked["kind"],
                "claimed": True,
                "start": picked["status"],
                "approved": bool(picked.get("design_approved")),
                "checked": None,
            }
        )
        own(n)
    return r.returncode


def current(n):
    tree = get_tree(RD, label(n))
    require(
        git(tree, "symbolic-ref", "--short", "HEAD") == branch(n), "unexpected checkout"
    )
    return tree


def tree_for(n):
    name = label(n)
    b = branch(n)
    dest = tree_path(RD, name)
    flag = WORK / ("tree-" + name)
    if flag.exists():
        return current(n)
    require(not dest.exists() and not dest.is_symlink(), "unexpected worktree path")
    require(git_action(RD, "fetch", []) == 0, "fetch failed")
    remote = git(ROOT, "ls-remote", "--heads", "origin", "refs/heads/" + b)
    base = "origin/main"
    if remote:
        require(
            len(remote.splitlines()) == 1 and remote.split()[1] == "refs/heads/" + b
        )
        git_run(
            ROOT,
            "fetch",
            "--no-tags",
            "--no-write-fetch-head",
            "--no-recurse-submodules",
            "origin",
            "refs/heads/" + b,
        )
        base = remote.split()[0]
        require(
            base
            == git(
                ROOT, "rev-parse", "--verify", "--end-of-options", base + "^{commit}"
            )
        )
        require(
            git(ROOT, "ls-remote", "--heads", "origin", "refs/heads/" + b) == remote,
            "remote changed during fetch",
        )
    git_run(ROOT, "worktree", "add", "-b", b, str(dest), base)
    with flag.open("xb") as f:
        f.write(secure_read(dest / ".git", 1024))
    return current(n)


def clean(tree):
    require(not git(tree, "status", "--porcelain"), "uncommitted work")
    return git(tree, "rev-parse", "--verify", "HEAD")


def file_ok(tree, file):
    p = Path(file)
    require(
        re.fullmatch(r"[A-Za-z0-9_./@+-]+", file)
        and not p.is_absolute()
        and file == str(p)
        and ".." not in p.parts
        and not file.startswith("-")
    )
    require(
        not any(
            s in (".git", ".codex", ".ssh", ".dev-home", "target", "node_modules")
            or s.startswith(".env")
            for s in p.parts
        )
    )
    require(
        not file.startswith(".github/workflows/")
        and p.suffix.lower() not in (".pem", ".key", ".db", ".p12", ".profraw")
    )
    require((tree / file).resolve() == tree / file, "linked paths not accepted")


def commit(tree, n, tail):
    require(2 <= len(tail) <= 120, "expected title and explicit paths")
    title = text_arg(tail[0], 140)
    require(
        not CLOSE.search(title) and title.endswith(f"(#{n})"),
        "title must end with issue reference and cannot auto-close",
    )
    paths = tail[1:]
    require(
        not git(tree, "diff", "--cached", "--name-only"),
        "index already contains changes",
    )
    for path in paths:
        file_ok(tree, path)
        require(not (tree / path).is_dir(), "individual file names only")
    git_run(tree, "--literal-pathspecs", "add", "--", *paths)
    git_run(tree, "diff", "--cached", "--check")
    git_run(tree, "commit", "-m", title)
    return 0


def merge(tree, n):
    clean(tree)
    require(git_action(RD, "fetch", []) == 0)
    git_run(
        tree, "merge", "--no-edit", "-m", f"Merge current main (#{n})", "origin/main"
    )
    return 0


def check(n, rec, tree):
    sha = clean(tree)
    rec["checked"] = None
    write(rec)
    actions = ["rd-quality", "test"]
    files = git(tree, "diff", "--name-only", "origin/main...HEAD").splitlines()
    if any(f.startswith("web/") for f in files):
        actions.extend(["deps", "rd-web-check"])
    if any(f.startswith("tools/jq_reconcile/") for f in files):
        actions.append("reconcile")
    for task in actions:
        print("RD validation:", task, flush=True)
        rc = develop(RD, task, [label(n)])
        if rc:
            return rc
    require(sha == clean(tree), "HEAD changed; retest")
    rec["checked"] = sha
    write(rec)
    print("quality gates passed", sha)
    return 0


def push(tree, n, sha, design_only):
    require(git(tree, "symbolic-ref", "--short", "HEAD") == branch(n))
    require(
        sha == clean(tree) and re.fullmatch(r"[a-f0-9]{64}", sha),
        "full tested commit required",
    )
    require(
        git(tree, "remote", "get-url", "--push", "--all", "origin")
        in (URL, URL + ".git")
    )
    require(git_action(RD, "fetch", []) == 0, "fetch failed")
    require(
        run(
            [GIT, "-C", str(tree), "merge-base", "--is-ancestor", "origin/main", sha]
        ).returncode
        == 0,
        "main advanced: merge and repeat checks",
    )
    names = git(tree, "diff", "--name-only", "origin/main..." + sha).splitlines()
    require(names, "empty branch")
    for file in names:
        file_ok(tree, file)
        if design_only:
            require(file.startswith("docs/design/"), "design changes only")
    log = git(tree, "log", "--format=%B", "origin/main.." + sha)
    require(not CLOSE.search(log), "auto-closing keywords are not allowed")
    ref = "refs/heads/" + branch(n)
    git_run(tree, "push", "--porcelain", "--no-follow-tags", "origin", sha + ":" + ref)
    require(
        git(tree, "ls-remote", "--exit-code", "origin", ref).split()[0] == sha,
        "published tip changed",
    )


def submit(n, tree, rec, op, tail):
    sha = clean(tree)
    if op == "rd-design":
        require(rec["kind"] == "enhancement" and len(tail) in (2, 3))
        doc = tail[0]
        require(re.fullmatch(r"docs/design/[A-Za-z0-9_-]+\.md", doc))
        file_ok(tree, doc)
        body = report(tail[1])
        require(
            git(tree, "show", sha + ":" + doc) == (tree / doc).read_text().strip(),
            "commit design first",
        )
        cmd = [*FLOW, "submit-design", n, "--doc", doc, "--body-file", "-"]
        auto = len(tail) == 3
        if auto:
            require(rec["start"] == "status:needs-design" and not rec["approved"])
            cmd += ["--autonomous", "--reason", text_arg(tail[2], 500)]
        push(tree, n, sha, True)
        rc = run(cmd, cwd=tree, stdin=body.encode()).returncode
        if not rc:
            if auto:
                rec["approved"] = True
                write(rec)
            else:
                ACTIVE.unlink()
        return rc
    require(op == "rd-ready" and len(tail) == 2 and tail[0] in ("normal", "review"))
    require(rec["kind"] == "bug" or rec["approved"], "missing design approval")
    require(rec["checked"] == sha, "run rd-check on this exact HEAD first")
    body = report(tail[1])
    push(tree, n, sha, False)
    rc = run(
        [
            *FLOW,
            "ready-for-qa",
            n,
            "--branch",
            branch(n),
            "--commit",
            sha,
            "--release-risk",
            tail[0],
            "--body-file",
            "-",
        ],
        cwd=tree,
        stdin=body.encode(),
    ).returncode
    if not rc:
        ACTIVE.unlink()
    return rc


def handle(op, tail):
    if op in READ:
        return run(read_command(op, tail)).returncode
    if op in DEV:
        if op in ("check-pkg", "test-pkg"):
            require(len(tail) == 2 and re.fullmatch(r"rd[1-9][0-9]{0,8}", tail[0]))
        elif op != "fetch":
            require(len(tail) == 1 and re.fullmatch(r"rd[1-9][0-9]{0,8}", tail[0]))
        return develop(RD, op, tail)
    private(WORK)
    with (WORK / "job.lock").open("a") as f:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if op == "queue":
            require(not tail)
            print(json.dumps(queue(), ensure_ascii=False))
            return 0
        if op == "rd-status":
            require(not tail)
            print(json.dumps(saved(), ensure_ascii=False))
            return 0
        require(tail)
        n = number(tail[0])
        a = tail[1:]
        if op == "rd-claim":
            require(not a)
            return claim(n)
        rec = own(n)
        if op in ("rd-release", "rd-human"):
            if op == "rd-release":
                require(not a)
                rc = run([*FLOW, "release", n]).returncode
            else:
                require(len(a) == 1)
                rc = run(
                    [*FLOW, "needs-human", n, "--body-file", "-"],
                    stdin=report(a[0]).encode(),
                ).returncode
            if not rc:
                ACTIVE.unlink()
            return rc
        if op == "rd-tree":
            require(not a)
            print(tree_for(n))
            return 0
        tree = current(n)
        if op == "rd-check":
            require(not a)
            return check(n, rec, tree)
        if op == "rd-merge":
            require(not a)
            return merge(tree, n)
        if op == "rd-commit":
            return commit(tree, n, a)
        return submit(n, tree, rec, op, a)
