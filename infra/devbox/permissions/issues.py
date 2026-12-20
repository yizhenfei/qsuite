"""Fixed-repository issue operations. No global CLI flags, arbitrary URLs, or shell fragments."""

import fcntl
import json
import os
import re

from ops import (
    GH,
    QA_ACTIONS,
    RD,
    RD_THREADS,
    READ,
    REPO,
    ROOT,
    SCRIPT_ROOT,
    SRE_ACTIONS,
    STATE,
    git_config,
    output,
    pinned,
    private,
    require,
    run,
    secure_read,
)

FLOW = ["/bin/bash", str(SCRIPT_ROOT / "gh-issue-flow.sh"), "-R", REPO]
LABELS = {
    "bug": "status:ready-for-rd",
    "enhancement": "status:needs-design",
    "human": "status:needs-human",
}


def number(n):
    require(re.fullmatch(r"[1-9][0-9]{0,8}", n))
    return n


def text_arg(s, limit=140):
    require(0 < len(s) <= limit and s[0] != "-" and all(c.isprintable() for c in s))
    return s


def report(name):
    require(
        re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,88}\.md", name),
        "expected report basename",
    )
    directory = ROOT / ".dev-home" / "reports"
    rd_role = RD_THREADS.get(RD)
    if rd_role and rd_role != "rd":
        directory = directory / rd_role
    p = directory / name
    data = secure_read(p)
    body = data.decode().strip()
    require(body and "\x00" not in body)
    require(
        not re.search(
            r"(?i)(issue-flow:|-----BEGIN [A-Z ]*PRIVATE KEY|gh[pousr]_[a-z0-9]{12,}|github_pat_|qs_pat_|(?:password|api[_-]?key|authorization)\s*[:=]|\b[a-fA-F0-9]{48}\b)",
            body,
        ),
        "check report for credentials or reserved markers",
    )
    return body


def read_command(op, tail):
    if op == "issues":
        require(not tail)
        return [
            GH,
            "issue",
            "list",
            "-R",
            REPO,
            "--state",
            "open",
            "--limit",
            "200",
            "--json",
            "number,title,state,labels,url",
        ]
    if op == "issue":
        require(len(tail) == 1)
        return [
            GH,
            "issue",
            "view",
            number(tail[0]),
            "-R",
            REPO,
            "--json",
            "number,state,title,labels,body,comments,author,url",
        ]
    if op == "search":
        require(len(tail) == 1)
        s = text_arg(tail[0])
        require(not re.search(r"(?i)\b(repo|org|user|owner):", s))
        return [
            GH,
            "issue",
            "list",
            "-R",
            REPO,
            "--state",
            "all",
            "--search",
            s,
            "--limit",
            "200",
            "--json",
            "number,title,state,labels,url",
        ]
    require(op == "fingerprints" and not tail)
    return [
        GH,
        "api",
        "--paginate",
        f"repos/{REPO}/issues?state=open&per_page=100",
        "--jq",
        r'.[] | select(.pull_request == null) | [.number,.title,(.body // "" | scan("sre-fp=[A-Za-z0-9_.-]+"))] | @tsv',
    ]


def assert_issue(n):
    item = json.loads(output([GH, "api", f"repos/{REPO}/issues/{number(n)}"]))
    require(
        item.get("state") == "open"
        and "pull_request" not in item
        and item["number"] == int(n),
        "expected open issue in QSuite",
    )
    return item


def sre_plan(op, tail, body):
    require(op in SRE_ACTIONS and body)
    if op == "sre-create":
        require(len(tail) == 3 and tail[0] in LABELS)
        require(
            re.search(r"sre-fp=[A-Za-z0-9_.-]+", body), "missing stable SRE fingerprint"
        )
        kind, title, _ = tail
        return [
            GH,
            "issue",
            "create",
            "-R",
            REPO,
            "--title",
            text_arg(title, 180),
            "--label",
            "bug" if kind == "bug" else "enhancement",
            "--label",
            LABELS[kind],
            "--body-file",
            "-",
        ]
    require(len(tail) == 2)
    return [GH, "issue", "comment", number(tail[0]), "-R", REPO, "--body-file", "-"]


def qa_plan(op, tail, token=None):
    require(op in QA_ACTIONS and tail)
    n = number(tail[0])
    if op == "qa-blocked":
        require(len(tail) == 2)
        return [GH, "issue", "comment", n, "-R", REPO, "--body-file", "-"]
    cmd = [*FLOW, op, n]
    if op == "qa-prepare":
        require(len(tail) == 2)
    elif op == "qa-resubmit":
        require(len(tail) == 2)
        cmd += ["--body-file", "-"]
    elif op.startswith("verify-"):
        require(len(tail) == 3 and re.fullmatch(r"[0-9a-f]{7,64}", tail[1]))
        cmd += ["--commit", tail[1], "--body-file", "-"]
    else:
        require(len(tail) == 1)
    if op != "qa-claim":
        require(token and re.fullmatch("[a-f0-9]{48}", token), "missing QA lease")
        cmd += ["--claim", token]
    return cmd


def qa_write(op, tail):
    require(tail)
    n = number(tail[0])
    claims = private(STATE / "qa-claims")
    path = claims / n
    with (claims / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if op == "qa-blocked":
            cmd = qa_plan(op, tail)
            item = assert_issue(n)
            require(
                "status:ready-for-qa" in [l["name"] for l in item["labels"]],
                "not in QA queue",
            )
            body = report(tail[1])
            return run(cmd, stdin=body.encode()).returncode
        if op == "qa-claim":
            cmd = qa_plan(op, tail)
            if path.exists():
                # Preserve an earlier lease until the GitHub script confirms a new one.
                require(path.resolve() == path)
            r = run(cmd, capture=True, seconds=210)
            if r.returncode:
                return r.returncode
            require(
                re.fullmatch(rb"[a-f0-9]{48}", r.stdout.strip()),
                "invalid lease response",
            )
            archived = claims / (n + ".prior")
            if path.exists():
                os.replace(path, archived)
            with os.fdopen(
                os.open(
                    path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
                ),
                "wb",
            ) as f:
                f.write(r.stdout.strip())
                f.flush()
                os.fsync(f.fileno())
            print("QA claim stored privately for", n)
            return 0
        if op == "qa-human":
            require(len(tail) == 2 and not path.exists(), "release the QA lease first")
            item = assert_issue(n)
            require("status:ready-for-qa" in [l["name"] for l in item["labels"]])
            return run(
                [*FLOW, "needs-human", n, "--body-file", "-"],
                stdin=report(tail[1]).encode(),
            ).returncode
        if op == "qa-attest":
            from qa_scope import attest

            return attest(tail)
        token = secure_read(path, 60).decode().strip()
        if op == "qa-prepare":
            from qa_scope import isolated

            cmd = qa_plan(op, tail, token)
            dest = isolated(tail[1])
            return run(cmd, cwd=dest, seconds=210).returncode
        if op == "verify-pass":
            from qa_scope import verified

            require(
                len(tail) == 5, "expected issue, exact commit, report, tree and risk"
            )
            _, sha, body, tree, risk = tail
            require(risk in ("normal", "review"))
            dest = verified(tree, sha, path)
            cmd = [*qa_plan(op, tail[:3], token), "--release-risk", risk]
            r = run(cmd, stdin=report(body).encode(), cwd=dest, seconds=210)
            if not r.returncode:
                path.unlink()
            return r.returncode
        cmd = qa_plan(op, tail, token)
        data = (
            report(tail[-1]).encode()
            if op.startswith("verify-") or op == "qa-resubmit"
            else None
        )
        r = run(cmd, stdin=data, seconds=210)
        if r.returncode == 0 and op != "qa-renew":
            path.unlink()
        return r.returncode


def handle(role, op, tail):
    if op in READ:
        return run(read_command(op, tail)).returncode
    if op in ("inspect-once", "inspect"):
        require(role == "sre" and not tail)
        pinned(["sre_inspect.py", "sre_host.py", "sre_probe.py"])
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
    if op == "preview-sre":
        require(role == "sre" and not tail)
        cmd = sre_plan(
            "sre-create", ["bug", "synthetic verification", "test.md"], "sre-fp=test"
        )
        print("preview only:", cmd[:3], cmd[3:5], "labels", cmd[8], cmd[10], "no write")
        return 0
    if op in SRE_ACTIONS:
        require(role == "sre" and tail)
        body = report(tail[-1])
        cmd = sre_plan(op, tail, body)
        if op == "sre-comment":
            assert_issue(tail[0])
        return run(cmd, stdin=body.encode()).returncode
    require(role == "qa")
    pinned(["gh-issue-flow.sh"])
    git_config()
    if op == "preview-qa":
        require(not tail)
        for a in ("qa-claim", "qa-renew", "qa-release", "verify-pass", "verify-fail"):
            cmd = qa_plan(
                a,
                ["1", "a" * 12, "example.md"] if a.startswith("verify") else ["1"],
                "0" * 48,
            )
            require(cmd[4] == a)
        print(
            "preview only: QA claim, renew, release, verify-pass, verify-fail; no write"
        )
        return 0
    if op == "queue":
        require(tail in ([], ["review"]))
        return run(
            [*FLOW, "queue", "--role", "review" if tail else "qa", "--json"]
        ).returncode
    return qa_write(op, tail)
