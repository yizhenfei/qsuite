"""Release-only issue operations, with a fixed repository and report directory."""

import json
import re
import subprocess

from config import CONFIG
from policy import body_ok, need


def command(op, tail):
    gh = [CONFIG["gh"], "issue"]
    repo = ["-R", CONFIG["repo"]]
    if op == "issue":
        need(len(tail) == 1 and re.fullmatch("[1-9][0-9]{0,9}", tail[0]))
        return [
            *gh,
            "view",
            tail[0],
            *repo,
            "--json",
            "number,state,title,labels,body,comments,author,url",
        ]
    need(op in {"issues", "search", "fingerprints"})
    need((op == "search" and len(tail) == 1) or (op != "search" and not tail))
    if op == "fingerprints":
        return [
            CONFIG["gh"],
            "api",
            "--paginate",
            f"repos/{CONFIG['repo']}/issues?state=open&per_page=100",
            "--jq",
            r'.[] | select(.pull_request == null) | [.number,.title,(.body // "" | scan("sre-fp=[A-Za-z0-9_.-]+"))] | @tsv',
        ]
    query = tail[0] if tail else ""
    need(
        len(query) <= 500
        and not re.search(r"(?i)\b(repo|org|user|owner):|[\x00-\x1f]", query)
    )
    args = [
        *gh,
        "list",
        *repo,
        "--state",
        "all" if op == "search" else "open",
        "--limit",
        "200",
        "--json",
        "number,title,state,labels,body,url",
    ]
    return args + (["--search", query] if query else [])


def run(op, tail, report):
    if op in {"issues", "issue", "search", "fingerprints"}:
        return subprocess.run(command(op, tail), check=False).returncode
    if op == "fetch":
        need(not tail)
        return subprocess.run(
            [
                "/usr/bin/git",
                "-c",
                "core.hooksPath=/dev/null",
                "fetch",
                "--no-tags",
                "--no-write-fetch-head",
                "origin",
                "refs/heads/main:refs/remotes/origin/main",
            ],
            check=False,
        ).returncode
    need(op in {"bug", "comment"} and len(tail) == 2)
    body = report(tail[1])
    body_ok(body)
    base = [CONFIG["gh"], "issue"]
    repo = ["-R", CONFIG["repo"]]
    if op == "bug":
        title = tail[0]
        need(
            title
            and not title.startswith("-")
            and len(title) <= 240
            and not re.search("[\x00-\x1f]", title)
        )
        fingerprint = re.search(r"sre-fp=[A-Za-z0-9_.-]+", body)
        existing = subprocess.check_output(command("fingerprints", []), text=True)
        need(fingerprint and fingerprint[0] not in existing)
        args = [
            *base,
            "create",
            *repo,
            "--label",
            "bug",
            "--label",
            "status:ready-for-rd",
            "--title",
            title,
        ]
    else:
        need(re.fullmatch("[1-9][0-9]{0,9}", tail[0]))
        row = json.loads(
            subprocess.check_output(
                [CONFIG["gh"], "api", f"repos/{CONFIG['repo']}/issues/{tail[0]}"],
                text=True,
            )
        )
        need(
            row["state"] == "open"
            and "pull_request" not in row
            and row["number"] == int(tail[0])
        )
        need("bug" in [label["name"] for label in row["labels"]])
        args = [*base, "comment", tail[0], *repo]
    return subprocess.run(
        [*args, "--body-file", "-"], input=body.encode(), check=False
    ).returncode
