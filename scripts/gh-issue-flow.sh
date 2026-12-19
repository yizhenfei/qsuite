#!/usr/bin/env bash
set -euo pipefail

for python in python3 python3.15 python3.14 python3.13 python3.12 python3.11; do
    if "$python" -c 'import sys; assert sys.version_info >= (3, 10)' >/dev/null 2>&1; then
        exec "$python" - "$@" <<'PY'
import argparse
import json
from pathlib import Path
import re
import shlex
import subprocess
import sys


STATUS_PREFIX = "status:"

MANAGED_LABELS = (
    ("bug", "d73a4a", "已确认的行为缺陷或数据口径偏差"),
    ("enhancement", "a2eeef", "新能力或演进需求"),
    ("regression", "e99695", "曾修复或历史正常的功能发生回退"),
    ("status:ready-for-rd", "0e8a16", "复现确认且边界清晰，等待 RD 认领修复"),
    ("status:in-progress", "1d76db", "RD 已认领并在隔离工作区修复中"),
    ("status:ready-for-qa", "fbca04", "RD 已提交修复与回归测试，等待 QA 独立验收"),
    ("status:reopened", "d93f0b", "QA 独立验收未通过，附实测证据打回重修"),
    ("status:needs-human", "b60205", "规范歧义、外部源故障或往返打回超限，等待人工裁决"),
)

MARKER_RE = re.compile(r"<!--\s*issue-flow:\s*([a-z-]+)([^>]*)-->")


class FlowError(RuntimeError):
    pass


def run_cmd(cmd, *, capture=True):
    result = subprocess.run(
        cmd,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        joined = " ".join(shlex.quote(part) for part in cmd)
        raise FlowError(f"command failed ({joined}): {detail}")
    return result.stdout if capture else ""


def gh_cmd(repo, *args, dry_run=False, mutating=False):
    cmd = ["gh", *args]
    if repo:
        cmd.extend(["-R", repo])
    if mutating and dry_run:
        print("[dry-run]", " ".join(shlex.quote(part) for part in cmd))
        return ""
    return run_cmd(cmd)


def resolve_repo_meta(explicit_repo):
    cmd = ["gh", "repo", "view"]
    if explicit_repo:
        cmd.append(explicit_repo)
    cmd.extend(["--json", "nameWithOwner,owner,assignableUsers"])
    out = run_cmd(cmd)
    data = json.loads(out)
    repo = data.get("nameWithOwner")
    if not repo:
        raise FlowError("unable to resolve GitHub repository; pass -R OWNER/REPO")
    trusted = set()
    owner_login = (data.get("owner") or {}).get("login")
    if owner_login:
        trusted.add(owner_login)
    for user in data.get("assignableUsers") or ():
        login = user.get("login")
        if login:
            trusted.add(login)
    return repo, trusted


def resolve_commit(commit_ref, *, skip_check=False):
    commit_ref = commit_ref.strip()
    if not commit_ref:
        raise FlowError("--commit cannot be empty")
    if skip_check:
        return commit_ref
    out = run_cmd(["git", "rev-parse", "--verify", f"{commit_ref}^{{commit}}"]).strip()
    return out[:12]


def read_body(args):
    if getattr(args, "body", None) is not None:
        text = args.body
    elif getattr(args, "body_file", None) is not None:
        path = Path(args.body_file)
        text = "-" if str(path) == "-" else None
        if text == "-":
            text = sys.stdin.read()
        else:
            if not path.is_file():
                raise FlowError(f"body file not found: {path}")
            text = path.read_text(encoding="utf-8")
    else:
        raise FlowError("either --body or --body-file is required")
    text = text.strip()
    if not text:
        raise FlowError("comment body cannot be empty")
    return text


def fetch_issue(repo, number):
    fields = "number,title,state,labels,comments,author,updatedAt,url"
    out = gh_cmd(repo, "issue", "view", str(number), "--json", fields)
    return json.loads(out)


def check_trusted_author(issue, trusted_logins, *, allow_untrusted=False):
    if allow_untrusted:
        return
    author = (issue.get("author") or {}).get("login") or ""
    if author not in trusted_logins:
        raise FlowError(
            f"issue #{issue['number']} author '{author or 'unknown'}' is not a repository collaborator "
            f"({sorted(trusted_logins)}); pass --allow-untrusted only after human review"
        )


def current_labels(issue):
    return [item["name"] for item in issue.get("labels", [])]


def current_status_labels(issue):
    return [name for name in current_labels(issue) if name.startswith(STATUS_PREFIX)]


def extract_latest_ready_commit(comments):
    latest = None
    for comment in comments or ():
        body = comment.get("body") or ""
        for action, attrs in MARKER_RE.findall(body):
            if action == "ready-for-qa":
                match = re.search(r"\bcommit=([0-9a-fA-F]{7,40})\b", attrs)
                if match:
                    latest = match.group(1)
    return latest


def count_verify_failures(comments):
    total = 0
    for comment in comments or ():
        body = comment.get("body") or ""
        for action, _ in MARKER_RE.findall(body):
            if action == "verify-fail":
                total += 1
    return total


def edit_status_label(repo, issue, target_status, *, add_extra=(), dry_run=False):
    existing_statuses = current_status_labels(issue)
    to_remove = [s for s in existing_statuses if s != target_status]
    to_add = []
    if target_status and target_status not in existing_statuses:
        to_add.append(target_status)
    existing_all = set(current_labels(issue))
    for extra in add_extra:
        if extra not in existing_all and extra not in to_add:
            to_add.append(extra)
    if not to_remove and not to_add:
        return
    args = ["issue", "edit", str(issue["number"])]
    for label in to_remove:
        args.extend(["--remove-label", label])
    for label in to_add:
        args.extend(["--add-label", label])
    gh_cmd(repo, *args, dry_run=dry_run, mutating=True)


def post_comment(repo, number, marker, body, *, dry_run=False):
    payload = f"<!-- issue-flow: {marker} -->\n{body}\n"
    if dry_run:
        first_line = body.splitlines()[0]
        print(f"[dry-run] gh issue comment {number} -R {repo} (marker='{marker}', head={first_line!r})")
        return
    cmd = ["gh", "issue", "comment", str(number), "-R", repo, "--body-file", "-"]
    result = subprocess.run(cmd, input=payload, text=True, capture_output=True)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise FlowError(f"failed to comment on issue #{number}: {detail}")


def cmd_sync_labels(args, repo, _trusted_logins):
    for name, color, desc in MANAGED_LABELS:
        gh_cmd(
            repo,
            "label",
            "create",
            name,
            "--color",
            color,
            "--description",
            desc,
            "--force",
            dry_run=args.dry_run,
            mutating=True,
        )
    if not args.dry_run:
        print(f"Synced {len(MANAGED_LABELS)} labels in {repo}.")


def cmd_queue(args, repo, trusted_logins):
    fields = "number,title,labels,updatedAt,author,comments"
    out = gh_cmd(repo, "issue", "list", "--state", "open", "--limit", str(args.limit), "--json", fields)
    issues = json.loads(out)

    rows = []
    for issue in issues:
        author = (issue.get("author") or {}).get("login") or ""
        if not args.allow_untrusted and author not in trusted_logins:
            continue
        labels = current_labels(issue)
        statuses = [name for name in labels if name.startswith(STATUS_PREFIX)]
        status = statuses[0] if statuses else ""

        if args.role == "rd":
            if status == "status:reopened":
                priority = 0
            elif status == "status:ready-for-rd":
                priority = 1
            elif args.include_untagged_bugs and not statuses and "bug" in labels:
                priority = 2
            else:
                continue
        else:
            if status != "status:ready-for-qa":
                continue
            priority = 0

        rows.append(
            {
                "priority": priority,
                "number": issue["number"],
                "status": status or "(untagged)",
                "labels": labels,
                "target_commit": extract_latest_ready_commit(issue.get("comments")),
                "rejections": count_verify_failures(issue.get("comments")),
                "updated_at": issue.get("updatedAt"),
                "title": issue["title"],
            }
        )

    rows.sort(key=lambda item: (item["priority"], item["number"]))
    if args.json:
        for item in rows:
            item.pop("priority", None)
        print(json.dumps(rows, ensure_ascii=False, indent=2))
        return

    if not rows:
        print(f"No open issues in {args.role.upper()} queue for {repo}.")
        return

    for item in rows:
        extra = f" commit={item['target_commit']}" if item["target_commit"] else ""
        if item["rejections"]:
            extra += f" rejections={item['rejections']}"
        print(f"#{item['number']:<4} [{item['status']}]{extra}  {item['title']}")


def cmd_claim(args, repo, trusted_logins):
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}, cannot claim")
    check_trusted_author(issue, trusted_logins, allow_untrusted=args.allow_untrusted)
    statuses = set(current_status_labels(issue))
    blocked = statuses & {"status:in-progress", "status:ready-for-qa", "status:needs-human"}
    if blocked and not args.force:
        raise FlowError(
            f"issue #{args.number} already has {sorted(blocked)}; "
            "pick another issue or pass --force to override stale lock"
        )
    edit_status_label(repo, issue, "status:in-progress", dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Claimed #{args.number} -> status:in-progress")


def cmd_release(args, repo, _trusted_logins):
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}, cannot release")
    target = "status:reopened" if count_verify_failures(issue.get("comments")) > 0 else "status:ready-for-rd"
    edit_status_label(repo, issue, target, dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Released #{args.number} -> {target}")


def cmd_ready_for_qa(args, repo, trusted_logins):
    sha = resolve_commit(args.commit, skip_check=args.skip_commit_check)
    body = read_body(args)
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}; reopen it before submitting to QA")
    check_trusted_author(issue, trusted_logins, allow_untrusted=args.allow_untrusted)
    post_comment(repo, args.number, f"ready-for-qa commit={sha}", body, dry_run=args.dry_run)
    edit_status_label(repo, issue, "status:ready-for-qa", dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Marked #{args.number} -> status:ready-for-qa (commit {sha})")


def cmd_verify_pass(args, repo, _trusted_logins):
    sha = resolve_commit(args.commit, skip_check=args.skip_commit_check)
    body = read_body(args)
    issue = fetch_issue(repo, args.number)
    post_comment(repo, args.number, f"verify-pass commit={sha}", body, dry_run=args.dry_run)
    edit_status_label(repo, issue, None, dry_run=args.dry_run)
    if issue["state"] == "OPEN":
        gh_cmd(
            repo,
            "issue",
            "close",
            str(args.number),
            "--reason",
            "completed",
            dry_run=args.dry_run,
            mutating=True,
        )
    if not args.dry_run:
        print(f"Verified and closed #{args.number} at commit {sha}")


def cmd_verify_fail(args, repo, _trusted_logins):
    sha = resolve_commit(args.commit, skip_check=args.skip_commit_check)
    body = read_body(args)
    issue = fetch_issue(repo, args.number)
    prior_fails = count_verify_failures(issue.get("comments"))
    total_fails = prior_fails + 1
    escalate = total_fails >= args.max_rejections

    if escalate:
        target = "status:needs-human"
        marker = f"verify-fail commit={sha} round={total_fails} escalated=needs-human"
        body = (
            f"{body}\n\n"
            f"> 自动流转熔断：累计 QA 验收未通过已达 {total_fails} 次（阈值 {args.max_rejections}），"
            "自动转为 `status:needs-human` 等待人工裁决。"
        )
    else:
        target = "status:reopened"
        marker = f"verify-fail commit={sha} round={total_fails}"

    if issue["state"] != "OPEN":
        gh_cmd(repo, "issue", "reopen", str(args.number), dry_run=args.dry_run, mutating=True)
    post_comment(repo, args.number, marker, body, dry_run=args.dry_run)
    edit_status_label(repo, issue, target, dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Rejected #{args.number} (round {total_fails}) -> {target}")


def cmd_needs_human(args, repo, _trusted_logins):
    body = read_body(args)
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        gh_cmd(repo, "issue", "reopen", str(args.number), dry_run=args.dry_run, mutating=True)
    post_comment(repo, args.number, "needs-human", body, dry_run=args.dry_run)
    edit_status_label(repo, issue, "status:needs-human", dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Escalated #{args.number} -> status:needs-human")


def build_parser():
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("-R", "--repo", metavar="OWNER/REPO", help="GitHub repository (default: current repo)")
    common.add_argument("--dry-run", action="store_true", help="Print mutating gh commands without executing")

    parser = argparse.ArgumentParser(
        prog="scripts/gh-issue-flow.sh",
        description="Atomic GitHub Issue state transitions for QSuite QA & RD agents.",
        parents=[common],
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    sub.add_parser("sync-labels", parents=[common], help="Idempotently create or update workflow labels")

    p_queue = sub.add_parser("queue", parents=[common], help="List prioritized open issues for RD or QA")
    p_queue.add_argument("--role", choices=("rd", "qa"), required=True)
    p_queue.add_argument("--include-untagged-bugs", action="store_true", help="Also include open 'bug' issues without status:*")
    p_queue.add_argument("--allow-untrusted", action="store_true", help="Include issues created by external authors")
    p_queue.add_argument("--limit", type=int, default=100)
    p_queue.add_argument("--json", action="store_true")

    p_claim = sub.add_parser("claim", parents=[common], help="Atomically lock an issue as status:in-progress")
    p_claim.add_argument("number", type=int)
    p_claim.add_argument("--force", action="store_true", help="Override existing in-progress/ready-for-qa lock")
    p_claim.add_argument("--allow-untrusted", action="store_true")

    p_release = sub.add_parser("release", parents=[common], help="Release an aborted in-progress lock back to queue")
    p_release.add_argument("number", type=int)

    def add_body_args(subparser):
        group = subparser.add_mutually_exclusive_group(required=True)
        group.add_argument("--body", help="Comment markdown text")
        group.add_argument("--body-file", help="Path to markdown file (or '-' for stdin)")

    p_rqa = sub.add_parser("ready-for-qa", parents=[common], help="Post RD fix summary and transition to status:ready-for-qa")
    p_rqa.add_argument("number", type=int)
    p_rqa.add_argument("--commit", required=True, help="Git commit SHA containing the fix")
    p_rqa.add_argument("--skip-commit-check", action="store_true")
    p_rqa.add_argument("--allow-untrusted", action="store_true")
    add_body_args(p_rqa)

    p_pass = sub.add_parser("verify-pass", parents=[common], help="Post QA verification report, clear status:*, and close issue")
    p_pass.add_argument("number", type=int)
    p_pass.add_argument("--commit", required=True, help="Verified Git commit SHA")
    p_pass.add_argument("--skip-commit-check", action="store_true")
    add_body_args(p_pass)

    p_fail = sub.add_parser("verify-fail", parents=[common], help="Post QA failure evidence and transition to reopened or needs-human")
    p_fail.add_argument("number", type=int)
    p_fail.add_argument("--commit", required=True, help="Tested Git commit SHA")
    p_fail.add_argument("--skip-commit-check", action="store_true")
    p_fail.add_argument("--max-rejections", type=int, default=2, help="Escalate to status:needs-human on Nth rejection (default: 2)")
    add_body_args(p_fail)

    p_human = sub.add_parser("needs-human", parents=[common], help="Escalate ambiguous or blocked issue to status:needs-human")
    p_human.add_argument("number", type=int)
    add_body_args(p_human)

    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    try:
        repo, trusted_logins = resolve_repo_meta(args.repo)
        dispatch = {
            "sync-labels": cmd_sync_labels,
            "queue": cmd_queue,
            "claim": cmd_claim,
            "release": cmd_release,
            "ready-for-qa": cmd_ready_for_qa,
            "verify-pass": cmd_verify_pass,
            "verify-fail": cmd_verify_fail,
            "needs-human": cmd_needs_human,
        }
        dispatch[args.subcommand](args, repo, trusted_logins)
    except FlowError as err:
        print(f"error: {err}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
PY
    fi
done

echo "scripts/gh-issue-flow.sh requires Python 3.10 or newer" >&2
exit 1
