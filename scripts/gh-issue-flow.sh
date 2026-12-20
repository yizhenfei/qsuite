#!/usr/bin/env bash
set -euo pipefail

for python in python3 python3.15 python3.14 python3.13 python3.12 python3.11 /opt/homebrew/bin/python3.13 /opt/homebrew/bin/python3.12 /opt/homebrew/bin/python3.11; do
    if "$python" -c 'import sys; assert sys.version_info >= (3, 10)' >/dev/null 2>&1; then
        exec "$python" /dev/fd/3 "$@" 3<<'PY'
import argparse
import hashlib
import json
import re
import secrets
import shlex
import subprocess
import sys
import time
from contextlib import contextmanager
from contextvars import ContextVar
from email.utils import parsedate_to_datetime
from pathlib import Path

STATUS_PREFIX = "status:"

MANAGED_LABELS = (
    ("bug", "d73a4a", "已确认的行为缺陷或数据口径偏差"),
    ("enhancement", "a2eeef", "新能力或演进需求"),
    ("regression", "e99695", "曾修复或历史正常的功能发生回退"),
    ("status:needs-design", "5319e7", "需求已确认，等待 RD 调研并产出设计方案"),
    ("status:design-review", "c5def5", "RD 已产出设计方案，等待用户确认拍板"),
    ("status:ready-for-rd", "0e8a16", "复现或方案已确认，等待 RD 认领开发与修复"),
    ("status:in-progress", "1d76db", "RD 已认领并在隔离工作区设计或开发中"),
    ("status:ready-for-qa", "fbca04", "RD 已提交实现与回归测试，等待 QA 独立验收"),
    ("status:reopened", "d93f0b", "QA 独立验收未通过，附实测证据打回重修"),
    ("status:needs-human", "b60205", "规范歧义、外部源故障或往返打回超限，等待人工裁决"),
)

MARKER_RE = re.compile(r"<!--\s*issue-flow:\s*([a-z-]+)([^>]*)-->")
DOC_ATTR_RE = re.compile(r"\bdoc=([^\s>]+)")


class FlowError(RuntimeError):
    pass


class Busy(FlowError):
    pass


LEASE_SECONDS = 30 * 60
OP_SECONDS = 3 * 60
REQUEST_SECONDS = 15
operation_deadline = ContextVar("operation_deadline", default=None)
QA_DESCRIPTION = re.compile(r"qsuite-qa-v1 (\d+) ([0-9a-f]{32}) ([0-9a-f]{32})")


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()[:32]


def request_timeout():
    deadline = operation_deadline.get()
    if deadline is None:
        return None
    if time.time() + REQUEST_SECONDS >= deadline:
        raise FlowError("QA operation timed out; retry with the current claim")
    return REQUEST_SECONDS


def label_api(endpoint, *, method="GET", **fields):
    cmd = ["gh", "api", "--include", "--method", method, endpoint]
    for key, value in fields.items():
        cmd.extend(["-f", f"{key}={value}"])
    result = subprocess.run(cmd, check=False, text=True, capture_output=True, timeout=request_timeout() or REQUEST_SECONDS)
    headers, _, payload = result.stdout.partition("\n\n")
    status = re.match(r"HTTP/\S+ (\d+)", headers)
    date = re.search(r"(?im)^date:\s*(.+)$", headers)
    try:
        data = json.loads(payload)
        now = int(parsedate_to_datetime(date[1]).timestamp()) if date else int(time.time())
    except (ValueError, TypeError, OverflowError):
        raise FlowError(f"GitHub {method} {endpoint}: {result.stderr.strip() or 'invalid response'}")
    if not status or not isinstance(data, dict):
        raise FlowError(f"Invalid GitHub response for {endpoint}")
    if status[1] == "404" and method == "GET":
        return None, now
    if status[1] == "422" and any(
        isinstance(e, dict) and e.get("resource") == "Label" and e.get("field") == "name"
        and e.get("code") == "already_exists" for e in data.get("errors") or ()
    ):
        raise Busy(f"label {fields.get('name')} already exists")
    if result.returncode or status[1] not in ("200", "201") or data.get("errors"):
        raise FlowError(f"GitHub {method} {endpoint}: {result.stderr.strip() or data.get('message') or data.get('errors')}")
    return data, now


def get_label(repo, name):
    label, now = label_api(f"repos/{repo}/labels/{name}")
    if label is not None and (label.get("name") != name or not label.get("node_id")):
        raise FlowError(f"Unexpected label for {name}")
    return label, now


def create_label(repo, name, description):
    label, now = label_api(f"repos/{repo}/labels", method="POST", name=name,
                           color="8250df", description=description)
    if not label.get("node_id") or label.get("name") != name or label.get("description") != description:
        raise FlowError(f"Could not confirm creation of {name}")
    return label, now


def delete_label(label):
    query = "mutation($id:ID!){deleteLabel(input:{id:$id}){clientMutationId}}"
    result, _ = label_api("graphql", method="POST", query=query, id=label["node_id"])
    if not (result.get("data") or {}).get("deleteLabel"):
        raise FlowError(f"Could not confirm deletion of {label['name']}")


def lease_fields(label):
    match = QA_DESCRIPTION.fullmatch(label.get("description") or "")
    if not match:
        raise FlowError(f"Refusing to modify unrecognized label {label['name']}")
    return int(match[1]), match[2], match[3]


@contextmanager
def qa_operation(repo, number, dry_run):
    if dry_run:
        yield
        return
    name = f"qa-op:{number}"
    started = time.time()
    old, now = get_label(repo, name)
    if old:
        expiry = re.fullmatch(r"qsuite-op-v1 (\d+)", old.get("description") or "")
        if not expiry:
            raise FlowError(f"Refusing to modify unrecognized label {name}")
        if int(expiry[1]) > now:
            raise Busy(f"QA operation in progress for #{number}")
        delete_label(old)
    op, _ = create_label(repo, name, f"qsuite-op-v1 {now + OP_SECONDS}")
    deadline = operation_deadline.set(started + OP_SECONDS - 2)
    try:
        yield
    finally:
        operation_deadline.reset(deadline)
        delete_label(op)


def run_cmd(cmd):
    result = subprocess.run(cmd, check=False, text=True, capture_output=True, timeout=request_timeout())
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        joined = " ".join(shlex.quote(part) for part in cmd)
        raise FlowError(f"command failed ({joined}): {detail}")
    return result.stdout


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
    out = run_cmd(["git", "rev-parse", "--verify", "--end-of-options", f"{commit_ref}^{{commit}}"]).strip()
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


def read_optional_body(args):
    if getattr(args, "body", None) is None and getattr(args, "body_file", None) is None:
        return None
    return read_body(args)


def normalize_and_validate_doc(doc_path, *, skip_check=False):
    doc = (doc_path or "").strip().replace("\\", "/")
    while doc.startswith("./"):
        doc = doc[2:]
    if not doc:
        raise FlowError("--doc cannot be empty")
    if any(ch.isspace() for ch in doc) or "-->" in doc:
        raise FlowError(f"--doc contains invalid characters: {doc!r}")
    p = Path(doc)
    if p.is_absolute() or ".." in p.parts:
        raise FlowError(f"--doc must be a repository-relative path without '..': {doc}")
    if not skip_check:
        if not (doc.startswith("docs/design/") and doc.endswith(".md")):
            raise FlowError(f"--doc must point to a markdown file under docs/design/: {doc}")
        if not p.is_file():
            raise FlowError(f"design document not found: {doc}")
        if not p.read_text(encoding="utf-8").strip():
            raise FlowError(f"design document is empty: {doc}")
    return doc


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


def workflow_markers(comments, trusted):
    for comment in comments or ():
        if (comment.get("author") or {}).get("login") not in trusted:
            continue
        marker = MARKER_RE.match(comment.get("body") or "")
        if marker:
            yield comment, *marker.groups()


def count_verify_failures(comments, trusted):
    return sum(action == "verify-fail" for _, action, _ in workflow_markers(comments, trusted))


def extract_design_state(comments):
    has_proposal = False
    approved = False
    doc = None
    proposal_doc = None
    for comment in comments or ():
        body = comment.get("body") or ""
        for action, attrs in MARKER_RE.findall(body):
            if action == "design-proposal":
                has_proposal = True
                approved = False
                match = DOC_ATTR_RE.search(attrs)
                if match:
                    proposal_doc = match.group(1)
                    doc = proposal_doc
            elif action == "design-approved":
                approved = True
                match = DOC_ATTR_RE.search(attrs)
                if match:
                    doc = match.group(1)
    return {
        "has_proposal": has_proposal,
        "approved": approved,
        "doc": doc,
        "proposal_doc": proposal_doc,
    }


def issue_kind(labels):
    if "enhancement" in labels:
        return "enhancement"
    if "bug" in labels:
        return "bug"
    return "other"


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
    result = subprocess.run(cmd, check=False, input=payload, text=True, capture_output=True, timeout=request_timeout())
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
    if args.stage != "all" and args.role != "rd":
        raise FlowError("--stage is only valid with --role rd")

    fields = "number,title,labels,updatedAt,author,comments"
    filters = ["--label", "status:ready-for-qa"] if args.role == "qa" else []
    out = gh_cmd(repo, "issue", "list", "--state", "open", *filters, "--limit", str(args.limit), "--json", fields)
    issues = json.loads(out)

    rows = []
    for issue in issues:
        author = (issue.get("author") or {}).get("login") or ""
        if not args.allow_untrusted and author not in trusted_logins:
            continue
        labels = current_labels(issue)
        statuses = [name for name in labels if name.startswith(STATUS_PREFIX)]
        status = statuses[0] if statuses else ""
        comments = issue.get("comments")
        design = extract_design_state(comments)
        kind = issue_kind(labels)

        if args.role == "rd":
            if status == "status:reopened":
                priority, stage = 0, "impl"
            elif status == "status:ready-for-rd":
                priority, stage = 1, "impl"
            elif status == "status:needs-design":
                priority, stage = 2, "design"
            elif args.include_untagged_bugs and not statuses and "bug" in labels:
                priority, stage = 3, "impl"
            else:
                continue
            if args.stage != "all" and stage != args.stage:
                continue
        elif args.role == "qa":
            if statuses != ["status:ready-for-qa"]:
                continue
            lock = next((item for item in issue["labels"] if item["name"] == f"qa-lock:{issue['number']}"), None)
            lease = lock and QA_DESCRIPTION.fullmatch(lock.get("description") or "")
            if lease and int(lease[1]) > time.time():
                continue
            priority = 0
        else:
            if status == "status:design-review":
                priority = 0
            elif status == "status:needs-human":
                priority = 1
            else:
                continue

        rows.append(
            {
                "priority": priority,
                "number": issue["number"],
                "status": status or "(untagged)",
                "kind": kind,
                "labels": labels,
                "design_doc": design["doc"],
                "design_approved": design["approved"],
                "target_commit": qa_round(issue, trusted_logins)[0],
                "rejections": count_verify_failures(comments, trusted_logins),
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
        kind_tag = f" [{item['kind']}]" if item["kind"] != "other" else ""
        extra = ""
        if item["design_doc"] and item["status"] in ("status:design-review", "status:needs-design", "status:ready-for-rd"):
            extra += f" doc={item['design_doc']}"
        if item["target_commit"]:
            extra += f" commit={item['target_commit']}"
        if item["rejections"]:
            extra += f" rejections={item['rejections']}"
        print(f"#{item['number']:<4} [{item['status']}]{kind_tag}{extra}  {item['title']}")


def cmd_claim(args, repo, trusted_logins):
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}, cannot claim")
    check_trusted_author(issue, trusted_logins, allow_untrusted=args.allow_untrusted)
    statuses = set(current_status_labels(issue))
    blocked = statuses & {"status:in-progress", "status:design-review", "status:ready-for-qa", "status:needs-human"}
    if blocked and not args.force:
        raise FlowError(
            f"issue #{args.number} already has {sorted(blocked)}; "
            "pick another issue or pass --force to override stale lock"
        )
    edit_status_label(repo, issue, "status:in-progress", dry_run=args.dry_run)
    if not args.dry_run:
        if "enhancement" in current_labels(issue) and not extract_design_state(issue.get("comments"))["approved"]:
            print(
                f"Claimed #{args.number} -> status:in-progress "
                "(design phase: write docs/design/ and run submit-design before implementation)"
            )
        else:
            print(f"Claimed #{args.number} -> status:in-progress")


def cmd_release(args, repo, trusted_logins):
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}, cannot release")
    if args.to:
        target = args.to
    else:
        comments = issue.get("comments")
        if count_verify_failures(comments, trusted_logins) > 0:
            target = "status:reopened"
        elif "enhancement" in current_labels(issue) and not extract_design_state(comments)["approved"]:
            target = "status:needs-design"
        else:
            target = "status:ready-for-rd"
    edit_status_label(repo, issue, target, dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Released #{args.number} -> {target}")


def cmd_submit_design(args, repo, trusted_logins):
    doc = normalize_and_validate_doc(args.doc, skip_check=args.skip_doc_check)
    body = read_body(args)
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}, cannot submit design")
    check_trusted_author(issue, trusted_logins, allow_untrusted=args.allow_untrusted)
    statuses = set(current_status_labels(issue))
    blocked = statuses & {"status:ready-for-qa", "status:needs-human"}
    if blocked and not args.force:
        raise FlowError(
            f"issue #{args.number} currently has {sorted(blocked)}; "
            "cannot submit design without --force"
        )
    post_comment(repo, args.number, f"design-proposal doc={doc}", body, dry_run=args.dry_run)
    edit_status_label(repo, issue, "status:design-review", dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Submitted design for #{args.number} (doc={doc}) -> status:design-review")


def cmd_approve_design(args, repo, trusted_logins):
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}, cannot approve design")
    check_trusted_author(issue, trusted_logins, allow_untrusted=args.allow_untrusted)
    statuses = set(current_status_labels(issue))
    design = extract_design_state(issue.get("comments"))
    if not args.force and "status:design-review" not in statuses and not design["has_proposal"]:
        raise FlowError(
            f"issue #{args.number} is not in status:design-review and has no design-proposal record; "
            "run 'submit-design' first (or pass --force to override)"
        )
    doc = normalize_and_validate_doc(args.doc, skip_check=args.skip_doc_check) if args.doc else design["doc"]
    body = read_optional_body(args)
    if body is None:
        if doc:
            body = f"用户已确认设计方案（`{doc}`），转入开发落地。"
        else:
            body = "用户已确认设计方案，转入开发落地。"
    marker = f"design-approved doc={doc}" if doc else "design-approved"
    target = "status:in-progress" if args.claim else "status:ready-for-rd"
    post_comment(repo, args.number, marker, body, dry_run=args.dry_run)
    edit_status_label(repo, issue, target, dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Approved design for #{args.number} -> {target}")


def cmd_ready_for_qa(args, repo, trusted_logins):
    sha = resolve_commit(args.commit, skip_check=args.skip_commit_check)
    body = read_body(args)
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}; reopen it before submitting to QA")
    check_trusted_author(issue, trusted_logins, allow_untrusted=args.allow_untrusted)
    if ("enhancement" in current_labels(issue) and not args.skip_design_check
            and not extract_design_state(issue.get("comments"))["approved"]):
        raise FlowError(
            f"enhancement issue #{args.number} has no active design-approved record; "
            "write docs/design/ and run 'submit-design', wait for user confirmation, "
            "and run 'approve-design' first (or pass --skip-design-check only if explicitly waived)"
        )
    post_comment(repo, args.number, f"ready-for-qa commit={sha}", body, dry_run=args.dry_run)
    edit_status_label(repo, issue, "status:ready-for-qa", dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Marked #{args.number} -> status:ready-for-qa (commit {sha})")


def qa_round(issue, trusted):
    target = revision = report = None
    for comment, action, attrs in workflow_markers(issue.get("comments"), trusted):
        fields = dict(part.split("=", 1) for part in attrs.split() if "=" in part)
        sha = fields.get("commit", "").lower()
        if action == "ready-for-qa":
            identity = comment.get("id") or comment.get("url")
            target = sha if identity and re.fullmatch(r"[0-9a-f]{7,40}", sha) else None
            revision = digest(f"{identity}:{sha}") if target else None
            report = None
        elif action in ("verify-pass", "verify-fail") and revision and fields.get("qa") == revision:
            report = (action, sha, fields.get("escalated") == "needs-human")
    return target, revision, report


def require_ready(issue):
    if issue["state"] != "OPEN" or current_status_labels(issue) != ["status:ready-for-qa"]:
        raise FlowError(f"issue #{issue['number']} must be open with only status:ready-for-qa")


def finish_report(repo, issue, lock, report, dry_run):
    action, sha, escalated = report
    number = issue["number"]
    if action == "verify-pass":
        if issue["state"] == "OPEN":
            gh_cmd(repo, "issue", "close", str(number), "--reason", "completed", dry_run=dry_run, mutating=True)
        target = None
    else:
        target = "status:needs-human" if escalated else "status:reopened"
    edit_status_label(repo, issue, target, dry_run=dry_run)
    if not dry_run:
        if lock:
            delete_label(lock)
        print(f"{action} #{number} at {sha} -> {target or 'closed'}", file=sys.stderr)


def acquire_qa(args, repo, trusted, issue, lock, now, revision, target, report):
    if lock:
        expires, _, _ = lease_fields(lock)
        if expires > now:
            raise Busy(f"issue #{args.number} is already claimed for QA")
    if report:
        finish_report(repo, issue, lock, report, args.dry_run)
        return 4
    if args.dry_run:
        print(f"[dry-run] would claim #{args.number} at {target}", file=sys.stderr)
        return 0
    if lock:
        delete_label(lock)
    token = secrets.token_hex(24)
    name = f"qa-lock:{args.number}"
    description = f"qsuite-qa-v1 {now + LEASE_SECONDS} {digest(token)} {revision}"
    lock, _ = create_label(repo, name, description)
    try:
        gh_cmd(repo, "issue", "edit", str(args.number), "--add-label", name)
        fresh = fetch_issue(repo, args.number)
        require_ready(fresh)
        if name not in current_labels(fresh) or qa_round(fresh, trusted) != (target, revision, None):
            raise FlowError("Issue or submission changed during QA claim")
    except (FlowError, subprocess.TimeoutExpired):
        delete_label(lock)
        raise
    print(f"Claimed #{args.number} for 30 minutes at commit={target}", file=sys.stderr)
    print(token)
    return 0


def cmd_qa(args, repo, trusted):
    action = args.subcommand
    if action.startswith("verify-"):
        body = read_body(args)
        sha = resolve_commit(args.commit, skip_check=args.skip_commit_check)
    with qa_operation(repo, args.number, args.dry_run):
        issue = fetch_issue(repo, args.number)
        lock, now = get_label(repo, f"qa-lock:{args.number}")
        target, revision, report = qa_round(issue, trusted)
        if action == "qa-claim":
            require_ready(issue)
            check_trusted_author(issue, trusted, allow_untrusted=args.allow_untrusted)
            if not revision:
                raise FlowError("No valid ready-for-qa submission from a repository collaborator")
            return acquire_qa(args, repo, trusted, issue, lock, now, revision, target, report)

        if not lock:
            raise FlowError(f"No active QA claim for #{args.number}")
        expires, owner, expected = lease_fields(lock)
        if expires <= now or not secrets.compare_digest(owner, digest(args.claim)):
            raise FlowError("QA claim expired or owned by another session")
        if action == "qa-release":
            if report and revision == expected:
                raise FlowError("Report already posted; retry the original verification")
            if not args.dry_run:
                delete_label(lock)
            return
        if expected != revision or lock["name"] not in current_labels(issue):
            raise FlowError("QA claim no longer matches the latest submission")
        if report:
            if action == "qa-renew" or report[:2] != (action, sha):
                raise FlowError("A different QA report is already recorded for this submission")
            final_status = [] if action == "verify-pass" else ["status:needs-human" if report[2] else "status:reopened"]
            if current_status_labels(issue) not in (["status:ready-for-qa"], final_status):
                raise FlowError("Issue changed after the QA report")
            if issue["state"] != "OPEN" and action != "verify-pass":
                raise FlowError("Cannot reject a closed issue")
            return finish_report(repo, issue, lock, report, args.dry_run)

        require_ready(issue)
        if action == "qa-renew":
            description = f"qsuite-qa-v1 {now + LEASE_SECONDS} {owner} {revision}"
            if not args.dry_run:
                query = ("mutation($id:ID!,$description:String!){updateLabel(input:"
                         "{id:$id,description:$description}){label{id description}}}")
                data, _ = label_api("graphql", method="POST", query=query, id=lock["node_id"], description=description)
                update = (data.get("data") or {}).get("updateLabel") or {}
                updated = update.get("label") or {}
                if updated.get("id") != lock["node_id"] or updated.get("description") != description:
                    raise FlowError("Could not confirm QA renewal")
            return

        if args.skip_commit_check:
            if sha.lower() != target:
                raise FlowError("--skip-commit-check requires the exact target SHA")
        else:
            run_cmd(["git", "merge-base", "--is-ancestor", target, sha])
        marker = f"{action} commit={sha} qa={revision}"
        escalated = False
        if action == "verify-fail":
            total = count_verify_failures(issue.get("comments"), trusted) + 1
            marker += f" round={total}"
            escalated = total >= args.max_rejections
            if escalated:
                marker += " escalated=needs-human"
                body += f"\n\n> 累计 {total} 次验收未通过，已转为 status:needs-human，等待人工裁决。"
        post_comment(repo, args.number, marker, body, dry_run=args.dry_run)
        finish_report(repo, issue, lock, (action, sha, escalated), args.dry_run)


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
    common = argparse.ArgumentParser(add_help=False, argument_default=argparse.SUPPRESS)
    common.add_argument("-R", "--repo", metavar="OWNER/REPO", help="GitHub repository (default: current repo)")
    common.add_argument("--dry-run", action="store_true", help="Print mutating gh commands without executing")

    parser = argparse.ArgumentParser(
        prog="scripts/gh-issue-flow.sh",
        description="Atomic GitHub Issue state transitions for QSuite Research, RD, and QA agents.",
        parents=[common],
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    sub.add_parser("sync-labels", parents=[common], help="Idempotently create or update workflow labels")

    p_queue = sub.add_parser("queue", parents=[common], help="List prioritized open issues for RD, QA, or human review")
    p_queue.add_argument("--role", choices=("rd", "qa", "review"), required=True)
    p_queue.add_argument("--stage", choices=("all", "design", "impl"), default="all", help="Filter RD queue by phase (design or impl)")
    p_queue.add_argument("--include-untagged-bugs", action="store_true", help="Also include open 'bug' issues without status:*")
    p_queue.add_argument("--allow-untrusted", action="store_true", help="Include issues created by external authors")
    p_queue.add_argument("--limit", type=int, default=100)
    p_queue.add_argument("--json", action="store_true")

    p_claim = sub.add_parser("claim", parents=[common], help="Atomically lock an issue as status:in-progress")
    p_claim.add_argument("number", type=int)
    p_claim.add_argument("--force", action="store_true", help="Override existing in-progress/design-review/ready-for-qa lock")
    p_claim.add_argument("--allow-untrusted", action="store_true")

    p_release = sub.add_parser("release", parents=[common], help="Release an aborted in-progress lock back to queue")
    p_release.add_argument("number", type=int)
    p_release.add_argument(
        "--to",
        choices=("status:needs-design", "status:ready-for-rd", "status:reopened", "status:design-review"),
        help="Explicit target status when releasing lock",
    )

    def add_body_args(subparser, *, required=True):
        group = subparser.add_mutually_exclusive_group(required=required)
        group.add_argument("--body", help="Comment markdown text")
        group.add_argument("--body-file", help="Path to markdown file (or '-' for stdin)")

    p_design = sub.add_parser("submit-design", parents=[common], help="Post RD design proposal summary and transition to status:design-review")
    p_design.add_argument("number", type=int)
    p_design.add_argument("--doc", required=True, help="Repository-relative design doc path under docs/design/*.md")
    p_design.add_argument("--skip-doc-check", action="store_true")
    p_design.add_argument("--force", action="store_true")
    p_design.add_argument("--allow-untrusted", action="store_true")
    add_body_args(p_design)

    p_approve = sub.add_parser("approve-design", parents=[common], help="Record user design approval and move to ready-for-rd or in-progress")
    p_approve.add_argument("number", type=int)
    p_approve.add_argument("--claim", action="store_true", help="Transition directly to status:in-progress to start implementation")
    p_approve.add_argument("--doc", help="Optional design doc path override under docs/design/*.md")
    p_approve.add_argument("--skip-doc-check", action="store_true")
    p_approve.add_argument("--force", action="store_true")
    p_approve.add_argument("--allow-untrusted", action="store_true")
    add_body_args(p_approve, required=False)

    p_rqa = sub.add_parser("ready-for-qa", parents=[common], help="Post RD fix/delivery summary and transition to status:ready-for-qa")
    p_rqa.add_argument("number", type=int)
    p_rqa.add_argument("--commit", required=True, help="Git commit SHA containing the fix or feature")
    p_rqa.add_argument("--skip-commit-check", action="store_true")
    p_rqa.add_argument("--skip-design-check", action="store_true", help="Bypass design-approved guard for enhancement issues")
    p_rqa.add_argument("--allow-untrusted", action="store_true")
    add_body_args(p_rqa)

    qa_claim = sub.add_parser("qa-claim", parents=[common], help="Claim a ready issue for 30 minutes. Prints the private claim token")
    qa_claim.add_argument("number", type=int)
    qa_claim.add_argument("--allow-untrusted", action="store_true")
    for name, help_text in (("qa-renew", "Extend a live QA claim"), ("qa-release", "Return an unfinished claim to QA")):
        command = sub.add_parser(name, parents=[common], help=help_text)
        command.add_argument("number", type=int)
        command.add_argument("--claim", required=True)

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
    for command in (p_pass, p_fail):
        command.add_argument("--claim", required=True, help="Private token from qa-claim")

    p_human = sub.add_parser("needs-human", parents=[common], help="Escalate ambiguous or blocked issue to status:needs-human")
    p_human.add_argument("number", type=int)
    add_body_args(p_human)

    return parser


def main():
    parser = build_parser()
    args = parser.parse_args(namespace=argparse.Namespace(repo=None, dry_run=False))
    try:
        repo, trusted_logins = resolve_repo_meta(args.repo)
        dispatch = {
            "sync-labels": cmd_sync_labels,
            "queue": cmd_queue,
            "claim": cmd_claim,
            "release": cmd_release,
            "submit-design": cmd_submit_design,
            "approve-design": cmd_approve_design,
            "ready-for-qa": cmd_ready_for_qa,
            "qa-claim": cmd_qa,
            "qa-renew": cmd_qa,
            "qa-release": cmd_qa,
            "verify-pass": cmd_qa,
            "verify-fail": cmd_qa,
            "needs-human": cmd_needs_human,
        }
        command = dispatch[args.subcommand]
        if command is not cmd_qa and hasattr(args, "number"):
            issue = fetch_issue(repo, args.number)
            name = f"qa-lock:{args.number}"
            if "status:ready-for-qa" in current_labels(issue) or name in current_labels(issue):
                with qa_operation(repo, args.number, args.dry_run):
                    lock, now = get_label(repo, name)
                    if lock:
                        if lease_fields(lock)[0] > now:
                            raise Busy(f"issue #{args.number} is under QA verification")
                        if not args.dry_run:
                            delete_label(lock)
                    return command(args, repo, trusted_logins)
        return command(args, repo, trusted_logins)
    except Busy as err:
        print(f"busy: {err}", file=sys.stderr)
        return 3
    except subprocess.TimeoutExpired:
        print("error: GitHub request timed out; check the issue before retrying", file=sys.stderr)
        return 1
    except FlowError as err:
        print(f"error: {err}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    sys.exit(main())
PY
    fi
done

echo "scripts/gh-issue-flow.sh requires Python 3.10 or newer" >&2
exit 1
