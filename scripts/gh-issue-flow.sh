#!/usr/bin/env bash
set -euo pipefail

for python in python3 python3.15 python3.14 python3.13 python3.12 python3.11 /opt/homebrew/bin/python3.13 /opt/homebrew/bin/python3.12 /opt/homebrew/bin/python3.11; do
    if "$python" -c 'import sys; assert sys.version_info >= (3, 10)' >/dev/null 2>&1; then
        QSUITE_FLOW_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
        export QSUITE_FLOW_ROOT
        exec "$python" -B /dev/fd/3 "$@" 3<<'PY'
import argparse
import hashlib
import json
import os
import re
import secrets
import shlex
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from pathlib import Path

sys.path.insert(0, os.environ["QSUITE_FLOW_ROOT"])
import qa_promotion as promotion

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
        raise FlowError("Issue operation timed out; check state before retrying")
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
def issue_operation(repo, number, dry_run):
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
            raise Busy(f"Issue operation in progress for #{number}")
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
    return out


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
    text = text.replace("\r\n", "\n").strip()
    if not text:
        raise FlowError("comment body cannot be empty")
    return text


def valid_doc_path(doc):
    path = Path(doc)
    return (doc.startswith("docs/design/") and doc.endswith(".md") and path.as_posix() == doc
            and ".." not in path.parts and not re.search(r"[\s<>\\\x00-\x1f]", doc))


def normalize_and_validate_doc(doc_path):
    doc = doc_path.strip().replace("\\", "/")
    while doc.startswith("./"):
        doc = doc[2:]
    if not valid_doc_path(doc):
        raise FlowError("--doc must be a repository-relative markdown file under docs/design/")
    return doc


def design_fingerprint(doc, commit=None):
    if commit:
        tree = run_cmd(["git", "ls-tree", commit, "--", doc])
        if not tree.startswith(("100644 blob ", "100755 blob ")):
            raise FlowError(f"No regular design document {doc} at commit {commit}")
        raw = subprocess.check_output(["git", "cat-file", "blob", tree.split()[2]], timeout=request_timeout())
    else:
        path = Path(doc)
        if not path.is_file() or path.resolve() != Path.cwd() / path:
            raise FlowError(f"Design must be a local regular file: {doc}")
        raw = path.read_bytes()
    if not raw.decode("utf-8").strip():
        raise FlowError(f"Empty design document: {doc}")
    return hashlib.sha256(raw).hexdigest()


def fetch_issue(repo, number):
    fields = "number,title,body,state,labels,comments,author,updatedAt,url"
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


@dataclass
class Design:
    doc: str | None = None
    rev: str | None = None
    sha256: str | None = None
    source: str | None = None
    phase: str = "none"
    manual_only: bool = False
    legacy: bool = False
    request: str | None = None
    feedback: str = ""
    proposal_body: str = ""
    submitted_rev: str | None = None
    policy: str | None = None

    @property
    def approved(self):
        return self.phase == "approved" and self.source in ("human", "autonomous")

    def binding(self):
        return f"doc={self.doc} rev={self.rev} sha256={self.sha256}"


def attributes(raw):
    pairs = [word.partition("=") for word in raw.split()]
    fields = {k: v for k, sep, v in pairs if sep and v}
    return fields if len(fields) == len(pairs) else {}


def extract_design_state(comments, trusted):
    state = Design()
    for comment in comments or ():
        author = (comment.get("author") or {}).get("login")
        if author not in trusted:
            continue
        body = comment.get("body") or ""
        first, _, content = body.replace("\r\n", "\n").partition("\n")
        marker = MARKER_RE.fullmatch(first.rstrip())
        if not marker:
            continue
        action, raw = marker.groups()
        fields = attributes(raw)
        if action == "design-proposal":
            manual_only = state.manual_only
            allow_legacy = state.phase == "none" or state.legacy
            state = Design(phase="invalid", manual_only=True)
            doc = fields.get("doc", "")
            if not valid_doc_path(doc):
                continue
            state.doc = doc
            if allow_legacy and set(fields) == {"doc"}:
                identity = comment.get("id") or comment.get("url")
                state.rev = digest(str(identity))[:12] if identity else None
                state.legacy, state.phase = True, "proposal"
                state.proposal_body = content.strip()
                continue
            rev, sha = fields.get("rev", ""), fields.get("sha256", "")
            if not re.fullmatch("[0-9a-f]{12}", rev) or not re.fullmatch("[0-9a-f]{64}", sha):
                continue
            if not content.strip() or digest(content.strip()) != fields.get("evidence"):
                continue
            state.rev, state.sha256, state.request = rev, sha, fields.get("request")
            state.policy = fields.get("policy")
            if fields.get("route") == "human":
                state.phase, state.proposal_body = "proposal", content.strip()
            elif fields.get("route") == "autonomous" and not manual_only:
                approval, _, evidence = content.partition("\n")
                if (approval.rstrip() == f"<!-- issue-flow: design-approved {state.binding()} mode=autonomous -->"
                        and evidence.strip()):
                    state.phase, state.source = "approved", "autonomous"
                    state.proposal_body, state.manual_only = evidence.strip(), False
        elif action == "design-reassess" and state.phase == "proposal" and not state.legacy:
            via = fields.get("via")
            if (via in ("review", "migration") and (via == "review" or not state.policy)
                    and state.sha256 and all(fields.get(k) == getattr(state, k) for k in ("doc", "rev", "sha256"))
                    and content.strip() and digest(content.strip()) == fields.get("evidence")):
                state.phase, state.manual_only = "reassess", False
                state.feedback = content.strip()
                state.request = None
        elif action == "design-approved" and state.phase == "proposal" and fields.get("doc") == state.doc:
            if state.legacy and set(fields) == {"doc"}:
                state.source, state.phase = "human", "approved"
            elif (fields.get("mode") == "human" and fields.get("rev") == state.rev
                  and re.fullmatch("[0-9a-f]{64}", fields.get("sha256", ""))
                  and (state.legacy or fields["sha256"] == state.sha256)
                  and content.strip() and fields.get("via") == "review"
                  and digest(content.strip()) == fields.get("evidence")):
                state.sha256 = fields["sha256"]
                state.source, state.phase = "human", "approved"
                state.feedback = content.strip()
                state.legacy = False
        elif (action == "design-revised" and fields.get("rev") == state.rev and state.rev
              and fields.get("via") == "review" and digest(content.strip()) == fields.get("evidence")):
            state.phase, state.source, state.manual_only = "revised", None, True
            state.feedback = content.strip()
        elif action in ("needs-human", "human-resolved") or (
            action == "verify-fail" and fields.get("escalated") == "needs-human"
        ):
            phase = "resolved" if action == "human-resolved" else "blocked"
            state = Design(phase=phase, manual_only=True, feedback=content.strip(), rev=fields.get("rev"))
        elif action == "ready-for-qa":
            state.submitted_rev = fields.get("design_rev")
    return state


def require_design(issue, trusted, *, submitted=False, commit=None, local=False):
    design = extract_design_state(issue.get("comments"), trusted)
    if not design.approved or (submitted and not design.legacy and design.submitted_rev != design.rev):
        raise FlowError("enhancement requires a trusted design-approved record for the current proposal")
    if design.sha256 and (local or commit):
        actual = design_fingerprint(design.doc, commit)
        if actual != design.sha256:
            raise FlowError(f"Design changed since rev={design.rev}; submit the new version for review")
    return design


def issue_kind(labels):
    if "release" in labels:
        return "release"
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


def review_identity(repo, command, dry_run):
    thread = os.environ.get("CODEX_THREAD_ID", "").strip()
    if not thread:
        raise FlowError("A Codex conversation is required for human decisions")
    root = Path(run_cmd(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"]).strip())
    binding = root / ("qsuite-review-" + digest(repo.lower()))
    identity = digest(thread)
    if command == "review-bind" and not dry_run:
        try:
            with binding.open("x", encoding="utf-8") as stream:
                stream.write(identity)
        except FileExistsError:
            pass
    if binding.is_symlink() or (binding.exists() and binding.read_text() != identity):
        raise FlowError("Another conversation is bound for human review")
    if not binding.exists() and command != "review-bind":
        raise FlowError("Bind the dedicated review conversation with review-bind first")
    if command == "review-unbind" and not dry_run:
        binding.unlink()
    if command in ("review-bind", "review-unbind", "review-check"):
        print(f"{'[dry-run] ' if dry_run else ''}{command} {repo}")


def recommendation(issue, trusted, design):
    if "status:design-review" in current_labels(issue):
        return design.rev, design.proposal_body or issue.get("body") or ""
    for comment, action, attrs in reversed(list(workflow_markers(issue.get("comments"), trusted))):
        if action == "needs-human" or (
            action == "verify-fail" and attributes(attrs).get("escalated") == "needs-human"
        ):
            raw = comment["body"]
            return digest(f"{issue['number']}:{comment.get('id')}:{raw}")[:12], MARKER_RE.sub("", raw, 1).strip()
    text = issue.get("body") or ""
    return digest(f"{issue['number']}:{issue['title']}:{text}")[:12], text.strip()


INBOX = Path("docs/decisions/pending")
GENERATED = "<!-- qsuite-review "


def generated_page(path, repo):
    if path.is_symlink():
        return False
    first, _, text = path.read_text(encoding="utf-8").partition("\n")
    return first == f"{GENERATED}{repo} {digest(text)} -->"


def write_inbox(repo, rows, recommendations):
    if INBOX.resolve() != Path.cwd() / INBOX:
        raise FlowError("Inbox path must not contain symlinks")
    INBOX.mkdir(parents=True, exist_ok=True)
    pages = {}
    index = [f"# {MESSAGES['inbox']}", ""]
    for item in rows:
        number = item["number"]
        filename = f"issue-{number}.md"
        title = " ".join(item["title"].splitlines())
        version = item["review_version"] or "?"
        header = f"[#{number}](https://github.com/{repo}/issues/{number})"
        meta = f"{item['status']} · {version}"
        index.append(f"- [#{number}]({filename}) {title} · {meta}")
        text = recommendations[number] or MESSAGES["missing"]
        pages[filename] = f"# {header} {title}\n\n{meta}\n\n{text}\n"
        item["review_file"] = (INBOX / filename).as_posix()
    pages["index.md"] = "\n".join(index) + "\n"
    for name in pages:
        path = INBOX / name
        if path.is_symlink() or (path.exists() and not generated_page(path, repo)):
            raise FlowError(f"Refusing to overwrite an unmanaged or locally modified file: {path}")
    with tempfile.TemporaryDirectory(dir=INBOX) as temp:
        for name, text in pages.items():
            path = Path(temp) / name
            path.write_text(f"{GENERATED}{repo} {digest(text)} -->\n{text}", encoding="utf-8")
            path.replace(INBOX / name)
    for path in INBOX.glob("issue-*.md"):
        if path.name not in pages and path.is_file() and generated_page(path, repo):
            path.unlink()


def cmd_queue(args, repo, trusted_logins):
    if args.stage != "all" and args.role != "rd":
        raise FlowError("--stage is only valid with --role rd")

    inbox = args.subcommand == "review-inbox"
    fields = "number,title,labels,updatedAt,author,comments"
    if args.role == "review":
        fields += ",body"
    recommendations = {}
    by_role = {
        "qa": ["status:ready-for-qa"],
        "rd": ["status:reopened", "status:ready-for-rd", "status:needs-design"],
        "review": ["status:design-review", "status:needs-human"],
    }
    if args.include_untagged_bugs:
        by_role["rd"].append("bug")
    issues = {}
    for label in by_role[args.role]:
        limit = args.limit
        while True:
            out = gh_cmd(repo, "issue", "list", "--state", "open", "--label", label,
                         "--limit", str(limit), "--json", fields)
            page = json.loads(out)
            if not inbox or len(page) < limit:
                break
            limit *= 2
        for issue in page:
            issues[issue["number"]] = issue

    rows = []
    for issue in issues.values():
        author = (issue.get("author") or {}).get("login") or ""
        if not args.allow_untrusted and author not in trusted_logins:
            continue
        labels = current_labels(issue)
        statuses = [name for name in labels if name.startswith(STATUS_PREFIX)]
        if len(statuses) > 1:
            continue
        status = statuses[0] if statuses else ""
        comments = issue.get("comments")
        design = extract_design_state(comments, trusted_logins)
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
            if kind == "enhancement" and not design.approved:
                stage = "design"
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

        review_version = None
        if args.role == "review":
            review_version, text = recommendation(issue, trusted_logins, design)
            recommendations[issue["number"]] = text
        rows.append(
            {
                "priority": priority,
                "number": issue["number"],
                "status": status or "(untagged)",
                "kind": kind,
                "labels": labels,
                "design_doc": design.doc,
                "design_version": design.rev if design.doc else None,
                "design_sha256": design.sha256,
                "design_approved": design.approved,
                "approval_source": design.source,
                "reassessment": design.phase == "reassess",
                "review_feedback": feedback_notes(comments, trusted_logins),
                "requires_human": (design.manual_only and not design.approved) or status in ("status:needs-human", "status:design-review"),
                "review_version": review_version,
                "target_commit": qa_round(issue, trusted_logins)[0],
                "target_branch": submission(issue, trusted_logins).get("branch"),
                "release_risk": submission(issue, trusted_logins).get("risk", "review"),
                "rejections": count_verify_failures(comments, trusted_logins),
                "updated_at": issue.get("updatedAt"),
                "title": issue["title"],
            }
        )

    rows.sort(key=lambda item: (item["priority"], item["number"]))
    if not inbox:
        rows = rows[:args.limit]
    elif not args.dry_run:
        write_inbox(repo, rows, recommendations)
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
        if item["design_version"]:
            extra += f" rev={item['design_version']}"
        if item["approval_source"]:
            extra += f" approved={item['approval_source']}"
        if item["review_version"] and item["review_version"] != item["design_version"]:
            extra += f" review={item['review_version']}"
        if item["target_commit"]:
            extra += f" commit={item['target_commit']}"
        if item["rejections"]:
            extra += f" rejections={item['rejections']}"
        print(f"#{item['number']:<4} [{item['status']}]{kind_tag}{extra}  {item['title']}")


@contextmanager
def claim_lock():
    try:
        import fcntl
    except ImportError:
        yield
        return
    probe = subprocess.run(
        ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
        text=True,
        capture_output=True,
        check=False,
    )
    if probe.returncode != 0 or not probe.stdout.strip():
        yield
        return
    lock_path = Path(probe.stdout.strip()) / "gh-issue-flow-claim.lock"
    with lock_path.open("a") as fd:
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)


def cmd_claim(args, repo, trusted_logins):
    with (claim_lock() if not args.dry_run else nullcontext()):
        issue = fetch_issue(repo, args.number)
        if issue["state"] != "OPEN":
            raise FlowError(f"issue #{args.number} is {issue['state']}, cannot claim")
        check_trusted_author(issue, trusted_logins, allow_untrusted=args.allow_untrusted)
        statuses = set(current_status_labels(issue))
        if len(statuses) > 1 or statuses & {"status:design-review", "status:ready-for-qa", "status:needs-human"}:
            raise FlowError(f"issue #{args.number} is protected by {sorted(statuses)}; pick another issue")
        if "status:in-progress" in statuses and not args.force:
            raise FlowError(f"issue #{args.number} is already status:in-progress")
        edit_status_label(repo, issue, "status:in-progress", dry_run=args.dry_run)
        if not args.dry_run:
            design = extract_design_state(issue.get("comments"), trusted_logins)
            if "enhancement" in current_labels(issue) and not design.approved:
                print(
                    f"Claimed #{args.number} -> status:in-progress "
                    "(design phase: write docs/design/ and run submit-design before implementation)"
                )
            elif "enhancement" in current_labels(issue):
                print(f"Claimed #{args.number} -> status:in-progress (approved={design.source} doc={design.doc} rev={design.rev})")
            else:
                print(f"Claimed #{args.number} -> status:in-progress")


def cmd_release(args, repo, trusted_logins):
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}, cannot release")
    if current_status_labels(issue) != ["status:in-progress"]:
        raise FlowError("Only status:in-progress can be released by RD")
    design = extract_design_state(issue.get("comments"), trusted_logins)
    if design.phase == "proposal" and not design.legacy:
        target = "status:design-review"
    elif design.phase == "blocked":
        target = "status:needs-human"
    elif args.to == "status:design-review":
        raise FlowError("Submit a complete proposal before requesting review")
    elif args.to:
        target = args.to
    else:
        comments = issue.get("comments")
        if count_verify_failures(comments, trusted_logins) > 0:
            target = "status:reopened"
        elif "enhancement" in current_labels(issue) and not design.approved:
            target = "status:needs-design"
        else:
            target = "status:ready-for-rd"
    edit_status_label(repo, issue, target, dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Released #{args.number} -> {target}")


MESSAGES = {
    "manual": "设计已挂起待人工审阅，请前往已绑定的独立审阅对话查看并反馈，工单评论不触发审批。",
    "auto": "本设计已由研发依据授权自主完成调研、验证与留证，非用户本人审批意见。",
    "migration": "本单已按授权退回设计队列重新评估，原设计版本、开发分支、用户意见与 QA 记录均完整可恢复。请先通读既有反馈并逐项核验，满足自主条件即可继续推进。此次操作不视作批准，也不关闭工单，严禁覆盖此前已明确的硬性要求。",
    "return": "当前审阅材料尚不完整，已退回设计队列补充证据并重新评估，本次退回不代表批准。",
    "human": "已在独立审阅对话完成人工批准，版本核验通过并放行进入开发队列。",
    "revise": "人工审阅已退回重做，请按反馈修改设计文档并重新提交人工复审。",
    "resolve": "已在独立审阅对话记录人工裁决结论，工单按流程回流处理。",
    "inbox": "待决人工审阅总目录",
    "missing": "当前建议书缺少必要决策材料，请提交方补齐后再审阅。"
}


DESIGN_SECTIONS = ("背景与影响", "调查与验证", "推荐方案", "验收与回退")
DECISION_SECTIONS = ("决策边界", "可选方案", "无法自主决定的原因", "请你决定")
BOUNDARIES = ("核心架构", "数据安全", "重大支出", "目标冲突", "指定确认")


def validate_report(text, *, manual, feedback=()):
    if MARKER_RE.search(text):
        raise FlowError("Workflow markers are reserved")
    sections = {}
    current = fence = None
    for line in text.splitlines():
        if fence:
            if line.strip().startswith(fence):
                fence = None
            continue
        if line.lstrip().startswith(("~~~", chr(96) * 3)):
            fence = line.lstrip()[:3]
            continue
        if line.startswith("## "):
            current = line[3:].strip()
            if current in sections:
                raise FlowError(f"Duplicate section: {current}")
            sections[current] = []
        elif current and line.strip():
            sections[current].append(line.strip())
    required = DESIGN_SECTIONS + (DECISION_SECTIONS if manual else ())
    if feedback:
        required += ("用户意见落实",)

    def substantive(value):
        value = value.strip(" *-_.。…")
        return bool(value) and not re.fullmatch(
            r"(?i)(?:todo|tbd|n/?a|待定|待补充|无|同上|略|<[^>]+>)[。.!！]?", value)

    missing = [name for name in required if not substantive(" ".join(sections.get(name, [])))]
    if missing:
        raise FlowError("Missing design evidence (##): " + "、".join(missing))
    if not manual:
        if any(k in sections for k in DECISION_SECTIONS):
            raise FlowError("An autonomous report cannot request a human decision")
        return
    if len(sections["决策边界"]) != 1 or sections["决策边界"][0] not in BOUNDARIES:
        raise FlowError("Choose exactly one decision boundary: " + "、".join(BOUNDARIES))
    options = set()
    for line in sections["可选方案"]:
        option = re.match(r"^(?:[-*+]|\d+[.)、])\s+(.+)", line)
        if option and substantive(option[1]):
            options.add(option[1])
    if len(options) < 2:
        raise FlowError("Provide at least two distinct options as Markdown list items")
    if len(re.findall(r"[?？]", "\n".join(sections["请你决定"]))) != 1:
        raise FlowError("Write a concrete question in 请你决定")


def feedback_notes(comments, trusted):
    notes = []
    for comment, action, raw in workflow_markers(comments, trusted):
        fields = attributes(raw)
        if action not in ("design-revised", "human-resolved", "design-reassess"):
            continue
        if fields.get("via") != "review" or not re.fullmatch("[0-9a-f]{12}", fields.get("rev", "")):
            continue
        content = comment["body"].replace("\r\n", "\n").partition("\n")[2].strip()
        if action != "human-resolved" and digest(content) != fields.get("evidence"):
            continue
        _, sep, note = content.partition("\n\nrev=" + fields["rev"] + "\n\n")
        if sep and note.strip():
            notes.append({"version": fields["rev"], "text": note.strip(), "url": comment.get("url")})
    return notes


def feedback_markdown(notes):
    return "\n\n".join(
        "### " + note["version"] + "\n\n" + "\n".join("> " + line for line in note["text"].splitlines())
        for note in notes
    )


def cmd_reassess_design(args, repo, trusted):
    issue = fetch_issue(repo, args.number)
    check_trusted_author(issue, trusted)
    labels = set(current_labels(issue))
    if (issue["state"] != "OPEN" or "enhancement" not in labels or labels & {"bug", "release"}
            or any(s.startswith("qa-lock:") for s in labels)
            or (issue.get("body") or "").startswith("<!-- qsuite-release:")):
        raise FlowError("Expected an open, trusted design review")
    comments = issue.get("comments")
    design = extract_design_state(comments, trusted)
    if design.rev != args.rev or not design.sha256 or design.phase not in ("proposal", "reassess"):
        raise FlowError("Stale or invalid design review; refresh the queue")
    if args.migrate_legacy and design.policy:
        raise FlowError("Policy migration applies only to pending pre-policy proposals")
    if count_verify_failures(comments, trusted) >= 2:
        raise FlowError("QA escalation requires the human decision workflow")
    if current_status_labels(issue) != ["status:design-review"]:
        raise FlowError("Only a pending design can be returned to the design queue")
    via = "migration" if args.migrate_legacy else "review"
    if args.migrate_legacy:
        if args.body or args.body_file:
            raise FlowError("Migration cannot add or edit human feedback")
        notes = feedback_notes(comments, trusted)
        body = MESSAGES["migration"] + "\n\n" + design.binding()
        if notes:
            body += "\n\n## 用户意见原文\n\n" + feedback_markdown(notes)
    else:
        body = f"{MESSAGES['return']}\n\nrev={design.rev}\n\n{read_body(args)}"
    if design.phase == "proposal":
        marker = f"design-reassess {design.binding()} via={via} evidence={digest(body)}"
        post_comment(repo, args.number, marker, body, dry_run=args.dry_run)
    elif design.feedback != body:
        raise FlowError("A different reassessment is already recorded")
    edit_status_label(repo, issue, "status:needs-design", dry_run=args.dry_run)
    print(f"Returned #{args.number} rev={design.rev} for RD reassessment" if not args.dry_run
          else f"[dry-run] reassess #{args.number} rev={design.rev}")


def active_enhancement(args, repo, trusted):
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN" or "enhancement" not in current_labels(issue):
        raise FlowError("Expected an open enhancement issue")
    check_trusted_author(issue, trusted, allow_untrusted=getattr(args, "allow_untrusted", False))
    return issue, extract_design_state(issue.get("comments"), trusted)


def cmd_submit_design(args, repo, trusted):
    doc = normalize_and_validate_doc(args.doc)
    sha256 = design_fingerprint(doc)
    summary = read_body(args)
    reason = (args.reason or "").strip()
    if args.autonomous != bool(reason):
        raise FlowError("--autonomous and a non-empty --reason must be supplied together")
    issue, old = active_enhancement(args, repo, trusted)
    if current_status_labels(issue) != ["status:in-progress"]:
        raise FlowError("Claim this enhancement before submitting a design")
    if args.autonomous:
        check_trusted_author(issue, trusted)
        if old.manual_only:
            raise FlowError("Human review is required for this design")
    notes = feedback_notes(issue.get("comments"), trusted)
    validate_report(summary, manual=not args.autonomous, feedback=notes)
    if notes:
        summary += "\n\n## 用户意见原文\n\n" + feedback_markdown(notes)
    mode = "autonomous" if args.autonomous else "human"
    target = "status:in-progress" if args.autonomous else "status:design-review"
    request = digest(json.dumps([doc, sha256, mode, summary, reason]))
    if old.doc == doc and old.sha256 == sha256 and old.request == request and (
            old.phase == "proposal" or old.source == "autonomous"):
        rev = old.rev
    else:
        rev = secrets.token_hex(6)
        binding = f"doc={doc} rev={rev} sha256={sha256}"
        if args.autonomous:
            evidence = f"{MESSAGES['auto']}\n\n{reason}\n\n{summary}\n\n{binding}"
            body = f"<!-- issue-flow: design-approved {binding} mode=autonomous -->\n{evidence}"
        else:
            body = f"{summary}\n\n{binding}\n\n{MESSAGES['manual']}"
        marker = f"design-proposal {binding} route={mode} policy=rd2 request={request} evidence={digest(body)}"
        post_comment(repo, args.number, marker, body, dry_run=args.dry_run)
    edit_status_label(repo, issue, target, dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Submitted #{args.number} doc={doc} rev={rev} route={mode} -> {target}")


def cmd_design_decision(args, repo, trusted):
    issue, design = active_enhancement(args, repo, trusted)
    if current_status_labels(issue) != ["status:design-review"]:
        raise FlowError("Expected status:design-review with an open design-proposal")
    if not design.doc or not design.rev or design.rev != args.rev:
        raise FlowError("Missing or stale revision; refresh review-inbox")
    approved = args.subcommand == "approve-design"
    target = "status:ready-for-rd" if approved else "status:needs-design"
    decision = read_body(args)
    message = MESSAGES["human" if approved else "revise"]
    body = f"{message}\n\nrev={design.rev}\n\n{decision}"
    if design.phase == "proposal":
        if approved:
            if design.legacy:
                design.sha256 = design_fingerprint(design.doc)
            marker = f"design-approved {design.binding()} mode=human"
        else:
            marker = f"design-revised rev={design.rev}"
        post_comment(repo, args.number, f"{marker} via=review evidence={digest(body)}", body, dry_run=args.dry_run)
    elif design.phase != ("approved" if approved else "revised") or design.feedback != body:
        raise FlowError("A different decision is already recorded or this proposal is invalid")
    edit_status_label(repo, issue, target, dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Recorded {args.subcommand} #{args.number} rev={design.rev} -> {target}")


def cmd_resolve_human(args, repo, trusted):
    issue = fetch_issue(repo, args.number)
    if "release" in current_labels(issue) or (issue.get("body") or "").startswith("<!-- qsuite-release:"):
        raise FlowError("Release decisions require the dedicated release command")
    if issue["state"] != "OPEN" or current_status_labels(issue) != ["status:needs-human"]:
        raise FlowError("Only open status:needs-human issues can be resolved")
    check_trusted_author(issue, trusted, allow_untrusted=args.allow_untrusted)
    design = extract_design_state(issue.get("comments"), trusted)
    rev, _ = recommendation(issue, trusted, design)
    if args.rev != rev:
        raise FlowError("Stale ruling; refresh review-inbox")
    target = "status:needs-design" if "enhancement" in current_labels(issue) else "status:ready-for-rd"
    body = f"{MESSAGES['resolve']}\n\nrev={rev}\n\n{read_body(args)}"
    if design.phase != "resolved" or design.rev != rev:
        post_comment(repo, args.number, f"human-resolved rev={rev} via=review", body, dry_run=args.dry_run)
    elif design.feedback != body:
        raise FlowError("A different human ruling is already recorded")
    edit_status_label(repo, issue, target, dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Recorded human decision for #{args.number} -> {target}")


def cmd_ready_for_qa(args, repo, trusted_logins):
    sha = resolve_commit(args.commit, skip_check=args.skip_commit_check)
    body = read_body(args)
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN":
        raise FlowError(f"issue #{args.number} is {issue['state']}; reopen it before submitting to QA")
    check_trusted_author(issue, trusted_logins, allow_untrusted=args.allow_untrusted)
    statuses = current_status_labels(issue)
    if any(s in statuses for s in ("status:needs-human", "status:design-review", "status:needs-design")):
        raise FlowError("Resolve the pending decision and obtain design-approved before QA")
    if args.skip_commit_check or not args.branch:
        raise FlowError("New QA submissions require an independent remote --branch and full Git validation")
    if statuses != ["status:in-progress"]:
        raise FlowError("Claim the issue before submitting the RD branch")
    promotion.remote_identity(repo)
    promotion.source(args.branch, sha)
    promotion.require_unmerged(sha, promotion.fetch())
    marker = f"ready-for-qa commit={sha} branch={args.branch} risk={args.release_risk}"
    if "enhancement" in current_labels(issue):
        design = require_design(issue, trusted_logins, commit=sha)
        if not design.legacy:
            marker += f" design_rev={design.rev} mode={design.source}"
    post_comment(repo, args.number, marker, body, dry_run=args.dry_run)
    edit_status_label(repo, issue, "status:ready-for-qa", dry_run=args.dry_run)
    if not args.dry_run:
        print(f"Marked #{args.number} -> status:ready-for-qa (commit {sha})")


def submission(issue, trusted):
    fields = {}
    for _, action, attrs in workflow_markers(issue.get("comments"), trusted):
        if action == "ready-for-qa":
            fields = attributes(attrs)
    return fields


def promote_report(repo, issue, trusted, sha):
    entry = submission(issue, trusted)
    if not entry.get("branch"):
        return
    promotion.remote_identity(repo)
    promotion.publish(issue["number"], entry["branch"], entry["commit"], sha, before_push=request_timeout)


def qa_round(issue, trusted):
    target = revision = report = None
    for comment, action, attrs in workflow_markers(issue.get("comments"), trusted):
        fields = dict(part.split("=", 1) for part in attrs.split() if "=" in part)
        sha = fields.get("commit", "").lower()
        if action == "ready-for-qa":
            identity = comment.get("id") or comment.get("url")
            target = sha if identity and re.fullmatch(r"[0-9a-f]{7,64}", sha) else None
            revision = digest(f"{identity}:{sha}") if target else None
            report = None
        elif action == "qa-invalidated" and fields.get("qa") == revision:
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
        if not dry_run:
            promote_report(repo, issue, resolve_repo_meta(repo)[1], sha)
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
        entry = submission(issue, trusted)
        if entry.get('branch'):
            promotion.remote_identity(repo)
        invalidated = entry.get('branch') and promotion.invalidate_report(
            repo, args.number, revision, report, post_comment, args.dry_run)
        if not invalidated:
            finish_report(repo, issue, lock, report, args.dry_run)
            return 4
        issue = fetch_issue(repo, args.number) if not args.dry_run else issue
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
    if action.startswith("verify-") or action == "qa-resubmit":
        body = read_body(args)
    if action.startswith("verify-"):
        sha = resolve_commit(args.commit, skip_check=args.skip_commit_check)
    with issue_operation(repo, args.number, args.dry_run):
        issue = fetch_issue(repo, args.number)
        lock, now = get_label(repo, f"qa-lock:{args.number}")
        target, revision, report = qa_round(issue, trusted)
        entry = submission(issue, trusted)
        if entry.get('branch'):
            promotion.remote_identity(repo)
        if action == "qa-claim":
            require_ready(issue)
            if "enhancement" in current_labels(issue):
                require_design(issue, trusted, submitted=True)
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
        if action == 'qa-resubmit':
            require_ready(issue)
            if report:
                if not entry.get('branch') or not promotion.invalidate_report(
                    repo, args.number, revision, report, post_comment, args.dry_run):
                    raise FlowError('A committed verification result must finish before resubmission')
            post_comment(repo, args.number, f'qa-resubmit qa={revision} commit={target}', body, dry_run=args.dry_run)
            edit_status_label(repo, issue, 'status:reopened', dry_run=args.dry_run)
            if not args.dry_run:
                delete_label(lock)
            return
        if report and action == "qa-prepare" and entry.get("branch"):
            if not promotion.invalidate_report(repo, args.number, revision, report, post_comment, args.dry_run):
                raise FlowError('A published or rejected verification must be completed before preparing again')
            report = None
        if report:
            if action in ("qa-renew", "qa-prepare") or report[:2] != (action, sha):
                raise FlowError("A different QA report is already recorded for this submission")
            final_status = [] if action == "verify-pass" else ["status:needs-human" if report[2] else "status:reopened"]
            if current_status_labels(issue) not in (["status:ready-for-qa"], final_status):
                raise FlowError("Issue changed after the QA report")
            if issue["state"] != "OPEN" and action != "verify-pass":
                raise FlowError("Cannot reject a closed issue")
            return finish_report(repo, issue, lock, report, args.dry_run)

        require_ready(issue)
        entry = submission(issue, trusted)
        if action == "qa-prepare":
            if not entry.get("branch") or args.dry_run:
                raise FlowError("qa-prepare requires a new branch submission and real Git preparation")
            print(promotion.prepare(args.number, entry["branch"], target))
            return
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
            if entry.get("branch"):
                raise FlowError("Branch submissions cannot skip Git verification")
            if sha.lower() != target:
                raise FlowError("--skip-commit-check requires the exact target SHA")
        else:
            run_cmd(["git", "merge-base", "--is-ancestor", target, sha])
        if "enhancement" in current_labels(issue) and action == "verify-pass":
            require_design(issue, trusted, submitted=True, commit=None if args.skip_commit_check else sha,
                           local=args.skip_commit_check)
        marker = f"{action} commit={sha} qa={revision}"
        if action == "verify-pass" and entry.get("branch"):
            base = promotion.validate(args.number, entry["branch"], target, sha)
            risk = "review" if "review" in (entry.get("risk", "review"), args.release_risk) else "normal"
            marker += f" base={base} risk={risk}"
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


def cmd_approve_release(args, repo, trusted):
    issue = fetch_issue(repo, args.number)
    check_trusted_author(issue, trusted)
    raw = issue.get("body") or ""
    if (not re.fullmatch(r"<!-- qsuite-release: (?:deploy|resume) base=(?:[a-f0-9]{40}|[a-f0-9]{64}) "
                         r"target=(?:[a-f0-9]{40}|[a-f0-9]{64}) block=(?:-|[a-f0-9]{32}) -->", raw.partition("\n")[0])
            or "release" not in current_labels(issue)):
        raise FlowError("Not a Release Manager request")
    version = digest(f"{issue['number']}:{issue['title']}:{raw}")[:12]
    if args.rev != version:
        raise FlowError("Stale release request; refresh review-inbox")
    if issue["title"].endswith(" (baseline_qa_required)") or '"status": "baseline_qa_required"' in raw:
        evidence = f"<!-- issue-flow: release-baseline-qa rev={version} -->\n"
        if not any((comment.get("body") or "").startswith(evidence)
                   and comment["body"][len(evidence):].strip()
                   for comment, action, _ in workflow_markers(issue.get("comments"), trusted)
                   if action == "release-baseline-qa"):
            raise FlowError("Independent QA must attest the historical release first")
    decision = read_body(args)
    marker = f"release-approved rev={version}"
    recorded = [c["body"].split("\n", 1)[-1].strip()
                for c, action, attrs in workflow_markers(issue.get("comments"), trusted)
                if action == "release-approved" and attributes(attrs).get("rev") == version]
    if issue["state"] != "OPEN" or current_status_labels(issue) != ["status:needs-human"]:
        raise FlowError("Release request is not awaiting manual approval")
    if recorded and recorded != [decision]:
        raise FlowError("A different release decision already exists")
    if not recorded:
        post_comment(repo, args.number, marker, decision, dry_run=args.dry_run)
    gh_cmd(repo, "issue", "close", str(args.number), "--reason", "completed", dry_run=args.dry_run, mutating=True)
    edit_status_label(repo, issue, None, dry_run=args.dry_run)


def cmd_needs_human(args, repo, _trusted_logins):
    body = read_body(args)
    issue = fetch_issue(repo, args.number)
    if issue["state"] != "OPEN" or "release" in current_labels(issue):
        raise FlowError("Cannot escalate a closed issue or a release")
    if current_status_labels(issue) not in (["status:ready-for-qa"], ["status:needs-human"]):
        validate_report(body, manual=True, feedback=feedback_notes(issue.get("comments"), _trusted_logins))
    design = extract_design_state(issue.get("comments"), _trusted_logins)
    if design.phase != "blocked" or design.feedback != body:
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

    for name in ("review-bind", "review-unbind", "review-check"):
        sub.add_parser(name, parents=[common], help="Manage the local human-review conversation binding")
    inbox = sub.add_parser("review-inbox", parents=[common], help="Refresh Markdown decision files from GitHub")
    inbox.set_defaults(role="review", stage="all", include_untagged_bugs=False, allow_untrusted=False, limit=100)
    inbox.add_argument("--json", action="store_true")

    p_claim = sub.add_parser("claim", parents=[common], help="Atomically lock an issue as status:in-progress")
    p_claim.add_argument("number", type=int)
    p_claim.add_argument("--force", action="store_true", help="Recover a stale RD status:in-progress claim")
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

    reassess = sub.add_parser("reassess-design", parents=[common],
                              help="Return the exact pending design for fresh evaluation without approval")
    reassess.add_argument("number", type=int)
    reassess.add_argument("--rev", required=True)
    reassess.add_argument("--migrate-legacy", action="store_true",
                          help="Explicitly authorized one-time routing of a pre-policy pending design")
    add_body_args(reassess, required=False)

    p_design = sub.add_parser("submit-design", parents=[common], help="Publish a proposal for review or record a justified autonomous approval")
    p_design.add_argument("number", type=int)
    p_design.add_argument("--doc", required=True, help="Repository-relative design doc path under docs/design/*.md")
    p_design.add_argument("--autonomous", action="store_true", help="Record a scoped RD decision and continue implementation")
    p_design.add_argument("--reason", help="Risk assessment and justification for an autonomous decision")
    p_design.add_argument("--allow-untrusted", action="store_true")
    add_body_args(p_design)

    for name in ("approve-design", "revise-design", "resolve-human", "approve-release"):
        decision = sub.add_parser(name, parents=[common], help={
            "approve-design": "Record explicit human approval of a design revision",
            "revise-design": "Return a proposal for changes and require human re-review",
            "approve-release": "Record the bound review conversation decision on a release request",
            "resolve-human": "Record a human ruling and resume design or bug triage",
        }[name])
        decision.add_argument("number", type=int)
        decision.add_argument("--allow-untrusted", action="store_true")
        decision.add_argument("--rev", required=True, help="Current review_version from review-inbox")
        add_body_args(decision)

    p_rqa = sub.add_parser("ready-for-qa", parents=[common], help="Post RD fix/delivery summary and transition to status:ready-for-qa")
    p_rqa.add_argument("number", type=int)
    p_rqa.add_argument("--commit", required=True, help="Git commit SHA containing the fix or feature")
    p_rqa.add_argument("--branch", required=True)
    p_rqa.add_argument("--release-risk", choices=("normal", "review"), default="normal")
    p_rqa.add_argument("--skip-commit-check", action="store_true")
    p_rqa.add_argument("--allow-untrusted", action="store_true")
    add_body_args(p_rqa)

    qa_claim = sub.add_parser("qa-claim", parents=[common], help="Claim a ready issue for 30 minutes. Prints the private claim token")
    qa_claim.add_argument("number", type=int)
    qa_claim.add_argument("--allow-untrusted", action="store_true")
    for name, help_text in (("qa-prepare", "Prepare the exact integration commit for independent verification"), ("qa-renew", "Extend a live QA claim"), ("qa-release", "Return an unfinished claim to QA")):
        command = sub.add_parser(name, parents=[common], help=help_text)
        command.add_argument("number", type=int)
        command.add_argument("--claim", required=True)

    resubmit = sub.add_parser("qa-resubmit", parents=[common], help="Return a conflicting or changed branch to RD without a QA rejection")
    resubmit.add_argument("number", type=int)
    resubmit.add_argument("--claim", required=True)
    add_body_args(resubmit)

    p_pass = sub.add_parser("verify-pass", parents=[common], help="Post QA verification report, clear status:*, and close issue")
    p_pass.add_argument("number", type=int)
    p_pass.add_argument("--commit", required=True, help="Verified Git commit SHA")
    p_pass.add_argument("--release-risk", choices=("normal", "review"), default="normal")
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
        if args.subcommand in ("review-bind", "review-unbind", "review-check", "approve-design", "revise-design", "resolve-human", "approve-release"):
            review_identity(repo, args.subcommand, args.dry_run)
            if args.subcommand in ("review-bind", "review-unbind", "review-check"):
                return
        if args.subcommand == "reassess-design" and not args.migrate_legacy:
            review_identity(repo, args.subcommand, args.dry_run)
        dispatch = {
            "review-inbox": cmd_queue,
            "sync-labels": cmd_sync_labels,
            "queue": cmd_queue,
            "claim": cmd_claim,
            "release": cmd_release,
            "submit-design": cmd_submit_design,
            "reassess-design": cmd_reassess_design,
            "approve-design": cmd_design_decision,
            "revise-design": cmd_design_decision,
            "resolve-human": cmd_resolve_human,
            "approve-release": cmd_approve_release,
            "ready-for-qa": cmd_ready_for_qa,
            "qa-claim": cmd_qa,
            "qa-prepare": cmd_qa,
            "qa-resubmit": cmd_qa,
            "qa-renew": cmd_qa,
            "qa-release": cmd_qa,
            "verify-pass": cmd_qa,
            "verify-fail": cmd_qa,
            "needs-human": cmd_needs_human,
        }
        command = dispatch[args.subcommand]
        if command is not cmd_qa and hasattr(args, "number"):
            issue = fetch_issue(repo, args.number)
            if command is cmd_submit_design:
                check_trusted_author(issue, trusted_logins,
                                     allow_untrusted=args.allow_untrusted and not args.autonomous)
                design_fingerprint(normalize_and_validate_doc(args.doc))
            name = f"qa-lock:{args.number}"
            check_qa = "status:ready-for-qa" in current_labels(issue) or name in current_labels(issue)
            if command is cmd_reassess_design and check_qa:
                raise FlowError("Cannot reassess a QA-owned issue")
            if check_qa or command in (cmd_claim, cmd_submit_design, cmd_reassess_design, cmd_design_decision, cmd_resolve_human, cmd_approve_release, cmd_needs_human):
                with issue_operation(repo, args.number, args.dry_run):
                    lock, now = get_label(repo, name) if check_qa else (None, 0)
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
    except (FlowError, promotion.PromotionError, OSError, UnicodeError, subprocess.CalledProcessError) as err:
        print(f"error: {err}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    sys.exit(main())
PY
    fi
done

echo "scripts/gh-issue-flow.sh requires Python 3.10 or newer" >&2
exit 1
