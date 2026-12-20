import hashlib
import re
import subprocess
from pathlib import Path

SHA = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
MARKER = re.compile(r"<!--\s*issue-flow:\s*([a-z-]+)([^>]*)-->")


def _git(root, *args):
    result = subprocess.run(
        ["git", "-C", str(root), *args], capture_output=True, text=True, check=False, timeout=60
    )
    if result.returncode:
        raise ValueError("Release history or merge cannot be verified")
    return result.stdout.strip()


def _exists(root, commit, path):
    result = subprocess.run(
        ["git", "-C", str(root), "cat-file", "-e", f"{commit}:{path}"],
        capture_output=True,
        check=False,
        timeout=10,
    )
    return result.returncode == 0


def _fields(raw):
    parts = raw.split()
    if any("=" not in item for item in parts):
        return {}
    result = dict(item.split("=", 1) for item in parts)
    return result if len(result) == len(parts) else {}


def _proof(data, trusted, tested, base, source):
    if (
        data.get("state") != "CLOSED"
        or data.get("stateReason", "COMPLETED") != "COMPLETED"
        or any(label.get("name", "").startswith("status:") for label in data.get("labels", []))
    ):
        raise ValueError("QA issue is not independently completed")
    if (data.get("author") or {}).get("login") not in trusted:
        raise ValueError("Untrusted QA issue author")
    entry = report = revision = None
    for comment in data.get("comments", []):
        if (comment.get("author") or {}).get("login") not in trusted:
            continue
        first = (comment.get("body") or "").split("\n", 1)[0].rstrip("\r")
        match = MARKER.fullmatch(first)
        if not match:
            continue
        action, raw = match.groups()
        fields = _fields(raw)
        if action == "ready-for-qa":
            entry, report = fields, None
            identity = comment.get("id") or comment.get("url")
            revision = (
                hashlib.sha256(f"{identity}:{fields.get('commit', '')}".encode()).hexdigest()[:32]
                if identity
                else None
            )
        elif fields.get("qa") == revision and revision:
            if action in ("qa-invalidated", "verify-fail"):
                report = None
            elif action == "verify-pass":
                report = fields
    if (
        not entry
        or not report
        or entry.get("commit") != source
        or report.get("commit") != tested
        or report.get("base") != base
    ):
        raise ValueError("QA proof does not match the integration commit")
    branch = entry.get("branch", "")
    if (
        not branch
        or branch in ("main", "master")
        or branch.startswith("-")
        or any(c.isspace() for c in branch)
    ):
        raise ValueError("QA proof has no independent source branch")
    if entry.get("risk") not in ("normal", "review") or report.get("risk") not in ("normal", "review"):
        raise ValueError("Missing release risk assessment")
    if entry["risk"] == "review" and report["risk"] != "review":
        raise ValueError("QA proof lowers release risk")
    return branch, report["risk"]


def inspect_range(root: Path, base: str, target: str, issue, trusted: set[str]) -> dict:
    if not SHA.fullmatch(base) or not SHA.fullmatch(target) or len(base) != len(target):
        raise ValueError("Full commit identifiers are required")
    root = Path(root)
    for value in (base, target):
        if _git(root, "rev-parse", "--verify", value + "^{commit}") != value:
            raise ValueError("Invalid release commit")
    chain = _git(root, "rev-list", "--first-parent", target).splitlines()
    if base not in chain:
        raise ValueError("Production baseline is not on the candidate first-parent chain")
    steps = list(reversed(chain[: chain.index(base)]))
    result = {
        "issues": [],
        "risk": "normal",
        "reasons": [],
        "full_image": False,
        "docs_only": True,
        "legacy": [],
    }
    adopted = _exists(root, base, "scripts/release_manager.py")
    previous = base
    for commit in steps:
        parents = _git(root, "show", "-s", "--format=%P", commit).split()
        if not parents or parents[0] != previous:
            raise ValueError("Invalid first-parent release history")
        paths = (
            _git(root, "diff", "--no-renames", "--name-only", "-z", previous, commit).rstrip("\0").split("\0")
        )
        code = [p for p in paths if p and not (p.startswith("docs/") or p.endswith(".md"))]
        introduced = not adopted and _exists(root, commit, "scripts/release_manager.py")
        if code:
            result["docs_only"] = False
            markers = re.findall(
                r"^QSuite-QA: #(\d+)$", _git(root, "show", "-s", "--format=%B", commit), re.MULTILINE
            )
            if not markers and not adopted:
                result["legacy"].append(commit)
                result["risk"] = "review"
                result["reasons"].append("legacy_requires_independent_qa_and_review")
            else:
                if len(parents) != 2 or len(markers) != 1:
                    raise ValueError("Unverified code on the release first-parent chain")
                number = int(markers[0])
                source = parents[1]
                data = issue(number)
                if not isinstance(data, dict) or data.get("number", number) != number:
                    raise ValueError("Wrong QA issue")
                entry_branch, risk = _proof(data, trusted, commit, previous, source)
                _git(root, "check-ref-format", "refs/heads/" + entry_branch)
                tree = _git(root, "merge-tree", "--write-tree", previous, source).splitlines()[0]
                if _git(root, "show", "-s", "--format=%T", commit) != tree:
                    raise ValueError("QA merge tree differs from its recorded parents")
                result["issues"].append(number)
                if risk == "review":
                    result["risk"] = "review"
                    result["reasons"].append("qa_requires_review")
            for path in code:
                if (
                    path in ("Dockerfile", "Cargo.lock")
                    or path.startswith(("deploy/", ".github/", "scripts/"))
                    or re.search(r"(migration|schema|protocol|storage|auth)", path, re.IGNORECASE)
                ):
                    result["risk"] = "review"
                    result["reasons"].append("sensitive_release_path:" + path)
                if path == "Dockerfile" or path.startswith("deploy/"):
                    result["full_image"] = True
        adopted = adopted or introduced
        previous = commit
    if not result["docs_only"] and not _exists(root, target, "scripts/release_manager.py"):
        raise ValueError("Candidate lacks the release manager")
    result["issues"] = sorted(set(result["issues"]))
    result["reasons"] = sorted(set(result["reasons"]))
    return result
