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
    return result.stdout.rstrip("\n")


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
                if action == "verify-fail":
                    revision = None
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


def first_parent_steps(root, base, target):
    if not SHA.fullmatch(base) or not SHA.fullmatch(target) or len(base) != len(target):
        raise ValueError("Full commit identifiers are required")
    for value in (base, target):
        if _git(root, "rev-parse", "--verify", value + "^{commit}") != value:
            raise ValueError("Invalid release commit")
    chain = _git(root, "rev-list", "--first-parent", target).splitlines()
    if base not in chain:
        raise ValueError("Production baseline is not on the candidate first-parent chain")
    return list(reversed(chain[: chain.index(base)]))


def qa_index(comments, trusted):
    """Index submitted sources and tested commits even when a merge strips issue references."""
    sources = {}
    for comment in comments:
        if (comment.get("user") or {}).get("login") not in trusted:
            continue
        first = (comment.get("body") or "").partition("\n")[0].rstrip("\r")
        match = MARKER.fullmatch(first)
        if not match or match[1] not in {"ready-for-qa", "verify-fail", "verify-pass", "qa-invalidated"}:
            continue
        sha = _fields(match[2]).get("commit", "")
        if re.fullmatch("[a-f0-9]{7,64}", sha):
            number = int(comment["issue_url"].rsplit("/", 1)[-1])
            sources[sha] = number
    return sources


def _is_test_path(path):
    p = Path(path)
    name = p.name
    return (
        "tests" in p.parts
        or name == "tests.rs"
        or name.endswith(("_tests.rs", "_test.rs"))
        or name.startswith("test_")
    )


def _check_direct(root, previous, commit, sources, issue, trusted):
    raw = _git(root, "log", "-z", "--format=%H%x00%B", f"{previous}..{commit}")
    fields = raw.removesuffix("\0").split("\0")
    for sha, message in zip(fields[::2], fields[1::2], strict=True):
        if not SHA.fullmatch(sha):
            raise ValueError("Invalid commit in direct merge")
        if re.search(r"(?im)^\s*QSuite-QA\b", message):
            raise ValueError("Invalid or nested QA provenance in a direct merge")
        for length in range(7, len(sha) + 1):
            if number := sources.get(sha[:length]):
                raise ValueError(f"QA-tracked commit {sha} requires verified integration for #{number}")
        # An issue reference alone can never count as a passed test.
        refs = re.findall(
            r"(?i)(?:\brefs?|\bfix(?:es|ed)?|\bclose[sd]?|\bresolve[sd]?)\s+#(\d+)|\(#(\d+)\)", message
        )
        linked = {int(a or b) for a, b in refs}
        linked.update(
            set(map(int, re.findall(r"(?<![\w/])#(\d+)\b", message))).intersection(sources.values())
        )
        for number in sorted(linked):
            data = issue(number)
            if data.get("number") != number:
                raise ValueError("Wrong referenced issue")
            if any(label["name"].startswith("status:") for label in data["labels"]):
                raise ValueError(f"Unresolved issue #{number} in a direct commit")
            for comment in data["comments"]:
                if (comment.get("author") or {}).get("login") not in trusted:
                    continue
                marker = MARKER.match(comment.get("body") or "")
                if marker and marker[1] in {"ready-for-qa", "verify-fail", "verify-pass", "qa-invalidated"}:
                    raise ValueError(f"Issue #{number} requires the verified QA merge")


def _integration(root, number, commit, parents, issue, trusted):
    if len(parents) != 2:
        raise ValueError("Expected a two-parent QA integration")
    previous, source = parents
    data = issue(number)
    if not isinstance(data, dict) or data.get("number", number) != number:
        raise ValueError("Wrong QA issue")
    branch, risk = _proof(data, trusted, commit, previous, source)
    _git(root, "check-ref-format", "refs/heads/" + branch)
    tree = _git(root, "merge-tree", "--write-tree", previous, source).splitlines()[0]
    if _git(root, "show", "-s", "--format=%T", commit) != tree:
        raise ValueError("QA merge tree differs from its recorded parents")
    return risk


def inspect_history(root, base, steps, issue, trusted, *, submissions=None):
    """Emit cumulative, independent snapshots up to (but never past) the first invalid proof."""
    previous = base
    adopted = _exists(root, base, "scripts/release_manager.py")
    issues, reasons, paths, direct_paths = set(), set(), set(), set()
    legacy, direct = [], []
    full_image = False
    sources = None
    for commit in steps:
        parents = _git(root, "show", "-s", "--format=%P", commit).split()
        if not parents or parents[0] != previous:
            raise ValueError("Invalid first-parent release history")
        changed = _git(root, "diff", "--no-renames", "--name-only", "-z", previous, commit)
        code = {p for p in changed.split("\0") if p and not (p.startswith("docs/") or p.endswith(".md"))}
        if code:
            message = _git(root, "show", "-s", "--format=%B", commit)
            claims = re.findall(r"(?im)^[ \t]*QSuite-QA\b.*$", message)
            if claims:
                marker = re.fullmatch(r"QSuite-QA: #([1-9][0-9]*)", claims[0])
                if not marker or len(claims) != 1:
                    raise ValueError("Malformed or ambiguous QA provenance")
                number = int(marker[1])
                risk = _integration(root, number, commit, parents, issue, trusted)
                issues.add(number)
                if risk == "review":
                    reasons.add("qa_requires_review")
            elif not adopted:
                legacy.append(commit)
                reasons.add("legacy_requires_independent_qa_and_review")
            else:
                if sources is None:
                    sources = submissions() if submissions else {}
                _check_direct(root, previous, commit, sources, issue, trusted)
                direct.append(commit)
                direct_paths.update(code)
            paths.update(code)
            for path in code:
                if path == "Dockerfile" or path.startswith("deploy/"):
                    reasons.add("sensitive_release_path:" + path)
                    full_image = True
            destructive = _git(
                root,
                "diff",
                "--name-only",
                "--no-renames",
                "--regexp-ignore-case",
                "-G",
                r"DROP[[:space:]]+(COLUMN|TABLE|DATABASE)",
                previous,
                commit,
                "--",
                "*.rs",
                "*.py",
                "*.sql",
            )
            if any(p and not _is_test_path(p) for p in destructive.splitlines()):
                reasons.add("destructive_schema_change")
        available = _exists(root, commit, "scripts/release_manager.py")
        if adopted and not available:
            raise ValueError("Candidate lacks the release manager")
        adopted = adopted or available
        previous = commit
        yield {
            "issues": sorted(issues),
            "direct": list(direct),
            "direct_paths": sorted(direct_paths),
            "paths": sorted(paths),
            "risk": "review" if reasons else "normal",
            "reasons": sorted(reasons),
            "full_image": full_image,
            "docs_only": not paths,
            "legacy": list(legacy),
            "manager_available": available,
        }


def inspect_range(root: Path, base: str, target: str, issue, trusted: set[str], *, submissions=None) -> dict:
    steps = first_parent_steps(root, base, target)
    if not steps:
        raise ValueError("Empty release interval")
    for result in inspect_history(root, base, steps, issue, trusted, submissions=submissions):
        pass
    if not result["docs_only"] and not result["manager_available"]:
        raise ValueError("Candidate lacks the release manager")
    return result
