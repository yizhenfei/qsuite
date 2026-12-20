import json
import os
import re
import subprocess


class PromotionError(RuntimeError):
    pass


def git(*args):
    env = dict(os.environ, SKIP_DEPLOY="1") if args and args[0] == "push" else None
    result = subprocess.run(["git", *args], text=True, capture_output=True, check=False, timeout=60, env=env)
    if result.returncode:
        raise PromotionError(result.stderr.strip() or result.stdout.strip())
    return result.stdout.strip()


def full(ref):
    return git("rev-parse", "--verify", "--end-of-options", ref + "^{commit}")


def branch_tip(branch):
    if branch in ("main", "master") or not branch or branch.startswith("-") or any(c in branch for c in "<>"):
        raise PromotionError("An independent RD branch is required")
    git("check-ref-format", "refs/heads/" + branch)
    lines = git("ls-remote", "--exit-code", "origin", "refs/heads/" + branch).splitlines()
    if len(lines) != 1:
        raise PromotionError("RD branch is missing or ambiguous")
    return lines[0].split()[0]


def fetch():
    git("fetch", "--no-tags", "origin", "+refs/heads/main:refs/remotes/origin/main")
    return full("refs/remotes/origin/main")


def source(branch, target):
    expected = branch_tip(branch)
    git("fetch", "--no-tags", "origin", "refs/heads/" + branch)
    if full(target) != target or expected != target or full("FETCH_HEAD") != target:
        raise PromotionError("RD submission no longer matches its remote branch")


def tree(base, target):
    return git("merge-tree", "--write-tree", base, target).splitlines()[0]


def require_unmerged(target, base):
    result = subprocess.run(["git", "merge-base", "--is-ancestor", target, base], check=False)
    if result.returncode != 1:
        raise PromotionError("RD changes are already on main or cannot be verified")


def prepare(number, branch, target):
    if git("status", "--porcelain"):
        raise PromotionError("QA preparation requires a clean isolated worktree")
    symbolic = subprocess.run(
        ["git", "symbolic-ref", "--quiet", "--short", "HEAD"], text=True, capture_output=True, check=False
    )
    if symbolic.stdout.strip() in ("main", "master"):
        raise PromotionError("Use an independent QA worktree, never the main development branch")
    source(branch, target)
    base = fetch()
    require_unmerged(target, base)
    merged = git(
        "commit-tree",
        tree(base, target),
        "-p",
        base,
        "-p",
        target,
        "-m",
        f"QA integration for #{number}\n\nQSuite-QA: #{number}",
    )
    git("checkout", "--detach", merged)
    return merged


def validate(number, branch, target, tested, allow_published=False):
    current = fetch()
    included = (
        subprocess.run(
            ["git", "merge-base", "--is-ancestor", tested, current],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ).returncode
        == 0
    )
    recovering = allow_published and included
    if not recovering:
        source(branch, target)
    if full(tested) != tested or (
        not recovering and (full("HEAD") != tested or git("status", "--porcelain"))
    ):
        raise PromotionError("Verification must name the clean exact tested HEAD")
    parents = git("show", "-s", "--format=%P", tested).split()
    if len(parents) != 2 or parents[1] != target:
        raise PromotionError("Tested commit must merge main first and the exact RD commit second")
    base = parents[0]
    if git("show", "-s", "--format=%T", tested) != tree(base, target):
        raise PromotionError("Tested merge differs from the conflict-free integration tree")
    markers = re.findall(r"^QSuite-QA: #(\d+)$", git("show", "-s", "--format=%B", tested), re.MULTILINE)
    if markers != [str(number)]:
        raise PromotionError("Missing or ambiguous QA merge provenance")
    current = fetch()
    if current != base:
        published = (
            subprocess.run(["git", "merge-base", "--is-ancestor", tested, current], check=False).returncode
            == 0
        )
        if not allow_published or not published:
            raise PromotionError("Main changed after testing; prepare and verify a new integration")
    return base


def publish(number, branch, target, tested, *, before_push=None):
    base = validate(number, branch, target, tested, allow_published=True)
    current = fetch()
    if current == base:
        if branch_tip(branch) != target:
            raise PromotionError("Source branch changed before promotion")
        if before_push:
            before_push()
        git("push", "origin", tested + ":refs/heads/main")
    if not published(tested):
        raise PromotionError("Verified commit not on main first-parent history")
    return base


def remote_identity(repo):
    from urllib.parse import urlsplit

    def canonical(value):
        value = value.rstrip("/")
        if "://" in value:
            parsed = urlsplit(value)
            if parsed.scheme == "file":
                return ("local", os.path.realpath(parsed.path))
            return (parsed.hostname, parsed.path.removesuffix(".git").strip("/"))
        match = re.fullmatch(r"(?:[^/@]+@)?([^/:]+):(.+)", value)
        if match:
            return (match[1], match[2].removesuffix(".git").strip("/"))
        return ("local", os.path.realpath(value))

    urls = git("remote", "get-url", "--all", "origin").splitlines()
    push_urls = git("remote", "get-url", "--push", "--all", "origin").splitlines()
    if len(urls) != 1 or len(push_urls) != 1 or canonical(urls[0]) != canonical(push_urls[0]):
        raise PromotionError("origin fetch and push destinations must refer to the same repository")
    result = subprocess.run(
        ["gh", "repo", "view", "--json", "nameWithOwner"],
        text=True,
        capture_output=True,
        check=True,
        timeout=30,
    )
    actual = json.loads(result.stdout).get("nameWithOwner", "")
    if actual.lower() != repo.lower():
        raise PromotionError("origin and the issue repository differ")
    destination = canonical(push_urls[0])
    if destination[0] != "local" and (
        destination[0] != "github.com" or destination[1].lower() != repo.lower()
    ):
        raise PromotionError("origin push destination differs from the issue repository")


def published(tested):
    current = fetch()
    return tested in git("rev-list", "--first-parent", current).splitlines()


def invalidate_report(repo, number, revision, report, post_comment, dry_run):
    if report[0] != "verify-pass" or published(report[1]):
        return False
    if not dry_run:
        post_comment(
            repo,
            number,
            f"qa-invalidated qa={revision} commit={report[1]}",
            "Unpublished integration discarded. The next QA must prepare and test again.",
        )
    return True
