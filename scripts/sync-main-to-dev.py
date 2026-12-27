#!/usr/bin/env python3
"""Fail-closed, non-force-push main -> dev synchronization helper for GitHub Actions."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

DIVERGED_COMMENT_MARKER = "<!-- qsuite-sync-main-to-dev-diverged -->"
VALID_COMPARE_STATUSES: frozenset[str] = frozenset({"identical", "ahead", "behind", "diverged"})
HEX_SHA_RE = re.compile(r"^(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})$")


class SyncError(RuntimeError):
    """Fail-closed API or repository state error."""


@dataclass(frozen=True)
class ApiResponse:
    status: int
    body: Any
    raw: str


class GitHubApiClient:
    """Minimal stdlib GitHub REST API client that preserves exact HTTP status codes."""

    def __init__(
        self,
        *,
        token: str,
        api_base: str = "https://api.github.com",
        timeout_secs: float = 30.0,
    ) -> None:
        if not token.strip():
            raise SyncError("GH_TOKEN / GITHUB_TOKEN is required")
        self.token = token.strip()
        self.api_base = api_base.rstrip("/")
        self.timeout_secs = timeout_secs

    def request(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> ApiResponse:
        url = f"{self.api_base}/{path.lstrip('/')}"
        data: bytes | None = None
        headers = {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {self.token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "qsuite-sync-main-to-dev",
        }
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_secs) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                status = int(resp.status)
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            status = int(exc.code)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise SyncError(f"GitHub API {method} {path} network error: {exc}") from exc

        parsed: Any = None
        if raw.strip():
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                parsed = None
        return ApiResponse(status=status, body=parsed, raw=raw)


def _require_status(resp: ApiResponse, expected: tuple[int, ...], context: str) -> Any:
    if resp.status not in expected:
        detail = ""
        if isinstance(resp.body, dict) and resp.body.get("message"):
            detail = f": {resp.body['message']}"
        elif resp.raw.strip():
            detail = f": {resp.raw.strip()[:200]}"
        raise SyncError(f"{context} failed with HTTP {resp.status}{detail}")
    if not isinstance(resp.body, (dict, list)):
        raise SyncError(f"{context} returned HTTP {resp.status} with non-JSON body")
    return resp.body


def _require_dict(value: Any, context: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise SyncError(f"{context} expected JSON object, got {type(value).__name__}")
    return value


def _require_list(value: Any, context: str) -> list[Any]:
    if not isinstance(value, list):
        raise SyncError(f"{context} expected JSON array, got {type(value).__name__}")
    return value


def _require_int(obj: dict[str, Any], key: str, context: str, *, min_value: int = 0) -> int:
    if key not in obj:
        raise SyncError(f"{context} missing required integer field '{key}'")
    val = obj[key]
    if isinstance(val, bool) or not isinstance(val, int):
        raise SyncError(f"{context} field '{key}' must be an integer, got {type(val).__name__}")
    if val < min_value:
        raise SyncError(f"{context} field '{key}' must be >= {min_value}, got {val}")
    return val


def _require_str(
    obj: dict[str, Any],
    key: str,
    context: str,
    *,
    allow_empty: bool = False,
) -> str:
    if key not in obj:
        raise SyncError(f"{context} missing required string field '{key}'")
    val = obj[key]
    if not isinstance(val, str):
        raise SyncError(f"{context} field '{key}' must be a string, got {type(val).__name__}")
    if not allow_empty and not val.strip():
        raise SyncError(f"{context} field '{key}' must be non-empty")
    return val


def _require_sha(obj: dict[str, Any], key: str, context: str) -> str:
    sha = _require_str(obj, key, context)
    if not HEX_SHA_RE.match(sha):
        raise SyncError(f"{context} field '{key}' is not a valid git SHA: {sha!r}")
    return sha


def _require_ref_sha(payload: Any, context: str) -> str:
    obj = _require_dict(payload, context)
    if "object" not in obj:
        raise SyncError(f"{context} missing required field 'object'")
    git_obj = _require_dict(obj["object"], f"{context}.object")
    return _require_sha(git_obj, "sha", f"{context}.object")


def _require_404_json(resp: ApiResponse, context: str) -> None:
    if not isinstance(resp.body, dict) or not isinstance(resp.body.get("message"), str):
        raise SyncError(
            f"{context} returned HTTP 404 without a GitHub JSON error object (refusing to treat as missing resource)"
        )


def _validate_compare_payload(
    payload: Any,
    context: str,
    *,
    require_files_and_commits: bool,
) -> tuple[str, int, int, list[dict[str, Any]], list[dict[str, Any]]]:
    data = _require_dict(payload, context)
    status = _require_str(data, "status", context)
    if status not in VALID_COMPARE_STATUSES:
        raise SyncError(f"{context} has invalid status {status!r}")
    ahead_by = _require_int(data, "ahead_by", context, min_value=0)
    behind_by = _require_int(data, "behind_by", context, min_value=0)

    if ahead_by == 0 and status in ("ahead", "diverged"):
        raise SyncError(f"{context} inconsistent compare state: status={status!r}, ahead_by=0")
    if ahead_by > 0 and status in ("identical", "behind"):
        raise SyncError(
            f"{context} inconsistent compare state: status={status!r}, ahead_by={ahead_by}"
        )
    if behind_by == 0 and status in ("behind", "diverged"):
        raise SyncError(f"{context} inconsistent compare state: status={status!r}, behind_by=0")
    if behind_by > 0 and status in ("identical", "ahead"):
        raise SyncError(
            f"{context} inconsistent compare state: status={status!r}, behind_by={behind_by}"
        )

    files_out: list[dict[str, Any]] = []
    commits_out: list[dict[str, Any]] = []
    if require_files_and_commits:
        if "files" not in data:
            raise SyncError(f"{context} missing required array field 'files'")
        raw_files = _require_list(data["files"], f"{context}.files")
        for idx, item in enumerate(raw_files):
            file_obj = _require_dict(item, f"{context}.files[{idx}]")
            _require_str(file_obj, "filename", f"{context}.files[{idx}]")
            files_out.append(file_obj)

        if "commits" not in data:
            raise SyncError(f"{context} missing required array field 'commits'")
        raw_commits = _require_list(data["commits"], f"{context}.commits")
        for idx, item in enumerate(raw_commits):
            commit_item = _require_dict(item, f"{context}.commits[{idx}]")
            _require_sha(commit_item, "sha", f"{context}.commits[{idx}]")
            if "commit" not in commit_item:
                raise SyncError(f"{context}.commits[{idx}] missing required field 'commit'")
            commit_meta = _require_dict(commit_item["commit"], f"{context}.commits[{idx}].commit")
            _require_str(
                commit_meta,
                "message",
                f"{context}.commits[{idx}].commit",
                allow_empty=True,
            )
            commits_out.append(commit_item)

        if ahead_by > 0 and not commits_out:
            raise SyncError(
                f"{context} inconsistent compare state: ahead_by={ahead_by} but commits is empty"
            )

    return status, ahead_by, behind_by, files_out, commits_out


def _build_pr_body(
    *,
    ahead_by: int,
    files: list[dict[str, Any]],
    commits: list[dict[str, Any]],
    source_branch: str,
    target_branch: str,
    head_sha: str,
) -> str:
    lines = [
        f"Automated sync PR to back-merge `{source_branch}` (`{head_sha[:12]}`) into `{target_branch}`.",
        "",
        f"- Commits ahead on `{source_branch}`: **{ahead_by}**",
        f"- Changed files vs `{target_branch}`: **{len(files)}**",
        "",
        "### Commits",
    ]
    for item in commits[:20]:
        csha = str(item["sha"])[:12]
        msg_lines = str(item["commit"]["message"]).splitlines()
        summary = msg_lines[0] if msg_lines else ""
        lines.append(f"- `{csha}` {summary}")
    if len(commits) > 20:
        lines.append(f"- ... and {len(commits) - 20} more commit(s)")
    return "\n".join(lines)


def _find_open_sync_pr(
    client: GitHubApiClient,
    *,
    repository: str,
    sync_branch: str,
    target_branch: str,
) -> int | None:
    owner = repository.split("/", 1)[0]
    query = urllib.parse.urlencode(
        {
            "state": "open",
            "head": f"{owner}:{sync_branch}",
            "base": target_branch,
        }
    )
    resp = client.request("GET", f"repos/{repository}/pulls?{query}")
    pulls = _require_list(_require_status(resp, (200,), "List open sync PRs"), "List open sync PRs")
    if not pulls:
        return None
    pr_obj = _require_dict(pulls[0], "List open sync PRs[0]")
    return _require_int(pr_obj, "number", "List open sync PRs[0]", min_value=1)


def _upsert_diverged_comment(
    client: GitHubApiClient,
    *,
    repository: str,
    pr_number: int,
    sync_branch: str,
    source_branch: str,
    existing_sha: str,
    head_sha: str,
    behind_by: int,
) -> None:
    resp = client.request("GET", f"repos/{repository}/issues/{pr_number}/comments")
    comments = _require_list(
        _require_status(resp, (200,), f"List comments on PR #{pr_number}"),
        f"List comments on PR #{pr_number}",
    )

    existing_comment_id: int | None = None
    for idx, raw_comment in enumerate(comments):
        comment = _require_dict(raw_comment, f"PR #{pr_number} comment[{idx}]")
        cid = _require_int(comment, "id", f"PR #{pr_number} comment[{idx}]", min_value=1)
        body = _require_str(
            comment,
            "body",
            f"PR #{pr_number} comment[{idx}]",
            allow_empty=True,
        )
        if DIVERGED_COMMENT_MARKER in body:
            existing_comment_id = cid
            break

    body_text = "\n".join(
        [
            DIVERGED_COMMENT_MARKER,
            f"### Sync Paused: Manual Intervention Required (`{sync_branch}` diverged)",
            "",
            f"`{source_branch}` advanced to `{head_sha[:12]}`, while `{sync_branch}` (`{existing_sha[:12]}`) "
            f"contains **{behind_by}** commit(s) not present on `{source_branch}` (such as manual conflict resolution).",
            "",
            "Automatic force-push was **refused** to avoid overwriting commits on the sync branch. "
            f"Please merge or rebase `origin/{source_branch}` into `{sync_branch}` manually and push.",
        ]
    )

    if existing_comment_id is not None:
        patch = client.request(
            "PATCH",
            f"repos/{repository}/issues/comments/{existing_comment_id}",
            {"body": body_text},
        )
        updated = _require_dict(
            _require_status(patch, (200,), f"Update diverged warning comment #{existing_comment_id}"),
            f"Update diverged warning comment #{existing_comment_id}",
        )
        _require_int(updated, "id", f"Update diverged warning comment #{existing_comment_id}", min_value=1)
    else:
        post = client.request(
            "POST",
            f"repos/{repository}/issues/{pr_number}/comments",
            {"body": body_text},
        )
        created = _require_dict(
            _require_status(post, (201,), f"Post diverged warning comment on PR #{pr_number}"),
            f"Post diverged warning comment on PR #{pr_number}",
        )
        _require_int(created, "id", f"Post diverged warning comment on PR #{pr_number}", min_value=1)


def sync_main_to_dev(
    client: GitHubApiClient,
    *,
    repository: str,
    source_branch: str = "main",
    target_branch: str = "dev",
    sync_branch: str = "chore/sync-main-to-dev",
) -> tuple[int, str]:
    """Run one idempotent, fail-closed sync check.

    Returns ``(exit_code, message)``:
    - ``0``: target branch absent (explicit GitHub JSON 404), already up to date, or synced cleanly.
    - ``2``: sync branch diverged (contains commits not in ``source_branch``); force-push refused.
    - Raises ``SyncError`` (mapped to exit code ``1`` in ``main``) on any API/HTTP/schema failure.
    """
    branch_resp = client.request("GET", f"repos/{repository}/branches/{target_branch}")
    if branch_resp.status == 404:
        _require_404_json(branch_resp, f"Check target branch '{target_branch}'")
        return 0, f"Target branch '{target_branch}' does not exist (HTTP 404); skipping sync."
    branch_obj = _require_dict(
        _require_status(branch_resp, (200,), f"Check target branch '{target_branch}'"),
        f"Check target branch '{target_branch}'",
    )
    found_name = _require_str(branch_obj, "name", f"Check target branch '{target_branch}'")
    if found_name != target_branch:
        raise SyncError(
            f"Check target branch expected name {target_branch!r}, got {found_name!r}"
        )

    cmp_resp = client.request(
        "GET", f"repos/{repository}/compare/{target_branch}...{source_branch}"
    )
    compare_raw = _require_status(
        cmp_resp, (200,), f"Compare {target_branch}...{source_branch}"
    )
    _cmp_status, ahead_by, _behind_by, files, commits = _validate_compare_payload(
        compare_raw,
        f"Compare {target_branch}...{source_branch}",
        require_files_and_commits=True,
    )
    if ahead_by == 0 or len(files) == 0:
        return (
            0,
            f"No unmerged content changes from {source_branch} into {target_branch} "
            f"(ahead_by={ahead_by}, files={len(files)}); exiting quietly.",
        )

    head_sha = str(commits[-1]["sha"])
    short_sha = head_sha[:12]

    ref_resp = client.request("GET", f"repos/{repository}/git/ref/heads/{sync_branch}")
    if ref_resp.status == 404:
        _require_404_json(ref_resp, f"Inspect branch refs/heads/{sync_branch}")
        create_ref = client.request(
            "POST",
            f"repos/{repository}/git/refs",
            {"ref": f"refs/heads/{sync_branch}", "sha": head_sha},
        )
        created_sha = _require_ref_sha(
            _require_status(create_ref, (201,), f"Create branch {sync_branch}"),
            f"Create branch {sync_branch}",
        )
        if created_sha != head_sha:
            raise SyncError(
                f"Create branch {sync_branch} returned sha {created_sha!r}, expected {head_sha!r}"
            )
    else:
        existing_sha = _require_ref_sha(
            _require_status(ref_resp, (200,), f"Inspect branch refs/heads/{sync_branch}"),
            f"Inspect branch refs/heads/{sync_branch}",
        )

        if existing_sha != head_sha:
            ancestry_ctx = f"Check ancestry {sync_branch} ({existing_sha[:12]})...{source_branch} ({short_sha})"
            ancestry_resp = client.request(
                "GET", f"repos/{repository}/compare/{existing_sha}...{head_sha}"
            )
            ancestry_raw = _require_status(ancestry_resp, (200,), ancestry_ctx)
            status, _anc_ahead, behind_by, _, _ = _validate_compare_payload(
                ancestry_raw,
                ancestry_ctx,
                require_files_and_commits=False,
            )
            if status != "ahead" or behind_by != 0:
                existing_pr = _find_open_sync_pr(
                    client,
                    repository=repository,
                    sync_branch=sync_branch,
                    target_branch=target_branch,
                )
                if existing_pr is not None:
                    _upsert_diverged_comment(
                        client,
                        repository=repository,
                        pr_number=existing_pr,
                        sync_branch=sync_branch,
                        source_branch=source_branch,
                        existing_sha=existing_sha,
                        head_sha=head_sha,
                        behind_by=behind_by,
                    )
                return (
                    2,
                    f"Refusing to force-push '{sync_branch}' ({existing_sha[:12]}): "
                    f"branch diverged from '{source_branch}' ({short_sha}) "
                    f"(status={status!r}, behind_by={behind_by}); manual resolution required.",
                )

            patch_ref = client.request(
                "PATCH",
                f"repos/{repository}/git/refs/heads/{sync_branch}",
                {"sha": head_sha, "force": False},
            )
            patched_sha = _require_ref_sha(
                _require_status(
                    patch_ref, (200,), f"Fast-forward branch {sync_branch} to {short_sha}"
                ),
                f"Fast-forward branch {sync_branch}",
            )
            if patched_sha != head_sha:
                raise SyncError(
                    f"Fast-forward branch {sync_branch} returned sha {patched_sha!r}, expected {head_sha!r}"
                )

    pr_title = f"chore: sync {source_branch} into {target_branch} ({short_sha})"
    pr_body = _build_pr_body(
        ahead_by=ahead_by,
        files=files,
        commits=commits,
        source_branch=source_branch,
        target_branch=target_branch,
        head_sha=head_sha,
    )
    existing_pr = _find_open_sync_pr(
        client,
        repository=repository,
        sync_branch=sync_branch,
        target_branch=target_branch,
    )
    if existing_pr is not None:
        update_pr = client.request(
            "PATCH",
            f"repos/{repository}/pulls/{existing_pr}",
            {"title": pr_title, "body": pr_body},
        )
        updated_pr = _require_dict(
            _require_status(update_pr, (200,), f"Update sync PR #{existing_pr}"),
            f"Update sync PR #{existing_pr}",
        )
        _require_int(updated_pr, "number", f"Update sync PR #{existing_pr}", min_value=1)
        return 0, f"Updated existing sync PR #{existing_pr} to {short_sha}."

    create_pr = client.request(
        "POST",
        f"repos/{repository}/pulls",
        {
            "title": pr_title,
            "head": sync_branch,
            "base": target_branch,
            "body": pr_body,
        },
    )
    created = _require_dict(
        _require_status(create_pr, (201,), "Create sync PR"),
        "Create sync PR",
    )
    _require_int(created, "number", "Create sync PR", min_value=1)
    html_url = _require_str(created, "html_url", "Create sync PR")
    return 0, f"Created sync PR: {html_url}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repository",
        default=os.environ.get("GITHUB_REPOSITORY", ""),
        help="GitHub repository in owner/name form",
    )
    parser.add_argument("--source-branch", default="main")
    parser.add_argument("--target-branch", default="dev")
    parser.add_argument("--sync-branch", default="chore/sync-main-to-dev")
    parser.add_argument(
        "--api-base",
        default=os.environ.get("GITHUB_API_URL", "https://api.github.com"),
    )
    args = parser.parse_args(argv)

    if not args.repository or "/" not in args.repository:
        print(
            "ERROR: --repository (or GITHUB_REPOSITORY) must be set to owner/repo",
            file=sys.stderr,
        )
        return 1

    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN") or ""
    try:
        client = GitHubApiClient(token=token, api_base=args.api_base)
        rc, message = sync_main_to_dev(
            client,
            repository=args.repository,
            source_branch=args.source_branch,
            target_branch=args.target_branch,
            sync_branch=args.sync_branch,
        )
    except SyncError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    stream = sys.stderr if rc != 0 else sys.stdout
    print(message, file=stream)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
