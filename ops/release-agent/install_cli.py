#!/usr/bin/env python3
"""Cross-platform (macOS / Linux) atomic installer for the ``qsuite`` CLI.

Guarantees:
1. Exclusive ``fcntl.flock`` lock on ``<worktree>.lock`` prevents concurrent builds.
2. Idempotent pre-check: skips build if ``<target-bin> version --json`` already reports
   ``short_sha == commit[:12]``.
3. Isolated detached git worktree: never touches active developer working trees.
4. Atomic replacement: copies to sibling ``.qsuite.new.<pid>``, runs pre-replace smoke
   test asserting ``short_sha == commit[:12]``, then ``os.replace()``. Any failure cleans
   up the temp file and leaves the existing binary completely intact.
5. Detects ``PATH`` shadowing when ``shutil.which("qsuite")`` resolves elsewhere.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import shutil
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

MANAGED_WORKTREE_MARKER = ".qsuite-cli-managed-worktree"


@contextmanager
def exclusive_lock(lock_path: Path) -> Iterator[None]:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def _offline_version_env() -> dict[str, str]:
    env = os.environ.copy()
    for key in ("QSUITE_PROFILE", "QSUITE_URL", "QSUITE_TOKEN", "QSUITE_STUDY"):
        env.pop(key, None)
    env["QSUITE_CLIENT_CONFIG"] = "/nonexistent/qsuite-version-probe.toml"
    return env


def probe_binary_version(binary_path: Path, timeout: float = 10.0) -> dict[str, Any] | None:
    """Run ``<binary> version --json`` offline and return parsed JSON, or None on failure."""
    if not binary_path.is_file() or not os.access(binary_path, os.X_OK):
        return None
    try:
        proc = subprocess.run(
            [str(binary_path), "version", "--json"],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=_offline_version_env(),
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    try:
        doc = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return None
    return doc if isinstance(doc, dict) else None


def check_path_shadow(target_bin: Path, which_fn=shutil.which) -> str | None:
    """Return a warning message if ``qsuite`` on PATH does not resolve to ``target_bin``."""
    found = which_fn("qsuite")
    target_resolved = target_bin.resolve()
    if found is None:
        return (
            f"qsuite not found on PATH; add {target_bin.parent} to PATH "
            f"to invoke {target_bin}"
        )
    found_resolved = Path(found).resolve()
    if found_resolved != target_resolved:
        return (
            f"PATH shadow detected: `qsuite` resolves to {found} "
            f"(instead of installed {target_bin}); remove the shadowed binary or reorder PATH"
        )
    return None


def _run_cmd(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    runner=subprocess.run,
) -> subprocess.CompletedProcess[str]:
    proc = runner(
        cmd,
        cwd=str(cwd) if cwd is not None else None,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or f"exit {proc.returncode}"
        raise RuntimeError(f"command failed ({' '.join(cmd)}): {detail}")
    return proc


def _assert_safe_managed_worktree(
    repo: Path,
    worktree: Path,
    *,
    runner=subprocess.run,
) -> None:
    """Refuse to overwrite the main repo or any active/unmanaged developer worktree."""
    if worktree.resolve() == repo.resolve():
        raise RuntimeError(
            f"refusing to use main repository {repo} as detached CLI build worktree"
        )
    if not worktree.exists():
        return
    git_marker = worktree / ".git"
    if git_marker.is_dir():
        raise RuntimeError(
            f"refusing to mutate primary git clone at {worktree} (.git is a directory, not a linked worktree)"
        )
    if not (worktree / MANAGED_WORKTREE_MARKER).is_file():
        raise RuntimeError(
            f"refusing to touch unmanaged worktree {worktree} (missing {MANAGED_WORKTREE_MARKER})"
        )
    if git_marker.is_file():
        sym = runner(
            ["git", "-C", str(worktree), "symbolic-ref", "-q", "HEAD"],
            capture_output=True,
            text=True,
            check=False,
        )
        if sym.returncode == 0 and sym.stdout.strip():
            raise RuntimeError(
                f"refusing to detach worktree {worktree} currently on active branch {sym.stdout.strip()!r}"
            )
        status = runner(
            ["git", "-C", str(worktree), "status", "--porcelain"],
            capture_output=True,
            text=True,
            check=False,
        )
        if status.returncode == 0:
            dirty = [
                ln
                for ln in status.stdout.splitlines()
                if ln.strip() and ln.strip() != f"?? {MANAGED_WORKTREE_MARKER}"
            ]
            if dirty:
                raise RuntimeError(
                    f"refusing to checkout in dirty worktree {worktree}: {dirty[:3]}"
                )


def _sync_detached_worktree(
    repo: Path,
    worktree: Path,
    commit: str,
    *,
    runner=subprocess.run,
) -> None:
    _assert_safe_managed_worktree(repo, worktree, runner=runner)
    git_marker = worktree / ".git"
    if git_marker.exists():
        _run_cmd(["git", "-C", str(worktree), "fetch", "origin", "main"], runner=runner)
        # Ensure target commit is available even if not currently tip of origin/main.
        check_proc = runner(
            ["git", "-C", str(worktree), "cat-file", "-e", f"{commit}^{{commit}}"],
            capture_output=True,
            text=True,
            check=False,
        )
        if check_proc.returncode != 0:
            _run_cmd(
                ["git", "-C", str(worktree), "fetch", "origin", commit], runner=runner
            )
        _run_cmd(
            ["git", "-C", str(worktree), "checkout", "--detach", commit], runner=runner
        )
    else:
        _run_cmd(["git", "-C", str(repo), "fetch", "origin", "main"], runner=runner)
        check_proc = runner(
            ["git", "-C", str(repo), "cat-file", "-e", f"{commit}^{{commit}}"],
            capture_output=True,
            text=True,
            check=False,
        )
        if check_proc.returncode != 0:
            _run_cmd(["git", "-C", str(repo), "fetch", "origin", commit], runner=runner)
        worktree.parent.mkdir(parents=True, exist_ok=True)
        _run_cmd(
            ["git", "-C", str(repo), "worktree", "add", "--detach", str(worktree), commit],
            runner=runner,
        )
        (worktree / MANAGED_WORKTREE_MARKER).write_text(
            json.dumps({"managed_by": "install_cli.py", "repo": str(repo.resolve())})
            + "\n",
            encoding="utf-8",
        )


def install_cli(
    *,
    repo: Path,
    worktree: Path,
    commit: str,
    target_bin: Path,
    runner=subprocess.run,
    which_fn=shutil.which,
) -> dict[str, Any]:
    """Build and atomically install ``qsuite`` at ``commit`` into ``target_bin``."""
    commit = commit.strip()
    if len(commit) < 12 or not all(c in "0123456789abcdefABCDEF" for c in commit):
        raise ValueError(f"commit must be a hex SHA of at least 12 chars, got: {commit!r}")
    expected_short = commit[:12].lower()

    lock_path = Path(f"{worktree}.lock")
    with exclusive_lock(lock_path):
        # 1. Idempotent pre-check on currently installed binary.
        existing = probe_binary_version(target_bin)
        if (
            existing is not None
            and str(existing.get("short_sha") or "").lower() == expected_short
        ):
            return {
                "status": "up_to_date",
                "commit": commit,
                "short_sha": expected_short,
                "target_bin": str(target_bin),
                "installed_version": existing,
                "path_shadow_warning": check_path_shadow(target_bin, which_fn=which_fn),
            }

        # 2. Prepare isolated detached worktree at target commit.
        _sync_detached_worktree(repo, worktree, commit, runner=runner)

        # 3. Compile release binary with explicit QSUITE_GIT_SHA.
        target_dir = worktree / "target"
        build_env = os.environ.copy()
        build_env["QSUITE_GIT_SHA"] = commit
        build_env.pop("QSUITE_BUILD_ID", None)
        build_env["CARGO_TARGET_DIR"] = str(target_dir)
        build_env["CARGO_BUILD_BUILD_DIR"] = str(target_dir)
        _run_cmd(
            ["cargo", "build", "--release", "--locked", "--bin", "qsuite"],
            cwd=worktree,
            env=build_env,
            runner=runner,
        )

        built_bin = target_dir / "release" / "qsuite"
        if not built_bin.is_file():
            raise RuntimeError(f"built qsuite binary not found at {built_bin}")

        # 4. Copy to sibling temp file, smoke-test version --json, then os.replace().
        target_bin.parent.mkdir(parents=True, exist_ok=True)
        tmp_bin = target_bin.parent / f".qsuite.new.{os.getpid()}"
        try:
            shutil.copy2(built_bin, tmp_bin)
            os.chmod(tmp_bin, 0o755)
            verified = probe_binary_version(tmp_bin)
            if verified is None:
                raise RuntimeError(
                    f"smoke check failed: {tmp_bin} version --json did not return valid JSON"
                )
            actual_short = str(verified.get("short_sha") or "").lower()
            if actual_short != expected_short:
                raise RuntimeError(
                    f"smoke check short_sha mismatch: expected={expected_short!r}, "
                    f"actual={actual_short!r}"
                )
            os.replace(tmp_bin, target_bin)
        except Exception:
            try:
                tmp_bin.unlink(missing_ok=True)
            except OSError:
                pass
            raise

        return {
            "status": "installed",
            "commit": commit,
            "short_sha": expected_short,
            "target_bin": str(target_bin),
            "installed_version": verified,
            "path_shadow_warning": check_path_shadow(target_bin, which_fn=which_fn),
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True, help="Main git repo path")
    parser.add_argument(
        "--worktree",
        type=Path,
        required=True,
        help="Dedicated detached worktree path for CLI builds",
    )
    parser.add_argument("--commit", required=True, help="Target commit SHA")
    parser.add_argument(
        "--target-bin",
        type=Path,
        required=True,
        help="Destination path for installed qsuite binary",
    )
    parser.add_argument("--json", action="store_true", help="Emit compact JSON output")
    args = parser.parse_args(argv)

    try:
        result = install_cli(
            repo=args.repo,
            worktree=args.worktree,
            commit=args.commit,
            target_bin=args.target_bin,
        )
    except Exception as exc:
        err_payload = {
            "status": "failed",
            "commit": args.commit,
            "target_bin": str(args.target_bin),
            "error": str(exc),
        }
        if args.json:
            print(json.dumps(err_payload, ensure_ascii=False, separators=(",", ":")))
        else:
            print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    else:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
