#!/usr/bin/env python3
"""Conservative three-way path classifier for QSuite automated releases.

Routing rules (fail-safe whitelist):
- ``non_runtime_whitelist``: files proven not to affect server runtime containers.
- ``server_runtime``: True if ANY changed file is outside ``non_runtime_whitelist``.
- ``cli_binary``: True if ANY changed file touches ``bins/qsuite/**``, ``Cargo.toml``,
  or ``Cargo.lock``.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import subprocess
import sys
from pathlib import Path, PurePosixPath
from typing import Any

NON_RUNTIME_PREFIXES: tuple[str, ...] = (
    "docs/",
    ".github/",
    ".agents/",
    ".githooks/",
    "tools/",
    "reconcile/",
    "examples/",
    "ops/",
    "bins/qsuite/",
)

NON_RUNTIME_EXACT_FILES: frozenset[str] = frozenset(
    {
        "LICENSE",
        "ruff.toml",
        ".cargo/mutants.toml",
        "scripts/qa-check.sh",
        "scripts/classify-ci-changes.py",
        "scripts/init-dev-home.sh",
        "scripts/install-hooks.sh",
        "scripts/deploy-local.sh",
    }
)

CLI_BINARY_EXACT_FILES: frozenset[str] = frozenset(
    {
        "Cargo.toml",
        "Cargo.lock",
    }
)


def normalize_path(raw: str) -> str:
    path = raw.strip().replace("\\", "/")
    while path.startswith("./"):
        path = path[2:]
    return path


def is_non_runtime_path(raw_path: str) -> bool:
    """Return True only when ``raw_path`` matches the conservative non-runtime whitelist."""
    path = normalize_path(raw_path)
    if not path:
        return True
    if path.endswith(".md"):
        return True
    if path in NON_RUNTIME_EXACT_FILES:
        return True
    if path.startswith(NON_RUNTIME_PREFIXES):
        return True
    posix = PurePosixPath(path)
    if posix.parent.as_posix() == "scripts":
        name = posix.name
        if fnmatch.fnmatchcase(name, "check-*.py") or fnmatch.fnmatchcase(
            name, "test_*.py"
        ):
            return True
    return False


def is_cli_binary_path(raw_path: str) -> bool:
    """Return True when ``raw_path`` can change the compiled ``qsuite`` CLI binary."""
    path = normalize_path(raw_path)
    if not path:
        return False
    return path.startswith("bins/qsuite/") or path in CLI_BINARY_EXACT_FILES


def classify_paths(files: list[str]) -> dict[str, Any]:
    """Classify changed repository paths into release routing targets."""
    normalized = [p for f in files if (p := normalize_path(f))]
    # Preserve order while deduplicating.
    unique_paths = list(dict.fromkeys(normalized))

    server_runtime_files: list[str] = []
    cli_binary_files: list[str] = []
    non_runtime_files: list[str] = []

    for path in unique_paths:
        if is_non_runtime_path(path):
            non_runtime_files.append(path)
        else:
            server_runtime_files.append(path)
        if is_cli_binary_path(path):
            cli_binary_files.append(path)

    server_runtime = bool(server_runtime_files)
    cli_binary = bool(cli_binary_files)

    if server_runtime:
        route = "full_release"
    elif cli_binary:
        route = "cli_only"
    else:
        route = "skip"

    return {
        "server_runtime": server_runtime,
        "cli_binary": cli_binary,
        "route": route,
        "total_files": len(unique_paths),
        "server_runtime_files": server_runtime_files,
        "cli_binary_files": cli_binary_files,
        "non_runtime_files": non_runtime_files,
    }


def git_diff_files(repo: Path, base: str, target: str) -> list[str]:
    """Return paths changed between ``base`` and ``target`` in ``repo``.

    Uses ``-c core.quotepath=false`` (prevents octal escaping of non-ASCII paths)
    and ``--no-renames`` (ensures moves from runtime paths into docs still surface
    the original runtime path).
    """
    proc = subprocess.run(
        [
            "git",
            "-c",
            "core.quotepath=false",
            "-C",
            str(repo),
            "diff",
            "--no-renames",
            "--name-only",
            f"{base}..{target}",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or f"exit {proc.returncode}"
        raise RuntimeError(f"git diff --name-only {base}..{target} failed: {detail}")
    return [line for line in proc.stdout.splitlines() if line.strip()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=None, help="Path to git repository")
    parser.add_argument("--base", default=None, help="Base commit SHA or ref")
    parser.add_argument("--target", default=None, help="Target commit SHA or ref")
    parser.add_argument(
        "--files",
        nargs="*",
        default=None,
        help="Explicit list of changed relative file paths",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit compact single-line JSON output",
    )
    args = parser.parse_args(argv)

    using_git = any(x is not None for x in (args.repo, args.base, args.target))
    if args.files is not None and using_git:
        parser.error("--files cannot be combined with --repo/--base/--target")
    if args.files is None and not (args.repo and args.base and args.target):
        parser.error("either --files or all of --repo, --base, --target are required")

    try:
        if args.files is not None:
            changed = list(args.files)
        else:
            changed = git_diff_files(args.repo, args.base, args.target)
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return 1

    result = classify_paths(changed)
    if args.json:
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    else:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
