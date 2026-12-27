#!/usr/bin/env python3
"""Conservatively classify changed files for path-aware PR CI routing."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

NON_RUST_SAFE_EXACT_FILES: frozenset[str] = frozenset(
    {
        ".github/workflows/nightly.yml",
        ".github/workflows/sync-main-to-dev.yml",
        ".cargo/mutants.toml",
        "ruff.toml",
        "scripts/sync-main-to-dev.py",
        "scripts/test_sync_main_to_dev.py",
        "scripts/check-pr-risk.py",
        "scripts/test_pr_risk.py",
        "scripts/check-shell.py",
        "scripts/test_shell_guards.py",
        "scripts/deploy-prod.sh",
        "scripts/deploy_prod_helper.py",
        "scripts/deploy-local.sh",
        "scripts/test_deploy_guards.py",
        "scripts/init-dev-home.sh",
        "scripts/install-hooks.sh",
        "scripts/test_hooks.py",
    }
)

CI_META_FILES: frozenset[str] = frozenset(
    {
        "scripts/qa-check.sh",
        "scripts/classify-ci-changes.py",
        "scripts/test_ci_changes.py",
        ".github/workflows/ci.yml",
    }
)

QUANT_CRATE_PREFIXES: tuple[str, ...] = (
    "crates/qsuite-core/",
    "crates/qsuite-factor/",
    "crates/qsuite-eval/",
    "crates/qsuite-backtest/",
    "crates/qsuite-combine/",
)


def _normalize_path(raw: str) -> str:
    path = raw.strip()
    while path.startswith("./"):
        path = path[2:]
    return path


def is_doc_path(path: str) -> bool:
    """Return True if path is documentation or an issue template."""
    return (
        path.startswith("docs/")
        or path.endswith(".md")
        or path == "LICENSE"
        or path.startswith(".github/ISSUE_TEMPLATE/")
    )


def is_non_rust_safe_path(path: str) -> bool:
    """Return True only when path is proven unable to affect Rust builds or tests.

    NOTE: ``web/src/api/types.ts`` is intentionally excluded because
    ``crates/qsuite-jobs/src/manager/control.rs`` has a Rust unit test that
    reads it to guard API contract drift.
    """
    if is_doc_path(path):
        return True
    if path.startswith("web/") and path != "web/src/api/types.ts":
        return True
    if path.startswith(("tools/", ".agents/", ".githooks/")):
        return True
    return path in NON_RUST_SAFE_EXACT_FILES


def needs_web(path: str) -> bool:
    """Return True when path can affect the Web console or HTTP/API contract."""
    return (
        path.startswith("web/")
        or path in CI_META_FILES
        or path == "bins/qsuited/src/http.rs"
        or path.startswith("bins/qsuited/src/http/")
        or path == "crates/qsuite-jobs/src/manager/control.rs"
        or path.startswith("crates/qsuite-worker-proto/")
    )


def needs_reconcile(path: str) -> bool:
    """Return True when path can affect Python reconcile or core quant crates."""
    return (
        path.startswith("tools/")
        or path.startswith("reconcile/")
        or path in CI_META_FILES
        or path.startswith(QUANT_CRATE_PREFIXES)
    )


def classify_changes(
    files: list[str], event_name: str = "pull_request"
) -> dict[str, Any]:
    """Classify changed files into CI routing flags (fail-closed)."""
    if event_name != "pull_request":
        return {
            "docs_only": False,
            "run_rust": True,
            "run_web": True,
            "run_reconcile": True,
            "reason": f"non-PR event ({event_name})",
        }

    paths = [norm for f in files if (norm := _normalize_path(f))]
    if not paths:
        return {
            "docs_only": False,
            "run_rust": True,
            "run_web": True,
            "run_reconcile": True,
            "reason": "no changed files returned",
        }

    if all(is_doc_path(p) for p in paths):
        return {
            "docs_only": True,
            "run_rust": False,
            "run_web": False,
            "run_reconcile": False,
            "reason": "docs-only changes",
        }

    run_rust = not all(is_non_rust_safe_path(p) for p in paths)
    run_web = any(needs_web(p) for p in paths)
    run_reconcile = any(needs_reconcile(p) for p in paths)

    active = [
        name
        for name, enabled in (
            ("rust", run_rust),
            ("web", run_web),
            ("reconcile", run_reconcile),
        )
        if enabled
    ]
    reason = f"active suites: {', '.join(active)}" if active else "static-only changes"
    return {
        "docs_only": False,
        "run_rust": run_rust,
        "run_web": run_web,
        "run_reconcile": run_reconcile,
        "reason": reason,
    }


def _bool_str(value: bool) -> str:
    return "true" if value else "false"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event", default="pull_request", help="GitHub event name")
    parser.add_argument(
        "--files-file",
        default="-",
        help="Path to newline-separated changed file list, or '-' for stdin",
    )
    parser.add_argument(
        "--github-output",
        default=None,
        help="Optional GITHUB_OUTPUT file to append routing flags to",
    )
    args = parser.parse_args(argv)

    if args.files_file == "-":
        raw_lines = sys.stdin.read().splitlines()
    else:
        raw_lines = Path(args.files_file).read_text(encoding="utf-8").splitlines()

    result = classify_changes(raw_lines, event_name=args.event)

    if args.github_output is not None:
        out_path = Path(args.github_output)
        with out_path.open("a", encoding="utf-8") as fh:
            for key in ("docs_only", "run_rust", "run_web", "run_reconcile"):
                fh.write(f"{key}={_bool_str(bool(result[key]))}\n")

    print(json.dumps(result, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
