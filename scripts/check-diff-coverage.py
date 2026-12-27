#!/usr/bin/env python3
"""Enforce incremental (diff) line coverage for Rust production changes."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any


def resolve_repo_root(explicit: Path | None = None) -> Path:
    if explicit is not None:
        return explicit.resolve()
    script_parent = Path(__file__).resolve().parent.parent
    if (script_parent / "Cargo.toml").is_file():
        return script_parent
    cwd = Path.cwd().resolve()
    if (cwd / "Cargo.toml").is_file():
        return cwd
    return script_parent


ROOT = resolve_repo_root()
DIFF_COV_MARKER = "<!-- qsuite-diff-coverage -->"

RUST_PROD_PATH_RE = re.compile(r"^(?:crates|bins)/[^/]+/src/.*\.rs$")
HUNK_HEADER_RE = re.compile(r"^@@\s+-\d+(?:,\d+)?\s+\+(\d+)(?:,(\d+))?\s+@@")
CFG_TEST_ITEM_RE = re.compile(
    r"#\[\s*cfg\s*\(\s*(?:test|(?:all|any)\s*\(\s*test\s*,[^)]*\))\s*\)\s*\]"
    r"(?:\s*#\[[^\]]*\])*"
    r"\s*(?:pub(?:\([^)]*\))?\s+)?(?:unsafe\s+)?(?:async\s+)?(?:const\s+)?"
    r"(?:mod|fn|struct|enum|impl|trait|const|static|type|use)\b"
)

QWORKER_DEPENDENT_PACKAGES: frozenset[str] = frozenset(
    {
        "qsuite-jobs",
        "qsuited",
        "qsuite",
        "qworker",
        "qsuite-worker-proto",
        "qsuite-strategy-compiler",
        "qsuite-research",
    }
)


def _normalize_path(raw: str) -> str:
    path = raw.strip().replace("\\", "/")
    while path.startswith("./"):
        path = path[2:]
    return path


def is_rust_prod_file(path: str) -> bool:
    """Return True if path is a Rust production source file (non-test)."""
    norm = _normalize_path(path)
    if not RUST_PROD_PATH_RE.match(norm):
        return False
    p = Path(norm)
    return "tests" not in p.parts and p.stem != "tests" and not p.stem.endswith("_tests")


def _strip_rust_comments_and_strings(source: str) -> str:
    """Replace Rust comments and string literals with spaces while preserving newlines."""

    def repl(match: re.Match[str]) -> str:
        text = match.group(0)
        return "".join("\n" if ch == "\n" else " " for ch in text)

    return re.sub(
        r'//[^\n]*|/\*.*?\*/|\b[bc]?r(?P<hashes>#{0,255})".*?"(?P=hashes)|"(?:\\.|[^"\\])*"',
        repl,
        source,
        flags=re.DOTALL,
    )


def _balanced_end(source: str, start: int) -> int | None:
    """Return index just after matching closing delimiter for source[start], or None."""
    pairs = {"(": ")", "{": "}", "[": "]"}
    if start >= len(source) or source[start] not in pairs:
        return None
    stack = [pairs[source[start]]]
    pos = start + 1
    while pos < len(source) and stack:
        ch = source[pos]
        if ch in pairs:
            stack.append(pairs[ch])
        elif ch == stack[-1]:
            stack.pop()
        pos += 1
    return pos if not stack else None


def cfg_test_lines(source: str) -> set[int]:
    """Return 1-based line numbers belonging to #[cfg(test)] items."""
    cleaned = _strip_rust_comments_and_strings(source)
    excluded: set[int] = set()
    scan_pos = 0
    for match in CFG_TEST_ITEM_RE.finditer(cleaned):
        if match.start() < scan_pos:
            continue
        brace_idx = cleaned.find("{", match.end())
        semi_idx = cleaned.find(";", match.end())
        if brace_idx != -1 and (semi_idx == -1 or brace_idx < semi_idx):
            end_idx = _balanced_end(cleaned, brace_idx)
            if end_idx is None:
                continue
        elif semi_idx != -1:
            end_idx = semi_idx + 1
        else:
            continue
        start_line = cleaned.count("\n", 0, match.start()) + 1
        end_line = cleaned.count("\n", 0, max(match.start(), end_idx - 1)) + 1
        excluded.update(range(start_line, end_line + 1))
        scan_pos = end_idx
    return excluded


def parse_added_lines(
    diff_text: str,
    repo_root: Path | None = None,
) -> dict[str, set[int]]:
    """Parse unified diff and return added 1-based line numbers for Rust prod files."""
    added: dict[str, set[int]] = {}
    current_path = ""
    current_line = 0
    in_hunk = False

    for raw_line in diff_text.splitlines():
        if raw_line.startswith("diff --git "):
            current_path = ""
            in_hunk = False
            continue
        if raw_line.startswith("+++ "):
            target = raw_line[4:].strip()
            if target == "/dev/null":
                current_path = ""
            elif target.startswith("b/"):
                current_path = _normalize_path(target[2:])
            else:
                current_path = _normalize_path(target)
            in_hunk = False
            continue
        if raw_line.startswith("@@ "):
            match = HUNK_HEADER_RE.match(raw_line)
            if match:
                current_line = int(match.group(1))
                in_hunk = True
            else:
                in_hunk = False
            continue
        if not in_hunk or not current_path or not is_rust_prod_file(current_path):
            continue
        if raw_line.startswith("+") and not raw_line.startswith("+++"):
            added.setdefault(current_path, set()).add(current_line)
            current_line += 1
        elif raw_line.startswith(" "):
            current_line += 1
        elif raw_line.startswith("-") and not raw_line.startswith("---"):
            continue

    if repo_root is not None:
        filtered: dict[str, set[int]] = {}
        for rel, lines in added.items():
            full = repo_root / rel
            if full.is_file():
                test_lines = cfg_test_lines(full.read_text(encoding="utf-8"))
                kept = lines - test_lines
            else:
                kept = set(lines)
            if kept:
                filtered[rel] = kept
        return filtered

    return added


def _normalize_lcov_path(raw_path: str, repo_root: Path) -> str:
    cleaned = raw_path.strip().replace("\\", "/")
    path_obj = Path(cleaned)
    if path_obj.is_absolute():
        try:
            return path_obj.resolve().relative_to(repo_root.resolve()).as_posix()
        except ValueError:
            pass
    norm = _normalize_path(cleaned)
    for prefix in ("crates/", "bins/"):
        idx = norm.find(prefix)
        if idx != -1 and (idx == 0 or norm[idx - 1] == "/"):
            return norm[idx:]
    return norm


def parse_lcov(lcov_text: str, repo_root: Path) -> dict[str, dict[int, int]]:
    """Parse LCOV report into {repo_rel_path: {line_no: total_hits}}."""
    coverage: dict[str, dict[int, int]] = {}
    current_file: str | None = None

    for raw_line in lcov_text.splitlines():
        if raw_line.startswith("SF:"):
            current_file = _normalize_lcov_path(raw_line[3:], repo_root)
            coverage.setdefault(current_file, {})
        elif raw_line.startswith("DA:") and current_file is not None:
            parts = raw_line[3:].split(",")
            if len(parts) < 2:
                continue
            try:
                line_no = int(parts[0].strip())
                hits = int(parts[1].strip())
            except ValueError:
                continue
            file_map = coverage.setdefault(current_file, {})
            file_map[line_no] = file_map.get(line_no, 0) + hits
        elif raw_line.strip() == "end_of_record":
            current_file = None

    return coverage


def resolve_packages_from_metadata(
    files: list[str],
    metadata: dict[str, Any],
    *,
    max_targeted: int = 12,
) -> dict[str, Any]:
    """Map changed Rust prod files to changed packages and direct workspace rev-deps."""
    prod_files = sorted({_normalize_path(f) for f in files if f.strip() and is_rust_prod_file(f)})
    if not prod_files:
        return {
            "has_prod_rust": False,
            "changed_packages": [],
            "test_packages": [],
            "workspace": False,
            "needs_qworker": False,
        }

    workspace_root = Path(metadata.get("workspace_root", "")).resolve()
    member_ids = set(metadata.get("workspace_members", []))
    packages = [
        pkg
        for pkg in metadata.get("packages", [])
        if not member_ids or pkg.get("id") in member_ids
    ]

    pkg_dirs: list[tuple[str, str]] = []
    pkg_names: set[str] = set()
    for pkg in packages:
        name = str(pkg["name"])
        pkg_names.add(name)
        manifest_dir = Path(pkg["manifest_path"]).resolve().parent
        try:
            rel_dir = manifest_dir.relative_to(workspace_root).as_posix()
        except ValueError:
            rel_dir = manifest_dir.as_posix()
        pkg_dirs.append((rel_dir, name))
    # Match longest manifest directory prefix first.
    pkg_dirs.sort(key=lambda item: len(item[0]), reverse=True)

    changed_pkgs: set[str] = set()
    for rel in prod_files:
        for pkg_dir, pkg_name in pkg_dirs:
            if pkg_dir in ("", ".") or rel.startswith(pkg_dir + "/"):
                changed_pkgs.add(pkg_name)
                break

    rev_deps: dict[str, set[str]] = {name: set() for name in pkg_names}
    for pkg in packages:
        consumer = str(pkg["name"])
        for dep in pkg.get("dependencies", []):
            dep_name = str(dep.get("name", ""))
            if dep_name in pkg_names and dep_name != consumer:
                rev_deps.setdefault(dep_name, set()).add(consumer)

    test_pkgs = set(changed_pkgs)
    for pkg_name in changed_pkgs:
        test_pkgs.update(rev_deps.get(pkg_name, set()))

    sorted_changed = sorted(changed_pkgs)
    sorted_test = sorted(test_pkgs)
    workspace = len(sorted_test) >= max_targeted or not sorted_test
    needs_qworker = workspace or bool(test_pkgs & QWORKER_DEPENDENT_PACKAGES)
    return {
        "has_prod_rust": True,
        "changed_packages": sorted_changed,
        "test_packages": sorted_test,
        "workspace": workspace,
        "needs_qworker": needs_qworker,
    }


def load_cargo_metadata(repo_root: Path) -> dict[str, Any]:
    proc = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1"],
        cwd=repo_root,
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(proc.stdout)


def format_line_ranges(lines: list[int], *, max_ranges: int = 12) -> str:
    """Collapse sorted/unsorted line numbers into compact ranges like '1-3, 7, 9-10'."""
    if not lines:
        return "—"
    ordered = sorted(set(lines))
    ranges: list[str] = []
    start = prev = ordered[0]
    for ln in ordered[1:]:
        if ln == prev + 1:
            prev = ln
            continue
        ranges.append(f"{start}-{prev}" if prev > start else str(start))
        start = prev = ln
    ranges.append(f"{start}-{prev}" if prev > start else str(start))
    if len(ranges) > max_ranges:
        extra = len(ranges) - max_ranges
        return ", ".join(ranges[:max_ranges]) + f", ... (+{extra} more)"
    return ", ".join(ranges)


def evaluate_diff_coverage(
    added_lines: dict[str, set[int]],
    lcov: dict[str, dict[int, int]],
    *,
    min_percent: float = 90.0,
    min_lines: int = 10,
) -> dict[str, Any]:
    """Compute incremental line coverage metrics and pass/fail status."""
    file_results: list[dict[str, Any]] = []
    uninstrumented_files: list[dict[str, Any]] = []
    total_exec = 0
    total_covered = 0

    for rel in sorted(added_lines.keys()):
        diff_set = added_lines[rel]
        if not diff_set:
            continue
        if rel not in lcov:
            uninstrumented_files.append(
                {
                    "file": rel,
                    "added_lines": len(diff_set),
                    "ranges": format_line_ranges(sorted(diff_set)),
                }
            )
            continue
        file_hits = lcov[rel]
        exec_lines = sorted(diff_set & set(file_hits.keys()))
        if not exec_lines:
            continue
        covered = [ln for ln in exec_lines if file_hits[ln] > 0]
        uncovered = [ln for ln in exec_lines if file_hits[ln] == 0]
        pct = (len(covered) / len(exec_lines)) * 100.0
        total_exec += len(exec_lines)
        total_covered += len(covered)
        file_results.append(
            {
                "file": rel,
                "covered": len(covered),
                "executable": len(exec_lines),
                "percent": round(pct, 2),
                "uncovered_lines": uncovered,
                "uncovered_ranges": format_line_ranges(uncovered),
            }
        )

    if total_exec == 0:
        status = "exempt_zero"
        passed = True
        percent: float | None = None
    else:
        percent = round((total_covered / total_exec) * 100.0, 2)
        if total_exec < min_lines:
            status = "exempt_small"
            passed = True
        elif (total_covered / total_exec) * 100.0 >= min_percent:
            status = "pass"
            passed = True
        else:
            status = "fail"
            passed = False

    return {
        "status": status,
        "passed": passed,
        "covered_lines": total_covered,
        "executable_lines": total_exec,
        "percent": percent,
        "min_percent": min_percent,
        "min_lines": min_lines,
        "files": file_results,
        "uninstrumented_files": uninstrumented_files,
    }


def _git_ok(repo_root: Path, *args: str) -> str | None:
    proc = subprocess.run(
        ["git", "-C", str(repo_root), *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    return proc.stdout.strip()


def _ref_exists(repo_root: Path, ref: str) -> bool:
    return _git_ok(repo_root, "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}") is not None


def _normalize_ci_base_ref(raw: str, repo_root: Path | None = None) -> str:
    cleaned = raw.strip()
    if not cleaned:
        return "origin/main"
    if cleaned.startswith(("origin/", "refs/")):
        return cleaned
    candidate = f"origin/{cleaned}"
    if repo_root is not None:
        if _ref_exists(repo_root, candidate):
            return candidate
        if _ref_exists(repo_root, cleaned):
            return cleaned
    return candidate


def resolve_repro_base_ref(explicit: str | None = None) -> str:
    """Resolve base ref for local reproduction hints (supports main and dev)."""
    raw = (explicit or os.environ.get("GITHUB_BASE_REF") or "").strip()
    if not raw:
        return "origin/main"
    return _normalize_ci_base_ref(raw)


def resolve_base_ref(
    repo_root: Path,
    explicit: str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> str:
    """Resolve the comparison base ref consistently across local dev and CI.

    Priority:
    1. Explicit ref argument;
    2. ``QSUITE_BASE_REF`` environment override;
    3. ``GITHUB_BASE_REF`` (normalized to ``origin/<ref>`` when present);
    4. Explicit upstream tracking ``origin/dev``/``dev`` or ``origin/main``/``main``;
    5. Closest merge-base between ``dev`` and ``main`` candidates for diverged branches;
    6. Fallback to ``origin/main`` (or ``main``).
    """
    env_map = os.environ if env is None else env
    if explicit and explicit.strip():
        return explicit.strip()

    qsuite_override = (env_map.get("QSUITE_BASE_REF") or "").strip()
    if qsuite_override:
        return qsuite_override

    gh_base = (env_map.get("GITHUB_BASE_REF") or "").strip()
    if gh_base:
        return _normalize_ci_base_ref(gh_base, repo_root=repo_root)

    branch = _git_ok(repo_root, "rev-parse", "--abbrev-ref", "HEAD") or ""
    upstream = (
        _git_ok(repo_root, "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{upstream}")
        or ""
    )
    if branch != "dev" and upstream in ("origin/dev", "dev") and _ref_exists(repo_root, upstream):
        return upstream
    if branch != "main" and upstream in ("origin/main", "main") and _ref_exists(repo_root, upstream):
        return upstream

    dev_ref = next((r for r in ("origin/dev", "dev") if _ref_exists(repo_root, r)), None)
    main_ref = next((r for r in ("origin/main", "main") if _ref_exists(repo_root, r)), None)

    if branch not in ("dev", "main") and dev_ref and main_ref:
        mb_dev = _git_ok(repo_root, "merge-base", dev_ref, "HEAD")
        mb_main = _git_ok(repo_root, "merge-base", main_ref, "HEAD")
        if mb_dev and mb_main and mb_dev != mb_main:
            dist_dev_raw = _git_ok(repo_root, "rev-list", "--count", f"{mb_dev}..HEAD")
            dist_main_raw = _git_ok(repo_root, "rev-list", "--count", f"{mb_main}..HEAD")
            if dist_dev_raw is not None and dist_main_raw is not None:
                dist_dev = int(dist_dev_raw)
                dist_main = int(dist_main_raw)
                if dist_dev < dist_main:
                    return dev_ref
                if dist_main < dist_dev:
                    return main_ref

    return main_ref or dev_ref or "origin/main"


def validate_unified_diff(diff_text: str) -> None:
    """Reject non-empty diff payloads that lack valid unified diff headers (fail-closed)."""
    if not diff_text.strip():
        return
    lines = diff_text.splitlines()
    has_git_header = any(line.startswith("diff --git ") for line in lines)
    has_unified_hunk = any(line.startswith("+++ ") for line in lines) and any(
        HUNK_HEADER_RE.match(line) for line in lines
    )
    if not (has_git_header or has_unified_hunk):
        preview = diff_text.strip().splitlines()[0][:120]
        raise ValueError(
            f"non-empty diff input is not a valid unified diff (first line: {preview!r})"
        )


def read_git_diff(
    repo_root: Path,
    base_ref: str,
    *,
    pathspecs: tuple[str, ...] = ("*.rs",),
) -> str:
    """Read unified=0 git diff against ``base_ref...HEAD`` (strictly fail-closed)."""
    if not _ref_exists(repo_root, base_ref):
        raise RuntimeError(f"git diff base ref {base_ref!r} does not exist or is not a commit")
    cmd = ["git", "-C", str(repo_root), "diff", "--unified=0", f"{base_ref}...HEAD"]
    if pathspecs:
        cmd.extend(["--", *pathspecs])
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or f"exit {proc.returncode}"
        raise RuntimeError(f"git diff against {base_ref!r} failed: {detail}")
    validate_unified_diff(proc.stdout)
    return proc.stdout


def render_markdown(result: dict[str, Any], *, base_ref: str = "origin/main") -> str:
    """Render compact Markdown summary/sticky PR comment for diff coverage."""
    status = str(result["status"])
    covered = int(result["covered_lines"])
    executable = int(result["executable_lines"])
    percent = result["percent"]
    min_percent = float(result["min_percent"])
    min_lines = int(result["min_lines"])

    state_tag = f"<!-- qsuite-diff-coverage:{status} -->"
    if status == "pass":
        heading = (
            f"### Diff Coverage: PASS — {covered}/{executable} ({percent:.2f}% "
            f">= {min_percent:.1f}%)"
        )
    elif status == "fail":
        heading = (
            f"### Diff Coverage: FAIL — {covered}/{executable} ({percent:.2f}% "
            f"< {min_percent:.1f}%)"
        )
    elif status == "exempt_small":
        heading = (
            f"### Diff Coverage: EXEMPT (Small Diff) — {covered}/{executable} "
            f"({percent:.2f}%, < {min_lines} executable lines)"
        )
    else:
        heading = "### Diff Coverage: EXEMPT — 0 executable Rust production lines changed"

    lines = [DIFF_COV_MARKER, state_tag, heading, ""]

    if status == "exempt_small":
        lines.append(
            f"Advisory only: PR adds/modifies fewer than {min_lines} executable Rust production lines "
            f"(threshold {min_percent:.1f}% applies when executable lines >= {min_lines})."
        )
        lines.append("")

    file_rows: list[dict[str, Any]] = result.get("files", [])
    if file_rows:
        lines.append("| File | Covered | Executable | Coverage | Uncovered lines |")
        lines.append("| --- | ---: | ---: | ---: | --- |")
        for row in file_rows:
            lines.append(
                f"| `{row['file']}` | {row['covered']} | {row['executable']} "
                f"| {row['percent']:.2f}% | `{row['uncovered_ranges']}` |"
            )
        lines.append("")

    uninst: list[dict[str, Any]] = result.get("uninstrumented_files", [])
    if uninst:
        lines.append("#### Uninstrumented Changed Files (not present in LCOV)")
        lines.append(
            "Warning: these files had added non-test lines but did not appear in the LCOV report "
            "(check if they are unreferenced modules or excluded by cfg flags):"
        )
        for item in uninst:
            lines.append(f"- `{item['file']}` ({item['added_lines']} added line(s): `{item['ranges']}`)")
        lines.append("")

    if status == "fail":
        lines.append("Reproduce locally with:")
        lines.append("```bash")
        lines.append(f"./scripts/qa-check.sh diff-cov {base_ref}")
        lines.append("```")
        lines.append("")

    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        choices=("resolve-packages", "resolve-base-ref", "check"),
        required=True,
    )
    parser.add_argument("--files-file", type=Path, default=None)
    parser.add_argument("--diff-file", type=Path, default=None)
    parser.add_argument("--git-base", default=None)
    parser.add_argument("--lcov-file", type=Path, default=None)
    parser.add_argument("--min-percent", type=float, default=90.0)
    parser.add_argument("--min-lines", type=int, default=10)
    parser.add_argument("--base-ref", default=None)
    parser.add_argument("--max-targeted-packages", type=int, default=12)
    parser.add_argument("--repo-root", type=Path, default=None)
    parser.add_argument("--summary-file", type=Path, default=None)
    parser.add_argument("--comment-file", type=Path, default=None)
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args(argv)

    repo_root = resolve_repo_root(args.repo_root)

    if args.mode == "resolve-base-ref":
        print(resolve_base_ref(repo_root, explicit=args.base_ref))
        return 0

    if args.mode == "resolve-packages":
        if args.files_file is not None:
            if not args.files_file.is_file():
                print(f"ERROR: --files-file does not exist: {args.files_file}", file=sys.stderr)
                return 2
            files = args.files_file.read_text(encoding="utf-8").splitlines()
        else:
            files = sys.stdin.read().splitlines()
        prod_files = [f for f in files if f.strip() and is_rust_prod_file(f)]
        if not prod_files:
            plan = {
                "has_prod_rust": False,
                "changed_packages": [],
                "test_packages": [],
                "workspace": False,
                "needs_qworker": False,
            }
        else:
            metadata = load_cargo_metadata(repo_root)
            plan = resolve_packages_from_metadata(
                files, metadata, max_targeted=args.max_targeted_packages
            )
        print(json.dumps(plan, separators=(",", ":")))
        return 0

    if args.lcov_file is None or (args.diff_file is None and args.git_base is None):
        parser.error("--mode check requires --lcov-file and either --diff-file or --git-base")
    if args.diff_file is not None and args.git_base is not None:
        parser.error("--diff-file and --git-base are mutually exclusive")

    if not args.lcov_file.is_file():
        print(f"ERROR: --lcov-file does not exist: {args.lcov_file}", file=sys.stderr)
        return 2
    lcov_text = args.lcov_file.read_text(encoding="utf-8")

    if args.git_base is not None:
        try:
            diff_text = read_git_diff(repo_root, args.git_base)
        except (RuntimeError, ValueError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
        repro_base = args.base_ref or args.git_base
    else:
        assert args.diff_file is not None
        if not args.diff_file.is_file():
            print(f"ERROR: --diff-file does not exist: {args.diff_file}", file=sys.stderr)
            return 2
        diff_text = args.diff_file.read_text(encoding="utf-8")
        try:
            validate_unified_diff(diff_text)
        except ValueError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
        repro_base = resolve_repro_base_ref(args.base_ref)

    added = parse_added_lines(diff_text, repo_root=repo_root)
    lcov = parse_lcov(lcov_text, repo_root=repo_root)
    result = evaluate_diff_coverage(
        added,
        lcov,
        min_percent=args.min_percent,
        min_lines=args.min_lines,
    )
    md = render_markdown(result, base_ref=repro_base)

    if args.json_out is not None:
        args.json_out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    if args.comment_file is not None:
        args.comment_file.write_text(md, encoding="utf-8")
    if args.summary_file is not None:
        with args.summary_file.open("a", encoding="utf-8") as fh:
            fh.write(md)
    print(md)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
