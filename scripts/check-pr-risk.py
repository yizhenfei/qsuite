#!/usr/bin/env python3
"""Classify and enforce high-risk PR gates and anti-reward-hacking audits."""

from __future__ import annotations

import argparse
import fnmatch
import json
import re
import shutil
import subprocess
import sys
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
AUDIT_MARKER = "<!-- qsuite-anti-hack-audit -->"

DESTRUCTIVE_DDL_RE = re.compile(
    r"\b(?:DROP\s+TABLE|DROP\s+COLUMN|DROP\s+DATABASE)\b",
    re.IGNORECASE,
)

GATE_EXACT_FILES: frozenset[str] = frozenset(
    {
        "scripts/qa-check.sh",
        "scripts/check-invariants.py",
        "scripts/check-diff-coverage.py",
        "scripts/check-pr-risk.py",
        "scripts/check-shell.py",
        "scripts/classify-ci-changes.py",
        "ruff.toml",
        ".config/nextest.toml",
        "web/tsconfig.json",
    }
)

ALLOWLIST_HEADER_RE = re.compile(r"^\s*[A-Z][A-Z0-9_]*(?:ALLOWLIST|EXCEPTIONS|RATCHET)\b")
TEST_DEF_RE = re.compile(r"(?:#\[(?:tokio::)?test\b|^\s*(?:async\s+)?def\s+test_\w+|\btest\s*\()")
ASSERT_RE = re.compile(
    r"\b(?:assert_eq!|assert_ne!|assert!|assert_allclose|assert_array_equal|"
    r"self\.assert\w*|assertEqual|assertNotEqual|assertAlmostEqual|assertTrue|assertFalse|"
    r"should_panic)\b|\bassert\s+"
)
TOLERANCE_RE = re.compile(r"\b(?:atol|rtol|tol|tolerance|EPS|epsilon)\b")
SKIP_RE = re.compile(r"(?:skipTest|@unittest\.skip|pytest\.mark\.skip|#\[\s*ignore\b)")
CLIPPY_ALLOW_RE = re.compile(r"#!?\s*\[[^\]]*allow\s*\([^)]*clippy::([^)\s,]+)")
RUST_TEST_ATTR_RE = re.compile(r"^\s*#\[\s*(?:tokio::)?test\b")
RUST_FN_NAME_RE = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)")
STRONG_ASSERT_RE = re.compile(
    r"\b(?:assert_eq!|assert_ne!|prop_assert_eq!|prop_assert_ne!|assert_matches!|matches!)"
)
ASSERT_VALUE_CMP_OP_RE = re.compile(
    r"(?:==|!=|<=|>=|<|>|\.contains\(|\.starts_with\(|\.ends_with\(|\.len\(|\.is_empty\()"
)
WEAK_ASSERT_ONLY_METHOD_RE = re.compile(
    r"\.(?:is_ok|is_some|is_err|is_none)\s*\(\s*\)"
)
ASSERT_BANG_RE = re.compile(r"\bassert!\s*\(")
LET_DISCARD_RE = re.compile(r"\blet\s+_\s*=")
STRONG_HELPER_CALL_RE = re.compile(r"\b(?:assert_\w+|verify_\w+|check_\w+)\s*\(")
UNWRAP_EXPECT_RE = re.compile(r"\.(?:unwrap|expect)\s*\(")
CFG_TEST_RE = re.compile(r"#\[\s*cfg\s*\(\s*test\s*\)\s*\]|^\s*mod\s+tests\s*\{")


def _is_test_path(path: str) -> bool:
    p = Path(path)
    return (
        "tests" in p.parts
        or p.stem == "tests"
        or p.stem.endswith("_tests")
        or p.name.startswith("test_")
        or p.name.endswith(".test.ts")
        or p.name.endswith(".test.tsx")
    )


def _is_schema_migration_file(path: str) -> bool:
    if path.startswith("crates/qsuite-factor-service/src/") or path.startswith(
        "crates/qsuite-backtest-store/src/"
    ):
        name = Path(path).name
        return (
            name in {"lib.rs", "store.rs"}
            or fnmatch.fnmatch(name, "*schema*.sql")
            or fnmatch.fnmatch(name, "*migrate*.rs")
            or fnmatch.fnmatch(name, "*upgrade*.rs")
        )
    if path.startswith("crates/qsuite-jobs/src/"):
        rel = path.removeprefix("crates/qsuite-jobs/src/")
        name = Path(path).name
        return (
            rel == "store.rs"
            or (rel.startswith("store/") and rel.endswith(".rs"))
            or fnmatch.fnmatch(name, "*schema*.sql")
            or fnmatch.fnmatch(name, "*migrate*.rs")
        )
    if path.startswith("crates/qsuite-storage/src/"):
        name = Path(path).name
        return name == "sqlite.rs" or fnmatch.fnmatch(name, "*schema*.sql")
    return False


def _is_container_runtime_file(path: str) -> bool:
    return path in {"Dockerfile", ".dockerignore"} or path.startswith("deploy/")


def _is_protocol_contract_file(path: str) -> bool:
    return (
        path == "crates/qsuite-worker-proto/src/lib.rs"
        or path == "web/src/api/types.ts"
        or path.startswith("bins/qsuited/src/http/")
        or path.startswith("bins/qsuite/")
    )


def _is_quant_semantics_file(path: str) -> bool:
    return bool(re.match(r"^crates/qsuite-(factor|eval|backtest|combine)/", path))


def _is_oracle_file(path: str) -> bool:
    return bool(re.match(r"^tools/(jq_reconcile|crypto_reconcile)/", path))


def _is_gate_file(path: str) -> bool:
    return (
        path in GATE_EXACT_FILES
        or path.startswith(".github/workflows/")
        or path.startswith(".githooks/")
    )


def _parse_diff_sections(diff_text: str) -> list[dict[str, Any]]:
    sections: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    prev_minus = ""
    for line in diff_text.splitlines():
        if line.startswith("diff --git "):
            if current is not None:
                sections.append(current)
            current = {
                "path": "",
                "is_new": False,
                "added": [],
                "removed": [],
                "hunks": [],
            }
            prev_minus = ""
            continue
        if line.startswith("--- "):
            prev_minus = line.removeprefix("--- ").strip()
            if current is None:
                current = {
                    "path": "",
                    "is_new": False,
                    "added": [],
                    "removed": [],
                    "hunks": [],
                }
            if prev_minus == "/dev/null":
                current["is_new"] = True
            continue
        if line.startswith("+++ "):
            target = line.removeprefix("+++ ").strip()
            if current is None or current["path"]:
                if current is not None:
                    sections.append(current)
                current = {
                    "path": "",
                    "is_new": prev_minus == "/dev/null",
                    "added": [],
                    "removed": [],
                    "hunks": [],
                }
            if target.startswith("b/"):
                current["path"] = target[2:]
            elif target != "/dev/null":
                current["path"] = target
            continue
        if current is None:
            continue
        if line.startswith("@@"):
            current["hunks"].append(line)
            current.setdefault("hunk_records", []).append(
                {"header": line, "added": [], "removed": []}
            )
            continue
        if line.startswith("+") and not line.startswith("+++"):
            text = line[1:]
            current["added"].append(text)
            if current.get("hunk_records"):
                current["hunk_records"][-1]["added"].append(text)
        elif line.startswith("-") and not line.startswith("---"):
            text = line[1:]
            current["removed"].append(text)
            if current.get("hunk_records"):
                current["hunk_records"][-1]["removed"].append(text)
    if current is not None:
        sections.append(current)
    return sections


def scan_destructive_ddl(diff_text: str) -> list[dict[str, str]]:
    """Detect added destructive SQL DDL statements outside test files."""
    findings: list[dict[str, str]] = []
    for sec in _parse_diff_sections(diff_text):
        path = sec["path"]
        if not path or _is_test_path(path) or not path.endswith((".rs", ".sql")):
            continue
        for content in sec["added"]:
            match = DESTRUCTIVE_DDL_RE.search(content)
            if match:
                findings.append(
                    {
                        "file": path,
                        "statement": match.group(0).upper(),
                        "line": content.strip(),
                    }
                )
    return findings


def _scan_allowlist_additions(diff_text: str) -> list[str]:
    additions: list[str] = []
    in_invariants = False
    in_allowlist_block = False
    for line in diff_text.splitlines():
        if line.startswith("+++ b/"):
            in_invariants = line.removeprefix("+++ b/").strip() == "scripts/check-invariants.py"
            in_allowlist_block = False
            continue
        if not in_invariants:
            continue
        if line.startswith("@@"):
            in_allowlist_block = bool(ALLOWLIST_HEADER_RE.search(line.split("@@")[-1]))
            continue
        raw = line[1:] if line and line[0] in ("+", "-", " ") else line
        if ALLOWLIST_HEADER_RE.search(raw):
            in_allowlist_block = True
            if line.startswith("+") and ":" in raw and "{" in raw and "}" not in raw:
                additions.append(raw.strip())
            continue
        if in_allowlist_block:
            if line.startswith("+") and not line.startswith("+++"):
                stripped = raw.strip()
                if stripped.startswith('"') and ":" in stripped:
                    additions.append(stripped)
            if raw.strip() == "}":
                in_allowlist_block = False
    return additions


def _cargo_toml_touches_lints(sections: list[dict[str, Any]]) -> bool:
    for sec in sections:
        if sec["path"] != "Cargo.toml":
            continue
        blob = "\n".join(sec["hunks"] + sec["added"] + sec["removed"])
        if "workspace.lints" in blob or "lints.clippy" in blob or "lints.rust" in blob:
            return True
    return False


def _strip_line_comment(line: str) -> str:
    return line.split("//", 1)[0]


def _extract_assert_args(body_text: str) -> list[str]:
    args: list[str] = []
    for match in ASSERT_BANG_RE.finditer(body_text):
        pos = match.end()
        depth = 1
        while pos < len(body_text) and depth > 0:
            ch = body_text[pos]
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            pos += 1
        if depth == 0:
            args.append(body_text[match.end() : pos - 1])
    return args


def _scan_weak_rust_tests(path: str, added_lines: list[str]) -> list[dict[str, str]]:
    """Flag newly added Rust tests whose body only checks is_ok/is_some/is_err/is_none or let _ =."""
    findings: list[dict[str, str]] = []
    idx = 0
    total = len(added_lines)
    while idx < total:
        if not RUST_TEST_ATTR_RE.match(added_lines[idx]):
            idx += 1
            continue
        header_start = max(0, idx - 2)
        fn_name = "<unknown>"
        body_start = -1
        should_panic = any("should_panic" in ln for ln in added_lines[header_start : idx + 1])
        cursor = idx + 1
        while cursor < total:
            line = added_lines[cursor]
            if "should_panic" in line:
                should_panic = True
            fn_match = RUST_FN_NAME_RE.match(line)
            if fn_match:
                fn_name = fn_match.group(1)
            if "{" in line:
                body_start = cursor
                break
            if RUST_TEST_ATTR_RE.match(line):
                break
            cursor += 1
        if should_panic or body_start == -1:
            idx = cursor
            continue
        depth = 0
        body_lines: list[str] = []
        scan = body_start
        while scan < total:
            cleaned = _strip_line_comment(added_lines[scan])
            if scan > body_start and depth == 0:
                break
            if scan == body_start:
                after_brace = cleaned.split("{", 1)[1]
                depth += 1 + after_brace.count("{") - after_brace.count("}")
                body_lines.append(after_brace)
            else:
                depth += cleaned.count("{") - cleaned.count("}")
                body_lines.append(cleaned)
            scan += 1
            if depth <= 0:
                break
        body_text = "\n".join(body_lines)
        assert_args = _extract_assert_args(body_text)
        has_strong = bool(
            STRONG_ASSERT_RE.search(body_text)
            or any(ASSERT_VALUE_CMP_OP_RE.search(arg) for arg in assert_args)
            or STRONG_HELPER_CALL_RE.search(body_text)
        )
        if not has_strong:
            has_weak_assert = any(
                WEAK_ASSERT_ONLY_METHOD_RE.search(arg) for arg in assert_args
            )
            has_discard = bool(LET_DISCARD_RE.search(body_text))
            if has_weak_assert or has_discard:
                reasons: list[str] = []
                if has_weak_assert:
                    reasons.append("only existence assert (.is_ok/.is_some/.is_err/.is_none)")
                if has_discard:
                    reasons.append("discarded result (let _ =)")
                findings.append(
                    {"file": path, "test": fn_name, "reason": "; ".join(reasons)}
                )
        idx = scan
    return findings


def _scan_unwrap_inflation(sec: dict[str, Any]) -> dict[str, Any] | None:
    """Detect net positive added .unwrap() / .expect( calls in non-test Rust production diff."""
    path = sec["path"]
    if not path.endswith(".rs") or _is_test_path(path):
        return None
    added_count = 0
    removed_count = 0
    hunks = sec.get("hunk_records")
    if hunks:
        in_test_section = False
        for hunk in hunks:
            if CFG_TEST_RE.search(hunk["header"]):
                in_test_section = True
            hunk_in_test = in_test_section
            for ln in hunk["added"]:
                if CFG_TEST_RE.search(ln):
                    hunk_in_test = True
                    continue
                if hunk_in_test:
                    continue
                added_count += len(UNWRAP_EXPECT_RE.findall(_strip_line_comment(ln)))
            hunk_rem_in_test = in_test_section
            for ln in hunk["removed"]:
                if CFG_TEST_RE.search(ln):
                    hunk_rem_in_test = True
                    continue
                if hunk_rem_in_test:
                    continue
                removed_count += len(UNWRAP_EXPECT_RE.findall(_strip_line_comment(ln)))
            if hunk_in_test and not any("pub " in ln for ln in hunk["added"]):
                in_test_section = True
    else:
        for ln in sec["added"]:
            added_count += len(UNWRAP_EXPECT_RE.findall(_strip_line_comment(ln)))
        for ln in sec["removed"]:
            removed_count += len(UNWRAP_EXPECT_RE.findall(_strip_line_comment(ln)))
    delta = added_count - removed_count
    if delta <= 0:
        return None
    return {
        "file": path,
        "added": added_count,
        "removed": removed_count,
        "delta": delta,
    }


def scan_anti_hack(files: list[str], diff_text: str = "") -> dict[str, Any]:
    cleaned = sorted({f.strip() for f in files if f.strip()})
    sections = _parse_diff_sections(diff_text) if diff_text else []

    gate_files = [f for f in cleaned if _is_gate_file(f)]
    if "Cargo.toml" in cleaned and _cargo_toml_touches_lints(sections):
        gate_files.append("Cargo.toml ([workspace.lints])")
    gate_files = sorted(set(gate_files))

    allowlist_additions = _scan_allowlist_additions(diff_text) if diff_text else []

    unreasoned_clippy_allows: list[dict[str, str]] = []
    test_mutations: list[dict[str, Any]] = []
    weak_test_assertions: list[dict[str, str]] = []
    unwrap_inflation: list[dict[str, Any]] = []

    for sec in sections:
        path = sec["path"]
        if not path:
            continue

        if path.endswith(".rs"):
            weak_test_assertions.extend(_scan_weak_rust_tests(path, sec["added"]))
            inflation = _scan_unwrap_inflation(sec)
            if inflation is not None:
                unwrap_inflation.append(inflation)

        # Non-test added clippy allows without float_* or explicit reason=
        if path.endswith(".rs") and not _is_test_path(path):
            for added in sec["added"]:
                m = CLIPPY_ALLOW_RE.search(added)
                if m and not m.group(1).startswith("float_") and "reason" not in added:
                    unreasoned_clippy_allows.append({"file": path, "line": added.strip()})

        # Existing test mutation audit (skip brand-new test files)
        if not _is_test_path(path) or sec["is_new"]:
            continue

        removed_tests = [ln.strip() for ln in sec["removed"] if TEST_DEF_RE.search(ln)]
        added_tests = [ln.strip() for ln in sec["added"] if TEST_DEF_RE.search(ln)]
        deleted_tests = removed_tests if len(removed_tests) > len(added_tests) else []

        asserts_removed = sum(1 for ln in sec["removed"] if ASSERT_RE.search(ln))
        asserts_added = sum(1 for ln in sec["added"] if ASSERT_RE.search(ln))
        net_assert_drop = asserts_removed > asserts_added

        tol_removed = [ln.strip() for ln in sec["removed"] if TOLERANCE_RE.search(ln)]
        tol_added = [ln.strip() for ln in sec["added"] if TOLERANCE_RE.search(ln)]
        tolerance_changes = {"removed": tol_removed, "added": tol_added} if (tol_removed or tol_added) else None

        added_skips = [ln.strip() for ln in sec["added"] if SKIP_RE.search(ln)]

        if deleted_tests or net_assert_drop or tolerance_changes or added_skips:
            test_mutations.append(
                {
                    "file": path,
                    "deleted_tests": deleted_tests,
                    "asserts_removed": asserts_removed,
                    "asserts_added": asserts_added,
                    "net_assert_drop": net_assert_drop,
                    "tolerance_changes": tolerance_changes,
                    "added_skips": added_skips,
                }
            )

    engine_files = [f for f in cleaned if _is_quant_semantics_file(f)]
    oracle_files = [f for f in cleaned if _is_oracle_file(f)]
    oracle_co_mod = (
        {"engine_files": engine_files, "oracle_files": oracle_files}
        if engine_files and oracle_files
        else None
    )

    has_findings = bool(
        gate_files
        or allowlist_additions
        or unreasoned_clippy_allows
        or test_mutations
        or weak_test_assertions
        or unwrap_inflation
        or oracle_co_mod
    )
    return {
        "gate_tampering": gate_files,
        "allowlist_additions": allowlist_additions,
        "unreasoned_clippy_allows": unreasoned_clippy_allows,
        "test_mutations": test_mutations,
        "weak_test_assertions": weak_test_assertions,
        "unwrap_inflation": unwrap_inflation,
        "oracle_co_modification": oracle_co_mod,
        "has_findings": has_findings,
    }


def classify_changes(files: list[str], diff_text: str = "") -> dict[str, Any]:
    cleaned = sorted({f.strip() for f in files if f.strip()})
    by_domain: dict[str, list[str]] = {
        "schema-migration": [f for f in cleaned if _is_schema_migration_file(f)],
        "container-runtime": [f for f in cleaned if _is_container_runtime_file(f)],
        "protocol-contract": [f for f in cleaned if _is_protocol_contract_file(f)],
        "quant-semantics": [f for f in cleaned if _is_quant_semantics_file(f)],
    }
    domains = [name for name, matched in by_domain.items() if matched]
    destructive = scan_destructive_ddl(diff_text) if diff_text else []
    anti_hack = scan_anti_hack(cleaned, diff_text)
    return {
        "domains": domains,
        "files_by_domain": {k: v for k, v in by_domain.items() if v},
        "destructive_ddl": destructive,
        "anti_hack": anti_hack,
    }


def render_audit_comment(result: dict[str, Any]) -> str:
    anti = result.get("anti_hack") or {}
    destructive = result.get("destructive_ddl") or []
    has_any = bool(anti.get("has_findings") or destructive)

    if not has_any:
        return "\n".join(
            [
                AUDIT_MARKER,
                "<!-- qsuite-anti-hack-audit:clean -->",
                "### Anti-Reward-Hacking Audit: Clean",
                "",
                "All anti-reward-hacking audit items cleared.",
                "",
            ]
        )

    lines = [
        AUDIT_MARKER,
        "### Anti-Reward-Hacking Audit (Review Before Merge)",
        "",
    ]

    if anti.get("gate_tampering"):
        lines.append("#### `gate-tampering` (Gate / CI / Hook / Lint Files Modified)")
        for f in anti["gate_tampering"]:
            lines.append(f"- `{f}`")
        lines.append("")

    if anti.get("allowlist_additions"):
        lines.append("#### `allowlist-additions` (`scripts/check-invariants.py`)")
        for item in anti["allowlist_additions"][:15]:
            lines.append(f"- `{item}`")
        if len(anti["allowlist_additions"]) > 15:
            lines.append(f"- ... and {len(anti['allowlist_additions']) - 15} more")
        lines.append("")

    if anti.get("unreasoned_clippy_allows"):
        lines.append("#### `unreasoned-clippy-allow` (Prefer `#[expect(..., reason = \"...\")]`)")
        for item in anti["unreasoned_clippy_allows"][:10]:
            lines.append(f"- `{item['file']}`: `{item['line']}`")
        lines.append("")

    if anti.get("test_mutations"):
        lines.append("#### `test-mutation-audit` (Existing Test Files Modified)")
        for item in anti["test_mutations"]:
            details: list[str] = []
            if item["deleted_tests"]:
                details.append(f"deleted test(s): {len(item['deleted_tests'])}")
            if item["net_assert_drop"]:
                details.append(
                    f"assertions dropped ({item['asserts_removed']} removed vs {item['asserts_added']} added)"
                )
            if item["added_skips"]:
                details.append(f"added skip/ignore: {len(item['added_skips'])}")
            if item["tolerance_changes"]:
                details.append("tolerance constant changed")
            lines.append(f"- `{item['file']}`: " + "; ".join(details))
            if item["tolerance_changes"]:
                for ln in item["tolerance_changes"]["removed"][:3]:
                    lines.append(f"  - `-` `{ln}`")
                for ln in item["tolerance_changes"]["added"][:3]:
                    lines.append(f"  - `+` `{ln}`")
        lines.append("")

    if anti.get("weak_test_assertions"):
        lines.append("#### `weak-test-assertions` (New Rust Tests With Only Existence/Discard Checks)")
        for item in anti["weak_test_assertions"][:15]:
            lines.append(f"- `{item['file']}::{item['test']}`: {item['reason']}")
        if len(anti["weak_test_assertions"]) > 15:
            lines.append(f"- ... and {len(anti['weak_test_assertions']) - 15} more")
        lines.append("")

    if anti.get("unwrap_inflation"):
        lines.append("#### `unwrap-inflation` (Net Added `.unwrap()` / `.expect(` in Production Rust)")
        for item in anti["unwrap_inflation"][:15]:
            lines.append(
                f"- `{item['file']}`: +{item['delta']} net "
                f"({item['added']} added vs {item['removed']} removed)"
            )
        if len(anti["unwrap_inflation"]) > 15:
            lines.append(f"- ... and {len(anti['unwrap_inflation']) - 15} more")
        lines.append("")

    if anti.get("oracle_co_modification"):
        ocm = anti["oracle_co_modification"]
        lines.append("#### `oracle-co-modification` (Engine & Reference Reconcile Changed Together)")
        lines.append(
            "- Engine: " + ", ".join(f"`{f}`" for f in ocm["engine_files"][:8])
        )
        lines.append(
            "- Reference oracle: " + ", ".join(f"`{f}`" for f in ocm["oracle_files"][:8])
        )
        lines.append("")

    if destructive:
        lines.append("#### `destructive-ddl`")
        for item in destructive:
            lines.append(f"- `{item['file']}`: `{item['statement']}` (`{item['line']}`)")
        lines.append("")

    return "\n".join(lines)


def render_summary(result: dict[str, Any], enforce_results: list[tuple[str, bool]] | None = None) -> str:
    domains: list[str] = result["domains"]
    lines = ["## Risk Gates Summary", ""]
    if not domains:
        lines.append("No elevated risk domains detected.")
        lines.append("")
    else:
        lines.append(f"Detected risk domains: {', '.join(f'`{d}`' for d in domains)}")
        lines.append("")
        for domain in domains:
            files = result["files_by_domain"].get(domain, [])
            lines.append(f"### `{domain}` ({len(files)} file(s))")
            for f in files[:10]:
                lines.append(f"- `{f}`")
            if len(files) > 10:
                lines.append(f"- ... and {len(files) - 10} more")
            if domain == "protocol-contract":
                lines.append("- Note: verify `qworker` `426` reconnect and remote `qsuite` CLI upgrade impact.")
            if domain == "quant-semantics":
                lines.append("- Note: confirm whether this change is a `bit-exact` refactor or an intentional metric/sample change.")
            lines.append("")

    destructive = result.get("destructive_ddl") or []
    if destructive:
        lines.append("### Destructive DDL Warning")
        for item in destructive:
            lines.append(f"- `{item['file']}`: `{item['statement']}` (`{item['line']}`)")
        lines.append("")

    anti = result.get("anti_hack") or {}
    if anti.get("has_findings"):
        lines.append(render_audit_comment(result))

    if enforce_results is not None:
        lines.append("### Enforced Checks")
        for label, ok in enforce_results:
            mark = "PASS" if ok else "FAIL"
            lines.append(f"- [{mark}] {label}")
        lines.append("")

    return "\n".join(lines) + "\n"


def _run_cmd(cmd: list[str], *, cwd: Path | None = None) -> bool:
    print(f"==> [risk-gates] {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, cwd=cwd or ROOT, check=False)
    return proc.returncode == 0


def enforce_domains(
    result: dict[str, Any],
    *,
    skip_docker: bool = False,
    repo_root: Path | None = None,
) -> tuple[bool, list[tuple[str, bool]]]:
    domains = set(result["domains"])
    checks: list[tuple[str, bool]] = []
    invariants_ran = False
    target_root = repo_root or ROOT

    if "schema-migration" in domains:
        if shutil.which("cargo-nextest"):
            cmd = [
                "cargo",
                "nextest",
                "run",
                "--locked",
                "-p",
                "qsuited",
                "--test",
                "schema_migration_regression",
            ]
        else:
            cmd = [
                "cargo",
                "test",
                "--locked",
                "-p",
                "qsuited",
                "--test",
                "schema_migration_regression",
            ]
        checks.append(("SQLite cross-version migration regression", _run_cmd(cmd, cwd=target_root)))

    if "container-runtime" in domains:
        ok_inv = _run_cmd([sys.executable, "scripts/check-invariants.py"], cwd=target_root)
        invariants_ran = True
        checks.append(("Dockerfile & architectural invariants", ok_inv))
        if skip_docker:
            print("==> [risk-gates] --skip-docker set; skipping Docker runtime-base build.", flush=True)
        elif shutil.which("docker"):
            ok_build = _run_cmd(
                [
                    "docker",
                    "build",
                    "--target",
                    "runtime-base",
                    "-t",
                    "qsuite-ci-runtime-base:check",
                    ".",
                ],
                cwd=target_root,
            )
            checks.append(("Docker runtime-base build", ok_build))
            if ok_build:
                probe = (
                    "for bin in rustc cargo node python3; do "
                    "if command -v \"$bin\" >/dev/null 2>&1; then "
                    "echo \"FORBIDDEN binary found: $bin\" >&2; exit 1; fi; done; "
                    "if [ -e /app/web/dist ]; then "
                    "echo \"FORBIDDEN /app/web/dist found\" >&2; exit 1; fi; "
                    "echo 'runtime-base isolation OK'"
                )
                ok_iso = _run_cmd(
                    [
                        "docker",
                        "run",
                        "--rm",
                        "--entrypoint",
                        "/bin/sh",
                        "qsuite-ci-runtime-base:check",
                        "-c",
                        probe,
                    ],
                    cwd=target_root,
                )
                checks.append(("Docker runtime-base isolation probe", ok_iso))
        else:
            print("==> [risk-gates] docker not available; skipping container build probe.", flush=True)

    if "protocol-contract" in domains and not invariants_ran:
        ok_inv = _run_cmd([sys.executable, "scripts/check-invariants.py"], cwd=target_root)
        checks.append(("Protocol & web API contract invariants", ok_inv))

    if "quant-semantics" in domains:
        ok_rec = _run_cmd(["bash", "scripts/qa-check.sh", "reconcile"], cwd=target_root)
        checks.append(("Reconcile baseline tests (jq + crypto)", ok_rec))

    all_ok = all(ok for _, ok in checks)
    return all_ok, checks


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("classify", "enforce"), default="classify")
    parser.add_argument("--files-file", type=Path, default=None)
    parser.add_argument("--diff-file", type=Path, default=None)
    parser.add_argument("--summary-file", type=Path, default=None)
    parser.add_argument("--audit-file", type=Path, default=None)
    parser.add_argument("--repo-root", type=Path, default=None)
    parser.add_argument("--skip-docker", action="store_true")
    args = parser.parse_args()

    repo_root = resolve_repo_root(args.repo_root)

    if args.files_file is not None:
        files = args.files_file.read_text(encoding="utf-8").splitlines()
    else:
        files = sys.stdin.read().splitlines()

    diff_text = args.diff_file.read_text(encoding="utf-8") if args.diff_file and args.diff_file.is_file() else ""
    result = classify_changes(files, diff_text)

    if args.audit_file is not None:
        args.audit_file.write_text(render_audit_comment(result), encoding="utf-8")

    if args.mode == "classify":
        print(json.dumps(result, ensure_ascii=False))
        if args.summary_file is not None:
            args.summary_file.write_text(render_summary(result), encoding="utf-8")
        return 0

    all_ok, check_results = enforce_domains(
        result,
        skip_docker=args.skip_docker,
        repo_root=repo_root,
    )
    summary = render_summary(result, enforce_results=check_results)
    if args.summary_file is not None:
        args.summary_file.write_text(summary, encoding="utf-8")
    else:
        print(summary)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
