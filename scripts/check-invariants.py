#!/usr/bin/env python3
"""Offline architectural invariant guards for QSuite.

These guards enforce key boundaries documented in AGENTS.md and docs/design/
so regressions cannot slip in silently. Every allowlist/exception table is
declarative and paired with a rationale: when a legitimate architectural change
requires a new exception, update the table in the same PR with a clear reason.
Stale exceptions are also reported as errors to prevent gradual guardrail rot.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# =============================================================================
# Declarative Guard Tables (Update with explicit rationale in the same PR)
# =============================================================================

# 1. qworker must remain a stateless pure-compute node (no SQLite, no outbound
#    HTTP/LLM clients, no store crates).
QWORKER_FORBIDDEN_DEPS: dict[str, str] = {
    "rusqlite": "qworker must not link SQLite (AGENTS.md)",
    "libsqlite3-sys": "qworker must not link SQLite (AGENTS.md)",
    "ureq": "qworker must not bundle outbound HTTP clients (AGENTS.md)",
    "reqwest": "qworker must not bundle outbound HTTP clients (AGENTS.md)",
    "qsuite-llm-client": "qworker must not hold LLM credentials or clients (AGENTS.md)",
    "qsuite-factor-store": "qworker must not depend on SQLite store crates (AGENTS.md)",
    "qsuite-backtest-store": "qworker must not depend on SQLite store crates (AGENTS.md)",
    "qsuite-ingest": "qworker must not depend on market ingestion crates (AGENTS.md)",
}
QWORKER_DEP_EXCEPTIONS: dict[str, str] = {}

# 2. qsuite CLI must remain a thin remote client (docs/design/external-repo-cli.md).
QSUITE_CLI_FORBIDDEN_DEPS: dict[str, str] = {
    "tokio": "bins/qsuite must stay a lightweight sync HTTP client",
    "rusqlite": "bins/qsuite must not link SQLite",
    "libsqlite3-sys": "bins/qsuite must not link SQLite",
    "parquet": "bins/qsuite must not link columnar market storage",
    "arrow-array": "bins/qsuite must not link Arrow arrays",
    "candle-core": "bins/qsuite must not link ML/tensor engines",
    "qsuite-lgbm": "bins/qsuite must not link LightGBM",
    "qsuite-factor": "bins/qsuite must not embed compute engines",
    "qsuite-eval": "bins/qsuite must not embed compute engines",
    "qsuite-backtest": "bins/qsuite must not embed compute engines",
}
QSUITE_CLI_DEP_EXCEPTIONS: dict[str, str] = {}

# 3. tools/jq_reconcile/factor_core.py must stay synchronized with qsuite-factor DSL.
#    Add an entry here ONLY when a QSuite-exclusive field/operator intentionally
#    has no JoinQuant equivalent.
JQ_UNSUPPORTED_FIELDS: dict[str, str] = {}
JQ_UNSUPPORTED_OPS: dict[str, str] = {}

# 4. unsafe_code = "forbid" workspace-wide; only explicit FFI boundaries may opt out.
UNSAFE_ALLOWLIST: dict[str, str] = {
    "crates/qsuite-plugin-loader/src/lib.rs": "Dynamic strategy plugin loading via libloading FFI",
    "crates/qsuite-strategy-sdk/src/ffi.rs": "C ABI FFI bridge between host and compiled strategies",
    "crates/qsuite-lgbm/Cargo.toml": "C FFI bindings to lib_lightgbm shared library",
}

# 5. Fixed-point / zero-float domains (market storage, ingestion, order matching,
#    ledger accounting) must not bypass clippy::float_* lints unless explicitly listed.
FIXED_POINT_DIRS: tuple[str, ...] = (
    "crates/qsuite-core",
    "crates/qsuite-store",
    "crates/qsuite-ingest",
    "crates/qsuite-storage",
    "crates/qsuite-backtest-store",
    "crates/qsuite-backtest",
)
FLOAT_ALLOWLIST_IN_FIXED_POINT_DIRS: dict[str, str] = {
    "crates/qsuite-backtest/src/metrics.rs": (
        "Post-trade portfolio analytics (Sharpe/Sortino/volatility); "
        "does not touch quote storage, order matching, or cash ledger"
    ),
}


def cargo_normal_deps(package: str) -> set[str]:
    cmd = [
        "cargo",
        "tree",
        "-p",
        package,
        "--edges",
        "normal",
        "--prefix",
        "none",
        "--format",
        "{p}",
    ]
    proc = subprocess.run(
        cmd,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed:\n{proc.stderr.strip()}")
    deps: set[str] = set()
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        deps.add(line.split()[0])
    return deps


def check_forbidden_deps(
    package: str,
    forbidden: dict[str, str],
    exceptions: dict[str, str],
) -> list[str]:
    errors: list[str] = []
    deps = cargo_normal_deps(package)
    for dep, reason in sorted(forbidden.items()):
        if dep in deps and dep not in exceptions:
            errors.append(
                f"[{package} deps] forbidden dependency '{dep}' detected ({reason}). "
                f"Remove it or add an explicit rationale in {Path(__file__).name}."
            )
    for dep in sorted(exceptions):
        if dep not in deps or dep not in forbidden:
            errors.append(
                f"[{package} deps] stale exception '{dep}' is no longer needed; remove it."
            )
    return errors


def check_factor_dsl_sync() -> list[str]:
    errors: list[str] = []
    ast_path = ROOT / "crates/qsuite-factor/src/ast.rs"
    fc_path = ROOT / "tools/jq_reconcile/factor_core.py"

    ast_rs = ast_path.read_text(encoding="utf-8")
    m_b = re.search(r"define_builtins!\((.*?)\);\s*macro_rules! define_ops", ast_rs, re.S)
    if not m_b:
        return [f"[factor DSL sync] failed to parse define_builtins! in {ast_path}"]
    rs_fields = set(re.findall(r'"([a-z0-9_]+)"', m_b.group(1)))

    m_o = re.search(r"define_ops!\((.*?)\);\s*///", ast_rs, re.S)
    if not m_o:
        return [f"[factor DSL sync] failed to parse define_ops! in {ast_path}"]
    rs_ops: dict[str, int] = {}
    for m in re.finditer(r'\(\s*[A-Za-z0-9_]+,\s*"([a-z0-9_]+)",\s*(\d+),', m_o.group(1)):
        rs_ops[m.group(1)] = int(m.group(2))

    # Extract FIELDS and FUNCTIONS from factor_core.py without importing numpy.
    fc_lines = fc_path.read_text(encoding="utf-8").splitlines()
    start_idx = next(i for i, line in enumerate(fc_lines) if line.startswith("FIELDS = "))
    end_idx = next(i for i, line in enumerate(fc_lines[start_idx:], start_idx) if line.startswith("def "))
    block = "\n".join(fc_lines[start_idx:end_idx])
    block = re.sub(r"COMPARISONS\s*=\s*\{.*?\}", "COMPARISONS = {}", block, flags=re.S)
    ns: dict[str, object] = {"re": re}
    exec(block, ns)
    fc_fields = set(ns["FIELDS"].keys())  # type: ignore[attr-defined]
    fc_ops: dict[str, int] = dict(ns["FUNCTIONS"])  # type: ignore[arg-type]

    expected_fc_fields = rs_fields - set(JQ_UNSUPPORTED_FIELDS)
    missing_fields = sorted(expected_fc_fields - fc_fields)
    extra_fields = sorted(fc_fields - rs_fields)
    if missing_fields:
        errors.append(
            f"[factor DSL sync] fields in qsuite-factor missing from factor_core.py: {missing_fields}"
        )
    if extra_fields:
        errors.append(
            f"[factor DSL sync] stale fields in factor_core.py not in qsuite-factor: {extra_fields}"
        )

    expected_fc_ops = set(rs_ops) - set(JQ_UNSUPPORTED_OPS)
    missing_ops = sorted(expected_fc_ops - set(fc_ops))
    extra_ops = sorted(set(fc_ops) - set(rs_ops))
    if missing_ops:
        errors.append(
            f"[factor DSL sync] operators in qsuite-factor missing from factor_core.py: {missing_ops}"
        )
    if extra_ops:
        errors.append(
            f"[factor DSL sync] stale operators in factor_core.py not in qsuite-factor: {extra_ops}"
        )

    for op in sorted(set(rs_ops) & set(fc_ops)):
        if rs_ops[op] != fc_ops[op]:
            errors.append(
                f"[factor DSL sync] operator '{op}' arity mismatch: "
                f"qsuite-factor={rs_ops[op]}, factor_core.py={fc_ops[op]}"
            )

    for field in sorted(JQ_UNSUPPORTED_FIELDS):
        if field not in rs_fields or field in fc_fields:
            errors.append(
                f"[factor DSL sync] stale JQ_UNSUPPORTED_FIELDS entry '{field}'; remove it."
            )
    for op in sorted(JQ_UNSUPPORTED_OPS):
        if op not in rs_ops or op in fc_ops:
            errors.append(
                f"[factor DSL sync] stale JQ_UNSUPPORTED_OPS entry '{op}'; remove it."
            )

    return errors


def check_unsafe_allowlist() -> list[str]:
    errors: list[str] = []
    rs_re = re.compile(r"#!?\s*\[\s*allow\s*\([^]]*\bunsafe_code\b[^]]*\)\s*\]")
    toml_re = re.compile(r'^\s*unsafe_code\s*=\s*"allow"', re.M)

    found: set[str] = set()
    for base in ("crates", "bins"):
        for path in sorted((ROOT / base).rglob("*")):
            if not path.is_file():
                continue
            rel = path.relative_to(ROOT).as_posix()
            if path.suffix == ".rs":
                if rs_re.search(path.read_text(encoding="utf-8")):
                    found.add(rel)
            elif path.name == "Cargo.toml":
                if toml_re.search(path.read_text(encoding="utf-8")):
                    found.add(rel)

    for rel in sorted(found - set(UNSAFE_ALLOWLIST)):
        errors.append(
            f"[unsafe_code] unapproved unsafe_code allow in '{rel}'. "
            f"Remove it or add to UNSAFE_ALLOWLIST in {Path(__file__).name} with rationale."
        )
    for rel in sorted(set(UNSAFE_ALLOWLIST) - found):
        errors.append(
            f"[unsafe_code] stale UNSAFE_ALLOWLIST entry '{rel}' no longer allows unsafe_code; remove it."
        )
    return errors


def check_fixed_point_float_allowlist() -> list[str]:
    errors: list[str] = []
    float_re = re.compile(
        r"#!?\s*\[\s*allow\s*\([^]]*\bclippy::float_(?:arithmetic|cmp|cmp_const)\b[^]]*\)\s*\]"
    )
    found: set[str] = set()
    for d in FIXED_POINT_DIRS:
        base = ROOT / d
        if not base.exists():
            continue
        for path in sorted(base.rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            if float_re.search(path.read_text(encoding="utf-8")):
                found.add(rel)

    for rel in sorted(found - set(FLOAT_ALLOWLIST_IN_FIXED_POINT_DIRS)):
        errors.append(
            f"[fixed-point float guard] unapproved clippy::float_* allow in '{rel}'. "
            f"Keep quote storage, matching, and cash accounting strictly fixed-point, "
            f"or add to FLOAT_ALLOWLIST_IN_FIXED_POINT_DIRS in {Path(__file__).name} with rationale."
        )
    for rel in sorted(set(FLOAT_ALLOWLIST_IN_FIXED_POINT_DIRS) - found):
        errors.append(
            f"[fixed-point float guard] stale allowlist entry '{rel}'; remove it."
        )
    return errors


def check_worker_proto_admission_guard() -> list[str]:
    """Forbid bare `.new_session(` calls in qsuite-worker-proto kernels outside kernel.rs entrypoints."""
    errors: list[str] = []
    proto_src = ROOT / "crates/qsuite-worker-proto/src"
    allowed = {"crates/qsuite-worker-proto/src/kernel.rs"}
    call_re = re.compile(r"\.new_session\s*\(")
    for path in sorted(proto_src.rglob("*.rs")):
        rel = path.relative_to(ROOT).as_posix()
        if rel in allowed:
            continue
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if call_re.search(line):
                errors.append(
                    f"[admission bypass guard] unapproved `.new_session(` in '{rel}:{lineno}'. "
                    f"Use `self.data.fork_admitted_session()` or `self.data.session_factory().open()` "
                    f"so ChunkAdmission (manifest_id + memory guard) is inherited."
                )
    return errors


def main() -> int:
    checks = [
        ("qworker stateless dependency boundary", lambda: check_forbidden_deps("qworker", QWORKER_FORBIDDEN_DEPS, QWORKER_DEP_EXCEPTIONS)),
        ("qsuite thin CLI dependency boundary", lambda: check_forbidden_deps("qsuite", QSUITE_CLI_FORBIDDEN_DEPS, QSUITE_CLI_DEP_EXCEPTIONS)),
        ("qsuite-factor vs factor_core.py DSL sync", check_factor_dsl_sync),
        ("unsafe_code allowlist", check_unsafe_allowlist),
        ("fixed-point domain float_* allowlist", check_fixed_point_float_allowlist),
        ("worker-proto ChunkAdmission inheritance guard", check_worker_proto_admission_guard),
    ]

    all_errors: list[str] = []
    for title, fn in checks:
        errs = fn()
        if errs:
            print(f"FAIL  {title}")
            for err in errs:
                print(f"  - {err}")
            all_errors.extend(errs)
        else:
            print(f"PASS  {title}")

    if all_errors:
        print(f"\nInvariant guard failed with {len(all_errors)} violation(s).", file=sys.stderr)
        return 1
    print("\nAll architectural invariant guards passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
