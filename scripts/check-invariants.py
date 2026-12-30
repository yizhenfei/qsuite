#!/usr/bin/env python3
"""Offline architectural invariant guards for QSuite.

These guards enforce key boundaries documented in AGENTS.md and docs/design/
so regressions cannot slip in silently. Every allowlist/exception table is
declarative and paired with a rationale: when a legitimate architectural change
requires a new exception, update the table in the same PR with a clear reason.
Stale exceptions are also reported as errors to prevent gradual guardrail rot.
"""

from __future__ import annotations

import ast
import re
import subprocess
import sys
import tomllib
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
    "qsuite-factor-service": "qworker must not depend on SQLite service/store crates (AGENTS.md)",
    "qsuite-backtest-store": "qworker must not depend on SQLite store crates (AGENTS.md)",
    "qsuite-ingest": "qworker must not depend on market ingestion crates (AGENTS.md)",
    "qsuite-jobs": "keep control-plane and compilation services out of qworker",
    "qsuite-research": "keep control-plane and compilation services out of qworker",
    "qsuite-mining": "keep control-plane and compilation services out of qworker",
    "qsuite-gp": "keep STGP evolution orchestration out of stateless qworker",
    "qsuite-pricing": "keep control-plane and compilation services out of qworker",
    "qsuite-strategy-compiler": "keep control-plane and compilation services out of qworker",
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
    "qsuite-risk-cne5": "bins/qsuite must not embed compute engines",
    "qsuite-backtest": "bins/qsuite must not embed compute engines",
    "qsuite-gru": "bins/qsuite must remain a thin remote client",
    "qsuite-combine": "bins/qsuite must remain a thin remote client",
    "qsuite-mining": "bins/qsuite must remain a thin remote client",
    "qsuite-gp": "bins/qsuite must remain a thin remote client",
    "qsuite-research": "bins/qsuite must remain a thin remote client",
    "qsuite-jobs": "bins/qsuite must remain a thin remote client",
    "qsuite-strategy-compiler": "bins/qsuite must remain a thin remote client",
    "qsuite-data-engine": "bins/qsuite must remain a thin remote client",
    "qsuite-store": "bins/qsuite must remain a thin remote client",
    "qsuite-ingest": "bins/qsuite must remain a thin remote client",
    "qsuite-pricing": "bins/qsuite must remain a thin remote client",
    "qsuite-factor-service": "bins/qsuite must remain a thin remote client",
}
QSUITE_CLI_DEP_EXCEPTIONS: dict[str, str] = {}

SQLITE_FORBIDDEN_DEPS: dict[str, str] = {
    "rusqlite": "compute and orchestration crates must not link/import SQLite directly",
    "libsqlite3-sys": "compute and orchestration crates must not link SQLite directly",
}
NO_SQLITE_COMPUTE_CRATES: tuple[str, ...] = (
    "qsuite-risk-cne5",
    "qsuite-factor",
    "qsuite-eval",
    "qsuite-combine",
    "qsuite-gru",
    "qsuite-gp",
)
NO_DIRECT_SQLITE_ORCHESTRATION_CRATES: tuple[str, ...] = (
    "qsuite-research",
    "qsuite-mining",
)

FACTOR_TYPES_FORBIDDEN_DEPS: dict[str, str] = {
    "qsuite-backtest-types": "factor and backtest contracts must remain independent",
    "qsuite-strategy-sdk": "qsuite-factor-types must stay decoupled from strategy SDK",
    "qsuite-strategy-sdk-macros": "qsuite-factor-types must stay decoupled from strategy SDK macros",
    "qsuite-llm-client": "qsuite-factor-types must not depend on outbound LLM clients",
    "ureq": "qsuite-factor-types must not bundle outbound HTTP clients",
    "reqwest": "qsuite-factor-types must not bundle outbound HTTP clients",
    "rusqlite": "qsuite-factor-types must not link SQLite",
    "libsqlite3-sys": "qsuite-factor-types must not link SQLite",
    "rand": "search RNG belongs in orchestration crates, not qsuite-factor-types",
    "rand_chacha": "search RNG belongs in orchestration crates, not qsuite-factor-types",
    "zstd": "compression codecs must stay gated behind opt-in feature `codec`",
    "flate2": "compression codecs must stay gated behind opt-in feature `codec`",
}
FACTOR_TYPES_FORBIDDEN_DIRECT_DEPS: dict[str, str] = {
    "toml": "TOML parsing/migration belongs in callers/qsuite-mining, not runtime qsuite-factor-types (qsuite-factor pulls it transitively)",
    "rust_decimal": "backtest decimal types belong in qsuite-backtest-types, not qsuite-factor-types (qsuite-core pulls it transitively)",
}

BACKTEST_TYPES_FORBIDDEN_DEPS: dict[str, str] = {
    "qsuite-factor-types": "qsuite-backtest-types must stay decoupled from factor-domain contracts",
    "qsuite-factor": "qsuite-backtest-types must stay decoupled from factor DSL",
    "qsuite-llm-client": "qsuite-backtest-types must not depend on outbound LLM clients",
    "ureq": "qsuite-backtest-types must not bundle outbound HTTP clients",
    "reqwest": "qsuite-backtest-types must not bundle outbound HTTP clients",
    "rusqlite": "qsuite-backtest-types must not link SQLite",
    "libsqlite3-sys": "qsuite-backtest-types must not link SQLite",
    "zstd": "qsuite-backtest-types must not pull compression codecs",
    "flate2": "qsuite-backtest-types must not pull compression codecs",
    "rand": "qsuite-backtest-types must not pull RNG crates",
    "rand_chacha": "qsuite-backtest-types must not pull RNG crates",
    "toml": "qsuite-backtest-types must not pull TOML crates",
}

LEAF_TYPES_DIRS: tuple[str, ...] = (
    "crates/qsuite-factor-types/src",
    "crates/qsuite-backtest-types/src",
)

UNIQUE_TABLE_INSERT_OWNERS: dict[str, set[str]] = {
    "factor_cne5_evals": {"crates/qsuite-factor-service/src/store/cne5.rs"},
    "factors": {"crates/qsuite-factor-service/src/store/register.rs"},
    "expr_candidates": {"crates/qsuite-factor-service/src/store/register.rs"},
    "mining_arena_factors": {"crates/qsuite-factor-service/src/store/mining_arenas.rs"},
    "mining_arena_rejections": {"crates/qsuite-factor-service/src/store/mining_arenas.rs"},
}
FACTOR_SERVICE_OWNED_TABLES: frozenset[str] = frozenset(
    {
        "factors",
        "factor_parents",
        "factor_expr_analysis",
        "expr_candidates",
        "factor_evals",
        "factor_cne5_evals",
        "factor_top5_screens",
        "factor_fingerprints",
        "factor_combine_specs",
        "factor_combine_segment_models",
        "factor_gru_specs",
        "factor_gru_segment_models",
        "factor_curations",
        "factor_curation_runs",
        "mining_arenas",
        "mining_arena_factors",
        "mining_arena_rejections",
        "mining_arena_import_runs",
        "mining_arena_import_items",
        "mining_runs",
        "mining_attempts",
        "mining_messages",
        "studies",
        "study_segments",
        "study_phases",
        "study_factors",
        "study_segment_evals",
        "study_factor_sets",
        "study_factor_set_items",
        "study_factor_set_arena_versions",
        "study_factor_set_arena_members",
        "study_factor_set_slices",
        "gp_generation_stats",
        "gp_mining_elites",
    }
)
BACKTEST_STORE_OWNED_TABLES: frozenset[str] = frozenset(
    {
        "strategies",
        "strategy_builds",
        "backtest_runs",
        "backtest_phase_groups",
    }
)
CROSS_CRATE_FORBIDDEN_WRITES: dict[str, frozenset[str]] = {
    "crates/qsuite-jobs/src/": FACTOR_SERVICE_OWNED_TABLES | BACKTEST_STORE_OWNED_TABLES,
    "bins/qsuited/src/": FACTOR_SERVICE_OWNED_TABLES | BACKTEST_STORE_OWNED_TABLES,
    "crates/qsuite-research/src/": FACTOR_SERVICE_OWNED_TABLES | BACKTEST_STORE_OWNED_TABLES,
    "crates/qsuite-mining/src/": FACTOR_SERVICE_OWNED_TABLES | BACKTEST_STORE_OWNED_TABLES,
    "crates/qsuite-factor-service/src/": BACKTEST_STORE_OWNED_TABLES,
}

# 3. tools/jq_reconcile/factor_core.py must stay synchronized with qsuite-factor DSL.
#    Add an entry here ONLY when a QSuite-exclusive field/operator intentionally
#    has no JoinQuant equivalent.
JQ_UNSUPPORTED_FIELDS: dict[str, str] = {
    "taker_buy_vol": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "taker_buy_amount": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "net_taker_vol": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "taker_buy_ratio": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "trade_count": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "mark_close": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "index_close": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "spot_close": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "spot_volume": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "perp_basis": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "funding_rate": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "open_interest": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "open_interest_value": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "top_ls_pos_ratio": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "top_ls_acc_ratio": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "global_ls_acc_ratio": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "taker_ls_vol_ratio": "Crypto-market exclusive builtin field with no JoinQuant A-share equivalent; reconciled via tools/crypto_reconcile/.",
    "id_ret_first30m": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_ret_last30m": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_vol_share_first30m": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_vol_share_last30m": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_vol": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_skew": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_kurt": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_down_vol_share": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_corr_close_vol": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_corr_ret_vol": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_corr_ret_vol_lag1": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_smart_vwap_ratio": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_smart_q_vwap_ratio": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_up_vol_share": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_amihud": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
    "id_path_efficiency": "Intraday-aggregated daily feature derived from local canonical minute_bar; not part of JoinQuant daily reconciliation.",
}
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
    "crates/qsuite-pricing",
    "crates/qsuite-strategy-sdk",
    "crates/qsuite-core",
    "crates/qsuite-store",
    "crates/qsuite-ingest",
    "crates/qsuite-storage",
    "crates/qsuite-backtest-store",
    "crates/qsuite-backtest",
)
FLOAT_ALLOWLIST_IN_FIXED_POINT_DIRS: dict[str, str] = {
    "crates/qsuite-strategy-sdk/src/stats.rs:stats": "Dimensionless returns and risk statistics only",
    "crates/qsuite-strategy-sdk/src/types.rs:to_f64": "Explicit to_f64 for strategy analysis only",
    "crates/qsuite-strategy-sdk/src/types.rs:funding_rate_opt": "Explicit funding_rate_opt conversion for strategy analytics only",
    "crates/qsuite-backtest/src/metrics.rs": (
        "Post-trade portfolio analytics (Sharpe/Sortino/volatility); "
        "does not touch quote storage, order matching, or cash ledger"
    ),
    "crates/qsuite-backtest/src/crypto/metrics.rs": (
        "Post-trade portfolio analytics (Sharpe/Sortino/volatility); "
        "does not touch quote storage, order matching, or cash ledger"
    ),
    "crates/qsuite-backtest-store/src/store/runs.rs": (
        "Post-trade phase-group summary statistics (mean/stddev/spread of CAGR/Sharpe/MaxDD/Calmar); "
        "does not touch quote storage, order matching, or cash ledger"
    ),
    "crates/qsuite-ingest/src/intraday/aggregate.rs": (
        "Dimensionless intraday statistical aggregates only; "
        "does not touch quote storage, order matching, or cash ledger"
    ),
}


def cargo_normal_deps(package: str, *, no_default_features: bool = False) -> set[str]:
    cmd = [
        "cargo",
        "tree",
        "-p",
        package,
        *(["--no-default-features"] if no_default_features else []),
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
        check=False,
        capture_output=True,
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
    *,
    no_default_features: bool = False,
) -> list[str]:
    errors: list[str] = []
    deps = cargo_normal_deps(package, no_default_features=no_default_features)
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


def check_forbidden_direct_deps(
    package: str,
    forbidden: dict[str, str],
    exceptions: dict[str, str],
) -> list[str]:
    manifest = ROOT / "crates" / package / "Cargo.toml"
    if not manifest.is_file():
        return []
    data = tomllib.loads(manifest.read_text(encoding="utf-8"))
    deps = set((data.get("dependencies") or {}).keys())
    errors: list[str] = []
    for dep, reason in sorted(forbidden.items()):
        if dep in deps and dep not in exceptions:
            errors.append(
                f"[{package} direct deps] forbidden dependency '{dep}' in [dependencies] ({reason}). "
                f"Move to [dev-dependencies] or remove it."
            )
    for dep in sorted(exceptions):
        if dep not in deps or dep not in forbidden:
            errors.append(
                f"[{package} direct deps] stale exception '{dep}' is no longer needed; remove it."
            )
    return errors


_RUST_TOKEN_RE = re.compile(
    r'(?P<comment>//[^\n]*|/\*.*?\*/)|(?P<string>\b[bc]?r(?P<hashes>#{0,255})"(?P<raw>.*?)"(?P=hashes)|"(?P<quoted>(?:\\.|[^"\\])*)")',
    re.DOTALL,
)
_SQL_INSERT_RE = re.compile(
    r"\b(?:INSERT\s+(?:OR\s+(?:ABORT|FAIL|IGNORE|REPLACE|ROLLBACK)\s+)?INTO|REPLACE\s+INTO)\s+([a-z_][a-z0-9_]*)\b",
    re.IGNORECASE,
)
_SQL_UPDATE_RE = re.compile(
    r"\bUPDATE\s+(?:OR\s+(?:ABORT|FAIL|IGNORE|REPLACE|ROLLBACK)\s+)?([a-z_][a-z0-9_]*)\s+SET\b",
    re.IGNORECASE,
)
_SQL_DELETE_RE = re.compile(
    r"\bDELETE\s+FROM\s+([a-z_][a-z0-9_]*)\b",
    re.IGNORECASE,
)


def _skip_write_owner_file(rel: str, path: Path) -> bool:
    name = path.name
    if "tests" in path.parts or name == "tests.rs" or name.endswith("_tests.rs"):
        return True
    if name == "convergence.rs" or name.startswith(("migrate_", "upgrade_")):
        return True
    return False


def check_sql_table_write_owners() -> list[str]:
    errors: list[str] = []
    for base in ("crates", "bins"):
        base_dir = ROOT / base
        if not base_dir.is_dir():
            continue
        for path in sorted(base_dir.rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            if _skip_write_owner_file(rel, path):
                continue
            source = _strip_cfg_test_modules(path.read_text(encoding="utf-8"))
            forbidden_tables: frozenset[str] = frozenset()
            for prefix, tables in CROSS_CRATE_FORBIDDEN_WRITES.items():
                if rel.startswith(prefix):
                    forbidden_tables = tables
                    break
            for match in _RUST_TOKEN_RE.finditer(source):
                if match.group("comment") is not None:
                    continue
                literal = match.group("raw")
                if literal is None:
                    literal = match.group("quoted") or ""
                if not literal:
                    continue
                line = source.count("\n", 0, match.start()) + 1
                for m in _SQL_INSERT_RE.finditer(literal):
                    table = m.group(1).lower()
                    owners = UNIQUE_TABLE_INSERT_OWNERS.get(table)
                    if owners is not None and rel not in owners:
                        owner_list = ", ".join(sorted(owners))
                        errors.append(
                            f"[SQL write owner] {rel}:{line}: INSERT/REPLACE INTO '{table}' is only allowed in {owner_list}"
                        )
                    if table in forbidden_tables:
                        errors.append(
                            f"[SQL write owner] {rel}:{line}: cross-crate INSERT/REPLACE INTO '{table}' is forbidden"
                        )
                if forbidden_tables:
                    for op, regex in (("UPDATE", _SQL_UPDATE_RE), ("DELETE FROM", _SQL_DELETE_RE)):
                        for m in regex.finditer(literal):
                            table = m.group(1).lower()
                            if table in forbidden_tables:
                                errors.append(
                                    f"[SQL write owner] {rel}:{line}: cross-crate {op} '{table}' is forbidden"
                                )
    return errors


def check_factor_dsl_sync() -> list[str]:
    errors: list[str] = []
    ast_path = ROOT / "crates/qsuite-factor/src/ast.rs"
    fc_path = ROOT / "tools/jq_reconcile/factor_core.py"

    ast_rs = ast_path.read_text(encoding="utf-8")
    m_b = re.search(
        r"define_builtins!\((.*?)\);\s*macro_rules! define_ops", ast_rs, re.DOTALL
    )
    if not m_b:
        return [f"[factor DSL sync] failed to parse define_builtins! in {ast_path}"]
    rs_fields = set(re.findall(r'"([a-z0-9_]+)"', m_b.group(1)))

    m_o = re.search(r"define_ops!\((.*?)\);\s*///", ast_rs, re.DOTALL)
    if not m_o:
        return [f"[factor DSL sync] failed to parse define_ops! in {ast_path}"]
    rs_ops: dict[str, int] = {}
    for m in re.finditer(
        r'\(\s*[A-Za-z0-9_]+,\s*"([a-z0-9_]+)",\s*(\d+),', m_o.group(1)
    ):
        rs_ops[m.group(1)] = int(m.group(2))

    # Extract FIELDS and FUNCTIONS from factor_core.py without importing numpy.
    fc_lines = fc_path.read_text(encoding="utf-8").splitlines()
    start_idx = next(
        i for i, line in enumerate(fc_lines) if line.startswith("FIELDS = ")
    )
    end_idx = next(
        i
        for i, line in enumerate(fc_lines[start_idx:], start_idx)
        if line.startswith("def ")
    )
    block = "\n".join(fc_lines[start_idx:end_idx])
    block = re.sub(
        r"COMPARISONS\s*=\s*\{.*?\}", "COMPARISONS = {}", block, flags=re.DOTALL
    )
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


FACTOR_AST_LEXICAL_SCAN_ALLOWLIST = (
    "crates/qsuite-factor/src/",
    "crates/qsuite-gp/src/tree.rs",
)


def check_factor_ast_lexical_scan() -> list[str]:
    """Forbid ad-hoc AST scans combining ExprKind::Ident and BuiltinField::from_ident.

    Callers outside the factor compiler and GP env-first inliner must use
    FactorSpec::referenced_builtins() or CheckedFactor::fields so shadowed
    local parameter/step names are never misclassified as built-in fields.
    """
    errors: list[str] = []
    for base in ("crates", "bins"):
        base_dir = ROOT / base
        if not base_dir.is_dir():
            continue
        for path in sorted(base_dir.rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            if rel in FACTOR_AST_LEXICAL_SCAN_ALLOWLIST or any(
                prefix.endswith("/") and rel.startswith(prefix)
                for prefix in FACTOR_AST_LEXICAL_SCAN_ALLOWLIST
            ):
                continue
            source = _strip_rust_comments_and_strings(
                _strip_cfg_test_modules(path.read_text(encoding="utf-8"))
            )
            if "ExprKind::Ident" in source and "BuiltinField::from_ident" in source:
                errors.append(
                    f"[factor AST lexical scan] {rel}: combines ExprKind::Ident with "
                    "BuiltinField::from_ident; use FactorSpec::referenced_builtins() or "
                    "CheckedFactor::fields instead"
                )
    return errors


def lint_overrides(dirs: tuple[str, ...], group: str, lint: str) -> set[str]:
    """Check source overrides (including cfg_attr) and Cargo's string/table forms."""
    found = set()
    manifests = {ROOT / "Cargo.toml"}
    prefix = r"clippy\s*::\s*" if group == "clippy" else ""
    override = re.compile(
        rf"#!?\s*\[\s*(?:cfg_attr\s*\([^]]*?)?\b(?:allow|expect|warn)\s*\("
        rf"[^)]*?\b{prefix}(?:{lint})\b"
    )
    for directory in dirs:
        base = ROOT / directory
        manifests.update(base.rglob("Cargo.toml"))
        for path in base.rglob("*.rs"):
            source = path.read_text(encoding="utf-8")
            rel = path.relative_to(ROOT).as_posix()
            if group == "clippy" and rel == "crates/qsuite-strategy-sdk/src/types.rs":
                # Do not exempt any other conversion or arithmetic in the SDK.
                source, count = re.subn(
                    r'#\[expect\(\s*clippy::float_arithmetic,\s*reason\s*=\s*"[^"]+"\s*\)\]'
                    r"(?=\s*pub fn to_f64\(self\) -> f64)",
                    "",
                    source,
                    count=2,
                )
                if count:
                    found.add(f"{rel}:to_f64")
                source, funding_count = re.subn(
                    r'#\[expect\(\s*clippy::float_arithmetic,\s*reason\s*=\s*"[^"]+"\s*\)\]'
                    r"(?=\s*pub fn funding_rate_opt\(&self\) -> Option<f64>)",
                    "",
                    source,
                    count=1,
                )
                if funding_count:
                    found.add(f"{rel}:funding_rate_opt")
            if group == "clippy" and rel == "crates/qsuite-strategy-sdk/src/stats.rs":
                key = f"{rel}:stats"
                reason = re.escape(FLOAT_ALLOWLIST_IN_FIXED_POINT_DIRS[key])
                source, count = re.subn(
                    r'(?m)^#!\[allow\(\s*clippy::float_arithmetic,\s*reason\s*=\s*"'
                    + reason
                    + r'"\s*\)\]',
                    "",
                    source,
                    count=1,
                )
                if count:
                    found.add(key)
            if override.search(source):
                found.add(rel)
    for path in manifests:
        cargo = tomllib.loads(path.read_text(encoding="utf-8"))
        for table in (cargo, cargo.get("workspace", {})):
            for key, value in table.get("lints", {}).get(group, {}).items():
                level = value.get("level") if isinstance(value, dict) else value
                if re.fullmatch(lint, key.replace("-", "_")) and level not in (
                    "deny",
                    "forbid",
                ):
                    found.add(path.relative_to(ROOT).as_posix())
    return found


def check_exceptions(label: str, found: set[str], allowed: dict[str, str]) -> list[str]:
    return [
        f"[{label}] unapproved exception: {key}"
        for key in sorted(found - allowed.keys())
    ] + [
        f"[{label}] stale exception: {key} ({allowed[key]}); remove it."
        for key in sorted(allowed.keys() - found)
    ]


def check_unsafe_allowlist() -> list[str]:
    found = lint_overrides(("crates", "bins"), "rust", "unsafe_code")
    return check_exceptions("unsafe_code", found, UNSAFE_ALLOWLIST)


def check_fixed_point_float_allowlist() -> list[str]:
    found = lint_overrides(FIXED_POINT_DIRS, "clippy", r"float_\w+")
    return check_exceptions(
        "fixed-point float", found, FLOAT_ALLOWLIST_IN_FIXED_POINT_DIRS
    )


# File-level exceptions are limited to offline CLI modules and a dedicated test module.
DB_OPEN_EXCEPTIONS = {
    "bins/qsuited/src/storage_cli.rs": "offline storage CLI",
    "crates/qsuite-jobs/src/maintenance_tests.rs": "WAL contention fixtures",
}
MONITOR = "crates/qsuite-jobs/src/manager/monitor.rs"


def check_shared_pool() -> list[str]:
    found = set()
    errors = []
    opens = re.compile(r"\b(?:open_cli\w*|Connection\s*::\s*open\w*)\s*\(")
    for directory in ("bins/qsuited/src", "crates/qsuite-jobs/src"):
        for path in sorted((ROOT / directory).rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            source = path.read_text(encoding="utf-8")
            if rel == MONITOR:
                # Only the cfg(test) module may create fixture databases.
                source = re.sub(
                    r"(?ms)^#\[cfg\(test\)\]\s*mod tests\s*\{.*?^\}", "", source
                )
            for match in opens.finditer(source):
                if rel in DB_OPEN_EXCEPTIONS:
                    found.add(rel)
                else:
                    line = source.count("\n", 0, match.start()) + 1
                    errors.append(
                        f"[shared pool] {rel}:{line}: use from_pool or a transaction"
                    )
    return errors + check_exceptions("shared pool", found, DB_OPEN_EXCEPTIONS)


BLOB_EXCEPTIONS: dict[str, str] = {}


def rust_items(source: str, start: int) -> tuple[list[str], int]:
    """Split a delimited Rust list only at commas in its outermost scope."""
    close = {"(": ")", "[": "]", "{": "}", "<": ">"}
    ends = [close[source[start]]]
    begin = start + 1
    items = []
    for token in re.finditer(r"->|[<>{}()[\],]", source[begin:]):
        char = token.group()
        pos = begin + token.start()
        if char in close:
            ends.append(close[char])
            continue
        if char == ends[-1]:
            ends.pop()
            if ends:
                continue
        elif char != "," or len(ends) != 1:
            continue
        item = source[start + 1 : pos].strip()
        if item:
            items.append(item)
        start = pos
        if not ends:
            return items, pos + 1
    raise ValueError("unterminated Rust field list")


def wire_field(item: str) -> str | None:
    """Strip field visibility and attributes. Only an unconditional serde skip exempts it."""
    while item.startswith("#["):
        _, end = rust_items(item, 1)
        attr = item[2 : end - 1].strip()
        if serde := re.match(r"serde\s*\(", attr):
            options, _ = rust_items(attr, serde.end() - 1)
            if "skip" in options:
                return None
        item = item[end:].lstrip()
    return re.sub(r"^pub\b(?:\s*\([^)]*\))?\s*", "", item)


def direct_type_aliases(source: str) -> dict[str, str]:
    """Collect file-scope, non-generic type aliases (excludes impl/trait/fn/mod bodies)."""
    aliases: dict[str, str] = {}
    depth = 0
    pos = 0
    alias_re = re.compile(
        r"\b(?:pub\b(?:\s*\([^)]*\))?\s+)?type\s+([A-Za-z_]\w*)\s*=\s*([^;]+);"
    )
    while pos < len(source):
        if depth == 0 and (match := alias_re.match(source, pos)):
            aliases[match[1]] = match[2].strip()
            pos = match.end()
            continue
        char = source[pos]
        if char == "{":
            depth += 1
        elif char == "}" and depth > 0:
            depth -= 1
        pos += 1
    return aliases


def generic_type_params(params: list[str]) -> set[str]:
    """Extract declared type parameter names (ignoring lifetimes and const params)."""
    names = set()
    for param in params:
        param = param.strip()
        if not param or param.startswith("'") or re.match(r"^const\b", param):
            continue
        if match := re.match(r"^([A-Za-z_]\w*)", param):
            names.add(match[1])
    return names


def contains_byte_vec(
    type_expr: str,
    aliases: dict[str, str],
    shadowed: set[str],
    seen: frozenset[str] = frozenset(),
) -> bool:
    """Return True if type_expr directly contains Vec<u8> or resolves to one via file-scope aliases."""
    if re.search(r"\bVec\s*<\s*u8\s*,?\s*>", type_expr):
        return True
    if not aliases:
        return False
    for match in re.finditer(r"(?<![:\w])([A-Za-z_]\w*)(?!\s*::|\s*<)", type_expr):
        ident = match[1]
        if ident in aliases and ident not in shadowed and ident not in seen:
            if contains_byte_vec(aliases[ident], aliases, shadowed, seen | {ident}):
                return True
    return False


def unskipped_blobs(source: str, protocol: bool) -> set[str]:
    """Inspect struct fields and each enum variant, including positional payloads."""
    # Ignore comments, doc examples and delimiters or words like 'skip' in strings.
    source = re.sub(
        r'//[^\n]*|/\*.*?\*/|\br(?P<hashes>#{0,255})".*?"(?P=hashes)|"(?:\\.|[^"\\])*"',
        " ",
        source,
        flags=re.DOTALL,
    )
    aliases = direct_type_aliases(source)
    types = re.compile(
        r"((?:#\[[^]]*\]\s*)*)(?:pub(?:\([^)]*\))?\s+)?\b(struct|enum)\s+(\w+)\s*"
    )
    missing = set()

    def inspect_fields(name: str, body: str, shadowed: set[str]) -> None:
        fields, _ = rust_items(body, 0)
        for ordinal, entry in enumerate(fields):
            field = wire_field(entry)
            if field is None:
                continue
            if body.startswith("{"):
                key, _, field = field.partition(":")
                key = key.strip()
            else:
                key = str(ordinal)
            if contains_byte_vec(field, aliases, shadowed):
                missing.add(f"{name}.{key}")

    for header in types.finditer(source):
        attrs, kind, name = header.groups()
        if not protocol and not re.search(r"\b(?:Serialize|Deserialize)\b", attrs):
            continue
        pos = header.end()
        shadowed: set[str] = set()
        if source.startswith("<", pos):
            params, pos = rust_items(source, pos)
            shadowed = generic_type_params(params)
        body = source[pos:].lstrip()
        if where := re.match(r"where\b[^{;]*(?=\{)", body):
            body = body[where.end() :]
        if not body.startswith(("{", "(")):
            continue
        if kind == "struct":
            inspect_fields(name, body, shadowed)
            continue
        variants, _ = rust_items(body, 0)
        for variant in variants:
            item = wire_field(variant)
            if item and (match := re.match(r"(\w+)\s*(?=[({])", item)):
                inspect_fields(f"{name}.{match[1]}", item[match.end() :], shadowed)
    return missing


def check_binary_attachments() -> list[str]:
    found = set()
    for directory in (
        "crates/qsuite-worker-proto/src",
        "crates/qsuite-factor-types/src",
        "crates/qsuite-backtest-types/src",
    ):
        for path in (ROOT / directory).rglob("*.rs"):
            rel = path.relative_to(ROOT).as_posix()
            for key in unskipped_blobs(
                path.read_text(encoding="utf-8"), path.name == "protocol.rs"
            ):
                found.add(f"{rel}:{key}")
    return check_exceptions(
        "binary attachments need #[serde(skip)]", found, BLOB_EXCEPTIONS
    )


def task_literals() -> tuple[set[str], set[str]]:
    """Follow the literal writers, including callbacks and the SQLite phase projection."""
    stages, waits = set(), set()
    roots = (
        "qsuite-jobs",
        "qsuite-factor-service",
        "qsuite-backtest-store",
        "qsuite-storage",
        "qsuite-research",
        "qsuite-worker-proto",
    )
    for crate in roots:
        for path in (ROOT / "crates" / crate / "src").rglob("*"):
            if (
                path.suffix not in (".rs", ".sql")
                or path.stem == "tests"
                or "tests" in path.parts
            ):
                continue
            source = path.read_text(encoding="utf-8")
            sql_writes = re.sub(r"(?i)\bWHERE\b[^;\"\n]*", "", source)
            stages.update(re.findall(r"\bstage\s*=\s*'([^']+)'", sql_writes))
            stages.update(
                re.findall(
                    r'\b(?:stage\s*[:=]\s*|update_stage\s*\(\s*)"([^"]+)"', source
                )
            )
            waits.update(re.findall(r"\bwait_reason\s*=\s*'([^']+)'", sql_writes))
            waits.update(
                re.findall(r'\bset_wait_reason\s*\([^()]*\(\s*"([^"]+)"', source)
            )
            for variant in re.findall(r"\bWaitReason::([A-Z]\w*)", source):
                waits.add(re.sub(r"(?<!^)(?=[A-Z])", "_", variant).lower())
            if crate == "qsuite-jobs":
                stages.update(
                    re.findall(r'TaskKind::\w+\s*=>\s*\(\s*"([^"]+)"\s*,\s*"', source)
                )
                if path.name == "background.rs":
                    stages.update(
                        re.findall(
                            r'\(\s*(?:Paused|Queued|Completed|Failed|Cancelled),\s*"([^"]+)"',
                            source,
                        )
                    )
                stages.update(re.findall(r"\?\d+,\s*'queued',\s*'([^']+)'", source))
                if path.name == "backend.rs":
                    for block in re.findall(
                        r"let reason = (.*?)state\.set\(reason\)", source, re.DOTALL
                    ):
                        waits.update(re.findall(r'Some\(\s*"([^"]+)"', block))
                        for variant in re.findall(r"\bWaitReason::([A-Z]\w*)", block):
                            waits.add(re.sub(r"(?<!^)(?=[A-Z])", "_", variant).lower())
            if crate == "qsuite-research":
                stages.update(
                    re.findall(
                        r'\b(?:cb|checkpoints\.commit|progress)\(\s*"([^"]+)"', source
                    )
                )
                if path.name == "curation_pipeline.rs":
                    for block in re.findall(r"let stage = (.*?);", source, re.DOTALL):
                        stages.update(re.findall(r'"([^"]+)"', block))
            if crate == "qsuite-worker-proto":
                stages.update(
                    re.findall(r'\bemit_progress\(\s*[^,]+,\s*"([^"]+)"', source)
                )
            if crate == "qsuite-factor-service":
                for block in re.findall(r"let next_stage = (.*?);", source, re.DOTALL):
                    stages.update(re.findall(r'Some\(\s*"([^"]+)"', block))
                for block in re.findall(
                    r"controlled_enum!\(\s*(?:StudySeedRunPhase|ArenaImportRunPhase),(.*?)\);",
                    source,
                    re.DOTALL,
                ):
                    stages.update(re.findall(r'=>\s*"([^"]+)"', block))
    return stages, waits


def check_task_vocab() -> list[str]:
    stages, waits = task_literals()
    errors = []
    # Legacy waits remain readable, but all new writers must use translated keys.
    ui = (ROOT / "web/src/components/ConsoleUI.tsx").read_text(encoding="utf-8")
    keys = set(re.findall(r"^\s*(\w+):", ui, re.MULTILINE))
    for key in sorted(waits | {s for s in stages if s.isascii()}):
        if not key.isascii() or key not in keys:
            errors.append(f"[task vocabulary] expected a ConsoleUI key for {key!r}")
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


def _strip_cfg_test_modules(source: str) -> str:
    """Blank out #[cfg(test)] mod ... { ... } blocks while preserving line numbers."""
    pattern = re.compile(r"#\[cfg\(test\)\]\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{")
    out: list[str] = []
    pos = 0
    for match in pattern.finditer(source):
        if match.start() < pos:
            continue
        brace_idx = match.end() - 1
        end = _balanced_end(source, brace_idx)
        if end is None:
            continue
        out.append(source[pos : match.start()])
        out.append("".join("\n" if ch == "\n" else " " for ch in source[match.start() : end]))
        pos = end
    out.append(source[pos:])
    return "".join(out)


DOCKERFILE_WORKER_FORBIDDEN: tuple[tuple[str, str], ...] = (
    (r"\brustc\b", "rustc compiler"),
    (r"\bcargo\b", "cargo toolchain"),
    (r"\brustup\b", "rustup toolchain"),
    (r"\bnodejs\b", "Node.js runtime"),
    (r"\bnpm\b", "npm package manager"),
    (r"@openai/codex", "Codex CLI"),
    (r"\bpython3\b", "Python interpreter"),
    (r"/app/web/dist\b", "web console static assets"),
    (r"/out/qsuited\b", "qsuited control-plane binary"),
    (r"/out/qdata\b", "qdata ingestion binary"),
    (r"/out/qsuite\b", "qsuite CLI binary"),
)
DOCKERFILE_WORKER_ISOLATION_EXCEPTIONS: dict[str, str] = {}


def check_dockerfile_worker_isolation() -> list[str]:
    dockerfile = ROOT / "Dockerfile"
    if not dockerfile.is_file():
        return ["[dockerfile worker isolation] Dockerfile not found"]
    stages: dict[str, tuple[str, list[tuple[int, str]]]] = {}
    current_name: str | None = None
    from_re = re.compile(r"^\s*FROM\s+(?:--platform=\S+\s+)?(\S+)(?:\s+AS\s+(\S+))?", re.IGNORECASE)
    for lineno, line in enumerate(dockerfile.read_text(encoding="utf-8").splitlines(), 1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = from_re.match(line)
        if match:
            base, alias = match.group(1).lower(), (match.group(2) or "").lower()
            current_name = alias or base
            stages[current_name] = (base, [])
            continue
        if current_name is not None:
            stages[current_name][1].append((lineno, line))

    if "worker-runtime" not in stages:
        return ["[dockerfile worker isolation] stage 'worker-runtime' not found in Dockerfile"]

    found: set[str] = set()
    details: dict[str, str] = {}
    seen: set[str] = set()
    stage = "worker-runtime"
    while stage in stages and stage not in seen:
        seen.add(stage)
        parent, lines = stages[stage]
        for lineno, line in lines:
            for pattern, label in DOCKERFILE_WORKER_FORBIDDEN:
                if re.search(pattern, line):
                    key = f"{stage}:{label}"
                    found.add(key)
                    details[key] = f"Dockerfile:{lineno} ({line.strip()})"
        stage = parent

    errors = check_exceptions(
        "dockerfile worker isolation", found, DOCKERFILE_WORKER_ISOLATION_EXCEPTIONS
    )
    return [
        f"{err} at {details[key]}" if (key := err.split(": ", 1)[-1]) in details else err
        for err in errors
    ]


WRITE_TX_FORBIDDEN_IO: tuple[tuple[str, str], ...] = (
    (r"\bput_blob\s*\(", "put_blob"),
    (r"\bureq\s*::", "ureq::"),
    (r"\breqwest\s*::", "reqwest::"),
)
WRITE_TX_IO_EXCEPTIONS: dict[str, str] = {}


def check_write_tx_io_boundary() -> list[str]:
    tx_call_re = re.compile(r"\.write_tx(?:_finalizing|_mut)?\s*\(")
    found: set[str] = set()
    locations: dict[str, str] = {}
    for base_name in ("crates", "bins"):
        base = ROOT / base_name
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.rs")):
            if "tests" in path.parts or path.stem == "tests" or path.stem.endswith("_tests"):
                continue
            rel = path.relative_to(ROOT).as_posix()
            raw = path.read_text(encoding="utf-8")
            cleaned = _strip_cfg_test_modules(_strip_rust_comments_and_strings(raw))
            for match in tx_call_re.finditer(cleaned):
                open_paren = match.end() - 1
                end = _balanced_end(cleaned, open_paren)
                if end is None:
                    continue
                body = cleaned[open_paren:end]
                for pattern, token in WRITE_TX_FORBIDDEN_IO:
                    hit = re.search(pattern, body)
                    if hit:
                        line_no = cleaned.count("\n", 0, open_paren + hit.start()) + 1
                        key = f"{rel}:{token}"
                        found.add(key)
                        locations.setdefault(key, f"{rel}:{line_no}")
    errors = check_exceptions("write_tx IO boundary", found, WRITE_TX_IO_EXCEPTIONS)
    return [
        f"{err} (line {locations[key]})" if (key := err.split(": ", 1)[-1]) in locations else err
        for err in errors
    ]


def _pascal_to_snake(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


def _extract_rust_enum_variants_snake(source: str, enum_name: str) -> set[str]:
    cleaned = _strip_rust_comments_and_strings(source)
    match = re.search(rf"\bpub(?:\([^)]*\))?\s+enum\s+{re.escape(enum_name)}\s*\{{", cleaned)
    if not match:
        raise ValueError(f"Rust enum {enum_name} not found")
    brace_start = match.end() - 1
    end = _balanced_end(cleaned, brace_start)
    if end is None:
        raise ValueError(f"Unterminated Rust enum {enum_name}")
    body = cleaned[brace_start + 1 : end - 1]
    variants = set()
    for part in body.split(","):
        item = re.sub(r"#\[[^\]]*\]", "", part).strip()
        if not item:
            continue
        m = re.match(r"^([A-Z]\w*)", item)
        if m:
            variants.add(_pascal_to_snake(m.group(1)))
    return variants


def _extract_ts_union_literals(source: str, type_name: str) -> set[str]:
    match = re.search(
        rf"^export\s+type\s+{re.escape(type_name)}\s*=\s*(.*?);",
        source,
        re.MULTILINE | re.DOTALL,
    )
    if not match:
        raise ValueError(f"TS union type {type_name} not found")
    return set(re.findall(r"'([^']+)'|\"([^\"]+)\"", match.group(1))) and {
        a or b for a, b in re.findall(r"'([^']+)'|\"([^\"]+)\"", match.group(1))
    }


def _extract_ts_object_keys(source: str, type_name: str) -> set[str]:
    match = re.search(
        rf"^export\s+(?:type|interface)\s+{re.escape(type_name)}\s*(?:=\s*)?\{{(.*?)\}}",
        source,
        re.MULTILINE | re.DOTALL,
    )
    if not match:
        raise ValueError(f"TS object type {type_name} not found")
    keys = set()
    for line in match.group(1).splitlines():
        m = re.match(r"^\s*([A-Za-z_]\w*)\??\s*:", line)
        if m:
            keys.add(m.group(1))
    return keys


def _extract_auth_me_keys(source: str) -> list[set[str]]:
    match = re.search(r"\bpub(?:\([^)]*\))?\s+async\s+fn\s+auth_me\b[^{]*\{", source)
    if not match:
        raise ValueError("auth_me handler not found")
    brace_start = match.end() - 1
    end = _balanced_end(source, brace_start)
    if end is None:
        raise ValueError("unterminated auth_me handler")
    body = source[brace_start:end]
    key_sets: list[set[str]] = []
    for jm in re.finditer(r"json!\(\s*\{", body):
        obj_start = jm.end() - 1
        obj_end = _balanced_end(body, obj_start)
        if obj_end is None:
            continue
        obj = body[obj_start + 1 : obj_end - 1]
        keys = set(re.findall(r'"([a-z_][a-z0-9_]*)"\s*:', obj))
        if keys:
            key_sets.append(keys)
    return key_sets


def check_web_api_contract() -> list[str]:
    errors: list[str] = []
    ts_path = ROOT / "web/src/api/types.ts"
    task_types_path = ROOT / "crates/qsuite-storage/src/tasks/types.rs"
    auth_routes_path = ROOT / "bins/qsuited/src/http/auth_routes.rs"
    for p in (ts_path, task_types_path, auth_routes_path):
        if not p.is_file():
            return [f"[web api contract] required file missing: {p.relative_to(ROOT).as_posix()}"]

    ts_src = ts_path.read_text(encoding="utf-8")
    seen_decls: dict[str, int] = {}
    for match in re.finditer(r"^export\s+(?:interface|type)\s+([A-Za-z_]\w*)\b", ts_src, re.MULTILINE):
        name = match.group(1)
        seen_decls[name] = seen_decls.get(name, 0) + 1
    for name, count in sorted(seen_decls.items()):
        if count > 1:
            errors.append(
                f"[web api contract] duplicate exported type/interface '{name}' ({count}x) in web/src/api/types.ts"
            )

    rs_tasks = task_types_path.read_text(encoding="utf-8")
    for enum_name in ("TaskKind", "TaskStatus"):
        try:
            rs_vals = _extract_rust_enum_variants_snake(rs_tasks, enum_name)
            ts_vals = _extract_ts_union_literals(ts_src, enum_name)
        except ValueError as exc:
            errors.append(f"[web api contract] {exc}")
            continue
        if rs_vals != ts_vals:
            missing = sorted(rs_vals - ts_vals)
            extra = sorted(ts_vals - rs_vals)
            errors.append(
                f"[web api contract] {enum_name} mismatch: missing_in_ts={missing}, extra_in_ts={extra}"
            )

    try:
        ts_auth = _extract_ts_object_keys(ts_src, "AuthState")
        auth_branches = _extract_auth_me_keys(auth_routes_path.read_text(encoding="utf-8"))
        if not auth_branches:
            errors.append("[web api contract] no json!({...}) responses found in auth_me")
        for idx, rs_keys in enumerate(auth_branches, 1):
            if rs_keys != ts_auth:
                errors.append(
                    f"[web api contract] AuthState mismatch in auth_me branch #{idx}: "
                    f"missing_in_ts={sorted(rs_keys - ts_auth)}, extra_in_ts={sorted(ts_auth - rs_keys)}"
                )
    except ValueError as exc:
        errors.append(f"[web api contract] {exc}")

    return errors


IGNORED_TEST_ALLOWLIST: dict[str, str] = {
    "bins/qdata/tests/cli_integration.rs::live_calendar_sync_and_verify": "Live external network sync probe",
    "bins/qdata/tests/e2e_v1_regression.rs::live_v1_sample_sync_and_verify": "Live HTTP and BaoStock regression probe",
    "crates/qsuite-backtest-store/src/tests.rs::factor_writer_subprocess": "Helper entrypoint spawned by parent multiprocess test",
    "crates/qsuite-factor/src/ts_ops.rs::bench_rolling_panel_5568x1460": "Manual microbenchmark (5568x1460 panel)",
    "crates/qsuite-ingest/tests/index_constituent_ingest.rs::live_csi300_constituent_fetch_build_and_verify": "Live CSIndex/Sina/BaoStock network probe",
    "crates/qsuite-ingest/tests/index_daily_bar_ingest.rs::live_csi300_daily_bar_fetch_build_and_verify": "Live CSIndex/Sohu/Tencent network probe",
    "crates/qsuite-ingest/tests/industry_ingest.rs::live_sw": "Live Shenwan network probe",
    "crates/qsuite-ingest/tests/industry_ingest.rs::live_sina": "Live Sina network probe",
    "crates/qsuite-ingest/tests/industry_ingest.rs::live_f10": "Live Eastmoney F10 network probe",
    "crates/qsuite-ingest/tests/market_ingest.rs::live_market_2024": "Live BaoStock/Sohu/Sina network probe",
    "crates/qsuite-ingest/tests/security_reconcile.rs::live_security_sample_reconcile_and_publish": "Live security reconciliation probe",
    "crates/qsuite-ingest/tests/security_reconcile.rs::live_security_profiles_and_delisted_etfs_sample": "Live security profiles network probe",
    "crates/qsuite-mining/tests/live_probe.rs::deepseek_live_completion_probe": "Live DeepSeek API probe (requires API key)",
    "crates/qsuite-mining/tests/live_probe.rs::volcengine_coze_live_completion_probe": "Live Volcengine Ark Coze 2.2 API probe (requires API key)",
}


def check_ignored_tests() -> list[str]:
    ignore_re = re.compile(r"#\[\s*(?:cfg_attr\s*\([^]]*?\b)?ignore\b[^\]]*\]")
    fn_re = re.compile(
        r"(?:\s*#\[[^\]]*\])*\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)"
    )
    found: set[str] = set()
    for base_name in ("crates", "bins"):
        base = ROOT / base_name
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            cleaned = _strip_rust_comments_and_strings(path.read_text(encoding="utf-8"))
            for match in ignore_re.finditer(cleaned):
                fn_match = fn_re.match(cleaned, match.end())
                if fn_match:
                    found.add(f"{rel}::{fn_match.group(1)}")
                else:
                    lineno = cleaned.count("\n", 0, match.start()) + 1
                    found.add(f"{rel}:line{lineno}")
    return check_exceptions("ignored tests", found, IGNORED_TEST_ALLOWLIST)


FORBIDDEN_BLANKET_ALLOWS: frozenset[str] = frozenset(
    {"warnings", "clippy::all", "unused_must_use"}
)
FORBIDDEN_BLANKET_ALLOW_EXCEPTIONS: dict[str, str] = {}
PROD_UNUSED_ALLOW_RATCHET: dict[str, str] = {
    "crates/qsuite-data-engine/src/crypto.rs:unused_imports": "Legacy conditional crypto import; remove when refactored",
    "crates/qsuite-store/src/store.rs:dead_code": "Legacy store helper; remove when cleaned up",
    "crates/qsuite-worker-proto/src/kernel.rs:unused_mut": "Feature-gated backtest mutability (cfg_attr not(feature = backtest))",
}


def _iter_allow_lints(source: str) -> list[tuple[int, str]]:
    allow_re = re.compile(r"#!?\s*\[\s*(?:cfg_attr\s*\([^]]*?,\s*)?allow\s*\(([^)]*)\)")
    items: list[tuple[int, str]] = []
    for match in allow_re.finditer(source):
        lineno = source.count("\n", 0, match.start()) + 1
        for part in match.group(1).split(","):
            token = part.strip()
            if not token or token.startswith("reason"):
                continue
            normalized = re.sub(r"\s+", "", token).replace("-", "_")
            items.append((lineno, normalized))
    return items


def check_lint_suppressions() -> list[str]:
    blanket_found: set[str] = set()
    prod_unused_found: set[str] = set()
    for base_name in ("crates", "bins"):
        base = ROOT / base_name
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            cleaned = _strip_rust_comments_and_strings(path.read_text(encoding="utf-8"))
            for _lineno, lint in _iter_allow_lints(cleaned):
                if lint in FORBIDDEN_BLANKET_ALLOWS:
                    blanket_found.add(f"{rel}:{lint}")
            is_test_file = (
                "tests" in path.parts
                or path.stem == "tests"
                or path.stem.endswith("_tests")
            )
            if not is_test_file:
                prod_src = _strip_cfg_test_modules(cleaned)
                for _lineno, lint in _iter_allow_lints(prod_src):
                    if lint == "dead_code" or re.fullmatch(r"unused(?:_\w+)?", lint):
                        prod_unused_found.add(f"{rel}:{lint}")
    return check_exceptions(
        "blanket allow suppression", blanket_found, FORBIDDEN_BLANKET_ALLOW_EXCEPTIONS
    ) + check_exceptions(
        "prod unused/dead_code allow ratchet",
        prod_unused_found,
        PROD_UNUSED_ALLOW_RATCHET,
    )


def _is_trivial_rust_test_body(body: str) -> bool:
    stripped = re.sub(r"[\s;]+", "", body)
    if not stripped:
        return True
    return bool(
        re.fullmatch(
            r"return|assert!\(true\)|assert_eq!\(1,1\)|assert_eq!\(true,true\)",
            stripped,
        )
    )


def _is_trivial_py_stmt(stmt: ast.stmt) -> bool:
    if isinstance(stmt, ast.Pass):
        return True
    if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant):
        if stmt.value.value is Ellipsis:
            return True
    if isinstance(stmt, ast.Return) and stmt.value is None:
        return True
    if isinstance(stmt, ast.Assert) and isinstance(stmt.test, ast.Constant):
        if stmt.test.value is True:
            return True
    return False


def check_empty_test_bodies() -> list[str]:
    errors: list[str] = []
    test_attr_re = re.compile(r"#\[\s*(?:tokio::)?test\b(?:\s*\([^)]*\))?\s*\]")
    fn_sig_re = re.compile(
        r"(?:\s*#\[[^\]]*\])*\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)"
    )

    for base_name in ("crates", "bins"):
        base = ROOT / base_name
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            cleaned = _strip_rust_comments_and_strings(path.read_text(encoding="utf-8"))
            for match in test_attr_re.finditer(cleaned):
                fn_match = fn_sig_re.match(cleaned, match.end())
                if not fn_match:
                    continue
                fn_name = fn_match.group(1)
                brace_idx = cleaned.find("{", fn_match.end())
                semi_idx = cleaned.find(";", fn_match.end())
                if brace_idx == -1 or (semi_idx != -1 and semi_idx < brace_idx):
                    continue
                end = _balanced_end(cleaned, brace_idx)
                if end is None:
                    continue
                inner = cleaned[brace_idx + 1 : end - 1]
                if _is_trivial_rust_test_body(inner):
                    lineno = cleaned.count("\n", 0, match.start()) + 1
                    errors.append(
                        f"[empty test body] {rel}:{lineno}: Rust test '{fn_name}' is empty or trivially true"
                    )

    py_files: list[Path] = []
    for folder in ("scripts", "tools"):
        base = ROOT / folder
        if base.is_dir():
            py_files.extend(sorted(base.rglob("test_*.py")))
    for path in py_files:
        rel = path.relative_to(ROOT).as_posix()
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=rel)
        except SyntaxError as exc:
            errors.append(f"[empty test body] {rel}:{exc.lineno}: syntax error: {exc.msg}")
            continue
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if not node.name.startswith("test_"):
                continue
            body = list(node.body)
            if (
                body
                and isinstance(body[0], ast.Expr)
                and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)
            ):
                body = body[1:]
            if not body or all(_is_trivial_py_stmt(stmt) for stmt in body):
                errors.append(
                    f"[empty test body] {rel}:{node.lineno}: Python test '{node.name}' is empty or trivially true"
                )
    return errors


COVERAGE_EXCLUSION_EXCEPTIONS: dict[str, str] = {}

ASSERTIONLESS_TEST_RATCHET: dict[str, str] = {
    "bins/qdata/tests/e2e_v1_regression.rs:live_v1_sample_sync_and_verify": "legacy ratchet: delegates assertions to CLI subprocess exit status",
    "bins/qsuited/tests/storage_cli.rs:storage_migrate_is_rejected_as_unknown_subcommand": "legacy ratchet: delegates assertions to local fails() helper",
    "crates/qsuite-backtest-store/src/tests.rs:factor_writer_subprocess": "legacy ratchet: ignored child subprocess fixture",
    "crates/qsuite-backtest/src/metrics.rs:period_costs_and_trades_use_their_own_denominators": "legacy ratchet: delegates assertions to local helper",
    "crates/qsuite-eval/src/dedup.rs:average_universe_size_counts_empty_mask_dates": "legacy ratchet: delegates assertions to local helper",
    "crates/qsuite-factor/src/tests.rs:canonical_conditionals": "legacy ratchet: delegates assertions to local helper",
    "crates/qsuite-factor/src/ts_ops.rs:bench_rolling_panel_5568x1460": "legacy ratchet: ignored micro-benchmark",
    "crates/qsuite-lgbm/src/lib.rs:explicit_standard_library_directory_loads_when_present": "legacy ratchet: smoke loads optional native LightGBM library",
    "crates/qsuite-worker-proto/src/memory.rs:load_waiters_wait_for_detached_reservation": "legacy ratchet: delegates assertions to two_waiters_with_detached_reservation",
    "crates/qsuite-worker-proto/src/memory.rs:private_waiters_wait_for_detached_reservation": "legacy ratchet: delegates assertions to two_waiters_with_detached_reservation",
    "crates/qsuite-worker-proto/src/memory.rs:waiters_with_entries_still_wait_for_detached_reservation": "legacy ratchet: delegates assertions to two_waiters_with_detached_reservation",
}

COVERAGE_EXCL_COMMENT_RE = re.compile(
    r"\b(?:LCOV_EXCL_(?:LINE|START|STOP|BR_LINE|BR_START|BR_STOP)|grcov-excl-\w+)\b"
)
COVERAGE_OFF_ATTR_RE = re.compile(r"#!?\s*\[[^\]]*\bcoverage\s*\(\s*off\s*\)")

RUST_ASSERT_MACRO_RE = re.compile(
    r"\b(?:assert|assert_eq|assert_ne|debug_assert|debug_assert_eq|debug_assert_ne|"
    r"prop_assert|prop_assert_eq|prop_assert_ne|assert_matches|"
    r"panic|unreachable|todo|unimplemented)\s*!"
)
RUST_ASSERT_HELPER_RE = re.compile(
    r"\b(?:assert_\w+|verify_\w+|check_\w+|expect_\w+|ensure_\w+|validate_\w+|"
    r"test_runner|TestRunner|proptest!)\b"
)


def check_coverage_exclusions() -> list[str]:
    """Zero-allowlist ban on Rust/LCOV/grcov coverage exclusion escape hatches."""
    found: set[str] = set()
    locations: dict[str, str] = {}
    for base_name in ("crates", "bins"):
        base = ROOT / base_name
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            raw = path.read_text(encoding="utf-8")
            for match in COVERAGE_EXCL_COMMENT_RE.finditer(raw):
                token = match.group(0)
                line_no = raw.count("\n", 0, match.start()) + 1
                key = f"{rel}:{token}"
                found.add(key)
                locations.setdefault(key, f"{rel}:{line_no}")
            cleaned = _strip_rust_comments_and_strings(raw)
            for match in COVERAGE_OFF_ATTR_RE.finditer(cleaned):
                token = "coverage(off)"
                line_no = cleaned.count("\n", 0, match.start()) + 1
                key = f"{rel}:{token}"
                found.add(key)
                locations.setdefault(key, f"{rel}:{line_no}")
    errors = check_exceptions(
        "coverage exclusion escape hatch", found, COVERAGE_EXCLUSION_EXCEPTIONS
    )
    return [
        f"{err} (line {locations[key]})"
        if (key := err.split(": ", 1)[-1]) in locations
        else err
        for err in errors
    ]


def check_assertionless_rust_tests() -> list[str]:
    """Block newly added Rust tests lacking any assertion macro or assertion helper."""
    test_attr_re = re.compile(r"#\[\s*(?:tokio::)?test\b(?:\s*\([^)]*\))?\s*\]")
    fn_sig_re = re.compile(
        r"((?:\s*#\[[^\]]*\])*)\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)"
    )
    found: set[str] = set()
    locations: dict[str, str] = {}

    for base_name in ("crates", "bins"):
        base = ROOT / base_name
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            cleaned = _strip_rust_comments_and_strings(path.read_text(encoding="utf-8"))
            for match in test_attr_re.finditer(cleaned):
                prefix = cleaned[max(0, match.start() - 250) : match.start()]
                fn_match = fn_sig_re.match(cleaned, match.end())
                if not fn_match:
                    continue
                between_attrs = fn_match.group(1) or ""
                fn_name = fn_match.group(2)
                brace_idx = cleaned.find("{", fn_match.end())
                semi_idx = cleaned.find(";", fn_match.end())
                if brace_idx == -1 or (semi_idx != -1 and semi_idx < brace_idx):
                    continue
                end = _balanced_end(cleaned, brace_idx)
                if end is None:
                    continue
                if "should_panic" in between_attrs or re.search(
                    r"#\[\s*should_panic\b[^\]]*\]\s*$", prefix
                ):
                    continue
                inner = cleaned[brace_idx + 1 : end - 1]
                if not RUST_ASSERT_MACRO_RE.search(
                    inner
                ) and not RUST_ASSERT_HELPER_RE.search(inner):
                    key = f"{rel}:{fn_name}"
                    line_no = cleaned.count("\n", 0, match.start()) + 1
                    found.add(key)
                    locations.setdefault(key, f"{rel}:{line_no}")

    errors = check_exceptions(
        "assertionless Rust test ratchet", found, ASSERTIONLESS_TEST_RATCHET
    )
    return [
        f"{err} (line {locations[key]})"
        if (key := err.split(": ", 1)[-1]) in locations
        else err
        for err in errors
    ]


def _strip_rust_comments_keep_strings(source: str) -> str:
    """Removes line and block comments while preserving string literals intact."""
    out: list[str] = []
    i = 0
    n = len(source)
    while i < n:
        ch = source[i]
        nxt = source[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            i += 2
            while i < n and source[i] != "\n":
                i += 1
        elif ch == "/" and nxt == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if source[i] == "/" and i + 1 < n and source[i + 1] == "*":
                    depth += 1
                    i += 2
                elif source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    if source[i] == "\n":
                        out.append("\n")
                    i += 1
        elif ch == "r" and (nxt == '"' or nxt == "#"):
            hashes = 0
            j = i + 1
            while j < n and source[j] == "#":
                hashes += 1
                j += 1
            if j < n and source[j] == '"':
                out.append(source[i : j + 1])
                i = j + 1
                closer = '"' + ("#" * hashes)
                end = source.find(closer, i)
                if end == -1:
                    out.append(source[i:])
                    break
                out.append(source[i : end + len(closer)])
                i = end + len(closer)
            else:
                out.append(ch)
                i += 1
        elif ch == '"':
            out.append(ch)
            i += 1
            while i < n:
                c = source[i]
                out.append(c)
                if c == "\\" and i + 1 < n:
                    out.append(source[i + 1])
                    i += 2
                    continue
                i += 1
                if c == '"':
                    break
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def check_leaf_types_source_boundaries() -> list[str]:
    errors: list[str] = []
    include_re = re.compile(r'\binclude_(?:str|bytes)!\s*\(\s*"([^"]*)"')
    fs_re = re.compile(r"\bstd::fs\b|\bfs::File\b")
    for directory in LEAF_TYPES_DIRS:
        base = ROOT / directory
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.rs")):
            rel = path.relative_to(ROOT).as_posix()
            raw = path.read_text(encoding="utf-8")
            comment_stripped = _strip_rust_comments_keep_strings(raw)
            prod_with_strings = _strip_cfg_test_modules(comment_stripped)
            prod_no_strings = _strip_cfg_test_modules(
                _strip_rust_comments_and_strings(raw)
            )
            for match in fs_re.finditer(prod_no_strings):
                lineno = prod_no_strings.count("\n", 0, match.start()) + 1
                errors.append(
                    f"[leaf types boundary] {rel}:{lineno}: forbidden filesystem I/O '{match.group(0)}' in non-test code"
                )
            for match in include_re.finditer(comment_stripped):
                inc_path = match.group(1)
                lineno = comment_stripped.count("\n", 0, match.start()) + 1
                if ".." in Path(inc_path).parts:
                    errors.append(
                        f"[leaf types boundary] {rel}:{lineno}: forbidden cross-crate include path '{inc_path}'"
                    )
            for match in include_re.finditer(prod_with_strings):
                inc_path = match.group(1)
                lineno = prod_with_strings.count("\n", 0, match.start()) + 1
                if inc_path.endswith(".rs") or Path(inc_path).name == "Cargo.toml":
                    errors.append(
                        f"[leaf types boundary] {rel}:{lineno}: forbidden non-test source embedding '{inc_path}'"
                    )
            cleaned_all = _strip_rust_comments_and_strings(raw)
            for lineno, lint in _iter_allow_lints(cleaned_all):
                if lint.startswith("clippy::float_"):
                    errors.append(
                        f"[leaf types boundary] {rel}:{lineno}: use scoped #[expect({lint}, reason = \"...\")] instead of #[allow]"
                    )
    return errors


def main() -> int:
    checks = [
        (
            "qworker stateless dependency boundary",
            lambda: check_forbidden_deps(
                "qworker", QWORKER_FORBIDDEN_DEPS, QWORKER_DEP_EXCEPTIONS
            ),
        ),
        (
            "qsuite thin CLI dependency boundary",
            lambda: check_forbidden_deps(
                "qsuite", QSUITE_CLI_FORBIDDEN_DEPS, QSUITE_CLI_DEP_EXCEPTIONS
            ),
        ),
        (
            "qsuite-factor-types pure contract dependency boundary",
            lambda: check_forbidden_deps(
                "qsuite-factor-types",
                FACTOR_TYPES_FORBIDDEN_DEPS,
                {},
                no_default_features=True,
            )
            + check_forbidden_direct_deps(
                "qsuite-factor-types",
                FACTOR_TYPES_FORBIDDEN_DIRECT_DEPS,
                {},
            ),
        ),
        (
            "qsuite-backtest-types pure contract dependency boundary",
            lambda: check_forbidden_deps(
                "qsuite-backtest-types",
                BACKTEST_TYPES_FORBIDDEN_DEPS,
                {},
            ),
        ),
        (
            "leaf contract types source boundaries",
            check_leaf_types_source_boundaries,
        ),
        (
            "compute crates SQLite-free transitive boundary",
            lambda: [
                err
                for pkg in NO_SQLITE_COMPUTE_CRATES
                for err in check_forbidden_deps(pkg, SQLITE_FORBIDDEN_DEPS, {})
            ],
        ),
        (
            "orchestration crates no direct SQLite boundary",
            lambda: [
                err
                for pkg in NO_DIRECT_SQLITE_ORCHESTRATION_CRATES
                for err in check_forbidden_direct_deps(pkg, SQLITE_FORBIDDEN_DEPS, {})
            ],
        ),
        ("SQL table write ownership boundary", check_sql_table_write_owners),
        ("qsuite-factor vs factor_core.py DSL sync", check_factor_dsl_sync),
        ("factor AST lexical scan boundary", check_factor_ast_lexical_scan),
        ("unsafe_code allowlist", check_unsafe_allowlist),
        ("fixed-point domain float_* allowlist", check_fixed_point_float_allowlist),
        ("shared SQLite pool", check_shared_pool),
        ("task stages and waits", check_task_vocab),
        ("binary attachments", check_binary_attachments),
        (
            "worker-proto ChunkAdmission inheritance guard",
            check_worker_proto_admission_guard,
        ),
        ("Dockerfile worker-runtime isolation", check_dockerfile_worker_isolation),
        ("SQLite write_tx I/O boundary", check_write_tx_io_boundary),
        ("web API TypeScript contract", check_web_api_contract),
        ("ignored test allowlist", check_ignored_tests),
        ("lint suppression ratchet", check_lint_suppressions),
        ("empty or trivial test bodies", check_empty_test_bodies),
        ("coverage exclusion escape hatch ban", check_coverage_exclusions),
        ("assertionless Rust test ratchet", check_assertionless_rust_tests),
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
        print(
            f"\nInvariant guard failed with {len(all_errors)} violation(s).",
            file=sys.stderr,
        )
        return 1
    print("\nAll architectural invariant guards passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
