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
    "qsuite-factor-store": "qworker must not depend on SQLite store crates (AGENTS.md)",
    "qsuite-backtest-store": "qworker must not depend on SQLite store crates (AGENTS.md)",
    "qsuite-ingest": "qworker must not depend on market ingestion crates (AGENTS.md)",
    "qsuite-jobs": "keep control-plane and compilation services out of qworker",
    "qsuite-research": "keep control-plane and compilation services out of qworker",
    "qsuite-mining": "keep control-plane and compilation services out of qworker",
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
    "qsuite-backtest": "bins/qsuite must not embed compute engines",
    "qsuite-gru": "bins/qsuite must remain a thin remote client",
    "qsuite-combine": "bins/qsuite must remain a thin remote client",
    "qsuite-mining": "bins/qsuite must remain a thin remote client",
    "qsuite-research": "bins/qsuite must remain a thin remote client",
    "qsuite-jobs": "bins/qsuite must remain a thin remote client",
    "qsuite-strategy-compiler": "bins/qsuite must remain a thin remote client",
    "qsuite-data-engine": "bins/qsuite must remain a thin remote client",
    "qsuite-store": "bins/qsuite must remain a thin remote client",
    "qsuite-ingest": "bins/qsuite must remain a thin remote client",
    "qsuite-pricing": "bins/qsuite must remain a thin remote client",
}
QSUITE_CLI_DEP_EXCEPTIONS: dict[str, str] = {}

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
        "qsuite-factor-store",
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
            if crate == "qsuite-factor-store":
                for block in re.findall(r"let next_stage = (.*?);", source, re.DOTALL):
                    stages.update(re.findall(r'Some\(\s*"([^"]+)"', block))
                for block in re.findall(
                    r"controlled_enum!\(\s*StudySeedRunPhase,(.*?)\);",
                    source,
                    re.DOTALL,
                ):
                    stages.update(re.findall(r'=>\s*"([^"]+)"', block))
    return stages, waits


def check_task_vocab() -> list[str]:
    # The probe is also shipped standalone. Read constants without executing the script.
    probe = ast.parse((ROOT / "scripts/sre_probe.py").read_text(encoding="utf-8"))
    choices = {
        target.id: ast.literal_eval(node.value)
        for node in probe.body
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Name) and target.id in {"STAGES", "WAITS"}
    }
    stages, waits = task_literals()
    errors = []
    for name, values in (("STAGES", stages), ("WAITS", waits)):
        for missing in sorted(values - choices.get(name, set())):
            errors.append(f"[task vocabulary] add {missing!r} to sre_probe.py {name}")
    for stale in sorted(choices.get("STAGES", set()) - stages):
        errors.append(f"[task vocabulary] no stage writer found for {stale!r}")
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
        ("qsuite-factor vs factor_core.py DSL sync", check_factor_dsl_sync),
        ("unsafe_code allowlist", check_unsafe_allowlist),
        ("fixed-point domain float_* allowlist", check_fixed_point_float_allowlist),
        ("shared SQLite pool", check_shared_pool),
        ("task stages and waits", check_task_vocab),
        ("binary attachments", check_binary_attachments),
        (
            "worker-proto ChunkAdmission inheritance guard",
            check_worker_proto_admission_guard,
        ),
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
