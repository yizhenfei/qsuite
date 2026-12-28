#!/usr/bin/env bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

usage() {
    cat <<'EOF'
Usage: scripts/qa-check.sh <mode>

Modes:
  shell         Check shell syntax and ShellCheck (error/warning block QA)
  shell-review  Also report optional exit-status and set -e diagnostics
  ruff          Run Ruff static lint checks on scripts/ and tools/
  guards        Run shell, invariant, hook/script guard tests, and ruff (no Rust compile)
  static        Run cargo fmt --check + guards (fast zero-compile static gate)
  web           Run Web console TypeScript typecheck and production Vite build
  reconcile     Run offline unit tests in tools/jq_reconcile and tools/crypto_reconcile
  fast          Run static + web + reconcile
  rust-lint     Run clippy + default-feature checks + check_strategies + doctests
  rust-nextest  Run build qworker (when needed) + nextest for shard [all|control|bins|crates]
  rust          Run rust-lint + rust-nextest all
  diff-cov [ref] Enforce >=90% incremental Rust line coverage against [ref] (default: tracked dev or origin/main)
  mutants [ref] Run cargo-mutants on Rust diff against [ref] (default: tracked dev or origin/main)
  all           Run fast + rust (full pre-merge / CI gate)
EOF
}

find_guard_python() {
    local py
    for py in "${QSUITE_RECONCILE_PYTHON:-}" python3 python3.15 python3.14 python3.13 python3.12 python3.11 /opt/homebrew/bin/python3.13 /opt/homebrew/bin/python3.12 /opt/homebrew/bin/python3.11; do
        if [[ -n "$py" ]] && command -v "$py" >/dev/null 2>&1 && "$py" -c 'import tomllib' 2>/dev/null; then
            command -v "$py"
            return
        fi
    done
    echo "Guards require Python 3.11 or newer" >&2
    return 1
}

find_ruff() {
    local candidate
    for candidate in "${QSUITE_RUFF:-}" "$(command -v ruff 2>/dev/null || true)" /data/environments/quant/.venv/bin/ruff "$HOME/.local/bin/ruff"; do
        if [[ -n "$candidate" && -x "$candidate" ]]; then
            printf '%s\n' "$candidate"
            return 0
        fi
    done
    echo "Ruff is required. Install ruff (e.g. pip install ruff) or set QSUITE_RUFF." >&2
    return 1
}

check_strategies() (
    local manifest scratch home="${CARGO_HOME:-$HOME/.cargo}"
    # Isolated gates mount the registry read-only. Reuse its index and
    # checksummed archives, but let Cargo unpack the excluded crates locally.
    if [[ ${CARGO_NET_OFFLINE:-} == true && -d $home/registry && ! -w $home/registry ]]; then
        scratch="$(mktemp -d)"
        trap 'rm -rf -- "$scratch"' EXIT
        mkdir "$scratch/registry"
        ln -s "$home/registry/index" "$home/registry/cache" "$scratch/registry/"
        if [[ -f $home/config.toml ]]; then
            ln -s "$home/config.toml" "$scratch/config.toml"
        fi
        export CARGO_HOME="$scratch"
    fi
    for manifest in examples/etf-momentum/Cargo.toml reconcile/strategies/Cargo.toml; do
        cargo check --locked --workspace --manifest-path "$manifest"
    done
)

run_shell() {
    echo "==> [shell] Syntax and ShellCheck"
    local py
    py="$(find_guard_python)"
    "$py" scripts/check-shell.py "$@"
}

run_ruff() {
    echo "==> [ruff] Ruff check scripts/ tools/"
    local ruff_bin
    ruff_bin="$(find_ruff)"
    "$ruff_bin" check --no-cache scripts/ tools/
}

run_guards() {
    local py
    py="$(find_guard_python)"
    run_shell
    echo "==> [guards] Checking architectural invariants"
    "$py" scripts/check-invariants.py
    "$py" -m unittest discover -s scripts -p 'test_invariants.py' -v
    echo "==> [guards] Testing ShellCheck policy, deployment guards, Git hooks, PR risk gates, CI routing, Rust test shards, diff coverage, and main->dev sync"
    "$py" -m unittest scripts/test_shell_guards.py scripts/test_deploy_guards.py scripts/test_migration_snapshot.py scripts/test_migration_boundaries.py scripts/test_hooks.py scripts/test_pr_risk.py scripts/test_ci_changes.py scripts/test_rust_shards.py scripts/test_diff_coverage.py scripts/test_sync_main_to_dev.py -v
    run_ruff
}

run_fmt() {
    echo "==> [fmt] cargo fmt --check"
    cargo fmt --check
}

run_static() {
    run_fmt
    run_guards
}

run_web() {
    echo "==> [web] typecheck + test + build"
    if [[ ! -d web/node_modules ]]; then
        npm --prefix web ci --no-audit --no-fund
    fi
    npm --prefix web run typecheck
    npm --prefix web run test
    npm --prefix web run build
}

find_reconcile_python() {
    local py
    for py in "${QSUITE_RECONCILE_PYTHON:-}" /data/environments/qsuite-reconcile/.venv/bin/python python3 python3.13 python3.12 python3.11 /opt/homebrew/bin/python3.13 /opt/homebrew/bin/python3.12 /opt/homebrew/bin/python3.11; do
        [[ -n "$py" ]] || continue
        if command -v "$py" >/dev/null 2>&1 && "$py" -c 'import tomllib, numpy' >/dev/null 2>&1; then
            printf '%s\n' "$py"
            return 0
        fi
    done
    return 1
}

run_reconcile() {
    echo "==> [reconcile] tools/jq_reconcile + tools/crypto_reconcile offline unit tests"
    local py
    if py="$(find_reconcile_python)"; then
        echo "Using Python: $py ($("$py" --version))"
        "$py" -m unittest discover -s tools/jq_reconcile -p "test_*.py" -v
        "$py" -m unittest discover -s tools/crypto_reconcile -p "test_*.py" -v
    else
        if [[ "${CI:-}" == "true" ]]; then
            echo "ERROR: Python 3.11+ with numpy is required in CI to run reconcile tests." >&2
            return 1
        fi
        echo "WARN: Python 3.11+ with numpy not found; running test_reconcile.py only (install tools/jq_reconcile/requirements.txt for full coverage)." >&2
        python3 -m unittest discover -s tools/jq_reconcile -p "test_reconcile.py" -v
    fi
}

configure_rust_target_dirs() {
    # Ensure sibling qworker binary is placed in the same directory as test binaries
    # even when ~/.cargo/config.toml sets a separate build.build-dir.
    if [[ -n "${CARGO_TARGET_DIR:-}" ]]; then
        export CARGO_BUILD_BUILD_DIR="${CARGO_BUILD_BUILD_DIR:-$CARGO_TARGET_DIR}"
    elif [[ -n "${CARGO_BUILD_BUILD_DIR:-}" ]]; then
        export CARGO_TARGET_DIR="$CARGO_BUILD_BUILD_DIR"
    else
        export CARGO_TARGET_DIR="$ROOT/target"
        export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR"
    fi
}

run_rust_lint() {
    configure_rust_target_dirs

    echo "==> [rust] cargo clippy --all-targets -- -D warnings"
    cargo clippy --all-targets -- -D warnings

    echo "==> [rust] cargo check default features (qsuite-worker-proto, qsuited)"
    cargo check --locked -p qsuite-worker-proto --lib
    cargo check --locked -p qsuited --bins

    echo "==> [rust] Checking standalone strategy workspaces"
    check_strategies

    echo "==> [rust] Running workspace doctests"
    cargo test --locked --workspace --doc
}

run_rust_nextest() {
    local shard="${1:-all}"
    case "$shard" in
        all|control|bins|crates) ;;
        *)
            echo "Unknown rust-nextest shard: $shard (expected: all, control, bins, crates)" >&2
            return 2
            ;;
    esac

    configure_rust_target_dirs

    local -a pkg_args=()
    local build_qworker=true
    if [[ "$shard" != "all" ]]; then
        local py shard_output needs_qw pkg
        local -a pkgs=()
        py="$(find_guard_python)"
        shard_output="$("$py" scripts/rust-test-shards.py --shard "$shard")"
        if [[ -z "$shard_output" ]]; then
            echo "Shard '$shard' resolved to zero packages" >&2
            return 1
        fi
        mapfile -t pkgs <<< "$shard_output"
        for pkg in "${pkgs[@]}"; do
            if [[ -n "$pkg" ]]; then
                pkg_args+=(-p "$pkg")
            fi
        done
        needs_qw="$("$py" scripts/rust-test-shards.py --needs-qworker "$shard")"
        if [[ "$needs_qw" != "true" ]]; then
            build_qworker=false
        fi
    fi

    if [[ "$build_qworker" == "true" ]]; then
        echo "==> [rust-nextest:$shard] cargo build --bin qworker"
        cargo build --bin qworker
    fi

    local nextest_profile="${QSUITE_NEXTEST_PROFILE:-default}"
    if command -v cargo-nextest >/dev/null 2>&1; then
        echo "==> [rust-nextest:$shard] cargo nextest run --profile $nextest_profile"
        cargo nextest run --profile "$nextest_profile" --no-fail-fast ${pkg_args[@]+"${pkg_args[@]}"}
    else
        echo "==> [rust-nextest:$shard] cargo test (cargo-nextest not installed)"
        cargo test --no-fail-fast ${pkg_args[@]+"${pkg_args[@]}"}
    fi
}

run_rust() {
    run_rust_lint
    run_rust_nextest all
}

resolve_default_base_ref() {
    local explicit="${1:-}"
    local py
    py="$(find_guard_python)"
    if [[ -n "$explicit" ]]; then
        "$py" scripts/check-diff-coverage.py --mode resolve-base-ref --repo-root "$ROOT" --base-ref "$explicit"
    else
        "$py" scripts/check-diff-coverage.py --mode resolve-base-ref --repo-root "$ROOT"
    fi
}

run_diff_cov() (
    local base_ref
    base_ref="$(resolve_default_base_ref "${1:-}")"
    if ! git rev-parse --verify --quiet "${base_ref}^{commit}" >/dev/null; then
        echo "ERROR: diff-cov base ref '${base_ref}' does not resolve to a valid commit." >&2
        return 1
    fi

    if ! command -v cargo-llvm-cov >/dev/null 2>&1; then
        echo "cargo-llvm-cov is required. Install it via: cargo install --locked cargo-llvm-cov" >&2
        return 1
    fi

    local py files_file diff_file lcov_file plan_json has_prod workspace needs_qworker pkg
    local -a pkgs=() pkg_args=()
    py="$(find_guard_python)"
    files_file="$(mktemp)"
    diff_file="$(mktemp)"
    lcov_file="$(mktemp)"
    trap 'rm -f -- "$files_file" "$diff_file" "$lcov_file"' EXIT

    git diff --name-only "${base_ref}...HEAD" > "$files_file"
    git diff --unified=0 "${base_ref}...HEAD" -- '*.rs' > "$diff_file"

    plan_json="$("$py" scripts/check-diff-coverage.py --mode resolve-packages --files-file "$files_file")"
    read -r has_prod workspace needs_qworker < <("$py" -c '
import json, sys
d = json.loads(sys.argv[1])
print(str(bool(d["has_prod_rust"])).lower(), str(bool(d["workspace"])).lower(), str(bool(d["needs_qworker"])).lower())
' "$plan_json")

    if [[ "$has_prod" != "true" ]]; then
        echo "==> [diff-cov] No Rust production diff against ${base_ref}; skipping."
        return 0
    fi

    if [[ -z "${CI:-}" && -z "${CARGO_TARGET_DIR:-}" ]]; then
        export CARGO_TARGET_DIR="$ROOT/target/llvm-cov"
    fi
    configure_rust_target_dirs

    # shellcheck disable=SC2046
    eval "$(cargo llvm-cov show-env --sh)"
    rm -f "${CARGO_LLVM_COV_TARGET_DIR:-$CARGO_TARGET_DIR}"/*.profraw

    if [[ "$needs_qworker" == "true" ]]; then
        echo "==> [diff-cov] cargo build --locked --bin qworker"
        cargo build --locked --bin qworker
    fi

    if [[ "$workspace" == "true" ]]; then
        pkg_args=(--workspace)
    else
        mapfile -t pkgs < <("$py" -c '
import json, sys
for p in json.loads(sys.argv[1])["test_packages"]:
    print(p)
' "$plan_json")
        for pkg in "${pkgs[@]}"; do
            if [[ -n "$pkg" ]]; then
                pkg_args+=(-p "$pkg")
            fi
        done
    fi

    local nextest_profile="${QSUITE_NEXTEST_PROFILE:-default}"
    if command -v cargo-nextest >/dev/null 2>&1; then
        echo "==> [diff-cov] cargo nextest run --locked --profile $nextest_profile ${pkg_args[*]}"
        cargo nextest run --locked --profile "$nextest_profile" --no-fail-fast "${pkg_args[@]}"
    else
        echo "==> [diff-cov] cargo test --locked ${pkg_args[*]}"
        cargo test --locked --no-fail-fast "${pkg_args[@]}"
    fi

    echo "==> [diff-cov] Generating LCOV report"
    cargo llvm-cov report --lcov --output-path "$lcov_file"

    "$py" scripts/check-diff-coverage.py \
        --mode check \
        --diff-file "$diff_file" \
        --lcov-file "$lcov_file" \
        --base-ref "$base_ref" \
        --min-percent 90.0 \
        --min-lines 10
)

run_mutants() (
    local base_ref
    base_ref="$(resolve_default_base_ref "${1:-}")"
    if ! git rev-parse --verify --quiet "${base_ref}^{commit}" >/dev/null; then
        echo "ERROR: mutants base ref '${base_ref}' does not resolve to a valid commit." >&2
        return 1
    fi

    if ! command -v cargo-mutants >/dev/null 2>&1; then
        echo "cargo-mutants is required. Install it via: cargo install --locked cargo-mutants" >&2
        return 1
    fi

    local diff_file test_tool
    diff_file="$(mktemp)"
    trap 'rm -f -- "$diff_file"' EXIT
    git diff "${base_ref}...HEAD" -- '*.rs' > "$diff_file"
    if [[ ! -s "$diff_file" ]]; then
        echo "==> [mutants] No Rust diff against ${base_ref}; skipping mutation test."
        return 0
    fi

    configure_rust_target_dirs
    if command -v cargo-nextest >/dev/null 2>&1; then
        test_tool="nextest"
    else
        test_tool="cargo"
    fi

    echo "==> [mutants] Running cargo-mutants on diff against ${base_ref} (test-tool=${test_tool})"
    cargo mutants --in-diff "$diff_file" --test-tool="$test_tool" --no-shuffle
)

MODE="${1:-all}"
case "$MODE" in
    shell)
        run_shell
        ;;
    shell-review)
        run_shell --review
        ;;
    ruff)
        run_ruff
        ;;
    guards)
        run_guards
        ;;
    static)
        run_static
        ;;
    web)
        run_web
        ;;
    reconcile)
        run_reconcile
        ;;
    fast)
        run_static
        run_web
        run_reconcile
        ;;
    rust-lint)
        run_rust_lint
        ;;
    rust-nextest)
        run_rust_nextest "${2:-all}"
        ;;
    rust)
        run_rust
        ;;
    diff-cov)
        run_diff_cov "${2:-}"
        ;;
    mutants)
        run_mutants "${2:-}"
        ;;
    all)
        run_static
        run_web
        run_reconcile
        run_rust
        ;;
    -h|--help|help)
        usage
        ;;
    *)
        echo "Unknown mode: $MODE" >&2
        usage >&2
        exit 2
        ;;
esac
