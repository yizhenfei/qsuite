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
  mutants [ref] Run cargo-mutants on Rust diff against [ref] (default: origin/main)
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
    echo "==> [guards] Testing ShellCheck policy, deployment guards, Git hooks, PR risk gates, CI routing, and Rust test shards"
    "$py" -m unittest scripts/test_shell_guards.py scripts/test_deploy_guards.py scripts/test_hooks.py scripts/test_pr_risk.py scripts/test_ci_changes.py scripts/test_rust_shards.py -v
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

run_mutants() (
    local base_ref="${1:-}"
    if [[ -z "$base_ref" ]]; then
        if git rev-parse --verify origin/main >/dev/null 2>&1; then
            base_ref="origin/main"
        else
            base_ref="main"
        fi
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
