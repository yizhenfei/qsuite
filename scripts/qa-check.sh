#!/usr/bin/env bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

usage() {
    cat <<'EOF'
Usage: scripts/qa-check.sh <mode>

Modes:
  guards      Run offline architectural invariant guards + shell syntax checks
  web         Run Web console TypeScript typecheck and production Vite build
  reconcile   Run offline unit tests in tools/jq_reconcile
  fast        Run cargo fmt --check + guards + web + reconcile
  rust        Run cargo clippy + build qworker + cargo nextest run
  all         Run fast + rust (full pre-merge / CI gate)
EOF
}

run_guards() {
    echo "==> [guards] Checking shell script syntax"
    local script
    for script in scripts/*.sh deploy/*.sh; do
        if [[ -f "$script" ]]; then
            bash -n "$script"
        fi
    done
    echo "==> [guards] Checking architectural invariants"
    python3 scripts/check-invariants.py
    echo "==> [guards] Testing scripts/gh-issue-flow.sh state machine"
    python3 -m unittest scripts/test_gh_issue_flow.py -v
    echo "==> [guards] Testing read-only SRE inspections"
    local py
    for py in "${QSUITE_RECONCILE_PYTHON:-}" python3 python3.13 python3.12 python3.11 /opt/homebrew/bin/python3.13; do
        if [[ -n "$py" ]] && command -v "$py" >/dev/null 2>&1 && "$py" -c 'import tomllib' 2>/dev/null; then
            "$py" -m unittest discover -s scripts -p 'test_sre*.py' -v
            echo "==> [guards] Testing offline release gates and recovery"
            "$py" -m unittest discover -s scripts -p 'test_release*.py' -v
            return
        fi
    done
    echo "SRE tests require Python 3.11 or newer" >&2
    return 1
}

run_fmt() {
    echo "==> [fmt] cargo fmt --check"
    cargo fmt --check
}

run_web() {
    echo "==> [web] typecheck + build"
    if [[ ! -d web/node_modules ]]; then
        npm --prefix web ci --no-audit --no-fund
    fi
    npm --prefix web run typecheck
    npm --prefix web run build
}

find_reconcile_python() {
    local py
    for py in "${QSUITE_RECONCILE_PYTHON:-}" python3 python3.13 python3.12 python3.11 /opt/homebrew/bin/python3.13 /opt/homebrew/bin/python3.12 /opt/homebrew/bin/python3.11; do
        [[ -n "$py" ]] || continue
        if command -v "$py" >/dev/null 2>&1 && "$py" -c 'import tomllib, numpy' >/dev/null 2>&1; then
            printf '%s\n' "$py"
            return 0
        fi
    done
    return 1
}

run_reconcile() {
    echo "==> [reconcile] tools/jq_reconcile offline unit tests"
    local py
    if py="$(find_reconcile_python)"; then
        echo "Using Python: $py ($("$py" --version))"
        "$py" -m unittest discover -s tools/jq_reconcile -p "test_*.py" -v
    else
        if [[ "${CI:-}" == "true" ]]; then
            echo "ERROR: Python 3.11+ with numpy is required in CI to run tools/jq_reconcile tests." >&2
            return 1
        fi
        echo "WARN: Python 3.11+ with numpy not found; running test_reconcile.py only (install tools/jq_reconcile/requirements.txt for full coverage)." >&2
        python3 -m unittest discover -s tools/jq_reconcile -p "test_reconcile.py" -v
    fi
}

run_rust() {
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

    echo "==> [rust] cargo clippy --all-targets -- -D warnings"
    cargo clippy --all-targets -- -D warnings

    echo "==> [rust] cargo check default features (qsuite-worker-proto, qsuited)"
    cargo check --locked -p qsuite-worker-proto --lib
    cargo check --locked -p qsuited --bins

    echo "==> [rust] cargo build --bin qworker"
    cargo build --bin qworker

    local nextest_profile="${QSUITE_NEXTEST_PROFILE:-default}"
    if command -v cargo-nextest >/dev/null 2>&1; then
        echo "==> [rust] cargo nextest run --profile $nextest_profile"
        cargo nextest run --profile "$nextest_profile" --no-fail-fast
    else
        echo "==> [rust] cargo test (cargo-nextest not installed)"
        cargo test --no-fail-fast
    fi
}

MODE="${1:-all}"
case "$MODE" in
    guards)
        run_guards
        ;;
    web)
        run_web
        ;;
    reconcile)
        run_reconcile
        ;;
    fast)
        run_fmt
        run_guards
        run_web
        run_reconcile
        ;;
    rust)
        run_rust
        ;;
    all)
        run_fmt
        run_guards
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
