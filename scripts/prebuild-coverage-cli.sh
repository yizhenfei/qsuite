#!/usr/bin/env bash
set -euo pipefail

# The coverage drivers pass their nextest package selection (-p NAME or
# --workspace). Keep these builds under the same llvm-cov environment.
for package in "$@"; do
    if [[ "$package" == qsuited || "$package" == --workspace ]]; then
        # Match qsuited's external_cli fixture. A workspace build unifies
        # features differently, so keep the worker separate and build the
        # CLI in its own invocation before nextest starts the test clock.
        cargo build --locked -p qworker --bin qworker --target-dir "${CARGO_TARGET_DIR:?}/tmp/qsuited"
        cargo build --locked -p qsuite
        break
    fi
done
