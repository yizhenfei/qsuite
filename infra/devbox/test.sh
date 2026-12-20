#!/usr/bin/env bash
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
cd "$dir"
export PYTHONDONTWRITEBYTECODE=1
export HEARTBEAT_CONFIG="$dir/heartbeat/tests/devbox.fake.json"
if command -v uv >/dev/null; then
    runner=(uv run --locked --project "$dir/heartbeat" python)
else
    # Minimal offline build images provide Python but no uv or network.
    # Run all suites, including the staged installation and CLI checks.
    runner=("${QSUITE_GUARD_PYTHON:-python3}")
fi
(
    cd heartbeat
    "${runner[@]}" -B -m unittest discover -s tests -q
)
for suite in tests tests/permissions tests/release; do
    "${runner[@]}" -I -B -m unittest discover -s "$suite" -q
done
"$dir/install.sh" --check
