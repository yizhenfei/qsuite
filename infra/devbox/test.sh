#!/usr/bin/env bash
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
cd "$dir"
export PYTHONDONTWRITEBYTECODE=1
export HEARTBEAT_CONFIG="$dir/heartbeat/tests/devbox.fake.json"
(
    cd heartbeat
    uv run --locked python -B -m unittest discover -s tests -q
)
for suite in tests tests/permissions tests/release; do
    uv run --locked --project heartbeat python -I -B -m unittest discover -s "$suite" -q
done
"$dir/install.sh" --check
