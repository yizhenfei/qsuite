#!/usr/bin/env bash
set -euo pipefail

for python in python3 python3.15 python3.14 python3.13 python3.12 python3.11 /opt/homebrew/bin/python3.13 /opt/homebrew/bin/python3.12 /opt/homebrew/bin/python3.11; do
    if "$python" -c 'import sys; assert sys.version_info >= (3, 10)' >/dev/null 2>&1; then
        script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
        exec "$python" -B "$script_dir/gh_issue_flow.py" "$@"
    fi
done

echo "scripts/gh-issue-flow.sh requires Python 3.10 or newer" >&2
exit 1
