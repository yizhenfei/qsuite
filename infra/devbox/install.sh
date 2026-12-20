#!/usr/bin/env bash
set -euo pipefail
umask 077
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
if command -v python3.13 >/dev/null; then
    exec python3.13 -I -B "$dir/install.py" "$@"
fi
exec python3 -I -B "$dir/install.py" "$@"
