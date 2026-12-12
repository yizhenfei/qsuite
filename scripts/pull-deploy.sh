#!/usr/bin/env bash
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
remote=${QSUITE_GIT_REMOTE:-origin}
branch=${QSUITE_GIT_BRANCH:-main}

remote_line=$(git -C "$repo" ls-remote --heads "$remote" "$branch")
[[ -n $remote_line ]] || exit 0
remote_commit=${remote_line%%[[:space:]]*}
local_commit=$(git -C "$repo" rev-parse --verify "refs/heads/$branch")

if [[ $remote_commit == "$local_commit" ]]; then
    exit 0
fi

printf '[%s] %s/%s advanced: %s -> %s\n' \
    "$(date '+%Y-%m-%d %H:%M:%S %z')" "$remote" "$branch" "${local_commit:0:8}" "${remote_commit:0:8}"

git -C "$repo" fetch --quiet "$remote" "$branch"
git -C "$repo" checkout --quiet "$branch"
git -C "$repo" merge --ff-only --quiet FETCH_HEAD

(cd -- "$repo" && cargo fetch --quiet)
exec "$repo/scripts/deploy-local.sh"
