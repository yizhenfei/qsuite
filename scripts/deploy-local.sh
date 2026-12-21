#!/usr/bin/env bash
set -euo pipefail

log() {
    printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S %z')" "$*" >&2
}

fail() {
    log "$*"
    exit 1
}

canonical_path() {
    python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$1"
}

within() {
    [[ $1 == "$2" || $1 == "${2%/}/"* ]]
}

main_tip() {
    git -C "$repo" rev-parse --verify refs/heads/main
}

prepare_worktree() {
    local commit=$1 git_dir build_common head dirty
    if [[ $registered == false ]]; then
        mkdir -p -- "$(dirname -- "$build_dir")"
        git -C "$repo" -c core.hooksPath=/dev/null worktree add --detach "$build_dir" "$commit"
        git_dir=$(git -C "$build_dir" rev-parse --absolute-git-dir)
        touch "$git_dir/qsuite-release-build"
        return
    fi

    git_dir=$(git -C "$build_dir" rev-parse --absolute-git-dir)
    build_common=$(git -C "$build_dir" rev-parse --path-format=absolute --git-common-dir)
    [[ $build_common == "$common_dir" ]] || fail "Release worktree belongs to another repository: $build_dir"
    [[ -f "$git_dir/qsuite-release-build" ]] || fail "Worktree is already in use: $build_dir"
    if git -C "$build_dir" symbolic-ref -q HEAD >/dev/null; then
        fail "Release worktree must have a detached HEAD: $build_dir"
    fi
    dirty=$(git -C "$build_dir" status --porcelain --untracked-files=no)
    [[ -z $dirty ]] || fail "Release worktree has tracked changes: $build_dir"
    head=$(git -C "$build_dir" rev-parse HEAD)
    if [[ $head != "$commit" ]]; then
        git -C "$build_dir" -c core.hooksPath=/dev/null checkout --detach "$commit"
    fi
}

build_web() {
    local fingerprint installed=
    fingerprint=$(git hash-object --no-filters web/package.json web/package-lock.json) || return
    if [[ -f web/node_modules/.qsuite-deps ]]; then
        installed=$(cat web/node_modules/.qsuite-deps) || return
    fi
    if [[ $installed != "$fingerprint" || ! -x web/node_modules/.bin/vite ]]; then
        log "Installing web dependencies from package-lock.json"
        npm --prefix web ci --include=dev || return
        printf '%s\n' "$fingerprint" > web/node_modules/.qsuite-deps || return
    fi
    log "Building web console"
    npm --prefix web run build
}

swap_web() {
    python3 - "$os" "$web_stage" "$web_dir" <<'PY'
import ctypes
import os
import sys

platform, stage, dest = sys.argv[1:]
try:
    if not os.path.lexists(dest):
        os.rename(stage, dest)
    else:
        if not (os.path.islink(dest) or os.path.isdir(dest)):
            raise OSError(f"expected a directory or a symlink at {dest}")
        libc = ctypes.CDLL(None, use_errno=True)
        stage_bytes, dest_bytes = os.fsencode(stage), os.fsencode(dest)
        if platform == "Darwin":
            rename_swap = 2
            swap = libc.renamex_np
            swap.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint)
            result = swap(stage_bytes, dest_bytes, rename_swap)
        else:
            at_fdcwd = -100
            rename_exchange = 2
            swap = libc.renameat2
            swap.argtypes = (
                ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint
            )
            result = swap(at_fdcwd, stage_bytes, at_fdcwd, dest_bytes, rename_exchange)
        if result != 0:
            raise OSError(os.strerror(ctypes.get_errno()))
except (AttributeError, OSError) as error:
    sys.exit(f"Cannot publish web directory {dest}: {error}")
PY
}

install_release() {
    local name source dest tmp
    for name in "${binaries[@]}"; do
        source="$build_dir/target/release/$name"
        dest="$bin_dir/$name"
        [[ -f "$source" && -x "$source" ]] || fail "Missing executable: $source"
        [[ ! -d "$dest" || -L "$dest" ]] || fail "Executable destination is a directory: $dest"
    done
    [[ -f "$build_dir/web/dist/index.html" ]] || fail "Missing web/dist/index.html"

    log "Installing web console into $web_dir"
    mkdir -p -- "$bin_dir" "$web_parent"
    web_stage=$(mktemp -d "$web_parent/.qsuite-dist.XXXXXXXX")
    cp -R -- "$build_dir/web/dist/." "$web_stage/"
    chmod 0755 "$web_stage"
    swap_web
    rm -rf -- "$web_stage" || log "Could not remove previous web release at $web_stage"
    web_stage=

    log "Installing executables into $bin_dir"
    for name in "${binaries[@]}"; do
        dest="$bin_dir/$name"
        tmp="$dest.tmp.$$"
        (set -C; : > "$tmp") || fail "Cannot stage executable: $tmp"
        binary_stage=$tmp
        cat "$build_dir/target/release/$name" > "$binary_stage"
        chmod 0755 "$binary_stage"
        if [[ $os == Darwin ]]; then
            mv -fh -- "$binary_stage" "$dest"
        else
            mv -fT -- "$binary_stage" "$dest"
        fi
        binary_stage=
    done
}

restart_daemon() {
    local service deadline restarted=false
    if [[ $os == Darwin ]] && command -v launchctl >/dev/null; then
        service="gui/$(id -u)/com.qsuite.qsuited"
        if launchctl print "$service" >/dev/null 2>&1; then
            log "Restarting $service"
            launchctl kickstart -k "$service" || return
            restarted=true
        fi
    elif [[ $os == Linux ]] && command -v systemctl >/dev/null; then
        if systemctl --user is-active --quiet qsuited.service; then
            log "Restarting user qsuited.service"
            systemctl --user restart qsuited.service || return
            restarted=true
        elif systemctl is-active --quiet qsuited.service; then
            log "Restarting system qsuited.service"
            systemctl restart qsuited.service || return
            restarted=true
        fi
    fi

    if [[ $restarted == false ]] && ! pgrep -x qsuited >/dev/null 2>&1; then
        log "No running qsuited service detected"
        return 0
    fi
    log "Checking qsuited health on port 7878"
    # Allow the 300 s graceful shutdown plus startup time.
    deadline=$((SECONDS + 360))
    while (( SECONDS < deadline )); do
        if curl --noproxy '*' -fsS --max-time 1 http://127.0.0.1:7878/api/health >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
    done
    log "qsuited did not pass its health check"
    return 1
}

cleanup() {
    if [[ -n $binary_stage ]]; then rm -f -- "$binary_stage"; fi
    if [[ -n $web_stage ]]; then rm -rf -- "$web_stage"; fi
}

command -v python3 >/dev/null || fail "python3 is required"
os=$(uname -s)
[[ $os == Darwin || $os == Linux ]] || fail "Unsupported operating system: $os"

local_env_vars=$(git rev-parse --local-env-vars) || fail "Cannot read Git environment variables"
while IFS= read -r name; do
    [[ -z $name ]] || unset "$name"
done <<< "$local_env_vars"
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
common_dir=$(git -C "$repo" rev-parse --path-format=absolute --git-common-dir)
worktree_list=$(mktemp) || fail "Cannot create worktree list"
if ! git -C "$repo" worktree list --porcelain -z > "$worktree_list"; then
    rm -f -- "$worktree_list"
    fail "Cannot read Git worktree list"
fi
exec 8< "$worktree_list"
rm -f -- "$worktree_list"
if ! IFS= read -r -d '' primary <&8 || [[ $primary != "worktree "* ]]; then
    fail "Cannot locate the primary worktree"
fi
primary=$(canonical_path "${primary#worktree }")
build_dir=$(canonical_path "${QSUITE_DEPLOY_BUILD_DIR:-$(dirname -- "$primary")/.qsuite-release-build}")
bin_dir=$(canonical_path "${QSUITE_BIN_DIR:-$HOME/.local/bin}")
web_dir=${QSUITE_WEB_DIR:-$HOME/.local/share/qsuite/web/dist}
while [[ $web_dir == */ && $web_dir != / ]]; do web_dir=${web_dir%/}; done
web_parent=$(canonical_path "$(dirname -- "$web_dir")")
web_name=$(basename -- "$web_dir")
[[ $web_name != . && $web_name != .. && $web_name != / ]] || fail "Invalid web destination: $web_dir"
web_dir="${web_parent%/}/$web_name"

check_checkout() {
    local checkout=$1
    if [[ $build_dir == "$checkout" ]]; then
        registered=true
    elif within "$build_dir" "$checkout" || within "$checkout" "$build_dir"; then
        fail "Release directory overlaps a Git worktree: $checkout"
    fi
    if within "$bin_dir" "$checkout" || within "$web_dir" "$checkout" || within "$checkout" "$web_dir"; then
        fail "Install destination overlaps a Git worktree: $checkout"
    fi
}

registered=false
check_checkout "$primary"
while IFS= read -r -d '' entry <&8; do
    if [[ $entry == "worktree "* ]]; then
        checkout=$(canonical_path "${entry#worktree }")
        check_checkout "$checkout"
    fi
done
exec 8<&-
if within "$bin_dir" "$build_dir" || within "$web_dir" "$build_dir" ||
   within "$build_dir" "$web_dir" || within "$bin_dir" "$web_dir" || within "$web_dir" "$bin_dir"; then
    fail "Release, executable and web directories must use separate paths"
fi

binaries=(qsuited qworker qdata qsuite)
binary_stage=
web_stage=
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

while :; do
    exec 9>>"$common_dir/qsuite-deploy.lock"
    lock_status=0
    python3 -c '
import fcntl, sys
try:
    fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit(75)
' || lock_status=$?
    if [[ $lock_status == 75 ]]; then
        log "Deployment already running"
        exit 0
    fi
    [[ $lock_status == 0 ]] || fail "Cannot acquire deployment lock"

    commit=$(main_tip)
    if [[ -f "$build_dir/.git" ]]; then registered=true; fi
    log "Preparing release worktree at $commit"
    prepare_worktree "$commit" 9>&-
    for output in target target/release web web/node_modules web/dist; do
        [[ ! -L "$build_dir/$output" ]] || fail "Release build path is a symlink: $build_dir/$output"
    done
    log "Building release executables"
    status=0
    if (cd -- "$build_dir" && CARGO_NET_OFFLINE=true CARGO_TARGET_DIR="$build_dir/target" \
        cargo build --release --bins && build_web) 9>&-; then
        latest=$(main_tip)
        if [[ $latest != "$commit" ]]; then
            log "main advanced to $latest during the build"
            exec 9>&-
            continue
        fi
        install_release
        restart_daemon 9>&- || status=$?
        [[ $status != 0 ]] || log "Deployed $commit"
    else
        status=$?
        log "Build failed for $commit"
    fi
    exec 9>&-

    latest=$(main_tip)
    [[ $latest != "$commit" ]] || exit "$status"
    log "main advanced to $latest, checking for another release"
done
