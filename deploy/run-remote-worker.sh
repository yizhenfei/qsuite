#!/usr/bin/env bash
# Shared remote / Spot qworker launcher (embedded verbatim by cloud-init).
# Env: MASTER_PRIVATE_IP, QWORKER_IMAGE, QWORKER_CONFIG, QWORKER_CACHE_DIR, QWORKER_STOP_TIMEOUT
set -euo pipefail

QWORKER_CONFIG="${QWORKER_CONFIG:-/etc/qsuite/qworker.toml}"
QWORKER_CACHE_DIR="${QWORKER_CACHE_DIR:-/var/cache/qworker}"
QWORKER_STOP_TIMEOUT="${QWORKER_STOP_TIMEOUT:-300}"
PULL_BACKOFF_MAX="${QWORKER_PULL_BACKOFF_MAX:-30}"
RUN_BACKOFF_MAX="${QWORKER_RUN_BACKOFF_MAX:-30}"
PULL_DELAY_INIT="${QWORKER_PULL_DELAY_INIT:-2}"
RUN_DELAY_INIT="${QWORKER_RUN_DELAY_INIT:-3}"
MIN_HEALTHY_SECS="${QWORKER_MIN_HEALTHY_SECS:-30}"

if [[ ! "${QWORKER_STOP_TIMEOUT}" =~ ^[1-9][0-9]*$ ]]; then
    echo "error: invalid QWORKER_STOP_TIMEOUT: ${QWORKER_STOP_TIMEOUT}" >&2
    exit 1
fi
for val in "${PULL_BACKOFF_MAX}" "${RUN_BACKOFF_MAX}" "${PULL_DELAY_INIT}" "${RUN_DELAY_INIT}"; do
    if [[ ! "${val}" =~ ^[1-9][0-9]*$ ]]; then
        echo "error: invalid backoff setting: ${val}" >&2
        exit 1
    fi
done
if [[ ! "${MIN_HEALTHY_SECS}" =~ ^[0-9]+$ ]]; then
    echo "error: invalid QWORKER_MIN_HEALTHY_SECS: ${MIN_HEALTHY_SECS}" >&2
    exit 1
fi

if [[ -z "${QWORKER_IMAGE:-}" ]]; then
    : "${MASTER_PRIVATE_IP:?MASTER_PRIVATE_IP or QWORKER_IMAGE is required}"
    host="${MASTER_PRIVATE_IP}"
    if [[ "${host}" == *:* && "${host}" != \[*\] ]]; then
        host="[${host}]"
    fi
    QWORKER_IMAGE="${host}:5000/qsuite-worker:latest"
fi
if [[ "${QWORKER_IMAGE}" =~ [[:space:][:cntrl:]] ]]; then
    echo "error: invalid QWORKER_IMAGE: ${QWORKER_IMAGE}" >&2
    exit 1
fi

if [[ ! -f "${QWORKER_CONFIG}" ]]; then
    echo "error: missing config file ${QWORKER_CONFIG}" >&2
    exit 1
fi

mkdir -p "${QWORKER_CACHE_DIR}" "${QWORKER_CACHE_DIR}/cas" "${QWORKER_CACHE_DIR}/plugins"

stopping=0
sleep_pid=""
forward_stop() {
    stopping=1
    if [[ -n "${sleep_pid}" ]]; then
        kill "${sleep_pid}" >/dev/null 2>&1 || true
    fi
    docker stop -t "${QWORKER_STOP_TIMEOUT}" qworker >/dev/null 2>&1 || true
}
trap forward_stop INT TERM

wait_interruptible() {
    local secs="$1"
    sleep "${secs}" &
    sleep_pid=$!
    wait "${sleep_pid}" >/dev/null 2>&1 || true
    sleep_pid=""
}

pull_delay="${PULL_DELAY_INIT}"
run_delay="${RUN_DELAY_INIT}"

while [[ "${stopping}" -eq 0 ]]; do
    if ! docker pull "${QWORKER_IMAGE}"; then
        if [[ "${stopping}" -eq 1 ]]; then
            break
        fi
        echo "docker pull failed for ${QWORKER_IMAGE}, retrying in ${pull_delay}s..." >&2
        wait_interruptible "${pull_delay}"
        pull_delay=$((pull_delay * 2))
        if [[ "${pull_delay}" -gt "${PULL_BACKOFF_MAX}" ]]; then
            pull_delay="${PULL_BACKOFF_MAX}"
        fi
        continue
    fi
    pull_delay="${PULL_DELAY_INIT}"

    if [[ "${stopping}" -eq 1 ]]; then
        break
    fi

    started_at="$(date +%s)"
    set +e
    docker run --rm --name qworker --network host --stop-timeout "${QWORKER_STOP_TIMEOUT}" \
        -e CANDLE_NUM_THREADS="${CANDLE_NUM_THREADS:-1}" \
        -e RAYON_NUM_THREADS="${RAYON_NUM_THREADS:-1}" \
        -v "${QWORKER_CONFIG}:/etc/qsuite/qworker.toml:ro" \
        -v "${QWORKER_CACHE_DIR}:/var/cache/qworker" \
        "${QWORKER_IMAGE}" \
        qworker --config /etc/qsuite/qworker.toml
    code=$?
    set -e
    ran_secs=$(( $(date +%s) - started_at ))

    if [[ "${code}" -eq 0 || "${stopping}" -eq 1 ]]; then
        break
    fi
    if [[ "${code}" -eq 1 ]]; then
        echo "qworker exited with permanent config/auth error (code=1): ${QWORKER_CONFIG}" >&2
        exit 1
    fi
    if [[ "${code}" -eq 75 ]]; then
        echo "qworker upgrade required (code=75), re-pulling ${QWORKER_IMAGE}..." >&2
        run_delay="${RUN_DELAY_INIT}"
        wait_interruptible 1
        continue
    fi

    if [[ "${ran_secs}" -ge "${MIN_HEALTHY_SECS}" ]]; then
        run_delay="${RUN_DELAY_INIT}"
    fi
    echo "qworker exited unexpectedly (code=${code}, ran=${ran_secs}s), retrying in ${run_delay}s..." >&2
    wait_interruptible "${run_delay}"
    run_delay=$((run_delay * 2))
    if [[ "${run_delay}" -gt "${RUN_BACKOFF_MAX}" ]]; then
        run_delay="${RUN_BACKOFF_MAX}"
    fi
done
