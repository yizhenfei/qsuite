#!/usr/bin/env bash
# 远程按量 / 抢占式（Spot）算力机自举与自动热升级守护脚本
# 环境变量：
#   MASTER_PRIVATE_IP : 主节点 VPC 私网 IP（必填，例如 172.16.0.10）
#   QWORKER_CONFIG    : 宿主机 qworker.toml 路径（默认 /etc/qsuite/qworker.toml，权限建议 0600）
#   QWORKER_CACHE_DIR : 宿主机本地 CAS 缓存目录（默认 /var/cache/qworker）

set -euo pipefail

: "${MASTER_PRIVATE_IP:?必须提供主节点私网 IP 环境变量 MASTER_PRIVATE_IP}"
QWORKER_CONFIG="${QWORKER_CONFIG:-/etc/qsuite/qworker.toml}"
QWORKER_CACHE_DIR="${QWORKER_CACHE_DIR:-/var/cache/qworker}"
IMAGE="${MASTER_PRIVATE_IP}:5000/qsuite:latest"

if [[ ! -f "${QWORKER_CONFIG}" ]]; then
    echo "错误：未找到配置文件 ${QWORKER_CONFIG}" >&2
    exit 1
fi

mkdir -p "${QWORKER_CACHE_DIR}"

stopping=0
forward_stop() {
    stopping=1
    docker stop -t 300 qworker >/dev/null 2>&1 || true
}
trap forward_stop INT TERM

while [[ "${stopping}" -eq 0 ]]; do
    docker pull "${IMAGE}"
    set +e
    docker run --rm --name qworker --network host --stop-timeout 300 \
        -v "${QWORKER_CONFIG}:/etc/qsuite/qworker.toml:ro" \
        -v "${QWORKER_CACHE_DIR}:/var/cache/qworker" \
        "${IMAGE}" \
        qworker --config /etc/qsuite/qworker.toml
    code=$?
    set -e

    # 退出码 0：收到 SIGTERM 优雅排空完成下线
    if [[ "${code}" -eq 0 || "${stopping}" -eq 1 ]]; then
        break
    fi
    # 退出码 1：配置或鉴权 token 错误，停止无意义死循环重试
    if [[ "${code}" -eq 1 ]]; then
        echo "qworker 因配置或鉴权错误退出 (code=1)，请检查 ${QWORKER_CONFIG}" >&2
        exit 1
    fi
    # 退出码 75 (EX_TEMPFAIL)：主节点已发版升级返回 426，立即循环 pull 最新镜像重连
    if [[ "${code}" -eq 75 ]]; then
        echo "检测到主节点版本更新 (exit=75)，正在拉取最新镜像重连..." >&2
        sleep 1
        continue
    fi

    echo "qworker 异常退出 (code=${code})，3 秒后重连..." >&2
    sleep 3
done
