#!/usr/bin/env bash
# 在容器化部署的主节点宿主机安装透明 CLI 转发包装脚本，使 SSH 登录主节点后
# 直接执行 qdata / qsuite / qsuited 与裸机手感一致。

set -euo pipefail

DEST_DIR="${1:-/usr/local/bin}"
mkdir -p "${DEST_DIR}"

for tool in qdata qsuite qsuited; do
    target="${DEST_DIR}/${tool}"
    cat <<'EOF' > "${target}"
#!/usr/bin/env bash
set -euo pipefail
tty_flags=()
if [[ -t 0 && -t 1 ]]; then
    tty_flags=(-it)
fi
has_config=0
for arg in "$@"; do
    if [[ "${arg}" == "--config" || "${arg}" == --config=* ]]; then
        has_config=1
        break
    fi
done
bin="$(basename "$0")"
if [[ "${bin}" == "qsuite" ]]; then
    exec docker exec -i -e QSUITE_URL -e QSUITE_TOKEN -e QSUITE_PROFILE -e QSUITE_STUDY qsuited "${bin}" "$@"
elif [[ "${bin}" == "qsuited" && "${1:-}" == "auth" ]]; then
    exec docker exec "${tty_flags[@]}" qsuited "${bin}" "$@"
elif [[ "${has_config}" -eq 1 ]]; then
    exec docker exec "${tty_flags[@]}" qsuited "${bin}" "$@"
else
    exec docker exec "${tty_flags[@]}" qsuited "${bin}" --config /data/qsuite/qsuited.toml "$@"
fi
EOF
    chmod 0755 "${target}"
done

echo "已安装容器透明 CLI 转发脚本至 ${DEST_DIR}: qdata, qsuite, qsuited"
