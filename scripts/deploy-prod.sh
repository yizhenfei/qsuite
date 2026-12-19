#!/usr/bin/env bash
set -euo pipefail

# 在本地（如 Apple Silicon Mac + OrbStack）构建 linux/amd64 生产产物，
# 通过纯 SSH 通道增量传输到生产主节点（默认仅传输 ~25-30 MiB 的二进制与前端静态资源），
# 在远端基于缓存的基础镜像瞬间装配并推送到本地私有 registry，随后滚动重启、健康检查与 GC。

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd -P)"

DEPLOY_SSH_TARGET="${DEPLOY_SSH_TARGET:-aliyun}"
DEPLOY_COMPOSE_DIR="${DEPLOY_COMPOSE_DIR:-/data/qsuite}"
BASE_IMAGE_TAG="qsuite-runtime-base:latest"
ALLOW_DIRTY=0
BUILD_ONLY=0
FULL_IMAGE=0
NO_CACHE=0

usage() {
  cat <<'EOF'
用法: scripts/deploy-prod.sh [选项]

选项:
  --host <ssh_host>       SSH 目标（默认: aliyun，可用环境变量 DEPLOY_SSH_TARGET 覆盖）
  --compose-dir <dir>     生产机 compose 目录（默认: /data/qsuite，可用 DEPLOY_COMPOSE_DIR 覆盖）
  --full-image            构建并传输完整 runtime 镜像（仅在修改 Node/Codex/LightGBM/Rust 等基础层时需要）
  --allow-dirty           允许存在未提交变更时构建并推送（tag 会附加 -dirty）
  --build-only            仅在本地构建 linux/amd64 产物，不传输不重启
  --no-cache              禁用 Docker 层缓存全量重建
  -h, --help              显示此帮助信息

示例:
  ./scripts/deploy-prod.sh
  ./scripts/deploy-prod.sh --build-only
  ./scripts/deploy-prod.sh --full-image
EOF
}

log() {
  printf '[%s] %s\n' "$(date '+%H:%M:%S')" "$*"
}

fail() {
  printf '[%s] ERROR: %s\n' "$(date '+%H:%M:%S')" "$*" >&2
  exit 1
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --host)
      [[ $# -ge 2 ]] || fail "--host 需要参数"
      DEPLOY_SSH_TARGET="$2"
      shift 2
      ;;
    --compose-dir)
      [[ $# -ge 2 ]] || fail "--compose-dir 需要参数"
      DEPLOY_COMPOSE_DIR="$2"
      shift 2
      ;;
    --full-image)
      FULL_IMAGE=1
      shift
      ;;
    --allow-dirty)
      ALLOW_DIRTY=1
      shift
      ;;
    --build-only)
      BUILD_ONLY=1
      shift
      ;;
    --no-cache)
      NO_CACHE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      fail "未知参数: $1（使用 --help 查看用法）"
      ;;
  esac
done

cd "${REPO_ROOT}"

# 1. 检查 Docker 与 Buildx 环境
if ! command -v docker >/dev/null 2>&1; then
  export PATH="${HOME}/.orbstack/bin:/usr/local/bin:${PATH}"
fi
command -v docker >/dev/null 2>&1 || fail "未找到 docker 命令，请先安装并启动 OrbStack 或 Docker Desktop"
if ! docker info >/dev/null 2>&1; then
  if command -v orb >/dev/null 2>&1; then
    log "Docker daemon 未运行，正在启动 OrbStack..."
    orb start >/dev/null 2>&1 || true
    for _ in $(seq 1 30); do
      if docker info >/dev/null 2>&1; then break; fi
      sleep 1
    done
  fi
  docker info >/dev/null 2>&1 || fail "Docker daemon 仍未就绪，请先启动 OrbStack / Docker"
fi

# 2. 检查 Git 状态并计算 BUILD_SHA
DIRTY_SUFFIX=""
if [[ -n "$(git status --porcelain)" ]]; then
  if [[ "${ALLOW_DIRTY}" -ne 1 ]]; then
    fail "当前工作区有未提交修改。请先提交，或传入 --allow-dirty 强制构建"
  fi
  DIRTY_SUFFIX="-dirty"
fi

BUILD_SHA="$(git rev-parse --short=12 HEAD)${DIRTY_SUFFIX}"
BUILD_ID="${BUILD_SHA}-linux-x86_64"

TMP_DIR="$(mktemp -d /tmp/qsuite-deploy.XXXXXX)"
cleanup() {
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

SSH_OPTS=(
  -o StrictHostKeyChecking=accept-new
  -o BatchMode=yes
  -o ConnectTimeout=15
  -o ServerAliveInterval=15
  -o ServerAliveCountMax=6
  -o Compression=no
)

# 3. 本地构建 linux/amd64 产物
COMMON_BUILD_ARGS=(
  buildx build
  --platform linux/amd64
  --build-arg "QSUITE_BUILD_ID=${BUILD_ID}"
)
if [[ "${NO_CACHE}" -eq 1 ]]; then
  COMMON_BUILD_ARGS+=(--no-cache)
fi

if [[ "${FULL_IMAGE}" -eq 1 ]]; then
  LOCAL_FULL_IMAGE="qsuite-local:${BUILD_SHA}"
  log "开始构建完整生产镜像 (--full-image, platform=linux/amd64, QSUITE_BUILD_ID=${BUILD_ID})"
  docker "${COMMON_BUILD_ARGS[@]}" --load -t "${LOCAL_FULL_IMAGE}" .

  if [[ "${BUILD_ONLY}" -eq 1 ]]; then
    log "已完成本地完整镜像构建 (--build-only): ${LOCAL_FULL_IMAGE}"
    exit 0
  fi
else
  PAYLOAD_TAR_GZ="${TMP_DIR}/qsuite-payload-${BUILD_SHA}.tar.gz"
  log "开始增量构建生产二进制与前端资源 (platform=linux/amd64, QSUITE_BUILD_ID=${BUILD_ID})"
  docker "${COMMON_BUILD_ARGS[@]}" \
    --target artifacts \
    --output "type=tar,dest=${TMP_DIR}/payload.tar" \
    .
  gzip -3 -c "${TMP_DIR}/payload.tar" > "${PAYLOAD_TAR_GZ}"
  rm -f "${TMP_DIR}/payload.tar"
  PAYLOAD_SIZE="$(du -h "${PAYLOAD_TAR_GZ}" | awk '{print $1}')"
  log "本地产物打包完成: ${PAYLOAD_SIZE}"

  if [[ "${BUILD_ONLY}" -eq 1 ]]; then
    log "已完成本地产物构建 (--build-only)，大小: ${PAYLOAD_SIZE}"
    exit 0
  fi
fi

# 4. 同步编排文件并确保远端私有 registry 运行
log "同步 deploy/docker-compose.master.yml 到 ${DEPLOY_SSH_TARGET}:${DEPLOY_COMPOSE_DIR}/docker-compose.yml"
scp "${SSH_OPTS[@]}" deploy/docker-compose.master.yml \
  "${DEPLOY_SSH_TARGET}:${DEPLOY_COMPOSE_DIR}/docker-compose.yml"

if ! ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" "docker image inspect registry:2 >/dev/null 2>&1"; then
  log "远端缺少 registry:2 镜像，正在从本机冷启动传输..."
  docker pull --platform linux/amd64 registry:2
  docker save registry:2 | gzip -3 | ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" "gunzip | docker load"
fi

log "确保远端私有 registry 容器已启动..."
ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" \
  "cd '${DEPLOY_COMPOSE_DIR}' && docker compose up -d registry"

# 5. 传输产物并在远端装配镜像 + 推入远端本地 registry
if [[ "${FULL_IMAGE}" -eq 1 ]]; then
  log "通过 SSH 流式传输完整镜像到 ${DEPLOY_SSH_TARGET}..."
  docker save "${LOCAL_FULL_IMAGE}" | gzip -3 | ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" "gunzip | docker load"
  ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- "${LOCAL_FULL_IMAGE}" "${BUILD_SHA}" "${BASE_IMAGE_TAG}" <<'REMOTE_FULL'
set -euo pipefail
SRC_IMG="$1"
CURRENT_SHA="$2"
BASE_TAG="$3"
docker tag "${SRC_IMG}" "${BASE_TAG}"
docker tag "${SRC_IMG}" "127.0.0.1:5000/qsuite:${CURRENT_SHA}"
docker tag "${SRC_IMG}" "127.0.0.1:5000/qsuite:latest"
docker rmi "${SRC_IMG}" >/dev/null 2>&1 || true
docker push "127.0.0.1:5000/qsuite:${CURRENT_SHA}"
docker push "127.0.0.1:5000/qsuite:latest"
REMOTE_FULL
else
  log "通过 SSH 传输增量产物包 (${PAYLOAD_SIZE}) 到 ${DEPLOY_SSH_TARGET}..."
  scp "${SSH_OPTS[@]}" "${PAYLOAD_TAR_GZ}" "${DEPLOY_SSH_TARGET}:/tmp/qsuite-payload-${BUILD_SHA}.tar.gz"

  log "在 ${DEPLOY_SSH_TARGET} 上基于基础层装配镜像并推入本地私有 registry..."
  ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- "${BUILD_SHA}" "${BASE_IMAGE_TAG}" <<'REMOTE_PACK'
set -euo pipefail
CURRENT_SHA="$1"
BASE_TAG="$2"
PAYLOAD="/tmp/qsuite-payload-${CURRENT_SHA}.tar.gz"
WORK_DIR="$(mktemp -d /tmp/qsuite-assemble.XXXXXX)"
trap 'rm -rf "${WORK_DIR}" "${PAYLOAD}"' EXIT

# 首次使用时，从现有生产镜像初始化固定基础层，避免每次叠加层数增长
if ! docker image inspect "${BASE_TAG}" >/dev/null 2>&1; then
  if ! docker image inspect 127.0.0.1:5000/qsuite:latest >/dev/null 2>&1; then
    docker pull 127.0.0.1:5000/qsuite:latest
  fi
  docker tag 127.0.0.1:5000/qsuite:latest "${BASE_TAG}"
fi

tar -xzf "${PAYLOAD}" -C "${WORK_DIR}"
cat > "${WORK_DIR}/Dockerfile" <<DOCKERFILE
FROM ${BASE_TAG}
RUN rm -rf /app/web/dist
COPY bin/ /usr/local/bin/
COPY web/dist /app/web/dist
DOCKERFILE

docker build -q \
  -t "127.0.0.1:5000/qsuite:${CURRENT_SHA}" \
  -t "127.0.0.1:5000/qsuite:latest" \
  "${WORK_DIR}"

docker push "127.0.0.1:5000/qsuite:${CURRENT_SHA}"
docker push "127.0.0.1:5000/qsuite:latest"
REMOTE_PACK
fi

# 6. 远端拉取、平滑重启、健康检查与旧镜像 GC
log "在 ${DEPLOY_SSH_TARGET} 上平滑重启 qsuited 并验证健康状态..."
ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- "${DEPLOY_COMPOSE_DIR}" "${BUILD_SHA}" <<'REMOTE_RESTART'
set -euo pipefail
COMPOSE_DIR="$1"
CURRENT_SHA="$2"
cd "${COMPOSE_DIR}"

prev_keep=""
if [ -f .last_deployed_sha ]; then
  prev_keep="$(cat .last_deployed_sha)"
fi

docker compose pull qsuited
docker compose up -d qsuited

healthy=0
for _ in $(seq 1 120); do
  if curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:7878/api/health >/dev/null 2>&1; then
    healthy=1
    break
  fi
  sleep 1
done
if [ "${healthy}" -ne 1 ]; then
  echo "qsuited failed health check on 127.0.0.1:7878/api/health" >&2
  docker logs --tail 50 qsuited >&2 || true
  exit 1
fi

printf '%s\n' "${CURRENT_SHA}" > .last_deployed_sha

# 清理私有 registry 旧 tag（保留 latest + 当前 SHA + 上一个 SHA）
tags_json="$(curl --noproxy '*' -fsS http://127.0.0.1:5000/v2/qsuite/tags/list || echo '{}')"
OLD_TAGS="$(python3 -c 'import json,sys; keep={"latest",sys.argv[1],sys.argv[2]}; print("\n".join(t for t in (json.loads(sys.argv[3]).get("tags") or []) if t not in keep))' "${CURRENT_SHA}" "${prev_keep}" "${tags_json}")"

for tag in ${OLD_TAGS}; do
  digest="$(curl --noproxy '*' -fsSI \
    -H 'Accept: application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json' \
    "http://127.0.0.1:5000/v2/qsuite/manifests/${tag}" \
    | awk 'tolower($1)=="docker-content-digest:" {gsub("\r","",$2); print $2}' || true)"
  if [ -n "${digest}" ]; then
    curl --noproxy '*' -fsS -X DELETE "http://127.0.0.1:5000/v2/qsuite/manifests/${digest}" >/dev/null 2>&1 || true
  fi
done

docker exec qsuite-registry /bin/registry garbage-collect --delete-untagged /etc/docker/registry/config.yml >/dev/null 2>&1 || true
docker image prune -f >/dev/null 2>&1 || true
REMOTE_RESTART

log "部署完成！当前运行版本: ${BUILD_SHA}"
