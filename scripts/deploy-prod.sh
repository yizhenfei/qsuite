#!/usr/bin/env bash
set -euo pipefail

# Release Manager linux/amd64 dual-image build & controlled transfer entrypoint.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd -P)"
SOURCE_DIR="${REPO_ROOT}"

DEPLOY_SSH_TARGET="${DEPLOY_SSH_TARGET:-aliyun}"
DEPLOY_COMPOSE_DIR="${DEPLOY_COMPOSE_DIR:-/data/qsuite}"
MASTER_REPO="qsuite"
WORKER_REPO="qsuite-worker"
MASTER_BASE_IMAGE_TAG="qsuite-runtime-base:latest"
WORKER_BASE_IMAGE_TAG="qsuite-worker-base:latest"
ALLOW_DIRTY=0
BUILD_ONLY=0
FULL_IMAGE=0
NO_CACHE=0
RELEASE_SHA=""
EXPECTED_PREVIOUS=""
RELEASE_TOKEN="${QSUITE_RELEASE_TOKEN:-}"
unset QSUITE_RELEASE_TOKEN

usage() {
  cat <<'EOF'
本地构建: scripts/deploy-prod.sh --build-only [选项]
受控发布: Release Manager 调用时必须提供 --release-sha <完整提交哈希>、
          --expected-previous <当前部署版本> 和有效发布锁。禁止直接发布。

选项:
  --source-dir <dir>      构建源码目录（默认仓库根目录，供受管发布脚本隔离构建使用）
  --host <ssh_host>       SSH 目标（aliyun）
  --compose-dir <dir>     生产机 compose 目录（/data/qsuite）
  --full-image            构建并传输完整 master-runtime 与 worker-runtime 镜像
  --allow-dirty           仅本地构建允许未提交的变更（tag 会附加 -dirty）
  --build-only            仅在本地构建 linux/amd64 产物，不传输不重启
  --no-cache              禁用 Docker 层缓存全量重建
  -h, --help              显示此帮助信息

示例:
  ./scripts/deploy-prod.sh --build-only
  ./scripts/deploy-prod.sh --build-only --full-image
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
    --release-sha)
      [[ $# -ge 2 ]] || fail "missing release SHA"
      RELEASE_SHA="$2"
      shift 2
      ;;
    --expected-previous)
      [[ $# -ge 2 ]] || fail "missing previous SHA"
      EXPECTED_PREVIOUS="$2"
      shift 2
      ;;
    --source-dir)
      [[ $# -ge 2 ]] || fail "--source-dir 需要参数"
      SOURCE_DIR="$2"
      shift 2
      ;;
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

[[ -d "${SOURCE_DIR}" ]] || fail "源码目录不存在: ${SOURCE_DIR}"
SOURCE_DIR="$(cd -- "${SOURCE_DIR}" && pwd -P)"
cd "${SOURCE_DIR}"
if [[ "$BUILD_ONLY" -ne 1 ]]; then
  [[ "$DEPLOY_SSH_TARGET" == aliyun && "$DEPLOY_COMPOSE_DIR" == /data/qsuite ]] || fail "invalid production destination"
  [[ "$ALLOW_DIRTY" -eq 0 && "$RELEASE_SHA" =~ ^([0-9a-f]{40}|[0-9a-f]{64})$ && "$EXPECTED_PREVIOUS" =~ ^[0-9a-f]{7,64}$ ]] || fail "use Release Manager for production deployment"
  [[ "${RELEASE_TOKEN}" =~ ^[0-9a-f]{48}$ ]] || fail "missing release lock"
  actual_head=$(git rev-parse HEAD) || fail "cannot read HEAD"
  [[ "$actual_head" == "$RELEASE_SHA" ]] || fail "candidate changed"
fi

# 1. 检查 Docker 与 Buildx 环境
command -v docker >/dev/null 2>&1 || fail "未找到 docker 命令"
docker info >/dev/null 2>&1 || fail "Docker daemon 未就绪"

# 2. 检查 Git 状态并计算 BUILD_SHA
DIRTY_SUFFIX=""
worktree_status=$(git status --porcelain) || fail "无法读取 Git 工作区状态"
if [[ -n "$worktree_status" ]]; then
  if [[ "${ALLOW_DIRTY}" -ne 1 ]]; then
    fail "当前工作区有未提交修改。请先提交，或仅在本地构建时使用 --build-only --allow-dirty"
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
  --provenance=false
  --sbom=false
  --build-arg "QSUITE_BUILD_ID=${BUILD_ID}"
)
if [[ "${NO_CACHE}" -eq 1 ]]; then
  COMMON_BUILD_ARGS+=(--no-cache)
fi

LOCAL_MASTER_IMAGE="qsuite-local:${BUILD_SHA}"
LOCAL_WORKER_IMAGE="qsuite-worker-local:${BUILD_SHA}"

build_worker_full() {
  log "开始构建完整 worker 镜像 (target=worker-runtime, QSUITE_BUILD_ID=${BUILD_ID})"
  docker "${COMMON_BUILD_ARGS[@]}" --target worker-runtime --load -t "${LOCAL_WORKER_IMAGE}" .
}

if [[ "${FULL_IMAGE}" -eq 1 ]]; then
  log "开始构建完整主镜像与 worker 镜像 (--full-image, platform=linux/amd64, QSUITE_BUILD_ID=${BUILD_ID})"
  docker "${COMMON_BUILD_ARGS[@]}" --target master-runtime --load -t "${LOCAL_MASTER_IMAGE}" .
  build_worker_full

  if [[ "${BUILD_ONLY}" -eq 1 ]]; then
    log "已完成本地完整双镜像构建 (--build-only): ${LOCAL_MASTER_IMAGE}, ${LOCAL_WORKER_IMAGE}"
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

"${QSUITE_RELEASE_PYTHON:?missing Release Manager Python}" "${SCRIPT_DIR}/release_manager.py" recheck --target "$RELEASE_SHA" --previous "$EXPECTED_PREVIOUS"
verify_release_lock() {
  printf '%s' "$RELEASE_TOKEN" | "$QSUITE_RELEASE_PYTHON" "${SCRIPT_DIR}/release_runtime.py" guard --target "$RELEASE_SHA" --previous "$EXPECTED_PREVIOUS"
}
verify_release_lock

# 4. 同步编排文件并确保远端私有 registry 运行
log "同步 deploy/docker-compose.master.yml 到 ${DEPLOY_SSH_TARGET}:${DEPLOY_COMPOSE_DIR}/docker-compose.yml"
scp "${SSH_OPTS[@]}" deploy/docker-compose.master.yml \
  "${DEPLOY_SSH_TARGET}:${DEPLOY_COMPOSE_DIR}/docker-compose.yml"

if ! ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" "docker image inspect registry:2 >/dev/null 2>&1"; then
  log "远端缺少 registry:2 镜像，正在从本机冷启动传输..."
  docker pull --platform linux/amd64 registry:2
  docker save registry:2 | gzip -3 | ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" "gunzip | docker load"
fi

log "确保远端私有 registry 容器已启动并清理悬空层索引..."
ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- "${DEPLOY_COMPOSE_DIR}" <<'REMOTE_REGISTRY_PREP'
set -euo pipefail
cd "$1"
docker compose up -d registry
removed="$(docker exec qsuite-registry sh -c '
root=/var/lib/registry/docker/registry/v2
count=0
for link_dir in "$root"/repositories/*/_layers/sha256/*; do
  [ -d "$link_dir" ] || continue
  d="${link_dir##*/}"
  pre="$(printf "%.2s" "$d")"
  if [ ! -f "$root/blobs/sha256/$pre/$d/data" ]; then
    rm -rf "$link_dir"
    count=$((count + 1))
  fi
done
echo "$count"
')"
if [ "${removed}" -gt 0 ]; then
  docker restart qsuite-registry >/dev/null
fi
for _ in $(seq 1 30); do
  if curl --noproxy '*' -fsS http://127.0.0.1:5000/v2/ >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
REMOTE_REGISTRY_PREP

registry_repair_and_push_script() {
  cat <<'REMOTE_PUSH'
registry_repair_and_push() {
  local repo="$1"
  shift
  python3 - "${repo}" "$@" <<'PY'
import json, sys, urllib.error, urllib.request
repo, tags = sys.argv[1], sys.argv[2:]
ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
BASE = f"http://127.0.0.1:5000/v2/{repo}/manifests"
for tag in dict.fromkeys(tags):
    try:
        req = urllib.request.Request(f"{BASE}/{tag}", headers={"Accept": ACCEPT})
        with opener.open(req, timeout=5) as resp:
            top_digest = resp.headers.get("Docker-Content-Digest")
            doc = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        if e.code == 404:
            continue
        raise
    broken = False
    for child in doc.get("manifests") or []:
        d = child.get("digest")
        if not d:
            continue
        try:
            with opener.open(urllib.request.Request(f"{BASE}/{d}", method="HEAD", headers={"Accept": ACCEPT}), timeout=5):
                pass
        except urllib.error.HTTPError as e:
            if e.code == 404:
                broken = True
                break
            raise
    if broken and top_digest:
        try:
            with opener.open(urllib.request.Request(f"{BASE}/{top_digest}", method="DELETE"), timeout=5):
                pass
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
PY
  for tag in "$@"; do
    docker push "127.0.0.1:5000/${repo}:${tag}"
  done
}

verify_repo_tags() {
  local repo="$1"
  shift
  python3 - "${repo}" "$@" <<'PY'
import json, sys, urllib.request
repo, tags = sys.argv[1], sys.argv[2:]
ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
REPO = f"http://127.0.0.1:5000/v2/{repo}"

def get_manifest(ref):
    req = urllib.request.Request(f"{REPO}/manifests/{ref}", headers={"Accept": ACCEPT})
    with opener.open(req, timeout=5) as resp:
        return resp.headers.get("Docker-Content-Digest", ""), json.loads(resp.read().decode("utf-8"))

for tag in dict.fromkeys(tags):
    digest, doc = get_manifest(tag)
    if "manifests" in doc:
        amd64 = [
            m["digest"]
            for m in doc["manifests"]
            if m.get("platform", {}).get("os") == "linux"
            and m.get("platform", {}).get("architecture") == "amd64"
        ]
        if not amd64:
            raise SystemExit(f"registry 校验失败: {repo}:{tag} 缺少 linux/amd64 子 manifest")
        digest, doc = get_manifest(amd64[0])
    for item in [doc["config"], *(doc.get("layers") or [])]:
        blob_digest, expected = item["digest"], item["size"]
        req = urllib.request.Request(f"{REPO}/blobs/{blob_digest}", headers={"Range": "bytes=0-0"})
        with opener.open(req, timeout=5) as resp:
            cr = resp.headers.get("Content-Range", "")
            actual = int(cr.split("/")[-1]) if "/" in cr else int(resp.headers.get("Content-Length", "0"))
            body = resp.read()
            if expected > 0 and (len(body) != 1 or actual != expected):
                raise SystemExit(f"registry 校验失败: {repo} blob {blob_digest} 磁盘大小异常 (expected={expected}, actual={actual}, read={len(body)})")
    print(f"verified {repo}:{tag} {digest}")
PY
}
REMOTE_PUSH
}

# 5. 传输产物并在远端装配双镜像 + 先推不可变版本标签并校验
if [[ "${FULL_IMAGE}" -eq 1 ]]; then
  log "通过 SSH 流式传输完整 master/worker 双镜像到 ${DEPLOY_SSH_TARGET}..."
  docker save "${LOCAL_MASTER_IMAGE}" "${LOCAL_WORKER_IMAGE}" | gzip -3 | ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" "gunzip | docker load"
  {
    registry_repair_and_push_script
    cat <<'REMOTE_FULL'
set -euo pipefail
MASTER_SRC="$1"
WORKER_SRC="$2"
CURRENT_SHA="$3"
MASTER_REPO="$4"
WORKER_REPO="$5"
MASTER_BASE="$6"
WORKER_BASE="$7"
docker tag "${MASTER_SRC}" "${MASTER_BASE}"
docker tag "${MASTER_SRC}" "127.0.0.1:5000/${MASTER_REPO}:${CURRENT_SHA}"
docker tag "${WORKER_SRC}" "${WORKER_BASE}"
docker tag "${WORKER_SRC}" "127.0.0.1:5000/${WORKER_REPO}:${CURRENT_SHA}"
docker rmi "${MASTER_SRC}" "${WORKER_SRC}" >/dev/null 2>&1 || true
registry_repair_and_push "${MASTER_REPO}" "${CURRENT_SHA}"
registry_repair_and_push "${WORKER_REPO}" "${CURRENT_SHA}"
verify_repo_tags "${MASTER_REPO}" "${CURRENT_SHA}"
verify_repo_tags "${WORKER_REPO}" "${CURRENT_SHA}"
REMOTE_FULL
  } | ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- \
    "${LOCAL_MASTER_IMAGE}" "${LOCAL_WORKER_IMAGE}" "${BUILD_SHA}" \
    "${MASTER_REPO}" "${WORKER_REPO}" "${MASTER_BASE_IMAGE_TAG}" "${WORKER_BASE_IMAGE_TAG}"
else
  # 若远端缺少独立 worker 基座，则从完整 worker-runtime 目标构建，严禁从主镜像裁剪
  NEED_WORKER_FULL=0
  if ! ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- "${WORKER_BASE_IMAGE_TAG}" "${WORKER_REPO}" <<'REMOTE_CHECK_WORKER_BASE'
set -euo pipefail
WORKER_BASE="$1"
WORKER_REPO="$2"
if docker image inspect "${WORKER_BASE}" >/dev/null 2>&1; then
  exit 0
fi
if docker image inspect "127.0.0.1:5000/${WORKER_REPO}:latest" >/dev/null 2>&1; then
  exit 0
fi
if docker pull "127.0.0.1:5000/${WORKER_REPO}:latest" >/dev/null 2>&1; then
  exit 0
fi
exit 1
REMOTE_CHECK_WORKER_BASE
  then
    NEED_WORKER_FULL=1
    log "远端缺少 ${WORKER_BASE_IMAGE_TAG} 基座，改为本地完整构建 worker-runtime（不从主镜像裁剪）..."
    build_worker_full
  fi

  log "通过 SSH 传输增量产物包 (${PAYLOAD_SIZE}) 到 ${DEPLOY_SSH_TARGET}..."
  scp "${SSH_OPTS[@]}" "${PAYLOAD_TAR_GZ}" "${DEPLOY_SSH_TARGET}:/tmp/qsuite-payload-${BUILD_SHA}.tar.gz"
  if [[ "${NEED_WORKER_FULL}" -eq 1 ]]; then
    log "通过 SSH 流式传输完整 worker 镜像到 ${DEPLOY_SSH_TARGET}..."
    docker save "${LOCAL_WORKER_IMAGE}" | gzip -3 | ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" "gunzip | docker load"
  fi

  log "在 ${DEPLOY_SSH_TARGET} 上基于各自基座装配双镜像并推入本地私有 registry..."
  {
    registry_repair_and_push_script
    cat <<'REMOTE_PACK'
set -euo pipefail
CURRENT_SHA="$1"
MASTER_REPO="$2"
WORKER_REPO="$3"
MASTER_BASE="$4"
WORKER_BASE="$5"
NEED_WORKER_FULL="$6"
WORKER_SRC="$7"
PAYLOAD="/tmp/qsuite-payload-${CURRENT_SHA}.tar.gz"
WORK_DIR="$(mktemp -d /tmp/qsuite-assemble.XXXXXX)"
trap 'rm -rf "${WORK_DIR}" "${PAYLOAD}"' EXIT

if ! docker image inspect "${MASTER_BASE}" >/dev/null 2>&1; then
  if ! docker image inspect "127.0.0.1:5000/${MASTER_REPO}:latest" >/dev/null 2>&1; then
    docker pull "127.0.0.1:5000/${MASTER_REPO}:latest"
  fi
  docker tag "127.0.0.1:5000/${MASTER_REPO}:latest" "${MASTER_BASE}"
fi

tar -xzf "${PAYLOAD}" -C "${WORK_DIR}"
mkdir -p "${WORK_DIR}/master" "${WORK_DIR}/worker"
cp -a "${WORK_DIR}/bin" "${WORK_DIR}/master/bin"
cp -a "${WORK_DIR}/web" "${WORK_DIR}/master/web"
cat > "${WORK_DIR}/master/Dockerfile" <<DOCKERFILE
FROM ${MASTER_BASE}
RUN rm -rf /app/web/dist
COPY bin/ /usr/local/bin/
COPY web/dist /app/web/dist
DOCKERFILE
docker buildx build \
  --platform linux/amd64 \
  --provenance=false \
  --sbom=false \
  --load \
  -q \
  -t "127.0.0.1:5000/${MASTER_REPO}:${CURRENT_SHA}" \
  "${WORK_DIR}/master"

if [[ "${NEED_WORKER_FULL}" -eq 1 ]]; then
  docker tag "${WORKER_SRC}" "${WORKER_BASE}"
  docker tag "${WORKER_SRC}" "127.0.0.1:5000/${WORKER_REPO}:${CURRENT_SHA}"
  docker rmi "${WORKER_SRC}" >/dev/null 2>&1 || true
else
  if ! docker image inspect "${WORKER_BASE}" >/dev/null 2>&1; then
    docker tag "127.0.0.1:5000/${WORKER_REPO}:latest" "${WORKER_BASE}"
  fi
  cp "${WORK_DIR}/bin/qworker" "${WORK_DIR}/worker/qworker"
  cat > "${WORK_DIR}/worker/Dockerfile" <<DOCKERFILE
FROM ${WORKER_BASE}
COPY qworker /usr/local/bin/qworker
DOCKERFILE
  docker buildx build \
    --platform linux/amd64 \
    --provenance=false \
    --sbom=false \
    --load \
    -q \
    -t "127.0.0.1:5000/${WORKER_REPO}:${CURRENT_SHA}" \
    "${WORK_DIR}/worker"
fi

registry_repair_and_push "${MASTER_REPO}" "${CURRENT_SHA}"
registry_repair_and_push "${WORKER_REPO}" "${CURRENT_SHA}"
verify_repo_tags "${MASTER_REPO}" "${CURRENT_SHA}"
verify_repo_tags "${WORKER_REPO}" "${CURRENT_SHA}"
REMOTE_PACK
  } | ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- \
    "${BUILD_SHA}" "${MASTER_REPO}" "${WORKER_REPO}" \
    "${MASTER_BASE_IMAGE_TAG}" "${WORKER_BASE_IMAGE_TAG}" \
    "${NEED_WORKER_FULL}" "${LOCAL_WORKER_IMAGE}"
fi

# 6. 双不可变版本标签校验通过后再切换 latest、重启主节点与执行双仓库 GC
verify_release_lock
log "在 ${DEPLOY_SSH_TARGET} 上切换 latest 标签、平滑重启 qsuited 并验证健康状态..."
{
  registry_repair_and_push_script
  cat <<'REMOTE_RESTART'
set -euo pipefail
COMPOSE_DIR="$1"
CURRENT_SHA="$2"
MASTER_REPO="$3"
WORKER_REPO="$4"
cd "${COMPOSE_DIR}"

prev_keep=""
if [ -f .last_deployed_sha ]; then
  prev_keep="$(cat .last_deployed_sha)"
fi

docker tag "127.0.0.1:5000/${MASTER_REPO}:${CURRENT_SHA}" "127.0.0.1:5000/${MASTER_REPO}:latest"
docker tag "127.0.0.1:5000/${WORKER_REPO}:${CURRENT_SHA}" "127.0.0.1:5000/${WORKER_REPO}:latest"
registry_repair_and_push "${MASTER_REPO}" "latest"
registry_repair_and_push "${WORKER_REPO}" "latest"

override=$(mktemp)
trap 'rm -f "$override"' EXIT
printf 'services:\n  qsuited:\n    image: 127.0.0.1:5000/%s:%s\n' "$MASTER_REPO" "$CURRENT_SHA" > "$override"
docker compose -f docker-compose.yml -f "$override" pull qsuited
docker compose -f docker-compose.yml -f "$override" up -d qsuited
expected_image=$(docker image inspect --format '{{.Id}}' "127.0.0.1:5000/${MASTER_REPO}:${CURRENT_SHA}")
actual_image=$(docker inspect --format '{{.Image}}' qsuited)
running=$(docker inspect --format '{{.State.Running}}' qsuited)
[[ "$actual_image" == "$expected_image" && "$running" == true ]] || exit 1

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
  exit 1
fi

actual_image=$(docker inspect --format '{{.Image}}' qsuited)
running=$(docker inspect --format '{{.State.Running}}' qsuited)
[[ "$actual_image" == "$expected_image" && "$running" == true ]] || exit 1
printf '%s\n' "${CURRENT_SHA}" > .last_deployed_sha.tmp
mv .last_deployed_sha.tmp .last_deployed_sha

# 按仓库引用计数清理旧 tag 的顶层 Index 与孤儿子 manifest，同时覆盖主镜像和 worker 镜像仓库
python3 - "${CURRENT_SHA}" "${prev_keep}" "${MASTER_REPO}" "${WORKER_REPO}" <<'PY'
import json, sys, urllib.error, urllib.request

current_sha, prev_keep = sys.argv[1], sys.argv[2]
repos = sys.argv[3:]
ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

for repo_name in repos:
    REPO = f"http://127.0.0.1:5000/v2/{repo_name}"

    def fetch_manifest(ref):
        req = urllib.request.Request(f"{REPO}/manifests/{ref}", headers={"Accept": ACCEPT})
        with opener.open(req, timeout=5) as resp:
            return resp.headers.get("Docker-Content-Digest"), json.loads(resp.read().decode("utf-8"))

    def head_ok(path):
        try:
            with opener.open(urllib.request.Request(f"{REPO}/{path}", method="HEAD", headers={"Accept": ACCEPT}), timeout=5):
                return True
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return False
            raise

    try:
        with opener.open(urllib.request.Request(f"{REPO}/tags/list"), timeout=5) as resp:
            tags = json.loads(resp.read().decode("utf-8")).get("tags") or []
    except urllib.error.HTTPError as e:
        tags = [] if e.code == 404 else (_ for _ in ()).throw(e)

    keep_tags = {"latest", current_sha}
    if prev_keep and prev_keep in tags:
        keep_tags.add(prev_keep)

    tag_info = {}
    for tag in tags:
        try:
            top_digest, doc = fetch_manifest(tag)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                continue
            raise
        children = [m["digest"] for m in (doc.get("manifests") or []) if m.get("digest")]
        healthy = all(head_ok(f"manifests/{d}") for d in children)
        tag_info[tag] = (top_digest, children, healthy)

    if prev_keep in keep_tags and not tag_info.get(prev_keep, (None, [], False))[2]:
        keep_tags.discard(prev_keep)

    protected = set()
    for tag in keep_tags:
        info = tag_info.get(tag)
        if not info:
            continue
        top_digest, children, _ = info
        if top_digest:
            protected.add(top_digest)
        protected.update(children)

    to_delete = []
    for tag, (top_digest, children, _) in tag_info.items():
        if tag in keep_tags:
            continue
        if top_digest and top_digest not in protected:
            to_delete.append(top_digest)
        for child in children:
            if child not in protected:
                to_delete.append(child)

    for digest in dict.fromkeys(to_delete):
        try:
            with opener.open(urllib.request.Request(f"{REPO}/manifests/{digest}", method="DELETE"), timeout=5):
                pass
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
PY

docker exec qsuite-registry /bin/registry garbage-collect /etc/docker/registry/config.yml >/dev/null 2>&1 || true
removed_after_gc="$(docker exec qsuite-registry sh -c '
root=/var/lib/registry/docker/registry/v2
count=0
for link_dir in "$root"/repositories/*/_layers/sha256/*; do
  [ -d "$link_dir" ] || continue
  d="${link_dir##*/}"
  pre="$(printf "%.2s" "$d")"
  if [ ! -f "$root/blobs/sha256/$pre/$d/data" ]; then
    rm -rf "$link_dir"
    count=$((count + 1))
  fi
done
echo "$count"
')"
if [ "${removed_after_gc}" -gt 0 ]; then
  docker restart qsuite-registry >/dev/null
  for _ in $(seq 1 30); do
    if curl --noproxy '*' -fsS http://127.0.0.1:5000/v2/ >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
fi
docker image prune -f >/dev/null 2>&1 || true

verify_repo_tags "${MASTER_REPO}" "${CURRENT_SHA}" "latest"
verify_repo_tags "${WORKER_REPO}" "${CURRENT_SHA}" "latest"
REMOTE_RESTART
} | ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- \
  "${DEPLOY_COMPOSE_DIR}" "${BUILD_SHA}" "${MASTER_REPO}" "${WORKER_REPO}"

log "部署完成！当前运行版本: ${BUILD_SHA} (repos: ${MASTER_REPO}, ${WORKER_REPO})"
