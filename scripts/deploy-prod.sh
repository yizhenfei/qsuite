#!/usr/bin/env bash
set -euo pipefail

# 在本地（如 Apple Silicon Mac + OrbStack）构建 linux/amd64 生产产物，
# 通过纯 SSH 通道增量传输到生产主节点（默认仅传输 ~25-30 MiB 的二进制与前端静态资源），
# 在远端基于缓存的基础镜像瞬间装配并推送到本地私有 registry，随后滚动重启、健康检查与 GC。

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd -P)"
SOURCE_DIR="${REPO_ROOT}"

DEPLOY_SSH_TARGET="${DEPLOY_SSH_TARGET:-aliyun}"
DEPLOY_COMPOSE_DIR="${DEPLOY_COMPOSE_DIR:-/data/qsuite}"
BASE_IMAGE_TAG="qsuite-runtime-base:latest"
ALLOW_DIRTY=0
BUILD_ONLY=0
FULL_IMAGE=0
NO_CACHE=0
SKIP_LOCAL_CLI=0
RELEASE_SHA=""
EXPECTED_PREVIOUS=""
RELEASE_TOKEN="${QSUITE_RELEASE_TOKEN:-}"
unset QSUITE_RELEASE_TOKEN

usage() {
  cat <<'EOF'
用法: scripts/deploy-prod.sh [选项]

选项:
  --source-dir <dir>      构建源码目录（默认仓库根目录，供受管发布脚本隔离构建使用）
  --host <ssh_host>       SSH 目标（aliyun）
  --compose-dir <dir>     生产机 compose 目录（/data/qsuite）
  --full-image            构建并传输完整 runtime 镜像（仅在修改 Node/Codex/LightGBM/Rust 等基础层时需要）
  --allow-dirty           --build-only（tag 会附加 -dirty）
  --build-only            仅在本地构建 linux/amd64 产物，不传输不重启
  --no-cache              禁用 Docker 层缓存全量重建
  --skip-local-cli        部署完成后跳过自动更新本机 qsuite CLI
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
    --skip-local-cli)
      SKIP_LOCAL_CLI=1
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
worktree_status=$(git status --porcelain) || fail "无法读取 Git 工作区状态"
if [[ -n "$worktree_status" ]]; then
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
# 显式关闭 provenance / SBOM 附加层，避免生成多余的 unknown/unknown 证明子 manifest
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

# 若目标 tag 曾被旧版 --delete-untagged 误删子 manifest，先移除残缺顶层 index 确保重推完整入库
python3 - "${CURRENT_SHA}" "latest" <<'PY'
import json, sys, urllib.error, urllib.request
ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
BASE = "http://127.0.0.1:5000/v2/qsuite/manifests"
for tag in dict.fromkeys(sys.argv[1:]):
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

docker buildx build \
  --platform linux/amd64 \
  --provenance=false \
  --sbom=false \
  --load \
  -q \
  -t "127.0.0.1:5000/qsuite:${CURRENT_SHA}" \
  -t "127.0.0.1:5000/qsuite:latest" \
  "${WORK_DIR}"

# 若目标 tag 曾被旧版 --delete-untagged 误删子 manifest，先移除残缺顶层 index 确保重推完整入库
python3 - "${CURRENT_SHA}" "latest" <<'PY'
import json, sys, urllib.error, urllib.request
ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
BASE = "http://127.0.0.1:5000/v2/qsuite/manifests"
for tag in dict.fromkeys(sys.argv[1:]):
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

docker push "127.0.0.1:5000/qsuite:${CURRENT_SHA}"
docker push "127.0.0.1:5000/qsuite:latest"
REMOTE_PACK
fi

# 6. 远端拉取、平滑重启、健康检查与旧镜像 GC
verify_release_lock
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

override=$(mktemp)
trap 'rm -f "$override"' EXIT
printf 'services:\n  qsuited:\n    image: 127.0.0.1:5000/qsuite:%s\n' "$CURRENT_SHA" > "$override"
docker compose -f docker-compose.yml -f "$override" pull qsuited
docker compose -f docker-compose.yml -f "$override" up -d qsuited
expected_image=$(docker image inspect --format '{{.Id}}' "127.0.0.1:5000/qsuite:$CURRENT_SHA")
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

# 清理私有 registry 旧 tag（保留 latest + 当前 SHA + 上一个完好 SHA）
# 注意：Docker 29 (containerd image store) 推送的顶层对象为 OCI Image Index，子 manifest 无独立 tag；
# registry:2 (v2.8) 的 `garbage-collect --delete-untagged` 不识别 OCI Index 子引用，会误删有效子 manifest。
# 因此这里通过 Registry HTTP API 显式按引用计数删除旧 tag 的顶层 Index 与孤儿子 manifest，
# 再执行不带 `--delete-untagged` 的 `garbage-collect` 安全回收无主 blob，并在回收后校验算力机拉取完整性。
python3 - "${CURRENT_SHA}" "${prev_keep}" <<'PY'
import json, sys, urllib.error, urllib.request

current_sha, prev_keep = sys.argv[1], sys.argv[2]
ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
REPO = "http://127.0.0.1:5000/v2/qsuite"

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

# 若上一个保留 tag 已残缺，不再保留以免残留无效引用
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
# registry:2 的 garbage-collect 仅删除 blobs/ 数据文件，不会同步清理 repositories/*/_layers/ 下的软索引及内存缓存；
# 若不清理悬空 _layers 链接并刷新实例，后续重推复用同一层时 HEAD 会误判 Layer already exists 而 GET 返回 0 字节。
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

# 端到端校验 latest 与当前 SHA 在 GC 后仍具备完整 linux/amd64 manifest 及全部真实磁盘层 blob，杜绝算力机拉取 404 或 0 字节空包
python3 - "${CURRENT_SHA}" "latest" <<'PY'
import json, sys, urllib.request

ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
REPO = "http://127.0.0.1:5000/v2/qsuite"

def get_manifest(ref):
    req = urllib.request.Request(f"{REPO}/manifests/{ref}", headers={"Accept": ACCEPT})
    with opener.open(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))

for tag in dict.fromkeys(sys.argv[1:]):
    doc = get_manifest(tag)
    if "manifests" in doc:
        amd64 = [
            m["digest"]
            for m in doc["manifests"]
            if m.get("platform", {}).get("os") == "linux"
            and m.get("platform", {}).get("architecture") == "amd64"
        ]
        if not amd64:
            raise SystemExit(f"registry 校验失败: qsuite:{tag} 缺少 linux/amd64 子 manifest")
        doc = get_manifest(amd64[0])
    for item in [doc["config"], *(doc.get("layers") or [])]:
        digest, expected = item["digest"], item["size"]
        # 使用带 Range 的 GET 强制 registry:2 打开底层磁盘 blob 文件并校验真实长度，绕过仅查 _layers 索引的 HEAD 假阳性
        req = urllib.request.Request(f"{REPO}/blobs/{digest}", headers={"Range": "bytes=0-0"})
        with opener.open(req, timeout=5) as resp:
            cr = resp.headers.get("Content-Range", "")
            actual = int(cr.split("/")[-1]) if "/" in cr else int(resp.headers.get("Content-Length", "0"))
            body = resp.read()
            if expected > 0 and (len(body) != 1 or actual != expected):
                raise SystemExit(f"registry 校验失败: blob {digest} 磁盘大小异常 (expected={expected}, actual={actual}, read={len(body)})")
PY
REMOTE_RESTART

if [[ "${SKIP_LOCAL_CLI}" -eq 0 ]]; then
  if command -v cargo >/dev/null 2>&1; then
    log "同步更新本机 qsuite CLI（可使用 --skip-local-cli 跳过）..."
    cargo install --path "${SOURCE_DIR}/bins/qsuite" --locked
  else
    log "未检测到本机 cargo，跳过自动更新本机 qsuite CLI"
  fi
fi

log "部署完成！当前运行版本: ${BUILD_SHA}"
