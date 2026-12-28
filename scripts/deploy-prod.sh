#!/usr/bin/env bash
set -euo pipefail

# 在本地构建 linux/amd64 主镜像与 worker 双镜像，通过 SSH 增量传输到主节点并推入私网 registry，随后滚动重启、版本冒烟核验、追加台账与双仓库 GC。

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd -P)"
HELPER="${SCRIPT_DIR}/deploy_prod_helper.py"
SNAPSHOT="${SCRIPT_DIR}/migration_snapshot.py"
GATE="${SCRIPT_DIR}/migration_gate.py"
rollback_material="${QSUITE_SNAPSHOT_CONTEXT:-}"
expected_history="-"
unset QSUITE_SNAPSHOT_CONTEXT QSUITE_MIGRATION_START_PHASE QSUITE_MIGRATION_PULL_RECEIPT

DEPLOY_SSH_TARGET="${DEPLOY_SSH_TARGET:-aliyun}"
DEPLOY_COMPOSE_DIR="${DEPLOY_COMPOSE_DIR:-/data/qsuite}"
DEPLOY_PRE_RELEASE_BACKUP_KEEP="${DEPLOY_PRE_RELEASE_BACKUP_KEEP:-${PRE_RELEASE_BACKUP_KEEP:-1}}"
MASTER_REPO="qsuite"
WORKER_REPO="qsuite-worker"
MASTER_BASE_IMAGE_TAG="qsuite-runtime-base:latest"
WORKER_BASE_IMAGE_TAG="qsuite-worker-base:latest"

ALLOW_DIRTY=0
BUILD_ONLY=0
FULL_IMAGE=0
NO_CACHE=0
COMMIT_ARG=""
SKIP_CI_CHECK=0
FORCE_REDEPLOY=0
HEALTH_TIMEOUT_OVERRIDE=""
MODE_STATUS=0
MODE_ROLLBACK=0
AFTER_DB_RESTORE=0
ROLLBACK_TARGET_SHA=""
ROLLBACK_BUILD_ID_ARG=""
ROLLBACK_FROM_SHA=""
ROLLBACK_VERIFIED_BACKUP=""
SKIP_LOCAL_CLI=0
RELEASE_ID_ARG=""
DEFER_TERMINAL_STAGE=0
PROGRESS_ACTIVE=0
PROGRESS_TERMINAL=0
RELEASE_STARTED_AT=""
RELEASE_ID=""
PREV_HEALTHY_SHORT=""
PREV_HEALTHY_SHA=""
PREV_HEALTHY_RELIABLE=0
PREV_HEALTHY_REASON=""
LEDGER_PREV_SHA=""

usage() {
  cat <<'EOF'
用法: scripts/deploy-prod.sh [选项]

选项:
  --host <ssh_host>         SSH 目标（默认: aliyun，可用环境变量 DEPLOY_SSH_TARGET 覆盖）
  --compose-dir <dir>       生产机 compose 目录（默认: /data/qsuite，可用 DEPLOY_COMPOSE_DIR 覆盖）
  --commit <sha>            发布 origin/main 主线 (--first-parent) 上的指定提交（默认: origin/main 最新）
  --full-image              构建并传输完整 master-runtime 与 worker-runtime 镜像
  --allow-dirty             仅允许与 --build-only 联用：允许未提交修改做本地构建（tag 附加 -dirty）
  --build-only              仅在本地构建 linux/amd64 产物，不校验 CI、不传输、不重启
  --no-cache                禁用 Docker 层缓存全量重建
  --skip-ci-check           应急跳过 GitHub Actions CI 绿灯校验（台账记录 ci_verified=false）
  --force-redeploy          目标版本与线上基线相同时仍强制重新部署
  --health-timeout <secs>   覆盖发布后 /api/health 最长等待秒数（无迁移默认 120，含迁移默认 1800）
  --status                  只读查看生产运行版本、落后 PR 数、最近 5 条台账与回滚可用性
  --rollback                回滚至 release-history.jsonl 记录的上一版本（含迁移时拒绝裸回退）
  --after-db-restore        仅与 --rollback 联用，核实已还库、原迁移凭据和留证后切回旧镜像
  --rollback-target <sha>   仅与 --rollback 联用：锁定精确回滚目标完整 SHA（严禁执行期重新选版）
  --rollback-build-id <id>  仅与 --rollback 联用：锁定精确回滚目标 build_id
  --rollback-from <sha>     仅与 --rollback 联用：锁定待回滚当前版本完整 SHA（防并发推进）
  --verified-backup <path>  仅与 --rollback --after-db-restore 联用：锁定本次已验规范备份路径
  --skip-local-cli          部署完成后跳过在本机（DevBox）安装最新 qsuite CLI
  --release-id <id>         指定写入 current_release.json 的发布 ID（默认自动生成）
  --defer-terminal-stage    部署切流后保持 current_release.json 为 cutting_over（供自动观察接管）
  -h, --help                显示此帮助信息

环境变量:
  QSUITE_MIGRATION_GATE    迁移发布及回退所需的本地受控验真程序绝对路径
  DEPLOY_PRE_RELEASE_BACKUP_KEEP  发版成功后保留的最新 pre-release-*.db 热备份数（默认: 1，亦兼容 PRE_RELEASE_BACKUP_KEEP）

示例:
  ./scripts/deploy-prod.sh
  ./scripts/deploy-prod.sh --status
  ./scripts/deploy-prod.sh --build-only --allow-dirty
  ./scripts/deploy-prod.sh --health-timeout 3600
  ./scripts/deploy-prod.sh --rollback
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
    --commit)
      [[ $# -ge 2 ]] || fail "--commit 需要参数"
      COMMIT_ARG="$2"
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
    --skip-ci-check)
      SKIP_CI_CHECK=1
      shift
      ;;
    --force-redeploy)
      FORCE_REDEPLOY=1
      shift
      ;;
    --health-timeout)
      [[ $# -ge 2 ]] || fail "--health-timeout 需要参数"
      HEALTH_TIMEOUT_OVERRIDE="$2"
      shift 2
      ;;
    --status)
      MODE_STATUS=1
      shift
      ;;
    --rollback)
      MODE_ROLLBACK=1
      shift
      ;;
    --after-db-restore)
      AFTER_DB_RESTORE=1
      shift
      ;;
    --rollback-target)
      [[ $# -ge 2 ]] || fail "--rollback-target 需要参数"
      ROLLBACK_TARGET_SHA="$2"
      shift 2
      ;;
    --rollback-build-id)
      [[ $# -ge 2 ]] || fail "--rollback-build-id 需要参数"
      ROLLBACK_BUILD_ID_ARG="$2"
      shift 2
      ;;
    --rollback-from)
      [[ $# -ge 2 ]] || fail "--rollback-from 需要参数"
      ROLLBACK_FROM_SHA="$2"
      shift 2
      ;;
    --verified-backup)
      [[ $# -ge 2 ]] || fail "--verified-backup 需要参数"
      ROLLBACK_VERIFIED_BACKUP="$2"
      shift 2
      ;;
    --skip-local-cli)
      SKIP_LOCAL_CLI=1
      shift
      ;;
    --release-id)
      [[ $# -ge 2 ]] || fail "--release-id 需要参数"
      RELEASE_ID_ARG="$2"
      shift 2
      ;;
    --defer-terminal-stage)
      DEFER_TERMINAL_STAGE=1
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

# 参数互斥与边界校验
if [[ "${ALLOW_DIRTY}" -eq 1 && "${BUILD_ONLY}" -ne 1 ]]; then
  fail "--allow-dirty 仅允许与 --build-only 联用，严禁向生产发布 -dirty 镜像"
fi
if [[ "${AFTER_DB_RESTORE}" -eq 1 && "${MODE_ROLLBACK}" -ne 1 ]]; then
  fail "--after-db-restore 仅允许与 --rollback 联用"
fi
if [[ ( -n "${ROLLBACK_TARGET_SHA}" || -n "${ROLLBACK_BUILD_ID_ARG}" || -n "${ROLLBACK_FROM_SHA}" ) && "${MODE_ROLLBACK}" -ne 1 ]]; then
  fail "--rollback-target / --rollback-build-id / --rollback-from 仅允许与 --rollback 联用"
fi
if [[ -n "${ROLLBACK_VERIFIED_BACKUP}" && ( "${MODE_ROLLBACK}" -ne 1 || "${AFTER_DB_RESTORE}" -ne 1 ) ]]; then
  fail "--verified-backup 仅允许与 --rollback --after-db-restore 联用"
fi
if (( MODE_STATUS + MODE_ROLLBACK + BUILD_ONLY > 1 )); then
  fail "--status、--rollback 与 --build-only 不能同时指定"
fi
if [[ "${DEFER_TERMINAL_STAGE}" -eq 1 && ( "${MODE_STATUS}" -eq 1 || "${MODE_ROLLBACK}" -eq 1 || "${BUILD_ONLY}" -eq 1 ) ]]; then
  fail "--defer-terminal-stage 仅允许用于常规生产发布"
fi
# OpenSSH joins remote argv with spaces before invoking the login shell.
if [[ "${BUILD_ONLY}" -ne 1 && ( ! "${DEPLOY_COMPOSE_DIR}" =~ ^(/[a-zA-Z0-9._-]+)+$ || "${DEPLOY_COMPOSE_DIR}/" =~ /\.{1,2}/ ) ]]; then
  fail "--compose-dir 必须是规范绝对路径"
fi
if [[ -n "${RELEASE_ID_ARG}" ]]; then
  python3 "${HELPER}" validate-release-id --value "${RELEASE_ID_ARG}" >/dev/null \
    || fail "--release-id 格式非法: ${RELEASE_ID_ARG}"
fi
if [[ -n "${HEALTH_TIMEOUT_OVERRIDE}" ]]; then
  python3 "${HELPER}" resolve-health-timeout --has-migration 0 --override "${HEALTH_TIMEOUT_OVERRIDE}" >/dev/null \
    || fail "--health-timeout 必须为正整数: ${HEALTH_TIMEOUT_OVERRIDE}"
fi
DEPLOY_PRE_RELEASE_BACKUP_KEEP="$(python3 "${HELPER}" resolve-backup-keep --value "${DEPLOY_PRE_RELEASE_BACKUP_KEEP}")" \
  || fail "DEPLOY_PRE_RELEASE_BACKUP_KEEP 必须为正整数: ${DEPLOY_PRE_RELEASE_BACKUP_KEEP}"

cd "${REPO_ROOT}"

SSH_OPTS=(
  -o StrictHostKeyChecking=accept-new
  -o BatchMode=yes
  -o ConnectTimeout=15
  -o ServerAliveInterval=15
  -o ServerAliveCountMax=6
  -o Compression=no
)

TMP_DIR="$(mktemp -d /tmp/qsuite-deploy.XXXXXX)"
# Scope the restrictive mask to transport files, not local builds or CLI installation.
(
  umask 077
  touch "${TMP_DIR}"/{guard.py,restore.json,snapshot.json,stopped.json,final.json,identity,cutover.sh,rollback.sh}
)
cleanup() {
  local rc=$?
  if [[ "${rc}" -ne 0 && "${PROGRESS_ACTIVE}" -eq 1 && "${PROGRESS_TERMINAL}" -eq 0 && "${BUILD_ONLY}" -ne 1 && "${MODE_STATUS}" -ne 1 && "${MODE_ROLLBACK}" -ne 1 ]]; then
    update_remote_release_progress "halted" "deploy exited abnormally (rc=${rc})" || true
  fi
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

PROTOCOL_VERSION="$(python3 "${HELPER}" extract-protocol-version "${REPO_ROOT}/crates/qsuite-worker-proto/src/lib.rs")"

append_remote_ledger() {
  local action="$1"
  local target_sha="$2"
  local short_sha="$3"
  local build_id="$4"
  local prev_sha="$5"
  local full_image="$6"
  local has_migration="$7"
  local backup_path="$8"
  local ci_verified="$9"
  local result="${10}"
  local entry
  entry="$(python3 "${HELPER}" format-ledger-entry \
    --action "${action}" \
    --target-sha "${target_sha}" \
    --short-sha "${short_sha}" \
    --build-id "${build_id}" \
    --prev-sha "${prev_sha}" \
    --full-image "${full_image}" \
    --has-migration "${has_migration}" \
    --pre-migration-backup "${backup_path}" \
    --ci-verified "${ci_verified}" \
    --protocol-version "${PROTOCOL_VERSION}" \
    --result "${result}")" || return 1
  local entry_b64
  entry_b64="$(printf '%s' "${entry}" | base64 | tr -d '\n')" || return 1
  local nonce ack
  nonce="$(python3 -c 'import secrets; print(secrets.token_hex(16))')" || return 1
  ack="$(ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- "${DEPLOY_COMPOSE_DIR}" "${entry_b64}" "${attempt:--}" "${expected_history:--}" "${nonce}" <<'REMOTE_LEDGER'
set -euo pipefail
mkdir -p "$1"
python3 - "$1/release-history.jsonl" "$2" "$3" "$4" "$5" <<'PY'
import base64, fcntl, hashlib, json, os, stat, sys
from pathlib import Path

ledger_path, payload_b64 = sys.argv[1], sys.argv[2]
entry = base64.b64decode(payload_b64).decode("utf-8")
row = json.loads(entry)
if row["action"] == "deploy" and row["has_migration"]:
    p = Path(ledger_path)
    if row["pre_migration_backup"]:
        proof = [json.loads(line)["migration_snapshot"] for line in p.read_text().splitlines()
                 if line and "migration_snapshot" in json.loads(line)
                 and json.loads(line)["migration_snapshot"]["target_sha"] == row["target_sha"]]
        if len(proof) != 1 or proof[0]["path"] != row["pre_migration_backup"] or (
                sys.argv[3] != "-" and sys.argv[3] != proof[0]["attempt"]):
            raise ValueError("migration receipt missing or ambiguous")
        row.update(snapshot_attempt=proof[0]["attempt"], snapshot_phase="verified", snapshot_sha256=proof[0]["sha256"])
    elif sys.argv[3] != "-" and row["result"] == "failed":
        dest = p.parent / "backups" / f"pre-release-{row['prev_sha'][:12]}-to-{row['target_sha'][:12]}.db"
        try:
            dest.lstat()
        except FileNotFoundError:
            prep = p.parent / "backups" / f"migration-{sys.argv[3]}.db"
            try:
                prep.lstat()
            except FileNotFoundError:
                row.update(snapshot_attempt=sys.argv[3], snapshot_phase="before_backup")
    entry = json.dumps(row)
if os.path.lexists(ledger_path):
    st = os.lstat(ledger_path)
    if not stat.S_ISREG(st.st_mode) or not (st.st_mode & 0o222):
        raise PermissionError(f"release-history.jsonl is not writable: {ledger_path}")
with open(ledger_path, "a+", encoding="utf-8") as f:
    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if sys.argv[4] != "-" and row["result"] == "succeeded":
        f.seek(0)
        raw = f.read()
        rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
        expected = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        if not raw.endswith("\n") or expected != sys.argv[4]:
            raise ValueError("release history changed during startup")
    f.write(entry.rstrip("\r\n") + "\n")
    f.flush()
    os.fsync(f.fileno())
print(sys.argv[5])
PY
REMOTE_LEDGER
)" || return 1
  [[ "${ack}" == "${nonce}" ]]
}

record_failed_attempt() {
  local status
  set +e
  append_remote_ledger "deploy" "${TARGET_SHA}" "${BUILD_SHA}" "${BUILD_ID}" "${LEDGER_PREV_SHA}" \
    "${FULL_IMAGE}" "${HAS_MIGRATION}" "$1" "${CI_VERIFIED}" "failed"
  status=$?
  set -e
  if [[ "${status}" -ne 0 ]]; then
    log "WARN: 失败记录无法追加，请保留现场核对台账 (rc=${status})"
  fi
}

# Ship exactly the same verifier to the host for the final gate inside the
# cutover shell. An unreadable helper must also stop the pipeline.
migration_guard_script() {
  printf '%s\n' 'migration_guard() {' "python3 - \"\$@\" <<'SNAPSHOT_PY'"
  printf "ENCODED_CONTEXT = '%s'\n" "$1"
  python3 "${SNAPSHOT}" bundle
  printf '%s\n' 'SNAPSHOT_PY' '}'
}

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
    layers = doc.get("layers")
    if not isinstance(layers, list) or len(layers) == 0:
        raise SystemExit(f"registry 校验失败: {repo}:{tag} 缺少非空 layers 列表")
    for item in [doc["config"], *layers]:
        blob_digest, expected = item["digest"], int(item["size"])
        if expected <= 0:
            raise SystemExit(f"registry 校验失败: {repo} blob {blob_digest} 声明大小非法 (expected={expected})")
        req = urllib.request.Request(f"{REPO}/blobs/{blob_digest}", headers={"Range": "bytes=0-0"})
        with opener.open(req, timeout=5) as resp:
            cr = resp.headers.get("Content-Range", "")
            actual = int(cr.split("/")[-1]) if "/" in cr else int(resp.headers.get("Content-Length", "0"))
            body = resp.read()
            if len(body) != 1 or actual != expected:
                raise SystemExit(f"registry 校验失败: {repo} blob {blob_digest} 磁盘大小异常 (expected={expected}, actual={actual}, read={len(body)})")
    print(f"verified {repo}:{tag} {digest}")
PY
}
REMOTE_PUSH
}

health_check_script() {
  cat <<'REMOTE_HEALTH'
wait_for_health_and_verify() {
  local expected_build_id="$1"
  local expected_image="$2"
  local timeout_secs="$3"
  local elapsed=0
  local healthy=0
  local inspect_out running restart_count status_str payload rc

  for elapsed in $(seq 1 "${timeout_secs}"); do
    if ! inspect_out="$(docker inspect --format '{{.State.Running}} {{.RestartCount}} {{.State.Status}}' qsuited 2>/dev/null)"; then
      echo "qsuited 容器不存在或无法读取状态，立即中止等待" >&2
      docker logs --tail 80 qsuited >&2 || true
      return 1
    fi
    read -r running restart_count status_str <<< "${inspect_out}"
    if [[ "${inspect_out}" != "true 0 running" ]]; then
      echo "qsuited 发生异常退出或重启 (running=${running}, status=${status_str}, restart_count=${restart_count})，立即中止等待" >&2
      docker logs --tail 80 qsuited >&2 || true
      return 1
    fi

    if payload="$(curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:7878/api/health 2>/dev/null)"; then
      set +e
      python3 - "${expected_build_id}" "${payload}" <<'PY'
import json, sys
expected, raw = sys.argv[1], sys.argv[2]
try:
    doc = json.loads(raw)
except json.JSONDecodeError as exc:
    print(f"invalid /api/health JSON: {exc}", file=sys.stderr)
    sys.exit(1)
if not isinstance(doc, dict) or doc.get("status") != "ok":
    print(f"/api/health status is not ok: {doc!r}", file=sys.stderr)
    sys.exit(1)
actual = doc.get("build_id")
if actual != expected:
    print(f"/api/health build_id mismatch: expected={expected!r}, actual={actual!r}", file=sys.stderr)
    sys.exit(2)
print(f"health verified: build_id={actual} protocol_version={doc.get('protocol_version')}")
PY
      rc=$?
      set -e
      if [[ "${rc}" -eq 0 ]]; then
        healthy=1
        break
      elif [[ "${rc}" -eq 2 ]]; then
        echo "qsuited /api/health 返回版本不匹配，立即中止等待" >&2
        docker logs --tail 80 qsuited >&2 || true
        return 1
      fi
    fi

    if (( elapsed % 30 == 0 )); then
      printf '[wait %ss/%ss] qsuited 仍在启动/迁移中，最近日志:\n' "${elapsed}" "${timeout_secs}"
      docker logs --tail 5 qsuited 2>&1 || true
    fi
    sleep 1
  done

  if [[ "${healthy}" -ne 1 ]]; then
    echo "qsuited 在 ${timeout_secs}s 内未通过 /api/health 版本校验 (expected build_id=${expected_build_id})" >&2
    docker logs --tail 80 qsuited >&2 || true
    return 1
  fi

  local actual_image final_running final_restarts
  actual_image="$(docker inspect --format '{{.Image}}' qsuited)"
  final_running="$(docker inspect --format '{{.State.Running}}' qsuited)"
  final_restarts="$(docker inspect --format '{{.RestartCount}}' qsuited)"
  if [[ ! "${expected_image}" =~ ^sha256:[0-9a-f]{64}$ || "${actual_image}" != "${expected_image}" ||
        "${final_running}" != "true" || "${final_restarts}" != 0 ]]; then
    echo "qsuited 验收后状态异常 (image_match=$([[ "${actual_image}" == "${expected_image}" ]] && echo yes || echo no), running=${final_running}, restart_count=${final_restarts})" >&2
    docker logs --tail 80 qsuited >&2 || true
    return 1
  fi
  return 0
}
REMOTE_HEALTH
}

read_remote_baseline() {
  local ledger_out="${TMP_DIR}/release-history.jsonl"
  local last_out="${TMP_DIR}/last-deployed-sha.txt"
  local writable_out="${TMP_DIR}/ledger-writable.txt"
  local ssh_rc=0
  ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- "${DEPLOY_COMPOSE_DIR}" <<'REMOTE_READ' > "${TMP_DIR}/baseline.txt" || ssh_rc=$?
set -euo pipefail
COMPOSE_DIR="$1"
echo "__LEDGER_START__"
if [[ -f "${COMPOSE_DIR}/release-history.jsonl" ]]; then
  cat "${COMPOSE_DIR}/release-history.jsonl"
fi
echo "__LEDGER_END__"
echo "__LAST_SHA_START__"
if [[ -f "${COMPOSE_DIR}/.last_deployed_sha" ]]; then
  cat "${COMPOSE_DIR}/.last_deployed_sha"
fi
echo "__LAST_SHA_END__"
echo "__HEALTH_START__"
curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:7878/api/health 2>/dev/null || true
echo ""
echo "__HEALTH_END__"
echo "__LEDGER_WRITABLE_START__"
python3 - "${COMPOSE_DIR}" <<'PY'
import os, stat, sys
from pathlib import Path
cdir = Path(sys.argv[1])
lp = cdir / "release-history.jsonl"
if os.path.lexists(str(lp)):
    st = os.lstat(str(lp))
    if not stat.S_ISREG(st.st_mode):
        print("0:release-history.jsonl is not a regular file")
    elif not (st.st_mode & 0o222):
        print(f"0:release-history.jsonl is read-only (mode={oct(st.st_mode & 0o777)})")
    else:
        try:
            with open(lp, "ab"):
                pass
            st_d = os.lstat(str(cdir))
            if not (st_d.st_mode & 0o222) or not os.access(str(cdir), os.W_OK):
                print("0:compose directory is not writable")
            else:
                print("1")
        except OSError as exc:
            print(f"0:{exc}")
else:
    if os.path.isdir(str(cdir)):
        st_d = os.lstat(str(cdir))
        if (st_d.st_mode & 0o222) and os.access(str(cdir), os.W_OK):
            print("1")
        else:
            print("0:compose directory is not writable")
    else:
        print("0:compose directory does not exist")
PY
echo "__LEDGER_WRITABLE_END__"
REMOTE_READ
  if [[ "${ssh_rc}" -ne 0 ]]; then
    return "${ssh_rc}"
  fi
  python3 - "${TMP_DIR}/baseline.txt" "${ledger_out}" "${last_out}" "${TMP_DIR}/health.json" "${writable_out}" <<'PY'
import sys
from pathlib import Path
raw = Path(sys.argv[1]).read_text(encoding="utf-8")
def extract(start, end):
    if start not in raw or end not in raw:
        return ""
    return raw.split(start, 1)[1].split(end, 1)[0].strip()
Path(sys.argv[2]).write_text(extract("__LEDGER_START__", "__LEDGER_END__") + "\n", encoding="utf-8")
Path(sys.argv[3]).write_text(extract("__LAST_SHA_START__", "__LAST_SHA_END__"), encoding="utf-8")
Path(sys.argv[4]).write_text(extract("__HEALTH_START__", "__HEALTH_END__"), encoding="utf-8")
Path(sys.argv[5]).write_text(extract("__LEDGER_WRITABLE_START__", "__LEDGER_WRITABLE_END__"), encoding="utf-8")
PY
}

resolve_live_sha_from_baseline() {
  local ledger_file="${TMP_DIR}/release-history.jsonl"
  local last_file="${TMP_DIR}/last-deployed-sha.txt"
  python3 - "${ledger_file}" "${last_file}" <<'PY'
import json, sys
from pathlib import Path
ledger_path, last_path = Path(sys.argv[1]), Path(sys.argv[2])
live = ""
if ledger_path.is_file():
    for line in reversed(ledger_path.read_text(encoding="utf-8").splitlines()):
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(doc, dict) and doc.get("result") == "succeeded" and doc.get("target_sha"):
            live = str(doc["target_sha"]).strip()
            break
if not live and last_path.is_file():
    live = last_path.read_text(encoding="utf-8").strip()
print(live)
PY
}

prune_remote_pre_release_backups() {
  if [[ "${PREV_HEALTHY_RELIABLE}" -ne 1 ]]; then
    log "WARN: 无法可靠确认前版三源一致性（reason=${PREV_HEALTHY_REASON:-unknown}），Fail-Closed 跳过旧 pre-release-*.db 热备清理（生产部署已成功）"
    return 0
  fi
  local cfg_b64
  cfg_b64="$(python3 - "${DEPLOY_COMPOSE_DIR}/backups" "${DEPLOY_PRE_RELEASE_BACKUP_KEEP}" "${BACKUP_PATH:-}" "${INHERIT_BACKUP_PATH:-}" <<'PY'
import base64, json, sys
backups_dir, keep_str, backup_path, inherit_backup = sys.argv[1:5]
protect = list(dict.fromkeys(p for p in (backup_path, inherit_backup) if p))
cfg = {
    "backups_dir": backups_dir,
    "keep": int(keep_str),
    "protect": protect,
}
print(base64.b64encode(json.dumps(cfg, ensure_ascii=False).encode("utf-8")).decode("ascii"))
PY
)"
  local prune_out
  if prune_out="$(ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" \
    python3 - prune-pre-release-backups --config-b64 "${cfg_b64}" < "${HELPER}")"; then
    local summary=""
    if summary="$(python3 - "${prune_out}" <<'PY'
import json, sys

raw = sys.argv[1].strip()
doc = None
try:
    doc = json.loads(raw)
except json.JSONDecodeError:
    for line in reversed(raw.splitlines()):
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                doc = json.loads(line)
                break
            except json.JSONDecodeError:
                continue
if not isinstance(doc, dict):
    print("WARN: 自动清理旧迁移前备份返回非 JSON 输出（生产部署已成功），跳过结果解析")
    sys.exit(0)
deleted = doc.get("deleted") or []
if deleted:
    kept = doc.get("kept") or []
    print(
        f"已清理旧迁移前备份 {len(deleted)} 个（释放 {doc.get('freed_human', '0 B')}），"
        f"保留最新 {len(kept)} 个: {', '.join(deleted)}"
    )
PY
)"; then
      if [[ -n "${summary}" ]]; then
        log "${summary}"
      fi
    else
      log "WARN: 解析旧迁移前备份清理结果失败（生产部署已成功）"
    fi
  else
    log "WARN: 自动清理旧迁移前备份失败（生产部署已成功），请手动检查 ${DEPLOY_COMPOSE_DIR}/backups"
  fi
}

update_remote_release_progress() {
  local stage="$1"
  local summary="${2:-}"
  local payload payload_b64
  if ! payload="$(python3 "${HELPER}" format-current-release \
    --stage "${stage}" \
    --action "deploy" \
    --release-id "${RELEASE_ID}" \
    --target-sha "${TARGET_SHA:-}" \
    --target-short "${BUILD_SHA:-}" \
    --target-build-id "${BUILD_ID:-}" \
    --from-sha "${LIVE_SHA:-}" \
    --from-short "${LIVE_SHORT:-}" \
    --has-migration "${HAS_MIGRATION:-0}" \
    --started-at "${RELEASE_STARTED_AT}" \
    --summary "${summary}")"; then
    log "WARN: 构造 current_release.json (${stage}) 失败（非致命）"
    return 0
  fi
  payload_b64="$(printf '%s\n' "${payload}" | base64 | tr -d '\n')"
  if ! ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- "${DEPLOY_COMPOSE_DIR}" "${payload_b64}" <<'REMOTE_PROGRESS'
set -euo pipefail
mkdir -p "$1"
python3 - "$1/current_release.json" "$2" <<'PY'
import base64, json, os, stat, sys

target, payload_b64 = sys.argv[1], sys.argv[2]
raw = base64.b64decode(payload_b64)
json.loads(raw.decode("utf-8"))
if os.path.lexists(target):
    st = os.lstat(target)
    if not stat.S_ISREG(st.st_mode):
        raise SystemExit(f"refusing to overwrite non-regular file: {target}")
tmp = f"{target}.tmp.{os.getpid()}"
try:
    with open(tmp, "wb") as fh:
        fh.write(raw)
        fh.flush()
        os.fsync(fh.fileno())
    os.chmod(tmp, 0o644)
    os.replace(tmp, target)
except Exception:
    try:
        os.unlink(tmp)
    except OSError:
        pass
    raise
PY
REMOTE_PROGRESS
  then
    log "WARN: 更新远端 current_release.json (${stage}) 失败（非致命）"
  fi
  return 0
}

prune_remote_host_docker_artifacts() {
  local snap_file="${TMP_DIR}/host-docker-snapshot.txt"
  local plan_file="${TMP_DIR}/host-prune-plan.json"
  local refs_file="${TMP_DIR}/host-prune-refs.txt"
  local prune_out_file="${TMP_DIR}/host-prune-out.json"

  if [[ "${PREV_HEALTHY_RELIABLE}" -ne 1 || -z "${PREV_HEALTHY_SHORT}" ]]; then
    log "WARN: 无法从完整三源身份可靠确认上一健康版本（reason=${PREV_HEALTHY_REASON:-unknown}），Fail-Closed 跳过全部宿主机 Docker 镜像与缓存清理（生产部署已成功）"
    return 0
  fi

  if ! ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s <<'REMOTE_DOCKER_LIST' > "${snap_file}"
set -euo pipefail
running_cids="$(docker ps -q)"
echo "__RUNNING_CIDS_START__"
printf '%s\n' "${running_cids}"
echo "__RUNNING_CIDS_END__"
echo "__PROTECTED_IDS_START__"
if [[ -n "${running_cids}" ]]; then
  printf '%s\n' "${running_cids}" | xargs docker inspect --format '{{.Image}}'
fi
echo "__PROTECTED_IDS_END__"
echo "__IMAGES_START__"
docker images --no-trunc --format '{{.Repository}}	{{.Tag}}	{{.ID}}'
echo "__IMAGES_END__"
echo "__ROOT_DF_START__"
df -P / | awk 'NR==2 {print $5}' || true
echo "__ROOT_DF_END__"
REMOTE_DOCKER_LIST
    then
      log "WARN: 枚举远端运行中容器或读取 Docker 镜像列表失败，Fail-Closed 跳过宿主机旧镜像与缓存清理（生产部署已成功）"
      return 0
    fi

    if ! python3 - "${snap_file}" "${plan_file}" "${refs_file}" "${HELPER}" "${BUILD_SHA}" "${TARGET_SHA:-}" "${PREV_HEALTHY_SHORT}" "${PREV_HEALTHY_SHA:-}" "127.0.0.1:5000/${MASTER_REPO}" "127.0.0.1:5000/${WORKER_REPO}" <<'PY'
import json, subprocess, sys
from pathlib import Path

(
    snap_path,
    plan_path,
    refs_path,
    helper_path,
    current_sha,
    current_full_sha,
    prev_sha,
    prev_full_sha,
    master_repo,
    worker_repo,
) = sys.argv[1:11]
raw = Path(snap_path).read_text(encoding="utf-8")

def extract(start, end):
    if start not in raw or end not in raw:
        return None
    return raw.split(start, 1)[1].split(end, 1)[0].strip()

cids_block = extract("__RUNNING_CIDS_START__", "__RUNNING_CIDS_END__")
pids_block = extract("__PROTECTED_IDS_START__", "__PROTECTED_IDS_END__")
images_raw = extract("__IMAGES_START__", "__IMAGES_END__")
root_before = extract("__ROOT_DF_START__", "__ROOT_DF_END__") or ""

if cids_block is None or pids_block is None or images_raw is None:
    print("snapshot markers incomplete", file=sys.stderr)
    sys.exit(2)

running_cids = [ln.strip() for ln in cids_block.splitlines() if ln.strip()]
protected_ids = [ln.strip() for ln in pids_block.splitlines() if ln.strip()]
if not running_cids:
    print("docker ps returned 0 running containers", file=sys.stderr)
    sys.exit(3)
if len(protected_ids) < len(running_cids):
    print(
        f"docker inspect returned {len(protected_ids)} image IDs for {len(running_cids)} running containers",
        file=sys.stderr,
    )
    sys.exit(4)

cmd = [
    sys.executable,
    helper_path,
    "select-host-images-to-prune",
    "--current-sha",
    current_sha,
    "--current-full-sha",
    current_full_sha,
    "--prev-sha",
    prev_sha,
    "--prev-full-sha",
    prev_full_sha,
    "--repo",
    master_repo,
    "--repo",
    worker_repo,
]
for pid in protected_ids:
    cmd.extend(["--protected-image-id", pid])

proc = subprocess.run(cmd, input=images_raw, text=True, capture_output=True, check=True)
doc = json.loads(proc.stdout)
doc["root_used_before"] = root_before
Path(plan_path).write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
refs = doc.get("prune_refs") or []
Path(refs_path).write_text(("\n".join(refs) + ("\n" if refs else "")), encoding="utf-8")
PY
    then
      log "WARN: 运行容器镜像列表不完整或计算待清理集合失败（生产部署已成功），Fail-Closed 跳过宿主机旧镜像删除与 docker image prune"
      return 0
    fi

  local remote_prune_py
  remote_prune_py='import json, subprocess, sys
refs = [ln.strip() for ln in sys.stdin if ln.strip()]
deleted, rmi_errors = 0, []
for ref in refs:
    p = subprocess.run(["docker", "rmi", ref], capture_output=True, text=True, check=False)
    if p.returncode == 0:
        deleted += 1
    else:
        rmi_errors.append(f"{ref}: {(p.stderr or p.stdout).strip()[:160]}")
img_prune_ok = True
img_prune_err = ""
p_img = subprocess.run(["docker", "image", "prune", "-f"], capture_output=True, text=True, check=False)
if p_img.returncode != 0:
    img_prune_ok = False
    img_prune_err = (p_img.stderr or p_img.stdout).strip()[:200]
cache_mode = "failed"
cache_err = ""
p_bx = subprocess.run(
    ["docker", "buildx", "prune", "-f", "--filter", "until=24h", "--keep-storage", "2GB"],
    capture_output=True, text=True, check=False,
)
if p_bx.returncode == 0:
    cache_mode = "buildx"
else:
    p_bld = subprocess.run(
        ["docker", "builder", "prune", "-f", "--filter", "until=24h", "--keep-storage", "2GB"],
        capture_output=True, text=True, check=False,
    )
    if p_bld.returncode == 0:
        cache_mode = "builder"
    else:
        cache_err = (p_bld.stderr or p_bld.stdout or p_bx.stderr or p_bx.stdout).strip()[:240]
p_df = subprocess.run(["df", "-P", "/"], capture_output=True, text=True, check=False)
df_lines = [ln for ln in (p_df.stdout or "").splitlines() if ln.strip()]
root_after = df_lines[1].split()[4] if len(df_lines) > 1 and len(df_lines[1].split()) >= 5 else ""
print("__HOST_PRUNE_JSON_START__")
print(json.dumps({
    "deleted": deleted,
    "rmi_errors": rmi_errors[:5],
    "rmi_failed_count": len(rmi_errors),
    "image_prune_ok": img_prune_ok,
    "image_prune_err": img_prune_err,
    "cache_mode": cache_mode,
    "cache_err": cache_err,
    "root_after": root_after,
}, ensure_ascii=False, separators=(",", ":")))
print("__HOST_PRUNE_JSON_END__")'

  local prune_py_b64
  prune_py_b64="$(printf '%s' "${remote_prune_py}" | base64 | tr -d '\n')"

  # 通过 SSH stdin 流式传递任意数量待删 ref（彻底消除 ARG_MAX 退出 126，空列表时仍继续清 Build Cache；
  # SSH 返回 0 但含横幅或非 JSON 输出时严格容错仅 WARN，绝不触发退出 1 或覆盖进度为 halted）
  if ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" \
    "python3 -c 'import base64, sys; exec(base64.b64decode(sys.argv[1]).decode(\"utf-8\"))' ${prune_py_b64}" \
    < "${refs_file}" > "${prune_out_file}"; then
    local prune_summary=""
    if prune_summary="$(python3 - "${plan_file}" "${prune_out_file}" <<'PY'
import json, sys
from pathlib import Path

try:
    plan = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
except Exception as exc:
    print(f"WARN: 读取宿主机 Docker 清理计划失败（生产部署已成功）: {exc}")
    sys.exit(0)

raw_out = Path(sys.argv[2]).read_text(encoding="utf-8", errors="replace").strip()
out = None
if "__HOST_PRUNE_JSON_START__" in raw_out and "__HOST_PRUNE_JSON_END__" in raw_out:
    candidate = raw_out.split("__HOST_PRUNE_JSON_START__", 1)[1].split("__HOST_PRUNE_JSON_END__", 1)[0].strip()
    try:
        out = json.loads(candidate)
    except json.JSONDecodeError:
        out = None
if out is None:
    try:
        out = json.loads(raw_out)
    except json.JSONDecodeError:
        for line in reversed(raw_out.splitlines()):
            line = line.strip()
            if line.startswith("{") and line.endswith("}"):
                try:
                    parsed = json.loads(line)
                    if isinstance(parsed, dict):
                        out = parsed
                        break
                except json.JSONDecodeError:
                    continue

if not isinstance(out, dict):
    preview = " ".join(raw_out.split())[:120]
    print(f"WARN: 远端宿主机 Docker 清理返回非 JSON 输出（生产部署已成功），跳过结果解析，请手动巡检系统盘 (preview={preview!r})")
    sys.exit(0)

deleted = int(out.get("deleted") or 0)
failed = int(out.get("rmi_failed_count") or 0)
kept = len(plan.get("kept_refs") or [])
cache_mode = out.get("cache_mode") or "failed"
img_ok = bool(out.get("image_prune_ok", False))
root_before = plan.get("root_used_before") or ""
root_after = out.get("root_after") or ""
disk_part = f"，系统盘 / 使用率 {root_before} -> {root_after}" if root_before and root_after else (
    f"，系统盘 / 使用率 {root_after}" if root_after else ""
)
had_error = (failed > 0) or (not img_ok) or (cache_mode == "failed")
if had_error:
    details = []
    if failed > 0:
        details.append(f"rmi 失败 {failed} 个 ({'; '.join(out.get('rmi_errors') or [])})")
    if not img_ok:
        details.append(f"docker image prune 失败 ({out.get('image_prune_err') or 'unknown'})")
    if cache_mode == "failed":
        details.append(f"Build Cache 清理失败 ({out.get('cache_err') or 'unknown'})")
    print(f"WARN: 宿主机 Docker 清理部分失败（生产部署已成功）: 已删旧镜像 {deleted} 个，保留 {kept} 个，详情: {'; '.join(details)}{disk_part}")
else:
    print(f"宿主机 Docker 安全清理完成: 移除旧 SHA 镜像 {deleted} 个，保留受保护镜像 {kept} 个，Build Cache 清理={cache_mode}{disk_part}")
PY
)"; then
      while IFS= read -r msg_line; do
        [[ -n "${msg_line}" ]] && log "${msg_line}"
      done <<< "${prune_summary}"
    else
      log "WARN: 解析远端宿主机 Docker 清理输出失败（生产部署已成功），请手动巡检系统盘"
    fi
  else
    log "WARN: 远端宿主机 Docker 旧镜像与 Build Cache 清理执行失败（生产部署已成功），请手动巡检系统盘"
  fi
  return 0
}

install_local_cli() {
  if [[ "${SKIP_LOCAL_CLI}" -eq 1 ]]; then
    log "已传入 --skip-local-cli，跳过在本机安装最新 qsuite CLI"
    return 0
  fi
  if ! command -v cargo >/dev/null 2>&1; then
    log "WARN: 未检测到本机 cargo，跳过自动安装最新 qsuite CLI"
    return 0
  fi
  local cli_path="${REPO_ROOT}/bins/qsuite"
  log "同步安装本机最新 qsuite CLI (${BUILD_SHA}，可使用 --skip-local-cli 跳过)..."
  if ! cargo install --locked --force --path "${cli_path}"; then
    fail "生产部署已成功（当前线上版本: ${BUILD_SHA}），但本机 qsuite CLI 安装失败；可手动执行: cargo install --locked --force --path bins/qsuite"
  fi
  local installed_bin
  if installed_bin="$(command -v qsuite 2>/dev/null)"; then
    log "本机 qsuite CLI 更新完成: ${installed_bin}"
  else
    log "本机 qsuite CLI 更新完成（请确认 ~/.cargo/bin 已加入 PATH）"
  fi
}

# =============================================================================
# 模式 1: --status（只读）
# =============================================================================
if [[ "${MODE_STATUS}" -eq 1 ]]; then
  git fetch origin main >/dev/null 2>&1 || log "WARN: 无法刷新 origin/main，使用本地缓存引用"
  read_remote_baseline
  raw_live="$(resolve_live_sha_from_baseline)"
  behind_count=""
  if [[ -n "${raw_live}" ]] && live_full="$(git rev-parse --verify "${raw_live}^{commit}" 2>/dev/null)"; then
    behind_count="$(git rev-list --first-parent --count "${live_full}..origin/main" 2>/dev/null || true)"
  fi
  python3 "${HELPER}" format-status \
    --ledger-file "${TMP_DIR}/release-history.jsonl" \
    --last-sha "$(cat "${TMP_DIR}/last-deployed-sha.txt")" \
    --health "$(cat "${TMP_DIR}/health.json")" \
    --behind-count "${behind_count}"
  exit 0
fi

# =============================================================================
# 模式 2: --rollback
# =============================================================================
if [[ "${MODE_ROLLBACK}" -eq 1 ]]; then
  set +e
  read_remote_baseline
  bl_rc=$?
  set -e
  if [[ "${bl_rc}" -ne 0 ]]; then
    printf 'PRE_STOP_HALTED: read_remote_baseline failed before stopping qsuited (rc=%s)\n' "${bl_rc}" >&2
    exit "${bl_rc}"
  fi
  set +e
  rb_json="$(python3 "${HELPER}" select-rollback \
    --after-db-restore "${AFTER_DB_RESTORE}" \
    --locked-target-sha "${ROLLBACK_TARGET_SHA}" \
    --locked-build-id "${ROLLBACK_BUILD_ID_ARG}" \
    --locked-from-sha "${ROLLBACK_FROM_SHA}" \
    < "${TMP_DIR}/release-history.jsonl")"
  rb_rc=$?
  set -e
  if [[ "${rb_rc}" -ne 0 ]]; then
    printf 'PRE_STOP_HALTED: select-rollback rejected before stopping qsuited (rc=%s)\n' "${rb_rc}" >&2
    exit "${rb_rc}"
  fi
  # 停服前强制严格重验 helper JSON 输出（拒绝非纯 bool、尾部错配、缺漏、未匹配已验备份或与台账/锁定入参矛盾）
  set +e
  parsed_rb="$(python3 - "${rb_json}" "${TMP_DIR}/release-history.jsonl" \
    "${AFTER_DB_RESTORE}" "${ROLLBACK_TARGET_SHA}" "${ROLLBACK_BUILD_ID_ARG}" "${ROLLBACK_FROM_SHA}" \
    "${ROLLBACK_VERIFIED_BACKUP}" <<'PY'
import json, re, sys
from pathlib import Path

FULL_RE = re.compile(r"^[0-9a-f]{40}$|^[0-9a-f]{64}$")
PREFIX_RE = re.compile(r"^[0-9a-f]{7,64}$")

raw_rb, ledger_file, after_db_str, locked_target, locked_bid, locked_from, verified_backup = sys.argv[1:8]
after_db = after_db_str == "1"

def is_strict_canonical_abs_path(p) -> bool:
    if type(p) is not str or not p.startswith("/") or p != p.strip() or "\x00" in p:
        return False
    if "//" in p or (len(p) > 1 and p.endswith("/")):
        return False
    if any(c in p for c in ("\n", "\r", "\t", " ")):
        return False
    parts = p.split("/")[1:]
    return not any(seg in ("", ".", "..") for seg in parts)

def reject(msg: str) -> None:
    print(f"PRE_STOP_HALTED: helper rollback payload rejected: {msg}", file=sys.stderr)
    sys.exit(2)

if verified_backup and not is_strict_canonical_abs_path(verified_backup):
    reject(f"--verified-backup is not a strict canonical absolute path: {verified_backup!r}")

try:
    d = json.loads(raw_rb)
except json.JSONDecodeError as exc:
    reject(f"invalid JSON: {exc}")
if type(d) is not dict:
    reject("payload is not a JSON object")

curr_sha = d.get("current_sha")
prev_sha = d.get("prev_sha")
curr_short = d.get("current_short")
prev_short = d.get("prev_short")
prev_bid = d.get("prev_build_id")
curr_bid = d.get("current_build_id")
has_mig = d.get("has_migration")
has_backup_key = "pre_migration_backup" in d
backup = d.get("pre_migration_backup")

if type(curr_sha) is not str or not FULL_RE.fullmatch(curr_sha):
    reject(f"invalid current_sha: {curr_sha!r}")
if type(prev_sha) is not str or not FULL_RE.fullmatch(prev_sha):
    reject(f"invalid prev_sha: {prev_sha!r}")
if curr_sha == prev_sha:
    reject("current_sha equals prev_sha")

if type(curr_short) is not str or not PREFIX_RE.fullmatch(curr_short) or len(curr_short) > len(curr_sha) or not curr_sha.startswith(curr_short):
    reject(f"invalid current_short ({curr_short!r}) for current_sha ({curr_sha!r})")
if type(prev_short) is not str or not PREFIX_RE.fullmatch(prev_short) or len(prev_short) > len(prev_sha) or not prev_sha.startswith(prev_short):
    reject(f"invalid prev_short ({prev_short!r}) for prev_sha ({prev_sha!r})")

expected_prev_bid = f"{prev_sha[:12]}-linux-x86_64"
expected_curr_bid = f"{curr_sha[:12]}-linux-x86_64"
if type(prev_bid) is not str or prev_bid != expected_prev_bid:
    reject(f"prev_build_id ({prev_bid!r}) != expected ({expected_prev_bid!r})")
if type(curr_bid) is not str or curr_bid != expected_curr_bid:
    reject(f"current_build_id ({curr_bid!r}) missing or != expected ({expected_curr_bid!r})")

if "has_migration" not in d or type(has_mig) is not bool:
    reject(f"has_migration must be strict boolean, got {type(has_mig).__name__}: {has_mig!r}")
if backup is not None and type(backup) is not str:
    reject(f"pre_migration_backup must be string or null, got {type(backup).__name__}")
backup_str = backup if type(backup) is str else ""
if any(c in backup_str for c in ("\n", "\r", "\t", " ")):
    reject(f"pre_migration_backup contains whitespace: {backup_str!r}")
if not has_mig and backup_str:
    reject(f"contradictory has_migration=false with backup={backup_str!r}")
if has_mig and not after_db:
    reject("has_migration=true requires --after-db-restore")

if locked_target and prev_sha != locked_target:
    reject(f"prev_sha ({prev_sha!r}) != locked --rollback-target ({locked_target!r})")
if locked_bid and prev_bid != locked_bid:
    reject(f"prev_build_id ({prev_bid!r}) != locked --rollback-build-id ({locked_bid!r})")
if locked_from and curr_sha != locked_from:
    reject(f"current_sha ({curr_sha!r}) != locked --rollback-from ({locked_from!r})")

# 交叉复核台账最新成功记录与已验备份路径（防被篡改的 helper 漏传或替换 pre_migration_backup）
entries = []
for line in Path(ledger_file).read_text(encoding="utf-8").splitlines():
    line = line.strip()
    if not line:
        continue
    try:
        obj = json.loads(line)
        if type(obj) is dict:
            entries.append(obj)
    except json.JSONDecodeError:
        continue

latest_idx = -1
for idx in range(len(entries) - 1, -1, -1):
    if entries[idx].get("result") == "succeeded":
        latest_idx = idx
        break
if latest_idx < 0:
    reject("release-history.jsonl has no succeeded entry")
latest = entries[latest_idx]
latest_action = latest.get("action")
if latest_action is not None and (
    type(latest_action) is not str or latest_action.strip() not in ("deploy", "rollback")
):
    reject(f"ledger latest succeeded entry has unrecognized action: {latest_action!r}")
if latest.get("target_sha") != curr_sha or latest.get("prev_sha") != prev_sha:
    reject("helper current_sha/prev_sha disagrees with release-history.jsonl latest succeeded entry")
if type(latest.get("has_migration")) is not bool or latest["has_migration"] is not has_mig:
    reject("helper has_migration disagrees with release-history.jsonl latest succeeded entry")
# 严禁静默跳过任何未知 action 的中间成功记录，并校验同 SHA 连续重发迁移标记一致
for idx_prev in range(latest_idx - 1, -1, -1):
    pe = entries[idx_prev]
    if pe.get("result") != "succeeded":
        continue
    pe_action = pe.get("action")
    if pe_action is not None and (
        type(pe_action) is not str or pe_action.strip() not in ("deploy", "rollback")
    ):
        reject(f"ledger entry[{idx_prev}] has unrecognized action: {pe_action!r}")
    if pe.get("target_sha") == curr_sha:
        norm_pe_action = "deploy" if pe_action is None else pe_action.strip()
        if norm_pe_action != "deploy" or pe.get("prev_sha") != prev_sha:
            reject(f"ledger same-SHA entry[{idx_prev}] conflicts with latest succeeded release")
        if type(pe.get("has_migration")) is not bool or pe["has_migration"] is not has_mig:
            reject(f"ledger same-SHA entry[{idx_prev}] has_migration conflicts with latest succeeded release")
        if str(pe.get("pre_migration_backup") or "").strip() != str(latest.get("pre_migration_backup") or "").strip():
            reject(f"ledger same-SHA entry[{idx_prev}] pre_migration_backup conflicts with latest succeeded release")
        continue
    break

# 涉及迁移或已执行 DB 恢复时，强制校验 helper 回包的 pre_migration_backup 与 --verified-backup 及台账字面严格一致
if has_mig or after_db or verified_backup:
    if not has_backup_key or not is_strict_canonical_abs_path(backup):
        reject(f"migration/after-db-restore rollback requires canonical pre_migration_backup, got {backup!r}")
    if verified_backup and backup != verified_backup:
        reject(f"helper pre_migration_backup ({backup!r}) != --verified-backup ({verified_backup!r})")
    ledger_bk = latest.get("pre_migration_backup")
    if not is_strict_canonical_abs_path(ledger_bk):
        reject(f"ledger latest succeeded entry missing canonical pre_migration_backup: {ledger_bk!r}")
    if backup != ledger_bk:
        reject(f"helper pre_migration_backup ({backup!r}) != ledger pre_migration_backup ({ledger_bk!r})")
    if verified_backup and ledger_bk != verified_backup:
        reject(f"ledger pre_migration_backup ({ledger_bk!r}) != --verified-backup ({verified_backup!r})")

print("\n".join([curr_sha, prev_sha, prev_sha[:12], prev_bid, "1" if has_mig else "0", backup_str, "__END__"]))
PY
)"
  parse_rb_rc=$?
  set -e
  if [[ "${parse_rb_rc}" -ne 0 ]]; then
    exit 2
  fi
  {
    IFS= read -r CURRENT_SHA
    IFS= read -r PREV_SHA
    IFS= read -r PREV_SHORT
    IFS= read -r PREV_BUILD_ID
    IFS= read -r PREV_HAS_MIG
    IFS= read -r PREV_BACKUP
    IFS= read -r _rb_end || true
  } <<< "${parsed_rb}"
  CURRENT_BUILD_ID="${CURRENT_SHA:0:12}-linux-x86_64"

  # 停服前独立复核 1：台账及父目录必须真实可写
  LEDGER_WRITABLE_STATUS="$(cat "${TMP_DIR}/ledger-writable.txt" 2>/dev/null || echo '0:unknown')"
  if [[ "${LEDGER_WRITABLE_STATUS}" != "1" ]]; then
    printf 'PRE_STOP_HALTED: release-history.jsonl is not writable before rollback (%s)\n' "${LEDGER_WRITABLE_STATUS}" >&2
    exit 2
  fi

  # 停服前独立复核 2（未停服场景）：Fail-Closed 核对线上运行版本精确匹配预期来源 C（外部字段一律 repr 转义防换行伪造）
  if [[ "${AFTER_DB_RESTORE}" -eq 0 ]]; then
    set +e
    live_check_msg="$(python3 - "${TMP_DIR}/health.json" "${CURRENT_BUILD_ID}" "${PREV_BUILD_ID}" <<'PY'
import json, sys
from pathlib import Path
raw = Path(sys.argv[1]).read_text(encoding="utf-8").strip()
expected_c, target_b = sys.argv[2], sys.argv[3]
if not raw:
    print("PRE_STOP_HALTED: live /api/health is unreachable or empty; refusing fail-closed rollback", file=sys.stderr)
    sys.exit(2)
try:
    doc = json.loads(raw)
except json.JSONDecodeError as exc:
    print(f"PRE_STOP_HALTED: live /api/health returned invalid JSON ({exc}); refusing fail-closed rollback", file=sys.stderr)
    sys.exit(2)
if not isinstance(doc, dict) or not isinstance(doc.get("build_id"), str) or not doc["build_id"].strip():
    print("PRE_STOP_HALTED: live /api/health missing build_id; refusing fail-closed rollback", file=sys.stderr)
    sys.exit(2)
bid = doc["build_id"].strip()
if bid == target_b:
    print(f"PRE_STOP_HALTED: live qsuited is already running target B ({target_b!r}); refusing rollback", file=sys.stderr)
    sys.exit(2)
if bid != expected_c:
    print(f"PRE_STOP_HALTED: live qsuited is running unexpected version {bid!r} (expected {expected_c!r}); refusing rollback", file=sys.stderr)
    sys.exit(2)
print(bid)
PY
)"
    live_check_rc=$?
    set -e
    if [[ "${live_check_rc}" -ne 0 ]]; then
      exit 2
    fi
    log "停服前独立复核通过: 当前运行版本=${live_check_msg}, 台账可写"
  fi

  # 128-bit 随机 nonce（与外层 rollback.py 共享，彻底防伪造哨兵）
  ROLLBACK_STOP_TOKEN="${QSUITE_STOP_SENTINEL_TOKEN:-}"
  if [[ -n "${ROLLBACK_STOP_TOKEN}" ]]; then
    if [[ ! "${ROLLBACK_STOP_TOKEN}" =~ ^[0-9a-f]{32}$ ]]; then
      printf 'PRE_STOP_HALTED: invalid QSUITE_STOP_SENTINEL_TOKEN format\n' >&2
      exit 2
    fi
  else
    ROLLBACK_STOP_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
  fi
  SERVICE_STOPPED=0

  ROLLBACK_TIMEOUT="$(python3 "${HELPER}" resolve-health-timeout --has-migration 0 --override "${HEALTH_TIMEOUT_OVERRIDE}")"
  log "开始回滚生产版本: ${CURRENT_SHA:0:12} -> ${PREV_SHORT} (build_id=${PREV_BUILD_ID}, timeout=${ROLLBACK_TIMEOUT}s)"

  restore_context="-"
  pull_nonce="-"
  if [[ "${AFTER_DB_RESTORE}" -eq 1 ]]; then
    python3 "${SNAPSHOT}" bundle > "${TMP_DIR}/guard.py"
    if [[ -n "${rollback_material}" ]]; then
      printf '%s' "${rollback_material}" | base64 -d > "${TMP_DIR}/restore.json"
    else
      [[ -n "${RELEASE_ID_ARG}" ]] || fail "迁移回退须指定恢复留证目录的 --release-id"
      ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" python3 - manual \
        "${DEPLOY_COMPOSE_DIR}" "${PREV_SHA}" "${CURRENT_SHA}" "${RELEASE_ID_ARG}" \
        < "${TMP_DIR}/guard.py" > "${TMP_DIR}/restore.json"
    fi
    unset rollback_material
    python3 "${SNAPSHOT}" check-context "${PREV_SHA}" "${CURRENT_SHA}" < "${TMP_DIR}/restore.json"
    expected_history="$(python3 "${SNAPSHOT}" result-history "${TMP_DIR}")"
    decision="$(python3 "${GATE}" before_start - < "${TMP_DIR}/restore.json")"
    read -r QSUITE_MIGRATION_GATE_ID pull_nonce <<< "$decision"
    [[ "$QSUITE_MIGRATION_GATE_ID" =~ ^[a-f0-9]{64}$ && "$pull_nonce" =~ ^[a-f0-9]{32}$ ]] || exit 1
    export QSUITE_MIGRATION_GATE_ID
    restore_context="$(base64 < "${TMP_DIR}/restore.json" | tr -d '\n')"
  fi
  rb_remote_err="${TMP_DIR}/rollback-remote.stderr"
  {
    registry_repair_and_push_script
    health_check_script
    if [[ "${AFTER_DB_RESTORE}" -eq 1 ]]; then
      migration_guard_script "${restore_context}"
    fi
    cat <<'REMOTE_ROLLBACK'
set -euo pipefail
exec 3>&1 1>&2
COMPOSE_DIR="$1"
PREV_SHORT="$2"
PREV_BUILD_ID="$3"
MASTER_REPO="$4"
WORKER_REPO="$5"
TIMEOUT_SECS="$6"
AFTER_DB_RESTORE_REMOTE="$7"
EXPECTED_CURRENT_BUILD_ID="$8"
STOP_SENTINEL_TOKEN="$9"
RESTORE_CONTEXT="${10}"
PHASE="${11}"
cd "${COMPOSE_DIR}"

if [[ "$PHASE" != start ]]; then
# 远端停服前二次复核：台账可写性 +（未停服时）线上运行版本 Fail-Closed 校验（外部 build_id 强制 repr 转义）
python3 - "${COMPOSE_DIR}" "${AFTER_DB_RESTORE_REMOTE}" "${EXPECTED_CURRENT_BUILD_ID}" "${PREV_BUILD_ID}" <<'PY'
import json, os, stat, sys, urllib.request
from pathlib import Path

cdir = Path(sys.argv[1])
after_db_restore = sys.argv[2] == "1"
expected_c = sys.argv[3]
target_b = sys.argv[4]

lp = cdir / "release-history.jsonl"
if os.path.lexists(str(lp)):
    st = os.lstat(str(lp))
    if not stat.S_ISREG(st.st_mode) or not (st.st_mode & 0o222):
        print(f"PRE_STOP_HALTED: release-history.jsonl is not writable on remote host: {lp}", file=sys.stderr)
        sys.exit(2)
    try:
        with open(lp, "ab"):
            pass
    except OSError as exc:
        print(f"PRE_STOP_HALTED: release-history.jsonl append check failed: {exc}", file=sys.stderr)
        sys.exit(2)
st_d = os.lstat(str(cdir))
if not (st_d.st_mode & 0o222) or not os.access(str(cdir), os.W_OK):
    print(f"PRE_STOP_HALTED: compose directory is not writable: {cdir}", file=sys.stderr)
    sys.exit(2)

if not after_db_restore:
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(urllib.request.Request("http://127.0.0.1:7878/api/health"), timeout=2) as resp:
            doc = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        print(f"PRE_STOP_HALTED: remote live /api/health unreachable ({exc!r}); refusing fail-closed rollback", file=sys.stderr)
        sys.exit(2)
    if not isinstance(doc, dict) or not isinstance(doc.get("build_id"), str) or not doc["build_id"].strip():
        print("PRE_STOP_HALTED: remote live /api/health missing build_id; refusing fail-closed rollback", file=sys.stderr)
        sys.exit(2)
    bid = doc["build_id"].strip()
    if bid == target_b:
        print(f"PRE_STOP_HALTED: remote live qsuited is already running target B ({target_b!r}); refusing rollback", file=sys.stderr)
        sys.exit(2)
    if bid != expected_c:
        print(f"PRE_STOP_HALTED: remote live qsuited is running unexpected version {bid!r} (expected {expected_c!r}); refusing rollback", file=sys.stderr)
        sys.exit(2)
PY

verify_repo_tags "${MASTER_REPO}" "${PREV_SHORT}"
verify_repo_tags "${WORKER_REPO}" "${PREV_SHORT}"

if ! docker image inspect "127.0.0.1:5000/${MASTER_REPO}:${PREV_SHORT}" >/dev/null 2>&1; then
  docker pull "127.0.0.1:5000/${MASTER_REPO}:${PREV_SHORT}"
fi
if ! docker image inspect "127.0.0.1:5000/${WORKER_REPO}:${PREV_SHORT}" >/dev/null 2>&1; then
  docker pull "127.0.0.1:5000/${WORKER_REPO}:${PREV_SHORT}"
fi

docker tag "127.0.0.1:5000/${MASTER_REPO}:${PREV_SHORT}" "127.0.0.1:5000/${MASTER_REPO}:latest"
docker tag "127.0.0.1:5000/${WORKER_REPO}:${PREV_SHORT}" "127.0.0.1:5000/${WORKER_REPO}:latest"
registry_repair_and_push "${MASTER_REPO}" "latest"
registry_repair_and_push "${WORKER_REPO}" "latest"

override=$(mktemp)
trap 'rm -f "$override"' EXIT
printf 'services:\n  qsuited:\n    image: 127.0.0.1:5000/%s:%s\n' "${MASTER_REPO}" "${PREV_SHORT}" > "${override}"
docker compose -f docker-compose.yml -f "${override}" pull qsuited
if [[ "${AFTER_DB_RESTORE_REMOTE}" == 1 ]]; then
  checked="$(migration_guard rollback "${COMPOSE_DIR}" before-start "${RESTORE_CONTEXT}")"
  [[ "${checked}" == guard-ok:before-start && "$PHASE" == prepare ]] || exit 1
  printf 'QSUITE_CHECKED:%s:%s\n' "${12}" "${13}" >&3
  exit 0
fi
else
  [[ "${AFTER_DB_RESTORE_REMOTE}" == 1 ]] || exit 1
  checked="$(migration_guard rollback "${COMPOSE_DIR}" ready "${RESTORE_CONTEXT}")"
  [[ "${checked}" == guard-ok:ready ]] || exit 1
fi
printf '\nQSUITE_STOP_SERVICE_BEGIN:%s\n' "${STOP_SENTINEL_TOKEN}" >&2
printf 'services:\n  qsuited:\n    image: 127.0.0.1:5000/%s:%s\n' "${MASTER_REPO}" "${PREV_SHORT}" |
  docker compose -f docker-compose.yml -f - up -d qsuited
printf 'QSUITE_STARTED:%s:%s\n' "${STOP_SENTINEL_TOKEN}" "${PREV_BUILD_ID}" >&3
expected_image="$(docker image inspect --format '{{.Id}}' "127.0.0.1:5000/${MASTER_REPO}:${PREV_SHORT}")"
wait_for_health_and_verify "${PREV_BUILD_ID}" "${expected_image}" "${TIMEOUT_SECS}"

printf '%s\n' "${PREV_SHORT}" > .last_deployed_sha.tmp
mv .last_deployed_sha.tmp .last_deployed_sha
printf 'QSUITE_READY:%s:%s\n' "${STOP_SENTINEL_TOKEN}" "${PREV_BUILD_ID}" >&3
REMOTE_ROLLBACK
  } > "${TMP_DIR}/rollback.sh"
  rollback_remote() {
    ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- \
      "${DEPLOY_COMPOSE_DIR}" "${PREV_SHORT}" "${PREV_BUILD_ID}" \
      "${MASTER_REPO}" "${WORKER_REPO}" "${ROLLBACK_TIMEOUT}" \
      "${AFTER_DB_RESTORE}" "${CURRENT_BUILD_ID}" "${ROLLBACK_STOP_TOKEN}" @ "$1" "$pull_nonce" "${PREV_SHA}" \
      < "${TMP_DIR}/rollback.sh" 2>>"${rb_remote_err}"
  }
  rb_ssh_rc=0
  if [[ "${AFTER_DB_RESTORE}" == 1 ]]; then
    # A second, fresh decision on the DevBox follows the last pull and
    # container checks. Only the final read-only guard and up may follow.
    rollback_remote prepare >"${TMP_DIR}/prepared" &&
      checked="$(python3 "${SNAPSHOT}" check-prepared "$pull_nonce" "${PREV_SHA}" <"${TMP_DIR}/prepared")" &&
      python3 "${GATE}" before_start - "$checked" <"${TMP_DIR}/restore.json" >/dev/null &&
      rollback_remote start >"${TMP_DIR}/rollback.out" || rb_ssh_rc=$?
  else
    rollback_remote single >"${TMP_DIR}/rollback.out" || rb_ssh_rc=$?
  fi
  if [[ -s "${rb_remote_err}" ]]; then
    cat "${rb_remote_err}" >&2
  fi

  if python3 -c '
import sys
from pathlib import Path
p = Path(sys.argv[1])
expected = b"QSUITE_STOP_SERVICE_BEGIN:" + sys.argv[2].encode("ascii")
raw = p.read_bytes() if p.is_file() else b""
sys.exit(0 if any(line.rstrip(b"\r") == expected for line in raw.splitlines()) else 1)
' "${rb_remote_err}" "${ROLLBACK_STOP_TOKEN}"; then
    SERVICE_STOPPED=1
  fi
  if [[ "${AFTER_DB_RESTORE}" -eq 1 ]]; then
    SERVICE_STOPPED=1
  fi
  if [[ "${SERVICE_STOPPED}" -eq 1 && -n "${QSUITE_STOP_MARKER_FILE:-}" ]]; then
    printf '%s' "${ROLLBACK_STOP_TOKEN}" > "${QSUITE_STOP_MARKER_FILE}.tmp"
    mv "${QSUITE_STOP_MARKER_FILE}.tmp" "${QSUITE_STOP_MARKER_FILE}"
  fi

  if [[ "${rb_ssh_rc}" -eq 0 ]] && ! python3 "${SNAPSHOT}" check-start "${ROLLBACK_STOP_TOKEN}" "${PREV_BUILD_ID}" < "${TMP_DIR}/rollback.out"; then
    rb_ssh_rc=1
  fi
  if [[ "${rb_ssh_rc}" -eq 0 ]]; then
    if [[ "${AFTER_DB_RESTORE}" -eq 1 && -n "${QSUITE_STOP_MARKER_FILE:-}" ]]; then
      # The agent performs an independent health check before committing the rollback.
      cp "${TMP_DIR}/rollback.out" "${QSUITE_STOP_MARKER_FILE}.ready"
      exit 0
    fi
    if ! append_remote_ledger "rollback" "${PREV_SHA}" "${PREV_SHORT}" "${PREV_BUILD_ID}" "${CURRENT_SHA}" 0 "${PREV_HAS_MIG}" "${PREV_BACKUP}" 0 "succeeded"; then
      fail "回滚切流完成但追加 release-history.jsonl 台账失败，请立即人工核实线上状态并补录台账"
    fi
    log "回滚成功！当前运行版本: ${PREV_SHORT}"
    exit 0
  elif [[ "${SERVICE_STOPPED}" -eq 0 ]]; then
    if ! LC_ALL=C grep -aFq "PRE_STOP_HALTED" "${rb_remote_err}" 2>/dev/null; then
      printf 'PRE_STOP_HALTED: rollback aborted before stopping qsuited (rc=%s)\n' "${rb_ssh_rc}" >&2
    fi
    if [[ "${rb_ssh_rc}" -eq 255 ]]; then
      exit 255
    fi
    exit 2
  else
    if [[ "${AFTER_DB_RESTORE}" -eq 0 ]]; then
      append_remote_ledger "rollback" "${PREV_SHA}" "${PREV_SHORT}" "${PREV_BUILD_ID}" "${CURRENT_SHA}" 0 "${PREV_HAS_MIG}" "${PREV_BACKUP}" 0 "failed" || true
    fi
    fail "回滚失败，请检查上述容器日志"
  fi
fi

# =============================================================================
# 模式 3: 标准构建 / 生产发布
# =============================================================================
# 1. 检查 Docker 与 Buildx 环境
command -v docker >/dev/null 2>&1 || fail "未找到 docker 命令"
docker info >/dev/null 2>&1 || fail "Docker daemon 未就绪"

# 2. 检查 Git 状态并计算 BUILD_SHA
DIRTY_SUFFIX=""
worktree_status=$(git status --porcelain) || fail "无法读取 Git 工作区状态"
if [[ -n "$worktree_status" ]]; then
  if [[ "${ALLOW_DIRTY}" -ne 1 ]]; then
    fail "当前工作区有未提交修改。请先提交，或仅在 --build-only 时传入 --allow-dirty"
  fi
  DIRTY_SUFFIX="-dirty"
fi

BUILD_SHA="$(git rev-parse --short=12 HEAD)${DIRTY_SUFFIX}"
BUILD_ID="${BUILD_SHA}-linux-x86_64"
TARGET_SHA="$(git rev-parse HEAD)"

CI_VERIFIED=0
HAS_MIGRATION=0
NEED_PRE_MIGRATION_BACKUP=0
INHERIT_HAS_MIGRATION=0
INHERIT_BACKUP_PATH=""
NOTIFY_PROTOCOL_CLI=0
LIVE_SHA=""
LIVE_SHORT=""
BACKUP_PATH=""
SNAPSHOT_TOKEN="none"

if [[ "${BUILD_ONLY}" -ne 1 ]]; then
  # 2.1 主线 --first-parent 校验与本地 HEAD 一致性
  log "刷新 origin/main 并校验目标提交位于 --first-parent 主线链..."
  git fetch origin main
  if [[ -n "${COMMIT_ARG}" ]]; then
    TARGET_SHA="$(git rev-parse --verify "${COMMIT_ARG}^{commit}")" || fail "无法解析 --commit ${COMMIT_ARG}"
  else
    TARGET_SHA="$(git rev-parse --verify origin/main)" || fail "无法解析 origin/main"
  fi
  first_parent_list="$(git rev-list --first-parent origin/main)"
  if ! grep -Fxq "${TARGET_SHA}" <<< "${first_parent_list}"; then
    fail "目标提交 ${TARGET_SHA} 不在 origin/main 的 --first-parent 主线链上（禁止发布分支中间提交或未合并提交）"
  fi
  LOCAL_HEAD="$(git rev-parse HEAD)"
  if [[ "${LOCAL_HEAD}" != "${TARGET_SHA}" ]]; then
    fail "当前本地 HEAD (${LOCAL_HEAD:0:12}) 与目标提交 (${TARGET_SHA:0:12}) 不一致。请先切换到目标提交再发布。"
  fi
  BUILD_SHA="$(git rev-parse --short=12 "${TARGET_SHA}")"
  BUILD_ID="${BUILD_SHA}-linux-x86_64"

  # 2.2 CI 绿灯校验
  if [[ "${SKIP_CI_CHECK}" -eq 1 ]]; then
    log "WARN: 已传入 --skip-ci-check，跳过 GitHub Actions CI 校验（台账将标记 ci_verified=false）"
    CI_VERIFIED=0
  else
    command -v gh >/dev/null 2>&1 || fail "未找到 gh 命令（用于校验 CI 绿灯；应急可使用 --skip-ci-check）"
    log "校验 ${BUILD_SHA} 的 GitHub Actions push CI 状态..."
    ci_json="$(gh run list --commit "${TARGET_SHA}" --workflow ci.yml --json databaseId,status,conclusion,event,headSha)" \
      || fail "无法通过 gh 查询 CI 运行状态"
    printf '%s' "${ci_json}" | python3 "${HELPER}" verify-ci --commit "${TARGET_SHA}" || exit 1
    CI_VERIFIED=1
  fi

  # 2.3 读取线上基线并按累计 diff 自适应护航
  read_remote_baseline
  raw_live="$(resolve_live_sha_from_baseline)"
  if [[ -n "${raw_live}" ]]; then
    [[ "${raw_live}" =~ ^[0-9a-f]{7,64}$ ]] || fail "线上基线不是合法的 Git SHA"
    if LIVE_SHA="$(git rev-parse --verify "${raw_live}^{commit}" 2>/dev/null)"; then
      LIVE_SHORT="$(git rev-parse --short=12 "${LIVE_SHA}")"
    else
      fail "线上基线在本地仓库中不可解析，无法判断迁移范围"
    fi
  fi

  if [[ -n "${LIVE_SHA}" && "${LIVE_SHA}" == "${TARGET_SHA}" && "${FORCE_REDEPLOY}" -ne 1 ]]; then
    log "线上版本已是 ${BUILD_SHA}，无需重复部署（如需强制重建请加 --force-redeploy）"
    exit 0
  fi

  prev_healthy_json="$(python3 "${HELPER}" resolve-prev-healthy \
    --ledger-file "${TMP_DIR}/release-history.jsonl" \
    --last-sha "$(cat "${TMP_DIR}/last-deployed-sha.txt")" \
    --health-file "${TMP_DIR}/health.json" \
    --current-short "${BUILD_SHA}" \
    --current-sha "${TARGET_SHA}")"
  LEDGER_PREV_CANDIDATE=""
  {
    IFS= read -r PREV_HEALTHY_RELIABLE
    IFS= read -r PREV_HEALTHY_SHORT
    IFS= read -r PREV_HEALTHY_SHA
    IFS= read -r PREV_HEALTHY_REASON
    IFS= read -r LEDGER_PREV_CANDIDATE
    IFS= read -r INHERIT_HAS_MIGRATION
    IFS= read -r INHERIT_BACKUP_PATH
    IFS= read -r _prev_end || true
  } < <(
    python3 - "${prev_healthy_json}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
for val in (
    "1" if d.get("reliable") else "0",
    d.get("prev_short") or "",
    d.get("prev_sha") or "",
    d.get("reason") or "",
    d.get("ledger_prev_sha") or d.get("prev_sha") or "",
    "1" if d.get("inherit_has_migration") else "0",
    d.get("inherit_backup_path") or "",
    "__END__",
):
    print(str(val).replace("\r", "").replace("\n", ""))
PY
  )
  # 同 SHA --force-redeploy 时，台账 prev_sha 须保持上一不同健康版本完整 SHA（即便三源冲突跳过清理也不得写错或丢迁移链）
  if [[ -n "${LIVE_SHA}" && "${LIVE_SHA}" != "${TARGET_SHA}" ]]; then
    LEDGER_PREV_SHA="${LIVE_SHA}"
  else
    LEDGER_PREV_SHA="${LEDGER_PREV_CANDIDATE}"
    if [[ "${INHERIT_HAS_MIGRATION}" -eq 1 ]]; then
      HAS_MIGRATION=1
      BACKUP_PATH="${INHERIT_BACKUP_PATH}"
      log "同 SHA --force-redeploy 将核实原迁移记录"
    fi
  fi

  RELEASE_STARTED_AT="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  if [[ -n "${RELEASE_ID_ARG}" ]]; then
    RELEASE_ID="${RELEASE_ID_ARG}"
  else
    RELEASE_ID="$(printf '%s-%s' "${RELEASE_STARTED_AT//[-:]/}" "${BUILD_SHA}")"
  fi
  if [[ "${LIVE_SHA}" == "${TARGET_SHA}" ]]; then
    # Read the previous terminal state before preflight replaces it.
    python3 "${SNAPSHOT}" bundle > "${TMP_DIR}/guard.py"
    ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" python3 - redeploy \
      "${DEPLOY_COMPOSE_DIR}" "${TARGET_SHA}" "${INHERIT_HAS_MIGRATION}" \
      < "${TMP_DIR}/guard.py" > "${TMP_DIR}/redeploy.json"
  fi
  PROGRESS_ACTIVE=1
  update_remote_release_progress "preflight"

  if [[ -n "${LIVE_SHA}" ]]; then
    log "本次发布变更摘要 (${LIVE_SHORT}..${BUILD_SHA}, --first-parent):"
    git log --first-parent --oneline "${LIVE_SHA}..${TARGET_SHA}" || true
    diff_json="$(git diff --name-only "${LIVE_SHA}..${TARGET_SHA}" | python3 "${HELPER}" classify-diff)"
    read -r DIFF_FULL_IMAGE DIFF_MIGRATION DIFF_PROTO < <(
      python3 -c '
import json, sys
d = json.loads(sys.argv[1])
print(1 if d["full_image"] else 0, 1 if d["has_migration"] else 0, 1 if d["notify_protocol_cli"] else 0)
' "${diff_json}"
    )
    if [[ "${DIFF_FULL_IMAGE}" -eq 1 && "${FULL_IMAGE}" -ne 1 ]]; then
      FULL_IMAGE=1
      log "检测到 Dockerfile/.dockerignore/deploy/ 变更，自动开启 --full-image"
    fi
    if [[ "${DIFF_MIGRATION}" -eq 1 ]]; then
      HAS_MIGRATION=1
      NEED_PRE_MIGRATION_BACKUP=1
      log "检测到 SQLite Schema/迁移路径变更，将在切换容器前自动执行在线热备"
    fi
    if [[ "${DIFF_PROTO}" -eq 1 ]]; then
      NOTIFY_PROTOCOL_CLI=1
    fi
  fi
fi

HEALTH_TIMEOUT="$(python3 "${HELPER}" resolve-health-timeout --has-migration "${HAS_MIGRATION}" --override "${HEALTH_TIMEOUT_OVERRIDE}")"

if [[ "${BUILD_ONLY}" -ne 1 ]]; then
  update_remote_release_progress "building"
fi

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

# 6. 只有本次 B -> C 的新迁移能创建热备。同 SHA 重发不能用已迁移库覆盖原恢复点。
if [[ "${NEED_PRE_MIGRATION_BACKUP}" -eq 1 ]]; then
  update_remote_release_progress "backing_up"
  BACKUP_DEST="${DEPLOY_COMPOSE_DIR}/backups/pre-release-${LIVE_SHORT}-to-${BUILD_SHA}.db"
  log "执行迁移前在线预备，停服后另取最终恢复点"
  attempt="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
  preparation="${DEPLOY_COMPOSE_DIR}/backups/migration-${attempt}.db"
  python3 "${SNAPSHOT}" bundle > "${TMP_DIR}/guard.py"
  if versions="$(python3 "${SNAPSHOT}" versions "${LIVE_SHA}" "${TARGET_SHA}")" &&
    ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" python3 - create \
      "${DEPLOY_COMPOSE_DIR}" "${LIVE_SHA}" "${TARGET_SHA}" "${versions}" "${attempt}" "${RELEASE_ID}" "${DEPLOY_PRE_RELEASE_BACKUP_KEEP}" \
      < "${TMP_DIR}/guard.py" > "${TMP_DIR}/snapshot.json" &&
    SNAPSHOT_TOKEN="$(python3 "${SNAPSHOT}" check-reply "${attempt}" "${preparation}" "${LIVE_SHA}" "${TARGET_SHA}" "${versions}" "${TMP_DIR}/release-history.jsonl" < "${TMP_DIR}/snapshot.json")" &&
    [[ "${SNAPSHOT_TOKEN}" =~ ^[A-Za-z0-9+/]+=*$ ]] &&
    python3 "${GATE}" before_stop "${TMP_DIR}/identity" < "${TMP_DIR}/snapshot.json" &&
    { printf "ENCODED_CONTEXT = '%s'\n" "${SNAPSHOT_TOKEN}" && cat "${TMP_DIR}/guard.py"; } |
      ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" python3 - stop \
        "${DEPLOY_COMPOSE_DIR}" "${LIVE_SHA}" "${TARGET_SHA}" @ > "${TMP_DIR}/stopped.json" &&
    SNAPSHOT_TOKEN="$(python3 "${SNAPSHOT}" check-reply "${attempt}" "${preparation}" "${LIVE_SHA}" "${TARGET_SHA}" "${versions}" "${TMP_DIR}/release-history.jsonl" < "${TMP_DIR}/stopped.json")" &&
    [[ "${SNAPSHOT_TOKEN}" =~ ^[A-Za-z0-9+/]+=*$ ]] &&
    python3 "${GATE}" after_stop "${TMP_DIR}/identity" < "${TMP_DIR}/stopped.json" &&
    { printf "ENCODED_CONTEXT = '%s'\n" "${SNAPSHOT_TOKEN}" && cat "${TMP_DIR}/guard.py"; } |
      ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" python3 - finalize \
        "${DEPLOY_COMPOSE_DIR}" "${LIVE_SHA}" "${TARGET_SHA}" @ > "${TMP_DIR}/final.json" &&
    SNAPSHOT_TOKEN="$(python3 "${SNAPSHOT}" check-reply "${attempt}" "${BACKUP_DEST}" "${LIVE_SHA}" "${TARGET_SHA}" "${versions}" "${TMP_DIR}/release-history.jsonl" < "${TMP_DIR}/final.json")" &&
    [[ "${SNAPSHOT_TOKEN}" =~ ^[A-Za-z0-9+/]+=*$ ]] &&
    pull_nonce="$(python3 "${GATE}" before_start "${TMP_DIR}/identity" < "${TMP_DIR}/final.json")" &&
    [[ "$pull_nonce" =~ ^[a-f0-9]{32}$ ]]
  then
    log "旧服务已正常停止，切换前将登记核验通过的快照"
    expected_history="$(python3 "${SNAPSHOT}" result-history "${TMP_DIR}" "${TMP_DIR}/final.json")"
  else
    record_failed_attempt ""
    update_remote_release_progress "halted" "pre-migration backup failed before cutover"
    PROGRESS_TERMINAL=1
    fail "迁移保护失败，已在切流前中止。若已停服，保留现场并核实状态"
  fi
elif [[ "${LIVE_SHA}" == "${TARGET_SHA}" ]]; then
  if [[ "${INHERIT_HAS_MIGRATION}" -eq 1 ]]; then
    [[ "${PREV_HEALTHY_RELIABLE}" == 1 && -n "${INHERIT_BACKUP_PATH}" && -n "${LEDGER_PREV_SHA}" ]] || fail "缺少原迁移记录，禁止同版本重发"
  fi
  redeploy_context="$(python3 "${SNAPSHOT}" authorize-redeploy "${TARGET_SHA}" "${LEDGER_PREV_SHA:--}" \
    "${INHERIT_HAS_MIGRATION}" "${RELEASE_ID}" "${TMP_DIR}/release-history.jsonl" < "${TMP_DIR}/redeploy.json")"
  expected_history="$(python3 "${SNAPSHOT}" result-history "${TMP_DIR}")"
  if [[ "${HAS_MIGRATION}" == 1 ]]; then
    pull_nonce="$(cat "${TMP_DIR}/redeploy-nonce")"
    [[ "$pull_nonce" =~ ^[a-f0-9]{32}$ ]] || exit 1
  fi
  SNAPSHOT_TOKEN="inherit"
elif [[ -z "${LIVE_SHA}" ]]; then
  SNAPSHOT_TOKEN="empty"
fi

# 7. 双不可变版本标签校验通过后再切换 latest、重启主节点、真冒烟验收与双仓库 GC
update_remote_release_progress "cutting_over"
log "在 ${DEPLOY_SSH_TARGET} 上切换 latest 标签、平滑重启 qsuited 并验证版本与健康状态 (timeout=${HEALTH_TIMEOUT}s)..."
{
  registry_repair_and_push_script
  health_check_script
  if [[ "${SNAPSHOT_TOKEN}" != none ]]; then
    migration_guard_script "${redeploy_context:-${SNAPSHOT_TOKEN}}"
  fi
  cat <<'REMOTE_RESTART'
set -euo pipefail
exec 3>&1 1>&2
COMPOSE_DIR="$1"
CURRENT_SHA="$2"
BUILD_ID="$3"
MASTER_REPO="$4"
WORKER_REPO="$5"
TIMEOUT_SECS="$6"
PREV_HEALTHY_HINT="${7:-}"
PREV_HEALTHY_RELIABLE="${8:-0}"
CURRENT_FULL_SHA="${9:-}"
PREV_HEALTHY_FULL="${10}"
SNAPSHOT_TOKEN="${11}"
LIVE_SHA="${12}"
ATTEMPT="${13}"
START_TOKEN="${15}"
PHASE="${16}"
cd "${COMPOSE_DIR}"

prev_keep=""
if [ "${PREV_HEALTHY_RELIABLE}" = "1" ] && [ -n "${PREV_HEALTHY_HINT}" ]; then
  prev_keep="${PREV_HEALTHY_HINT}"
fi

if [[ "$PHASE" != start ]]; then
case "${SNAPSHOT_TOKEN}" in
  none) ;;
  inherit)
    verified="$(migration_guard inherit "${COMPOSE_DIR}" "${CURRENT_FULL_SHA}" "${14}" @)"
    [[ "${verified}" == inherited ]] || exit 1
    ;;
  empty)
    verified="$(migration_guard empty "${COMPOSE_DIR}")"
    [[ "${verified}" == empty ]] || exit 1
    ;;
  *)
    verified="$(migration_guard before-switch "${COMPOSE_DIR}" "${LIVE_SHA}" "${CURRENT_FULL_SHA}" "${SNAPSHOT_TOKEN}")"
    [[ "${verified}" == "SNAPSHOT_VERIFIED:${ATTEMPT}" ]] || exit 1
    printf '%s\n' "${verified}" >&3
    ;;
esac

docker tag "127.0.0.1:5000/${MASTER_REPO}:${CURRENT_SHA}" "127.0.0.1:5000/${MASTER_REPO}:latest"
docker tag "127.0.0.1:5000/${WORKER_REPO}:${CURRENT_SHA}" "127.0.0.1:5000/${WORKER_REPO}:latest"
registry_repair_and_push "${MASTER_REPO}" "latest"
registry_repair_and_push "${WORKER_REPO}" "latest"

override=$(mktemp)
trap 'rm -f "$override"' EXIT
printf 'services:\n  qsuited:\n    image: 127.0.0.1:5000/%s:%s\n' "$MASTER_REPO" "$CURRENT_SHA" > "$override"
docker compose -f docker-compose.yml -f "$override" pull qsuited
if [[ "${ATTEMPT}" != - ]]; then
  checked="$(migration_guard before-up "${COMPOSE_DIR}" "${LIVE_SHA}" "${CURRENT_FULL_SHA}" "${SNAPSHOT_TOKEN}")"
  [[ "${checked}" == "${verified}" ]] || exit 1
elif [[ "${SNAPSHOT_TOKEN}" == inherit ]]; then
  checked="$(migration_guard inherit "${COMPOSE_DIR}" "${CURRENT_FULL_SHA}" "${14}" @)"
  [[ "${checked}" == inherited ]] || exit 1
fi
if [[ "$PHASE" == prepare ]]; then
  printf 'QSUITE_CHECKED:%s:%s\n' "${17}" "${CURRENT_FULL_SHA}" >&3
  exit 0
fi
[[ "$PHASE" == single && "$ATTEMPT" == - ]] || exit 1
elif [[ "${ATTEMPT}" != - ]]; then
  checked="$(migration_guard ready "${COMPOSE_DIR}" "${LIVE_SHA}" "${CURRENT_FULL_SHA}" "${SNAPSHOT_TOKEN}")"
  [[ "${checked}" == "SNAPSHOT_VERIFIED:${ATTEMPT}" ]] || exit 1
else
  checked="$(migration_guard inherit-ready "${COMPOSE_DIR}" "${CURRENT_FULL_SHA}" "${14}" @)"
  [[ "${checked}" == inherited ]] || exit 1
fi
printf 'services:\n  qsuited:\n    image: 127.0.0.1:5000/%s:%s\n' "$MASTER_REPO" "$CURRENT_SHA" |
  docker compose -f docker-compose.yml -f - up -d qsuited
printf 'QSUITE_STARTED:%s:%s\n' "${START_TOKEN}" "${CURRENT_FULL_SHA}" >&3
expected_image=$(docker image inspect --format '{{.Id}}' "127.0.0.1:5000/${MASTER_REPO}:${CURRENT_SHA}")
wait_for_health_and_verify "${BUILD_ID}" "${expected_image}" "${TIMEOUT_SECS}"

printf '%s\n' "${CURRENT_SHA}" > .last_deployed_sha.tmp
mv .last_deployed_sha.tmp .last_deployed_sha

# 仅在可靠核实上一健康版本后，按仓库引用计数清理旧 SHA tag 的顶层 Index 与孤儿子 manifest；
# 同步保护当前与上一健康版本的 12/40/64 位等价 SHA 别名及全部非 SHA 自定义标签；不可靠时 Fail-Closed 跳过清理
if [ "${PREV_HEALTHY_RELIABLE}" = "1" ] && [ -n "${prev_keep}" ]; then
python3 - "${CURRENT_SHA}" "${CURRENT_FULL_SHA}" "${prev_keep}" "${PREV_HEALTHY_FULL}" "${MASTER_REPO}" "${WORKER_REPO}" <<'PY'
import json, re, sys, urllib.error, urllib.request

current_sha, current_full, prev_keep, prev_full = sys.argv[1:5]
repos = sys.argv[5:]
SHA_TAG_RE = re.compile(r"^[0-9a-f]{12}$|^[0-9a-f]{40}$|^[0-9a-f]{64}$")
FULL_SHA_RE = re.compile(r"^[0-9a-f]{40}$|^[0-9a-f]{64}$")
ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def matches_version(tag, short12, full_sha):
    t = tag.strip().lower()
    s12 = short12.strip().lower()[:12]
    full = full_sha.strip().lower()
    if not s12 or not SHA_TAG_RE.fullmatch(t):
        return False
    if full and FULL_SHA_RE.fullmatch(full):
        if len(t) == 12:
            return t == full[:12]
        if len(t) == len(full):
            return t == full
        if len(t) < len(full):
            return full.startswith(t)
        return t.startswith(full)
    return t.startswith(s12)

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
    prev_tags = set()
    for tag in tags:
        if not SHA_TAG_RE.fullmatch(tag):
            keep_tags.add(tag)
        elif matches_version(tag, current_sha, current_full):
            keep_tags.add(tag)
        elif prev_keep and matches_version(tag, prev_keep, prev_full):
            keep_tags.add(tag)
            prev_tags.add(tag)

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

    for ptag in list(prev_tags):
        if ptag in keep_tags and not tag_info.get(ptag, (None, [], False))[2]:
            keep_tags.discard(ptag)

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
fi

# 严禁在双仓校验全部通过前执行宿主机全局 docker image prune
verify_repo_tags "${MASTER_REPO}" "${CURRENT_SHA}" "latest"
verify_repo_tags "${WORKER_REPO}" "${CURRENT_SHA}" "latest"
printf 'QSUITE_READY:%s:%s\n' "${START_TOKEN}" "${CURRENT_FULL_SHA}" >&3
REMOTE_RESTART
} > "${TMP_DIR}/cutover.sh"
start_token="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
context_arg="${SNAPSHOT_TOKEN}"
if [[ "${NEED_PRE_MIGRATION_BACKUP}" -eq 1 ]]; then
  context_arg="@"
fi
cutover_remote() {
  ssh "${SSH_OPTS[@]}" "${DEPLOY_SSH_TARGET}" bash -s -- \
    "${DEPLOY_COMPOSE_DIR}" "${BUILD_SHA}" "${BUILD_ID}" \
    "${MASTER_REPO}" "${WORKER_REPO}" "${HEALTH_TIMEOUT}" \
    "${PREV_HEALTHY_SHORT:--}" "${PREV_HEALTHY_RELIABLE}" \
    "${TARGET_SHA}" "${PREV_HEALTHY_SHA:--}" "${context_arg}" "${LIVE_SHA:--}" "${attempt:--}" \
    "${DEPLOY_PRE_RELEASE_BACKUP_KEEP}" "${start_token}" "$1" "${pull_nonce:--}" < "${TMP_DIR}/cutover.sh"
}
cutover() {
  if [[ "${HAS_MIGRATION}" == 1 ]]; then
    cutover_remote prepare >"${TMP_DIR}/cutover.log" || return 1
    local checked
    checked="$(python3 "${SNAPSHOT}" check-prepared "${pull_nonce}" "${TARGET_SHA}" "${attempt:--}" <"${TMP_DIR}/cutover.log")" || return 1
    if [[ "${NEED_PRE_MIGRATION_BACKUP}" == 1 ]]; then
      python3 "${GATE}" before_start "${TMP_DIR}/identity" "$checked" <"${TMP_DIR}/final.json" >/dev/null || return 1
    else
      python3 "${SNAPSHOT}" authorize-redeploy "${TARGET_SHA}" "${LEDGER_PREV_SHA}" 1 "${RELEASE_ID}" \
        "${TMP_DIR}/release-history.jsonl" "$checked" <"${TMP_DIR}/redeploy.json" >/dev/null || return 1
    fi
    cutover_remote start >"${TMP_DIR}/started" || return 1
  else
    cutover_remote single >"${TMP_DIR}/started" || return 1
  fi
  python3 "${SNAPSHOT}" check-start "${start_token}" "${TARGET_SHA}" <"${TMP_DIR}/started"
}
if cutover
then
  if [[ "${NEED_PRE_MIGRATION_BACKUP}" -eq 1 ]]; then
    BACKUP_PATH="${BACKUP_DEST}"
  fi
  append_remote_ledger "deploy" "${TARGET_SHA}" "${BUILD_SHA}" "${BUILD_ID}" "${LEDGER_PREV_SHA}" "${FULL_IMAGE}" "${HAS_MIGRATION}" "${BACKUP_PATH}" "${CI_VERIFIED}" "succeeded"
  prune_remote_pre_release_backups
  prune_remote_host_docker_artifacts
  log "部署完成！当前运行版本: ${BUILD_SHA} (build_id=${BUILD_ID}, repos: ${MASTER_REPO}, ${WORKER_REPO})"
  if [[ "${DEFER_TERMINAL_STAGE}" -ne 1 && "${SKIP_LOCAL_CLI}" -ne 1 ]] && command -v cargo >/dev/null 2>&1; then
    update_remote_release_progress "cli_updating"
  fi
  install_local_cli
  if [[ "${DEFER_TERMINAL_STAGE}" -eq 1 ]]; then
    PROGRESS_TERMINAL=1
  else
    update_remote_release_progress "succeeded"
    PROGRESS_TERMINAL=1
  fi
  if [[ "${NOTIFY_PROTOCOL_CLI}" -eq 1 ]]; then
    log "提示: 本次发布涉及协议/HTTP 接口/CLI 变更，请核对 qworker 426 热重连状态（其他研究机请按需升级 qsuite CLI）。"
  fi
else
  if [[ "${NEED_PRE_MIGRATION_BACKUP}" -eq 1 ]] && [[ "$(grep -Fxc "SNAPSHOT_VERIFIED:${attempt}" "${TMP_DIR}/cutover.log")" == 1 ]]; then
    BACKUP_PATH="${BACKUP_DEST}"
  fi
  record_failed_attempt "${BACKUP_PATH}"
  update_remote_release_progress "halted" "deploy cutover or post-deploy health verification failed"
  PROGRESS_TERMINAL=1
  fail "部署或发布后健康冒烟失败，请检查上述日志与 release-history.jsonl"
fi
