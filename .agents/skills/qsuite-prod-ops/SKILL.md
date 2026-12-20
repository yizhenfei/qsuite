---
name: qsuite-prod-ops
description: >-
  Diagnose QSuite production incidents on Aliyun, inspect live WAL SQLite state safely,
  inspect release readiness via the Release Manager, and troubleshoot private registry:2
  and elastic Spot qworker cold-start/pull failures. Use whenever the user asks about
  production stalls, cloud autoscaler/Spot qworker startup issues, or production deployment.
---

# QSuite Production Deployment & Diagnostics Runbook

生产变更须严格遵循 `$qsuite-release-manager` 约定的受控发布流程，严禁配置 Git 钩子自动发版，也不得绕过发布流程直接运行部署脚本。日常运维可按需开展只读诊断并通过 `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py check` 核验当前发布状态，目标允许早于远端 `main`，非工单变更由发布经理独立执行隔离验证。本地构建与镜像验证可使用 `scripts/deploy-prod.sh --build-only`。仅在具备明确生产发布授权且全部门禁条件均已满足时，方可通过受控生产入口执行上线操作。

## 1. Production Topology & Safe Read-Only Inspection

- **Host & Containers** (`ssh aliyun`):
  - Compose root & config: `/data/qsuite/docker-compose.yml`, `/data/qsuite/qsuited.toml`.
  - Active SQLite WAL DB: `/data/qsuite/db/qsuite.db` (backups under `/data/qsuite/backups/`).
  - Running services: `qsuited` (Web/API `:7878`, internal VPC worker RPC `:7879`) and `qsuite-registry` (`registry:2` bound to `127.0.0.1:5000` and `${MASTER_PRIVATE_IP}:5000`, volume `/data/registry` -> `/var/lib/registry`).
- **Strict Read-Only DB Rule**:
  Always inspect the live production database via SQLite URI `file:/data/qsuite/db/qsuite.db?mode=ro` (never open read-write or copy multi-GB WAL snapshots):
  - Task & wait state: `tasks` (`status`, `stage`, `wait_reason`, `wait_started_at`, `progress_done`, `progress_total`) and `task_events`.
  - Elastic compute lifecycle: `cloud_instance_ops` (`create` / `delete` cadence; a 7-minute create/delete cycle indicates `boot_timeout_secs = 420` expiry before `qworker` connects), `autoscaler_events`, and `system_alerts`.
  - Host memory pressure: check `qsuited` vs local `qworker` RSS; local `qworker` on the master node is toggled via Web `全站配置` (`/settings` -> `site_settings.local_enabled`).

## 2. Private `registry:2` & Docker 29 (`containerd` Store) Invariants

When maintaining `scripts/deploy-prod.sh` or diagnosing Spot `qworker` image pull stalls (`docker logs qsuite-registry`):

1. **Disable BuildKit Attestations**:
   Always build with `docker buildx build --platform linux/amd64 --provenance=false --sbom=false` so BuildKit does not attach extra `unknown/unknown` attestation manifests.
2. **Never Run `--delete-untagged` on `registry:2`**:
   Docker 29 (`io.containerd.snapshotter.v1`) can push top-level `application/vnd.oci.image.index.v1+json` manifests whose child `linux/amd64` manifest has no independent tag. `registry:2` (Distribution v2.8) does not traverse OCI Image Index child references during `garbage-collect --delete-untagged` and will delete live child manifests (`404 manifest unknown` on workers). Always delete unreferenced old tags/children explicitly via the Registry HTTP API (protecting top-level and child digests of `latest`, current SHA, and previous healthy SHA) and run `registry garbage-collect` **without** `--delete-untagged`.
3. **Purge Dangling `_layers` Links & Verify On-Disk Blobs**:
   `registry:2` `garbage-collect` deletes `blobs/sha256/<xx>/<digest>/data` without removing `repositories/*/_layers/sha256/<digest>/link` or flushing its in-memory descriptor cache. Leftover `_layers` links cause `HEAD /v2/qsuite/blobs/<digest>` to return a false-positive `200 OK` (`Layer already exists` on `docker push`), while worker `GET` requests receive `0` bytes:
   - Sweep orphan `repositories/*/_layers/sha256/<digest>` directories inside `docker exec qsuite-registry` whenever the backing `blobs/sha256/<xx>/<digest>/data` file is missing, and `docker restart qsuite-registry` if any were removed.
   - Verify post-GC pullability using `GET` with `Range: bytes=0-0` (checking `Content-Range` total byte size against manifest `size`), never `HEAD` alone.
