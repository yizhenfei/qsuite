---
name: qsuite-prod-ops
description: >-
  Diagnose QSuite production incidents on Aliyun, inspect live WAL SQLite state safely,
  and troubleshoot private registry:2 and elastic Spot qworker cold-start/pull failures. Use whenever the user asks about
  production stalls, cloud autoscaler/Spot qworker startup issues, or production deployment.
---

# QSuite Production Deployment & Diagnostics Runbook

日常运维按需在生产机上执行只读诊断，本地构建与镜像验证可使用 `scripts/deploy-prod.sh --build-only`。执行 `scripts/deploy-prod.sh` 进行生产发布前须获得用户明确确认。

## 1. Production Topology & Safe Read-Only Inspection

- **Host & Containers** (`ssh <alias>`, check `~/.ssh/config` — commonly `aliyun` or `qsuite-prod`, and pass `--host <alias>` to `scripts/deploy-prod.sh`):
  - Compose root & config: `/data/qsuite/docker-compose.yml`, `/data/qsuite/qsuited.toml`.
  - Active SQLite WAL DB: `/data/qsuite/db/qsuite.db` (backups under `/data/qsuite/backups/`).
  - Running services: `qsuited` (Web/API `:7878`, internal VPC worker RPC `:7879`) and `qsuite-registry` (`registry:2` bound to `127.0.0.1:5000` and `${MASTER_PRIVATE_IP}:5000`, volume `/data/registry` -> `/var/lib/registry`).
- **Strict Read-Only DB Rule**:
  Always inspect the live production database via SQLite URI `file:/data/qsuite/db/qsuite.db?mode=ro` (never open read-write or copy multi-GB WAL snapshots):
  - Task & wait state: `tasks` (PK `task_id`, category `kind` — not `id`/`task_type` — plus `status`, `stage`, `wait_reason`, `wait_started_at`, `progress_done`, `progress_total`) and `task_events`.
  - Schema migration ledger: `schema_migrations` (`namespace`, `version`, `name`, `checksum_sha256`, `applied_at` — filter by `namespace = 'factor'` / `'backtest'` / `'jobs'`, not `name`).
  - Elastic compute lifecycle: `cloud_instance_ops` (`create` / `delete` cadence; a 7-minute create/delete cycle indicates `boot_timeout_secs = 420` expiry before `qworker` connects), `autoscaler_events`, and `system_alerts`.
  - Host memory pressure: check `qsuited` vs local `qworker` RSS; local `qworker` on the master node is toggled via Web `全站配置` (`/settings` -> `site_settings.local_enabled`).
- **Standard Patrol Snapshot**:
  Run `./scripts/prod-patrol.py --host qsuite-prod --pretty` to collect a compact, read-only JSON snapshot (host/disk/container health, active/stalled/waiting tasks, grouped recent failures and restarts, active alerts, Spot boot-timeout loops, `worker_metrics` efficiency, `mining_round_metrics`, and deduplicated `findings` with `suggested_tier`).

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

## 3. Clean Worktree Rollout & Migration Verification

1. **Pre-deploy Checks**:
   - Confirm the `origin/main` merge commit's push CI (`ci.yml`) is green.
   - Run `./scripts/deploy-prod.sh --host <alias> --status` and inspect live `tasks` for zero `running` / `queued` rows.
   - For schema migrations, verify live rows satisfy any newly tightened `CHECK` constraints before rolling out.
2. **Dirty Main Worktree Rollout**:
   `scripts/deploy-prod.sh` enforces a clean working tree matching `--first-parent` `origin/main`. When `/data/projects/qsuite` has uncommitted changes from another session, do **not** stash or overwrite them — create a temporary detached worktree (`git worktree add --detach /data/projects/qsuite-deploy-<short_sha> <merge_sha>`), run `./scripts/deploy-prod.sh --host <alias>` from it, and remove it with `git worktree remove` after verification.
3. **Post-deploy Verification**:
   - Re-run `./scripts/deploy-prod.sh --host <alias> --status` to confirm `/api/health` (`build_id`, `protocol_version`) and ledger entry.
   - Run read-only SQLite checks confirming `schema_migrations` latest version, updated table DDL and recreated triggers (if rebuilt), and intact existing rows.
