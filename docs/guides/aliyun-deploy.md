# 阿里云主节点与算力节点部署指南

主节点运行 `qsuited` 和内网镜像库。`qworker` 通过私网领取计算任务。研究机通过 Web 或[远程 CLI](../../README.md#远程研究)访问服务。生产构建与发布通过仓库内的 `scripts/deploy-prod.sh` 执行。

## 主节点准备

由获授权的维护人员准备 Linux x86_64 主机、Docker 与 Compose，确认数据盘挂载和备份可恢复。以 [Compose 模板](../../deploy/docker-compose.master.yml)和[主节点配置样例](../../qsuited.toml.example)为准。迁移已有实例前盘点数据库、行情、CAS、备份和密钥的实际位置。保留原盘，先在隔离环境演练完整恢复。

| 位置 | 用途 |
| --- | --- |
| `/data/qsuite` | 主节点 Compose 目录，容器内同路径挂载。服务显式读取 `/data/qsuite/qsuited.toml` |
| `/data/registry` | 内网镜像库的持久化目录 |
| `<home_dir>/db/qsuite.db` | 业务数据库。活跃 WAL 库使用在线一致性备份 |
| `<home_dir>/blobs/` | 按 SHA-256 分片的模型和指纹。恢复时与引用它们的数据库配套 |
| `<home_dir>/market/` | 默认行情目录，可由 `paths.market_dir` 覆盖 |
| `<home_dir>/logs/tasks/` | 默认任务日志。显式设置 `paths.log_dir` 时检查对应的 `tasks/` 子目录 |

将 `paths.home_dir` 和其他持久目录放入实际挂载范围。配置与凭据只允许服务账户读取。服务日志默认写入标准错误。备份应覆盖数据库和关联 CAS 对象，单独保存活跃行情、配置和必要密钥。参见[存储与轮转](../design/storage-architecture.md)。

## 网络与身份

- 在 Compose 目录的私有 `.env` 中设置 `MASTER_PRIVATE_IP` 为主节点 VPC 网卡地址。容器内 `server.bind` 要能接收转发到 7878 的连接。模板的 HTTP 宿主端默认绑定所有网卡，使用本机反代时设置 `QSUITE_HTTP_BIND=127.0.0.1`，启用 TLS 和 [Web 鉴权](../design/qsuited-auth.md)，禁止公网直连管理端口。
- 内网 `worker_server.bind` 使用容器可监听的 7879 端口。主机只在私网映射该端口，安全组仅放行算力节点。节点 `node.master` 指向主节点私网地址和端口，`auth_token` 与主节点一致。镜像库 5000 仅允许本机回环及受信私网拉取。
- 固定节点按 [qworker 示例](../../qworker.toml.example)配置唯一标识与本地 CAS 缓存，核对协议与构建版本。模型服务凭据仅留在控制面。通过「任务与算力 → 算力集群」检查心跳、资源预算和计算能力。

## 弹性算力与费用

默认关闭自动扩缩容。启用前为弹性实例单独限定云账户权限、地域、网络、实例类型和集群标签。主节点及持久盘不得进入可回收资源范围。在 `autoscaler.aliyun` 中配置资源与凭据，使用前核对实例上限、空闲回收时间、启动超时、积压目标和扩容去抖。

`allow_pay_as_you_go_fallback` 默认开启。若预算仅允许竞价实例，在启用扩容前关闭按量回退并检查生效设置。在「全站配置」核对运行时覆盖，在「任务与算力 → 自动扩缩容」查看请求、退避与回收记录。新增资源须在授权预算内。

## 处理托管热备延后

1. 在维护事件页或 `GET /api/status` 的 `storage.active_alerts` 查看 `backup_failed`。核对 UTC 日、ISO 周、失败路径和字节缺口 `shortfall`。即使尚未触发 `disk_low_space`，业务水位之上的空间也可能不足以覆盖[临时写入与回滚需求](../design/storage-architecture.md#空间预算)。
2. 分别核对在线库、日备、周备和备份 CAS 所在卷的普通用户可用空间。探测失败时先检查挂载与权限。恢复空间时保留已有日备、周备、发布前快照及其依赖的在线和备份 `blobs/`。遇到 SQLite 旁文件或校验错误时，先排查写入者和恢复依赖。
3. 遇到 `unsafe backup layout` 时，核对 `home_dir/blobs` 与 `backup_dir/blobs` 的真实路径、目录设备号和 inode，排除软链、绑定挂载及分片重叠。保留两侧对象，先在隔离副本核验恢复点，再恢复独立的目录配置。遇到发布前快照错误时，核对部署目录、台账最新迁移记录、快照及其引用的在线 CAS。不得用同名空库替代缺件，也不要按文件名或年龄手删临时件。
4. 服务在下个 UTC 整点或重启时复核并补做，已有有效快照可供另一档复用。缺少原快照时按实际采集时间落盘。确认告警自动关闭并核对恢复点和 `storage.last_backup_at`。人工确认告警仍会保留待办，手动 `qsuited storage backup` 会刷新当期文件。随后自动维护复核通过时保留其内容和真实采集时间。若另有 `storage_alert`，需在对应的每日维护完成后核对消警。

## 生产发布与升级检查

发布遵循 [Always-Shippable `main` 发布模型](../design/release-model.md)：所有变更先通过 PR 合入 `main`，再由 `scripts/deploy-prod.sh` 执行机械护航发布。

升级或回退前，核对所有共用存储的实例和离线工具。

- 停用不参与[原始响应目录锁](../design/research-contracts-and-market-gc.md#原始响应与日志)的旧写入端与回收端，包括其他实例的抓取进程、旧守护进程和旧 CLI。旧版行情回收可能跨仓删除分片或覆盖新响应。新版本的在线维护和 `qsuited storage gc` 只统计封存的原始响应，后续离线 `qdata gc` 才能核验并回收符合条件的旧代。预留未回收原件、历史 Parquet 和旧 staging 的占用。
- 旧版 CAS 回收可能遗漏仅由发布前快照引用的对象。保留数据库和配套对象的独立副本，避免旧版自动维护或旧版 `storage gc` 清理共用目录。在隔离的恢复副本上用对应配置运行 `qsuited storage check`，核对指纹、模型及行情可读，再恢复使用。SQLite `quick_check` 只验证库内结构。

1. **常规发布**：切换到 `origin/main` 目标提交（工作区干净），直接执行 `./scripts/deploy-prod.sh`。脚本会自动完成：
   - 校验目标提交严格位于 `origin/main` 的 `--first-parent` 主线链上（拒绝分支中间提交），且本地 `HEAD` 与目标提交一致；
   - 通过 `gh` 校验该精确提交的 GitHub Actions `push` CI 已 `completed + success`（应急可使用 `--skip-ci-check`，台账记录 `ci_verified=false`）；
   - 读取生产机 `release-history.jsonl`（首次兼容 `.last_deployed_sha`）并按 `LIVE_SHA..TARGET_SHA` 净差异自适应护航：触及 `Dockerfile`/`.dockerignore`/`deploy/` 自动开启 `--full-image`；触及 SQLite Schema/迁移路径时，在切换前核对运行容器的可写挂载并执行 `qsuited storage backup --config /data/qsuite/qsuited.toml --dest /data/qsuite/backups/pre-release-*.db`。宿主机台账记载 `<compose_dir>/backups/pre-release-*.db`（备份失败立即中止发布、容器不切换）；触及协议/HTTP/CLI 变更时收尾提醒核对 `qworker` `426` 热重连与研究机 CLI 升级。
2. **镜像构建与真冒烟**：在 Linux x86_64 增量构建主镜像与 worker 镜像并推入 `127.0.0.1:5000`；校验不可变版本标签后切换 `latest`、平滑重启 `qsuited`（`stop_grace_period: 330s`）。发后轮询 `/api/health` 严格断言 `status == "ok"` 且 `build_id == "${BUILD_ID}"`：
   - 无迁移默认等待 `120s`，含迁移自动放宽至 `1800s`，并可用 `--health-timeout <secs>` 显式覆盖；
   - 轮询前同步检查容器状态，一旦退出或发生重启立即快失败并打印最近 `80` 行日志；等待超过 `30s` 后每 `30s` 打印日志进度尾部；
   - 通过后更新 `.last_deployed_sha`、向 `/data/qsuite/release-history.jsonl` 追加台账记录并执行 OCI Index 安全双仓库 GC（严禁对私有 `qsuite-registry` 执行 `--delete-untagged`）；
   - 台账记录成功后，自动清理旧的 `pre-release-*.db` 迁移前热备份（默认保留最新 `1` 个，可通过 `DEPLOY_PRE_RELEASE_BACKUP_KEEP` 或 `PRE_RELEASE_BACKUP_KEEP` 覆盖，绝不触碰 `daily/` 与 `weekly/`），并对生产宿主机 Docker 仅按白名单（`127.0.0.1:5000/qsuite` 与 `127.0.0.1:5000/qsuite-worker`）安全解绑历史旧 SHA 镜像（严格保留 `latest`、当前在线版本、台账解析的上一健康版本及对应 12/40/64 位等价 SHA 别名与 Image ID、运行中容器 Image ID、基座镜像与 `registry:2`；`--rollback` 绝不清理）并清理过期 Build Cache（`until=24h`、`--keep-storage 2GB`），随后在本机（DevBox）执行 `cargo install --locked --force --path bins/qsuite` 更新最新 `qsuite` CLI（可用 `--skip-local-cli` 跳过；若本机无 `cargo` 则仅告警跳过）；
   - 发布全过程原子刷新 `/data/qsuite/current_release.json`（支持 `--release-id` 与 `--defer-terminal-stage` 供自动观察接管），Web 控制台可在「维护任务 → 全站配置」右侧「运行状态概览」只读查看当前线上短 SHA/协议版本、进行中阶段与最近发布记录。
3. **常用运维选项**：
   - `--status`：只读查看生产 `/api/health` 版本、台账基线、落后 `origin/main` 的 PR 数、最近 5 条发布记录及是否支持免备份快速回滚；
   - `--commit <sha>`：指定发布 `origin/main` 主线链上的某个历史节点；
   - `--force-redeploy`：版本未变化时强制重新部署；
   - `--skip-local-cli`：部署完成后跳过在本机（DevBox）安装最新 `qsuite` CLI；
   - `--release-id <id>` / `--defer-terminal-stage`：与自动发布观察链路联动，锁定进度文件 ID 并在切流后保持 `cutting_over` 交由 `observer.py` 续写；
   - `--build-only`（唯一允许与 `--allow-dirty` 联用的模式）：仅在本地构建 `linux/amd64` 产物，严禁向生产发布 `-dirty` 镜像；
   - `--rollback`：回滚至 `release-history.jsonl` 记录的上一版不可变双镜像并验活。若当前版本含 Schema 迁移（`has_migration=true`），脚本硬拒绝裸镜像回退，须优先走 `hotfix` PR 向前修复（roll-forward），或在极端故障下停服按台账 `pre_migration_backup` 恢复 `qsuite.db`（清理旧 `-wal`/`-shm`）后再执行 `--rollback --after-db-restore`。
4. **研究机客户端**：发布机（DevBox）会在发版台账落盘后自动更新本机 `qsuite` CLI；其他研究机需单独安装或升级（`cargo install --locked --force --path bins/qsuite`），可通过 `/api/capabilities` 核对服务端 `build_id` 与 `protocol_version`。
