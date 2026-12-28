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

## 生产发布与升级检查

发布遵循 [Always-Shippable `main` 发布模型](../design/release-model.md)：所有变更先通过 PR 合入 `main`，再由 `scripts/deploy-prod.sh` 执行机械护航发布。

1. **常规发布**：切换到 `origin/main` 目标提交（工作区干净），直接执行 `./scripts/deploy-prod.sh`。脚本会自动完成：
   - 校验目标提交严格位于 `origin/main` 的 `--first-parent` 主线链上（拒绝分支中间提交），且本地 `HEAD` 与目标提交一致；
   - 通过 `gh` 校验该精确提交的 GitHub Actions `push` CI 已 `completed + success`（应急可使用 `--skip-ci-check`，台账记录 `ci_verified=false`）；
   - 读取生产机 `release-history.jsonl`（首次兼容 `.last_deployed_sha`）并按 `LIVE_SHA..TARGET_SHA` 净差异自适应护航：触及 `Dockerfile`/`.dockerignore`/`deploy/` 自动开启 `--full-image`；触及 SQLite 迁移路径则在改动 `latest` 前强制执行并验证[旧版双恢复点](../design/release-model.md)（失败即停，保留同名文件）；触及协议/HTTP/CLI 变更时收尾提醒核对 `qworker` `426` 热重连与研究机 CLI 升级。
   - 发布机与主机使用 Python 3.11 及以上版本。主机的 `<compose_dir>` 须与容器内 `/data/qsuite` 对应到同一读写目录。旧服务停运、实际打开的库不符或版本无法确认时，先查明原因并恢复旧版本的可核验状态。只有没有基线且确认空库的首次部署可以跳过基线验证。
   - 旧版 `--dest` 只输出单库。预先固定旧镜像、配置、行情和全部 CAS，检查各卷峰值和保留名额。保留新旧各一个最终点时设置已有的 `DEPLOY_PRE_RELEASE_BACKUP_KEEP` 至少为 2，其他同名模式文件也占用名额。预备点 `migration-<attempt>.db` 独立保留。核对既有轮转锁、实例锁、行情锁及其可读性。
   - 迁移及迁移回退须在 Linux 发布机指定 `QSUITE_MIGRATION_GATE` 为本地受控可执行程序的规范绝对路径。发布进程固定属主、设备、inode、变更时刻和内容摘要，专属进程每次只处理一行 JSON。按下表通过独立通道核实现场，禁止把请求当作证据。仅允许 stdout 返回原 stage、一个空格、原 nonce 和换行。任何异常、错配、超时（每次 3600 秒）或额外输出均拒绝。受控程序须限制远端采集时间，子进程留在本进程组内。原始回执、配置明文和密钥留在受控边界。
   - 运行前隔离竞争发布、外部入口、共享写端、回收和自动拉起。通过预置镜像、提前验证稳定依赖缩短停机窗口，仓内仍复核实际库与依赖。允许 B 正常收尾写入，无须排空任务。隔离持续至新端验活并完成交接，恢复接流后仍须保护恢复点和依赖。回退须重新隔离，重新核准最终点之后的每项变更和外部副作用。

   | 操作 | 阶段 | 必须独立核实 |
   | --- | --- | --- |
   | deploy | before_stop | 预备点、B 身份、隔离、空间和正常停服条件 |
   | deploy | after_stop | 同一预备点、B 正常退出与锁释放，首次离线开库前保全原主库、WAL、SHM 身份、存在性、摘要和原 SHM 内容 |
   | deploy | before_start | 同次最终点、两份独立摘要和全部恢复依赖，先授权登记及切换，再单独核准启动 |
   | rollback | before_stop | 仅最终点，核 C、重新隔离、可恢复性和无增量 |
   | rollback | before_restore | C 正常退出、原三件保全、无增量和无未明副作用 |
   | rollback | before_start | 真实还库、停 C 时的清单及改名留证、B 的恢复依赖，分两次核准切换和启动 |

   **启动检查**适用于新迁移、继承迁移的同版本重发、两条回退及手工还库接管。两次请求使用相同的 `action`、`operation_id` 和 `snapshot_id`，各有独立随机值。只有受控门禁子进程收到当前阶段的环境值。门禁须按下表记录和核验顺序，拒绝跳步、重复、过期和错轮。

   | `QSUITE_MIGRATION_START_PHASE` | 核实内容 | 允许动作 |
   | --- | --- | --- |
   | `pre_switch` | 无 `QSUITE_MIGRATION_PULL_RECEIPT`，记录本次请求的 `nonce`，独立核实恢复依赖与隔离 | 切换标签、拉取指定镜像、复验依赖 |
   | `pre_up` | 核实拉取回执，重新取各卷挂载、占用、可用空间和隔离证据 | 只读复核后启动本轮目标 |

   远程拉取及依赖复验完成并正常退出后，发布机核对完整回执。末次门禁的 `QSUITE_MIGRATION_PULL_RECEIPT` 必须为 `QSUITE_CHECKED:<首次 nonce>:<启动目标完整 SHA>`，无换行。正向取 `target_sha`，回退取 `prev_sha`。首次随机值为 32 位小写十六进制。门禁按当前请求的新 `nonce` 应答，首次答复不可重用。各卷样本缺失、过期、挂载变化、任一卷不足或隔离失效均拒绝。脚本仅能实测库卷，外部留证、行情、CAS 和镜像各卷须由门禁独立检查。无法执行该检查时中止。启动授权不解除隔离，保持至目标实例实读并显式恢复。

   `release_id`、`attempt` 标识原发布和随机尝试号，`action`、`operation_id`、`stage`、`nonce` 绑定方向、当前发布或事故、阶段与单次请求。`source` 是原 B 实例，`instance` 是本次停服对象。其余固定字段包括完整源和目标 SHA、快照角色、文件身份及摘要、起止时刻、库版本、配置、行情和对象集合摘要。最终点通过 `preparation_id` 和 `preparation_sha256` 关联预备点。`snapshot_id` 为 [固定字段](../../scripts/migration_gate.py)按键排序的紧凑 ASCII JSON 的 SHA-256。

2. **镜像构建与真冒烟**：在 Linux x86_64 增量构建主镜像与 worker 镜像并推入 `127.0.0.1:5000`；校验不可变版本标签后切换 `latest`、平滑重启 `qsuited`（`stop_grace_period: 330s`）。发后轮询 `/api/health` 严格断言 `status == "ok"` 且 `build_id == "${BUILD_ID}"`：
   - 无迁移默认等待 `120s`，含迁移自动放宽至 `1800s`，并可用 `--health-timeout <secs>` 显式覆盖；
   - 轮询前同步检查容器状态，一旦退出或发生重启立即快失败并打印最近 `80` 行日志；等待超过 `30s` 后每 `30s` 打印日志进度尾部；
   - 通过后更新 `.last_deployed_sha`、向 `/data/qsuite/release-history.jsonl` 追加台账记录并执行 OCI Index 安全双仓库 GC（严禁对私有 `qsuite-registry` 执行 `--delete-untagged`）；
   - 台账记录成功后，自动清理旧的 `pre-release-*.db` 迁移前热备份（默认保留最新 `1` 个，可通过 `DEPLOY_PRE_RELEASE_BACKUP_KEEP` 或 `PRE_RELEASE_BACKUP_KEEP` 覆盖，绝不触碰 `daily/` 与 `weekly/`），并对生产宿主机 Docker 仅按白名单（`127.0.0.1:5000/qsuite` 与 `127.0.0.1:5000/qsuite-worker`）安全解绑历史旧 SHA 镜像（严格保留 `latest`、当前在线版本、台账解析的上一健康版本及对应 12/40/64 位等价 SHA 别名与 Image ID、运行中容器 Image ID、基座镜像与 `registry:2`；`--rollback` 绝不清理）并清理过期 Build Cache（`until=24h`、`--keep-storage 2GB`），随后在本机（DevBox）执行 `cargo install --locked --force --path bins/qsuite` 更新最新 `qsuite` CLI（可用 `--skip-local-cli` 跳过；若本机无 `cargo` 则仅告警跳过）；
   - 发布全过程原子刷新 `/data/qsuite/current_release.json`（支持 `--release-id` 与 `--defer-terminal-stage` 供自动观察接管），Web 控制台可在「维护任务 → 全站配置」右侧「运行状态概览」只读查看当前线上短 SHA/协议版本、进行中阶段与最近发布记录。
3. **常用运维选项**：
   - `--status`：只读查看生产 `/api/health` 版本、台账基线、落后 `origin/main` 的 PR 数、最近 5 条发布记录及是否支持免备份快速回滚；
   - `--commit <sha>`：指定发布 `origin/main` 主线链上的某个历史节点；
   - `--force-redeploy` 在版本未变化时重新部署。须有完整成功台账，迁移状态未解除或不清时禁止使用。重发核对原配置和实际运行实例，拉取后再验。
   - `--skip-local-cli`：部署完成后跳过在本机（DevBox）安装最新 `qsuite` CLI；
   - `--release-id <id>` / `--defer-terminal-stage`：与自动发布观察链路联动，锁定进度文件 ID 并在切流后保持 `cutting_over` 交由 `observer.py` 续写；
   - `--build-only`（唯一允许与 `--allow-dirty` 联用的模式）：仅在本地构建 `linux/amd64` 产物，严禁向生产发布 `-dirty` 镜像；
   - `--rollback` 仅允许无迁移的常规镜像回退。迁移故障优先前向修复。需要回档时按[双路径规程](../design/auto-release-and-cli-distribution.md)锁定实际旧版，保全主库和 WAL、SHM 后核对增量。缺证或有增量时禁止覆盖或启动。
4. **研究机客户端**：发布机（DevBox）会在发版台账落盘后自动更新本机 `qsuite` CLI；其他研究机需单独安装或升级（`cargo install --locked --force --path bins/qsuite`），可通过 `/api/capabilities` 核对服务端 `build_id` 与 `protocol_version`。
