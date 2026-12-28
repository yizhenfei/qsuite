# 阿里云主节点与算力节点部署指南

主节点运行 `qsuited` 和内网镜像库。`qworker` 通过私网领取计算任务。研究机通过 Web 或[远程 CLI](../../README.md#远程研究)访问服务。常规生产构建与发布通过仓库内的 `scripts/deploy-prod.sh` 执行。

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

处于维护窗口或有保留容器时，使用下文的[兼容版维护交接](#兼容版维护交接)。

常规发布遵循 [Always-Shippable `main` 发布模型](../design/release-model.md)：所有变更先通过 PR 合入 `main`，再由 `scripts/deploy-prod.sh` 执行机械护航发布。

1. **常规发布**：切换到 `origin/main` 目标提交（工作区干净），直接执行 `./scripts/deploy-prod.sh`。脚本会自动完成：
   - 校验目标提交严格位于 `origin/main` 的 `--first-parent` 主线链上（拒绝分支中间提交），且本地 `HEAD` 与目标提交一致；
   - 通过 `gh` 校验该精确提交的 GitHub Actions `push` CI 已 `completed + success`（应急可使用 `--skip-ci-check`，台账记录 `ci_verified=false`）；
   - 读取生产机 `release-history.jsonl`（首次兼容 `.last_deployed_sha`）并按 `LIVE_SHA..TARGET_SHA` 净差异自适应护航：触及 `Dockerfile`/`.dockerignore`/`deploy/` 自动开启 `--full-image`；触及 SQLite Schema/迁移路径则在切换容器前强制执行 `qsuited storage backup --dest <backup_dir>/pre-release-*.db`（备份失败立即中止发布、容器不切换）；触及协议/HTTP/CLI 变更时收尾提醒核对 `qworker` `426` 热重连与研究机 CLI 升级。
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

## 兼容版维护交接

这条路径用于原版 B 与兼容版 K 之间的单次交接。K 继续使用 jobs v26、factor v39 和 worker 协议 50。研究队列可有待恢复任务。维护就绪只允许本机核验，只有显式激活后才恢复业务、调度和自动供给。

### 首次停服与创建

1. 执行侧独占发布窗口，隔离业务和 worker 入口，暂停外部任务、旧发布脚本、手工 Compose 和其他写端。旧 B 没有维护保护，在正常退出前仍可能写库、发起调用和扩容。先按发布模型核对目标合并提交和同提交 push CI，保全 B 的完整 CID、镜像 ID、项目、网络、注册表容器、启动时间、重启策略、原配置摘要及数据恢复点。预先完成双镜像校验、拉取、标签和容量准备。
2. 执行侧对固定 B 核准身份，临时关闭自动重启，按原宽限期停服并确认正常退出。B 保持停止。禁止新旧端同时写入。单纯改名会保留 Compose 项目和服务标签，原项目直接执行 `up` 仍可能删除 B。
3. 在现有 Compose 目录使用已核摘要的[本机助手](../../scripts/maintenance-handoff.py)。`H` 是助手绝对路径，`R` 是受控目录下本次独占的新记录路径。下面的变量都来自事先核准的证据。`PIN` 指向已在本机的版本镜像，`K_IMAGE` 和 `B_IMAGE` 使用完整 `sha256:…` 镜像 ID，`K_PROJECT` 是本次独立空项目。`POLICY` 使用停服前记录且与原 Compose 一致的值。

```bash
cd /data/qsuite
python3 "$H" create --record "$R" \
  --old-id "$B_CID" --old-image-id "$B_IMAGE" --old-project "$B_PROJECT" \
  --old-started-at "$B_STARTED_AT" --network "$NETWORK" --registry-id "$REGISTRY_CID" \
  --project "$K_PROJECT" --image "$PIN" --image-id "$K_IMAGE" --build-id "$K_BUILD" \
  --restart "$POLICY" --config-sha256 "$ORIGINAL_SHA256"
```

`create` 独占创建 0600 JSONL，依次写入 `before_prepare`、`armed`、`retained`、`created`。先用固定镜像在无网络的一次性容器中实读依赖并布防，保留 B 并按完整 ID 改名。临时 Compose 覆盖在**创建前**指定 `restart: "no"`、固定镜像和 `QSUITE_LOCAL_CONTROL=1`，复用原有网络。仅执行 `up --no-start --no-deps --no-recreate --no-build --pull never qsuited`，不改 registry，不使用不支持 `--no-deps` 的 `compose create`。原项目的 `compose ps -a` 应只解析到 B，独立项目只解析到 K。需要整目录读写绑定 `/data/qsuite`，拒绝单文件或子路径覆盖挂载。

执行侧独立复核返回的 `new.id`、镜像、双项目、网络 ID、挂载、端口、原配置与临时差异、原 B 正常退出和 registry 身份。目标须为 `created`，启动及结束时间均为 Docker 零值，重启次数为零，策略为 `no`，此时没有进程实例号。`H0` 为 `create` 输出的 `record_sha256`，覆盖记录文件从第一个字节到 `created` 行末 LF 的全部原始字节。归档此前缀，禁止重新排版或剥掉换行。

### 独立放行与启动

```bash
python3 "$H" start --record "$R" --id "$K_CID" --record-sha256 "$H0"
```

独立前台进程用非 PTY 双向管道运行这条命令。保持同一进程的 stdin 和 stdout，诊断单独读 stderr。不要复用传送 `bash -s` 脚本的 stdin。长耗时依赖检查在挑战前完成。助手复核现场后只追加、同步一行 `awaiting_approval`，然后输出一行挑战。

```json
{"id":"<完整 CID>","record_sha256":"<H1>","nonce":"<本次随机值>"}
```

独立核准方重读原始记录，确认前缀逐字节等于已归档内容，后缀恰好为一行含 LF 的 JSON。该行与原末行仅有 `phase` 改为 `awaiting_approval` 和增加 `nonce` 两项差异。`H1` 为整个前缀**加上**这行的 SHA-256。核实时以原始文件为准，两个摘要均不含 stdout 包装。按固定 CID、原记录和本次窗口完成最后核准后，在该进程 stdin 写入一行并刷新。`authorization` 填本次实际放行记录号，使用 1 至 128 位字母、数字、点、下划线或连字符。通用决策号不能替代本次放行。

```json
{"id":"<原样返回>","record_sha256":"<H1>","nonce":"<原样返回>","approved":true,"authorization":"<本次放行记录号>"}
```

从追加落盘后、发送挑战前开始计时，120 秒包含发出挑战、接收完整行和最终只读复核。只接受一行以 LF 结束、至多 4096 字节的 JSON。核准后至按 ID 发出 `docker start` 之间只读复核，不拉取、不重建、不改配置或标签。助手不连接 SSH、不自行批准、不重发启动。

| 终态 | 处置 |
| --- | --- |
| 退出 0，`phase=held` | 已绑定实际 Docker `StartedAt` 和进程 `instance_id`。核对本机只读状态，等待独立激活 |
| 退出 2，`error=halted` | 本次没有发出启动。拒绝、半行超时或 EOF 后停在 `awaiting_approval`，保留现场，不能重用这份挑战 |
| 退出 3，`error=start_unconfirmed`，或断连无完整终态 | 可能已发启动。只读核查记录、固定 CID、实际启动代次和本机状态。即使末行仍是 `awaiting_approval` 也不能推断未启动 |

记录中 `start_sent`、`started`、`held` 分别保全启动回执、实际容器代次和进程实例。任何停点都以最近完整行和实际现场交叉核准。记录已存在、被改写、尾行不完整、容器更换或曾经启动又退出时停止，不重放、不根据缺失信息重建基线。创建中断时按原 B 完整 ID、已记录的保留名和独立项目定位，禁止重新执行破坏性步骤。

### 激活、复原与记账

```bash
python3 "$H" status   --record "$R"
python3 "$H" activate --record "$R" --instance-id "$INSTANCE"
python3 "$H" finish   --record "$R" --instance-id "$INSTANCE"
python3 "$H" verify   --record "$R"
```

逐步执行并检查每次回执。`INSTANCE` 来自本次 `held` 回执。`status` 应为 `held`、`armed=true`，版本、依赖、启动时间及进程解析的配置摘要须与已核记录一致。此时 HTTP 不可用。`activate` 后同实例进入 `active`，仍为 `armed=true`、`restart=no`，再次启动仍会保持。执行侧先核实业务健康、版本、worker 和预期自动供给状态，再允许 `finish`。

`finish` 在维护约束仍生效时恢复原重启策略，复核同一 CID 和启动代次后，显式撤除临时配置并复读原件。`verify` 要求同一进程 `active`、`armed=false`，原策略和完整原配置复原、临时链接消失、容器内业务健康与版本正确。`loaded_sha256` 反映该进程启动时解析的字节，首次仍对应临时文件。临时文件除维护标志及原件元数据注释外逐字节等于原件。下一次普通启动读回原件摘要。

执行侧再核宿主入口、双镜像、B 保留状态和外部隔离解除条件。全部符合后才按原发布流程更新 `.last_deployed_sha` 并追加成功台账，记录 K 的**实发完整合并提交**、短 SHA、build_id、B 的完整前版 SHA、实际 CI 结果和无迁移标识，另存不可变双镜像及本次交接摘要。失败或回执不明不得写成功、轮转、自动清场或进入 CLI 交付。助手本身不写发布台账。首次创建、交接、复原、核验、观察和 CLI 验证全程保留停服的 B。

### 普通重启、退役与下次升级

普通重启后，先按记录中的完整 CID 确认新 `StartedAt`。只允许核验通过的同一容器、原配置、原策略和业务健康的新代次重绑，追加记录且保留原始前缀。旧实例号随即失效。维护中重启和更换容器均不能重绑放行。

```bash
python3 "$H" rebind --record "$R" --started-at "$NEW_STARTED_AT"
python3 "$H" verify --record "$R"
```

仅当 K 稳定、第二次升级已就绪，且已独立批准、归档现场和日志、确认无独有数据或证据，执行侧才能按原始完整 ID 单独退役最初的 B。助手、普通发布和回退均不自动删除 B。退役前必须持续核实 B。退役后 `status`、`verify`、`rebind` 和 `drain` 每次都要附加 `--retirement "$RECEIPT" --retirement-sha256 "$RECEIPT_SHA"`。执行侧独立核准完整归档、原始交接记录、退役回执和前后身份后固定摘要。回执为受控 0600 JSON，含 `action="retired"`、`old_id`、`old_image_id`、`old_project`、`new_id`、`authorization`、`evidence_sha256`。必须同时确认原 ID、保留名和原项目的 qsuited 服务位均为空，原 registry 仍在。缺少回执、摘要不符或不同名称的容器占位都停止。

```bash
python3 "$H" drain --record "$R" --instance-id "$CURRENT_INSTANCE" \
  --retirement "$RECEIPT" --retirement-sha256 "$RECEIPT_SHA"
```

`drain` 先禁止自启，重新布防，关闭新业务和 worker 会话，等待在途工作按原宽限期收尾。以 `stopped`、退出码零和配置复核通过为交接点。后续升级另走受控路径，创建前再次核原项目空位，回到原项目并保留 K 及现场。新目标已接管后，本记录不再用于选择目标。后续有无迁移两路回退均锚定实发 K，涉及迁移时须另核配套的迁移前恢复点。

本版 `deploy-prod.sh`（含强发、手工回退及恢复后切换）和 `rollback.py` 均拒绝维护状态、保留容器、独立项目或不一致的实例。旧脚本副本、离线工具以及直接 Docker 操作不在保护范围内，执行侧须持续独占这些入口。
