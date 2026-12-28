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
3. 在现有 Compose 目录使用已核摘要的[本机助手](../../scripts/maintenance-handoff.py)。`H` 是助手绝对路径，`R` 是受控目录下本次独占的新记录路径。先保全停稳后的文件集，**在任何离线 SQLite 连接之前**读取原始文件并固定回执。下面的 `SNAP` 为本次新建的受控文件。

```bash
cd /data/qsuite
(umask 077 && set -C && python3 "$H" snapshot > "$SNAP")
```

核对退出码和完整回执，连同 B 的身份、退出和保全证据独立归档。将其中的 `database_sha256` 固定为 `DB_SHA`。该值覆盖 `database` 对象按键排序的紧凑 UTF-8 JSON 字节，不含换行。`files` 保留 `db/qsuite.db`、`-wal`、`-shm` 的存在性、设备、inode、属主、权限和长度，以及主库和 WAL 的纳秒修改时间、主库的状态变化时间。`main_sha256` 和 `wal_sha256` 对应各自原始字节。旁文件原本均不存在时使用 `null`。仅有一个旁文件、路径替换、额外硬链接或原证据丢失时停止。禁止从受损目录补做一份新基线。

确认 `PIN` 指向本机版本镜像，`K_IMAGE` 和 `B_IMAGE` 使用完整 `sha256:…` 镜像 ID，`K_PROJECT` 是本次独立空项目。`POLICY` 使用停服前记录且与原 Compose 一致的值。

```bash
python3 "$H" create --record "$R" \
  --old-id "$B_CID" --old-image-id "$B_IMAGE" --old-project "$B_PROJECT" \
  --old-started-at "$B_STARTED_AT" --network "$NETWORK" --registry-id "$REGISTRY_CID" \
  --project "$K_PROJECT" --image "$PIN" --image-id "$K_IMAGE" --build-id "$K_BUILD" \
  --restart "$POLICY" --config-sha256 "$ORIGINAL_SHA256" --database-sha256 "$DB_SHA"
```

`create` 将 `database_sha256` 写入 `before_prepare`，把同一值传给离线的 `qsuited --config /data/qsuite/qsuited.toml maintenance prepare --build-id "$K_BUILD" --database-sha256 "$DB_SHA"`。程序独占实例锁，复算并匹配原摘要后才实读 SQLite。把 `probe.seal` 对照原回执。它还记录本次读后的 WAL 状态变化时间和 SHM 摘要。SHM 首次读时允许重建映射，之后摘要排除 SQLite 的五个可变读标记（字节偏移 100 至 119）。root 只读连接可能对 WAL 执行同属主的 `fchown`。助手在挑战前遇到仅状态变化时间不同的 WAL 会先复核内容，挑战期间再变即停止。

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

逐步执行并检查每次回执。`INSTANCE` 来自本次 `held` 回执。`status` 应为 `held`、`armed=true`，版本、依赖、启动时间、`database_sha256` 及进程解析的配置摘要须与已核记录一致。此时 HTTP 不可用。主库即使版本正确也可能缺少停服收尾时仅在 WAL 中的请求和计量。任何差异都要保全三件原文件，禁止移除旁文件后尝试启动。

1. `activate` 请求一次性凭据前由维护进程完整复核主库和 WAL。签发前的长读允许 3600 秒，助手给这次 `docker exec` 3610 秒。随后凭据有效 60 秒，助手按回执期限和本地单调时钟限时，服务端在重查状态后再次核时。助手同步写入 `activate_intent` 后发令。进程在只读检查前后、绑定端口前、鉴权后进入 `JobManager::new` 前核配置及文件状态。最后一次检查与 SQLite 按路径打开文件之间没有原子锁定外部写端的能力。执行侧须持续独占文件和启动入口，禁止并发改写、替换、检查点操作或手工启动。
2. 同一实例 `active` 且业务健康后才记 `active`，仍为 `armed=true`、`restart=no`。执行侧核实业务、版本、worker 和预期自动供给状态后再允许 `finish`。激活后的写入会使初始文件集过期，中断时禁止拿旧摘要重新放行。
3. `finish` 保持 `restart=no`，先同步写入 `finish_intent`。进程将原件移回原路径，同步目录并复读。助手核原文件身份、权限、摘要、临时链接消失、同一 CID 和启动代次、实例号、`armed=false` 与业务健康，再同步写入 `configuration_restored`。只有完成这些检查后才记录 `restart_intent`，按固定 CID 恢复原策略并复核同代、实际策略和健康，记为 `finished`。原值已为 `no` 时省略策略更新。
4. `verify` 独立复验同一进程和业务状态。`loaded_sha256` 反映启动时解析的字节，首次仍对应临时文件。临时文件只在原件前加维护标志、原件身份注释和 `# database <紧凑的 seal JSON>`。下次普通启动加载原件摘要。

执行侧再核宿主入口、双镜像、B 保留状态和外部隔离解除条件。全部符合后才按原发布流程更新 `.last_deployed_sha` 并追加成功台账，记录 K 的**实发完整合并提交**、短 SHA、build_id、B 的完整前版 SHA、实际 CI 结果和无迁移标识，另存不可变双镜像及本次交接摘要。失败或回执不明不得写成功、轮转、自动清场或进入 CLI 交付。助手本身不写发布台账。首次创建、交接、复原、核验、观察和 CLI 验证全程保留停服的 B。

### 中断与只读查证

普通控制命令读取回包限时 20 秒，助手默认 `docker exec` 限时 30 秒。发出操作后，客户端超时、断连或进程退出都可能发生在服务端已生效之后。退出 3 的 `activate_unconfirmed`、`finish_unconfirmed`、`restart_unconfirmed`、`drain_unconfirmed`、缺失终态、记录中断或非预期换代均须保全现场并继续隔离。禁重发、重绑、补记成功或自动回退。配置已复原也可能尚未同步目录，策略更新丢失回执时 Docker 可能已经恢复自动重启。

```bash
python3 "$H" inspect --record "$R" --id "$K_CID" --record-sha256 "$H0"
```

只读查证用已固定的完整记录前缀和 CID 定位，核对 `observation_only`、`complete`、`last_phase`、已记录代次和实例号、`observed_container`、`observed_config`、`observed_status`。尾行不完整时仅使用完整行。控制套接字不可用时状态可为 `null`，末行或空状态均不能推断操作未执行。该命令不改记录，不授权继续。

### 普通重启、退役与下次升级

普通重启后，先按记录中的完整 CID 确认新 `StartedAt`。只允许核验通过的同一容器、原配置、原策略和业务健康的新代次重绑，追加记录且保留原始前缀。旧实例号随即失效。维护中重启和更换容器均不能重绑放行。

```bash
python3 "$H" rebind --record "$R" --started-at "$NEW_STARTED_AT"
python3 "$H" verify --record "$R"
```

仅当 K 稳定、第二次升级已就绪，且已独立批准、归档现场和日志、确认无独有数据或证据，执行侧才能按原始完整 ID 单独退役最初的 B。助手、普通发布和回退均不自动删除 B。退役前必须持续核实 B。退役后 `status`、`inspect`、`verify`、`rebind` 和 `drain` 每次都要附加 `--retirement "$RECEIPT" --retirement-sha256 "$RECEIPT_SHA"`。执行侧独立核准完整归档、原始交接记录、退役回执和前后身份后固定摘要。回执为受控 0600 JSON，含 `action="retired"`、`old_id`、`old_image_id`、`old_project`、`new_id`、`authorization`、`evidence_sha256`。必须同时确认原 ID、保留名和原项目的 qsuited 服务位均为空，原 registry 仍在。缺少回执、摘要不符或不同名称的容器占位都停止。

```bash
python3 "$H" drain --record "$R" --instance-id "$CURRENT_INSTANCE" \
  --retirement "$RECEIPT" --retirement-sha256 "$RECEIPT_SHA"
```

`drain` 先禁自启，再记录 `drain_intent`、重新布防、关闭新业务和 worker 会话，等待在途工作按原宽限期收尾。此时配置包含 `# database null`，禁止直接重启接单。停稳并核实退出码零、原代次和临时配置后，助手在再次离线开库前采集 `stopped_database`，与 `stopped` 一起落盘。独立保全并核准这份新证据。在原盘重启 K 时，先用新值执行离线 `maintenance prepare`，未经准备的启动会失败。迁移、恢复或换盘后的目标需另行核准相应文件集，禁止沿用过期身份或仅凭目录现状补证。

后续升级另走受控路径，创建前再次核原项目空位，回到原项目并保留 K 及现场。新目标已接管后，本记录不再用于选择目标。后续有无迁移两路回退均锚定实发 K，涉及迁移时须另核配套的迁移前恢复点。

### 相关入口清单

| 入口 | 窗口内的约束 |
| --- | --- |
| 直接启动、容器首次启动、重启与重建 | 读取同一挂载目录。临时配置缺证或文件集不符时禁止业务启动，普通配置复原后须由执行侧阻止未授权启动 |
| 本机 `maintenance prepare/status/activate/finish/drain` 与助手 | 共享进程内核验。直接命令不替代跨容器身份、审批、策略和持久回执检查，交接期间只能由已核助手控制 |
| HTTP、worker 领取与上报、后台恢复和自动供给 | 维护就绪时没有业务入口。激活后可能已写入，外部入口继续隔离至独立复核完成 |
| `deploy-prod.sh` 普通与强制发布、手工回退、恢复后切换，`rollback.py` 两路回退 | 保留容器、维护、独立项目或实例不符时拒绝 |
| `storage check/backup/gc`、直接 SQLite、恢复工具、旧脚本、手工 Docker 和宿主机保活 | 执行侧独占。含只读工具在内都不得先于首次取证开库。GC 写路径另有实例锁和维护检查 |
