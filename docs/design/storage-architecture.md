# QSuite 常驻服务数据库与文件存储正式架构设计

本文档定义 QSuite 从离线命令行工具演进为 7×24 常驻后台服务（`qsuited`）后的正式数据库治理规范、分层文件存储布局、统一配置与路径解析机制、在线热备份与全自动运维清理体系，以及存量环境的一次性迁移方案。

## 设计状态与变更约定

本文档作为 QSuite 存储治理的正式实施基线（在 `feat/storage-hardening` 单库收口基础上，经 `refactor/storage-convergence` 完成文件分层收敛、统一 `blobs/` CAS 与无路径数据库契约演进）。后续若需调整目录结构、迁移表契约、备份/GC 策略或配置字段，应先更新本文档并与用户确认后再修改代码。

---

## 1. 设计目标、核心原则与架构取舍依据（Design Rationale）

QSuite 常驻服务（`qsuited`）的持久化存储围绕 **冷热分离、跨平台自包含与零孤立堆积** 进行治理，严格遵循以下 6 条核心原则：

1. **四层正交存储形态（消除混杂目录与职责重叠）**：
   - **不可变列式行情快照（`market/`）**：日线行情、复权、指数、行业等继续使用 **Parquet + `manifest.json`**（内容寻址、零浮点定点、离线可复现）；
   - **跨平台事务型结构化真源（`db/qsuite.db`）**：所有可变业务状态、课题与因子谱系、挖掘任务 `config_toml` 配置快照、策略构建冻结源码 `source_code`、回测账本及后台维护游标统一收口至唯一 SQLite 数据库，**库内严禁持久化任何宿主机磁盘路径列**；
   - **跨平台不可变大对象 CAS（`blobs/<2-hex>/<64-hex>`）**：LightGBM 多折 `zstd` 压缩模型包、未来 GRU / 深度时序模型权重，以及 `factor_fingerprints` 截面秩指纹压缩载荷统一按内容 SHA-256 寻址落盘，数据库仅记录轻量元数据与 `sha256` 指针；
   - **纯运行期可丢弃层（`logs/` 与 `cache/`）**：流式任务运行日志归入 `logs/tasks/<task_id>/`；平台与 SDK ABI 相关的策略动态库（`.so`/`.dylib`）、Cargo 编译缓存与本机 `qworker` 临时配置统一归入 `cache/`，支持随时整目录清空零数据丢失。
2. **关键边界取舍的设计依据（Design Rationale）**：
   - **为何模型权重与因子指纹走 `blobs/` CAS 而非塞入 SQLite BLOB**：
     - 单折 LightGBM 文本模型压缩后仅数十 KB，但量化时序神经网络（如 2~3 层 GRU，`hidden=128~256`）在“8~20 滚动折 × 3~5 随机种子集成”下，单个组合因子的稠密浮点权重可达 **10 MB ~ 120+ MB**（且 `fp32` 尾数熵高，`zstd` 压缩率不足 15%），多轮实验累计达数 GB 至数十 GB；
     - 同样地，全库数万条表达式因子的 `factor_fingerprints` 64 截面 `i8` 压缩指纹（单条约 80~200 KB）累计亦可达数 GB。若继续以内联 `BLOB` 留在 `qsuite.db` 中，不仅污染 SQLite 页缓存，更会导致每晚 `VACUUM INTO` 热备全量重写数 GB 静态载荷，11 份日/周保留备份造成 **11 倍磁盘与 I/O 放大**；
     - 统一剥离至不可变 `blobs/` CAS 后，`qsuite.db` 仅保留轻量结构化元数据与 `blob_sha256` 指针，体积骤降至数十 MB 级；热备通过硬链接/增量去重同步至 `backups/blobs/`（同文件内容跨所有历史备份仅占 1 份物理块，且增量同步对同 inode/同长度已存在对象走快速路径跳过重复哈希），既实现恢复备份即刻温热免重算，又彻底消除多副本空间放大，并为 `qworker` 远程节点按 `sha256` 做本地 CAS 复用预留一致契约。
   - **为何挖掘 `config_toml` 与维护状态必须进 SQLite 且禁止库内写绝对路径**：`qsuited` 已在进程内直接调度 `MineOrchestrator`，不足 1 KB 的无密钥 `config_toml` 若散落在磁盘并由库内保存绝对路径，既导致仅恢复 `qsuite.db` 后丢失任务配置，又会在 `init-dev-home.sh` 热备生产库拉起开发沙盒时因库内残留生产绝对路径引发跨目录串写风险。一切任务日志路径一律在运行期由 `(StorageLayout, task_id)` 确定性派生。
   - **为何策略动态库（`.so`/`.dylib`）归入 `cache/strategies/` 而非 `blobs/`**：不同于跨平台通用的模型权重，`.so`（Linux ELF）与 `.dylib`（macOS Mach-O）强绑定宿主 OS、CPU 架构及当前二进制的 `(ABI_VERSION, LAYOUT_HASH)`，且 Rust `cargo build` 非逐字节可复现构建。而 `strategy_builds.source_code` 已完整保存在 `qsuite.db` 中，生产容器与开发机均内置离线工具链与嵌入式 `qsuite-strategy-sdk`（增量构建仅需 0.5~1 秒）。将 `strategy_builds` 版本锚点解耦为纯跨平台 `source_sha256`，并将动态库置于 `cache/strategies/abi-v<ABI>-<HASH>-<OS>-<ARCH>/<source_sha256>.<ext>` 按需透明补编，可保证 **Linux 生产备份恢复至 macOS 沙盒、QSuite 升级 SDK ABI 或清空 `cache/` 时零人工干预、不污染 `build_seq`**。
3. **生产级单库 SQLite，极简运维**：
   - 单机控制面阶段将全部结构化表收口到 `<home_dir>/db/qsuite.db`，通过命名空间化 `schema_migrations` 隔离各模块演进，不再在 `db/` 目录旁挂 `.json` 隐藏状态文件。
3. **无历史包袱，单一配置入口零隐式默认**：
   - 彻底废弃旧版环境变量（`QSUITE_DATA_ROOT`、`QSUITE_DB`、`QSUITE_HOME`）、旧版 CLI 参数（`--data-root`、`--db`、`--state-dir`、`--home`）与旧版 `[paths]` 别名；
   - 全系统仅认唯一配置入口（`--config` / `QSUITE_CONFIG` 及标准配置查找链），**不设任何隐式默认数据路径**，找不到有效配置或 `[paths].home_dir` 时直接报错退出，绝不静默在当前目录或主目录创建文件。
4. **最硬权限边界的密钥管理**：
   - **禁止 Web 端修改任何 API Key**，所有密钥统一只在 `0600` 权限的 `qsuited.toml` 中手工配置；
   - Web 控制台仅只读展示配置脱敏状态，确保 `db/qsuite.db` 与所有数据库备份天然不含明文密钥。
5. **全自动无人值守运维与清理**：
   - 关键文件一律原子落盘；进程级文件锁防止双开；后台低峰期全自动执行 WAL 截断、在线一致性热备与轮转、完整性巡检、磁盘水位巡检、任务日志压缩清理与孤立 Parquet 快照 GC。
6. **告警收口至站内控制面**：
   - 本期所有存储与运维异常统一汇入站内维护事件流（`maintenance_events`）、`GET /api/status` 与 `tracing` 结构化日志；外部主动推送留待后续按需扩展，代码层预留清晰事件边界。

---

## 2. 共享基础设施：`crates/qsuite-storage`

为避免将文件系统原语、SQLite 连接工厂与迁移框架散落到各个业务 crate，或污染 `qsuite-core` 的纯领域模型，新增轻量公共库 **`crates/qsuite-storage`**（`unsafe_code = "forbid"`），由 `qsuite-store`、`qsuite-factor-store`、`qsuite-backtest-store`、`qsuite-jobs` 及各可执行程序共同依赖。

| 模块 | 核心职责 |
| --- | --- |
| `layout` | 定义 `StorageLayout` 收敛目录结构（`db/`、`blobs/`、`market/`、`logs/`、`cache/`、`backups/`）、从 `home_dir` 确定性派生各子路径与权限初始化。 |
| `blobs` | 统一内容寻址不可变对象存储（`<blobs_dir>/<2-hex>/<64-hex>`）：SHA-256 校验读写、原子落盘、跨目录硬链接/复制增量同步与基于存活引用集的孤立对象 GC。 |
| `config` | 统一配置发现与优先级解析（`CLI > 环境变量 > 配置文件`，无隐式默认），供 `qsuited` 与各 CLI 共用。 |
| `fs` | 崩溃安全的原子文件写入（`atomic_write_bytes` / `atomic_write_file`）、安全目录创建、进程独占文件锁（`InstanceLock`）与磁盘可用空间查询。 |
| `sqlite` | 统一 SQLite 打开参数与 PRAGMA 基线、进程内共享读写连接池 `SqlitePool`（单条 `Mutex<Connection>` 常驻写连接 + 池化只读 WAL 连接）、命名空间化 `schema_migrations` 迁移引擎、在线热备（`VACUUM INTO`）与自维护原语（`wal_checkpoint` / `optimize` / `quick_check`）。 |

---

## 3. 标准文件存储目录布局

### 3.1 逻辑分层与生产部署约定

严格区分**配置（Config）**、**持久化数据根（`home_dir`）**、**日志（`log_dir`）**与**缓存（`cache_dir`）**：

| 逻辑类别 | Linux 生产推荐 | 未单独配置时的派生位置 | 权限基线 | 备份策略 |
| --- | --- | --- | --- | --- |
| 配置文件（`config`） | `/etc/qsuite/qsuited.toml` | 由 `--config` / `QSUITE_CONFIG` 指定 | 目录 `0750`，文件 `0600` | 手工/配置管理备份（含密钥） |
| 数据与状态根（`home_dir`） | `/var/lib/qsuite` | 必须显式提供，无隐式默认 | 目录 `0750` / `0700` | `db/qsuite.db` 热备 + `blobs/` 增量去重同步 |
| 日志目录（`log_dir`） | `/var/log/qsuite`（可选） | `<home_dir>/logs`（未显式配置时守护进程自身日志仅走 `stderr`） | 目录 `0750` | 不备份，统一滚动、压缩与保留期清理 |
| 缓存与派生构建（`cache_dir`） | `/var/cache/qsuite` | `<home_dir>/cache` | 目录 `0750` | 不备份，可随时整目录清空自动重建 |
| 备份目录（`backup_dir`） | `/var/lib/qsuite/backups`（或独立盘） | `<home_dir>/backups` | 目录 `0700` | 独立归档/异地同步目标（自包含 `db + blobs`） |

### 3.2 `home_dir` 内部标准目录树

废除原先职责混杂的 `jobs/` 与 `artifacts/{factors,backtests,models,strategies}` 目录树，统一收敛如下：

```text
<home_dir>/                                 # 例如 /var/lib/qsuite
├── qsuited.lock                            # 独占进程文件锁（flock），记录 PID 与启动时间
├── auth_session.key                        # 自动生成的会话签名密钥（仅启用 [auth] 且未配 session_secret 时存在）
├── db/
│   └── qsuite.db                           # 唯一 SQLite 数据库（全部业务表、jobs.config_toml、strategy_builds.source_code、维护游标）
├── blobs/                                  # 跨平台不可变内容寻址对象库（模型权重与因子指纹 CAS）
│   └── <sha256前2位>/
│       └── <64位小写sha256>                # LightGBM/深度学习模型包与 factor_fingerprints 压缩指纹（零后缀、写后不可变）
├── market/                                 # 不可变 Parquet 行情快照根目录
│   ├── manifest.json                       # 原子切换的当前生效快照清单
│   ├── manifest.history/                   # 最近 N 份历史 manifest 留档，用于回滚与 GC 引用追踪
│   ├── patches/                            # 人工复核补丁文件
│   └── data/<dataset>/*.parquet            # 内容寻址的不可变 Parquet 文件
├── logs/                                   # 运行期可丢弃日志（可通过 [paths].log_dir 重定向）
│   ├── tasks/<task_id>/                    # 按统一 task_id 隔离流式任务日志（涵盖挖掘与策略回测，首次写入按需建目录）
│   │   ├── run.log                         # 当前活跃日志（终态后压缩为 run.log.gz）
│   │   └── run.log.1.gz                    # 达到 job_log_max_bytes 时的滚动压缩分片
│   └── qsuited.log.YYYY-MM-DD[.gz]         # 【仅显式配置 [paths].log_dir 时落盘】守护进程按日日志（未配置时默认只走 stderr）
├── cache/                                  # 100% 可丢弃与可透明重建的运行/构建缓存（可通过 [paths].cache_dir 重定向）
│   ├── local-qworker.toml                  # 本机 qworker 子进程临时启动配置（退出自动清理）
│   ├── strategies/                         # 按平台与 SDK ABI 隔离的策略动态库缓存（缺失时由库内 source_code 自动透明补编）
│   │   └── abi-v<ABI>-<HASH>-<OS>-<ARCH>/
│   │       └── <source_sha256>.<so|dylib>
│   └── strategy-build/                     # 内嵌 SDK 物化目录与共享 Cargo release 编译缓存
└── backups/                                # 默认热备目录（可通过 [paths].backup_dir 重定向至独立磁盘）
    ├── .backup.lock
    ├── daily/
    │   └── qsuite-2026-12-19.db
    ├── weekly/
    │   └── qsuite-2026-W51.db
    └── blobs/                              # 被当前保留的所有日/周备份库引用的 CAS 对象硬链接/增量镜像
        └── <sha256前2位>/<64位小写sha256>
```

### 3.3 文件写入与并发安全硬规范

1. **崩溃安全原子写入**：
   - 所有配置快照、`manifest.json`、策略元数据清单以及热备文件落盘，统一使用 `qsuite_storage::fs::atomic_write_*`：
     1. 在**目标文件同一目录下**创建唯一临时文件（`.tmp.<name>.<pid>.<nonce>`），确保与目标位于同一挂载文件系统；
     2. 写入完整内容并调用 `file.sync_all()` 刷盘；
     3. 调用 `std::fs::rename(tmp, target)` 执行 POSIX 原子替换；
     4. 对父目录执行 `sync_all()`（Unix 平台）确保目录项持久化；
     5. 任意步骤失败时自动清理临时文件，绝不破坏既有目标文件。
2. **进程防双开文件锁（`InstanceLock`）**：
   - `qsuited` 启动阶段在打开数据库和拉起调度器之前，先对 `<home_dir>/qsuited.lock` 获取非阻塞独占文件锁（Unix `flock(LOCK_EX | LOCK_NB)`）；
   - 获取成功后写入 JSON 元信息（`pid`、`started_at`、`version`、`bind`）；
   - 若锁已被占用，立即报错并输出当前持有者的 PID 信息后退出，杜绝两个常驻实例同时操作同一数据目录。
3. **权限隔离**：
   - `qsuited` 启动时检查配置文件权限，若 Unix 权限对 group/other 可读（`mode & 0o077 != 0`），记录显著警告日志；
   - `systemd` / `launchd` 模板保持 `UMask=0077`，确保运行期新建的数据库、日志与备份文件默认仅服务用户可读写。

---

## 4. 统一路径解析与配置文件规范

### 4.1 统一配置查找顺序（唯一入口，零隐式默认）

所有二进制程序（`qsuited`、`qdata`、`qfactor`、`qbacktest`）统一只认**配置文件**作为唯一环境入口，彻底移除 `--home`、`QSUITE_HOME` 及所有旧参数/旧环境变量；所有二进制行为 100% 一致，无任何编译期差异：

1. **CLI 显式参数**：`--config <PATH>`（文件不存在直接报错）
2. **环境变量**：`QSUITE_CONFIG`（文件不存在直接报错）
3. **当前工作目录**：`./qsuited.toml`（已加入 `.gitignore`，供开发 worktree 放置独立沙盒配置）
4. **用户级配置**：`~/.config/qsuite/qsuited.toml`
5. **系统级配置**：`/etc/qsuite/qsuited.toml`（Linux）或 `/usr/local/etc/qsuite/qsuited.toml`（macOS）

- **缺失即报错（Fail-Fast）**：若上述链路均未找到配置文件，或配置文件未填写 `[paths].home_dir`，程序直接返回清晰的错误提示并退出，**绝不静默回退到 `./data` 或用户主目录**。
- **子进程传递统一**：`qsuited` 拉起 `qfactor` / `qdata` / `qbacktest` 时统一透传 `--config <config_path>`，使子进程天然继承完整的 `home_dir`、`market_dir`、`market_read_only` 与 `[storage]` 参数。
- **本机生产与开发隔离约定**：本机常驻生产服务可将配置命名为非默认名（如 `~/.config/qsuite/prod.toml`）并由 `launchd` / `systemd` 通过 `--config` 显式传入，不占用默认的 `~/.config/qsuite/qsuited.toml`；由此任何未创建 `./qsuited.toml` 的开发分支执行命令时都会直接报错退出，从机制上杜绝误连生产库。

### 4.2 正式 `qsuited.toml` 配置规范（单一信源）

采用严格 `deny_unknown_fields` 校验，不包含任何旧版 `[paths]` 兼容别名：

```toml
[server]
bind = "127.0.0.1:7878"
web_dir = "/usr/local/share/qsuite/web/dist"

[paths]
# 必填：持久化数据根目录（db/qsuite.db、artifacts/、jobs/ 及默认 market/ 全部由此派生）
home_dir = "/var/lib/qsuite"
# 可选：未配置时分别派生为 <home_dir>/market、<home_dir>/logs、<home_dir>/cache、<home_dir>/backups
# market_dir = "/var/lib/qsuite/market"
# market_read_only = false           # 设为 true 时禁止 qdata 写入与后台 Parquet GC（适用于开发沙盒只读共享行情）
log_dir = "/var/log/qsuite"
cache_dir = "/var/cache/qsuite"
# backup_dir = "/mnt/backup/qsuite"

[binaries]
qfactor = "/usr/local/bin/qfactor"

[llm]
# 挖掘任务默认 API Key（所有 API Key 统一在此文件配置，禁止 Web 端修改）
# api_key = "sk-..."

[pricing_parser_llm]
# 报价网页解析专用 LLM（endpoint / model / api_key 均只在此处配置，Web 端仅只读脱敏展示）
# endpoint = "https://api.deepseek.com/v1"
# model = "deepseek-flash"
# api_key = "sk-..."

[scheduler]
max_concurrent_jobs = 1
cancel_grace_secs = 15
retry_backoff_secs = [30, 60, 120, 300, 600]
seed_defaults = true

[storage]
# SQLite 连接与自维护参数
sqlite_busy_timeout_ms = 10000
sqlite_cache_size_kb = 65536       # 64 MiB
maintenance_hour_utc = 19          # 每日低峰期（北京时间 03:00）执行维护、热备与清理
quick_check_interval_days = 7      # 每周执行一次 PRAGMA quick_check

# 在线热备保留策略（全自动轮转清理）
backup_enabled = true
backup_keep_daily = 7
backup_keep_weekly = 4

# 日志与快照全自动清理策略
job_log_max_bytes = 52428800       # 单个任务活跃日志滚动阈值（50 MiB）
job_log_compress_after_days = 3    # 任务终态 3 天后自动 gzip 压缩
job_log_retain_days = 90           # 任务日志最长保留 90 天，超期自动清理
market_snapshots_keep = 5          # 行情 Parquet 保留最近 5 个历史快照（外加当前生效版），其余孤立文件自动清理

# 磁盘水位告警阈值（站内维护事件 + /api/status + 日志）
disk_warn_free_bytes = 10737418240 # 剩余空间低于 10 GiB 触发告警
disk_warn_free_percent = 15        # 或剩余比例低于 15% 触发告警
```

> [!NOTE]
> 在 `qfactor capabilities --json` 与 `GET /api/status` 中，统一输出解析后的 `StorageLayout` 实际路径及其生效来源（`cli` / `env` / `config`），便于快速排障。

---

## 5. 生产级单库 SQLite 治理架构（`db/qsuite.db`）

### 5.1 单库多模块统一治理

全系统仅维护唯一 SQLite 数据库 **`<home_dir>/db/qsuite.db`**，承载以下模块的持久化表：
- `factor` 命名空间：`factors`、`factor_parents`、`factor_evals`、`factor_fingerprints`、`mining_runs`、`mining_attempts`；
- `backtest` 命名空间：`backtest_runs`、`backtest_equity`、`backtest_trades`；
- `jobs` 命名空间：`jobs`、`mining_round_metrics`、`pricing_sources`、`model_pricing`、`maintenance_events`、`settings`（不再存放任何明文 `api_key`）；
- `trading` 命名空间（预留）：未来模拟盘与实盘订单、成交、持仓与资金流水。

### 5.2 统一连接初始化与 PRAGMA 基线

所有进程（`qsuited`、`qfactor`、`qbacktest`、`qdata`）打开 `db/qsuite.db` 时统一经由 `qsuite_storage::sqlite::open_connection` 施加以下 PRAGMA 基线：

| PRAGMA | 设定值 | 作用说明 |
| --- | --- | --- |
| `journal_mode` | `WAL` | 支持多进程/多线程并发读与单写者写，大幅降低锁竞争。 |
| `synchronous` | `NORMAL` | WAL 模式下保证进程崩溃安全且避免每次提交全盘 fsync 的高延迟。 |
| `foreign_keys` | `ON` | 强制外键引用完整性。 |
| `busy_timeout` | `10000`（可配置） | `qsuited` 与子进程 `qfactor mine` 短时写锁竞争自动退避等待，消除瞬时 `SQLITE_BUSY`。 |
| `temp_store` | `MEMORY` | 排序与临时表优先使用内存，减少磁盘 I/O。 |
| `cache_size` | `-65536`（64 MiB） | 提升常驻服务热数据命中率。 |

### 5.3 `qsuited` 进程内统一共享连接池（`SqlitePool`）与跨命名空间原子事务

在无状态分布式 `qworker` 架构下，所有 SQLite 读写全部集中在 `qsuited` 唯一有状态控制面内。`qsuited` 启动时打开全局唯一的 `qsuite_storage::sqlite::SqlitePool` 实例，集中完成 `factor` 与 `jobs` 命名空间迁移，并将同一连接池句柄共享给 `qsuite_jobs::Store`、`FactorStore`（`FactorStore::from_pool`）与 `BacktestStore`（`BacktestStore::from_pool`）：

```mermaid
flowchart LR
    API["Axum HTTP Handlers"] -->|并发读| ReadPool["Pooled Read-Only Connections (WAL)"]
    API -->|写事务| Writer["Shared Writer Mutex<Connection> (IMMEDIATE Tx)"]
    Orch["MineOrchestrator / Research / Scheduler"] -->|并发读| ReadPool
    Orch -->|写事务| Writer
    Maint["StorageMaintenanceWorker"] -->|WAL Checkpoint / Optimize| Writer
    ReadPool --> DB[("db/qsuite.db (WAL)")]
    Writer --> DB
```

- **单写连接串行化（零 `SQLITE_BUSY`、零 `'static` 深拷贝）**：全进程所有写操作（任务调度、多波次并发挖掘落库、精选与种子检查点、Web 端元数据变更及后台 WAL 截断）统一经由 `SqlitePool` 内的唯一可写连接在 `TransactionBehavior::Immediate` 下短事务串行提交，持久复用 `prepare_cached` 预编译语句缓存，无需旁路互斥锁或 `'static` 闭包拷贝。
- **池化只读并发**：维护固定容量的只读连接池（`SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON`，默认 4 条），高频 Web 轮询与后台落库完全并行互不阻塞。
- **跨命名空间原子事务**：依托共享 `SqlitePool::write_tx`，跨模块联动（如研究课题单向推进 `advance_study`、课题作废 `update_study` 同步取消在途挖掘任务与种子批跑、后台治理任务绑定精选运行记录）均在同一个 `BEGIN IMMEDIATE ... COMMIT` 事务内原子校验并提交，任一前置校验失败自动整体回滚。
- **离线 CLI 惰性兼容**：`qfactor`、`qbacktest` 等离线命令行工具使用显式带场景前缀的 `FactorStore::open_cli_lazy` / `BacktestStore::open_cli_with_config` 按路径打开连接，既保持“库文件不存在时只读命令不隐式创建空库、`--dry-run` 不触发迁移写盘”的体验，又在 API 命名上与常驻服务的无锁 `from_pool` 形成清晰阻力差。

### 5.4 命名空间化 Schema 迁移引擎（`schema_migrations`）

彻底替换当前 `qsuite-factor-store` 与 `qsuite-backtest-store` 共用同一个 `PRAGMA user_version` 的脆弱方案，以及 `qsuite-jobs` 无版本管理的现状。

```sql
CREATE TABLE IF NOT EXISTS schema_migrations (
    namespace        TEXT NOT NULL,     -- 'factor' | 'backtest' | 'jobs' | 'trading'
    version          INTEGER NOT NULL,  -- 严格递增版本号：1, 2, 3...
    name             TEXT NOT NULL,     -- 人类可读迁移名，如 'init_factors'
    checksum_sha256  TEXT NOT NULL,     -- 迁移 SQL 文本的 SHA-256 校验和
    applied_at       TEXT NOT NULL,     -- UTC RFC3339 应用时间
    PRIMARY KEY (namespace, version)
);
```

执行与校验规则：
1. **校验和防篡改**：每次打开数据库时校验已应用迁移的 `checksum_sha256` 与代码内置 SQL 的 SHA-256，不一致则拒绝启动。
2. **禁止降级打开**：若数据库中某 `namespace` 的最大 `version` 大于当前二进制支持的最大版本，返回 `UnsupportedSchemaVersion` 并拒绝启动。
3. **原子事务应用**：每个待执行迁移在单独的 `BEGIN IMMEDIATE ... COMMIT` 事务内执行并记录元数据，失败自动回滚。
4. **一次性基线纳管（用于迁移工具导入旧库）**：在执行 `qsuited storage migrate` 合并导入旧 `qsuite.db` 与 `qsuited.db` 时，依据旧表结构与 `PRAGMA user_version` 自动写入 `factor`、`backtest`、`jobs` 对应的基线迁移记录，使迁移后的 `db/qsuite.db` 直接处于完全受管状态。

### 5.5 敏感凭据与 Web 控制台权限边界

- **单一密钥来源**：`[llm].api_key` 与 `[pricing_parser_llm].api_key` 仅允许在 `0600` 权限的 `qsuited.toml` 中配置；
- **Web 控制台只读化**：
  - `GET /api/settings/pricing-parser` 改为只读接口，返回当前生效的 `endpoint`、`model` 与掩码脱敏后的 `api_key`（以及 `configured: bool`）；
  - 移除 `PUT /api/settings/pricing-parser` 写接口及前端密钥编辑保存表单，改为只读状态卡片并提示“请在 `qsuited.toml` 中修改并重启 `qsuited`”；
  - `settings` 表中不再持久化任何明文 `api_key`，从源头确保 `db/qsuite.db` 与 `backups/` 天然零敏感密钥。

---

## 6. 常驻全自动运维：自维护、热备、告警与清理

在 `qsuited` 中新增后台任务 **`StorageMaintenanceWorker`**，与现有的 `scheduler`、`pricing_checker` 并行运行，并在优雅退出时受同一 `shutdown` 信号协同停止。

### 6.1 每日 / 每周 / 每小时全自动维护清单

所有后台维护调度状态（`storage_maintenance_state` 与 `storage_last_backup_at`）统一持久化在 `db/qsuite.db` 的 `settings` 表内，不再在 `db/` 目录生成旁路 `.json` 文件。

| 维护项 | 触发频率 | 执行动作 | 异常处置 |
| --- | --- | --- | --- |
| **WAL Checkpoint 与优化** | 每日低峰期（默认 UTC 19:00） | 对 `db/qsuite.db` 执行 `PRAGMA wal_checkpoint(TRUNCATE)` 与 `PRAGMA optimize`。 | 连续 3 天无法截断 WAL 时生成 `storage_alert` 维护事件。 |
| **在线一致性热备、CAS 增量镜像与轮转** | 每日低峰期（紧接 checkpoint 之后） | 执行 `VACUUM INTO` 生成当日/当周一致性数据库备份；汇总快照引用的全部存活 CAS 对象（`factor_lgbm_specs.model_blob_sha256 ∪ factor_fingerprints.blob_sha256`）增量同步至 `<backup_dir>/blobs/`（同盘优先硬链接、跨盘原子复制，对同 inode/同长度已同步对象跳过重复哈希，新增或长度异常对象先校验源 SHA-256 后落盘）；按 `backup_keep_daily` / `backup_keep_weekly` 轮转删除超期 `.db` 后，自动回收 `<backup_dir>/blobs/` 中不再被任何保留备份引用的对象。*（注：`qsuited storage backup --dest <FILE>` 外部单文件导出不改写生产 `storage_last_backup_at` 也不触碰 `backup_dir`。）* | 备份失败时不删除任何既有备份与镜像 Blob，立即生成 `backup_failed` 维护事件。 |
| **数据库完整性巡检** | 每周一次（默认周日低峰期） | 执行 `PRAGMA quick_check` 校验 B-Tree 与索引完整性。 | 返回非 `"ok"` 时立即生成 `db_integrity_error` 维护事件并记录完整诊断。 |
| **统一任务日志与守护进程日志压缩清理** | 每日低峰期 | 扫描 `tasks` 表全部终态任务对应的 `<log_dir>/tasks/<task_id>/` 及 `<log_dir>/qsuited.log.YYYY-MM-DD`：超过 `job_log_compress_after_days` 自动压缩为 `.gz`；超过 `job_log_retain_days` 自动删除日志分片，并在 `<task_id>/` 目录腾空后一并删除空目录。 | 单项失败记入日志并继续处理其余文件，不中断主维护循环。 |
| **孤立 CAS Blobs 与策略构建缓存 GC** | 每日低峰期 | 1. 汇总 `factor_lgbm_specs.model_blob_sha256` 与 `factor_fingerprints.blob_sha256` 并集作为存活引用集，清理 `<home_dir>/blobs/` 中未引用且 `mtime` 超过安全宽限期（1 小时）的孤立 Blob 与空分片目录；<br>2. 汇总 `strategy_builds.source_sha256` 存活集，清理 `<cache_dir>/strategies/` 下过时的 `abi-v*` 目录、已删除策略的孤立动态库及 `<cache_dir>/strategy-build/` 下过时的 `sdk-v*` 目录。 | 任一查询或目录异常中止对应子项 GC 并上报 `storage_alert`。 |
| **孤立 Parquet 快照 GC** | 每日低峰期 | 收集当前 `manifest.json` + 最近 `market_snapshots_keep` 份 `manifest.history/*.json` 引用的全部 Parquet 文件；自动删除未在引用集合中且 `mtime` 早于 24 小时的孤立 `.parquet` 文件，并裁剪超期历史 manifest。 | 校验 `manifest.json` 异常时中止本次 GC 并生成 `storage_alert` 维护事件，宁可不删也不误删。 |
| **磁盘水位巡检** | 每小时一次 | 检查 `home_dir` 与 `backup_dir` 所在挂载点的可用空间与占比，刷新至 `GET /api/status`。 | 低于阈值时生成去重的 `disk_low_space` 维护事件；恢复正常后自动关闭旧事件。 |

> [!IMPORTANT]
> `VACUUM INTO` 是 SQLite 原生支持的在线一致性快照机制，在 WAL 模式下执行时不会阻塞正在进行的读查询；配合不可变 `blobs/` 的硬链接/增量镜像，既保证热备 100% 自包含（恢复后所有组合模型与策略均可直接工作），又彻底避免了将大体积模型权重塞入 SQLite 带来的 11 倍备份膨胀。

### 6.2 告警发出与生命周期（站内控制面）

本期所有存储与运维异常（`disk_low_space`、`backup_failed`、`db_integrity_error`、`storage_alert`）统一通过站内控制面发出，暂不引入外部网络推送（代码层抽象 `StorageAlertSink` 边界，便于后续零侵入扩展 Webhook / IM 通知）：

1. **Web 控制台维护事件流（`maintenance_events`）**：
   - 异常发生时写入 `status = 'pending'` 的维护事件，Web 顶栏「维护事件」自动显示待确认红点计数；
   - 同类未处理 `pending` 事件存在时执行去重（仅刷新最新快照与时间戳，不刷屏）；
   - 在[维护事件页](qsuited.md#7-web-控制台一期视图web)点击「确认关闭」仅关闭本次告警。下一次巡检仍有异常时创建新 ID 的 `pending` 事件。重复确认旧 ID 不影响新事件；
   - 异常解除时自动关闭对应告警。例如磁盘两个探测点均恢复正常、热备成功或完整性检查通过；
   - 启动及每小时巡检时，在判断每日维护时间前清理停用项。关闭自动备份或日、周保留数均为零时关闭 `backup_failed`，`quick_check_interval_days = 0` 时关闭 `db_integrity_error`，磁盘两个告警阈值均为零时关闭 `disk_low_space`。仅周备份尚未到期、完整性检查尚未到期均保留原告警。通用 `storage_alert` 独立处理；
   - 上述关闭操作将事件置为 `resolved`，记录关闭时间及原因（人工确认、恢复或停用），移出 `storage.active_alerts` 和 `pending_maintenance_events` 计数，保留历史诊断。
2. **状态接口实时暴露（`GET /api/status`）**：
   - 返回 `storage` 摘要对象：解析后的 `home_dir` / `blobs_dir` / `log_dir` / `cache_dir` / `backup_dir` 路径与来源、`home_free_bytes`、`home_free_percent`、`backup_free_bytes`、`db_size_bytes`、`wal_size_bytes`、`last_backup_at`、`last_quick_check_at` 及 `active_alerts` 列表。
3. **结构化日志（`tracing`）**：
   - 默认仅输出至 `stderr`（交由 `systemd` `journald` / Docker 日志驱动统一采集，避免双份落盘）；
   - **仅当 `qsuited.toml` 显式配置了 `[paths].log_dir` 时**，同步启用 `<log_dir>/qsuited.log.YYYY-MM-DD` 按日文件输出（进程内缓存复用当日文件句柄，跨 UTC 日期自动切换，并纳入后台压缩与保留期清理）。

### 6.3 日志治理体系

1. **`qsuited` 服务自身日志**：
   - 统一接入 `tracing` + `tracing-subscriber`；默认走 `stderr`，显式配置 `[paths].log_dir` 时落盘按日文件并自动轮转清理。
2. **统一流式任务日志（`<log_dir>/tasks/<task_id>/run.log`）**：
   - 挖掘任务（`TaskKind::Mining`）与策略回测任务（`TaskKind::Backtest`）统一通过 `RollingLog` 按 `task_id` 写入 `<log_dir>/tasks/<task_id>/run.log`（首次写入自动按需建目录，不在数据库内存储任何绝对路径）；
   - 活跃期单文件达到 `job_log_max_bytes`（默认 50 MiB）时自动滚动切分为 `run.log.1.gz`；
   - 终态后由后台维护任务按 `tasks.finished_at` 统一压缩与超期清理（超期清空后同步移除 `<task_id>/` 空目录）；
   - `GET /api/jobs/{id}/logs` 与 `GET /api/studies/{target}/backtest-tasks/{id}/logs` 透明支持读取活跃 `.log` 与归档 `.log.gz`。

---

## 7. 存量环境原地无损自动升级与开发沙盒协同

### 7.1 `qsuited` 启动原地自动升级（零人工停机脚本）

当新版 `qsuited` 在既有 `home_dir` 上启动并初始化 `Store` 时，在单库迁移事务前后自动幂等完成存量文件吸收入库与目录收敛（任何文件读取或校验失败均立即中止迁移、保持原状不破坏生产数据）：

1. **前置无损归集（写盘阶段，不删源文件）**：
   - 若 `factor_lgbm_specs` 仍含旧 `model_artifacts_json` 列：逐因子读取 `<home_dir>/artifacts/models/` 下的各折模型文本并校验 SHA-256，打包为 `zstd` 压缩模型包写入 `<home_dir>/blobs/<2-hex>/<64-hex>`，得到各因子的 `model_blob_sha256`；
   - 若 `jobs` 仍含旧 `config_toml_path` / `log_path` 列：读取各挖掘任务的 `config.toml` 内容（若外部文件已丢失则回退取关联 `mining_runs.config_toml`），并将既有 `jobs/<id>/run.log*` 日志分片无损迁入 `<log_dir>/tasks/<id>/`；
   - 若存在 `<home_dir>/artifacts/backtests/tasks/<id>/run.log*`：无损迁入 `<log_dir>/tasks/<id>/`；
   - 若存在 `db/.storage-maintenance.json` 或 `db/.last-backup-at.json`：读取其维护状态与最近备份时间戳。
2. **单库原子 Schema 演进（`BEGIN IMMEDIATE ... COMMIT`）**：
   - `factor` v14（`lgbm_model_blobs`）：`factor_lgbm_specs` 新增并回填 `model_blob_sha256`，移除 `model_artifacts_json`；
   - `factor` v16（`factor_fingerprint_blobs`）：以每批 256 条有界内存流式读取 `factor_fingerprints.fingerprint_blob` 写入 `<home_dir>/blobs/<2-hex>/<64-hex>` 并回填 `blob_sha256`，校验无遗漏后移除 `fingerprint_blob` 列；若本次实际剥离了存量 BLOB，事务提交后自动执行一次 `VACUUM` 立即收缩 `qsuite.db` 物理文件体积；
   - `backtest` v4（`strategy_source_builds`）：`strategy_builds` 移除平台耦合列 `artifact_rel_path`、`plugin_sha256` 与 `abi_version`（以 `source_sha256` 作为唯一跨平台版本锚点），并清理 `task_checkpoints` 中指向旧动态库相对路径的 `snapshot_ref`；
   - `jobs` v15（`inline_job_config_and_maintenance_state`）：`jobs` 新增并回填 `config_toml`，移除 `config_toml_path` 与 `log_path`；将预读的维护状态写入 `settings` 表。
3. **提交后旧目录收尾清理**：
   - 事务提交落盘后，自动清理已废弃的 `<home_dir>/jobs/`、`<home_dir>/artifacts/`、`db/.storage-maintenance.json`、`db/.last-backup-at.json` 及 `<home_dir>/.local-qworker.toml`。

### 7.2 开发沙盒初始化（`scripts/init-dev-home.sh`）

- 执行 `scripts/init-dev-home.sh`（未传 `--empty-db`）时：
  1. 调用 `qsuited storage backup --config <prod> --dest .dev-home/db/qsuite.db` 导出一致性数据库快照（库内零绝对路径，天然与生产隔离且不改写生产备份时间戳）；
  2. 若生产 `<home_dir>/blobs/` 存在，使用 APFS `cp -a -c` / Linux `cp -a --reflink=auto` 写时复制克隆至 `.dev-home/blobs/`，使沙盒内所有存量 LightGBM（及未来 GRU）组合因子开箱即可评测与回测；
  3. 沙盒内首次回测存量策略时（即使该库备份自 Linux 生产机而在 macOS 上运行），自动由 `qsuite.db` 中的 `strategy_builds.source_code` 按当前平台与 SDK ABI 透明编译至 `.dev-home/cache/strategies/`。

---

## 8. 分阶段实施路线与验收标准

按以下 3 个阶段推进，每个阶段独立通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings` 与 `cargo test`：

### Phase 1：存储底座、目录规范与全栈 CLI/配置收口
- 新建 `crates/qsuite-storage`：`StorageLayout`、`atomic_write_*`、`InstanceLock`（`flock`）、统一配置发现与路径解析（无隐式默认，彻底移除旧环境变量与旧 `[paths]` 字段）；
- 更新 `bins/qsuited`、`bins/qdata`、`bins/qfactor`、`bins/qbacktest` 全部切至统一的 `--config` / `--home` 与 `StorageLayout`；
- `qsuited` 启动时加 `InstanceLock`，在 `GET /api/status` 返回解析后的路径、来源与磁盘状态；
- 将 `jobs` 配置与日志落盘整理为 `<home_dir>/jobs/<job_id>/` 目录结构；
- 移除 `PUT /api/settings/pricing-parser` 密钥写入接口，Web 模型报价页改为只读脱敏展示；
- 同步更新 `deploy/qsuited.service`、`deploy/com.qsuite.qsuited.plist` 与 `qsuited.toml.example`。
- **验收**：未提供 `--home`/`QSUITE_HOME`/配置时所有二进制清晰报错退出；并发启动两个指向同一 `home_dir` 的 `qsuited` 实例，第二个被锁拦截；原子写异常中断不损坏原文件。

### Phase 2：单库 SQLite 正式治理（迁移引擎 + 读写分离）
- 在 `qsuite-storage::sqlite` 实现统一 PRAGMA 基线与命名空间化 `schema_migrations` 迁移引擎；
- 将 `qsuite-factor-store`、`qsuite-backtest-store`、`qsuite-jobs` 全部接入同一 `db/qsuite.db` 与统一迁移引擎，彻底移除旧的 `PRAGMA user_version` 协调逻辑；
- 将 `qsuite-jobs::Store` 升级为“专用 Writer 线程 + 只读连接池”，所有 DB 访问隔离至 `spawn_blocking`。
- **验收**：单库内三模块协同初始化、幂等打开、校验和防篡改与防降级校验全部有离线单元测试覆盖；高并发读写及跨进程（`qsuited` + `qfactor` 模拟并发写）压测下无 `SQLITE_BUSY`。

### Phase 3：全自动常驻运维（热备 + 自维护 + 日志/快照 GC + 一次性迁移工具）
- 实现 `StorageMaintenanceWorker`：定时 `wal_checkpoint(TRUNCATE)`、`optimize`、`quick_check`、`VACUUM INTO` 在线热备与日/周轮转、磁盘水位巡检与站内 `maintenance_events` 去重/自动恢复联动；
- `qsuited` 接入 `tracing` 结构化日志；实现任务日志滚动、终态 gzip 压缩与超期清理，`GET /api/jobs/{id}/logs` 透明支持 `.gz`；
- 为 `qsuite-store` 补充 `manifest.history` 留档与孤立 Parquet 快照安全 GC，并接入低峰期全自动清理；
- 实现显式运维子命令：`qsuited storage migrate`、`qsuited storage backup`、`qsuited storage check`、`qsuited storage gc`。
- **验收**：离线集成测试验证双旧库合并迁移至单 `db/qsuite.db` 行数与外键/完整性 100% 一致且剔除明文 `api_key`；热备快照可读、WAL 截断生效、孤立 Parquet 自动 GC 不误删活跃与保留快照、日志压缩后 HTTP 接口正常读取。
