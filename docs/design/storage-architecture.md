# QSuite 常驻服务数据库与文件存储正式架构设计

本文档定义 QSuite 从离线命令行工具演进为 7×24 常驻后台服务（`qsuited`）后的正式数据库治理规范、分层文件存储布局、统一配置与路径解析机制、在线热备份与全自动运维清理体系，以及存量环境的一次性迁移方案。

## 设计状态与变更约定

本文档已通过设计评审并锁定核心架构决策，作为 `feat/storage-hardening` 分支的正式实施基线。后续实施阶段若需调整目录结构、迁移表契约、备份/GC 策略或配置字段，应先更新本文档并与用户确认后再修改代码。

---

## 1. 设计目标与核心原则

当前 QSuite 已具备扎实的底层数据抽象（不可变 Parquet 行情快照与 SQLite 元数据），但仍带有明显的“本地开发 / 离线 CLI”特征：运行态文件散落在仓库根目录（`./data`、`./qsuite.db`、`./.qsuited`）、`qsuite-factor-store` 与 `qsuite-backtest-store` 共用同一个 `PRAGMA user_version`、`qsuite-jobs` 缺少版本迁移机制、缺少进程防双开锁、以及长期常驻必需的 WAL 回收、在线热备与日志/快照清理能力。

本次存储架构正式化遵循以下 6 条核心原则：

1. **冷热与形态分层**：
   - **不可变列式分析数据**（日线行情、复权、指数、行业等）：继续使用 **Parquet + `manifest.json`**（内容寻址、零浮点定点、离线可复现）；
   - **事务型结构化元数据**（因子谱系、回测记录、任务队列、分时段报价、维护事件及未来交易记录）：统一使用 **单 SQLite 数据库 `db/qsuite.db`**，按生产服务标准进行治理；
   - **非结构化运行产物与日志**（任务配置快照、子进程日志、策略插件二进制、导出报表）：按生命周期归档至规范化文件系统目录。
2. **先做生产级单库 SQLite，极简运维**：
   - 在单机 Linux 常驻服务阶段，将所有结构化表收口到唯一数据库 `<home_dir>/db/qsuite.db`，通过命名空间化的 `schema_migrations` 隔离各模块演进，备份、WAL checkpoint 与完整性巡检只需围绕单库执行；
   - 仅当未来演进至**多节点并发写同一份业务库**或**高频实盘超高并发写入**时，再考虑迁往 PostgreSQL。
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
| `layout` | 定义 `StorageLayout` 标准目录结构、从 `home_dir` 确定性派生各子路径与权限初始化。 |
| `config` | 统一配置发现与优先级解析（`CLI > 环境变量 > 配置文件`，无隐式默认），供 `qsuited` 与各 CLI 共用。 |
| `fs` | 崩溃安全的原子文件写入（`atomic_write_bytes` / `atomic_write_file`）、安全目录创建、进程独占文件锁（`InstanceLock`）与磁盘可用空间查询。 |
| `sqlite` | 统一 SQLite 打开参数与 PRAGMA 基线、进程内共享读写连接池 `SqlitePool`（单条 `Mutex<Connection>` 常驻写连接 + 池化只读 WAL 连接）、命名空间化 `schema_migrations` 迁移引擎、存量旧库基线纳管（Baseline Adoption）、在线热备（`VACUUM INTO`）与自维护原语（`wal_checkpoint` / `optimize` / `quick_check`）。 |

---

## 3. 标准文件存储目录布局

### 3.1 逻辑分层与生产部署约定

严格区分**配置（Config）**、**持久化数据根（`home_dir`）**、**日志（`log_dir`）**与**缓存（`cache_dir`）**：

| 逻辑类别 | Linux 生产推荐（systemd） | 仅指定 `--home` 时的派生位置 | 权限基线 | 备份策略 |
| --- | --- | --- | --- | --- |
| 配置文件（`config`） | `/etc/qsuite/qsuited.toml`（只读挂载给服务用户） | 由 `--config` / `QSUITE_CONFIG` 指定 | 目录 `0750`，文件 `0600` | 手工/配置管理备份（含密钥） |
| 数据与状态根（`home_dir`） | `/var/lib/qsuite` | 必须显式提供，无隐式默认 | 目录 `0750` / `0700` | 核心持久化资产 |
| 服务日志目录（`log_dir`） | `/var/log/qsuite` | `<home_dir>/logs` | 目录 `0750` | 不备份，按日/大小轮转清理 |
| 缓存与暂存（`cache_dir`） | `/var/cache/qsuite` | `<home_dir>/cache` | 目录 `0750` | 不备份，可随时清空重建 |
| 备份目录（`backup_dir`） | `/var/lib/qsuite/backups`（或独立挂载盘） | `<home_dir>/backups` | 目录 `0700` | 独立归档/异地同步目标 |

### 3.2 `home_dir` 内部标准目录树

```text
<home_dir>/                       # 例如 /var/lib/qsuite
├── qsuited.lock                  # 独占进程文件锁（flock），记录 PID 与启动时间
├── db/
│   └── qsuite.db                 # 唯一 SQLite 数据库（因子、回测、任务、报价、维护事件及未来交易）
├── market/                       # 不可变 Parquet 行情快照根目录
│   ├── manifest.json             # 原子切换的当前生效快照清单
│   ├── manifest.history/         # 最近 N 份历史 manifest 留档，用于回滚与 GC 引用追踪
│   ├── patches/                  # 人工复核补丁文件
│   └── <table_files>.parquet     # 内容寻址（含 sha256 前缀）的不可变 Parquet 文件
├── artifacts/                    # 长期保留的结构化研究与策略产出
│   ├── strategies/               # 策略动态库（.so/.dylib）与元数据/sha256 清单
│   ├── factors/                  # 归档导出的因子定义快照（TOML）
│   └── backtests/                # 回测导出的净值与成交明细报表
├── jobs/                         # 按任务 ID 分目录隔离，避免单目录文件数膨胀
│   └── <job_id>/
│       ├── config.toml           # 任务提交时的不可变配置快照
│       ├── run.log               # 当前活跃日志（终态后压缩为 run.log.gz）
│       └── run.log.1.gz          # 滚动归档分片
├── backups/                      # 默认热备目录（可通过 backup_dir 重定向至独立磁盘）
│   ├── daily/
│   │   └── qsuite-2026-12-11.db
│   └── weekly/
│       └── qsuite-2026-W50.db
├── logs/                         # 仅在未单独配置 log_dir 时使用
└── cache/                        # 仅在未单独配置 cache_dir 时使用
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

| 维护项 | 触发频率 | 执行动作 | 异常处置 |
| --- | --- | --- | --- |
| **WAL Checkpoint 与优化** | 每日低峰期（默认 UTC 19:00） | 对 `db/qsuite.db` 执行 `PRAGMA wal_checkpoint(TRUNCATE)` 与 `PRAGMA optimize`。 | 连续 3 天无法截断 WAL 时生成 `storage_alert` 维护事件。 |
| **在线一致性热备与轮转** | 每日低峰期（紧接 checkpoint 之后） | 执行 `VACUUM INTO '<backup_dir>/daily/.tmp.qsuite-<date>.db'`，完成后 `sync_all()` 并原子重命名；每周日额外生成一份至 `weekly/`；自动按 `backup_keep_daily` / `backup_keep_weekly` 删除超期旧备份。 | 备份失败时不删除任何既有备份，立即生成 `backup_failed` 维护事件。 |
| **数据库完整性巡检** | 每周一次（默认周日低峰期） | 执行 `PRAGMA quick_check` 校验 B-Tree 与索引完整性。 | 返回非 `"ok"` 时立即生成 `db_integrity_error` 维护事件并记录完整诊断。 |
| **任务日志压缩与清理** | 每日低峰期 | 将进入终态超过 `job_log_compress_after_days` 的 `jobs/<id>/run.log` 压缩为 `run.log.gz`；自动删除超过 `job_log_retain_days` 的历史日志分片（保留 `config.toml` 与库内统计）。 | 单任务失败记入日志并继续处理其他任务，不中断主维护循环。 |
| **孤立 Parquet 快照 GC** | 每日低峰期 | 收集当前 `manifest.json` + 最近 `market_snapshots_keep` 份 `manifest.history/*.json` 引用的全部 Parquet 文件；自动删除未在引用集合中且 `mtime` 早于 24 小时的孤立 `.parquet` 文件，并裁剪超期历史 manifest。 | 校验 `manifest.json` 异常时中止本次 GC 并生成 `storage_alert` 维护事件，宁可不删也不误删。 |
| **磁盘水位巡检** | 每小时一次 | 检查 `home_dir` 与 `backup_dir` 所在挂载点的可用空间与占比，刷新至 `GET /api/status`。 | 低于阈值时生成去重的 `disk_low_space` 维护事件；恢复正常后自动关闭旧事件。 |

> [!IMPORTANT]
> `VACUUM INTO` 是 SQLite 原生支持的在线一致性快照机制，在 WAL 模式下执行时不会阻塞正在进行的读查询，也不会产生损坏的半写文件，同时还会整理碎片、缩减备份体积。

### 6.2 告警发出与生命周期（站内控制面）

本期所有存储与运维异常（`disk_low_space`、`backup_failed`、`db_integrity_error`、`storage_alert`）统一通过站内控制面发出，暂不引入外部网络推送（代码层抽象 `StorageAlertSink` 边界，便于后续零侵入扩展 Webhook / IM 通知）：

1. **Web 控制台维护事件流（`maintenance_events`）**：
   - 异常发生时写入 `status = 'pending'` 的维护事件，Web 顶栏「维护事件」自动显示待确认红点计数；
   - 同类未处理 `pending` 事件存在时执行去重（仅刷新最新快照与时间戳，不刷屏）；
   - 当异常条件解除（例如磁盘空间恢复正常、次日热备成功），自动将旧 `pending` 事件置为 `resolved`。
2. **状态接口实时暴露（`GET /api/status`）**：
   - 返回 `storage` 摘要对象：解析后的 `home_dir` / `backup_dir` 路径与来源、`home_free_bytes`、`home_free_percent`、`backup_free_bytes`、`db_size_bytes`、`wal_size_bytes`、`last_backup_at`、`last_quick_check_at` 及 `active_alerts` 列表。
3. **结构化日志（`tracing`）**：
   - 同步输出 `tracing::warn!` / `tracing::error!` 结构化事件至 `journald` / `<log_dir>/qsuited.log`。

### 6.3 日志治理体系

1. **`qsuited` 服务自身日志**：
   - 告别 `eprintln!`，统一接入 `tracing` + `tracing-subscriber`；
   - 支持输出至 stderr（交由 `systemd`/`journald` 管理）以及 `<log_dir>/qsuited.log` 按日轮转。
2. **任务子进程日志（`jobs/<id>/run.log`）**：
   - 活跃期单文件达到 `job_log_max_bytes`（默认 50 MiB）时自动滚动切分为 `run.log.1.gz`；
   - 终态后由后台维护任务自动压缩与超期清理；
   - `GET /api/jobs/{id}/logs` 透明支持读取活跃 `.log` 与归档 `.log.gz`。

---

## 7. 存量数据一次性迁移方案

由于本次不做旧环境变量与旧 `[paths]` 配置的向下兼容，开发完成后通过显式运维命令，将现有环境（你当前环境变量指向的行情目录、旧 `qsuite.db` 以及旧 `.qsuited/qsuited.db`）一次性无损合并迁入新的标准 `home_dir` 布局：

```bash
qsuited storage migrate \
  --from-market <旧行情目录路径> \
  --from-research-db <旧 qsuite.db 路径> \
  --from-scheduler-state <旧 .qsuited 目录路径> \
  --to-home <新 home_dir 路径> \
  [--dry-run]
```

执行步骤与安全保障：
1. **前置检查**：确认目标 `home_dir` 未被运行中的 `qsuited` 锁定、目标目录为空或未初始化、且目标磁盘剩余空间大于源数据总量的 1.5 倍；
2. **双库合一迁移与校验**：
   - 在 `<to_home>/db/.tmp.qsuite.db` 创建新库并应用全部正式 Schema（`factor`、`backtest`、`jobs` 命名空间）；
   - 通过 SQLite `ATTACH DATABASE` 在事务内将旧 `qsuite.db`（因子、指纹、挖掘记录、回测记录）与旧 `qsuited.db`（任务、逐轮指标、报价源、模型价目表、维护事件；**过滤并剔除旧 `settings` 中的明文 `api_key`**）完整导入并校验行数一致；
   - 对目标库执行 `PRAGMA foreign_key_check` 与 `PRAGMA quick_check`，校验通过后原子重命名为 `<to_home>/db/qsuite.db`；
3. **行情快照迁移与校验**：复制 `manifest.json`、所有引用的 Parquet 文件及 `patches/` 至 `<to_home>/market/`，逐文件复核 SHA-256；
4. **任务配置与日志迁移**：将旧 `.qsuited/configs/` 与任务日志迁入 `<to_home>/jobs/<job_id>/`，并同步更新 `jobs.config_toml_path` 与 `jobs.log_path` 指向新路径；
5. **只读源目录、显式收尾**：迁移全程对源路径**只读不删**；完成后输出校验摘要与可直接使用的 `qsuited.toml` 模板，待启动新版 `qsuited` 验证无误后由用户自行清理旧目录与旧环境变量。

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
