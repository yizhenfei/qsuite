# 全局策略库、在线 Rust 策略编译与课题策略回测工作台设计

> **部分设计已被替代**。旧回测命令与任务执行路径以[远程 CLI](external-repo-cli.md)、[任务与算力模型](task-compute-model.md)、[控制面与恢复](control-plane-and-recovery.md)为准。历史示例仅供追溯。

本文档定义 QSuite 贯穿**「全局策略库在线开发编译 → 研究课题因子槽位挂载与回测调参 → 多版本绩效与净值对比」**的完整架构设计，涵盖领域模型、内置 SDK 离线极速编译器、不可变构建版本溯源、因子槽位别名挂载、无状态 `qworker` 算力集群回测卸载、共享 `SqlitePool` 跨表原子状态机、HTTP API 契约及 Web 控制台交互规范。

底层回测撮合制度与全定点账本遵循[回测引擎与命令行工具 `qbacktest` 设计](backtest.md)，策略生命周期与 `#[repr(C)]` FFI 协议遵循[策略回调函数与 SDK API 设计](strategy-sdk.md)，无状态算力节点协议与弹性调度遵循[`qworker` 无状态纯算力节点与分布式算力集群设计](qworker.md)，研究课题多样本段可见性防火墙遵循[研究课题（`Study`）与可配置「样本段 × 研究环节」架构设计](study-workflow.md)，目录与单库治理遵循[常驻服务数据库与文件存储正式架构设计](storage-architecture.md)。

## 设计状态与变更约定

本文档为 `feat/strategy-workbench` 分支的正式设计基线。后续若需调整构建产物存储布局、数据库表结构、因子槽位挂载语义或跨样本段可见性规则，应先更新本文档并与用户确认后再修改代码。

---

## 1. 设计目标与核心原则

1. **全局策略资产跨课题复用，课题内挂载因子与调参隔离**：
   - 交易策略的 Rust 源码与编译构建版本归属跨课题共用的全局**「策略库」**（顶栏 `研究 ▾ → 策略库`）；
   - 通过**因子槽位别名挂载**（如将课题内的某个公式因子或 LightGBM 组合模型挂载到策略声明的 `signal` 槽位），同一份已编译策略二进制无需修改任何代码即可在不同股票池、不同研究课题中直接复用。
2. **单文件 `lib.rs` + 内置 SDK 离线亚秒级编译**：
   - 在线策略工程聚焦纯策略逻辑（单文件 `src/lib.rs`，仅依赖 Rust `std` 与零外部依赖的 `qsuite-strategy-sdk`）；
   - 服务端将当前版本的 `qsuite-strategy-sdk` 源码内嵌于二进制中，运行期幂等释放至 `<cache_dir>/strategy-build/` 并复用持久化 `CARGO_TARGET_DIR` 执行 `cargo build --release --offline`：无需访问外网 `crates.io`、不依赖生产服务器保留仓库源码树，首次构建约 1 秒、增量修改构建低于 0.5 秒。
3. **编译即冻结跨平台不可变构建版本（`StrategyBuild`），平台动态库透明按需缓存**：
   - 每次编译并通过 ABI 校验后，自动生成单调递增的不可变逻辑构建版本（`v1, v2, ...`），在 `strategy_builds` 表固化当时的源码快照（`source_code` + `source_sha256`）、从插件提取的 `StrategyMeta` 以及槽位/参数契约快照，**不把平台或工具链耦合的动态库二进制路径或宿主二进制哈希写入构建版本契约**；
   - 编译产出的平台动态库按 `(ABI_VERSION, LAYOUT_HASH, OS, ARCH)` 隔离缓存在 `<cache_dir>/strategies/abi-v<ABI>-<HASH>-<OS>-<ARCH>/<source_sha256>.<ext>`（不入备份）；当跨平台恢复数据库（如 Linux 生产库恢复至 macOS 开发沙盒）、升级 QSuite SDK ABI 或清空 `cache/` 后执行回测时，`qsuited` 自动持编译锁基于 `strategy_builds.source_code` 离线透明补编至缓存（约 0.5~1s），不污染 `build_seq`、零人工干预；单次回测实际执行的动态库指纹继续记入 `backtest_runs.plugin_sha256` 供运行审计。
4. **控制面与算力面彻底分离（重计算 100% 卸载至 `qworker`）**：
   - 生成的用户策略临时工程默认开启 `[lints.rust] unsafe_code = "deny"`（SDK `export_strategy!` 导出入口内部单独豁免 `#[allow(unsafe_code)]`），编译后通过受超时保护的 `qbacktest inspect` 独立子进程提取 `StrategyMeta`，保证无远程节点在线时的代码编辑迭代依然保持亚秒级响应；
   - **所有历史回测行情加载、挂载因子/LightGBM 信号求值与 `BacktestEngine` 撮合模拟一律卸载至无状态 `qworker` 执行**（`qsuited` 控制面不链接 `qsuite-backtest` 或 `qsuite-plugin-loader`，绝不在主节点加载全市场 Parquet）：动态库二进制通过 `QSW1` 二进制附件段下发至 `qworker`，复用 `qworker` 的 `SharedDataEngine`（远程节点透明走 `CasMarketStore` 按需拉取）与 `ComputePool` 多核并行求值信号，支持交易日粒度的毫秒级协作取消、断连自动重派及 `CloudAutoscaler` 弹性扩缩容唤醒。
5. **严守课题样本段单向推进防火墙**：
   - 课题内发起回测、查询回测列表与任务、读取净值曲线/成交明细及多运行对比，严格受 `study.current_segment_seq` 约束，禁止越界读取或触碰未解锁的后置样本段。

---

## 2. 领域模型与数据流架构

```mermaid
flowchart LR
    subgraph GlobalLib["全局策略库 (跨课题共用)"]
        Draft["策略草稿源码 (strategies)"]
        Compiler["内置 SDK 离线编译器 (cargo --offline)"]
        Build["不可变源码构建版本 v1..vN (strategy_builds + cache/strategies/ 按需缓存)"]
        Draft -->|"编译构建 + ABI 校验"| Compiler --> Build
    end

    subgraph StudyScope["研究课题 Study (控制面编排 + 无状态 qworker 算力面执行)"]
        Factors["本课题已采纳因子 / LightGBM 组合模型"]
        Task["异步回测任务 (backtest_tasks → WorkerCluster / qworker)"]
        Run["持久化回测报告 (backtest_runs / equity / trades)"]
        Compare["详情抽屉 (净值/回撤/成交/源码) & 多回测对比"]
        Factors -->|"槽位映射 slot=factor"| Task
        Build -->|"QSW1 二进制附件下发"| Task
        Task -->|"SharedDataEngine 并行算信号 + 全定点撮合"| Run --> Compare
    end
```

### 2.1 因子槽位与参数契约声明

为兼顾跨课题复用与极简表单体验，每个策略可声明两类轻量结构化元数据（JSON 数组持久化，随构建版本一并快照冻结）：

- **因子槽位声明（`StrategyFactorSlot`）**：
  - `slot: String`：策略代码中调用 `ctx.factors("<slot>")` 或 `ctx.factor("<slot>", symbol)` 使用的槽位标识符（ASCII 字母、数字与下划线，如 `signal`、`alpha`、`filter`）；
  - `description: String`：槽位用途说明（如 `主选股打分信号`）；
  - `required: bool`：发起回测时是否必须绑定课题因子（默认 `true`）。
- **策略参数声明（`StrategyParamSpec`）**：
  - `key: String`：策略 `init(ctx, params)` 读取的参数键名（如 `top_k`、`rebalance_days`）；
  - `default_value: String`：默认参数值（如 `"20"`）；
  - `description: String`：参数业务含义说明。

### 2.2 内置起始策略模板（Starter Templates）

服务端内置 3 套可直接编译运行、符合全定点零浮点记账规范的起始策略模板（新建策略时选定模板即自动填充初始源码、因子槽位与参数声明）：

| 模板 `key` | 模板名称 | 默认因子槽位 | 默认参数 | 适用场景 |
| --- | --- | --- | --- | --- |
| `factor_topk_rebalance` *(默认)* | 因子选股定期调仓 | `signal`（必填） | `top_k=20`, `hold_buffer_k=30`, `rebalance_days=5`, `max_total_weight_bps=9500` | 单因子或 LightGBM 组合信号截面排序选股，内置停牌/ST/涨跌停过滤与换手缓冲带 |
| `dual_factor_filter` | 双槽位过滤选股调仓 | `alpha`（必填）、`filter`（必填） | `top_k=15`, `min_filter_quantile=0.5`, `rebalance_days=10`, `max_total_weight_bps=9500` | 先按辅助因子截面分位过滤，再按主信号排序等权配置 |
| `blank_skeleton` | 空白策略最小骨架 | 无 | `rebalance_days=20` | 纯量价历史 K 线（`ctx.history`）或 ETF 轮动等不依赖因子库的自定义规则策略 |

---

## 3. 内置 SDK 离线极速编译器设计（`crates/qsuite-strategy-compiler`）

新增独立库 crate **`crates/qsuite-strategy-compiler`**（`unsafe_code = "forbid"`），专门负责嵌入式 SDK 释放、沙盒工程生成、调用 `cargo` 离线构建、解析 `rustc` JSON 诊断与插件 ABI 元数据检验。

### 3.1 目录布局与缓存复用

在 `StorageLayout` 的 `<cache_dir>` 与 `<log_dir>` 下采用如下确定性路径：

```text
<cache_dir>/strategy-build/
├── sdk-v<ABI>-<layout_hash>/       # 从二进制内嵌源码幂等释放的 qsuite-strategy-sdk 只读包
│   ├── Cargo.toml
│   └── src/{lib.rs, types.rs, context.rs, ffi.rs}
├── target/                         # 跨策略共享的 Cargo release 编译缓存（含 cargo 原生文件锁）
└── work/
    └── build-<pid>-<nonce>/        # 单次编译的隔离临时工作目录（构建结束后立即清理）
        ├── Cargo.toml
        └── src/lib.rs

<cache_dir>/strategies/
└── abi-v<ABI>-<layout_hash>-<os>-<arch>/
    └── <source_sha256>.<dylib|so>  # 按平台与 SDK ABI 隔离的动态库缓存（Cache Miss 时按库内 source_code 自动透明补编）

<log_dir>/tasks/
└── <task_id>/
    └── run.log[.*.gz]              # 统一流式回测任务运行日志（RollingLog 滚动、终态压缩与超期清理）
```

### 3.2 编译与 ABI 校验流水线

1. **安全前置校验**：校验策略名称合法非空、源码字节数不超过 `256 KiB`、槽位名与参数键名格式合法无重复。
2. **SDK 幂等物化**：将 `include_str!` 内嵌的 `qsuite-strategy-sdk` 源码检查写入 `sdk-v<ABI_VERSION>-<LAYOUT_HASH>/`（若文件已存在且字节完全一致则跳过写入，保持时间戳不变以避免重编）。
3. **沙盒工程生成与 `unsafe` 拦截**：
   - 在 `qsuite-strategy-sdk` 的 `export_strategy!` 宏生成函数 `qbt_plugin_entry` 上标注 `#[allow(unsafe_code)]`；
   - 临时工程 `Cargo.toml` 固定配置 `crate-type = ["cdylib"]`、`edition = "2024"`、`[lints.rust] unsafe_code = "deny"`，仅声明 `qsuite-strategy-sdk` 本地路径依赖。
4. **受控离线编译**：
   - 执行 `cargo build --release --offline --message-format=json --manifest-path <work>/Cargo.toml`，设置 `CARGO_TARGET_DIR=<cache_dir>/strategy-build/target`，施加 `60s` 超时保护；
   - 解析 JSON 流中的 `compiler-message`，提取结构化诊断项 `CompilerDiagnostic { level, message, line, column, rendered }`。
5. **子进程 ABI 与元数据提取**：
   - 若 `cargo` 退出码为 `0`，调用独立子进程 `qbacktest --config <cfg> inspect --format json <cdylib_path>`（施加 `10s` 超时保护）校验 `ABI_VERSION`、`LAYOUT_HASH` 并读取 `StrategyMeta`；
   - 若用户忘记调用 `qsuite_strategy_sdk::export_strategy!(...)`，`inspect` 会明确返回缺失入口符号 `qbt_plugin_entry` 的中文友好诊断。
6. **平台 ABI 缓存落盘与跨平台版本冻结**：
   - 计算 `source_sha256`，通过 `qsuite_storage::fs::atomic_write_bytes` 将动态库写入 `<cache_dir>/strategies/abi-v<ABI>-<LAYOUT_HASH>-<OS>-<ARCH>/<source_sha256>.<ext>`，随后将跨平台无关的构建快照写入 `strategy_builds` 表并更新 `strategies.latest_build_id`。
   - 回测派发阶段调用 `StrategyCompiler::ensure_compiled(&build.source_sha256, &build.source_code)`：命中当前平台 ABI 缓存时直接零编译读取；未命中时持 `compile.lock` 双检锁自动透明离线编译并写入缓存，同时通过后台 GC 自动清理过期的 `abi-v*` / `sdk-v*` 目录及已删除策略的孤立缓存文件。

---

## 4. 数据库 Schema 演进与 CLI 扩展

### 4.1 `backtest` 命名空间 Migration `v3` 与 `v4: strategy_source_builds`

在 `v3` 建立策略工作台表结构基础上，通过 `v4`（`strategy_source_builds`）移除 `strategy_builds` 上与单机平台强耦合的 `artifact_rel_path`、`plugin_sha256`、`abi_version` 三列，收敛后的逻辑结构如下：

```sql
CREATE TABLE strategies (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    name                  TEXT NOT NULL UNIQUE,
    description           TEXT NOT NULL DEFAULT '',
    source_code           TEXT NOT NULL,
    factor_slots_json     TEXT NOT NULL DEFAULT '[]',
    param_specs_json      TEXT NOT NULL DEFAULT '[]',
    latest_build_id       INTEGER REFERENCES strategy_builds(id),
    last_compile_status   TEXT NOT NULL DEFAULT 'never'
                          CHECK (last_compile_status IN ('never', 'building', 'succeeded', 'failed')),
    last_compile_output   TEXT NOT NULL DEFAULT '',
    last_diagnostics_json TEXT NOT NULL DEFAULT '[]',
    last_compiled_at      TEXT,
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL
);

CREATE TABLE strategy_builds (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    strategy_id         INTEGER NOT NULL REFERENCES strategies(id) ON DELETE CASCADE,
    build_seq           INTEGER NOT NULL CHECK (build_seq >= 1),
    source_code         TEXT NOT NULL,
    source_sha256       TEXT NOT NULL,
    meta_name           TEXT NOT NULL,
    meta_version        TEXT NOT NULL,
    meta_description    TEXT NOT NULL,
    factor_slots_json   TEXT NOT NULL DEFAULT '[]',
    param_specs_json    TEXT NOT NULL DEFAULT '[]',
    compiler_output     TEXT NOT NULL DEFAULT '',
    compile_duration_ms INTEGER NOT NULL,
    created_at          TEXT NOT NULL,
    UNIQUE (strategy_id, build_seq)
);

CREATE INDEX idx_strategy_builds_strategy ON strategy_builds(strategy_id, build_seq DESC);

ALTER TABLE backtest_runs ADD COLUMN strategy_id INTEGER REFERENCES strategies(id);
ALTER TABLE backtest_runs ADD COLUMN strategy_build_id INTEGER REFERENCES strategy_builds(id);
ALTER TABLE backtest_runs ADD COLUMN factor_bindings_json TEXT NOT NULL DEFAULT '[]';

CREATE TABLE backtest_tasks (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    study_id          INTEGER NOT NULL,
    segment_seq       INTEGER NOT NULL,
    name              TEXT,
    strategy_id       INTEGER NOT NULL REFERENCES strategies(id),
    strategy_build_id INTEGER NOT NULL REFERENCES strategy_builds(id),
    status            TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'failed', 'cancelled')),
    request_json      TEXT NOT NULL,
    run_id            INTEGER REFERENCES backtest_runs(id) ON DELETE SET NULL,
    error_message     TEXT,
    created_at        TEXT NOT NULL,
    started_at        TEXT,
    finished_at       TEXT,
    updated_at        TEXT NOT NULL
);

CREATE INDEX idx_backtest_tasks_study ON backtest_tasks(study_id, segment_seq, id DESC);
CREATE INDEX idx_backtest_tasks_status ON backtest_tasks(status, id ASC);
```

### 4.2 `qbacktest` 因子槽位挂载与课题口径增强

1. **槽位别名语法 `--factor [<SLOT>=]<ID_OR_NAME>`**：
   - 支持 `--factor signal=42` 或 `--factor alpha=combo_v1`：在引擎 `config.factors` 中按 `slot` 名称注册该因子的每日截面切片，策略内直接调用 `ctx.factors("signal")` 读取；
   - 未带 `=` 时保持原有行为（按传入的目标字符串及因子名称注册），100% 兼容既有 CLI 脚本。
2. **课题股票池与基准口径继承**：
   - 当指定 `--study <STUDY>` 时，`FactorKind::Expr` 公式因子截面求值自动采用课题锁定的 `(universe, benchmark, min_list_days)`（脱离课题独立运行时仍默认 `all-stock` / `60`）。
3. **策略构建溯源落库**：
   - `qbacktest run` 新增可选参数 `--strategy-id <ID>` 与 `--strategy-build-id <BUILD_ID>`，配合 `--save` 时将策略构建关联与本次因子绑定清单（`Vec<BacktestFactorBinding>`：`{ slot, factor_id, factor_name, factor_kind }`）持久化至 `backtest_runs`。

---

## 5. 异步回测调度与 `qsuited` HTTP API 规范

### 5.1 `qsuited.toml` 二进制路径扩展

在 `[binaries]` 段新增可选字段 `qbacktest` 与 `cargo`（严格保持 `deny_unknown_fields`）：
- `qbacktest`：未配置时自动优先解析 `qsuited` 同目录下的 `qbacktest` 可执行文件（与 `qworker` 解析规则一致），回退至 `PATH` 中的 `qbacktest`；
- `cargo`：未配置时优先取 `PATH` 中的 `cargo`，回退至 `~/.cargo/bin/cargo`。

### 5.2 无状态 `qworker` 回测计算卸载、自动扩缩容与课题原子联动

- **`WorkerCluster` 回测卸载流水线（`WorkloadId::BacktestTask` + `ComputeRequest::RunBacktest`）**：
  - `qsuited` 控制面仅从共享 `SqlitePool` 读取课题边界、策略构建二进制与挂载因子公式/折模型元数据，将策略 `.dylib`/`.so` 封装进 `QSW1` 帧原始二进制附件段（`BlobRef`，零 Base64 膨胀）派发至 `WorkerCluster`；
  - `qworker` 校验 `plugin_sha256` 后，先利用节点内常驻 **`ComputePool` + `SharedDataEngine`** 多核并行计算全部挂载公式因子（`Expr`）与 LightGBM 组合模型（`Lgbm`）的日频截面信号，再在临时沙盒文件上加载 `DynamicStrategy` 驱动 `BacktestEngine::run_with_options`（远程 Spot 算力机通过 `CasMarketStore` 透明按需拉取行情、分红配股与证券档案 Parquet 分片）；
  - 当主节点 `local_max_concurrent_jobs = 0` 且暂无远程 `qworker` 在线时，回测任务在 `WorkerCluster` 上安全挂起等待（自动向 `run.log` 写入等待算力提示，同时计入 `demand_cores` 触发 `CloudAutoscaler` 拉起云端算力机），**绝不回退在 `qsuited` 进程内硬算**；
  - 支持毫秒级取消（通过 `MasterToWorker::Cancel` 置位 `qworker` 侧 `AtomicBool`，中断因子面板求值或逐日撮合循环）与 Spot 节点抢占断连自动重派。
- **回测归档与恢复**：
  - 先在事务外校验并保存持仓和日志压缩分块。在同一写事务中核对任务代次、运行状态、课题与样本段，写入回测、曲线、成交、分块引用和任务关联，更新进度并将全局任务置为 `completed`。先提交的取消阻止归档，已提交的终态不受后续停服信号影响。执行耗时仍由通用收尾记录一次。
  - 恢复和首次领取之前，核对旧版 `running` 或已重新排队且有关联结果的回测。验证唯一关联、构建和来源、相位、结果明细及归档分块，文件校验在事务外执行。核验通过后只收尾原任务，保留原代次、结果与计量，不要求重新加载历史行情。无法核实的归档按任务恢复失败处理，保留旧记录供核对。
  - 未保存结果的中断任务沿用原检查点重跑。用户主动重试按操作编号创建独立任务，保留原任务与结果。
- **与课题推进（`Advance`）和作废（`Void`）的跨命名空间原子联动**：
  - `GET /api/studies/{target}` 计算 `advance_warnings` 时，若检测到本课题存在 `queued` / `running` 的回测任务，追加非阻断风险提示；
  - 执行 `POST /api/studies/{target}/advance` 或将课题更新为非活跃态时，在共享 `SqlitePool` 的同一写事务内调用 `BacktestStore::cancel_active_backtest_tasks_in` 原子取消在途回测任务并向 `WorkerCluster` 发送取消信号。

### 5.3 HTTP API 端点清单

#### A. 全局策略库接口

| 方法与路径 | 功能说明 |
| --- | --- |
| `GET /api/strategy-templates` | 获取内置起始策略模板列表（含初始源码、默认因子槽位与参数定义） |
| `GET /api/strategies?status=&q=&limit=&offset=` | 分页查询全局策略列表（支持按编译状态 `ready\|failed\|never` 筛选、关键字搜索，返回各状态计数与关联回测次数） |
| `POST /api/strategies` | 新建策略（可基于模板或自定义初始源码创建） |
| `GET /api/strategies/{target}` | 获取策略详情（含当前草稿、最近诊断、最新构建摘要与构建历史列表 `builds`） |
| `PUT /api/strategies/{target}` | 保存策略名称、描述、草稿源码、因子槽位与参数契约 |
| `DELETE /api/strategies/{target}` | 删除未被任何回测引用的草稿/测试策略（已被回测引用时返回 `409 Conflict`） |
| `POST /api/strategies/{target}/compile` | 保存（若请求携带最新草稿）并执行离线编译 + ABI 校验，成功时冻结生成新 `StrategyBuild` 并返回构建详情与结构化诊断 |
| `GET /api/strategies/{target}/builds/{build_id}` | 查看指定历史构建版本的完整冻结源码、元数据与编译输出 |

#### B. 课题内策略回测接口（强制校验课题归属与 `segment_seq <= current_segment_seq`）

| 方法与路径 | 功能说明 |
| --- | --- |
| `GET /api/studies/{target}/backtest-tasks?segment_seq=&limit=` | 查询该课题在已解锁样本段内的回测任务列表 |
| `POST /api/studies/{target}/backtest-tasks` | 提交异步策略回测任务（校验课题处于 `active` 且 `current_segment_seq >= segment_seq(strategy_backtest)`，校验必填因子槽位与日期不越界） |
| `POST /api/studies/{target}/backtest-tasks/{task_id}/cancel` | 取消排队中或运行中的回测任务 |
| `GET /api/studies/{target}/backtest-tasks/{task_id}/logs?offset=&limit=` | 增量读取回测子进程与策略运行日志 |
| `GET /api/studies/{target}/backtests?segment_seq=&q=&limit=&offset=` | 分页查询该课题已解锁样本段的持久化回测运行记录列表 |
| `GET /api/studies/{target}/backtests/{run_id}` | 获取单次回测详情（汇总指标、净值/回撤日序列、分年度统计、关联的冻结策略源码快照；成交明细支持独立分页或内含查询） |
| `GET /api/studies/{target}/backtests/{run_id}/trades?q=&side=&limit=&offset=` | 分页查询单次回测的成交明细（支持证券代码搜索与买卖方向筛选） |
| `DELETE /api/studies/{target}/backtests/{run_id}` | 删除当前活跃研发样本段内的某次回测记录（已定版锁定的前序样本段回测记录只读不可删） |
| `GET /api/studies/{target}/backtests/compare?ids=1,2,...` | 并排获取本课题 2~4 次已解锁回测运行的汇总指标、配置差异与对齐净值/回撤序列 |

---

## 6. Web 控制台交互规范

严格遵循项目极简降噪与规模化交互规范，100% 复用现有 `index.css` 表面卡片、表格、抽屉与弹窗视觉体系：

1. **顶栏导航与路径面包屑**：
   - 顶栏一级下拉菜单 **「研究 ▾」** 包含 **`研究课题`** 与 **`策略库`** 两项；
   - 右上角面包屑统一展示 `研究 / 策略库` 或 `研究 / 策略库 / <策略名>`（点击 `策略库` 回退列表，不放置方框返回按钮，不重复堆叠多余状态标签）。
2. **全局「策略库」分页列表与开发工作台（`/strategies`、`/strategies/{id}`）**：
   - **列表页**：50 条/页后端分页 + 编译状态筛选（`全部` / `已就绪` / `编译失败` / `未编译`）+ 关键字搜索 + `新建策略` 主按钮；
   - **新建策略弹窗**：选定起始模板后即锁定该模板的初始槽位与参数契约（小字只读提示），表单仅需填写策略名称与简要描述，创建后直达该策略工作台；
   - **单策略工作台**：
     - 顶部工具栏：策略元信息编辑、历史构建版本快照查看下拉、`保存草稿` 与 `编译构建` 主按钮；
     - 左侧主画布：带行号与报错行定位高亮的等宽 Rust 代码编辑器（支持 `Tab` 缩进与 `Cmd/Ctrl+S` 保存、`Cmd/Ctrl+Enter` 编译）；
     - 右侧契约与速查栏：维护对外暴露的**因子槽位**与**参数默认值**，下方附可折叠的 `StrategyContext` 核心 API 速查卡片；
     - 底部诊断栏：编译成功时紧凑展示版本号、`StrategyMeta`、耗时与 `sha256` 前缀；编译失败时展示结构化行号报错列表与编译器输出，点击报错项自动滚至对应代码行。
3. **研究课题「策略回测 → 回测记录」（`/studies/{id}/backtest-runs`）**：
   - **工具栏**：已解锁样本段切换、搜索框、已选记录 `对比所选 (N)` 按钮、以及 `发起回测` 主按钮（仅在课题活跃且当前阶段允许回测时展示）；
   - **`发起回测` 弹窗**：
     - 采用**可搜索分页选择器**挑选已编译就绪的全局策略（及具体构建版本，默认最新构建）；
     - 根据所选构建的因子槽位渲染绑定区：每个槽位使用**支持搜索与类型切换（公式因子 / 组合模型）的课题因子分页选择器**（默认筛选本课题 `已采纳` 资产，支持百/千条规模流畅检索）；
     - 自动带出策略默认参数表（支持覆写与增删扩展键值），交易税费/滑点/初始资金收敛在可折叠的「交易制度与成本设置」内，回测区间与基准默认自动继承当前样本段与课题口径；
   - **任务进度与结果列表**：顶部紧凑展示本阶段在途或最近失败的回测任务（支持点开实时日志抽屉或一键取消）；下方为分页回测结果表（年化收益、年化超额、夏普、最大回撤、卡玛、双边换手、成交笔数），点击任意行滑出**回测详情抽屉**（核心指标、纯 SVG 净值/基准/回撤交互曲线、分年度表现、分页成交明细、冻结源码与参数快照）。
4. **研究课题「策略回测 → 回测对比」（`/studies/{id}/backtest-compare`）**：
   - 支持搜索并勾选本课题已解锁的 2~4 条回测记录，同屏渲染**多曲线归一化净值与水下回撤对比 SVG 图**，以及**收益风险、交易成本、挂载因子与策略参数差异对比表**（自动高亮不一致的参数项与各指标最优列）。

---

## 7. 模块改动边界与验收基线

| 模块路径 | 核心改动职责 |
| --- | --- |
| `crates/qsuite-strategy-sdk` | `export_strategy!` 导出入口补充 `#[allow(unsafe_code)]`，配合沙盒工程 `unsafe_code = "deny"` 拦截用户侧手写 `unsafe`。 |
| `crates/qsuite-strategy-compiler` *(新增)* | 内嵌 SDK 源码释放、3 套起始策略模板、离线 `cargo build` 编译沙盒、JSON 编译诊断解析与 `qbacktest inspect` 子进程 ABI 验证。 |
| `crates/qsuite-backtest-store` | 基于共享 `SqlitePool` 与 `qsuite-factor-types` 纯数据契约（零 `qsuite-backtest` 引擎耦合）新增 `backtest` v3 迁移（`strategies`、`strategy_builds`、`backtest_tasks` 及 `backtest_runs` 溯源列），提供策略构建版本管理、回测落库与任务完结单事务提交及跨命名空间原子取消接口。 |
| `crates/qsuite-backtest` / `bins/qbacktest` | `BacktestEngine` 新增逐交易日 `AtomicBool` 协作取消检查；`qbacktest` 支持无配置离线 `inspect`、`--factor [<SLOT>=]<ID_OR_NAME>` 槽位挂载、课题公式因子口径对齐及策略构建溯源入库。 |
| `crates/qsuite-worker-proto` / `bins/qworker` | 新增 `ComputeRequest::RunBacktest`（`QSW1` 二进制插件附件传输、`ComputePool` 多核并行计算挂载公式/LightGBM 信号、驱动 `DynamicStrategy` + `BacktestEngine` 及可选 `[lightgbm]` 动态库配置）。 |
| `crates/qsuite-storage` / `crates/qsuite-jobs` / `bins/qsuited` | `[binaries]` 新增可选 `qbacktest` / `cargo`；`JobManager` 通过 `WorkerCluster`（`WorkloadId::BacktestTask`）调度无状态回测并与 `CloudAutoscaler` `demand_cores` 及课题原子状态流转联动；`http.rs` 暴露策略库与课题回测 REST API。 |
| `web` | 顶栏「研究 ▾ → 策略库」、策略列表与在线编辑编译工作台、课题内「回测记录」（发起弹窗、任务日志、SVG 净值详情抽屉）与「回测对比」视图。 |

**核心验收基线**：
1. **离线编译与安全边界**：单测与集成测试验证无外网环境下内置模板一键编译产出动态库并提取 `StrategyMeta`；语法错误与手写 `unsafe` 代码均能被拦截并返回精确行号诊断；构建成功后继续修改草稿不影响旧 `strategy_build_id` 的源码与二进制溯源。
2. **跨课题槽位挂载与口径一致**：集成测试验证同一策略通过 `--factor signal=<factor>` 在不同课题（含非 `all-stock` 股票池）下正确读取对应因子截面并产出真实账本回测记录。
3. **课题可见性防火墙与任务联动**：HTTP 集成测试验证未解锁样本段禁止发起或查看回测、跨课题 `run_id` 越权访问被拒绝、在途回测支持取消且在课题 `advance` / `void` 时自动收尾。
4. **全量质量门禁**：通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test` 及前端 `npm --prefix web run build` 零警告构建。
