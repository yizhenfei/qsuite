# 声明式数据引擎架构设计（`qsuite-data-engine`）

> **部分设计已被替代**。旧程序入口与执行拓扑以[远程 CLI](external-repo-cli.md)、[任务与算力模型](task-compute-model.md)、[快照与缓存隔离](snapshot-isolation-and-equivalence.md)为准。历史示例仅供追溯。

## 1. 背景与现状诊断

在完成 [factor-memory-optimization.md](factor-memory-optimization.md) 后，单次批次评测的内存峰值已从 14.4~16.5 GiB 压至 3.2~4.4 GiB。但在排查 Gate 2 去重路径与审计全仓库调用点时，暴露出一个更深层的架构问题：**数据加载逻辑散落在多个计算 crate 中，计算层仍直接依赖存储层，数据需求无法在计算前统一声明与调度**。

对当前仓库依赖图做全量扫描，可以看到四处结构性问题：

1. **计算 crate 直接依赖 `qsuite-store`，无法从编译期杜绝运行中隐式读盘**
   - `qsuite-factor`（本应是纯表达式编译与求值引擎）依赖了 `qsuite-store` 与 `arrow-array`，`MarketPanel` 中至今保留 `pub dataset_store: Option<DataStore>`，求值函数仍留着 `loaded = None` 时隐式读盘的后门。
   - `qsuite-eval`、`qsuite-combine`、`qsuite-llm` 全部直接依赖 `qsuite-store`，数据加载和校验逻辑分散在 `qsuite-factor/src/panel.rs`、`panel/tushare.rs`、`qsuite-eval/src/universe.rs` 三处。
2. **基础行情与扩展数据走两套割裂的模型**
   - 基础行情（OHLCV、市值、涨跌停、行业等）在 `EvalContext::load` 时无条件全量硬编码加载；
   - Tushare 扩展数据（Phase 1/2 及未来的 Phase 3）走外挂的 `LoadedColumns`，由各个上层调用点自行决定是否提前合并字段。
3. **上层入口各自为政，容易遗漏重复读盘**
   - `qsuite-combine` 训练/预测多因子 LGBM 模型时，循环对每个基因子调 `evaluate_on_panel_from`，每个引用 Tushare 字段的基因子各自重复读盘；
   - `bins/qfactor` 的批量 `eval` / `dedup`、以及 `qsuite-llm` 的 Gate 2 同样容易退回逐因子重复读盘。
4. **历史持久化产出（指纹、历史评估快照等）散落在业务循环中按需拉取**
   - `MiningSession` 在运行循环中临时查 `FactorStore`、缺指纹时临时重算，缺少统一的前置准备边界。

---

## 2. 目标架构：新增 `qsuite-data-engine` Crate

在 workspace 中新增独立库 crate **`crates/qsuite-data-engine`**，作为全系统**唯一**连接存储层（`qsuite-store`）与计算层（`qsuite-factor` / `qsuite-eval` / `qsuite-combine` / `qsuite-llm`）的数据准备与调度引擎，强制落地 **声明（Plan） → 准备（Prepare） → 纯计算（Pure Compute）** 三段式单向流。

### 核心设计目标

1. **最大化已加载数据的复用，压低昂贵的磁盘与解码开销**
   - 从磁盘加载 Parquet、校验 SHA256、解压列数据并完成复权与 PIT 对齐是计算链路中最昂贵的环节；`DataEngine` 作为全局数据持有者，必须在两个维度上消除重复加载：
     - **同阶段内多任务共享复用**：一批候选因子评测、`qcombine` 多基因子特征构建、批量 `qfactor eval` / `dedup` 共享同一份只读内存列，一次读盘供所有并发 worker 使用；
     - **跨阶段 / 跨轮次增量复用**：同一 `DataEngine` 在连续阶段切换（如第 $k$ 轮候选评测 → Gate 2 去重 → 第 $k+1$ 轮评测）中，通过列级 Diff 自动保留交集列与交易上下文（`to_keep = current ∩ request`），**零磁盘 I/O、零重复校验、零重复 PIT 展开**直接复用，仅对差集新增列读盘。
2. **内存严格有界**：每次阶段切换先释放差集旧列（`to_drop = current - request`）再加载差集新列，避免内存随运行轮次无限累积。
3. **计算前声明 + 编译期零隐式 I/O**：计算层彻底剥离 `qsuite-store` 依赖，所有数据需求前置声明，未声明列访问直接报错。

### 2.1 分层依赖图（所有箭头严格自上而下，省略 `qsuite-core` / `qsuite-storage`）

```mermaid
flowchart TD
    bins["bins/qfactor, bins/qbacktest (入口组装)"]

    subgraph L2["业务编排与评测层 (禁止依赖 qsuite-store)"]
        direction LR
        llm["qsuite-llm"] --> eval["qsuite-eval"]
        combine["qsuite-combine"] --> eval
    end

    de["qsuite-data-engine (唯一计算数据 I/O 边界)"]

    subgraph L4["底层能力层 (互不耦合)"]
        direction LR
        store["qsuite-store (Parquet)"]
        factor["qsuite-factor (纯计算内核, 零 I/O)"]
        fstore["qsuite-factor-store (SQLite)"]
    end

    bins --> L2
    L2 --> de
    eval --> factor
    de --> store
    de --> factor
    llm --> fstore
```

> **一目了然的隔离边界**：
> - **唯一读 `qsuite-store` 的计算数据入口**：`qsuite-data-engine`（以及 `bins` 在启动时构造 `DataStore` 传入 `DataEngine`）。
> - **彻底与 `qsuite-store` 断开的 crate**：`qsuite-factor`、`qsuite-eval`、`qsuite-combine`、`qsuite-llm`。
> - 所有 crate 共同依赖的纯基础层 `qsuite-core`（以及存储层依赖的 `qsuite-storage`）在图中省略，避免连线干扰。

### 2.2 为什么这条依赖链最干净
- **`qsuite-core` 不被污染**：继续保持纯业务领域模型（`SecurityId`、`TradeDate`、`Decimal`、原始行结构体），不塞入因子 DSL 或矩阵概念。
- **`qsuite-factor` 彻底变纯**：从 `Cargo.toml` 中**完全删除 `qsuite-store` 与 `arrow-array`**，物理上不可能碰磁盘或 Parquet，编译期杜绝任何运行中懒加载。
- **`qsuite-data-engine` 高度内聚**：把原来散落在 `qsuite-factor/src/panel.rs`、`panel/tushare.rs` 和 `qsuite-eval/src/universe.rs` 中的全部加载、复权、PIT 展开、股票池过滤、行业分组、交易限制构建收拢到一个地方。
- **`qsuite-eval`、`qsuite-combine`、`qsuite-llm` 彻底摆脱 `qsuite-store`**：只面向 `DataEngine` 提交声明（`DataPlan` / `FieldSet`），拿回只读内存数据做纯计算。

---

## 3. 类型拆分与各 Crate 分布总览

新增 `qsuite-data-engine` 后，核心类型需要按「纯内存契约」与「存储物化实现」做一次清晰拆分：

| Crate | 持有/负责的核心类型 | 明确迁出/移除的内容 |
|---|---|---|
| **`qsuite-core`** | `SecurityId`, `TradeDate`, `Decimal`, `SecurityInfo`, `TradeStatus`, `RiskStatus`, `DailyBar`, `DailyBasic`, `MoneyFlow`, `FinancialReport` 等原始领域类型 | 无变化 |
| **`qsuite-store`** | `DataStore`, `Manifest`, `visit_*_columns`（Parquet 列裁剪流式读取 + 缺列报错）, `read_*`（入库/校验用） | 无变化 |
| **`qsuite-factor`**（纯计算，零 I/O） | • `BuiltinField`, `Dataset`, **`FieldSet`**（新增，支持 `from_factor`/`from_checked`/`union` 与隐含依赖展开）<br>• `BoolVal`, `MISSING_GROUP`, `UniverseMask`<br>• **`PanelView`**（纯只读内存视图，暴露 `dates`/`securities`/`adj_factor`/行业分组及按 `BuiltinField` 查表的只读切片，**无 `DataStore`**）<br>• `FactorSpec`, `CheckedFactor`, `Program`, `evaluate_on_panel`（纯内存求值，缺列直接返回 `Err`）, `ops`, `ts_ops` | • **迁出到 `qsuite-data-engine`**：`MarketPanel::load*`、`panel/tushare.rs` 全部加载逻辑、`dataset_store: Option<DataStore>`<br>• **删除**：`evaluate_on_panel` 的 `loaded = None` 隐式读盘分支 |
| **`qsuite-data-engine`**（新增，唯一数据加载与内存管理边界） | • **`DataEngine`**（封装 `DataStore`，持有当前驻留的内存数据状态；每次收到新 `DataRequest` 时内部计算 **Diff：先释放不再需要的列 → 保留交集列 → 仅流式加载新增列**）<br>• **`DataRequest`**（统一声明本次计算所需的全部数据：时间窗 + `UniverseSpec` + 基准 + `FieldSet` + 是否需要回测交易上下文）<br>• **`DataView`**（对外暴露的只读内存数据视图，仅包含本次 `DataRequest` 声明的数据；可零拷贝投影为 `qsuite_factor::PanelView`；多线程只读共享）<br>• 行情复权填充 + Tushare 列裁剪流式填充 + 财务/事件 PIT 展开 + 股票池与交易限制构建 | 不负责回测模拟、指标计算或 LLM 编排 |
| **`qsuite-eval`**（纯评测，无 `qsuite-store`） | • `EvalConfig`, `NeutralizeMode`, `ExecPriceMode`<br>• 纯内存评测与去重函数（直接接收 `&DataView` 执行模拟、算指标、提指纹、做 Gate 2）<br>• `simulate`, `metrics`, `FactorEvalReport`, `FactorFingerprint`, `NeutralizedPanel`, `dedup` | • **迁出到 `qsuite-data-engine`**：`UniverseSpec`、`load_snapshot` / `load_panel_and_mask`、`Restrictions` 与价格/限制构建逻辑<br>• **移除**：直接依赖 `qsuite-store` |
| **`qsuite-combine`** | LGBM 特征拼接、训练、预测：收集全部基因子的 `FieldSet` 并集构造 `DataRequest` → 调 `engine.prepare(&req)` 拿 `&DataView` → 纯内存批量求值 | 移除直接依赖 `qsuite-store` 与逐因子隐式读盘 |
| **`qsuite-llm`** | `MineOrchestrator`：候选评测、`prepare`、Gate 2、`sync_accepted` 四个阶段各自构造 `DataRequest` → 调 `engine.prepare(&req)`（自动 Diff 复用上一阶段仍在内存中的交集列，先释放无用列，只读新增列）→ 并发纯计算 | 移除直接依赖 `qsuite-store` |
| **`qsuite-factor-store`** | 因子库持久化、`FactorFingerprint` 批量读取/写入（Phase C 可实现 `qsuite-data-engine` 或上层定义的 `HistoryStore` trait，避免循环依赖） | 无循环依赖 |
| **`bins/qfactor` / `bins/qbacktest`** | CLI 入口组装 `DataStore` → `DataEngine`，将 `&DataEngine` 注入给 `qsuite-eval` / `qsuite-combine` / `qsuite-llm` | 批量 `eval` / `dedup` 统一前置声明 `FieldSet` |

---

## 4. 关键拆分细节说明

### 4.1 统一对外视图与内部 Diff 调度

`DataEngine` 对外提供统一入口与只读数据视图：

```rust
let view: &DataView = engine.prepare(&request)?;
```

`DataEngine::prepare(&mut self, request: &DataRequest)` 内部基于**当前驻留状态 vs 本次 `request` 的 Diff** 完成最优化内存管理：

1. **网格比对（时间窗 / `warmup` / 股票池 / 基准）**：
   - 若网格变化（例如新因子需要更大 `warmup_days`）：先整体清空旧数据释放内存，再按新网格加载；
   - 若网格未变：进入增量 Diff 路径。
2. **先释后载的列级 Diff（内存严格有界，无需 LRU）**：
   - `to_drop = current_fields - request.fields`：**优先释放**不再需要的列，腾出物理内存后再读新列，压低切换瞬时峰值；
   - `to_keep = current_fields ∩ request.fields`：**原位零成本复用**（例如第 1 轮评测和第 2 轮评测都用 `turnover_rate`，或者刚评完候选立刻进入 Gate 2，交集列 0 读盘直接复用）；
   - `to_load = request.fields - current_fields`：仅对真正缺失的列做一次 Parquet 列裁剪流式直写。
   - 回测交易上下文（`prices`、`limits`、`obs_groups` 等）同样按 `request.need_sim_context` 纳入 Diff：连续两轮都需要则自动复用，不需要（如纯特征提取场景）则不加载或直接释放。
3. **编译期并发安全 + 严格缺列报错**：
   - `prepare(&mut self, ...)` 返回不可变借用 `&DataView`（`Sync`），Rust 借用检查器从编译期保证：只要还有计算线程在读 `&DataView`，就不可能触发下一次 `prepare` 淘汰列，**全程零锁、零引用计数开销**；
   - `DataView` 中严格只包含本次 `request` 声明的列，任何未声明列的访问直接返回 `Err(FactorError::DataError("field '<name>' is not loaded"))`。

### 4.2 客观市场数据与因子库历史产出的职责边界

系统中的持久化数据天然分为两层：
- **客观市场数据（`qsuite-store` Parquet）**：行情、复权、行业分类、Tushare 基本面/资金流/财务/事件等，统一由 **`qsuite-data-engine`** 负责声明、Diff 复用与按列物化。
- **研究产出数据（`qsuite-factor-store` SQLite）**：已入库因子的表达式记录（`FactorRecord`）、去重指纹（`FactorFingerprint`）与历史评估报告（`FactorEvalReport`）。由于 `qsuite-factor-store` 依赖 `qsuite-eval`，`qsuite-data-engine` 不反向依赖 `qsuite-factor-store`（避免循环依赖），而是在上层编排入口（`qsuite-llm`、`bins/qfactor`）进入阶段前：
  1. 一次性从 `FactorStore` 批量查出当前所需的历史记录与已有指纹；
  2. 对缺失指纹的历史因子，汇总其 `FieldSet` 统一交给 `DataEngine::prepare` 一次性补算，避免在业务循环中零散查库或逐个重读 Parquet。

---

## 5. 分阶段演进路线

### Phase A：新建 `qsuite-data-engine` + 切断计算层 I/O 后门 + 全入口收口（最高优先级）
1. 创建 `crates/qsuite-data-engine`，迁入 `MarketPanel` 加载逻辑、`panel/tushare.rs`、以及 `qsuite-eval/src/universe.rs` 中的数据加载与 `UniverseSpec`；
2. 在 `qsuite-factor` 新增 `FieldSet` 与纯只读 `PanelView`，**删除 `MarketPanel.dataset_store` 与 `qsuite-factor` 对 `qsuite-store`/`arrow-array` 的依赖**，删除 `evaluate_on_panel` 的隐式读盘分支；
3. `qsuite-eval`、`qsuite-combine`、`qsuite-llm`、`bins/qfactor` 全部切到 `DataEngine` 前置声明模式（一次性解决 `qsuite-combine`、批量 `qfactor eval`、`qfactor dedup` 以及 `qsuite-llm` 全部阶段的重复读盘）。

### Phase B：基础行情列（`daily_bar`）统一纳入 `FieldSet` Diff 裁剪
1. `qsuite-store` 为 `daily_bar` 补齐 `visit_daily_bar_columns` 列裁剪流式读取；
2. 将基础行情特征列（`adj_open`、`adj_high`、`adj_low`、`adj_close`、`adj_vwap`、`adj_volume`、`amount`、`cap`、`circ_cap`、`raw_close`、`pre_close`、`limit_up`、`limit_down`、`list_days`、`is_st`、`has_price_limit`）全部纳入 `DataEngine::prepare` 的统一列级 Diff 管理，不再随交易上下文无条件全量加载；
3. 交易上下文仅保留回测模拟必需的 `prices`、`limits`、`mask`、`obs_groups`、`adj_factor`、`trade_status`，基础常驻内存预计从 **2.14 GiB 压降至 ~0.8~1.0 GiB**。

### Phase C：历史持久化派生数据前置化
- 统一梳理 `qsuite-llm`（`prepare` / Gate 2 / `sync_accepted`）与 `bins/qfactor dedup` 中对 `FactorStore` 指纹/面板的批量前置拉取与缺失补算，消除循环内零散数据库访问。

---

## 6. 验收标准

1. **编译期架构铁律验收**
   - `crates/qsuite-factor/Cargo.toml`、`crates/qsuite-eval/Cargo.toml`、`crates/qsuite-combine/Cargo.toml`、`crates/qsuite-llm/Cargo.toml` 中不再直接依赖 `qsuite-store`；
   - `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test` 全量通过。
2. **数值正确性验收（bit-exact）**
   - 真实行情库 Golden Diff：单因子评测、多因子合成（`qcombine`）、挖矿流程（含 Gate 2）与改造前 100% 逐位一致；
   - 缺列单测：Parquet 缺列、未在 `FieldSet` 声明的列访问均显式返回 `Err`，绝不动态重载或静默补 `NaN`。
3. **性能与内存回归**
   - 验证 `qsuite-combine` 多因子合成与批量 `qfactor eval` 读盘次数从 $O(N)$ 降为 $O(1)$；
   - Phase B 完成后复测 `ctx_only` 基础常驻与 4 并发峰值内存。
