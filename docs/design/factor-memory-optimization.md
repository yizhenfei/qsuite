# 因子评测内存优化设计方案（Parquet 列裁剪与无损瘦身）

> **部分设计已被替代**。早期调度和缓存预算以[任务与算力模型](task-compute-model.md)、[计量与调度](compute-accounting-and-scheduler.md)、[快照与缓存隔离](snapshot-isolation-and-equivalence.md)为准。历史示例仅供追溯。

## 1. 背景与实测基线

在调大因子挖掘每批候选数量（`batch_size`）后，`qfactor` 进程内存占用迅速突破 16 GiB。
我们在本机真实行情库（`all_stock`，`2018-01-01 ~ 2026-12-04`，`warmup = 60`，约 2,220 交易日 × 5,500 只股票 ≈ 1,220 万单元格）上使用独立 release 进程配合 `/usr/bin/time -l` 实测了 `peak memory footprint`：

| 场景 | 并行度 | 峰值内存 (`peak memory footprint`) | 相对 `EvalContext` 增量 |
|---|---:|---:|---:|
| `ctx_only`（仅加载 `EvalContext` + `MarketPanel`） | 0 | 2.56 GiB | 基准 |
| `ohlcv_1`（纯行情因子） | 1 | 3.23 GiB | +0.67 GiB |
| `ohlcv_4`（4 个纯行情因子并行） | 4 | 4.47 GiB | +1.91 GiB |
| `daily_basic_1`（引用 `daily_basic`） | 1 | 8.27 GiB | **+5.71 GiB** |
| `daily_basic_4`（4 个 `daily_basic` 因子并行） | 4 | **16.50 GiB** | **+13.94 GiB** |
| `money_flow_1`（引用 `money_flow`） | 1 | 8.95 GiB | **+6.39 GiB** |
| `mixed_4`（OHLCV + `daily_basic` + `money_flow` + `margin/fin`） | 4 | **14.38 GiB** | **+11.82 GiB** |

### 根因定位

1. **Tushare 日频大表整区间全列加载 + `Vec` 扩容放大**
   - `qsuite-store` 的 `read_*_range`（`crates/qsuite-store/src/store.rs`）会按年读出完整 Rust 行结构体并 `extend` 合并成一个巨型 `Vec<Row>`：
     - `daily_basic`：1,044.8 万行 × 208 B = 2.07 GiB 净数据；
     - `money_flow`：1,044.5 万行 × 232 B = 2.31 GiB 净数据；
     - `margin_trading`：598.4 万行 × 120 B = 0.68 GiB 净数据。
   - 即使因子只用到其中 1 列（例如 `pe_ttm`），也会反序列化全表 12~15 列；且 `Vec::new()` 逐年 `extend` 在突破 800 万行时触发 2 倍扩容，叠加 Parquet/Arrow 解压缓冲，导致**单线程瞬间峰值高达 +5.7 ~ 6.4 GiB**。
2. **批次评测无并发上限**
   - `MineOrchestrator`（`crates/qsuite-llm/src/orchestrator.rs`）对本批全部 `survivors` 直接 `scope.spawn(...)`，有多少候选因子就同时开多少线程。多个线程同时触发 Tushare 读表与 AST 计算时，内存峰值呈线性乘倍放大。
3. **单线程拷贝与常驻冗余**
   - 每个并发线程构造 `Sample` 时会拷贝整份 `obs_groups`（~186 MiB）；
   - 符号翻转与 Gate 1→2 面板提取会重跑整个表达式和读盘；
   - `MarketPanel` / `EvalContext` 中保留了表达式不可引用的 5 张矩阵及偏宽的离散分组编码。

---

## 2. 设计目标与非目标

### 目标
1. **100% 数值无损（bit-exact）**：不引入 `f32` 或任何精度降级，所有因子评估报告（IC、RankIC、每日收益、换手、指纹、Gate 2 相关性）与优化前逐位一致。
2. **Parquet 列裁剪 + 流式直写 + 批次内只读共享**：彻底消灭 `Vec<Row>` 中间层与跨年扩容峰值；同一批次内多个并发因子共享同一份按需加载的只读内存表，批次结束后直接释放。
3. **严格的缺失列错误语义（无动态重新加载）**：
   - **加载期（Parquet → 内存表）**：请求读取的任意列在 Parquet 文件 schema 中不存在时，必须显式报错；
   - **求值期（引擎 → 已剪裁内存表）**：表达式访问的列若在经过列裁剪的内存数据表中不存在，必须显式报错，**不做动态重新加载**，禁止 panic 或静默回退为 `NaN`。
4. **内存峰值与 `batch_size` 解耦**：即使调大每批挖掘因子数量，峰值内存也稳定封顶在可控区间。

### 明确非目标（本次不做）
- **不做跨批次 Tushare 列缓存与 LRU 淘汰**（仅在单次批次作用域内只读共享，批次结束即释放；跨批缓存留待后续按实测耗时需求再独立评估）。
- **不做被剪裁列的动态按需补加载**（内存数据表在加载时即确定列集合，求值期只读不写）。
- **不做 `MiningSession.panels` 的 LRU 或 `f32` 压缩**。
- **不修改磁盘 Parquet 文件格式与 manifest 结构**，保持与现有行情库完全兼容。

---

## 3. 任务拆解与详细设计

按优先级分为 **P0（核心必做）**、**P1（高性价比配合）**、**P2（常驻瘦身）** 四个独立任务，可按阶段交付并逐项验收。

---

### Task 1（P0）：Parquet 列裁剪 + 按 `RecordBatch` 流式直写矩阵

#### 3.1 `qsuite-store` 新增按列流式投影读取能力
在 `crates/qsuite-store` 为分区日频数据集（`daily_basic`、`margin_trading`、`money_flow`、`fund_share`）新增通用流式投影读取接口，例如：

```rust
pub fn visit_daily_basic_columns(
    &self,
    start_year: i32,
    end_year: i32,
    columns: &[&str],
    visitor: impl FnMut(&RecordBatch) -> Result<(), StoreError>,
) -> Result<(), StoreError>
```
（`margin_trading`、`money_flow`、`fund_share` 同构，共享内部通用辅助函数 `visit_partitioned_columns`。）

执行流程如下：
1. **Manifest 查找与年份过滤**：复用现有分区校验逻辑；若整表不在 manifest 中，仍返回 `StoreError::InvariantViolation("<name> missing from manifest")`，保留 `qsuite-factor` 现有的「整表缺失打印 warning 并置 NaN」行为。
2. **文件完整性校验**：对命中 `start_year..=end_year` 的每个年度分区，先执行 `verify_file_integrity`（校验 `byte_size` 与 `sha256`），安全语义不降级。
3. **严格列存在性校验与 `ProjectionMask` 构建**：
   - 合并必选键列 `["security_id", "trade_date"]` 与调用方请求的 `columns`（去重并保持确定顺序）。
   - 读取 Parquet 文件的 `arrow_schema`（`ParquetRecordBatchReaderBuilder::schema()`）。
   - **逐一检查所有请求列名是否存在于 schema 中**：
     - 只要有任何一个列名不存在，**立即返回错误**：
       `StoreError::InvariantViolation(format!("missing column '{col}' in table '{table}' ({path})"))`
     - **严禁静默忽略、严禁补 `NaN`、严禁回退整表读取**。
   - 依据校验通过的列索引构造 `ProjectionMask::roots(parquet_schema, indices)`，并将单次 `RecordBatch` 大小设为合理批次（如 `65_536` 行，单批仅占几 MiB）。
4. **逐年、逐批回调**：
   - 顺序迭代 `ParquetRecordBatchReader`，将每个 `RecordBatch` 交给 `visitor`；
   - 当前批次处理完即自动释放，当前年度文件读完即关闭，**全程不构造任何 `Vec<Row>`**。

#### 3.2 `qsuite-factor` 字段到 Parquet 列名的精确映射与流式填充
在 `crates/qsuite-factor/src/panel/tushare.rs` 中，将 `DailyBasic`、`MarginTrading`、`MoneyFlow`、`FundShare` 四个数据集的加载逻辑从 `read_*_range` + `populate_daily` 替换为流式列裁剪填充：

1. **字段 → Parquet 列名映射（含复合派生字段）**：
   - `DailyBasic`：
     - `TurnoverRate` → `["turnover_rate"]`
     - `TurnoverRateF` → `["turnover_rate_f"]`
     - `Pe` / `PeTtm` / `Pb` / `Ps` / `PsTtm` / `DvRatio` / `DvTtm` → 同名列
     - `FreeCap` → `["free_share"]`（填充时计算 `panel.raw_close[cell] * shares as f64`）
   - `MarginTrading`：
     - `MarginBalance` / `MarginBuy` / `MarginRepay` / `ShortBalance` → 同名列
     - `ShortVolume` / `ShortSellVolume` / `ShortRepayVolume` → 同名列（填充时除以 `panel.adj_factor[cell]`）
   - `MoneyFlow`：
     - `MfBuyElgAmount` → `["buy_elg_amount"]`、`MfSellElgAmount` → `["sell_elg_amount"]`
     - `MfBuyLgAmount` → `["buy_lg_amount"]`、`MfSellLgAmount` → `["sell_lg_amount"]`
     - `MfNetAmount` → `["net_mf_amount"]`
     - `MfNetVol` → `["net_mf_vol"]`（除以 `panel.adj_factor[cell]`）
     - `MfMainNetAmount`（复合字段）→ `["buy_elg_amount", "buy_lg_amount", "sell_elg_amount", "sell_lg_amount"]`
     - `MfMainNetVol`（复合字段）→ `["buy_elg_vol", "buy_lg_vol", "sell_elg_vol", "sell_lg_vol"]`（`i128` 求净值后除以 `panel.adj_factor[cell]`）
   - `FundShare`：
     - 对应字段 → `["fund_share"]`（仅 `SecurityType::Etf` 有效，除以 `panel.adj_factor[cell]`）

2. **列类型校验与 bit-exact 数值转换**：
   - 在处理每个 `RecordBatch` 前，按列名取 Arrow 列并校验物理类型（`Decimal64Array` / `Int64Array` / `StringArray` 等），类型不匹配同样返回显式 `FactorError` / `StoreError`。
   - `Decimal64Array`（精度/小数位 `scale` 来自 schema）直接按 `raw_i64 as f64 / 10_f64.powi(scale as i32)` 转换，与原 `Decimal::mantissa() as f64 / 10_f64.powi(scale as i32)` 完全位级一致。
   - 复合字段 `MfMainNetAmount` 在整数定点数域先完成 `(buy_elg + buy_lg) - (sell_elg + sell_lg)`（使用 `i128` 防溢出）再统一除以 `10_f64.powi(scale)`，保证与原 `Decimal` 加减法结果完全一致。
   - 保留全部现有业务过滤规则：`panel.dates.binary_search`、`panel.securities.binary_search_by_key`、`listed()` 检查、`daily_basic` 停牌日（`trade_status != Some(Trading)`）置 `NaN`。

3. **批次作用域内只读共享与求值期严格契约（无动态重载）**：
   - 将 `tushare::Columns` 封装为只读内存数据表（如 `TushareSlice` / `LoadedColumns`），并拆出两层入口：
     - **批次路径（`MineOrchestrator` 候选评测、`MiningSession::prepare` 指纹批量计算）**：
       1. 在启动 worker pool 前，先静态扫描本批全部待测因子的编译结果，收集所需的 Tushare `BuiltinField` 并集；
       2. 一次性执行列裁剪流式加载，得到本批共享的只读 `LoadedColumns`（未被本批任何因子引用的列不会进入内存）；
       3. 所有并发 worker 只读共享这份 `&LoadedColumns`（无锁、零重复读盘、零多份拷贝）；
       4. 本批全部因子评测完成后，直接 `drop(loaded_columns)` 释放，**不跨批缓存、不做 LRU**。
     - **单因子路径（`qfactor eval` / `evaluate_on_panel` / Gate 2 单独重算已入库因子）**：
       - 静态收集该单个因子的所需字段 → 列裁剪加载临时 `LoadedColumns` → 求值完立即释放。
   - **求值期访问被剪裁列必须报错（不做动态重新加载）**：
     - `engine.rs` 的 `Data::field()` 改为返回 `Result<Data<'a>, FactorError>`；
     - 查 `loaded_columns` 时，若目标 `BuiltinField` 不在已剪裁的内存数据表中（包括 `forecast_is_loss`），**直接返回 `Err(FactorError::DataError("field '<name>' is not present in loaded dataset"))`**，消灭原有的索引 panic / `unwrap()`，且**绝不触发动态重新加载或补 `NaN`**。

4. **小表处理**：
   - `FinancialReport`（38 MB）、`Forecast` / `Express` / `ShareFloat` / `HolderTrade` / `Repurchase` / `PledgeStat` / `HolderNumber`（均 1~7 MB）本身在内存中的净占用很小且需要全历史 PIT 排序展开，本次保持现有读取逻辑不变，但同样纳入批次 `LoadedColumns` 共享（同一批内多个因子用到财务/事件字段时也只展开一次、批次结束即释放）。

- **预期收益**：单次加载 `daily_basic` / `money_flow` 的额外内存峰值从 **+5.7~6.4 GiB 降至 ~0.1~0.2 GiB**；同一批次内多个并发因子只读共享一份裁剪后的内存列（每字段 ~93 MiB），不重复读盘也不多份驻留，批次结束即全部归还。

---

### Task 2（P0）：批次评测增加可配置并发上限（Worker Pool）

- **改动位置**：`crates/qsuite-storage/src/config.rs`、`bins/qfactor/src/lib.rs`、`bins/qfactor/src/mine.rs`、`crates/qsuite-llm/src/orchestrator.rs`。
- **设计**：
  1. **配置来源（机器级配置，而非写入 `MineConfig`）**：
     - 在系统配置 `qsuited.toml`（`ConfigFile`）新增可选配置段（与 `[lightgbm]`、`[storage]`、`[tushare]` 并列）：
       ```toml
       [factor]
       max_eval_concurrency = 4
       ```
     - 放在 `qsuited.toml` 而非 `MineConfig` 的原因：并发上限属于**本机硬件/内存资源配置**，且不会改变 `MineConfig::config_hash()`（调整并发度不影响 `--resume` 已有挖矿任务，也无需在每个挖矿任务配置里重复填写）。
     - 同时在 `qfactor mine` 提供可选 CLI 覆盖项 `--eval-concurrency <N>`；最终生效优先级为：**CLI 参数 > `qsuited.toml` 的 `[factor].max_eval_concurrency` > 默认值 `available_parallelism().min(4)`**，均校验 `>= 1`。
  2. **统一约束两处并发入口**：
     - `MineOrchestrator` 批次候选评测（当前第 416~421 行）：将无界 `for pending in survivors { scope.spawn(...) }` 改为固定大小的 worker pool（并发数 = `max_eval_concurrency.min(survivors.len())`）；
     - `MiningSession::prepare` 批量补算已入库因子指纹（当前第 675 行）：同样统一受 `max_eval_concurrency` 约束（不再在多核机器上直接拉满 `available_parallelism()`）。
- **预期收益**：无论 `batch_size` 调到 20 还是 50，评测期并发线程数均受配置硬上限约束，峰值内存与 `batch_size` 彻底解耦。

---

### Task 3（P1）：单线程评测零拷贝与信号复用

- **改动位置**：`crates/qsuite-eval/src/universe.rs`、`crates/qsuite-llm/src/orchestrator.rs`。
- **设计**：
  1. **`Observation.groups` 零拷贝借用**：`Observation<'a>` 中将 `pub groups: Vec<Option<usize>>` 改为借用切片 `pub groups: &'a [Option<usize>]`（直接指向 `EvalContext.obs_groups[t]`），不再每个线程克隆整份分组矩阵。
  2. **复用已计算信号矩阵**：在 `evaluate_candidate` 中：
     - 首次 `evaluate_on_panel` 产出的信号矩阵保留在局部；
     - 若触发符号翻转（`should_flip_sign`），直接对已有信号矩阵逐元素取负后调用 `evaluate_signal_matrix` 重跑 `simulate`（保持 A 股非对称交易约束完全正确），**不再重跑 AST 与 Parquet 读盘**；
     - 若通过 Gate 1，直接基于已有的最终信号矩阵提取 `NeutralizedPanel` 与 `FactorFingerprint`，**不再重跑第三遍 AST 与 Parquet 读盘**。
- **预期收益**：每个并发线程省下 **~186 MiB**（4 并发省 **~740 MiB**），且消除符号翻转和 Gate 1 通过因子的 1~2 次重复读盘与计算。

---

### Task 4（P2）：`MarketPanel` 与 `EvalContext` 基础常驻无损瘦身

- **改动位置**：`crates/qsuite-factor/src/panel.rs`、`crates/qsuite-eval/src/universe.rs`。
- **设计**：
  1. **释放表达式不可引用的 5 张矩阵**：`raw_open`、`raw_high`、`raw_low`、`last_adj_close`、`volume(i64)` 在 `BuiltinField` 中未暴露给因子表达式。建完 `EvalContext.prices` 与 `limits` 后调用 `panel.release_eval_only_fields()` 清空并 `shrink_to_fit()`，释放 **~460 MiB**。
  2. **无损压缩行业分组编码**：行业总数仅数百个，将 `MarketPanel` 的 3 份 `Vec<Option<u32>>`（8 B/cell）与 `EvalContext.obs_groups` 的 `Option<usize>`（16 B/cell）统一改为 `u16`（`u16::MAX` 表示缺失，支持最多 65,534 个分组，完全无损），从 ~466 MiB 压至 ~70 MiB，省 **~400 MiB**。
  3. **压缩 `Restrictions`**：4 个 `bool`（4 B）改为 `u8` bitflags（1 B），省 **~35 MiB**。
- **预期收益**：基础常驻内存从 **2.56 GiB 降至 ~1.6 GiB**（净省 ~0.9 GiB）。

---

## 4. 预期内存收益汇总（无缓存、全 `f64` 精度）

基于 `all_stock`（2018~2026，4 并发）的实测基线推算：

| 阶段 | `ctx_only` 基础常驻 | 4 并发 `daily_basic` / `mixed` 峰值 | 相对现状降幅 |
|---|---:|---:|---:|
| **当前 `main`** | 2.56 GiB | **14.4 ~ 16.5 GiB**（大 `batch_size` 更高） | 基准 |
| **完成 P0（Task 1 + 2）** | 2.56 GiB | **~4.8 ~ 5.5 GiB**（与 `batch_size` 解耦） | **-66% ~ -70%** |
| **完成 P0 + P1（+ Task 3）** | 2.56 GiB | **~4.1 ~ 4.8 GiB** | **-70% ~ -75%** |
| **完成 P0 + P1 + P2（+ Task 4）** | **~1.6 GiB** | **~3.2 ~ 3.9 GiB** | **-75% ~ -80%** |

---

## 5. 正确性与性能验收方案

### 5.1 缺失列报错专项测试（离线单测）
在 `qsuite-store` 与 `qsuite-factor` 新增单元测试，覆盖「加载期」与「求值期」两层缺失列校验：
- **加载期（Parquet schema 缺列）**：
  - 向 `visit_*_columns` 传入不存在的列名（如 `"nonexistent_col"`），断言返回 `Err(StoreError::InvariantViolation(_))` 且错误信息包含缺失列名与表名；
  - 构造缺少某个业务列（或缺少键列 `trade_date`）的 Parquet 文件，调用 `evaluate_on_panel` 引用对应 `BuiltinField`，断言返回 `Err(FactorError::Store(_))`，**不会静默返回 `NaN`**；
  - 对比测试：整表不在 `manifest.json` 中时，仍按既有契约输出 warning 并返回 `NaN`。
- **求值期（已剪裁内存表缺列，验证无动态重载）**：
  - 显式加载仅包含 `{TurnoverRate}` 的裁剪后 `LoadedColumns`，然后传入引用 `PeTtm`（或 `EvtForecastIsLoss`）的因子表达式调用求值接口，断言直接返回 `Err(FactorError::DataError(_))`，**不会触发动态重新加载、不会 panic、不会补 `NaN`**。
- **批次共享验证**：
  - 同一批次多个并发因子共享同一份 `&LoadedColumns`，验证所有因子结果与单因子独立评测 bit-exact 一致，且批次结束后引用归零释放。

### 5.2 数值 bit-exact Golden Diff 验收（真实行情库）
在开始改代码前，用当前 `main` 对真实行情库运行一组覆盖全部路径的因子并落盘 Golden 快照：
- 覆盖范围：纯 OHLCV、行业中性化、`daily_basic`（含 `free_cap`）、`money_flow`（含复合字段 `mf_main_net_amount`、`mf_main_net_vol`）、`margin_trading`（含 `short_volume` 复权除数）、`fund_share`、负向符号翻转因子、Gate 2 两两相关性。
- 优化完成后重新运行，断言以下所有字段 **bit-exact 一致（误差 = 0）**：
  - `FactorEvalReport` 全部汇总指标、逐日 `daily` 收益序列、逐期 `ic_series`；
  - `FactorFingerprint.data: Vec<i8>`；
  - `exact_rank_corr` 数值。

### 5.3 离线边界单测
- 同一份测试 Parquet 分别走旧 `read_*_range` 与新流式列裁剪，验证单列、多列、复合列、跨年分区、停牌置 `NaN`、未上市/退市过滤、文件 `sha256` 校验结果 100% 一致；
- 符号翻转信号复用 vs `negate_factor_toml` 重算对比测试；
- Worker pool 并发度边界测试（`survivors = 0 / 1 / 4 / 16`，结果顺序与确定性不受并发度影响）。

### 5.4 内存回归基准与工程门禁
- 使用 `/usr/bin/time -l` 复测 `ctx_only`、`ohlcv_4`、`daily_basic_4`、`money_flow_1`、`money_flow_4`、`mixed_4` 及 16 因子批次，确认峰值内存落入目标区间；
- 全量通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`。
