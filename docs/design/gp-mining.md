# 强类型遗传编程（STGP）全局因子挖掘全栈设计

强类型遗传编程（STGP）在挖掘靶场中搜索可解释的因子表达式。

相关既有设计参见：[全局因子库与挖掘靶场架构设计](global-factor-mining.md)、[因子表达与计算设计](factor-compute.md)、[因子评测设计](factor-eval.md)、[LLM 自动因子挖掘](llm-gen.md)、[GRU 时序神经网络因子挖掘](gru-mining.md)、[挖掘指纹筛选与任务记账](mining-worker-screen.md)、[任务与算力调度架构](task-compute-model.md)、[外部策略研究仓库与 `qsuite` CLI](external-repo-cli.md)。

## 1. 定位、分层架构与既有设计一致性对照

### 1.1 业务定位与边界

GP 挖掘作为全局「因子库」（`研究 → 因子库`）下的第三条自动因子生产产线，与 **LLM 公式挖掘（`llm`）** 和 **纯行情 GRU 挖掘（`gru`）** 平级，统一绑定启用中的闭合**挖掘靶场（`MiningRange`）**：

| 产线 | 产物形态 | 优势 | 典型短板 |
| --- | --- | --- | --- |
| LLM 公式挖掘 (`llm`) | 可解释公式 (`expr`) | 经济学先验强、跨字段结构跳跃 | 单次吞吐小、依赖外部 API 额度 |
| 纯行情 GRU 挖掘 (`gru`) | 黑盒权重 (`gru` CAS blob) | 端到端捕捉复杂非线性时序 | 可解释性弱、偏重算力/GPU |
| **STGP 遗传编程 (`gp`)** | **可解释公式 (`expr`)** | **零 Token 成本、纯 `qworker` CPU 批量搜索非线性组合与已有因子杂交** | **缺乏经济先验，须严控过拟合与公式膨胀** |

首期已确认的三项产品边界：

1. **独立引擎 + 三种初始种群模式**：与 LLM / GRU 平级挂载于全局 `MiningRange`，同时支持**纯随机冷启动（`random`）**、**混合种子演化（`hybrid`，默认）**与**纯种子杂交（`seed_only`）**。
2. **首期市场域聚焦 A 股截面（`cn_a`）**：底层产生式规则表直接以 `MarketMask` 为唯一真源过滤字段与算子，天然为后续 `crypto` 时序域保留扩展口（首期对 `crypto` 靶场提交请求返回 `400 Bad Request`）。
3. **一步到位全栈设计**：覆盖纯算法库、SQLite 存储迁移、分布式 `qworker` 协议与调度、REST API / RBAC、远程 `qsuite` CLI 与 Web 控制台。

所有最终通过门控入库的因子统一写入 `factors(kind = 'expr', source = 'gp', discovery_end_date = range.end_date)` 与 `mining_range_factors(origin = 'gp')`（跨靶场复用按 `MIN(existing, range.end_date)` 单调收紧）。

### 1.2 分层拓扑架构

```mermaid
flowchart TB
    subgraph ClientLayer["接入层"]
        Web["Web 控制台 (因子库 / 挖掘靶场 / 任务中心)"]
        Cli["远程薄 CLI (qsuite gp / factor / tasks)"]
    end

    subgraph ControlPlane["qsuited 控制面 (零全量面板驻留)"]
        API["HTTP API + Bearer RBAC"]
        Mgr["JobManager / GpRunner (按代编排 + 断点续跑)"]
        Sched["ComputeScheduler (流式切片 / SupplyForecast / 核秒记账)"]
        Gen["qsuite-gp (STGP 生成 / 化简 / 交叉变异 / 锦标赛)"]
        Pool[("db/qsuite.db 单池 SqlitePool")]
        CAS[("CAS blobs/ (压缩指纹)")]
    end

    subgraph ComputePlane["qworker 无状态算力面 (零 SQLite / 零出网)"]
        Fast["EvalGpBatch (CSE + ForwardReturns 快筛 + 指纹)"]
        Screen["CurateScreen (分片粗筛 / 零重复热命中)"]
        Full["EvalCandidates + ExactDedup (Gate 1/2 精筛)"]
    end

    Web --> API
    Cli --> API
    API --> Mgr
    Mgr <--> Gen
    Mgr --> Pool
    Mgr --> CAS
    Mgr --> Sched
    Sched -->|"批量求值与指纹附件"| Fast
    Sched -->|"分片修订 + 增量"| Screen
    Sched -->|"精英 Hall-of-Fame Top-K"| Full
    Fast -->|"RankIC / 子期稳健 / rho_1d / 指纹"| Mgr
    Screen -->|"r_max 排斥圈粗相关"| Mgr
    Full -->|"完整模拟报告 + 精确去重结论"| Mgr
    Mgr -->|"短 write_tx 原子提交精英"| Pool
```

### 1.3 与既有设计的一致性与差异对照

| 维度 | 与既有设计保持一致 | 本次 GP 挖掘新增 / 差异 |
| --- | --- | --- |
| **靶场与时间防火墙** | 严格绑定启用中 `MiningRange` 闭合 `[start_date, end_date]`；入库打标 `discovery_end_date = range.end_date`（跨靶场 `MIN` 收紧）；下游 `Study` 留出段物理不可见 | 在靶场内按日历跨度切分为 `evo_train`（演化可见）与 `evo_val`（演化期盲化、精英提拔前一次性熔断） |
| **AST 与静态类型** | 复用 `qsuite-factor` 的 `(Shape, ValueType)`、`MarketMask`、`check_factor_for_market` 及三重哈希（`canonical_hash` / `rank_equiv_hash` / `skeleton_hash`） | 新增独立纯算法 crate `qsuite-gp`，以类型规则为唯一真源构建产生式表，保证 100% 生成/交叉/变异合法 |
| **批量求值与去重** | 复用 `EvalBatch::with_shared_expressions`（CSE）、`ForwardLease`、`CurateScreen` 分片粗筛、`EvalCandidates`、`ExactDedup` 与 `auto_flip_sign` | 新增轻量快筛原语 `ComputeKind::EvalGpBatch`（仅跑 IC、子期稳健性、1 日秩自相关与指纹，不跑重型组合模拟） |
| **任务与持久化** | 共享 `tasks` 主表、单池 `SqlitePool`、`*_in(tx, ...)` 原子事务、`task_checkpoints` 断点续跑、`SupplyForecast` 与 `add_task_core_secs_in` | `tasks` 新增 `TaskKind::Gp ("gp")`；`factor` Schema 升至 `v26`（`gp_mining_runs` 共享 `task_id` 主键且不冗余父表状态列；过程种群不入 `factors`） |
| **顶栏与前端交互** | 维持 `研究 ▾` / `任务与算力 ▾` / `维护任务 ▾` 三大一级菜单，复用深色设计系统、`ConsoleUI.tsx` 强类型共享词典与 `FactorDrawer` | `挖掘任务` 类型筛选扩展为 `全部 / LLM 公式 / GRU 神经 / GP 演化`；新增 `NewGpRunModal` 与 `GpRunDrawer`（含内嵌演化曲线与精英审计表） |

### 1.4 Workspace Crate 职责矩阵

| Crate / 路径 | 职责与改动说明 |
| --- | --- |
| `crates/qsuite-factor-types/src/gp.rs` | 新增纯数据契约（`GpSeedMode`、`GpFieldGroup`、`GpConfig`、`GpEvolutionConfig`、`GpComplexityConfig`、`GpSplitConfig`、`GpFitnessConfig`、`GpGenerationStats`、`GpEliteOutcome` 等），零计算引擎与 DB 依赖。 |
| `crates/qsuite-gp` | **新建纯库 crate**（`unsafe_code = "forbid"`，仅依赖 `qsuite-core`、`qsuite-factor`、`qsuite-factor-types`、`rand`、`rand_chacha`）：类型安全产生式表、Ramped Half-and-Half / 种子 / Building-Block 生成器、代数化简、类型安全交叉/变异/提升算子、谱系追踪、锦标赛与双层锦标赛选择、可序列化演化状态（支持 `task_checkpoints` 断点续跑）。 |
| `crates/qsuite-storage` | `TaskKind` 新增 `Gp`（SQLite 文本 `"gp"`）；`tasks.kind` 无表级 `CHECK`，无需重建 `tasks` 表。 |
| `crates/qsuite-factor-store` | Migration `v26: gp_mining`（`disable_foreign_keys: true`）：放宽 `factors.source` 与 `mining_range_factors.origin` 纳入 `'gp'`；新增 `gp_mining_runs`（`PK = FK tasks.task_id`）、`gp_generation_stats`、`gp_mining_elites`；新增 `store/gp.rs` 暴露 `*_in(tx, ...)` 原子原语。 |
| `crates/qsuite-worker-proto` | `EvalGpBatch` 返回候选指标和训练指纹。表达式与归档模型的存量指纹均由算力节点计算，压缩指纹和模型走 `#[serde(skip)]` 帧尾 `blobs` 附件。 |
| `bins/qworker` | 实现 `EvalGpBatch` 执行器：复用 `JobDataSession`、`EvalBatch::with_shared_expressions` 与 `ForwardLease`，仅输出快筛指标与达标个体指纹，保持纯无状态定位（不依赖 `qsuite-gp`、不链接 SQLite、不打包出网客户端）。 |
| `crates/qsuite-research/src/gp.rs` | 编排 GP 演化主循环、按代次 `CurateScreen` 排斥圈粗筛、Hall-of-Fame `evo_val` 一次性熔断、可选 `WindowProbe`、`EvalCandidates` + `ExactDedup` 精筛与短事务原子入库；零拓扑感知，全部计算经 `ComputeBackend` 流式派发。 |
| `crates/qsuite-jobs` | `WorkloadId::GpRun(i64)`；新增 `manager/gp.rs` 负责提交校验、暂停/恢复/取消、断点持久化、`SupplyForecast`、`add_task_core_secs_in` 与 `wait_reason` 幂等登记/清零。 |
| `bins/qsuited` | 新增 `/api/gp-runs` 及 `/api/mining-arenas/{target}/gp-runs/**` 路由；扩展 `auth.rs` Bearer RBAC；`MiningArenaDetail` / `MiningArenaModelStats` / 因子列表查询兼容 `gp`。 |
| `bins/qsuite` | 薄远程 CLI 新增 `qsuite gp start|list|show|pause|resume|cancel`；严守 `QSUITE_CLI_FORBIDDEN_DEPS`（零计算与 DB 依赖）。 |
| `web/` | 扩展 `types.ts`、`client.ts`、`routes.ts`、`taskLabels.ts`、`ConsoleUI.tsx`、`JobsView.tsx`、`MiningRangeDetailView.tsx`、`FactorsView.tsx`、`FactorDrawer.tsx`，新增 `NewGpRunModal.tsx` 与 `GpRunDrawer.tsx`。 |
| `scripts/check-invariants.py` | 将 `qsuite-gp` 纳入 `QSUITE_CLI_FORBIDDEN_DEPS` 与 `QWORKER_FORBIDDEN_DEPS`（生成与演化留控制面，`qworker` 仅负责求值快筛）。 |

---

## 2. 强类型遗传编程（STGP）引擎设计（`crates/qsuite-gp`）

### 2.1 类型安全语法与受控搜索空间

传统无类型 GP（如 `gplearn`）会将大量算力浪费在 `close + volume`、`log1p(cap)` 或跨市场非法算子等无物理意义的树上。`qsuite-gp` 直接读取 `qsuite-factor` 的 `BuiltinField::expr_type()`、`Op::type_rule()` 与 `supported_markets()`（首期固定 `MarketDomain::CnA`）构造**强类型产生式规则表（Typed Grammar Table）**：

1. **严格类型封闭**：
   - 目标根类型固定为 `(Panel, Number)` 或可经观察日 `adj_factor` 自动还原的数值型 `Panel`（排除 `Bool`、`Scalar`、`Series`）。
   - 生成、交叉与变异的每一步均按目标 `(Shape, ValueType)` 过滤合法候选算子与终结符，保证候选 AST **100% 满足 `check_factor_for_market`**；显式禁用脱量纲原语 `to_raw_number`。
   - 算术运算严格维持量纲闭合：同量纲加减/极值、乘除至少一侧 `Number` 或同量纲比值产 `Number`、非线性函数（`sign`/`log1p`/`sqrt`/`power`）仅作用于 `Number`。
2. **字段组（`GpFieldGroup`）**：
   研究者按研究假设显式勾选参与搜索的字段组（默认仅 `["price_volume"]`，同时兼容 `capabilities.factor_dsl` 规范名与既有旧别名，并通过 `GET /api/capabilities` 的 `gp_mining` 字段显式暴露映射契约）：

   | 规范名（`capabilities.factor_dsl`） | 兼容旧别名（`GpFieldGroup`） | 覆盖内置字段范围（仅 `cn_a`） | 安全约束说明 |
   | --- | --- | --- | --- |
   | `ohlcv` | `price_volume` | `open`, `high`, `low`, `close`, `vwap`, `volume`, `amount`, `bench_close`, `bench_amount`, `cap`, `circ_cap` | 默认禁用 `raw_close`/`pre_close`/`limit_up`/`limit_down`/`is_st`/`has_price_limit`/`list_days` 作为根输出，避免退化为制度/市值陷阱 |
   | `cap_valuation` | `daily_basic` | `turnover_rate`, `turnover_rate_f`, `pe`, `pe_ttm`, `pb`, `ps`, `ps_ttm`, `dv_ratio`, `dv_ttm`, `free_cap` | 估值与换手率组 |
   | `flow_margin` | `money_flow`, `margin_trading` | `mf_*`（资金流）与 `margin_*` / `short_*`（两融）；规范名 `flow_margin` 自动展开为两子组 | 资金流与融资融券组 |
   | `fundamental` | `financial_report` | `fin_*` 资产负债/利润/现金流/成长/盈利能力指标 | 财报基本面组 |
   | `event` | `events` | `evt_*` 业绩预告/快报/解禁/减持/回购/质押/股东户数 | 事件驱动组 |
   | `intraday` | `intraday` | `id_*` 日内分钟聚合特征 | 日内高频聚合组 |
   | `ownership` | `ownership` | 机构/北向/股东持股结构特征 | 持股结构组 |

   *(注：若传入无任何 GP 叶终端支持的规范 `FieldGroup`（如 `benchmark`、`industry`、`etf`、`crypto_*`），提交接口返回 `400 Bad Request` 并列出支持的 GP 字段组与兼容别名；后续开放 `crypto` 时只需新增对应叶终端组并传入 `MarketDomain::Crypto`。)*
3. **受限离散窗口与常量空间**：
   - 所有 `ts_*` 时序算子窗口参数仅从配置的离散刻度集合 `window_grid` 采样（默认 `[5, 10, 20, 60, 120]`，硬上限 `1..=252`）；`ts_sma(x, n, m)` 要求 `m` 取 `{1, 2}` 且 `m <= n`；`ts_regbeta_if` 窗口仅取 `>= 5`。
   - 数值字面量仅允许来自小离散集合 `constants`（默认 `[-1.0, 0.0, 0.5, 1.0, 2.0]`）；严禁自由连续浮点常数变异，从源头杜绝调参凑数。
4. **紧缩复杂度硬约束**：
   - `max_ast_depth` 默认 **`5`**（合法范围 `2..=7`）；
   - `max_ast_nodes` 默认 **`20`**（合法范围 `5..=40`，显著严于 LLM 默认的 `64`）；
   - `min_ast_nodes` 默认 **`3`**（排除 `close` 等退化单字段树）。

### 2.2 三种初始种群模式（`GpSeedMode`）

| 模式 | 枚举值 | 初始种群构造策略 | 适用场景 |
| --- | --- | --- | --- |
| **纯随机冷启动** | `random` | 100% 采用 **Ramped Half-and-Half**（深度在 `2..=max_ast_depth` 均匀分层，半数 `Grow`、半数 `Full`），按字段组权重采样 | 探索全新字段组（如刚接入资金流/财报）或零先验宽广搜索 |
| **混合种子演化**（默认） | `hybrid` | 导入合法种子因子（来源为本靶场 `accepted` 表达式或显式 `seed_factor_ids`）占比 `seed_ratio`（默认 `0.30`），同时抽取种子 AST 中节点数 `2..=8` 的合法子树构建 **Building-Block 基因库**；其余 `1 - seed_ratio` 由 Ramped Half-and-Half 与基因库按 `building_block_prob`（默认 `0.40`）混合生成 | 常规增强全局因子库，兼顾保留优质结构与开辟新结构 |
| **纯种子杂交** | `seed_only` | 100% 由指定/靶场种子及其单步受控点变异、窗口跃迁与双亲交叉变体组成（要求至少解析出 1 个合法种子，否则提交返回 `400`） | 针对人工筛选出的若干强假设因子做定向非线性组合与精炼 |

> **种子兼容与回退规则**：`hybrid` 模式下若指定靶场尚无符合条件（`kind = 'expr'`、静态校验通过、节点数未严重超限）的 `accepted` 因子，启动时记录提示并自动以 `random` 冷启动补齐种群；超深度种子允许在提取 Building-Block 子树后参与基因库，不直接破坏 `max_ast_depth` 上限。

### 2.3 遗传算子与谱系追踪（`factor_parents`）

每一代 `g -> g + 1` 先保留前 `elitism_count`（默认 `max(2, pop * 0.05)`）个全局去重后的最优个体直通下一代，其余个体通过**双层锦标赛选择（Double Tournament：先按适应度 `tournament_size = 5`，再按简约性概率 `parsimony_prob = 0.7` 取更小节点数）**选出父代，按如下概率执行类型安全变异：

| 算子 | 默认概率 | 语义与类型安全保证 |
| --- | --- | --- |
| **类型匹配子树交叉（Crossover）** | `0.65` | 在父代 `A` 随机选定内部节点 `u`（类型 `T`），在父代 `B` 中检索所有类型同为 `T` 的节点集合并随机取 `v` 互换；若无匹配或交叉后超过 `max_ast_nodes / max_ast_depth`，最多重采样 4 次，仍失败则退化为单亲变异 |
| **子树变异（Subtree Mutation）** | `0.15` | 随机选定节点 `u`（类型 `T`），用受剩余深度预算约束的 `Grow` 新子树（或 Building-Block 基因库中同类型子树）替换 |
| **同签名点变异（Point Mutation）** | `0.12` | 将等价签名的算子互换（如 `ts_mean <-> ts_decay_linear <-> ts_wma`、`cs_rank <-> cs_zscore`、`add <-> sub`、`max <-> min`），或在 `window_grid` 内切换相邻窗口刻度，或替换为同 `(Shape, ValueType)` 字段 |
| **提升收缩变异（Hoist Mutation）** | `0.08` | 随机选取一个合法 `(Panel, numeric)` 真子树提升为新根节点，直接削减树膨胀（Bloat Control） |

**谱系追踪（`parent_factor_ids`）**：每个内存个体携带 `ancestors: SmallVec<[i64; 4]>`（按确定性升序去重，上限保留 `4` 个直系贡献最高的根源库内因子 `id`）：
- 由 `random` 生成的个体 `ancestors = []`；
- 由库内种子 `#id` 导入的个体 `ancestors = [id]`；
- 交叉合并双方 `ancestors`（去重截断至 4 个），变异继承父代 `ancestors`；
- 最终通过全部门控入库时，写入 `factor_parents(child_id, parent_id)`，实现跨代杂交的可追溯谱系图。

### 2.4 求值前代数化简与三重哈希去重

候选树在发往 `qworker` 之前，在控制面执行毫秒级静态化简与三重去重：

1. **轻量代数重写**（不动点迭代至收敛）：
   - `neg(neg(x)) -> x`、`abs(abs(x)) -> abs(x)`、`cs_rank(cs_rank(x)) -> cs_rank(x)`、`not(not(b)) -> b`；
   - `add(x, 0) -> x`、`sub(x, 0) -> x`、`mul(x, 1) -> x`、`safe_div(x, 1) -> x`；
   - 直接丢弃恒等/退化表达式：`sub(x, x)`、`safe_div(x, x)`、`gt(x, x)`、`lt(x, x)`、`where(c, x, x)`。
2. **三重哈希拦截**：调用 `qsuite-factor::check_factor_for_market` 获取 `canonical_hash`、`rank_equiv_hash` 与 `skeleton_hash`：
   - **跨代已见缓存**分别保留最先写入的 50,000 个不同规范哈希和排名等价哈希，达到上限后不再加入新值。只有规范哈希预载靶场历史。变异、交叉和随机生成的候选命中任一集合即跳过。完整种子允许化简后重复，接纳时仍按上限写入两个集合。跨代保留的精英可再次进入种群。
   - **同代骨架配额**：单代内同一 `skeleton_hash` 最多保留 `max_per_skeleton`（默认 **`2`**）个个体，防止种群被“同一公式骨架 + 不同窗口”迅速占满而丧失多样性。

### 2.5 确定性可复现

演化引擎统一使用 `rand_chacha::ChaCha8Rng` 与显式 `rng_seed: u64`（默认随机生成并持久化至 `gp_mining_runs.rng_seed`）。在相同的靶场行情快照（`manifest_id`）、相同初始排斥圈与配置下，任意重跑均能精确复现每代种群、适应度与最终精英集合。

---

## 3. 防过拟合机制、适应度函数与两段式准入闭环

### 3.1 靶场内严格前/后隔离切分

GP 在单次运行内可能评估 $10^3 \sim 10^4$ 棵候选树，多重检验风险远高于 LLM。因此在闭合靶场 `[start_date, end_date]` 内部强制执行**双段物理隔离**：

1. **演化训练段（`evo_train`）** 从靶场起始日开始，截止日为起始日加上 `round((end_date - start_date) × evo_train_ratio)` 个日历日，包含截止日。比例默认 `0.70`，合法范围为 `0.50..=0.85`。候选求值、存量指纹补算、适应度打分和选择均限于训练段。
2. **内部留出检验段（`evo_val`）** 从训练截止日的次日到靶场结束日，至少保留 45 个日历日。仅在全部代次结束、从 Hall-of-Fame 精英档案提拔至最终门控前执行一次过拟合熔断校验。
   - 方向一致：$\operatorname{sign}(\overline{\text{RankIC}}_{\text{train}}) = \operatorname{sign}(\overline{\text{RankIC}}_{\text{val}})$；
   - 衰减底线：$|\text{ICIR}_{\text{val}}| \ge \rho_{\text{min}} \cdot |\text{ICIR}_{\text{train}}|$（默认 `min_val_icir_ratio = 0.40`）且 $|\text{ICIR}_{\text{val}}| \ge \text{min\_val\_icir}$（默认 `0.50`）。
3. **与全局/课题防火墙叠加**：`evo_train + evo_val` 仍严格闭合于 `MiningRange [start_date, end_date]`。通过准入的因子照常写入 `discovery_end_date = range.end_date`，下游 `Study` 的 `holdout_audit` 留出段保持 100% 物理不可见。

### 3.2 演化期快筛适应度公式

演化期不跑重型组合模拟，全部特征均为可向量化快算的截面统计量：

1. **硬活性过滤**（任一不满足直接判为非存活，适应度 $= -\infty$）：
   - 有效覆盖率 `coverage_ratio >= 0.70`；
   - 最大并列值占比 `max_tie_ratio <= 0.30`；
   - 有效 IC 交易日数 `train_ic_periods >= 120`；
   - 1 日截面秩自相关 `rank_autocorr_1d >= min_rank_autocorr`（默认 `0.35`，拦截极端高频噪音翻转）。
   - 配置[风格限制](mining-style-exposure.md)后，`qworker` 对满足其他条件的候选在 `evo_train` 上计算指定风格的逐日秩相关均值。启用自动翻向且训练段 ICIR 为负时，对风格相关系数取反后判定。违规或相关系数缺失的候选标记为 `viable = false`，跳过指纹提取，排除在父本池和精英档案之外。验证段保留原有 IC 检验。

2. **复合演化适应度**（受 `quality_gate.auto_flip_sign` 方向契约约束）：
   - 当 `quality_gate.auto_flip_sign = true`（默认）时，演化期、锦标赛父本选拔、精英保留、Hall-of-Fame 准入排序及 `evo_val` 切分门禁保持符号无关（取 $\bigl|\text{ICIR}_{\text{train}}(x)\bigr|$ / $\bigl|\text{ICIR}_{\text{val}}(x)\bigr|$），最终入库时由既有 `auto_flip_sign` 统一正向定向；
   - 当 `quality_gate.auto_flip_sign = false` 时，演化适应度、锦标赛父本选拔、精英保留与 Hall-of-Fame 准入/排序严格按**有符号正向 `train_icir > 0`** 择优（`train_icir <= 0` 个体直接淘汰，适应度 $= -\infty$）；`evo_val` 切分门禁（`min_val_icir` / `min_val_icir_ratio`）同步按**有符号正向 `val_icir > 0`** 校验；全靶场 Gate-1 补救阶段对非正 `rank_ic_mean <= 0` 或非正年化 `rank_ic.annualized_ir <= 0` 个体一律**不参与 `window_probe` 补救**。

   $$F_{\text{evo}}(x) = \text{ICIR}_{\text{eff}}(x) \cdot P_{\text{stab}}(x) \cdot P_{\text{turn}}(x) \cdot P_{\text{corr}}(x) - \lambda_{\text{size}} \cdot \max\!\bigl(0,\, N_{\text{nodes}}(x) - N_0\bigr)$$

   其中 $\text{ICIR}_{\text{eff}}(x)$ 在 `auto_flip_sign = true` 时取 $\bigl|\text{ICIR}_{\text{train}}(x)\bigr|$，在 `auto_flip_sign = false` 时取 $\text{ICIR}_{\text{train}}(x)$（$\le 0$ 直接淘汰），其余各因子定义如下（默认超参括号标注）：
   - **年化 RankICIR**：$\text{ICIR}_{\text{train}}(x) = \frac{\mu_{\text{IC}}}{\sigma_{\text{IC}}} \cdot \sqrt{242 / H}$，其中 `242` 为 A 股默认年化交易日常数（与 `qsuite-eval` `ANN = 242.0`、`factor-eval.md` 及 `GET /api/capabilities` 严格一致），$H$ 为 `ic_horizon`（默认 `1`；若 `sigma_IC <= 1e-12` 则视为退化）。
   - **跨子期稳健因子**：将 `evo_train` 均分为 $S = \max(3, \lfloor T_{\text{train}} / 120 \rfloor)$ 个连续子期（约半年一段），统计与主 IC 方向一致的子期占比 $p_{\text{pos}} \in [0, 1]$：
     $$P_{\text{stab}}(x) = \operatorname{clamp}\!\left(\frac{p_{\text{pos}}}{0.65},\ 0.5,\ 1.0\right)$$
   - **低换手代理因子**：以 `evo_train` 上相邻交易日截面秩相关均值 $\rho_{1d}(x) \in [-1, 1]$ 代理持仓稳定性（$\tau_0 = 0.75$，$\lambda_{\text{turn}} = 0.50$）：
     $$P_{\text{turn}}(x) = 1 - \lambda_{\text{turn}} \cdot \max(0,\, \tau_0 - \rho_{1d}(x))$$
   - **存量相关性惩罚**。每代通过初筛的候选经 `CurateScreen` 与同靶场、同预测周期的已准入因子比较。取跨分片最大绝对粗相关 $r_{\max}(x)$ 计算乘数（阈值 $r_0 = 0.50$，惩罚强度 $\lambda_{\text{corr}} = 0.85$）。候选之间的相关性不进入此项。
     $$P_{\text{corr}}(x) = 1 - \lambda_{\text{corr}} \cdot \max\!\left(0,\ \frac{r_{\max}(x) - r_0}{1 - r_0}\right)$$
   - **简洁性惩罚**：$\lambda_{\text{size}} = 0.03$（每超额节点扣分），免费节点阈值 $N_0 = 10$。

#### 3.2.1 训练指纹准备与异常处理

演化开始时读取当前靶场同 `ic_horizon` 的全部 `accepted` 因子 ID，独立于种子选择。库存为空时直接评分，跳过存量指纹计算和比较。库存非空时，首个 `EvalGpBatch` 返回后、首代适应度计算前完成以下步骤。

1. 使用任务所绑定的行情快照和训练配置，由 `qworker` 返回 `fp_config_hash` 和 `expected_dims`。按因子 ID 与该键查询，核对训练起止日期、证券数、抽样日数与压缩块可读性。截止日或快照变化会产生新键。后续代复用同一上下文的分片，恢复执行时重新校验。
2. 只补算缺失、不可读和维度不符的条目。表达式通过 `ComputeFingerprints` 批量求值，预热覆盖存量表达式自身的回看窗口。归档模型通过算力节点的因子源投影路径在训练段生成指纹，协议扩展支持返回压缩指纹。两条路径都使用候选的训练配置与抽样规则，禁止借用全段指纹或读取验证段指标。
3. 分批核对回包的因子 ID、训练键、起止日期和维度。压缩块先写 CAS，再用短事务按 `(factor_id, fp_config_hash)` 更新元数据。仅保留分片所需的元数据，以内容摘要确定修订号。`qworker` 执行解码与粗筛，禁用演化期批内比较。全部分片成功后，即使没有超阈值命中也计入已比较。
4. 查询失败时有界重试。损坏条目优先补算，失败批次隔离故障项并保留成功结果。仍有不可用存量、候选缺少应有指纹或比较不完整时，记录原因和受影响数量，终止任务且不提交该代评分。取消和暂停沿用原任务语义。

终审重新读取实时准入清单，用完整区间的指纹独立执行 Gate 2。保留缺失指纹转精确比较、批内去重和并发新增因子复核规则。

### 3.3 两段式评测与最终准入闭环

```mermaid
flowchart TD
    Seed["1. 初始化种群 (random / hybrid / seed_only)"] --> Loop{"当前代次 g <= G\n且未取消/未暂停?"}
    Loop -->|"是"| Filter["2. 控制面代数化简 + 三重哈希/骨架配额去重"]
    Filter --> FastEval["3. qworker EvalGpBatch (evo_train 快筛 + CSE + 达标指纹)"]
    FastEval --> Prepare["校验训练键与维度，按需补齐存量训练指纹"]
    Prepare -->|"库存非空"| Screen["4. qworker CurateScreen (按存量分片汇总 r_max)"]
    Prepare -->|"空库存"| Select
    Screen --> Select["5. 计算 F_evo · 更新 Hall-of-Fame · 记录 gp_generation_stats"]
    Select --> Ckpt["6. 短事务保存 task_checkpoints + 推进代次"]
    Ckpt --> Evolve["7. 双层锦标赛 + 类型安全交叉/变异/提升生成下代"]
    Evolve --> Loop

    Loop -->|"结束"| ValGate["8. 精英 Top-K 一次性 evo_val 盲测熔断 (方向一致 + 衰减底线;\nauto_flip_sign=false 时要求 val_icir > 0)"]
    ValGate -->|"未过"| MarkVal["记录 gp_mining_elites (val_failed)"]
    ValGate -->|"通过"| FullEval["9. 复用 EvalCandidates (全靶场模拟 + auto_flip_sign + Gate 1)"]
    FullEval -->|"Gate-1 通过"| Dedup["11. 复用 CurateScreen + ExactDedup (Gate 2 精确去重)"]
    FullEval -->|"硬失败 / 不可补救"| MarkG1["零探测 · 直接记录 gate1_failed / hash_dup"]
    FullEval -->|"可补救近似达标"| Probe["10. 可选窗口邻域补救探测 (WindowProbeConfig;\n跳过静态非法变体; auto_flip_sign=false 仅限正向 IC/IR)"]
    Probe -->|"未过"| MarkProbe["记录 window_probe_failed"]
    Probe -->|"补救通过"| Dedup
    Dedup -->|"撞车"| MarkG2["记录 gate2_dup"]
    Dedup -->|"通过"| Commit["12. 单 write_tx 有界重试原子入库 (每候选独立核验并发 delta)\nfactors / factor_parents / factor_evals / factor_fingerprints / mining_arena_factors / gp_mining_elites"]
```

**关键原则**：
- 过程种群（第 `1..7` 步）**绝不写入 `factors` 表**，避免单次运行产生数千条垃圾中间公式污染全局字典和离线 `Factor Curation`。
- Hall-of-Fame 按**骨架去重**（同 `skeleton_hash` 仅保留 `F_evo` 最高者）维护上限 `K = min(max_accepted * 4, 60)`。
- **首关（Gate-1）与 `window_probe` 职责边界**：首关（Gate-1）通过的候选**直接进入 Gate-2 精确去重**（不额外执行 `window_probe`）；仅当候选未通过 Gate-1 且属于可补救的近似达标失败（无覆盖率不足 / 期数不足 / 高执行摩擦等硬失败；`auto_flip_sign = false` 时还须满足有符号正向 `rank_ic_mean > 0` 且年化 `rank_ic.annualized_ir > 0`）时，才按 `WindowProbeConfig` 触发 `window_probe` 探测（改写时自动跳过静态类型非法窗口变体），硬失败个体保持**零探测**直接短路落库。
- 最终入库阶段（第 `9..12` 步）与 LLM 挖掘共用靶场的完整评测区间 `[start_date, end_date]`。候选通过 Gate 1 的质量和风格检查后，进入 Gate 2 精确去重。
- 主评、探窗候选和库内等价表达式重评均按最终方向检查 `style_gate`。精英诊断以 `style_failures` 记录违反的阈值。仅触及任务附加风格限制时保留任务诊断，跳过靶场共享拒绝记录。

---

## 4. SQLite 存储架构与存量无损迁移（`db/qsuite.db`）

### 4.1 实体关系图（ER Diagram）

```mermaid
erDiagram
    TASKS ||--o| GP_MINING_RUNS : "task_id (PK = FK)"
    MINING_RANGES ||--o{ GP_MINING_RUNS : "mining_range_id"
    GP_MINING_RUNS ||--o{ GP_GENERATION_STATS : "run_id"
    GP_MINING_RUNS ||--o{ GP_MINING_ELITES : "run_id"
    FACTORS ||--o{ GP_MINING_ELITES : "factor_id (nullable)"
    MINING_RANGES ||--o{ MINING_RANGE_FACTORS : "range_id"
    FACTORS ||--o{ MINING_RANGE_FACTORS : "factor_id"

    GP_MINING_RUNS {
        int task_id PK "FK tasks.task_id"
        int mining_range_id FK "FK mining_ranges.id"
        text name
        text config_hash
        text config_json
        text seed_mode "random | hybrid | seed_only"
        int rng_seed
        int generations_total
        int generations_completed
        int population_size
        int total_evaluated
        int total_dedup_skipped
        int hall_of_fame_size
        int total_accepted
        real best_train_icir
        real best_val_icir
        text created_at
        text updated_at
    }

    GP_GENERATION_STATS {
        int run_id PK "FK gp_mining_runs.task_id"
        int generation PK
        int evaluated_count
        int dedup_skipped_count
        int viable_count
        real best_fitness
        real best_train_icir
        real median_train_icir
        real mean_ast_nodes
        real mean_ast_depth
        int unique_skeletons
        int hall_of_fame_count
        int elapsed_ms
        text created_at
    }

    GP_MINING_ELITES {
        int id PK
        int run_id FK "FK gp_mining_runs.task_id"
        int elite_index
        int generation_found
        int factor_id FK "nullable"
        text expr_hash
        text expr_toml
        text parent_factor_ids_json
        int ast_nodes
        int ast_depth
        real train_icir
        real val_icir
        real rank_autocorr_1d
        real max_range_corr
        text outcome
        text diagnostic_json
        int elapsed_ms
        text created_at
    }
```

### 4.2 关键架构取舍（Design Rationale）

1. **为何 `gp_mining_runs` 直接采用 `task_id PK = FK` 且不冗余 `status / error_message / started_at / finished_at`？**
   严格遵循 `AGENTS.md` 的 **IS-A 共享主键**与**严禁 1:1 子表冗余父表分类列**原则：`tasks` 表是任务状态、优先级、等待原因与生命周期时间戳的唯一真源；消除双 ID（无需 `run_id` 与 `task_id` 映射）并从根源杜绝父子表状态漂移。所有读 API 均 `JOIN tasks` 投影权威状态。
2. **为何过程种群不入 `factors` 表，只落库 `gp_generation_stats` 与 `gp_mining_elites`？**
   单次 30 代 × 200 种群运行产生约 `6,000` 个候选，绝大部分是短命变异体。直接入 `factors` 会导致主表膨胀数倍并拖垮离线 `Factor Curation` 全库扫描；改为每代一行聚合统计 + 最终 Top-K 精英审计，既保留完整收敛诊断与过拟合拦截证据，又保持全局资产字典洁净。
3. **为何 `evo_val` 严格不参与演化期选择，只在 Hall-of-Fame 提拔前一次性熔断？**
   若把 `evo_val` 写进演化期适应度函数，几千代次选择压力会迅速把 `evo_val` 拟合为“第二训练集”，使验证失真。将 `evo_val` 盲化至最终一次性熔断，可真实反映结构外推稳定性。
4. **为何控制面按代编排 + `qworker` 批量快筛，而非将整个 GP 循环黑盒塞入单个 `qworker`？**
   ① 天然将每代种群通过 `qsuite-jobs::cluster` 横向切片派发到多台/多核 `qworker` 并行求值；② 跨代直接复用 `CurateScreen` 分片缓存（热轮零重复传输历史指纹）；③ 支持代间 `task_checkpoints` 优雅暂停/恢复、取消、高优先级任务抢占与精确 `SupplyForecast` 自动扩缩容；④ `qworker` 保持 100% 无状态纯算力定位，不链接 `qsuite-gp`。

### 4.3 完整逻辑 DDL（`factor` 命名空间 Migration `v26: gp_mining`）

- **`tasks` 命名空间**：代码层 `TaskKind::Gp => "gp"`；`tasks.kind` 无表级 `CHECK` 约束，无需迁移。
- **`factor` 命名空间**：新增 `schema_v26.sql`（声明 `disable_foreign_keys: true`）：

```sql
-- Migration v26: gp_mining (disable_foreign_keys: true)
-- 1. 无损重建 factors 表，放宽 source 纳入 'gp'
--    先删除引用 factors 的触发器，避免 ALTER TABLE ... RENAME TO factors 报错
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;

CREATE TEMP TABLE saved_factor_seq AS SELECT seq FROM sqlite_sequence WHERE name = 'factors';
CREATE TABLE factors_new (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    market             TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    name               TEXT,
    description        TEXT,
    expr_toml          TEXT NOT NULL,
    expr_hash          TEXT NOT NULL,
    source             TEXT NOT NULL CHECK (source IN ('manual', 'llm', 'gru', 'gp')),
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL,
    kind               TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm', 'gru')),
    source_model       TEXT,
    canonical_hash     TEXT,
    discovery_end_date TEXT,
    UNIQUE (market, expr_hash),
    UNIQUE (market, name)
);
INSERT INTO factors_new (
    id, market, name, description, expr_toml, expr_hash, source,
    created_at, updated_at, kind, source_model, canonical_hash, discovery_end_date
)
SELECT id, market, name, description, expr_toml, expr_hash, source,
       created_at, updated_at, kind, source_model, canonical_hash, discovery_end_date
FROM factors;
DROP TABLE factors;
ALTER TABLE factors_new RENAME TO factors;
UPDATE sqlite_sequence
   SET seq = max(seq, coalesce((SELECT seq FROM saved_factor_seq), 0))
 WHERE name = 'factors';
DROP TABLE saved_factor_seq;

CREATE INDEX idx_factors_market_kind ON factors(market, kind, id DESC);
CREATE INDEX idx_factors_market_canonical_hash ON factors(market, canonical_hash)
    WHERE canonical_hash IS NOT NULL;
CREATE INDEX idx_factors_discovery_end ON factors(discovery_end_date)
    WHERE discovery_end_date IS NOT NULL;

-- 2. 无损重建 mining_range_factors 表，放宽 origin 纳入 'gp'
CREATE TABLE mining_range_factors_new (
    range_id    INTEGER NOT NULL REFERENCES mining_ranges(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gru', 'manual', 'gp')),
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (range_id, factor_id)
);
INSERT INTO mining_range_factors_new SELECT * FROM mining_range_factors;
DROP TABLE mining_range_factors;
ALTER TABLE mining_range_factors_new RENAME TO mining_range_factors;
CREATE INDEX idx_mining_range_factors_status ON mining_range_factors(range_id, status);
CREATE INDEX idx_mining_range_factors_factor ON mining_range_factors(factor_id);

-- (按 schema_v22 + schema_v23 + schema_v24 原样重建全部 7 个触发器：
--  trg_study_factors_accepted_expr_{insert,update,delete}、
--  trg_mining_range_factors_accepted_expr_{insert,update,delete}、
--  trg_factors_accepted_expr_update)

-- 3. GP 挖掘运行主表（IS-A 共享主键 task_id = tasks.task_id，零冗余父表状态列）
CREATE TABLE gp_mining_runs (
    task_id               INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    mining_range_id       INTEGER NOT NULL REFERENCES mining_ranges(id) ON DELETE CASCADE,
    name                  TEXT NOT NULL DEFAULT '',
    config_hash           TEXT NOT NULL,
    config_json           TEXT NOT NULL,
    seed_mode             TEXT NOT NULL CHECK (seed_mode IN ('random', 'hybrid', 'seed_only')),
    rng_seed              INTEGER NOT NULL,
    generations_total     INTEGER NOT NULL CHECK (generations_total >= 1),
    generations_completed INTEGER NOT NULL DEFAULT 0 CHECK (generations_completed >= 0),
    population_size       INTEGER NOT NULL CHECK (population_size >= 10),
    total_evaluated       INTEGER NOT NULL DEFAULT 0,
    total_dedup_skipped   INTEGER NOT NULL DEFAULT 0,
    hall_of_fame_size     INTEGER NOT NULL DEFAULT 0,
    total_accepted        INTEGER NOT NULL DEFAULT 0,
    best_train_icir       REAL,
    best_val_icir         REAL,
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL
);
CREATE INDEX idx_gp_mining_runs_range ON gp_mining_runs(mining_range_id, task_id DESC);

-- 4. 代次聚合收敛曲线表（过程种群不入 factors）
CREATE TABLE gp_generation_stats (
    run_id              INTEGER NOT NULL REFERENCES gp_mining_runs(task_id) ON DELETE CASCADE,
    generation          INTEGER NOT NULL CHECK (generation >= 0),
    evaluated_count     INTEGER NOT NULL,
    dedup_skipped_count INTEGER NOT NULL,
    viable_count        INTEGER NOT NULL,
    best_fitness        REAL,
    best_train_icir     REAL,
    median_train_icir   REAL,
    mean_ast_nodes      REAL NOT NULL,
    mean_ast_depth      REAL NOT NULL,
    unique_skeletons    INTEGER NOT NULL,
    hall_of_fame_count  INTEGER NOT NULL,
    elapsed_ms          INTEGER NOT NULL,
    created_at          TEXT NOT NULL,
    PRIMARY KEY (run_id, generation)
);

-- 5. 精英准入审计表（仅记录最终 Hall-of-Fame Top-K）
CREATE TABLE gp_mining_elites (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id                 INTEGER NOT NULL REFERENCES gp_mining_runs(task_id) ON DELETE CASCADE,
    elite_index            INTEGER NOT NULL,
    generation_found       INTEGER NOT NULL,
    factor_id              INTEGER REFERENCES factors(id) ON DELETE SET NULL,
    expr_hash              TEXT NOT NULL,
    expr_toml              TEXT NOT NULL,
    parent_factor_ids_json TEXT NOT NULL DEFAULT '[]',
    ast_nodes              INTEGER NOT NULL,
    ast_depth              INTEGER NOT NULL,
    train_icir             REAL,
    val_icir               REAL,
    rank_autocorr_1d       REAL,
    max_range_corr         REAL,
    outcome                TEXT NOT NULL CHECK (outcome IN (
                               'val_failed',
                               'hash_dup',
                               'window_probe_failed',
                               'gate1_failed',
                               'gate2_dup',
                               'accepted',
                               'eval_failed'
                           )),
    diagnostic_json        TEXT NOT NULL DEFAULT '{}',
    elapsed_ms             INTEGER NOT NULL DEFAULT 0,
    created_at             TEXT NOT NULL,
    UNIQUE (run_id, elite_index)
);
CREATE INDEX idx_gp_mining_elites_run ON gp_mining_elites(run_id, outcome, elite_index);
```

*(注：实施 `schema_v26.sql` 时须对照 `schema_v22/v25.sql` 的完整列定义与全部索引/触发器一字不差地显式迁移，并在迁移事务内执行 `PRAGMA foreign_key_check` 确保零外键违例。)*

---

## 5. `qworker` 算力协议与控制面调度/计费

### 5.1 协议扩展（现行 `PROTOCOL_VERSION = 55`）

- 新增枚举变体：`ComputeKind::EvalGpBatch`、`ComputeRequest::EvalGpBatch(EvalGpBatchRequest)`、`ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput)`、`WorkloadId::GpRun(i64)`。
- 归档模型通过 `GruEvalTask::Fingerprints` 传入因子源，`EvalGruResponse::Fingerprints(ComputeFingerprintsOutput)` 返回与表达式相同的指纹结果。模型权重和压缩指纹都走帧尾附件。
- `CurateScreen` 解压存量失败时用 `ErrorKind::UnreadableFingerprint(factor_id)` 定位条目。首次粗筛遇到这类错误时，只重算对应缓存条目，更新分片修订号并重新比较。每项最多修复一次，修复后仍不可读则终止任务。
- 核心线缆契约（`#[serde(skip)] blobs` 严格承载压缩指纹二进制附件，严禁 JSON 编码整数数组）：

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalGpBatchRequest {
    /// 仅包含 evo_train 或 evo_val 子段窗口，由控制面锁定
    pub eval: EvalConfig,
    /// 可选：仅当 require_fingerprints = true 且候选通过硬活性过滤时提取
    pub fp: Option<FingerprintConfig>,
    pub warmup_days: usize,
    /// 控制面汇总后的本批所需最小数据集/字段
    pub extra_fields: Vec<String>,
    /// 连续子期数（用于跨子期稳健性统计）
    pub subperiod_count: usize,
    /// 硬活性过滤门槛（不满足者跳过指纹提取以节省带宽与 CPU）
    pub min_coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub min_ic_periods: usize,
    pub min_rank_autocorr: f64,
    #[serde(default, skip_serializing_if = "StyleGateConfig::is_empty")]
    pub style_gate: StyleGateConfig,
    pub auto_flip_sign: bool,
    pub items: Vec<EvalGpBatchItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalGpBatchItem {
    pub key_id: usize,
    pub expr_toml: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalGpBatchItemResult {
    pub key_id: usize,
    pub metrics: Result<GpFastMetrics, ComputeErrorWire>,
    /// 若通过硬活性过滤且请求要求指纹，指向 EvalGpBatchOutput.blobs 的偏移切片
    pub fingerprint: Option<WireFingerprint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpFastMetrics {
    pub coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub ic_periods: usize,
    pub rank_ic_mean: f64,
    pub rank_ic_std: f64,
    pub rank_ic_ann_ir: f64,
    pub pos_subperiod_ratio: f64,
    pub rank_autocorr_1d: f64,
    pub viable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalGpBatchOutput {
    pub meta: ContextMeta,
    pub items: Vec<EvalGpBatchItemResult>,
    pub perf: DataEnginePerf,
    pub batch: EvalBatchPerf,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
```

### 5.2 `qworker` 批量快筛执行路径

1. **零重复加载行情**：沿用 `JobDataSession::prepare` 缓存 `DataView`（按 `evo_train` 的固定日期区间与 `warmup_days` 对齐；同一运行内除窗口增大外仅加载一次）。
2. **跨同代 CSE 共享**：在单次 `EvalGpBatch` 内调用 `EvalBatch::with_shared_expressions(&checked_factors)` 与 `ForwardLease`，高度重合的 GP 变异体/同代子树自动共享公共子表达式结果（内存预算沿用现有 `POOL_LIMIT / EXPRESSION_LIMIT`）。
3. **执行器零拓扑感知**：`qsuite-research/src/gp.rs` 仅提交逻辑候选批；动态分片大小、按 worker 核数滑窗喂料、多节点并发与内存背压统一由 `qsuite-jobs::cluster` 的 `KernelBackend::execute_request_stream` 处理。

### 5.3 断点续跑、算力预测、计费与可观测性

- 为支持**断点续跑**，每代结束时保存 `gp_generation_stats`、`gp_mining_runs` 汇总和 `task_checkpoints.cursor_json`。游标保留已完成代次、随机数种子和位置、待求值种群及祖先、精英与去重集合。首次求值前暂停或排空也可保存已生成的初始种群，此时 `generation=0`。检查点提交序号 `commit_seq` 从 1 开始，游标更新时递增，沿用已绑定的行情快照。
- **恢复检查**先校验快照与产物引用，再核对 GP 状态、种子和已提交进度。旧库的零序号仅接受尚无求值及代际结果的合法 GP 初始种群，按原游标继续。仅完成首次行情绑定的输入游标须有正序号且与该任务配置相符。损坏、过期或任务类型不符的记录按恢复失败处理。
- **零代种群与去重集合**在首次派发求值前核对。两个集合各自严格递增且不超过 50,000 项。`seen_rank_equiv_hashes` 必须与按种群接纳顺序取最先 50,000 个不同排名等价哈希后再排序的结果一致。`seen_canonical_hashes` 未满时须包含每个个体的规范哈希，已满时允许缺少后到的值。该检查不重建历史预载内容，也不推断随机数位置。后续代的集合还包含此前各代的值。
- **`SupplyForecast` 算力需求预测**。演化阶段经 `SupplyGuard` 上报剩余 `(generations_total - generations_completed) * expected_evals_per_gen` 工作量及并行上限，按实际缺项和比较工作量单独上报指纹补算与粗筛需求。准入阶段使用 `EvalCandidates`、`CurateScreen` 和 `ExactDedup`。任务结束、取消或 `Drop` 自动归零。
- **真实核秒记账**：所有计算请求（含快筛、粗筛、`evo_val` 检验、窗口探测与 Gate 1/2）均仅在调度器返回有效回执后调用 `add_task_core_secs_in` 累加，预测值绝不入账。
- **任务阶段与等待原因**：
  - `tasks.stage` 枚举：`gp_seeding`（初始化种群） / `gp_evolving`（种群演化） / `gp_screening`（留出校验与探针） / `gp_finalizing`（全量模拟与去重入库）。
  - `tasks.progress_unit`：`"generations"`（显示为 `代`），`progress_done = generations_completed`，`progress_total = generations_total`。
  - `tasks.wait_reason`：复用 `worker` / `memory` / `backoff`，按 `(task_id, run_epoch, status = 'running')` 幂等写入并在就绪或 `Drop` 时清零。

---

## 6. HTTP REST API、RBAC 与远程 `qsuite` CLI

### 6.1 REST API 路由契约

| 方法 | 路径 | 权限 | 说明与主要错误码 |
| --- | --- | --- | --- |
| `GET` | `/api/gp-runs` | `readonly` / `research` / `admin` | 全局分页查询 GP 挖掘任务（支持 `arena_id`、`status`、`market`、`limit`、`offset`） |
| `GET` | `/api/mining-arenas/{target}/gp-runs` | `readonly` / `research` / `admin` | 查询指定靶场下的 GP 任务列表（`JOIN tasks` 投影状态、阶段、核秒、进度） |
| `POST` | `/api/mining-arenas/{target}/gp-runs` | `research` / `admin` | 受理后返回 `202` 和运行记录，顶层 `task_id` 即 `run_id`。归档靶场返回 `409 Conflict`，`crypto` 靶场返回 `400 Bad Request`。`seed_only` 任务在执行时找不到有效种子会进入 `failed` |
| `GET` | `/api/mining-arenas/{target}/gp-runs/{run_id}` | `readonly` / `research` / `admin` | 详情包含运行记录 `run`、代次曲线 `generations`、审计列表 `elites` 和可选的 `live_progress` |
| `POST` | `/api/mining-arenas/{target}/gp-runs/{run_id}/pause` | `research` / `admin` | 请求在当前代次边界优雅暂停 |
| `POST` | `/api/mining-arenas/{target}/gp-runs/{run_id}/resume` | `research` / `admin` | 从最近 `task_checkpoints` 恢复运行 |
| `POST` | `/api/mining-arenas/{target}/gp-runs/{run_id}/cancel` | `research` / `admin` | 取消排队/运行/暂停中的任务 |

**既有接口增量扩展**：
- `MiningArenaDetail` 增加 `gp_run_count: u64`（`active_task_count` 同步计入活跃 GP 任务）；
- `MiningArenaModelStats` 增加 GP 引擎效率聚合行（`engine = "gp"`，与 LLM 各模型及 GRU 并列对比任务数、有效入库、通过率、总核秒与单因子平均核秒/Fitness）；
- `GET /api/factors` 的 `source` 参数与 `GET /api/mining-arenas/{target}/factors` 的 `origin` 参数新增合法值 `gp`；
- `GET /api/tasks` 的 `kind` 参数新增合法值 `gp`，并投影 `scope_kind = "mining_arena"`、`scope_id`、`scope_name` 与精确 `detail_route`。

### 6.2 远程 `qsuite` CLI 规范

`qsuite gp start` 默认提交一次后立即返回运行记录。需要等待完成时加 `--wait`，CLI 用提交返回的 `task_id` 轮询靶场内的 GP 详情，核对 `run.task_id` 并读取 `run.status`。成功时输出最终的 `run` 记录，两种模式都可直接读取顶层 `task_id` 和 `status`。用 `gp show` 查看包含代次和精英列表的完整详情。

`--wait-timeout-secs` 限制等待时间。超时后任务继续执行，可用 `qsuite tasks wait <TASK_ID>` 重新等待。CLI 只重试轮询 GET。使用 `--json` 时，标准输出只有一个结果或错误对象，进度和重试提示写入标准错误。任务失败、取消、暂停或超时均退出 1，错误对象包含 `task_id` 和已知的 `task_status`。

通过 `qsuite tasks show <TASK_ID> --json` 查看 `biz_counters.gp_correlation`。该对象保存在 `task_stats.biz_counters_json`，与调度器的 `compute` 计数并存。历史任务缺少该对象时保留未知状态。

| 分组 | 统计口径 |
| --- | --- |
| `evolution` 库存 | `total` 为准入总数，`cache_hits` 为可直接复用数，`missing`、`unreadable`、`dimension_mismatch` 分别记录缺失、不可读（含日期错误）和维度不符。`backfilled` 为成功补算并缓存数，`available` 为最终可用数，`failed` 为仍不可用数。查询失败单独记录 `query_failures`。 |
| `evolution` 评分 | `compared` 按每代已完整比较的候选数累加，同一候选跨分片只计一次。`penalized` 只计实际得到有效适应度且相关性乘数小于 1 的候选。两项随代次结果提交，断点恢复不重复计数。 |
| `final_review` | `total` 为终审涉及的存量因子数，`screened` 和 `exact` 分别为全段粗筛和精确比较的候选数，跨分片和并发复核去重。每个阶段完成后保存计数，后续精确比较失败时保留已完成的粗筛记录。终审结果不回填演化计数。 |

```text
qsuite gp start --arena <TARGET> [--config <FILE>] [--name <NAME>] [--seed-mode random|hybrid|seed_only] [--field-groups ohlcv,fundamental] [--generations <N>] [--population <N>] [--wait]
qsuite gp list [--arena <TARGET>] [--status <STATUS>]
qsuite gp show <RUN_ID> --arena <TARGET>
qsuite gp pause <RUN_ID> --arena <TARGET>
qsuite gp resume <RUN_ID> --arena <TARGET>
qsuite gp cancel <RUN_ID> --arena <TARGET>

# 既有查询命令直接支持 gp 筛选
qsuite factor list --source gp
qsuite tasks list --kind gp
```

**最小化配置文件示例（`gp-mine.toml`）**：

```toml
name = "hs300-pv-basic-v1"

[seed]
mode = "hybrid"                      # random | hybrid | seed_only
source = "arena_accepted"            # arena_accepted（兼容别名 range_accepted） | explicit
seed_factor_ids = []                 # source = "explicit" 时填写
seed_ratio = 0.30
building_block_prob = 0.40

[space]
# 支持规范名（ohlcv/cap_valuation/flow_margin/fundamental/event/intraday/ownership）及既有旧别名（price_volume/daily_basic/money_flow/margin_trading/financial_report/events）
field_groups = ["ohlcv", "cap_valuation"]
window_grid = [5, 10, 20, 60, 120]
constants = [-1.0, 0.0, 0.5, 1.0, 2.0]
max_ast_depth = 5
max_ast_nodes = 20
min_ast_nodes = 3

[evolution]
population_size = 200
generations = 30
rng_seed = 42
elitism_count = 10
tournament_size = 5
parsimony_prob = 0.70
crossover_prob = 0.65
subtree_mut_prob = 0.15
point_mut_prob = 0.12
hoist_mut_prob = 0.08
max_per_skeleton = 2
max_accepted = 15

[split]
evo_train_ratio = 0.70
min_val_icir_ratio = 0.40
min_val_icir = 0.50

[fitness]
min_coverage_ratio = 0.70
max_tie_ratio = 0.30
min_ic_periods = 120
min_rank_autocorr = 0.35
turnover_target = 0.75
turnover_penalty = 0.50
corr_threshold = 0.50
corr_penalty = 0.85
size_free_nodes = 10
size_penalty = 0.03

[window_probe]
enabled = true
grid = [5, 20, 60, 120]
require_neighbor_support = true

[quality_gate]
# 复用既有 QualityGateConfig 字段，默认与 LLM 挖掘一致

[style_gate]
# 可选，任务与靶场阈值取交集
max_abs_corr_size = 0.20
min_corr_vol = -0.15
max_corr_vol = 0.30

[dedup_gate]
# 复用既有 DedupGateConfig 字段，默认与 LLM 挖掘一致
```

---

## 7. Web 控制台信息架构与共享词典契约

严格遵循 QSuite 极简深色设计系统（`web/src/index.css`）与 `AGENTS.md` 原则：**不新增顶栏一级菜单、不重复渲染冗余状态圆点、靶场契约锁定只读、种子因子选择采用分页+搜索（严禁塞入下拉框）**。

1. **共享强类型词典（`taskLabels.ts` & `ConsoleUI.tsx`）**：
   - `taskKinds.gp = 'GP 演化'`；
   - `miningRangeFactorOriginLabels.gp = 'GP 演化'`；
   - `gpStages: Record<GpStage, string>`：`gp_seeding: '初始化种群'`、`gp_evolving: '种群演化'`、`gp_screening: '留出校验与探针'`、`gp_finalizing: '全量模拟与入库'`；
   - `progressUnits.generations = '代'`；
   - 全局 `TaskCenter` 与 `GpRunDrawer` / `JobsView` 共享同一份映射，杜绝退化为 `—`。
2. **`研究 → 因子库 → 挖掘任务`（`JobsView.tsx`）**：
   - 类型筛选扩展为 `全部 / LLM 公式 / GRU 神经 / GP 演化`；新增「新建 GP 挖掘」按钮（若当前处于 `crypto` 市场则自动隐藏，不放置灰色空壳按钮）。
   - GP 任务行展示：名称 / 靶场 / 状态与阶段 / 代次进度（`18 / 30 代`）/ 已评估与去重数 / 最终入库 / 核秒消耗。
3. **`新建 GP 挖掘` 弹窗（`NewGpRunModal.tsx`）**：
   - 顶部只读锁定条展示所选启用中 `cn_a` 靶场的股票池、闭合时间窗、中性化与成交价口径；
   - 三段精简表单：① 初始种群模式（`纯随机 / 混合种子 / 纯种子`）+ 条件展开的种子来源（靶场自动导入 vs 搜索分页勾选指定因子）+ 字段组标签多选；② 种群规模、迭代代次、最大深度/节点数、离散窗口与随机种子；③ 演化训练切分比（实时换算近似切分日期）、排斥圈正交惩罚与目标入库数（`Gate 1 / 2` 收纳于可折叠高级区）。
4. **`GP 挖掘详情` 抽屉（`GpRunDrawer.tsx`）**：
   - 顶部状态、代次进度与 `暂停 / 恢复 / 停止` 操作按钮；
   - 5 维紧凑指标卡（已评估 / 哈希与骨架去重 / 留出校验通过 / 最终入库 / 算力核时）；
   - 原生 SVG 代次演化曲线（切换查看 Top-10 均值 ICIR、中位 ICIR、平均 AST 节点数）；
   - 精英审计表（支持按 `全部 / 已采纳 / 留出拦截 / 质量拦截 / 相关去重` 筛选），点击已采纳行直接联动 `FactorDrawer`（展示 `expr_toml`、来源 `GP 演化`、`discovery_end_date` 水印及可点击父因子谱系）。
5. **`挖掘靶场详情`（`MiningRangeDetailView.tsx`）**：
   - 概览新增 `发起 GP 挖掘`（仅 `cn_a` 且 `active` 靶场可见），任务计数同步显示 `GP`；
   - `排斥圈因子` 来源筛选新增 `GP 演化`；
   - `模型效率对比` 表并列展示 LLM 各模型、GRU 神经与 GP 演化的任务数、入库数、通过率与单因子核时/Fitness 效率。

> **交互式界面原型**：详见 [gp-ui-prototype.html](file:///data/home/yizhenfei/.gemini/antigravity/brain/aad64ecb-b58d-4540-8673-25297e708014/gp-ui-prototype.html)，可直接打开预览 `挖掘任务`、`新建 GP 挖掘` 弹窗、`GP 挖掘详情` 抽屉（含 SVG 演化曲线与 `FactorDrawer` 联动）以及 `挖掘靶场详情` 全部 3 个子视图。

---

## 8. 跨层收口清单与架构守卫检查点

演进完成后必须同步核对以下全部跨层消费者，严禁留存半重构状态：

- `crates/qsuite-storage`：`TaskKind::Gp` 序列化/反序列化与 `tasks` 过滤测试；
- `crates/qsuite-factor-types`：`src/gp.rs` 契约校验、`MiningRangeFactorOrigin::Gp`、`FactorSource::Gp`；
- `crates/qsuite-factor-store`：`schema_v26.sql` 无损迁移（保留 `v22/v23/v24/v25` 全部列、索引、`sqlite_sequence` 与触发器）、`store/gp.rs`、`mining_ranges.rs` 统计查询；
- `crates/qsuite-worker-proto`：`PROTOCOL_VERSION = 55`、`ComputeKind::EvalGpBatch`、`blobs` 帧尾校验；
- `bins/qworker`：`EvalGpBatch` 执行器、零 `qsuite-gp` / 零 SQLite 依赖；
- `crates/qsuite-gp`：零浮点账本违规（`unsafe_code = "forbid"`），仅依赖 `qsuite-core` / `qsuite-factor` / `qsuite-factor-types` / `rand` / `rand_chacha`；
- `crates/qsuite-research` / `crates/qsuite-jobs`：`WorkloadId::GpRun`、断点恢复、`SupplyForecast`、`add_task_core_secs_in`、`wait_reason` 清零、RBAC `can_read_task_kind` / `can_cancel_task` 放行 `TaskKind::Gp` 给 `research` 与 `admin`；
- `bins/qsuited`：REST 路由、错误码、RBAC 矩阵单测；
- `bins/qsuite`：`qsuite gp` 子命令族与薄客户端依赖守卫；
- `web/`：`types.ts`、`client.ts`、`routes.ts`、`taskLabels.ts`、`ConsoleUI.tsx`、`JobsView.tsx`、`NewGpRunModal.tsx`、`GpRunDrawer.tsx`、`MiningRangeDetailView.tsx`、`FactorsView.tsx`、`FactorDrawer.tsx`、`TaskCenter.tsx`；
- `scripts/check-invariants.py`：在 `QWORKER_FORBIDDEN_DEPS` 与 `QSUITE_CLI_FORBIDDEN_DEPS` 中均登记 `qsuite-gp`，并确认所有跨层枚举守卫通过。

---

## 9. 实施分期与离线验收基线

按 4 个可独立编译与离线回归的原子阶段推进：

1. **Stage 1（纯数据契约与 STGP 核心引擎）**：落地 `qsuite-factor-types::gp` 与新建 `crates/qsuite-gp`（产生式表、三种种子模式、代数化简、类型安全算子、双层锦标赛、谱系追踪、状态序列化与确定性单测）。
2. **Stage 2（存储迁移与算力协议）**：落地 `TaskKind::Gp`、`qsuite-factor-store` Migration `v26` 与 `store/gp.rs`、`qsuite-worker-proto`与 `qworker` `EvalGpBatch`（含 CSE 共享与二进制指纹附件），更新 `scripts/check-invariants.py`。
3. **Stage 3（编排调度、HTTP API 与远程 CLI）**：落地 `qsuite-research::gp`、`qsuite-jobs/src/manager/gp.rs`（含断点续跑、`SupplyForecast`、核秒记账）、`qsuited` 路由与 RBAC、`bins/qsuite` 的 `qsuite gp` 子命令族。
4. **Stage 4（Web 控制台与全量验收）**：按确认后的 [gp-ui-prototype.html](file:///data/home/yizhenfei/.gemini/antigravity/brain/aad64ecb-b58d-4540-8673-25297e708014/gp-ui-prototype.html) 完成 `web/` 组件与接口联调，运行 `./scripts/qa-check.sh all`（含 `static`、web build、`clippy --all-targets -- -D warnings`、`qworker` 构建及 `cargo nextest run`）。

**离线验收基线**：
- **100% 类型合法率压测**：随机/混合/纯种子三模式下连续生成与演化 `10,000` 棵 AST，静态校验 `check_factor_for_market(..., MarketDomain::CnA)` 通过率达 `100%`（零 `to_raw_number`、零越界窗口）。
- **确定性复现**：相同 `rng_seed`、快照与排斥圈连续运行两次，代次统计与最终精英表达式集合逐位一致。
- **训练指纹与扣分**。固定候选、快照和初始准入清单，对照全段单独命中、训练部分命中和训练全部命中三种库存。比较首代评分输入和乘数，阈值 `0.50`、强度 `0.85` 时，绝对粗相关 `0.80` 对应 `0.49`，不超过 `0.50` 时为 `1`。覆盖空库存、查询失败、损坏、错维、补算失败、训练截止日及快照变化。演化与终审的请求及评分结果见[训练指纹离线对照](../reports/gp-training-fingerprints.md)。
- **CSE 与零重复传输**：验证同代高重叠种群下 `SharedExpressions` 命中率与跨代 `CurateScreen` 热轮零重复发送历史指纹块。
- **防过拟合与时间防火墙**：单测断言演化循环零读取 `evo_val`；断言 `val_failed` 熔断阻断方向翻转与过度衰减；断言入库因子 `discovery_end_date = range.end_date` 且被下游截止日更早的 `Study` 时间防火墙拦截。
- **暂停/恢复与崩溃幂等**：模拟第 `k` 代暂停/重启后恢复，产出与连续运行一致且零重复写入 `factors` / `gp_generation_stats` / 核秒账本。
- **迁移无损与架构守卫**：基于含 `v22/v23/v24/v25` 存量数据的测试库执行升级至 `v26`，校验行计数、`PRAGMA foreign_key_check`、触发器完整性与 `check-invariants.py` 全绿。
