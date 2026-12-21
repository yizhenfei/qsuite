# 研究课题（`Study`）与可配置「样本段 × 研究环节」架构设计

> **部分设计已被替代**。旧本地课题命令与恢复流程以[远程 CLI](external-repo-cli.md)、[控制面与恢复](control-plane-and-recovery.md)为准。历史示例仅供追溯。

本文档定义 QSuite 贯穿**「因子挖掘 → 因子合成 → 交易策略回测 → 样本外定版验收」**研究闭环的顶层容器（`Study`）及声明式**「N 样本段（`Segment`） × 研究环节（`Phase`）」**工作流时间架构，涵盖领域模型、数据库驱动的工作流模板、单向推进可见性语义、SQLite 表结构与存量无损迁移、CLI 契约、HTTP API 及 Web 控制台交互规范。

底层单因子求值与评测遵循[因子表达与计算设计](factor-compute.md)与[因子评测设计](factor-eval.md)，多因子滚动建模遵循[LightGBM 因子组合设计](factor-combine.md)，日线真实账本回测遵循[回测引擎与命令行工具 `qbacktest` 设计](backtest.md)，数据库治理遵循[常驻服务数据库与文件存储正式架构设计](storage-architecture.md)。

## 设计状态与变更约定

本文档为研究课题与多样本段工作流体系的已评审定稿设计基线。后续实施阶段若需调整样本段绑定不变量、数据库表契约或跨工具拦截规则，应先更新本文档并与用户确认后再修改代码。

---

## 1. 背景痛点、职责边界与核心设计原则

### 1.1 现状核心痛点

1. **缺乏全链路统一的抗过拟合时间预算管控**：
   - 在量化研发链路中，**因子挖掘与筛选**（搜索上千个公式）、**因子合成建模**（挑选输入特征与调节 LightGBM 超参，超参调节整体消耗该段合成评估期）与**交易策略打磨**（修改策略代码与仓位/换手/风控参数，消耗整段策略回测期）均属于有自由度的调优环节。
   - 现有系统中，`jobs`（挖掘）、`qfactor combine`（合成）与 `qbacktest`（回测）各自散装手填 `start_date` / `end_date`，上下游时间窗口缺乏统一编排与越界拦截，极易发生上游用全量历史选出因子、下游再用同一段历史合成回测的**特征选择与超参穿越（Selection & Tuning Leakage）**。
2. **全局唯一 `factors.status` 无法支撑多课题并行与换代研究**：
   - 目前所有挖掘任务共用全局唯一的 `factors.status = 'accepted'` 池（及相关性去重池、Prompt 正向统计池）。不同股票池（如 `all-stock` vs `all-etf`）、不同换手风格实验或不同时间起止批次的研究混在同一池中互相污染，且修改因子状态会覆盖历史研究的原始现场。
3. **跨样本段信息提前暴露导致“人为闭环污染（Human-in-the-loop Leakage）”**：
   - 若研究者尚处于前序环节就能看到后置样本段的表现，人脑在挑因子、选特征或写下一轮挖掘 Prompt 时会不可避免地受到后置数据干扰；同时现有列表页仅取 `evaluated_at DESC` 最新一条 `factor_evals`，跑一次新区间评测就会顶掉原区间指标。

### 1.2 研究课题与未来模拟盘的职责边界

- **`Study` 聚焦离线历史研究闭环**：一个研究课题从 `Segment 1` 立项推进（`active` 进行中），至完成最后一个样本段（如 `holdout_audit` 样本外定版验收）即标记为 **`completed`（已完成）**；配置有误或中途放弃的试错课题可标记为 **`voided`（已作废）**（软作废保留历史账单关联，不再混入成果列表）。实盘/模拟盘运行不揉进课题状态机内。
- **与未来模拟盘（Paper Trading）解耦**：模拟盘后续作为独立于研究之外的专项功能建设——模拟盘既可直接引用某个已完成课题定版产出的因子/组合模型与策略配置，也完全支持用户脱离研究课题直接挂载纯手工编写的独立策略动态库。

### 1.3 核心设计原则

1. **底层资产全局缓存，上层决策按课题隔离**：
   - 公式定义与模型产物（`factors`）、评测结果（`factor_evals`）及去重采样指纹（`factor_fingerprints`）继续作为**全局不可变的内容寻址资产字典**，相同配置下跨课题零成本复用算力结果；
   - 因子的准入定级（`accepted` / `rejected`）、LLM 挖掘相关性排斥圈、组合选型与策略回测归属权全部收敛至**研究课题（`Study`）**作用域内。
2. **「样本段（`Segment`）」与「研究环节（`Phase`）」正交解耦，预设模板数据化入库**：
   - 代码层不硬编码固定工作流形态；课题时间轴划分为 $N$ 个严格后置、互不重叠的有序**样本段（`Segment 1 .. N`）**，再将内置强类型**研究环节（`Phase`）**按数据流单调顺序绑定到样本段上；
   - 常用预设模板（如标准三段式、严格四段式等）作为种子数据初始化存储在数据库表 `study_templates` 中，与自定义编排走完全同一套读取与校验逻辑，降低代码长期维护成本。
3. **统一单向推进可见性法则（后置样本段天然不可见）**：
   - 课题维护单一活跃样本段游标 `current_segment_seq`（从 `1` 开始单调推进）。**处于任何环节时，所有后置样本段（`seq > current_segment_seq`）的数据对界面与所有工具均天然不可见、不可访问**；计算时仅允许向 `< 当前样本段起点` 只读回看前序历史供算子预热与滚动折拟合。
   - 绑定在**同一样本段**的环节可自由协同迭代；绑定在**不同样本段**的环节通过定版推进（`Advance`）交接——每向前推进一段，前序样本段绑定环节的产出自动锁定只读，同时解锁下一样本段（系统仅对当前段产出情况做非阻断式风险提示，把推进决定权交给研究者）。
4. **生产数据零丢失，直接演进不留双轨包袱**：
   - 通过一次性 SQLite Schema 迁移将存量全局因子、评测、挖掘记录平滑纳管至默认基线课题，将准入状态彻底收口至 `study_factors`，不保留全局与课题级双套 `status` 的分裂状态；同时支持设置“当前默认活跃课题”，保持日常 CLI 与 Web 操作极简免填日期。

---

## 2. 领域模型：`Study`、「N 样本段 × 研究环节」与数据库模板

### 2.1 整体概念结构

```mermaid
flowchart TB
    subgraph StudyBox["研究课题 Study (锁定股票池 / 基准 / 中性化 / 成交价口径)"]
        direction LR
        S1["Segment 1: [t0, t1] (如 2016-01 ~ 2021-12)"]
        S2["Segment 2: [t2, t3] (如 2022-01 ~ 2024-06)"]
        S3["Segment 3: [t4, t5] (如 2024-07 ~ 至今)"]
        S1 -->|"定版推进 Advance"| S2 -->|"定版推进 Advance"| S3
    end

    P1["环节 1: factor_mining (因子挖掘)"] -.->|"绑定"| S1
    P2["环节 2: factor_combine (因子合成)"] -.->|"绑定"| S2
    P3["环节 3: strategy_backtest (策略回测)"] -.->|"共用绑定"| S2
    P4["环节 4: holdout_audit (样本外验收)"] -.->|"独占绑定"| S3
```

*(注：上图以数据库默认种子模板「标准三段式：因子合成与策略回测共用 Segment 2」为例；若使用四段模板，则 `factor_combine` 绑 Segment 2、`strategy_backtest` 绑 Segment 3、`holdout_audit` 绑 Segment 4。)*

### 2.2 有序样本段（`StudySegment`）定义与不变量

每个 `Study` 拥有 $N$ 个（$1 \le N \le 8$）按序号 `seq = 1, 2, ..., N` 严格递增的样本段（对齐 Qlib `segments` 概念），满足以下不变量：

1. **严格后置不重叠**：
   - 对任意 $1 \le k < N$，`segment[k].end_date` 必填，且必须满足：
     $$\text{segment}[k].\text{start\_date} \le \text{segment}[k].\text{end\_date} < \text{segment}[k+1].\text{start\_date}$$
   - 相邻两段之间既可紧邻（下一交易日），也可留出若干交易日作为隔离缓冲带（Embargo Gap，避免跨边界多日远期收益首尾重叠）。
2. **末段开放右边界支持**：
   - 仅允许最后一个样本段 `segment[N].end_date` 设为 `NULL`（开放右边界），当游标推进至末段执行计算时，系统自动将其对齐至本地行情库当时的 `manifest.latest_trade_date`；其余前序样本段必须为固定闭合日期。
3. **解锁时间戳（`unlocked_at`）**：
   - `Segment 1` 在课题创建时即初始化 `unlocked_at = created_at`；所有后置样本段（`seq > 1`）初始 `unlocked_at = NULL`（处于未解锁不可见态），仅当课题游标 `current_segment_seq` 推进至该段时记录 `unlocked_at`。

### 2.3 内置强类型研究环节（`StudyPhase`）与绑定规则

系统内置 4 类具有固定上下游拓扑序的研究环节（不引入脚本化动态节点，也不与操作系统进程 `Process` 或公式步骤 `Step` 命名冲突）：

| 拓扑序 `order` | 研究环节标识 (`PhaseKind`) | 覆盖动作与工具命令 | 阶段内调优自由度 | 环节定版锁定的产出资产 |
| :---: | --- | --- | --- | --- |
| `1` | `factor_mining` | `qworker` LLM 挖掘任务、窗口自动探测、相关性去重、`qfactor create/eval` 人工创建与筛选单因子 | 极高（千次级公式搜索与准入挑选） | `study_factors` 中 `kind = 'expr'` 且 `status = 'accepted'` 的公式因子池 |
| `2` | `factor_combine` | `qfactor combine` 特征子集挑选、预处理/标签模式与 LightGBM 超参调优 | 中高（超参调节覆盖整段合成样本段） | `study_factors` 中 `kind = 'lgbm'` 的已采纳组合因子与归档折模型 |
| `3` | `strategy_backtest` | `qbacktest run` 策略动态库（`.dylib`/`.so`）逻辑迭代与持仓/换手/风控参数调优 | 视课题而定（固定策略壳为低，调策略参数为高） | 关联本课题的 `backtest_runs` 记录与选定的基准策略配置 |
| `4` | `holdout_audit` | 使用上游已定版锁定的因子、组合模型与策略配置，在留出段执行零调优样本外评测与回测验收 | **严格为 0**（禁止改超参与增删上游准入名单） | 留出段锚定评测记录（`study_segment_evals`）与留出段账本回测记录（`backtest_runs`） |

**研究环节绑定样本段的 4 条静态校验铁律**：

1. **单调不倒挂（Monotonicity）**：对课题内启用的任意两个环节 $p_a, p_b$，若 $\text{order}(p_a) < \text{order}(p_b)$，其绑定的样本段序号必须满足：
   $$\text{segment\_seq}(p_a) \le \text{segment\_seq}(p_b)$$
   - **`>`（跨段隔离）**：下游环节独占后置新样本段——处于上游环节时完全看不见下游样本段数据，推进到下游环节后上游产出自动锁定只读；
   - **`==`（同段共享）**：两个相邻研发环节共用同一样本段的时间预算，在该样本段活跃期内可自由往返协同迭代。
2. **样本外验收独占末段**：
   - 若启用了 `holdout_audit`，它必须独占最后一个样本段 $\text{Segment } N$（即 $\text{segment\_seq}(\text{holdout\_audit}) = N$，且其他所有研发环节的 $\text{segment\_seq} < N$），确保验收段不混入任何调优自由度。
3. **支持按需裁剪中间环节**：
   - 允许课题根据研究目标跳过不需要的环节（至少包含 1 个研发环节）：例如跳过 `factor_combine`（公式因子直驱 `qbacktest`）、跳过 `strategy_backtest`（纯因子与组合信号课题）等。
4. **无悬空空样本段**：每个定义的 `StudySegment` 至少绑定 1 个研究环节。

### 2.4 数据库驱动的工作流模板（`StudyTemplate`）

预设工作流模板不在 Rust 或前端代码中硬编码分支，而是在数据库迁移初始化时作为标准数据写入 `study_templates`、`study_template_segments` 与 `study_template_phases` 三张表（后续增改模板或由用户保存自定义模板仅需维护表数据，完全走同一套校验器）。

迁移初始化种子数据包含以下 4 套模板：

| 模板 `key` | 模板名称 | 样本段定义 (`study_template_segments`) | 环节绑定 (`study_template_phases`) | 典型适用场景 |
| --- | --- | --- | --- | --- |
| `standard_2seg` *(`is_default=1`)* | 标准两段（样本内研发 + 样本外留出） | `样本内研发段`<br>`样本外留出段` | `factor_mining → 1`<br>`factor_combine → 1`<br>`strategy_backtest → 1`<br>`holdout_audit → 2` | 常规全周期跨牛熊迭代研究（默认样本内 `2016-01-04 ~ 2024-12-31` 联合研发，留出段 `2025-01-02 ~` 样本外验收） |
| `staged_3seg` | 分阶段三段（挖掘与合成回测隔离） | `因子训练段`<br>`组合与策略验证段`<br>`样本外留出段` | `factor_mining → 1`<br>`factor_combine → 2`<br>`strategy_backtest → 2`<br>`holdout_audit → 3` | 进阶分段研究；因子挖掘独立使用首段，合成与策略回测隔离在第二段，末段留出样本外验收 |
| `strict_4seg` | 严格四段（全环节独占） | `因子训练段`<br>`组合验证段`<br>`策略验证段`<br>`样本外留出段` | `factor_mining → 1`<br>`factor_combine → 2`<br>`strategy_backtest → 3`<br>`holdout_audit → 4` | 进阶分段研究；历史充足且既需深度搜索 LightGBM 超参、又需深度调优复杂策略参数，各环节独占样本段 |
| `direct_3seg` | 无合成三段（公式直驱策略） | `因子训练段`<br>`策略验证段`<br>`样本外留出段` | `factor_mining → 1`<br>`strategy_backtest → 2`<br>`holdout_audit → 3` | 进阶分段研究；不使用 LightGBM、直接以公式因子构建规则型交易策略的课题 |

---

## 3. 执行期单向推进语义与生命周期工作流

### 3.1 单向推进游标与数据可见性三区法则

设课题当前所处的活跃样本段序号为 $c = \text{current\_segment\_seq}$（$1 \le c \le N$），第 $c$ 样本段区间为 $[start_c, end_c]$：

```text
历史最早日                 start_c                    end_c            Segment c+1 .. Segment N
  |--------------------------|=========================|-------------------------X 后置不可见区
    只读历史预热与滚动折回看     当前活跃样本段的计分与调参窗     对界面与一切命令天然不可见 (unlocked_at IS NULL)
```

1. **各环节的准入状态机由 `current_segment_seq` 统一驱动**：
   - 设某环节 $P$ 绑定的样本段为 $s = \text{segment\_seq}(P)$：
     - 当 **$c < s$（尚未推进到该环节）**：环节 $P$ 尚未解锁，禁止提前执行（其对应的样本段 $s$ 属于后置不可见区）；
     - 当 **$c == s$（当前活跃环节）**：环节 $P$ 开放运行与调优；执行命令时若省略 `--start` / `--end`，自动采用 $[start_c, end_c]$ 及课题锁定口径；
     - 当 **$c > s$（已定版走过的上游环节）**：环节 $P$ 的产出定版只读——当 $c > \text{segment\_seq}(\text{factor\_mining})$ 后，禁止再在该课题下启动新挖掘波次或增删 `expr` 公式因子的 `accepted` 名单；当 $c > \text{segment\_seq}(\text{factor\_combine})$ 后，禁止再新增或改判 `lgbm` 组合因子。
2. **允许 `< start_c` 的只读历史回看（Warmup & Rolling Fit Context）**：
   - **因子时序预热**：`DataEngine` 计算 `start_c` 当日因子截面时，允许自动向前加载算子所需的预热交易日 $W$（如 250 日滚动算子回看前序样本段数据）；
   - **LightGBM 滚动折拟合**：`factor_combine` 在产出 $[start_c, end_c]$ 预测信号时，首折及前序折的 `train_window + valid_window + 2 * embargo` 允许向 `< start_c` 的前序样本段回看拟合树权重，但**输出的组合评测报告（及调参依据指标）严格只统计 $[start_c, end_c]$**；
   - **前序已解锁样本段的对照查看**：当课题推进到 `Segment c`（如 `Segment 2`）时，允许对上游已锁定的因子补跑 `Segment c` 的单因子评测，并在列表页并排查看 `Segment 1 .. Segment c` 的跨段表现变化，但所有 `> c` 的后置样本段仍完全隐藏。
3. **严禁 `> end_c` 的后置样本段防火墙**：
   - 任何工具（`qworker`、`qfactor eval`、`qfactor combine`、`qbacktest run`）在课题上下文下请求的结束日一旦超过当前活跃样本段上限 `end_c`，系统统一报错拒绝（`StudyBoundaryViolation`）。

### 3.2 课题级隔离的挖掘、去重与记忆圈

当 `qworker` 在 `current_segment_seq == segment_seq(factor_mining)` 下运行归属 `study_id` 的挖掘波次时：

1. **配置强制继承**：`qsuited` 下发给 `qworker` 的 `MineConfig.[eval]` 强制由 `Study` 的基础口径与 `factor_mining` 绑定样本段的 `[start_date, end_date]` 生成，新建任务无需手填日期。
2. **相关性去重门禁（Gate 2）隔离**：候选因子仅与**当前 `study_id` 下 `study_factors.status = 'accepted'` 且 `kind = 'expr'`** 的因子集合比对截面秩相关系数（底层 `factor_fingerprints` 按 `fp_config_hash` 全局共享缓存）。
3. **Prompt 动态记忆隔离**：`library_coverage_stats` 与 `correlated_hubs_top12` 仅统计当前 `study_id` 内的 `accepted` 因子与本课题下的 `mining_attempts`；`avoid_list` 优先提取本课题内的高频失败项。

### 3.3 定版推进（`Advance`）、非阻断提示与末段留出验收

课题从 `Segment 1` 向后推进的每一步使用**统一动作 `Advance`（定版推进）**：

- **人工自主控制 + 非阻断式风险提示（Advisory Warning）**：
  - 后端**不对产出数量设硬性阻断门槛**（是否推进完全由研究者自行决定，避免特殊实验场景被死板规则卡住）；
  - 在执行推进前，系统自动扫描当前段状态并在 Web 推进确认弹窗（及交互式 CLI 提示）中展示**非阻断提示**，例如：
    - 当前课题仍有正在运行/排队中的挖掘任务（提示确认推进后将自动取消未完成的在途挖掘任务）；
    - 下一样本段包含 `factor_combine`，但当前课题已 `accepted` 的公式因子少于 2 个（提示下游 LightGBM 合成将无法直接运行）。
- **单向递增游标与前序锁定**：
  - 确认推进后，若存在在途挖掘任务则先予以终止，随后将 `current_segment_seq` 递增为 $c + 1$，并记录 `study_segments[c + 1].unlocked_at = now()`；
  - 所有绑定在 `< c + 1` 样本段的上游环节即刻进入只读定版态（不可再启动新挖掘任务，也不可再增删改判上游因子的 `status`），新样本段同时对下游环节开放。
- **末段留出验收与完成/作废闭环**：
  - 当推进至末段 $\text{Segment } N$（如 `holdout_audit` 样本外留出段）时，上游全部产出均已冻结只读，研究者可通过 Web 控制台「样本外验收」或远程 CLI（`qsuite study holdout-eval`、`qsuite backtest replay`）在留出段执行零调优评测与定版回测重放（详见[样本外验收技术设计](study-holdout-audit.md)）；
  - 当游标已处于最后一个样本段 $\text{Segment } N$ 时，研究员可在工作完成后将课题标记为 **`'completed'`（已完成）**；任意进行中的试错课题也可随时手动标记为 **`'voided'`（已作废）**（作废时若有在途挖掘任务将一并终止）。

### 3.4 课题契约只读锁定规则

- **草稿态（课题名下尚无任何 `mining_runs`、`study_factors`、`backtest_runs` 记录且 `current_segment_seq == 1`）**：允许自由调整基础口径、样本段日期与环节绑定。
- **已启用态**：课题的基础评测口径（`universe`, `benchmark`, `min_list_days`, `neutralize`, `exec_price`）、`study_segments` 的划分与日期（除开放末段动态对齐最新日外）、以及 `study_phases` 的绑定关系**全部锁定只读**，确保同一课题内所有实验 100% 口径一致。

---

## 4. 数据库存储架构与存量无损迁移（`db/qsuite.db`）

### 4.1 实体关系图（ER Diagram）

所有表统一存储于 `<home_dir>/db/qsuite.db`，按现有命名空间（`factor`、`jobs`、`backtest`）通过 `qsuite-storage` 迁移引擎管理：

```mermaid
erDiagram
    STUDY_TEMPLATES ||--|{ STUDY_TEMPLATE_SEGMENTS : "template_id"
    STUDY_TEMPLATES ||--|{ STUDY_TEMPLATE_PHASES : "template_id"
    STUDIES ||--|{ STUDY_SEGMENTS : "study_id (1..N 有序样本段)"
    STUDIES ||--|{ STUDY_PHASES : "study_id (研究环节绑定)"
    STUDY_SEGMENTS ||--|{ STUDY_PHASES : "study_id + segment_seq"
    STUDIES ||--o{ STUDY_FACTORS : "study_id (课题内独立名册)"
    FACTORS ||--o{ STUDY_FACTORS : "factor_id (全局唯一公式/模型)"
    STUDY_FACTORS ||--o{ STUDY_SEGMENT_EVALS : "study_id + factor_id"
    FACTOR_EVALS ||--o{ STUDY_SEGMENT_EVALS : "eval_id (锚定各样本段成绩)"
    STUDIES ||--o{ JOBS : "study_id"
    STUDIES ||--o{ MINING_RUNS : "study_id"
    STUDIES ||--o{ BACKTEST_RUNS : "study_id + segment_seq"

    STUDY_TEMPLATES {
        int id PK
        text key UQ "如 standard_2seg"
        text name UQ "模板名称"
        text description
        int is_default "是否为新建课题默认选中模板"
    }

    STUDIES {
        int id PK
        text name UQ "课题唯一名称"
        text description
        text universe "锁定股票池"
        text benchmark "锁定基准指数"
        int min_list_days
        text neutralize "锁定中性化模式"
        text exec_price "open | vwap"
        int current_segment_seq "当前推进到的样本段序号 (单调递增)"
        text status "active | completed | voided"
        int is_default "是否为当前默认课题 (全局至多一个 1)"
        text created_at
        text updated_at
    }

    STUDY_SEGMENTS {
        int study_id PK "外键关联 studies.id"
        int seq PK "从 1 开始的连续样本段序号"
        text name "样本段名称 如 因子训练段"
        text start_date "YYYY-MM-DD"
        text end_date "YYYY-MM-DD (仅末段允许 NULL)"
        text unlocked_at "解锁时间戳 (seq > current_segment_seq 时为 NULL)"
    }

    STUDY_PHASES {
        int study_id PK "外键关联 studies.id"
        text phase_kind PK "factor_mining | factor_combine | strategy_backtest | holdout_audit"
        int segment_seq FK "绑定的样本段序号"
    }

    STUDY_FACTORS {
        int study_id PK "外键关联 studies.id"
        int factor_id PK "外键关联 factors.id"
        text status "draft | evaluated | accepted | rejected"
        text status_note "课题内评审/淘汰原因"
        text origin "mined | manual | combined"
        text added_at
        text updated_at
    }

    STUDY_SEGMENT_EVALS {
        int study_id PK "外键关联 study_factors"
        int factor_id PK "外键关联 study_factors"
        int segment_seq PK "对应样本段序号"
        int eval_id FK "精确锚定 factor_evals.id"
    }
```

### 4.2 SQLite Schema 详细定义

#### 4.2.1 `factor` 命名空间（Migration `v9: research_studies`）

```sql
-- 0. 工作流预设模板表（数据库驱动初始化，避免代码硬编码模板逻辑）
CREATE TABLE study_templates (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    key         TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    is_default  INTEGER NOT NULL DEFAULT 0 CHECK (is_default IN (0, 1)),
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE UNIQUE INDEX idx_study_templates_single_default ON study_templates(is_default) WHERE is_default = 1;

CREATE TABLE study_template_segments (
    template_id INTEGER NOT NULL REFERENCES study_templates(id) ON DELETE CASCADE,
    seq         INTEGER NOT NULL CHECK (seq >= 1),
    name        TEXT NOT NULL,
    PRIMARY KEY (template_id, seq)
);

CREATE TABLE study_template_phases (
    template_id INTEGER NOT NULL REFERENCES study_templates(id) ON DELETE CASCADE,
    phase_kind  TEXT NOT NULL CHECK (phase_kind IN (
                    'factor_mining', 'factor_combine', 'strategy_backtest', 'holdout_audit'
                )),
    segment_seq INTEGER NOT NULL,
    PRIMARY KEY (template_id, phase_kind),
    FOREIGN KEY (template_id, segment_seq) REFERENCES study_template_segments(template_id, seq) ON DELETE CASCADE
);

-- 1. 研究课题主表
CREATE TABLE studies (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    name                TEXT NOT NULL UNIQUE,
    description         TEXT NOT NULL DEFAULT '',
    universe            TEXT NOT NULL,
    benchmark           TEXT NOT NULL,
    min_list_days       INTEGER NOT NULL DEFAULT 60,
    neutralize          TEXT NOT NULL, -- 'none' | 'market' | 'sector' | 'industry' | 'subindustry'
    exec_price          TEXT NOT NULL CHECK (exec_price IN ('open', 'vwap')),
    current_segment_seq INTEGER NOT NULL DEFAULT 1 CHECK (current_segment_seq >= 1),
    status              TEXT NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'completed', 'voided')),
    is_default          INTEGER NOT NULL DEFAULT 0 CHECK (is_default IN (0, 1)),
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);

-- 保证全局最多只有 1 个默认活跃课题
CREATE UNIQUE INDEX idx_studies_single_default ON studies(is_default) WHERE is_default = 1;

-- 2. 课题有序样本段表
CREATE TABLE study_segments (
    study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    seq         INTEGER NOT NULL CHECK (seq >= 1),
    name        TEXT NOT NULL,
    start_date  TEXT NOT NULL,
    end_date    TEXT, -- 仅当 seq 为该课题最大样本段时允许为 NULL
    unlocked_at TEXT, -- seq <= current_segment_seq 时非空；seq > current_segment_seq 时为 NULL
    PRIMARY KEY (study_id, seq)
);

-- 3. 课题研究环节绑定表
CREATE TABLE study_phases (
    study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    phase_kind  TEXT NOT NULL CHECK (phase_kind IN (
                    'factor_mining', 'factor_combine', 'strategy_backtest', 'holdout_audit'
                )),
    segment_seq INTEGER NOT NULL,
    PRIMARY KEY (study_id, phase_kind),
    FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
);

-- 4. 课题内因子准入名册表（承接原 factors.status 语义）
CREATE TABLE study_factors (
    study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id),
    status      TEXT NOT NULL CHECK (status IN ('draft', 'evaluated', 'accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('mined', 'manual', 'combined')),
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (study_id, factor_id)
);

CREATE INDEX idx_study_factors_status ON study_factors(study_id, status);
CREATE INDEX idx_study_factors_factor ON study_factors(factor_id);

-- 5. 因子在课题各已解锁样本段的锚定成绩表（支持 N 样本段并排对比，永不互相覆盖）
CREATE TABLE study_segment_evals (
    study_id    INTEGER NOT NULL,
    factor_id   INTEGER NOT NULL,
    segment_seq INTEGER NOT NULL,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    PRIMARY KEY (study_id, factor_id, segment_seq),
    FOREIGN KEY (study_id, factor_id) REFERENCES study_factors(study_id, factor_id) ON DELETE CASCADE,
    FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
);
```

同时：
- **`factors` 主表瘦身去冗余**：移除全局 `status` 与 `status_note` 列，仅保留纯资产定义列（`id`, `kind`, `name`, `description`, `expr_toml`, `expr_hash`, `source`, `source_model`, `created_at`, `updated_at`）。
- **`mining_runs` 表**：新增 `study_id INTEGER NOT NULL REFERENCES studies(id)`，并建立索引 `CREATE INDEX idx_mining_runs_study ON mining_runs(study_id, id DESC)`。

#### 4.2.2 `jobs` 命名空间（Migration `v11: job_study_binding`）

- `jobs` 表新增 `study_id INTEGER`（新提交的 `factor_mine` 任务必填；建立索引 `CREATE INDEX jobs_study ON jobs(study_id, status, id)`）。

#### 4.2.3 `backtest` 命名空间（Migration `v2: backtest_study_binding`）

- `backtest_runs` 表新增：
  - `study_id INTEGER`（在课题上下文下运行的回测记录所属课题 ID；脱离课题的独立回测可为 `NULL`）；
  - `segment_seq INTEGER`（对应的课题样本段序号，区分“验证段回测”与“留出段验收回测”）；
  - 建立索引 `CREATE INDEX idx_backtest_runs_study ON backtest_runs(study_id, segment_seq, id DESC)`。

### 4.3 存量生产环境一次性无损迁移流程

升级常驻服务 `qsuited` 或任意 CLI 工具首次打开现有生产库 `db/qsuite.db` 时，在单事务内自动完成无损迁移：

1. **种子初始化 4 套工作流模板**：将第 2.4 节定义的 `standard_2seg`（`is_default = 1`）、`staged_3seg`、`strict_4seg`、`direct_3seg` 按顺序写入 `study_templates`、`study_template_segments` 与 `study_template_phases`。
2. **空库初始化**：不插入业务课题，首个由用户创建的课题自动置为 `is_default = 1`。
3. **非空存量库自动纳管（当 `factors` 或 `mining_runs` 存在存量记录时）**：
   - **推导基线口径**：从存量 `factor_evals` 中统计出现频次最高的 `(universe, benchmark, min_list_days, neutralize, exec_price)`（若无评测记录则取默认值 `all-stock` / `000300.SH` / `60` / `sector` / `open`），并取存量评测的最小 `start_date` 与最大 `end_date`；
   - **创建存量基线课题**：插入 `studies(id = 1, name = 'legacy_baseline', description = '系统升级自动归档的存量因子与挖掘基线课题', current_segment_seq = 1, status = 'active', is_default = 1, ...)`；
   - **创建基线样本段与环节绑定**：插入 `study_segments(study_id = 1, seq = 1, name = '存量研发全样本段', start_date = <min_start>, end_date = <max_end>, unlocked_at = now())`，并将 `factor_mining`、`factor_combine`、`strategy_backtest` 共同绑定至 `seq = 1`；
   - **1:1 迁移因子状态与成绩**：
     - 将存量 `factors` 全部写入 `study_factors`（原 `status` 与 `status_note` 完整保留；`kind = 'lgbm'` 映射为 `origin = 'combined'`，`source = 'llm'` 映射为 `'mined'`，`source = 'manual'` 映射为 `'manual'`）；
     - 为每个存量因子取匹配基线 `universe` 的最新一条 `factor_evals.id`（若无则取任意最新一条），写入 `study_segment_evals(study_id = 1, factor_id, segment_seq = 1, eval_id)`；
   - **重建 `factors` 表**：拷贝纯资产定义列并同步 `sqlite_sequence`，替换原表并执行 `PRAGMA foreign_key_check`，保留全部 `factor_parents`、`factor_evals`、`factor_fingerprints`、`factor_lgbm_specs` 与 `mining_attempts` 引用零丢失；
   - **回填历史任务关联**：将存量 `mining_runs.study_id` 与存量 `jobs.study_id` 统一回填为 `1`。

---

## 5. CLI、HTTP API 与 Web 控制台交互规范

### 5.1 默认活跃课题机制与 CLI 接口规范

命令行遵循**“显式 `--study <ID_OR_NAME>` 优先，省略时自动回退至 `is_default = 1` 的默认课题”**解析规则：

#### 5.1.1 `qfactor study` 子命令组（新增）

```bash
# 1. 查看数据库中已初始化的工作流模板列表
qfactor study templates [--json]

# 2. 基于数据库中的默认两段工作流模板创建课题并设为当前默认课题
qfactor study create "2026H2_全A量价" \
  --template standard_2seg \
  --universe all-stock --neutralize sector --exec-price open \
  --segment "2016-01-04..2024-12-31" \
  --segment "2025-01-02.." \
  --set-default

# 3. 完全自定义样本段名称、日期与研究环节绑定创建课题
qfactor study create "ETF_趋势直驱" \
  --universe all-etf --neutralize none \
  --segment "因子训练段=2020-01-02..2023-06-30" \
  --segment "策略验证段=2023-07-03..2024-12-31" \
  --segment "样本外留出段=2025-01-02.." \
  --bind factor_mining=1 --bind strategy_backtest=2 --bind holdout_audit=3

# 4. 列出所有课题 / 查看课题详情（含各样本段解锁状态与环节绑定）
qfactor study list [--status <active|completed|voided>] [--json]
qfactor study show [<STUDY>] [--json]

# 5. 切换当前默认课题
qfactor study use <STUDY>

# 6. 定版推进至下一样本段（若检测到在途任务或当前段产出偏少，打印非阻断提示；脚本可加 --yes 直接确认）
qfactor study advance [<STUDY>] [--yes]

# 7. 标记末段课题为已完成，或将建错/中途放弃的课题标记为已作废
qfactor study complete [<STUDY>]
qfactor study void <STUDY>
```

#### 5.1.2 现有 `qfactor` 与 `qbacktest` 子命令的无缝课题集成

- **`qfactor create / status / list / show`**：
  - 全局支持 `--study <STUDY>`（省略时取默认课题）；
  - `qfactor list` 严格只并排展示当前课题**已解锁样本段（`seq <= current_segment_seq`）**的指标列，后置未解锁样本段完全不可见；支持 `--segment <SEQ>` 指定按某已解锁样本段的指标排序。
- **`qfactor eval`**：
  - 支持 `qfactor eval <TARGETS|--status accepted> [--study <S>] [--segment <SEQ>]`：省略起止日期时自动按指定已解锁样本段（默认 `current_segment_seq`）的课题口径评测并锚定写入 `study_segment_evals`；请求 `seq > current_segment_seq` 时直接报错拒绝。
  - 传入 `--no-save` 时仍允许脱离课题做纯离线匿名公式验证。
- **`qfactor combine`**：
  - 支持 `--study <STUDY>`（默认取当前默认课题）：校验 `current_segment_seq == segment_seq(factor_combine)`，**免填起止日期与股票池口径**，自动捞取该课题内 `status = 'accepted'` 的公式因子，在绑定样本段上完成训练评测并登记入该课题的 `study_factors` 与 `study_segment_evals`。
- **`qbacktest run`**：
  - 新增可选 `--study <STUDY>`：校验 `current_segment_seq >= segment_seq(strategy_backtest)`（即处于 `strategy_backtest` 验证段或已推进至末段 `holdout_audit` 留出段），省略起止日期时自动读取课题当前活跃样本段 `Segment[current_segment_seq]` 的 `[start_date, end_date]` 与 `benchmark`（显式覆盖日期时强制校验 `end <= Segment[current_segment_seq].end_date`），并在 `--save` 入库时记录 `(study_id, segment_seq)`。

### 5.2 `qsuited` HTTP API 扩展

在 `/api` 下新增与调整如下端点：

| 方法与路径 | 功能说明 |
| --- | --- |
| `GET /api/study-templates` | 读取数据库 `study_templates` 中的所有工作流模板及样本段/环节绑定定义 |
| `GET /api/studies?status=&universe=&q=&limit=&offset=` | 分页查询课题列表（支持状态筛选、股票池筛选、关键字搜索，返回各状态计数 `status_counts`、样本段解锁进度与因子/任务计数，支撑百/千级课题规模） |
| `POST /api/studies` | 创建新研究课题（校验样本段递增无重叠与环节绑定单调不变量） |
| `GET /api/studies/{id}` | 获取单个课题完整详情（含样本段列表、环节绑定与推进前风险提示 `advance_warnings`） |
| `PUT /api/studies/{id}` | 更新课题名称、描述及状态（`completed` 已完成 / `voided` 已作废；草稿态下允许调整样本段与绑定） |
| `POST /api/studies/{id}/set-default` | 将指定课题设为当前默认活跃课题 |
| `POST /api/studies/{id}/advance` | 定版推进 `current_segment_seq` 至下一样本段（若有在途挖掘/种子/合成任务一并终止，解锁下一段并冻结前序环节产出，同时由后台 `qworker` 自动异步为本课题 `已采纳` 的组合模型补跑新解锁样本段的选折推理评测） |
| `GET /api/studies/{id}/combine-runs` / `POST /api/studies/{id}/combine-runs` | 查询课题下的异步合成任务列表，或提交新的单模型合成任务（指定 `factor_set_id` 或显式特征列表时允许引用课题内全部已评测公式因子 `status IN ('evaluated', 'accepted')`，未指定时默认取 `accepted` 公式因子；评测模拟口径与课题单因子评测 100% 锁定一致，支持幂等查重与 `base_factor_id` 派生谱系记录） |
| `POST /api/studies/{id}/factor-sets/{set_id}/accept` | 在单因子挖掘准入开放阶段，将指定因子集中的 `evaluated` 公式因子一键批量晋升为 `accepted`（供后续 LLM 挖掘作为 Gate 2 相关性去重排斥基准） |
| `GET /api/studies/{id}/combine-runs/{run_id}` / `POST .../cancel` | 获取单个合成任务详情（含实时折进度、运行日志与结构化派生 Diff）或取消在途合成任务 |
| `GET /api/factors?study_id={id}&segment_seq={seq}&kind=&...` | 按课题查询因子分页列表（如 `kind=expr` 或 `kind=lgbm`），仅返回 `seq <= current_segment_seq` 的已解锁样本段成绩映射 |
| `PUT /api/factors/{target}?study_id={id}` | 更新因子在该课题内的 `status` / `status_note`（仅当对应生产环节仍处于当前活跃样本段时允许修改） |
| `GET /api/jobs?study_id={id}&...` / `POST /api/jobs` | 按课题筛选挖掘任务；提交挖掘任务时必填 `study_id`（仅在 `factor_mining` 所在样本段活跃时可提交，自动注入课题口径与训练段日期） |

### 5.3 Web 控制台交互设计与本期交付边界

1. **顶栏一级模块导航**：
   - 将原「因子 ▾」一级菜单升级为 **「研究 ▾」**，与现有 **「维护任务 ▾」** 并列（未来新增模拟盘、实盘时再平级扩展一级菜单，当前不放空壳占位菜单）；
   - **「研究 ▾」** 本期下挂 **`研究课题`**（跨课题共用的 `策略库` 与 `Prompt 库` 明确归属该菜单层级，待各自后续专项建设时再上线入口，本期不渲染空菜单项）。
2. **「课题分页列表 → 单课题左侧分组工作区」两层结构**：
   - **第一层：`研究课题` 分页列表页（`/studies`）**：
     - 采用标准后端分页（50 条/页）+ 状态筛选（**`进行中`** / `已完成` / `已作废` / `全部`，**默认停留在 `进行中`**）+ 名称搜索框 + 股票池筛选 + 右上角 `新建课题` 按钮；全界面统一展示样本段真实名称而不暴露 `S1/S2/S3` 内部代号；
     - **智能默认落点**：点击任意 `进行中` 课题进入工作区时，**自动选中当前活跃样本段所绑定的第一个研究环节的首个子视图**（如在因子训练段直接落入 `因子挖掘 → 挖掘任务`，多环节同段共享时按拓扑序取首个环节），进来即处于当前工作步骤；`已完成` 课题默认落入 `样本外验收`（未配置验收环节则落入 `概览`），`已作废` 课题默认落入 `概览`。
   - **第二层：单课题工作区（左侧垂直分组侧栏 + 右侧子视图画布，`/studies/{id}/{view}`）**：
     - **侧栏顶部常驻当前阶段与推进动作**：左侧面板最上方直接展示当前所处样本段真实名称（如 `当前阶段：因子训练段`）及次级描边按钮 **`推进至 <下一样本段名称> →`**（当已处于末段时显示 **`完成课题`**），在任意子视图工作或折叠菜单时位置固定不跳动，且不与右侧画布工具栏的主按钮产生视觉冲突；
     - **下方采用单展开手风琴菜单（未解锁环节不展开子项）**：课题未配置的环节隐藏；**尚未推进开启的后置环节仅显示带线性锁图标的一级父项，不展开其子菜单**；已解锁的研究环节采用单展开手风琴（Single-Accordion）模式——**同一时刻最多仅展开一个父菜单的子菜单**：
       - **`概览`**（一级独立项）
       - **`因子挖掘`**（子菜单：**`挖掘任务`**、**`因子同步`**、**`公式因子`**）
       - **`因子合成`**（子菜单：**`因子集`**、**`合成任务`**、**`组合模型`**、**`特征重要性`**）
       - **`策略回测`**（子菜单：**`回测记录`**、**`回测对比`**）
       - **`样本外验收`**（一级独立项）
     - **课题名与回退收归顶栏右上角面包屑**：当前课题名称展示在顶栏右上角 `研究 / 研究课题 / <课题名>` 中（不重复显示“进行中”字样，点击面包屑中的 `研究课题` 即可回退列表，不设突兀的方框回退按钮）。
3. **各子视图本期实现规范（100% 复用线上组件 + 未建 Web 环节留空占位）**：
   - **`概览`**：按线上 `index.css` 统一视觉规范呈现课题锁定的四个基础口径卡片、样本段起止与状态表，以及页面底部带二次确认的「作废此课题…」。
   - **`因子挖掘 → 挖掘任务`**：**100% 原样复用线上现有 `JobsView` + `JobDrawer` + `NewJobModal`**（完整保留自定义列开关、单因子/边际成本、通过率、拦截明细、轮次账单与实时日志抽屉），按 `study_id` 过滤任务列表；新建任务弹窗自动继承课题口径与训练段起止日期（无需手填 `[eval]` 日期）；当 `current_segment_seq > segment_seq(factor_mining)` 或课题非 `active` 时隐藏 `新建任务`。
   - **`因子挖掘 → 因子同步`**：无参数增量同步视图，一键将全局精选代表池中适配本课题股票池的候选公式分发至 `qworker` 完成当前样本段评测与采样秩指纹提取，100% 归档写入课题 `evaluated` 原料池（不夹带前置筛选截断，不污染 `accepted` 挖掘排斥圈，存量已完成任务保留历史记录）。
   - **`因子挖掘 → 公式因子`**：**100% 原样复用线上现有 `FactorsView` + `FactorDrawer`**（限定 `kind = 'expr'`，完整保留全部排序指标列、状态计数、搜索与右侧公式/评测详情抽屉），将原工具栏「股票池筛选」（课题内已唯一锁定）替换为**「已解锁样本段切换 / 跨段核心指标对比」**（未解锁的后置样本段直接不渲染）；挖掘阶段定版后抽屉内的状态改判设为只读。
   - **`因子合成` 下的四个子视图**：
     - **`因子集`（`combine-sets`）**：作为单因子原料池与多因子合成之间的唯一特征筛选与正交去重中枢；顶部工具栏同步感知全局库待同步候选数并提供一键「同步全局因子」双入口联动；新建弹窗内调整标量指标与快慢半衰期（`IR`、`Fitness`、`|RankIC|`、`双边换手上下限`、`日秩自相关上下限`、`正收益年份占比`、集合并/交/差）时由控制面毫秒级实时预览标量达标漏斗；未开启截面秩相关去重时点击保存同步即刻就绪，开启 `最大截面秩相关` 时创建 `TaskKind::FactorSet` 任务交由 `qworker` 集群无上限多核执行精确正交去重，并在「因子集」列表行原地内联展示排队/去重进度条与取消/重试操作（同步纳入顶栏「任务中心」），就绪后支持一键拉起合成训练、继续派生新版或批量设为课题 `accepted`。
     - **`合成任务`（`combine-jobs`）**：对齐 `运行中 / 排队中 / 已结束` 三栏与 FIFO 串行调度，展示来源因子集、折训练进度、耗时、状态及操作（取消、失败重填参数、查看产出模型抽屉）；新建/派生弹窗默认优先按「选择因子集」极简选定入模特征（同时保留全部已采纳与手动勾选模式）。
     - **`组合模型`（`combine-models`）**：纯净展示已入库的 `kind = 'lgbm'` 组合模型排行榜（去除课题内恒定的股票池与类型冗余列），工具栏同步展示当前样本段「池内最优单因子」基准指标，支持已解锁样本段切换与跨段对比、多模型准入采纳，并在抽屉内展示来源因子集及自动根据 `base_factor_id` 计算的结构化特征与超参变更 Diff。
     - **`特征重要性`（`combine-importance`）**：纯粹针对单个选定组合模型的自身入模特征展示跨折平均 `Gain 占比`、`Split 占比`、`跨折有效折数` 与单因子 `IR`，支持一键剔除低贡献尾部与低跨折稳定特征后直接派生合成任务，或一键**「保存为因子集」**反哺后续多周期/多超参实验。
   - **`策略回测`、`样本外验收` 下的子视图**：**本期 Web 端统一留空占位**（仅保留左侧手风琴导航层级与阶段解锁状态，右侧画布展示简洁空态占位；对应计算通过 CLI 执行，Web 操作表单与可视化视图留待后续专项逐个精细设计）。
4. **新建课题与单向推进交互**：
   - 新建课题弹窗采用**纯工作流模板驱动**：直接拉取 `/api/study-templates` 锁定所选模板的样本段结构、名称与研究环节绑定（默认选中首位的 `standard_2seg` 标准两段模板），界面上仅只读展示各样本段名称及对应环节标签，研究者只需确认或调整各样本段的起止日期（默认样本内研发段 `2016-01-04 ~ 2024-12-31`，样本外留出段 `2025-01-02 ~` 空；非标拓扑通过 CLI `--bind` 或扩展 `study_templates` 表创建）；
   - 点击侧栏顶部 `推进至 <下一样本段名称> →` 时弹出确认框，若存在在途任务或当前段产出偏少则给出非阻断风险提示，由研究者确认后推进。

---

## 6. Workspace 模块改动边界与验收基线

| 模块路径 | 核心改动职责 |
| --- | --- |
| `crates/qsuite-factor-store` | 新增 `factor` v9/v10/v11/v12/v13 迁移（含 `study_templates` 种子数据、存量基线自动纳管、精选与种子运行表、课题合成任务表 `study_combine_runs`、`factor_lgbm_specs.base_factor_id` 及课题因子集表 `study_factor_sets` / `study_factor_set_items`）；实现 `StudyFactorSet` 指标/半衰期筛选与采样秩指纹正交抽样预览及快照持久化、`StudyCombineRun` CRUD、结构化派生变更对比（`CombineDiff`）与推进风险提示检查器。 |
| `crates/qsuite-research` | 基于 `KernelBackend` 统一编排因子库精选（Curation）、课题全局因子增量同步水化（Study Factor Sync）、课题异步因子合成训练模型归档及阶段推进后的已采纳组合模型新样本段自动评测状态流转，将重度计算 100% 卸载至 `qworker`。 |
| `crates/qsuite-mining` / `bins/qworker` | `MineOrchestrator` 与去重门禁接入 `study_id` 作用域，确保候选去重、覆盖率统计、拥挤簇与避坑查询严格限定于目标课题；无状态 `qworker` 承载挖掘求值、因子治理、种子筛选、多核并行特征合成训练（`RunCombine`）与组合模型推理评测（`EvalLgbm`）。 |
| `crates/qsuite-backtest-store` / `bins/qbacktest` | 新增 `backtest` v2 迁移（`study_id`, `segment_seq`）；`qbacktest run --study` 实现绑定样本段自动路由与 `> end_c` 后置不可见硬拦截。 |
| `crates/qsuite-jobs` / `bins/qsuited` | 新增 `jobs` v11 迁移（`study_id`）；实现 `/api/study-templates`、`/api/studies/*` 分页查询、经 `WorkerCluster` + `CloudAutoscaler` 调度的 FIFO 串行因子合成任务（`/api/studies/{target}/combine-runs` 与 `/single-factor-benchmark`）及 `advance` 定版推进编排。 |
| `bins/qfactor` | 新增 `qfactor study` 子命令组；`create / eval / combine / list / show / status` 全量支持 `--study`、默认课题路由及 `current_segment_seq` 可见性防火墙。 |
| `web` | 顶栏升级为「研究 ▾ → 研究课题」；实现「研究课题」分页列表页、单课题「顶部阶段推进 + 单展开手风琴左侧栏」工作区、模板驱动的新建课题弹窗、`概览` 页、`因子挖掘`（挖掘任务 / 因子同步 / 公式因子）与 `因子合成`（因子集双入口同步与筛选 / 合成任务 / 组合模型 / 特征重要性）双向闭环。 |

**核心验收基线**：
1. **静态不变量与数据库模板完备**：单测覆盖迁移后默认 4 套 `study_templates` 数据完整性，以及样本段日期重叠、研究环节绑定倒挂、`holdout_audit` 未独占末段、已启用课题篡改契约等非法输入的精确报错拦截；
2. **统一可见性防火墙严密**：集成测试验证在任意 `current_segment_seq = c` 下，Web API 与 CLI（`qworker`、`qfactor eval`、`qfactor combine`、`qbacktest run`、`qfactor list`）均完全不可见且禁止访问 `seq > c` 的任何后置样本段数据，同时 `< start_c` 的算子预热与 LightGBM 首折回看正常工作，且 `c > segment_seq(phase)` 时上游环节准入名单严格只读锁定；
3. **非阻断推进自主可控**：验证存在在途任务或少量因子时 `advance` 正确返回结构化风险提示（`advance_warnings`），确认后可正常推进并自动收尾在途任务；
4. **跨课题隔离与存量生产库零丢失升级**：验证并行课题判定与去重互不串味；基于完整存量 SQLite 快照执行迁移测试，验证 100% 记录无损归入 `legacy_baseline` 且外键完整性检查零告警。
