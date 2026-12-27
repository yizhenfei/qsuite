# 全局因子库（「因子研究 / 挖掘任务 / 挖掘靶场 / 因子治理」）与课题「因子筛选」架构设计

本文档定义 QSuite 将自动因子挖掘与全局单因子研发彻底迁入全局「因子库」工作区、并以显式**「挖掘靶场（`MiningRange`）」**作为闭合时间窗与去重排斥圈契约的技术架构方案，涵盖分层拓扑、领域模型与时间防火墙不变量、`db/qsuite.db` 完整逻辑 DDL 与存量生产库无损迁移、执行引擎与 `qworker` 调度契约、HTTP API / RBAC / `qsuite` CLI 规范、Web 控制台信息架构及验收基线。

相关既有设计参见：[研究课题与样本段工作流](study-workflow.md)、[全局因子库双层治理](factor-curation.md)、[LLM 自动因子挖掘](llm-gen.md)、[GRU 时序神经网络因子挖掘](gru-mining.md)、[任务与算力调度架构](task-compute-model.md)、[外部策略研究仓库与 `qsuite` CLI](external-repo-cli.md)。

## 设计状态与变更约定

本文档为「全局因子库（因子研究 / 挖掘任务 / 挖掘靶场 / 因子治理）与课题因子筛选解耦」重构的待评审设计基线。经用户确认设计文档与配套交互原型后锁定实施；后续如调整靶场契约、时间防火墙判定公式、数据库 Schema 或阶段枚举，须先更新本文档再修改代码。

---

## 1. 背景痛点、架构目标与职责边界

### 1.1 现状核心痛点

1. **资产与治理已全局化，研发与挖掘入口却锁死在局部课题**：
   - `factors`、`factor_curations`、`factor_fingerprints`、`strategies` 及全局 `tasks` 队列均已是全局共享资产或服务；但 LLM 自动公式挖掘（`jobs` / `mining_runs`）、GRU 挖掘（`gru_mining_runs`）以及人工单因子研究仍强绑定某个 `Study` 的 `factor_mining` 阶段。
   - 实际研究中被迫先建立空壳课题充当“挖矿机”，再经离线 `Factor Curation` 精梳，最后由下游目标课题点击「同步全局因子」复用，概念绕行且生命周期错位。
2. **持续生产与有限交付的生命周期冲突**：
   - **全局因子研究与自动挖掘**是无明确终点的上游原料生产：接入新数据字段、更换新 LLM、迭代 Prompt 模板或人工提出新经济假设时，需持续向全局因子库供血；
   - **研究课题（`Study`）**是有限周期的下游假设检验与策略交付：推进至后置样本段即冻结前序阶段，结项（`completed`）或作废（`voided`）后永久只读，导致挖矿与单因子研发入口被锁死。
3. **课题内被迫引入状态补丁与权限撕裂**：
   - 为防止同步入池的全局代表公式堵塞同一课题内 LLM 挖掘的 Gate 2 相关性排斥圈，系统被迫在 `study_factors` 内拆分 `evaluated`（同步原料）与 `accepted`（挖掘排斥圈）两套语义，并在「因子集」视图额外塞入「批量晋升 `accepted`」按钮。
   - 在 `qsuited` Bearer Token RBAC 矩阵中，`POST /jobs` 已被划归 `admin` 管控，与课题内常规研究操作（`research`）边界不一致。
4. **跨课题同步缺乏因子级发现时间防火墙**：
   - 现有 `Study Factor Sync` 仅针对 `empirical_deadwood` 校验 `evidence_end_date > seg_end`，对在较晚区间（如 `2016..2024`）通过上千次搜索筛选入库的因子缺少 `discovery_end_date` 级别的水印拦截；下游若把 `2023..2024` 设为验证或留出段，仍可能引入隐蔽的选择穿越（Selection Leakage）。

### 1.2 设计目标与双层分层拓扑

重构遵循**单轨清晰、源头闭合、向下单向消费**原则：将「全局因子库」建设为包含 **`因子研究`、`挖掘任务`、`挖掘靶场`、`因子治理`** 四大平级能力的资产研发中心；课题内彻底移除自动挖掘与新单因子生产入口，收敛为纯粹的筛选、合成、回测与验收闭环，两层仅通过带时间防火墙的「因子同步」单向衔接。

```mermaid
flowchart TB
    subgraph GlobalLayer["全局「因子库」工作区 (研究 → 因子库)"]
        direction LR
        subgraph Ranges["挖掘靶场 MiningRange (闭合时间窗 / 锁定口径)"]
            RInfo["靶场概览 · 排斥圈因子\n模型效率对比"]
        end
        Research["因子研究\n(全局 EXPR + 纯行情 GRU 浏览\n人工新建单因子 + 靶场评测)"]
        Jobs["挖掘任务\n(LLM 公式挖掘 + 纯行情 GRU 挖掘\n按靶场筛选与发起)"]
        Dict[("全局因子字典 factors\n(含 discovery_end_date 水印)")]
        Curate["因子治理 Factor Curation\n(锚定窗体检 + 跨靶场去重打标)"]
        Research -->|"评测 / 入排斥圈"| Ranges
        Jobs -->|"绑定靶场执行"| Ranges
        Ranges -->|"准入写入 / MIN(watermark)"| Dict
        Dict --> Curate
        Curate -->|"keep 代表集"| SyncGate
    end

    SyncGate{"时间防火墙\ndiscovery_end_date <= end_c\n(手工未打标 NULL 豁免)"}

    subgraph StudyLayer["课题「研究闭环」层 (研究 → 研究课题)"]
        direction LR
        P1["因子筛选 (factor_screening)\n因子同步 · 候选因子 · 因子集"]
        P2["因子合成 (factor_combine)\nLightGBM 合成 + 课题 GRU 合成\n(必选 factor_set_id)"]
        P3["策略回测 (strategy_backtest)\n回测记录 · 回测对比"]
        P4["样本外验收 (holdout_audit)\n零调优验收"]
        P1 -->|"定版推进 Advance"| P2 --> P3 --> P4
    end

    SyncGate -->|"Study Factor Sync (增量水化)"| P1
```

### 1.3 与既有设计的一致性与差异对照

| 维度 | 与既有设计保持一致 | 本次重构收敛差异 |
| --- | --- | --- |
| **底层资产字典** | `factors`、`factor_evals`、`factor_fingerprints`、`factor_curations`、`blobs/` CAS 继续全局内容寻址共享 | `factors` 新增可空发现水印列 `discovery_end_date` |
| **在线严进与离线精梳** | `canonical_hash` 跨源复用、在线数值病态/死水/克隆拦截与离线 `0.95` 紧致聚类规则不变 | 挖掘的 Gate 2 排斥圈与 Prompt 记忆从 `study_id` 切换为 `mining_range_id` |
| **统一任务与算力面** | `tasks` 主表、`TaskManager`、`ComputeScheduler`、`qworker` 纯无状态算力节点定位不变 | `jobs` 改为绑定 `mining_range_id`；`gru_mining_runs` 与 `factor_eval_tasks` 以物理互斥 `CHECK` 同时支撑全局靶场与课题 |
| **课题阶段与单向推进** | `Study` 仍采用数据库模板驱动的「N 样本段 × 研究环节」单调推进与后置不可见防火墙 | 移除 `factor_mining` 阶段，首阶段更名为 `factor_screening`（因子筛选）；原「研究因子」更名为「候选因子」；「因子集」归入 `factor_screening` |
| **顶栏导航结构** | 维持 `研究 ▾` / `任务与算力 ▾` / `维护任务 ▾` 三大一级菜单，不新增顶栏一级菜单 | `研究 ▾` 下新增 **`因子库`**（第 3 级采用顶部横向轻量 Tab：`因子研究 \| 挖掘任务 \| 挖掘靶场 \| 因子治理` + 全宽画布；单靶场详情采用左侧 3 项边栏）；原 `维护任务 ▾ → 因子治理` 迁入 |

---

## 2. 核心领域模型与不变量

### 2.1 全局挖掘靶场（`MiningRange`）

采用显式命名的**挖掘靶场（`MiningRange`）**作为全局因子研究与自动挖掘的配置契约、Gate 2 相关性排斥圈、Prompt 动态记忆边界及**跨模型挖掘效率横向对比基准**（命名显式避开算力池 `ComputePool`、连接池 `SqlitePool` 及股票池 `universe / avg_pool_count`，避免跨层撞车）。

1. **契约字段（创建后随首个任务/因子锁定）**：
   - 多市场域与交易评测口径：`market`（`'cn_a' | 'crypto'`）、`bar_interval`（`'15m' | '1h' | '4h' | '1d'`，`cn_a` 固定 `'1d'`）、`fee_bps`（`REAL >= 0`，A 股默认 `0.0`）、`universe`、`benchmark`、`min_list_days`（`crypto` 固定 `0`）、`neutralize`（`crypto` 固定 `'none'`）、`exec_price`；
   - **强制闭合时间窗**：`start_date` 与 `end_date` **均为必填非空（`NOT NULL`）**，且满足 `start_date <= end_date`。严禁将 `end_date` 设为开放右边界 `NULL`，从源头防止全局挖掘自动吞入最新日期从而击穿下游所有课题的样本外留出段。
2. **生命周期状态机**：

```mermaid
stateDiagram-v2
    [*] --> DraftActive: 创建挖掘靶场 (status='active', 无任务与因子记录)
    DraftActive --> DraftActive: 允许编辑口径与闭合区间
    DraftActive --> LockedActive: 发起首个任务或入靶场首个因子
    LockedActive --> Archived: 归档 (非阻断提示 + 自动取消在途任务)
    Archived --> LockedActive: 重新启用 (恢复接收新任务)
```

   - **草稿态**：名下不存在任何 `jobs`、`mining_runs`、`gru_mining_runs`、`factor_eval_tasks` 或 `mining_range_factors` 记录时，允许修改基础口径与起止日期。
   - **锁定只读态**：一旦名下产生任意上述记录，交易口径与 `[start_date, end_date]` 永久锁定只读（仅允许修改 `name`、`description` 及切换 `active` / `archived`）。
   - **归档语义**：归档操作对存在排队/运行/暂停中任务的靶场给出非阻断式提示，确认后原子取消在途挖掘与靶场评测任务并将状态置为 `archived`；归档靶场禁止新建或重试任务（返回 `409 Conflict`），历史任务、日志、排斥圈因子与模型效率对比仍完整只读可查，并允许随时重新启用。
3. **排斥圈、动态记忆与模型效率对比**：
   - 不同 `MiningRange` 之间互不干扰，允许针对相同股票池同时维护不同时间窗或不同中性化口径的靶场。
   - 同一 `MiningRange` 下的历次 LLM / 纯行情 GRU 挖掘任务共享：
     - `mining_range_factors` 中的 `accepted` 集合作为 Gate 2 截面秩相关排斥基准（底层 `factor_fingerprints` 仍按 `fp_config_hash` 全局共享缓存）；
     - LLM Prompt 的 `library_coverage_stats`（靶场内 `accepted` 因子字段/算子频次）、`correlated_hubs_top12`（本靶场 `mining_runs` 触发 `too_correlated` 冲突 Top-12）与 `avoid_list`（本靶场 `hash_dup` / 拒绝记录）；
     - **模型效率对比视图**：同一靶场、同口径闭合窗下按 `model_id` / 引擎汇总任务数、总生成、总有效、通过率、单因子均摊成本与 Fitness 成本，消除不同区间/口径导致的横向失真。

### 2.2 因子发现时间水印（`discovery_end_date`）与同步时间防火墙

1. **水印定义与更新不变量**：
   - `factors.discovery_end_date`（`TEXT`，`YYYY-MM-DD`，可空）记录该因子资产**最早通过挖掘准入或显式打标**时所使用的挖掘靶场闭合截止日 `range.end_date`。
   - **自动挖掘新晋入库**：由 LLM 或纯行情 GRU 自动挖掘首次写入 `factors` 时，置 `discovery_end_date = range.end_date`。
   - **跨靶场复用收紧**：当另一挖掘靶场经 `canonical_hash` 复用已有非 `manual` `factor_id` 且将其判入靶场时，按单调更早原则更新：
     $$\text{discovery\_end\_date} \leftarrow \begin{cases} \text{range.end\_date} & \text{if existing IS NULL and source} \neq \text{'manual'} \\ \min(\text{existing}, \text{range.end\_date}) & \text{if existing IS NOT NULL} \\ \text{existing} & \text{otherwise} \end{cases}$$
   - **手工单因子研究规则**：研究员在全局「因子库 → 因子研究」或通过 `qsuite factor create` 创建的手工公式因子（`source = 'manual'`），默认 `discovery_end_date = NULL`（经典文献先验免检）；若创建时显式勾选「绑定靶场发现水印」（如 Agent 批量探索防穿越，`--stamp-watermark`），则写入对应靶场的 `range.end_date`（且同样支持在更早靶场复现时按 `MIN` 收紧）。
2. **课题同步时间防火墙**：
   - 当课题在活跃样本段 `Segment c`（截止日 `end_c`；开放末段时取本地 `manifest.latest_trade_date` 或视为无上界）执行 `Study Factor Sync` 时，在既有市场域隔离（`f.market = study.market`）基础上，候选 SQL 增加硬性发现时间防火墙谓词：
     ```sql
     AND (
         f.discovery_end_date IS NULL
         OR :end_c IS NULL
         OR f.discovery_end_date <= :end_c
     )
     ```
   - 同步扫描与课题详情接口同时统计并透出 **`firewall_blocked_count`**：满足股票池兼容、未 `rejected`、属于全局代表（或无治理记录）但因 `discovery_end_date > :end_c` 被时间防火墙拦截的因子数量。
   - 既有离线治理死水防火墙（`c.verdict = 'empirical_deadwood' AND c.evidence_end_date > :end_c` 豁免死水标签）继续保留并协同生效。
   - **纯行情 GRU 因子复用**：全局靶场产出的纯行情 GRU 因子（`kind = 'gru'` 且 `factor_gru_specs.factor_set_id IS NULL`）写入同样的 `discovery_end_date = range.end_date`，后续支持按兼容股票池与时间防火墙同步评测进入课题候选池。

### 2.3 LLM、GRU 与单因子评测任务的分轨划分

| 任务类型 | 归属域 | 输入限制 | 产出归属表 | 发现水印 |
| --- | --- | --- | --- | --- |
| **LLM 公式挖掘** | 全局 `MiningRange` | 必选启用中靶场，锁定口径与闭合区间；无 `study_id` | `factors(kind='expr')` + `mining_range_factors(origin='llm')` | `range.end_date` |
| **纯行情 GRU 挖掘 / 训练** | 全局 `MiningRange` | 必选启用中靶场；`feature_set != 'none'` 且禁止传 `factor_set_id` | `factors(kind='gru')` + `factor_gru_specs(factor_set_id=NULL)` + `mining_range_factors(origin='gru')` | `range.end_date` |
| **全局人工单因子研究评测** | 全局 `MiningRange` | 选定目标靶场，在闭合窗内评测并可登记入靶场名册 | `factor_evals` + 可选 `mining_range_factors(origin='manual')` | 默认 `NULL`；显式勾选则 `range.end_date` |
| **课题内候选因子跨段补评** | 课题 `Study` | 仅限本课题已同步/已采纳因子，严格受 `current_segment_seq` 防火墙约束 | `factor_evals` + `study_segment_evals` | 不变 |
| **课题 GRU 合成** | 课题 `factor_combine` 阶段 | **必选 `factor_set_id`**（允许叠加或不叠加内置行情特征）；锁定课题口径与当前样本段 | `factors(kind='gru')` + `factor_gru_specs(factor_set_id=NOT NULL)` + `study_factors(origin='combined')` + `study_segment_evals` | `NULL`（属课题内合成产物，不参与跨课题同步） |

- 推进课题游标 `Advance` 至后置样本段时，后台 `qworker` 除为已采纳 `lgbm` 模型补跑新段选折推理评测外，同步覆盖本课题已采纳的 `gru` 合成模型（`origin = 'combined'`）。

### 2.4 课题四阶段（`PhaseKind`）与「因子集」协作边界

1. **阶段枚举重命名**：
   - 将原 `factor_mining`（因子挖掘）更名为 **`factor_screening`（因子筛选）**；完整四阶段保持单调拓扑序不变：
     1. `factor_screening`（因子筛选）
     2. `factor_combine`（因子合成）
     3. `strategy_backtest`（策略回测）
     4. `holdout_audit`（样本外验收）
2. **预设模板同步更新**（`study_templates`、`study_template_segments`、`study_template_phases`）：
   - `standard_2seg`（默认）：`样本内研发段` 绑定 `factor_screening, factor_combine, strategy_backtest`；`样本外留出段` 绑定 `holdout_audit`。
   - `staged_3seg`：首段更名为 **`因子筛选段`**（绑定 `factor_screening`），其余两段为 `组合与策略验证段`、`样本外留出段`。
   - `strict_4seg`：首段更名为 **`因子筛选段`**（绑定 `factor_screening`），其余三段不变。
   - `direct_3seg`：首段更名为 **`因子筛选段`**（绑定 `factor_screening`），其余两段不变。
3. **课题首阶段提纯与「因子集」上移**：
   - 将原课题内子视图「研究因子」更名为 **`候选因子`**，避免与全局「因子库 → 因子研究」重名混淆；
   - `factor_screening` 子视图闭环收敛为：**`因子同步` → `候选因子` → `因子集`**（不承载新建单因子研发与自动挖掘入口）；
   - 当 `current_segment_seq == segment_seq(factor_screening)` 时：开放全局同步、候选因子筛选与淘汰标记、因子集全功能构建与正交去重；
   - 当课题推进至后置 `factor_combine` 阶段（`current_segment_seq > segment_seq(factor_screening)`）时：锁定禁止同步新全局因子与按新标量条件从宽池新建因子集；**仅允许在 `特征重要性` 视图对既有组合模型执行特征剪枝另存为新因子集（`source_kind = 'model_prune'`）**，因为子集收缩不引入任何未在筛选段审查过的新单因子。
   - **移除冗余状态补丁**：`study_factors.status` 回归纯粹的人工筛选语义，彻底移除仅为给课题内 LLM 挖掘排斥圈服务的 `POST /api/studies/{target}/factor-sets/{set_id}/accept` 接口及前端「批量晋升 `accepted`」按钮。

---

## 3. SQLite 存储架构与存量生产库无损迁移（`db/qsuite.db`）

### 3.1 实体关系图（ER Diagram）

```mermaid
erDiagram
    MINING_RANGES ||--o{ JOBS : "mining_range_id"
    MINING_RANGES ||--o{ MINING_RUNS : "mining_range_id"
    MINING_RANGES ||--o{ GRU_MINING_RUNS : "mining_range_id (nullable)"
    MINING_RANGES ||--o{ FACTOR_EVAL_TASKS : "mining_range_id (nullable)"
    MINING_RANGES ||--o{ MINING_RANGE_FACTORS : "range_id"
    FACTORS ||--o{ MINING_RANGE_FACTORS : "factor_id"
    FACTOR_EVALS ||--o{ MINING_RANGE_FACTORS : "eval_id"
    MINING_RUNS ||--o{ MINING_ATTEMPTS : "run_id"
    MINING_RUNS ||--o{ MINING_MESSAGES : "run_id"
    GRU_MINING_RUNS ||--o{ GRU_MINING_ATTEMPTS : "run_id"

    STUDIES ||--|{ STUDY_SEGMENTS : "study_id"
    STUDIES ||--|{ STUDY_PHASES : "study_id (factor_screening...)"
    STUDIES ||--o{ STUDY_FACTORS : "study_id"
    STUDIES ||--o{ STUDY_FACTOR_SETS : "study_id"
    STUDIES ||--o{ STUDY_SEED_RUNS : "study_id"
    STUDIES ||--o{ STUDY_COMBINE_RUNS : "study_id"
    STUDIES ||--o{ GRU_MINING_RUNS : "study_id (nullable, combine only)"
    STUDIES ||--o{ FACTOR_EVAL_TASKS : "study_id (nullable)"
    STUDIES ||--o{ BACKTEST_RUNS : "study_id"

    MINING_RANGES {
        int id PK
        text market "cn_a | crypto"
        text bar_interval "15m | 1h | 4h | 1d"
        real fee_bps ">= 0"
        text name UQ
        text universe
        text benchmark
        int min_list_days
        text neutralize
        text exec_price
        text start_date "NOT NULL"
        text end_date "NOT NULL (closed)"
        text status "active | archived"
    }

    MINING_RANGE_FACTORS {
        int range_id PK "FK mining_ranges.id"
        int factor_id PK "FK factors.id"
        int eval_id FK "factor_evals.id"
        text status "accepted | rejected"
        text status_note
        text origin "llm | gru | manual"
    }
```

### 3.2 关键架构取舍（Design Rationale）

1. **为何采用「挖掘靶场（`MiningRange`）」而非「挖掘池（`MiningPool`）」？**
   - 代码库内已存在 `ComputePool`、`SqlitePool`、`ProviderPermitPool` 及业务词「股票池（`avg_pool_count`）」。「靶场（`Range`）」精准传达“固定口径、闭合区间、同台横向对比不同 LLM/GRU 效率”的语义，彻底避免跨层概念撞车。
2. **为何 `mining_ranges.end_date` 强制非空闭合？**
   - 开放右边界的全局挖掘会随着行情更新不断把未来日期纳入因子筛选，导致下游任何课题的样本外留出段都被静默穿透。强制闭合 `end_date` 将时间水位显式固化在靶场契约上，并与 `factors.discovery_end_date` 形成可验证的硬边界。
3. **为何 `mining_range_factors` 直接存 `eval_id`，而不另建 `range_evals` 子表？**
   - 与支持 `N` 样本段并排对比的 `Study` 不同，每个 `MiningRange` 的评测窗口与交易口径唯一锁定（1 个靶场内每个因子仅有一条权威评测记录）。直接内联 `eval_id REFERENCES factor_evals(id)` 既省去无意义的 1:1 连接表，也让 `accepted_attempt_fitness` 视图与排斥圈查询保持单跳直连。
4. **为何 `gru_mining_runs` 与 `factor_eval_tasks` 均用物理 `CHECK` 互斥约束分轨，而非拆成同构双表？**
   - 两类业务分别共享完全一致的 `task_id` 主键、检查点触发器、尝试明细与 `qworker` 执行协议。通过单表 `CHECK ((mining_range_id IS NOT NULL AND study_id IS NULL AND segment_seq IS NULL) OR (mining_range_id IS NULL AND study_id IS NOT NULL AND segment_seq IS NOT NULL))` 在数据库层硬保证归属互斥，同时避免同构双表与双份维护成本。
5. **为何热表 `tasks` 不新增 `mining_range_id` 列？**
   - `tasks` 是高频更新的全局热表（进度、阶段、等待原因刷新）。为避开列膨胀与写放大，全局任务迁出后仅将 `tasks.study_id` 置 `NULL`，`TaskCenter` 读 API 在查询层关联 `jobs` / `gru_mining_runs` / `factor_eval_tasks` / `mining_ranges` / `studies` 投影统一的 `scope_kind`、`scope_id`、`scope_name` 与精确 `detail_route`。
6. **为何将全局「因子研究」收归「因子库」，课题首阶段仅留「候选因子」？**
   - 人工假设探索本质上与自动挖掘一样是在生产全局可复用单因子，放回全局「因子库」才能直接浏览全库治理状态（`keep / dup / deadwood`）、复查多口径历史评测并避免受单一课题生命周期束缚；课题首阶段提纯为「候选因子」后，职责严格限定为筛选和正交建集，心智边界最干净。

### 3.3 逻辑 DDL 演进

#### 3.3.1 `factor` 命名空间（Migration `v23: global_factor_mining`，`disable_foreign_keys: true`）

*(注：`factor` `v18` 已由多市场 Crypto 基线 `multi_market_crypto` 占用，`backtest` 当前为 `v7`，`jobs` 当前为 `v15`。)*

```sql
-- 1. 全局挖掘靶场主表（强制闭合时间窗，支持 cn_a / crypto 多市场契约）
CREATE TABLE mining_ranges (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    market        TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    bar_interval  TEXT NOT NULL DEFAULT '1d' CHECK (bar_interval IN ('15m', '1h', '4h', '1d')),
    fee_bps       REAL NOT NULL DEFAULT 0.0 CHECK (fee_bps >= 0.0),
    name          TEXT NOT NULL UNIQUE,
    description   TEXT NOT NULL DEFAULT '',
    universe      TEXT NOT NULL,
    benchmark     TEXT NOT NULL,
    min_list_days INTEGER NOT NULL DEFAULT 60 CHECK (min_list_days >= 0),
    neutralize    TEXT NOT NULL CHECK (neutralize IN ('none', 'market', 'sector', 'industry', 'subindustry')),
    exec_price    TEXT NOT NULL CHECK (exec_price IN ('open', 'vwap')),
    start_date    TEXT NOT NULL,
    end_date      TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'archived')),
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    CHECK (start_date <= end_date)
);

CREATE INDEX idx_mining_ranges_market ON mining_ranges(market, status, id DESC);
CREATE INDEX idx_mining_ranges_status ON mining_ranges(status, id DESC);
CREATE INDEX idx_mining_ranges_universe ON mining_ranges(universe, status);

-- 2. 靶场内因子名册与排斥圈表（直接锚定唯一权威 eval_id）
CREATE TABLE mining_range_factors (
    range_id    INTEGER NOT NULL REFERENCES mining_ranges(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gru', 'manual')),
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (range_id, factor_id)
);

CREATE INDEX idx_mining_range_factors_status ON mining_range_factors(range_id, status);
CREATE INDEX idx_mining_range_factors_factor ON mining_range_factors(factor_id);

-- 3. 全局因子主表新增发现时间水印
ALTER TABLE factors ADD COLUMN discovery_end_date TEXT;
CREATE INDEX idx_factors_discovery_end ON factors(discovery_end_date)
    WHERE discovery_end_date IS NOT NULL;

-- 4. 因子同步运行记录新增时间防火墙拦截计数
ALTER TABLE study_seed_runs ADD COLUMN firewall_blocked_count INTEGER NOT NULL DEFAULT 0;

-- 5. 重建 mining_runs（study_id -> mining_range_id NOT NULL）
CREATE TABLE mining_runs_new (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    mining_range_id   INTEGER NOT NULL REFERENCES mining_ranges(id),
    model             TEXT NOT NULL,
    endpoint          TEXT NOT NULL,
    config_hash       TEXT NOT NULL,
    config_toml       TEXT NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('running', 'completed', 'stopped', 'failed')),
    rounds_completed  INTEGER NOT NULL DEFAULT 0,
    total_generated   INTEGER NOT NULL DEFAULT 0,
    total_accepted    INTEGER NOT NULL DEFAULT 0,
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    started_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL
);
CREATE INDEX idx_mining_runs_range ON mining_runs(mining_range_id, id DESC);

-- 6. 重建 gru_mining_runs（新增 mining_range_id 并强制互斥约束；保留任务统一主键 task_id）
CREATE TABLE gru_mining_runs_new (
    task_id          INTEGER PRIMARY KEY REFERENCES tasks(task_id),
    mining_range_id  INTEGER REFERENCES mining_ranges(id) ON DELETE CASCADE,
    study_id         INTEGER REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq      INTEGER,
    config_hash      TEXT NOT NULL,
    config_toml      TEXT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'stopped', 'cancelled', 'failed')),
    trials_total     INTEGER NOT NULL DEFAULT 0,
    trials_completed INTEGER NOT NULL DEFAULT 0,
    total_accepted   INTEGER NOT NULL DEFAULT 0,
    error_message    TEXT,
    started_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    finished_at      TEXT,
    CHECK (
        (mining_range_id IS NOT NULL AND study_id IS NULL AND segment_seq IS NULL)
        OR (mining_range_id IS NULL AND study_id IS NOT NULL AND segment_seq IS NOT NULL)
    )
);
CREATE INDEX idx_gru_mining_runs_range ON gru_mining_runs(mining_range_id, task_id DESC);
CREATE INDEX idx_gru_mining_runs_study ON gru_mining_runs(study_id, task_id DESC);

-- 7. 演进 study_factor_eval_tasks -> factor_eval_tasks（同时承载全局靶场单因子评测与课题跨段补评）
CREATE TABLE factor_eval_tasks (
    task_id             INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    mining_range_id     INTEGER REFERENCES mining_ranges(id) ON DELETE CASCADE,
    study_id            INTEGER REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq         INTEGER,
    factor_id           INTEGER REFERENCES factors(id) ON DELETE SET NULL,
    target_kind         TEXT    NOT NULL CHECK (target_kind IN ('expr', 'lgbm', 'gru')),
    request_json        TEXT    NOT NULL,
    result_summary_json TEXT,
    created_at          TEXT    NOT NULL,
    updated_at          TEXT    NOT NULL,
    CHECK (
        (mining_range_id IS NOT NULL AND study_id IS NULL AND segment_seq IS NULL)
        OR (mining_range_id IS NULL AND study_id IS NOT NULL AND segment_seq IS NOT NULL)
    )
);
CREATE INDEX idx_factor_eval_tasks_range ON factor_eval_tasks(mining_range_id, task_id DESC);
CREATE INDEX idx_factor_eval_tasks_study ON factor_eval_tasks(study_id, segment_seq, task_id DESC);

-- 8. 重建 study_template_phases 与 study_phases（'factor_mining' -> 'factor_screening'）
CREATE TABLE study_template_phases_new (
    template_id INTEGER NOT NULL REFERENCES study_templates(id) ON DELETE CASCADE,
    phase_kind  TEXT NOT NULL CHECK (phase_kind IN (
                    'factor_screening', 'factor_combine', 'strategy_backtest', 'holdout_audit'
                )),
    segment_seq INTEGER NOT NULL,
    PRIMARY KEY (template_id, phase_kind),
    FOREIGN KEY (template_id, segment_seq) REFERENCES study_template_segments(template_id, seq) ON DELETE CASCADE
);

CREATE TABLE study_phases_new (
    study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    phase_kind  TEXT NOT NULL CHECK (phase_kind IN (
                    'factor_screening', 'factor_combine', 'strategy_backtest', 'holdout_audit'
                )),
    segment_seq INTEGER NOT NULL,
    PRIMARY KEY (study_id, phase_kind),
    FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
);
```

*(注：实施 SQL 中所有 `*_new` 表均在完成数据拷贝与 `sqlite_sequence` 同步后 `DROP` 旧表并 `RENAME` 为目标表名，重建索引与检查点触发器，旧 `study_factor_eval_tasks` 完整迁移至 `factor_eval_tasks` 后移除，并执行 `PRAGMA foreign_key_check`。)*

#### 3.3.2 `jobs` 命名空间（Migration `v19: global_mining_range_jobs`，`disable_foreign_keys: true`）

```sql
-- 1. 重建 jobs 表（study_id -> mining_range_id NOT NULL；保留 task_id PK=FK 及现网全部字段）
CREATE TABLE jobs_new (
    task_id                 INTEGER PRIMARY KEY REFERENCES tasks(task_id),
    kind                    TEXT NOT NULL DEFAULT 'factor_mine',
    status                  TEXT NOT NULL DEFAULT 'queued'
                            CHECK (status IN ('queued', 'running', 'completed', 'failed', 'cancelled')),
    title                   TEXT NOT NULL,
    stop_reason             TEXT,
    pricing_model           TEXT NOT NULL,
    currency                TEXT NOT NULL,
    max_cost_per_factor     TEXT NOT NULL,
    window_secs             INTEGER NOT NULL,
    max_total_cost          TEXT,
    total_cost              TEXT NOT NULL DEFAULT '0',
    total_rounds            INTEGER NOT NULL DEFAULT 0,
    total_generated         INTEGER NOT NULL DEFAULT 0,
    total_accepted          INTEGER NOT NULL DEFAULT 0,
    active_ms               INTEGER NOT NULL DEFAULT 0,
    active_secs             INTEGER GENERATED ALWAYS AS (active_ms / 1000) VIRTUAL,
    waves_completed         INTEGER NOT NULL DEFAULT 0,
    consecutive_failures    INTEGER NOT NULL DEFAULT 0,
    current_run_id          INTEGER,
    current_pid             INTEGER,
    error_message           TEXT,
    created_at              TEXT NOT NULL,
    started_at              TEXT,
    finished_at             TEXT,
    updated_at              TEXT NOT NULL,
    model_id                INTEGER REFERENCES llm_models(id),
    max_total_output_tokens INTEGER,
    total_output_tokens     INTEGER NOT NULL DEFAULT 0,
    reasoning_effort        TEXT,
    mining_range_id         INTEGER NOT NULL REFERENCES mining_ranges(id),
    total_fitness           REAL DEFAULT 0,
    config_toml             TEXT NOT NULL DEFAULT ''
);
CREATE INDEX jobs_queue ON jobs(status, task_id);
CREATE INDEX jobs_pricing ON jobs(pricing_model, status);
CREATE INDEX jobs_range ON jobs(mining_range_id, status, task_id);

-- 2. 重建 accepted_attempt_fitness 视图（彻底解除对 study_phases / study_segment_evals 的依赖）
DROP VIEW IF EXISTS accepted_attempt_fitness;
CREATE VIEW accepted_attempt_fitness AS
SELECT a.run_id, a.round_no, r.mining_range_id, e.fitness
FROM mining_attempts a
JOIN mining_runs r ON r.id = a.run_id
JOIN mining_range_factors rf ON rf.range_id = r.mining_range_id AND rf.factor_id = a.factor_id
JOIN factor_evals e ON e.id = rf.eval_id
WHERE a.outcome = 'accepted';

-- 3. 同步清理热表 tasks 中已迁出的全局挖掘任务 study_id
UPDATE tasks SET study_id = NULL
WHERE kind = 'mining'
   OR (kind = 'gru' AND task_id IN (SELECT task_id FROM gru_mining_runs WHERE mining_range_id IS NOT NULL));
```

*(迁移顺序约束：在主线 `#82` 收敛 `tasks` 单一真源并合入多市场 Crypto 迁移 `factor v22 / backtest v9` 后，启动迁移序列按阶段跨边界执行：`factor <= v18` → `backtest <= v7` → `jobs <= v15` → `migrate_task_schema` → `jobs v16..v18` → `factor v19..v23` → `jobs v19 (apply_jobs_v19)` → `backtest v8..v9`。)*

### 3.4 存量生产库一次性无损迁移步骤

升级服务首次打开存量 `db/qsuite.db` 时，按以下 7 步原子无损完成切换：

1. **扫描并派生初始 `MiningRange`**：
   - 收集所有存在 `mining_runs`、`jobs` 或纯行情 `gru_mining_runs`（未绑定 `factor_set_id`）的存量 `Study`；
   - 为每个命中课题派生 1 条 `mining_ranges` 记录（**保留 `id = study.id` 1:1 映射**以确定性衔接 `jobs` v19，并在插入完成后将 `sqlite_sequence` 同步至 `MAX(id)`；`name = '<study.name>_range'`，重名自动追加 `_<study.id>` 后缀），继承该课题的 `market`、`bar_interval`、`fee_bps`、`universe`、`benchmark`、`min_list_days`、`neutralize`、`exec_price` 及原 `factor_mining` 样本段 `start_date`；
   - `end_date` 取原 `factor_mining` 样本段的 `end_date`；若原样本段为末段开放右边界（`NULL`），依次回退取该课题关联 `factor_evals` 的最大 `end_date`、该课题 `start_date`（保证 `NOT NULL` 且 `start_date <= end_date`）；
   - `status` 继承：若原课题为 `active` 且 `current_segment_seq == segment_seq(factor_mining)`，设为 `'active'`；否则设为 `'archived'`。
2. **回填挖掘运行与任务归属**：
   - 将 `mining_runs.study_id` 映射回填至 `mining_runs.mining_range_id`；
   - 将 `jobs.study_id` 映射回填至 `jobs.mining_range_id`（若存量存在 `study_id IS NULL` 的早期孤儿 `jobs`，归入 `legacy_baseline` 对应的默认派生靶场，确保 `NOT NULL` 无损）；
   - 将纯行情 `gru_mining_runs` 的 `study_id` 映射回填至 `mining_range_id`，并置其 `study_id = NULL, segment_seq = NULL`。
3. **无损迁移 `study_factor_eval_tasks` → `factor_eval_tasks`**：
   - 存量评测任务全部按原 `(study_id, segment_seq)` 原样拷入 `factor_eval_tasks`（`mining_range_id = NULL`），保留所有历史状态与报告摘要。
4. **无损复制靶场排斥圈与避坑记忆**：
   - 从原 `study_factors`（`status IN ('accepted', 'rejected')`）关联 `study_segment_evals`（取原 `factor_mining` 绑定样本段 `eval_id`，缺失时回退取该因子匹配口径的最新 `factor_evals.id`），写入 `mining_range_factors`；
   - `origin` 映射：`factors.kind = 'gru'` → `'gru'`，`source = 'manual'` → `'manual'`，其余 → `'llm'`；
   - 原课题的 `study_factors`、`study_segment_evals`、`study_factor_sets`、`study_combine_runs`、`backtest_runs` **100% 原样保留零丢失**。
5. **保留课题 GRU 合成任务**：
   - 存量带 `factor_set_id` 的 `gru_mining_runs` 保留 `study_id` 与 `segment_seq` 不变，归属课题 `factor_combine` 阶段。
6. **回填 `factors.discovery_end_date`**：
   - 对 `source = 'manual'` 的因子保持 `NULL`；
   - 对 `source IN ('llm', 'gru')` 的因子：优先取 `MIN(mining_ranges.end_date)`（经 `mining_range_factors` 或 `mining_attempts → mining_runs` / `gru_mining_attempts → gru_mining_runs` 关联）；仍未命中的孤儿记录取 `MIN(factor_evals.end_date)`。
7. **更新阶段枚举与默认模板文案**：
   - 重建 `study_template_phases` 与 `study_phases`，将 `'factor_mining'` 替换为 `'factor_screening'`；
   - 将 `study_template_segments` 中 `staged_3seg`、`strict_4seg`、`direct_3seg` 的首段名称由 `'因子训练段'` 更新为 `'因子筛选段'`，并同步刷新 `study_templates` 的描述文案；
   - 更新 `tasks` 表中已迁出任务的 `study_id = NULL`，执行 `PRAGMA foreign_key_check` 校验零外键违例。

---

## 4. 执行引擎、调度与 `qworker` 协作契约

### 4.1 `MineOrchestrator` 全面切换至 `mining_range_id`

- **构造与会话入口**：将 `with_study_id` / `with_optional_study_id` 替换为 `with_mining_range_id(range_id: i64)`；会话启动时校验 `MiningRange.status == 'active'`（归档靶场拒绝启动或恢复，返回 `409 Conflict`）。
- **配置强制注入**：`qsuited` 下发给 `MineOrchestrator` 的 `MineConfig.[eval]` 强制由所属 `MiningRange` 的 `(market, bar_interval, fee_bps, universe, benchmark, min_list_days, neutralize, exec_price, start_date, end_date)` 覆盖生成，禁止任务配置越出靶场边界；System Prompt 按 `range.market` 调用 `build_system_prompt_for_market`。
- **排斥圈与 Prompt 记忆查询接口替换**（`crates/qsuite-factor-store/src/store/mining.rs`）：
  - `lookup_canonical_history_in_range(range_id, hashes)`
  - `list_accepted_expressions_in_range(range_id)`
  - `crowded_factors_in_range(range_id, limit)`
  - `avoid_entries_in_range(range_id, limit)`
- **准入落库事务**：候选通过 Gate 0/1/2 后，在单次 `write_tx` 内原子写入：
  - `factors`（新建时写 `discovery_end_date = range.end_date`；复用既有非 `manual` 因子时执行 `MIN(discovery_end_date, range.end_date)` 收紧）
  - `factor_evals` 与 `factor_fingerprints`
  - `mining_range_factors`（`status = 'accepted' | 'rejected'`, `origin = 'llm'`, `eval_id`）
  - `mining_attempts`
  - **不再写入或读取 `study_factors` 与 `study_segment_evals`**。
- **断点续跑与 `accepted_attempt_fitness`**：`jobs` 的轮次指标与 `total_fitness` 统计直接基于 `mining_range_id` 关联 `mining_range_factors.eval_id` 计算。

### 4.2 GRU 与单因子评测执行器双路径分流

1. **GRU 执行器（`qsuite-research::gru`）**：
   - **靶场路径（`mining_range_id`）**：校验 `MiningRange.status == 'active'`、`feature_set != 'none'` 且禁止传 `factor_set_id`；去重基准取本靶场 `mining_range_factors(status='accepted')`；产物写入 `factors(kind='gru', source='gru', discovery_end_date=range.end_date)`、`factor_gru_specs(factor_set_id=NULL)` 与 `mining_range_factors(origin='gru')`。
   - **课题合成路径（`study_id` + `segment_seq`）**：校验 `study.is_phase_active(PhaseKind::FactorCombine)` 且 **`factor_set_id` 必填且属于该课题**；允许 `feature_set = 'none'` 或叠加内置行情特征；产物写入 `factors(kind='gru', source='manual', discovery_end_date=NULL)`、`factor_gru_specs(factor_set_id=Some(id))`、`study_factors(origin='combined', status='evaluated')` 与 `study_segment_evals`；推进后自动纳入新样本段补评。
2. **单因子评测执行器（`factor_eval_tasks`）**：
   - **靶场评测路径（`mining_range_id`）**：供全局「因子库 → 因子研究」与 `qsuite factor eval --range <R>` 调用；校验 `MiningRange.status == 'active'`，在靶场闭合区间与口径上派发 `qworker` 求值，归档 `factor_evals` 并按可选参数登记入 `mining_range_factors(origin='manual')`；
   - **课题补评路径（`study_id` + `segment_seq`）**：供课题内已同步候选因子在已解锁样本段执行评测/跨段对照，严格受 `current_segment_seq` 防火墙拦截。

### 4.3 `TaskManager` 与 `TaskCenter` 统一归属投影

- `TaskKind` 枚举保持不变（`mining | curation | seed | factor_set | combine | gru | backtest | factor_eval`）。
- **取消与归档解耦**：
  - 归档 `MiningRange` 时，单事务原子取消该靶场下所有在途的 `jobs`（`TaskKind::Mining`）、纯行情 `gru_mining_runs`（`TaskKind::Gru`）及靶场评测 `factor_eval_tasks`（`TaskKind::FactorEval`）；
  - 课题 `Advance` / `voided` 仅收尾归属本课题的任务，不再触碰任何全局任务。
- **读接口归属投影**：`GET /api/tasks` 与 `GET /api/tasks/{id}` 新增返回 `scope_kind`（`'study' | 'mining_range' | 'global'`）、`scope_id`、`scope_name` 与精确 `detail_route`：
  - `mining` / 纯行情 `gru` → `/factor-library/jobs?task={task_id}`
  - 靶场 `factor_eval` → `/factor-library/factors?task={task_id}`
  - 课题合成 `gru` → `/studies/{study_id}/combine-jobs?task={task_id}`
  - 课题 `factor_eval` → `/studies/{study_id}/screening-factors?task={task_id}`
  - `curation` → `/factor-library/curation?task={task_id}`
  - `seed` / `factor_set` / `combine` / `backtest` → 维持对应课题子路由不变。
- `qworker` 算力协议与调度器（`ComputeScheduler` / `CloudAutoscaler`）保持 100% 透明无需变更。

---

## 5. HTTP API、RBAC 权限与 `qsuite` 远程 CLI 契约

### 5.1 HTTP API 变更清单

| 方法与路径 | 说明 | 变更类型 |
| --- | --- | --- |
| `GET /api/mining-arenas?status=&universe=&q=&limit=&offset=` | 分页查询挖掘靶场列表（含 `status_counts`、任务/排斥圈因子统计） | 新增 |
| `POST /api/mining-arenas` | 创建全局挖掘靶场（`research` / `admin`；强校验 `start_date <= end_date` 非空闭合） | 新增 |
| `GET /api/mining-arenas/{target}` | 获取靶场详情（含 `is_locked`、`active_task_count`、因子计数） | 新增 |
| `PUT /api/mining-arenas/{target}` | 更新名称/描述/状态（`admin`-only；`active` ↔ `archived`；草稿态允许修改口径与区间；当前不提供 `DELETE` 删除接口） | 新增 |
| `GET /api/mining-arenas/{target}/factors` | 分页查询靶场排斥圈因子（支持 `kind=expr\|gru`、`status=accepted\|rejected`、`origin`） | 新增 |
| `PUT /api/mining-arenas/{target}/factors/{factor}` | 更新靶场内因子排斥圈状态（`admin`-only；`accepted` ↔ `rejected`）与 `status_note` | 新增 |
| `GET /api/mining-arenas/{target}/model-stats` | 靶场同口径下按模型聚合效率统计（任务数、生成/有效、通过率、单因子成本、Fitness 成本） | 新增 |
| `POST /api/mining-arenas/{target}/factor-evals` / `GET .../{eval_id}` | 全局「因子研究」：在目标靶场闭合窗内异步评测单因子（`qworker`） | 新增 |
| `GET /api/mining-arenas/{target}/gru-runs` / `POST` / `GET .../{run_id}` / `POST .../cancel` | 靶场纯行情 GRU 挖掘/训练（强制无 `factor_set_id` 且 `feature_set != 'none'`） | 新增 |
| `GET /api/factors?range_id=&kind=&source=&verdict=&q=&...` | 全局单因子库查询（支持无 `study_id` 全局检索、按治理结论/来源/靶场筛选） | 扩展 |
| `POST /api/factors` | 支持可选 `mining_range_id` 与 `stamp_watermark`（默认 `source='manual'` 水印为空） | 扩展 |
| `GET /api/jobs?mining_range_id=&...` / `POST /api/jobs` | 全局 LLM 挖掘任务列表（支持按靶场筛选）与创建（必填 `mining_range_id`） | 调整 |
| `GET /api/studies/{target}/gru-combines` / `POST` / `GET .../{run_id}` / `POST .../cancel` | 课题 GRU 合成任务（强制必选 `factor_set_id` 且 `factor_combine` 活跃） | 替代原 `gru-runs` |
| `GET /api/studies/{target}`、`GET .../seed-runs` | 响应补充 `firewall_blocked_count`（时间防火墙过滤数量） | 扩展 |
| `POST /api/studies/{target}/factor-sets/{set_id}/accept` | 原为课题内挖掘排斥圈服务的批量晋升 `accepted` 接口 | **移除** |

### 5.2 Bearer Token RBAC 权限矩阵

| 接口分组 | `readonly` | `research`（外部 Agent 默认） | `admin` |
| --- | :---: | :---: | :---: |
| `GET /api/mining-arenas*`、`GET /api/factors*` | 允许 | 允许 | 允许 |
| 全局单因子研究与新建靶场（`POST /api/factors/check`、`POST /api/factors`、`POST /api/mining-arenas`、`POST /api/mining-arenas/{t}/factor-evals`） | 拒绝 (`403`) | 允许 | 允许 |
| 存量靶场修改/归档与自动挖掘（`PUT /api/mining-arenas/{t}`、`PUT /api/mining-arenas/{t}/factors/{f}`、`GET`/`POST /api/jobs*`、`POST /api/mining-arenas/{t}/gru-runs*`） | 拒绝 (`403`) | **拒绝 (`403`)** | 允许 |
| 课题 `factor_screening`（`seed`、候选因子跨段补评/筛选、`factor-sets`） | 拒绝 (`403`) | 允许 | 允许 |
| 课题 `factor_combine`（`combine-runs`、`gru-combines`） | 拒绝 (`403`) | 允许 | 允许 |
| `POST /api/studies/{target}/advance` | 拒绝 (`403`) | 拒绝 (`403`) | 允许 |

> 注：当前不支持删除挖掘靶场（无 `DELETE /api/mining-arenas/{target}` 接口及 CLI `delete` 子命令）；存量靶场的修改与归档均通过 `PUT /api/mining-arenas/{target}` 执行且仅限 `admin`。

### 5.3 `bins/qsuite` 远程 CLI 变更

```bash
# 1. 只读查询挖掘靶场（含闭合时间水位与排斥圈规模）
qsuite range list [--status <active|archived|all>] [--json]
qsuite range show <RANGE> [--json]

# 2. 全局单因子研发（脱离课题；默认免打水印，批量探索可显式加 --stamp-watermark）
qsuite factor create my_alpha.toml --range "全A量价_2016_2022" [--stamp-watermark]
qsuite factor eval my_alpha --range "全A量价_2016_2022" --wait --json

# 3. 课题因子筛选与同步（保留 --study 做跨段补评，输出新增 firewall_blocked_count）
qsuite study create "沪深300增强" \
  --universe 000300.SH --neutralize sector \
  --segment "因子筛选段=2016-01-04..2022-12-30" \
  --segment "组合验证段=2023-01-03..2024-12-31" \
  --segment "样本外留出段=2025-01-02.." \
  --bind factor_screening=1 --bind factor_combine=2 --bind holdout_audit=3
qsuite study sync --wait --json
```

---

## 6. Web 控制台信息架构与交互规范

> **交互式界面原型**：详见 [global-mining-ui-prototype.html](file:///Users/zuoyiwei/.gemini/antigravity/brain/a0c91e58-1374-4ddd-8259-cb423bafed00/global-mining-ui-prototype.html)，可直接在浏览器中预览「因子库（因子研究 / 挖掘任务 / 挖掘靶场 / 因子治理）」、「研究课题（因子筛选 / 因子合成）」与「全局任务中心」完整可点击交互。

### 6.1 顶栏导航与路由收敛

| 顶栏一级菜单 | 二级菜单项 | 路由 | 变更说明 |
| --- | --- | --- | --- |
| **`研究 ▾`** | `研究课题` | `/studies`、`/studies/{id}/{subview}` | 阶段名与子菜单提纯收敛 |
| | **`因子库`** | `/factor-library/{factors\|jobs\|ranges\|curation}`、`/factor-library/ranges/{id}` | **顶部横向 Tab 4 项切换 + 全宽画布**（单靶场详情为左侧 3 项边栏） |
| | `策略库` | `/strategies`、`/strategies/{id}` | 不变 |
| **`任务与算力 ▾`** | `全局任务中心`、`算力集群`、`自动扩缩容`、`后台告警` | `/tasks`、`/workers`、`/autoscaler`、`/alerts` | 任务中心展示靶场/课题归属跳转 |
| **`维护任务 ▾`** | `维护事件`、`模型配置`、`全站配置` | `/maintenance`、`/pricing`、`/settings` | **移出 `因子治理`** |

*(历史路由 `/curation*` 前端重定向至 `/factor-library/curation*`；未建设的模块不放空壳占位。)*

### 6.2 全局「因子库」导航结构（顶部横向 Tab + 单靶场左侧栏）

1. **列表层（`因子库`，第 3 级菜单）**：顶部采用横向轻量下划线 Tab 栏（`因子研究` | `挖掘任务` | `挖掘靶场` | `因子治理`），下方保持全宽通透画布，避免宽表格被侧栏挤压；各标签页遵循顶栏市场域切换器（`cn_a` / `crypto`）过滤当前市场域资产：
   - **`因子研究`（`/factor-library/factors`，默认落点）**：
     - 全局单因子资产与人工研发大本营：状态/类型（`全部 / 公式 EXPR / 神经 GRU`）、来源（`LLM 挖掘 / GRU 挖掘 / 人工研究`）、所属靶场、全局治理结论（`代表 / 重复 / 低质 / 待治理`）筛选与搜索；
     - 工具栏主按钮 **`新建单因子`**：弹窗支持校验公式、选择目标「挖掘靶场」（只读锁定展示口径与闭合窗）以及可选勾选「绑定靶场发现水印（防下游穿越）」后立即发起靶场评测；
     - 右侧 `FactorDrawer`：展示公式/结构、发现时间水印 `discovery_end_date`、演化谱系、治理折叠变体列表与 `force_keep / force_skip` 人工覆盖开关、多口径历史评测记录。
   - **`挖掘任务`（`/factor-library/jobs`）**：
     - 全局 LLM 公式挖掘 + 纯行情 GRU 挖掘任务总览（支持 **`全部 / LLM 公式 / GRU 神经`**、`进行中 / 排队中 / 已结束` 及 **按「挖掘靶场」下拉筛选**）；
     - **`新建 LLM 挖掘`** 与 **`新建 GRU 挖掘`** 弹窗首行**必选启用中的「挖掘靶场」**，切换靶场即时联动刷新下方弱化只读口径条（stocks / benchmark / neutralize / exec_price / 闭合区间）；**GRU 挖掘弹窗移除「附加公式因子集」控件**。
   - **`挖掘靶场`（`/factor-library/ranges`）**：
     - 独立靶场管理列表：状态筛选 `启用中`（默认）/ `已归档` / `全部`（仅 `全部` 显示状态列，避免重复表达）、搜索、股票池筛选、`新建靶场` 弹窗（强制闭合 `start_date <= end_date`）；
   - **`因子治理`（`/factor-library/curation`）**：
     - 完整复用现有 `BackgroundTasksView`（对齐 `#94` `CurationTask` 模型：统计栏、`增量治理`、`全量重建`、治理任务历史表）。
2. **单靶场对象工作区（`/factor-library/ranges/{id}`）**：
   - 点击任意靶场行进入独立工作区（隐藏顶栏市场域切换器），右上角面包屑为 `{市场域} / 因子库 / 挖掘靶场 / <靶场名>`（点击上级即可回退）；
   - 左侧简洁边栏顶部固定展示锁定 `闭合挖掘窗` 与 `股票池 · 中性化`（归档态标 `已归档（只读）`），下方 3 项平铺导航（不再叠放横向 Tab）：
     - **`靶场概览`**：4 张锁定口径卡片 + 闭合时间窗卡片 + 快捷「发起挖掘」按钮 + 归档/重新启用；
     - **`排斥圈因子`**：本靶场 Gate 2 相关性排斥圈（`已采纳 / 已淘汰`），抽屉内可切换状态；
     - **`模型效率对比`**：同靶场同口径下按模型汇总任务数、总生成、总有效、通过率、单因子均摊成本与 Fitness 成本。

### 6.3 「研究课题」工作区规范

单课题左侧单展开手风琴菜单更新为（未解锁阶段仅显示锁图标，不展开置灰子项；不暴露 `S1/S2` 内部代号）：

- **`概览`**：保留同步提示条，当 `firewall_blocked_count > 0` 时以弱化小字说明「时间防火墙已过滤 N 项」；
- **`因子筛选`**（原 `因子挖掘`）：
  - **`因子同步`**：展示待同步数量与防火墙过滤小字提示（如 `时间防火墙已过滤 124 项（发现截止日晚于 2022-12-30）`）；无自动挖掘按钮；
  - **`候选因子`**（原 `研究因子`）：专注查看已同步入本课题的因子在各已解锁样本段下的指标表现与跨段对比，支持标记淘汰（无新建单因子研发入口）；
  - **`因子集`**（自 `因子合成` 上移至此）：完成「因子同步 → 候选因子 → 因子集」闭环，**移除「批量晋升 `accepted`」按钮**；
- **`因子合成`**：
  - **`合成任务`**：新增 `全部 / LightGBM / GRU` 引擎切换，支持 `新建 LightGBM 合成` 与 `新建 GRU 合成`（GRU 合成弹窗强制必选课题因子集）；
  - **`组合模型`**：统一排行榜展示 `LGBM` 与 `GRU` 两种组合模型（类型徽章区分），支持打开 `FactorDrawer` 与跨段对比；
  - **`特征重要性`**：保留对 LGBM 模型的尾部剪枝并「保存为因子集」；
- **`策略回测`**：`回测记录`、`回测对比`（不变）；
- **`样本外验收`**（不变）。

---

## 7. Workspace 模块改动边界与分期验收基线

### 7.1 模块改动清单

| Crate / 路径 | 核心改动职责 |
| --- | --- |
| `crates/qsuite-factor-store` | 新增 `factor` v23 迁移（`mining_ranges` 含多市场列、`mining_range_factors`、`factors.discovery_end_date`、`factor_eval_tasks`、重建 `mining_runs` / `gru_mining_runs` / `study_phases` / `study_template_phases`、`study_seed_runs.firewall_blocked_count`）；`PhaseKind::FactorMining → FactorScreening`；实现 `MiningRange` CRUD、排斥圈与模型效率聚合、全局因子库多维筛选、时间防火墙同步 SQL。 |
| `crates/qsuite-mining` | `MineOrchestrator` 全面切至 `mining_range_id`（排斥圈、覆盖率统计、拥挤簇、避坑清单与准入落库），写入或收紧 `factors.discovery_end_date`。 |
| `crates/qsuite-research` | `gru` 与单因子评测编排器按 `mining_range_id` 与 `study_id` 双轨分流；课题推进后新样本段自动评测涵盖已采纳 `gru` 合成模型。 |
| `crates/qsuite-jobs` | 新增 `jobs` v19 迁移（`jobs.study_id → mining_range_id`、重建 `accepted_attempt_fitness` 视图、清理 `tasks.study_id`）；`JobManager` 接入 `MiningRange` 归档取消逻辑、课题 `gru-combines` 调度、任务归属投影（`scope_kind`/`scope_id`/`scope_name`/`detail_route`）。 |
| `bins/qsuited` | 新增 `/api/mining-arenas*`（含 `model-stats`、`factor-evals`、`gru-runs`）与 `/api/studies/{t}/gru-combines*`；扩展 `/api/factors` 全局筛选与可选水印；调整 `/api/jobs` 与 RBAC 策略；移除 `/factor-sets/{set_id}/accept`。 |
| `bins/qsuite` | 新增只读 `qsuite range list / show`；支持 `qsuite factor create/eval --range <R> [--stamp-watermark]`；适配 `factor_screening` 阶段枚举与 `firewall_blocked_count` 输出。 |
| `web` | 顶栏 `研究 ▾` 新增 `因子库`（顶部横向 Tab 4 项：`因子研究 / 挖掘任务 / 挖掘靶场 / 因子治理` + 全宽画布），并从 `维护任务 ▾` 迁出 `因子治理`；单靶场详情为左侧 3 项边栏工作区（`靶场概览 / 排斥圈因子 / 模型效率对比`）；重构 `StudyWorkspaceView`（`因子筛选` 为 `因子同步 / 候选因子 / 因子集`，`因子合成` 接入 `GRU` 合成）；更新 `TaskCenter` 归属跳转。 |

### 7.2 分期实施与验收基线

1. **Stage 1（存储与迁移基座）**：落地 `factor` v23 与 `jobs` v19 迁移及 `qsuite-factor-store` 原语；基于真实存量 SQLite 快照执行升级测试，验证 `mining_runs`、`jobs`、`gru_mining_runs`、`study_factor_eval_tasks → factor_eval_tasks`、排斥圈记忆、`discovery_end_date` 零丢失迁移且 `PRAGMA foreign_key_check` 零违例。
2. **Stage 2（引擎、调度、API 与 CLI）**：完成 `qsuite-mining`、`qsuite-research`、`qsuite-jobs`、`bins/qsuited` 与 `bins/qsuite` 切换；离线集成测试覆盖：
   - 跨 `MiningRange` 去重与 Prompt 记忆严格隔离；
   - 归档靶场阻断新建/重试并自动取消在途任务；
   - 课题同步时间防火墙精准拦截 `discovery_end_date > end_c` 并正确上报 `firewall_blocked_count`（`source = 'manual'` 且未显式打标因子豁免）；
   - `gru` 与 `factor_eval_tasks` 双轨互斥约束；
   - `factor_screening` 推进锁定后禁止同步与新建宽池因子集，允许 `model_prune` 剪枝保存；
   - RBAC 允许 `research` Token 写全局单因子研究与新建挖掘靶场（`POST /api/mining-arenas`），拒绝修改/归档存量靶场（`PUT /api/mining-arenas/{target}`，无删除接口）、修改靶场因子状态（`PUT /api/mining-arenas/{target}/factors/{factor}`）以及发起/取消 Admin-only 自动挖掘任务（`POST /api/jobs*`、`POST /api/mining-arenas/{target}/gru-runs*`）。
3. **Stage 3（Web 控制台与全量回归）**：按确认后的交互原型完成 `web/` 实现与路由重定向，通过 `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo nextest run`、`npm run build` 及浏览器端关键流验证。
