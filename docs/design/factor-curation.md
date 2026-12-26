# 全局因子库双层治理：在线源头严进与离线全局精梳（`Factor Curation`）架构设计

> **部分设计已被替代**。旧本地命令与任务提交方式以[远程 CLI](external-repo-cli.md)、[控制面与恢复](control-plane-and-recovery.md)、[组合使用指南](../guides/factor-combine.md)为准。历史示例仅供追溯。

本文档定义 QSuite 面向全局共享公式因子池（`factors`）的**「源头在线严进（`Ingress Firewall`）+ 旁路离线精梳（`Offline Curation`）+ 新课题漏斗选种（`Study Seed`）」**完整治理架构，涵盖跨课题解耦边界、在线挖掘入库准入与跨课题 `factor_id` 复用机制、离线四级漏斗打标算法、SQLite 表结构演进、计算性能预算，以及 CLI / `qsuited` / `qworker` / Web 控制台协同规范。

底层表达式编译与求值遵循[因子表达与计算设计](factor-compute.md)，采样指纹与指标定义遵循[因子评测设计](factor-eval.md)，研究课题时间段隔离与生命周期遵循[研究课题（`Study`）与可配置「样本段 × 研究环节」架构设计](study-workflow.md)，后台计算工作进程复用[统一计算工作进程 `qworker` 架构设计](qworker.md)。

## 设计状态与变更约定

本文档为全局因子库源头防膨胀、离线去重打标与新课题冷启动筛选的正式设计方案草案，待评审确认后锁定为开发基线。后续实施阶段若需调整在线入库准入阈值、代表选举全序规则、数据库表契约或时间防火墙约束，应先更新本文档并与用户确认后再修改代码。

---

## 1. 背景痛点与「源头严进 + 事后轻梳」双层治理思想

### 1.1 现状核心痛点

在多研究课题（`Study`）共享全局公式字典 `factors` 的架构下，现有系统存在三处结构性痛点：

1. **`factors` 主表被误兼作「失败试错墓碑表」，导致噪声无上限膨胀**：
   - 现有挖掘编排器（`MineOrchestrator`）仅靠查询 `factors.expr_hash` 防止下一轮重复求值同一公式，因此将所有通过语法与复杂度检查（`Gate 0`）的 LLM 候选**一律先 `create_factor` 写入 `factors` 主表**，再执行质量与相关性淘汰。
   - 实测存量库中，约 **`75%+` 为质量未达标的失败废片**（其中过半 `|Rank IC| < 0.015` 属纯随机拼凑噪声），另有约 **`15% ~ 20%` 为相关性撞车的同族克隆**；真正具备独立预测价值的正交主干公式仅占 `4% ~ 8%`。
2. **「本质重复」持续穿透字面 AST 哈希**：
   - 现有 `expr_hash` 仅对展开 `[params]` 后的字面编译 DAG 做哈希，虽能拦截变量改名与未引用死步骤，但无法识别**交换律参数调序**（如 `ts_corr(a, b, 20)` 与 `ts_corr(b, a, 20)`）、**双重取反与反对称变形**（如自动翻转生成的 `-(neg(x))`、`a - b` 与 `-(b - a)`）、**外层单调/硬编码行业中性化套壳**，以及**跨代数写法的实质同一信号**（如 `ts_mean(a - b, 20)` 与 `ts_mean(a, 20) - ts_mean(b, 20)`，或同骨架下 `win = 20` vs `21`）。
3. **新课题冷启动面临「全量重评浪费」与「跨期选择穿越」两难**：
   - 新课题立项时，若对全局数万条存量公式全量重跑 `Segment 1` 回测，近九成算力消耗在死水与克隆上；若直接照搬旧课题在更晚时间窗（如 `2018..2024`）选出的 `accepted` 名单，而新课题将 `2022..2024` 留作验证段，则会引入严重的未来存活偏差（Selection & Survivorship Leakage）。

### 1.2 双层协同治理原则

为兼顾**「从源头遏制 `factors` 垃圾膨胀」**与**「多课题并行独立自治」**，系统将治理职责拆分为前后互补的两道防线：

1. **第一道防线 —— 在线源头严进（`Ingress Firewall`，微秒~毫秒级，阻断 `85% ~ 90%` 增量膨胀）**：
   - **资产库与试错墓碑彻底解耦**：课题内部的失败尝试仅记录在 `mining_attempts`（`factor_id = NULL`）中用于本课题防重，**不再借用 `factors` 主表充当失败墓碑**；
   - **在线拦截四类无价值入库**：在 LLM 吐出表达式当轮，直接拦截①编译期代数/套壳重复与跨品种非法混用、②面板数值坍缩病态、③多周期全线无信号死水、④与本课题既有因子 `|corr| >= 0.92` 的实质克隆，使其**根本不进入 `factors` 表**；
   - **跨课题等价公式复用既有 `factor_id`，保留有信号备胎**：若 LLM 生成的公式与**其他课题**已入库的某公式代数等价，直接绑定复用既有 `factor_id` 而非新建重复行；若某候选虽未通过当前课题严苛的换手/回撤细项，但具备真实截面预测力（有信号 Near-Miss 或 `0.70 <= |corr| < 0.92` 的不同周期变体），仍允许沉淀入 `factors` 供其他风格课题复用。
2. **第二道防线 —— 全局离线精梳（`Offline Curation`，旁路非侵入，处理跨课题异构克隆与历史存量）**：
   - 在线层无法（也不宜）硬拦两类边界：①**不同课题各自独立采纳了语法树不同、但实证 `|corr| >= 0.95` 的异构同质公式**（两个课题的 `study_factors` 均需合法引用各自 `factor_id`，不可在线偷换公式）；②**升级前已入库的数万条历史存量包袱**；
   - 离线动作在旁路衍生表 `factor_curations` 中统一完成跨课题 `0.95` 紧致聚类、代表选举（`canonical_factor_id`）、早期历史锚定窗死水兜底（带 `evidence_end_date` 时间防火墙）与客观品种/换手画像标注，**绝不删改 `factors` 行，也绝不干扰任何既有课题的 `study_factors` 决策**。

---

## 2. 总体数据流与双层拦截架构

```mermaid
flowchart TB
    subgraph Online["第一道防线：qworker 在线挖掘入库门禁 (Ingress Firewall)"]
        LLM["LLM 产出本轮候选 expr_toml"] --> C1["1. 编译期规范化 (canonical_hash / asset_scope)"]
        C1 -->|"mixed_invalid 或语法量纲错误"| Drop0["仅记 mining_attempts (factor_id = NULL)"]
        C1 -->|"命中本课题已试 canonical_hash"| DropHash["判 hash_dup, 免面板求值, 仅记 mining_attempts"]
        C1 -->|"命中其他课题既有 canonical_hash"| Reuse["直接复用既有 factor_id (不新建 factors 行)"]
        C1 -->|"全局全新 canonical_hash"| Eval["当前课题 Segment 1 面板求值与门禁检验"]
        Reuse --> EvalOnly["当前课题 Segment 1 评测并写入 study_factors"]

        Eval -->|"数值病态 (覆盖<0.20 / 同值>0.85 / 自相关<-0.25)"| DropPath["仅记 mining_attempts (不入 factors)"]
        Eval -->|"1d/5d/20d 全周期死水 (max |IC| < 0.010)"| DropDead["仅记 mining_attempts (不入 factors)"]
        Eval -->|"本课题 Gate 2 实质克隆 (|corr| >= 0.92 且未替换)"| DropClone["仅记 mining_attempts (不入 factors)"]
        Eval -->|"本课题 Accepted 或 有真实信号备胎"| InsertF["晋升写入全局 factors + study_factors"]
    end

    subgraph GlobalDB["全局存储层 (db/qsuite.db)"]
        F["factors (仅沉淀有信号精品 + 历史存量)"]
        FC["factor_curations (旁路治理标签与画像侧表)"]
        FP["factor_fingerprints (keep 代表参考指纹)"]
    end

    subgraph Offline["第二道防线：离线全局精梳 (qfactor curate / 后台维护作业)"]
        Scan["增量扫描新入库精品 & 清洗历史存量"] --> Cluster["锚定面板体检 + 跨课题 |corr|>=0.95 聚类选代表"]
    end

    InsertF --> F
    F --> Scan
    Cluster --> FC & FP
    F & FC -->|"新课题导入 (qfactor study seed): 直接 pass 掉重复与低质量"| Seed["New Study Segment 1 极速评估入库"]
```

---

## 3. 编译期规范化与第一道防线（在线源头严进）

### 3.1 编译期规范化中间表示（Canonical IR）与三层静态哈希

`crates/qsuite-factor` 在不加载任何行情的前提下，对编译后的有向无环图（仅遍历从 `output` 可达的有效节点，自动剥离未引用的死步骤）自底向上生成规范化 IR 及三层静态哈希：

1. **`canonical_hash`（代数与符号规范哈希 —— 在线与离线共用的核心恒等指纹）**：
   - **恒等与对合折叠**：`Pos(x) -> x`，`Neg(Neg(x)) -> x`（彻底消除 `auto_flip_sign` 套双层负号产生的伪新公式），`Not(Not(b)) -> b`，`Abs(Abs(x)) -> Abs(x)`，`Abs(Neg(x)) -> Abs(x)`，`CsRank(CsRank(x)) -> CsRank(x)`，`ToRawNumber(ToRawNumber(x)) -> ToRawNumber(x)`；
   - **零元与单位元化简**：`Add(x, 0) -> x`，`Sub(x, 0) -> x`，`Sub(0, x) -> Neg(x)`，`Mul(x, 1) -> x`，`Mul(x, -1) -> Neg(x)`，`SafeDiv(x, 1) -> x`，`Where(Not(c), a, b) -> Where(c, b, a)`；
   - **比较与减法反对称归一**：`Lt(a, b) -> Gt(b, a)`，`Le(a, b) -> Ge(b, a)`；对 `Sub(a, b)` 若子节点规范哈希满足 `hash(a) > hash(b)`，规范化重写为 `Neg(Sub(b, a))`（使 `-(a - b)` 与 `b - a` 归并为完全一致的节点）；
   - **交换律子节点字典序重排**：对 `Add`、`Mul`、`Max`、`Min`、`And`、`Or` 的两个参数，以及 `TsCorr(x, y, d)` 的前两个序列参数，按子节点规范哈希字典序升序排列；
   - **无向正负归一**：由于在线评测（`auto_flip_sign`）自动对齐因子正负方向，计算 `canonical_hash` 时剥离输出根节点最外层的一元 `Neg`，使公式 $F$ 与 $-F$ 共享同一 `canonical_hash`。
2. **`rank_equiv_hash`（截面排序与外壳剥离等价哈希）**：
   - 在规范化 DAG 输出端继续自顶向下循环剥离非零常数乘除（`Mul(c, x)` / `SafeDiv(x, c)`）、截面单调/线性保序变换（`CsRank`、`CsZscore`、`CsScale`）以及最外层硬编码行业中性化（`CsIndNeutralizeSector/Industry/Subindustry`），用于识别套壳重复。
3. **`skeleton_hash`（参数无关结构骨架哈希）**：
   - 在剥离外壳后的核心 DAG 上，将所有滚动窗口整数及非 `{0, 1, -1}` 的数值常量统一替换为占位符 `PARAM` 后计算 SHA-256，用于识别同结构骨架的参数微调族。

同时在编译期静态推导**跨品种物理作用域（`asset_scope`）**：
- **股票专属特征（`has_stock_only`）**：使用 `cs_ind_neutralize_*` 算子，或引用市值股本（`cap`, `circ_cap`, `free_cap`, `turnover_rate_f`）、估值分红（`pe*`, `pb`, `ps*`, `dv*`）、财报（`fin_*`）、资金流两融（`mf_*`, `margin_*`, `short_*`）、事件（`evt_*`）及 `is_st`；
- **场内 ETF 专属特征（`has_etf_only`）**：引用 `etf_share`；
- 同时命中两者判定为 **`mixed_invalid`**（在线 `check_factor` 直接作为静态作用域冲突报错拦截，不入任何表）；仅命中其一分别为 `stock_only` / `etf_only`；均未命中为通用量价 `universal`。

### 3.2 在线挖掘入库准入规则（`MineOrchestrator` 严进契约）

当课题 `S` 在 `Segment 1` 运行在线挖掘波次时，会话启动时从 SQLite 加载**本课题已尝试集合** `tried_canonical_hashes = study_factors(S) ∪ mining_attempts(S)`（万级哈希仅占 `~400 KiB` 内存，加载耗时 `< 5 ms`）。对每个候选表达式依次执行：

1. **Step A — 课题内规范防重与跨课题 `factor_id` 复用（`< 30 µs`）**：
   - 若 `canonical_hash ∈ tried_canonical_hashes(S)` → 立即判定 `hash_dup`，**跳过面板求值、不写 `factors`**，仅记 `mining_attempts(factor_id = NULL)` 并反馈给 LLM；
   - 若本课题未试过，查询全局 `factors` 表是否存在 `canonical_hash` 匹配的既有记录（如其他课题或人工先行入库的同构公式；存在多条历史遗留记录时按第 4.3 节代表优先级取最优 `existing_id`）：
     - **若存在 `existing_id`**：**绝不向 `factors` 插入新行**，直接绑定 `existing_id` 在本课题 `Segment 1` 评测，结果写入 `factor_evals`、`study_factors(S, existing_id)` 与 `mining_attempts(factor_id = existing_id)`；
     - **若全局不存在**：进入 Step B 面板求值与入库资格审查。
2. **Step B — 面板数值病态与全周期死水拦截（`< 1.5 ms` 附加开销）**：
   在当前课题 `Segment 1` 求值面板上同步检查（指标公式见第 4.1 节）：
   - **数值病态**：`coverage_ratio < 0.20`、`max_tie_ratio > 0.85` 或 `rank_autocorr_1d < -0.25` → **拒绝写入 `factors` 主表**，仅记 `mining_attempts(outcome = 'quality_failed', factor_id = NULL)`；
   - **全周期死水**：在当前课题面板 `h ∈ {1, 5, 20}` 三个远期收益窗口上同时满足 $|\overline{\text{RankIC}}_h| < 0.010$ 且 $|t_{\text{NW}, h}| < 1.65$ → 属无预测力随机盲猜，**拒绝写入 `factors` 主表**，仅记 `mining_attempts(outcome = 'quality_failed', factor_id = NULL)`。
3. **Step C — 本课题实质克隆拦截与有信号备胎分流（`0 ms` 附加开销）**：
   对具备真实信号（通过 Step B）的全新候选，结合本课题 `QualityGate` 与 `DedupGate` 判定是否持久化至全局 `factors`：
   - **本课题 `Accepted`**（含成功 `replace` 旧因子）：写入 `factors` + `study_factors(S, status = 'accepted')`；
   - **本课题 `TooCorrelated`（相关性被拒）**：
     - 若与冲突因子的相关性 **`|corr| >= 0.92`**：属实质克隆，**拒绝写入 `factors` 主表**，仅记 `mining_attempts(outcome = 'too_correlated', factor_id = NULL)`；
     - 若 **`0.70 <= |corr| < 0.92`**（通过了 `QualityGate` 的不同周期/变体）：具备跨课题备选价值，写入 `factors` + `study_factors(S, status = 'rejected')`；
   - **本课题 `QualityFailed` 但属强信号 Near-Miss**：
     - 若候选虽未满足当前课题个性化约束（如换手上限、单年集中度或回撤），但核心截面信号显著（`max_{h ∈ {1,5,20}} |RankIC_h| >= 0.015` 且 $|t_{\text{NW}, h}| >= 2.0$）：作为跨课题潜力备胎写入 `factors` + `study_factors(S, status = 'rejected')`；否则不入 `factors` 主表。

*(注：研究员手动执行 `qfactor create` 显式注册的公式不受死水与相关性拦截限制，始终直接写入 `factors` 与目标课题 `study_factors`。) *

---

## 4. 第二道防线（全局离线精梳与跨课题聚类打标）

离线治理（`qfactor curate` 或 `qsuited` 后台维护作业）针对 `factors (kind = 'expr')` 增量扫描未打标的新晋精品（以及在首次升级时一次性清洗数万条历史存量记录），按四级顺序写入旁路表 `factor_curations`：

### 4.1 锚定参考面板路由与四级判定准则

为避免跨资产类别产生伪低覆盖误判，离线体检按 `asset_scope` 路由至对应标的轴的**固定早期历史锚定窗口**：

| 公式 `asset_scope` | 默认锚定股票池 | 默认历史锚定区间 | 设计目的 |
| --- | --- | --- | --- |
| `universal` / `stock_only` | `all-stock` | `2016-01-04 .. 2020-12-31`（约 1,218 交易日） | 早于常规课题验证段与留出段，杜绝未来信息泄露，同时覆盖完整牛熊周期 |
| `etf_only` | `all-etf` | `2018-01-02 .. 2020-12-31`（约 730 交易日） | 匹配场内 ETF 有效历史水位，防止在股票面板上被误杀为低覆盖 |

每条公式按严格先后顺序判定 `verdict`（前序命中即短路）：

1. **静态淘汰与静态等价折叠（0 行情 I/O）**：
   - `asset_scope == 'mixed_invalid'` → `verdict = 'mixed_invalid'`（兜底拦截历史遗留混用公式）；
   - `canonical_hash` 与既有代表一致 → `verdict = 'dup_algebraic'`（`canonical_corr = 1.0`）；
   - `rank_equiv_hash` 与既有代表一致 → `verdict = 'dup_rank_wrapper'`（`canonical_corr = 1.0`）。
2. **锚定面板纯 $X$ 数值健康体检（不读收益 $Y$，跨任意时期零穿越）**：
   - 活跃池平均有效覆盖率 `coverage_ratio < 0.20`（或有效交易日 `< 120`）→ `verdict = 'low_coverage'`；
   - 截面众数同值占比均值 `max_tie_ratio > 0.85` → `verdict = 'degenerate_ties'`；
   - 相邻日截面秩自相关 `rank_autocorr_1d < -0.25`（非物理逐日正负交替振荡）→ `verdict = 'untradable_flicker'`（注：`rank_autocorr_1d ≈ 0` 的正常 1 日冲击因子保留该数值作为客观换手画像，不判为病态）。
3. **锚定窗多周期死水复核（`empirical_deadwood`，带 `evidence_end_date` 时间戳）**：
   - 主要用于清洗**历史存量废片**以及窄股票池课题放进来的局部偶然公式；
   - 若库内已有匹配标的轴、`end_date <= anchor_end_date`、`trading_days >= 500` 且 `|rank_ic_mean| >= 0.010`（或 `|rank_ic_t_stat| >= 1.65`）的 `factor_evals` 记录，直接确认有信号放行至下一步；
   - 否则在锚定面板上检验 `Delay = 1` 下 $h \in \{1, 5, 20\}$ 三个窗口的行业去均值（ETF 为市场去均值）截面 Rank IC；仅当三周期同时满足 $|\overline{\text{RankIC}}_h| < 0.010$ 且 Newey-West 修正 $|t_{\text{NW}, h}| < 1.65$ 时，标记 `verdict = 'empirical_deadwood'` 并记录 `[evidence_start_date, evidence_end_date]`，短路不存指纹。
4. **跨课题紧致相关性聚类（`|corr| >= 0.95` & 同骨架 `>= 0.88`）**：
   - 在锚定窗均匀抽取的 $K = 64$ 个采样截面上提取 `i8` 量化指纹（复用 `FactorFingerprint`），采用前 6 截面局部相关性 Early-Exit 剪枝与既有 `keep` 代表集比对：
     - 跨任意骨架 $|\rho| \ge 0.95$ → `verdict = 'dup_near_identical'`；
     - 同一 `skeleton_hash` 且 $|\rho| \ge 0.88$ → `verdict = 'dup_dense_param'`（折叠 `win = 18/20/22` 等跨课题撞车的密集窗口，同时保留相关性 `< 0.88` 的短长周期双代表如 `win = 5` 与 `win = 60`）；
     - 均未命中 → 晋升为独立簇代表 `verdict = 'keep'`（`canonical_factor_id = factor_id`），并将该 64 截面参考指纹持久化至 `factor_fingerprints`。

### 4.2 代表选举确定性全序与「单跳扁平指针」晋升

当两个公式在静态等价或紧致相关性聚类中归入同一簇时，按以下严格全序 `prefer(A, B)` 选举唯一 `keep` 代表：

1. **人工置顶优先**：`manual_override == 'force_keep'` 胜出；
2. **来源权威性**：`source == 'manual'`（经典文献基准或人工编写因子）优于 `source == 'llm'`；
3. **内核纯净度**：`has_outer_ind_neut == 0`（无硬编码外层行业中性化外壳，跨中性化口径通用）优于 `has_outer_ind_neut == 1`；
4. **表达式简洁度**：`ast_nodes` 更小者优先，并列时 `ast_depth` 更小者优先；
5. **标准离散窗口**：所有窗口参数均属于标准刻度 `{1, 2, 3, 5, 10, 15, 20, 30, 40, 60, 120, 240}` 的公式优于含零散非标窗口的公式；
6. **历史稳定性**：并列时取 `factor_id` 更小者。

**单跳扁平指针不变量**：任何 `dup_*` 记录的 `canonical_factor_id` 恒直接指向当前 `verdict = 'keep'` 的根代表（深度恒为 1，绝不产生 `A -> B -> C` 链式跳转）。增量运行中若后入库的高优公式 `N`（如人工补充的纯净公式）优于旧代表 `R`，在单事务内将 `N` 置为 `keep`、将 `R` 及所有原指向 `R` 的附属记录统一扁平重定向至 `N.id`，并清理 `R` 在锚定 `fp_config_hash` 下的冗余指纹 BLOB。

---

## 5. 数据库存储架构与存量迁移契约（`db/qsuite.db`）

### 5.1 表结构演进总览

| 命名空间 | 表名 | 变更内容 | 生产存量兼容性 |
| --- | --- | --- | --- |
| `factor` | `factors` | 新增列 `canonical_hash TEXT` + 普通索引 | **无损零冲突**：保留原 `expr_hash UNIQUE` 不动，历史已入库的代数重复老行可安全并存（同 `canonical_hash`），新入库行通过在线层查询 `canonical_hash` 自动复用既有 ID |
| `factor` | `mining_attempts` | 新增列 `canonical_hash TEXT` + `(run_id, canonical_hash)` 索引 | `factor_id` 原生即为可空列，在线被拒废片/克隆写入 `factor_id = NULL` 零结构冲突 |
| `factor` | **`factor_curations`** | **新增表** | 旁路 1:1 治理标签、代表指向与静态画像侧表，不影响任何既有 `study_factors` |
| `factor` | **`factor_curation_runs`** | **新增表** | 离线治理批次水位线与耗时审计表 |
| `factor` | `factor_fingerprints` | **零改动复用** | 仅存储 `verdict = 'keep'` 代表因子的锚定窗参考指纹 |

### 5.2 SQLite DDL 详细定义

```sql
-- 1. 扩展 factors 与 mining_attempts 的规范哈希索引（支持在线微秒级防重与跨课题 ID 复用）
ALTER TABLE factors ADD COLUMN canonical_hash TEXT;
CREATE INDEX idx_factors_canonical_hash ON factors(canonical_hash)
    WHERE canonical_hash IS NOT NULL;

ALTER TABLE mining_attempts ADD COLUMN canonical_hash TEXT;
CREATE INDEX idx_mining_attempts_canonical ON mining_attempts(run_id, canonical_hash)
    WHERE canonical_hash IS NOT NULL;

-- 2. 全局公式因子离线治理标签与客观画像侧表（仅针对 factors.kind = 'expr'）
CREATE TABLE factor_curations (
    factor_id           INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
    curation_version    INTEGER NOT NULL,

    -- 核心治理结论与人工覆盖开关
    verdict             TEXT NOT NULL CHECK (verdict IN (
                            'keep',
                            'dup_algebraic',
                            'dup_rank_wrapper',
                            'dup_near_identical',
                            'dup_dense_param',
                            'low_coverage',
                            'degenerate_ties',
                            'untradable_flicker',
                            'mixed_invalid',
                            'empirical_deadwood'
                        )),
    manual_override     TEXT CHECK (manual_override IN ('force_keep', 'force_skip')),

    -- 三层编译期规范哈希与扁平簇代表指向
    canonical_hash      TEXT NOT NULL,
    rank_equiv_hash     TEXT NOT NULL,
    skeleton_hash       TEXT NOT NULL,
    canonical_factor_id INTEGER REFERENCES factors(id),
    canonical_corr      REAL,

    -- 零成本客观静态画像
    asset_scope         TEXT NOT NULL CHECK (asset_scope IN (
                            'universal', 'stock_only', 'etf_only', 'mixed_invalid'
                        )),
    field_groups         TEXT NOT NULL DEFAULT '',
    has_outer_ind_neut   INTEGER NOT NULL DEFAULT 0 CHECK (has_outer_ind_neut IN (0, 1)),
    has_standard_windows INTEGER NOT NULL DEFAULT 1 CHECK (has_standard_windows IN (0, 1)),
    ast_nodes            INTEGER NOT NULL,
    ast_depth            INTEGER NOT NULL,
    warmup_days          INTEGER NOT NULL,

    -- 参考面板体检指标与时间防火墙证据锚点
    fp_config_hash      TEXT,
    evidence_start_date TEXT,
    evidence_end_date   TEXT,
    coverage_ratio      REAL,
    max_tie_ratio       REAL,
    rank_autocorr_1d    REAL,
    anchor_max_abs_ic   REAL,

    curated_at          TEXT NOT NULL,

    -- 扁平代表指针不变量：keep 必指自身，dup_* 必指他项，病态/死水必为空
    CHECK (
        (verdict = 'keep' AND canonical_factor_id = factor_id)
        OR (verdict LIKE 'dup_%' AND canonical_factor_id IS NOT NULL AND canonical_factor_id != factor_id)
        OR (verdict != 'keep' AND verdict NOT LIKE 'dup_%' AND canonical_factor_id IS NULL)
    )
);

CREATE INDEX idx_factor_curations_seed      ON factor_curations(verdict, asset_scope);
CREATE INDEX idx_factor_curations_canon_h   ON factor_curations(canonical_hash);
CREATE INDEX idx_factor_curations_rank_hash ON factor_curations(rank_equiv_hash);
CREATE INDEX idx_factor_curations_skeleton  ON factor_curations(skeleton_hash);
CREATE INDEX idx_factor_curations_canonical ON factor_curations(canonical_factor_id)
    WHERE canonical_factor_id IS NOT NULL;

-- 3. 离线治理运行记录与增量水位线审计表
CREATE TABLE factor_curation_runs (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    mode                TEXT NOT NULL CHECK (mode IN ('incremental', 'full_rebuild')),
    status              TEXT NOT NULL DEFAULT 'completed' CHECK (status IN ('running', 'completed', 'failed')),
    curation_version    INTEGER NOT NULL,
    stock_anchor_range  TEXT NOT NULL,  -- 如 'all-stock:2016-01-04..2020-12-31'
    etf_anchor_range    TEXT,           -- 如 'all-etf:2018-01-02..2020-12-31'
    stock_fp_hash       TEXT NOT NULL,
    etf_fp_hash         TEXT,
    scanned_from_id     INTEGER NOT NULL,
    scanned_to_id       INTEGER NOT NULL,
    scanned_count       INTEGER NOT NULL,
    kept_count          INTEGER NOT NULL,
    dup_count           INTEGER NOT NULL,
    low_quality_count   INTEGER NOT NULL,
    elapsed_ms          INTEGER NOT NULL,
    detail_json         TEXT NOT NULL,
    error_message       TEXT,
    started_at          TEXT NOT NULL,
    finished_at         TEXT
);
```

*(迁移回填说明：Schema 迁移执行时，在 Rust 迁移回调中对存量 `factors (kind = 'expr')` 与存量 `mining_attempts` 批量纯内存编译回填 `canonical_hash`——3 万条公式纯 AST 解析回填耗时 `< 1.5 秒`，无需加载行情文件，升级后立即可用。)*

### 5.3 计算开销与体积收益预算（8 vCPU / 30 GiB 生产环境基准）

- **在线挖掘附加延迟**：单轮（8~16 个候选）规范化哈希 + 数值健康/多周期底线检查合计 **`< 2 ms`**（占单轮 LLM 网络等待时间的 `< 0.01%`），却能将 `factors` 主表的新增写入量直接削减 **`85% ~ 90%`**；
- **历史存量首次离线清洗（30,000 条旧记录）**：Stage 1 静态去重（`< 1 s`）+ 已有 `factor_evals` 短路 + 锚定窗分批流式体检（`30 ~ 50 s`）+ 存活者 64 截面 `i8` 指纹前缀剪枝聚类（`1 ~ 3 s`），合计约 **`1 分钟`**；
- **常态化日常增量治理**：由于在线严进后每天新晋入 `factors` 的仅有数十至一两百条有信号精品，后台增量 `curate` 耗时降至 **`1 ~ 2 秒`**。

---

## 6. 下游课题全局因子同步契约（`Study Factor Sync`）

### 6.1 设计依据（Design Rationale）：水化与筛选解耦、零公式克隆、状态隔离

1. **「批量评测水化（Hydration）」与「特征筛选（Factor Set Filtering）」彻底解耦**：
   - 将全局代表公式引入研究课题时，底层算力开销完全消耗在当前课题锁定口径（`universe`、`benchmark`、`neutralize`、`exec_price` 与当前样本段起止日）下的**单因子求值与采样秩指纹提取**上。若在同步入口耦合指标阈值与相关性去重，一方面会导致未过当次阈值的已评测结果被丢弃（无法沉淀入 `factor_evals` 全局缓存供换口径重筛），另一方面相关性去重具有强烈的排序优先级路径依赖（如按 `Fitness` 优先去重会不可逆地淘汰同簇低换手变体）。
   - 因此，「因子同步」收敛为**零筛选参数的纯客观增量水化作业**（100% 归档评测结果与采样秩指纹），所有指标过滤、快慢周期分层与截面秩相关正交抽样 **100% 收口至下游毫秒级实时预览的「因子集（`StudyFactorSet`）」**。
2. **源头符号校准与同步零克隆边界**：
   - 反向有效公式的符号校准（`auto_flip_sign`）严格归属上游**因子生成（LLM 挖掘）**阶段在入库源头完成；「因子同步」严守只读评估既有全局公式资产的职责边界，**绝不向 `factors` 主表克隆写入 `-(expr)` 派生记录**（下游 LightGBM 分裂与 `|corr|` 聚类对特征正负号天然对称不变）。
3. **`evaluated` 与 `accepted` 双态隔离**：
   - 同步入池的全局代表因子在 `study_factors` 中统一标记为 **`status = 'evaluated'`（`origin = 'seeded'`）**，不自动晋升为 `'accepted'`。由此确保上千条宽口径同步原料不会污染课题精选名册，也不会堵塞同一课题内 LLM 挖掘任务的 Gate 2 相关性排斥圈（挖掘去重仅排斥 `'accepted'`）；同时「因子集」默认以课题内全部已评测公式因子（`status IN ('evaluated', 'accepted')`）作为筛选基底（注：早期版本曾提供将因子集批量晋升为 `'accepted'` 的 `/factor-sets/{set_id}/accept` 接口及按钮，后续已随单因子挖掘迁出课题并在 `docs/design/global-factor-mining.md` 中正式废弃移除）。

### 6.2 阶段准入与增量同步流水线

当研究课题处于单因子池开放阶段（若课题配置了 `factor_mining`，须满足 `current_segment_seq == segment_seq(factor_mining)`；若课题裁剪了 `factor_mining` 仅保留合成环节，则须满足 `current_segment_seq == segment_seq(factor_combine)`）时，通过 `qfactor study sync`（兼容别名 `seed`）或 Web `同步全局因子` 执行增量水化：

1. **前置增量治理追平**：若检测到存在尚未写入 `factor_curations` 的新入库 `expr` 公式，先自动在 `qworker` 上执行一次秒级增量 `curate`，确保最新跨课题入库的同质公式完成折叠。
2. **增量待同步候选发现**：
   设课题股票池兼容作用域为 `:target_scope`（`all-etf` 为 `'etf_only'`，其余股票/指数池为 `'stock_only'`），当前样本段截止日为 `:seg_end`：
   ```sql
   SELECT f.id, f.expr_toml, sf.status
   FROM factors f
   LEFT JOIN factor_curations c ON c.factor_id = f.id
   LEFT JOIN study_factors sf ON sf.study_id = :study_id AND sf.factor_id = f.id
   WHERE f.kind = 'expr'
     AND COALESCE(sf.status, '') != 'rejected'
     AND (c.factor_id IS NULL OR c.asset_scope IN ('universal', :target_scope))
     AND COALESCE(c.manual_override, '') != 'force_skip'
     AND (
         c.factor_id IS NULL
         OR c.manual_override = 'force_keep'
         OR c.verdict = 'keep'
         -- 时间防火墙：仅当当前样本段截止日早于实证锚定截止日时豁免死水标签，杜绝未来穿越
         OR (c.verdict = 'empirical_deadwood' AND c.evidence_end_date > :seg_end)
     )
     AND (
         sf.factor_id IS NULL
         OR NOT EXISTS (
             SELECT 1 FROM study_segment_evals sse
             WHERE sse.study_id = :study_id AND sse.factor_id = f.id AND sse.segment_seq = :seg_seq
         )
         OR NOT EXISTS (
             SELECT 1 FROM factor_fingerprints fp
             WHERE fp.factor_id = f.id AND fp.fp_config_hash = :fp_config_hash
         )
     )
   ORDER BY f.id ASC;
   ```
3. **`qworker` 单遍求值提取与分批原子归档**：
   - **缓存优先复用**：对已命中同 `eval_config_hash` 的 `factor_evals` 或同 `fp_config_hash` 的 `factor_fingerprints` 直接零算力复用；对均未命中的候选，在 `qworker` 单次面板求值中同步产出完整 `FactorEvalReport` 与 64 截面 `i8` `FactorFingerprint`，避免二次重复求值；
   - **按批次原子落库（Chunk Checkpoint）**：每完成一个批次（默认 `128` 条）即在单次写事务内归档写入 `factor_evals`、`factor_fingerprints`、`study_segment_evals` 与 `study_factors`（新入池记为 `status = 'evaluated', origin = 'seeded'`；若已在课题中为 `'accepted'` 则保持原状态不降级），中途取消或重启后已归档批次立即可供下游「因子集」使用，续跑零重复计算。

---

## 7. CLI、`qsuited` HTTP API 与 Web 控制台规范

### 7.1 `qfactor` CLI 子命令

```bash
# 1. 增量离线治理（默认仅扫描未打标或旧 curation_version 的公式）
qfactor curate [--anchor-end 2020-12-31] [--dry-run] [--json]

# 2. 强制全量重刷治理侧表（自动保留已设置的 manual_override 人工标记）
qfactor curate --full [--json]

# 3. 查看全局因子库治理分布统计（各 verdict 占比、未打标增量数、数据域画像分布）
qfactor curate stats [--json]

# 4. 查看指定因子的治理画像，以及若其为代表因子则列出折叠在它名下的同簇重复公式
qfactor curate inspect <FACTOR_ID_OR_NAME> [--json]

# 5. 人工干预全局种子资格（强制保留 / 强制跳过 / 恢复自动判定）
qfactor curate override <FACTOR_ID_OR_NAME> <keep|skip|clear>

# 6. 为研究课题从治理后的全局代表库增量同步评估候选因子（无筛选截断，100% 归档入课题 evaluated 原料池）
qfactor study sync [<STUDY>] [--no-curate] [--json]
# （保留 qfactor study seed 作为向后兼容子命令别名）
```

### 7.2 `qsuited` 维护类后台任务编排与 HTTP API

长耗时维护计算统一纳入统一任务表 `tasks` 与 `background_tasks` 进行生命周期、实时批次进度、核时统计（`task_stats.total_core_secs`）与中断恢复管理，底层治理波次审计由 `factor_curation_runs` 记录，并由 `JobManager` 经 `WorkerCluster` 调度至在线 `qworker` 算力集群执行：

- **控制面零指纹常驻与双缓冲/分片流水线（Design Rationale）**：
  - 为防止数万级历史代表指纹（单条解压后约 `330 KiB`）撑爆轻量主节点内存或在单线程 Zlib 解压上造成数十秒冷启动空转，`qsuited` 控制面仅加载代表因子的轻量哈希与优先级元数据；
  - `CurateInspect` 批次大小随集群总计算线程数自适应缩放（`256..=1024`），并采用双缓冲后台预取使下一批面板求值与当前批相关性筛选及 SQLite 提交完全重叠；
  - `CurateScreen` 按 `factor_id mod total_shards` 定向分片至多台 `qworker` 并行驻留与筛选（利用有序代表 ID 集 `SHA-256` 确定性修订号实现跨波次增量治理 `0` 字节历史指纹重传；当单分片预估体积超过节点 `memory_limit_mb` 的 `45%` 时自动切换多子分片流式轮转，彻底消除单机内存天花板），同时全程向调度器实时申报剩余因子 `SupplyForecast` 以驱动 `CloudAutoscaler` 按积压横向扩容；
- **按批次原子检查点（Batch Checkpoint）**：治理引擎每完成一个批次即以单事务原子落库 `factor_curations`、`factor_fingerprints` 与进度计数，释放本批未落库指纹缓冲并发出实时进度更新；
- **区分发版重启与人工暂停的恢复机制**：服务发版/重启（`drain` 或进程中断）后，未完成的运行中任务自动转回 `queued` 并从已提交批次断点无缝续跑；人工点击「暂停」的任务保持 `paused` 状态与已完成进度，待人工点击「继续」后从断点恢复。

| 方法与路径 | 功能说明 |
| --- | --- |
| `GET /api/background-tasks` | 分页查询维护类后台任务列表与各状态计数（支持按 `status` / `kind` 筛选） |
| `POST /api/background-tasks` | 提交维护类后台任务（如 `{"kind": "factor_curation", "params": {"mode": "incremental" \| "full_rebuild"}}`），返回 `202 Accepted` |
| `GET /api/background-tasks/{id}` | 查询单个后台任务的实时批次进度、阶段与治理产出汇总 |
| `POST /api/background-tasks/{id}/pause` | 协作式暂停正在运行的后台任务，保留已提交批次检查点 |
| `POST /api/background-tasks/{id}/resume` | 从已提交批次检查点继续执行已暂停（`paused`）或异常中断（`failed`）的后台任务 |
| `POST /api/background-tasks/{id}/cancel` | 取消排队中、运行中或已暂停的后台任务 |
| `GET /api/curation/stats` | 返回全局 `factors` 总量、已治理水位线、各 `verdict` / `asset_scope` 计数及活跃/最近完成运行摘要 |
| `POST /api/curation/run` | 提交治理任务（`mode: "incremental" \| "full_rebuild"`）。返回 `task_id`、任务状态、汇总进度及可空的 `curation_run_id`，支持 `wait: true` |
| `GET /api/curation/tasks/{task_id}` | 按受管任务查询，状态与后台任务一致。首个批次启动前 `curation_run_id` 为空，启动后指向最近一次运行。CLI 等待期间只轮询此接口，暂停和取消均以非零状态退出 |
| `GET /api/curation/runs/{curation_run_id}` | 仅按历史运行编号返回该次治理记录。缺失时返回 404 |
| `GET /api/factors/{target}/curation` | 查询单个公式因子的全局治理画像、代表因子源码及折叠在其名下的重复变体列表 |
| `PUT /api/factors/{target}/curation-override` | 设置或清除单个因子的全局 `manual_override`（支持尚未执行离线治理前的预先标记） |
| `POST /api/studies/{target}/seed` | 在目标课题单因子池开放阶段，触发无参数全局代表因子增量同步评测与指纹归档任务 |

### 7.3 Web 控制台交互要点

1. **「维护任务 -> 任务中心 / 因子治理」**：顶部展示全局因子库治理概览与 `增量治理` / `全量重刷` 入口，实时展示批次进度、代表/重复/低质累计产出与任务控制操作。
2. **「研究 -> 课题工作区（因子同步 & 因子集双入口）」**：在 `因子挖掘 -> 因子同步` 与 `因子合成 -> 因子集` 工具栏均直接感知全局库待同步候选数并提供无弹窗一键 **`同步全局因子`** 按钮；所有指标筛选与正交代表抽样统一收口至「因子集」视图完成。

---

## 8. Workspace 模块职责边界与验收基线

| 模块路径 | 核心改动职责 |
| --- | --- |
| `crates/qsuite-factor` | 实现 Canonical IR 与代数/符号/套壳/骨架规范哈希（`canonical_hash`、`rank_equiv_hash`、`skeleton_hash`），导出 `asset_scope`、`field_groups`、`has_outer_ind_neut`，并在 `check_factor` 中拦截 `mixed_invalid` 跨品种非法混用。 |
| `crates/qsuite-eval` | 提供单遍轻量面板体检算子（同步计算 `coverage_ratio`、`max_tie_ratio`、`rank_autocorr_1d`、Newey-West 多周期 `1d/5d/20d` Rank IC 与 64 截面 `FactorFingerprint`）及前缀 Early-Exit 紧致聚类器。 |
| `crates/qsuite-factor-store` | 新增 `factors.canonical_hash`、`mining_attempts.canonical_hash`、`factor_curations` 与 `factor_curation_runs` 迁移（含存量毫秒级纯 AST 回填）、课题已试规范哈希集查询、跨课题既有 `factor_id` 查找、扁平代表晋升置换 CRUD 及带时间防火墙的种子查询接口。 |
| `crates/qsuite-llm` | `MineOrchestrator` 接入在线严进门禁：基于课题级 `tried_canonical_hashes` 短路防重、跨课题代数等价复用既有 `factor_id`、拦截数值病态/全周期死水/`|corr| >= 0.92` 实质克隆不入 `factors` 主表（仅记 `mining_attempts`），放行强信号 Near-Miss 备胎。 |
| `crates/qsuite-jobs` / `bins/qworker` / `bins/qsuited` / `bins/qfactor` / `web` | 接入 `factor_curate` 与 `study_seed` 后台计算作业、CLI 子命令、HTTP API 及 Web 维护卡片与课题导种入口。 |

**核心验收基线**：

1. **源头防膨胀与跨课题 ID 复用准确**：集成测试验证在线挖掘中：①交换律调序（如 `ts_corr(a,b,d)` vs `ts_corr(b,a,d)`）与双重取反 `-(neg(x))` 产出相同 `canonical_hash`；②本课题重猜直接判 `hash_dup`、其他课题重猜直接复用既有 `factor_id` 而不新增 `factors` 行；③数值病态、三周期死水与本课题 `|corr| >= 0.92` 克隆均仅写入 `mining_attempts (factor_id = NULL)` 而不入 `factors` 主表；④高 IC 低换手不达标的 Near-Miss 备胎正常沉淀入 `factors`；
2. **存量无损迁移零冲突**：基于含历史代数重复与死水记录的真实 SQLite 快照执行迁移测试，验证 `canonical_hash` 回填与外键检查 100% 通过、零数据丢失；
3. **扁平指针与时间防火墙严密**：验证离线 `curate` 任意增量顺序下 `canonical_factor_id` 恒为单跳直指 `keep` 根节点，既有课题 `study_factors` 100% 零变动，且新课题 `Segment 1.end_date < evidence_end_date` 时正确豁免 `empirical_deadwood`；
4. **性能预算达标**：验证在线附加耗时 `< 2 ms`/轮、万级历史存量全量离线治理分钟级完成、常态化增量治理秒级完成。
