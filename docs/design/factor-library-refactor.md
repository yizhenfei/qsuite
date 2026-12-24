# 全局因子库重构：服务边界、理想领域接口、唯一写口与防越界 DML 门禁设计

本文档记录 QSuite 全局因子库重构阶段已对齐的技术架构与工程规范，涵盖全局因子库服务的限界上下文与 6 组正交领域门面、`qsuite-factor` 与 `qsuite-factor-service`（由原 `qsuite-factor-store` 正名并 `pub(crate)` 封装底层 SQL）的职责切分、`factors` 主表唯一写入原语与字段语义正交化、`discovery_end_date` 内部闭环防洗白约束，以及保留原生 `&rusqlite::Transaction` 跨库多表事务下的三层防绕过与防裸写 SQL 门禁。

关联既有设计参见：[全局因子挖掘与课题筛选架构](global-factor-mining.md)、[全局因子库双层治理](factor-curation.md)、[常驻服务存储治理](storage-architecture.md)。

## 设计状态与变更约定

本文档为因子库重构持续汇总的设计基线（工作分支：`refactor/factor-library`）。待全部重构议题澄清并评审确认后，以此作为编码与验收契约。

---

## 1. 现状问题审计

1. **`FactorStore` 上帝对象与多限界上下文缠绕**：
   - `FactorStore` 单个扁平结构体将 **286 个底层 CRUD 方法全部 `pub` 暴露**（使上层可随时绕开领域规则直捅底层表），同时揉杂了全局因子库资产、下游 `Study` 工作流（模板/推进/因子集/组合记录）以及任务调度队列游标（如 `next_pending_combine_run`、`shard_checkpoint`）。
   - 存在大量历史遗留的 `*_in_range` vs `*_in_study` 平行双轨方法；更危险的是不带后缀的短名方法（如 `create_factor`、`get_factor`、`save_factor_eval`）默认隐式路由到“当前默认 Study”而非全局因子库；
   - `mining_ranges.rs::list_mining_range_model_stats` 甚至在 `qsuite-factor-store` 内通过 `if has_table("jobs")` 跨界 `JOIN` `qsuite-jobs` 所属的 `jobs` / `llm_models` / `llm_providers` 表聚合费用与效率报表。
2. **`factors` 写入入口碎片化与跨层裸写 SQL**：
   生产代码中存在 **6 处各自手写 `INSERT INTO factors`** 的独立路径，已造成字段回填与附属表维护漂移：
   - `FactorStore::create_global_factor_in`（`crates/qsuite-factor-store/src/store.rs`）：全局创建 `expr`，漏写 `factor_expr_analysis`；
   - `FactorStore::create_factor_in_study_in`（`crates/qsuite-factor-store/src/store.rs` 及 `bins/qsuited/src/http/research.rs`）：旧课题内直建单因子的半重构残留旁路，写入了 `factor_expr_analysis`，但绕开全局 `MiningRange` 契约；
   - `crates/qsuite-research/src/gp.rs`：**跨 crate 越界裸写 `INSERT INTO factors`**，硬编码 `'cn_a'`、漏写 `factor_expr_analysis`；
   - `crates/qsuite-factor-store/src/store/gru.rs`（靶场纯行情 `gru` 分支）；
   - `crates/qsuite-factor-store/src/store/gru.rs`（课题合成 `gru` 分支）；
   - `crates/qsuite-factor-store/src/store/lgbm.rs`（课题合成 `lgbm` / `linear` 分支）。
3. **编译代数与等价判定职责泄漏至存储层**：
   `store.rs` 在 SQL 查询循环中调用 `FactorSpec::parse_toml` 与 `check_factor_for_market` 重解析存量公式以比对 `oriented_canonical_hash`；且代数等价复用仅对 `FactorSource::Llm` 生效，手工与 GP 路径防重规则不对称。
4. **“全局单因子资产”与“课题私有合成模型”列语义过载，且 `v28` 新增的 `is_composite` 冗余并误伤单因子谱系**：
   - `lgbm` / `linear` / `gru` 无表达式，被迫向 `NOT NULL` 的 `expr_toml` 塞入空字符串 `''`，并借用 `expr_hash` 存放模型规格哈希；
   - 课题合成产出的 `lgbm` / `linear` / 课题 `gru` 硬编码写入 `source = 'manual'`，污染手工先验因子来源语义；
   - `factor-set` 的 `ELIGIBLE` 过滤本已限定 `f.kind = 'expr'`，天然屏蔽 `lgbm` / `linear` / `gru`；而 `factors.is_composite` 将所有 `!parents.is_empty()` 一刀切标为 `1`，反而在 `factor-set create` 时默认误杀 LLM 迭代改进的单因子和 GP 演化子代。
5. **“客观评测归档”与“靶场准入 / 水印变更”耦合，且因子源打包逻辑 4 处重复**：
   - `save_factor_eval_in_range_in` 通过 `register_in_range` / `stamp_manual_watermark` 布尔开关将纯事实记录与排斥圈/水印写副作用捆在一起；
   - 允许人工/外部 Agent 往靶场登记因子（`register_in_range = true`、`origin = 'manual'`）破坏了靶场封闭性，也会污染排斥圈与跨模型基准——本轮直接移除人工向靶场写入因子的功能；
   - 将数据库 `FactorDetail` + `blobs/` 模型权重打包成 `WireBacktestFactorSource` 的约 80 行逻辑在 `backtests.rs`、`factor_score_exports.rs`、`factor_corr.rs` 与 `gru.rs` 中各自重复手抄了 4 遍。
6. **`discovery_end_date` 内部闭环口子可被逆向“洗白”**：
   - 晚年靶场挖出的非 `manual` 因子在早年靶场执行回溯评测并登记（`register_in_range = true`）或手动改状态为 `accepted` 时，触发 `MIN` 将 `discovery_end_date` 改早，变相放宽下游可用课题范围（移除人工进靶场后，前一条通道从源头消除）；
   - GP 显式种子加载（`list_accepted_expr_seeds_in_range` 的 `explicit_ids` 分支）未校验 `discovery_end_date <= range.end_date`。
7. **「挖掘靶场」命名冲突（`MiningRange`）**：
   现有 `MiningRange` / `mining_ranges` / `range_id` 将“靶场”与“日期/数值范围”混用，导致 `update_range_status`、`list_range_factors`、`check_range_candidates` 等接口语义别扭；本轮随 `v31` 全链路正名为 `MiningArena`（`mining_arenas` / `arena_id`）。
8. **全局离线治理（`Factor Curation`）市场隔离缺失、锚窗硬编码与过激/耦合 `Y` 过滤**：
   - `store/curation.rs` 的 `visit_targets` 仅过滤 `WHERE f.kind='expr'`，**未按 `f.market` 隔离**，导致 `crypto` 公式被送入 A 股编译器与 `all-stock` 锚窗误判；
   - `kernel/curation.rs` 硬编码锚窗 `2016-01-04..2020-12-31`（ETF 为 `2018-01-02..2020-12-31`），对 2021 年后才上线的数据字段（如日内特征）及低频稀疏事件因子严重失真；
   - 现有治理规则混合了过激或耦合收益率 `Y` 的过滤项（`dup_rank_wrapper`、`untradable_flicker`、`empirical_deadwood`、`dup_dense_param`），且 `dup_algebraic` / `dup_near_identical` 按无向 `canonical_hash` / `|corr| >= 0.95` 折叠反号因子，与有向全局资产语义冲突，还被迫在下游同步逻辑中打补丁维护死水 `evidence_end_date` 豁免。

---

## 2. 限界上下文、分层架构与设计依据（Design Rationale）

### 2.1 全局因子库服务的边界划分

- **归「全局因子库服务」管辖**：
  1. 全局单因子资产字典（`expr` 公式因子 + 靶场纯行情 `gru`）、唯一底层 `factors` 注册写口，以及物理隔离的轻量候选公式池（`expr_candidates`）；
  2. 挖掘靶场（`MiningArena`）契约、排斥圈（`mining_arena_factors`）、引擎无关的失败记录（`mining_arena_rejections`）与自动挖掘准入裁决（**严格对自动挖掘封闭**，仅接收 `origin IN ('llm', 'gp', 'gru')`；人工/外部 Agent 的单因子创建与评测仅走 `FactorRegistry` + `FactorEvalArchive`，不写入 `mining_arena_factors`）；
  3. 客观评测事实（`factor_evals`）与压缩指纹缓存（`factor_fingerprints`）；
  4. 全局离线治理（`factor_curations`）；
  5. 向下游消费方提供的两个单向端口：**课题同步导出端口**、**统一因子源加载与打包端口**。
- **明确不归全局因子库管辖（从全局库接口面剥离）**：
  - 下游 `Study` 工作流（模板、样本段推进、`study_factors`、`study_factor_sets`、`study_combine_runs`、`study_segment_evals`、`holdout_audit`）→ 独立归 **`StudyService`**（`svc.studies()`）；
  - 异步任务队列状态机与分片执行游标（`tasks`、`next_pending_*`、`shard_checkpoint`）→ 归 **`qsuite-jobs`**（说明：将长任务调度引擎下沉为底层库及 `JobManager` 拆分解耦归后续独立专项，本轮不改动调度层依赖方向）；
  - 靶场跨模型费用与效率对比报表（聚合 `jobs` / `llm_models` / `llm_providers` / `gp_mining_runs`）→ 归 **`qsuite-jobs`**；
  - LLM Prompt 动态记忆组装（`avoid_list`、字段/算子覆盖率、冲突 Hub）→ 归 **`qsuite-mining`**；
  - 挖掘引擎私有运行/对话/代次日志（`mining_runs` / `mining_attempts` / `mining_messages`、`gp_mining_*`、`gru_mining_*`）→ 归各自挖掘运行态日志仓储；
  - 公式编译求值与代数规则本身 → 归纯无状态库 **`qsuite-factor`**。

```mermaid
flowchart TB
    subgraph Domain["纯领域与编译代数层 (零 rusqlite 依赖)"]
        QF["qsuite-factor\n• FactorCompiler：公式解析与市场域类型检查\n• 代数等价归一 (expr_hash / canonical_hash / oriented_canonical_hash)\n• 产出不可伪造凭证 CheckedFactor (含 MarketDomain)"]
        QR["qsuite-research / qsuite-mining\n• GP / GRU / Combine / Curation / LLM 挖掘编排\n• 禁止直接依赖 rusqlite，仅调用 qsuite-factor-service 公开领域门面"]
    end

    subgraph Control["控制面跨库事务编排与协议打包层"]
        QJ["qsuite-jobs\n• 持有 SqlitePool，发起跨 Factor + Strategy + Task 的原生 &Transaction\n• 仅调用各领域服务/仓储的 *_in(tx, ...) 组合原语，严禁直写外部表 DML\n• 事务外执行 put_blob / pack_wire_factor_source / pack_wire_fingerprint (blobs/ CAS I/O)"]
    end

    subgraph Storage["领域服务与私有持久化层 (表级写口唯一归属，底层 SQL 全 pub(crate))"]
        QFS["qsuite-factor-service（原 qsuite-factor-store 正名，共享同一 SqlitePool）\n• 底层 SQL 仓储（src/store/*）全部 pub(crate) 私有，严禁对外暴露\n• svc.registry()    -> FactorRegistry (唯一写 factors / expr_candidates)\n• svc.arenas()      -> MiningArenaService (唯一写 mining_arena_*)\n• svc.evals()       -> FactorEvalArchive\n• svc.curation()    -> FactorCurationService\n• svc.sync_export() -> FactorSyncPort + get_factor_source_spec\n• svc.studies()     -> 下游 Study 独立服务"]
        QBS["qsuite-backtest-store\n• strategies / backtest_* 唯一写口"]
        QS["qsuite-storage\n• SqlitePool (&rusqlite::Transaction) / tasks / blobs CAS"]
    end

    QF -->|"CheckedFactor 强类型凭证"| QR
    QF -->|"CheckedFactor 强类型凭证"| QFS
    QR --> QFS
    QJ -->|"&rusqlite::Transaction"| QFS
    QJ -->|"&rusqlite::Transaction"| QBS
    QJ -->|"&rusqlite::Transaction"| QS
```

### 2.2 Design Rationale

1. **为何保留“课题合成模型共享 `factors.id` 主键空间”与“流式分页原始指纹读取”两项现实妥协？**
   - 下游评测报表（`factor_evals` / `study_segment_evals`）与策略回测信号槽位挂载需要统一引用单因子与组合模型，复用 `factors.id`（配合 `1:1` 子表 `factor_combine_specs` / `factor_gru_specs`）符合 `IS-A` 共享主键原则，避免全链路“双 ID”多态映射；只需通过 `source = 'combine'`、显式分离注册写口与同步过滤即可杜绝语义混杂。
   - 在万级因子规模下，为守住“控制面零全量 Blob 驻留与零解压”红线，存储层按页吐出原始压缩块元数据与字节流供 `qworker` 远程解码是必要的性能下沉。
2. **为何将等价查重凭证收归 `qsuite-factor`，而落盘唯一写口收归 `qsuite-factor-service`？**
   - 公式语法解析、市场域类型检查、静态特征（`warmup_days`、`asset_scope`）及代数等价规则属于纯编译代数职责，与 SQLite 无关。由 `qsuite-factor` 通过带 `pub(crate)` 私有字段的 `CheckedFactor`（绑定 `MarketDomain` 与 `oriented_canonical_hash`）作为唯一入库凭证，并在服务层内持久化索引 `oriented_canonical_hash` 后，`qsuite-factor-service` 只需做纯哈希等值查询与事务写入，彻底消除二次 `parse_toml` 重编译历史公式的越界行为。
3. **为何保持原生 `&rusqlite::Transaction<'_>` 而不在 `FactorService::write_tx` 外包私有 `FactorWriteTx` Newtype？**
   - 常驻服务 `qsuited` 依赖单池 `SqlitePool::write_tx`（`IMMEDIATE`）在单事务内横跨 `qsuite-factor-service`（Factor / Study）、`qsuite-backtest-store`（Strategy / Backtest）与 `qsuite-storage` / `qsuite-jobs`（Task / Job）组合调用 `*_in(tx, ...)`。单库私有事务 Newtype 会割裂跨领域多表原子事务；若开放 `from_raw(&Transaction)` 公开构造则失去封装意义。
   - 此外，SQLite 表名位于 SQL 字符串字面量内，Rust 类型系统无法区分同一 `&Transaction` 上针对不同表的 DML 字符串。因此保留原生 `&rusqlite::Transaction<'_>` 作为领域服务与控制面的统一事务句柄，转而采用**「`pub(crate)` 隐藏底层 SQL 仓储 + 纯算法编排 crate 编译期禁引 `rusqlite` + `check-invariants.py` 静态锁死表级 DML 归属」**三层防线，兼顾跨表事务零摩擦与越界零容忍。
4. **为何将因子源加载拆成 `get_factor_source_spec`（纯 SQLite）与 `pack_wire_factor_source`（事务外 CAS 打包），并摒弃 `resolve_*` 命名？**
   - 仓库内 `resolve_*` 约定为轻量 SQLite 名称解析；读取 `blobs/` 模型权重并校验 `SHA-256` 属于几十 MB 级的重磁盘 I/O，严禁进入 `write_tx`。拆成 `get_*` / `list_*` 与 `pack_*` 两步并用协议名 `WireFactorSource`（由 `WireBacktestFactorSource` 去前缀正名）顺应既有术语，可在接口名层面直接暴露 I/O 边界并消灭 4 处重复组装代码。
5. **为何保留单列标量 `discovery_end_date` 而非引入重型发现血缘 DAG 表？**
   - 下游时间防火墙条件 $\exists e:\ \text{horizon}(e) \le T_c$ 在数学上等价于 $\min_e \text{horizon}(e) \le T_c$，单列标量已是充分统计量；且任何事后污点追踪均受限于上游调用方是否完整上报隐式依赖，重型血缘 DAG 无法突破该信任边界，反而增加 Schema 与查询维护负担。
6. **为何在 `v31` 直接砍掉 `factors.is_composite` 列？**
   - `factor-set` 构建池（`ELIGIBLE`）本就强制 `f.kind = 'expr'`，已将 `lgbm` / `linear` / `gru` 等模型类因子全部隔离；
   - `factor_parents` 表达的是单因子迭代谱系而非多因子合成，将 `!parents.is_empty()` 自动推导为 `is_composite = 1` 会默认错杀 LLM 迭代优化与 GP 杂交/变异产出的单因子；
   - 真正的多因子合成已有 `combine`（`linear` / `lgbm` / 课题 `gru`）作为一等载体，偶发手工复合公式也可通过 `factor-set` 的相关性去重（`max_corr`）治理，无需在 `factors` 主表长期背负易误伤的冗余布尔列。
7. **为何将 `MiningRange` 全链路正名为 `MiningArena`（而非仅改 Rust 方法名）？**
   - `range` 在代码库与量化领域中已被日期区间/数值范围占用，`update_range_status`、`list_range_factors`、`check_range_candidates` 等命名可读性差；`MiningArena`（`arena`）兼具“同口径围栏 + 多模型效率竞技场”语义且与仓库既有术语零冲突；
   - 若仅在 Rust 门面改叫 `arenas()` 而保留 `mining_ranges` 表、`/api/mining-ranges` 与 `qsuite mining-range`，会制造长期的跨层双名分裂；趁 `v31` 迁移一次性完成表、HTTP、CLI、Web 全链路正名，彻底消除历史包袱。
8. **为何移除人工 / 外部 Agent 向靶场写入因子的功能？**
   - 靶场的核心价值是**闭合时间窗 + 同口径排斥圈 + 公平的多模型对比基准**；允许人工或外部 Agent 随意往靶场写入公式，会引入不可控的外部隐式先验，破坏靶场封闭性，同时制造“拿晚年因子去早年靶场回溯登记并洗白水印”的后门；
   - 移除后，人工单因子创建与回溯评测依然完整工作在 `FactorRegistry` + `FactorEvalArchive`（零靶场副作用）；后续如需“预置经典因子基线”或“靶场口径沙盒评测”，另行以不破坏靶场封闭性的方式独立设计。
9. **为何新增 `expr_candidates`（全局轻量候选池）+ `mining_arena_rejections`（靶场失败记录）？**
   - 耗费 Token / 算力产出的合法不重复公式在当前靶场被拒后，换股票池或中性化口径可能晋升有效；用独立轻表沉淀而不写入 `factors` 主表，可做到零 Token 跨靶场复测复活，同时保持 `factors` 浏览、离线精梳与下游课题同步零噪声污染；
   - `MiningArenaService` 直接读自有 `mining_arena_rejections`，彻底解除此前偷读 LLM 私有 `mining_attempts` 表的耦合，并让 LLM 与 GP 共享靶场失败防重；
   - 严格准入边界：语法/量纲报错不入 `expr_candidates`（仍留 `mining_attempts`）；LLM 全量沉淀合法失败候选，GP 仅沉淀进入最终精英榜（Hall-of-Fame）但未过门禁的候选（不灌入中间代随机树）；跨靶场复测受 `generated_end_date` 时间防火墙约束。
10. **为何将全局治理（`Factor Curation`）收敛为保守、纯 `X`、有向过滤 + 分 `(market, asset_scope)` 可配置闭合锚窗？**
    - **零 `Y` 泄漏与移除补丁**：移除 `empirical_deadwood`（及其 `evidence_start_date` / `evidence_end_date` / `anchor_max_abs_ic` 与同步层死水豁免）和耦合交易假设的 `untradable_flicker`、`dup_rank_wrapper`、`dup_dense_param`；全局治理只剔除纯特征空间（`X`）下极高把握的垃圾与有向冗余，把 IC/换手率/参数敏感度筛选彻底留给各课题/靶场；
    - **保持有向资产语义一致**：`dup_algebraic` 改用有向 `oriented_canonical_hash`，`dup_near_identical` 改用有向 `corr >= 0.98`，确保 `F` 与 `-F` 不会在治理层被误折叠；
    - **修复多市场串扰与锚窗失真**：所有治理查询与写入显式绑定 `market`；用按 `(market, asset_scope)` 可配置的**闭合**锚窗（如 `cn_a/stock`: `2021-01-04..2024-12-31`、`cn_a/etf`: `2021-01-04..2024-12-31`、`crypto`: `2022-01-01..2024-12-31`）替代硬编码 `2016–2020`，且不采用滑动窗口以保持增量指纹坐标稳定；前置“输入字段自身覆盖率 `< 10%`”豁免，使晚于锚窗的新字段与稀疏事件因子保守判定为 `keep` 且不落锚窗指纹。
11. **为何将 `qsuite-factor-store` 正名为 `qsuite-factor-service` 并用 `pub(crate)` 隐藏全部裸 SQL 仓储，同时保持 `qsuite-factor` 独立不合并？**
    - **`qsuite-factor` 必须保持独立**：`qsuite-factor` 是无状态 DSL 编译与向量化求值引擎，被 `qsuite-factor-types` 与 `qworker` 算力节点（经 `qsuite-worker-proto` / `qsuite-eval` / `qsuite-data-engine` / `qsuite-combine` / `qsuite-gru`）依赖；若与 SQLite 持久化层合并，不仅会触发 `qsuite-factor-types -> qsuite-factor` Cargo 循环依赖，还会直接击穿 `qworker` 零 SQLite 架构红线；
    - **单 crate 内 `pub(crate)` 封装消除绕过可能**：将 `qsuite-factor-store` 正名为 `qsuite-factor-service`（`FactorService`），并将内部 `src/store/*` 全部降级为 `pub(crate)` 后，Rust 编译器原生阻断 `qsuite-research`、`qsuite-mining`、`qsuite-jobs`、`bins/qsuited` 绕开领域门面直调裸 SQL 仓储，无需再额外维护一套透传 crate 胶水层，且保留原生 `&rusqlite::Transaction` 跨库原子事务零摩擦；
    - 同步将 `scripts/check-invariants.py` 的 `QWORKER_FORBIDDEN_DEPS` 中的 `qsuite-factor-store` 更新为 `qsuite-factor-service`，保持 `qworker` 零服务/存储依赖门禁有效。

---

## 3. 全局因子库服务理想接口设计

### 3.1 统一动词与 I/O / 事务契约规范

全局因子库服务所有公开方法按物理边界统一收敛为 3 组动词（不再使用 `load_*`、`page_*`、`stage_*`、`register_*`、`admit_*`、`archive_*`、`apply_*` 等近义/重复前缀）：

| 物理边界 | 统一动词 | 事务约束 |
| --- | --- | --- |
| **SQLite 只读查询** | `get_*` / `list_*` / `check_*`（按名查 ID 沿用 `resolve_*`） | 仅 WAL 短读，不占写锁，零大文件磁盘 I/O |
| **SQLite 事务写入** | `create_*` / `save_*` / `update_*`（均提供 `*_in(tx)`） | 仅 `IMMEDIATE` 短写事务，严禁夹带磁盘 I/O |
| **磁盘 `blobs/` 载荷 I/O** | 写盘沿用 `qsuite-storage` 既有 `put_blob`；读盘装配协议帧用 `pack_*` | 仅操作磁盘 CAS，**严禁在 `write_tx` 内调用** |

三条配套命名纪律：
- **禁止缺省回退到默认 `Study`**：现有 `create_factor`、`get_factor`、`update_factor` 等短名方法内部会调用 `resolve_study(None)` 操作默认课题；重构后全局库接口一律显式传入 `market` / `factor_id` / `arena_id`，绝不隐式关联课题。
- **禁止用 `bool` 开关捆绑无关副作用**：不再提供类似 `save_factor_eval_in_range_in(..., register_in_range: bool, stamp_manual_watermark: bool)` 的多职责接口；记录客观评测事实（`save_eval_in`）与自动挖掘入靶场（`save_mined_factor` / `save_mined_factor_in`）拆分为独立方法。
- **统一数据对象后缀**：`*Record`（数据库表实体记录，如 `FactorRecord`、`MiningArenaRecord`、`FingerprintRecord`、`FactorCurationRecord`）、`*Summary` / `*Item`（列表页轻量投影）、`*Detail`（详情页组合视图），不再混用 `*Row` 或多套 `*Meta`。

---

### 3.2 六个正交子门面接口契约

#### 1. 编译与代数等价门面：`FactorCompiler`（驻留 `qsuite-factor`，纯内存零 I/O）

```rust
// 编译并校验公式；CheckedFactor 含 pub(crate) 私有字段，外部无法伪造，
// 内含 market / expr_hash / canonical_hash / oriented_canonical_hash /
// rank_equiv_hash / skeleton_hash / warmup_days / asset_scope / field_groups
compile_expr(market: MarketDomain, expr_toml: &str)
    -> Result<CheckedFactor, FactorError>;

// 仅用于临时调参评测（eval --param）或静态检查（check --param）；注册入库统一走 compile_expr
compile_expr_with_overrides(
    market: MarketDomain,
    expr_toml: &str,
    overrides: &[(String, String)],
) -> Result<CheckedFactor, FactorError>;

// 全仓唯一的公式等价层级枚举与判定函数（None 表示不等价）
// ExprEquivalence::{Exact, OrientedAlgebraic, SignFlipped, RankWrapper}
classify_equivalence(a: &CheckedFactor, b: &CheckedFactor) -> Option<ExprEquivalence>;
```

#### 2. 资产注册与目录门面：`FactorRegistry`（`svc.registry()`，全仓唯一 `factors` 写口）

```rust
// ---- 只读查询与防重预检 ----
resolve_factor_id(market: MarketDomain, target: &str) -> Result<FactorId>;
get_factor(id: FactorId) -> Result<FactorRecord>;
get_factor_detail(id: FactorId) -> Result<GlobalFactorDetail>;
list_factors(query: &GlobalFactorQuery) -> Result<Page<GlobalFactorListItem>>;

// 按显式 ID 批量读取（内部分块避开 SQLite 参数上限，禁止无界全表拉取）；
// max_discovery_end 为 Some(cutoff) 时，若任意因子 discovery_end_date > cutoff 直接返回 InvalidInput
// （供 GP 显式种子、LLM 参考因子、冲突复核等通用场景复用，不耦合 Seed 概念）
list_factors_by_ids(
    market: MarketDomain,
    ids: &[FactorId],
    max_discovery_end: Option<TradeDate>,
) -> Result<Vec<FactorRecord>>;

// 纯索引查询（零二次 parse_toml），只认有向资产身份（F 与 -F 独立共存，不把反号当作全局重复）：
// • 匹配优先级：Exact (expr_hash) -> OrientedAlgebraic (oriented_canonical_hash)
// • 存量多条命中时按 ORDER BY (source = 'manual') DESC, id ASC 返回代表 FactorId
// • 返回 None 表示全新有向公式
// • 无向反号（SignFlipped）仅在 MiningArenaService 与 FactorCurationService 中按需判定
// ExprMatch { factor_id: FactorId, equivalence: ExprEquivalence /* Exact | OrientedAlgebraic */ }
check_expr_presence(market: MarketDomain, checked: &CheckedFactor) -> Result<Option<ExprMatch>>;

// 仅当命中同向代数等价且精确哈希不同的全局因子时，返回按其已存 TOML 编译的表达式。
stored_equivalent_expr(checked: &CheckedFactor) -> Result<Option<CheckedFactor>>;

// ---- 唯一公开写口（底层收敛至 crate 内部 pub(crate) store/register.rs::insert_factor_row_in）----
// 说明：课题私有合成模型（lgbm / linear / 带 factor_set_id 的课题 gru）不挂在公开 FactorRegistry，
// 而由下游 svc.studies() 归档，两者在 crate 内部共享同一 insert_factor_row_in。

// 1) 创建全局单因子（expr 或靶场纯行情 gru）：
create_factor_in(tx: &Transaction<'_>, cmd: CreateFactorCmd<'_>)
    -> Result<CreateFactorOutcome>;

pub struct CreateFactorCmd<'a> {
    pub market: MarketDomain,
    pub name: Option<&'a str>,          // 可选：GP/GRU 与临时公式无自然短名，UNIQUE(market, name)
    pub description: Option<&'a str>,
    pub definition: FactorDefinition<'a>,
    pub origin: FactorCreateOrigin<'a>,
    pub on_duplicate: DuplicatePolicy,
}

pub enum FactorDefinition<'a> {
    Expr {
        // 由 qsuite_factor::compile_expr 产出的不可伪造凭证（内含校验时的 expr_toml）
        checked: &'a CheckedFactor,
        parents: &'a [FactorId],        // 同市场父因子 ID（自动去重）
    },
    StandaloneGru {
        spec_hash: &'a str,             // 唯一内容指纹（写入 factors.expr_hash）
        spec: &'a StandaloneGruSpec,    // 纯行情 GRU 规格（无 factor_set_id）
        model_blob_sha256: &'a BlobSha256, // 事务外已通过 put_blob 落盘的权重 CAS SHA-256
    },
}

pub enum FactorCreateOrigin<'a> {
    /// 人工新建单因子：与靶场完全解耦，默认 watermark = None；如需防穿越可显式传入截止日期
    Manual { watermark: Option<TradeDate> },
    /// 自动挖掘产出（LLM / GP / 靶场纯行情 GRU）：强制绑定活跃靶场
    Mined {
        source: MinedFactorSource,      // Llm | Gp | Gru
        source_model: Option<&'a str>,
        arena_id: MiningArenaId,        // 必选：须存在、status='active'、market 一致
    },
}

pub enum DuplicatePolicy {
    RejectExisting, // 命中 Exact / OrientedAlgebraic 返回 DuplicateFactor
    ReuseOriented,  // 命中 Exact / OrientedAlgebraic 返回 ReusedExisting
}

pub enum CreateFactorOutcome {
    Created { factor: FactorRecord },
    ReusedExisting {
        factor: FactorRecord,
        matched_by: ExprEquivalence,    // 仅 Exact | OrientedAlgebraic（StandaloneGru 固定为 Exact）
    },
}
// 典型错误：
// • InvalidInput：市场/来源/载荷组合非法、靶场非 active、name 非法或重名、parents 越界/跨市场，
//                 或在早年靶场引用 discovery_end_date > arena.end_date 的父因子
// • DuplicateFactor { existing_id, equivalence }：on_duplicate = RejectExisting 且命中已有有向资产
//
// 行为不变量（全部单点闭合在 crate 内部 pub(crate) store/register.rs）：
// 1. 仅按有向资产身份查重（Exact / OrientedAlgebraic）；-F 永不静默复用为 F；
// 2. 命中 ReusedExisting 时不修改原资产定义/元数据/父因子，仅幂等补齐缺失的 factor_expr_analysis；
//    水印回调（方案 B，无 bool 开关）：仅 origin = Mined 且原 discovery_end_date IS NOT NULL 时
//    按 MIN(existing, arena.end_date) 改早（未打标 manual 的 NULL 保持 NULL，已显式打标的非空水印随独立重挖同口径收紧）；
//    origin = Manual 及改状态路径绝不改早已有非空水印；
// 3. Created 时单事务原子写入 factors + factor_parents + factor_expr_analysis（Expr）
//    或 factors(kind='gru', expr_toml=NULL) + factor_gru_specs(factor_set_id=NULL)（StandaloneGru）；
// 4. 初始 discovery_end_date 含父血缘传播（设 w_parent = max(parent.discovery_end_date)）：
//    Manual { watermark } 写入 max(watermark, w_parent)（两者皆 None 时为 NULL）；
//    Mined { arena_id, .. } 拒绝 w_parent > arena.end_date，并写入 max(arena.end_date, w_parent)；
// 5. 纯字典写口：不写 mining_arena_factors，不锁定靶场，零磁盘 CAS I/O。

// 2) 仅允许修改人类可读元数据（公式定义与内容哈希永久不可变）
update_factor_meta_in(tx: &Transaction<'_>, id: FactorId, patch: FactorMetaPatch)
    -> Result<FactorRecord>;

// 3) 全局轻量候选公式池（expr_candidates，与 factors 主表物理隔离）：
// • 接收已编译通过的 &CheckedFactor，按 (market, oriented_canonical_hash) 幂等去重，记录 generated_end_date；
// • 绝不写入 factors 主表；后续 create_factor_in 晋升等价公式时单事务回填 expr_candidates.promoted_factor_id
save_expr_candidate_in(tx: &Transaction<'_>, cmd: SaveExprCandidateCmd<'_>)
    -> Result<ExprCandidateId>;

// 游标分页读取未晋升候选（供新靶场零 Token 复测，硬执行 generated_end_date <= max_generated_end 防火墙）
list_unpromoted_candidates(
    market: MarketDomain,
    max_generated_end: Option<TradeDate>,
    cursor: Option<ExprCandidateId>,
    limit: usize,
) -> Result<Page<ExprCandidateRecord>>;
```

#### 3. 挖掘靶场门面：`MiningArenaService`（`svc.arenas()`）

```rust
// ---- 生命周期 ----
create(cmd: CreateMiningArenaCmd) -> Result<MiningArenaRecord>; // 强制 start_date <= end_date
resolve(target: &str) -> Result<MiningArenaRecord>;
get(id: MiningArenaId) -> Result<MiningArenaDetail>;
list(query: &MiningArenaQuery) -> Result<Vec<MiningArenaSummary>>;
update_in(tx: &Transaction<'_>, id: MiningArenaId, patch: UpdateArenaPatch)
    -> Result<MiningArenaRecord>;
update_status_in(tx: &Transaction<'_>, id: MiningArenaId, status: MiningArenaStatus)
    -> Result<MiningArenaRecord>;

// ---- 挖掘上下文读取（统一防穿越与有界分页/流式透传）----
// 批量静态防重预检（与 candidates 一一对应，仅查自有 mining_arena_factors + mining_arena_rejections，不偷读 mining_attempts）：
// ignore_sign 由挖掘任务的 auto_flip_sign 传入：为 true 时改查无向 canonical_hash 跳过反号试错
// ArenaCandidateMatch::{
//     InArena { factor_id: FactorId, status: MiningArenaFactorStatus },
//     Rejected { candidate_id: ExprCandidateId, reason: ArenaRejectReason },
// }
check_candidates(
    arena_id: MiningArenaId,
    candidates: &[&CheckedFactor],
    ignore_sign: bool,
) -> Result<Vec<Option<ArenaCandidateMatch>>>;

// 分页读取靶场内因子（limit 强制有界，支持按 status / kind 过滤与 fitness / ir / id 排序）；
// 同时服务 Web/CLI 列表与 GP 按需拉取 Top-N 初始样本，杜绝一次性无界返回数万条完整记录
list_factors(arena_id: MiningArenaId, query: &ArenaFactorQuery)
    -> Result<Page<ArenaFactorItem>>;

// 分页读取靶场内已 accepted 因子的压缩指纹元数据（供 Gate 2 相关性粗筛流式透传，控制面零解压）；
// kind 为 None 时返回全部类型，Some(Expr) 仅返回公式因子；
// FingerprintConfigHash（#[serde(transparent)] Newtype，归 qsuite-factor-types）封装“口径 + 行情快照”坐标对齐哈希
list_accepted_fingerprints(
    arena_id: MiningArenaId,
    kind: Option<FactorKind>,
    fp_config_hash: &FingerprintConfigHash,
    cursor: Option<FactorId>,
    limit: usize,
) -> Result<Page<FingerprintRecord>>;

// 游标分页读取靶场内已试/已收录公式的纯哈希轻量投影（供 GP 等算法启动内存防重，不拉取 expr_toml）
list_factor_hashes(
    arena_id: MiningArenaId,
    cursor: Option<FactorId>,
    limit: usize,
) -> Result<Page<ArenaFactorHash>>;

// 说明：LLM Prompt 动态记忆组装（avoid_list / 覆盖率 / 冲突 Hub）归 qsuite-mining；
// 靶场跨模型费用与效率对比报表（聚合 jobs / llm_models / llm_providers / gp_mining_runs）归 qsuite-jobs。

// ---- 准入裁决（严格仅限自动挖掘；彻底移除人工/外部 Agent 写入靶场名册的能力）----
// LLM 与 GP 在确定最终方向和窗口后、相关性去重前检查全局复用。
// 同向等价且精确哈希不同的候选交由 qworker 按已有因子的表达式和当前靶场口径重新评估，
// 固定已选方向，用重评结果进行质量判定、指纹比对和归档。复用时保留全局名称，原始提案单独留痕。
// 历史公式若含后来新增的内置字段同名局部变量，仅允许自动挖掘复用已存原文和精确哈希一致的资产。
// 归档事务仍要求报告的 expr_hash 与目标因子完全一致，遇到并发写入导致的错配时回滚。
// 唯一闭合入靶场接口（仅服务 LLM / GP / 靶场纯行情 GRU）：
// • save_mined_factor：内部自开单次 write_tx，供零 rusqlite 依赖的 qsuite-mining / qsuite-research 直接调用
// • save_mined_factor_in(tx, ...)：供 qsuite-jobs 跨表大事务复用
// 内部按表归属顺序编排（均为 crate 内部 pub(crate) 调用）：store/register.rs::create_factor_in -> store/eval.rs::save_eval_in (+ save_fingerprints_in) -> 写入 mining_arena_factors
save_mined_factor(cmd: SaveMinedFactorCmd<'_>) -> Result<SaveMinedFactorOutcome>;
save_mined_factor_in(tx: &Transaction<'_>, cmd: SaveMinedFactorCmd<'_>) -> Result<SaveMinedFactorOutcome>;

pub struct SaveMinedFactorCmd<'a> {
    pub arena_id: MiningArenaId,
    pub factor: CreateFactorCmd<'a>,        // 强校验 origin 必须为 FactorCreateOrigin::Mined
    pub eval: &'a EvalReportPayload,
    pub fingerprint: Option<&'a SaveFingerprintInput>, // 含 fp_config_hash、坐标/统计与已落盘 blob_sha256
    pub status: MiningArenaFactorStatus,
    pub status_note: Option<&'a str>,
}

// 唯一闭合入靶场失败记录接口（与 save_mined_factor 对称）：
// • 内部自开单次 write_tx（*_in 供跨表大事务复用），委派 crate 内部 pub(crate) store/register.rs::save_expr_candidate_in 后写 mining_arena_rejections
// • 仅收录通过编译的合法候选（LLM 全量失败候选 / GP 仅 Hall-of-Fame 淘汰精英；语法报错与 GP 中间代随机树不入库）
save_rejected_candidate(cmd: SaveArenaRejectionCmd<'_>) -> Result<ExprCandidateId>;
save_rejected_candidate_in(tx: &Transaction<'_>, cmd: SaveArenaRejectionCmd<'_>) -> Result<ExprCandidateId>;

// 分页读取靶场内失败记录（limit 强制有界，支持按 origin / reason 过滤）
list_rejections(arena_id: MiningArenaId, query: &ArenaRejectionQuery)
    -> Result<Page<ArenaRejectionItem>>;

// 仅用于切换既有靶场成员的 accepted / rejected 状态；绝不修改 factors.discovery_end_date
update_factor_status_in(
    tx: &Transaction<'_>,
    arena_id: MiningArenaId,
    factor_id: FactorId,
    status: MiningArenaFactorStatus,
    note: Option<&str>,
) -> Result<()>;
```

#### 4. 客观评测事实与指纹门面：`FactorEvalArchive`（`svc.evals()`，零靶场/水印副作用）

```rust
// 写盘复用 qsuite_storage::blobs::put_blob（必须在 write_tx 外完成并校验 SHA-256）

// [事务内纯写] 仅幂等写入 factor_evals（支持 cn_a 截面 / crypto 时序），绝不碰靶场名册或水印
save_eval_in(tx: &Transaction<'_>, factor_id: FactorId, eval: &EvalReportPayload)
    -> Result<EvalId>;

// [事务内纯写] 写入已预落盘的指纹元数据引用
save_fingerprints_in(
    tx: &Transaction<'_>,
    batch: &[(FactorId, &SaveFingerprintInput)],
) -> Result<()>;

// 纯 SQLite 只读查询（零磁盘 blobs/ I/O；读盘打包字节见 6.2 pack_wire_fingerprint）
list_factor_evals(factor_id: FactorId, query: &EvalQuery) -> Result<Vec<FactorEvalSummary>>;
get_eval_detail(eval_id: EvalId) -> Result<FactorEvalDetail>;
list_fingerprints(
    fp_config_hash: &FingerprintConfigHash,
    factor_ids: &[FactorId],
) -> Result<Vec<FingerprintRecord>>;
```

#### 5. 全局因子治理门面：`FactorCurationService`（`svc.curation()`）

```rust
// 说明：本门面中的 list_pending_curation_factors / save_curation_batch_in 供 qsuite-research
// 治理执行流水线调用；全量治理长任务的启停、暂停与取消当前仍由 qsuite-jobs 统一编排
// （将通用长任务调度引擎下沉为底层库属于后续独立专项，本轮不改动调度层架构）。
// 治理规则（保守、纯 X、有向，按 (market, asset_scope) 可配置闭合锚窗，如：
//   cn_a/stock: 2021-01-04..2024-12-31, cn_a/etf: 2021-01-04..2024-12-31, crypto: 2022-01-01..2024-12-31）
// 严禁使用滑动窗口，确保增量指纹坐标稳定；前置输入字段覆盖率 < 10% 豁免（直接 keep，不写锚窗指纹）。
// • 保留（极高把握过滤）：
//   - mixed_invalid（同时在编译/入库侧硬拦截）
//   - dup_algebraic（收紧为有向 oriented_canonical_hash 等价）
//   - low_coverage（覆盖率 < 5% 或有效交易日极少，受输入字段覆盖率 < 10% 豁免保护）
//   - degenerate_ties（> 98% 近常数/平值，受输入字段覆盖率 < 10% 豁免保护）
//   - dup_near_identical（收紧为有向 corr >= 0.98）
//   - manual_override（force_keep / force_skip 人工覆盖）
// • 移除：dup_rank_wrapper、untradable_flicker、empirical_deadwood（含 evidence_* / anchor_max_abs_ic）、dup_dense_param
// • 仅作画像观测保留：coverage_ratio、max_tie_ratio、rank_autocorr_1d

get_curation_stats(market: MarketDomain) -> Result<CurationStats>;
list_pending_curation_factors(
    market: MarketDomain,
    cursor: Option<FactorId>,
    limit: usize,
) -> Result<Page<CurationInputFactor>>;
save_curation_batch_in(
    tx: &Transaction<'_>,
    market: MarketDomain,
    run_id: i64,
    verdicts: &[CurationVerdictEntry],
    fingerprints: &[(FactorId, &SaveFingerprintInput)],
) -> Result<()>;
update_curation_override_in(
    tx: &Transaction<'_>,
    factor_id: FactorId,
    override_val: Option<CurationManualOverride>,
) -> Result<()>;
get_factor_curation(factor_id: FactorId) -> Result<Option<FactorCurationRecord>>;
```

#### 6. 下游消费导出端口：`FactorSyncPort` 与因子源打包（`svc.sync_export()` + 协议层）

```rust
// ---- 6.1 面向 Study 筛选段的单向同步端口 ----
// 内部闭合执行：市场域隔离 + 排除 source='combine' 私有模型 +
// discovery_end_date <= cutoff_end_date 发现防火墙 + 代表集过滤（已移除 empirical_deadwood 与死水豁免）
list_syncable_factors(criteria: &StudySyncCriteria) -> Result<SyncCandidateBatch>;
// SyncCandidateBatch { candidates: Vec<SyncableFactor>, firewall_blocked_count: usize }

// ---- 6.2 面向所有算力消费者（回测 / 因子分导出 / 相关性矩阵 / GRU 去重）的因子源加载与打包 ----
// 第 1 步 [纯 SQLite 短读，归 qsuite-factor-service]：
// 统一查 factors + factor_combine_specs / factor_gru_specs，返回领域规格与 model_blob_sha256 指针
get_factor_source_spec(id: FactorId) -> Result<FactorSourceSpec>;
list_factor_source_specs(ids: &[FactorId]) -> Result<Vec<FactorSourceSpec>>;

// 第 2 步 [事务外磁盘 CAS 打包，归协议装配层（qsuite-worker-proto 公共模块）]：
// 读 blobs/、校验 SHA-256、去重挂载到帧尾二进制附件，产出全仓统一的 WireFactorSource
// （由 WireBacktestFactorSource 正名，取代 backtests / factor_score_exports / factor_corr / gru 4 处手抄）
pack_wire_factor_source(
    spec: FactorSourceSpec,
    blobs_dir: &Path,
    attachments: &mut BlobAttachmentBuilder,
) -> Result<WireFactorSource>;

// 对称地，读 blobs/ 原始压缩指纹字节并挂载帧尾附件（控制面零解压、必须在 SQLite 事务外执行），
// 替代现有藏在 load_raw_fingerprint_rows 里的隐式磁盘 I/O
pack_wire_fingerprint(
    record: &FingerprintRecord,
    blobs_dir: &Path,
    attachments: &mut BlobAttachmentBuilder,
) -> Result<WireFingerprint>;
```

---

### 3.3 Workspace 落地形态（零额外服务拆分，按轻量句柄收口）

在现有 Workspace 内不拆新数据库、不堆砌碎片 crate，将原 `qsuite-factor-store` 正名为 `qsuite-factor-service`，内部 `src/store/*` SQL 仓储全部降级为 `pub(crate)` 私有，对外通过轻量零成本子视图句柄将 286 个平铺方法收口为强约束领域门面，并彻底拔除遗留的 `*_in_study` 挖掘双轨与隐式默认 Study 方法：

```text
qsuite-factor         ──► FactorCompiler (CheckedFactor / classify_equivalence，保持独立供 qworker 复用)
qsuite-factor-types   ──► 纯数据契约 (FingerprintConfigHash / BlobSha256 / FactorSourceSpec / StudySyncCriteria / CreateFactorOutcome...)
qsuite-worker-proto   ──► WireFactorSource + pack_wire_factor_source + pack_wire_fingerprint
qsuite-factor-service ──► 原 qsuite-factor-store 正名；src/store/* 全部 pub(crate) 私有，
                          对外仅暴露按限界上下文切分的强约束领域门面（共享同一 SqlitePool & &Transaction）：
                          ├── svc.registry()    // FactorRegistry（全仓唯一 INSERT INTO factors）
                          ├── svc.arenas()      // MiningArenaService
                          ├── svc.evals()       // FactorEvalArchive
                          ├── svc.curation()    // FactorCurationService
                          ├── svc.sync_export() // FactorSyncPort + get_factor_source_spec
                          └── svc.studies()     // 下游 Study 独立服务（与全局库彻底分家）
```

---

## 4. 数据库 Schema 演进与存量无损回填（`v31`，`PROTOCOL_VERSION = 39`）

> 注：`origin/main` 上的 PR #154（`multifactor_rolling_pipeline`）已占用 `v30` 与 `PROTOCOL_VERSION = 38`，本轮迁移顺延至 `v31`（`schema_v31.sql`）与 `PROTOCOL_VERSION = 39`（用于 `WireFactorSource` 与可配置治理锚窗）。

### 4.1 `factors` 逻辑 DDL（`schema_v31.sql`）

```sql
CREATE TABLE factors (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    market                  TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    name                    TEXT,
    description             TEXT,
    kind                    TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm', 'linear', 'gru')),
    source                  TEXT NOT NULL CHECK (source IN ('manual', 'llm', 'gru', 'gp', 'combine')),
    source_model            TEXT,
    expr_toml               TEXT,
    expr_hash               TEXT NOT NULL,
    canonical_hash          TEXT,
    oriented_canonical_hash TEXT,
    discovery_end_date      TEXT,
    created_at              TEXT NOT NULL,
    updated_at              TEXT NOT NULL,
    CHECK (
        (kind = 'expr' AND expr_toml IS NOT NULL AND expr_toml != ''
         AND canonical_hash IS NOT NULL AND oriented_canonical_hash IS NOT NULL)
        OR
        (kind != 'expr' AND expr_toml IS NULL
         AND canonical_hash IS NULL AND oriented_canonical_hash IS NULL)
    ),
    UNIQUE (market, expr_hash),
    UNIQUE (market, name)
);

CREATE INDEX idx_factors_market_kind
    ON factors(market, kind, id DESC);
CREATE INDEX idx_factors_market_canonical_hash
    ON factors(market, canonical_hash) WHERE canonical_hash IS NOT NULL;
CREATE INDEX idx_factors_market_oriented_canonical_hash
    ON factors(market, oriented_canonical_hash) WHERE oriented_canonical_hash IS NOT NULL;
CREATE INDEX idx_factors_discovery_end
    ON factors(discovery_end_date) WHERE discovery_end_date IS NOT NULL;

-- 全局轻量候选公式池（与 factors 主表物理隔离，仅沉淀合法不重复但暂未晋升的公式）
CREATE TABLE expr_candidates (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    market                  TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    expr_toml               TEXT NOT NULL,
    expr_hash               TEXT NOT NULL,
    canonical_hash          TEXT NOT NULL,
    oriented_canonical_hash TEXT NOT NULL,
    source                  TEXT NOT NULL CHECK (source IN ('llm', 'gp', 'manual')),
    source_model            TEXT,
    hypothesis              TEXT,
    generated_end_date      TEXT,
    promoted_factor_id      INTEGER REFERENCES factors(id) ON DELETE SET NULL,
    created_at              TEXT NOT NULL,
    UNIQUE (market, expr_hash)
);

CREATE INDEX idx_expr_candidates_market_oriented
    ON expr_candidates(market, oriented_canonical_hash);
CREATE INDEX idx_expr_candidates_market_canonical
    ON expr_candidates(market, canonical_hash);
CREATE INDEX idx_expr_candidates_unpromoted
    ON expr_candidates(market, generated_end_date, id)
    WHERE promoted_factor_id IS NULL;

-- 靶场级失败记录（引擎无关，LLM / GP 共享防重，不依赖 mining_attempts）
CREATE TABLE mining_arena_rejections (
    arena_id     INTEGER NOT NULL REFERENCES mining_arenas(id) ON DELETE CASCADE,
    candidate_id INTEGER NOT NULL REFERENCES expr_candidates(id) ON DELETE CASCADE,
    origin       TEXT NOT NULL CHECK (origin IN ('llm', 'gp')),
    reason       TEXT NOT NULL CHECK (reason IN ('pathological', 'deadwood', 'quality_failed', 'too_correlated')),
    summary_json TEXT NOT NULL DEFAULT '{}',
    created_at   TEXT NOT NULL,
    PRIMARY KEY (arena_id, candidate_id)
);

CREATE INDEX idx_mining_arena_rejections_candidate
    ON mining_arena_rejections(candidate_id);

-- 全局离线治理（收敛为保守纯 X 有向过滤，移除 empirical_deadwood / evidence_* / anchor_max_abs_ic）
CREATE TABLE factor_curations (
    factor_id               INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
    curation_version        INTEGER NOT NULL,
    verdict                 TEXT NOT NULL CHECK (verdict IN (
        'keep', 'mixed_invalid', 'dup_algebraic', 'low_coverage', 'degenerate_ties', 'dup_near_identical'
    )),
    manual_override         TEXT CHECK (manual_override IN ('force_keep', 'force_skip')),
    canonical_hash          TEXT NOT NULL,
    oriented_canonical_hash TEXT NOT NULL,
    canonical_factor_id     INTEGER REFERENCES factors(id),
    canonical_corr          REAL,
    asset_scope             TEXT NOT NULL CHECK (asset_scope IN ('universal','stock_only','etf_only','mixed_invalid')),
    field_groups            TEXT NOT NULL DEFAULT '',
    has_outer_ind_neut      INTEGER NOT NULL DEFAULT 0 CHECK (has_outer_ind_neut IN (0,1)),
    has_standard_windows    INTEGER NOT NULL DEFAULT 1 CHECK (has_standard_windows IN (0,1)),
    ast_nodes               INTEGER NOT NULL,
    ast_depth               INTEGER NOT NULL,
    warmup_days             INTEGER NOT NULL,
    fp_config_hash          TEXT,
    coverage_ratio          REAL,
    max_tie_ratio           REAL,
    rank_autocorr_1d        REAL, -- 仅作画像观测保留，不参与 verdict 剔除
    curated_at              TEXT NOT NULL,
    CHECK (
        (verdict = 'keep' AND canonical_factor_id = factor_id)
        OR (verdict LIKE 'dup_%' AND canonical_factor_id IS NOT NULL AND canonical_factor_id != factor_id)
        OR (verdict != 'keep' AND verdict NOT LIKE 'dup_%' AND canonical_factor_id IS NULL)
    )
);

CREATE INDEX idx_factor_curations_seed ON factor_curations(verdict, asset_scope);
CREATE INDEX idx_factor_curations_oriented_h ON factor_curations(oriented_canonical_hash);
CREATE INDEX idx_factor_curations_canon_h ON factor_curations(canonical_hash);
CREATE INDEX idx_factor_curations_canonical ON factor_curations(canonical_factor_id) WHERE canonical_factor_id IS NOT NULL;

CREATE TABLE factor_curation_runs (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    market             TEXT NOT NULL CHECK (market IN ('cn_a', 'crypto')),
    mode               TEXT NOT NULL CHECK (mode IN ('incremental','full_rebuild')),
    status             TEXT NOT NULL DEFAULT 'completed' CHECK (status IN ('running','completed','failed')),
    curation_version   INTEGER NOT NULL,
    anchor_config_json TEXT NOT NULL, -- 按 (market, asset_scope) 记录本次使用的闭合锚窗与 fp_config_hash
    scanned_from_id    INTEGER NOT NULL,
    scanned_to_id      INTEGER NOT NULL,
    scanned_count      INTEGER NOT NULL,
    kept_count         INTEGER NOT NULL,
    dup_count          INTEGER NOT NULL,
    low_quality_count  INTEGER NOT NULL,
    elapsed_ms         INTEGER NOT NULL,
    detail_json        TEXT NOT NULL,
    error_message      TEXT,
    started_at         TEXT NOT NULL,
    finished_at        TEXT
);
```

### 4.2 存量无损迁移回填步骤

1. 将 `kind IN ('lgbm', 'linear')` 及 `kind = 'gru' AND EXISTS (SELECT 1 FROM factor_gru_specs g WHERE g.factor_id = factors.id AND g.factor_set_id IS NOT NULL)` 的记录 `source` 从 `'manual'` 回填为 `'combine'`；
2. 将 `kind != 'expr'` 的 `expr_toml = ''` 归一为 `NULL`；
3. 对存量 `kind = 'expr'` 记录通过 `qsuite-factor` 一次性计算回填 `oriented_canonical_hash` 及缺失的 `factor_expr_analysis` 行；
4. 移除 `factors.is_composite` 列并清理全链路消费者（`CreateFactorCmd`、HTTP/CLI `--composite` 与 `--include-composites`、Web `types.ts`、`factor_sets.rs` 仅按 `f.kind = 'expr'` 过滤）；对已持久化在历史 `FactorSetFilterSpec` JSON 中的 `include_composites` 字段，反序列化侧保持宽容忽略以保障存量记录无损可读；
5. 移除生产路径中的 `create_factor_in_study*` 及 `POST /api/factors` 课题直建单因子分支，测试夹具迁移至标准全局注册 + 课题同步/挂载链路；
6. **全链路无损正名 `mining_ranges` → `mining_arenas` 并收紧靶场封闭约束**：
   - SQLite 表与列：`mining_ranges` → `mining_arenas`，`mining_range_factors`（`range_id`）→ `mining_arena_factors`（`arena_id`）并重建关联触发器；`jobs`、`mining_runs`、`gru_mining_runs`、`gp_mining_runs`、`factor_eval_tasks` 中的外键列 `mining_range_id` → `mining_arena_id`（同步重建索引与视图）；
   - 收紧 `mining_arena_factors.origin` 约束为 `CHECK (origin IN ('llm', 'gp', 'gru'))`：迁移期间移除存量 `origin = 'manual'` 的靶场名册行（保留其 `factors` 主表与 `factor_evals` 评测记录零丢失）；
   - 跨层契约同步更新：HTTP `/api/mining-arenas`、远程 CLI `qsuite mining-arena`（`--arena`）、Web 前端 `types.ts`/页面文案、`scripts/check-invariants.py`；同步移除单因子评测接口中的 `register_in_range` / CLI `--register`。
7. **重建 `factor_curations` 与 `factor_curation_runs` 并切换至保守纯 `X` 治理**：
   - 重建 `factor_curations` 收窄 `verdict` `CHECK` 约束为 `('keep', 'mixed_invalid', 'dup_algebraic', 'low_coverage', 'degenerate_ties', 'dup_near_identical')`，新增 `oriented_canonical_hash` 列，移除 `evidence_start_date`、`evidence_end_date`、`anchor_max_abs_ic`（保留 `coverage_ratio`、`max_tie_ratio`、`rank_autocorr_1d`）；重建 `factor_curation_runs` 补充 `market` 与 `anchor_config_json`（替换硬编码 `stock_anchor_range` / `etf_anchor_range`）；
   - 无损保留全部存量 `manual_override`（`force_keep` / `force_skip`），并将原命中已移除判定（`dup_rank_wrapper` / `untradable_flicker` / `empirical_deadwood` / `dup_dense_param`）的行先暂存为 `keep`（或随版本号过期自动重跑）；
   - 递增 `CURATION_VERSION`，确保所有存量公式因子（包括此前被无向折叠或误跨市场治理的记录）在新规则与可配置闭合锚窗下自动全量重算；同步移除 `SYNC_FILTER` 与 `factor_sets.rs` 中的 `empirical_deadwood` / `evidence_end_date` 豁免分支。
8. **Crate 正名与 `pub(crate)` 封装收口（`qsuite-factor-store` → `qsuite-factor-service`）**：
   - 目录与包名迁移：`crates/qsuite-factor-store` → `crates/qsuite-factor-service`，主句柄结构体 `FactorStore` → `FactorService`；
   - 可见性收紧：将内部 `src/store/*` 模块与全部裸 SQL 表读写方法降级为 `pub(crate)`，对外仅导出 6 组强约束领域门面；
   - 跨仓联动更新：Workspace `Cargo.toml`、全部上层依赖（`qsuite-research`、`qsuite-mining`、`qsuite-jobs`、`bins/qsuited` 及 `qsuite-backtest-store` `dev-dependencies`）、`scripts/check-invariants.py` 的 `QWORKER_FORBIDDEN_DEPS` 与相关文档/脚本。

---

## 5. `discovery_end_date` 内部防洗白约束

1. **移除人工进靶场通道，禁止回溯评测与改状态回调水印**：
   - 本轮彻底移除人工/外部 Agent 将因子写入 `mining_arena_factors` 的入口，从源头杜绝“晚年因子回溯登记入早年靶场洗白水印”；
   - `save_eval_in` 只写 `factor_evals`，不触碰靶场名册或水印；
   - `update_factor_status_in` 严禁修改 `factors.discovery_end_date`。
2. **种子入口校验、父子血缘单调传播与复用回调策略（方案 B）**：
   - 显式 ID 批量读取（如 GP 初始种子、LLM 参考因子）统一调用 `FactorRegistry::list_factors_by_ids(market, ids, Some(arena.end_date))`，硬校验 `discovery_end_date IS NULL OR discovery_end_date <= arena.end_date`；靶场本身准入时已强制拦截晚年因子，因此 `svc.arenas().list_factors` 默认满足靶场时间边界；
   - `create_factor_in` 对带 `parents` 衍生的新因子强制传播 `w_parent = max(parent.discovery_end_date)`：`Manual { watermark }` 写入 `max(watermark, w_parent)`（防止基于晚年挖掘因子复制微调洗成 `NULL`）；`Mined { arena_id, .. }` 拒绝 `w_parent > arena.end_date` 并写入：
     $$\text{discovery\_end\_date} = \max\Big(\text{arena.end\_date},\ \max_{p \in \text{parents}} p.\text{discovery\_end\_date}\Big)$$
   - `ReusedExisting` 命中已有非空水印时：**仅 `origin = Mined` 独立自动挖掘复用允许按 `MIN(existing, arena.end_date)` 改早**（因靶场种子与排斥圈已受 `<= arena.end_date` 硬约束；未打标 `manual` 的 `NULL` 保持 `NULL`，已显式打标的非空 `manual` 水印与自动挖掘因子同口径收紧）；所有 `Manual` 与改状态路径一律禁止改早已有水印。
   - 显式传 `watermark` 打标的 `manual` 因子与自动挖掘因子遵循完全一致的水印防火墙与禁止洗白规则。
3. **`expr_candidates` 跨靶场复测时间防火墙**：
   - 零 Token 拉取未晋升候选去目标靶场 `arena_target` 复测时，强制要求 `generated_end_date IS NULL OR generated_end_date <= arena_target.end_date`，严禁将晚年 LLM 反馈生成出的候选倒流进早年靶场；
   - 候选在目标靶场晋升入 `factors` 主表时，初始 `discovery_end_date` 下界满足 $\ge \max(\text{arena\_target.end\_date}, \text{generated\_end\_date})$。

---

## 6. 防绕过调用与防裸写 SQL 三层工程门禁

1. **编译期可见性封锁（`pub(crate)`）**：
   - `qsuite-factor-service`（原 `qsuite-factor-store`）内所有底层 SQL 仓储模块（`src/store/*`）及原始表读写原语均为 `pub(crate)`；上层 `qsuite-research`、`qsuite-mining`、`qsuite-jobs`、`bins/qsuited` 在编译期无法绕开领域门面直调 Store。
2. **编译期依赖封锁（`Cargo.toml` + `check_forbidden_deps`）**：
   - 将 `crates/qsuite-research/src/gp.rs` 中的裸 SQL 与 `crates/qsuite-mining/src/orchestrator.rs` 中的事务辅助调用收口至 `qsuite-factor-service` 的闭合领域门面；
   - 从 `qsuite-research` 与 `qsuite-mining` 的正式 `[dependencies]` 移除 `rusqlite`；
   - 在 `scripts/check-invariants.py` 的 `check_forbidden_deps` 中禁止 `qsuite-factor`、`qsuite-eval`、`qsuite-combine`、`qsuite-gru`、`qsuite-gp`、`qsuite-research`、`qsuite-mining` 依赖 `rusqlite` 或 `libsqlite3-sys`，并同步将 `QWORKER_FORBIDDEN_DEPS` 中的 `qsuite-factor-store` 更新为 `qsuite-factor-service`。
3. **静态表级写口所有权守卫（`scripts/check-invariants.py` 新增 `check_sql_table_write_owners`）**：
   - 随 `.githooks/pre-commit`、`./scripts/qa-check.sh static` 与 CI 必选检查自动运行；
   - 扫描全仓非测试、非 `schema*.sql` / `migrate_*.rs` / `upgrade_*.rs` 的 `.rs` 源码中针对受管表的 DML 语句：
     - **跨 crate 隔离**：`qsuite-jobs` 与 `bins/qsuited` 严禁直写 `qsuite-factor-service` 及 `qsuite-backtest-store` 所属表（跨库单事务必须经 `*_in(tx, ...)` 调用）；
     - **核心表唯一写口**：`INSERT INTO factors`（及 `REPLACE INTO factors`）与 `INSERT INTO expr_candidates` 全仓仅允许出现在 `crates/qsuite-factor-service/src/store/register.rs` 单文件内；`INSERT INTO mining_arena_rejections` 仅允许出现在 `crates/qsuite-factor-service/src/store/mining_arenas.rs`；新增未授权写点或陈旧白名单条目均直接报错阻断提交。
