# 研究课题「样本外验收（`holdout_audit`）」技术设计

本文档定义 QSuite 研究课题末段**样本外验收（`PhaseKind::HoldoutAudit`）**的工程架构，涵盖零调优状态机边界、SQLite Schema 演进（`backtest` v10）、核心架构取舍依据（Design Rationale）、跨段净值拼接与衰减指标形式化定义、控制面原子事务与 HTTP API 契约、远程 `qsuite` CLI 命令契约及 Web 控制台实现规范。

关联基线设计见 [研究课题与多样本段工作流设计](study-workflow.md)、[全局因子挖掘与课题解耦设计](global-factor-mining.md)、[回测引擎设计](backtest.md) 及用户指南 [样本外定版验收操作手册](../guides/study-holdout-audit.md)。

---

## 1. 背景问题与职责边界

1. **Web 控制台验收界面缺失**：`StudyWorkspaceView` 在 `holdout_audit` 阶段此前仅提供占位提示，推进至样本外留出段的课题无法在 Web 端查看信号跨段衰减或发起定版回测验收。
2. **策略回测在样本外阶段未收口调参自由度**：
   - 控制面回测窗口校验此前仅判断 `study.current_segment_seq < bt_seq`，导致推进至 `holdout_audit` 后仍允许自由提交任意策略构建版本、改绑因子槽位、修改策略参数/滑点或截取子时间窗，违背 `holdout_audit`「调优自由度严格为 0」的不变量；
   - `DELETE /api/studies/{target}/backtests/{run_id}` 若在 `holdout_audit` 开放，将允许「批量重放后删除失败记录」的选择性幸存者汇报偏差（Selective Reporting Leakage）；
   - `backtest_runs` 缺少指向上游定版回测的显式血缘外键 `source_run_id`，无法建立确定性的 `1:1`（验证段回测 $\leftrightarrow$ 样本外重放回测）配对查询。
3. **跨样本段自动补评与按需补齐链路不完整**：
   - `enqueue_segment_eval_in` 此前仅筛选 `f.kind = 'lgbm'`，遗漏了课题合成阶段已采纳的 `gru` 组合模型（`f.kind = 'gru' AND g.factor_set_id IS NOT NULL`）；
   - 已采纳单因子（`expr` 公式因子与纯行情 `gru` 因子）缺少零参数覆盖的样本外批量补齐入口；
   - `GET /api/factors` 缺少在 SQLite 层精确区分「课题组合模型」与「单因子」的过滤谓词；
   - `StudyDetail` 在末段点击「完成课题」时缺少非阻断式完整性风险提示（`complete_warnings`）。

---

## 2. 分层架构与零调优状态机

### 2.1 分层架构图

```mermaid
flowchart TB
    subgraph ClientLayer["客户端层 (Web 控制台 & bins/qsuite 远程 CLI)"]
        WebSignal["StudySignalAuditView (信号验收)"]
        WebBt["StudyBacktestAuditView (策略验收 + 宽抽屉拼接净值)"]
        CliCmd["qsuite study holdout-eval / qsuite backtest replay"]
    end

    subgraph ControlPlane["qsuited 控制面 (bins/qsuited + crates/qsuite-jobs)"]
        Auth["RBAC 鉴权 (auth.rs: research / admin)"]
        EvalMgr["Holdout 信号补评编排 (segment_eval + 锁定配置 factor_eval)"]
        ReplayMgr["Holdout 零调优回测重放编排 (克隆上游锁定请求 + 全段窗口对齐)"]
    end

    subgraph StorageLayer["单池 SQLite 持久化层 (SqlitePool IMMEDIATE 短事务)"]
        FactorDB["qsuite-factor-store: studies / study_factors / study_segment_evals"]
        BtDB["qsuite-backtest-store (v10): backtest_tasks & backtest_runs (source_run_id)"]
        TaskDB["qsuite-storage: tasks 全局生命周期与等待原因投影"]
    end

    subgraph ComputePlane["qworker 无状态算力面 (crates/qsuite-worker-proto)"]
        EvalKernel["EvalLgbm / EvalGru / EvalFactor 算子"]
        BtKernel["RunBacktest / RunCryptoBacktest 定点账本撮合"]
    end

    WebSignal --> Auth
    WebBt --> Auth
    CliCmd --> Auth
    Auth --> EvalMgr
    Auth --> ReplayMgr
    EvalMgr --> FactorDB
    EvalMgr --> TaskDB
    ReplayMgr --> BtDB
    ReplayMgr --> FactorDB
    ReplayMgr --> TaskDB
    EvalMgr --> EvalKernel
    ReplayMgr --> BtKernel
```

### 2.2 研究环节冻结与样本外验收状态机

设课题启用了策略回测环节 $s_{\text{bt}} = \text{segment\_seq}(\text{strategy\_backtest})$ 与样本外验收环节 $s_{\text{oos}} = \text{segment\_seq}(\text{holdout\_audit}) = N$（严格满足 $s_{\text{bt}} < s_{\text{oos}}$）：

```mermaid
stateDiagram-v2
    [*] --> UpstreamActive: current_segment_seq == s_bt
    UpstreamActive --> HoldoutActive: POST /api/studies/{target}/advance (仅 Admin)
    HoldoutActive --> StudyCompleted: PUT /api/studies/{target} status=completed
    UpstreamActive --> StudyVoided: PUT /api/studies/{target} status=voided
    HoldoutActive --> StudyVoided: PUT /api/studies/{target} status=voided

    state UpstreamActive {
        [*] --> FreeTuning
        FreeTuning: 允许自由提交/参数网格回测 (POST /backtest-tasks)
        FreeTuning: 允许删除当前段试错回测记录 (DELETE /backtests/{id})
    }

    state HoldoutActive {
        [*] --> ZeroTuningAudit
        ZeroTuningAudit: 冻结自由提交回测与参数网格 (POST /backtest-tasks 返回 409)
        ZeroTuningAudit: 禁止删除任何回测归档记录 (防样本外幸存者挑选)
        ZeroTuningAudit: 自动入队已采纳 LGBM + 合成 GRU 样本外评测
        ZeroTuningAudit: 允许一键补齐缺失已采纳信号评测 (锁定上游参数与口径)
        ZeroTuningAudit: 允许勾选 s_bt 已完成回测按 source_run_id 1比1 冷启动重放
    }
```

### 2.3 关键架构取舍与设计依据（Design Rationale）

1. **为何在 `backtest_tasks` 与 `backtest_runs` 直接扩列 `source_run_id`（自引用外键），而非新建独立关联表或按配置 JSON 哈希隐式配对？**
   - **复用主表主键与全套账本生态（`PK = backtest_runs.id`）**：样本外重放产出的本质是一条标准真实账本回测记录，直接复用 `backtest_equity`、`backtest_trades`、`backtest_archives` 及既有交易明细分页、CSV 归档导出与抽屉查询链路，避免双表双 ID 间接映射。
   - **消除隐式哈希碰撞与语义歧义**：同一上游样本段内，研究者可能以相同参数跑过不同子区间或不同命名实验；显式记录 `source_run_id REFERENCES backtest_runs(id)` 提供精确的 `1:1` 溯源血缘，并通过部分唯一索引 `UNIQUE(study_id, segment_seq, source_run_id) WHERE source_run_id IS NOT NULL` 在数据库层根除重复重放。
2. **为何推进至 `holdout_audit` 后必须同时冻结 `POST /backtest-tasks` 自由提交与 `DELETE /backtests/{id}` 删除接口？**
   - 若仅在前端隐藏自由回测表单而保留后端自由传参接口，API 或 CLI 调用仍可在看到样本外回撤后微调 `top_k`、换手上限或截取有利子区间；
   - 若允许删除 `holdout_audit` 段的回测归档，研究者可将上游多组候选全部重放后删掉表现不佳的记录，造成隐蔽的多重检验幸存者偏差。因此进入 `holdout_audit` 后，已完成重放记录永久留痕（运行中任务仍支持因算力故障取消并重新提交同一 `source_run_id`）。
3. **为何采用「留出段独立冷启动账本 + 查询/视图层收益率链式拼接」而非跨段单账本热启动？**
   - **隔离资金复利膨胀对成交量约束的失真**：长周期复利滚入留出段会使账本净资产膨胀数倍，触发 `max_volume_ratio` 与冲击成本上限，导致样本外容量表现与真实上线初始资金规模脱节；
   - **保持单段 `PeriodMetrics` 统计纯粹性**：独立冷启动账本下，`backtest_runs.metrics_json`、`yearly` 年度拆解与 `backtest_trades` 纯粹反映留出段 `[holdout.start_date, holdout.end_date]` 的真实交易表现；跨段连续视觉走势通过精确日净值比链式拼接无损呈现。
4. **为何 `advance_study` 自动入队全部已采纳组合模型（`LGBM` + 课题合成 `GRU`），而单因子采用按需一键批量补齐？**
   - 课题内 `accepted` 组合模型通常仅 $1 \sim 5$ 个，推进瞬间自动触发 `segment_eval` 耗时极短；而前序筛选阶段可能采纳了上百个基础公式因子，推进时无条件全量下发会瞬间挤占集群槽位阻塞策略回测重放。提供显式无参接口 `POST /api/studies/{target}/holdout-evals` 按需一键补齐，兼顾零调优安全性与调度响应速度。

---

## 3. 核心指标与跨段拼接形式化定义

### 3.1 信号跨段 `IR` 保持率（Retention Ratio）

设已采纳信号 $f$ 在其定版参考样本段（对组合模型为 `segment_seq(factor_combine)`；对单因子为 `segment_seq(factor_screening)`，若未启用则取首个存在锚定评测的前序段）的锚定信息比率为 $\text{IR}_{\text{ref}}$，在样本外留出段 $s_{\text{oos}}$ 的锚定信息比率为 $\text{IR}_{\text{oos}}$：

$$\text{Retention}_{\text{IR}}(f) = \begin{cases} \dfrac{\text{IR}_{\text{oos}}}{\text{IR}_{\text{ref}}}, & \text{若 } \text{IR}_{\text{ref}} \neq \text{null} \land \text{IR}_{\text{oos}} \neq \text{null} \land \text{IR}_{\text{ref}} > 0 \\ \text{null} \ (\text{前端展示 } \text{—}), & \text{其他情况（含待评测或 } \text{IR}_{\text{ref}} \le 0 \text{）} \end{cases}$$

### 3.2 跨段净值与水下回撤链式拼接公式

设上游验证段回测 $U$（区间 $[t_0, t_M]$，期初现金 $C^{(U)}_0 > 0$）的日度权益序列为 $\{(t_i, E^{(U)}_i, B^{(U)}_i)\}_{i=0}^{M}$；样本外重放回测 $H$（`source_run_id = U.id`，区间 $[s_0, s_K]$ 且 $t_M < s_0$，期初现金 $C^{(H)}_0 > 0$）的日度权益序列为 $\{(s_j, E^{(H)}_j, B^{(H)}_j)\}_{j=0}^{K}$。

1. **仅样本外独立净值模式（起点 `1.0000`）**：
   $$N^{(H,\text{ind})}_j = \frac{E^{(H)}_j}{C^{(H)}_0}, \quad \widetilde{B}^{(H,\text{ind})}_j = B^{(H)}_j, \quad \text{DD}^{(H,\text{ind})}_j = \text{drawdown}^{(H)}_j \quad (0 \le j \le K)$$

2. **验证段 $\to$ 样本外连续拼接模式**：
   记 $N^{(U)}_{\text{end}} = \dfrac{E^{(U)}_M}{C^{(U)}_0}$，$B^{(U)}_{\text{end}} = B^{(U)}_M$。联合轨迹长度为 $L = (M + 1) + (K + 1)$：
   - 前序验证段（$0 \le i \le M$）：
     $$N^{(\text{stitch})}_i = \frac{E^{(U)}_i}{C^{(U)}_0}, \quad \widetilde{B}^{(\text{stitch})}_i = B^{(U)}_i$$
   - 样本外留出段（$0 \le j \le K$，映射至联合下标 $M + 1 + j$）：
     $$N^{(\text{stitch})}_{M+1+j} = N^{(U)}_{\text{end}} \cdot \frac{E^{(H)}_j}{C^{(H)}_0}, \quad \widetilde{B}^{(\text{stitch})}_{M+1+j} = B^{(U)}_{\text{end}} \cdot B^{(H)}_j$$
   - 联合轨迹全周期水下回撤（$0 \le k \le M+K+1$）：
     $$\text{DD}^{(\text{stitch})}_k = \frac{N^{(\text{stitch})}_k}{\max_{0 \le r \le k} N^{(\text{stitch})}_r} - 1 \le 0$$

---

## 4. 数据库存储演进与查询层契约

### 4.1 `backtest` 命名空间 Migration `v10: holdout_replay_lineage`

```sql
-- crates/qsuite-backtest-store/src/schema_v10.sql
ALTER TABLE backtest_tasks
    ADD COLUMN source_run_id INTEGER REFERENCES backtest_runs(id);

CREATE INDEX idx_backtest_tasks_source_run
    ON backtest_tasks(study_id, segment_seq, source_run_id)
    WHERE source_run_id IS NOT NULL;

ALTER TABLE backtest_runs
    ADD COLUMN source_run_id INTEGER REFERENCES backtest_runs(id);

CREATE UNIQUE INDEX idx_backtest_runs_unique_source
    ON backtest_runs(study_id, segment_seq, source_run_id)
    WHERE source_run_id IS NOT NULL;
```

**`backtest_runs.name` 全局唯一约束冲突消解规则**：
- 若上游 `source_run.name` 为 `None`，重放任务与运行记录 `name` 保持 `None`；
- 若上游 `source_run.name` 为 `Some(base)`，在 `write_tx` 内检查 `backtest_runs` 与活跃 `backtest_tasks` 是否已占用 `"{base} [样本外]"`；未占用则取 `"{base} [样本外]"`，否则回退为确定性唯一名 `"{base} [样本外 #{study_id}-{segment_seq}-src{source_run_id}]"`。

### 4.2 `factor` 命名空间查询扩展（保持 `CURRENT_DB_VERSION = 26`）

1. **`enqueue_segment_eval_in` 统一覆盖 `LGBM`、`Linear` 与课题合成 `GRU`**：
   同时选取 `f.kind IN ('lgbm', 'linear')` 与 `f.kind = 'gru' AND EXISTS (SELECT 1 FROM factor_gru_specs g WHERE g.factor_id = f.id AND g.factor_set_id IS NOT NULL)` 的 `accepted` 模型入队 `study_segment_eval_tasks`。
2. **`GET /api/factors` 新增可选 `signal_role` 过滤参数（`models` | `factors`）**：
   - `models`：`f.kind IN ('lgbm', 'linear') OR (f.kind = 'gru' AND EXISTS (SELECT 1 FROM factor_gru_specs g WHERE g.factor_id = f.id AND g.factor_set_id IS NOT NULL))`；
   - `factors`：`f.kind = 'expr' OR (f.kind = 'gru' AND NOT EXISTS (SELECT 1 FROM factor_gru_specs g WHERE g.factor_id = f.id AND g.factor_set_id IS NOT NULL))`。
3. **`StudyDetail` 补充 `complete_warnings` 与 `holdout_eval_status`**：
   在末段 `active` 课题下输出非阻断完成提示（在途任务、未执行样本外回测、未补齐样本外信号评测）及全课题已采纳模型/单因子评测完备度计数。

---

## 5. HTTP API 与 RBAC 契约

| 方法与路径 | 用途 | 请求体 / 查询参数 | 响应结构 / 状态码 | `readonly` | `research` | `admin` |
| --- | --- | --- | --- | :---: | :---: | :---: |
| `POST /api/studies/{target}/backtest-tasks` | 常规自由回测提交 | 原 `Submission` | 仅 `current_segment_seq == segment_seq(strategy_backtest)` 允许（`202`）；`holdout_audit` 拒绝（`409`） | `403` | 允许 | 允许 |
| `DELETE /api/studies/{target}/backtests/{run_id}` | 删除试错回测记录 | 无 | `holdout_audit` 段或 `source_run_id IS NOT NULL` 拒绝（`409`） | `403` | `403` | 允许 |
| `GET /api/studies/{target}/holdout-backtest-candidates` | 分页查询上游可重放定版回测候选 | `q`, `strategy_id`, `sort`, `order`, `limit`, `offset` | `200 OK`: `HoldoutBacktestCandidatePage` | 允许 | 允许 | 允许 |
| `POST /api/studies/{target}/holdout-backtests` | 批量提交零调优样本外重放（`1..=20` 条） | `{ "source_run_ids": [186] }`（`deny_unknown_fields`） | `202 Accepted`: `{ "tasks": Vec<BacktestTaskRecord> }` | `403` | 允许 | 允许 |
| `GET /api/studies/{target}/holdout-backtests` | 分页查询 `验证段 ↔ 样本外` 1:1 配对列表 | `q`, `strategy_id`, `sort`, `order`, `limit`, `offset` | `200 OK`: `HoldoutBacktestPairPage` | 允许 | 允许 | 允许 |
| `GET /api/studies/{target}/holdout-backtests/{holdout_run_id}` | 查询单组配对详情（含两段净值序列） | 无 | `200 OK`: `HoldoutBacktestPairDetail` | 允许 | 允许 | 允许 |
| `POST /api/studies/{target}/holdout-evals` | 一键补齐缺失样本外信号评测 | `{ "signal_role": "all" \| "models" \| "factors" }`（`deny_unknown_fields`） | `202 Accepted`: `HoldoutEvalSubmitResult` | `403` | 允许 | 允许 |
