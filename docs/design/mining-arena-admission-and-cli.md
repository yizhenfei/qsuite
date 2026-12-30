# 挖掘靶场入池门槛与运维 CLI 设计

## 设计状态与变更约定

- 靶场对挖掘与导入的因子统一执行入池检查。风格约束的继承与执行见[挖掘风格准入与合成后中性化](mining-style-exposure.md)。
- **关联需求**：岭渡平台能力需求 2A/5（关联 Study #22 `sector_size` 严格水印挖掘）
- **前置姊妹设计**：
  - [global-factor-mining.md](global-factor-mining.md)（`v23` 全局挖掘靶场与 `discovery_end_date` 水印防火墙）
  - [size-neutralization.md](size-neutralization.md)（`v24` `sector_size` / `industry_size` / `market_size` 中性化）
  - [factor-library-refactor.md](factor-library-refactor.md)（`v31` `mining_arenas` 正名与方案 B 水印防洗白）
  - [gp-mining.md](gp-mining.md)（STGP 全局挖掘与 `GpFitnessConfig`）

---

## 1. 背景问题与设计目标

当前全局挖掘靶场（`mining_arenas`）在 A 股横截面（`cn_a`）下已完整支持 7 种 `NeutralizeMode`（含 `sector_size` / `industry_size` / `market_size`）及严格的闭合时间窗水印（`start_date..=end_date`），但存在两处治理缺口：

1. **靶场缺少统一的成本/换手/低频入池硬约束**：
   - `QualityGateConfig` 仅存在于单次 LLM / GP / GRU 任务配置中，靶场本身不携带准入底线；
   - 默认阈值（`max_two_sided_turnover = 1.20`、`min_margin_bps = 2.0`，且无 `rank_autocorr_1d` 下限）允许高换手噪声因子主导挖掘筛选与 Gate 2 排斥圈占用。
2. **远程 CLI 缺少管理员靶场运维入口**：
   - `bins/qsuite` 仅暴露只读 `qsuite mining-arena list | show | rejections`，管理员无法通过 CLI 脚本化创建、更新、归档靶场或查询靶场因子名册；
   - HTTP `CreateRangeBody` 缺省值（`neutralize = "industry"`, `min_list_days = 120`）与 Web 控制台（`neutralize = "sector"`, `min_list_days = 60`）及 SQLite DDL（`min_list_days DEFAULT 60`；`neutralize` 列本身无 `DEFAULT`，需由应用/HTTP 层提供默认值）不一致；
   - `TaskManager::list_tasks` 按 `mining_arena_id` 筛选时遗漏 `gp_mining_runs.mining_arena_id`。

### 设计目标与边界

- **轻量稳妥的靶场入池门槛**：在 `mining_arenas` 表新增 3 项可选标量约束（`max_two_sided_turnover`、`min_margin_bps`、`min_rank_autocorr_1d`），**零改动现有毛收益评测核 `sim.rs` 与 `eval_v4` 缓存哈希**。
- **只许收紧继承（Tighten-Only Inheritance）**：靶场约束对下属 LLM / GP / GRU 全部 3 条挖掘管线自动生效，单次任务可设置更严阈值，但严禁放宽突破靶场底线。
- **契约一致性锁定**：3 项门槛纳入靶场契约锁定集合，靶场产生首个任务或因子后与窗口/中性化一并只读，保障同靶场横向模型效率对比公平性。
- **权限边界对齐 `study create`**：补齐 `qsuite mining-arena create / update / archive / factors` 子命令；新建靶场 `POST /api/mining-arenas` 开放给 `research / admin`（对齐 `POST /api/studies`），存量靶场修改与归档 `PUT /api/mining-arenas/{target}`（含改门槛与改状态）继续严格保持 `Admin-only`；当前不支持删除靶场（无 `DELETE` 接口与 CLI `delete` 子命令）。

---

## 2. 关键架构取舍（Design Rationale）

1. **为何选用 3 项标量门槛而非改造 `sim.rs` 做逐日扣费净收益模拟？**
   - 现有 `PortfolioMetrics` 已精确产出 `two_sided_turnover` 与 `margin_bps`（毛超额 PnL / 双边成交额 × 10000），在单边费率 $c$ bps 口径下，双边成交额每 1 元对应交易摩擦恰为 $c$ bps，故设置 `min_margin_bps >= c` 数学上等价于要求单位换手净收益为正；
   - `ResearchMetrics` 已在所有 `cn_a` 完整评测中产出 `rank_autocorr_1d`，无需重复扫描行情面板或修改 `eval_v4` / `fp_v2` 缓存哈希，存量数万条 `factor_evals` 与指纹缓存 100% 保持兼容；
   - 使用 3 个显式 `REAL` 标量列而非无模式 JSON 块，便于 SQL 校验、索引拓展、`O(1)` 在线迁移与跨层强类型映射。
2. **为何对 `crypto` 靶场显式拒绝这 3 项横截面门槛？**
   - 遵循多市场“跨市场参数零静默忽略”红线：`crypto` 走时序回测与 `TimeSeriesQualityGateConfig`（已原生扣减 `arena.fee_bps` 并按 `min_net_sharpe` / `min_net_bps_per_turnover` 门控），不消费横截面 `QualityGateConfig`。在 `validate_arena_contract()` 显式返回 `InvalidInput` 可避免用户误以为横截面门槛对加密靶场生效。
3. **为何 `LowRankAutocorr` 不阻断 `window_probe`？**
   - `window_probe` 仅对结构性不可修复缺陷（`LowCoverage` / `InsufficientPeriods` / `HighExecutionFriction`）阻断探测。高频信号在较短窗口（如 `5d`）下往往出现高换手与低 `rank_autocorr_1d`，放宽窗口至 `20d` / `60d` 可自然提升自相关并降低换手，因此允许 `window_probe` 尝试修复 `LowRankAutocorr`、`HighTurnover` 与 `LowTurnoverMargin`。
4. **为何必须递增 `PROTOCOL_VERSION`（`47 -> 48`）？**
   - `EvalCandidatesBatch` 经 Worker RPC 传递 `QualityGateConfig`（带 `#[serde(deny_unknown_fields)]`），且 `CandidateEvaluation` 回传含 `QualityFailure::LowRankAutocorr` 的 `QualityVerdict`。递增协议版本可阻止旧 `qworker` 静默跳过 `min_rank_autocorr_1d` 校验或反序列化失败。

---

## 3. 数据库 Schema 演进

`factor` v45 为 `mining_arenas` 新增 `period_gates_json`。默认值 `{}` 使旧靶场继续继承原门槛。键缺失、JSON `null`、数值分别表示继承、关闭、显式指定。靶场锁定后禁止修改这五项，`crypto` 靶场不接受这些字段。Worker 协议 v56 同步传输可选门槛、月度摘要与拒绝诊断。

### 3.1 v36 交易摩擦与自相关

- 迁移文件：`crates/qsuite-factor-service/src/schema_v36.sql`（`CURRENT_DB_VERSION = 36`，`disable_foreign_keys: false`）：

```sql
-- Migration v36: mining_arena_admission_gates
ALTER TABLE mining_arenas ADD COLUMN max_two_sided_turnover REAL;
ALTER TABLE mining_arenas ADD COLUMN min_margin_bps REAL;
ALTER TABLE mining_arenas ADD COLUMN min_rank_autocorr_1d REAL;
```

- **存量兼容**：所有存量靶场 3 列默认 `NULL`，行为与升级前完全一致。
- **契约校验（`validate_arena_contract`）**：
  - `market == "cn_a"`：
    - `max_two_sided_turnover`：`None` 或有限且 $0 < v \le 2.0$；
    - `min_margin_bps`：`None` 或有限且 $v \ge 0.0$；
    - `min_rank_autocorr_1d`：`None` 或有限且 $-1.0 \le v \le 1.0$；
  - `market == "crypto"`：三者须均为 `None`，否则返回 `InvalidInput` 并列出不支持的字段名。
- **锁定边界（`update_mining_arena_in`）**：
  - 三列均采用 `Option<Option<f64>>` 三态更新语义（省略不改、`null` 清空、数值覆写）；
  - 针对 `crypto` 靶场，若请求体携带任意非空横截面门槛字段，**先于锁检查**直接返回 `400 InvalidInput` 并点名不支持的字段（遵循跨市场参数校验先于业务锁冲突原则）；
  - 针对 `cn_a` 靶场，任意一列与现有值比特位不同即判定 `contract_changed = true`；若 `is_arena_locked_in()` 为真则返回 `409 Conflict` 且原数据不变。

---

## 4. 质量门控扩展与只许收紧继承公式

### 4.1 `QualityGateConfig` 与 `QualityFailure` 扩展

- `crates/qsuite-factor-types/src/gate.rs`：`QualityGateConfig` 新增：
  ```rust
  #[serde(default, skip_serializing_if = "Option::is_none")]
  min_rank_autocorr_1d: Option<f64> = None => |v| v.is_none_or(|x| x.is_finite() && (-1.0..=1.0).contains(&x)),
  ```
- `crates/qsuite-worker-proto/src/gate.rs`：
  - `QualityFailure` 新增 `LowRankAutocorr`（JSON 序列化为 `"low_rank_autocorr"`）；
  - `evaluate_quality_gate()` 读取 `report.research.as_ref().and_then(|r| r.rank_autocorr_1d)`：
    - `cfg.min_rank_autocorr_1d` 为 `None` 时恒通过（100% 兼容历史无 `research` 快照）；
    - 为 `Some(min)` 时要求值存在、有限且 `>= min`，否则记入 `QualityFailure::LowRankAutocorr`。

### 4.2 IC 期数与自然年、月稳定性

| 字段 | 系统默认值 | 通过条件 |
| --- | --- | --- |
| `min_ic_periods` | 1d 为 200，5d 为 40 | 有效 RankIC 期数达到下限 |
| `min_positive_year_ratio` | 0.60 | 正超额自然年占比达到下限 |
| `max_single_year_pnl_share` | 0.60 | 最大正超额年份贡献占比不超过上限 |
| `min_positive_month_ratio` | 关闭 | 正超额自然月占比达到下限 |
| `max_single_month_pnl_share` | 关闭 | 最大正超额月份贡献占比不超过上限 |

期数取非负整数，四项比例均取闭区间 `[0, 1]`。按交易日期的年和月汇总每日 `excess_pnl`，不完整的首尾月也计入。正超额月占比的分母是有观测的月份总数，单月贡献的分母只累计严格为正的月度超额。无有效月份或正超额总和不为正时，已开启的月度检查失败。诊断字段 `positive_month_ratio`、`max_single_month_pnl_share` 对应失败码 `unstable_months`、`single_month_concentration`。

提交任务时，省略字段继承靶场设置，靶场也未设置时沿用原默认值。靶场关闭的项目可以由任务显式开启。靶场给出数值时，任务可以收紧限制，下限取较大值，上限取较小值。GP 和 GRU 挖掘的 `quality_gate` 用 JSON `null` 关闭，LLM 的 `[quality_gate]` 和 GRU 任务快照用 TOML `false` 关闭。GRU 单次训练只检查靶场启用的数值门槛。执行与恢复沿用已解析的门槛。

LLM 和 GP 候选通过靶场准入检查、仅因任务额外设置的周期门槛被拒时，拒绝原因只记入任务诊断。其他任务仍可重评同一表达式。候选同时违反靶场门槛时保留共享拒绝记录。

### 4.3 靶场只许收紧继承（`MiningArenaRecord`）

定义在 `MiningArenaRecord` 上的唯一真源方法：

$$\begin{aligned}
\text{gate.max\_two\_sided\_turnover}' &= \begin{cases} \text{Some}(\min(g, a)) & \text{if } a = \text{Some},\ g = \text{Some} \\ \text{Some}(a) & \text{if } a = \text{Some},\ g = \text{None} \\ g & \text{if } a = \text{None} \end{cases} \\
\text{gate.min\_margin\_bps}' &= \max(\text{gate.min\_margin\_bps},\ a_{\text{margin}}) \quad (\text{when } a_{\text{margin}} = \text{Some}) \\
\text{gate.min\_rank\_autocorr\_1d}' &= \begin{cases} \text{Some}(\max(g, a)) & \text{if } a = \text{Some},\ g = \text{Some} \\ \text{Some}(a) & \text{if } a = \text{Some},\ g = \text{None} \\ g & \text{if } a = \text{None} \end{cases}
\end{aligned}$$

对 GP 挖掘同时收紧演化期硬底线：

$$\text{gp.fitness.min\_rank\_autocorr}' = \max(\text{gp.fitness.min\_rank\_autocorr},\ a_{\text{autocorr}}) \quad (\text{when } a_{\text{autocorr}} = \text{Some})$$

### 4.4 三条挖掘管线的双层收口（先校验原始阈值、再收紧继承）

全部 3 条管线均严格按「**先校验调用方原始配置合法性 → 再执行靶场只许收紧继承 → 复验落库/执行**」顺序执行，防止越界或非有限原始阈值被靶场值覆盖后绕过 `400 InvalidInput` 校验；其中 GRU 的 `train` 与 `mine` 两条路径均在入池前强制执行靶场入池门槛校验（`mine` 走 `tighten_quality_gate` + `evaluate_quality_gate`，`train` 在配置了靶场门槛时走 `evaluate_arena_admission_gate`，未达标记录 `Outcome::QualityFailed` 与 `diagnostic.quality_gate` 且不落盘 CAS / 不入池）：

| 挖掘管线 | 提交入口（先校验后收紧并持久化快照） | 执行入口（运行期幂等兜底与入池拦截） |
| :--- | :--- | :--- |
| **LLM** | `TaskManager::submit_mining_job_with_window`（`crates/qsuite-jobs/src/manager.rs`） | `MineOrchestrator::run_with_hooks`（`crates/qsuite-mining/src/orchestrator.rs`） |
| **GP** | `TaskManager::start_range_gp_run_for_actor`（`crates/qsuite-jobs/src/manager/gp.rs`） | `gp::execute_gp_run`（`crates/qsuite-research/src/gp.rs`） |
| **GRU（`mine` & `train`）** | `StartGruRun::create_in_arena`（`crates/qsuite-jobs/src/manager/gru.rs`） | `gru::execute_run` / `Run::decide`（`crates/qsuite-research/src/gru.rs`） |

---

## 5. HTTP API、RBAC、CLI 与 Web 契约

### 5.1 HTTP API 与 RBAC

周期门槛使用 4.2 节的五个同名顶层字段。新建时省略表示继承，更新时省略保持原设置。写入 `null` 关闭检查，更新时写入字符串 `"inherit"` 恢复继承。读取时继承的键省略，关闭的键保留 `null`。

- `POST /api/mining-arenas`（**Research / Admin**，对齐 `POST /api/studies`；`readonly` 返回 `403 forbidden_role`）：
  - `CreateRangeBody` 新增可选 `max_two_sided_turnover`、`min_margin_bps`、`min_rank_autocorr_1d`；
  - 市值与波动率门槛分别使用 `min_corr_size`、`max_corr_size`、`max_abs_corr_size` 和 `min_corr_vol`、`max_corr_vol`、`max_abs_corr_vol`。六项均可省略，`crypto` 禁用全部六项，`all-etf` 禁用市值三项。
  - 缺省值对齐：`default_neutralize() = "sector"`（HTTP 层默认值，与 Web 控制台一致；SQLite `mining_arenas.neutralize` 表列本身无 `DEFAULT`，仅约束 `NOT NULL CHECK(...)`）、`default_min_list_days() = 60`（与 SQLite DDL `DEFAULT 60` 及 Web 控制台一致）。
- `PUT /api/mining-arenas/{target}`（**Admin-only**，`research` / `readonly` 返回 `403 forbidden_role`）：
  - `UpdateRangeBody` 使用三态反序列化 `Option<Option<f64>>` 支持修改或显式传 `null` 清空（仅未锁定时允许）；归档同样通过本 `PUT` 接口提交 `{"status":"archived"}` 执行且仅限 `admin`。
  - 修改标的池时按更新后的所有门槛校验。例如切换到 `all-etf` 时须在同一请求中清空已配置的市值门槛。
- **不支持删除靶场**：服务端不提供 `DELETE /api/mining-arenas/{target}` 接口，远程 CLI 亦不提供 `delete` 子命令（`admin` 仅可归档而非删除）。
- `GET /api/tasks?mining_arena_id=<id>`：
  - 修复 `crates/qsuite-jobs/src/manager/control.rs` 过滤条件补齐 `gpr.mining_arena_id`，使 GP 任务纳入靶场维度筛选。
- `bins/qsuited/src/auth.rs`：`POST /api/mining-arenas` 放开至 `ResearchOnly`（允许 `research` 与 `admin`、拒绝 `readonly`），保留全量契约与门槛字段校验零松动；`PUT /api/mining-arenas/{target}`、`PUT /api/mining-arenas/{target}/factors/{factor}` 与 `POST /api/mining-arenas/{target}/gru-runs*` 严格维持 `AdminOnly`。

### 5.2 远程 CLI（`bins/qsuite mining-arena`）

短区间靶场可以在创建或锁定前更新时关闭年度门槛并启用月度门槛。每项接受数值、`null` 或 `inherit`，`--clear-<字段>` 与传入 `null` 等效。

```sh
qsuite mining-arena update "$ARENA" \
  --min-ic-periods null --min-positive-year-ratio null --max-single-year-pnl-share null \
  --min-positive-month-ratio 0.6 --max-single-month-pnl-share 0.4
```

常规数值可选参数使用 `Option<serde_json::Number>` 防止 `NaN`/`inf` 静默丢失，离散枚举统一收归 `bins/qsuite/src/enums.rs`；`create` 对 `research / admin` 开放，`update` 与 `archive`（均调用 `PUT /api/mining-arenas/{target}`）仅限 `admin`，且不提供 `delete` 子命令：

- `qsuite mining-arena create --name <NAME> --universe <U> --benchmark <B> --start-date <YYYY-MM-DD> --end-date <YYYY-MM-DD> [--market cn_a|crypto] [--neutralize <MODE>] [--exec-price open|vwap] [--bar-interval <IV>] [--min-list-days <N>] [--fee-bps <F>] [--description <D>] [--max-turnover <F>] [--min-margin-bps <F>] [--min-rank-autocorr <F>]`
- `qsuite mining-arena update <TARGET> [--name ...] [--description ...] [--universe ...] [--benchmark ...] [--neutralize ...] [--exec-price ...] [--bar-interval ...] [--min-list-days ...] [--fee-bps ...] [--start-date ...] [--end-date ...] [--status active|archived] [--max-turnover <F> | --clear-max-turnover] [--min-margin-bps <F> | --clear-min-margin-bps] [--min-rank-autocorr <F> | --clear-min-rank-autocorr]`
- `qsuite mining-arena archive <TARGET>`（发送 `PUT /api/mining-arenas/{target}` `{"status":"archived"}`）
- `create` 和 `update` 均支持 `--min-corr-size`、`--max-corr-size`、`--max-abs-corr-size`、`--min-corr-vol`、`--max-corr-vol`、`--max-abs-corr-vol`。未锁定时可用 `qsuite mining-arena update "$ARENA" --max-abs-corr-size 0.20 --clear-min-corr-vol` 设置市值绝对值上限并清空波动率下限。同一项的赋值与清空互斥。
- `qsuite mining-arena factors <TARGET> [--kind expr|lgbm|linear|gru] [--status accepted|rejected] [--origin llm|gp|gru] [--proposal <ID>] [--job <ID>] [--q <TEXT>] [--sort <SORT>] [--order asc|desc] [--limit <1..=200>] [--offset <N>]`
- `qsuite mining-arena rejections <TARGET> [--origin llm|gp] [--reason <REASON>] [--proposal <ID>] [--job <ID>] [--limit <1..=200>] [--offset <N>]`
- 血缘归因（factor v38 / jobs v26）：`mining_arena_factors` 与 `mining_arena_rejections` 持久化可空 `job_id`（LLM / GP / GRU 全引擎写入透传，冲突更新均使用 `COALESCE(<tbl>.job_id, excluded.job_id)` 实现空值安全补填与原始血缘保留；v38 历史回填严格按真实接纳/拒收 `outcome` 匹配且排除 `hash_dup`，多任务歧义或证据不足时一律保持 `NULL`）；`GET /api/factors`（含全局无筛选与 `--arena`/`--proposal`/`--job` 筛选）、`GET /api/mining-arenas/{target}/factors` 与 `GET /api/mining-arenas/{target}/rejections` 同构返回只读 `job_id` / `proposal_id`（经 `LEFT JOIN llm_mining_proposals` 派生）并支持 `proposal_id`（alias `proposal`）与 `job_id`（alias `job`）过滤；`Research` 角色权限不盲信 `origin`/`source`，而是直接核验目标 `job_id` 在 `jobs` / `llm_mining_proposals` / `tasks` 中的真实任务类型与提交归属（凡真实归属他人 LLM 提案或管理员直提 LLM 任务者一律双 ID 脱敏为 `null`），且展示脱敏谓词与筛选谓词 100% 同源，彻底消除存在性 Oracle。

### 5.3 Web 控制台同步

靶场新建和编辑表单提供继承、关闭和数值三种选择。详情页显示各项状态。LLM、GP、GRU 挖掘任务表单校验比例范围与靶场约束。

- `web/src/api/types.ts`：`MiningArenaRecord`、`CreateMiningArenaInput`、`UpdateMiningArenaInput`、`QualityGateConfig` 与 `QualityFailure` 联合类型同步对齐；
- `web/src/components/MiningArenaModal.tsx` 按市场展示可选入池门槛，锁定后只读。市值和波动率各有下限、上限、绝对值上限三个输入框，与 GP 任务共用校验逻辑。
- `web/src/components/MiningArenaDetailView.tsx`：概览页仅在靶场配置了任意门槛时展示对应约束卡片，未配置时保持界面极简；
- `web/src/components/ConsoleUI.tsx`：补充共享 `qualityFailureLabels: Record<QualityFailure, string>`（含 `low_rank_autocorr: '1 日秩自相关过低'`）并入全局词典。

---

## 6. 中低频靶场 5d 主准入门槛

### 6.1 背景与设计取舍

面向中低频策略（如 5d 调仓、低换手高持仓周期）的挖掘靶场中，优质中低频因子的 1d RankIC 往往较弱（如 `0.008–0.010`），但在 5d 持有期具有显著且稳定的 RankIC 与年化 RankIC IR。若保持靶场以 `ic_horizon = 1` 与默认 `min_rank_ic_mean = 0.015` 门控，会在 probe 快筛、自动翻号、GP 演化适应度与最终准入环节提前误杀中低频有效因子。

本演进通过**下沉驱动既有 `EvalConfig.ic_horizon`（`1 | 5`）**完成全链路闭环：

1. **主周期来源**。靶场的 `ic_horizon` 决定有效 IC 的采样间隔。
2. **全管线语义统一**：LLM（`submit_mining_job_with_window` / `llm_proposals` / `MineOrchestrator`）、GP（`build_eval_config` / `execute_gp_run`）、GRU（`range_eval_config` / `StartGruRun` / `gru::execute_run`）及单因子靶场评测（`POST /api/mining-arenas/{target}/factor-evals`）统一锁定 `eval.ic_horizon = arena.ic_horizon`，使 probe 快筛、自动翻号、`window_probe`、GP 演化 `train_icir` 与终评准入全部围绕同一主周期运作，同时 `ResearchMetrics` 仍免费完整产出 `1d/5d/10d/20d` 全周期指标。
3. **5d 非重叠采样周期折算与显式存在性（Presence）语义**：
   - `sim::prepare_ic` 对 `ic_horizon = 5` 采用 `.step_by(5)` 非重叠步进采样。提交阶段仅在靶场和任务均未指定 `min_ic_periods` 且该项启用时按周期折算默认基线（`200 / 5 = 40`、GP `120 / 5 = 24`）；`ic_horizon == 1` 保持 `200 / 120` 不变。关闭 IC 期数门槛时，GP 演化预筛的 `fitness.min_ic_periods` 缺省值设为 0，显式值保持原值。
   - **严禁以 `value == Default::default()` 判定省略**：所有提交入口（LLM 直接提交 `POST /api/jobs`、LLM 提案、GP `StartGpRun`、GRU `MineInput`）均在反序列化/解析原始输入阶段记录字段存在性标志；调用方显式传入的任何值（即使恰等于系统默认值 `200` / `0.015` / `1.0` / `120`）均按显式值严格参与准入与单调收紧，绝不被靶场更宽松基线覆盖或被 5d 自动折算放宽。
   - 执行期钩子（`MineOrchestrator`、`gp::execute_gp_run`、`gru::execute_run`）仅执行纯单调底线检查（`enforce_quality_gate_floors` / `enforce_gp_floors`），不再对已落库快照重做默认值替换或周期折算。
4. **基线替换 + 单调收紧（方案 B）**：当靶场配置 `min_rank_ic`（校验 `(0.0, 1.0]`，覆盖 `0.009` 等低频小值）或 `min_rank_ic_ann_ir`（校验 `> 0.0`，年化口径 `per_period_icir * sqrt(242 / ic_horizon)`，如 5d 单期 `0.22 ≈ 1.531`）时，仅对调用方省略该字段的任务以靶场值作为主准入基线；调用方显式传入时只许收紧（`max(caller, arena)`）、严禁放宽突破靶场基线；存量 `NULL` 靶场 100% 沿用默认 `0.015 / 1.00`。
5. **契约锁定、统一 `400 / 409` 接口口径、旧任务恢复与跨周期隔离**：
   - `ic_horizon` / `min_rank_ic` / `min_rank_ic_ann_ir` 纳入靶场锁定集合（锁定后 `PUT` 返回 `409 Conflict`）与 `check_mining_arena_contract` 校验；`crypto` 靶场强制 `ic_horizon = 1` 且显式拒绝 `ic_horizon = 5` / `min_rank_ic` / `min_rank_ic_ann_ir`（`400 InvalidInput`）。
   - **全站统一 `ic_horizon` 覆写契约**：
     - `POST /api/jobs`（LLM 直接提交）、`POST /api/mining-arenas/{target}/gru-runs`（GRU `mine`）、`POST /api/mining-arenas/{target}/factor-evals`（单因子靶场评测）：非法 `ic_horizon`（如 `0`、`99`、非 `{1, 5}` 或 `crypto` 传 `ic_horizon`）一律返回 **`400 Bad Request`**；显式传入合法但与目标 `arena.ic_horizon` 冲突的值（如 5d 靶场传 `1` 或 1d 靶场传 `5`）一律返回 **`409 Conflict`**；省略时自动继承 `arena.ic_horizon`。
     - `POST /api/mining-arenas/{target}/llm-proposals` 与 `POST /api/mining-arenas/{target}/gp-runs`：`#[serde(deny_unknown_fields)]` 不接受独立 `ic_horizon` 参数（始终继承 `arena.ic_horizon`，误传未知字段返回 `422`）。
   - **真实 `v37 → v38 → v39` 在途 5d 任务恢复与跨周期判重隔离**：升级前已在途的 5d 单因子评测（`factor_eval_tasks`）与 5d LLM 运行/任务（`mining_runs` / `jobs`）在恢复执行与归档时保留其原始 `ic_horizon`（不触发 `resume config hash mismatch` 或契约冲突）；同时 `check_candidates_for_horizon`、`list_arena_factor_hashes`、`list_accepted_expr_fp_meta_in_arena`、`list_accepted_expr_seeds_in_arena` 与 `accepted_factor_ids_in_arena` 均按 `(arena_id, factor_evals.ic_horizon)` 对齐，确保默认 1d 靶场绝不将历史遗留 5d 评测误判为同周期命中。
   - PR #256 仅 `Accepted` 收紧全局 `discovery_end_date` 水印隔离与全部成本/换手/自相关硬护栏完整保留。

### 6.2 Schema 演进（`factor` `v39`）

- 迁移文件：`crates/qsuite-factor-service/src/schema_v39.sql`（`CURRENT_DB_VERSION = 39`，顺延于 PR #275 `factor` `v38` 血缘归因迁移之后）：

```sql
-- Migration v39: mining_arena_ic_horizon_and_rank_ic_gates
ALTER TABLE mining_arenas ADD COLUMN ic_horizon INTEGER NOT NULL DEFAULT 1 CHECK (ic_horizon IN (1, 5));
ALTER TABLE mining_arenas ADD COLUMN min_rank_ic REAL;
ALTER TABLE mining_arenas ADD COLUMN min_rank_ic_ann_ir REAL;
ALTER TABLE mining_arena_rejections ADD COLUMN ic_horizon INTEGER CHECK (ic_horizon IS NULL OR ic_horizon IN (1, 5));
```

- **贯穿 `run_ic_horizon` 隔离与恢复**：
  - `mining_arena_rejections.ic_horizon` 对 v37/v38 历史无周期拒绝保持 `NULL`，新写入记录落库运行周期（`1 | 5`）并与 `v38` `job_id` 血缘列并存；LLM 候选判重、GP 种子/哈希/拒绝预加载、终态写事务 `hash_dup` 复核（`get_factor_in_arena_for_horizon_in` / `is_factor_accepted_in_arena_for_horizon`）与恢复态指纹库加载（`list_accepted_*_fingerprint_meta_page_in_arena_for_horizon`）一律按当前活跃 `run_ic_horizon`（默认回退 `ma.ic_horizon`）隔离，确保历史无周期/旧 5d 拒绝不遮蔽 1d 候选，且旧 5d 恢复任务读取 5d 指纹库而非 1d 指纹库。

### 6.3 HTTP / Capabilities / CLI / Web 增量契约

- `POST /api/mining-arenas` 与 `PUT /api/mining-arenas/{target}`：新增 `ic_horizon`（`1 | 5`，默认 `1`）、`min_rank_ic`、`min_rank_ic_ann_ir`（`PUT` 支持三态 `null` 清空；RBAC 维持 `POST` 为 `research/admin`、`PUT` 为 `admin`-only）。
- **全站挖掘/评测 `ic_horizon` 统一契约**（`POST /api/jobs`、`POST /api/mining-arenas/{id}/gru-runs`、`POST /api/mining-arenas/{id}/factor-evals`）：
  - 非法值（含 `0`、`99`、负数、字符串、小数、或 `crypto` 靶场显式传入 `ic_horizon`）统一返回 **`400 Bad Request`**；
  - 合法但与目标靶场 `arena.ic_horizon` 冲突（如 5d 靶场传 `1` 或 1d 靶场传 `5`）统一返回 **`409 Conflict`**；
  - 省略时自动继承 `arena.ic_horizon`（`crypto` 默认表单必须省略 `eval.ic_horizon`）。
- `GET /api/capabilities`：新增 `mining_arenas` 块，暴露 `supported_ic_horizons: [1, 5]`、`default_ic_horizon: 1`、`admission_gate_fields` 与 `rank_ic_ir_definition: "annualized (per_period_icir * sqrt(242 / ic_horizon) for cn_a)"`。
- CLI：
  - `qsuite mining-arena create` 新增 `--ic-horizon <1d|5d>`（兼容 `1|5`）、`--min-rank-ic <NUM>`、`--min-rank-ic-ann-ir <NUM>`；
  - `qsuite mining-arena update` 对称新增 `--ic-horizon`、`--min-rank-ic` / `--clear-min-rank-ic`、`--min-rank-ic-ann-ir` / `--clear-min-rank-ic-ann-ir`。
- Web：`MiningArenaModal`、`miningArenaForm`、`MiningArenaDetailView` 对 `cn_a` 靶场同步提供主准入周期选择与主周期 RankIC / 年化 RankIC IR 门槛输入与只读展示；`NewJobModal` / `JobConfigForm` 跟踪 TOML↔Form 显式字段集合（严禁剥离用户在 TOML 中显式写入的 `200`/`0.015`/`1.0`），并在默认表单提交时省略 `eval.ic_horizon` 以保障 `crypto` 与 `cn_a` 5d/1d 靶场默认提交正确。
