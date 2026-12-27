# 挖掘靶场入池门槛（成本/换手/自相关）与运维 CLI 设计

## 设计状态与变更约定

- **状态**：已定稿（实施中）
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

## 3. 数据库 Schema 演进（`factor` 命名空间 `v36`）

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

### 4.2 靶场只许收紧继承（`MiningArenaRecord`）

定义在 `MiningArenaRecord` 上的唯一真源方法：

$$\begin{aligned}
\text{gate.max\_two\_sided\_turnover}' &= \begin{cases} \text{Some}(\min(g, a)) & \text{if } a = \text{Some},\ g = \text{Some} \\ \text{Some}(a) & \text{if } a = \text{Some},\ g = \text{None} \\ g & \text{if } a = \text{None} \end{cases} \\
\text{gate.min\_margin\_bps}' &= \max(\text{gate.min\_margin\_bps},\ a_{\text{margin}}) \quad (\text{when } a_{\text{margin}} = \text{Some}) \\
\text{gate.min\_rank\_autocorr\_1d}' &= \begin{cases} \text{Some}(\max(g, a)) & \text{if } a = \text{Some},\ g = \text{Some} \\ \text{Some}(a) & \text{if } a = \text{Some},\ g = \text{None} \\ g & \text{if } a = \text{None} \end{cases}
\end{aligned}$$

对 GP 挖掘同时收紧演化期硬底线：

$$\text{gp.fitness.min\_rank\_autocorr}' = \max(\text{gp.fitness.min\_rank\_autocorr},\ a_{\text{autocorr}}) \quad (\text{when } a_{\text{autocorr}} = \text{Some})$$

### 4.3 三条挖掘管线的双层收口（先校验原始阈值、再收紧继承）

全部 3 条管线均严格按「**先校验调用方原始配置合法性 → 再执行靶场只许收紧继承 → 复验落库/执行**」顺序执行，防止越界或非有限原始阈值被靶场值覆盖后绕过 `400 InvalidInput` 校验；其中 GRU 的 `train` 与 `mine` 两条路径均在入池前强制执行靶场入池门槛校验（`mine` 走 `tighten_quality_gate` + `evaluate_quality_gate`，`train` 在配置了靶场门槛时走 `evaluate_arena_admission_gate`，未达标记录 `Outcome::QualityFailed` 与 `diagnostic.quality_gate` 且不落盘 CAS / 不入池）：

| 挖掘管线 | 提交入口（先校验后收紧并持久化快照） | 执行入口（运行期幂等兜底与入池拦截） |
| :--- | :--- | :--- |
| **LLM** | `TaskManager::submit_mining_job_with_window`（`crates/qsuite-jobs/src/manager.rs`） | `MineOrchestrator::run_with_hooks`（`crates/qsuite-mining/src/orchestrator.rs`） |
| **GP** | `TaskManager::start_range_gp_run_for_actor`（`crates/qsuite-jobs/src/manager/gp.rs`） | `gp::execute_gp_run`（`crates/qsuite-research/src/gp.rs`） |
| **GRU（`mine` & `train`）** | `StartGruRun::create_in_arena`（`crates/qsuite-jobs/src/manager/gru.rs`） | `gru::execute_run` / `Run::decide`（`crates/qsuite-research/src/gru.rs`） |

---

## 5. HTTP API、RBAC、CLI 与 Web 契约

### 5.1 HTTP API 与 RBAC

- `POST /api/mining-arenas`（**Research / Admin**，对齐 `POST /api/studies`；`readonly` 返回 `403 forbidden_role`）：
  - `CreateRangeBody` 新增可选 `max_two_sided_turnover`、`min_margin_bps`、`min_rank_autocorr_1d`；
  - 缺省值对齐：`default_neutralize() = "sector"`（HTTP 层默认值，与 Web 控制台一致；SQLite `mining_arenas.neutralize` 表列本身无 `DEFAULT`，仅约束 `NOT NULL CHECK(...)`）、`default_min_list_days() = 60`（与 SQLite DDL `DEFAULT 60` 及 Web 控制台一致）。
- `PUT /api/mining-arenas/{target}`（**Admin-only**，`research` / `readonly` 返回 `403 forbidden_role`）：
  - `UpdateRangeBody` 使用三态反序列化 `Option<Option<f64>>` 支持修改或显式传 `null` 清空（仅未锁定时允许）；归档同样通过本 `PUT` 接口提交 `{"status":"archived"}` 执行且仅限 `admin`。
- **不支持删除靶场**：服务端不提供 `DELETE /api/mining-arenas/{target}` 接口，远程 CLI 亦不提供 `delete` 子命令（`admin` 仅可归档而非删除）。
- `GET /api/tasks?mining_arena_id=<id>`：
  - 修复 `crates/qsuite-jobs/src/manager/control.rs` 过滤条件补齐 `gpr.mining_arena_id`，使 GP 任务纳入靶场维度筛选。
- `bins/qsuited/src/auth.rs`：`POST /api/mining-arenas` 放开至 `ResearchOnly`（允许 `research` 与 `admin`、拒绝 `readonly`），保留全量契约与门槛字段校验零松动；`PUT /api/mining-arenas/{target}`、`PUT /api/mining-arenas/{target}/factors/{factor}` 与 `POST /api/mining-arenas/{target}/gru-runs*` 严格维持 `AdminOnly`。

### 5.2 远程 CLI（`bins/qsuite mining-arena`）

所有数值可选参数使用 `Option<serde_json::Number>` 防止 `NaN`/`inf` 静默丢失，离散枚举统一收归 `bins/qsuite/src/enums.rs`；`create` 对 `research / admin` 开放，`update` 与 `archive`（均调用 `PUT /api/mining-arenas/{target}`）仅限 `admin`，且不提供 `delete` 子命令：

- `qsuite mining-arena create --name <NAME> --universe <U> --benchmark <B> --start-date <YYYY-MM-DD> --end-date <YYYY-MM-DD> [--market cn_a|crypto] [--neutralize <MODE>] [--exec-price open|vwap] [--bar-interval <IV>] [--min-list-days <N>] [--fee-bps <F>] [--description <D>] [--max-turnover <F>] [--min-margin-bps <F>] [--min-rank-autocorr <F>]`
- `qsuite mining-arena update <TARGET> [--name ...] [--description ...] [--universe ...] [--benchmark ...] [--neutralize ...] [--exec-price ...] [--bar-interval ...] [--min-list-days ...] [--fee-bps ...] [--start-date ...] [--end-date ...] [--status active|archived] [--max-turnover <F> | --clear-max-turnover] [--min-margin-bps <F> | --clear-min-margin-bps] [--min-rank-autocorr <F> | --clear-min-rank-autocorr]`
- `qsuite mining-arena archive <TARGET>`（发送 `PUT /api/mining-arenas/{target}` `{"status":"archived"}`）
- `qsuite mining-arena factors <TARGET> [--kind expr|lgbm|linear|gru] [--status accepted|rejected] [--origin llm|gp|gru] [--proposal <ID>] [--job <ID>] [--q <TEXT>] [--sort <SORT>] [--order asc|desc] [--limit <1..=200>] [--offset <N>]`
- `qsuite mining-arena rejections <TARGET> [--origin llm|gp] [--reason <REASON>] [--proposal <ID>] [--job <ID>] [--limit <1..=200>] [--offset <N>]`
- 血缘归因（factor v38 / jobs v26）：`mining_arena_factors` 与 `mining_arena_rejections` 持久化可空 `job_id`（LLM / GP / GRU 全引擎写入透传，冲突更新均使用 `COALESCE(<tbl>.job_id, excluded.job_id)` 实现空值安全补填与原始血缘保留；v38 历史回填严格按真实接纳/拒收 `outcome` 匹配且排除 `hash_dup`，多任务歧义或证据不足时一律保持 `NULL`）；`GET /api/factors`（含全局无筛选与 `--arena`/`--proposal`/`--job` 筛选）、`GET /api/mining-arenas/{target}/factors` 与 `GET /api/mining-arenas/{target}/rejections` 同构返回只读 `job_id` / `proposal_id`（经 `LEFT JOIN llm_mining_proposals` 派生）并支持 `proposal_id`（alias `proposal`）与 `job_id`（alias `job`）过滤；`Research` 角色权限不盲信 `origin`/`source`，而是直接核验目标 `job_id` 在 `jobs` / `llm_mining_proposals` / `tasks` 中的真实任务类型与提交归属（凡真实归属他人 LLM 提案或管理员直提 LLM 任务者一律双 ID 脱敏为 `null`），且展示脱敏谓词与筛选谓词 100% 同源，彻底消除存在性 Oracle。

### 5.3 Web 控制台同步

- `web/src/api/types.ts`：`MiningArenaRecord`、`CreateMiningArenaInput`、`UpdateMiningArenaInput`、`QualityGateConfig` 与 `QualityFailure` 联合类型同步对齐；
- `web/src/components/MiningArenaModal.tsx`：`cn_a` 靶场创建/编辑弹窗提供 3 项可选入池门槛输入（锁定后仅只读展示）；
- `web/src/components/MiningArenaDetailView.tsx`：概览页仅在靶场配置了任意门槛时展示对应约束卡片，未配置时保持界面极简；
- `web/src/components/ConsoleUI.tsx`：补充共享 `qualityFailureLabels: Record<QualityFailure, string>`（含 `low_rank_autocorr: '1 日秩自相关过低'`）并入全局词典。
