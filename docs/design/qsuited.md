# 常驻后台服务 `qsuited` 与 Web 控制台设计

> **部分设计已被替代**。旧子进程编排与本地命令以[任务与算力模型](task-compute-model.md)、[控制面与恢复](control-plane-and-recovery.md)、[远程 CLI](external-repo-cli.md)为准。历史示例仅供追溯。

本文档定义 QSuite 常驻后台服务（`bins/qsuited`）、分时段模型定价模块（`crates/qsuite-pricing`）、异步任务与持续挖掘调度库（`crates/qsuite-jobs`）及配套 Web 控制台（`web/`）的一期架构设计、边际成本熔断口径、维护事件确认流、HTTP API 契约与对 `qfactor mine` 的协同改造清单。

## 设计状态与变更约定

本文档记录 `qsuited` 一期对齐后的正式工程设计方案。后续在实现或使用过程中，若发现定价模型、边际成本熔断口径、数据库表结构或 HTTP API 需要调整，应先更新本文档并与用户确认后再修改代码。

## 1. 定位与演进策略

`qsuited` 是 QSuite 的常驻后台服务底座，采用**渐进式演进**路线：

- **一期（当前范围）**：
  1. **把 LLM 因子持续挖掘（`factor_mine`）做透**：由 `qsuited` 持续接力调度 `qfactor mine` 子进程，基于**滑动时间窗口内的单因子边际成本（金额）**与可选**总费用上限**自动熔断，实现“一直挖，直到每新增一个有效因子的边际成本高于预期才停”；
  2. **独立分时段定价模块**：支持配置模型官方报价网页 URL（如 DeepSeek 报价页），抓取网页并调用 LLM 解析出分时段（忙时/闲时）三类 Token 单价（Input Cache Hit / Input Cache Miss / Output）；
  3. **维护任务 / 事件确认流**：报价抓取结果与库内生效版本一致时静默更新核验时间；存在差异时生成待确认维护事件，在 Web 控制台「维护任务」页由人工审阅 Diff 后确认生效；
  4. **本机免鉴权 Web 控制台**：基于 React + TypeScript + Vite 构建，生产由 `qsuited` 单服务托管，默认监听 `127.0.0.1:7878`。
- **既有 CLI 保持独立**：`qdata`、`qfactor`、`qbacktest` 仍可独立离线运行。
- **后续演进方向**（均已记入 [todo.md](../../todo.md)）：
  1. Web 控制台与 HTTP API 鉴权（面向 Linux 服务器局域网/远程访问）；
  2. 扩展 `factor_eval`、`backtest_run`、`data_sync` 任务模板与盘后定时调度器；
  3. 行情面板常驻内存缓存与计算直连加速；
  4. 模拟盘与实盘策略托管。

## 2. Workspace 模块划分

| 路径 | 类型 | 依赖的内部包 | `unsafe_code` 策略 | 职责说明 |
| --- | --- | --- | --- | --- |
| `crates/qsuite-llm-client` | Library | 无（零内部领域依赖） | `forbid` | 通用大模型调用客户端层（OpenAI 兼容 HTTP 接口与 Codex CLI 子进程封装、Token 用量统计、`LlmConfig` 参数校验），不耦合任何行情或因子评测逻辑。 |
| `crates/qsuite-pricing` | Library | `qsuite-llm-client` | `forbid` | 分时段（忙时/闲时）模型定价模型、全十进制精确费用计算、报价网页抓取与正文清洗、调用 LLM 解析结构化价目表、时段完整性校验与规范化 Diff 比对。 |
| `crates/qsuite-jobs` | Library | `qsuite-core`, `qsuite-storage`, `qsuite-store`, `qsuite-factor-types`, `qsuite-factor-store`, `qsuite-worker-proto`, `qsuite-research`, `qsuite-mining`, `qsuite-llm-client`, `qsuite-pricing` | `forbid` | 持续挖掘与后台任务领域模型、SQLite 持久化、时间窗口边际成本熔断器、`WorkerCluster` 分布式无状态算力调度与内网 WS/CAS 服务端、维护事件审批流与增量日志管理（彻底剥离 `qsuite-combine`、`qsuite-lgbm`、`qsuite-backtest`、`qsuite-strategy-sdk`）。 |
| `bins/qsuited` | Binary | `qsuite-jobs`, `qsuite-pricing`, `qsuite-factor-store`, `qsuite-backtest-store`, `qsuite-storage`, `qsuite-store` | `forbid` | `qsuited.toml` 与 CLI 配置解析、基于 `tokio` + `axum` 的 HTTP JSON API、静态前端资源托管与优雅退出。 |
| `web/` | Frontend | 无（独立 Vite 工程） | — | React + TypeScript + Vite 控制台（任务看板、算力节点状态、维护任务/事件、模型报价配置），构建产物至 `web/dist/` 由 `qsuited` 直接托管。 |

## 3. 持续因子挖掘与时间窗口边际成本熔断

### 3.1 任务提交输入

一期聚焦 `factor_mine` 持续挖掘任务。提交任务时包含两部分：

1. **挖掘配置（TOML）**：支持直接提交 TOML 文本内容（服务端落盘至 `<state_dir>/configs/job_<id>.toml`）或指定本机已有的 TOML 文件路径；
2. **成本熔断策略（`CostPolicy`）**：
   - `max_cost_per_factor: Decimal`（必填）：预期每新增 1 个有效（`Accepted`）因子的边际成本上限（金额，与对应模型报价币种一致，如 CNY）；
   - `window_secs: u64`（默认 `3600`，即最近 1 小时）：边际成本评估的滑动时间窗口长度；
   - `max_total_cost: Option<Decimal>`（可选）：本次长期任务的总费用上限安全阀；
   - `pricing_model: String`（必填）：从本地已生效价目表选择的模型标识；提交时自动校验该模型存在生效价目表，并作为 `[llm].model` 注入/覆盖本次挖掘配置。

### 3.2 费用计算与时间窗口熔断口径

金额与单价全程采用 `rust_decimal::Decimal` 十进制精确计算，禁止使用二进制浮点记账。

1. **按轮实时精确计费**：
   - `qfactor mine` 每完成一轮向 stderr 输出一条结构化 JSON 进度事件，包含该轮时间戳 `timestamp`（UTC RFC3339）、`generated`、`accepted`，以及拆解后的三类 Token：`input_cache_hit_tokens`、`input_cache_miss_tokens`、`output_tokens`。
   - `qsuited` 收到该轮事件后，根据 `timestamp` 落入的忙时/闲时时段规则计算本轮精确花费：
     $$\text{round\_cost} = \frac{T_{\text{hit}} \cdot P_{\text{hit}} + T_{\text{miss}} \cdot P_{\text{miss}} + T_{\text{out}} \cdot P_{\text{out}}}{1{,}000{,}000}$$
   - 将该轮明细写入 `mining_round_metrics` 表并累加至任务总花费 `total_cost` 与总产出 `total_accepted`。

2. **熔断判定规则（每轮结束后即时评估）**：
   - **规则 1 — 总费用上限（随时生效）**：若配置了 `max_total_cost` 且 `total_cost >= max_total_cost`，立即触发熔断（`stop_reason = "total_cost_exceeded"`）。
   - **规则 2 — 滑动时间窗口边际成本（热身满一个窗口后生效）**：
     - 仅当任务累计活跃运行时长达到 `window_secs` 后开始评估，避免刚启动时因前几轮随机波动过早熔断；
     - 聚合 `[now - window_secs, now]` 内所有已完成的轮次记录，计算 `window_cost` 与 `window_accepted`；
     - 若 `window_accepted == 0`（整整一个时间窗口无任何新增有效因子，等价于边际成本 $+\infty$），或 `window_cost / window_accepted > max_cost_per_factor`，立即触发熔断（`stop_reason = "marginal_cost_exceeded"`）。

### 3.3 持续波次接力与故障退避

```mermaid
stateDiagram-v2
    [*] --> queued: POST /api/jobs
    queued --> running: 分配并发槽位，拉起 qfactor mine 波次
    queued --> cancelled: 用户取消
    running --> running: 单波次正常结束且未触发熔断 -> 自动拉起下一波
    running --> running: API/网络异常退出 -> 指数退避重试 (优先 --resume)
    running --> completed: 触发边际成本熔断或总费用上限 (SIGTERM 优雅收尾)
    running --> cancelled: 用户手动停止 (SIGTERM -> 超时 SIGKILL)
    running --> failed: 确定性配置错误（退出码 1）
    running --> queued: 服务重启后自动重入队续挖
```

- **自动接力**：单个 `qfactor mine` 子进程跑满自身 TOML 中的 `[budget]`（如 `max_rounds` / `max_total_tokens`）正常退出时，原 TOML 作为**单波次**参数保留不篡改；只要 `qsuited` 判定当前尚未触发时间窗口边际成本熔断且未达总费用上限，便自动拉起下一波子进程（新波次会自动读取 `qsuite.db` 中最新的全部已通过因子做库样本与 Gate2 去重）。
- **无人值守重启恢复**：`qsuited` 服务或宿主机意外重启后，启动时自动将数据库中遗留的 `running` 任务重置回 `queued` 重新拉起继续挖（若上次已收到 `run_started` 事件拿到 `current_run_id`，优先使用 `--resume <run_id>` 续完该波次，否则直接新开波次），全程继续受外层边际成本与总费用上限保护。
- **长周期故障退避**：
  - 确定性配置/解析错误（`qfactor mine` 退出码 `1`）立即标记任务为 `failed`，不盲目重试；
  - 网络断开、API 429 限流或 5xx 等临时故障（退出码 `3`）按指数退避（`30s → 60s → 120s → 300s → 600s`）**封顶至 10 分钟长周期持续重试**，直到恢复或用户手动停止；
  - **退避等待期间暂停累加任务活跃运行时长**，并在计算滑动时间窗口时仅基于有效执行时间段，防止断网 1 小时恢复后误判为“整窗 0 产出”而触发误熔断。
- **优雅停止**：触发熔断或用户点击停止时，向子进程发送 `SIGTERM`（借助 `qfactor mine` 接入的 `stop_flag` 完成当前单因子落盘并安全退出），超过宽限期（默认 15s）仍未退出时再调用 `Child::kill()` 兜底回收。

## 4. 独立定价模块与维护事件确认流

### 4.1 分时段定价数据模型（`crates/qsuite-pricing`）

定价模块独立建模服务商报价页与各模型的分时段费率：

- **全局解析 LLM 配置（Web 设置 / 配置文件）**：在 Web 界面全局设置（或 `qsuited.toml`）中统一配置用于解析报价网页的 LLM 参数（`endpoint`、`model`、`api_key`，接口回显时脱敏掩码，不再依赖外部环境变量）。
- **报价源（`PricingSource`）**：`id`、`name`（如 `"DeepSeek Official"`）、`url`（如 `https://api-docs.deepseek.com/zh-cn/quick_start/pricing`）、`auto_sync_enabled`（是否开启定时自动检查）、`sync_interval_secs`（默认 `86400`，即每 24 小时检查一次）、`last_checked_at`、`last_verified_at`。
- **模型分时段价目表（`ModelPriceSchedule`）**：
  - `model`（默认预置 DeepSeek 现役模型 `deepseek-flash`、`deepseek-v4-pro`，同时支持扩展任意其他模型）
  - `currency`（默认 `CNY`，统一按人民币元计价，也兼容 `USD`）
  - `timezone`（固定偏移或标准时区，如 `UTC` 或 `+08:00`）
  - `default_tier: PriceRates`（默认兜底费率，例如闲时 `off_peak`：含 `input_cache_hit_per_1m`、`input_cache_miss_per_1m`、`output_per_1m`，全十进制 `Decimal`）
  - `override_rules: Vec<TierRule>`：按顺序匹配的条件覆盖规则（如忙时 `peak`），每条规则支持：
    - `name`（如 `peak`）
    - `weekdays`（适用星期集合，如 `["mon","tue","wed","thu","fri"]`）
    - `exclude_cn_holidays: bool`（是否排除中国法定节假日，可复用 `qsuite-store` 已有的交易日历或内置节假日配置）
    - `windows: Vec<TimeWindow>`（一天内支持多段起止时间，如 UTC `01:00–04:00` 与 `06:00–10:00`，即北京时间 `09:00–12:00` 与 `14:00–18:00`）
    - `rates: PriceRates`（该规则生效时的三类单价）
- **强校验与手动管理**：每条规则内的时间窗必须合法无冲突、所有单价为合法非负十进制数；兜底 `default_tier` 天然保证全周 7×24 小时 100% 覆盖无空洞。价格默认由网页抓取 + LLM 解析产出并经维护事件确认生效，同时界面支持**手动新增、编辑与删除**任意模型的分时段报价。

### 4.2 网页抓取、LLM 解析与维护事件流

1. **抓取与解析**：支持用户手动点击「同步报价」以及按报价源开关执行的后台定时检查（如每 24 小时一次）。触发后，`qsuite-pricing` 抓取目标 URL 网页 HTML，去除脚本/样式并提取紧凑正文与表格文本，读取全局解析 LLM 配置并复用 `qsuite-llm::OpenAiCompatClient` 提取出 `Vec<ModelPriceSchedule>` 及执行全量校验。
2. **规范化比对与历史审计**：将解析结果按模型名与时段排序规范化，与数据库 `model_pricing` 中该报价源当前生效记录逐字段比对：
   - **完全一致**：更新该报价源的 `last_checked_at` 与 `last_verified_at`，同时在 `maintenance_events` 表写入一条 **`status = "verified"`（自动核验、无需人工确认、不计入待确认红点）**的留痕记录，方便用户随时在维护事件页确认每日定时抓取正常运行；若该报价源此前存在未处理的旧 `pending` 事件，自动将其标记为 `superseded` 关闭；
   - **存在差异或首次抓取**：若该报价源已有未处理的旧 `pending` 事件，先保留历史并将其标记为 `superseded`，再按该报价源生成 **1 条新的 `pending` 维护事件**（`event_type = "pricing_change"`），Diff 中逐模型列出所有变更项。
3. **人工确认生效**：
   - 用户在 Web「维护事件」页面查看待确认事件及逐模型新旧忙时/闲时价格对照；
   - 点击**「确认生效」**：在单个 SQLite 事务中整批原子更新该源下有变动的模型至 `model_pricing` 生效表，并将事件状态标记为 `approved`；
   - 点击**「驳回 / 忽略」**：保留原价目表不变，并将事件状态标记为 `rejected`。

## 5. 持久化存储设计

`qsuited` 使用独立 SQLite 数据库 `<state_dir>/qsuited.db`（开启 `WAL` 模式与 `busy_timeout = 5000ms`），与 `qsuite.db` 解耦，避免任务状态高频写入与子进程因子入库产生写锁竞争。

核心表结构概要：

| 表名 | 核心职责与关键字段 |
| --- | --- |
| `jobs` | 任务主表：`id`, `kind`, `status`, `title`, `stop_reason`, `config_toml_path`, `payload_json`, `pricing_model`, `currency`, `max_cost_per_factor`, `window_secs`, `max_total_cost`, `total_cost`, `total_rounds`, `total_generated`, `total_accepted`, `active_secs`, `waves_completed`, `consecutive_failures`, `current_run_id`, `current_pid`, `log_path`, `error_message`, `created_at`, `started_at`, `finished_at`, `updated_at`。 |
| `mining_round_metrics` | 每轮精确计量表：`id`, `job_id`, `wave_no`, `run_id`, `round_no`, `recorded_at`, `generated`, `accepted`, `gate1_failed`, `gate2_dup`, `hash_dup`, `rejected_syntax`, `input_cache_hit_tokens`, `input_cache_miss_tokens`, `output_tokens`, `pricing_tier`, `round_cost`, `currency`。用于实时滑动时间窗口聚合与前端趋势展示。 |
| `pricing_sources` | 报价抓取源：`id`, `name`, `url`, `auto_sync_enabled`, `sync_interval_secs`, `last_checked_at`, `last_verified_at`, `last_error`, `created_at`, `updated_at`。 |
| `model_pricing` | 当前生效的模型分时段价目表：`model`（主键）, `source_id`（手动创建时为 `NULL`）, `currency`, `timezone`, `tiers_json`, `updated_at`。 |
| `maintenance_events` | 报价事件与存储告警共用此表。`id` 标识单次事件，`event_type` 表示类型，`is_storage_alert` 区分存储告警。除 `status`、`title`、`summary`、`source_id` 外，`payload_json` 保存报价快照与 Diff 或告警诊断，`resolution_note` 记录关闭原因，`created_at`、`updated_at`、`resolved_at` 记录生命周期。 |
| `settings` | 全局键值对配置表：`key`（主键，如 `pricing_parser_llm`）, `value_json`, `updated_at`。 |

- **重启恢复语义**：`qsuited` 启动时自动将 `jobs` 中遗留的 `running` 记录重置回 `queued` 并由调度器自动重新拉起（优先尝试 `--resume <current_run_id>`），实现无人值守续挖。

## 6. HTTP API 契约（v1）

一期面向本机使用，**暂不启用鉴权**，默认监听 `127.0.0.1:7878`。所有接口返回 JSON，错误格式统一为 `{ "error": { "code": "...", "message": "..." } }`。

### 6.1 服务与任务队列接口

| 方法与路径 | 说明 |
| --- | --- |
| `GET /api/health` | 健康探活，返回 `{ "status": "ok" }`。 |
| `GET /api/status` | 服务版本、运行时长、各状态任务计数、并发槽位占用、待确认维护事件数、配置的 `qfactor` 二进制可用性。 |
| `GET /api/jobs` | 分页与筛选任务列表（`status`、`limit`、`offset`），每条包含实时计算的最近时间窗口边际成本快照。 |
| `POST /api/jobs` | 提交新的持续挖掘任务（TOML + `CostPolicy`），返回 `201 Created`。 |
| `GET /api/jobs/{id}` | 任务详情（含配置、累计指标、当前时间窗口花费/产出/单因子边际成本、波次与重试状态）。 |
| `GET /api/jobs/{id}/metrics` | 获取该任务的逐轮 Token 与费用明细（支持按时间范围或 `limit` 查询）。 |
| `POST /api/jobs/{id}/cancel` | 停止排队中或运行中的任务（终态返回 `409 Conflict`）。 |
| `GET /api/jobs/{id}/logs` | 按字节偏移增量拉取日志（`offset`、`limit`），返回 `{ "content", "offset", "next_offset", "file_size", "eof" }`。 |

### 6.2 报价与维护事件接口

| 方法与路径 | 说明 |
| --- | --- |
| `GET /api/settings/pricing-parser` / `PUT /api/settings/pricing-parser` | 读取或更新全局「解析用 LLM」配置（`endpoint`、`model`、`api_key`；GET 响应自动对 `api_key` 掩码脱敏）。 |
| `GET /api/pricing/sources` | 列出已配置的报价抓取源、定时检查开关及上次核验时间。 |
| `POST /api/pricing/sources` | 新增报价源（名称、网页 URL、定时检查开关与间隔）。 |
| `PUT /api/pricing/sources/{id}` / `DELETE /api/pricing/sources/{id}` | 修改或删除报价源。 |
| `POST /api/pricing/sources/{id}/sync` | 立即抓取该网页并用全局解析 LLM 解析比对；一致则静默更新核验时间（并关闭旧 `pending` 为 `superseded`），有差异则将旧 `pending` 置为 `superseded` 并新建 `pending` 维护事件。 |
| `GET /api/pricing/models` | 列出当前生效的全部模型分时段价目表。 |
| `POST /api/pricing/models` / `PUT /api/pricing/models/{model}` / `DELETE /api/pricing/models/{model}` | 手动新增、编辑或删除任意模型的分时段价目表。 |
| `GET /api/maintenance/events` | 列出维护事件，支持按 `pending / verified / approved / rejected / superseded / resolved` 筛选。 |
| `POST /api/maintenance/events/{id}/approve` | 对待确认的报价变动原子更新 `model_pricing` 并返回 `approved`。对待确认的存储告警仅关闭指定 ID，记录人工确认原因并返回 `resolved`。重复确认返回 409。 |
| `POST /api/maintenance/events/{id}/reject` | 驳回待确认的报价变动。存储告警不支持驳回，返回 409。 |

### 6.3 静态前端托管

非 `/api/*` 路径优先服务 `web_dir`（默认 `./web/dist`）下的静态资源，未命中时回退至 `index.html`（SPA 路由）；若前端尚未构建，返回简明提示页，不影响 `/api/*`。

## 7. Web 控制台一期视图（`web/`）

采用 **React + TypeScript + Vite**，视觉风格参考 **Backpack Exchange 暗黑交易终端**（深炭黑层级 `#0E0F14` / `#14151B`、`1px` 极细暗边框、高对比等宽 `tabular-nums` 数字、翡翠绿/珊瑚红克制语义色，无指标卡与冗余装饰），一期包含 3 个核心视图：

1. **挖掘任务（主页面）**
   - 极简顶栏仅包含 `QSuite` 品牌与主导航（含「维护事件」待确认红点计数）。
   - 紧凑单行任务列表：工具栏左侧按状态筛选，右侧提供**「列设置」控件**（支持勾选显示/隐藏列及拖拽/按钮调整列顺序，持久化至 `localStorage`）与**「+ 新建任务」**按钮；默认展示任务、状态、总轮次、**近 1 小时边际成本 / 上限**、有效因子、累计花费 / 上限与停止操作。
   - **新建任务弹窗**：显式选择模型（下拉列表来自当前已生效价目表，作为模型单一信源）、设置单因子边际成本上限、时间窗口（默认 60 分钟）与可选总费用上限，并粘贴 TOML 或填本地路径（TOML 中无需填写 `[llm].model`，若旧文件带有 `model` 字段则提交时由服务端统一以下拉框所选模型覆盖）。
   - **任务详情抽屉**：点击任务行展开，展示当前状态摘要、逐轮 Token（Hit / Miss / Output）与忙/闲时计费明细表、以及增量实时日志。
2. **维护事件页**
   - 按 `待确认 / 自动核验 / 已生效 / 已驳回 / 已取代 / 已关闭 / 全部` 筛选；
   - 每日定时/手动拉取且无变动时留存 `自动核验`（无需确认、不计入红点）；存在变动的待确认事件直接展示逐模型新旧价目表 Diff 对照，提供「确认生效」与「驳回」按钮。
   - 待确认的存储告警保留诊断摘要换行，提供「确认关闭」按钮并说明下次巡检仍有异常会再次告警。操作后刷新列表与顶栏计数。人工确认、巡检恢复和停用巡检关闭的事件均可在「已关闭」中查看原因，详见[存储告警生命周期](storage-architecture.md#62-告警发出与生命周期站内控制面)。
3. **模型报价页**
   - 顶部紧凑配置区：全局「解析用 LLM」设置（`endpoint` / `model` / `api_key` 密码输入）与报价抓取源列表（名称、URL、定时检查开关、上次核验时间、「同步报价」按钮）；
   - 下方直接呈现当前生效的分时段价目表，支持「+ 手动新增模型」、编辑与删除。

## 8. 配置文件与常驻部署（`qsuited.toml` / `systemd` / `launchd`）

### 8.1 维护启动和本机控制

普通配置省略顶层 `maintenance`，仍按原路径自动启动。兼容版的[维护交接](../guides/aliyun-deploy.md#兼容版维护交接)使用同一条 `qsuited --config /data/qsuite/qsuited.toml` 命令。临时覆盖中的 `QSUITE_LOCAL_CONTROL=1` 仅使普通重启后仍能通过本机套接字进入下一次维护，维护状态由挂载目录中的配置决定。

| 操作 | 条件和结果 |
| --- | --- |
| `maintenance prepare --build-id BUILD --database-sha256 SHA` | 旧服务停稳后由交接方在第一次离线读库前固定文件集。独占 home，先按该摘要核文件，再核库、行情和程序文件，原子布防 |
| `maintenance status` | 同 UID 通过 0600 Unix 套接字复核实例锁、启动代次、构建、协议、依赖和配置摘要。返回 `held` 或 `active` 及下次启动是否受限的 `armed` |
| `maintenance activate` | 仅允许本次已验的 `held` 进程。先绑定业务及 worker 端口，再初始化鉴权、写连接、任务恢复和后台服务。收到 `activating` 后仍需核对 `active` 和业务健康 |
| `maintenance finish` | 保持禁自启，原子复原配置、同步目录并复读。交接助手另核同一代次的业务状态和磁盘原件，落盘后最后恢复重启策略 |
| `maintenance drain` | 禁止下次启动接流，停止新请求、新 worker 会话、派发与自动供给。保留已接任务收尾所需的既有会话及鉴权只读行情下载。停稳后重新固定文件集并显式准备下一次维护 |

`held` 期间没有 HTTP、worker、调度器或业务写连接。既不重排持久任务，也不启动同步、价格、计量、维护回收和扩缩容。实例锁和控制套接字只用于本地协调。数据库检查使用已有只读路径，校验迁移序列、校验和与当前版本，实读任务、挖掘、GP 和设置表。还读取行情清单、qworker、Web 入口及显式指定的 LightGBM 库文件。这里只核本地可读性，外部服务不参与验活。普通业务就绪另核 `/api/health` 和 `/api/capabilities`。1 日、5 日挖掘、任务取消、重试和费用结算仍走原逻辑。

布防时先排他保留原文件 `qsuited.toml.normal`，再以同属主、属组和权限原子替换 `qsuited.toml`。临时文件在原字节前加入维护标志、原件身份和数据库证据注释。进程校验实际解析摘要、文件类型、设备、inode、链接数、权限和原件内容。半途退出、缺件、额外硬链接或内容不符均停止。复原时将保留原件移回原路径并复读。不可手改标志、删除原件或将配置原文写入记录。

维护进程只接受停机时固定的主库和旁文件。主库单独存在、主库带完整 WAL 和 SHM 都是合法形态。WAL 中可能包含已返回 201 的请求与最后一笔计量。仅凭版本、表结构或主库完整性无法判断是否缺少已提交事务。准备和签发激活凭据前分别流式复核主库和 WAL 的 SHA-256。短时复核比较文件身份、长度、修改及状态变化时间，并检查 WAL 索引。SQLite 只读连接可以更新 SHM 的读标记，以 root 打开时还可能对 WAL 执行同属主的 `fchown`。仅在受控只读打开前后分别核对 WAL 的变化时间，跨启动发生时间变化时还要重新匹配原 WAL 摘要。进程不会从当前目录重新生成丢失的证据。

交接助手仅在同实例复核后调用 `status --issue-for activate|finish|drain`，将一次性凭据通过受控管道交给相应命令的 stdin。命令同时校验 `--instance-id` 和 `--build-id`。凭据仅在当前进程内有效 60 秒，绑定具体操作，重新签发即替换旧值，不能写入参数、日志、终端或报告。发出操作后丢失响应时，服务端可能已完成状态转换。助手保留意图并禁止重发。发令前后和只读查证的边界见[交接指南](../guides/aliyun-deploy.md#中断与只读查证)。

### 8.2 历史部署示例

- **去环境变量化**：所有原通过环境变量读取的配置（数据目录、数据库路径、LLM API Key 等）统一收口至 QSuite 自身配置文件（如 `qsuited.toml`，建议权限 `0600`）。`qsuited` 自身直接读取配置；拉起 `qfactor` / `qdata` / `qbacktest` 子进程时，统一通过命令行参数（`--data-root`、`--db`、`--api-key` 等）显式传入，避免 `systemd` / `launchd` 后台环境缺少 Shell 环境变量的问题。
- **敏感参数脱敏**：`qsuited` 在落库命令记录或写入调度日志时，自动将 `--api-key` 参数值掩码脱敏为 `***`。
- **异步非阻塞与常驻保活**：`qsuited` 基于 `tokio` 全异步架构，子进程执行与日志采集均非阻塞，不影响 HTTP API、Web 控制台与报价同步响应。项目同时提供 Linux `systemd` 与 macOS `launchd` 常驻服务模板（`deploy/`），配置 `Restart=always` / `KeepAlive=true`，配合重启自动重入队续挖实现完整的无人值守保活闭环：

```toml
[server]
bind = "127.0.0.1:7878"
web_dir = "./web/dist"

[paths]
state_dir = "./.qsuited"
data_root = "./data"
db_path = "./qsuite.db"

[binaries]
qfactor = "qfactor"

[llm]
endpoint = "https://api.deepseek.com/v1"
model = "deepseek-flash"
api_key = "sk-..."

[scheduler]
max_concurrent_jobs = 1
cancel_grace_secs = 15
retry_backoff_secs = [30, 60, 120, 300, 600]
```

## 9. 对 `feat/llm-gen`（`qfactor mine` / `qsuite-llm`）的前置改造清单

待 `feat/llm-gen` 合入 `main` 并同步至 `feat/qsuited` 分支后，需先完成以下 4 项轻量改造（完全向后兼容既有 CLI 行为）：

1. **`qfactor mine` 新增 `--api-key` 命令行参数（去环境变量依赖）**
   - 在 `bins/qfactor/src/mine.rs` 中新增 `--api-key <KEY>` 参数，并在 `LlmConfig` 中支持可选的 `api_key` 配置字段；
   - 解析优先级：`CLI --api-key` > `TOML api_key` > 旧版 `api_key_env` 环境变量（保留向后兼容），使 `qsuited` 可以直接从自身配置文件读取密钥并通过命令行参数透传给 `qfactor mine`。
2. **`qfactor mine` 新增 `--progress-json` 结构化事件流（stderr JSONL）**
   - 在 `MineOrchestrator::run` 创建/恢复 `mining_run` 后触发回调，向 stderr 输出一行 `run_started` JSON 事件（含 `run_id`、`model`、`timestamp`）；
   - 每轮结束后输出一行 `round_completed` JSON 事件，包含 `run_id`、`round_no`、`timestamp`（UTC RFC3339）、`generated`、`accepted`、各类拒绝计数，以及精确拆分后的 `input_cache_hit_tokens`、`input_cache_miss_tokens`、`output_tokens`。
   - 在 `crates/qsuite-llm/src/client.rs` 解析响应 `usage` 时，除已有的 `prompt_cache_hit_tokens` / `cached_tokens` 外，优先读取 `prompt_cache_miss_tokens`（缺失时按 `prompt_tokens.saturating_sub(cached_tokens)` 计算），保证 DeepSeek 与标准 OpenAI 兼容接口均精确计量。
3. **`qfactor mine` 接入 `SIGTERM` / `SIGINT` 优雅停止信号**
   - 在 `bins/qfactor/src/mine.rs` 中将系统 `SIGTERM` / `SIGINT` 信号绑定到 `MineOrchestrator` 已预留的 `stop_flag: Arc<AtomicBool>`，使 `qsuited` 触发熔断或人工停止发出 `SIGTERM` 时，子进程能安全完成当前候选落盘并将 `mining_runs.status` 标记为 `stopped` 后退出。
4. **复用 `qsuite-llm::OpenAiCompatClient`**
   - `crates/qsuite-pricing` 直接复用 `qsuite-llm` 已有客户端执行报价网页正文到结构化 JSON 价目表的解析调用，避免重复实现 HTTP 重试与鉴权逻辑。
