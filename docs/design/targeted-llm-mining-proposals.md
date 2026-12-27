# 受控定向 LLM 因子挖掘与逐单审批架构设计

本文档固化 QSuite「受控定向 LLM 因子挖掘与逐单审批（Targeted LLM Factor Mining Proposals）」的技术架构、状态机、SQLite 逻辑 DDL、执行引擎止损与提示词契约、HTTP API 与 RBAC 授权边界、远程 CLI 及 Web 控制台最小交互规范。

相关既有设计参见：[全局因子库与挖掘靶场](global-factor-mining.md)、[LLM 自动因子挖掘](llm-gen.md)、[远程研究命令与服务端授权](research-cli-and-api.md)、[GP 演化挖掘](gp-mining.md)。

---

## 1. 设计目标与核心取舍（Design Rationale）

### 1.1 问题背景
1. 现有 `POST /api/jobs` 直接接受自由格式 `config_toml` 与服务端本地 `config_path`，并支持触发外部 LLM API 计费和无限波次自动接力，因而被 `qsuited` RBAC 严格限定为 `AdminOnly`。
2. 研究侧（`research` 角色与外部研究仓库 Agent）希望针对已存在的闭合挖掘靶场（`MiningArena`）提出定向探索主题（如低换手盈利成长与业绩超预期）、偏好字段族系与换手/复杂度约束，但不能直接暴露 `POST /api/jobs`、供应商配置或任何绕过靶场截止日期的能力。

### 1.2 关键架构取舍
1. **逐单审批解耦（独立 `llm_mining_proposals` 表，严禁与 `mining_requests` 撞名）**：
   - `mining_requests` 已用于 LLM 轮次请求幂等日志与中断核对（Migration v16），因此定向挖掘申请单单独建模为 `llm_mining_proposals`。
   - 审批阶段采用**纯只读一键审批（零参数覆写）**：`research` 通过脱敏 `GET /api/capabilities`（`llm_mining.models`，含 `requires_approval` 策略位）发现当前已配置凭据的可用模型，在 `propose` 阶段显式填齐 `--model-id` 及可选的 `reasoning_effort`、`temperature`、`batch_size`、预算与收紧约束；管理员在审批时仅核对只读参数汇总并点击批准或驳回（附原因让 `research` 重提），保证审批前后参数唯一真源。
   - 当目标模型所属供应商配置为「免审批（`llm_providers.requires_approval = 0`）」时，`POST /api/mining-arenas/{target}/llm-proposals` 在同一 `write_tx` 事务内复核模型与供应商凭据就绪并按提案显式参数合成配置后自动审批（`status='approved'`、`reviewer_subject='auto'`、`review_note='auto-approved'`，脱敏文案严禁暴露供应商 ID、协议或配置键名）并直接创建启动单波次挖掘任务，同时在 `GET /api/tasks*` 与 `POST /api/tasks/{id}/cancel` 中仅向提交者本人开放该免审批挖掘任务的查看与取消；
   - `POST /api/jobs`、`GET/POST /api/jobs/{id}*`、`GET/POST/PUT/DELETE /api/llm/providers*`、`GET /api/llm/models`、`GET /api/settings/mining` 继续严格 `AdminOnly`，绝不向 `research` 暴露密钥、脱敏 Key、endpoint URL、宿主机路径或抓价源。
2. **保留 `batch_size = 8` 与双层硬止损（`max_candidates` + `max_waves = 1`）**：
   - `LlmConfig.batch_size` 维持默认 `8`，不因小预算牺牲单轮批量去重效率与前缀缓存摊薄；
   - `BudgetConfig` 新增可选 `max_candidates: Option<usize>`。`MineOrchestrator::run_with_hooks` 在恢复路径上先完成已持久化待评候选的评测，并以 `mining_attempts` 实际持久化计数为权威真源核算预算；当 `max_candidates` 与 `max_rounds` 同轮触发时优先记录 `"max_candidates_reached"`，且绝不丢弃当轮已评估的合规因子；
   - `jobs` 表新增可空列 `max_waves`（`>= 1`）。`JobManager::run_job_inner` 在每次 `complete_wave` 后校验 `waves_completed >= max_waves`，到达上限后直接以该波次的 `stop_reason`（缺省 `"max_waves_reached"`）正常结束任务，彻底杜绝自动接力跑批；所有经审批创建的定向挖掘任务强制锁定 `max_waves = 1`。
3. **软偏好引导 + 可选硬护栏（零协议变更、`PROTOCOL_VERSION` 保持 `50`）**：
   - `preferred_field_groups` 保留软偏好语义：基本面（`fundamental`）与事件（`event`）因子常需与 `close` / `cap` / `amount` 做比值或标准化，因此未选中的族系不默认封禁，而是经 `Targeted Research Brief` 注入 opening prompt；
   - `excluded_field_groups` 提供可选的**规范族系硬排除**：校验与 `preferred_field_groups` 互斥（交集返回 `400`），CLI 严格区分省略与显式空值（显式传入 `--exclude-groups " "` / `",,"` / `""` 或含空白项直接本地报错非零退出且零写入，`--prefer-groups` 同口径；HTTP 对含空白项返回 `400`）；同步写入控制面 `[llm].exclude_field_groups`（默认空省略，保持历史 `config_hash` 零漂移），一方面从系统提示词 `Allowed fields` / `Allowed functions`（排除 `industry` 时同步剔除 3 个 `cs_ind_neutralize_*` 算子）、`Typing rules`、数据陷阱说明、TOML 示例、Opening prompt 机制建议、Targeted Research Brief 基线允许说明及 `LibraryCoverageStats` 中按最终生效配置动态过滤，确保被禁族系零残留，另一方面在 `MineOrchestrator::precheck` 紧跟 `check_factor_for_market` 检查 `CheckedFactor.field_groups`，命中即走 `Precheck::Rejected` → `audit_rejection`（仅落 `mining_attempts`，不入 `EvalCandidatesBatch`、不落 `factors`、不触发全局发现水印收紧，向 LLM 反馈清晰 `disallowed field group(s)`）；
   - `auto_flip_sign = false`（CLI `--no-auto-flip`）直接复用现有 `QualityGateConfig.auto_flip_sign`（单调语义 `base && requested.unwrap_or(true)`，0 协议变更），同步约束 `should_trigger_window_probe` 不再对负 IC 触发无谓探测，并调整系统提示词明确关闭自动翻号；
   - `min_corr_vol` / `min_corr_size`（范围 `[-1.0, 1.0]` 有限值，提示词中按真实精确小数输出不做四舍五入）作为控制面专属 `[style_gate]` 在 `MiningSession::evaluate` 收到 `EvalCandidatesBatch` 报告后（`FactorEvalReport.research` 已由 `qworker` 无条件产出 `corr_vol` / `corr_size`）统一执行 `evaluate_style_gate`（天然覆盖主评、窗口探测与等价表达式重评三路径；缺失/非有限/`< floor` 均判失败，置 `verdict.passed = false` 且清零 `fingerprint = None`、保留 worker stash 清理键，绝不落 `Accepted`、不写 `factors` reserve、不触发全局水印收紧），并通过 `SanitizedOutcome::QualityFailed.style_failures`（`low_corr_vol` / `low_corr_size`）反馈给 LLM，**0 `PROTOCOL_VERSION` 变更、0 `qsuite-worker-proto` 改动**；跨市场防呆与站点默认值继承限制：`crypto` 拒绝 `min_corr_vol`/`min_corr_size`（`400`），`all-etf` 拒绝 `min_corr_size`（`400`，允许 `min_corr_vol`）；站点 `MiningDefaults` 中若配置了 `[style_gate]` 门槛，所有提案均按单调只严不松原则继承该默认值且不可放宽，且**人工审批提案与免审提案在写入 `llm_mining_proposals` 表之前均统一执行 `synthesize_targeted_mine_config` 完整校验**——若站点默认值携带对 `crypto` 或 `all-etf` 不适用的风格门槛，建单接口立即返回 `400 Bad Request` 且零落盘（建议站点默认值保持跨市场中性，风格门槛按单条提案显式配置）；
   - `preferred_field_groups` 与 `excluded_field_groups` 校验统一采用全仓规范的 13 个 `snake_case` 族系名（`ohlcv`, `benchmark`, `industry`, `cap_valuation`, `fundamental`, `flow_margin`, `intraday`, `ownership`, `event`, `etf`, `crypto_orderflow`, `crypto_perp`, `crypto_sentiment`），并通过 `GET /api/capabilities` 的 `llm_mining.canonical_field_groups` 只读暴露。
4. **单调收紧换手/复杂度、单事务读配置与多币种/多市场契约**：
   - 审批合成 `MineConfig` 在同一 `IMMEDIATE` 写事务内读取最新 `MiningDefaults` 与 `usd_to_cny`（杜绝 TOCTOU 竞态）；先继承所选模型默认参数再按 `MiningDefaults::fill_missing` 补齐站点默认项；申请单中的 `max_two_sided_turnover`、`max_ast_nodes`、`max_ast_depth` 仅按 `min(default_limit, requested)` 单调收紧；其他 Gate 1/2 质量与去重门槛绝不允许放宽；
   - 申请单 `max_total_cost` 统一按 USD 十进制字符串透传并存储；若审批绑定 `CNY` 计价模型，则按事务内最新 `usd_to_cny` 汇率折算写入 `jobs.max_total_cost`；
   - `eval` 契约在提交层、执行层与入库层三重锁死，并兼容 `cn_a` 与 `crypto`（如 `BTCUSDT.BINANCE`）靶场；入库层 `archive_arena_eval` 对起止日期执行真实交易日窗口包含校验（`start_date >= arena.start_date && end_date <= arena.end_date && start_date <= end_date`，兼容节假日/周末边界）并对 `universe`、`benchmark`、`min_list_days`、`neutralize`、`exec_price`（以及 `market`、加密 `bar_interval`/`fee_bps`/`instruments`）执行逐项全等拦截；新产出因子自动标注 `source = 'llm'` 并继承 `discovery_end_date = arena.end_date`。

---

## 2. 申请单状态机与权限拓扑

```mermaid
stateDiagram-v2
    [*] --> pending: POST /api/mining-arenas/{target}/llm-proposals (provider.requires_approval = 1)
    [*] --> approved: POST /api/mining-arenas/{target}/llm-proposals (provider.requires_approval = 0, single write_tx auto-launch)
    pending --> cancelled: POST /api/llm-proposals/{id}/cancel (Submitter Research / Admin)
    pending --> rejected: POST /api/llm-proposals/{id}/reject (AdminOnly)
    pending --> approved: POST /api/llm-proposals/{id}/approve (AdminOnly, single write_tx)
    approved --> cancelled: POST /api/llm-proposals/{id}/cancel (linked job active -> cascade cancel)
    rejected --> [*]
    cancelled --> [*]
```

| 路由 | `ReadOnly` | `Research` | `Admin` | 说明 |
| --- | :---: | :---: | :---: | --- |
| `GET /api/capabilities` | 允许 | 允许 | 允许 | 附脱敏 `llm_mining.models`（仅返回已配凭据的可用模型，含 `requires_approval` 布尔策略位，零密钥/URL/路径） |
| `POST /api/mining-arenas/{target}/llm-proposals` | `403` | 允许 | 允许 | 仅允许活跃靶场；必填可用 `requested_model_id`，支持 `reasoning_effort`/`temperature`/`batch_size`；若目标模型所属供应商 `requires_approval = 0` 则单事务自动审批并启动单波次任务 |
| `GET /api/llm-proposals` | 允许（全部） | 仅本人 | 允许（全部） | `Research` 强制按 `submitted_by` 过滤；附模型只读回显与生效参数 |
| `GET /api/llm-proposals/{id}` | 允许 | 仅本人（他人 `404`） | 允许 | 附脱敏 `job_progress` 与生效参数，无凭据/端点 |
| `POST /api/llm-proposals/{id}/cancel` | `403` | 仅本人（他人 `404`） | 允许 | `pending` 直撤；`approved` 活跃任务级联取消（保留本人已批提案异常止损，并含非活跃运行态任务防悬挂收尾） |
| `GET /api/tasks*`、`POST /api/tasks/{id}/cancel`（`kind=mining`） | 列表 `200`（过滤不可见的 `mining` 任务）；详情/事件 `404`；取消 `403` | 仅本人提交 + 免审批供应商 + 关联提案 | 允许 | 继续隐藏 token/cost 敏感字段；他人/管理员/`requires_approval=1` 任务仍返回 `404`（列表过滤）；`qsuite tasks wait` 仅对 `kind=mining` 且 `/api/jobs/{id}` 返回 `403` 时回退输出任务摘要 |
| `POST /api/llm-proposals/{id}/approve` | `403` | `403` | 允许 | 严格 `AdminOnly`；严格单值 JSON 对象（拒绝数组与尾随字符），仅允许 `review_note` 与只读防漂移 `expected_config_hash`（400 优先于 409），单事务内重验模型与凭据后建 `jobs`/`tasks` |
| `POST /api/llm-proposals/{id}/reject` | `403` | `403` | 允许 | 严格 `AdminOnly` |
| `GET /api/factors`、`GET /api/mining-arenas/{target}/factors`、`GET /api/mining-arenas/{target}/rejections` | 允许（全量血缘） | 本体 `ReadAll`；血缘按真实任务归属裁剪 | 允许（全量血缘） | 含全局无筛选与按 `proposal_id`/`job_id` 筛选均返回只读 `job_id`/`proposal_id`；`Research` 角色核验 `jobs`/`llm_mining_proposals`/`tasks` 真实任务归属（不盲信 `origin`），仅可见本人提案的 LLM 双 ID 与纯 GP/GRU 的 `job_id`，他人提案或管理员直提任务（含跨来源补写）一律脱敏为 `null`，筛选复用同谓词返回空集（零存在性 Oracle） |
| `GET/POST /api/jobs*`、`GET/POST/PUT/DELETE /api/llm/providers*`、`GET /api/llm/models`、`GET /api/settings/mining` | `403` | `403` | 允许 | 维持既有 `AdminOnly` 不变 |

---

## 3. SQLite 逻辑 DDL（`jobs` 命名空间 Migration v22 + v23 + v24 + v25 + v26）

Migration v22 建立 `llm_mining_proposals` 主表与 `jobs.max_waves` 列；Migration v23（`llm_provider_requires_approval`）为 `llm_providers` 幂等追加 `requires_approval` 列并将存量 `codex_cli` 初始化为 `0`；Migration v24（`llm_proposal_model_params`）向后兼容幂等追加 4 列（历史行平滑默认 `NULL` / `model_explicit = 0`）；Migration v25（`llm_proposal_guards`）向后兼容幂等追加 4 列硬护栏配置（历史行默认 `NULL`）：

```sql
-- v24: llm_proposal_model_params
ALTER TABLE llm_mining_proposals ADD COLUMN reasoning_effort TEXT;
ALTER TABLE llm_mining_proposals ADD COLUMN temperature REAL CHECK (temperature IS NULL OR (temperature >= 0.0 AND temperature <= 2.0));
ALTER TABLE llm_mining_proposals ADD COLUMN batch_size INTEGER CHECK (batch_size IS NULL OR (batch_size >= 1 AND batch_size <= 128));
ALTER TABLE llm_mining_proposals ADD COLUMN model_explicit INTEGER NOT NULL DEFAULT 0 CHECK (model_explicit IN (0, 1));

-- v25: llm_proposal_guards
ALTER TABLE llm_mining_proposals ADD COLUMN excluded_field_groups_json TEXT;
ALTER TABLE llm_mining_proposals ADD COLUMN auto_flip_sign INTEGER CHECK (auto_flip_sign IS NULL OR auto_flip_sign IN (0, 1));
ALTER TABLE llm_mining_proposals ADD COLUMN min_corr_vol REAL CHECK (min_corr_vol IS NULL OR (min_corr_vol >= -1.0 AND min_corr_vol <= 1.0));
ALTER TABLE llm_mining_proposals ADD COLUMN min_corr_size REAL CHECK (min_corr_size IS NULL OR (min_corr_size >= -1.0 AND min_corr_size <= 1.0));
```

完整表结构：
ALTER TABLE jobs ADD COLUMN max_waves INTEGER CHECK (max_waves IS NULL OR max_waves >= 1);

CREATE TABLE llm_mining_proposals (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    mining_arena_id             INTEGER NOT NULL REFERENCES mining_arenas(id),
    status                      TEXT NOT NULL DEFAULT 'pending'
                                    CHECK (status IN ('pending', 'approved', 'rejected', 'cancelled')),
    submitted_by                TEXT,
    submitted_by_subject        TEXT NOT NULL,
    title                       TEXT,
    topic                       TEXT NOT NULL,
    preferred_field_groups_json TEXT,
    guidance_notes              TEXT,
    max_two_sided_turnover      REAL CHECK (max_two_sided_turnover IS NULL OR (max_two_sided_turnover > 0.0 AND max_two_sided_turnover <= 2.0)),
    max_ast_nodes               INTEGER CHECK (max_ast_nodes IS NULL OR max_ast_nodes >= 4),
    max_ast_depth               INTEGER CHECK (max_ast_depth IS NULL OR max_ast_depth >= 2),
    max_candidates              INTEGER NOT NULL CHECK (max_candidates >= 1 AND max_candidates <= 1000),
    max_rounds                  INTEGER CHECK (max_rounds IS NULL OR max_rounds >= 1),
    max_total_cost              TEXT,
    max_total_output_tokens     INTEGER CHECK (max_total_output_tokens IS NULL OR max_total_output_tokens >= 1),
    requested_model_id          INTEGER REFERENCES llm_models(id) ON DELETE SET NULL,
    approved_model_id           INTEGER REFERENCES llm_models(id) ON DELETE SET NULL,
    job_id                      INTEGER REFERENCES jobs(task_id) ON DELETE SET NULL,
    task_id                     TEXT,
    reviewer_subject            TEXT,
    review_note                 TEXT,
    reviewed_at                 TEXT,
    created_at                  TEXT NOT NULL,
    updated_at                  TEXT NOT NULL
);

CREATE INDEX idx_llm_mining_proposals_status_created
    ON llm_mining_proposals(status, created_at DESC);
CREATE INDEX idx_llm_mining_proposals_submitter
    ON llm_mining_proposals(submitted_by, created_at DESC);
CREATE INDEX idx_llm_mining_proposals_arena
    ON llm_mining_proposals(mining_arena_id, created_at DESC);
-- Migration v26 (llm_mining_proposals_job_id_index):
CREATE INDEX idx_llm_mining_proposals_job_id
    ON llm_mining_proposals(job_id) WHERE job_id IS NOT NULL;
```

> 注：`jobs` 表主键在 Migration v16 后已收敛为 `task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id)`，故 `llm_mining_proposals.job_id` 外键引用 `jobs(task_id)`，`task_id` 列保存对应的字符串任务标识便于跨系统追踪。

### 3.1 供应商免审批配置（`llm_providers.requires_approval`）

```sql
ALTER TABLE llm_providers
    ADD COLUMN requires_approval INTEGER NOT NULL DEFAULT 1 CHECK(requires_approval IN (0, 1));
UPDATE llm_providers SET requires_approval = 0 WHERE protocol = 'codex_cli';
```

- 仅在一次性迁移中将存量 `codex_cli` 供应商初始化为免审批（`0`），其余存量与后续新建供应商未显式传入时默认均为 `1`（需审批）；
- 运行期所有自动审批与统一任务面放行判断 100% 严格读取 `llm_providers.requires_approval`，禁止硬编码协议类型判断；管理员可在 Web「模型与定价」编辑供应商弹窗或 `PUT /api/llm/providers/{id}` 实时切换（前端未改勾选框时省略 `requires_approval` 字段以防并发保存覆盖）。
- 免审批自动审批与人工审批共用写事务内模型与供应商凭据就绪复核，凭据缺失或模型已删除时一律返回 `400 Bad Request` 并整事务回滚；自动审批写入的 `review_note` 固定为脱敏文案 `"auto-approved"`，不向任何角色暴露供应商 ID、协议名或内部配置键名。

---

## 4. 审批事务、防漂移与白名单合成契约

- **创建即固化有效执行参数**：`POST /api/mining-arenas/{target}/llm-proposals` 在写事务内核验锁定模型及所属供应商凭据就绪后，将解析出的有效 `reasoning_effort`、`temperature`、`batch_size`、`max_rounds` 直接快照落库，避免后续修改模型/站点默认值导致待批提案漂移。
- **已批历史不可变回显与只读状态字段**：`LlmMiningProposalRecord` 返回 `model_available`、`model_unavailable_reason`（脱敏且零宿主机路径）与 `effective_config_hash`（SHA-256 摘要）；已批提案（`status = 'approved'`）的 `effective_*` 参数直接回显自关联作业实际落盘的 `jobs.config_toml`，确保历史审计永久不失真。
- **严格单值 JSON 对象解析**：`approve` / `reject` / `cancel`（及 `propose`）均强制单值 JSON 对象解析（空体在 `approve`/`reject`/`cancel` 视作 `{}`），拒绝数组（`[]`、`["note"]`）、原始类型、尾随字符/第二个 JSON 值及任何未知或改参字段，统一返回 `422 Unprocessable Entity` 且零副作用。

`POST /api/llm-proposals/{id}/approve` 仅接收 `{ "review_note"?: string, "expected_config_hash"?: string }`，在单次 `SqlitePool::write_tx`（`IMMEDIATE`）事务中原子执行（**错误优先级：400 优先于 409**）：
1. 获取写锁后，在同一事务内重新读取供应商凭据就绪态、站点 `MiningDefaults`、`usd_to_cny` 与申请单记录，校验 `status == 'pending'` 与关联靶场 `mining_arenas.status == 'active'`（否则返回 `409 Conflict`）；
2. **先校验锁定模型、凭据与最终执行配置（400 优先于 409）**：读取 `proposal.requested_model_id` 并确认模型存在、所属 `llm_providers` 凭据有效且 `synthesize_targeted_mine_config` 合成合法（若写锁等待期间模型被删、Key 被清空或模型参数不再兼容，即使同时携带了旧 `expected_config_hash`，仍严格优先返回 `400 Bad Request`，绝不静默切换模型或建单）；仅对升级前已存在且 `requested_model_id IS NULL AND model_explicit = 0` 的历史遗留 `pending` 提案平滑回落至默认可用模型；
3. **再比对基于最终执行配置生成的 `effective_config_hash`（409 防漂移）**：基于第 2 步产出的完整最终执行配置（含靶场截止日与约束、模型 `max_tokens`、空/非空 `reasoning_effort`、实际收紧后的 `max_ast_nodes`/`max_ast_depth`/`max_two_sided_turnover`、`temperature`、`batch_size`、预算与币种折算等）计算规范化 SHA-256 摘要；若请求携带 `expected_config_hash` 且不一致，立即返回 `409 Conflict`（零建单、保持 `pending`）；Web 审批弹窗保留原已审快照与「载入最新配置并重新确认」按钮不静默覆盖（防止双击误批），仅在用户显式点击重新确认后更新快照；若同时检测到 `!model_available` 则优先保留并展示凭据/模型失效原因，绝不被 409 提示覆盖；
4. 列表/详情返回的展示字段（`effective_reasoning_effort`、`effective_temperature`、`effective_batch_size`、`effective_max_rounds`、`effective_max_ast_nodes`、`effective_max_ast_depth`、`effective_max_two_sided_turnover`）与 `effective_config_hash` 100% 同源于 `synthesize_targeted_mine_config`（已批提案直读已落盘 `jobs.config_toml`），确保所见即执行、历史回显零漂移；
5. 写入 `tasks(kind='mining', submitted_by=proposal.submitted_by)` 与 `jobs(..., max_waves=1)`，更新申请单为 `approved` 并落库 `approved_model_id`、`job_id`、`task_id`、`reviewer_subject`、`review_note`、`reviewed_at`；
6. 事务提交后唤醒调度器与弹性扩缩容循环。

---

## 5. CLI 与 Web 控制台接口

### 5.1 远程 CLI（`qsuite llm-mine`）
- `qsuite llm-mine models [--json]`（读取 `GET /api/capabilities` 脱敏模型表，展示 `requires_approval` 审批策略列 `auto`/`required`）
- `qsuite llm-mine propose --arena <target> --topic <text> --model-id <id> [--title <text>] [--prefer-groups <g1,g2>] [--exclude-groups <g1,g2>] [--no-auto-flip] [--min-corr-vol <f>] [--min-corr-size <f>] [--guidance <text>] [--reasoning-effort <level>] [--temperature <f>] [--batch-size <1..=128>] [--max-candidates <n>] [--max-rounds <n>] [--max-turnover <f>] [--max-ast-nodes <n>] [--max-ast-depth <n>] [--max-total-cost <usd>] [--max-output-tokens <n>]`
- `qsuite llm-mine list [--status <status>] [--arena <target>] [--limit <n>]`
- `qsuite llm-mine show <proposal_id>`
- `qsuite llm-mine wait <proposal_id> [--interval <secs>]`
- `qsuite llm-mine cancel <proposal_id>`
- `qsuite llm-mine approve <proposal_id> [--note <text>]`
- `qsuite llm-mine reject <proposal_id> --note <text>`

### 5.2 Web 控制台（`web/src/components/JobsView.tsx` & `LlmProposalsCard.tsx`）
- 遵循极简降噪准则：当待审 `pending` 申请数为 `0` 时不渲染占位卡片、不占据主屏空间；
- 当存在待审申请时，在挖掘任务视图顶部展示轻量「定向挖掘审批」卡片（主题、靶场、执行模型与推理/批大小摘要、预算与参数、提交人），点击进入三段式弹性布局纯只读审批弹窗（`max-h-[85vh] flex flex-col overflow-hidden` 外壳、固定顶部标题栏 `shrink-0`、独立滚动中间参数与备注区 `flex-1 min-h-0 overflow-y-auto break-words`、永久吸底操作栏 `shrink-0 border-t`），核对完整锁定参数后自动携带 `effective_config_hash` 一键批准（若参数漂移返回 `409` 则自动刷新并提示重新核对）；当 `model_available = false` 时禁用批准按钮并展示脱敏失效原因，同时保留驳回功能。
