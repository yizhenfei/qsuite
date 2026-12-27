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
   - `research` 仅可向活跃靶场提交结构化申请单、查询/等待/撤回本人申请；真实 `jobs` 与 `tasks(kind='mining')` 默认在 `Admin` 显式批准时由服务端单事务合成并创建；当目标模型所属供应商配置为「免审批（`llm_providers.requires_approval = 0`）」时，`POST /api/mining-arenas/{target}/llm-proposals` 在同一 `write_tx` 事务内复核模型与供应商凭据就绪后自动审批（`status='approved'`、`reviewer_subject='auto'`、`review_note='auto-approved'`，脱敏文案严禁暴露供应商 ID、协议或配置键名）并直接创建启动单波次挖掘任务，同时在 `GET /api/tasks*` 与 `POST /api/tasks/{id}/cancel` 中仅向提交者本人开放该免审批挖掘任务的查看与取消；`POST /api/jobs`、`GET/POST /api/jobs/{id}*`、`GET /api/llm/models|providers`、`GET /api/settings/mining` 继续严格 `AdminOnly`。
2. **保留 `batch_size = 8` 与双层硬止损（`max_candidates` + `max_waves = 1`）**：
   - `LlmConfig.batch_size` 维持默认 `8`，不因小预算牺牲单轮批量去重效率与前缀缓存摊薄；
   - `BudgetConfig` 新增可选 `max_candidates: Option<usize>`。`MineOrchestrator::run_with_hooks` 在恢复路径上先完成已持久化待评候选的评测，并以 `mining_attempts` 实际持久化计数为权威真源核算预算；当 `max_candidates` 与 `max_rounds` 同轮触发时优先记录 `"max_candidates_reached"`，且绝不丢弃当轮已评估的合规因子；
   - `jobs` 表新增可空列 `max_waves`（`>= 1`）。`JobManager::run_job_inner` 在每次 `complete_wave` 后校验 `waves_completed >= max_waves`，到达上限后直接以该波次的 `stop_reason`（缺省 `"max_waves_reached"`）正常结束任务，彻底杜绝自动接力跑批；所有经审批创建的定向挖掘任务强制锁定 `max_waves = 1`。
3. **纯软提示引导（不裁剪 `firewall.rs` 允许字段表）**：
   - 基本面（`fundamental`）与事件（`event`）因子往往需要与 `close` / `cap` / `amount` 等基础价量、市值字段做比值或标准化。若在 AST 层硬拦截未选中族系，容易误杀合理跨族系经济公式。
   - 因此保留 `firewall.rs` 既有允许字段全集，将 `topic`、`preferred_field_groups`、`guidance_notes` 与目标约束格式化为结构化 `Targeted Research Brief` 注入 opening prompt 的 `Task guidance:` 段落。
   - `preferred_field_groups` 校验统一采用全仓规范的 13 个 `snake_case` 族系名（`ohlcv`, `benchmark`, `industry`, `cap_valuation`, `fundamental`, `flow_margin`, `intraday`, `ownership`, `event`, `etf`, `crypto_orderflow`, `crypto_perp`, `crypto_sentiment`）。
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
| `POST /api/mining-arenas/{target}/llm-proposals` | `403` | 允许 | 允许 | 仅允许活跃靶场；若目标模型所属供应商 `requires_approval = 0` 则单事务自动审批并启动单波次任务 |
| `GET /api/llm-proposals` | 允许（全部） | 仅本人 | 允许（全部） | `Research` 强制按 `submitted_by` 过滤 |
| `GET /api/llm-proposals/{id}` | 允许 | 仅本人（他人 `404`） | 允许 | 附脱敏 `job_progress`，无凭据/端点 |
| `POST /api/llm-proposals/{id}/cancel` | `403` | 仅本人（他人 `404`） | 允许 | `pending` 直撤；`approved` 活跃任务级联取消（保留本人已批提案异常止损，并含非活跃运行态任务防悬挂收尾） |
| `GET /api/tasks*`、`POST /api/tasks/{id}/cancel`（`kind=mining`） | 列表 `200`（过滤不可见的 `mining` 任务）；详情/事件 `404`；取消 `403` | 仅本人提交 + 免审批供应商 + 关联提案 | 允许 | 继续隐藏 token/cost 敏感字段；他人/管理员/`requires_approval=1` 任务仍返回 `404`（列表过滤）；`qsuite tasks wait` 仅对 `kind=mining` 且 `/api/jobs/{id}` 返回 `403` 时回退输出任务摘要 |
| `POST /api/llm-proposals/{id}/approve` | `403` | `403` | 允许 | 严格 `AdminOnly`；单事务复核凭据并建 `jobs`/`tasks` |
| `POST /api/llm-proposals/{id}/reject` | `403` | `403` | 允许 | 严格 `AdminOnly` |
| `GET/POST /api/jobs*`、`GET/POST/PUT/DELETE /api/llm/providers*`、`GET /api/llm/models`、`GET /api/settings/mining` | `403` | `403` | 允许 | 维持既有 `AdminOnly` 不变 |

---

## 3. SQLite 逻辑 DDL（`jobs` 命名空间 Migration v22）

```sql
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

## 4. 审批事务与白名单合成契约

`POST /api/llm-proposals/{id}/approve` 在单次 `SqlitePool::write_tx`（`IMMEDIATE`）事务中原子执行：
1. 读取申请单，校验 `status == 'pending'`（否则返回 `409 Conflict`）；
2. 校验关联靶场 `mining_arenas.status == 'active'`（已归档返回 `409 Conflict`）；
3. 解析审批模型：优先 `approve.model_id` → 其次 `proposal.requested_model_id` → 回退站点配置默认可用模型（按 `llm_models` 排序首个模型）；
4. 从 `MiningDefaults` 构造纯白名单 `MineConfig`：
   - `[eval]` 强制覆写为靶场 7 字段；
   - `[llm]` 注入模型默认参数、审批覆写的 `batch_size`（缺省维持默认 `8`）与 `format_targeted_research_brief(...)` 生成的 `extra_prompt`，剔除 `endpoint`/`model`/`api_key`/`api_key_env`；
   - `[complexity_gate]` 与 `[quality_gate].max_two_sided_turnover` 按 `min(default, requested)` 单调收紧；
   - `[budget].max_candidates = Some(effective_max_candidates)`（范围 `1..=1000`），`[budget].max_rounds` 采用显式值或按 `ceil(max_candidates / batch_size) + 2` 兜底；
5. 写入 `tasks(kind='mining', submitted_by=proposal.submitted_by)` 与 `jobs(..., max_waves=1)`，更新申请单为 `approved` 并落库 `approved_model_id`、`job_id`、`task_id`、`reviewer_subject`、`review_note`、`reviewed_at`；
6. 事务提交后唤醒调度器与弹性扩缩容循环。

---

## 5. CLI 与 Web 控制台接口

### 5.1 远程 CLI（`qsuite llm-mine`）
- `qsuite llm-mine propose --arena <target> --topic <text> [--title <text>] [--prefer-groups <g1,g2>] [--guidance <text>] [--max-candidates <n>] [--max-rounds <n>] [--max-turnover <f>] [--max-ast-nodes <n>] [--max-ast-depth <n>] [--max-total-cost <usd>]`
- `qsuite llm-mine list [--status <status>] [--arena <target>] [--limit <n>]`
- `qsuite llm-mine show <proposal_id>`
- `qsuite llm-mine wait <proposal_id> [--interval <secs>]`
- `qsuite llm-mine cancel <proposal_id>`
- `qsuite llm-mine approve <proposal_id> [--model-id <id>] [--max-candidates <n>] [--max-total-cost <usd>] [--max-output-tokens <n>] [--note <text>]`
- `qsuite llm-mine reject <proposal_id> --note <text>`

### 5.2 Web 控制台（`web/src/components/JobsView.tsx`）
- 遵循极简降噪准则：当待审 `pending` 申请数为 `0` 时不渲染占位卡片、不占据主屏空间；
- 当存在待审申请时，在挖掘任务视图顶部展示轻量「定向挖掘审批」卡片（主题、靶场、偏好族系、预算上限、提交人），点击进入审批弹窗选择模型、微调预算后一键批准或填写理由驳回。
