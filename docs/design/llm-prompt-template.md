# LLM Prompt 模块库、模板组装与效果评测设计

> **部分设计已被替代**。旧命令、凭据示例与调度流程以[远程 CLI](external-repo-cli.md)、[主节点配置](../../qsuited.toml.example)、[控制面与恢复](control-plane-and-recovery.md)为准。历史示例仅供追溯。

## 1. 背景与目标

当前因子挖掘每轮发给 LLM 的提示词（`System`、首轮 `Opening User`、后续轮次 `Follow-up User`）由 `qsuite-llm` 硬编码拼接而成，在实际迭代中暴露出三个痛点：

1. **无法精细化开关与回退单段策略**：随着挖掘深入，我们需要不断引入新的领域提示（如单窗口自动探测说明、A 股字段更新频率与稀疏字段补全范式、Near-Miss 对症修复处方）以及新的上下文注入策略（如保留 `output` 核心公式的混合避坑清单、高频撞车拥挤簇代表）。硬编码模式下，这些策略与底层语法契约揉成一团，后续很难精确剥离某一段提示词做消融实验（Ablation Study）或回退负向改动。
2. **缺乏跨模板的量化效果归因**：新增一段 Prompt 后，它究竟有没有降低 `low_coverage` 淘汰率、有没有把前 3 轮冷启动入库率拉起来、有没有因为限制过死反而压低总入库率，目前缺少按模板维度聚合的对照评测视图。
3. **日常建任务成本应保持极简**：提示词的拆解、维护与版本迭代应当收拢在专门的「Prompt 库」中完成；新建挖掘任务时只需下拉选定一个现成的「Prompt 模板」（外加可选的单任务临时 `extra_prompt`），不增加日常操作负担。

本设计建立一套 **Prompt 原子片段库 + 有序模板组装 + 只读锁定归因 + 效果评测** 体系，遵循以下核心原则：

- **底座契约与策略片段分离**：与编译器、解析器强耦合的底层协议（DSL 字段/算子签名、类型规则、复杂度上限、JSON/TOML 输出 Schema、轮次反馈 JSON 数组）作为引擎固定骨架内置，不在界面开放删改；所有策略性提示词与可选上下文数据块统一建模为可插拔的 `PromptBlock`。
- **已使用即只读锁定（严格保证评测不串味）**：任何已被挖掘任务引用过的 `PromptTemplate` 及其引用的 `PromptBlock` 自动锁定只读，调整内容或顺序一律通过「复制新建」产生新模板/新片段，确保 **`1 个模板 ID = 唯一恒定的实际 Prompt 内容`**。
- **内置动态数据块保持极简固定规格**：需后端查库或读取配置动态生成的模块（如新旧 `avoid_list`、拥挤簇 Top-12、自动窗口探测说明）注册为固定规格的 `builtin` 片段，作为现成开关参与模板勾选与排序，不引入复杂的动态参数表单。
- **生产零丢数据与子进程自包含**：通过一次性 SQLite Schema 迁移无损升级现有 `qsuite.db`；`qsuited` 创建任务时将所选模板展开固化进任务的 `config.toml`，`qfactor` 子进程离线自包含运行，不反向耦合 `qsuite-jobs`。

---

## 2. 领域模型与实体关系

```mermaid
erDiagram
    PROMPT_TEMPLATE ||--o{ PROMPT_TEMPLATE_BLOCK : "contains (ordered per stage)"
    PROMPT_BLOCK ||--o{ PROMPT_TEMPLATE_BLOCK : "referenced by"
    PROMPT_TEMPLATE ||--o{ JOB : "bound at creation"
    LLM_MODEL ||--o{ JOB : "used by"
```

### 2.1 引擎固定骨架（`Skeleton`，代码内置，不入库）

每一轮对话的 `messages` 维持 append-only 多轮追加结构（保障上游 Prefix / KV Cache 命中），由固定骨架负责承载不可破坏的语法契约，并在三个阶段（`PromptStage`）开放有序插槽：

| 对话位置 | 阶段标识 (`stage`) | 固定骨架内容（始终存在） | 插槽拼装位置 |
| --- | --- | --- | --- |
| `messages[0]` | `system` | 任务定义、允许的字段与类型列表、算子签名、DSL 类型规则、复杂度上限、TOML 示例、JSON 输出 Schema、6 类反馈结果字段字典 | 按模板内 `position` 顺序，拼入 JSON 输出 Schema 之后的规则与策略区 |
| `messages[1]` | `opening` | 首句生成指令（`Propose {batch_size} diverse, novel candidate factors...`）+ 任务级可选 `extra_prompt` | 按模板内 `position` 顺序，依次追加在首句（及 `extra_prompt`）之后 |
| `messages[2k+1]` | `followup` | 上一轮候选评测结果紧凑 JSON 数组（`Round {k} evaluation results:\n[...]`） | 按模板内 `position` 顺序，追加在结果 JSON 数组之后（若该阶段未勾选任何片段，使用单句最小兜底生成指令保证多轮对话闭合） |

### 2.2 `PromptBlock`（Prompt 原子片段）

代表在某一阶段可被独立勾选、剥离或替换的一段内容，区分**静态文本片段（`text`）**与**内置动态块（`builtin`）**两种类型：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | `INTEGER PRIMARY KEY AUTOINCREMENT` | 代理主键 |
| `stage` | `TEXT NOT NULL` | 注入阶段：`'system'` \| `'opening'` \| `'followup'` |
| `kind` | `TEXT NOT NULL` | 片段类型：`'text'`（用户可维护纯文本） \| `'builtin'`（绑定后端内置渲染器） |
| `title` | `TEXT NOT NULL` | 展示标题（如 `字段更新频率与稀疏补全范式`） |
| `description` | `TEXT NOT NULL DEFAULT ''` | 简短用途说明，展示在模板勾选行下方 |
| `content` | `TEXT NOT NULL DEFAULT ''` | `kind = 'text'` 时的正文内容（`followup` 阶段允许使用 `{round_no}`、`{batch_size}` 两个安全占位符）；`kind = 'builtin'` 时为空字符串 |
| `builtin_key` | `TEXT UNIQUE` | `kind = 'builtin'` 时必填，对应 Rust 内置渲染器枚举键名；`kind = 'text'` 时为 `NULL` |
| `exclusive_group` | `TEXT` | 可选互斥组标识（如 `'avoid_list'`、`'feedback_playbook'`）；同一模板内相同互斥组的片段最多勾选 1 个，也可均不勾选 |
| `archived` | `INTEGER NOT NULL DEFAULT 0` | 软归档标记；归档后不在新建/复制模板的候选列表中默认展示，不影响已有模板与历史评测 |
| `created_at` / `updated_at` | `TEXT NOT NULL` | RFC3339 时间戳 |

#### 2.2.1 内置动态块（`kind = 'builtin'`）固定规格清单

内置动态块由系统启动时幂等注册，不可在 UI 中删除或改写正文，仅作为模板中的开关与排序项：

| `builtin_key` | `stage` | `exclusive_group` | 运行时渲染行为 |
| --- | --- | --- | --- |
| `auto_mechanics` | `system` | `NULL` | 根据当前任务配置动态生成自动评测机制说明：声明正负号自动翻转；当 `window_probe.enabled = true` 时，同时输出当前 `grid`（如 `[5, 20, 60, 120, 250]`），要求单窗口整数参数定义在 `[params]` 中并禁止提交仅改单窗口长度或取负号的重复变体 |
| `library_coverage_stats` | `opening` | `NULL` | 查询当前已入库因子集，输出 `accepted_count` 以及每个允许字段、算子的入库使用频次 JSON |
| `avoid_list_legacy_top20` | `opening` | `'avoid_list'` | **旧版基线避坑清单**：按历史累计 `dup_count DESC` 取前 20 条拒绝因子，原始 TOML 截断前 180 字符（用于精确还原 `v1` 基线） |
| `avoid_list_hybrid_45` | `opening` | `'avoid_list'` | **增强混合避坑清单**：合并「历史累计重复 Top-30」与「最近新增拒绝中的高频项 Top-15」（按 `factor_id` 去重，上限 45 条）；将多步 `[steps]` 内联或优先提取 `output` 步核心公式摘要（180 字符上限）并附带具体失败子类（如 `quality_failed(low_coverage)`、`too_correlated`），避免关键逻辑被截断 |
| `correlated_hubs_top12` | `opening` | `NULL` | **高饱和拥挤簇代表**：从 `mining_attempts` 统计触发 `too_correlated` 冲突次数最多的 Top-12 已入库因子，输出其 `output` 表达式摘要与累计被撞次数，提示模型开局主动绕开已饱和机制簇 |

#### 2.2.2 预置静态文本片段（`kind = 'text'`）

迁移初始化时同步写入以下可维护文本片段，后续可在 UI 中按复制演进流程自由迭代：

1. **反馈迭代策略（v1 基线版）**（`stage = 'system'`, `exclusive_group = 'feedback_playbook'`）：保留现网 `How to use round feedback` 原文，供 `v1 · 现网基线` 模板引用。
2. **Near-Miss 对症修复与迭代处方（v2）**（`stage = 'system'`, `exclusive_group = 'feedback_playbook'`）：对齐真实 `snake_case` 检查项名称——明确区分「未触发 `weak_rank_ic` 的准有效因子」（针对 `poor_monotonicity` / `low_portfolio_ir` 提示输入去极值/排序化与行业市值中性化；针对 `low_turnover_margin` / `low_fitness` 提示 `ts_decay_linear` / `ts_mean` 时间序列平滑）与「多项核心 IC 指标全挂的无效假设（直接放弃）」。
3. **A 股字段更新频率与稀疏补全范式**（`stage = 'system'`）：说明财报字段 `fin_*` 按季度阶跃更新并前向填充，`ts_delta` / `ts_ret` 须使用跨季窗口（`60 / 120 / 250`）而非短窗口；说明两融 `margin_*`、事件 `evt_*`、股东 `holder_*` 等非全市场覆盖字段裸用会导致 `low_coverage`，示范先在有效标的上做横截面中心化/标准化再套 `coalesce(signal, 0)` 填充中性分位的写法。
4. **轮次选择性精修引导语**（`stage = 'followup'`）：现网 `Use the Round {round_no} results above to guide your next batch...` 引导段落。

### 2.3 `PromptTemplate`（Prompt 模板）与阶段内手动排序

`PromptTemplate` 定义一套命名的片段组合及同阶段内的精确拼装顺序：

#### `prompt_templates` 表

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | `INTEGER PRIMARY KEY AUTOINCREMENT` | 模板主键 |
| `name` | `TEXT NOT NULL UNIQUE` | 模板名称（如 `v1 · 现网基线`、`v2 · 反拥挤与字段特性增强`） |
| `description` | `TEXT NOT NULL DEFAULT ''` | 模板备注说明 |
| `is_default` | `INTEGER NOT NULL DEFAULT 0` | 是否为新建任务默认选中的模板（部分唯一索引保证全局最多 1 个为 `1`） |
| `archived` | `INTEGER NOT NULL DEFAULT 0` | 软归档标记；默认模板不允许直接归档（需先将其他模板设为默认） |
| `created_at` / `updated_at` | `TEXT NOT NULL` | RFC3339 时间戳 |

#### `prompt_template_blocks` 关联排序表

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `template_id` | `INTEGER NOT NULL REFERENCES prompt_templates(id) ON DELETE CASCADE` | 所属模板 |
| `block_id` | `INTEGER NOT NULL REFERENCES prompt_blocks(id)` | 启用的片段 |
| `stage` | `TEXT NOT NULL` | 冗余存储片段所属阶段（保存时校验与 `prompt_blocks.stage` 一致），用于约束阶段内顺序唯一 |
| `position` | `INTEGER NOT NULL` | 从 `0` 开始的连续整数，代表该片段在当前模板对应 `stage` 内的上下拼装顺序 |

- **约束**：`PRIMARY KEY (template_id, block_id)`，`UNIQUE (template_id, stage, position)`。
- **手动调整顺序**：前端在每个阶段分组下为已勾选片段提供上移/下移按钮（复用现有 `Icon name="up" | "down"`），保存时按界面排列顺序写入 `position = 0, 1, 2...`，后端预览与实际发给 LLM 的文本严格按 `position ASC` 拼接。

### 2.4 只读锁定与不可变归因规则

为确保效果评测中每个模板的数据口径绝对纯净，不出现“同名模板前后内容不一致”的污染：

1. **模板锁定判据（`template.is_locked`）**：
   - 当 `EXISTS (SELECT 1 FROM jobs WHERE prompt_template_id = template.id)` 时，该模板视为**已锁定（`is_locked = true`）**。
   - 已锁定模板**禁止**修改勾选的片段集合、**禁止**调整片段 `position` 顺序、**禁止**物理删除。
   - 已锁定模板**仅允许**执行不影响 Prompt 内容的管理操作：「设为默认模板」、「归档 / 取消归档」、「以此为基础复制新建模板」（以及可选修改 `description` 备注）。
2. **片段锁定判据（`block.is_locked`）**：
   - `kind = 'builtin'` 的内置块始终只读不可删。
   - `kind = 'text'` 的文本片段，一旦被任意**已锁定的模板**引用（或被任意未锁定的模板引用时禁止直接硬删），当其关联了已运行过任务的模板时，其 `stage`、`content`、`exclusive_group` **完全锁定只读**。
   - 若希望迭代某段已锁定文本片段的措辞，在片段库点击 **「复制新建片段」** 生成新片段（如 `字段更新频率范式 v2`），再基于原模板 **「复制新建模板」** 替换勾选即可。
3. **尚未跑过任何任务的草稿模板 / 新片段**：
   - 在绑定第一个 `Job` 之前，`is_locked = false`，允许自由编辑正文、增删勾选项、上下调整顺序或直接删除，避免建模板调试预览阶段产生多余垃圾副本。

---

## 3. 运行时快照与 `qsuited` ↔ `qfactor` 衔接

### 3.1 `jobs` 表绑定字段

`jobs` 表新增两列：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `prompt_template_id` | `INTEGER REFERENCES prompt_templates(id)` | 任务选用的模板 ID（历史存量任务迁移后为 `NULL`） |
| `prompt_template_name` | `TEXT` | 创建任务时的模板名称快照，方便任务列表/详情直接展示 |

### 3.2 `MineConfig` 自包含快照（`config.toml`）

`qfactor` 作为独立 CLI 程序不依赖 `qsuite-jobs` 表。`qsuited` 在创建任务生成 `/data/qsuite/jobs/<id>/config.toml` 时，读取所选 `PromptTemplate` 按 `(stage, position)` 排好序的片段列表，将文本块的正文与内置块的 `builtin_key` 直接展开写入 `[prompt]` 配置段：

```toml
[llm]
batch_size = 16
max_tokens = 24576
extra_prompt = "本轮侧重探索资金流与财报质量交叉信号"

[prompt]
template_name = "v2 · 反拥挤与字段特性增强"

[[prompt.blocks]]
stage = "system"
kind = "builtin"
builtin_key = "auto_mechanics"

[[prompt.blocks]]
stage = "system"
kind = "text"
content = """
Field update frequency & universe coverage notes:
...
"""

[[prompt.blocks]]
stage = "opening"
kind = "builtin"
builtin_key = "library_coverage_stats"

[[prompt.blocks]]
stage = "opening"
kind = "builtin"
builtin_key = "avoid_list_hybrid_45"

[[prompt.blocks]]
stage = "opening"
kind = "builtin"
builtin_key = "correlated_hubs_top12"

[[prompt.blocks]]
stage = "followup"
kind = "text"
content = "Use the Round {round_no} results above to guide your next batch..."
```

- **断点续跑与多 Wave 一致性**：`[prompt]` 纳入 `MineConfig::config_hash()` 计算，保证同一 `MiningRun` 恢复执行时对话历史与系统提示词严格一致。
- **独立 CLI 缺省行为**：脱离 `qsuited` 直接从命令行手写最小 `mine.toml` 运行 `qfactor mine` 时，若未声明 `[prompt]` 段，`MineConfig` 默认使用内置标准组合（与预置默认模板等价），无需手写冗长片段列表。
- **前端「TOML 编辑」模式兼容**：在新建任务弹窗中，顶部仍必选一个 `PromptTemplate`（若用户在切换到 `TOML 编辑` 模式后未手写覆盖 `[prompt]` 段，`qsuited` 自动注入所选模板生成的 `[prompt]` 段；若高级用户在 TOML 中显式手写了自定义 `[prompt]` 且与所选模板不一致，则接口拒绝或提示切回匹配模板，防止统计归因失真——默认推荐在 TOML 预览中展示 `[llm]` / `[eval]` / `[quality_gate]` 等业务参数，由 `qsuited` 统一按所选 `prompt_template_id` 注入 `[prompt]` 快照，确保 `jobs.prompt_template_id` 与实际运行的 `[prompt]` 100% 一致）。

---

## 4. 模板效果评测口径

`qsuited` 提供评测聚合接口，关联同一 `qsuite.db` 内的 `jobs`、`mining_round_metrics` 与 `mining_attempts`，支持按 **模型（`model_id` / 全部模型）** 和 **任务创建时间范围** 过滤，按 `prompt_template_id` 分组输出核心指标：

| 指标 | 计算口径 | 用于检验什么 |
| --- | --- | --- |
| **任务数 / 轮次数 / 候选总数** | 关联 `jobs` 数、`SUM(generated)` | 样本量是否充足（小样本提示置信度不足） |
| **总入库率** | `SUM(accepted) / SUM(generated)` | 模板整体挖掘产出效率 |
| **前 3 轮冷启动入库率** | `round_no <= 3` 的 `SUM(accepted) / SUM(generated)` | 开场上下文（混合 `avoid_list`、拥挤簇代表）是否消除了前几轮无效试探 |
| **`low_coverage` 淘汰率** | `mining_attempts` 中 `failed_checks` 含 `low_coverage` 的数量 `/ SUM(generated)` | 字段更新频率与稀疏补全提示是否真正减少了覆盖率踩坑 |
| **精确重复率 (`hash_dup`)** | `SUM(hash_dup) / SUM(generated)` | 避坑清单摘要格式与容量是否有效拦截了跨任务重复公式 |
| **高相关撞车率 (`too_correlated`)** | `SUM(too_correlated) / SUM(generated)` | 拥挤簇提示与转向策略是否推动模型离开饱和因子族 |
| **语法/类型错误率** | `SUM(rejected_syntax) / SUM(generated)` | 新增规则是否引入了额外的表达式理解负担或语法冲突 |
| **单入库均摊成本** | 按币种（`CNY` / `USD`）分别汇总 `SUM(round_cost) / SUM(accepted)` | 新增片段带来的额外输入 Token 开销是否被更高的入库率摊薄回本 |

> 历史存量任务（`prompt_template_id IS NULL`）在评测表中单独汇总为一行 `历史未归档任务（Legacy）` 作为历史参考，不混入任何新建模板。

---

## 5. HTTP API 与前端交互设计

### 5.1 HTTP API（`qsuited`）

- `GET /api/prompts/blocks`：返回全部 `PromptBlock`（附带动态计算的 `is_locked: bool` 与 `template_count: usize`）。
- `POST /api/prompts/blocks`：新建 `kind = 'text'` 的文本片段（支持传入 `copy_from_id` 快速复制）。
- `PUT /api/prompts/blocks/{id}`：编辑未锁定的 `text` 片段（若 `is_locked = true`，仅允许切换 `archived`；若尝试改 `content` / `stage` 返回 `409 Conflict`）。
- `DELETE /api/prompts/blocks/{id}`：仅允许删除未被任何模板引用的自定义 `text` 片段。
- `GET /api/prompts/templates`：返回全部 `PromptTemplate`（含按 `(stage, position)` 排好序的 `blocks` ID 列表、`is_locked: bool`、`job_count: usize`）。
- `POST /api/prompts/templates`：新建或复制模板（校验片段存在性、`stage` 一致性及 `exclusive_group` 互斥约束）。
- `PUT /api/prompts/templates/{id}`：更新未锁定模板的名称、备注与有序片段列表；若已锁定则拒绝修改片段构成与顺序。
- `POST /api/prompts/templates/{id}/default`：将该模板设为全局默认模板（事务内清除旧默认）。
- `POST /api/prompts/preview`：传入一组有序 `block_ids`（或 `template_id`），由后端直接调用 `qsuite-llm` 真实拼装函数，结合当前真实因子库统计数据渲染出 `system`、`opening`、`followup` 三段完整预览文本返回前端（确保所见即所得，前后端不维护两套拼接逻辑）。
- `GET /api/prompts/evaluation?model_id=&since=`：返回按模板聚合的效果评测统计表。
- `POST /api/jobs`：请求体新增 `prompt_template_id: i64`（未传时回退使用当前 `is_default = 1` 的默认模板）。

### 5.2 前端界面布局（保持极简克制）

在顶部主导航 **「因子」** 下拉菜单中新增 **「Prompt 库」**（与「挖掘任务」、「因子库」并列）：

1. **Prompt 库页面（顶部轻量二级切换：`模板配置` | `片段库` | `效果评测`）**：
   - **模板配置（默认页，清爽两栏）**：
     - 左侧：简洁模板列表（模板名 + `默认` / `已锁定` 轻量标记 + `+ 复制新建`）；
     - 右侧：顶部为模板名称、备注及「预览完整 Prompt」、「设为默认」、「复制新建」按钮（已锁定模板顶部提示“该模板已关联 N 个挖掘任务，内容已锁定；如需调整请复制新建”，复选框与排序按钮置灰只读）；下方按 `系统规则`、`首轮开场`、`轮次反馈` 三组展示**扁平勾选项列表**，已勾选行右侧提供简洁的 `↑` / `↓` 顺序微调按钮；点击「预览完整 Prompt」弹出宽屏对话框查看后端实时渲染的三阶段原文。
   - **片段库**：按阶段筛选查看所有片段；未锁定的 `text` 片段可直接编辑保存，已锁定的 `text` 片段提供一键「复制为新片段」按钮；`builtin` 数据块只读展示功能说明。
   - **效果评测**：模型筛选下拉框 + 单张干净的数据对比表（展示上述第 4 节指标）。
2. **新建挖掘任务弹窗（`NewJobModal`）**：
   - 在「挖掘方向与生成设置」卡片首行放入 **「Prompt 模板」下拉框**（默认选中 `is_default` 模板，过滤掉已归档模板），下方继续保留单任务可选的「额外提示词（`extra_prompt`）」输入框及快捷方向标签，不引入额外的复杂抽屉。

---

## 6. 数据库一次性迁移与初始种子

在 `qsuite-jobs` 的 SQLite 迁移序列中新增下一个版本（无损升级现有生产库）：

1. 创建 `prompt_blocks`、`prompt_templates`、`prompt_template_blocks` 三张表及对应索引；
2. 为 `jobs` 表执行 `ALTER TABLE jobs ADD COLUMN prompt_template_id INTEGER REFERENCES prompt_templates(id)` 与 `ALTER TABLE jobs ADD COLUMN prompt_template_name TEXT`；
3. 幂等写入 2.2.1 的 5 个 `builtin` 动态块、2.2.2 的 4 个初始 `text` 片段，并预置两套初始模板：
   - **`v1 · 现网基线`**：勾选 `反馈迭代策略（v1 基线版）` + `library_coverage_stats` + `avoid_list_legacy_top20` + `轮次选择性精修引导语`；
   - **`v2 · 反拥挤与字段特性增强`（默认模板 `is_default = 1`）**：勾选 `auto_mechanics` + `A 股字段更新频率与稀疏补全范式` + `Near-Miss 对症修复与迭代处方（v2）` + `library_coverage_stats` + `avoid_list_hybrid_45` + `correlated_hubs_top12` + `轮次选择性精修引导语`。
