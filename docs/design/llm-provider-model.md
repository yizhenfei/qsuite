# LLM 接入领域模型设计（Provider / Model / 凭证隔离与多通道适配）

> **部分设计已被替代**。旧命令、凭据示例与调度流程以[远程 CLI](external-repo-cli.md)、[主节点配置](../../qsuited.toml.example)、[控制面与恢复](control-plane-and-recovery.md)为准。历史示例仅供追溯。

## 1. 背景与目标

当前 QSuite 中 LLM 相关的配置与概念分散在多处：

- `qsuited.toml` 的 `[llm]` 只有单个全局 `api_key`，会覆盖任务自身配置，无法同时接入 DeepSeek、AWS Bedrock、OpenAI 等多个供应商；
- `model_pricing` 以裸模型名为主键，无法表达“同一模型在不同通道下拥有不同 Endpoint、API Key、上游模型 ID、请求参数兼容性与币种定价”；
- 定价抓取的 `[pricing_parser_llm]` 独立重复配置了一套 `endpoint / model / api_key`，改配置还需重启 `qsuited`；
- 前端新建挖掘任务弹窗硬编码了 DeepSeek Endpoint。

本设计建立一套统一的 LLM 接入领域模型，满足以下目标：

1. **概念清晰解耦**：明确拆分 `Provider`（连接与协议通道）、`Model`（某通道下的具体模型档案与定价规则）、`PricingSource`（可选定价数据源）和 `Consumer`（因子挖掘任务、定价解析器）。
2. **凭证安全隔离**：`Provider` 与 `Model` 元数据存于 `qsuite.db`（支持 Web UI 管理），**API Key 仅存于本地 `qsuited.toml` 的 `[llm.api_keys]`**，不入库、不进备份、不回传前端、运行期实时读取免重启。
3. **原生适配 AWS Bedrock 与多供应商**：通过标准 `openai_compat` 协议无缝接入 DeepSeek、AWS Bedrock（OpenAI 兼容端点 + Bedrock API Key）、OpenAI 官方等通道，并通过模型级能力配置（`supports_temperature`、`supports_json_object`、`reasoning_efforts_json`）兼容不同模型的请求参数差异。
4. **移除历史包袱**：不保留旧版 `[llm].api_key`、`[pricing_parser_llm]` 双轨代码；仅提供一次性 SQLite Schema 迁移，无损升级现有 `qsuite.db` 中的历史任务与定价数据。

---

## 2. 领域模型与实体关系

```mermaid
erDiagram
    LLM_PROVIDER ||--o{ LLM_MODEL : "exposes"
    PRICING_SOURCE ||--o{ LLM_MODEL : "syncs pricing (optional)"
    LLM_MODEL ||--o{ JOB : "used by"
    LLM_MODEL ||--o| PRICING_PARSER_SETTING : "selected as"
```

### 2.1 `Provider`（供应商 / 接入通道）

负责“**如何连接上游服务、走什么协议、匹配哪把 API Key**”，不承载具体模型能力或定价。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | `TEXT PRIMARY KEY` | 简短可读标识（如 `deepseek`、`bedrock`、`openai`），用作 `[llm.api_keys]` 的键名 |
| `name` | `TEXT NOT NULL` | 展示名称（如 `DeepSeek 官方`、`AWS Bedrock (us-east-1)`） |
| `protocol` | `TEXT NOT NULL` | 协议类型，当前支持 `openai_compat`（后续可扩展其他协议） |
| `endpoint` | `TEXT NOT NULL` | Base URL（如 `https://api.deepseek.com/v1`、`https://bedrock-runtime.us-east-1.amazonaws.com/openai/v1`） |
| `created_at` / `updated_at` | `TEXT NOT NULL` | RFC3339 时间戳 |

- **删除约束**：存在关联 `llm_models` 时禁止直接删除 Provider（返回明确业务错误，先迁移或删除其下模型）。

### 2.2 `Model`（通道下的具体模型档案）

代表“`Provider` + 具体模型”的完整调用与计费单元，使用无业务含义的自增整型代理主键，避免拼接主键耦合。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | `INTEGER PRIMARY KEY AUTOINCREMENT` | 内部代理主键 |
| `provider_id` | `TEXT NOT NULL REFERENCES llm_providers(id)` | 所属供应商 |
| `api_model` | `TEXT NOT NULL` | 实际发给上游 HTTP 请求的 `model` 参数（如 `deepseek-flash`、Bedrock 的模型/Inference Profile ID） |
| `display_name` | `TEXT NOT NULL` | 展示名（默认等于 `api_model`） |
| `supports_temperature` | `INTEGER NOT NULL DEFAULT 1` | 为 `0` 时请求体省略 `temperature`（兼容不接受自定义温度的推理模型） |
| `supports_json_object` | `INTEGER NOT NULL DEFAULT 1` | 为 `0` 时请求体省略 `response_format: {"type": "json_object"}`（兼容部分不支持该参数的模型） |
| `reasoning_efforts_json` | `TEXT NOT NULL DEFAULT '[]'` | JSON 字符串数组，声明该模型支持的 `reasoning_effort` 档位（如 `[]` 表示不支持，`["low","medium","high"]` 表示支持的档位）；前端据此渲染下拉选项，实际选用值作为任务级运行时参数 |
| `currency` | `TEXT NOT NULL` | 计费币种（如 `CNY`、`USD`） |
| `timezone_offset_minutes` | `INTEGER NOT NULL DEFAULT 480` | 分时价目表规则时区（DeepSeek 东八区 `480`，AWS Bedrock 默认 `0`） |
| `tiers_json` | `TEXT NOT NULL` | 十进制价目表 JSON（序列化 `ModelPriceSchedule`，格式见 2.2.1） |
| `pricing_source_id` | `INTEGER REFERENCES pricing_sources(id) ON DELETE SET NULL` | 可选，自动同步定价的数据源 |
| `updated_at` | `TEXT NOT NULL` | RFC3339 时间戳 |

- **唯一约束**：`UNIQUE(provider_id, api_model)`。同一通道内 `api_model` 唯一；不同通道可配置同名 `api_model`，各自拥有独立的定价、币种和能力配置。

#### 2.2.1 `tiers_json` 格式说明

`tiers_json` 沿用 `qsuite-pricing` 的 `ModelPriceSchedule` JSON 结构，所有单价均以**十进制字符串（单位：每 100 万 token）**存储，避免浮点精度误差：

```json
{
  "model": "deepseek-flash",
  "currency": "CNY",
  "timezone_offset_minutes": 480,
  "default_tier_name": "off_peak",
  "default_tier": {
    "input_cache_hit_per_1m": "0.2",
    "input_cache_miss_per_1m": "1.0",
    "output_per_1m": "4.0"
  },
  "override_rules": [
    {
      "name": "peak",
      "weekdays": ["mon", "tue", "wed", "thu", "fri"],
      "exclude_cn_holidays": true,
      "windows": [{ "start": "09:00", "end": "17:00" }],
      "rates": {
        "input_cache_hit_per_1m": "0.4",
        "input_cache_miss_per_1m": "2.0",
        "output_per_1m": "8.0"
      }
    }
  ]
}
```

- 对于 AWS Bedrock 这类无分时阶梯的模型，`override_rules` 为空数组 `[]`，只需填写 `default_tier` 的 3 个美元单价字段（如未启用/无缓存折扣时 `input_cache_hit_per_1m` 可与 `input_cache_miss_per_1m` 填相同值或按 Bedrock 缓存读单价填写）。

### 2.3 `PricingSource`（定价数据源，可选）

保持现有定时抓取与审批流职责不变，新增 `provider_id TEXT REFERENCES llm_providers(id)`：

- 抓取某个定价页生成的 diff 与审批入库，仅作用于该 `provider_id` 下的 `llm_models`（按 `(provider_id, api_model)` 匹配），不会误覆盖其他通道的同名模型。

### 2.4 `Consumer`（业务调用方）

所有业务模块统一只引用 `model_id`：

1. **因子挖掘任务（`jobs`）**：
   - 新增 `model_id INTEGER REFERENCES llm_models(id)`；保留 `pricing_model TEXT` 作为历史快照展示名（避免模型改名后历史任务列表失真）。
   - `qsuited` 拉起每波 `qfactor mine` 前，根据 `job.model_id` 查出 `(Model, Provider)`，再实时读取 `qsuited.toml` 中 `[llm.api_keys][provider.id]`，把 `endpoint`、`api_model`、`api_key` 与能力开关注入子进程。
   - 任务自身的 `config.toml` 只保留纯挖掘参数（`batch_size`、`temperature`、可选 `reasoning_effort`、`extra_prompt`、`eval`、`gate1`、`gate2`、`budget`）。
   - 脱离 `qsuited` 单独运行 `qfactor mine` CLI 时，仍保持自包含（可直接从 `--mine-config` 读 `endpoint`、`model`、`api_key` / `api_key_env`）。
2. **定价解析器（`settings`）**：
   - 在现有 `settings` 表存 `key = 'pricing_parser_model_id'`（JSON 整型 `model_id`）。
   - 执行定价页解析时，按 `model_id` 解析对应的 `Provider` 与 `api_key`，移除 `qsuited.toml` 中的 `[pricing_parser_llm]`。

---

## 3. 凭证配置与 AWS Bedrock 接入方式

### 3.1 `qsuited.toml` 配置格式

配置文件里仅保留统一的 `[llm.api_keys]` 映射表，键名对应 `llm_providers.id`：

```toml
[llm.api_keys]
deepseek = "sk-deepseek-..."
bedrock = "ABSK..."   # AWS Bedrock 控制台生成的 Bedrock API Key
```

- **热读取**：`qsuited` 每次启动 Wave、调用定价解析器或响应 `GET /api/llm/providers` 时，直接从配置文件读取最新的 `[llm.api_keys]`（改 Key 无需重启 `qsuited`）。
- **零明文暴露**：
  - 数据库 `qsuite.db` 及其备份、`.dev-home` 沙盒中**不包含任何 API Key**；
  - HTTP API 仅返回 `api_key_configured: bool` 与脱敏片段（如 `sk-****1234`）；
  - `qsuited` 启动 `qfactor` 时的命令日志与运行日志自动对全部已配置 Key 做 `***` 脱敏。

### 3.2 AWS Bedrock 接入要点

- **Provider 配置（在 Web UI 中录入，存 `qsuite.db`）**：
  - `id`：`bedrock`（如需跨区域也可建 `bedrock_us_east_1`、`bedrock_us_west_2`）
  - `protocol`：`openai_compat`
  - `endpoint`：`https://bedrock-runtime.<region>.amazonaws.com/openai/v1`（例如 `https://bedrock-runtime.us-east-1.amazonaws.com/openai/v1`）
- **Model 配置（在 Web UI 中录入，存 `qsuite.db`）**：
  - `api_model`：填写 Bedrock 对应区域的模型 ID 或 Inference Profile ID；
  - `currency`：`USD`，按 AWS Bedrock 官方单价填写 `tiers_json`（输入/缓存命中/输出每百万 token 美元单价）；
  - 按具体模型特性设置 `supports_temperature` / `supports_json_object`（若某模型不支持 `json_object`，关闭后 QSuite 仍会通过现有容错 JSON 解析提取候选因子）。
- **定价获取与自动同步（已实测探测）**：
  - DeepSeek 与 AWS Bedrock 均只返回 token 计数（不返回响应级金额），统一使用现有 `qsuite-pricing` 的十进制本地价目表精确算费，并无缝驱动 `max_cost_per_factor` 滑动窗口熔断与 `max_total_cost`。
  - **Bedrock 定价自动同步（复用现有 `PricingSource` + 维护审批流）**：
    - AWS 提供公开免鉴权的 Price List Bulk API 静态 JSON，实测 `us-east-1` 体积仅 **1.0–1.5 MB**（1 秒内下载完毕）：
      - 原生/部分模型：`https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonBedrock/current/{region}/index.json`（实测 1.45 MB，单位 `1K tokens`）
      - 第三方基础模型（Claude、OpenAI 等）：`https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonBedrockFoundationModels/current/{region}/index.json`（实测 1.04 MB，单位 `1M tokens`）
    - 在 `qsuite-pricing` 抓取阶段增加 **AWS Price List JSON 本地预处理**：检测到 AWS Offer JSON 时，用 Rust 直接解析 `products` + `terms.OnDemand`，过滤保留按 token 计费的标准 on-demand 文本输入/缓存读/输出项（剔除 batch / priority / flex / image / video 等噪音）并将 `1K tokens` 统一折算为 `USD / 1M tokens`，把 1.5 MB 原始 JSON 压缩为**几 KB 的紧凑价目表**；
    - 再将裁剪后的紧凑表连同该 Provider 下已配置的 `llm_models` 清单交给现有 `PricingParser` LLM 做产品名到 `api_model` 的精确映射，生成标准 `ModelPriceSchedule` 并进入现有 `maintenance_events` 人工审批闭环。

### 3.3 火山方舟（Coze 2.2 Turbo / Doubao Seed 2.2 Turbo）接入要点

通过 `JOBS_MIGRATIONS` v21（`seed_volcengine_provider`，仅 `seed_defaults = true` 且 `INSERT OR IGNORE`）内置预置国内标准按量通道：

- **Provider 预置**：`id = volcengine`、`name = 火山方舟`、`protocol = openai_compat`、`endpoint = https://ark.cn-beijing.volces.com/api/v3`、`max_concurrent_requests = 4`、`sort_order = 0`；API Key 配于 `qsuited.toml` 的 `[llm.api_keys].volcengine`。
- **Model 预置**（无分时阶梯，币种 `CNY`，东八区 `480`，单价：缓存命中 `0.15` / 未命中 `3` / 输出 `15` 元每百万 token）：
  - `coze-2-2-turbo-261215`（`Coze 2.2 Turbo`）
  - `doubao-seed-2-2-turbo-261215`（`Doubao Seed 2.2 Turbo`）
  - 能力默认值：`supports_temperature = false`（官方固定采样温度 `1.0`）、`supports_json_object = true`（若 Beta 阶段出现兼容性问题可在 Web 端关闭）、`reasoning_efforts = ["none", "low", "high", "max"]`、`default_reasoning_effort = "low"`。
- **客户端协议与缓存适配**（`qsuite-llm-client`）：
  - 精确识别 `volces.com` / `*.volces.com` / `bytepluses.com` / `*.bytepluses.com` 域名；
  - `reasoning_effort = "none"` 自动转译为 `thinking: {"type": "disabled"}` 且不发送 `reasoning_effort`，其余档位原样发送 `reasoning_effort`；
  - 为每个方舟 `OpenAiCompatClient` 实例自动生成会话级不透明 ASCII 标识（`qsuite-<pid>-<nanos>-<seq>`）并附带 `X-Prompt-Cache-Id` 请求头，提升多轮挖掘隐式前缀缓存命中率（支持通过 `with_prompt_cache_id` 显式覆写或清空）；
  - `usage` 解析在 `prompt_tokens_details.cached_tokens` 之后补充兼容 `input_tokens_details.cached_tokens` 兜底。

---

## 4. 数据库一次性迁移方案

为保证现有本机 `qsuite.db` 无损升级，新增一版 jobs schema migration：

1. 创建 `llm_providers` 表，预置默认 `deepseek` provider（`endpoint = 'https://api.deepseek.com/v1'`, `protocol = 'openai_compat'`）。
2. 创建 `llm_models` 表，将原 `model_pricing` 中的全部记录迁移至 `llm_models`（`provider_id = 'deepseek'`、`api_model = model`、`display_name = model`、`supports_temperature = 1`、`supports_json_object = 1`、`reasoning_efforts_json = '[]'`、`pricing_source_id = source_id`）。
3. `pricing_sources` 增加 `provider_id` 列，历史记录默认归属 `deepseek`；保留 `llm_models.pricing_source_id` 关联。
4. `jobs` 增加 `model_id` 列，按原 `jobs.pricing_model = llm_models.api_model` 自动回填历史任务的 `model_id`。
5. 删除旧 `model_pricing` 表。

---

## 5. HTTP API 与前端调整概要

### 5.1 新增 / 调整 API（`bins/qsuited/src/http.rs`）

- `GET /api/llm/providers`：列出全部 Provider 及各自 `api_key_configured` / 脱敏提示；
- `POST /api/llm/providers`、`PUT /api/llm/providers/{id}`、`DELETE /api/llm/providers/{id}`：管理 Provider；
- `GET /api/llm/models`、`POST /api/llm/models`、`PUT /api/llm/models/{id}`、`DELETE /api/llm/models/{id}`：管理 Model（含 `provider_id`、`api_model`、能力开关与定价表）；
- `GET /api/settings/pricing-parser`、`PUT /api/settings/pricing-parser`：读取与设置 `pricing_parser_model_id`；
- `POST /api/jobs`：提交任务接收 `model_id`（取代原裸字符串 `pricing_model`）。

### 5.2 Web UI 调整

- **模型与供应商管理页（升级现有 `PricingView`）**：
  - 顶部新增「供应商（Providers）」列表，可新增/编辑/删除通道（如 DeepSeek、AWS Bedrock），实时显示对应 `[llm.api_keys]` 配置状态；
  - 「定价解析器」区域改为直接下拉选择已配置 Model（即时保存，无需重启）；
  - 「模型列表（Models）」增加所属 Provider、`api_model`、能力配置（`supports_temperature` / `supports_json_object` / `reasoning_efforts` 档位列表）与定价表。
- **新建任务弹窗（`NewJobModal`）**：
  - 「模型」下拉框按 `Provider · display_name` 展示，选定后自动带出对应的 `endpoint`、`api_model`、币种与能力约束；
  - 若所选 Model 的 `supports_temperature = false`，自动隐藏或禁用采样温度项；若 `reasoning_efforts` 非空，按该数组动态渲染可选的 `Reasoning Effort` 下拉框（默认不传 + 各支持档位）。
