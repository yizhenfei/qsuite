# 外部策略研究仓库远程接入与统一 CLI（`qsuite`）架构设计

本文档定义在**独立外部 Git 研究仓库**中，通过远程 HTTP/HTTPS 控制面高效、安全地使用阿里云 ECS 生产环境 `qsuited` 全链路能力（Study、单因子研发、因子集/LightGBM 组合、Rust 策略本地校验与远程编译、课题回测与归因）的完整架构、鉴权护栏、API 契约与 CLI 规范。

---

## 1. 背景与目标

### 1.1 现状痛点

1. **离线 CLI 与云端 prod 脱节**：现有的 `qfactor` 与 `qbacktest` 为离线直连本地 SQLite 与 Parquet 的工具，无法接入阿里云 ECS 上的 `qsuited` 控制面与弹性 `qworker`（Spot）算力集群。
2. **策略源码版本控制与在线编译割裂**：`qsuited` 已内置在线 Rust 策略编译器与课题回测工作台，但缺乏面向 Git 仓库的声明式同步工具；外部仓库也缺少与服务端 ABI 严格对齐的 `qsuite-strategy-sdk` 获取通道，导致无法在本地进行 `cargo check` 与 `rust-analyzer` 补全。
3. **控制面鉴权与接口尚未面向 Agent 闭环**：
   - `qsuited` 现有 `[auth]` 仅支持浏览器 Cookie 会话与 `Origin` 同源校验，缺少非交互式、可分权的 Bearer API Token。
   - `qsuited` HTTP API 已覆盖 Study、Factor Set、Combine、Strategy、Backtest 与 Mining，但缺少面向 Agent 的统一能力自省（`/api/capabilities`）、SDK 源码下发（`/api/strategy-sdk`）及单因子 `check` / `create` / `eval` 接口。
4. **AI Agent 规范滞后**：现有全局 `qfactor-research` Skill 仍基于旧版离线单因子工作流，未覆盖 Study 样本段隔离、Combine、Strategy SDK 与课题回测。

### 1.2 设计目标

- **纯远程零本地数据依赖**：外部研究仓库仅需配置远程 `qsuited` URL 与 API Token，无需同步任何本地行情或数据库文件。
- **全链路研究闭环**：单一轻量客户端 CLI `qsuite` 覆盖 `capabilities` → `study` → `factor`（`check`/`create`/`eval`）→ `factor-set` → `combine` → `strategy`（`init`/`push --compile`/`pull`）→ `backtest`（`run`/`show`/`compare`/`trades`/`export`）。
- **默认防呆的生产护栏**：服务端按 Token 角色硬性拦截样本外推进（`advance`）、全站运维/密钥配置与高危删除操作。
- **本地 IDE 体验与远程 ABI 零漂移**：`qsuite sdk sync` 直接从远程 `qsuited` 同步与在线编译器完全同源的 `qsuite-strategy-sdk`，外部仓库支持 `cargo check` / `rust-analyzer`，正式编译与执行仍统一由 prod `qsuited` 完成。
- **Agent 友好输出**：所有命令支持 `--json` 结构化输出，所有异步任务原生支持 `--wait` 阻塞等待并返回最终结果与结构化诊断。

---

## 2. 总体分层架构与核心设计取舍

### 2.1 分层架构图

```mermaid
flowchart LR
    subgraph Local["外部独立 Git 研究仓库（本机 Mac / 开发机）"]
        Repo["Git 仓库\n.qsuite.toml / factors/ / strategies/"]
        SDK[".qsuite/sdk/qsuite-strategy-sdk\n(cargo check & rust-analyzer)"]
        Agent["AI Agent / 研究员\n(全局 qsuite-research Skill)"]
        CLI["bins/qsuite 薄客户端 CLI\n(ureq + clap, 零 DB/行情依赖)"]
        Creds["~/.config/qsuite/client.toml\n(0600, 仅存 URL 与 Token)"]
        Agent --> CLI
        Agent --> Repo
        Repo --> SDK
        CLI --> Repo
        CLI --> Creds
    end

    subgraph Cloud["阿里云 ECS 生产环境"]
        Auth["qsuited Auth & RBAC 中间件\n(Cookie=admin / Bearer=Role)"]
        API["qsuited HTTP API\ncapabilities / sdk / factors / studies / strategies / backtests"]
        Compiler["qsuite-strategy-compiler\n(在线 Rust 编译 + ABI 缓存)"]
        DB[("SQLite 单库\n(单池写事务)")]
        Workers["qworker 算力集群\n(常驻 / 弹性 Spot, CAS 行情缓存)"]
        Auth --> API
        API --> Compiler
        API --> DB
        API --> Workers
    end

    CLI -- "HTTPS + Authorization: Bearer" --> Auth
```

### 2.2 关键架构取舍（Design Rationale）

1. **为什么新增独立薄客户端 `bins/qsuite` 并直接退役 `qfactor` / `qbacktest`，而非保留两套 CLI 或仅提供 MCP Server？**
   - `qfactor` 与 `qbacktest` 链接了 `rusqlite`、`parquet`、`arrow`、`qsuite-lgbm` 等重依赖，且在纯云端 prod 模式下已无本地直连使用场景；继续维护两套 CLI 会造成命令体系分裂、双倍测试与发版体积膨胀。直接将其退役并统一收口至仅依赖 `clap` + `ureq` + `serde` + `toml` 的薄客户端 `bins/qsuite`，二进制体系收敛为清晰的 4 个核心程序：`qsuited`（控制面）、`qworker`（算力面）、`qdata`（数据同步）、`qsuite`（统一远程研究 CLI）。
   - 优先 CLI 而非仅做 MCP：CLI 在 Gemini、Codex、Claude Code 及人类终端中 100% 通用，支持管道、Shell 批处理以及将大体积回测 JSON 落盘供外部仓库 Python 脚本二次归因，且不占用 Agent 常驻上下文的大量 Tool Schema Token。后续如需 MCP，可在同一 HTTP 客户端库上薄封装。
2. **为什么 API Token 采用 `qsuited.toml` 静态配置 + SHA-256 哈希，而非新建 SQLite 表或使用 Argon2id？**
   - 运维一致性：`qsuited` 当前为单用户/小团队架构，管理员密码已采用 `qsuited.toml` `[auth]` 静态配置，Token 沿用同一配置入口零数据库 Schema 侵入、修改即显式受控。
   - 密码学选型：人工密码熵低，必须使用 Argon2id 防离线暴力破解；而 `qsuited auth gen-token` 生成的 API Token 为 **256-bit（32 字节 CSPRNG）高熵随机串**，无法被字典/暴力破解。每次 HTTP 请求均需校验 Token，使用 SHA-256 + 恒定时间比对（`subtle::ConstantTimeEq`）可在保持同等安全性的前提下避免 Argon2id 带来的每次请求 ~30ms CPU 阻塞。
3. **为什么通过 `GET /api/strategy-sdk` 下发源码，而非外部仓库直接引用 `qsuite` Git 仓库？**
   - `qsuite-strategy-compiler` 已通过 `include_str!` 将完整的零外部依赖 `qsuite-strategy-sdk` 内嵌于二进制中，并计算 `sdk_fingerprint`（含 `ABI_VERSION` 与 `LAYOUT_HASH`）。直接由远程 `qsuited` 下发并在外部仓库 `.qsuite/sdk/` 落盘，可保证本地 `cargo check` 与云端 prod 在线编译器 **100% 逐字节一致**，且外部机器无需配置私有 `qsuite` Git 仓库访问权限。
4. **为什么单因子 `check` 同步在 `qsuited` 执行，而 `eval` 必须异步派发给 `qworker`？**
   - `check` 仅为纯语法解析与静态量纲推导（微秒级、零行情加载），适合在控制面同步完成并返回诊断。
   - `eval` 需加载全市场行情面板并执行时序/截面算子计算，严格遵守项目「控制面零硬算」架构红线，统一封装为后台任务经 `qsuited` 调度至 `qworker` 执行，CLI 通过 `--wait` 对调用方提供同步体验。

---

## 3. 服务端鉴权与角色分权护栏（`qsuited`）

### 3.1 配置 Schema 扩展（`qsuited.toml`）

在 `crates/qsuite-storage/src/config.rs` 的 `AuthConfig` 中新增可选字段 `api_tokens`：

```toml
[auth]
username = "admin"
password_hash = "$argon2id$v=19$m=19456,t=2,p=1$..."
session_ttl_days = 30
cookie_secure = "auto"

[[auth.api_tokens]]
name = "agent-research-mac"
role = "research"          # readonly | research | admin
token_hash = "sha256:<64-hex-lowercase>"
enabled = true
```

- `AuthConfig::Debug` 实现中对 `token_hash` 统一脱敏输出 `[REDACTED]`。
- 启动校验规则：
  - `name` 非空且在 `api_tokens` 列表内唯一；
  - `token_hash` 必须符合 `sha256:<64位小写十六进制>` 格式；
  - 允许仅配置 `api_tokens`（或同时配置 `username`/`password_hash` 与 `api_tokens`）；两者皆空时保持本机免登兼容（等同 `admin`）。

### 3.2 Token 生成工具（`qsuited auth gen-token`）

在 `bins/qsuited/src/auth_cli.rs` 扩展子命令：

```bash
qsuited auth gen-token --name agent-research-mac --role research
```

- 使用 `OsRng` 生成 32 字节随机数，编码为 `qs_pat_<base64url_no_pad>`（固定前缀便于 Git Secret Scanning 识别防泄露）。
- 计算 `sha256(raw_token)`，在终端一次性打印：
  1. 供客户端 `~/.config/qsuite/client.toml` 使用的明文 Token；
  2. 供粘贴至生产 `/data/qsuite/qsuited.toml` 的 `[[auth.api_tokens]]` TOML 片段。

### 3.3 鉴权中间件与角色权限矩阵

改造 `bins/qsuited/src/http.rs` 中的 `protect` 中间件，将认证主体抽象为 `AuthPrincipal` 并注入请求扩展（Request Extension）：

```rust
pub enum AuthRole {
    ReadOnly,
    Research,
    Admin,
}

pub struct AuthPrincipal {
    pub subject: String,   // 用户名或 token name
    pub role: AuthRole,
    pub via_token: bool,
}
```

- **认证优先级**：
  1. 若请求头携带 `Authorization: Bearer <token>`：走 API Token 校验（禁用或未命中直接返回 `401 unauthorized`，不再回退 Cookie）；**豁免 `Origin` 同源校验**（非浏览器场景无 CSRF 风险）。
  2. 否则回退现有签名 Cookie 校验：校验通过后授予 `AuthRole::Admin`，写操作维持现有 `same_origin` 校验。
- **角色权限矩阵（默认拒绝未明确放行的写操作）**：

| 接口分组 | `readonly` | `research`（Agent 默认） | `admin` |
| --- | :---: | :---: | :---: |
| `GET /api/capabilities`、`GET /api/strategy-sdk`、`GET /api/auth/me` | 允许 | 允许 | 允许 |
| 各类研究只读查询（`GET /studies*`、`/factors*`、`/strategies*`、`/backtests*`、`/curation*`、`/mining/universes`、`/mining/benchmarks`、`/tasks*` 脱敏摘要） | 允许（不含 `mining` 任务） | 允许（`mining` 任务仅限本人免审批提案） | 允许 |
| 因子静态检查、注册、单因子评测、状态/精选更新（`POST /factors/check`、`POST /factors`、`PUT /factors/{t}`、`POST /studies/{t}/factor-evals`、`POST /curation/run`、`PUT /factors/{t}/curation-override`） | 拒绝 (`403`) | 允许 | 允许 |
| Study 创建、基础信息修改与单向收口（`completed` / `voided`）、Seed、Factor Set 创建/预览/更新/取消/重试（不含删除）、Combine 启动/取消 | 拒绝 (`403`) | 允许（`status=active` 仍为 `403`） | 允许 |
| 策略创建、更新、触发在线编译（`POST /strategies`、`PUT /strategies/{t}`、`POST /strategies/{t}/compile`） | 拒绝 (`403`) | 允许 | 允许 |
| 课题回测提交与取消（`POST /studies/{t}/backtest-tasks`、`POST .../cancel`） | 拒绝 (`403`) | 允许 | 允许 |
| 定向 LLM 挖掘提案与取消（`POST /mining-arenas/{t}/llm-proposals`、`GET /llm-proposals*`、`POST /llm-proposals/{id}/cancel`；免审批供应商对应任务的 `GET /tasks*`、`POST /tasks/{id}/cancel`） | 提案只读 / 写操作拒绝 (`403`) | 仅本人提交（免审批供应商自动审批直启且 `review_note="auto-approved"` 脱敏；`llm-mine cancel` 保留本人已批提案止损；`/tasks*` 仅开放本人免审批挖掘任务，`qsuite tasks wait` 仅对 `kind=mining` 的 `/api/jobs/{id}` 403 回退输出任务摘要） | 允许 |
| **LLM 自动挖掘任务管理与运维只读/写操作**（`GET/POST /jobs*`、`GET /status`、`POST /llm-proposals/{id}/approve\|reject`） | 拒绝 (`403`) | **拒绝 (`403`)** | 允许 |
| **样本外推进**（`POST /studies/{t}/advance`） | 拒绝 (`403`) | **拒绝 (`403`)** | 允许 |
| **危险删除**（`DELETE /strategies/{t}`、`DELETE /studies/{t}/backtests/{id}`、`DELETE /studies/{t}/factor-sets/{id}`） | 拒绝 (`403`) | **拒绝 (`403`)** | 允许 |
| **全站运维、算力操控、LLM 密钥与定价管理**（`/settings/*`、`/llm/*`、`/pricing/*`、`/workers/*`、`/autoscaler/*`、`/maintenance/*`、`/background-tasks*` 写操作） | 拒绝 (`403`) | **拒绝 (`403`)** | 允许 |

> 权限不足统一返回 `403 Forbidden`，错误码 `forbidden_role`，并在 `message` 中明确提示当前角色及所需权限（例如提示样本外推进需由管理员在 Web 控制台执行）。

---

## 4. 服务端 HTTP API 补齐契约（`qsuited`）

在保留现有路由 100% 兼容的前提下，新增以下 6 个端点（均挂载在 `/api` 下）：

### 4.1 `GET /api/capabilities`

将原 `bins/qfactor/src/capabilities.rs` 中的因子 DSL 与数据状态构建逻辑迁入共享库（如 `qsuite-research`），由 `qsuited` 的 `GET /api/capabilities` 直接提供，随后整体移除 `bins/qfactor`。

返回 JSON 结构：

```json
{
  "server_version": "0.1.0",
  "auth": {
    "subject": "agent-research-mac",
    "role": "research"
  },
  "data_store": {
    "available": true,
    "schema_version": 2,
    "calendar_start_date": "2010-01-04",
    "latest_trade_date": "2026-12-18",
    "tables": { "trading_calendar": true, "security_info": true, "security_industry": true, "share_capital": true },
    "available_index_universes": ["000300.SH", "000905.SH", "000016.SH"],
    "available_benchmarks": ["000300.SH", "000905.SH", "000016.SH"]
  },
  "factor_dsl": {
    "syntax_operators": [ "..." ],
    "typing_rules": [ "..." ],
    "builtin_fields": [ "..." ],
    "operators": [ "..." ]
  },
  "strategy_sdk": {
    "abi_version": 1,
    "sdk_fingerprint": "sdk-v1-...",
    "templates": [
      { "key": "factor_topk_rebalance", "name": "...", "description": "...", "is_default": true }
    ]
  }
}
```

### 4.2 `GET /api/strategy-sdk`

直接暴露 `qsuite-strategy-compiler` 内嵌的 `SDK` 源码清单：

```json
{
  "abi_version": 1,
  "sdk_fingerprint": "sdk-v1-...",
  "files": [
    { "path": "Cargo.toml", "sha256": "...", "content": "..." },
    { "path": "src/lib.rs", "sha256": "...", "content": "..." },
    { "path": "src/types.rs", "sha256": "...", "content": "..." },
    { "path": "src/context.rs", "sha256": "...", "content": "..." },
    { "path": "src/ffi.rs", "sha256": "...", "content": "..." }
  ]
}
```

### 4.3 `POST /api/factors/check`

- **请求体**：
  ```json
  {
    "toml": "[params]\nwin = 20\n[steps]\noutput = \"-cs_rank(ts_std(ts_ret(close, 1), win))\"",
    "params": { "win": "20" }
  }
  ```
- **响应体**：返回 `ok: true`、`expr_hash`、`warmup_days`、`steps`（每步的 `name`、`shape`、`value_type`）；校验失败返回 `422` 及结构化错误信息（步骤名、原因、建议）。

### 4.4 `POST /api/factors`

- **请求体**：
  ```json
  {
    "study": "my_study",
    "toml": "...",
    "name": "vol_rev_20d",
    "description": "20日收益波动率反转",
    "parents": ["12"],
    "source": "llm"
  }
  ```
- **行为**：复用 `qsuite-factor-store` 原子创建逻辑，返回 `201 Created` 及新因子记录（含 `id`、`expr_hash`）；若 `expr_hash` 已存在则返回对应冲突详情或既有因子 ID。

### 4.5 单因子异步评测（走 `qworker` 算力）

课题和靶场都通过 `qworker` 评测已入库的因子并持久化结果。新因子须先通过 `POST /api/factors` 注册并登记谱系。评测时用字符串传入因子 ID 或名称，最小请求体为 `{"factor":"12"}`。提交成功返回 `202 Accepted`，响应包含 `task_id`、`eval_id` 和 `status: "queued"`。

- **`POST /api/studies/{target}/factor-evals`** 使用课题当前样本段。省略 `segment_seq` 或传 `null` 时取 `current_segment_seq`，指定其他段返回 `409`。A 股历史补评（`backfill`）沿用原评测的归档区间。
- **`POST /api/mining-arenas/{target}/factor-evals`** 使用靶场配置的起止日期，不支持指定 `segment_seq` 或 `backfill`。

两个接口对 A 股和加密市场都不接受日期覆盖。请求体顶层或 `overrides` 中出现 `start_date` 或 `end_date`，即使只传一个字段，也会返回 `422 invalid_json`，由 `error.field` 指明字段。URL 查询参数不改变评测区间。`params` 用于传递公式参数，不能指定评测区间。

下例在 A 股课题的当前样本段评测因子 `12`。

```json
{
  "factor": "12",
  "params": {},
  "segment_seq": null,
  "include_series": false,
  "overrides": {
    "exec_price": "open",
    "neutralize": "sector",
    "decay": 0,
    "truncation": 0.08
  }
}
```

**`GET /api/studies/{target}/factor-evals/{eval_id}`** 和 **`GET /api/mining-arenas/{target}/factor-evals/{eval_id}`** 返回单评详情。状态为 `queued | running | cancelling | succeeded | failed | cancelled`。轮询至 `succeeded`、`failed` 或 `cancelled` 即可停止，失败原因见 `error`。

- A 股评测成功后返回 `report` 和摘要 `eval`。报告包括 IC、Rank IC、IR、t 值、年化超额、Sharpe、最大回撤、换手和分年度明细，启用分组时还包括分组收益。`include_series: true` 会附带逐日收益和 IC 序列。
- 加密评测成功后返回 `ts_report`，`report` 为 `null`。`include_series: true` 会附带逐日曲线。
- 向详情路径追加 `/cancel` 并发送 `POST` 可请求取消。排队中取消直接返回 `cancelled`，运行中取消可能先返回 `cancelling`，此时需继续轮询详情。

### 4.6 课题回测明细导出

- **`GET /api/studies/{target}/backtests/{run_id}/export`**：在现有 `GET /studies/{target}/backtests/{run_id}` 基础上提供完整可落盘的归因导出包（汇总指标、每日净值与基准曲线、换手与费用拆解、完整成交记录），便于外部仓库直接用 Python 进行画图与深度归因。

---

## 5. 薄客户端 CLI 设计（`bins/qsuite`）

### 5.1 工程定位与依赖

- 新增 workspace member `bins/qsuite`（二进制名 `qsuite`）。
- 严格零重依赖：仅依赖 `clap`、`ureq`（TLS 使用 `platform-verifier`）、`serde`、`serde_json`、`toml`、`sha2`、`thiserror`。不引入 `tokio`、`rusqlite`、`parquet` 或任何计算引擎 crate。

### 5.2 配置查找与密钥严格隔离

1. **用户级凭证文件**（不入 Git，权限须为 `0600`，过宽时打印安全警告）：`~/.config/qsuite/client.toml`
   ```toml
   default_profile = "prod"

   [profiles.prod]
   url = "https://qsuite.example.com"
   token = "qs_pat_..."
   timeout_secs = 60

   [profiles.dev]
   url = "http://127.0.0.1:7879"
   token = ""
   ```
2. **项目级配置文件**（不含任何密钥，安全提交至外部研究仓库 Git）：向上查找最近的 `.qsuite.toml`
   ```toml
   profile = "prod"
   study = "hs300_alpha_2026"
   factors_dir = "factors"
   strategies_dir = "strategies"
   sdk_dir = ".qsuite/sdk/qsuite-strategy-sdk"
   ```
3. **优先级**：CLI flags（`--profile` / `--url` / `--token` / `--study`） > 环境变量（`QSUITE_PROFILE` / `QSUITE_URL` / `QSUITE_TOKEN` / `QSUITE_STUDY`） > 项目 `.qsuite.toml` > 用户 `~/.config/qsuite/client.toml`。

### 5.3 核心子命令树与交互约定

所有子命令支持全局参数 `--json`（纯 JSON 输出至 `stdout`，日志/进度仅走 `stderr`）、`--profile`、`--study`；所有异步提交命令均支持 `--wait`（轮询直至终态，失败时返回非零退出码并输出结构化诊断）。

| 命令 | 说明 |
| --- | --- |
| `qsuite init [--study <name>] [--profile prod]` | 初始化外部研究仓库：写入 `.qsuite.toml`、更新 `.gitignore`（忽略 `.qsuite/`）、同步 SDK、生成精简 `AGENTS.md` 骨架 |
| `qsuite auth whoami [--json]` | 验证连通性、Token 有效性及当前服务端角色（`readonly` / `research` / `admin`） |
| `qsuite capabilities [--json]` | 拉取 `GET /api/capabilities`（数据水位线、因子 DSL、策略 SDK 版本与模板） |
| `qsuite sdk sync [--dir <path>]` | 拉取 `GET /api/strategy-sdk`，校验 `sha256` 并原子写入 `.qsuite/sdk/qsuite-strategy-sdk/` |
| `qsuite study list \| show \| create \| seed [--wait]` | 课题列表、详情（含已解锁样本段边界）、创建与触发种子因子评估（默认不提供 `advance` 给非 admin，若调用由服务端 `403` 拦截） |
| `qsuite factor check <file.toml \| ->` | 远程静态检查因子表达式与物理量纲 |
| `qsuite factor create <file.toml> --name <n> --desc <d> [--parent <id>] [--source llm]` | 注册因子至 prod 因子库 |
| `qsuite factor eval <id_or_name> [--segment <seq> \| --arena <target>] [--wait \| --no-wait] [--daily-csv <p>] [--ic-csv <p>] [--json]` | 默认在课题当前段评测，`--arena` 改用靶场区间。无起止日期选项。默认等待终态，`--no-wait` 只取提交回执，不能同时导出 CSV。`--ic-csv` 仅适用于 A 股 |
| `qsuite factor eval-show <eval_id>` / `qsuite factor eval-cancel <eval_id>` | 查询或取消课题单评，使用当前选定的课题 |
| `qsuite factor eval-backfill --segment <seq> [--apply]` | 预览 A 股课题当前段中缺少研究指标或费率已变化的评测。加 `--apply` 按归档区间逐条补评 |
| `qsuite factor list \| show \| status` | 查询因子库与更新因子评审状态 |
| `qsuite curate stats \| run [--wait] \| show <factor> \| override <factor>` | 因子精选统计、触发精选计算与查看/覆盖精选状态 |
| `qsuite factor-set list \| show \| create \| preview` | 管理课题候选因子集 |
| `qsuite combine run --factor-set <id> --wait [--json]` / `list` / `show` | 触发与查看 LightGBM 因子组合训练与评测 |
| `qsuite gp start --arena <target> [--wait] [--json]` | [GP 挖掘](gp-mining.md#62-远程-qsuite-cli-规范)默认立即返回运行记录。加 `--wait` 后成功返回最终记录，均从顶层读取 `task_id` 和 `status`。完整详情用 `qsuite gp show <task_id> --arena <target>` 查询 |
| `qsuite strategy templates` / `init <dir> --template <key>` | 列出内置策略模板，或生成声明式策略目录与本地 `Cargo.toml` |
| `qsuite strategy push <dir_or_toml> [--compile] [--force-compile] [--wait] [--json]` | 幂等 upsert 本地 `strategy.toml` + `strategy.rs` 至 prod；源码未变且已有成功 build 时默认复用已有产物，传入 `--force-compile` 强制重编 |
| `qsuite strategy pull <name_or_id> <dir>` | 从 prod 拉取已有策略源码与元数据到本地 Git 目录 |
| `qsuite strategy list \| show \| build <strategy> <build_id>` | 查看策略库与编译产物详情 |
| `qsuite backtest run --strategy <name> [--factor slot=id]... [--param k=v]... --wait [--json]` | 在 Study 中提交策略回测并等待完成 |
| `qsuite backtest list \| show <run_id> \| compare <a_id> <b_id> \| trades <run_id> \| logs <task_id> \| export <run_id> --out <dir>` | 回测结果查询、双运行对比、成交明细与归因数据落盘 |

### 5.4 声明式策略目录与本地 `cargo check` 协同

外部仓库中每个策略采用标准目录结构：

```text
strategies/topk_momentum/
├── strategy.toml      # 声明 name、description、source、factor_slots、param_specs（与 prod 对齐）
├── strategy.rs        # 纯策略源码（与 qsuited 在线编译器输入逐字节一致）
└── Cargo.toml         # 本地 IDE/cargo check 轻量配置，path 指向 ../../.qsuite/sdk/qsuite-strategy-sdk
```

`strategy.toml` 示例：

```toml
name = "topk_momentum"
description = "基于组合信号的 Top-K 缓冲调仓策略"
source = "strategy.rs"

[[factor_slots]]
slot = "signal"
description = "主选股打分信号"
required = true

[[param_specs]]
key = "top_k"
default_value = "20"
description = "目标持仓标的数"
```

本地 `Cargo.toml` 由 `qsuite strategy init` 自动生成：

```toml
[package]
name = "topk_momentum"
version = "0.1.0"
edition = "2024"

[lib]
path = "strategy.rs"
crate-type = ["cdylib"]

[dependencies]
qsuite-strategy-sdk = { path = "../../.qsuite/sdk/qsuite-strategy-sdk" }
```

- **本地阶段**：研究员与 AI Agent 可直接执行 `cargo check` 享受毫秒级类型检查与 `rust-analyzer` 补全。
- **远端阶段**：执行 `qsuite strategy push strategies/topk_momentum --compile --wait`，CLI 仅上传 `strategy.toml` 元数据与 `strategy.rs` 源码文本；prod `qsuited` 使用服务端内嵌同版本 SDK 在 Linux `x86_64` 目标环境编译出动态库并缓存，彻底消除跨 OS/ABI 差异。

---

## 6. 退役 `qfactor` / `qbacktest` 与内部依赖迁移

去除 `bins/qfactor` 与 `bins/qbacktest` 后，workspace 二进制收敛为 `qsuited`、`qworker`、`qdata`、`qsuite` 四个程序，需同步完成以下 4 项无损迁移：

1. **策略插件进程外自省迁移（`qbacktest inspect` → `qworker inspect-strategy`）**：
   - `crates/qsuite-strategy-compiler` 原本通过子进程调用 `qbacktest inspect <plugin> --format json` 隔离加载动态库，防止损坏的 `.so`/`.dylib` 拖垮 `qsuited` 主进程。
   - 迁移为在 `qworker` 中新增轻量同步子命令 `qworker inspect-strategy <plugin> --format json`（`qworker` 已链接 `qsuite-plugin-loader` 且本就是 `qsuited` 必选依赖 `[binaries].qworker`）。
   - 同步移除 `crates/qsuite-storage/src/config.rs`、`crates/qsuite-jobs/src/config.rs` 与 `bins/qsuited/src/config.rs` 中冗余的 `qbacktest` 二进制配置项，并更新 `crates/qsuite-strategy-compiler/tests/offline.rs` 与 `bins/qsuited/tests/strategy_workbench.rs`。
2. **聚宽因子对账脚本适配（`tools/jq_reconcile/factor_reconcile.py`）**：
   - 将原脚本中调用本地 `qfactor eval - --no-save` 的步骤切换为调用 `qsuite`（面向本机 dev `qsuited` 沙盒执行 `qsuite factor create` + `qsuite factor eval <id> --wait --json ... --daily-csv ... --ic-csv ...`，参数 `--qsuite-bin` / `--study` / `--profile`），保留完整 `< 1e-9` 因子交叉对账回归能力与配套单测通过。
3. **构建、容器与本地部署脚本收口**：
   - `Cargo.toml`：移除 `bins/qfactor`、`bins/qbacktest`，新增 `bins/qsuite`。
   - `Dockerfile`：移除 `qfactor` / `qbacktest` 编译与拷贝，镜像内保留 `qsuited`、`qworker`、`qdata`、`qsuite`（方便宿主机/容器内直接调试）。
   - `scripts/deploy-local.sh` 与 `deploy/install-host-clis.sh`：二进制列表更新为 `(qsuited qworker qdata qsuite)`，并清理历史残留的旧 CLI 符号链接/提示文案。
4. **错误提示与文档清理**：
   - 更新 `crates/qsuite-factor-store/src/store/study.rs`、`bins/qsuited/src/storage_cli.rs`、`README.md` 与 `docs/guides/aliyun-deploy.md` 中指向 `qfactor` / `qbacktest` 的命令示例。

---

## 7. AI Agent 赋能层（全局 Skill 与仓库引导）

1. **升级全局 Skill**：
   - 新增 `~/.gemini/config/skills/qsuite-research/SKILL.md` 并移除旧版 `~/.gemini/config/skills/qfactor-research/`（避免触发冲突）。
   - Skill 强制工作流：
     1. 开工前执行 `qsuite auth whoami --json` 与 `qsuite capabilities --json`（Single Source of Truth）；
     2. 严格遵守样本内外隔离（所有探索与调参仅在 Study 当前已解锁样本段内完成；样本外由人类在 Web 推进）；
     3. 因子研发走 `check → create → eval --wait` 闭环（禁止无入库的临时试探）；
     4. 策略研发走 `sdk sync → strategy init/edit → cargo check → strategy push --compile --wait → backtest run --wait → backtest compare/export` 闭环；
     5. 遇数据/算子/SDK 能力缺口或平台缺陷时，严禁静默魔改金融语义，不再在研究仓库维护本地 `qsuite-requests/` 文件；先查重并在对话中完整展示草案，**经用户明确确认后**直接提交为 `yizhenfei/qsuite` 的 GitHub Issue（需求挂 `enhancement` + `status:needs-design`，缺陷挂 `bug` + `status:ready-for-rd`），由 RD 产出 `docs/design/` 方案并停等用户确认后开发落地。
2. **外部仓库 `AGENTS.md`**：由 `qsuite init` 生成精简模板，记录本仓库默认 Study、目录约定与样本段纪律，不重复堆砌已在全局 Skill 中定义的通用 CLI 文档。

---

## 8. 分阶段实施与验收计划

| 阶段 | 核心交付 | 验收标准 |
| --- | --- | --- |
| **Phase 1：鉴权与角色护栏** | `AuthConfig.api_tokens`、`qsuited auth gen-token`、`protect` 中间件 Bearer + RBAC 拦截 | 单元测试覆盖有效/无效/禁用 Token、三角色权限矩阵、`research` 调用 `advance` 与 `/settings/*` 返回 `403` |
| **Phase 2：服务端 API 补齐与自省迁移** | 将 DSL capabilities 迁入共享库；新增 `GET /api/capabilities`、`GET /api/strategy-sdk`、`POST /api/factors/check`、`POST /api/factors`、单因子 `qworker` 评测端点、`backtests/{id}/export`；`qworker inspect-strategy` 替代 `qbacktest inspect` | 集成测试打通端到端 HTTP 调用、`qworker` 单因子评测（含样本段越界拦截与评测持久化）及在线策略编译自省 |
| **Phase 3：薄客户端 `bins/qsuite`** | 完整 `qsuite` CLI（配置隔离、全命令 `--json`/`--wait`、`sdk sync`、`strategy push/pull/init`、`init` 脚手架） | 离线 mock HTTP server 集成测试覆盖全部子命令、`strategy.toml` 同步、`sdk sync` 校验与本地 `cargo check` 验证 |
| **Phase 4：退役 `qfactor`/`qbacktest`、Skill 升级与全量验收** | 删除 `bins/qfactor` 与 `bins/qbacktest`；适配 `Cargo.toml`、`Dockerfile`、`scripts/deploy-local.sh`、`deploy/install-host-clis.sh`、`tools/jq_reconcile/factor_reconcile.py`；更新 `README.md` 与 `docs/guides/aliyun-deploy.md`；迁移全局 Skill 为 `qsuite-research` | 全量 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo nextest run` 通过，并在真实临时外部目录跑通 `qsuite init` → `cargo check` → `push --compile` → `backtest` 端到端链路 |

---

## 9. 多市场扩展契约（`cn_a` / `crypto`）

- **`GET /api/capabilities[?market=cn_a|crypto]`**：返回 `crypto_data_store` 快照水位线、`factor_dsl.research_modes`、`factor_dsl.typing_rules.market_constraints`，并在每个 `builtin_fields[]` / `operators[]` 上标注 `markets`；传入 `?market=` 时直接过滤。`strategy_sdk.templates[]` 标注所属 `market`。
- **`POST /api/factors/check`**：新增可选 `market` 与 `study` 字段，按解析出的市场域调用 `check_factor_for_market`。
- **`qsuite` CLI 多市场选项**：
  - `qsuite capabilities [--market cn_a|crypto] --json`
  - `qsuite factor check <file> [--market cn_a|crypto] --json`
  - `qsuite study list [--market cn_a|crypto] --json`
  - `qsuite study create --market crypto --bar-interval 1h --fee-bps 5 --universe BTCUSDT-PERP.BINANCE ...`
  - `qsuite strategy list [--market cn_a|crypto] --json`（`strategy init`/`push` 自动读写 `strategy.toml` 中的 `market` 字段）。
- `qsuite init` 生成的 `AGENTS.md` 同步提醒多市场自省入口。
