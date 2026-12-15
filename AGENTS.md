# QSuite 项目约定

目标平台见项目 [README](README.md#目标平台)。

## 技术栈与工程结构

- 项目默认使用 Rust（2024 / stable 工具链）开发，通过 Cargo workspace 按职责组织库（library crate）与可执行程序（binary crate）。
- 共享领域模型、数据存储、行情、交易与策略逻辑按独立职责拆分为库 crate；可执行程序只保留入口组装、CLI 解析与运行编排代码，程序之间不相互依赖。
- 价格、金额、分红与复权因子统一使用定点整数或十进制精确类型（结合 `i64` / `i128` 运算），禁止在行情存储、订单价格或资金记账路径使用二进制浮点数（`f32` / `f64`）。
- **生产数据保护与演进原则**：新功能与架构重构不得丢失已有生产环境数据（支持通过可接受的停机维护与一次性数据库 Schema 迁移完成无损升级）；在满足生产数据零丢失的前提下，代码与数据结构应尽量直接演进到位，不长期保留冗余的历史兼容包袱。

## 开发流程

- 不再维护 `docs/plans/` 下的拆分计划文档；用户提出需求后，先与用户沟通并澄清需求的主要内容、边界与验收预期。
- 根据需求规模与开发周期判断实现方式：
  - 适合快速完成的小需求，直接在 `main` 分支上开发。
  - 耗时较长或改动较大的需求，创建独立分支（起一个清晰反映主题的分支名），并配合独立的 Workspace（如 `git worktree`）进行开发。
- 在独立 `git worktree` 中如需基于真实行情或数据库进行开发调试，通过 `scripts/init-dev-home.sh` 初始化本地隔离沙盒（`./.dev-home/` 与 `./qsuited.toml`；新行情接入加 `--writable-market` 或 `--empty-market`），禁止直接读写本机生产配置（如 `~/.config/qsuite/prod.toml`）与生产库。
- 当用户在独立 `git worktree` 会话中要求合并回 `main` 分支时，主动执行合并回 `main`（含冲突处理与全量校验），合并校验通过后立即自动清理该分支及对应 `git worktree`，无需再次向用户确认。

## 协作与开发分工

- 架构设计、边界条件推演、异常归因审阅，以及仓库内所有面向人阅读的文档（包括 `README.md`、`AGENTS.md`、`docs/` 下的设计方案、复盘报告及注释说明）均由 Gemini 亲自撰写与维护，禁止由 Codex 代笔。
- 对于 UI/样式/文案微调、少量局部修改或其他由 Gemini 判断改动范围很小的代码调整，由 Gemini 直接完成并验证，无需委派 Codex。
- 较大规模或确定性的代码编写、跨文件重构与批量本地自测（`cargo fmt`、`cargo clippy`、`cargo nextest run`）委派给 Codex CLI（`codex exec`）执行，并按复杂度动态选择推理档位（常规工程实现默认 `model_reasoning_effort="medium"`；涉及异步并发状态机、锁顺序与取消安全、复杂借用或严格 `bit-exact` 核心算法重构时升至 `"high"`；纯机械批处理用 `"low"`）；Gemini 在审查代码变更与自测结果通过后再推进后续节点。

## 代码质量与测试

- 提交或交付前通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings` 与 `cargo nextest run`（若涉及文档测试或未安装 `cargo-nextest` 则使用 `cargo test`）。
- 单元测试与集成测试默认离线可重复运行，不依赖外部实时网络；真实外部数据源探针或联调验收通过显式命令或 `#[ignore]` 隔离。
