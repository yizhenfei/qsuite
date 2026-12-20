# QSuite 项目约定

目标平台见项目 [README](README.md#目标平台)。

## 技术栈与工程结构

- 项目默认使用 Rust（2024 / stable 工具链）开发，通过 Cargo workspace 按职责组织库（library crate）与可执行程序（binary crate）。
- 共享领域模型、数据存储、行情、交易与策略逻辑按独立职责拆分为库 crate；可执行程序只保留入口组装、CLI 解析与运行编排代码，程序之间不相互依赖。
- 价格、金额、分红与复权因子统一使用定点整数或十进制精确类型（结合 `i64` / `i128` 运算），禁止在行情存储、订单价格或资金记账路径使用二进制浮点数（`f32` / `f64`）。
- **生产数据保护与 Schema 极简演进原则**：
  - 新功能与架构重构不得丢失已有生产环境数据（支持通过可接受的停机维护与一次性数据库 Schema 迁移完成无损升级）；在满足生产数据零丢失的前提下，代码与数据结构直接演进到位，不长期保留冗余的历史兼容包袱。
  - **IS-A 关系优先共享主键（`PK = FK`）**：无需兼容旧链接时，子类型扩展表直接复用主表主键作为外键，不引入弱类型多态中间映射表，消除全链路“双 ID”心智负担。
  - **严禁 1:1 子表冗余父表分类列**：父表字段已能通过 `1:1` 主键唯一决定子表语义时，禁止在子表中重复存储同义列，防止状态漂移。
  - **多粒度聚合表优先同构单表 + 原子列**：监控或统计聚合表（如 `1m` / `1h`）优先使用 `granularity` 区分粒度的同构单表，只持久化可无损 `SUM` / `MAX` 聚合的原始原子列（分子/分母与峰值），不在库中冗余存储可由查询层计算的派生比例列。
- **控制面与算力面分工原则**：
  - 凡长周期或计算密集型任务，均须交由 `qworker` 执行，禁止留在 `qsuited` 控制面硬算。
  - **执行器零拓扑感知与流式调度下沉**：领域执行器（如 `qsuite-research`、`qsuite-mining`）只表达逻辑工作集与增量持久化语义，严禁感知集群节点数、物理 CPU 核数或在执行器层手搓预取线程；动态切片、按核数滑动窗口喂料、跨机流水线与内存背压统一收归 `qsuite-jobs::cluster`（如 `KernelBackend::execute_request_stream`），避免让 `qsuited` 串行写库或高频小包屏障成为瓶颈。
  - **大载荷二进制附件与原语横向收敛**：跨节点传输的大体积二进制载荷（如指纹 `blobs`）统一走 `#[serde(skip)]` + 帧尾二进制附件，禁止经 `serde_json` 编码为整数数组；新增或演进通用调度/传输原语时，须顺手盘点全仓同类负载统一收口并移除旧的越界接口。
  - `qworker` 保持纯无状态算力节点定位，最终二进制不得链接 SQLite 数据库驱动或持有外部模型凭证与出网客户端。
  - 若因架构或一致性约束暂时无法满足上述要求，须及时向用户说明冲突点并沟通权衡方案，不得静默妥协。
- **模块分层与单库事务治理原则**：
  - **数据契约与计算解耦**：跨持久化层与计算引擎共享的报告、配置与指标结构体统一置于纯数据契约层（如 `qsuite-factor-types`），存储库（`*-store`）专注持久化与结构校验，不反向依赖行情面板或重计算引擎。
  - **控制面单池与跨表原子事务**：常驻服务（`qsuited`）内所有 SQLite 持久化模块统一共享同一个 `SqlitePool`（`from_pool` 无锁构造；按文件路径开库的 `open_cli*` 入口仅供离线 CLI 与独立单测使用，严禁在常驻服务路径裸开短连接）；凡跨表或跨命名空间的状态流转，底层统一暴露 `&Transaction` 级 `*_in(tx, ...)` 组合原语并在单次 `SqlitePool::write_tx`（`IMMEDIATE`）事务内原子校验提交，禁止在 HTTP 路由层分步串联多次独立写库操作。
- **持久化分层、跨平台派生解耦与常驻文件治理原则**：
  - **事务库零路径与大对象 CAS 分离**：SQLite 仅承载可变结构化真源与小体积配置，严禁在表中持久化宿主机路径列或在库旁散落隐藏状态文件；跨平台不可变大体积二进制资产（如多折/多种子模型权重）统一走内容寻址（CAS `sha256`）独立存储与增量去重热备，防止塞入单库引发多副本 `VACUUM INTO` 热备的 `N` 倍磁盘与 I/O 膨胀。
  - **逻辑版本锚点与平台编译缓存解耦**：业务构建版本仅锚定跨平台无关的源码与契约哈希，绝不绑定特定 OS、CPU 架构或工具链产出的二进制哈希；可由库内源码快速离线重建的平台/ABI 耦合产物归入按 ABI 隔离的缓存目录并在未命中时自动透明补编，确保跨平台恢复与框架升级零人工重编、不污染版本号。
  - **常驻文件 GC 闭环、原地升级与大库在线巡检**：常驻服务自身日志默认仅走 `stderr`（仅显式配置日志目录时落盘），凡落盘非数据库文件均须具备滚动、压缩或引用计数/超期 GC 闭环，严禁预建无读写的空壳目录；存储布局演进须在服务启动阶段按“前置校验写新盘 → 单事务提交 → 提交后清旧目录”自动原地完成；针对数十 GB 级活跃 WAL 库的校验巡检必须直接走 WAL 只读事务，禁止整库拷贝静态文件快照。

## 开发流程

- 不再维护 `docs/plans/` 下的拆分计划文档；用户提出需求后，先与用户沟通并澄清需求的主要内容、边界与验收预期。
- **先设计对齐、再动手实现**：澄清需求后，在编写正式实现代码前，必须先将方案呈现给用户审阅并获得明确确认，禁止未经对齐直接开写代码：
  - 涉及 **UI / 前端界面** 的需求，先给出可预览的界面原型供用户确认；
  - 涉及 **后台 / 引擎 / CLI** 的需求，先产出设计文档（及必要的用户手册）供用户审阅确认。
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
- 在独立 `git worktree` 中隔离构建目录运行涉及 `qworker` 子进程的集成测试时，须确保 `CARGO_BUILD_BUILD_DIR` 与 `CARGO_TARGET_DIR` 指向同一目录并先执行 `cargo build --bin qworker`，避免测试进程找不到同级 `qworker` 二进制。
- 单元测试与集成测试默认离线可重复运行，不依赖外部实时网络；真实外部数据源探针或联调验收通过显式命令或 `#[ignore]` 隔离。

## GitHub Issue Research / RD / QA 协作约定

- 仓库内 Research、RD 与 QA 多会话协作以 GitHub Issue 为唯一异步状态总线，统一通过 `scripts/gh-issue-flow.sh` 维护互斥状态标签：
  - **缺陷路径（`bug`）**：`status:ready-for-rd` → `status:in-progress` → `status:ready-for-qa` → 独立验收通过关单，或打回 `status:reopened`；
  - **需求路径（`enhancement`）**：`status:needs-design` → `status:in-progress`（落盘 `docs/design/`）→ `status:design-review`（**停等用户确认**）→ `approve-design` → 开发落地 → `status:ready-for-qa` → 独立验收通过关单；
  - 累计 2 次验收打回或遇到设计规范冲突统一转为 `status:needs-human`。
- **权责分离与门禁**：
  - 外部研究会话遵循全局 `qsuite-research` Skill：不再维护本地 `qsuite-requests/` 文件，先查重并向用户完整展示草案，**经用户明确确认后**再提交至 GitHub Issue。
  - RD 会话遵循 `.agents/skills/qsuite-issue-rd/SKILL.md`，认领前必须先执行 `scripts/gh-issue-flow.sh claim <id>` 锁单；凡 `enhancement` 需求无论大小，编码前均须先落盘 `docs/design/*.md`、执行 `submit-design` 并当场停等用户确认（`ready-for-qa` 会校验有效 `design-approved`）；提交说明末尾统一标注 `(#<id>)` 或 `Refs #<id>`，**严禁**使用 `Fixes #<id>` / `Closes #<id>` / `Resolves #<id>` 等触发 GitHub 自动关单的关键字，且严禁 RD 自行关闭 Issue。
  - QA 会话遵循 `.agents/skills/qsuite-issue-qa/SKILL.md`，在隔离沙盒中基于目标 Commit 的真实构建产物独立复跑原用例/最小验收样例及同族邻近边界，禁止仅凭 RD 单测结果或文字说明放行，验收通过后由 QA 执行 `verify-pass` 关单。
