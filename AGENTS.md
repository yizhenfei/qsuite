# QSuite 项目约定

目标平台见项目 [README](README.md#目标平台)。

## 技术栈与工程结构

- 项目默认使用 Rust（2024 / stable 工具链）开发，通过 Cargo workspace 按职责组织库（library crate）与可执行程序（binary crate）。
- 共享领域模型、数据存储、行情、交易与策略逻辑按独立职责拆分为库 crate；可执行程序只保留入口组装、CLI 解析与运行编排代码，程序之间不相互依赖。
- 价格、金额、分红与复权因子统一使用定点整数或十进制精确类型（结合 `i64` / `i128` 运算），禁止在行情存储、订单价格或资金记账路径使用二进制浮点数（`f32` / `f64`）。
- **交易域通用抽象与引擎/策略分层原则**：新增证券品类、市场规则、账户结构或交易机制（如 ETF、股指期货、多子账户）时，优先对齐聚宽（JoinQuant）一等通用金融抽象（统一 `SecurityType`、`SubPortfolio`、真实合约乘数/保证金/逐日盯市结算），**引擎层仅负责市场规则、撮合与风控真源，策略层或 `qsuite-strategy-sdk` 负责选股、权重配置与对冲逻辑**；禁止把研究侧特定策略逻辑硬编码为引擎特化 CLI 开关或标的硬编码白名单。
- **生产数据保护与 Schema 极简演进原则**：
  - 新功能与架构重构不得丢失已有生产环境数据（支持通过可接受的停机维护与一次性数据库 Schema 迁移完成无损升级）；在满足生产数据零丢失的前提下，代码与数据结构直接演进到位，不长期保留冗余的历史兼容包袱。
  - **IS-A 关系优先共享主键（`PK = FK`）**：无需兼容旧链接时，子类型扩展表直接复用主表主键作为外键，不引入弱类型多态中间映射表，消除全链路“双 ID”心智负担。
  - **严禁 1:1 子表冗余父表分类列**：父表字段已能通过 `1:1` 主键唯一决定子表语义时，禁止在子表中重复存储同义列，防止状态漂移。
  - **多粒度聚合表优先同构单表 + 原子列**：监控或统计聚合表（如 `1m` / `1h`）优先使用 `granularity` 区分粒度的同构单表，只持久化可无损 `SUM` / `MAX` 聚合的原始原子列（分子/分母与峰值），不在库中冗余存储可由查询层计算的派生比例列。
  - **跨层重构全链路收口红线**：演进接口字段、状态/等待枚举、缓存或快照哈希、内存治理机制及配置项时，须同步盘点并更新全部跨层消费者（后端写点、SQLite 触发器、前端 `types.ts`/词典、远程 `qsuite` CLI、`tools/jq_reconcile/`、`check-invariants.py` 与配置样例），并立即拔除已停刷或废弃的旧分支，严禁留存“新机制已上线但旧分支仍控管逻辑”的半重构状态；涉及量化数值或样本口径变更的改动须与纯工程 `bit-exact` 重构独立立项。
  - **SQLite JSON 字段演进与缺失判定红线**：重命名历史 SQLite JSON 列键名时，反序列化侧仅保留读取用 `#[serde(alias = "...")]`（查询 SQL 用 `COALESCE(json_extract(..., '$.new'), json_extract(..., '$.old'))`），序列化输出一律仅写规范新键名；回填筛选“缺失键”的 SQL 必须使用 `json_type(col, '$.path') IS NULL`，严禁使用 `json_extract(col, '$.path') IS NULL`（后者会把显式 JSON `null` 误判为缺失导致无限重刷）。
- **控制面与算力面分工原则**：
  - 凡长周期或计算密集型任务，均须交由 `qworker` 执行，禁止留在 `qsuited` 控制面硬算。
  - **执行器零拓扑感知与流式调度下沉**：领域执行器（如 `qsuite-research`、`qsuite-mining`）只表达逻辑工作集与增量持久化语义，严禁感知集群节点数、物理 CPU 核数或在执行器层手搓预取线程；动态切片、按核数滑动窗口喂料、跨机流水线与内存背压统一收归 `qsuite-jobs::cluster`（如 `KernelBackend::execute_request_stream`），避免让 `qsuited` 串行写库或高频小包屏障成为瓶颈。
  - **控制面零全量 Blob 驻留与确定性分片透传**：`qsuited` 控制面仅做轻量元数据扫描与原始压缩块（raw compressed chunks）分块流式透传，严禁在控制面内存中全量拉取或解压历史大体积资产（如全库 `FactorFingerprint`）；大基数比对负载须按内容哈希（`SHA-256`）锚定确定性分片修订号下沉至 `qworker` 并行解码与比对（跨轮 `0` 字节重复同步），并同步接入 `SupplyForecast` 算力需求预测与任务核秒记账（`add_task_core_secs_in`）。
  - **大载荷二进制附件与原语横向收敛**：跨节点传输的大体积二进制载荷（如指纹 `blobs`）统一走 `#[serde(skip)]` + 帧尾二进制附件，禁止经 `serde_json` 编码为整数数组；新增或演进通用调度/传输原语时，须顺手盘点全仓同类负载统一收口并移除旧的越界接口。
  - `qworker` 保持纯无状态算力节点定位，最终二进制不得链接 SQLite 数据库驱动或持有外部模型凭证与出网客户端。
  - 若因架构或一致性约束暂时无法满足上述要求，须及时向用户说明冲突点并沟通权衡方案，不得静默妥协。
- **模块分层与单库事务治理原则**：
  - **数据契约与计算解耦**：跨持久化层与计算引擎共享的报告、配置与指标结构体统一置于纯数据契约层（如 `qsuite-factor-types`），存储库（`*-store`）专注持久化与结构校验，不反向依赖行情面板或重计算引擎。
  - **控制面单池与跨表原子事务**：常驻服务（`qsuited`）内所有 SQLite 持久化模块统一共享同一个 `SqlitePool`（`from_pool` 无锁构造；按文件路径开库的 `open_cli*` 入口仅供离线 CLI 与独立单测使用，严禁在常驻服务路径裸开短连接）；凡跨表或跨命名空间的状态流转，底层统一暴露 `&Transaction` 级 `*_in(tx, ...)` 组合原语并在单次 `SqlitePool::write_tx`（`IMMEDIATE`）事务内原子校验提交，禁止在 HTTP 路由层分步串联多次独立写库操作。
  - **事务短持有与热备零写锁**：`IMMEDIATE` 写事务内严禁夹带磁盘压缩、CAS `put_blob`/`fsync` 或网络 I/O（须先完成不可变 CAS 落盘再进事务写元数据）；WAL 读事务仅做短读收集元数据后即释放连接，不得跨海量磁盘文件读取阻塞 `wal_checkpoint`；在线热备（`VACUUM INTO`）与只读巡检统一走独立 WAL 只读连接，严禁占用全局写连接锁，纯读查询严禁调用 `write_tx`。
  - **全局任务投影（`tasks`）与前端词典同源完备原则**：新增或演进接入 `tasks` 主表的任务子类型（`WorkloadId` 或子表同步触发器）时，须同步闭合两条可观测链路：① 算力节点、内存、外部额度与退避重试等阻塞等待原因（`worker` / `memory` / `provider` / `backoff`）统一由底层调度与任务上下文原语按 `(task_id, run_epoch, status='running')` 幂等落库并在就绪或 `Drop` 时自动清零；② 凡同步至 `tasks.stage` / `wait_reason` / `progress_unit` 的后端枚举值，前端全局词典（`ConsoleUI.tsx`）须与业务子视图共享同一份强类型 `Record<Enum, string>` 映射，禁止在子页面私有定义导致全局任务中心退化为 `—`。
- **持久化分层、跨平台派生解耦与常驻文件治理原则**：
  - **事务库零路径与大对象 CAS 分离**：SQLite 仅承载可变结构化真源与小体积配置，严禁在表中持久化宿主机路径列或在库旁散落隐藏状态文件；跨平台不可变大体积二进制资产（如多折/多种子模型权重）统一走内容寻址（CAS `sha256`）独立存储与增量去重热备，防止塞入单库引发多副本 `VACUUM INTO` 热备的 `N` 倍磁盘与 I/O 膨胀。
  - **逻辑版本锚点与平台编译缓存解耦**：业务构建版本仅锚定跨平台无关的源码与契约哈希，绝不绑定特定 OS、CPU 架构或工具链产出的二进制哈希；可由库内源码快速离线重建的平台/ABI 耦合产物归入按 ABI 隔离的缓存目录并在未命中时自动透明补编，确保跨平台恢复与框架升级零人工重编、不污染版本号。
  - **常驻文件 GC 闭环、原地升级与大库在线巡检**：常驻服务自身日志默认仅走 `stderr`（仅显式配置日志目录时落盘），凡落盘非数据库文件均须具备滚动、压缩或引用计数/超期 GC 闭环，严禁预建无读写的空壳目录；存储布局演进须在服务启动阶段按“前置校验写新盘 → 单事务提交 → 提交后清旧目录”自动原地完成；针对数十 GB 级活跃 WAL 库的校验巡检必须直接走 WAL 只读事务，禁止整库拷贝静态文件快照。
- **多市场（`cn_a` / `crypto`）控制面分流与边界防呆原则**：
  - **先分流市场再解析市场专属类型**：共用控制面入口须在调用 A 股专用解析/模板函数（如 `segment_template` 解析 `UniverseSpec`/`SecurityId`）之前先按 `market` 分流，禁止让加密标的落入 A 股解析路径。
  - **跨市场参数零静默忽略且校验先于锁冲突**：请求体含跨市场覆盖项时，须先于 `mining-range` / `holdout_audit` 等业务锁（`Conflict`）执行跨市场互斥校验并返回 `Invalid`（明确列出不支持的字段名）；CLI 经 `compact(json!(...))` 发送可选浮点参数时优先使用 `Option<serde_json::Number>`，防止 `NaN`/`inf` 序列化为 `null` 后被静默丢弃。
  - **日内加密区间纯日期 `end_date` 采用闭区间语义**：解析 `YYYY-MM-DD` 纯日期起止边界时，`start` 取当日 `00:00:00.000Z`，`end` 取当日 `23:59:59.999Z`（次日 `00:00:00Z - 1ms`），RFC3339 精确时间戳保持原值，并显式校验 `start_time_ms <= end_time_ms`。
- **CLI 与 HTTP 接口契约一致性原则**：
  - 异步长命令默认等待终态并提供 `--no-wait`（与 `--wait` 互斥）；轮询层仅对 `GET` 请求做瞬断/超时/`502..=504` 指数退避重试，实时进度与 ETA 仅输出至 `stderr`，确保 `stdout` 保持纯净最终 JSON。
  - 支持局部覆写（partial deep-merge）的请求体统一启用 `#[serde(default, deny_unknown_fields)]` 与 `ApiJson<T>`（输出精确字段路径与拼写建议的 `422`）；新增顶层请求字段（如 `tags`）时必须同步更新客户端分流白名单（如 `COMBINE_REQUEST_KEYS`），防止被误归入嵌套配置触发 `422`；自定义可选字段反序列化辅助函数必须显式将 JSON `null` 映射为 `Ok(None)`。
  - 离散 CLI 参数（`--sort` / `--kind` / `--status` / `--format` 等）统一采用 `clap::ValueEnum`（集中于 `bins/qsuite/src/enums.rs`），分页/数量参数显式标注范围校验（如 `--limit <1..=200>`）。

## 开发流程

- 不再维护 `docs/plans/` 下的拆分计划文档；用户提出需求后，先与用户沟通并澄清需求的主要内容、边界与验收预期。
- **先设计对齐、再动手实现**：澄清需求后，在编写正式实现代码前，必须先将方案呈现给用户审阅并获得明确确认，禁止未经对齐直接开写代码：
  - 涉及 **UI / 前端界面** 的需求，先给出可预览的界面原型供用户确认；
  - 涉及 **后台 / 引擎 / CLI** 的需求，先产出设计文档（及必要的用户手册）供用户审阅确认。
- **发布模型（Always-Shippable `main` + 常驻 `dev` 集成分支）**：见 [docs/design/release-model.md](docs/design/release-model.md) 与 [docs/design/auto-release-and-cli-distribution.md](docs/design/auto-release-and-cli-distribution.md)。所有变更均在独立特性分支 / `git worktree` 中开发，通过 GitHub PR（统一 `Create a merge commit` + Required Checks）合入，本地严禁直接 `git push origin main` 或 `git push origin dev`：
  - **双分支流转规范**：常规研发、重构与性能优化 PR 默认基于最新 `origin/dev` 切出并指定 `--base dev` 合入 `dev` 集成分支（`strict: false` + 6 项必检项），降低并发 PR 互相打断与重复全量重跑；待批量集成验证稳定后，再提交 `dev -> main` 批量发版 PR（`strict: true` + 6 项必检项）进入生产发布通道；
  - **紧急 hotfix 回并防漏**：仅生产紧急故障修复允许基于 `origin/main` 直合 `main`；每次 `push` 到 `main` 后，`.github/workflows/sync-main-to-dev.yml` 会自动检测 `compare/dev...main` 并在存在净文件差异时幂等创建或更新 `chore/sync-main-to-dev -> dev` 同步 PR，防止 hotfix 漏回并进 `dev`。
- **确认提交后自主闭环 PR 合入**：用户确认提交或合入当前需求后，Agent 无需再就推送分支、创建 PR、修复 CI 或执行合入逐项请示，直接推送特性分支并创建 GitHub PR，持续跟进 Required Checks、Up-to-date 基线同步、冲突及审计反馈；若出现 CI 失败、静态守卫/测试报错、合并冲突或版本号碰撞等合入问题，主动修正并重新推送直至全绿，随后按统一策略（`gh pr merge --merge`）完成合入。推送与合入仅触发 CI 流水线，不自动执行生产部署；仅当涉及需求/口径变更、破坏性方案取舍或外部权限阻塞时才暂停找用户确认。
- 首次检出仓库后执行 `./scripts/install-hooks.sh` 启用 `.githooks/`（`pre-commit` 秒级防呆与增量校验，`pre-push` 拦截直推 `main`/`dev` 并运行 `./scripts/qa-check.sh static`）。
- 在独立 `git worktree` 中如需基于真实行情或数据库进行开发调试，通过 `scripts/init-dev-home.sh` 初始化本地隔离沙盒（`./.dev-home/` 与 `./qsuited.toml`；新行情接入加 `--writable-market` 或 `--empty-market`），禁止直接读写本机生产配置（如 `~/.config/qsuite/prod.toml`）与生产库。
- PR 合入 `main` 后的本地同步与收尾按 worktree 归属区分处理（统一先将本地 `main` 快进同步至最新 `origin/main`）：
  - **会话托管 worktree**（位于 `~/.gemini/antigravity/worktrees/` 下，与当前对话环境绑定）：**保留 worktree 目录**不自动删除，将当前 worktree 快进/重置至最新 `main`（若期间另建了已合并的临时特性分支则顺手清理该分支名），以便在同一会话中无缝继续后续开发；仅在用户明确要求销毁当前工作区，或后续通过归档会话 GC 回收时再移除。
  - **独立临时 worktree**（手动或脚本创建的非会话绑定目录）：合并校验通过且确认工作区干净后，立即自动清理该分支及对应 `git worktree`（若使用 `gh pr merge --delete-branch`，需先确认 worktree 目录仍存在再执行 `git worktree remove`，避免重复删除报 exit `128`），无需再次向用户确认。

## 协作与开发分工

- 架构设计、边界条件推演与异常归因审阅由 Gemini 负责把关。
- 对于 UI/样式/文案微调、少量局部修改或其他由 Gemini 判断改动范围很小的代码调整，由 Gemini 直接完成并验证，无需委派 Codex。
- 较大规模或确定性的代码编写、跨文件重构与批量本地自测（`cargo fmt`、`cargo clippy`、`cargo nextest run`）委派给 Codex CLI（`codex exec`）执行，并按复杂度动态选择推理档位（常规工程实现默认 `model_reasoning_effort="medium"`；涉及异步并发状态机、锁顺序与取消安全、复杂借用或严格 `bit-exact` 核心算法重构时升至 `"high"`；纯机械批处理用 `"low"`）；Gemini 在审查代码变更与自测结果通过后再推进后续节点。

## 代码质量与测试

- 提交或交付前按改动范围运行 `./scripts/qa-check.sh static`（零编译：fmt + ShellCheck + 不变量 + hook/脚本测试 + ruff）、`./scripts/qa-check.sh fast`（加 web + jq/crypto 对账）或 `./scripts/qa-check.sh all`（含 `clippy --all-targets -- -D warnings`、策略 workspace 检查、doctests、构建 `qworker` 与 `cargo nextest run`）。
- 在独立 `git worktree` 中隔离构建目录运行涉及 `qworker` 子进程的集成测试时，`./scripts/qa-check.sh rust` 会自动对齐 `CARGO_BUILD_BUILD_DIR` 与 `CARGO_TARGET_DIR` 并先执行 `cargo build --bin qworker`，避免测试进程找不到同级 `qworker` 二进制。
- 在 PTY 环境下直接运行 `cargo nextest` 或默认 `./scripts/qa-check.sh` 可能吞掉失败用例名与 panic 堆栈；排查或全量验证 Rust 测试时优先设置 `QSUITE_NEXTEST_PROFILE=ci`（落盘 `target/nextest/ci/junit.xml`）或通过管道/重定向捕获完整输出。
- 涉及递增 `PROTOCOL_VERSION`（`crates/qsuite-worker-proto/src/lib.rs`）、`qsuite-factor-service` Schema（`CURRENT_DB_VERSION` / `FACTOR_MIGRATIONS` / `schema_v*.sql`）或 `qsuite-backtest-store` Schema（`BACKTEST_MIGRATIONS` / `schema_v*.sql`）的分支在 `rebase` 或 `merge` 目标主干（`origin/dev` / `origin/main`）后，须显式对照基线核验全部版本号严格大于主线（防止 Git 对相同整数改动无冲突自动合并造成静默碰撞）；遇 `schema_v*.sql` `add/add` 冲突时一律保留主线已合入版本（`git checkout --theirs`），将当前分支迁移顺延至 `v{N+1}`。增量迁移测试统一使用各 store 提供的 `open_at_version(path, v)` 夹具（`qsuite_storage::sqlite::open_at_version`、`open_tasks_at_version`、`FactorService::open_at_version`、`BacktestStore::open_at_version`、`Store::open_at_version`）只测 `N -> N+1` 或 `N -> latest` 语义迁移，**禁止**在无关测试中硬编码 `CURRENT_DB_VERSION == <具体数字>` 或全量手工枚举 `schema_migrations` 清单。
- **新测试独立文件规范（去冲突热点）**：**禁止**向巨型单文件测试尾部追加新用例（重点冲突热点包括 `bins/qsuited/tests/http.rs`、巨型 `crates/qsuite-factor-service/src/tests.rs`、`crates/qsuite-jobs/tests/workflow.rs`、`crates/qsuite-backtest-store/src/tests.rs` 等）。所有新功能、Bug 修复与迁移回归测试一律新建按主题命名的独立测试文件（如 `bins/qsuited/tests/<topic>.rs` 复用 `bins/qsuited/tests/common/mod.rs` 中的 `fixture`/`request`/`api`/`get`，或各 crate 下的 `tests/<topic>.rs` / 模块子测试文件 `src/tests/<topic>.rs`），降低并行 PR 的合并冲突面。
- **增量 Diff 覆盖率门禁（`>= 90%`）与 `llvm-cov` 测试确定性**：PR 必选检查强制要求新增非测试 Rust 代码行覆盖率 `>= 90.0%`（本地 `./scripts/qa-check.sh diff-cov [origin/dev|origin/main]` 比较的是 **`<base_ref>...HEAD` 已提交差异**，执行前须先完成本地提交），且静态守卫禁止空/平凡测试、覆盖率豁免逃逸与无断言测试；新增 lint 抑制一律使用带 `reason` 的 `#[expect(..., reason = "...")]`（禁用新增 `#[allow(...)]`）；编写受 `llvm-cov` 慢速插桩影响的集成/快照测试时，快照对比须剥离易变时间戳（如 `eval.evaluated_at`），调用 `save_and_complete_*` 前须显式将 `queued` 任务置为 `running` 而非依赖后台调度器竞态抢跑。
- **SDK、鉴权与白名单契约联动验证**：修改 `qsuite-strategy-sdk` 公共接口/trait 或新增模块文件时，① 必须同步更新 `EMBEDDED_STRATEGY_SDK_FILES`（`crates/qsuite-strategy-sdk/src/embed.rs`）与 `bins/qsuite/tests/remote.rs`，并在本地跑通 `cargo nextest run -p qsuite-strategy-compiler`；② 需用 `f64` 的纯统计辅助统一收归 `stats.rs`（严禁新增 `check-invariants.py` 浮点豁免），且因 `lib.rs` 全局 `pub use ...::*`，新增 trait 不得与 `StrategyContext` 方法重名（应暴露单一无冲突桥接方法避免 `E0034`）。新增 `qsuited` HTTP 路由时，必须同步更新 `bins/qsuited/src/auth.rs`（`authorize`）的 `Research` / `ReadOnly` 角色白名单并覆盖非 Admin 鉴权单测；新增请求/配置字段时，同步检查手写 `Deserialize`、字段白名单（如 `FACTOR_SET_SPEC_OWN_FIELDS`、`COMBINE_CONFIG_FIELDS`）及 `dry_run` 校验路径。
- 单元测试与集成测试默认离线可重复运行，不依赖外部实时网络；真实外部数据源探针或联调验收通过显式命令或 `#[ignore]` 隔离。
