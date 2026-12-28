# 发布模型与准入体系设计（Always-Shippable `main`）

## 1. 背景与设计目标

### 1.1 现状诊断

提交 `9a558f3` 移除了约 1.5 万行的 DevBox 与多角色无人值守持续发布栈，研发模式回归为“人 + AI 结对 + 独立 `git worktree` + 直连 `scripts/deploy-prod.sh`”。该精简消除了过度复杂的状态机开销，但同时留下了发布模型真空：

1. **合入前缺少硬护栏**：
   - `.git/hooks/` 下无启用钩子（仅存在 `.sample` 模板），本地提交缺少产物误提交与增量静态检查防呆；
   - `.gitignore` 未覆盖 `**/__pycache__/`、`*.pyc` 与被排除在主 workspace 之外的子 workspace 构建目录（如 `examples/*/target/`、`reconcile/*/target/`），历史已出现误提交（`ee3c3fc`、`7bdd6c8`）；
   - `main` 未配置 GitHub Branch Protection / Ruleset，无法在制度与工具层阻断未过 CI 的代码直接合入主干；
   - 本地仓库仍残留历史 `codex/rd-*` 废弃分支。
2. **已有检查未闭合且 CI 快慢分层错位**：
   - `tools/crypto_reconcile/test_crypto_reconcile.py` 已随多市场基线合入，但 `scripts/qa-check.sh reconcile` 与 `.github/workflows/ci.yml` 仅执行 `tools/jq_reconcile`，遗漏了加密货币离线对账单测；且 `tools/crypto_reconcile/README.md` 仍残留旧 macOS 环境路径（`/Volumes/TI600/environments/quant`）；
   - `scripts/` 与 `tools/` 下的 Python 工具尚未接入 `ruff` 静态检查；
   - `.github/workflows/ci.yml` 的 `guards` job 未挂载 `Swatinem/rust-cache@v2`，却通过 `scripts/qa-check.sh guards` 调用 `check_strategies` 与 `cargo test --locked --workspace --doc`，将本应秒级返回的静态守卫拖成冷编译任务；
   - 前端 `web/package.json` 仅包含 `typecheck`（`tsc --noEmit`）与 `build`（`vite build`），缺少 Rust ↔ TypeScript 契约防漂移校验与纯逻辑单元测试。
3. **生产发布最后一公里缺少版本与风险契约**：
   - `scripts/deploy-prod.sh` 当前仅拦截本地工作区 dirty（且允许 `--allow-dirty` 向生产构建并推送 `-dirty` 镜像），未校验目标提交是否位于 `origin/main` 主线链上、是否通过对应提交的 GitHub Actions CI；
   - 未读取生产基线并按累计差异自适应启用 `--full-image` 或执行迁移前在线热备；
   - 发布后仅探测 `http://127.0.0.1:7878/api/health` 返回 HTTP 200，而 `bins/qsuited/src/http.rs` 当前 `/health` 仅返回 `{"status":"ok"}`，未暴露 `build_id` 与 `protocol_version`（`/api/capabilities` 亦仅返回 `server_version`），无法证实实际响应进程为目标新版本；
   - 生产端仅以 `.last_deployed_sha` 记录单一短哈希，缺少追加式发布台账与区分 Schema 迁移安全边界的 `--rollback` 契约。

### 1.2 核心原则：Always-Shippable `main`（重合入、轻发布）

本设计确立 **“主干即发布通道、重合入、轻发布”** 的发布模型：

- **零额外版本仪式与零定时事件驱动**：不引入手工 Release Tag，不维护常驻 `release` 分支，不引入 GitHub Release workflow、宿主机 `systemd timer`、`launchd` 或 5/60 分钟周期定时轮询（无待发项零空转）；常规研发 PR 先合入常驻 `dev` 集成分支（`strict: false` + 6 项必检项），在开发项密集期以**距上一班生产切流约 1 小时**为参考节律（完全零定时纯事件驱动，仅在存在已过 QA 待发项且避开线上冲突任务时发车，无待发项不空转）批量提交 `dev -> main` 集成发版 PR（紧急 hotfix 直合 `main` 后由 `.github/workflows/sync-main-to-dev.yml` 以 Fail-Closed 且禁止强推覆盖人工提交的方式自动回并 `dev`）。合入 `main` 且 `push` CI 绿灯后，由 Mac mini 总管（苏禾）即时事件驱动分流执行：`full_release` 走 `scripts/deploy-prod.sh` + 12 分钟 `observer.py` 观察 + 双端 `install_cli.py` 原子更新与 `qsuite version --json` 核验；`cli_only` 跳过服务端割接与 12 分钟观察，以双端 `install_cli.py` 原子安装 + `qsuite version --json` 核验一致 + 通知林溪为完成标志，全程配合两节点进度播报（开始 / 收尾结论，详见 [auto-release-and-cli-distribution.md](auto-release-and-cli-distribution.md)）。
- **`main` 主线节点即不可变发布单元**：`origin/main` 的 `--first-parent` 链上每一个 Merge Commit 均对应一个完整、已同步最新基线、已通过全部准入门禁的 PR，并天然绑定唯一的 SHA-256 commit ID、`QSUITE_BUILD_ID` 与私有 registry 不可变镜像标签。
- **准入前移，发布收敛**：将静态守卫、测试覆盖、高风险专项检查与跨层契约验证全部前置到 `feature -> main` PR 合入阶段；`main -> prod` 收敛为一条确定性、机械护航、可观测且回滚边界诚实的执行命令。

---

## 2. 总体架构与端到端流转

```mermaid
flowchart LR
    WT["Worktree / Feature 分支"] --> HOOKS["本地 .githooks (pre-commit / pre-push)"]
    HOOKS --> PR["GitHub PR (Up-to-date 检查)"]
    PR --> CI_STATIC["static-guards (无编译 / 秒级)"]
    PR --> CI_WEB["web (typecheck + build)"]
    PR --> CI_REC["reconcile (jq + crypto)"]
    PR --> CI_RUST["rust-test 汇总 Gate (并行 rust-lint + 3 个 nextest 分片)"]
    PR --> CI_RISK["risk-gates (按 diff 自动加码)"]
    CI_STATIC --> MERGE["统一 Create a merge commit"]
    CI_WEB --> MERGE
    CI_REC --> MERGE
    CI_RUST --> MERGE
    CI_RISK --> MERGE
    MERGE --> MAIN["origin/main (--first-parent 主线)"]
    MAIN --> PUSH_CI["main push CI 全绿确认"]
    PUSH_CI --> DEPLOY["scripts/deploy-prod.sh (准入校验 + 基线 diff 自适应)"]
    DEPLOY --> BACKUP["迁移前在线热备 (若含 Schema 变更)"]
    BACKUP --> ROLLOUT["不可变双镜像推送校验 + 平滑切换"]
    ROLLOUT --> SMOKE["发后真冒烟 (build_id 精确核验)"]
    SMOKE --> LEDGER["追加 release-history.jsonl 台账"]
```

---

## 3. 核心架构取舍与设计依据（Design Rationale）

1. **为何采用 Always-Shippable `main`（无 Release Tag）而非 Tag 切版**
   - 在单人/小团队 + AI 高频迭代场景下，手工切 Tag 会在“PR 合入”之外制造二次发布仪式与版本号语义争论，且容易积累“已合入未切版”的心理包袱。
   - QSuite 的私有 registry 标签（`qsuite:<short_sha>`、`qsuite-worker:<short_sha>`）与编译期嵌入的 `QSUITE_BUILD_ID`（`<short_sha>-linux-x86_64`）已经天然以 Git commit SHA 为唯一身份标识；直接以 `origin/main` 主线 Merge Commit 作为发布单元，可实现代码、构建产物、镜像与线上台账的 1:1 零映射对齐。

2. **为何统一使用 `Create a merge commit` 并以 `--first-parent` 为唯一主线真源**
   - 保留特性分支内“先纯 `bit-exact` 重构、再引入功能/数值口径或迁移”的分步提交层次，便于审计与 `git blame`；避免 Squash 改写历史引发长分支二次合并冲突。
   - 禁用 `Rebase and merge`，防止 PR CI 仅验证分支末尾提交却将未经单独验证的中间提交暴露到主干。
   - 配合 GitHub `Require branches to be up to date before merging` 与 Required Checks，主干 `--first-parent` 链严格满足 **1 个主线节点 = 1 个完整过 CI 的 PR**，`git bisect start --first-parent` 与 `git revert -m 1 <merge_sha>` 均按 PR 粒度精确生效。

3. **为何严禁仅用 `git merge-base --is-ancestor` 校验可发布提交**
   - 在统一 Merge Commit 模型下，已合并特性分支内部的中间提交同样是 `origin/main` 的祖先（`merge-base --is-ancestor` 返回 0），但这些中间提交没有单独跑过 `main` push CI，也不代表完整 PR 状态。
   - 因此 `scripts/deploy-prod.sh` 必须校验目标完整 SHA 严格位于 `git rev-list --first-parent origin/main` 输出集合中，杜绝误发分支中间提交。

4. **为何将 CI 拆为“纯静态秒级门禁”与“带缓存编译门禁”**
   - 现行 `.github/workflows/ci.yml` 的 `guards` job 无 `rust-cache` 却执行 `cargo test --locked --workspace --doc` 与独立策略 `cargo check`，同时承担了静态语法检查与冷编译两种性质迥异的任务。
   - 将无编译的格式、ShellCheck、不变量与 Python 静态检查剥离为独立 `static-guards`（目标 ~30 秒内完成），并将策略 workspace 检查与 doctest 迁入共享 `rust-cache` 与 `lib_lightgbm.so` 的 `rust-test`，可显著缩短低级错误反馈延迟并避免重复编译。

5. **为何严禁在 SQLite Schema 迁移后执行“裸镜像回滚”**
   - `crates/qsuite-storage/src/sqlite.rs` 中的 `schema_migrations` 机制通过 `check_supported` 校验数据库版本与二进制支持范围；一旦新版本执行了前向迁移（如 `factor` 库递增 `CURRENT_DB_VERSION`），旧版二进制打开新版库将直接拒启。
   - 因此含 Schema 变更的发布必须在切换容器前通过 `qsuited storage backup` 落盘不可变热备点并记入台账；故障恢复优先走 `hotfix` PR 向前修复（roll-forward），极端情况下仅允许“停服整库回档 + 回退镜像”成对操作，`--rollback` 在脚本层硬拒绝裸回退。

6. **为何保留本机 `deploy-prod.sh` 构建 + SSH 增量推私有 registry，而不迁往 GitHub Actions 构建部署**
   - 阿里云主节点私有 `registry:2` 仅绑定 `127.0.0.1:5000` 与 VPC 内网网卡，不对公网开放；现有 `artifacts` 目标构建的增量包（约 25–30 MiB）复用本机 Buildx 缓存并通过 SSH 隧道传输，效率高且网络暴露面最小。
   - 保持本机触发构建并仅用 `gh` 只读查询 GitHub Actions CI 状态，可避免向云端 CI 托管生产机 SSH 私钥与部署权限。

---

## 4. 前段准入：`feature -> main` 重合入模型

### 4.1 GitHub 仓库与双主干（`main` & `dev`）分支保护契约

| 配置域 | 配置项 | 要求值 | 说明 |
| --- | --- | --- | --- |
| 合并策略 | `Allow merge commits` | **开启** | 唯一允许的 PR 合并方式（统一 `Create a merge commit`） |
| 合并策略 | `Allow squash merging` | 关闭 | 避免多入口决策分歧与长分支历史分叉 |
| 合并策略 | `Allow rebase merging` | 关闭 | 防止未经单独验证的中间提交进入主干 |
| 合并策略 | `Automatically delete head branches` | **开启** | PR 合并后自动清理远端特性分支，防止历史堆积 |
| 分支保护 (`main`) | `Require a pull request before merging` + `strict: true` | **开启** | 生产发布主线：禁止直推，要求最新基线 + 6 项 Required Checks 全部绿灯 |
| 分支保护 (`dev`) | `Require a pull request before merging` + `strict: false` | **开启** | 常驻集成分支：常规研发/性能优化 PR 默认 `--base dev`，允许并发合入不互相强制重跑，仍执行全部 6 项 Required Checks |
| 防漏回并同步 | `.github/workflows/sync-main-to-dev.yml` + `scripts/sync-main-to-dev.py` | **自动触发（Fail-Closed）** | 每次 `push` 到 `main` 通过 `compare/dev...main` 检查净变更，仅允许快进更新 `chore/sync-main-to-dev -> dev`（严禁强推覆盖人工冲突解决提交）；任何 API `403`/`503`/非 2xx 均 Fail-Closed 报错退出 |
| 分支保护 (`main` / `dev`) | `Block force pushes` / `Restrict deletions` | **开启** | 保证双主干不可变与可追溯 |
| Required Checks | `static-guards`、`web`、`reconcile`、`rust-test`、`risk-gates`、`diff-coverage` | **必选** | `ci.yml` 覆盖 `[main, dev]` 的 `push` 与 `pull_request`，`changes` / `risk-gates` / `diff-coverage` 均按 `${GITHUB_BASE_REF}` 动态取基线 |

**工作区、分支与独立测试文件卫生约定**：

- 常规研发/性能优化特性分支默认基于最新 `origin/dev` 切出并提 `--base dev` PR；仅紧急 hotfix 基于 `origin/main` 切出并提 `--base main` PR；
- **新测试独立文件规范**：禁止向巨型测试文件（如 `bins/qsuited/tests/http.rs`、`crates/qsuite-factor-service/src/tests.rs`、`crates/qsuite-jobs/tests/workflow.rs`、`crates/qsuite-backtest-store/src/tests.rs`）尾部追加新用例；新增用例一律独立建文件（如 `bins/qsuited/tests/<topic>.rs` 复用 `tests/common/mod.rs`），增量迁移测试统一使用各 store 的 `open_at_version(path, v)` 夹具；
- 一次性清理本地残留的历史 `codex/rd-*` 废弃分支；
- 补全 `.gitignore`，增加：
  - `**/__pycache__/`
  - `*.pyc`
  - `/examples/*/target/`
  - `/reconcile/*/target/`

### 4.2 本地防呆层（`.githooks/`）

在仓库内维护版本化的 `.githooks/`，配套 `scripts/install-hooks.sh` 执行 `git config core.hooksPath .githooks` 一键启用（零第三方 hook 框架依赖）：

| 钩子 | 目标耗时 | 检查范围与动作 |
| --- | --- | --- |
| `.githooks/pre-commit` | < 3s | **仅扫描暂存区（staged）**：<br>1. 拦截误提交产物：`__pycache__`、`*.pyc`、`target/`、`*.db`、`*.db-wal`、`*.db-shm`、单文件 > 5 MiB、明显私钥头（`BEGIN .* PRIVATE KEY`）；<br>2. 按文件后缀增量校验：`.rs` 跑 `rustfmt --check`、`.sh` 跑 `scripts/check-shell.py`（或对应目标文件）、`.py` 跑 `ruff check`。 |
| `.githooks/pre-push` | 秒级 | 1. 拦截直接推送 `refs/heads/main` 与 `refs/heads/dev`（提示走特性分支 + PR；仅允许显式 `QSUITE_ALLOW_DIRECT_MAIN_PUSH=1` 应急绕过）；<br>2. 运行纯静态门禁 `scripts/qa-check.sh static`（fmt + shell + invariants + ruff）。 |

### 4.3 CI 门禁重构与补洞（`.github/workflows/ci.yml` & `scripts/qa-check.sh`）

将 `scripts/qa-check.sh` 与 CI Job 对齐重构，彻底分离无编译静态检查与编译型检查：

| `qa-check.sh` 模式 | CI Job 名称 | 运行依赖 / 缓存 | 执行内容 | 变更说明 |
| --- | --- | --- | --- | --- |
| `static` | `static-guards` | Rust `rustfmt`、`shellcheck`、`python3`、`ruff`（**无 `rust-cache`**） | `cargo fmt --check`、`scripts/check-shell.py`、`test_shell_guards.py`、`test_deploy_guards.py`、`scripts/check-invariants.py`、`test_invariants.py`、`ruff check scripts/ tools/` | 新增独立模式，剥离原 `guards` 中的编译任务，目标 ~30s 完成 |
| `web` | `web` | Node 22 + npm cache | `npm --prefix web run typecheck` + `npm --prefix web run build`（Phase 3 补齐 Rust↔TS 契约校验与 `vitest` 纯逻辑单测） | 保留现有基线，预留契约与单测接入位 |
| `reconcile` | `reconcile` | Python 3.12 + pip cache | `tools/jq_reconcile` 全量 `unittest` + **`tools/crypto_reconcile/test_crypto_reconcile.py`** | **补洞**：纳入 `crypto_reconcile` 离线回归；统一 Python 依赖清单安装；清理 `tools/crypto_reconcile/README.md` 过时 macOS 路径 |
| `rust-lint` | `rust-lint` | Rust `clippy`、`mold`、`Swatinem/rust-cache@v2`（独立 `prefix-key`） | `cargo clippy --all-targets -- -D warnings`、`cargo check --locked -p qsuite-worker-proto --lib`、`cargo check --locked -p qsuited --bins`、`check_strategies`、`cargo test --locked --workspace --doc` | 从原 `rust-test` 拆出并行执行；CI 启用 `mold` + `line-tables-only` |
| `rust-nextest` | `rust-test-{control,bins,crates}` | Rust `nextest`、`mold`、`Swatinem/rust-cache@v2`（按分片独立 `prefix-key`）、`lib_lightgbm.so` | 通过 `scripts/rust-test-shards.py` 动态解析补集分片，按分片执行 `cargo build --bin qworker`（仅 `control`/`bins`）与 `cargo nextest run --profile ci --no-fail-fast -p ...` | 并行编译并分片执行单测/集成测试，分别上传 `nextest-junit-<shard>`；新增 crate 自动归入 `crates` 分片 |
| `rust` | `rust-test`（汇总 Gate） | 无额外依赖 | 本地执行 `rust-lint` + `rust-nextest all`；CI 侧为秒级汇总 Job，校验 `rust-lint` 与全部 `rust-nextest` 分片通过（或 `docs-only` 跳过） | 保持 GitHub Branch Protection Required Check 名称 `rust-test` 不变 |
| `diff-cov [ref]` | `diff-coverage` | Rust `llvm-tools-preview`、`cargo-llvm-cov`、`nextest`、`mold`、`Swatinem/rust-cache@v2`（`prefix-key: rust-diff-cov`）、`lib_lightgbm.so` | 通过 `scripts/check-diff-coverage.py` 计算受影响包及其直接反向依赖（`>= 12` 回退 `--workspace`），用 `cargo llvm-cov show-env --sh` 采集测试与 `qworker` 子进程覆盖率，强制要求 PR 增量 Rust 生产可执行行覆盖率 `>= 90.0%`（`< 10` 行仅提示豁免） | 新增 Required Check；基线裁判从 `origin/${GITHUB_BASE_REF}` 提取，未达标时置顶评论未覆盖行号并阻断合入 |
| `fast` | —（本地快捷模式） | 同上组合 | `static` + `web` + `reconcile` | 面向本地开发快速全检 |
| `all` | —（本地全量模式） | 同上组合 | `fast` + `rust` | 面向本地提交 PR 前完整自检 |

> [!NOTE]
> `scripts/check-invariants.py` 调用 `cargo tree` 解析依赖图，仅读取 `Cargo.toml` / `Cargo.lock` 元数据而不触发源码编译，仍保留在 `static-guards` 中。

**按路径分流的 PR CI 加速策略（保守默认全跑）**：

- `changes` Job 从基线分支（`${GITHUB_BASE_REF}`）拉取受信任的 `scripts/classify-ci-changes.py`（防止 PR 篡改自身路由规则，若基线尚无该脚本或文件列表为空则 fail-closed 全跑），按 PR 变更路径输出 `docs_only`、`run_rust`、`run_web`、`run_reconcile`：
  - **纯文档 PR（`docs_only=true`）**：全部变更匹配 `docs/**`、`*.md`、`LICENSE` 或 `.github/ISSUE_TEMPLATE/**` 时，仅完整运行 `static-guards`，其余 Required Check 直接输出跳过说明并以成功态收口；
  - **保守 `run_rust` 规则**：除非全部变更路径均落入显式非 Rust 安全白名单（文档、`web/**`（**不含** `web/src/api/types.ts`）、`tools/**`、`.agents/**`、`.githooks/**`、`nightly.yml`、`mutants.toml`、`ruff.toml` 及与 Rust 测试无关的部署/门禁脚本），否则一律运行完整 `rust-lint` 与 3 个 `rust-nextest` 分片。由于 `crates/qsuite-jobs/src/manager/control.rs` 的单测直接读取 `web/src/api/types.ts` 校验契约同步，改动该文件仍会强制触发 `run_rust=true`；
  - **精准 `run_web` / `run_reconcile` 规则**：`web/**` 或后端 HTTP/协议契约路径（`bins/qsuited/src/http{,.rs,/}`、`crates/qsuite-jobs/src/manager/control.rs`、`crates/qsuite-worker-proto/**`）触发 `run_web=true`；`tools/**`、`reconcile/**` 或核心量化 crate（`qsuite-{core,factor,eval,backtest,combine}`）触发 `run_reconcile=true`；修改 `ci.yml`、`qa-check.sh`、`classify-ci-changes.py` 等 CI 元文件时全部门禁齐跑；
  - **合入后与审计兜底**：`push` 到 `main` 事件永远全量执行所有检查；所有非纯文档 PR 仍完整执行 `static-guards` 与 `risk-gates`（含防 Reward Hacking 审计评论）；`scripts/classify-ci-changes.py` 纳入 `gate-tampering` 监测。

### 4.4 高风险 PR 自动加码门禁（`risk-gates`）

由 `scripts/check-pr-risk.py` 基于 PR 目标分支（`origin/${GITHUB_BASE_REF}`，兼容 `main` 与 `dev`）差异自动识别风险标签并触发加码验证，**不依赖人工勾选**；结果汇总输出至 PR Checks 摘要（无高风险变更时秒级通过）：

| 触发路径 / 变更特征 | 风险标签 | 自动执行的加码检查 |
| --- | --- | --- |
| `crates/qsuite-factor-service/`、`crates/qsuite-jobs/`、`crates/qsuite-backtest-store/`、`crates/qsuite-storage/` 中新增/修改 SQLite 迁移或 `CURRENT_DB_VERSION` | `schema-migration` | 强制执行“历史版本库快照 → 最新版”离线迁移回归测试 + `PRAGMA integrity_check` + `PRAGMA foreign_key_check`；PR 摘要自动列出新旧版本号，并显式标注是否含破坏性 DDL（`DROP TABLE` / `DROP COLUMN`） |
| `Dockerfile`、`.dockerignore`、`deploy/**` | `container-runtime` | 强制执行 Docker `worker-runtime` 与 `artifacts`（或 `master-runtime`）构建验证，并断言 `worker-runtime` 镜像内不含 `rustc`、`cargo`、`node`、`python3` 与 `/app/web/dist` |
| `crates/qsuite-worker-proto/src/lib.rs`（`PROTOCOL_VERSION`）、`bins/qsuited/src/http/**`、`web/src/api/types.ts`、`bins/qsuite/**` | `protocol-contract` | 强制执行前后端契约校验与 `qsuite` CLI 契约测试；在 PR 摘要标注需关注 `qworker` `426` 热重连与研究机 CLI 升级 |
| `crates/qsuite-factor/`、`crates/qsuite-eval/`、`crates/qsuite-backtest/`、`crates/qsuite-combine/` | `quant-semantics` | 强制执行确定性合成数据黄金基线回归，区分纯工程 `bit-exact` 重构与口径变更 |

### 4.5 架构不变量守卫演进（`scripts/check-invariants.py`）

将 `.agents/skills/qsuite-arch-audit/references/audit-checklist.md` 中高频腐化模式分批固化为声明式静态守卫（延续现有 allowlist + rationale + stale exception 报错机制）：

1. **`Dockerfile` 隔离守卫**：静态校验 `worker-runtime` 阶段及其上游 `runtime-base` 不安装或拷贝 `rustc`/`cargo`/`node`/`python3`/`@openai/codex`/`/app/web/dist`；
2. **SQLite `write_tx` 事务边界守卫**：禁止在 `write_tx` 闭包内直接调用 `put_blob`、压缩或网络 I/O（白名单制管控合法例外）；
3. **前后端契约守卫（Phase 3）**：对 `bins/qsuited` 核心响应 DTO 与 `web/src/api/types.ts` 建立字段同步校验（如通过 Golden JSON 快照或轻量导出脚本对比）。

### 4.6 防 AI Reward Hacking 门禁契约

围绕“明确作弊硬阻断、敏感变更由基线裁判透明曝光”原则，在 `static-guards` 与 `risk-gates` 中建立三层结构性反制：

1. **静态硬守卫（`scripts/check-invariants.py`，17 项全量执行）**：
   - `IGNORED_TEST_ALLOWLIST`：按 `<rel_path>::<fn_name>` 锁死全仓既有 `#[ignore]`（13 处），阻断静默新增并报告过期白名单；
   - `check_lint_suppressions`：全仓零容忍封禁 `allow(warnings)`、`allow(clippy::all)`、`allow(unused_must_use)`；对生产代码 `allow(dead_code|unused*)` 建立 3 处存量棘轮（只许减、不许静默增）；
   - `check_empty_test_bodies`：拦截空函数体及恒真假测试（Rust `assert!(true)` / `assert_eq!(1, 1)`，Python `pass` / `...` / `assert True`）；
   - `check_coverage_exclusions`：零白名单封禁覆盖率逃生口（`#[coverage(off)]`、`LCOV_EXCL_*`、`grcov-excl-*`）；
   - `check_assertionless_rust_tests`：阻断新增没有任何断言宏、断言辅助调用或 `#[should_panic]` 的 Rust 测试（仅对既有 11 处存量设立 `ASSERTIONLESS_TEST_RATCHET` 只降不升棘轮）。
2. **PR 反作弊透明审计探针（`scripts/check-pr-risk.py`，命中不硬卡但置顶曝光）**：
   - `gate-tampering`：监测 `.github/workflows/**`、`scripts/qa-check.sh`、`scripts/check-*.py`（含 `scripts/check-diff-coverage.py`）、`.githooks/**`、`ruff.toml`、`.config/nextest.toml`、`web/tsconfig.json`、`Cargo.toml`（`[workspace.lints]` 段），额外列出 `check-invariants.py` 新增的白名单条目及非测试代码中新增的无 `reason` `#[allow(clippy::...)]`；
   - `test-mutation-audit`：仅审计**既有测试文件**（跳过 `--- /dev/null` 新建文件），曝光删除/注释的测试函数、净断言数下降、数值容差（`atol`/`rtol`/`tol`/`EPS`/`epsilon`）变更与新增 skip/ignore 标记；
   - `weak-test-assertions`：扫描 PR 新增 Rust 测试函数（含内联 `#[cfg(test)]`），曝光仅包含存在性断言（`.is_ok()` / `.is_some()` / `.is_err()` / `.is_none()`）或丢弃返回值（`let _ =`）而缺乏值/状态断言的弱测试；
   - `unwrap-inflation`：统计非测试 Rust 生产文件净增 `.unwrap()` / `.expect(` 数量，防止为绕过覆盖率分母而用 panic 替代错误处理分支；
   - `oracle-co-modification`：同一 PR 同时修改 Rust 核心量化引擎（`crates/qsuite-{factor,eval,backtest,combine}/`）与独立参考对账实现（`tools/{jq,crypto}_reconcile/`）时强制告警。
3. **增量覆盖率硬门禁与基线裁判隔离（`.github/workflows/ci.yml`）**：
   - `diff-coverage` 从 `origin/${GITHUB_BASE_REF}` 提取受信任的 `scripts/check-diff-coverage.py`，对 `crates/*/src/**/*.rs` 与 `bins/*/src/**/*.rs`（剔除测试文件与内联 `#[cfg(test)]` 块）执行 `>= 90.0%` 增量行覆盖率硬阻断（`< 10` 个可执行行仅提示豁免）；通过 `changed_pkgs ∪ direct_workspace_rev_deps` 与 `cargo llvm-cov show-env --sh` 同时覆盖跨 crate 测试与 `qworker` 子进程；未达标时经 `<!-- qsuite-diff-coverage -->` 置顶输出未覆盖行号并阻断合入；
   - `risk-gates` 从 `origin/${GITHUB_BASE_REF}` 提取基线版 `scripts/check-pr-risk.py` 运行分类、审计与强制校验，防止 PR 篡改自身裁判；
   - 命中任一审计项或破坏性 DDL 时，通过固定标记 `<!-- qsuite-anti-hack-audit -->` 在 PR 下创建或原地更新唯一一条置顶审计评论；修复清零后自动更新为 `clean` 态（平时零噪音）。
4. **核心不变量属性测试（`proptest`，仅 `dev-dependencies`）**：
   - 在 `qsuite-core`（定点小数、舍入与 `TradeDate`）、`qsuite-pricing`（计费非负/单调/可加性、跨日节假日费率窗口与 `diff_schedules` 等长/不等长覆盖规则对比）、`qsuite-backtest`（随机成交与冻结序列下的资金/持仓/费用双边守恒，以及 `corporate_action.rs` 除权除息/配股/股改与红利税全路径守恒）与 `qsuite-factor`（`RankSorter` 基数排序、`stats` 中位数/Z-Score/经验分位，以及面板 `cs_rank`/`ts_mean` 与全 `NaN` 安全）引入 `proptest` 测试套件（`failure_persistence: None`），随 PR CI 常驻运行，防针对固定样例的硬编码拟合。
   - 配套 `nightly.yml` 的 `mutation-test` 试点已扩展至上述 5 个核心文件（新增 `crates/qsuite-backtest/src/corporate_action.rs`）。

---

## 5. 后段发布：`main -> prod` 机械护航模型

### 5.1 服务端可观测性最小契约

为支持发布后精确核验实际运行的二进制版本，扩展两处只读接口（保留既有字段完全兼容）：

1. **`GET /api/health`**（`bins/qsuited/src/http.rs`，免鉴权）：
   ```json
   {
     "status": "ok",
     "build_id": "<QSUITE_BUILD_ID>",
     "protocol_version": 24
   }
   ```
   - `build_id` 取自 `qsuite_worker_proto::QSUITE_BUILD_ID`（`<short_sha>-linux-x86_64`）；
   - `protocol_version` 取自 `qsuite_worker_proto::PROTOCOL_VERSION`（当前 `24`）；
   - 两者均为非敏感版本元数据，允许在免鉴权的 `/api/health` 返回，便于主节点回环部署脚本无凭据核验。

2. **`GET /api/capabilities`**（`bins/qsuited/src/http/research.rs`）：
   - 在保留现有 `server_version` 字段的基础上，新增 `build_id` 与 `protocol_version`，供 Web 控制台与远程 `qsuite` CLI 展示并比对服务端精确构建版本。

### 5.2 `scripts/deploy-prod.sh` 升级后的执行流程

1. **发布前硬准入（Pre-flight Gate）**：
   - 默认目标为 `origin/main` 最新 `HEAD`；亦支持通过 `--commit <sha>` 指定 `origin/main` 主线上的历史节点；
   - 校验工作区干净；`--allow-dirty` 仅允许与 `--build-only` 联用，**严禁向生产发布 `-dirty` 镜像**；
   - 执行 `git fetch origin main`，校验目标完整 SHA 严格位于 `git rev-list --first-parent origin/main` 链上（拒绝分支中间提交与本地未推送提交）；
   - 通过 `gh run list --commit <full_sha> --workflow ci.yml --json status,conclusion,event` 校验该精确提交的 `push` CI 已 `completed` 且 `conclusion == "success"`；
   - 仅保留显式应急参数 `--skip-ci-check` 用于 GitHub Actions 故障等极端场景，触发后在发布台账中强制标记 `ci_verified: false`。

2. **线上基线读取与差异自适应（Baseline Diff & Adaptive Safeguards）**：
   - 通过 SSH 读取生产机 `/data/qsuite/release-history.jsonl` 末条成功记录获取 `LIVE_SHA`（首次启用兼容读取旧 `/data/qsuite/.last_deployed_sha`）；
   - 若 `LIVE_SHA == TARGET_SHA` 则幂等提示无需重复部署（除非显式传入 `--force-redeploy`）；
   - 计算并打印发布摘要：
     - `git log --first-parent --oneline "${LIVE_SHA}..${TARGET_SHA}"`
     - `git diff --name-only "${LIVE_SHA}..${TARGET_SHA}"`
   - 根据净差异自动激活护航开关：
     - 触及 `Dockerfile`、`.dockerignore` 或 `deploy/` → **自动启用 `FULL_IMAGE=1`**（避免漏传参数拿旧基座拼出异常镜像）；
     - 触及 Schema 迁移路径（`crates/qsuite-*-store/`、`crates/qsuite-jobs/src/store*`、`crates/qsuite-storage/` 中版本常量或迁移文件变更）→ **标记 `HAS_MIGRATION=1`**；
     - 触及 `crates/qsuite-worker-proto/src/lib.rs`（`PROTOCOL_VERSION`）或 `bins/qsuite/` → 标记并在发布末尾输出提示（核对 `qworker` `426` 热重连 / 提醒研究机升级 `qsuite` CLI）。

3. **迁移前的两份恢复点**
   - 首次部署须确认 Compose 绑定和配置一致，且没有旧容器、部署标记、主库、旧分库和旁车。无迁移沿用常规发布。同 SHA 重发须核对末次成功发布、完整台账、实际配置和运行实例。迁移版本还须确认上轮已完成，继承原最终点并重新取得两次启动授权。缺少台账、只有部署标记、存在中断或状态不明时均拒绝重发，禁止从已迁移库覆盖原备份。
   - 新迁移 B → C 先核 B 完整版本、镜像、健康、容器实际打开的库、四套迁移历史和恢复空间。发布机从 B、C 实际完整提交分别提取迁移数组，按版本顺序和 SQL 原字节 SHA-256 绑定两端清单。旧库必须匹配 B 的全部校验和，名称和应用时刻不参与源码匹配。旧端运行时，使用该容器的 `qsuited storage backup --config /data/qsuite/qsuited.toml --dest /data/qsuite/backups/migration-<attempt>.db` 创建在线预备点。旧工具不会为显式目标复制 CAS。核查独占发布、外部写入、回收及自动拉起已隔离，预备点验真通过后才可停 B。
   - B 正常收尾允许写任务、遥测和计量。核实同一实例退出 0、没有重启、OOM 或残留进程，验证实例锁、数据库目录锁、轮转和行情锁。首次离线开库前，双方独立核对原主库、WAL、SHM 的存在性、身份和摘要，保全原 SHM。旧镜像以只读主库、只读 WAL 和私有 SHM 另取最终点 `backups/pre-release-<B短SHA>-to-<C短SHA>.db`，逐表核对停机一致视图，包含全部收尾写入。任一目标已有文件或旁车、文件陈旧或不完整、命令或回执异常均中止。
   - 两份快照均须由 B 的 `storage check` 读通，检查库和外键、模型、指纹、归档及 A 股行情，补验活动检查点、未过期导出、历史固定行情及加密行情。按市场校验清单类型、必需表、分片行数、文件长度和内容摘要。当前股票研究需要日历、证券和日线，早期固定历史允许只含日历。加密行情需合约信息和对应周期的 K 线分片。未初始化且无引用的市场可以为空。行情原生读取须另验，服务就绪无法证明固定引用可读。依赖的独立保留由[发布执行端](../guides/aliyun-deploy.md)核准。实际库与备份同卷，以含 WAL 和 SHM 的库及已取快照的较大值估算，每份待生成快照另计一倍，取两份前、取最终点前、取完后分别至少剩 3.5、2.5、1.5 倍，并单列私有 SHM、其他卷和并发作业峰值。回退时 1.5 倍内包含整库暂存，C 三件同卷改名留证。
   - 在修改两个 `latest` 之前，独立验真通过的最终凭据以单独的 `{"migration_snapshot": ...}` 行追加到原台账，落盘后回读。该行不含发布结果，旧读者按 `result == "succeeded"` 选版不受影响。最终点内嵌预备凭据及其摘要，同一次尝试只允许一个回退目标。凭据同时绑定完整有序历史的摘要，含 B 成功基线之前的记录。停服前、登记时、拉取及依赖复验后、实际启服前逐次核验该历史与唯一尝试。切换前和启服前分别执行独立核准，见[启动检查](../guides/aliyun-deploy.md)。已停后失败保留现场，不执行收尾启动。
   - 部署结果仅在收到本次登记成功标识后填 `pre_migration_backup`、`snapshot_attempt`、`snapshot_phase=verified` 和 `snapshot_sha256`。只有证实切换前两份文件都未生成的失败才记 `before_backup`。重试选版要求阶段、顺序、源和目标完整版本、唯一凭据与成功尝试一致，原始行全部保留。仅在远程命令成功退出、本轮启动与就绪回执完整有序、镜像和健康身份均验证通过后才允许追加成功结果。验真回执只能证明快照已登记。缺证旧迁移、冲突、截断、顺序不清或早期失败后无唯一成功的尝试均暂停自动回退。

4. **不可变双镜像装配、推送与校验**：
   - 沿用现有 `scripts/deploy-prod.sh` 的成熟机制：构建并推送 `qsuite:<BUILD_SHA>` 与 `qsuite-worker:<BUILD_SHA>` → 执行 `verify_repo_tags` 校验 manifest 与 blob 完整性 → 切换 `latest` → `docker compose -f docker-compose.yml -f "$override" up -d qsuited`（保留 `stop_grace_period: 330s` 优雅停机窗口）。

5. **发布后真冒烟（Post-Deploy Verification）**：
   - **分场景等待窗口**：无迁移（`HAS_MIGRATION == 0`）默认最长等待 `120s`；含 Schema 迁移（`HAS_MIGRATION == 1`）默认自动放宽至 `1800s`（30 分钟），同时支持显式参数 `--health-timeout <secs>` 覆盖（超大表重建场景可按需继续调大）；
   - **容器崩溃快失败（Fail-Fast）**：每次轮询 `http://127.0.0.1:7878/api/health` 前同步通过 `docker inspect` 检查容器运行态与 `RestartCount`；一旦检测到容器退出（`Running != true`）或发生重启（`RestartCount > 0`），立即中止等待并输出最近 `80` 行 `qsuited` 日志，绝不空等 30 分钟；
   - **长迁移进度输出**：当等待超过 `30s` 且容器仍处于正常启动/迁移态时，每 `30s` 打印已等待时长与最近数行 `qsuited` 日志尾部，避免误判卡死或误触发人工重启；
   - **精确版本断言**：`/api/health` 响应后解析 JSON 并严格断言 `status == "ok"` 且 `build_id == "${BUILD_ID}"`（防止旧实例或残留镜像误通过健康检查），随后复核容器 `Image` ID 与 `RestartCount == 0`；
   - （可选增强）在需要深度巡检时执行只读 `qsuited storage check` 校验数据库完好性。

6. **生产发布台账（`release-history.jsonl`）与状态查询（`--status`）**：
   - 在生产机 `/data/qsuite/release-history.jsonl` 中每行追加一条 JSON 记录（同时继续更新 `.last_deployed_sha` 保持平滑过渡）：
     ```json
     {
       "deployed_at": "2026-12-21T05:00:00Z",
       "action": "deploy",
       "target_sha": "<64-char sha256>",
       "short_sha": "<12-char>",
       "build_id": "<12-char>-linux-x86_64",
       "prev_sha": "<64-char sha256 or null>",
       "full_image": false,
       "has_migration": true,
       "pre_migration_backup": "/data/qsuite/backups/pre-release-<live>-to-<target>.db",
       "ci_verified": true,
       "protocol_version": 24,
       "result": "succeeded"
     }
     ```
   - 失败的发布尝试同样可记录 `result: "failed"`（不覆盖上一条成功基线）。
   - 新增只读子命令 `scripts/deploy-prod.sh --status`：输出生产当前运行 `build_id`/`short_sha`、相对 `origin/main` 落后的 PR 数（`--first-parent` 计数）、最近 5 条台账记录，以及当前版本是否支持免备份快速回滚。

7. **发布成功后同步本机（DevBox）`qsuite` CLI**：
   - 仅在 `deploy` 路径完成健康冒烟并写入 `release-history.jsonl`（`result: "succeeded"`）**之后**，自动在本机执行 `cargo install --locked --force --path bins/qsuite`（确保 CLI 编译失败不会污染线上成功台账；`--rollback`、`--build-only`、`--status` 与幂等早退路径不触发）。
   - 支持显式传入 `--skip-local-cli` 跳过；若本机未检测到 `cargo`，仅输出告警并正常退出。

### 5.3 回滚状态机与安全边界（`--rollback`）

```mermaid
flowchart TD
    START["执行 scripts/deploy-prod.sh --rollback"] --> READ["读取 release-history.jsonl 最新成功记录"]
    READ --> CHECK_PREV{"是否存在 prev_sha ?"}
    CHECK_PREV -- 否 --> ABORT_NO_PREV["中止退出 (无上一可回退版本)"]
    CHECK_PREV -- 是 --> CHECK_MIG{"has_migration == true ?"}
    CHECK_MIG -- 否 --> VERIFY_IMG["verify_repo_tags 校验 prev_short 双镜像"]
    VERIFY_IMG --> SWITCH["将 latest 切回 prev_short 并重启 qsuited"]
    SWITCH --> SMOKE_RB["校验 /api/health build_id == prev_build_id"]
    SMOKE_RB --> LOG_RB["追加 action=rollback 台账记录"]
    CHECK_MIG -- 是 --> CHECK_FLAG{"传入 --after-db-restore ?"}
    CHECK_FLAG -- 否 --> REFUSE["硬拒绝裸回退并输出两条合规恢复路径"]
    CHECK_FLAG -- 是 --> PROOF{"唯一最终点、已还库、留证和旧版依赖均通过核验？"}
    PROOF -- 是 --> VERIFY_IMG
    PROOF -- 否 --> PRESERVE["保留现场，禁止起服"]
```

- **路径 A（`has_migration == false`）**：直接复用私有 registry 现有 `prev_keep` GC 保护机制保留的上一版 `qsuite:<prev_short>` 与 `qsuite-worker:<prev_short>` 镜像，分钟级回退并验活。
- **路径 B（`has_migration == true`）**：脚本直接拒绝裸回退并以非零码退出，强制指引以下两条合规路径之一：
  1. **首选（Roll-Forward）**：创建 `hotfix` 分支提交 PR 合入 `main`，通过完整门禁后执行 `scripts/deploy-prod.sh` 向前修复；
  2. **迁移事故回档**。由 [rollback.py 双路径规程](auto-release-and-cli-distribution.md#44-opsrelease-agentrollbackpy双路径回滚与含迁移-7-步容器恢复规程)锁定 B。原库、WAL 和 SHM 留证，验证无增量、恢复依赖和还库结果。手工 `--after-db-restore` 仍须匹配留证和本次最终凭据。

---

## 6. 量化专项与长期质量护城河（异步周期检查）

重耗时、趋势型检查独立于 PR 主链路，避免拖慢日常迭代：

- 通过计划工作流 `.github/workflows/nightly.yml`（夜间或每周定时运行，亦支持手动触发）或按需本地执行：
  1. **覆盖率趋势**：使用 `cargo llvm-cov` + `nextest`（临时数据默认放在当前 worktree 下的 `target/llvm-cov`，报告归档 `/data/reports/qsuite`），重点跟踪核心引擎与新增改动覆盖率；
  2. **依赖安全与重复版本**：`cargo audit` / `cargo deny` 巡检漏洞与重复大版本；
  3. **Shell 严格审阅**：`scripts/qa-check.sh shell-review`（检查额外 masked returns 与 `set -e` 抑制项）；
  4. **性能微基准跟踪**：关键因子算子与回测核心路径耗时回归监测；
  5. **核心变异测试（`mutation-test`）**：通过 `cargo-mutants`（配置文件 `.cargo/mutants.toml`）定期巡检 `qsuite-pricing` 与 `qsuite-core` 核心定点/日期文件，当前处于非阻塞观测态；本地可通过 `./scripts/qa-check.sh mutants [base_ref]` 仅对当前分支改动执行差量变异测试。

---

## 7. 分阶段实施路线与验收标准

分 3 个独立 PR 渐进落地（每个 PR 本身均按新模型通过对应门禁）：

| 阶段 | 范围与核心文件 | 同步操作 | 验收标准 |
| --- | --- | --- | --- |
| **Phase 1：门禁止血、CI 分层与本地防呆** | `.gitignore`、`.githooks/pre-commit`、`.githooks/pre-push`、`scripts/install-hooks.sh`、`scripts/qa-check.sh`、`.github/workflows/ci.yml`、`tools/crypto_reconcile/README.md`、`AGENTS.md`（同步开发流程说明） | 配置 GitHub `main` Branch Protection（统一 `Create a merge commit` + Required Checks + Up-to-date + 自动删分支）；清理历史残留 `codex/rd-*` 分支 | `static-guards` 无编译快速通过；`crypto_reconcile` 与 `ruff` 接入 CI；纯文档 PR 快速通过；直接推 `main` 被本地钩子与远端规则双拦截 |
| **Phase 2：`deploy-prod.sh` 机械护航、健康版本暴露与安全回滚** | `bins/qsuited/src/http.rs`、`bins/qsuited/src/http/research.rs`、`scripts/deploy-prod.sh`、`scripts/test_deploy_guards.py`、`docs/guides/aliyun-deploy.md` | — | `/api/health` 与 `/api/capabilities` 返回 `build_id` 与 `protocol_version`；`test_deploy_guards.py` 完整覆盖 `--first-parent` 校验、CI 状态校验、禁止 `-dirty` 发生产、自动 `FULL_IMAGE`、迁移前热备、含迁移默认 `1800s` / `--health-timeout` 覆盖 / 容器崩溃快失败、`release-history.jsonl` 与 `--rollback` 双路径；完成 `--build-only` 与 `--status` 实测 |
| **Phase 3：高风险 PR 自动加码与跨层契约护城河** | `scripts/check-pr-risk.py`、`scripts/check-invariants.py`、`scripts/test_invariants.py`、SQLite 跨版本迁移离线回归测试、`web/` 契约校验与核心单测、`.github/workflows/nightly.yml` | 将 `risk-gates` 正式加入 GitHub `main` Required Checks | 触及 Schema / `Dockerfile` / 协议 / 量化核心的 PR 自动触发对应专项检查；历史版本库迁移回归（含 `integrity_check` / `foreign_key_check`）全绿；`Dockerfile` 与 `write_tx` 守卫生效 |
