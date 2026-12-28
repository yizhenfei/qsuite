# QSuite 自动发布智能体与多端 CLI 更新技术设计文档（v4 零定时事件驱动定稿版）

## 1. 背景、目标与边界

### 1.1 背景与现状

QSuite 已在 [release-model.md](release-model.md) 中确立 **Always-Shippable `main` + 常驻 `dev` 集成分支** 发布模型：常规研发与优化 PR 默认合入 `dev` 集成分支（`strict: false` + 6 项必检项），验证稳定后定期批量提交 `dev -> main` 发版 PR（紧急 hotfix 可直合 `main` 并由 `.github/workflows/sync-main-to-dev.yml` 自动回并 `dev`）。所有合入 `origin/main` 的变更均通过 Required Checks 并统一 `Create a merge commit`，生产发布由 `qsuite-devbox` 上的 `scripts/deploy-prod.sh` 完成主线 `--first-parent` 校验、CI 绿灯校验、基线差异自适应保护、私有 `registry:2` 推送、健康冒烟与台账记录。

当前最后一公里仍存在三处人工摩擦与缺口：

1. **发版与发后观察依赖人工触发与盯盘**：合入 `main` 后仍需人工在 `qsuite-devbox` 执行 `deploy-prod.sh` 并肉眼检查容器日志、SQLite 状态、任务流转与 `qworker` 426 重连收敛；
2. **多端 `qsuite` CLI 版本缺乏自省与自动同步**：`bins/qsuite` 仅输出静态包版本号（`0.1.0`），无法在离线、无凭据环境下精确自证对应提交 SHA / `build_id`；Mac mini 与 `qsuite-devbox` 双端 CLI 容易与线上控制面产生版本漂移；
3. **含 Schema 迁移故障回滚缺少自动化容器规程与有界留痕**：`deploy-prod.sh --rollback` 正确阻断了含迁移版本的裸镜像回退，但停服前备份验真、磁盘余量预检、原库留证归档、属主权限对齐恢复与全链路日志/状态滚动清理仍缺确定性脚本封装。

### 1.2 设计目标

- **零新基础设施、零定时轮询与零发版仪式**：不引入 Git Tag、不新增 GitHub Release workflow、不向宿主操作系统安装 `launchd` 或 `systemd timer`，**彻底取消 5 分钟 / 60 分钟周期定时轮询，无待发项零空转**；常规研发 PR 先合入 `dev` 集成分支，在开发项密集期由 Mac mini 侧总管（苏禾）以**距上一班生产切流约 1 小时**为参考节律（仍完全零定时纯事件驱动，仅在存在已过 QA 待发项且避开线上冲突任务时发车，无待发项不空转）批量发起并合入 `dev -> main` 集成发版 PR（紧急故障允许直合 `main` hotfix 并由 `.github/workflows/sync-main-to-dev.yml` Fail-Closed 自动回并 `dev`），合入 `main` 且 `push` CI 绿灯后**即时事件驱动**触发 `qsuite-devbox` 与 Mac mini 本地确定性 Python 工具集完成发版闭环。
- **三分支保守分流**：纯文档/非运行时改动直接跳过发版；仅 CLI 改动（`cli_only` 路由）跳过服务端割接与 12 分钟 `observer.py` 观察，以双端（`qsuite-devbox` + Mac mini）`install_cli.py` 原子安装 + `qsuite version --json` 核验一致 + 通知林溪（及两节点结论播报）为完成标志；运行时改动（`full_release` 路由）执行完整生产发版 + 12 分钟分层只读观察 + 自动/受控回滚 + 双端 CLI 原子更新。
- **两节点简洁进度播报**：事件触发发版全程仅在两个关键节点向主人同步进展，零中间噪音：
  1. **发版开始播报**：`main` 合入且 push CI 绿灯、通过路径分类确认进入 `full_release` 或 `cli_only` 后立即播报（含目标短 SHA、变更摘要、是否含迁移与预计动作）；
  2. **发版收尾结论播报**：`full_release` 在 12 分钟 `observer.py` 观察收敛并完成双端 `install_cli.py` 原子更新 + `qsuite version --json` 核验一致后（或触发 `needs_review` / `hard_rollback` 时）播报最终裁决、线上 `build_id` 与双端 CLI 版本；`cli_only` 在双端 `install_cli.py` 原子安装 + `qsuite version --json` 核验一致并通知林溪后立即播报收尾结论。
- **确定性工具沉淀**：所有路径分类、原子 CLI 安装、只读 SSH 探针、7 步容器恢复与有界滚动 GC 均以零外部依赖的纯 Python 3 标准库实现并收归 `ops/release-agent/`，接受独立 `pytest` 单测回归。
- **全链路有界存储**：对状态文件、单次运行日志、运行目录、台账文件与生产回滚留证目录全部施加显式上界与自动滚动 GC，杜绝长期无人值守运行导致磁盘缓慢耗尽。

---

## 2. 分层架构

```mermaid
flowchart TB
    subgraph BRANCH["双主干集成与防漏同步 (GitHub)"]
        DEV["dev 集成分支 (常规 PR --base dev)"]
        MAIN["main 发布主线 (批量 dev->main 或紧急 hotfix)"]
        SYNC["sync-main-to-dev.yml (防 hotfix 漏回并)"]
        DEV -- "批量发版 PR" --> MAIN
        MAIN -. "ahead 净变更自动提同步 PR" .-> SYNC
        SYNC -. "chore/sync-main-to-dev -> dev" .-> DEV
    end

    subgraph ORCH["控制编排层 (Mac mini 苏禾零定时事件驱动)"]
        EVT["合入 main 事件即时触发 (零定时轮询)"]
        NOTIFY["两节点进度播报 (开始 / 收尾结论)"]
        STATE["release-state.json (blocked_commits<=50)"]
        MAC_CLI["Mac mini install_cli.py"]
        MAIN --> EVT
        EVT --> STATE
        EVT --> NOTIFY
    end

    subgraph TOOLS["确定性执行层 (qsuite-devbox: ops/release-agent/)"]
        CLS["path_classifier.py (保守白名单三分支路由)"]
        DEPLOY["scripts/deploy-prod.sh (增量推送 + 迁移热备 + 冒烟)"]
        OBS["observer.py (12 分钟只读 SSH 探针 + 三态裁决)"]
        RB["rollback.py (无迁移快回 / 含迁移 7 步容器恢复)"]
        DEV_CLI["DevBox install_cli.py (独立 detached worktree)"]
        GC["state.py (§4.5 有界日志与滚动 GC)"]
    end

    subgraph PROD["生产控制面与算力面 (qsuite-prod)"]
        REG["127.0.0.1:5000 私有 registry:2"]
        QSUITED["qsuited 容器 + /api/health"]
        DB["/data/qsuite/db/qsuite.db (WAL)"]
        BK["/data/qsuite/backups/ (pre-release / rolled-back)"]
        LEDGER["/data/qsuite/release-history.jsonl"]
    end

    EVT --> CLS
    CLS --> DEPLOY
    CLS --> DEV_CLI
    CLS --> MAC_CLI
    DEPLOY --> REG
    DEPLOY --> QSUITED
    DEPLOY --> BK
    DEPLOY --> LEDGER
    OBS -. "ssh -T BatchMode=yes (mode=ro, 0.65s)" .-> QSUITED
    OBS -. "只读巡检" .-> DB
    RB --> DEPLOY
    RB --> BK
    RB --> DB
    OBS --> GC
    RB --> GC
```

---

## 3. 三分支路径路由与发布状态机

### 3.1 端到端状态机（零定时事件驱动）

```mermaid
flowchart TD
    START["苏禾将批量 dev->main 或紧急 hotfix 合入 origin/main"] --> BLK{"target_sha 在 blocked_commits 中?"}
    BLK -- 是 --> SKIP_BLK["跳过 (等待新修复提交)"]
    BLK -- 否 --> CI{"等待本次 main push CI 绿灯"}
    CI -- 失败 --> ABORT_CI["中止发版并通知修复"]
    CI -- 绿灯 --> ROUTE["ops/release-agent/path_classifier.py"]

    ROUTE --> B1{"server_runtime == false\n且 cli_binary == false?"}
    B1 -- 是 --> SKIP["Branch 1: route=skip\n静默推进 last_checked_sha"]

    B1 -- 否 --> B2{"server_runtime == false\n且 cli_binary == true?"}
    B2 -- 是 --> CLI_ONLY["Branch 2: route=cli_only\n播报开始 -> 跳过服务端割接与 12 分钟观察\nDevBox + Mac mini 执行 install_cli.py + version --json 核验 + 通知林溪"]
    CLI_ONLY --> DONE_OK["记录 verified、执行 §4.5 GC 并播报收尾结论"]

    B2 -- 否 --> FULL["Branch 3: route=full_release\n播报开始 -> scripts/deploy-prod.sh --host qsuite-prod --skip-local-cli"]
    FULL --> DEPLOY_OK{"deploy-prod.sh 成功?"}
    DEPLOY_OK -- 否 --> HARD_RB["触发 rollback.py (按 has_migration 分流)"]
    DEPLOY_OK -- 是 --> OBS["执行 observer.py observe 12 分钟分层只读观察"]

    OBS --> VERDICT{"observer 裁决"}
    VERDICT -- healthy --> SYNC_CLI["双端原子更新 DevBox + Mac mini install_cli.py"]
    SYNC_CLI --> DONE_OK
    VERDICT -- needs_review --> ESCALATE["保留现场、写 incident manifest、播报结论并升级人工复核"]
    VERDICT -- hard_rollback --> HARD_RB

    HARD_RB --> RB_RES{"rollback.py 结果"}
    RB_RES -- rolled_back --> RECORD_BLK["写入 blocked_commits (FIFO<=50) 并播报回滚结论"]
    RB_RES -- halted --> HALT_NOTIFY["停服前安全中止 (qsuited 未中断)，紧急播报人工介入"]
```

### 3.2 `ops/release-agent/path_classifier.py` 路由白名单

采用**保守 Fail-Safe 白名单**：任何未显式命中 `non_runtime_whitelist` 的新增或未知文件路径一律归类为 `server_runtime=true`，防止漏发生产运行时变更。

| 分类标志 | 匹配规则 | 典型路径示例 |
| --- | --- | --- |
| `non_runtime_whitelist` | `docs/**`、`*.md`、`LICENSE`、`.github/**`、`.agents/**`、`.githooks/**`、`tools/**`、`reconcile/**`、`examples/**`、`ops/**`、`ruff.toml`、`.cargo/mutants.toml`、`scripts/check-*.py`、`scripts/test_*.py`、`scripts/qa-check.sh`、`scripts/classify-ci-changes.py`、`scripts/init-dev-home.sh`、`scripts/install-hooks.sh`、`scripts/deploy-local.sh`、`bins/qsuite/**` | 文档、CI/守卫脚本、运维脚本、纯 CLI 源码 |
| `server_runtime` | 存在**任一**未命中 `non_runtime_whitelist` 的变更文件即为 `true` | `crates/**`、`bins/qsuited/**`、`web/**`、`Dockerfile`、`deploy/**`、`Cargo.toml`、`Cargo.lock`、`scripts/deploy-prod.sh` |
| `cli_binary` | 触及 `bins/qsuite/**`、`Cargo.toml`、`Cargo.lock` 即为 `true` | CLI 代码变更、工作区依赖或锁文件升级 |

CLI 调用接口：

```bash
python3 ops/release-agent/path_classifier.py --repo /data/projects/qsuite --base <live_sha> --target <target_sha> --json
python3 ops/release-agent/path_classifier.py --files bins/qsuite/src/main.rs --json
```

---

## 4. 核心组件契约

### 4.1 `bins/qsuite` 编译期版本自省

1. **构建脚本 `bins/qsuite/build.rs`**（参照 `crates/qsuite-worker-proto/build.rs`）：
   - 监听 `cargo:rerun-if-changed=build.rs`、`cargo:rerun-if-env-changed=QSUITE_BUILD_ID`、`cargo:rerun-if-env-changed=QSUITE_GIT_SHA`，并通过 `git rev-parse --git-path` 监听 `HEAD`、所指 symbolic ref 与 `packed-refs`；
   - 注入 4 个编译期环境变量：
     - `QSUITE_CLI_GIT_SHA`：优先环境变量 `QSUITE_GIT_SHA`，其次 `git rev-parse HEAD`（本仓为 64 位 SHA-256），回退 `"unknown"`；
     - `QSUITE_CLI_SHORT_SHA`：取 `QSUITE_CLI_GIT_SHA` 前 12 位（当为 `"unknown"` 时同为 `"unknown"`）；
     - `QSUITE_CLI_TARGET`：`<CARGO_CFG_TARGET_OS>-<CARGO_CFG_TARGET_ARCH>`；
     - `QSUITE_CLI_BUILD_ID`：优先环境变量 `QSUITE_BUILD_ID`；否则 `debug` 档输出 `dev-<target>`，`release` 档输出 `<short12>-<target>`。
2. **命令行入口 `bins/qsuite/src/main.rs`**：
   - `#[command(version = CLI_VERSION)]` 使 `qsuite --version` 输出 `qsuite 0.1.0 (<build_id>)`；
   - 新增 `Command::Version`，在 `run(cli)` 入口处**早于 `cli.options.load(...)` 与 `Client::new(...)` 早退**，确保完全离线、无 `~/.config/qsuite/client.toml` 且无有效 `.qsuite.toml` 时立即可用；
   - `qsuite version --json` 输出紧凑单行 JSON：
     ```json
     {"version":"0.1.0","git_sha":"<64-char-or-unknown>","short_sha":"<12-char-or-unknown>","build_id":"<build_id>","target":"<os>-<arch>"}
     ```

### 4.2 `ops/release-agent/install_cli.py`（跨 macOS / Linux 原子安装器）

调用格式：

```bash
python3 ops/release-agent/install_cli.py \
  --repo <main_repo> \
  --worktree <detached_worktree_dir> \
  --commit <full_sha> \
  --target-bin <dest_binary_path> \
  --json
```

关键不变式：

1. **排他文件锁**：对 `<worktree>.lock` 持有 `fcntl.flock(LOCK_EX)`，避免并发编译与替换踩踏；
2. **幂等预检**：先执行 `<target-bin> version --json`，若 `short_sha == commit[:12]` 直接返回 `{"status":"up_to_date",...}`，零编译开销；
3. **独立 detached worktree（防误碰活跃开发目录）**：仅操作带 `.qsuite-cli-managed-worktree` 标记的专用 detached `<worktree>`；若误传主仓库或带活跃分支/未提交修改的工作区，立即拒绝退出，绝不强行切 detached；
4. **先验后换原子替换**：注入 `QSUITE_GIT_SHA=<commit>`（清空 `QSUITE_BUILD_ID`）执行 `cargo build --release --locked --bin qsuite` → 拷贝至同目录临时文件 `.qsuite.new.<pid>` 并 `chmod 0755` → **先试跑 `.qsuite.new.<pid> version --json` 强断言 `short_sha == commit[:12]`** → `os.replace()` 原子覆盖目标路径；任一步失败立即清理临时文件，旧版二进制零损；
5. **PATH 遮蔽检测**：比对 `shutil.which("qsuite")` 解析结果与 `<target-bin>`，被前序 PATH 副本遮蔽或未在 PATH 中时在返回 JSON 中填充 `path_shadow_warning`。

### 4.3 `ops/release-agent/observer.py`（分层只读探针与确定性裁决）

通过 `ssh -T -o BatchMode=yes qsuite-prod` 将纯只读 Python 探针注入远端执行，**零凭据离开宿主机**（不读取 `qsuited.toml`）。默认探测 `<compose_dir>/db/qsuite.db`（支持 `--db-path` 覆盖），所有 SQLite 查询严格使用百分号转义的 `file:<db>?mode=ro` + `PRAGMA query_only=ON`，并通过 `set_progress_handler` 强制执行 `0.65s` 轻量查询硬超时（可由 `--query-timeout-secs` 覆盖），避免阻塞生产 WAL 写路径。

面向 `12GB+` 大库场景，默认采用 `--sqlite-check-mode=light` 轻探针（单轮 `< 20ms`、零 `wal_checkpoint` 阻塞），彻底取消在 60s 观察循环内反复执行全库 `PRAGMA quick_check`（全库 `PRAGMA quick_check` 归位离线静态备份校验 `rollback.py` Step 2 与 `StorageMaintenanceWorker` 低峰周期维护；按需支持显式传入 `--sqlite-check-mode=quick-check-once` 与独立 `--quick-check-timeout-secs`，仅在 Round 1 执行一次，并同步调整连接 `PRAGMA busy_timeout`；若 Round 1 `quick_check` 发生超时或探测异常产生 `needs_review`，后续 `light` 轮次不得将其覆盖回 `healthy`）。其中库头/页/WAL/Schema 元数据为 `O(1)`，骨干表边界点查拆分为独立标量子查询 `SELECT (SELECT MIN(rowid) FROM <tbl>), (SELECT MAX(rowid) FROM <tbl>)` 走主键索引 `SEARCH`（严格 `O(log N)`、杜绝全表 `SCAN`），`worker_metrics` 1m 桶过滤使用 `idx_worker_metrics_cleanup` 索引范围扫描 `bucket_utc >= next_minute_utc`（严格排除部署开始同一分钟旧桶），`tasks` 状态汇总经覆盖索引 `idx_tasks_claim` 扫描（`O(tasks_rows)`，不触碰大体积 BLOB 资产表），`task_events` 支持 `--baseline-event-id` 游标与纳秒精度 `>=` 比较（未传游标时走有界尾扫 `ORDER BY event_id DESC LIMIT 5000`）。凡探针证据不足（SSH 超时、`docker inspect`/`docker logs` 失败、输出缺失 `sqlite` 段、DB 路径缺失或 SQLite 查询超时）一律判 `needs_review`，严禁误触 `hard_rollback` 或误判 `healthy`。

采集维度：

- 容器运行态：`docker inspect qsuited`（`Running`、`RestartCount`、`OOMKilled`、`StartedAt`、`Status`、`ExitCode`）；
- 控制面健康：`GET http://127.0.0.1:7878/api/health`（状态码、`status`、`build_id`、`protocol_version`、延迟）；
- 增量日志扫描：`docker logs --since <deploy_ts> qsuited`（统计 `panicked at`、`SQLITE_CORRUPT`/`database disk image is malformed`、`FATAL`、HTTP `5xx`、Worker `426`）；
- SQLite 只读视图（`light` 默认）：16 字节 SQLite 魔数头与 `-wal` 体积；`O(1)` 页/WAL/Schema 元数据（`page_count`/`page_size`/`freelist_count`/`journal_mode`/`schema_version`）；`sqlite_master` 与 `schema_migrations` 汇总（含迁移时强制校验非空并支持 `--expect-schema namespace=ver` 精确相等断言 `actual == expected`）；骨干表拆分标量子查询 `SELECT (SELECT MIN(rowid) FROM <tbl>), (SELECT MAX(rowid) FROM <tbl>)` `O(log N)` 边界点查；常态采集 `worker_metrics`（`1m` 活跃节点与 426 收敛）、`tasks`、`task_events`，以及无 `LIMIT 20` 截断的独立完整性告警裁决查询（同时覆盖 `maintenance_events` 中 `is_storage_alert=1 AND status='pending' AND event_type='db_integrity_error'` 与 `system_alerts` 中 `status='active' AND alert_reason='db_integrity_error'`，发版后任意命中直接触发 `hard_rollback`）；
- 宿主机资源：`/proc/meminfo` 内存使用率与 `/data` 磁盘使用率。

三态确定性裁决矩阵：

| 裁决 (`verdict`) | 触发条件 | 后续动作 |
| --- | --- | --- |
| `hard_rollback` | 容器未运行 / `OOMKilled` / `RestartCount > 0`；`/api/health` 不可达、非 200、`status != "ok"` 或 `build_id` 不匹配；日志出现 `panicked at` / `SQLITE_CORRUPT` / `FATAL`；SQLite 0 字节、文件头/元数据损坏、查询返回 `malformed`/`corrupt`、发版后新增 `db_integrity_error` 告警、含迁移时 `schema_migrations` 缺失或 `--expect-schema` 不匹配、`quick-check-once` 返回非 `"ok"`；HTTP `5xx` 突发（`>= 5`） | `observe` 立即 Fail-Fast 中止后续轮次，驱动 `rollback.py` |
| `needs_review` | 低频 HTTP `5xx`（`1..4`）；发版后新增活跃 `system_alerts` 或失败 `tasks`；Worker `426` 尚未收敛至活跃 `worker_metrics`；`/data` 磁盘或宿主机内存 `>= 90%`；SSH 瞬断、SQLite 查询超时（`probe_timeout`）或只读探针局部报错 | 不盲目回滚，保留现场并升级通知人工复核 |
| `healthy` | 上述红线与灰区均未触发 | 放行双端 CLI 同步并记为 `verified` |

子命令 `sample`（单轮）与 `observe`（多轮、事件驱动发版标准配置为 **12 分钟**连续分层观察，遇 `hard_rollback` 立即早停）均将每轮结果（含 `check_mode`）追加至 `<run_dir>/observations.jsonl`（受 §4.5 10 MiB 截断保护），并在 stdout 输出最终裁决 JSON；支持可选 `--update-remote-progress` / `--progress-file` 每轮非致命刷新 `/data/qsuite/current_release.json` 实时进度。

### 4.3.2 实时发布进度文件（`current_release.json`）与 Web 极简只读露出

- **原子进度文件**：发布链路复用生产既有 `/data/qsuite` 挂载，在 `/data/qsuite/current_release.json` 通过 `tmp + flush + fsync + chmod 0644 + os.replace` 原子刷新 9 态封闭状态机（活跃态：`preflight` → `building` → `backing_up` → `cutting_over` → `observing` [含 `observation.{round, total_rounds, last_verdict}`] → `cli_updating`；终态：`succeeded` / `rolled_back` / `halted`）。写点覆盖 `scripts/deploy-prod.sh`（含 `--release-id` / `--defer-terminal-stage` 与异常 `EXIT` trap 回写 `halted`）、`observer.py`、`rollback.py` 与 `state.py update-release`；写入失败严格非致命，零密钥/零宿主机路径，零额外守护进程或定时轮询。
- **后端只读接口**：`GET /api/status` 补充零 I/O 编译期 `build_id` 与 `protocol_version`；新增专用只读有界接口 `GET /api/releases?limit=10`（`limit` 范围 `1..=20`，只读打开 `current_release.json` `<= 64 KiB` 并按 `now - updated_at > 30m` 派生 `stale`，尾读 `release-history.jsonl` 最后 `64 KiB`，剥离 `pre_migration_backup` 等宿主机路径，缺失或坏行优雅降级不报 500）。
- **Web 极简露出**：内嵌于「维护任务 → 全站配置（`/settings`）」右侧现有「运行状态概览」卡片，展示当前短 SHA + 协议版本、最近发布时间与结果、条件显示的「进行中发布」（空闲或 `stale` 时隐藏；活跃期 5s / 空闲期 30s 动态轮询）以及默认折叠的「最近发布记录」只读表格，零新增导航菜单与装饰性点缀。

### 4.3.1 事件驱动发版节奏与两节点进度播报约定

- **与 `dev -> main` 批量发版的衔接**：常规研发与性能优化 PR 默认先合入 `dev` 集成分支（`strict: false` + 6 项必检项），**不触发生产发布**；在开发项密集期以**距上一班生产切流约 1 小时**为参考节律（仍完全零定时纯事件驱动，仅在存在已过 QA 待发项且避开线上冲突任务时发车，**无待发项不空转**），由苏禾批量发起并合入 `dev -> main` 发版 PR（紧急故障允许直合 `main` hotfix PR，随后由 `.github/workflows/sync-main-to-dev.yml` 以 Fail-Closed 且不强推覆盖人工提交的方式自动回并 `dev`）。
- **零定时即时触发与分流收尾**：彻底取消原 5 分钟发版轮询与 60 分钟兜底定时任务，无待发项零唤醒空转；每次 `main` 完成合入后，由苏禾即时等待该主线提交的 `push` CI 绿灯并执行 `path_classifier.py` 分流：
  - `full_release`：先生成统一 `<release_id>` 与 `<started_at>`，执行 `scripts/deploy-prod.sh --host qsuite-prod --defer-terminal-stage --skip-local-cli --release-id <release_id>`（停留在 `cutting_over` 交棒，且脚本内 `EXIT` trap 覆盖全部后续步骤，异常非零退出自动回写 `halted`）→ **12 分钟** `ops/release-agent/observer.py observe --host qsuite-prod --deploy-ts <started_at> --expected-build-id <target_short>-linux-x86_64 --update-remote-progress --release-id <release_id> --target-sha <target_sha> --from-sha <from_sha> --started-at <started_at> --rounds 12 --interval-secs 60`（收敛为 `healthy`；遇 `needs_review` 自动写 `halted`）→ `ops/release-agent/state.py update-release --host qsuite-prod --stage cli_updating --release-id <release_id> --target-sha <target_sha> --from-sha <from_sha> --started-at <started_at>` → 双端（`qsuite-devbox` + Mac mini）`install_cli.py` 原子更新 + `qsuite version --json` 核验一致 → 双端均确认后执行 `ops/release-agent/state.py update-release --host qsuite-prod --stage succeeded --release-id <release_id> --target-sha <target_sha> --from-sha <from_sha> --started-at <started_at>` 收口终态 → `state.py` 有界 GC；
  - `cli_only`：**跳过服务端割接与 12 分钟观察**，直接执行双端 `install_cli.py` 原子安装 + `qsuite version --json` 核验一致 + 通知林溪 + `state.py` 有界 GC 即完成收尾；
  - `skip`（纯文档/非运行时改动）：静默跳过，不打扰。
- **两节点进度播报**：
  1. **节点 1（开始发版）**：进入 `full_release` 或 `cli_only` 分支时立刻播报一次（目标短 SHA、合入 PR 摘要、路由类型、是否含 Schema 迁移）；
  2. **节点 2（收尾结论）**：`full_release` 在 12 分钟观察收敛且双端 CLI 核验一致后（或发生 `needs_review` / `rolled_back` / `halted` 时）、`cli_only` 在双端 CLI 安装核验一致并通知林溪后，播报最终结果、生产 `/api/health` 的 `build_id`（如适用）与双端 `qsuite version --json` 对齐状态。

### 4.4 `ops/release-agent/rollback.py`（双路径回滚与含迁移 7 步容器恢复规程）

- **路径 A（无迁移，`has_migration == false`）**：
  1. 停服前核对台账模式与私有 registry `{qsuite,qsuite-worker}:<B_short>` 完整性；
  2. 若 `C` 已写入 `succeeded` 且 `prev_sha == B`，调用 `scripts/deploy-prod.sh --host qsuite-prod --rollback --health-timeout 180`；若 `B→C` 切流失败尚未将 `C` 写入 `succeeded`（台账末条仍为 `B`），直接回切至目标 `B` 镜像（严禁误调用 `--rollback` 退回 `A`）；台账或镜像不符则直接返回 `status="halted"`；
  3. 通过独立只读 SSH 请求 `/api/health` 二次核验 `build_id == prev_build_id`。
- **路径 B（含迁移，`has_migration == true` — 不可乱序 7 步原子规程）**

  部署容器使用 `/data/qsuite/qsuited.toml` 和同一挂载内的 `backups/pre-release-*.db`。下文采用默认数据库路径。若配置将在线目录设为 `<compose_dir>/live`，回滚时应显式指定 `--db-path <compose_dir>/live/db/qsuite.db`。空间复核、原库留证和恢复均沿用该相对位置。回滚只替换数据库，恢复还需要该实例的在线 `blobs/`，应核对 `storage check` 与所引对象的实际读回。

  1. **参数前置校验与三元组定位**：校验 `--health-timeout > 0`、`release_id` 字符白名单（防 `..`/路径穿越），确认留证目录 `rolled-back-<release_id>` 尚不存在，核对台账模式、私有 registry `{qsuite,qsuite-worker}:<B_short>` 完整性，并通过 `realpath` 锁定位于 `<compose_dir>/backups/` 内的非空常规备份文件 `pre-release-<B_short>-to-<C_short>.db`（绝不误取 `B` 的 `pre-release-A-to-B.db`）；任一项不满足立即返回 `status="halted"`（`qsuited` 未停服）；
  2. **停服前容器验真**：以本地旧版镜像 `127.0.0.1:5000/qsuite:<prev_short>` 启动只读临时容器挂载备份目录（`:ro`），以百分号转义的 `mode=ro&immutable=1` URI 打开并校验 `PRAGMA quick_check == ok` 及核心表（`schema_migrations` / `factors`）存在且非空；校验失败立刻中止并返回 `status="halted"`，**绝不停服**；
  3. **停服前二次磁盘余量预检**：紧邻停服前实时复检 `/data` 剩余可用空间 `>= 1.5 * max(live_db_size, backup_size)`（测量 `<compose_dir>/db/qsuite.db{,-wal,-shm}`，与托管热备共用[回滚空间倍率百分数](../../data/rollback-safety-percent.txt)）；空间不足立刻中止并返回 `status="halted"`，**绝不停服**；
  4. **停止写入**：执行 `docker compose -f docker-compose.yml stop qsuited` 优雅停服；
  5. **一次性容器原子恢复与留证**：以 `127.0.0.1:5000/qsuite:<prev_short>` 挂载 `/data/qsuite`，使用与 Step 2 **完全同一的已解析真实备份文件**（校验 `size` / `ino` 一致）执行原子恢复：
     - 从原 `/data/qsuite/db/qsuite.db` 通过 `os.stat` 动态读取属主 `(uid, gid)`（**严禁硬编码 UID**）；
     - 原子创建 `/data/qsuite/backups/rolled-back-<release_id>/`（若已存在直接拒绝覆盖），将原 `db/qsuite.db`、`db/qsuite.db-wal`、`db/qsuite.db-shm` 改名留证（绝不 `rm`）；
     - 自动 GC `/data/qsuite/backups/rolled-back-*` 目录，仅保留最新 **2** 份（保护当前留证目录）；
     - 拷贝备份至 `db/` 同目录临时文件 → `chmod 0600` → `chown(orig_uid, orig_gid)` → `fsync` → `os.replace` 覆盖 `/data/qsuite/db/qsuite.db` → 复检 `PRAGMA quick_check == ok` 与核心表存在；
  6. **切回目标 `B` 镜像并启动**：按 Step 1 判定的模式执行 `scripts/deploy-prod.sh --host qsuite-prod --rollback --after-db-restore --health-timeout 180`（`C` 已入台账）或直接回切目标 `B` 镜像（`B→C` 失败未入台账）；
  7. **二次验活**：独立验证 `/api/health` 返回 `status == "ok"` 且 `build_id == prev_build_id`。

### 4.5 全链路有界滚动保留策略（Bounded Rolling Retention Policy）

为确保自动发布智能体长期运行不会引发状态膨胀或磁盘告警，`ops/release-agent/state.py` 与生产回滚规程在全链路强制落地以下有界保留契约：

| 宿主机 / 位置 | 资产路径 | 保留上限与截断规则 | 回收 / 轮转时机 | 实现入口 |
| --- | --- | --- | --- | --- |
| Mac mini | `release-state.json` (`blocked_commits`) | 最多保留最近 **50 条**（FIFO 自动淘汰最早条目） | 每次写入 `save_release_state` / `record_blocked_commit` 时原子生效 | `state.py` |
| `qsuite-devbox` | `runs/<release_id>/*.log` / `observations.jsonl` | 单日志文件硬上限 **`10 MiB`**；超限保留首尾摘要与截断标记（JSONL 保持合法可解析） | 每次落盘 `write_bounded_log` / `append_bounded_jsonl` 时实时截断 | `state.py` |
| `qsuite-devbox` | `runs/<release_id>/`（常规 `verified`） | 最多保留最新 **30 次**常规成功运行目录 | 单次发版收尾调用 `gc_run_dirs` | `state.py` |
| `qsuite-devbox` | `runs/<release_id>/`（事故 `rolled_back` / `failed` / `halted` / `needs_review`） | 独立分桶最多保留最新 **20 次**事故目录，不被高频常规成功冲刷 | 单次发版收尾调用 `gc_run_dirs` | `state.py` |
| `qsuite-prod` / 本机台账 | `release-history.jsonl` | 单文件超 **`5 MiB`** 时原子归档为 `release-history.jsonl.1`，活跃文件保留最新 **2000 条** | `rotate_release_history_jsonl()` | `state.py` |
| `qsuite-prod` | `/data/qsuite/backups/pre-release-*.db` | 最多保留最新 **1 份**（`deploy-prod.sh` 默认 `DEPLOY_PRE_RELEASE_BACKUP_KEEP=1`，不触碰 `daily/` 与 `weekly/`） | 每次发版成功后自动清理 | `scripts/deploy-prod.sh` |
| `qsuite-prod` | `/data/qsuite/backups/rolled-back-<release_id>/` | 最多保留最新 **2 份**回滚留证目录（保护本次留证） | 每次含迁移回滚 Step 5 容器内自动 GC | `rollback.py` & `state.py` |

---

## 5. 关键架构取舍与设计依据（Design Rationale）

1. **为何采用 Mac mini 苏禾零定时纯事件驱动编排，而非 5/60 分钟定时轮询、GitHub Release workflow、`launchd` 或 `systemd timer`**
   - QSuite 生产机私有 `registry:2` 与 SSH 入口仅面向受信任内网/本机凭据，绝不向 GitHub Actions 暴露生产 SSH 私钥；
   - 原 5 分钟 / 60 分钟周期定时轮询会在无发版时段产生大量空转唤醒与无意义上下文消耗，且无法与 `dev -> main` 批量发版意图精准对齐；改由苏禾在合入 `main` 后即时事件驱动，零空转开销、毫秒级响应，并天然具备两节点进度播报、灰区异常升级与人工确认闭环，同时不污染研发机系统服务配置。
2. **为何 `path_classifier.py` 使用“非运行时白名单”而非“运行时路径黑名单”**
   - 代码仓库新增顶层目录、新 crate 或新构建脚本是高频事件；黑名单模式容易因遗漏新路径导致生产漏发，白名单 Fail-Safe 保证未知文件默认走安全保守分支。
3. **为何 `qsuite version --json` 必须在 `Options::load` 之前早退**
   - `install_cli.py` 的幂等预检与替换前试跑均在离线环境、且可能在尚未配置 `~/.config/qsuite/client.toml` 的机器或损坏的 `.qsuite.toml` 目录下执行；早退保证版本探针 100% 纯离线零外部依赖。
4. **为何含迁移回滚坚持“停服前只读容器验真 + 1.5x 空间预检 + 动态 `stat` 属主”**
   - 若备份损坏或磁盘不足，在停服前即中止（`halted`）可避免将“可降级运行”放大为“彻底停服”；在容器内使用与旧版镜像同源的 `python3`/`sqlite3` 校验可避免宿主机环境差异；从原 `qsuite.db` 读取 `(uid, gid)` 彻底消除写死 UID 导致容器重启后无权写库的风险。
5. **为何常规运行目录与事故目录在 §4.5 中拆桶保留（30 vs 20）**
   - 若共用单一 FIFO 队列，高频日常成功发布会在数周内挤掉珍贵的回滚/故障取证目录；双桶独立保留既控盘又保事故可追溯性。

---

## 6. 验证清单

- Rust：`cargo fmt --check`、`cargo clippy -p qsuite --all-targets -- -D warnings`、`cargo nextest run -p qsuite`、`./scripts/qa-check.sh diff-cov origin/main`（覆盖率 `>= 90%`）；
- Python：`ruff check ops/release-agent/`、`pytest ops/release-agent/tests`（覆盖三分支路由、原子安装与试跑失败保护、§4.5 全量有界 GC、只读探针三态裁决、无迁移与含迁移 7 步回滚及中止保护）；
- 仓级门禁：`./scripts/qa-check.sh static` 与 GitHub CI 全部 Required Checks 绿灯。
