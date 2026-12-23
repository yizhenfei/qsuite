---
name: qsuite-batch-fix
description: >-
  Fix and merge multiple open GitHub Issues in QSuite concurrently using a
  Coordinator + 2–3 parallel Subagents pattern with isolated workspaces,
  module and version/schema mutex partitioning, shared sccache and reused
  target/llvm-cov caches, and serialized Merge Train landing. Use whenever
  the user asks to fix multiple GitHub issues, clear the open issue backlog,
  run /goal to fix and merge issues, or parallelize multiple bugfix PRs in QSuite.
---

# QSuite Batch Issue Fix & Merge Train Workflow

用于并行修复并合入多个 QSuite GitHub Issues，消除单 worktree 串行阻塞、GitHub CI 原地空等、冷编译浪费与长会话上下文压缩（Compaction）。

## 1. 核心架构与硬护栏

将单条 PR 生命周期拆为三段不同并发度：

- **编码与本地验证**：受控低并发 **`K = 2..3`** 个隔离 Worker（默认 `invoke_subagent(..., TypeName="self", Workspace="share")`；若需多批次热复用编译产物，可预建 2–3 个固定槽位 `/data/projects/qsuite-slot-{1..3}` 配合 `Workspace="inherit"`）。
- **远端 GitHub CI 等待**：完全异步解耦。严禁在单 worktree 内原地空等 `gh pr checks --watch`；各 Subagent 各自异步等待自己的 CI，互不阻塞本地编码与编译。
- **合入 `main`（Merge Train）**：由 Coordinator 严格按 **先绿先合** 串行收口。**Subagent 严禁自行执行 `gh pr merge`**。

硬约束：
1. **磁盘水位自适应并发度**：启动前先执行 `df -h /data`：
   - 可用 `>= 60 GB`：允许 `K = 3`；
   - 可用 `40–60 GB`：限制 `K = 2`；
   - 可用 `< 40 GB`：降级为 `K = 1`，并先清理自身已完结工作区的 `target/llvm-cov`。
2. **工作区隔离**：严禁修改 `/data/projects/qsuite` 主工作树（仅在合入后快进 `main`），严禁触碰其他活跃会话的 worktree 或未合入 PR。
3. **批次冻结（Batch Freeze）**：分诊后锁定本批 Issue 清单，不因期间其他会话新开 Issue 而中断在途 Worker 重规划；本批收口后再按需开下一批。
4. **单 PR 降级**：若待修仅有 1 个 Issue（或全部合并为 1 个 PR），跳过 Subagent 扇出，直接按 `qsuite-pr-land` 完成。若用户在 `/teamwork` 会话中运行，则将下方 Subagent 替换为 Swarm Worker，复用同一套分诊、互斥与 Merge Train 规则。

## 2. Step 1 — Coordinator 轻量分诊与互斥分组（1–2 分钟）

Coordinator **不在主上下文里深读全仓源码**，仅采集调度决策所需的轻量元数据：

```bash
gh issue list --repo yizhenfei/qsuite --state open --limit 100 --json number,title,labels,body
gh pr list --repo yizhenfei/qsuite --state open --limit 50 --json number,title,headRefName
git -C /data/projects/qsuite worktree list
df -h /data
```

同时结合 `conversations` skill 排查本机其他活跃会话，避开已被占用的分支/Issue，然后完成分组：

1. **过滤跳过项**：排除已有在途 PR 覆盖的 Issue，以及明确标注 `status:needs-design` 且尚未经用户批准方案的架构需求单。
2. **按 crate / 模块划分 2–3 个文件互斥工作包**：同一 crate 下的 2–3 个小 Bug 适度合批进 1 个 PR（摊薄 `diff-cov` 与 GitHub CI 的固定门禁税），不同模块拆给并行 Worker。
3. **版本号 / Schema 互斥硬规则**：凡预计递增 `PROTOCOL_VERSION`（`crates/qsuite-worker-proto/src/lib.rs`）或 `CURRENT_DB_VERSION`（`schema_v*.sql`）的 Issue **绝不跨包并行**，必须收拢到同一个工作包内串行，或排为 `serial-last` 最后处理。

## 3. Step 2 — 并发派发 2–3 个 Subagent（5 要素 Worker 契约）

在同一轮中并行调用 2–3 次 `invoke_subagent`（`TypeName="self"`，清晰区分 `Role`，如 `Backtest Bugfix Worker`、`Jobs/GRU Bugfix Worker`、`GP/Research Bugfix Worker`，默认 `Workspace="share"`）。

每个 Worker 的 Prompt 必须显式写入以下 **5 要素契约**：

1. **专属边界**：明确负责的 Issue 编号、建议分支名与工作区范围；严禁修改 `/data/projects/qsuite` 或触碰其他 Worker 的分支/PR。
2. **完整本地自检**：在自己的隔离上下文中完成读码 → 修复 → 补回归测试 → `cargo fmt --all` → `./scripts/qa-check.sh static` → 针对性 `cargo clippy --all-targets -- -D warnings` → 涉及 `qworker` 集成测试时先对齐 `CARGO_TARGET_DIR="$PWD/target" CARGO_BUILD_BUILD_DIR="$PWD/target"` 构建 `qworker` → `QSUITE_NEXTEST_PROFILE=ci cargo nextest run ...` → 本地提交 → `QSUITE_NEXTEST_PROFILE=ci ./scripts/qa-check.sh diff-cov origin/main`（确保 `>= 90.0%`）。
   - **缓存复用**：直接复用工作区默认 `target/llvm-cov`（配合全局 `sccache` 共享缓存），**严禁**每 PR 新建临时覆盖率目录并跑完即 `rm -rf`（仅在 `/data` 可用 `< 40 GB` 时清理）。
3. **推送、建 PR 并过初轮 CI**：`git push -u origin <branch>` → `gh pr create`（正文含 `Fixes #<num>` 与本地验证摘要）→ `gh pr checks <PR> --repo yizhenfei/qsuite --watch --interval 15`。
   - 若 CI 失败，必须先用 `gh run view <run_id> --log-failed` 查明精确失败用例与堆栈；仅当核实为与本 PR 无关的既有超时波动（如 `combine_http_filters_reservations_and_active_cancellation`）时定向 `gh run rerun <run_id> --failed` 一次，否则直接修复重推。
4. **禁止自行合入**：Worker 的完成终态是 **PR 已创建且全部必选 CI 变绿（Ready to Merge）**，**严禁执行 `gh pr merge`**。
5. **结构化回报**：完成后仅向 Coordinator 回传紧凑摘要：`pr_number`、`branch`、`issues_fixed`、`files_changed`、`bumped_protocol_or_db_version`、`diff_cov_summary`、`ci_url` 及任何残余风险。

派发完毕后，Coordinator **停止调用工具**，等待系统在任意 Worker 完成时自动唤醒（严禁轮询）。

## 4. Step 3 — Coordinator Merge Train 串行收口与滚动补位

按 **先绿先合** 顺序处理每个回报 Ready 的 Worker：

1. **当前与 `main` 同步（`CLEAN`）的 PR**：
   - 核对 `gh pr view <PR> --repo yizhenfei/qsuite --json mergeable,mergeStateStatus,statusCheckRollup`。
   - 执行 `gh pr merge <PR> --repo yizhenfei/qsuite --merge`。
   - 确认 `/data/projects/qsuite` 处于干净 `main` 后快进同步：
     ```bash
     git -C /data/projects/qsuite fetch origin && git -C /data/projects/qsuite merge --ff-only origin/main
     ```
2. **因前序 PR 合入而变为 `BEHIND` 的 PR**：
   - **不要提前 kill 尚未合入的 Subagent**（空转不耗 token 且完整保留其 `share` 工作区、热 `target/` 缓存与上下文）。
   - 用 `send_message` 唤醒该 PR 的**原 Subagent**，下达精简指令：按 `qsuite-pr-land` 执行 `git fetch origin && git rebase origin/main`，核查版本号单调性与契约无漂移，必要时补跑受影响单测，`git push --force-with-lease`，等 `gh pr checks <PR> --repo yizhenfei/qsuite --watch --interval 15` 变绿后回报（仍不自合）。
   - 收到变绿回报后立即合入。
3. **释放与滚动补位**：
   - PR 确认合入后，立即通过 `manage_subagents(Action="kill", ConversationIds=["<id>"])` 销毁该已完工 Subagent（自动回收其 `share` 工作区及 `target/` 磁盘空间）；若采用固定 `slot` 模式则原地重置到最新 `origin/main`。
   - 若队列中还有待修工作包，立即在空出槽位上派发下一批 Subagent，始终保持 `2–3` 个并发槽位运转。

## 5. Step 4 — 统一收尾与核验

1. 确认所有已完成 Subagent 均已清理（`manage_subagents(Action="list")`），并删除任何手动创建的临时 `slot-*` worktree。
2. 快进 `/data/projects/qsuite` `main` 至最新 `origin/main` 并确认 `git -C /data/projects/qsuite status --short` 为空。
3. 运行 `gh issue list --repo yizhenfei/qsuite --state open` 与 `df -h /data`，向用户汇报：已合入 PR 与关闭的 Issue 列表、跳过的 `needs-design`/已占用单、期间新出现的 Issue（如有）以及当前磁盘余量。
