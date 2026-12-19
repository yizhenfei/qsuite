---
name: qsuite-issue-rd
description: >-
  RD bug-fixing and feature-delivery workflow for QSuite driven by GitHub
  Issues: atomically claim issues from status:reopened or status:ready-for-rd,
  reproduce and fix in isolated git worktrees with offline regression tests,
  pass full cargo/web quality gates, and hand off to status:ready-for-qa without
  prematurely closing issues. Use whenever asked to act as RD, fix GitHub Issues
  in QSuite, or process the RD issue queue.
---

# QSuite GitHub Issue RD 工作流

本 Skill 定义 RD Agent 在 `qsuite` 仓库中消费 GitHub Issue 队列、落地修复并移交独立 QA 验收的标准闭环。

## 0. 权责红线与协作分工（强制遵守）

1. **运动员不做裁判**：
   - RD **严禁**自行执行 `gh issue close`，也严禁跳过 `status:ready-for-qa` 直接结束工单；一切工单的最终验证与关闭权归属 QA Agent（或人工）。
   - **Commit Message 关键字禁令**：提交标题末尾统一使用 `(#<id>)`（如 `fix(qfactor): ... (#33)`）或在正文中写 `Refs #<id>`；**绝对禁止**在 Commit Message 或合并说明中使用 `Fixes #<id>`、`Closes #<id>`、`Resolves #<id>`，防止推送 `main` 时触发 GitHub 自动关单绕过 QA 验收。
2. **沙盒与架构红线**：
   - 本地复现与联调必须通过 [init-dev-home.sh](../../../scripts/init-dev-home.sh) 或独立临时目录隔离，严禁触碰 `~/.config/qsuite/prod.toml` 与生产数据库。
   - 严格遵守 [AGENTS.md](../../../AGENTS.md) 架构约束：价格/资金/复权因子零二进制浮点（`f32`/`f64`）、`qworker` 纯无状态零 SQLite/外网凭证依赖、`qsuited` 单 `SqlitePool` 跨表原子 `write_tx`、生产 Schema 无损迁移。
3. **Gemini 与 Codex 分工**：
   - 根因审阅、边界推演以及写回 GitHub Issue 的面向人阅读的修复说明，**必须由 Gemini 亲自撰写**（禁止让 Codex 代笔生成工单评论或设计文档）。
   - 较大规模代码修改、跨 crate 重构与全量自测（`fmt` / `clippy` / `nextest`）委派 `codex exec` 执行，并按任务难度动态选择 `model_reasoning_effort`（常规修复用 `"medium"`；异步并发状态机、锁顺序与取消安全、严格 `bit-exact` 核算修复升至 `"high"`）。

---

## 1. 标准处理闭环

### 步骤 1：拉取优先队列并原子锁单
```bash
scripts/gh-issue-flow.sh queue --role rd
```
- **优先级顺序**：优先处理 `status:reopened`（QA 打回单，务必仔细阅读底部最新一条 `verify-fail` 实测反馈），其次按编号或业务紧急度处理 `status:ready-for-rd`。
- **原子认领（防多 RD 会话撞单）**：
  ```bash
  scripts/gh-issue-flow.sh claim <id>
  ```
  若返回该单已处于 `status:in-progress` 或 `status:ready-for-qa`，立即换下一单，禁止在未人工确认时用 `--force` 抢锁。若中途放弃或会话中断无法完成修复，执行 `scripts/gh-issue-flow.sh release <id>` 释放回队列。

### 步骤 2：对齐基线与先红复现（Red）
1. 确保当前开发 `git worktree` 基于最新 `origin/main`（`git fetch origin main && git rebase origin/main` 或从 `origin/main` 检出干净工作分支）。
2. 阅读 Issue 正文、全部评论及关联的 `docs/design/*.md` 章节：
   - **规范冲突熔断**：若发现 Issue 预期与既有 `docs/design/*.md` 或架构原则存在实质矛盾、需要产品/架构取舍，**严禁静默妥协或自行拍板魔改**，立即通过 `scripts/gh-issue-flow.sh needs-human <id> --body "..."` 写明冲突点与备选权衡方案挂起等待人工裁决。
3. 先通过新增单元/集成测试或隔离沙盒命令稳定复现原问题，确认根因（Root Cause），禁止凭猜测盲改。

### 步骤 3：同族排查与彻底修复（Green）
- **同族横向收敛**：定位根因后，主动检索全仓对称入口是否存在同类漏判。例如：
  - 修了 CLI 入口参数/阶段校验 → 同步核查 `qsuited` HTTP API 与后台异步任务入口；
  - 修了单因子评测归档边界 → 同步核查 LightGBM 组合模型与 `qbacktest` 回测归档；
  - 修了某一子表校验或缓存恢复 → 同步核查同一快照/任务体系下的其余同构类型。
- **沉淀离线回归测试**：将原单复现场景与关键边界固化为离线可重复执行的自动化测试（不依赖外部实时网络）。

### 步骤 4：全量质量门禁
提交前必须全部零警告通过：
```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo nextest run
```
- 若修改涉及文档测试或未覆盖的 doctest，补充运行 `cargo test --doc`；
- 若修改涉及 `web/` 前端代码或接口契约，同步在 `web/` 下完成类型检查、单元测试与生产构建（`npm --prefix web run build`）校验。

### 步骤 5：合入推送与移交 QA
1. **分支交付策略**：
   - 边界清晰、改动收敛的常规 Bug 修复：在本地拉取最新 `origin/main` 确认无冲突且测试全绿后，直接提交并推送至 `origin/main`（Commit 标题格式：`fix(<scope>): <concise summary> (#<id>)`）。
   - 跨度大或涉及重大 Schema / 协议演进的需求：推送独立主题分支并创建 PR（PR 正文同样使用 `Refs #<id>` 而非 `Closes #<id>`），在提测评论中附上分支与 PR 链接。
2. **原子切换至 `status:ready-for-qa`**：
   由 Gemini 撰写简洁直白的根因与验证摘要，调用脚本一次性写入带提交指纹的评论并更新标签：
   ```bash
   scripts/gh-issue-flow.sh ready-for-qa <id> --commit "$(git rev-parse --short HEAD)" --body-file - <<'EOF'
   已复现并修复（提交 `<short_sha>`，已合入 `main`）。

   **根因**：<1~2 句直指代码机制层面的真实成因>

   **修复与验证**：<说明核心改动点、顺手收敛的同族入口，以及新增的离线回归测试名称/范围>
   EOF
   ```
