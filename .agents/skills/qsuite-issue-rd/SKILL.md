---
name: qsuite-issue-rd
description: >-
  Dual-track RD workflow for QSuite driven by GitHub Issues: handle enhancement
  requests (status:needs-design -> write docs/design/*.md and submit-design ->
  pause for user confirmation -> approve-design -> implement & test) and fix
  bugs (status:reopened, status:ready-for-rd) in isolated git worktrees with
  offline tests, full cargo/web quality gates, and hand off to
  status:ready-for-qa without prematurely closing issues. Use whenever asked to
  act as RD, design or implement feature Issues, fix bug Issues in QSuite, or
  process the RD issue queue.
---

# QSuite GitHub Issue RD 工作流（双轨：需求设计与落地 + 缺陷修复）

本 Skill 定义 RD Agent 在 `qsuite` 仓库中消费 GitHub Issue 队列的标准闭环，统一覆盖两类工单：
- **能力/演进需求（`enhancement`）**：读取需求 → 落盘设计文档 → 同步方案并**停等用户确认** → 确认后开发落地 → 移交独立 QA 验收；
- **缺陷修复（`bug`）**：先红复现 → 同族排查与彻底修复 → 离线回归测试 → 移交独立 QA 验收。

## 0. 权责红线与协作分工（强制遵守）

1. **运动员不做裁判**：
   - RD **严禁**自行执行 `gh issue close`，也严禁跳过 `status:ready-for-qa` 直接结束工单；一切工单的最终验证与关闭权归属 QA Agent（或人工）。
   - **Commit Message 关键字禁令**：提交标题末尾统一使用 `(#<id>)`（如 `fix(qfactor): ... (#33)` 或 `feat(qfactor): ... (#51)`）或在正文中写 `Refs #<id>`；**绝对禁止**在 Commit Message 或合并说明中使用 `Fixes #<id>`、`Closes #<id>`、`Resolves #<id>`，防止推送 `main` 时触发 GitHub 自动关单绕过 QA 验收。
2. **需求先落盘设计文档、当场停等确认、严禁抢跑编码**：
   - 凡 `enhancement` 需求单（无论改动大小），在编写业务实现代码前，**一律先在 `docs/design/` 落盘设计文档**（新能力新建 `docs/design/<topic>.md`，增量扩展更新既有 `docs/design/<module>.md`；涉及 Web UI 同步先提供可预览交互原型）。
   - 通过 `scripts/gh-issue-flow.sh submit-design <id> --doc docs/design/<file>.md --body-file -` 将方案摘要写入 Issue 并切换为 `status:design-review`。
   - **始终当场停等确认**：无论用户点名某单还是要求跑队列，一旦产出设计方案并切至 `status:design-review`，**必须立即停在当前对话等待用户明确确认**，严禁未经确认直接编码，也严禁跳过确认继续认领下一单。
   - `scripts/gh-issue-flow.sh ready-for-qa` 对 `enhancement` 单强制校验存在有效的 `design-approved` 记录（新的 `design-proposal` 会使旧审批失效）。
3. **沙盒与架构红线**：
   - 本地复现与联调必须通过 [init-dev-home.sh](../../../scripts/init-dev-home.sh) 或独立临时目录隔离，严禁触碰 `~/.config/qsuite/prod.toml` 与生产数据库。
   - 严格遵守 [AGENTS.md](../../../AGENTS.md) 架构约束：价格/资金/复权因子零二进制浮点（`f32`/`f64`）、`qworker` 纯无状态零 SQLite/外网凭证依赖、`qsuited` 单 `SqlitePool` 跨表原子 `write_tx`、生产 Schema 无损迁移。
4. **文档撰写与协作分工**：
   - 架构设计、根因审阅、边界推演以及仓库内面向人阅读的文档（`docs/design/*.md`、`docs/guides/*.md`、`README.md` 与写回 GitHub Issue 的说明），**必须由 Gemini 亲自撰写**（遵循 [AGENTS.md](../../../AGENTS.md) 及当前全局协作规则）。

---

## 1. 拉取队列与轨道路由

```bash
scripts/gh-issue-flow.sh queue --role rd                 # 全部 RD 队列（按 P0→P2 排序）
scripts/gh-issue-flow.sh queue --role rd --stage design  # 仅看 status:needs-design 需求单
scripts/gh-issue-flow.sh queue --role rd --stage impl    # 仅看可立即开发/修复的工单
scripts/gh-issue-flow.sh queue --role review             # 查看待人工确认（status:design-review / status:needs-human）
gh issue view <id> --comments                            # 精读目标工单全文与评论
```

- **默认优先级**：`status:reopened`（P0）→ `status:ready-for-rd`（P1）→ `status:needs-design`（P2）。
- **轨道路由表**：

| 工单特征 | 对应轨道 |
| --- | --- |
| `enhancement` 且尚无有效 `design-approved`（如 `status:needs-design`） | **轨道一：需求方案设计与确认** |
| `status:design-review` 已在当前对话获用户明确确认，或带有效 `design-approved` 的 `status:ready-for-rd` | **轨道二：已确认需求开发落地** |
| `bug`（`status:reopened` / `status:ready-for-rd`） | **轨道三：缺陷复现与修复** |

- **原子认领与释放（防多 RD 会话撞单）**：
  - 认领前先执行 `scripts/gh-issue-flow.sh claim <id>`。若返回该单已处于 `status:in-progress`、`status:design-review`、`status:ready-for-qa` 或 `status:needs-human`，立即换下一单，禁止未经人工确认使用 `--force` 抢锁。
  - 若中途放弃或会话中断，`scripts/gh-issue-flow.sh release <id>` 会智能退回（有 QA 打回记录 → `status:reopened`；未批准的 `enhancement` → `status:needs-design`；其余 → `status:ready-for-rd`）。

---

## 2. 轨道一：需求方案设计与确认（`enhancement` + `status:needs-design`）

1. **原子锁单**：执行 `scripts/gh-issue-flow.sh claim <id>`。
2. **对齐基线并精读需求与姊妹设计**：
   - 确保当前开发 `git worktree` 基于最新 `origin/main`（`git fetch origin main && git rebase origin/main` 或从 `origin/main` 检出干净分支）。
   - 通读 Issue 正文（动机与业务场景、期望规格与边界条件、最小验收样例、来源与环境快照）及全部评论。
   - 盘点同仓姊妹设计（`docs/design/*.md`、`AGENTS.md`）与既有实现，确保领域抽象、存储协议、CLI/API 风格一致。
   - **规范冲突熔断**：若需求与 `AGENTS.md` 架构红线或既有 `docs/design/*.md` 存在实质矛盾且需取舍，立即通过 `scripts/gh-issue-flow.sh needs-human <id> --body "..."` 写明冲突点与备选方案挂起等待人工裁决。
3. **落盘设计文档（`docs/design/<file>.md`）**：
   - 无论需求大小，均须在 `docs/design/` 新建或更新对应文档，内容保持系统性与可落地性，至少包含：
     1. **背景与目标**：明确与既有设计保持一致的部分、因本质差异需区分的部分，以及真正待拍板的决策点；
     2. **关键架构取舍（Design Rationale）**：说明为何选择当前结构/算法/事务边界，而非替代方案；
     3. **接口与数据契约**：分层架构图、状态机、CLI/HTTP 签名、完整逻辑 DDL（如涉存储）或物理量纲与 Shape 语义（如涉因子 DSL）；
     4. **边界与不变量**：缺失值、停牌、预热期、Point-in-Time 防未来函数、权限角色矩阵、无损迁移策略；
     5. **改动范围与验证计划**：涉及的 crate/bin/web 文件列表，以及如何将 Issue 的「最小验收样例」固化为离线自动化测试。
   - 涉及 **Web UI / 前端界面** 时，除文档外同时提供可预览的交互原型供用户确认视觉与交互。
4. **同步方案摘要并切至 `status:design-review`**：
   ```bash
   scripts/gh-issue-flow.sh submit-design <id> --doc docs/design/<file>.md --body-file - <<'EOF'
   已完成方案设计并落盘至 `docs/design/<file>.md`。

   **核心方案**：<2~4 句概述架构、接口与数据口径>

   **关键取舍**：<列出 1~3 个重要权衡及理由>

   **改动范围与验收**：<列出涉及模块及最小验收样例对应的测试策略>
   EOF
   ```
5. **停等用户确认**：在当前对话中简洁汇报核心方案、链接到设计文档（与交互原型，如有），并显式指出待拍板点，随后**立即暂停等待用户明确确认**。若用户提出修改意见，迭代更新 `docs/design/<file>.md` 并重新执行 `submit-design` 后再次停等确认。

---

## 3. 轨道二：已确认需求开发落地（`enhancement` + 用户已确认）

1. **记录确认并锁定开发态**：
   - 若刚在当前对话获用户明确确认（`status:design-review`），执行：
     ```bash
     scripts/gh-issue-flow.sh approve-design <id> --claim --body "用户已在对话中确认设计方案，进入开发落地。"
     ```
   - 若单据已带有效 `design-approved` 且处于 `status:ready-for-rd`，执行 `scripts/gh-issue-flow.sh claim <id>`。
2. **分支策略**：
   - 边界清晰的小型增强可直接基于最新 `origin/main` 落地；
   - 跨模块、周期较长或涉及 Schema/协议演进的需求，使用独立主题分支与 `git worktree` 开发。
3. **严格按方案编码与横向收敛**：
   - 依据已确认的 `docs/design/<file>.md` 完成实现，并按需同步 `docs/guides/` 或 `README.md`。
   - **重大变更回炉**：若开发过程中发现原方案存在遗漏、性能瓶颈或须调整对外契约/Schema，**严禁私自魔改绕过**，立即暂停编码，回到轨道一更新设计文档、重新 `submit-design`（该操作会自动撤销旧审批）并停等用户重新确认。
   - **同族横向收敛**：检查并同步更新对称入口（CLI / HTTP API / 后台任务 / Web 页面 / 文档说明）。
4. **沉淀最小验收样例与边界测试**：将 Issue 中的「最小验收样例」及设计文档声明的关键边界条件固化为离线可重复执行的自动化测试（不依赖外部实时网络）。

---

## 4. 轨道三：缺陷复现与修复（`bug`）

1. **原子锁单与基线对齐**：执行 `scripts/gh-issue-flow.sh claim <id>` 并对齐最新 `origin/main`；如为 `status:reopened`，务必先精读底部最新一条 `verify-fail` 实测反馈。
2. **规范冲突熔断**：阅读 Issue 正文、全部评论及关联的 `docs/design/*.md`。若预期与既有规范或架构原则存在实质矛盾，立即通过 `scripts/gh-issue-flow.sh needs-human <id> --body "..."` 挂起等待人工裁决。
3. **先红复现（Red）**：先通过新增单元/集成测试或隔离沙盒命令稳定复现原问题并确认根因，禁止凭猜测盲改。
   - 若缺陷由外部研究仓库通过 `qsuite-research` 提报（附远程 `qsuite` CLI 命令与环境快照），须先将其转化为本机隔离沙盒（`scripts/init-dev-home.sh`）或离线测试稳定复现。
4. **同族排查与彻底修复（Green）**：
   - 修了 CLI 入口参数/阶段校验 → 同步核查 `qsuited` HTTP API 与后台异步任务入口；
   - 修了单因子评测归档边界 → 同步核查 LightGBM 组合模型与回测归档；
   - 修了某一子表校验或缓存恢复 → 同步核查同一快照/任务体系下的其余同构类型。
5. **沉淀离线回归测试**：将原单复现场景与关键边界固化为离线可重复执行的自动化测试。

---

## 5. 公共收尾：全量质量门禁与移交 QA

### 步骤 1：全量质量门禁
提交前必须全部零警告通过（也可按范围调用 `scripts/qa-check.sh`）：
```bash
cargo fmt --check
scripts/qa-check.sh guards
cargo clippy --all-targets -- -D warnings
cargo nextest run
```
- 若修改涉及文档测试或未覆盖的 doctest，补充运行 `cargo test --doc`；
- 若修改涉及 `web/` 前端代码或接口契约，同步运行 `scripts/qa-check.sh web`；
- 若修改涉及 `tools/jq_reconcile/`，同步运行 `scripts/qa-check.sh reconcile`。

### 步骤 2：合入推送与移交 QA
1. **分支交付策略**：
   - 边界清晰、改动收敛的常规修复或小型增强：确认与最新 `origin/main` 无冲突且门禁全绿后，提交并推送至 `origin/main`（Commit 标题格式：`fix(<scope>): <summary> (#<id>)` 或 `feat(<scope>): <summary> (#<id>)`）。
   - 跨度大或涉及重大 Schema/协议演进的需求：推送独立主题分支并创建 PR（PR 正文同样使用 `Refs #<id>` 而非 `Closes #<id>`），在提测评论中附上分支与 PR 链接。
2. **原子切换至 `status:ready-for-qa`**：
   由 Gemini 撰写简洁直白的摘要，调用脚本写入带提交指纹的评论并更新标签（脚本对 `enhancement` 会自动校验 `design-approved` 标记）：
   ```bash
   scripts/gh-issue-flow.sh ready-for-qa <id> --commit "$(git rev-parse --short HEAD)" --body-file - <<'EOF'
   已完成并合入 `main`（提交 `<short_sha>`）。

   **背景 / 根因**：<Bug 写 1~2 句真实成因；需求写关联设计文档 `docs/design/<file>.md`>

   **实现与验证**：<核心改动点、顺手收敛的同族入口，以及新增/覆盖最小验收样例的离线测试名称与范围>
   EOF
   ```
