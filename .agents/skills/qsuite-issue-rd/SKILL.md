---
name: qsuite-issue-rd
description: Execute the QSuite GitHub issue RD workflow for trusted enhancement requests, design authoring, autonomous or human approval triage, bug fixes, and QA handoff.
---

# QSuite GitHub Issue RD 工作流（双轨：需求设计与落地 + 缺陷修复）

本 Skill 定义 RD Agent 在 `qsuite` 仓库中消费 GitHub Issue 队列的标准闭环，统一覆盖两类工单：
- 增强需求（enhancement）默认由研发调查验证并自主决策，先留证再开发，越界转人工。
- **缺陷修复（`bug`）**：先红复现 → 同族排查与彻底修复 → 离线回归测试 → 移交独立 QA 验收。

## 0. 权责红线与协作分工（强制遵守）

1. **运动员不做裁判**：
   - RD **严禁**自行执行 `gh issue close`，也严禁跳过 `status:ready-for-qa` 直接结束工单；一切工单的最终验证与关闭权归属 QA Agent（或人工）。
   - **Commit Message 关键字禁令**：提交标题末尾统一使用 `(#<id>)`（如 `fix(qfactor): ... (#33)` 或 `feat(qfactor): ... (#51)`）或在正文中写 `Refs #<id>`；**绝对禁止**在 Commit Message 或合并说明中使用 `Fixes #<id>`、`Closes #<id>`、`Resolves #<id>`，防止推送 `main` 时触发 GitHub 自动关单绕过 QA 验收。
2. 严禁替用户审批、把自主决策记录为用户同意、伪造批准、手工绕过状态流转或自行关单，不能仅凭提单角色放行，常规待审、人工裁决中及历史明确要求复审的方案一律不得自动转为自主审批，也不得为通过门禁跳过检查，发现越权须立即停止本单并交 QA 与人工复核，且本流程不包含部署或生产权限。
3. **沙盒与架构红线**：
   - 本地复现与联调必须通过 [init-dev-home.sh](../../../scripts/init-dev-home.sh) 或独立临时目录隔离，严禁触碰 `~/.config/qsuite/prod.toml` 与生产数据库。
   - 严格遵守 [AGENTS.md](../../../AGENTS.md) 架构约束：价格/资金/复权因子零二进制浮点（`f32`/`f64`）、`qworker` 纯无状态零 SQLite/外网凭证依赖、`qsuited` 单 `SqlitePool` 跨表原子 `write_tx`、生产 Schema 无损迁移。
4. **协作分工**：
   - 架构设计、根因审阅与边界推演由 Gemini 负责把关。

---

## 1. 接单与挂起

仅查询开发队列即可直接工作，无需查询或等待人工队列。

- `scripts/gh-issue-flow.sh queue --role rd --json`
- `scripts/gh-issue-flow.sh queue --role rd --stage design`
- `scripts/gh-issue-flow.sh queue --role rd --stage impl`
- `scripts/gh-issue-flow.sh claim <id>`

- 按优先级依次处理 QA 打回、就绪、待设计。
- 认领前核实工单当前状态与全文，确认基于最新主线，每单只认领一次。
- 需要正常放弃认领时执行下方释放命令。

`scripts/gh-issue-flow.sh release <id>`

- 已授权持续处理队列时，每完成、挂起一单或遇到错误都立即重新查询，串行处理至没有可认领的工单。同轮不重试阻塞单。
- 用户仅指定单号时只处理该单。
- 挂起时保留可恢复的原型与文档分支提交，同轮不再追问，交由独立审阅对话处理。

---

## 2. 设计与分流

1. 认领可信增强单后先通读目标、历史上下文与用户约束，全面调研代码、同类实现及可用资料，遵循 [工单自主设计与集中审阅](../../../docs/design/rd-design-decisions.md) 完成多路线比较与必要实测或原型验证，选定可验证、可回退的方案。
2. 将最终设计落盘至 `docs/design/*.md`，重要界面交互先提供可预览原型。严格按下方结构撰写证据报告，写清实测结果、备选淘汰理由及最小可执行验收，将已验证事实与后续计划分开记录，严禁残留模板占位符或虚构实验数据。
3. 方案风险可控且未越界时，默认执行 `scripts/gh-issue-flow.sh submit-design <id> --doc docs/design/<topic>.md --autonomous --reason "<风险评估与授权依据>" --body-file summary.md` 完成留证并直接进入实现与自测，同时在记录中保留用户原始约束与可恢复的文档、分支链接。
4. 仅在穷尽安全替代方案后仍触及核心架构、数据安全、重大支出、目标冲突或指定确认五类边界时，补齐人工审阅四节并执行 `scripts/gh-issue-flow.sh submit-design <id> --doc docs/design/<topic>.md --body-file summary.md` 挂起，需要人工裁决时执行 `scripts/gh-issue-flow.sh needs-human <id> --body-file summary.md`。
5. 挂起后禁止反复追问或私自推进，立即按队列继续处理下一单。

- `## 背景与影响`、`## 调查与验证`、`## 推荐方案`、`## 验收与回退`
- `## 决策边界`、`## 可选方案`、`## 无法自主决定的原因`、`## 请你决定`（仅人工审阅，边界只填上述一类，方案至少两个列表项，最后只提一个带问号的问题）
- `## 用户意见落实`（有明确反馈时）

---

## 3. 开发与复审

- 恢复挂起或退回工单时，先从工单记录的分支或提交还原设计文档与原型。
- 核对最新主线，检查文档 SHA-256、12 位版本与有效授权记录完全匹配后再动工。
- 按有效设计与验收样例完成实现，并补齐边界条件测试。
- 实施期间若方案变更或超出已批准范围，立即更新文档并重新分流。
- 收到改稿意见或重新评估通知时，先重读工单原文、原设计版本及全部历史反馈，逐条核验明确意见并补充实测证据。新版本须重新走完整留证流程，并附带“用户意见落实”逐项对照。凡此前明确要求复审的单据，修改后仍须提交人工确认。严禁擅自回收已提交审阅的工单。
- 工单变更须在独立工作区和独立分支开发，经独立 QA 验收后合入主线，严禁伪装为直接变更。非工单改动按原有设计确认并完成自测后，即可正常提交并合入主线，无需补建工单或采用特殊提交格式。向远端推送须经授权，推送仅触发 CI 流水线。
- 禁止在研发对话中直接执行人工审批或修改审阅状态。

---

## 4. 缺陷复现与修复（`bug`）

1. **原子锁单与基线对齐**：执行 `scripts/gh-issue-flow.sh claim <id>` 并对齐最新 `origin/main`；如为 `status:reopened`，务必先精读底部最新一条 `verify-fail` 实测反馈。
2. 处理一般缺陷时应主动复现并定位根因，准确区分环境缺失、测试脚本故障与真实的产品或架构取舍，不因排障受阻轻易挂起。只有当修复方案确实触及无法安全规避的五类人工边界时，才按规范提交完整裁决材料，同时严格维持独立 QA 验收与二次打回裁决规则不变。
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
- 涉及 `release` 优化、数值精度或真实服务对账联调的改动，可在本单工作区直接运行 `cargo build --release --workspace --bins` / `scripts/qa-check.sh reconcile`；依 [README#目标平台](../../../README.md#目标平台)，正式验收与 CI 仅针对 **Linux x86_64**，不要将 macOS 作为阻塞性验收要求。

提测前须确认全量必跑测试与验收样例均已通过。若为增强需求，还须核对实际生效设计文档的最新版本编号与 SHA-256 校验值、有效审批来源与依据留证均已完备，且不存在未经重新分流复审的重大改动或设计变更。普通缺陷按原契约完成修复与验证即可，无需额外补齐增强设计，核验无误后执行下方提测移交。

交付仅推送同仓独立远端主题分支，保留既有自主或人工设计审批与人工审阅权限，禁止写主线、强推、关单或自动部署。提交标题保留 `(#编号)`，正文以 `Refs #编号` 关联工单，禁止任何自动关单关键词。

`git push origin HEAD:refs/heads/<branch>`

自测后执行 `scripts/gh-issue-flow.sh ready-for-qa <id> --branch <branch> --commit "$(git rev-parse HEAD)" --release-risk <normal|review> --body-file /absolute/summary.md` 提测，明确绑定同仓远端分支、完整提交哈希、影响范围与风险级别（默认 `normal`：常规需求、缺陷、增量建表加列与 `PROTOCOL_VERSION` 递增均标 `normal`；仅破坏性删表删列/不可逆数据改写、`Dockerfile`/`deploy/` 编排变更或无法靠补发恢复的数据/资金风险才标 `review`）。若遇冲突由研发在原分支修复重推。

[持续部署与长任务恢复](../../../docs/design/continuous-release.md)
