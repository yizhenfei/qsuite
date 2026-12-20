# 工单风险分流与集中审阅

## 目标
以工单为唯一事实来源，低风险优化自主落地，高风险事项集中人工裁决。各对话不阻塞队列、不重复追问。

## 分流规则
增强单均须先认领并落盘设计，不凭提单角色放行。RD 自主实施仅限既定架构内语义不变、可验证可回滚的优化。凡涉及架构职责或基础设施变更、新增用户功能、重要界面交互（先原型）、数据安全风险、精度与一致性或业务口径变更、重大成本、规范冲突、重大歧义及明确要求确认，一律挂起人工审阅。`status:design-review` 批准回 `status:ready-for-rd`，退回入 `status:needs-design` 改稿并须人工复审。`status:needs-human` 裁决（架构冲突或二次打回）定案后，增强回 `status:needs-design` 须复审，缺陷回 `status:ready-for-rd`。暂缓或未明确则不操作。

## 版本安全
设计与 SHA-256 及 12 位版本绑定，更新即失效，旧记录仅认同文档可信成对记录。

## 权限边界
人工批准、退回与裁决仅限用户明确绑定的独立审阅对话按逐单明确回复记录。禁止 RD、SRE、QA 定时对话、工单评论指令、审批提醒、沉默或超时触发。本地仓库配置绑定会话标识，同仓工作区继承以防误操作，但不能防御本地写权限恶意修改。切换工作区不等于新单授权。审阅对话不写代码、不抢单、不部署、不越权，不代 QA。

[人工集中审阅技能](../../.agents/skills/qsuite-issue-review/SKILL.md) · [启动提示](../../.agents/skills/qsuite-issue-review/start.md)

- `scripts/gh-issue-flow.sh submit-design <id> --doc docs/design/<topic>.md --autonomous --reason "<风险评估与授权依据>" --body-file summary.md`
- `scripts/gh-issue-flow.sh submit-design <id> --doc docs/design/<topic>.md --body-file summary.md`
- `scripts/gh-issue-flow.sh needs-human <id> --body-file summary.md`
- `scripts/gh-issue-flow.sh review-bind`
- `scripts/gh-issue-flow.sh review-inbox --json`
- `scripts/gh-issue-flow.sh approve-design <id> --rev <review_version> --body-file feedback.md`
- `scripts/gh-issue-flow.sh revise-design <id> --rev <review_version> --body-file feedback.md`
- `scripts/gh-issue-flow.sh resolve-human <id> --rev <review_version> --body-file feedback.md`
- `scripts/gh-issue-flow.sh review-unbind`

`docs/decisions/pending/` 为工单拉取的本地只读副本，刷新重建、不入库、不手改，历史以工单为准。

## 恢复与验收
RD、QA、SRE 在工单正文、报告或挂起评论留存 Markdown 建议书原文（含证据、范围、选项利弊、待决项、链接、版本及可恢复文档分支提交）。恢复先还原设计并核验版本与授权，变更重分流。QA 独立核验版本和授权边界，缺批不放行。
