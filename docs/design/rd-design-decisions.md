# 工单自主设计与集中审阅

## 自主决策原则

已授权的可信增强单由 RD 默认自主决策。开始前先理解目标并追溯用户反馈，调研代码、同类方案和可用资料，比较可行路线，必要时开展隔离实验或制作原型，明确推荐方案及验收回退办法。

只要方案可行、符合目标、可验证、可回退且风险可控，RD 即可保存设计、完成留证并继续实现。判断必须建立在实测与查证之上，不凭主观信心推进。

新增功能、命令行、界面、统计参数、第三方依赖或较大工程规模均不构成挂起理由。涉及重要界面交互时应先输出原型验证。普通缺陷应主动复现排查，环境缺失或测试故障由 RD 自行定位处理，严禁伪造证据或跳过质量门禁。

## 人工审阅边界

仅当问题无法通过安全替代方案规避，且落入以下五类边界之一时，才提交人工审阅。

- 核心架构。涉及改变项目既定的核心架构原则。
- 数据安全。存在不可逆数据损失、权限越界或重大安全合规风险。
- 重大支出。产生未经授权的重大实际资源或资金支出。
- 目标冲突。存在技术实验无法裁决的业务价值取舍。
- 指定确认。用户已明确要求在实施前必须经本人确认。

RD 可通过局部压测和原型比选确定新缓存策略与参数配置，确认可回退后直接推进。触及业务或风险底线则需人工拍板，比如需要采购高额云服务且找不到满足目标的低成本方案。

## 证据报告结构

自主留证报告必须包含四个独立二级标题，分别为“背景与影响”“调查与验证”“推荐方案”“验收与回退”。“调查与验证”须写明实际查过与测过的结果，将已知事实与待办计划分开书写。“推荐方案”须交代淘汰备选的理由。“验收与回退”须提供最小可执行验收方式与清晰回退路径。

提交人工审阅时，须额外补充四个独立二级标题。

- 决策边界。正文仅填写上述五类边界名称之一。
- 可选方案。列出至少两个独立的 Markdown 列表项，每项一个可行选项，写明各自实现方式、利弊与风险。
- 无法自主决定的原因。说明已尝试过的路径，以及安全替代方案为何不足。
- 请你决定。提出一个具体且可直接回答的问题，以问号结尾。

若工单包含人工修改意见，还须补充“用户意见落实”二级标题，逐项对照说明原意保留情况与验收证据。

## 校验、退回与复评

结构不全的报告由脚本直接拒绝挂起。充斥模板占位符或空洞套话的材料视为不合格，由审阅窗口按授权退回补充，审阅侧不替研发猜测或补全答案。定时提醒仅作只读播报。

已有待审单经明确授权后，可按准确版本重新评估并仅退回设计队列。复评须完整保留原方案、分支、用户意见和 QA 记录，该操作不视作批准。此前明确指定必须再次确认的工单，仍须提交本人确认。

发布审批、QA 两次打回裁决与设计审阅相互分离。单据挂起后禁止重复追问，RD 应立即转向其他工单。

- `reassess-design` 退还材料并重新评估，`revise-design` 退回改稿并要求人工复审。两者均回到 `status:needs-design`，原版本不能继续审批。
- `reassess-design <id> --rev <review_version> --migrate-legacy` 仅限明确授权的旧规则待审单迁移。新规则下的补证退回只由已绑定的审阅对话按授权操作，定时任务不得使用迁移入口。
- `queue --role rd --json` 和 `queue --role qa --json` 的 `review_feedback` 保留历史反馈，`reassessment` 标记待复评设计。RD 必须重读工单原文并核验分支，QA 独立逐条复查。

## 版本与权限

设计与 SHA-256 及 12 位版本绑定，更新即失效，旧记录仅认同文档可信成对记录。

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
- `scripts/gh-issue-flow.sh reassess-design <id> --rev <review_version> --body-file feedback.md`
- `scripts/gh-issue-flow.sh review-unbind`

`docs/decisions/pending/` 为工单拉取的本地只读副本，刷新重建、不入库、不手改，历史以工单为准。
