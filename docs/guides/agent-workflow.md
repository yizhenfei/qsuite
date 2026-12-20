# QSuite 角色协作指南

## 启动角色

请在项目内为每个角色开启独立对话。粘贴完整提示前先核对权限边界，仓库文件本身不授予任何权限。

| 角色 | 启动提示 | 频率 | 权限范围 | 执行规则 |
| --- | --- | --- | --- | --- |
| RD、RD 2 | [启动 RD](../../.agents/skills/qsuite-issue-rd/heartbeat.md) | 每 5 分钟 | 各自串行领单，独立分支提测 | [$qsuite-issue-rd](../../.agents/skills/qsuite-issue-rd/SKILL.md) |
| QA | [启动 QA](../../.agents/skills/qsuite-issue-qa/heartbeat.md) | 每 5 分钟 | 独立验收，通过后合入主线并关单 | [$qsuite-issue-qa](../../.agents/skills/qsuite-issue-qa/SKILL.md) |
| SRE | [启动 SRE](../../.agents/skills/qsuite-issue-sre/heartbeat.md) | 每 5 分钟 | 只读巡检生产，查重提单和补充证据 | [$qsuite-issue-sre](../../.agents/skills/qsuite-issue-sre/SKILL.md) |
| Review | [启动 Review](../../.agents/skills/qsuite-issue-review/start.md) | 按需 | 唯一审阅窗口，按明确决定落账 | [$qsuite-issue-review](../../.agents/skills/qsuite-issue-review/SKILL.md) |
| Release Manager | [启动 Release Manager](../../.agents/skills/qsuite-release-manager/heartbeat.md) | 每 5 分钟 | 常规自动发版，高风险须人工审批 | [$qsuite-release-manager](../../.agents/skills/qsuite-release-manager/SKILL.md) |

DevBox 默认运行两个 RD、一个 QA、一个 SRE 和一个 Release Manager。两个 RD 共用同一模板和队列，按工单互斥认领。Review 使用独立的人工审阅对话。安装和迁移见 [DevBox 搭建](devbox-setup.md)，启停、升级和排障见 [DevBox 运维](devbox-operations.md)。

定时模板第一段只用于设置调度，第二段作为每轮执行指令。Review 默认按需使用，在已绑定的审阅对话里可另启 [Review 只读提醒（每 5 分钟）](../../.agents/skills/qsuite-issue-review/heartbeat.md)，提醒本身不具备审批权。

## 工作如何交接

- 工单流转以 GitHub Issue 为状态来源，SRE 查重后提单，RD 在主题分支开发完成后交由 QA 验收，验收通过才合入 `main` 并关单，失败则退回修改。
- 工单流转遵循自主优先与集中审阅原则，具体边界与留证格式以 [工单自主设计与集中审阅](../design/rd-design-decisions.md) 为准。研发在调研实测后默认自主留证实施，仅当无法规避核心架构、数据安全、重大支出、目标冲突或指定确认五类边界时，才交由唯一审阅通道提请人工裁决，交接过程保留完整分支与上下文。
- 需要人工决策的事项转入独立审阅窗口，其余工单继续推进。明确反馈可写成“批准 #901 的审阅版本 `a1b2c3d4e5f6` 发布”。
- 用户直接开发的改动无需补单，发布经理核验主线四项 `push` CI 全绿与防绕过校验后即可自动发版（`verify` 仅按需手动执行）；首次严重故障即时告警并允许新修复版自愈，仅破坏性删表删列、`Dockerfile`/`deploy/` 变更、显式 `review` 单和连续两次严重故障触发的硬暂停须获人工批准。

## 如何迭代

- [AGENTS.md](../../AGENTS.md) 管理全局规范，各角色的 `SKILL.md` 规定流程、脚本及判断标准，启动提示定义执行频率与授权范围。
- 更新规则时先同步任务所在工作区，每轮按最新文件执行。
- 已保存任务不会自动替换提示，调整时请直接更新原任务并避免重复创建，移除旧指令中与 Skill 冲突的步骤，核对启停状态与频率。扩大权限须重新明确授权。
- 提示内容中请避免保存凭据、本机路径或会话标识。
