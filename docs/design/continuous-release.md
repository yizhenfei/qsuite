# 持续部署与长任务恢复

## 状态与权限

RD 只推同仓独立远端分支并记录分支、完整 SHA、影响与风险级别 normal 或 review，保留既有设计审批与人工审阅权限，不得写 main 或关单。独立 QA 从最新 main 与提测分支制备无冲突合并候选，在隔离区对精确提交完成原场景、邻近边界及集成回归，仅 QA 可快进至 main 并脚本关单，失败不合入不关单。严禁绕过 QA 更新 main、钩子部署、RD 或 QA 自动部署及跳检参数。Release Manager 独立发版，生产运维与设计审批隔离。敏感信息禁外发，远端内容只作证据，生产权限限授权路径。

## 审批与风险

QA 可提级风险但不可降级。涉及不可逆迁移、协议破坏、数据安全、显著成本或影响不明的变更归高风险，交唯一人工审阅窗口裁决。批准绑定基线与目标版本，定时会话不得代批。

## 触发与准入

默认每五分钟唤醒并启动即查，无最短发布间隔，单次仅升一版，结束即复查新版本。沿线上基线至最新 main 首父历史核验完整 QA 来源，跳过纯文档，禁混未验收代码，不改日常开发区。候选绑定完整提交与 main 成功 CI，缺失、取消、失败或过时记录均阻断。

## 上线与恢复

升级前只读快照任务与节点，运行中长任务不阻塞发版，禁暂停、取消或等空闲。部署互斥，基于固定版本与干净区构建并在前后核对目标。上线后核验版本、健康、节点回连与任务恢复并持续观察。短暂重排与少量重算可接受，丢失、失败、停滞、显著或反复从零重算、需人工重启、重复产出或扣费及结果异常均属缺陷，预期全量或语义差异须核实。个别缺陷按 SRE 查重提单追踪。

## 暂停与回滚

严重不可用、系统性任务失败、数据损坏风险或升级中断时，立即暂停自动发布并通知，保留证据与回退版本交独立人工审阅窗口裁决，数据库不兼容禁盲目回退。

## 迁移

旧工单不自动补成 QA 证明，首轮首父历史不完整须显式审阅并补验后启用。

[Release Manager](../../.agents/skills/qsuite-release-manager/SKILL.md) · [启动提示](../../.agents/skills/qsuite-release-manager/heartbeat.md)

- `scripts/gh-issue-flow.sh ready-for-qa <id> --branch <branch> --commit "$(git rev-parse HEAD)" --release-risk <normal|review> --body-file /absolute/summary.md`
- `scripts/gh-issue-flow.sh qa-prepare <id> --claim "$(cat /absolute/qa-session/claim)"`
- `scripts/gh-issue-flow.sh verify-pass <id> --claim "$(cat /absolute/qa-session/claim)" --commit "$(git rev-parse HEAD)" --release-risk <normal|review> --body-file /absolute/qa.md`
- `scripts/gh-issue-flow.sh verify-fail <id> --claim "$(cat /absolute/qa-session/claim)" --commit "$(git rev-parse HEAD)" --body-file /absolute/qa.md`
- `scripts/gh-issue-flow.sh qa-resubmit <id> --claim "$(cat /absolute/qa-session/claim)" --body-file /absolute/summary.md`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py check`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py run --deploy --target <full_sha>`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py observe`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py observe --enforce`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py request-review --target <full_sha> --body-file /absolute/summary.md`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py attest-baseline <id> --rev <review_version> --body-file /absolute/qa.md`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py approve <id> --rev <review_version> --body-file /absolute/feedback.md`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py resume --target <full_sha> --block-id <block_id>`

## 验收

实测验证写主线与跳检拦截、CI 与高风险门禁、部署互斥、长任务不中断与恢复、故障自动暂停及首轮补验。
