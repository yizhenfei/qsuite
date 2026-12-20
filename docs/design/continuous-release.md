# 持续部署与长任务恢复

## 开发与验收

研发变更分为工单与用户直接委托两条路径。

| 路径 | 开发与提交方式 | 验收与约束 |
| --- | --- | --- |
| 工单 | 在独立工作区开发，仅推同仓主题分支 | 须经 QA 对精确合并结果完成验收，核对完整提交哈希。风险等级可上调不可下调，验收失败不得合并且不得关闭工单，严禁伪装为直接变更。 |
| 用户直接委托 | 自测后按授权正常提交合并 | 无需补建工单，无需特殊提交格式，无需另请 QA 验收。 |

## 如何选择发布版本

巡检每 5 分钟执行一次，启动后立即检查，每次上线完成后立即再次检查。系统不设最短发布间隔，严禁使用 Git 钩子触发部署，同时禁止并发部署。

系统沿远端 `main` 的第一父提交链计算生产基线至候选版本的累计差异，纯文档改动免于发布。每个候选均须以完整 SHA 单独核对主线 `push` CI 最新运行记录，四项检查全部成功方可视为合格。

候选版本按从新到旧排序，优先选择首个可发布或可自动补充验证的提交。例如依次存在提交 A、B、C，当 B 属高风险变更时可先发布 A，但不能跳过 B 拼合发布 C。升级前须重新校验生产基线、发布互斥锁、准确目标版本与有效证据。首次采用发布工具的提交及此前未验收历史仅允许一次单独补充验证与审批，后续提交不得扩展该次批准。

## 自动验证和风险决策

系统严格校验工单的可信来源与合并树，来源伪造、记录失效或存在未解决的验收失败时立即阻断。

面对普通直接提交和普通合并，发布经理独立审查代码差异，评估接口契约、性能与测试充分性，并记录脱敏后的判断结论。验证在干净隔离工作区中执行脚本，按受影响目录自动选择 `rust`、`web`、`guards`、`reconcile` 套件，支持追加指定套件，并按需核查真实 CLI、API、数据库升级及任务恢复。

只读检查不执行构建。验证结果保存在本机 Git 公共目录，绑定生产基线、目标版本、CI 执行编号与重跑轮次，证据缺失或过期时必须重新验证。遇高风险、架构冲突、重大成本、不可逆迁移、协议破坏、数据风险或无法判断时，必须转交人工审阅。人工授权绑定精确版本，禁止覆盖失败记录或跳过检查。

## 升级与恢复

运行中的长任务不阻挡升级，升级过程也不主动取消或暂停业务任务。升级前后均记录健康状态、镜像、工作节点与长任务恢复快照，并在上线后持续巡检，切换期间短暂重排可接受。

巡检发现单项实证缺陷时，在授权范围内查重后提交缺陷工单，不得修改业务代码。发生严重故障时自动暂停发布并告警，禁止盲目回滚，恢复发布须绑定对应事故的人工审批。

## 验证范围

1. 普通改动先核对 git diff 与原契约边界，在干净临时目录补跑相关 `--suite` 套件，留存缺陷复现修复与核心回归的实测证据。
2. 性能与重构在隔离沙盒对比改动前后输出等价性、关键耗时或资源占用及边界输入，留存无行为偏移且无性能回退的实测数据。
3. 新增能力在脱离主工作区的沙盒实测 CLI 与 API 正常路径和异常分支，留存新契约覆盖与既有链路无破坏的回归结果。
4. 迁移与高风险变更在沙盒完整演练数据库升级、状态校验与恢复流程，留存检查点一致性与脱敏风险依据并提请人工审批。

## 操作入口

[Release Manager](../../.agents/skills/qsuite-release-manager/SKILL.md) · [启动提示](../../.agents/skills/qsuite-release-manager/heartbeat.md)

- `scripts/gh-issue-flow.sh ready-for-qa <id> --branch <branch> --commit "$(git rev-parse HEAD)" --release-risk <normal|review> --body-file /absolute/summary.md`
- `scripts/gh-issue-flow.sh qa-prepare <id> --claim "$(cat /absolute/qa-session/claim)"`
- `scripts/gh-issue-flow.sh verify-pass <id> --claim "$(cat /absolute/qa-session/claim)" --commit "$(git rev-parse HEAD)" --release-risk <normal|review> --body-file /absolute/qa.md`
- `scripts/gh-issue-flow.sh verify-fail <id> --claim "$(cat /absolute/qa-session/claim)" --commit "$(git rev-parse HEAD)" --body-file /absolute/qa.md`
- `scripts/gh-issue-flow.sh qa-resubmit <id> --claim "$(cat /absolute/qa-session/claim)" --body-file /absolute/summary.md`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py check`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py verify --base <base_sha> --target <full_sha> --body-file /absolute/assessment.md`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py run --deploy --target <full_sha>`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py observe`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py observe --enforce`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py request-review --target <full_sha> --body-file /absolute/summary.md`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py attest-baseline <id> --rev <review_version> --body-file /absolute/qa.md`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py approve <id> --rev <review_version> --body-file /absolute/feedback.md`
- `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py resume --target <full_sha> --block-id <block_id>`
