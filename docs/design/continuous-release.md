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

系统严格校验工单的可信来源与合并树，来源伪造、记录失效或存在未解决的验收失败时立即阻断。非工单直接提交与普通合并仍须通过 `_check_direct` 核验未夹带待验、打回或损坏标记的工单提交，但主线四项 `push` CI 全部通过后即可直接放行，不再强制在隔离环境重复运行离线 `verify`。`verify` 命令保留为按需手动排障工具；若对当前精确 `(base, target, ci_run, ci_attempt)` 手动运行并失败，则阻断该目标直到修复或重验通过。

事前人工审批（`needs_review`）采用极窄红线：仅当累计变更触及破坏性 SQLite 删表或删列（`DROP TABLE` / `DROP COLUMN` / `DROP DATABASE`，排除测试路径）、`Dockerfile` 或 `deploy/` 编排变更（同时触发 `full_image`）、首次接入发布工具的历史区间（`legacy`），或由 RD / QA 显式标注 `risk=review` 时进入人工审阅。增量建表加列、`PROTOCOL_VERSION` 递增（`qworker` 已具备 `426` + 退出码 `75` 自动热对齐）、`Cargo.lock`、`scripts/`、`.github/` 及常规鉴权或存储改动默认均为 `normal`。人工授权仅绑定当时的线上基线与精确目标 SHA，基线变化即失效，禁止覆盖失败记录或跳过检查。

`verify-backup` 仅用于按需只读核验最新日备 SHA-256、`PRAGMA integrity_check`、迁移版本与核心表行数，作为观测证据使用；常规日备时间早于当日最新写入不构成发版阻塞，仅在审批单明确把备份核验列为前置硬条件时执行核对。

## 升级与恢复

运行中的长任务不阻挡升级，升级过程也不主动取消或暂停业务任务。升级前后均记录健康状态、镜像、工作节点与长任务恢复快照，并在上线后持续巡检，切换期间短暂重排可接受。

巡检发现任何 `warning`、`critical`、`degraded` 或 `paused` 异常时，立即发出清晰简报（版本、异常项、受影响任务与当前自愈/暂停状态），并在授权范围内查重后提交缺陷工单，不得修改业务代码。

严重故障采用两级熔断与自愈策略（以生产机 `/data/qsuite/.release-blocked.json` 为唯一状态真源）：

1. **首次严重故障（`degraded`，`failures=1`）**：立即告警并提单，记录坏版本 `target`（严禁重复发布同一版本）；只要 `image_id_matches` 保持一致（即便原容器崩溃退出），一旦远端 `main` 出现严格晚于坏版本的新绿 CI 提交，允许自动以 `auto_heal=true` 部署修复版自愈。
2. **连续第二次严重故障（`paused`，`failures=2`）**：无论发生在自愈部署窗口还是 1 小时观察期内，均立即硬暂停全部后续发布并告警提审，禁止盲目回滚；恢复发布须经独立人工审阅窗口批准并绑定对应 `block_id`。

`resume` 清除暂停时，若容器仍在运行则恢复正常态；若容器已崩但镜像未漂移则转入 `degraded` 态以便紧接着自动发修复版。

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
