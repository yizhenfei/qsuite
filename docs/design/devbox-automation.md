# DevBox 研发自动化

[协作指南](../guides/agent-workflow.md)规定角色职责。DevBox 将用户选定的 Codex SSH 对话绑定到角色，由 Linux 用户级 systemd 定时器独立投递。Mac 开关机不影响调度。人工审阅仍由用户指定的唯一窗口负责，审批告警对话只有通知权限。

## 配置与状态

| 输入 | 维护位置 | 变更方式 |
| --- | --- | --- |
| 业务规范 | 仓库 AGENTS.md、角色 SKILL.md | 每轮读取当前主工作区 |
| 工作指令 | 各角色 heartbeat.md 的第二段 | 安装或升级时同步，保留首段作为手动启动说明 |
| 执行环境 | infra/devbox 的工具说明与本机配置 | 独立生成命令映射和角色绑定 |
| 运行状态 | 用户私有目录及发布专用仓库 | 保留投递标记、占用凭证、告警和发布证据，禁止提交 |

初次安装创建全部配置角色对应的暂停任务（`rd` 及可选连续的 `rd2`–`rd8`，以及 `qa`、`sre`、`release`）。调度器在投递前核对项目、对话、沙箱和审批方式，先落盘唯一标记再投递。忙时跳过，重启不补跑，交付结果不确定时须核实原标记。升级不得将待确认轮次清零或将旧任务转绑到其他对话。

## 并发与职责

多个 RD（`rd` 及可选连续的 `rd2`–`rd8`，最多 8 个）在同一台 DevBox 上共享 GitHub 队列，各自串行工作。按工单号加锁后复查占用与归属，分别保存工作区、报告及构建缓存。单机锁不能协调另一台独立调度器，迁移时先停旧调度。QA 使用独立验收区及测试记录，只有项目脚本可以提升精确受测提交。SRE 和 Release Manager 分别使用只读采集与受限发布通道。

## 权限与恢复

前提条件：GitHub 仓库已将新建 Issue 限制为仅协作者可发（公开仓库建议同时启用 Interaction limits 阻止外部评论注入）。

权限采用「原生直连 + 仅锁生产读与发布」模型：

- **研发与验收（`rd`、`rd2`–`rd8`、`qa`）**：使用 `dangerFullAccess` 与 `approvalPolicy = "never"`，不再包装 `git`、GitHub Issue 或构建命令。各角色遵循 `env/*.md` 与对应 `SKILL.md` 的最佳实践，直接调用原生 `git`、`gh`、`scripts/gh-issue-flow.sh` 与构建测试工具；`scripts/gh-issue-flow.sh claim` 使用本机 `<git-common-dir>/gh-issue-flow-claim.lock` 的 `flock` 防止多 RD 并发抢单。各角色使用 `~/.cache/qsuite-agents/<role>/target` 作为独立 Cargo 输出目录，并通过主机级 `~/.cargo/config.toml` 配置 `sccache`（`~/.cache/sccache`）与并发上限（如 `jobs = 4`）共享编译产物。
- **生产只读巡检（`sre`）**：保持 `workspaceWrite`、`networkAccess = true` 与仅 `[project]` 可写（`on-request` + `auto_review`）。生产只读采集仍唯一收敛在 `/usr/local/bin/qsuite-ops`（仅允许 `who`、`inspect`、`inspect-once`，由 `sre.rules` 放行并校验绑定的 `sre` 线程与固定采集脚本哈希）；GitHub Issue 查重/提单/评论直接使用原生 `gh`。
- **生产发布（`release`）**：保持 `workspaceWrite`、`networkAccess = false` 与仅 `[project]` 可写（`on-request` + `auto_review`）。`qsuite-release` 在 `common.rules` / `release.rules` 中覆盖其全部受限子命令；生产发布账户 `qsrelease` 及其离线 `bwrap` 验证通道（`release/isolated.py`）保持物理隔离。

工具自动审核仅处理受限角色的工具调用。设计、发布与解除暂停的人工裁决独立生效。等待审批的角色由独立告警对话提示。`~/.codex/rules/*.rules` 的命令放行规则仅在 Codex 线程首次加载时读取，不对已常驻会话热重载；初次写入或后续增改规则后须重启 `codex app-server` 守护进程使旧会话重新加载。

部署端运行已安装且经 `pins()` 校验的受管发布脚本并通过 `--source-dir` 隔离构建候选源码，`preflight` 仅校验已安装受管副本完整性与目标 `deploy/docker-compose.master.yml` 一致性（常规 `scripts/` 迭代不再阻塞业务发版）。限制 SSH 来源及允许的操作，编排文件与生产端协议变更仍要配套审核、重新生成和验收。首发、精确目标、CI 信任、窄红线人工批准、一次故障自愈与两次连续故障硬暂停遵循[持续部署与长任务恢复](continuous-release.md)。健康检查不能代替备份可恢复性证明。

## 运行与验收

离线生成安装目录，检查配置、模板一致性、角色越权、认领竞争、租约与权限到期。主机配置、认证和端到端生产上线分开验收。操作步骤见[环境搭建](../guides/devbox-setup.md)和[日常运维](../guides/devbox-operations.md)。
