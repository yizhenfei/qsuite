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

权限采用「内松外紧」模型，取消原 72 小时临时试用（`heartbeat trial`）：

- **研发与验收（`rd`、`rd2`–`rd8`、`qa`）**：永久使用 `workspaceWrite` 沙箱，`networkAccess = true`，可写根目录为 `[project, ~/.cache, ~/.cargo, ~/.npm]`。允许在本单/验收工作区内直接运行原生开发与定向测试工具（`cargo`、`cargo nextest`、`npm`、`uv`、`python3`、`scripts/init-dev-home.sh` 等），并与 `qsuite-ops` 共享按角色隔离的 `~/.cache/qsuite-agents/<role>/target` 增量缓存；`qsuite-ops` 不再套用 `bwrap` 或锁定 `build-input-sha256.json`。对外写操作（远端 Git 推送、GitHub 工单流转、正式验收回执）仍收敛在 `/usr/local/bin/qsuite-ops` 薄门禁内。
- **巡检与发布（`sre`、`release`）**：保持 `workspaceWrite`、`networkAccess = false` 与仅 `[project]` 可写。`qsuite-release` 在 `common.rules` / `release.rules` 中覆盖其全部受限子命令，避免自动审核阻塞；生产发布账户 `qsrelease` 及其离线 `bwrap` 验证通道（`release/isolated.py`）保持物理隔离。

工具自动审核仅处理工具调用。设计、发布与解除暂停的人工裁决独立生效。等待审批的角色由独立告警对话提示。`~/.codex/rules/*.rules` 的命令放行规则仅在 Codex 线程首次加载时读取，不对已常驻会话热重载；初次写入或后续增改规则后须重启 `codex app-server` 守护进程使旧会话重新加载。

部署端运行已安装且经 `pins()` 校验的受管发布脚本并通过 `--source-dir` 隔离构建候选源码，`preflight` 仅校验已安装受管副本完整性与目标 `deploy/docker-compose.master.yml` 一致性（常规 `scripts/` 迭代不再阻塞业务发版）。限制 SSH 来源及允许的操作，编排文件与生产端协议变更仍要配套审核、重新生成和验收。首发、精确目标、CI 信任、窄红线人工批准、一次故障自愈与两次连续故障硬暂停遵循[持续部署与长任务恢复](continuous-release.md)。健康检查不能代替备份可恢复性证明。

## 运行与验收

离线生成安装目录，检查配置、模板一致性、角色越权、认领竞争、租约与权限到期。主机配置、认证和端到端生产上线分开验收。操作步骤见[环境搭建](../guides/devbox-setup.md)和[日常运维](../guides/devbox-operations.md)。
