# DevBox 日常运维

[环境搭建](devbox-setup.md) · [角色协作](agent-workflow.md) · [持续部署与长任务恢复](../design/continuous-release.md)

## 角色和调度

每个角色每 5 分钟到期一次。用户级定时器约每 15 秒检查到期任务和未完成投递。已有在办轮次则跳过，不堆积补跑。远程调度与 Mac 的本地自动化独立，迁移时同一职责只保留一处调度。

| 任务名 | 职责 | 重点核对 |
| --- | --- | --- |
| `rd`、`rd2`–`rd8`（按需连续配置） | 并行研发 | 同队列、按工单互斥，每个会话只继续自己的在办单 |
| `qa` | 独立验收 | 先核对租约与精确受测提交。首次历史补验只留证 |
| `sre` | 只读生产巡检 | 每轮只采集一次，覆盖缺口和无历史须单独说明 |
| `release` | 发布经理 | 受控验证、提审、发布与故障暂停，不能代批或回滚 |

人工审阅和审批告警使用两个独立对话。Review 可按需刷新，也可在已绑定窗口运行只读提醒。告警窗口只收通知。

## 启停和状态

在 DevBox 开发账户下运行。将示例中的 `rd` 换成目标任务名。

| 操作 | 命令 |
| --- | --- |
| 检查服务和全部任务 | `heartbeat doctor`、`heartbeat list` |
| 查看任务及最近事件 | `heartbeat status rd`、`heartbeat logs rd -n 20` |
| 等下一周期开始 | `heartbeat resume rd` |
| 暂停后续投递 | `heartbeat pause rd` |
| 立即投递正式工作指令 | `heartbeat run rd` |
| 调整已暂停且无待确认轮次的任务 | `heartbeat set rd --every 5m` |
| 查看审批等待和历史 | `heartbeat alerts`、`heartbeat alerts --history -n 20` |

首次启用前确认该角色已获授权，旧调度已暂停，无未交接任务。逐个执行 `heartbeat resume` 并观察首轮。要立即唤醒已启用任务，再执行一次 `heartbeat run`。它在暂停状态也可能投递消息，不用于探活。Release Manager 的正常轮次可能触发真实上线，先核对线上基线、验证结果、审批附加条件、备份可恢复性和节点兼容性。

## 审批与角色权限

前提为 GitHub 仓库已限制仅协作者可新建 Issue（公开仓库建议同时开启 Interaction limits 阻止外部评论注入）。采用「原生直连 + 仅锁生产读与发布」模型：

- **`rd`、`rd2`–`rd8`、`qa`**：使用 `dangerFullAccess` 与 `approvalPolicy = "never"`，不再包装 `git`、GitHub Issue 或构建命令。各角色按 `env/*.md` 与对应 `SKILL.md` 直接使用原生 `git`、`gh`、`scripts/gh-issue-flow.sh` 与构建测试工具（`claim` 通过本机 `<git-common-dir>/gh-issue-flow-claim.lock` 串行锁避免并发抢单），共用主机 `sccache`（`~/.cache/sccache`）与各自 `~/.cache/qsuite-agents/<role>/target`。
- **`sre`**：保持 `workspaceWrite`、`networkAccess = true` 与仅项目目录可写（`on-request` + `auto_review`）。只读生产采集仅走 `/usr/local/bin/qsuite-ops inspect` / `inspect-once`（`qsuite-devbox-sre.rules`），Issue 查重与提单直接使用原生 `gh`。
- **`release`**：保持 `workspaceWrite`、`networkAccess = false` 与仅项目目录可写（`on-request` + `auto_review`）。`qsuite-release` 受限子命令已纳入 `qsuite-devbox-release.rules` / `qsuite-devbox-common.rules`，生产发布凭据与离线 `bwrap` 验证通道始终归独立账户 `qsrelease` 所有。

只有受限角色会话状态为 `waitingOnApproval` 才开始计时，连续满 10 分钟后向告警窗口投递一次。等待解除时发送恢复通知。一般执行缓慢、等待用户补充信息或权限已被拒绝，分别查看原对话和执行记录。所有开发机角色共享同一 Linux 账户；需要相互不信任的执行环境时应另行隔离操作系统账户。

## 升级与恢复

1. 等待当前工单和发布交接完成，暂停全部角色，检查 `pending`、租约及发布锁，再停止两个用户定时器。停止发布 socket 前须确认没有运行中的发布服务实例。
2. 备份受管文件和私有状态。将干净主工作区快进到受审版本，运行 `infra/devbox/test.sh` 和 `infra/devbox/install.sh --config "$cfg" --stage "$new_bundle"`。对照旧产物审阅指令、权限、锁文件、命令和脚本摘要。仅需替换单条指令时，在核对新授权范围后使用 `heartbeat set rd --prompt-file "$new_bundle/user/.config/heartbeat/rd.txt"`，同步维护文件。
3. 更新整个环境时，先由管理员运行 `sudo infra/devbox/install.sh --config "$cfg" --system --upgrade`，再由开发用户运行 `infra/devbox/install.sh --config "$cfg" --user --upgrade`。每个安装步骤独立执行，失败回退本次替换的受管文件。隔离环境、用户状态和跨机器更新需要分别核对。安装器拒绝重绑旧任务或覆盖待确认轮次。旧版手工安装的规则文件须单独盘点，避免残留重复授权。
4. 如部署协议、生产采集器或编排文件改变，由管理员同步核对生产端固定命令。保持暂停直至两端一致。执行 `infra/devbox/install.sh --config "$cfg" --verify`，按搭建指南重载 systemd、检查角色和告警，再恢复原有启用范围。只要新增或修改了 `~/.codex/rules/*.rules`，仅运行 `systemctl --user daemon-reload` 或重载 `devbox-codex.service`（其 `ExecReload=heartbeat doctor` 仅探活）都**不会**重启已存活的 `codex app-server`，也不会向已常驻内存的对话热重载规则；须执行 `~/.local/bin/codex app-server daemon stop || true && systemctl --user restart devbox-codex.service`（常规应在全部角色暂停且无在办轮次时执行；若排障时强制重启，重启后须用 `heartbeat list` 核对无卡住的 `pending` 轮次），以 `heartbeat doctor` 复核后再恢复角色。若需恢复旧工具，使用原受审版本和原私有配置重新安装，保留交接证据。生产数据恢复须独立审阅。

### 故障排查

| 现象 | 处理 |
| --- | --- |
| 调度无记录 | 查看 `systemctl --user status devbox-heartbeat.timer` 和 `journalctl --user -u devbox-heartbeat.service -n 40`，核对 linger 和远程登录状态 |
| 投递结果不明 | 按事件里的 marker 核对原对话，禁止盲目重发。仅在暂停、空闲且确认未执行后用 `heartbeat acknowledge rd --marker '完整标记'` 核销 |
| RD 无法领单 | 对照 GitHub 状态、对方在办单及保留工作区。不要手工删除认领状态来抢占 |
| 脚本或依赖指纹变化 | 从受审源码重新生成，定位变更并验证后更新，禁止手改摘要跳过检查 |
| 审批超时或告警失败 | 查原对话及 `journalctl --user -u devbox-approval-watch.service -n 40`，核对告警收件箱绑定 |
| 发布被阻塞 | 检查精确候选、CI、审阅版本与附加条件。出现暂停只按独立人工决定恢复，不删除生产锁或修改证据 |
| 新增/修改 `~/.codex/rules/*.rules` 未生效，或 `qsuite-ops` 返回 `qsuite-ops denied: OSError`（退出码 64） | Codex 仅在线程首次加载（`thread_spawn`）时读取 `~/.codex/rules/*.rules`，已常驻内存的对话不会热重载；未命中 `Allow` 规则的 `qsuite-ops` 子命令（如 `qa-prepare`、`rd-*`）会落入 `workspace-write` 沙箱，写 `~/.local/state/qsuite-ops/` 触发 `PermissionError` 并被脱敏为 `OSError`（64），禁止扩权的角色会被自动审核拒绝。核对 `~/.codex/logs_2.sqlite` 的 `codex_core::exec_policy` 与 `thread/loaded/list` 后，执行 `~/.local/bin/codex app-server daemon stop && systemctl --user restart devbox-codex.service`，再以 `heartbeat doctor` 及下一轮日志复核 |

### 私有状态清单

- 调度和告警在 `~/.local/state/heartbeat/`，提示词在 `~/.config/heartbeat/`。环境映射在 `~/.local/share/heartbeat/env/`。
- `qsuite-ops` 仅保存 SRE 只读采集状态于 `~/.local/state/qsuite-ops/sre/`；各研发/验收角色的 Cargo 增量构建目录位于 `~/.cache/qsuite-agents/<role>/target`，主机共享 `sccache` 位于 `~/.cache/sccache/`。独立工作区位于项目的 `.dev-home/worktrees/`（历史旧工作区在 `.dev-home/ops-trees/`），报告在 `.dev-home/reports/`。
- 发布验证记录在发布账户独立仓库的 Git 公共目录 `qsuite-release/` 下。保留生产端当前版本、发布锁及暂停证据。迁移时检查是否仍在观察期，不能把 `no_history` 当作恢复成功。
