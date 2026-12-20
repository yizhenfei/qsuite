# DevBox 搭建与迁移

[自动化设计](../design/devbox-automation.md) · [角色协作](agent-workflow.md) · [日常运维](devbox-operations.md)

安装分为离线检查、主机安装、生产通道接入和启用。下列命令从 QSuite 仓库根目录执行。默认运行 `infra/devbox/install.sh` 只检查示例，不登录服务器、写入正常运行目录或启用角色。

## 运行条件

| 项目 | 要求 |
| --- | --- |
| 主机 | Debian Linux x86_64，systemd 用户服务、Python 3.13、uv、Bash、Git SHA-256、OpenSSH、bubblewrap（支持用户命名空间和临时 overlay） |
| 开发账户 | 非 root，独立的仓库主工作区，HTTPS origin 指向本仓库。仓库已在 GitHub 设置为仅协作者可新建 Issue（公开仓库建议同时启用 Interaction limits）。配置提交者姓名、邮箱及 GitHub CLI 认证，确认 `gh issue view` 支持 `stateReason` 字段 |
| Codex | 已在远程账户登录，`~/.local/bin/codex` 支持 app-server daemon、固定对话队列和读回沙箱设置。Mac 用 SSH 添加该远程项目 |
| 构建环境 | Rust stable（含 Clippy 和 rustfmt）、cargo-nextest、Node、npm、对账虚拟环境。用项目锁文件预热 Cargo 和 npm 的缓存 |
| 发布账户 | 独立专用、不可登录、与同名组对应。家目录位于开发账户和项目之外，所有者仅此账户。具备独立的完整仓库和验证工具副本 |
| 发布构建 | Docker、Buildx 和可用的镜像源。Docker 访问仅授予发布服务，开发用户无需加入 Docker 组 |

开发机与生产机使用相同的 Git 对象格式。当前仓库为 SHA-256。项目工作区须为普通克隆，主目录下的 `.git` 是目录。不要将密钥或业务数据置于项目中。

## 准备配置

1. 在远程项目为每个需要启用的角色创建独立对话：必填 `rd`、`qa`、`sre`、`release`、审批告警，并可按需增加连续编号的 `rd2`–`rd8`（最多 8 个并行 RD）。先在每个对话发送一条仅初始化的消息，确认都已保存且空闲，记录各自对话 ID。唯一人工审阅窗口保留原绑定，不能填作告警收件箱。
2. 将 [config.example.toml](../../infra/devbox/config.example.toml) 复制到仓库外的私有文件，例如 `~/.config/qsuite/devbox.toml`，权限设为 `0600`。用实际账户、路径、内网地址和对话 ID 替换示例。开发账户家目录和 UID 以 `getent passwd` 和 `id -u` 为准。生产端目录与 SSH 别名沿用发布协议的 `/data/qsuite` 和 `aliyun`。
3. `source_ip` 是生产机实际看到的 DevBox 来源地址。可选 `proxy` 仅支持本机 HTTP 代理。SSH 主机公钥、GitHub 凭据和只读令牌分开配置。配置文件不接受口令、凭据或自定义命令。
4. 迁移前暂停旧主机的同名任务并等本轮结束。核对未交接的认领、租约、分支和发布观察记录。新机器上的对话 ID 与历史机器可能不同，不能直接套用旧绑定。

## 检查与生成

```bash
cfg="$HOME/.config/qsuite/devbox.toml"
bundle="$HOME/qsuite-devbox-stage"
infra/devbox/test.sh
infra/devbox/install.sh --config "$cfg" --check
infra/devbox/install.sh --config "$cfg" --stage "$bundle"
```

选择仓库外尚不存在的输出目录。首次测试由 uv 按锁文件准备依赖，缓存齐全后可以设置 `UV_OFFLINE=1`。测试使用模拟会话和临时状态，无需生产权限。

| 产物 | 用途 |
| --- | --- |
| `user/` | 用户级服务、调度器、角色指令、受限命令规则及初始暂停任务 |
| `system/` | 只允许管理员更新的角色工具、脚本快照、依赖摘要与发布服务 |
| `access/` | 两个账户的 SSH 配置片段与生产端限源公钥模板 |
| `production/` | 生产侧固定命令、只读采集器和发布协议文件 |

生成目录含实际主机信息和对话 ID。不得提交或整体发送到生产机。

## 安装开发机

由管理员创建配置指定的发布账户和同名组，使用不可登录的 shell。用该账户在 `release_home/repo` 完整克隆本仓库并确认 origin，不复用开发工作区或其中的 Git 配置。确保开发用户不能读取发布账户的家目录。系统服务临时只读挂载开发账户的 GitHub CLI 配置和本轮发布任务文件，不向验证进程传递认证数据。

在开发账户下执行以下命令，生成离线验证工具副本。脚本只复制选定的工具和缓存，不打包整个用户目录。工具路径见 [prepare-tools.py](../../infra/devbox/prepare-tools.py)。Node 和 cargo-nextest 位于 `~/.local/bin`，npm 位于 `~/.local/lib/node_modules/npm`。对账虚拟环境应使用本机 uv 管理的 Python，解释器位于 `~/.local/share/uv/python`。如使用系统 Python，核对隔离区内的解释器路径。开发环境还需要 `~/.cargo/config.toml`，无特殊设置时可为空。

```bash
python3.13 -I -B infra/devbox/prepare-tools.py --config "$cfg" --output "$HOME/qsuite-verify-tools"
```

由管理员审核并将该目录作为 `release_home/tools` 整体安装。保留相对链接和执行位，发布账户只需读取工具。工具和 Git 数据须置于发布服务可访问的目录，避免引用普通账户的私有文件。确认 GitHub CLI 为系统安装的可信二进制、两个账户都能通过各自的路径使用它。

系统安装应来自已审阅提交的可信源码副本。管理员在执行前核对配置及源码所有权。普通用户安装从配置指定的主工作区执行。以下命令安装受管文件，不会启动调度或上线。

```bash
sudo infra/devbox/install.sh --config "$cfg" --system
infra/devbox/install.sh --config "$cfg" --user
infra/devbox/install.sh --config "$cfg" --verify
```

`--system` 安装到 `/usr/local/libexec/qsuite-devbox` 并创建 `/usr/local/bin/qsuite-ops` 和 `/usr/local/bin/qsuite-release` 两个入口。用户安装从锁文件创建运行环境。已有同名文件发生变化时须按[升级步骤](devbox-operations.md)处理。`--verify` 只核对本机受管文件、依赖和任务绑定，不会投递任务。

## 接入生产通道

1. 分别在开发账户和发布账户本地生成专用 Ed25519 密钥对。文件名按 `access/sre.conf` 和 `access/release.conf` 指定。将相应片段置于各自 SSH 配置中，核对主机指纹后将已验证的主机公钥放入各自的 `qsuite_known_hosts`。私钥各自保留，不能复用管理员密钥。
2. 仅将 `production/` 的内容交给生产管理员，安装到 `/usr/local/libexec/qsuite-production/`。目录归 root 所有、模式 `0755`，文件归 root 所有、模式 `0644`。核对现用编排文件与受审版本相符。只读令牌由生产账户单独保管在 `~/.config/qsuite/readonly-devbox.token`，权限 `0600`。
3. 将两个 `access/*.authorized_keys.in` 中的占位符分别替换为对应的 OpenSSH 公钥，逐行审核后追加到生产账户的 `authorized_keys`，保留其他合法入口。保留限源地址、`restrict` 和强制命令。SRE 只连接 reader.py，发布账户只连接 gate.py。未经受限协议的 Shell、文件传输和转发应被拒绝。
4. 管理员确认发布账户、锁、备份、在线版本、Docker 与只读采集可用后，启用发布 socket 和用户服务。若已有其他发布控制器，先完成交接。不可通过部署来测试安装。

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now qsuite-release.socket
sudo loginctl enable-linger "$(id -un)"
systemctl --user daemon-reload
~/.local/bin/codex app-server daemon stop || true
systemctl --user enable --now devbox-codex.service devbox-heartbeat.timer devbox-approval-watch.timer
systemctl --user restart devbox-codex.service
heartbeat doctor
heartbeat list
heartbeat alerts
```

第 1 步预创建的各角色对话可能已常驻在既有 `codex app-server` 进程中；Codex 仅在线程首次加载（`thread_spawn`）时读取 `~/.codex/rules/*.rules`，不会热重载已常驻会话，且 `devbox-codex.service` 的启动/重载检查不会重启已存活的守护进程。先停旧进程再重启 `devbox-codex.service`，可确保守护进程运行在用户级服务 cgroup 中并让所有预建对话重新加载完整规则。

所有配置角色应全部处于暂停状态。研发与验收角色（`rd`、`rd2`–`rd8`、`qa`）默认使用原生工具直连（`dangerFullAccess` + `approvalPolicy = "never"`），建议在 `~/.cargo/config.toml` 配置 `jobs = 4` 与 `rustc-wrapper = "/usr/bin/sccache"` 共享编译缓存；巡检角色（`sre`）仅通过 `qsuite-ops` 访问只读生产采集（可用原生 `gh` 操作 Issue），发布角色（`release`）保持断网及仅项目目录可写。按[日常运维](devbox-operations.md)逐个启用并核对首轮。审批提醒和角色指令不得代替人工决定。
