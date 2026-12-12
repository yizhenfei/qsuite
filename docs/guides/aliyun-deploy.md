# 阿里云 ECS 部署与 Mac 协同开发指南

本文档整理 QSuite 将生产常驻服务（`qsuited`）迁移至阿里云 Linux（x86_64）主机、同时继续在本地 Mac 进行日常开发的完整部署方案、磁盘规划与发布流程。

## 1. 整体架构与目录规划

### 1.1 职责分工

- **阿里云主机（生产常驻）**：运行 `qsuited` 后台调度与 Web 控制台、执行高 CPU/内存消耗的 `qfactor mine` / `qfactor eval` / `qdata` / `qbacktest` 任务、保存主数据库与历史行情、对外提供带内置 `[auth]` 鉴权的公网访问。
- **本机 Mac（日常开发）**：编写代码、运行离线单测与本地隔离沙盒调试（`scripts/init-dev-home.sh`），完成后合并至 `main` 并触发一键远程发布。

### 1.2 磁盘与目录布局（40G 系统盘 + 100G 数据盘）

为避免 Rust 编译缓存（`target/` 与 Cargo 缓存）和持续增长的行情/备份撑爆 40G 系统盘，将 100G 云盘统一挂载至 **`/data`**，所有大文件全部落在数据盘上：

```text
/data/
├── app/                    # 发布产物（不占系统盘）
│   ├── bin/                # 可执行文件：qsuited、qdata、qfactor、qbacktest
│   └── web/dist/           # 前端静态资源
├── qsuite/                 # QSuite 生产数据与配置根目录（paths.home_dir）
│   ├── qsuited.toml        # 生产主配置（同时软链到 ~/.config/qsuite/qsuited.toml，CLI 免输 --config）
│   ├── db/qsuite.db        # 主 SQLite 数据库
│   ├── market/             # 不可变 Parquet 行情快照（含 manifest.json 与 patches/）
│   ├── cache/              # qdata 数据源原始抓取缓存（增量同步必备，避免重抓多年历史数据）
│   ├── artifacts/          # 长期产物（模型、策略、因子/回测导出）
│   ├── jobs/               # 挖掘任务配置快照与历史日志
│   ├── logs/               # 守护进程日志
│   ├── backups/            # 每日/每周在线热备（daily/、weekly/）
│   └── auth_session.key    # 自动生成的 Cookie 签名密钥（0600，重启不掉登录）
├── src/
│   ├── qsuite/             # Git 仓库（跟踪 main，仅用于发布编译）
│   └── .qsuite-release-build/ # scripts/deploy-local.sh 使用的独立编译 worktree 与 target/
├── cargo/                  # Cargo 依赖缓存（通过 CARGO_HOME=/data/cargo 指定）
└── swapfile                # 可选：8G Swap 文件，防止大面板计算瞬间 OOM
```

40G 系统盘只保留操作系统与基础软件；整套 QSuite（程序、前端、配置、数据、源码与编译缓存）全部落在 `/data` 数据盘上，后续即使重装系统盘也只需重新挂载 `/data` 即可恢复。

---

## 2. 阿里云主机首次初始化

### 2.1 挂载 100G 数据盘至 `/data`

先通过 `lsblk -f` 确认未格式化的 100G 云盘设备名（通常为 `/dev/vdb`，操作前请务必核对设备名）：

```bash
# 1. 仅限全新空盘执行格式化
sudo mkfs.ext4 -F /dev/vdb

# 2. 创建挂载点并挂载
sudo mkdir -p /data
sudo mount /dev/vdb /data

# 3. 写入 /etc/fstab（使用 UUID + nofail，重启自动挂载且不阻塞开机）
UUID=$(sudo blkid -s UUID -o value /dev/vdb)
echo "UUID=${UUID} /data ext4 defaults,noatime,nofail 0 2" | sudo tee -a /etc/fstab
sudo mount -a

# 4. 初始化目录并授权给当前运行用户
sudo mkdir -p /data/app/bin /data/app/web /data/qsuite /data/src /data/cargo
sudo chown -R "$USER:$USER" /data/app /data/qsuite /data/src /data/cargo
df -h /data
```

可选：在数据盘创建 8G Swap 兜底：

```bash
sudo fallocate -l 8G /data/swapfile
sudo chmod 600 /data/swapfile
sudo mkswap /data/swapfile
sudo swapon /data/swapfile
echo "/data/swapfile none swap sw,nofail 0 0" | sudo tee -a /etc/fstab
```

### 2.2 安装基础编译与运行环境（Debian）

```bash
# 1. 系统编译工具与基础依赖
sudo apt update
sudo apt install -y build-essential pkg-config git curl rsync cmake ca-certificates

# 2. 配置环境变量指向数据盘（写入 ~/.bashrc）
cat <<'EOF' >> ~/.bashrc
export CARGO_HOME=/data/cargo
export QSUITE_BIN_DIR=/data/app/bin
export QSUITE_WEB_DIR=/data/app/web/dist
export PATH="/data/app/bin:$CARGO_HOME/bin:$PATH"
EOF
source ~/.bashrc

# 3. 安装 Rust stable 工具链（>= 1.89）
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$CARGO_HOME/env"

# 4. 安装 Node.js LTS（用于构建 web/ 控制台）
curl -fsSL https://deb.nodesource.com/setup_22.x | sudo -E bash -
sudo apt install -y nodejs
```

> 若在云端使用 LightGBM 因子组合功能，需一并安装或编译 `lib_lightgbm.so`，并在 `prod.toml` 的 `[lightgbm].library_path` 中指定其路径。

### 2.3 拉取代码并完成首次编译安装

```bash
git clone <你的仓库地址> /data/src/qsuite
cd /data/src/qsuite

# 首次拉取 Cargo 依赖（后续 deploy-local.sh 默认离线编译，新增依赖前执行一次 cargo fetch 即可）
cargo fetch

# 编译并原子安装至 /data/app/bin 与 /data/app/web/dist（由 QSUITE_BIN_DIR / QSUITE_WEB_DIR 控制）
scripts/deploy-local.sh
```

### 2.4 生成生产配置 `/data/qsuite/qsuited.toml`

云端专用于生产，不需要像 Mac 开发机那样改名避让，直接放在 `/data/qsuite/qsuited.toml` 并软链到默认查找路径 `~/.config/qsuite/qsuited.toml`——这样既保证配置随数据盘持久化，在云端运行 `qsuited` / `qdata` / `qfactor` / `qbacktest` 时也无需每次手打 `--config`。

先使用内置命令生成登录密码哈希：

```bash
qsuited auth hash-password
```

参考以下模板写入 `/data/qsuite/qsuited.toml`，收紧权限并建立默认路径软链：

```bash
chmod 600 /data/qsuite/qsuited.toml
mkdir -p ~/.config/qsuite
ln -sfn /data/qsuite/qsuited.toml ~/.config/qsuite/qsuited.toml
```

```toml
[server]
# 当前使用公网 IP 直连；后续若前置 Caddy/Nginx 反代可改为 127.0.0.1:7878
bind = "0.0.0.0:7878"
web_dir = "/data/app/web/dist"

[auth]
username = "admin"
# 替换为 `qsuited auth hash-password` 输出的 Argon2id 哈希
password_hash = "$argon2id$v=19$m=19456,t=2,p=1$..."
session_ttl_days = 30
cookie_secure = "auto"
max_failed_attempts = 5
lockout_secs = 900
# 直连模式保持 false；后续前置 Caddy/Nginx 反代时再改为 true
trust_proxy_headers = false

[paths]
home_dir = "/data/qsuite"
market_read_only = false

[binaries]
qfactor = "/data/app/bin/qfactor"

[factor]
# 建议设为 vCPU 核数 - 1（如 8 核设 6 或 7），避免评测打满 CPU 时影响 Web 响应
max_eval_concurrency = 6

[llm.api_keys]
deepseek = "sk-..."
# bedrock = "ABSK..."

[tushare]
token = "..."

[scheduler]
max_concurrent_jobs = 1
cancel_grace_secs = 15
retry_backoff_secs = [30, 60, 120, 300, 600]
seed_defaults = true

[storage]
sqlite_busy_timeout_ms = 10000
sqlite_cache_size_kb = 65536
maintenance_hour_utc = 19
quick_check_interval_days = 7
backup_enabled = true
backup_keep_daily = 7
backup_keep_weekly = 4
job_log_max_bytes = 52428800
job_log_compress_after_days = 3
job_log_retain_days = 90
market_snapshots_keep = 5
disk_warn_free_bytes = 10737418240
disk_warn_free_percent = 15
```

---

## 3. 本机存量数据迁移上云（可选）

如需将 Mac 上现有的行情数据与因子库无缝迁入阿里云，按以下步骤操作（禁止直接拷贝正在写入的 WAL 数据库文件）：

1. **在 Mac 上生成一致性热备**：
   ```bash
   qsuited storage backup --config ~/.config/qsuite/prod.toml
   ```
   在本地 `backups/daily/` 目录找到刚生成的最新 `.db` 备份文件。

2. **通过 `rsync` 同步至阿里云 `/data/qsuite`**：
   ```bash
   # 确保云端 db/ 目录存在
   ssh aliyun "mkdir -p /data/qsuite/db"

   # 1) 同步数据库热备为云端主库（注意在 db/ 子目录下）
   rsync -avz --progress /path/to/latest-backup.db aliyun:/data/qsuite/db/qsuite.db

   # 2) 同步已发布的 Parquet 行情目录
   rsync -avz --progress /path/to/local/market/ aliyun:/data/qsuite/market/

   # 3) 强烈建议同步数据源原始缓存 cache/（否则云端首次跑 qdata sync/build 会重抓多年历史数据、消耗 Tushare 额度）
   rsync -avz --progress /path/to/local/cache/ aliyun:/data/qsuite/cache/

   # 4) 按需同步长期产物与历史任务日志（如果想在 Web 控制台继续看旧任务日志与已训练模型）
   rsync -avz --progress /path/to/local/artifacts/ aliyun:/data/qsuite/artifacts/
   rsync -avz --progress /path/to/local/jobs/ aliyun:/data/qsuite/jobs/
   ```

3. **在阿里云上执行完整性校验**：
   ```bash
   qsuited storage check
   ```
   确认数据库完整性、Schema 版本与 Parquet 校验和均通过后再启动服务。

---

## 4. 常驻服务托管与公网访问

### 4.1 `systemd` 托管 `qsuited`

使用用户级 `systemd` 服务（与 `scripts/deploy-local.sh` 中的 `systemctl --user restart qsuited.service` 无缝衔接）：

```bash
# 允许当前用户在退出 SSH 后继续保持用户级 systemd 服务运行
sudo loginctl enable-linger "$USER"

mkdir -p ~/.config/systemd/user
cat <<'EOF' > ~/.config/systemd/user/qsuited.service
[Unit]
Description=QSuite Daemon and Web Console
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/data/app/bin/qsuited --config /data/qsuite/qsuited.toml
KillMode=mixed
TimeoutStopSec=330
Restart=always
RestartSec=5
Environment=RUST_LOG=info
LimitNOFILE=65536

[Install]
WantedBy=default.target
EOF

systemctl --user daemon-reload
systemctl --user enable --now qsuited.service
systemctl --user status qsuited.service
```

验证本机探活：

```bash
curl -s http://127.0.0.1:7878/api/health
# 期望返回: {"status":"ok"}
```

### 4.2 公网访问配置

#### 当前方式：公网 IP 直接访问

- 上述 `/data/qsuite/qsuited.toml` 已默认配置为 `bind = "0.0.0.0:7878"`、`trust_proxy_headers = false`、`cookie_secure = "auto"`；
- 在阿里云控制台「安全组 → 入方向」放行 **TCP `7878`** 端口（以及 SSH `22` 端口；若常用固定网络，可顺手限制来源 IP 段进一步降低扫描噪音）；
- 启动后直接通过浏览器访问 `http://<阿里云公网IP>:7878`，使用 `[auth]` 配置的用户名与密码登录即可。

#### 后续升级（可选）：绑定已备案域名 + Caddy 自动 HTTPS

若后续准备了已备案域名，想升级为 HTTPS 加密访问，只需三步切换：
1. 将 `/data/qsuite/qsuited.toml` 中 `[server].bind` 改为 `"127.0.0.1:7878"`、`[auth].trust_proxy_headers` 改为 `true`，重启 `qsuited.service`；
2. 安装 Caddy 并配置 `/etc/caddy/Caddyfile`：
   ```caddyfile
   qsuite.your-domain.com {
       reverse_proxy 127.0.0.1:7878
   }
   ```
   执行 `sudo systemctl reload caddy` 自动签发并续期 Let's Encrypt 证书；
3. 在阿里云安全组关闭 `7878`，改为仅放行 `80`、`443`（与 `22`）。

---

## 5. 开发与部署解耦：服务器侧自动拉取发布

开发者与生产服务器完全解耦：开发机（Mac 或任意协作者环境）**只执行标准的 Git 流程**，无需持有服务器 SSH 权限或运行远程推送脚本；阿里云主机通过用户级 `systemd timer` 每 **30 秒**检查一次远端 `main` 分支，发现新提交后自动拉取、增量编译并原子更新。

```mermaid
flowchart LR
    A["Mac 本地开发 / 单测 / 沙盒调试"] --> B["合并 main 并 git push"]
    B -. "仅通过 Git 远端解耦" .-> C["云端 timer 每 30 秒 ls-remote 探测"]
    C --> D["发现新提交：git pull + cargo fetch"]
    D --> E["执行 scripts/deploy-local.sh"]
    E --> F["原子替换 + systemctl 平滑重启 + /api/health 探活"]
```

### 5.1 本机日常开发

- 保持现有节奏不变：在 Mac 上开发、`cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`；需要连库或看界面时使用 `scripts/init-dev-home.sh` 隔离沙盒。
- 完成后合并进 `main` 并 `git push origin main` 即可，开发侧工作到此结束。

### 5.2 配置云端 30 秒自动拉取发布（`systemd timer`）

仓库已内置通用的 `scripts/pull-deploy.sh`：
- 每次触发先执行一次极轻量的 `git ls-remote origin main`（约 100 字节握手，耗时 ~0.2 秒）；
- 若远端 `main` 与本地一致，立即退出，几乎零 CPU/磁盘开销；
- 若检测到新提交，自动执行 `git pull --ff-only`、`cargo fetch`，再调用 `scripts/deploy-local.sh`（自带文件锁、独立目录增量编译、原子替换 `/data/app/bin` 与 `/data/app/web/dist`、平滑重启 `qsuited.service` 并校验 `/api/health`）。

在阿里云主机上配置 `qsuite-deploy.service` 与 `qsuite-deploy.timer`：

```bash
cat <<'EOF' > ~/.config/systemd/user/qsuite-deploy.service
[Unit]
Description=QSuite Auto Pull and Deploy
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
Environment=CARGO_HOME=/data/cargo
Environment=RUSTUP_HOME=/data/rustup
Environment=QSUITE_BIN_DIR=/data/app/bin
Environment=QSUITE_WEB_DIR=/data/app/web/dist
Environment=GIT_HTTP_LOW_SPEED_LIMIT=1000
Environment=GIT_HTTP_LOW_SPEED_TIME=15
Environment=PATH=/data/app/bin:/data/cargo/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=/data/src/qsuite/scripts/pull-deploy.sh
EOF

cat <<'EOF' > ~/.config/systemd/user/qsuite-deploy.timer
[Unit]
Description=Poll Git main every 30s and deploy QSuite

[Timer]
OnBootSec=30s
OnUnitInactiveSec=30s
AccuracySec=5s
Unit=qsuite-deploy.service

[Install]
WantedBy=timers.target
EOF

systemctl --user daemon-reload
systemctl --user enable --now qsuite-deploy.timer
systemctl --user list-timers qsuite-deploy.timer
```

> - 使用 `OnUnitInactiveSec=30s`（上一次检查或构建结束后再等 30 秒）而非固定日历时间，因此编译期间绝不会重入触发，空闲时则每 30 秒探测一次；
> - 如需临时暂停自动发布（例如维护期间），执行 `systemctl --user stop qsuite-deploy.timer` 即可；需要立即手动触发一次则运行 `systemctl --user start qsuite-deploy.service`；
> - `qsuited` 重启期间，`auth_session.key` 持久化在 `/data/qsuite` 中，浏览器 30 天登录态不会失效；正在运行的因子挖掘任务也会按设计自动重入队续挖。

### 5.3 从阿里云同步最新数据回 Mac（按需调试）

当 Mac 本地开发需要云端最新因子库或行情时，**拉取云端 `backups/` 下的热备文件**（不触碰正在运行的 `qsuite.db`）：

```bash
# 查看云端最新热备文件名后拉回本地
ssh aliyun "ls -t /data/qsuite/backups/daily/*.db | head -n 1"
rsync -avz --progress aliyun:/data/qsuite/backups/daily/<最新热备>.db /path/to/mac-dev/db/qsuite.db

# 按需增量同步最新行情快照
rsync -avz --progress aliyun:/data/qsuite/market/ /path/to/mac-dev/market/
```

---

## 6. 迁移后清理本机 Mac 旧常驻与自动构建（可选）

如果此前在 Mac 上配置过本机常驻 `qsuited` 与 Git 自动编译钩子，迁移至阿里云后建议清理掉本机触发项，避免开发机提交代码时仍在后台占用 CPU/内存：

```bash
# 1. 移除本机 Git 自动部署钩子
rm -f .git/hooks/post-commit .git/hooks/post-merge

# 2. 停止并移除 macOS launchd 开机自启
launchctl bootout "gui/$(id -u)/com.qsuite.qsuited" 2>/dev/null || true
rm -f ~/Library/LaunchAgents/com.qsuite.qsuited.plist

# 3. 清理本机独立 release 编译 worktree（释放磁盘空间）
git worktree remove --force ../.qsuite-release-build
```

> 建议保留本机的历史数据目录（如 `../qsuite-home`）直至阿里云稳定运行并完成对账，后续也可留作 `scripts/init-dev-home.sh` 本地开发沙盒的只读行情源。

---

## 7. 日常运维速查

- **查看 `qsuited` 实时日志**：`journalctl --user -u qsuited.service -f`
- **查看自动发布日志**：`journalctl --user -u qsuite-deploy.service -n 50 --no-pager`
- **手动触发一次拉取发布**：`systemctl --user start qsuite-deploy.service`
- **手动重启服务**：`systemctl --user restart qsuited.service`
- **修改登录密码并强制踢出全部旧登录**：重新执行 `qsuited auth hash-password`，替换 `/data/qsuite/qsuited.toml` 中的 `password_hash` 后重启 `qsuited.service`，所有旧浏览器 Cookie 立即失效。
- **巡检数据库与磁盘**：`qsuited storage check` 与 `df -h / /data`。
