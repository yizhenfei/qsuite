# 阿里云 ECS 容器化部署、弹性 Spot 算力集群与 Mac 协同指南

本文档整理 QSuite 在阿里云 Linux（`x86_64`）环境下采用**「轻量常驻主节点（`qsuited` + 自建私网 `registry:2`） + 按需弹性抢占式（Spot）无状态算力集群（`qworker`） + 本地 Mac 日常开发」**的完整部署拓扑、磁盘规划、自动化发版、存量迁移与运维速查方案。

---

## 1. 整体架构与机型规划

### 1.1 职责分工与推荐机型

生产构建在 Mac 发布机的独立干净工作区内完成，检出固定版本后通过 Docker Buildx 构建 Linux amd64 镜像，经由 SSH 通道配合既有私有镜像仓库分发。主节点拉取后按固定版本严格核对镜像 ID，CI 平台仅负责构建与测试验证，无需在代码托管平台配置生产 SSH 密钥。该流程只更新已完成初始化且具备可核实版本记录的目标环境，严禁对未知基线强行部署。

| 节点角色 | 运行组件 | 推荐阿里云规格 | 网络与磁盘建议 |
| --- | --- | --- | --- |
| **常驻主节点**（包年包月，7×24 在线） | `qsuited` 容器 + 私网 `registry:2` 容器（日常常驻内存 `< 1 GB`） | **`2 核 8 GB`** 或 **`4 核 8 GB`**（极限纯控制面可降至 `2 核 4 GB` + Swap；选常规 `u1` / `g7` / `g8i` 等自带千兆内网机型，避开 `t5`/`t6` 突发实例） | 分配公网 IP（放行 `22` 与 `7878`；前置 HTTPS 反代后改放行 `80`/`443`）；`40G` 系统盘 + `100G` `/data` 数据盘 |
| **弹性算力机**（抢占式 Spot，随开随毁 `1~N` 台） | 无状态 `qworker` 容器（内置本地磁盘 CAS 行情按需缓存，零业务密钥） | **`1 : 2` 计算型 `x86_64`** 甜点规格：**`16 核 32 GB`**（如 `ecs.c8a.4xlarge` / `c8i.4xlarge`）或 **`32 核 64 GB`**（`.8xlarge`）；**严禁选 ARM64（如 `c8y`）** | **不分配公网 IP（`0 Mbps`）**，仅与主节点处于同一地域同一 VPC 私网；**仅保留最小 `40G` 系统盘**（不买数据盘） |
| **本机 Mac**（日常开发） | 原生 Cargo 工具链 + `scripts/init-dev-home.sh` 隔离沙盒 | Apple Silicon / Intel Mac | 需具备 Docker Buildx 构建能力与生产 SSH 通道，普通主线推送不触发自动发版 |

### 1.2 主节点磁盘目录布局（防止 40G 系统盘爆满）

主节点所有镜像层、容器运行时数据、私有仓库与 QSuite 持久化资产统一落在挂载于 **`/data`** 的 100G 数据盘上：

```text
/data/
├── docker/                 # Docker 引擎 data-root (/etc/docker/daemon.json 重定向至此，保护 40G 系统盘)
├── registry/               # 私网 registry:2 镜像仓库分层存储目录
├── codex-home/             # 持久化 Codex CLI 登录态 (挂载至 qsuited 容器 /root/.codex，发版重建不掉线)
└── qsuite/                 # QSuite 业务持久化数据根目录 (原样挂载至 qsuited 容器 /data/qsuite)
    ├── .env                # 记录 MASTER_PRIVATE_IP=<主节点VPC私网IP>
    ├── docker-compose.yml  # 由部署流同步自 deploy/docker-compose.master.yml
    ├── qsuited.toml        # 0600 生产主配置
    ├── db/qsuite.db        # 唯一 SQLite 数据库 (直接落宿主机 ext4 云盘，零 overlay2 损耗)
    ├── market/             # 不可变 Parquet 行情快照 (供内网 CAS 流式分发及本机直读)
    ├── cache/              # qdata 增量同步原始抓取缓存
    ├── artifacts/          # 模型、策略与导出报表
    ├── jobs/               # 挖掘任务配置快照与滚动日志
    ├── backups/            # SQLite 每日/每周在线一致性热备
    └── auth_session.key    # 自动生成的 Cookie 签名密钥
```

---

## 2. 主节点首次初始化（Debian / Ubuntu `x86_64`）

### 2.1 挂载 100G 数据盘至 `/data` 并安装 Docker

确认未格式化的数据盘设备名（通常为 `/dev/vdb`，执行前先通过 `lsblk -f` 核对）：

```bash
# 1. 仅限全新空盘执行格式化并挂载至 /data
sudo mkfs.ext4 -F /dev/vdb
sudo mkdir -p /data
sudo mount /dev/vdb /data
UUID=$(sudo blkid -s UUID -o value /dev/vdb)
echo "UUID=${UUID} /data ext4 defaults,noatime,nofail 0 2" | sudo tee -a /etc/fstab

# 2. 可选：若主节点为 2C4G / 2C8G 小内存规格，创建 8G Swap 兜底盘后 qdata 同步峰值
sudo fallocate -l 8G /data/swapfile && sudo chmod 600 /data/swapfile
sudo mkswap /data/swapfile && sudo swapon /data/swapfile
echo "/data/swapfile none swap sw,nofail 0 0" | sudo tee -a /etc/fstab

# 3. 创建持久化目录
sudo mkdir -p /data/docker /data/registry /data/codex-home /data/qsuite
sudo chown -R "$USER:$USER" /data/codex-home /data/qsuite

# 4. 先写入 /etc/docker/daemon.json，将 Docker data-root 指向 /data/docker
sudo mkdir -p /etc/docker
cat <<'EOF' | sudo tee /etc/docker/daemon.json
{
  "data-root": "/data/docker",
  "log-driver": "json-file",
  "log-opts": { "max-size": "50m", "max-file": "3" }
}
EOF

# 5. 通过阿里云内网镜像源安装官方 Docker CE 与 Compose v2 插件（兼容 Debian bookworm/trixie 与 Ubuntu）
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg python3
sudo install -m 0755 -d /etc/apt/keyrings
. /etc/os-release
sudo curl -fsSL "http://mirrors.cloud.aliyuncs.com/docker-ce/linux/${ID}/gpg" -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] http://mirrors.cloud.aliyuncs.com/docker-ce/linux/${ID} ${VERSION_CODENAME} stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo usermod -aG docker "$USER"
sudo systemctl enable --now docker
sudo systemctl restart docker
```

### 2.2 配置主节点 `.env`、`/data/qsuite/qsuited.toml` 与安全组

1. **查看主节点 VPC 私网 IP**（如 `ip -4 addr show eth0`，假设为 `172.16.0.10`），写入 `/data/qsuite/.env`：
   ```bash
   echo "MASTER_PRIVATE_IP=172.16.0.10" > /data/qsuite/.env
   ```
2. **生成高熵 `worker_server.auth_token` 与管理员登录密码哈希**：
   ```bash
   python3 -c 'import secrets; print(secrets.token_hex(32))'
   ```
3. **编写 `/data/qsuite/qsuited.toml` 并收紧权限为 `0600`**：
   ```toml
   [server]
   bind = "0.0.0.0:7878"
   web_dir = "/app/web/dist"

   [auth]
   username = "admin"
   password_hash = "$argon2id$v=19$m=19456,t=2,p=1$..."
   session_ttl_days = 30
   cookie_secure = "auto"
   max_failed_attempts = 5
   lockout_secs = 900
   trust_proxy_headers = false

   [paths]
   home_dir = "/data/qsuite"
   market_read_only = false

   [binaries]
   qworker = "/usr/local/bin/qworker"

   [worker_server]
   # 容器内监听 0.0.0.0:7879，由 docker-compose.yml 严格绑定至宿主机 ${MASTER_PRIVATE_IP}:7879
   bind = "0.0.0.0:7879"
   auth_token = "替换为上方生成的64位随机十六进制字符串"
   heartbeat_interval_secs = 10
   heartbeat_timeout_secs = 30

   [worker]
   # 本机按需兜底 Worker 缓存预算（若主节点降配为 2C4G 且在网页将本机并发设为 0，不会启动本机 Worker）
   idle_timeout_secs = 300
   field_cache_mb = 1024
   dedup_panel_cache_mb = 1024

   [lightgbm]
   library_path = "/usr/local/lib/lib_lightgbm.so"

   [llm.api_keys]
   deepseek = "sk-..."

   [tushare]
   token = "..."

   [scheduler]
   cancel_grace_secs = 15
   shutdown_grace_secs = 300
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
   ```bash
   chmod 600 /data/qsuite/qsuited.toml
   ```
4. **安全组规则核对**：
   - **公网入方向**：仅放行 `TCP 22`（SSH）与 `TCP 7878`（Web 控制台；若后续启用宿主机 Caddy HTTPS 反代，关闭 `7878` 改放行 `80`/`443`）；
   - **VPC 内网入方向**：同一安全组内默认互通；若算力机使用独立安全组，仅对 VPC 私网网段放行主节点的 **`TCP 5000`**（内网镜像拉取）与 **`TCP 7879`**（Worker RPC 与 CAS 行情拉取），**严禁将 `5000` 和 `7879` 暴露至 `0.0.0.0/0` 公网**。

### 2.3 安装宿主机透明 CLI 转发脚本与登录 Codex CLI（可选）

执行仓库内的 [deploy/install-host-clis.sh](../../deploy/install-host-clis.sh)（`sudo bash deploy/install-host-clis.sh`）后，平时 SSH 登录主节点可直接像裸机一样运行 `qdata`、`qsuite`、`qsuited storage check`、`qsuited auth hash-password` 或 `qsuited auth gen-token --name <name> --role research`。

若需在本地外部研究仓库通过 `qsuite` CLI 远程接入云端生产 `qsuited`：
1. 在主节点执行 `qsuited auth gen-token --name agent-research-mac --role research`，将输出的 `[[auth.api_tokens]]` 写入 `/data/qsuite/qsuited.toml` 并重启 `qsuited`；
2. 在本机 `~/.config/qsuite/client.toml`（权限 `0600`）配置 `[profiles.prod]` 的 `url` 与明文 `token`；
3. 在外部研究仓库根目录运行 `qsuite init --study <study> --profile prod`，即可完成 `.qsuite.toml` 生成与配套 `qsuite-strategy-sdk` 同步。

如需接入 OpenAI Codex 套餐额度跑因子挖掘（仅需在主节点登录一次，远程算力机完全不接触 Codex 与任何模型密钥）：

```bash
docker exec -it qsuited codex login --device-auth
docker exec -it qsuited codex login status
```

凭证直接持久化在宿主机 `/data/codex-home`，后续容器发版升级永久保留登录态。

---

## 3. 持续部署与发布运维

运维发布参照 [持续部署与长任务恢复](../design/continuous-release.md)。先用 `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py check` 确定发布目标，目标允许早于远端 `main`。直接提交与普通合并须经 `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py verify --base <base_sha> --target <full_sha> --body-file /absolute/assessment.md` 完成隔离验证。高风险版本须获人工审阅，证据失效不得部署。仅在已获授权且返回 `ready` 时使用 `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py run --deploy --target <full_sha>`，严禁使用钩子。

构建过程在独立发布主机的干净隔离工作区内基于固定提交本地构建，并在构建前后核对目标版本，按环境要求产出或拉取对应远端镜像。变更基础镜像或引入不可逆迁移、协议破坏、数据安全隐患、显著成本及影响不明的提交均属高风险，必须转交唯一人工审阅窗口绑定基线与目标版本后人工裁决，定时会话不得代批。

升级前只读记录任务与节点快照，运行中长任务不阻塞上线且不暂停、不取消、不等待空闲，上线后核验实际版本、健康、节点回连与任务恢复。遇严重不可用、系统性任务失败、数据损坏风险或升级中断时立即暂停后续自动发布并留存现场证据与可回退版本，在独立人工审阅窗口决定处置方案，若存在数据库结构或数据不兼容则严禁盲目回退。

### 本机客户端同步

Release Manager · `--skip-local-cli` · 跳过自动更新本机 qsuite CLI

---

## 4. 弹性云算力自动扩缩容（`[autoscaler.aliyun]`，有任务自动开机、空闲自动归零）

QSuite 支持两种方式扩展远程算力：**全自动按需开退机（推荐）** 与 **手动开启固定算力机**，两者也可混合共存（自动扩缩容在计算缺口时会先扣除已在线的手动节点容量）。

### 4.1 创建阿里云 RAM 最小权限子账号（标签硬隔离防误删主节点）

在阿里云 **访问控制（RAM）** 中：
1. 新建自定义权限策略（如 `QSuiteSpotAutoscalerPolicy`），粘贴以下 JSON（**关键安全边界**：`DeleteInstances` 受资源标签 `qsuite:managed = cloud-worker` 强制约束，该 AccessKey 从云平台 IAM 层面**物理无权释放主节点或其他业务机器**）：
   ```json
   {
     "Version": "1",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": [
           "ecs:DescribeInstances",
           "ecs:DescribeImages",
           "ecs:RunInstances",
           "ecs:TagResources"
         ],
         "Resource": "*"
       },
       {
         "Effect": "Allow",
         "Action": [
           "ecs:DeleteInstances",
           "ecs:DeleteInstance"
         ],
         "Resource": "*",
         "Condition": {
           "StringEquals": {
             "ecs:tag/qsuite:managed": "cloud-worker"
           }
         }
       }
     ]
   }
   ```
2. 新建一个仅勾选「编程访问（OpenAPI 调用）」的 RAM 用户（如 `qsuite-autoscaler`），授予上述自定义策略，保存生成的 `AccessKey ID` 与 `AccessKey Secret`。

### 4.2 在主节点 `/data/qsuite/qsuited.toml` 配置 `[autoscaler]`

在主节点 `/data/qsuite/qsuited.toml`（权限 `0600`）中追加以下配置并重启 `qsuited` 容器（`cd /data/qsuite && docker compose restart qsuited`）：

```toml
[autoscaler]
# 初始开关与上限；启动后可随时在 Web「全站配置 → 弹性云算力」实时修改并持久化
enabled = true
max_instances = 2
idle_shutdown_secs = 600
boot_timeout_secs = 420
reconcile_interval_secs = 20
allow_pay_as_you_go_fallback = true

[autoscaler.aliyun]
access_key_id = "LTAI5t..."
access_key_secret = "替换为 RAM 子账号 Secret"
region_id = "cn-hangzhou"
# 强烈建议填入同一 VPC 下 2~3 个不同可用区的交换机 ID，大幅提升 Spot 抢占成功率
vswitch_ids = ["vsw-可用区A", "vsw-可用区B"]
security_group_id = "sg-与主节点内网5000/7879互通的安全组ID"
master_private_ip = "172.16.0.10"
# master_worker_port = 7879
# 按优先级依次尝试的 x86_64 计算型规格（严禁混填 ARM64 如 c8y）
instance_types = ["ecs.c8a.4xlarge", "ecs.c8i.4xlarge", "ecs.c7.4xlarge"]
# 可选：留空则自动拉取最新阿里云官方 Debian 13/12 镜像（开机走内网源约 40s 完成 Docker 安装并并网）；
# 若填入预装好 Docker 的自定义镜像 ID（如 "m-bp1..."），开机约 12s 即可极速并网
# image_id = "m-bp1..."
system_disk_category = "cloud_essd"
system_disk_size_gb = 40
cas_max_cache_gb = 20
cluster_id = "default"
```

### 4.3 Web 控制台实时热调与生命周期闭环

配置生效后，打开 Web 控制台 **「全站配置 → 弹性云算力」**：
- **按缺口阶梯扩容**：提交挖掘任务、后台因子治理或课题种子筛选后，`qsuited` 自动创建无公网 IP（`0 Mbps`）的云实例（每台打上 `qsuite:managed=cloud-worker` 与 `qsuite:cluster=<cluster_id>` 标签）；优先遍历所有 `机型 × 可用区` 抢购 `SpotAsPriceGo` 抢占式实例，全部缺货且勾选回退时自动启用按量付费兜底；
- **空闲自动归零**：队列跑空且节点连续空闲达到设定分钟数（默认 `10` 分钟）后，自动先发送 `Drain` 排空在途批次，确认零在途后调用 `DeleteInstances` 销毁退费，闲时云算力账单归 **`0`**；
- **一键紧急刹车**：面板支持随时修改最大台数、开关自动扩缩容，或点击 **「排空并释放全部云实例」** 立即暂停买机并在当前批次算完后释放全部托管实例。

---

### 4.4 手动开启固定按量 / Spot 算力机（可选，无需配置阿里云 AK/SK）

如果不启用自动开退机、仅偶尔手动开固定算力机，可在同地域同 VPC 内手动创建 **抢占式（Spot）`x86_64` 计算型实例**（如 `16C32G` 或 `32C64G`，`40G` 系统盘，**不勾公网 IP**）：

#### 1. 算力机一次性初始化（也可制作成预装 Docker 的自定义镜像供 `4.2` 极速拉起）

将以下 `<主节点私网IP>`（如 `172.16.0.10`）与 `<预共享auth_token>` 替换后执行：

```bash
MASTER_IP="172.16.0.10"
WORKER_TOKEN="与主节点 [worker_server].auth_token 相同的密钥"

# 1. 通过阿里云内网源安装 Docker CE 并信任主节点私网镜像仓库（仅限 VPC 内网）
sudo apt-get update && sudo apt-get install -y ca-certificates curl gnupg
sudo install -m 0755 -d /etc/apt/keyrings
. /etc/os-release
sudo curl -fsSL "http://mirrors.cloud.aliyuncs.com/docker-ce/linux/${ID}/gpg" -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] http://mirrors.cloud.aliyuncs.com/docker-ce/linux/${ID} ${VERSION_CODENAME} stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo mkdir -p /etc/docker /etc/qsuite /var/cache/qworker
cat <<EOF | sudo tee /etc/docker/daemon.json
{
  "insecure-registries": ["${MASTER_IP}:5000"],
  "log-driver": "json-file",
  "log-opts": { "max-size": "50m", "max-file": "3" }
}
EOF
sudo apt-get update && sudo apt-get install -y docker-ce docker-ce-cli containerd.io
sudo systemctl enable --now docker
sudo systemctl restart docker

# 2. 写入机型无关的极简 qworker.toml（自动探测全部 CPU 核数与内存，无需手工填槽位数）
cat <<EOF | sudo tee /etc/qsuite/qworker.toml
[node]
master = "${MASTER_IP}:7879"
auth_token = "${WORKER_TOKEN}"

[cas]
cache_dir = "/var/cache/qworker/cas"
max_cache_gb = 20
EOF
sudo chmod 600 /etc/qsuite/qworker.toml
```

#### 2. 启动算力守护服务（支持开机自启、发版自动热升级与关机优雅排空）

将仓库 [deploy/run-remote-worker.sh](../../deploy/run-remote-worker.sh) 放置于 `/usr/local/bin/run-remote-worker.sh`（`chmod 755`），并注册 `systemd` 服务：

```bash
cat <<EOF | sudo tee /etc/systemd/system/qworker.service
[Unit]
Description=QSuite Stateless Compute Worker
After=docker.service network-online.target
Requires=docker.service

[Service]
Type=simple
Environment=MASTER_PRIVATE_IP=172.16.0.10
ExecStart=/usr/local/bin/run-remote-worker.sh
TimeoutStopSec=320
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now qworker.service
```

#### 3. 手动模式扩缩容体验

- **开机自动扩容与接管**：算力机启动后秒级出现在 Web 控制台 **「全站配置 → 算力节点」** 列表中，按上报核数自动扩大集群并发上限并优先接管所有新计算批次（主节点若原本有本机 `qworker` 在跑，空闲 300 秒后会自动退出释放内存）。
- **随时停机释放不丢进度**：任务跑完或想省钱关机时，直接执行 `sudo systemctl stop qworker` 或在阿里云控制台直接停止/释放实例——即便 Spot 实例在计算中途被瞬间回收，`qsuited` 也会将未完子批次自动重派给其他存活节点或主节点本机，**0 Token 浪费、0 任务报错**。

---

## 5. 从旧版裸机 `systemd` 迁移至容器化并降配主节点

若主节点此前按旧版裸机方式运行在 `/data` 上，按以下 4 步可零数据丢失平滑切换：

1. **停用旧裸机服务**：
   ```bash
   systemctl --user disable --now qsuited.service
   ```
2. **调整目录与 `/data/qsuite/qsuited.toml`**：
   - 将 Docker `data-root` 迁入 `/data/docker`（见 `2.1`）；若宿主机已有 `~/.codex` 登录态，执行 `mv ~/.codex/* /data/codex-home/`；
   - 将 `/data/qsuite/qsuited.toml` 中的 `web_dir` 改为 `"/app/web/dist"`、`[binaries].qworker` 改为 `"/usr/local/bin/qworker"`、`[lightgbm].library_path` 改为 `"/usr/local/lib/lib_lightgbm.so"`，并加上 `[worker_server]` 段与 `/data/qsuite/.env`。
3. 首次迁移须先由人工完成环境初始化并验证基线版本记录及镜像 ID 后才能接入自动发布，该过程不会由代码托管服务自动完成。

   - 执行 `sudo bash deploy/install-host-clis.sh` 并运行 `qsuited storage check` 核验数据库与行情快照完整无误。
4. **清理旧编译缓存并按需降配主节点**：
   - 确认运行正常后，可删除旧版云端编译目录 `rm -rf /data/src /data/cargo /data/rustup /data/app` 释放数十 GB 数据盘空间；
   - 若计划将主节点降配至 `2C4G` 纯控制面规格，先在 Web「全站配置」将「本机挖掘并发上限」设为 `0` 保存，随后在阿里云控制台直接执行实例变配降级即可。

---

## 6. 日常运维速查

- **查看主节点容器状态与实时日志**：`docker ps`、`docker logs -f qsuited`
- **巡检数据库与行情快照完整性**：`qsuited storage check`
- **手动生成一致性数据库热备并拉回 Mac 调试**：
  ```bash
  ssh aliyun "qsuited storage backup && ls -t /data/qsuite/backups/daily/*.db | head -n 1"
  rsync -avz --progress aliyun:/data/qsuite/backups/daily/<最新热备>.db /path/to/mac-dev/db/qsuite.db
  ```
- **检查或续期主节点 Codex 登录态**：`docker exec -it qsuited codex login status`
- **查看远程算力机日志**：在算力机执行 `journalctl -u qworker.service -f` 或直接查看 Web 控制台「全站配置 → 算力节点」面板。
