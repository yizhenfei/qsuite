# 阿里云主节点与算力节点部署指南

主节点运行 `qsuited` 和内网镜像库。`qworker` 通过私网领取计算任务。研究机通过 Web 或[远程 CLI](../../README.md#远程研究)访问服务。生产构建与发布通过仓库内的 `scripts/deploy-prod.sh` 执行。

## 主节点准备

由获授权的维护人员准备 Linux x86_64 主机、Docker 与 Compose，确认数据盘挂载和备份可恢复。以 [Compose 模板](../../deploy/docker-compose.master.yml)和[主节点配置样例](../../qsuited.toml.example)为准。迁移已有实例前盘点数据库、行情、CAS、备份和密钥的实际位置。保留原盘，先在隔离环境演练完整恢复。

| 位置 | 用途 |
| --- | --- |
| `/data/qsuite` | 主节点 Compose 目录，容器内同路径挂载。服务显式读取 `/data/qsuite/qsuited.toml` |
| `/data/registry` | 内网镜像库的持久化目录 |
| `<home_dir>/db/qsuite.db` | 业务数据库。活跃 WAL 库使用在线一致性备份 |
| `<home_dir>/blobs/` | 按 SHA-256 分片的模型和指纹。恢复时与引用它们的数据库配套 |
| `<home_dir>/market/` | 默认行情目录，可由 `paths.market_dir` 覆盖 |
| `<home_dir>/logs/tasks/` | 默认任务日志。显式设置 `paths.log_dir` 时检查对应的 `tasks/` 子目录 |

将 `paths.home_dir` 和其他持久目录放入实际挂载范围。配置与凭据只允许服务账户读取。服务日志默认写入标准错误。备份应覆盖数据库和关联 CAS 对象，单独保存活跃行情、配置和必要密钥。参见[存储与轮转](../design/storage-architecture.md)。

## 网络与身份

- 在 Compose 目录的私有 `.env` 中设置 `MASTER_PRIVATE_IP` 为主节点 VPC 网卡地址。容器内 `server.bind` 要能接收转发到 7878 的连接。模板的 HTTP 宿主端默认绑定所有网卡，使用本机反代时设置 `QSUITE_HTTP_BIND=127.0.0.1`，启用 TLS 和 [Web 鉴权](../design/qsuited-auth.md)，禁止公网直连管理端口。
- 内网 `worker_server.bind` 使用容器可监听的 7879 端口。主机只在私网映射该端口，安全组仅放行算力节点。节点 `node.master` 指向主节点私网地址和端口，`auth_token` 与主节点一致。镜像库 5000 仅允许本机回环及受信私网拉取。
- 固定节点按 [qworker 示例](../../qworker.toml.example)配置唯一标识与本地 CAS 缓存，核对协议与构建版本。模型服务凭据仅留在控制面。通过「任务与算力 → 算力集群」检查心跳、资源预算和计算能力。

## 弹性算力与费用

默认关闭自动扩缩容。启用前为弹性实例单独限定云账户权限、地域、网络、实例类型和集群标签。主节点及持久盘不得进入可回收资源范围。在 `autoscaler.aliyun` 中配置资源与凭据，使用前核对实例上限、空闲回收时间、启动超时、积压目标和扩容去抖。

`allow_pay_as_you_go_fallback` 默认开启。若预算仅允许竞价实例，在启用扩容前关闭按量回退并检查生效设置。在「全站配置」核对运行时覆盖，在「任务与算力 → 自动扩缩容」查看请求、退避与回收记录。新增资源须在授权预算内。

## 生产发布与升级检查

1. 在本地提交改动并通过离线校验后，直接执行 `./scripts/deploy-prod.sh`。常用选项包括 `--build-only`（仅构建不传输）、`--full-image`（完整重建 `master-runtime` 与 `worker-runtime` 基础镜像）、`--no-cache`、`--allow-dirty`、`--host <ssh_host>` 与 `--compose-dir <dir>`。
2. 脚本在 Linux x86_64 目标平台增量构建主镜像与 worker 镜像，通过 SSH 传输并在主节点推入 `127.0.0.1:5000`；先推送并校验不可变版本标签，再切换 `latest`、滚动重启 `qsuited`（Compose 的 `stop_grace_period` 为 `330s`，大于服务默认的 `300s` 优雅退出窗口）、核对健康状态与镜像 ID，并执行 OCI Index 安全的双仓库 GC。
3. 升级前后核对健康状态、镜像、节点回连、长任务快照与恢复进度，保留在途任务；健康检查失败时脚本会自动打印最近 `50` 行 `qsuited` 日志。Git 推送仅触发 CI，不会自动部署。
4. 研究机客户端需单独安装或升级（`cargo install --locked --path bins/qsuite`）。
