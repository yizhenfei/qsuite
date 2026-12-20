# QSuite

QSuite 是使用 Rust 开发的量化研究与交易软件，覆盖沪深市场（沪深 A 股、场内 ETF、上证50 / 沪深300 / 中证500 宽基指数）的历史数据采集校验、因子表达与评测、日线事件驱动回测及原生动态库策略执行。

## 核心命令行工具

- **`qdata`**（`bins/qdata`）：离线可复现的历史数据抓取、三源交叉校验、不可变 Parquet 快照发布与全表不变量校验工具。
- **`qsuite`**（`bins/qsuite`）：面向外部研究仓库与 AI Agent 的统一远程轻量 CLI（零本地数据库/行情依赖），通过 Bearer API Token 对接远程 `qsuited`，覆盖能力自省、SDK 源码同步、Study 管理、因子检查/入库/评测、`curate`、因子集与 LightGBM 组合、声明式 Rust 策略推送/编译及课题回测归因。
- **`qsuited`**（`bins/qsuited`）：常驻后台调度服务、Web 控制台托管、内网算力集群调度与 CAS 行情分发、在线 Rust 策略编译、单库 SQLite 自维护（在线热备、WAL 截断、完整性巡检、日志与快照 GC）及 `storage`/`auth` 运维工具。
- **`qworker`**（`bins/qworker`）：无状态纯计算工作节点（零数据库与外部密钥依赖），内置跨任务共享行情引擎、去重面板缓存、本地磁盘 CAS 按需行情缓存与策略插件进程外自省（`inspect-strategy`），支持本机按需托管与跨机弹性扩容。

## 目标平台

| 用途 | 操作系统 | CPU 架构 |
| --- | --- | --- |
| 运行与验收环境 | Linux | x86_64 |
| 开发环境 | macOS | arm64、x86_64 |

## 设计文档

- [回测历史数据结构设计](docs/design/backtest-data.md)
- [历史数据工具 qdata 设计](docs/design/qdata.md)
- [Tushare Pro 基本面与资金面扩展数据设计](docs/design/tushare-datasets.md)
- [Tushare Pro Phase 2 事件驱动、指数权重与 ETF 份额扩展数据设计](docs/design/tushare-phase2.md)
- [因子表达与计算设计](docs/design/factor-compute.md)
- [因子评测设计](docs/design/factor-eval.md)
- [因子存储与命令行工具 qfactor 设计](docs/design/factor-store.md)
- [因子定向优化设计](docs/design/factor-optimize.md)
- [LightGBM 因子组合设计](docs/design/factor-combine.md)
- [GRU 时序神经网络因子挖掘设计](docs/design/gru-mining.md)
- [研究课题（Study）与可配置「样本段 × 研究环节」架构设计](docs/design/study-workflow.md)
- [回测引擎与命令行工具 qbacktest 设计](docs/design/backtest.md)
- [策略回调函数与 SDK API 设计](docs/design/strategy-sdk.md)
- [全局策略库、在线 Rust 策略编译与课题策略回测工作台设计](docs/design/strategy-workbench.md)
- [常驻后台服务 `qsuited` 与 Web 控制台设计](docs/design/qsuited.md)
- [`qworker` 无状态纯算力节点与分布式算力集群设计](docs/design/qworker.md)
- [`qsuited` 内置单用户登录与远程访问鉴权设计](docs/design/qsuited-auth.md)
- [外部策略研究仓库远程接入与统一 CLI（`qsuite`）架构设计](docs/design/external-repo-cli.md)
- [常驻服务数据库与文件存储正式架构设计](docs/design/storage-architecture.md)
- [本地行情数据与聚宽交叉对账设计](docs/design/jq-reconcile.md)

## 使用指南

- [QSuite 角色协作指南](docs/guides/agent-workflow.md)
- [LightGBM 因子组合使用手册](docs/guides/factor-combine.md)
- [GRU 时序因子训练与挖掘使用手册](docs/guides/gru-mining.md)
- [阿里云 ECS 部署与 Mac 协同开发指南](docs/guides/aliyun-deploy.md)

## 本地运行与隔离开发

所有命令行工具共用同一套配置查找顺序：`--config` → `QSUITE_CONFIG` → `./qsuited.toml` → `~/.config/qsuite/qsuited.toml` → 系统配置。找不到配置直接退出，不会隐式创建数据目录。

### 本机常驻部署

生产常驻建议将配置文件放到非默认路径（如 `~/.config/qsuite/prod.toml`）并由 `launchd` / `systemd` 通过 `--config` 显式传入，避免开发目录误连生产库。

```bash
scripts/deploy-local.sh
```

脚本会在独立构建目录编译 `main` 的 release 二进制与前端，原子安装至 `~/.local/bin` 与 `~/.local/share/qsuite/web/dist`，并平滑重启后台 `qsuited`。

### 分支 / Worktree 隔离沙盒

在任意开发 worktree 根目录执行即可生成 `./.dev-home/` 与 `./qsuited.toml`（均已加入 `.gitignore`，默认监听 `127.0.0.1:7879`）：

| 命令 | 适用场景 | 行情与数据库策略 |
| --- | --- | --- |
| `scripts/init-dev-home.sh` | 因子、回测、策略与 Web 开发 | 只读共享正式行情 + 独立热备库 |
| `scripts/init-dev-home.sh --writable-market` | 新行情接入与 `qdata` 联调 | 复制已发布行情（独立可写）+ 独立热备库 |
| `scripts/init-dev-home.sh --empty-market` | 从零抓取联调 | 空可写行情目录 + 独立热备库 |

## 工具与维护

- [聚宽交叉对账工具链说明](tools/jq_reconcile/README.md)
- [待办事项](todo.md)
