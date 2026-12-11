# QSuite

QSuite 是使用 Rust 开发的量化研究与交易软件，覆盖沪深市场（沪深 A 股、场内 ETF、上证50 / 沪深300 / 中证500 宽基指数）的历史数据采集校验、因子表达与评测、日线事件驱动回测及原生动态库策略执行。

## 核心命令行工具

- **`qdata`**（`bins/qdata`）：离线可复现的历史数据抓取、三源交叉校验、不可变 Parquet 快照发布与全表不变量校验工具。
- **`qfactor`**（`bins/qfactor`）：强类型物理量纲因子表达式检查、SQLite 谱系管理、多基准联动评测及能力自省（`qfactor capabilities --json`）工具。
- **`qbacktest`**（`bins/qbacktest`）：全定点零浮点日线事件驱动回测引擎 CLI，支持原生动态库策略加载、绩效分析与多运行对比。
- **`qsuited`**（`bins/qsuited`）：常驻后台调度服务、Web 控制台托管、单库 SQLite 自维护（在线热备、WAL 截断、完整性巡检、日志与快照 GC）及 `storage` 运维工具。

## 目标平台

| 用途 | 操作系统 | CPU 架构 |
| --- | --- | --- |
| 运行与验收环境 | Linux | x86_64 |
| 开发环境 | macOS | arm64、x86_64 |

## 设计文档

- [回测历史数据结构设计](docs/design/backtest-data.md)
- [历史数据工具 qdata 设计](docs/design/qdata.md)
- [因子表达与计算设计](docs/design/factor-compute.md)
- [因子评测设计](docs/design/factor-eval.md)
- [因子存储与命令行工具 qfactor 设计](docs/design/factor-store.md)
- [因子定向优化设计](docs/design/factor-optimize.md)
- [回测引擎与命令行工具 qbacktest 设计](docs/design/backtest.md)
- [策略回调函数与 SDK API 设计](docs/design/strategy-sdk.md)
- [常驻后台服务 `qsuited` 与 Web 控制台设计](docs/design/qsuited.md)
- [常驻服务数据库与文件存储正式架构设计](docs/design/storage-architecture.md)
- [本地行情数据与聚宽交叉对账设计](docs/design/jq-reconcile.md)

## 本地常驻与 Worktree 隔离开发

所有可执行程序统一按唯一配置链路查找配置文件：`--config <PATH>` → `QSUITE_CONFIG` → `./qsuited.toml` → `~/.config/qsuite/qsuited.toml` → 系统默认配置（`/etc/qsuite/qsuited.toml` 或 `/usr/local/etc/qsuite/qsuited.toml`）；未找到有效配置时直接报错退出，无隐式默认路径。

- **本机常驻部署与更新**（[`scripts/deploy-local.sh`](scripts/deploy-local.sh)）：
  - 在独立 detached worktree 中拉齐 `main` 分支，编译 release 二进制与 `web/dist`，原子安装至 `~/.local/bin` 与 `~/.local/share/qsuite/web/dist`，并自动平滑重启活跃的 `launchd`（macOS）或 `systemd --user`（Linux）服务；
  - 建议将本机生产配置命名为非默认路径（如 `~/.config/qsuite/prod.toml`）并由服务管理器通过 `--config` 显式传入，避免开发目录误连生产库。
- **开发分支 / Worktree 隔离沙盒**（[`scripts/init-dev-home.sh`](scripts/init-dev-home.sh)）：
  - 在任意开发 worktree 根目录运行，生成已被 `.gitignore` 忽略的 `./.dev-home/` 与 `./qsuited.toml`（默认端口 `127.0.0.1:7879`），命令零参数即可自动命中当前沙盒：
    - `scripts/init-dev-home.sh`：默认只读共享正式行情（`market_read_only = true`，跨平台零拷贝防误写）+ 独立 SQLite 在线热备副本，适合因子、回测、策略与 Web 开发；
    - `scripts/init-dev-home.sh --writable-market`：复制已发布行情快照（`manifest.json` + `data/`）构建独立可写行情目录，适合新行情数据源接入与 `qdata` 联调（需要一并复制 `raw/` 时追加 `--with-raw`）；
    - `scripts/init-dev-home.sh --empty-market`：初始化空的可写行情目录，适合验证从零抓取。

## 工具与维护

- [聚宽交叉对账工具链说明](tools/jq_reconcile/README.md)
- [待办事项](todo.md)
