# QSuite

QSuite 是使用 Rust 开发的量化研究与交易软件，覆盖沪深市场（沪深 A 股、场内 ETF、上证50 / 沪深300 / 中证500 宽基指数）的历史数据采集校验、因子表达与评测、日线事件驱动回测及原生动态库策略执行。

## 核心命令行工具

- **`qdata`**（`bins/qdata`）：离线可复现的历史数据抓取、三源交叉校验、不可变 Parquet 快照发布与全表不变量校验工具。
- **`qfactor`**（`bins/qfactor`）：强类型物理量纲因子表达式检查、SQLite 谱系管理、多基准联动评测及能力自省（`qfactor capabilities --json`）工具。
- **`qbacktest`**（`bins/qbacktest`）：全定点零浮点日线事件驱动回测引擎 CLI，支持原生动态库策略加载、绩效分析与多运行对比。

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
- [LightGBM 因子组合设计](docs/design/factor-combine.md)
- [回测引擎与命令行工具 qbacktest 设计](docs/design/backtest.md)
- [策略回调函数与 SDK API 设计](docs/design/strategy-sdk.md)
- [常驻后台服务 `qsuited` 与 Web 控制台设计](docs/design/qsuited.md)
- [常驻服务数据库与文件存储正式架构设计](docs/design/storage-architecture.md)
- [本地行情数据与聚宽交叉对账设计](docs/design/jq-reconcile.md)

## 使用指南

- [LightGBM 因子组合使用手册](docs/guides/factor-combine.md)

## 工具与维护

- [聚宽交叉对账工具链说明](tools/jq_reconcile/README.md)
- [待办事项](todo.md)
