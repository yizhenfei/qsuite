# QSuite

QSuite 是使用 Rust 开发的量化研究与交易软件。

项目从沪深市场（沪深A股、场内 ETF、宽基指数）历史数据源抓取、清洗与存储起步，逐步构建回测与实盘交易能力。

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
- [本地行情数据与聚宽交叉对账设计](docs/design/jq-reconcile.md)

## 工具与维护

- [聚宽交叉对账工具链说明](tools/jq_reconcile/README.md)
- [待办事项](todo.md)
