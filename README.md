# QSuite

QSuite 面向沪深 A 股、场内 ETF、宽基指数以及加密货币（币安现货与 U 本位永续合约）双市场研究。用 Web 控制台或远程 `qsuite` 客户端管理研究课题，在同一课题下完成因子挖掘、组合训练和策略回测。

## 远程研究

在研究机安装客户端即可连接已有服务。使用管理员分配的最小权限令牌，通过本机受保护的 `~/.config/qsuite/client.toml` 或环境变量 `QSUITE_URL`、`QSUITE_TOKEN` 提供连接信息。地址填写服务根地址，客户端会追加 `/api/`。不要把令牌写入项目配置、命令历史或日志。

```bash
cargo install --locked --path bins/qsuite
qsuite auth whoami
qsuite capabilities --json
qsuite study list
```

从列表中选择课题，使用 `--study` 或 `QSUITE_STUDY` 指定。项目内的 `.qsuite.toml` 可保存 `profile`、`study` 和 `sdk_dir`。进入 Web「研究课题」核对当前样本段及已解锁环节，再发起训练或回测。

| 研究环节 | 操作指南 |
| --- | --- |
| 因子挖掘 | [GRU 训练与搜索](docs/guides/gru-mining.md) · [研究指标](docs/guides/factor-research-metrics.md) |
| 因子合成 | [LightGBM 因子组合](docs/guides/factor-combine.md) |
| 策略回测 | [多相位扫描](docs/guides/backtest-phase-sweep.md) · [结果导出](docs/guides/backtest-export.md) |

## 目标平台

| 用途 | 操作系统 | CPU 架构 |
| --- | --- | --- |
| 运行、CI 与验收 | Linux | x86_64 |
| 开发 | Linux、macOS | Linux x86_64，macOS arm64 或 x86_64 |

## 服务与隔离开发

- `qsuited` 提供 Web、HTTP API、任务调度和 SQLite 持久化。配置见 [qsuited.toml.example](qsuited.toml.example)。
- `qworker` 执行计算任务，在节点内复用行情和去重缓存。远端节点通过内网接入，配置见 [qworker.toml.example](qworker.toml.example)。
- `qdata` 负责行情采集、离线构建、校验与不可变快照发布。

本地开发使用独立 worktree。先准备指向**非生产测试数据**的源配置，再按场景初始化隔离区。`--source-config` 显式绑定源文件，省略它会查找用户目录下的配置。已有沙盒时不要覆盖。

```bash
cargo build --locked --bin qsuited --bin qworker
QSUITE_BIN_DIR="${CARGO_TARGET_DIR:-target}/debug" scripts/init-dev-home.sh --source-config "$TEST_CONFIG"
```

脚本生成 `.dev-home/` 和 `qsuited.toml`，默认监听 `127.0.0.1:7879`，共享只读行情并复制热备数据库与 CAS 对象。行情写入测试加 `--writable-market`，空行情和空数据库加 `--empty-market --empty-db`。启动服务时显式指定沙盒配置。详见[对账工具](tools/jq_reconcile/README.md)。

## 工单与发布

### Shell 脚本检查

本地 QA 需要 ShellCheck（macOS: `brew install shellcheck`，Debian/Ubuntu: `sudo apt-get install shellcheck`）。CI 在 `guards` 作业中检查并按需安装。

- `scripts/qa-check.sh shell`：检查 `scripts/`、`deploy/`、`infra/devbox/` 下的 Shell 脚本及部署脚本内嵌远端/容器片段；语法错误、error/warning 或工具异常阻断 QA，info/style 仅提示。
- `scripts/qa-check.sh shell-review`：额外报告被掩盖的退出码与 `set -e` 失效风险（仅建议复核）。
- `scripts/qa-check.sh guards`：包含默认 Shell 检查、架构不变量与离线回归测试。

[角色协作](docs/guides/agent-workflow.md) · [DevBox 自动化](docs/design/devbox-automation.md) · [搭建与迁移](docs/guides/devbox-setup.md) · [日常运维](docs/guides/devbox-operations.md)

工单研发在独立分支完成自测后交给 QA。QA 验证精确合并结果。推送只触发 CI，生产发布由 Release Manager 依据[持续部署与长任务恢复](docs/design/continuous-release.md)执行。主节点、网络和扩容配置见[阿里云部署指南](docs/guides/aliyun-deploy.md)。

## 设计索引

| 领域 | 设计 |
| --- | --- |
| 任务与算力 | [总体模型](docs/design/task-compute-model.md) · [Design 01 计量与调度](docs/design/compute-accounting-and-scheduler.md) · [Design 02 快照与等价性](docs/design/snapshot-isolation-and-equivalence.md) · [Design 03 控制面与恢复](docs/design/control-plane-and-recovery.md) |
| 访问与存储 | [远程 CLI](docs/design/external-repo-cli.md) · [鉴权](docs/design/qsuited-auth.md) · [持久化与备份](docs/design/storage-architecture.md) |
| 数据 | [历史行情](docs/design/backtest-data.md) · [采集](docs/design/qdata.md) · [Tushare 一期](docs/design/tushare-datasets.md) · [二期](docs/design/tushare-phase2.md) · [交叉对账](docs/design/jq-reconcile.md) · [加密货币多市场](docs/design/crypto-market.md) |
| 因子 | [计算](docs/design/factor-compute.md) · [评测](docs/design/factor-eval.md) · [优化](docs/design/factor-optimize.md) · [LightGBM](docs/design/factor-combine.md) · [GRU](docs/design/gru-mining.md) |
| 策略与研究 | [课题工作流](docs/design/study-workflow.md) · [加密货币研究手册](docs/guides/crypto-research.md) · [策略 SDK](docs/design/strategy-sdk.md) · [策略工作台](docs/design/strategy-workbench.md) · [聚宽对账](tools/jq_reconcile/README.md) · [加密对账](tools/crypto_reconcile/README.md) · [待办](todo.md) |
