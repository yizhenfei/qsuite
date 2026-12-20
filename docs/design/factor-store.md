# 因子存储与命令行工具 `qfactor` 设计

> **部分设计已被替代**。旧本地命令与任务提交方式以[远程 CLI](external-repo-cli.md)、[控制面与恢复](control-plane-and-recovery.md)、[组合使用指南](../guides/factor-combine.md)为准。历史示例仅供追溯。

本文档定义 QSuite 因子存储库（`crates/qsuite-factor-store`）与命令行工具 `qfactor`（`bins/qfactor`）的职责边界、SQLite 表结构与父子谱系约束、因子状态流转规则，以及两步式创建评测与标准输入（`stdin`）命令行交互规范。因子语法与公式指纹遵循[因子表达与计算设计](factor-compute.md)，模拟流程与指标公式遵循[因子评测设计](factor-eval.md)。

## 设计状态与变更约定

本文档记录因子持久化存储与 `qfactor` 工具当前确定的工程方案。后续在实现或使用过程中，若发现数据库表结构、状态规则或命令行选项需要调整，应先提出修改建议与原因，**经用户确认后再修改文档与代码**。

## 1. 定位与 Workspace 模块划分

因子系统采用职责解耦的三层库加单命令行入口组织，全部离线运行（不发起外部网络请求），与数据采集工具 `qdata` 互不依赖：

| Crate 路径 | 类型 | 依赖的内部包 | 职责说明 |
| --- | --- | --- | --- |
| `crates/qsuite-factor` | Library | `qsuite-core` | 纯公式 TOML 解析、规范化指纹 `expr_hash` / `canonical_hash` 计算、物理量纲类型检查与面板算子求值（见[因子表达与计算设计](factor-compute.md)）。 |
| `crates/qsuite-factor-types` | Library | `qsuite-core`, `qsuite-factor`（可选 `qsuite-llm-client`） | 因子评测报告、去重指纹、LightGBM 组合规格、挖掘策略配置（`MineConfig`）及回测存储输入的纯数据契约层，切断存储层对重计算引擎的反向依赖。 |
| `crates/qsuite-eval` | Library | `qsuite-core`, `qsuite-data-engine`, `qsuite-factor`, `qsuite-factor-types` | 股票池过滤、WorldQuant 六步多头超额模拟、五分组对照、Rank 指纹相关性去重及 IC/IR 与组合绩效统计（见[因子评测设计](factor-eval.md)）。 |
| `crates/qsuite-factor-store` | Library | `qsuite-core`, `qsuite-factor`, `qsuite-factor-types`, `qsuite-storage` | 纯 SQLite 持久化层（`rusqlite` 启用 `bundled`），管理因子定义、父子演化谱系、研究课题（Study）边界、精选元数据与历次评测成绩记录，零计算引擎与 Parquet 依赖。 |
| `crates/qsuite-research` | Library | `qsuite-core`, `qsuite-data-engine`, `qsuite-factor`, `qsuite-eval`, `qsuite-factor-types`, `qsuite-factor-store`, `qsuite-worker-proto` | 编排基于 `KernelBackend`（远程无状态 `qworker` 集群或本地离线会话）的因子库全局精选（Curation）与研究课题种子批跑（Study Seed）工作流。 |
| `bins/qfactor` | Binary | `qsuite-core`, `qsuite-store`, `qsuite-data-engine`, `qsuite-factor`, `qsuite-eval`, `qsuite-combine`, `qsuite-factor-store`, `qsuite-research` | 基于 `clap` 解析命令行参数与配置，编排静态检查、因子创建、课题管理、精选批跑、回测评测、模型组合及排行榜查询。 |

## 2. SQLite 存储规范与表结构

### 2.1 连接配置与版本管理

因子及相关评测数据保存在 QSuite 统一的本地 SQLite 数据库文件 `qsuite.db` 中（默认保存目录为当前目录 `.`，即 `./qsuite.db`，后续其他业务模块表共享同一数据库文件；目录或文件不存在时在首次写操作时自动创建初始化）：

- 每次打开读写连接必须执行：`PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;`；
- 使用 `PRAGMA user_version` 维护全局单调递增的 Schema 迁移版本号（当前版本为 `1`）：写连接初始化时若库内 `user_version` 低于程序版本，在单事务内按序执行未应用的增量建表脚本并推进版本号；打开连接时若库内 `user_version` 高于当前程序支持版本，立即报错拒绝旧版程序降级读写。

### 2.2 因子模块表定义

因子模块在 `qsuite.db` 中维护以下三张表，将“因子定义与状态”、“父子演化关系”和“多环境评测成绩”分离存储：

```sql
-- 1. 因子定义与状态主表
CREATE TABLE factors (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT UNIQUE,
    description TEXT,
    expr_toml   TEXT NOT NULL,
    expr_hash   TEXT NOT NULL UNIQUE,
    status      TEXT NOT NULL CHECK (status IN ('draft', 'evaluated', 'accepted', 'rejected')),
    status_note TEXT,
    source      TEXT NOT NULL CHECK (source IN ('manual', 'llm')),
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

-- 2. 因子父子演化关系表（有向无环图 DAG）
CREATE TABLE factor_parents (
    child_id    INTEGER NOT NULL REFERENCES factors(id),
    parent_id   INTEGER NOT NULL REFERENCES factors(id),
    PRIMARY KEY (child_id, parent_id),
    CHECK (parent_id < child_id)
);

CREATE INDEX idx_factor_parents_parent ON factor_parents(parent_id);

-- 3. 因子历次评测成绩表（1 个因子对应多条不同条件下的评测记录）
CREATE TABLE factor_evals (
    id                       INTEGER PRIMARY KEY AUTOINCREMENT,
    factor_id                INTEGER NOT NULL REFERENCES factors(id),
    eval_config_hash         TEXT NOT NULL,
    -- 评测条件与数据快照水位线
    data_latest_date         TEXT NOT NULL,
    start_date               TEXT NOT NULL,
    end_date                 TEXT NOT NULL,
    trading_days             INTEGER NOT NULL,
    universe                 TEXT NOT NULL,
    min_list_days            INTEGER NOT NULL,
    neutralize               TEXT NOT NULL,
    exec_price               TEXT NOT NULL,
    truncation               REAL NOT NULL,
    decay                    INTEGER NOT NULL,
    booksize                 REAL NOT NULL,
    ic_horizon               INTEGER NOT NULL,
    param_overrides_json     TEXT NOT NULL,
    -- IC 与 Rank IC 统计指标
    ic_periods               INTEGER NOT NULL,
    ic_mean                  REAL,
    ic_std                   REAL,
    ic_ir                    REAL,
    ic_ann_ir                REAL,
    ic_t_stat                REAL,
    ic_win_rate              REAL,
    rank_ic_mean             REAL,
    rank_ic_std              REAL,
    rank_ic_ir               REAL,
    rank_ic_ann_ir           REAL,
    rank_ic_t_stat           REAL,
    rank_ic_win_rate         REAL,
    -- 多头超额模拟核心指标
    excess_pnl               REAL NOT NULL,
    total_excess_return      REAL NOT NULL,
    ann_excess_return        REAL NOT NULL,
    ann_raw_return           REAL NOT NULL,
    ann_excess_vol           REAL,
    ir                       REAL,
    max_drawdown             REAL NOT NULL,
    max_dd_days              INTEGER NOT NULL,
    calmar                   REAL,
    win_days_ratio           REAL NOT NULL,
    fitness                  REAL,
    -- 持仓覆盖、换手与受限指标
    avg_long_count           REAL NOT NULL,
    avg_pool_count           REAL NOT NULL,
    one_sided_turnover       REAL,
    two_sided_turnover       REAL,
    margin_bps               REAL,
    limit_up_blocked_count   INTEGER NOT NULL,
    limit_up_blocked_ratio   REAL NOT NULL,
    limit_down_blocked_count INTEGER NOT NULL,
    suspended_blocked_count  INTEGER NOT NULL,
    -- 五分组单调性指标（传 --no-quantiles 时为空）
    monotonicity_corr        REAL,
    top_bottom_spread_ann    REAL,
    -- 分年度明细与五组详情 JSON
    detail_json              TEXT NOT NULL,
    evaluated_at             TEXT NOT NULL,
    UNIQUE (factor_id, eval_config_hash)
);

CREATE INDEX idx_factor_evals_factor ON factor_evals(factor_id);
CREATE INDEX idx_factor_evals_universe_ir ON factor_evals(universe, ir DESC);
CREATE INDEX idx_factor_evals_universe_fitness ON factor_evals(universe, fitness DESC);
```

关键字段约束：

- `factors.name`：可选唯一英文标识（允许为 `NULL`；非空时仅允许小写英文字母、数字与下划线且首字符为字母，不能为纯数字以免与整数 `id` 混淆）。
- `factors.expr_hash`：由 `qsuite-factor` 计算的 64 位十六进制规范化公式指纹，`UNIQUE` 约束阻止数学逻辑完全等价的公式重复创建。
- `factor_parents`：多对多父子关系表。根因子（全新独立假设）不写入行；基于单个父因子局部修改的子因子写入 1 行；融合多个父因子的组合子因子写入多行。由于父因子必先于子因子创建且 `AUTOINCREMENT` 主键严格递增，`CHECK (parent_id < child_id)` 在数据库层保证整个谱系图天然无环，可通过 `WITH RECURSIVE` 查询完整祖先链或衍生子树。
- `factor_evals.detail_json`：保存 `yearly_breakdown` 分年度数组与 `Q1`–`Q5` 各组完整指标 JSON。相同 `(factor_id, eval_config_hash)` 重复运行评测时，使用 `INSERT ... ON CONFLICT DO UPDATE` 幂等刷新该条记录。

## 3. 公式不可变性与状态流转

### 3.1 公式不可变约束

因子一旦通过 `create` 写入 `factors` 表，其 `expr_toml` 与 `expr_hash` 即锁定不可修改，确保 `factor_evals` 中关联的所有历史成绩永远与该因子的公式严格一致。对现有因子做算子或参数结构修改时，须通过 `create --parent <ID>` 创建新因子；仅 `name`、`description`、`status` 与 `status_note` 允许后续更新。

### 3.2 四态生命周期规则

`factors.status` 包含四个受控状态：

1. `draft`（草稿待测）：因子刚通过 `create` 入库、尚未运行任何绑定评测时的初始状态。
2. `evaluated`（已出成绩）：至少完成过一次绑定评测，等待人工审阅或后续迭代。当状态为 `draft` 的因子完成 `qfactor eval <ID>` 时，在同一事务内自动将状态更新为 `evaluated`；若因子当前已处于 `accepted` 或 `rejected`，补跑其他股票池或时间区间的评测仅新增 `factor_evals` 记录，不覆盖原有定级状态。
3. `accepted`（采纳有效）：经审阅确认有效、纳入正式候选池的因子（要求名下至少存在一条 `factor_evals` 记录，禁止将从未评测的 `draft` 因子直接标记为 `accepted`）。
4. `rejected`（淘汰留档）：效果不达标或逻辑证伪的因子，保留公式、历史成绩与 `status_note` 淘汰原因，供后续人工复盘或自动挖掘避坑参考。

## 4. `qfactor` 命令行接口规范

### 4.1 全局参数与输入流规则

全局选项：

- `--data-root <PATH>`（环境变量 `QSUITE_DATA_ROOT`，默认 `./data`）：本地历史行情根目录（只读消费 `<data_root>/manifest.json`）。
- `--db <DIR>`（环境变量 `QSUITE_DB`，默认 `.`）：QSuite 本地 SQLite 数据库保存目录，实际读写 `<DIR>/qsuite.db`。

文件与标准输入（`stdin`）统一读取规则：

- `check`、`create` 与匿名 `eval` 均支持从文件或 `stdin` 读取 UTF-8 因子 TOML 定义；
- 当省略文件/目标参数或显式传入 `-` 时进入 `stdin` 读取分支：读取前先调用 `std::io::stdin().is_terminal()` 检测标准输入——若当前绑定在交互式终端（无管道与重定向输入）或读入内容去除空白后为空，立即打印用法错误并以退出码 `1` 退出，避免命令无提示阻塞挂起。
- 对已入库因子的引用 `<TARGET>` 同时支持传入正整数 `id`（如 `15`）或非空唯一 `name`（如 `upper_shadow_rev`）。

### 4.2 子命令定义

#### 1. `qfactor check [<FACTOR_FILE>]`

纯离线语法与表达式类型检查，不读写 `--db` 与 `--data-root`：

- 传入 `<FACTOR_FILE>` 时读取指定文件；省略或传入 `-` 时从 `stdin` 读取因子 TOML。
- `--param <KEY=VALUE>`（可重复指定）：验证参数覆盖合法性并代入检查。
- 输出：打印计算出的 `expr_hash`、各步骤推导出的 `(数据形态, 值类型)` 及所需历史预热交易日数 $W$。

#### 2. `qfactor create [<FACTOR_FILE>]`

第一步操作：校验并注册新因子入库（初始状态 `draft`），不加载行情数据：

- 传入 `<FACTOR_FILE>` 时读取指定文件；省略或传入 `-` 时从 `stdin` 读取因子 TOML。
- 选项：
  - `--name <NAME>`：可选唯一英文标识；
  - `--desc <TEXT>`：可选文字说明或演化修改原因；
  - `--parent <TARGET>`（可重复指定）：指定一个或多个已入库父因子的 `id` 或 `name`；
  - `--source <manual|llm>`：来源标记（默认 `manual`）。
- 行为：执行静态类型检查；计算 `expr_hash`（若库内已存在相同 `expr_hash`，向标准错误输出既有因子的 `id` 并以退出码 `2` 退出）；校验全部 `--parent` 存在后，在单事务内插入 `factors` 与 `factor_parents`，标准输出打印新分配的整数 `id` 与 `expr_hash`。

#### 3. `qfactor eval [<TARGET>]`

第二步操作（或匿名沙盒评测）：加载本地行情执行因子求值、IC 统计与 WorldQuant 多头超额模拟：

- **两种输入与持久化模式**：
  1. **指定 `<TARGET>`（已入库因子评测模式）**：按 `<ID>` 或 `<NAME>` 从 `--db` 读取 `expr_toml` 执行评测，完成后在单事务内将成绩写入 `factor_evals` 表并按 3.2 节规则更新 `factors.status`；
  2. **省略 `<TARGET>` 或传入 `-`（匿名 `stdin` 沙盒模式）**：直接从 `stdin` 读取因子 TOML 执行一次性内存评测，终端打印报告并支持导出文件，**不创建、不读取也不修改 `--db` 数据库文件**。
- 模拟与导出选项：

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `--start <YYYY-MM-DD>` | 必填 | 评测起始日期（自动对齐至该日或之后首个开市交易日）。 |
| `--end <YYYY-MM-DD>` | `manifest.json` 的 `latest_trade_date` | 评测结束日期（自动对齐至该日或之前最近开市交易日，不得超出 `latest_trade_date`）。 |
| `--universe <SPEC>` | `000300.SH` | 评测股票池，支持宽基指数代码（如 `000300.SH`）、`all-stock` 或 `all-etf`。 |
| `--min-list-days <DAYS>` | `60` | 使用 `all-stock` 或 `all-etf` 时要求的最低已上市自然天数。 |
| `--neutralize <MODE>` | 股票池 `sector` / ETF 池 `market` | 中性化与基准均值对齐方式：`sector`（申万一级行业）、`industry`（申万二级行业）、`market`（全池）或 `none`（对 `all-etf` 传入 `sector`/`industry` 直接报参数错误）。 |
| `--exec-price <MODE>` | `open` | 换仓与结算基准价模式：`open`（开盘对开盘）或 `vwap`（全天成交均价对均价）。 |
| `--truncation <WEIGHT>` | `0.08` | 单票最大权重截断阈值 $\tau \in [0.0, 0.5]$（`0` 表示不截断）。 |
| `--decay <DAYS>` | `0` | 线性时间衰减窗口天数（`0` 或 `1` 表示不衰减，最大 `60`）。 |
| `--booksize <YUAN>` | `10000000` | 固定多头名义本金 $B$（元）。 |
| `--ic-horizon <DAYS>` | `1` | 统计 IC / Rank IC 的远期持有交易日数 $\Delta$（取值 `1..=60`）。 |
| `--param <KEY=VALUE>` | 无 | 覆盖因子 `[params]` 中的同名参数值（可多次传入）。 |
| `--no-quantiles` | `false` | 跳过 `Q1`–`Q5` 五分组对照模拟。 |
| `--json <OUT_PATH>` | 无 | 将完整结构化 `FactorEvalReport` 写入指定 JSON 文件。 |
| `--daily-csv <OUT_PATH>` | 无 | 导出逐日模拟明细 CSV（含日期、当日超额 PnL、累计超额 PnL、当日裸 PnL、单边换手率、多头持仓只数、候选池总只数）。 |
| `--ic-csv <OUT_PATH>` | 无 | 导出每期观察日的样本数、线性 IC 与 Rank IC 明细 CSV。 |

#### 4. `qfactor list`

离线查询 `--db` 打印因子列表与核心指标排行：

- 过滤与排序选项：`--status <draft|evaluated|accepted|rejected>`、`--universe <SPEC>`（筛选指定股票池下的评测记录，未指定时取最新一条评测）、`--sort <ir|fitness|rank_ic_ir|id>`（默认 `id`）、`--limit <N>`（默认 `50`）、`--json`（以 JSON 数组输出）。
- 表格列：`ID`、`Name`、`Status`、`Parents`、`Universe`、`Period`、`RankIC`、`ICIR(Ann)`、`Returns`、`Sharpe(IR)`、`Turnover`、`Drawdown`、`Margin`、`Fitness`。

#### 5. `qfactor show <TARGET>`

离线查询并展示单个因子的完整档案（支持 `--json` 输出结构化对象）：

- 基础信息：`id`、`name`、`status`、`status_note`、`source`、`expr_hash`、创建与更新时间、`description` 及完整 `expr_toml` 原文；
- 演化谱系：直接父因子列表（`Parents`）与直接子因子列表（`Children`），附各关联因子的 `status` 与代表 `IR` / `Fitness`；
- 历次评测记录：名下所有 `factor_evals` 记录的环境参数与核心成绩对比表。

#### 6. `qfactor status <TARGET> <NEW_STATUS>`

更新已入库因子的状态或文字元数据：

- `<NEW_STATUS>`：目标状态（`draft`、`evaluated`、`accepted`、`rejected`）；
- 可选附加更新项：`--note <TEXT>`（更新 `status_note`）、`--name <NAME>`（设置或修改唯一名称）、`--desc <TEXT>`（补充或修改说明文字）。

### 4.3 `eval` 终端报告结构与进程退出码

`qfactor eval` 在标准输出依次打印五个纯文本摘要表：

1. **模拟配置概况**：因子标识（已入库 `#ID` 或 `stdin` 匿名标识与 `expr_hash` 前 16 位）、生效参数表、评测区间与持仓交易日数、预热天数、股票池、成交价模式、中性化模式、截断阈值、衰减天数与固定本金；
2. **IC 与 Rank IC 统计**：前瞻天数 $\Delta$、有效统计期数、均值、标准差、单期 ICIR、年化 ICIR、$t$ 统计量与正值胜率；
3. **多头超额模拟绩效与年度明细表**：全区间汇总（累计超额 PnL、年化超额收益率及裸多头年化对照、年化超额波动率、超额 IR/Sharpe、最大超额回撤、最长回撤天数、Calmar、日胜率、Fitness、日均 `Long / Pool Count`、日均单边/双边换手率、`margin_bps`）及同构分年度明细表（`Year | Long/Pool | Excess PnL | Returns | Sharpe(IR) | Turnover | Drawdown | Margin | Fitness`）；
4. **`Q1`–`Q5` 分组单调性**（未传 `--no-quantiles` 时）：五组年化超额收益率、超额 IR、`Q1 - Q5` 年化差值与等级单调相关系数；
5. **交易受限统计**：涨停受阻次数与金额占比、跌停受阻次数、停牌受阻次数。

进程退出码约定：

- `0`：子命令正常完成；
- `1`：命令行参数非法、省略输入参数但 `stdin` 为交互式空终端、目标因子 `<TARGET>` 或 `--parent` 不存在，或非法状态流转（如将无成绩的 `draft` 标为 `accepted`）；
- `2`：因子 TOML 读取失败、语法或类型检查不通过，或 `create` 时 `expr_hash` / `name` 与库内既有记录重复冲突；
- `3`：本地 `<data_root>` 行情数据集缺失/校验异常、评测日期越界，或 SQLite 数据库版本不兼容/读写失败。
