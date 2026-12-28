# 多相位回测与持仓归因

## 比较调仓起点

在已选课题的当前解锁段内执行回测。下面的例子使用工作区已有策略 `periodic` 和绑定到 `signal` 的因子 123。

```sh
qsuite backtest run --strategy periodic --factor signal=123 --param rebalance_days=5 --phase-sweep 5 --wait --json
```

`--phase-sweep` 取 2 至 20。每个相位各计一次普通回测。若希望覆盖所有调仓起点，扫描数与策略周期取相同值。D 个交易日、N 个相位时每个窗口有 D−N+1 日，至少两日。窗口逐交易日平移，各自从索引零开始。按固定自然日期下单的策略可能在不同窗口选中相同的调仓日。显式日期仍受样本段限制。

省略 `--wait` 时返回组号和任务清单。用 `qsuite backtest logs TASK_ID` 查看单个任务，用 `qsuite backtest cancel TASK_ID` 取消该成员。扫描有失败成员时保留已归档的运行，不输出不完整的汇总。行情修订变更后须在一致快照上重新发起扫描。指定名称时各运行名追加 `-p00`、`-p01` 等后缀。

等待完成后查看 `phase_sweep_summary.phases`。每项包含偏移、任务与运行编号、起止日、收益和风险指标以及持仓归因。`statistics` 分指标统计有效样本数、均值、总体标准差、极值、对应偏移及极差，空值不参与计算。最佳与最差相位按年化收益排序，同分取较小偏移。收益率 0.04 表示 4%。

## 分桶滚动调仓

```sh
qsuite strategy init strategies/rolling --template factor_topk_staggered
cargo check --offline --manifest-path strategies/rolling/Cargo.toml
qsuite strategy push strategies/rolling --compile --wait
qsuite backtest run --strategy rolling --factor signal=123 --param rebalance_days=5 --param top_k=20 --holdings-attribution --wait --json
```

首日积累信号，次日起按前一日评分在开盘轮换一个桶。周期为 1 至 252 个交易日，默认 5 日。每桶选取最多 `top_k` 只证券，默认 20 只。总目标仓位 `max_total_weight_bps` 默认 9500 即 95%，按桶等分。不同桶可持有同一证券。锁定持仓占用额度，未成交或部分成交以实际股数为准。涨跌停、手数限制、成交量和费用都可能让实际权重偏离目标。

## 解释归因结果

扫描自动开启归因。普通运行可加 `--holdings-attribution`，归档后用 `qsuite backtest show RUN_ID --json` 查看 `summary.holdings_attribution`。

- 非空仓日等权，日内按持仓市值加权。`cap_weights` 依次为流通市值低于 50、50 至不足 200、200 至不足 500 和至少 500 亿元的仓位占比。未知部分计入覆盖缺口，四档之和等于流通市值覆盖率。
- 行业统计按当日匹配的申万一级分类，可能含[静态回填](../design/qdata.md#5-securityindustry证券申万行业分类)。日均前三、单行业峰值以全部持仓为分母。结合行业覆盖率判断缺失影响。
- 流动性按含当日的 20 个交易日平均成交额计算，单位万元。停牌计零，历史不足留空。日内加权均值和分位数仅用有效观测。
- 容量取各票各日的参与率上限乘日均成交额，除以双边成交额占期初权益比例，再取全期最小。默认参与率 10%。清仓成交也约束容量。观察 `capacity_limit_symbol` 和 `capacity_limit_date` 定位约束。无交易、关闭参与率或数据不足时查看 `capacity_unavailable`。
- `index_exposures` 按 000300.SH、000852.SH 列出有效配对数、相关系数和 Beta。缺失日不跨日补齐，分母为零的指标为空。
