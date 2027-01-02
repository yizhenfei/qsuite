# 多周期因子筛选与历史摘要回填

## 查看评测

`factor show` 在 `evals[]` 中展示各次评测，`factor list` 的 `items[].eval` 展示选中段的评测。下列示例使用课题 3、当前段 1，实际操作时换成目标课题和段号。

```bash
qsuite factor --study 3 show 42 --json
qsuite factor --study 3 list --segment 1 --sort rank_ic_5d --order desc --filter '{"min_corr_size":-0.25,"min_coverage":0.75}' --json
```

- `rank_ic_1d`、`rank_ic_5d`、`rank_ic_10d` 使用固定周期，原 `rank_ic_mean` 仍对应主评测周期。`ic_decay_5d` 以一日均值为分母，绝对值小于 0.000001 时为空。
- `top5_ann_excess` 和 `top10_ann_excess` 是每日调仓年化超额。后缀 `_5d` 表示五个交易日调仓一次，例如 `top5_one_sided_turnover_5d` 是每次调仓平均单边换手，考虑持仓权重漂移。超额基准为同步调仓的全池等权组合，未计交易成本。
- `q1_spread_share` 要求启用五分组且头尾价差为正。`corr_size`、`corr_liq`、`corr_vol` 只统计有效配对至少 30 个且两侧均有变化的日期。成交额和波动率还需要段内完整的 20 日窗口。

## 按 CNE5 风格暴露和纯 ICIR 筛选

在已解锁的股票课题样本段中，把行业和风格的总解释度限制在 20% 以内，要求 5 日纯 ICIR 的绝对值至少为 1.5，然后按有符号的纯 ICIR 降序排列。

在控制台的课题因子列表中选择单个样本段，找到「风格与纯 Alpha」。在「总解释度上限」填 `0.20`，在「5 日纯 ICIR 绝对值下限」填 `1.5`，选择「5 日纯 ICIR ↓」。切换排序会立即查询，只修改数值时点击「应用筛选」。列表会显示诊断进度，补算完成后再展示排名。切换到跨段对比会清除已应用的 CNE5 条件。

新建或派生因子集时，在同名区域填写阈值，选择「按 5 日纯 ICIR 优先」。直接使用课题指标时，修改阈值后点击「更新预览」，核对候选并保存。指定日期区间或滚动筛选时，点击「提交后台建集」。在滚动集合的「时间分片」中选择生效日，查看当期入选成员的指标和分布摘要。

CLI 可用以下命令查询同一组条件。

```bash
qsuite factor --study 3 list --segment 1 --filter 'max_r2_total=0.20,min_abs_pure_ic_ir_5d=1.5' --sort pure_rank_ic_ann_ir_5d --order desc --json
qsuite factor-set --study 3 preview --filter '{"max_r2_total":0.20,"min_abs_pure_rank_ic_ann_ir_5d":1.5,"sort_by":"pure_rank_ic_ann_ir_5d"}' --json
```

列表和静态因子集默认使用当前段与开盘到开盘收益。改用收盘到收盘时，列表传 `--cne5-ret-kind c2c`，建集规格填 `"cne5_ret_kind":"c2c"`。首次查询会等待缺失诊断补算，进度写入标准错误。只读用户遇到缺口时需由研究员或管理员完成补算。若行情快照缺少配套风险表，数据维护者需先运行 `qdata build --only cne5`。

结果的 `cne5_coverage.invalid_count` 表示已计算但缺少本次所需指标的候选数。历史区间或滚动建集直接创建，完成后通过 `factor-set show` 查看[窗口指标与分布](../design/cne5-screening.md)。

## 预览因子集

```bash
qsuite factor-set --study 3 preview --filter '{"priority":"rank_ic_5d","min_abs_rank_ic_5d":0.035,"min_ic_decay_5d":1.4,"min_top5_ann_excess":0.15,"max_top5_one_sided_turnover_5d":0.3,"min_margin_bps":15,"min_corr_size":-0.25,"min_coverage":0.75,"max_tie_ratio":0.3,"max_two_sided_turnover":0.3,"min_positive_year_ratio":0.8}' --json
```

各条件同时生效，阈值包含等号。指定指标为空时该项筛选不通过。回填后仍可能因样本不足或分母无效而为空。

## 分批补算

仅适用于活动课题的当前可写段。默认预览，`--limit` 默认 10，范围 1 至 100。可选 `--kind expr`、`linear`、`lgbm` 或 `gru`。除缺失研究摘要（`research` / `top5_ir_10d` / `rank_ic_20d`）外，当课题当前生效 `study.fee_bps` 与当前段已归档评测的 `COALESCE(fee_bps, 0.0)` 不一致时也会被检出。先确认候选条数和因子 ID，再用 `--apply` 串行提交评测任务。

```bash
qsuite factor --study 3 eval-backfill --segment 1 --limit 10 --json
qsuite factor --study 3 eval-backfill --segment 1 --limit 10 --apply --json
```

`missing_before` 是本次游标之后符合条件的缺失数。下一批用 `--after` 传入返回的 `next_after`。不传游标可从头重扫，已补项自动排除。预览与执行会分别查询当前缺失项。

中断客户端可停止后续提交，已提交的任务在任务中心查看。遇到模型缺失、行情水位变化或并发重评时批次停止，已写入的摘要保留。先核对失败项，必要时按其因子 ID 跳到下一项。同费率补算仅就地补写 `research`（原评测分数和时间保持不变）；费率升级补算会按当前 `study.fee_bps` 归档新评测并更新当前段指向，历史旧费率记录原样保留。
