# 回测归档导出

从当前课题导出已解锁样本段内的回测。目标目录须为新目录或空的普通目录。已存在文件、其他报告或符号链接时选择另一个目录。

```sh
qsuite backtest export 8 --out reports/run-8 --include-positions --include-logs --json
```

不加开关时只生成 `export.json`。两个开关可单独使用。

- `--include-positions` 生成 `positions.csv`：
  - `cn_a` 市场每行是日终盯市后、收盘回调前的一笔非零持仓，按交易日和证券排序；空仓日无行，全程空仓时只有表头。
  - `crypto` 市场为日内 Bar 级引擎，当前不归档日终持仓明细，导出时生成 0 字节空 `positions.csv`。
- `--include-logs` 生成 `logs.txt`，保存成功运行时的策略日志流。日志等级沿用回测配置。任务调度和节点重试日志仍由任务日志接口提供。

| CSV 列 | 口径 |
| --- | --- |
| trade_date、security_id | 交易日和带交易所后缀的证券代码 |
| qty、sellable_qty | 实际持股数和当时可卖数，含送转与结算影响 |
| avg_cost、close_price | 账本平均成本与日终盯市价，停牌沿用账本估值 |
| market_value | 精确十进制持仓市值，按日合计与权益曲线一致 |
| weight | 市值除以当日总权益，四舍五入至最多 12 位小数，总权益非正时留空 |
| sector_code、sector_name | `cn_a` 按交易日匹配的申万一级行业代码与名称，与 `export.json["summary"]["holdings_attribution"]` 同源。行业表未登记、当日缺少映射、ETF 或股指期货留空。已登记的行业表损坏或不可读时导出失败 |

行业名称按 2021 版字典映射。首次有日期的申万成员记录之前，行业列可能来自静态回填。核实历史归属时请查[行业来源与构建审计](../design/qdata.md#5-securityindustry证券申万行业分类)。

早期回测未保存日终快照时，请去掉持仓开关。成交记录无法完整还原送转、退市和可卖数量。缺少独立日志归档的早期回测导出空日志并提示。已归档材料损坏时导出失败，请保留服务端原件排查。
