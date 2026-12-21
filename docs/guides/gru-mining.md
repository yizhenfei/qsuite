# 在研究课题中训练和挖掘 GRU 因子

GRU 训练使用 Web 的「研究课题 → 因子挖掘 → 挖掘任务」。远程 `qsuite` 客户端可核对课题、查看已采纳的因子并发起策略回测。训练入口在 Web，CLI 没有独立的 GRU 子命令。

## 选择课题和输入

按[远程研究](../../README.md#远程研究)配置客户端，用 `QSUITE_STUDY` 指定课题。核对研究写权限、当前样本段和挖掘环节。保留尚未解锁的样本段用于独立检验。

```bash
qsuite auth whoami
qsuite study show --json
qsuite factor-set list --json
```

在「挖掘任务」选择「新建 GRU 挖掘」。弹窗列出的股票池、样本日期、中性化与成交价来自课题。选择内置特征和损失函数。附加公式因子集可选，仅使用附加因子时必须指定非空集合。设备可选自动或指定后端。先在「算力集群」核对可用节点和设备能力。

## 配置一次可复查的实验

| 模式 | 输入与约束 | 适用情形 |
| --- | --- | --- |
| 单次定向训练 | 每个维度选一个值，种子可为一组逗号分隔的整数 | 固定配置复查训练结果 |
| 批量搜索挖掘 | 同一维度多个候选值用逗号隔开，种子组之间用分号隔开。设置最大尝试数与目标采纳数 | 在给定预算内搜索参数 |

可从单次训练开始，回看 20 天、预测 5 天、隐藏层宽度 32、1 层、丢弃率 0.1、学习率 0.001、种子 42。记录训练轮数和早停耐心轮数。批量搜索前先检查历史长度能否容纳特征预热、训练窗、验证窗和预测期。示例参数便于复查，收益与稳定性需要在课题内实测。

## 追踪与使用结果

1. 提交后记录任务编号。在「全局任务中心」核对等待原因，在「挖掘任务」按「GRU 神经」筛选，查看每次尝试的参数、耗时和结果。
2. 分开统计训练失败、质量未达标、相关性重复和哈希重复。仅「已采纳」条目能直接进入对应因子详情。队列暂时没有匹配节点时先核对设备和预算，避免重复提交。
3. 在「研究因子」按「神经 GRU」筛选，记录因子编号、样本段、模型配置和评测指标。模型由服务端保存，`factor_gru_specs.model_blob_sha256` 指向 CAS 权重对象。

```bash
qsuite factor show "$FACTOR_ID" --json
qsuite backtest run --help
```

`FACTOR_ID` 使用已采纳条目的因子编号。选择已编译的策略，核对其因子槽位后按 `--factor 槽位名=因子编号` 绑定。比较相同样本段和交易成本下的回测结果。参见[研究指标](factor-research-metrics.md)、[截面统计与滚动样本语义](../design/quantitative-sample-semantics.md)与[快照隔离和数值等价性](../design/snapshot-isolation-and-equivalence.md)。

## 加密货币时序 GRU（`GruLoss::NetSharpe`）

加密课题下（`train_crypto_gru`）支持端到端可微扣费夏普优化：

- **输入网格**：`TsFeatureGrid` 仅支持 `FeaturePreprocess::TsZscore` 或 `None`，杜绝跨时点/横截面泄露。
- **损失函数**：推荐 `GruLoss::NetSharpe`（连续轨迹前向 `forward_trajectory`、`tanh` 多空 / `sigmoid` 仅多仓位头、平滑换手惩罚、严格 `Delay = 1 Bar` 对齐与多种子有界平均）。
- **回归对比**：若使用 `Mse`/`Huber` 回归损失，标签须为 `LabelMode::VolScaledReturn`。
