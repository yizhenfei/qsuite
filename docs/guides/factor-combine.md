# 用 LightGBM 合成课题因子

在[远程客户端](../../README.md#远程研究)配置 `QSUITE_STUDY` 后，先确认课题处于可操作状态并已解锁「因子合成」。建集和训练需要研究写权限。模型训练在具有 LightGBM 能力的算力节点运行。

## 核对输入

```bash
qsuite auth whoami
qsuite study show --json
qsuite factor-set list --json
qsuite factor-set show "$SET_ID" --json
```

将 `SET_ID` 设为列表中的因子集编号。在 Web「研究课题 → 因子合成 → 因子集」也能查看构建状态与成员。至少要有两个不同的公式因子，均属当前课题且状态为 `evaluated` 或 `accepted`。检查样本段、评测口径与成员相关性。组合模型和 GRU 模型不能代作公式输入。

没有合适的集合时，可用 `qsuite factor list --json` 查出公式因子编号，再按需建集。`FACTOR_IDS` 为逗号分隔的编号列表，`SET_NAME` 为新名称。建集完成后重新核对成员和编号。

```bash
qsuite factor-set create --name "$SET_NAME" --factors "$FACTOR_IDS" --json
```

## 提交与追踪

```bash
qsuite combine run --factor-set "$SET_ID" --json
qsuite combine list --json
qsuite combine show "$RUN_ID" --json
```

第一条命令提交计算任务。用返回的 `id` 设置 `RUN_ID`。希望同步等待时给提交命令加 `--wait`，客户端超时后先查询原任务。`--overrides` 接受 JSON 对象，例如 `'{"target_name":"weekly_model","combine_config":{}}'`。留空的配置对象采用服务端默认值。保存本次输入编号、样本段、训练配置与运行编号，以便复查。

在「合成任务」查看 `done_folds`、`total_folds` 与失败信息。等待算力时核对「全局任务中心」和节点能力。相同输入与配置的任务已排队时复用原任务。发现输入错误且确定允许取消时，用 `qsuite combine cancel "$RUN_ID"` 并查询终态。

## 核对结果

成功后在「组合模型」中查看模型，在「特征重要性」中检查贡献是否过度集中。将返回的 `result_factor_id` 作为 `FACTOR_ID`，与训练任务编号分开记录。

```bash
qsuite factor show "$FACTOR_ID" --json
qsuite backtest run --help
```

回测时选择已编译的策略，按该策略声明的槽位传入 `--factor 槽位名=因子编号`。在相同样本段、成交价与费用下比较单因子基线和组合模型，保留样本外验收段。权重由服务端以 `model_blob_sha256` 引用 [CAS 对象](../design/storage-architecture.md)，客户端无需下载模型文件。

截面统计、严格 `embargo` 折边界与基础可投资池（含 `cs_rank` 模型特征与标签保留 `[-0.5, 0.5]` 零中心）见[截面统计与滚动样本语义](../design/quantitative-sample-semantics.md)。

训练配置 `combine_config`（支持 `--overrides` 平铺或嵌套传入）亦提供可选增强项：
- `label_neutralize`：`none`（默认）、`sector`（申万一级行业去均值）、`sector_size`（行业哑变量 + 标准化 `log1p(circ_cap)` 残差）；
- `sample_weight_mode`：`uniform`（默认）、`top_heavy`（按中性化后收益降序分位 `3 / 1.5 / 1` 加权，仅与回归/Huber 搭配）；
- `lgbm.objective`：除 `regression`、`huber` 外支持 `lambdarank` 与 `rank_xendcg`（按日分组、0..=4 相关性等级、NDCG@30 早停，`lambdarank_truncation_level` 仅限 `lambdarank`）；
- `ensemble_seeds`：1–8 个互异非负种子，每折复用同一对 `Dataset` 分桶，推理按成员截面百分位等权平均；
- `signal_ema_halflife`：正有限半衰期（交易日），对日频截面秩分做严格因果 EMA 平滑，缺失日重置并跨折/留出段连续恢复。

详见[组合模型标签中性化与排序集成](../design/combine-ranking-ensemble.md)。
