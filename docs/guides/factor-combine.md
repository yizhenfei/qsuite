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

从指定靶场选因子时，先[导入固定快照并创建滚动集](../design/arena-study-intake.md)，再将滚动集编号作为 `SET_ID`。滚动集沿用提交时的快照版本。复导后希望采用新名单时，选用新版快照重建的滚动集。

滚动因子集的 `ready` 表示切片已发布。靶场快照会排除当前课题的草稿和拒绝记录。其他来源在 `accepted_only=false` 时可以包含当前课题的 `draft` 或 `rejected` 因子，自动导入会保留这些已有状态。Linear 和 LightGBM 初训要求每片引用的公式均在当前课题可用且处于 `evaluated` 或 `accepted` 状态。显式指定 `input_factor_ids` 时，主输入与 `combine_config.extra_factor_ids` 合起来须覆盖全部切片。

每折选中的切片与 `combine_config.extra_factor_ids` 合计至少要有两个不同的公式。若该片只有公式 1，再指定 `[1]` 仍只有一列，指定另一项合格的公式 `[2]` 可以补足。额外列在所有折中生效。未选中的单列片仍须通过引用检查，但不受每折列数限制。

用 `qsuite combine run --factor-set "$SET_ID" --dry-run --json` 预检。缺项时，预检和提交都会指出首次引用的切片及原因，并在课题可见范围内列出因子编号。能确定某折活跃列不足时，错误会指出失败折（`fold`）和切片（`slice`），均从 0 编号。输入校验不通过时不会创建任务。请核对课题中的因子状态与输入范围，再重新提交。重试沿用原任务的冻结输入，无法补齐旧任务中缺失的列。

没有合适的集合时，可用 `qsuite factor list --json` 查出公式因子编号，再按需建集。`FACTOR_IDS` 为逗号分隔的编号列表，`SET_NAME` 为新名称。建集完成后重新核对成员和编号。

```bash
qsuite factor-set create --name "$SET_NAME" --factors "$FACTOR_IDS" --json
```

## 在同一课题中按指数建模

全市场 A 股课题可按指数成分筛选因子、训练模型。创建滚动集或指定评测日期的静态集时，在 `spec.scope_universe` 填写指数代码。每个观察日只纳入当日已生效、同时符合课题条件的股票。建集后，LightGBM、线性和课题 GRU 会继承该范围，显式指定不同的指数会被拒绝。

对尚未指定子池的集合，可以保留选片结果，只在合成时指定训练范围。以下命令分别预检中证 800 内预测和全市场预测。去掉 `--dry-run` 即可提交。

```bash
qsuite combine run --factor-set "$SET_ID" --dry-run --json \
  --overrides '{"scope_universe":"000906.SH"}'
qsuite combine run --factor-set "$SET_ID" --dry-run --json \
  --overrides '{"scope_universe":"000906.SH","predict_scope":"all"}'
```

预检结果中的 `selection_universe`、`train_universe` 和 `predict_universe` 分别表示选片、训练和预测的股票池。默认 `filtered` 仅输出子池内通过当日样本过滤的股票。`all` 复用子池拟合的变换参数，向母课题的可预测股票输出分数。模型报告可分别查看预测覆盖率和母池覆盖率。参见[分池建集、预测与盲测续滚](../design/factor-set-combine-scope.md)。

## 输入特征中性化

A 股股票组合可以在每日预处理后、模型训练或打分前，逐列扣除行业和指定风格的线性分量。训练、预测、导出、回测和留出审计都使用模型归档的配置。省略 `feature_neutralize` 或传 `null` 即关闭。

```bash
qsuite combine run --factor-set "$SET_ID" --model-type ic_ir_linear --dry-run --json \
  --overrides '{"feature_neutralize":{"mode":"sector_size"}}'

qsuite combine run --factor-set "$SET_ID" --model-type ic_ir_linear --dry-run --json \
  --overrides '{"feature_neutralize":{"mode":"cne5","controls":"sector","cne5_styles":["size","resvol","liquidity","bp","momentum"]}}'
```

`sector_size` 使用当日申万一级行业和流通市值对数。`cne5` 依赖快照已经发布的 CNE5 暴露，默认去除行业与全部十维风格。`controls=none` 保留全局截距，省去行业控制。风格名、参数限制与缺失规则见[输入特征中性化设计](../design/combine-feature-neutralize.md#字段与默认值)。缺表、数据过期或必需交易日未覆盖时，预检会给出冲突原因。确认快照已更新后重新预检，去掉 `--dry-run` 提交。

每列用自己的有效股票拟合，少于 30 只或残差自由度不足时当日该列缺失。折摘要的 `feature_neutralize` 记录样本外覆盖、缺失和退化情况。纯时序组合、加密市场及 ETF 不支持此设置。课题 GRU 单次训练使用 `gru_config.feature_neutralize`，搜索使用 `mine_config.walk_forward.feature_neutralize`。

输入中性化会改变训练结果。`label_neutralize` 单独控制训练目标，`post_neutralize` 单独处理融合后的输出。输出风格秩相关仍需用评测结果检验。

## 可选的合成后中性化

对 A 股股票截面，可在每日信号合成后、EMA 平滑前削弱市值和波动率暴露。以下命令预检联合中性化，保留行业均值，移除两个方向各 80% 的行业内线性暴露。

```bash
qsuite combine run --factor-set "$SET_ID" \
  --overrides '{"post_neutralize":{"style":"vol_size","strength":0.8}}' \
  --dry-run --json
```

预检通过后保留同一组参数，去掉 `--dry-run` 提交。只处理市值时用 `size`，只处理波动率时用 `vol`。`size` 和 `vol_size` 默认控制行业，不能指定 `sector_size`。`vol` 默认控制行业和市值。满强度消除受控方向的线性暴露，报告中的秩相关仍可能非零。详细计算口径见[合成后中性化](../design/combine-post-neutralize.md)。

## 提交与追踪

```bash
qsuite combine run --factor-set "$SET_ID" --json
qsuite combine list --json
qsuite combine show "$RUN_ID" --json
```

第一条命令提交计算任务，默认等待终态，加 `--no-wait` 可在入队后返回。用返回的 `id` 设置 `RUN_ID`。客户端超时后先查询原任务。可通过 `--name <TARGET_NAME>` 直接指定结果因子名（留空则按真实模型方法自动命名：`lgbm_` / `ridge_` / `enet_` / `huber_` / `icir_` / `eqrank_` / `wzscore_`）。`--overrides` 接受 JSON 对象，例如 `'{"target_name":"weekly_model","combine_config":{}}'`。留空的配置对象采用服务端默认值。保存本次输入编号、样本段、训练配置与运行编号，以便复查。

行情发布期间，尚未绑定快照的任务会等待。入队后即使删除集合也会保留选列规则和原始切片。发布结束后同一任务按实际绑定的日历确定训练折，已经绑定的任务继续使用原快照。

在「合成任务」查看 `done_folds`、`total_folds` 与失败信息。等待算力时核对「全局任务中心」和节点能力。发现输入错误且确定允许取消时，用 `qsuite combine cancel "$RUN_ID"` 并查询终态。

固定列和滚动列可分别训练。预检和提交按各折实际日期、有序列、有效参数和续滚选列规则判重。首训相同、未来筛选上限不同的模型可以分别保存。只换名称或等价集合、调整未用切片或零参数模型的训练窗，仍会命中同一计划。优先因子按首次出现的顺序选取，同一编号出现多次只算一次。计划在途、已有本费率评测或名称被占用时返回 409。换费率且可核实同一计划时只评测原模型，`result_factor_id` 保持不变。

删除集合后，新任务重试和服务重启仍使用提交时的计划。旧任务若缺少区分固定列和滚动列的证据，查看错误中缺失的项目，按研究原意显式指定固定列或重建滚动集合，换名提交。仅缺少续滚规则的已完成模型仍可查看、采纳和使用原段评分。采用续滚策略时，若已采纳模型缺少选列规则，先用可续滚模型替换采纳，再推进样本段。

## 核对结果

在模型详情或 `qsuite factor show "$FACTOR_ID" --json` 中检查 `input_issue`。如果显示 `mismatch`，说明存档中的因子、特征列或当时的公式已确认错配。原档只读，已发布结果、既有采纳和计量保留，不能新采纳。如果显示 `unverified`，说明历史证据不足，尚无法排除错配。两种情况都不能重新评测、导出重算、换费率复用或续滚。请核对原始意图，使用正确列和规则换名重训，核验新模型后替换采纳。没有上述问题时，详情省略 `input_issue`。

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

`qbacktest` 直接加载已归档的全折模型（或公式因子定义）实时推理，不生成仅用于回测的中间信号文件，未来实盘可直接复用同一套资产与推理逻辑。

### 1. 在策略代码中读取因子

实现 `Strategy` trait 时，直接通过 `ctx.factors("<名称>")` 或 `ctx.factor("<名称>", symbol)` 零拷贝读取当日可见因子值（若需要动态切换因子，在策略自身的 `--param` / `--params-file` 里配置因子名即可）：

```rust
use qsuite_strategy_sdk::{FactorView, Strategy, StrategyContext, StrategyResult, Symbol};

impl Strategy for TopNStrategy {
    fn on_before_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        // 1. 取当日可见的全截面打分（盘前/开盘阶段严格是 T-1 收盘值）
        let mut ranked: Vec<FactorView> = ctx.factors("lgbm_hs300_v1").to_vec();
        ranked.sort_by(|a, b| b.value.total_cmp(&a.value));

        // 2. 结合另一个挂载的公式因子做单票风控过滤
        let targets: Vec<Symbol> = ranked
            .into_iter()
            .filter(|f| ctx.factor("vol_20d", f.symbol).is_none_or(|v| v < 0.05))
            .take(10)
            .map(|f| f.symbol)
            .collect();

        // 3. 后续按 targets 调用 ctx.order_target_value / ctx.submit_order 调仓
        Ok(())
    }
}
```

- **盘前（`on_before_trading`）/ 开盘（`on_bar_open`）**：严格返回 **`T - 1` 收盘**算出的因子值，杜绝未来函数；
- **收盘（`on_bar_close`）/ 盘后（`on_after_trading`）** 返回 T 日收盘因子。收盘下单排队至下一交易日，盘后回调不可下单。

两个因子调仓模板以回测第 0、N、2N 个交易日的收盘信号为准，下一交易日盘前按更新后的持仓计算委托数量。此时可用当日停牌和风险状态，当日最高、最低价尚不可见，涨跌停成交限制由撮合器处理。沪深股票登记日持仓派生的送转股在除权日盘前已可卖，当日新买入的 T+1 股票仍锁定。若在登记日收盘提交清仓单，隔夜委托股数固定，不随除权增加。

### 2. 启动回测并挂载因子

使用 `--factor <因子ID或名称>`（可重复挂载多个）：

```bash
# 挂载 LightGBM 组合因子 + 单公式因子
qbacktest run ./libtopn.dylib \
  --start 2023-01-03 --end 2024-12-31 \
  --factor lgbm_hs300_v1 \
  --factor vol_20d
```

### 3. 回测区间超出训练折范围时如何选折？

对 `kind = lgbm` 的因子，引擎按观察日 `obs_date` 自动路由折模型：
- **落在某折样本外区间 `[pred_start, pred_end]` 内**：使用该折模型；
- **早于最早一折（更久远的历史）**：使用**最旧一折（fold 0）**；
- **晚于最新一折（更新的行情 / 未来实盘）**：使用**最新一折（last fold）**。

---

## 五、常用参数与调优建议

| 类别 | 参数 | 默认值 | 说明与建议 |
| --- | --- | --- | --- |
| **滚动窗口** | `--window-mode` | `rolling` | `rolling`（固定长度滚动，适应风格切换）或 `expanding`（扩展窗口）。 |
| | `--train-window` | `240` | 每折训练窗口交易日数（约 1 年；A 股截面样本充足时 240~480 较稳健）。 |
| | `--valid-window` | `40` | 验证集交易日数，用于早停；设 `0` 关闭验证早停。 |
| | `--retrain-every` | `20` | 重训步长（约每月重训一次）。 |
| | `--embargo-days` | `label_horizon + 1` | 双侧强制隔离期，不得小于 `label_horizon + 1`。 |
| **标签与预处理** | `--label-horizon` | `5` | 预测持有期（交易日数）。短周期反转建议 `1~5`，中周期建议 `10~20`。 |
| | `--label-mode` | `cs_rank` | `cs_rank`（截面百分位排名 $[-0.5, 0.5]$，免疫极端涨跌停、对齐选股排序）或 `excess_return`（未来 $H$ 日超额收益，建议配合 `--objective huber`）。 |
| | `--preprocess` | `cs_zscore` | 每日独立截面预处理：`cs_zscore`（$3\times\text{MAD}$ 缩尾 + Z-Score）、`cs_rank`、`none`。 |
| **LightGBM** | `--objective` | `regression` | `regression`（L2）或 `huber`（抗厚尾极端值）。 |
| | `--num-boost-round` | `100` | 最大迭代树数上限（默认偏保守，调低学习率时可按需放大）。 |
| | `--num-leaves` / `--max-depth` | `15` / `5` | 单棵树复杂度上限，抑制低信噪比横截面数据过拟合。 |
| | `--min-data-in-leaf` | `50` | 叶节点最小样本数（因子数较少时可进一步调大至 `100+`）。 |
| | `--seed` | `42` | 配合内置 `deterministic=true` 保证完全可复现。 |

---

## 六、工作原理与防未来函数时间轴

```mermaid
flowchart LR
    A["输入公式因子池<br/>(>= 2 个 expr 因子)"] --> B["全区间一次性求值<br/>MarketPanel + UniverseMask"]
    B --> C["每日独立截面预处理<br/>cs_zscore / cs_rank / none"]
    B --> D["同口径远期收益标签<br/>Delay=1, H日超额/排名"]
    C --> E["Walk-Forward 滚动训练<br/>双侧 Embargo 隔离 + 早停"]
    D --> E
    E --> F["全折模型归档<br/>artifacts/models/"]
    E --> G["样本外信号直通 qfactor eval<br/>写入 factor_evals"]
    F --> H["qbacktest --factor<br/>按日选折实时推理"]
```

假设预测持有期为 $H$，按 `Delay = 1` 规则观察日 $d$ 的真实收益在交易日 $d + 1 + H$ 才完全揭晓。在任意滚动折的预测起点 $d_{\text{pred}}$：

```text
历史时间轴 ──────────────────────────────────────────────────────────────────────────▶
  [ 因子预热 ] [    训练窗口 W    ] [ 隔离期 E ] [ 验证窗口 V ] [ 隔离期 E ] [ 预测窗口 R ]
               |<-- train_end -->|<--- >=H+1 --->|<-- val_end -->|<--- >=H+1 --->| pred_start
```

- **验证集与预测集之间**、**训练集与验证集之间**均强制间隔 $E \ge H + 1$ 个交易日，保证任何训练/验证样本的收益结算日绝不越界进入后续阶段；
- **特征预处理严格按单日截面独立计算**，绝不跨日统计均值/方差；
- 若提示 `insufficient history`，所需向前预加载历史交易日为：
  $$\max(\text{各因子预热天数}) + W + E + \mathbb{I}(V > 0)\cdot(V + E)$$
  可以将 `--start` 往后推或适当缩小 `--train-window` / `--valid-window`。

---

## 加密货币时序组合（CTA 模式）

在 `market = "crypto"` 课题下，LightGBM 组合自动切换为时序因果管道（`run_time_series_combine`）：

- **特征预处理**：使用 `FeaturePreprocess::TsZscore`（逐资产因果滚动标准化，严禁 `cs_zscore`/`cs_rank` 横截面算子）。
- **标签口径**：强制使用 `LabelMode::VolScaledReturn`（因果 EWMA 波动率缩放远期收益）。
- **双侧隔离期**：复用 `schedule_strict` 强制 $E \ge H + 1$ 根 Bar，杜绝标签窗口泄露。
- 详细流程与示例见[加密货币研究与回测使用手册](crypto-research.md)。
