# LightGBM 因子组合使用手册（`qfactor combine`）

本手册面向因子研究者与策略开发者，从使用视角介绍如何通过 `qfactor combine` 训练并注册 LightGBM 组合因子、在 `qfactor` 统一体系内管理与对比评测，以及如何在 `qbacktest` 策略代码中直接读取组合因子与公式因子。底层工程与表结构细节见[LightGBM 因子组合设计](../design/factor-combine.md)。

---

## 一、核心理念：组合因子就是“因子”

在 QSuite 中，LightGBM 组合因子（`kind = lgbm`）与公式因子（`kind = expr`）是**同一种一等资产**：

- 共享同一套 ID、名称、状态（`draft` / `evaluated` / `accepted` / `rejected`）与父子演化谱系（组合因子的父节点即为输入公式因子）；
- 共享同一张评测成绩表与排行榜（`qfactor list` 中同台按 `IR` / `Fitness` / `Rank IC IR` 排名）；
- 共享同一套回测接入方式（`qbacktest run --factor <因子ID或名称>`，策略里直接通过 `ctx.factors("<名称>")` 读取，无需区分它是公式因子还是 LightGBM 组合因子）。

---

## 二、快速上手

### 1. 准备 LightGBM 运行库

`qfactor` 与 `qbacktest` 在编译期不依赖 LightGBM，仅在执行 `lgbm` 因子训练或推理时通过动态库按需加载 `lib_lightgbm`：

- **macOS**：
  ```bash
  brew install lightgbm
  ```
- **Linux**：安装系统包或源码编译得到 `lib_lightgbm.so`，放在 `/usr/local/lib` 或 `/usr/lib/x86_64-linux-gnu` 等标准目录即可自动发现。
- **自定义路径（可选）**：若 `lib_lightgbm` 位于非标准目录，在 QSuite 配置文件（如 `~/.config/qsuite/qsuited.toml` 或 `--config` 指定的文件）中配置：
  ```toml
  [lightgbm]
  library_path = "/path/to/lib_lightgbm.so" # 也可直接填所在目录
  ```

### 2. 确认候选公式因子池

`qfactor combine` 仅接受已注册的**公式因子（`kind = expr`）**作为输入（至少 **2 个**）：

```bash
qfactor list --kind expr --status accepted
```

### 3. 训练并注册一个 LightGBM 组合因子

**场景 A：组合所有已验收（`accepted`）的公式因子并入库**

```bash
qfactor combine \
  --status accepted \
  --name lgbm_hs300_v1 \
  --desc "沪深300已验收公式因子月度滚动组合" \
  --start 2023-01-03 --end 2024-12-31 \
  --universe 000300.SH
```

执行完成后会自动完成三件事：
1. 在 `factors` 表注册一条 `kind = lgbm`、状态为 `evaluated` 的新因子，并在 `factor_parents` 关联所有输入因子；
2. 将全部滚动折的 LightGBM 模型文件原子归档到 `<home_dir>/artifacts/models/`；
3. 将完整样本外评测结果写入 `factor_evals`。

**场景 B：显式指定几个公式因子试跑（不入库）并导出明细**

位置参数支持直接传因子数字 ID（如 `1`、`5`）或因子名称，两者可以混用：

```bash
qfactor combine 1 5 momentum_20d rev_5d \
  --no-save \
  --start 2023-01-03 --end 2024-12-31 \
  --universe 000300.SH \
  --label-horizon 5 --label-mode cs_rank --objective huber \
  --json /tmp/combo_report.json \
  --daily-csv /tmp/combo_daily.csv \
  --ic-csv /tmp/combo_ic.csv
```

---

## 三、统一查看、对比与重新评测

因为组合因子已统一进入因子库，所有日常管理直接使用标准 `qfactor` 命令即可：

```bash
# 1. 公式因子与组合因子同台按 Fitness 排名
qfactor list --universe 000300.SH --sort fitness --limit 20

# 只看 LightGBM 组合因子
qfactor list --kind lgbm --sort fitness

# 2. 查看详情（自动包含父因子谱系、历次评测、分折早停摘要与特征重要性排名）
qfactor show lgbm_hs300_v1

# 3. 标记验收状态
qfactor status lgbm_hs300_v1 accepted --note "样本外 IR 较最优单因子提升显著"

# 4. 换新时间段或换中性化口径重新评测（自动按归档折模型选折推理）
qfactor eval lgbm_hs300_v1 --start 2024-01-02 --end 2025-06-30 --neutralize industry
```

**诊断要点（`qfactor show`）**：
- **特征重要性（按 Gain 降序）**：`Gain Share` 反映核心预测贡献度，`Split Share` 反映分裂使用频次。长期 `Gain Share` 极低的输入因子可考虑剔除以降低过拟合风险。
- **分折摘要（Folds）**：关注每折 `best_iteration` 与 `valid_loss`。若多数折频繁在 1~2 轮就早停，通常意味着学习率过高、树太深或标签噪声过大。

---

## 四、在 `qbacktest` 回测中使用因子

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
  可将 `--start` 往后推或适当缩小 `--train-window` / `--valid-window`。
