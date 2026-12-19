# GRU 时序因子训练与挖掘使用手册（`qfactor gru`）

本手册面向因子研究者与策略开发者，从使用视角介绍如何通过 `qfactor gru train` 训练单个 GRU 时序神经网络因子、通过 `qfactor gru mine` 进行批量超参搜索与自动去重挖掘、在 `qfactor` 统一体系内管理与对比评测，以及在 `qbacktest` 策略代码中直接消费 GRU 因子。底层工程架构、防未来函数协议与表结构细节见[GRU 时序神经网络因子挖掘设计](../design/gru-mining.md)。

---

## 一、核心理念：GRU 因子与公式/LightGBM 因子完全同权

在 QSuite 中，GRU 神经网络因子（`kind = gru`）与公式因子（`kind = expr`）、LightGBM 组合因子（`kind = lgbm`）属于**同一种一等因子资产**：

- 共享同一套 ID、名称、状态流转（`draft` / `evaluated` / `accepted` / `rejected`）与父子演化谱系（若训练时额外拼入了公式因子，它们会自动关联为 `factor_parents`）；
- 共享同一张评测成绩表与排行榜（`qfactor list` 中三类因子同台按 `IR` / `Fitness` / `Rank IC IR` 排名），且在 `qfactor gru mine` 自动挖掘时与全库已验收因子统一做截面相关性去重；
- 共享同一套回测挂载与策略 SDK 读取接口（`qbacktest run --factor <因子ID或名称>`，策略中通过 `ctx.factors("<名称>")` 零拷贝读取，无需关心底层是公式、LightGBM 还是 GRU）。

---

## 二、硬件加速与编译选项

`qsuite-gru` 基于纯 Rust 的 `candle` 实现，**零 Python 依赖**，不依赖本机动态库：

- **默认构建（CPU）**：
  ```bash
  cargo build --release -p qfactor -p qbacktest -p qworker
  ```
  适合快速试跑、轻量特征实验与离线回归验证。
- **macOS Apple Silicon（启用 Metal GPU 加速）**：
  ```bash
  cargo build --release -p qfactor -p qbacktest -p qworker --features metal
  ```
- **Linux x86_64 + NVIDIA GPU（启用 CUDA 加速）**：
  ```bash
  cargo build --release -p qfactor -p qbacktest -p qworker --features cuda
  ```

运行期通过 `--device auto|cpu|metal|cuda` 指定计算设备（默认 `auto`：优先选用已编译且可用的 CUDA/Metal 设备，否则自动回退至 CPU；显式指定 `metal` 或 `cuda` 时若不可用则直接报错）。在分布式算力集群中，`qworker` 启动时会自动探测本机 GRU 后端并上报至 `qsuited`，由调度器按 `CUDA → Metal → CPU` 优先路由。

---

## 三、单次训练与注册：`qfactor gru train`

### 场景 A：纯日频量价端到端训练（支持同折多种子集成）

使用内置 16 维标准量价特征（`price_volume_std`），20 日回看窗口，按 3 个随机种子同折集成训练，并在沪深 300 成分股上输出完整样本外评测结果并入库：

```bash
qfactor gru train \
  --name gru_pv_hs300_v1 \
  --desc "16维量价20日窗口GRU，IC Loss + 3种子集成" \
  --start 2022-01-04 --end 2024-12-31 \
  --universe 000300.SH \
  --feature-set price_volume_std \
  --seq-len 20 \
  --hidden-size 32 --num-layers 1 --dropout 0.1 \
  --loss ic_loss \
  --seeds 42,43,44 \
  --device auto
```

执行完成后自动完成三件事：
1. 在 `factors` 表注册一条 `kind = gru`、`source = manual`、状态为 `evaluated` 的新因子；
2. 将全部滚动折、全部种子的 `.safetensors` 权重打包压缩为单一不可变 CAS Blob，原子归档至 `<home_dir>/blobs/` 并在 `factor_gru_specs.model_blob_sha256` 中记录摘要（自动受 Blob GC 保护与增量备份覆盖）；
3. 将完整样本外评测报告写入 `factor_evals`。

### 场景 B：内置量价特征 + 额外拼入已注册的 `expr` 公式因子

位置参数可传入任意已注册的 `kind = expr` 公式因子 ID 或名称（与 `qfactor combine` 一致），作为额外的时序特征通道拼接到内置量价特征之后：

```bash
qfactor gru train momentum_20d rev_5d 12 \
  --name gru_pv_plus_expr_v1 \
  --start 2022-01-04 --end 2024-12-31 \
  --universe 000300.SH \
  --feature-set ohlcv_basic \
  --seq-len 15 \
  --seeds 42,43
```

若只想完全基于已注册的 `expr` 公式因子做时序建模，可将 `--feature-set` 设为 `none`。

### 场景 C：试跑调参（不入库）并导出明细

```bash
qfactor gru train \
  --no-save \
  --start 2023-01-03 --end 2024-12-31 \
  --universe 000300.SH \
  --loss huber --label-mode excess_return --label-horizon 5 \
  --json /tmp/gru_report.json \
  --daily-csv /tmp/gru_daily.csv \
  --ic-csv /tmp/gru_ic.csv
```

---

## 四、自动批量挖掘与去重入库：`qfactor gru mine`

`qfactor gru mine` 通过 TOML 配置文件定义搜索空间与质量/去重门槛，自动完成批量滚动训练、Gate 1 四维质量筛选与 Gate 2 全库截面相关性去重，仅将达标且与库内已有因子低相关的新因子落盘入库（`status = accepted`、`source = gru`）。

### 1. 编写挖掘配置文件（示例 `gru_mine.toml`）

```toml
[eval]
start_date = "2022-01-04"
end_date = "2024-12-31"
universe = "000300.SH"
benchmark = "000300.SH"
min_list_days = 60
neutralize = "market"
exec_price = "open"
truncation = 0.05
decay = 1
booksize = 10000000.0
ic_horizon = 5

[walk_forward]
window_mode = "rolling"
train_window = 240
valid_window = 40
retrain_every = 20
label_mode = "cs_rank"
preprocess = "cs_zscore"

[search]
strategy = "random"      # "grid" 或 "random"
max_trials = 20
max_accepted = 5
search_seed = 2026
device = "auto"

# 搜索空间维度（按候选组合展开或随机采样）
feature_sets = ["ohlcv_basic", "price_volume_std"]
seq_lens = [10, 20, 30]
hidden_sizes = [16, 32, 64]
num_layers = [1, 2]
dropouts = [0.0, 0.1, 0.2]
losses = ["ic_loss", "huber"]
label_horizons = [5, 10]
learning_rates = [0.001, 0.0005]
epochs = 30
early_stopping_patience = 5
days_per_batch = 4
seeds_groups = [[42, 43, 44]]

[gate1]
min_coverage_ratio = 0.70
min_ic_periods = 60
max_limit_up_blocked_ratio = 0.15
min_rank_ic_mean = 0.03
min_rank_ic_ann_ir = 1.5
min_rank_ic_t_stat = 2.0
min_monotonicity_corr = 0.70
min_ir = 1.2
min_fitness = 1.0
min_margin_bps = 10.0
min_positive_year_ratio = 0.65
max_single_year_pnl_share = 0.75

[gate2]
max_abs_corr = 0.70
sample_days = 60
```

### 2. 预演、启动与断点续跑

```bash
# 1. 先 dry-run 检查配置合法性与展开的候选列表（不训练）
qfactor gru mine --mine-config ./gru_mine.toml --dry-run

# 2. 正式运行（支持 Ctrl+C 完成当前 trial 后优雅暂停）
qfactor gru mine --mine-config ./gru_mine.toml

# 3. 断点续跑（跳过该 run 已完成的 trial）
qfactor gru mine --mine-config ./gru_mine.toml --resume 1
```

> **磁盘卫生提示**：未通过 Gate 1 质检或 Gate 2 去重的候选只记录审计日志（`gru_mining_attempts`），默认**不落盘** CAS 模型包，避免批量探索产生大量无效模型文件。

---

## 五、在 Web 控制台中使用 GRU 挖掘

在 `qsuited` + `qworker` 集群模式下，可直接通过 Web 控制台完成全流程操作：

1. **发起 GRU 挖掘 / 定向训练**：进入目标研究课题的「因子挖掘 → 挖掘任务」，点击「新建 GRU 挖掘」；弹窗自动锁定当前课题的股票池、样本段区间、中性化与成交价口径，按需选择 `批量搜索挖掘` 或 `单次定向训练`、内置特征集、可选附加因子集（`factor_set_id`）、超参搜索维度与算力设备偏好后提交至算力集群。
2. **实时追踪与裁决明细**：在「挖掘任务」列表按 `GRU 神经` 筛选并点击任务行，右侧抽屉实时展示 Trial 进度、Gate 1/Gate 2 裁决统计、逐 Trial 尝试明细与停止按钮；点击已采纳 Trial 可直接跳转查看因子详情。
3. **研究因子管理与策略回测**：进入「研究因子」可按 `公式 EXPR` / `神经 GRU` 筛选，点击 GRU 因子在详情抽屉查看网络配置、CAS 模型包指纹与分折早停摘要；在「策略回测」新建回测时可直接挂载 GRU 因子；在「算力集群」可查看各 `qworker` 节点的 `GRU 算力`（`CUDA` / `Metal` / `CPU`）。

---

## 六、统一查看、对比、重评与回测

GRU 因子入库后，日常管理与回测完全复用现有命令：

```bash
# 1. 与公式因子、LightGBM 因子同台按 Fitness 排名
qfactor list --universe 000300.SH --sort fitness --limit 20

# 仅查看 GRU 因子
qfactor list --kind gru --sort fitness

# 2. 查看详情（含特征集、窗口长度、网络结构、种子列表、归档折数与每折早停摘要）
qfactor show gru_pv_hs300_v1

# 3. 换新时间段或行业中性化口径重新评测（自动加载归档 .safetensors 选折推理）
qfactor eval gru_pv_hs300_v1 --start 2024-01-02 --end 2025-06-30 --neutralize industry

# 4. 在 qbacktest 回测中直接挂载 GRU 因子（策略代码通过 ctx.factors("gru_pv_hs300_v1") 读取）
qbacktest run ./libtopn.dylib \
  --start 2023-01-03 --end 2024-12-31 \
  --factor gru_pv_hs300_v1 \
  --factor vol_20d
```

---

## 七、常用参数速查与调优建议

| 参数 | 默认值 | 调优建议 |
| --- | --- | --- |
| `--feature-set` | `price_volume_std` | 量价端到端优先用 `price_volume_std`（16 维）；若额外拼入多个 `expr` 因子，可降到 `ohlcv_basic`（8 维）防维度过高。 |
| `--seq-len` | `20` | 日频常用 `10 ~ 30`（约 2 周到 1.5 个月）；过长会放大噪声与训练耗时。 |
| `--hidden-size` / `--num-layers` | `32` / `1` | A 股日频信噪比较低，优先小容量网络（`16 ~ 64`、1~2 层）配合 `dropout = 0.1 ~ 0.2`。 |
| `--loss` | `ic_loss` | 选股排序优先 `ic_loss` + `--label-mode cs_rank`；若关注收益幅度可试 `huber` + `excess_return`。 |
| `--seeds` | `42` | 正式研究与入库强烈建议传入 `3 ~ 5` 个种子（如 `--seeds 42,43,44`），同折等权集成可明显降低 OOS 波动。 |
| `--early-stopping-patience` | `5` | 若观察 `qfactor show` 中多数折在第 1~2 epoch 就早停，通常说明 `--learning-rate` 偏高（可降至 `5e-4` 或 `3e-4`）。 |
