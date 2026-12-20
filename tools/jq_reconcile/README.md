# 聚宽交叉对账工具链（`tools/jq_reconcile`）

本目录提供 QSuite 本地数据集及因子评测引擎与聚宽研究环境（JoinQuant Research，`jqdata`）进行只读交叉对账的完整脚本与工作流，包含**底层行情数据对账（`C1`–`C8`）**与**因子评测全链路对账**两套流程。设计规范见 [本地行情数据与聚宽交叉对账设计](../../docs/design/jq-reconcile.md)。

---

## 1. 目录结构与职责

| 文件 | 职责说明 |
| :--- | :--- |
| `jq_research_exec.mjs` | 聚宽研究环境无头远程执行器：复用已登录的浏览器 `storage-state.json`，通过 Jupyter REST + WebSocket 上传临时脚本与输入文件、在独立 Python 3 内核中执行并回传结果文件，退出时自动清理远端临时目录与内核。 |
| `parquet_io.py` | 本地 `<data_root>` Parquet 快照只读加载器与沪深证券代码双向转换（`*.SH`/`*.SZ` ↔ `*.XSHG`/`*.XSHE`）。 |
| `make_plan.py` | **行情对账 Step 1**：基于本地快照生成分层确定性抽样清单 `reconcile_plan.json`。 |
| `jq_export.py` | **行情对账 Step 2**：在聚宽研究内核中按抽样清单导出参照数据包 `jq_export.zip`。 |
| `compare.py` | **行情对账 Step 3**：本地逐项比对 `C1`–`C8` 八大场景组，输出 `summary.json` 与分级差异明细 `diffs/*.jsonl`。 |
| `factor_core.py` | 兼容聚宽 Python 3.6 / NumPy 1.14 与本地 Python 3.11+ 的通用 TOML 因子公式解析器及 `qsuite-eval` 评测复刻内核（与 `qsuite-factor` 同步维护全部内置字段与算子，受 `scripts/check-invariants.py` 零漂移守卫约束）。 |
| `jq_factor_eval.py` | **因子对账远端脚本**：在聚宽研究内核中拉取原生行情、复权因子、风险状态与申万行业，运行 `jq_native` 及归因对照评测并打包回传 `jq_factor_bundle.zip`。 |
| `factor_reconcile.py` | **因子对账编排 CLI**：提供 `plan`（通过 `qsuite` 调本地 dev `qsuited` 沙盒执行 + Python 内核按字段精度自检）、`compare`（汇总指标 / 逐日序列 / 截面 `alpha` 对比与归因）与 `run`（一键全流程）三个子命令。 |
| `test_reconcile.py` / `test_factor_reconcile.py` | 离线可重复运行的单元测试套件（零外部网络依赖）。 |

---

## 2. 环境依赖与登录态准备

- **本地 Python 环境**：Python 3.11+（`test_factor_reconcile.py` 使用标准库 `tomllib`），并通过 `pip install -r tools/jq_reconcile/requirements.txt` 安装 `numpy` 与 `pyarrow`（用于读取本地 Parquet 与向量化计算）。
- **本地 Node.js 环境**：Node.js 18+ 及 `playwright`，本机装有 Chrome / Chromium。
- **聚宽研究环境登录态**：
  - `jq_research_exec.mjs` 默认读取 `~/.antigravity-chrome-profile/storage-state.json`（可通过 `--storage-state <path>` 或环境变量 `JQ_STORAGE_STATE` 指定）。
  - 若会话过期或触发人机验证，执行器不会尝试绕过，而是直接返回明确退出码：`2`（`LOGIN_REQUIRED`）或 `3`（`CAPTCHA_REQUIRED`），刷新登录态后重跑即可。

---

## 3. 工作流一：底层行情数据集对账（`C1`–`C8`）

适用于 `qdata` 全量构建或增量更新后，对交易日历、证券名录、未复权量价、除权复权连续性、涨跌停与 ST/退市整理期、停复牌、沪深 300 成分股及申万一二级行业进行跨源验收：

```bash
# 1) 生成分层抽样计划 reconcile_plan.json
python3 tools/jq_reconcile/make_plan.py \
  --data-root /path/to/quant-data \
  --out /tmp/jq_data_reconcile

# 2) 在聚宽研究环境自动执行导出脚本并回传 jq_export.zip
node tools/jq_reconcile/jq_research_exec.mjs \
  tools/jq_reconcile/jq_export.py \
  /tmp/jq_data_reconcile/jq_export.zip \
  --upload /tmp/jq_data_reconcile/reconcile_plan.json

# 3) 本地执行 C1-C8 比对，输出 summary.json 与 diffs/*.jsonl
python3 tools/jq_reconcile/compare.py \
  --data-root /path/to/quant-data \
  --plan /tmp/jq_data_reconcile/reconcile_plan.json \
  --jq-zip /tmp/jq_data_reconcile/jq_export.zip \
  --out /tmp/jq_data_reconcile
```

---

## 4. 工作流二：因子评测交叉对账（`qsuite` vs 聚宽）

适用于对任意 QSuite 纯公式 `.toml` 因子在相同区间、股票池、中性化与交易约束下对比 `qsuite factor eval`（面向本机 dev `qsuited` 沙盒）与聚宽原生数据的评测结果。

### 方式 A：一键全流程运行（`run`）

先确保已编译 `cargo build --release -p qsuite` 并启动本机 dev `qsuited` 沙盒，随后执行：

```bash
python3 tools/jq_reconcile/factor_reconcile.py run \
  --data-root /path/to/quant-data \
  --out /tmp/jq_factor_reconcile \
  --factor pv_corr_rev_20d=/path/to/pv_corr_rev_20d.toml \
  --start 2020-01-02 \
  --end 2026-12-04 \
  --universe all-stock \
  --neutralize sector \
  --exec-price open \
  --decay 5
```

可同时传入多个 `--factor [<run_id>=]<path.toml>` 在单次聚宽内核会话中共享行情矩阵批量完成评测。

### 方式 B：三步分阶段运行（`plan` → `jq_research_exec.mjs` → `compare`）

```bash
# 1) 调用 qsuite 完成因子入库与评测，并按下述字段规则校验 factor_core.py 与 Rust 结果，输出 factor_eval_plan.json
python3 tools/jq_reconcile/factor_reconcile.py plan \
  --data-root /path/to/quant-data \
  --out /tmp/jq_factor_reconcile \
  --factor /path/to/pv_corr_rev_20d.toml \
  --start 2020-01-02 --end 2026-12-04 --universe 000300.SH --decay 1

# 2) 提交至聚宽研究环境运行并下载 jq_factor_bundle.zip
node tools/jq_reconcile/jq_research_exec.mjs \
  tools/jq_reconcile/jq_factor_eval.py \
  /tmp/jq_factor_reconcile/jq_factor_bundle.zip \
  --upload /tmp/jq_factor_reconcile/factor_eval_plan.json

# 3) 生成完整对账与差异归因报告 factor_reconcile_report.json
python3 tools/jq_reconcile/factor_reconcile.py compare \
  --out /tmp/jq_factor_reconcile
```

### 本地评测精度

`plan` 比较 Python 复算值 `actual` 与 Rust 报告值 `expected`。受 `booksize` 放大的金额在量级达到 1 亿时，相邻双精度数的间距约为 `1.49e-8`。因此只对下表列出的金额使用组合容差。

| 报告位置 | 金额字段 |
| --- | --- |
| `constraints` | `intended_buy_amt`、`blocked_buy_amt` |
| `portfolio`、`yearly_breakdown[]` | `excess_pnl` |
| `daily[]` | `raw_pnl`、`excess_pnl`、`cum_excess_pnl` |

金额要求 `abs(actual - expected) <= 1e-9 + 1e-12 * max(abs(actual), abs(expected))`。其余数值包括 IC、Rank IC、换手率、分位收益和各类比率，绝对误差必须严格小于 `1e-9`。预热天数必须相同。非有限数值、字段缺失及序列长度不一致均导致校验失败。

本地与研究环境共用的 `factor_core.py` 对 `log1p` 和带符号的 `power` 逐元素调用标量数学函数，减少不同向量指令造成的舍入差异。结果直接写入双精度数组，广播视图按需读取。大面板上的标量运算耗时高于 NumPy 向量运算。零底数仅在指数为正时返回零，负底数对绝对值求幂后恢复原符号，溢出保留有符号无穷。

### 输出产物说明

- `local_core_verification.json` 使用 `passed` 表示逐项校验结果。`max_abs_diff` 保留所有有限误差的原始最大值，`max_strict_abs_diff` 仅统计严格绝对容差字段。按因子查看 `checks` 各组中以字段路径为键的 `violations`，可核对实际值、期望值、绝对误差、相对误差和容差上限。相对误差分母取两侧绝对值的最大值。`non_numeric_mismatches` 列出结构和非数值差异。
- `factor_reconcile_report.json`：
  - `metrics` & `deltas`：本地 `qsuite`、聚宽原生 `jq_native` 以及开启板块/行业中性化时自动附带的两组控制变量归因变体（`jq_sw2021_backfill` 固定最新申万行业回填、`jq_is_st_only` 仅按 `is_st` 过滤风险股）的全量指标与差值；
  - `fraction_of_native_gap_closed`：各控制变量对两边原生指标微小差距的解释比例；
  - `time_series`：逐日 IC、Rank IC、原始收益、超额收益的 Pearson/Spearman 相关系数、MAE/RMSE 以及 `2021-12-13` 申万改版前后可投股票池规模对比；
  - `alpha_snapshots`：抽样截面日的全市场单票 `alpha` 相关性、可投池差集（`qsuite_only` / `joinquant_only`）与 Top-5 个股偏差明细。

---

## 5. 离线单元测试

在不依赖外部网络与本地行情目录的情况下运行全部单测：

```bash
python3 -m unittest discover -s tools/jq_reconcile -p "test_*.py"
```
