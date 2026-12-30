# 回测一键诊断、分年/分月归因与多组对比

## 1. 背景与目标

在多轮回测与 `phase-sweep` 实验中，研究员以往需要手写脚本拉取全量净值曲线计算分年/分月表现、Top-N 回撤、相关系数矩阵，并手动提取 `task_id` 检索日志中的 `WARN` / `ERROR` 与 `[RISK_SUMMARY]`。

常规报告与多组对照复用已归档的净值、绩效和日志，无需重跑回测。开启 [CNE5 持仓归因](cne5.md#3-回测持仓归因) 后，由同协议版本的 `qworker` 读取固定行情快照、解压日终持仓并计算逐日贡献。

## 2. 分层架构与接口契约

```text
qsuite CLI (bins/qsuite)
  ├─ backtest report  <target> [--cne5 [--benchmark <INDEX|none>]] [--monthly] [--top-dd 5] [--format table|markdown|json]
  └─ backtest compare [targets...] [--targets a,b,...] [--baseline x] [--sort ...] [--format table|markdown|json]
          │ HTTP GET (readonly / research / admin)
          ▼
qsuited HTTP (bins/qsuited/src/http/backtests.rs)
  ├─ GET /studies/{target}/backtests/report/{exp_target}?monthly=false&top_dd=5&cne5=false
  └─ GET /studies/{target}/backtests/compare-targets?targets=...&baseline=...&sort=...
          │
          ▼
JobManager 诊断与聚合层 (crates/qsuite-jobs/src/manager/backtest_report.rs)
  ├─ BacktestStore 批量只读查询 (backtest_equity + backtest_archive_chunks)
  ├─ 可选 CNE5 归因（gzip 持仓块透传至 qworker，返回逐日汇总）
  ├─ CAS blobs_dir 流式解压扫描日志 (旧运行回退 task_log 文件)
  └─ market_data::read_index_daily_bar (仅 000300.SH / 000852.SH，硬截断 <= unlocked_end_date)
```

### Design Rationale

- **独立 `/backtests/report/{exp_target}` 而非扩展 `/backtests/resolve/{exp_target}`**：`backtest show` 等轻量元数据查询复用 `resolve`，避免为其引入净值曲线与 gzip 日志解压开销。
- **`compare-targets` 向后兼容扩展**：保留既有 `baseline_id / baseline_kind / baseline_name / rows[*] / warnings` 全部字段，增量附加 `overlap_days`、`correlation_matrix`、`excess_vs_baseline`、`utilization`、`total_rejected`、`reject_stats`、`index_exposures` 与 `series_days`。
- **零数据库迁移与纯只读事务**：所有统计在内存中按需聚合，单次批量 SQL 读取全部成员净值与日志归档哈希，防止 N+1 查询与长时间持有写锁。
- **防 OOM 护栏**：`compare-targets` 最多展开 `512` 条底层 member run 净值曲线；单 run 日志流式解压扫描上限 `64 MiB`；每 run 保留末尾最多 `20` 条 `[RISK_SUMMARY]`，抽样最多 `5` 条 `WARN`/`ERROR`。

### 2.1 `GET /studies/{target}/backtests/report/{exp_target}`

- **Query 参数**：
  - `cne5` 默认为 `false`。设为 `true` 后可用 `benchmark` 指定指数或 `none`（绝对收益），省略该参数时采用策略基准。基准覆盖仅作用于 CNE5 归因。相位组成员的策略基准不同时须显式指定基准。
  - `monthly: bool`（默认 `false`）：是否返回分月表现表。
  - `top_dd: usize`（默认 `5`，范围 `1..=20`）：返回 Top-N 非重叠回撤区间数。
- **Response JSON**：
  - 保留 `resolve` 同构字段：`kind` (`"single"` | `"group"`), `summary`, `run`（单 run）或 `group_id` / `name` / `phases`（相位组）。
  - 新增字段：
    - `cne5` 仅在请求归因时返回。包含行情清单、实际使用的基准、全期 `full`、分年 `yearly`、可选分月 `monthly` 和未覆盖明细 `uncovered_days`。各期贡献及权重为小数，风格暴露为标准化载荷。缺少日终持仓归档时返回错误。
    - `notices`: 去重汇总 `metrics.notices`（含避险 ETF 上市前降级等提示）。
    - `composite`: 仅 `group` 返回错峰等权组合汇总指标（`overlap_days / cagr / ann_vol / sharpe / max_dd / calmar / avg_util`）。
    - `index_exposures`: `000300.SH` 与 `000852.SH` 的全期日收益 OLS `{ pairs, beta, correlation }`。
    - `yearly`: `Vec<PeriodAttribution>`（`period / trading_days / ret / ann_vol / sharpe / max_dd / avg_util / benchmark_ret / excess_ret`）。
    - `monthly`: `Option<Vec<PeriodAttribution>>`（仅 `monthly=true` 时返回，`period` 为 `YYYY-MM`）。
    - `top_drawdowns`: 按深度降序排列的非重叠水下周期（`rank / depth / peak_date / trough_date / recovery_date / drawdown_days / recovery_days / total_days`）。
    - `reject_stats`: `{ total_rejected, partial_fill_count, counts, non_zero }`（`non_zero` 仅列计数大于 0 的规范原因名）。
    - `log_diagnostics`: `{ source, warn_count, error_count, risk_summary_total, risk_summaries, sample_warnings, sample_errors, truncated }`。

### 2.2 `GET /studies/{target}/backtests/compare-targets`

- **Query 参数**：`targets`（`2..=64` 个，逗号分隔）、`baseline`（默认首项）、`sort`（`created | sharpe | calmar | cagr | maxdd`）。
- **新增顶层字段**：
  - `overlap_days`: 全部目标共同交集交易日数。
  - `correlation_matrix`: `{ ids, names, matrix, pair_overlap_days }`（严格对齐排序后的 `rows` 顺序）。
- **新增行字段（`rows[*]`）**：
  - `utilization`: `MetricSummary`（资金利用率均值/标准差）。
  - `total_rejected`、`reject_stats`: 汇总拒单计数。
  - `index_exposures`: `000300.SH` / `000852.SH` OLS 暴露。
  - `series_days`: 该目标自身日收益序列天数（组为相位共同交集天数）。
  - `excess_vs_baseline`: 非基线行相对基线的 `{ overlap_days, cum_excess_return, ann_excess_return, tracking_error, ir, corr_to_baseline }`。

### 2.3 CLI 契约

- 新增 `ReportFormatArg`（`table` 默认 | `markdown` | `json`）。全局 `--json` 等价于 `--format json`；同时传 `--json` 与非 `json` 的 `--format` 直接报错。
- `qsuite backtest report <target> [--cne5 [--benchmark <INDEX|none>]] [--monthly] [--top-dd <1..=20>] [--format table|markdown|json]`
- `qsuite backtest compare [targets...] [--targets <ids>] [--baseline <id>] [--sort <metric>] [--format table|markdown|json]`
  - `>= 2` 个目标（含两个数字 ID、组 ID、混合名称）统一调用 `/backtests/compare-targets`；
  - 传入单个 `group_id` 时展开其全部已完成 `run_ids` 后同样调用 `/backtests/compare-targets`，统一获得相关性矩阵、超额/IR、Beta 与 Markdown 输出。

## 3. 核心数学口径

1. **无风险日利率与期指标**：与 `qsuite-backtest::metrics` 严格同口径（支持 `compound_252` 与 `simple_252`；`ann_vol = s_r * sqrt(252)`，`sharpe = (mean(r) - r_f) * sqrt(252) / s_r`，`avg_util = mean(clamp((market_value + margin_used) / total_equity, 0, 1))`）。
2. **单 run `yearly` 与 `monthly`**：`yearly` 直接透传已持久化 `metrics.yearly` 保证与 `backtest show` 完全一致；`monthly` 按 `(year, month)` 分片复算，首月可通过 `benchmark_close / benchmark_nav` 还原基准期初收盘价。
3. **相位组错峰等权日收益序列**：取组内全部成员共同交易日交集 $D_{\text{group}}$（`overlap_days = |D_group|`），每日等权均值 $r_{\text{comp}, t} = \frac{1}{K}\sum_{k=1}^{K} r_{k, t}$，复利累计生成错峰组合净值 $\text{NAV}_t = \prod_{s \le t}(1 + r_{\text{comp}, s})$。
4. **Top-N 非重叠回撤**：单遍扫描净值序列，自前高跌破至重回前高计为一次完整周期；期末未收复时 `recovery_date = null`；按回撤深度降序、峰值日期升序取前 N。
5. **市场 Beta（`000300.SH` / `000852.SH`）**：读取 `index_daily_bar` 并经 Study `unlocked_end_date` 硬截断后做单遍 Welford OLS；若指数日线缺失导致有效配对不足 2 日，回退复用 `holdings_attribution.index_exposures`。
6. **相对基线超额与 IR**：按两两共同交易日交集 $D_{i,b}$ 对齐日收益，令 $a_t = r_{i,t} - r_{b,t}$，计算 `cum_excess_return`、`ann_excess_return = CAGR_i - CAGR_b`、`tracking_error = s_a * sqrt(252)`、`ir = mean(a) * sqrt(252) / s_a`。
7. **日志诊断与回退**：优先流式解压扫描不可变 CAS `backtest_archives (kind='logs')`，无归档的旧运行回退 `task_log` 文件；同时强化 `read_backtest_run_logs`，在滚动日志已轮转缺失时自动回退读取 CAS 归档日志。
8. **CNE5 持仓归因**按[七项日收益拆解及 Carino 期间链接](cne5.md#日度拆解)计算。相位组先对共同交易日的收益和贡献等权平均，再逐期链接。服务进程最多缓存 8 份逐日汇总，成功结果可复用 120 秒。相同请求共享计算。若 8 份均在计算中，其他归因请求返回 HTTP 409。

## 4. 验证范围

- `qsuite-backtest-store` 单元测试：批量净值曲线与归档日志哈希查询、Study/Segment 可见性过滤、损坏归档校验。
- `qsuite-jobs` 单元测试：单 run 分年/分月（含首月基准还原）、Top-N 回撤（已收复与未收复）、相位组错峰等权合成与 `overlap_days`、OLS Beta 与 Study 防火墙截断、相关性矩阵、相对基线超额/IR、CAS 多块日志解压与截断护栏。
- `qsuited` HTTP 集成测试覆盖 `/backtests/report/{target}` 与 `/backtests/compare-targets`。CNE5 归因通过本地 `qworker` 校验结算月份、可见范围、持仓归档完整性和缺表错误。
- `qsuite` CLI 单元与远程契约测试：`--monthly`、`--top-dd`、`--format table|markdown|json`、`--json` 冲突校验及 GFM Markdown/Table 渲染。
