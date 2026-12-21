# 加密货币三层外部对账工具链（`tools/crypto_reconcile`）

对标 A 股的聚宽交叉对账工具链（[`tools/jq_reconcile`](../jq_reconcile/README.md)），本目录提供独立只读旁路验收套件，逐层校验**行情数据底座（R1）、因子 DSL 与 CTA 时序评测（R2）、策略回测账本（R3）**。

## 运行环境

复用本机 TI600 上预同步的量化 Python 环境：

```bash
# 离线自检（覆盖 R1.1–R1.5 / R2.1–R2.3 / R3.1–R3.5 全部核心门禁）
uv run --no-sync --offline --no-cache --project /Volumes/TI600/environments/quant \
  pytest tools/crypto_reconcile/

# 静态检查
uv run --no-sync --offline --no-cache --project /Volumes/TI600/environments/quant \
  ruff check --no-cache tools/crypto_reconcile/
```

## 三层对账范围

| 层级 | 脚本 | 验收项与门禁 |
| --- | --- | --- |
| **R1 数据层** | `r1_data_reconcile.py` | `R1.1` `1m -> 15m/1h/4h/1d` 精确上卷守恒与 REST 逐位 `0` 误差；`R1.2` 2025 现货 µs → ms 归一化；`R1.3` 停机维护窗 `Halted` 补齐（继承前收、量额为 0）；`R1.4` 标记价/指数价与 8h 资金费率 `0` 误差且时间戳整分 `< 1s`；`R1.5` OKX 现货收盘偏差 `<= 0.3%` |
| **R2 研究与建模层** | `r2_factor_eval_reconcile.py` | `R2.1` 六维字段 Point-in-Time 零穿越对齐（相对误差 `< 1e-12`）；`R2.2` 因果 MAD 缩尾滚动 Z-Score 仓位与扣费/资金费净收益（步进 `< 1e-9`，汇总指标 `< 1e-8`）；`R2.3` 因果 EWMA `VolScaledReturn` 标签（`< 1e-7`）与严格隔离期 `E >= H + 1` |
| **R3 回测账本层** | `r3_backtest_reconcile.py` | `R3.1` 现货均线趋势（`10^-8 BTC` 步长、`< 1e-8` 现金）；`R3.2` 永续双向翻转 + 标记价 `uPnL` + UTC `00/08/16` 8h 资金费（`<= 0.0001 USDT`）；`R3.3` 限价 Maker (2 bps) vs Taker (5 bps) + `post_only`/`reduce_only`；`R3.4` 现货+永续 1:1 期现套利（对冲残差 `0`）；`R3.5` 10x 标记价强平（含插针防误爆反例）+ `StopMarket` + `intrabar_1m` |

## 在线实盘对账命令示例

```bash
# R1 币安 REST + OKX 跨通道核验（需宿主机 Mihomo TUN 分流）
uv run --no-sync --offline --no-cache --project /Volumes/TI600/environments/quant \
  python tools/crypto_reconcile/r1_data_reconcile.py --market-dir /path/to/market --live

# R2 与 Rust qsuite-eval 导出 JSON 对拍
uv run --no-sync --offline --no-cache --project /Volumes/TI600/environments/quant \
  python tools/crypto_reconcile/r2_factor_eval_reconcile.py --rust-report eval_report.json

# R3 独立 exact-Decimal 账本验收（可选 --engine nautilus，需单独安装 NautilusTrader）
uv run --no-sync --offline --no-cache --project /Volumes/TI600/environments/quant \
  python tools/crypto_reconcile/r3_backtest_reconcile.py --engine decimal --rust-run run_export.json
```

> 说明：当前 `/Volumes/TI600/environments/quant` 离线环境未预装 `nautilus_trader`，因此 `r3_backtest_reconcile.py` 默认使用独立编写的 exact-`Decimal` 参考账本引擎完成 `R3.1–R3.5` 全量验收；若后续安装 `nautilus_trader`，可直接通过 `--engine nautilus` 切换对比。
