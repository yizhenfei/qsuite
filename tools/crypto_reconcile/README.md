# 加密货币三层外部对账工具链（`tools/crypto_reconcile`）

对标 A 股的聚宽交叉对账工具链（[`tools/jq_reconcile`](../jq_reconcile/README.md)），本目录提供独立只读旁路验收套件，逐层校验**行情数据底座（R1）、因子 DSL 与 CTA 时序评测（R2）、策略回测账本（R3）**。

## 运行环境

复用本机预同步的量化 Python 环境（也可直接通过统一门禁入口 `scripts/qa-check.sh reconcile` 运行离线对账测试）：

```bash
# 推荐：通过统一门禁入口运行（同时覆盖 jq_reconcile 与 crypto_reconcile）
scripts/qa-check.sh reconcile

# 或直接运行离线单测（unittest / pytest 双兼容）
/data/environments/qsuite-reconcile/.venv/bin/python -m unittest discover -s tools/crypto_reconcile -p "test_*.py" -v
uv run --no-sync --offline --no-cache --project /data/environments/quant \
  pytest tools/crypto_reconcile/

# 静态检查（规则定义于仓库根目录 ruff.toml）
uv run --no-sync --offline --no-cache --project /data/environments/quant \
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
# R1 币安 REST + OKX 跨通道核验（实盘模式需安装 requests 与代理分流）
uv run --no-sync --offline --no-cache --project /data/environments/quant \
  python tools/crypto_reconcile/r1_data_reconcile.py --market-dir /path/to/market --live

# R2 与 Rust qsuite-eval 导出 JSON 对拍
uv run --no-sync --offline --no-cache --project /data/environments/quant \
  python tools/crypto_reconcile/r2_factor_eval_reconcile.py --rust-report eval_report.json

# R3 独立 exact-Decimal 账本验收（可选 --engine nautilus，需单独安装 NautilusTrader）
uv run --no-sync --offline --no-cache --project /data/environments/quant \
  python tools/crypto_reconcile/r3_backtest_reconcile.py --engine decimal --rust-run run_export.json
```

> 说明：当前 `/data/environments/quant` 离线环境未预装 `nautilus_trader`，因此 `r3_backtest_reconcile.py` 默认使用独立编写的 exact-`Decimal` 参考账本引擎完成 `R3.1–R3.5` 全量验收；若后续安装 `nautilus_trader`，可直接通过 `--engine nautilus` 切换对比。
