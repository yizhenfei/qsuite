# 加密货币研究与回测使用手册

本文档说明如何在 QSuite 中完成加密货币（现货与 U 本位永续合约）行情同步、因子编写、CTA 扣费时序评测、LightGBM / GRU 时序建模以及统一 USDT 保证金回测。完整架构设计见[加密货币多市场支持设计](../design/crypto-market.md)。

---

## 1. 行情数据同步（`qdata --market crypto`）

加密历史数据来自币安公开归档（零 API Key），落盘于 `<market_dir>/crypto/`，与 A 股数据完全隔离：

- 网络分流由宿主机 **Mihomo TUN** 透明接管，应用层不包含代理参数或 `QSUITE_CRYPTO_PROXY`。
- 所有时间戳统一归一化为 **UTC 毫秒整分对齐**（含 2025 年起现货 CSV 16 位微秒自动除以 `1000`），归档下载强制校验 `.CHECKSUM` SHA-256。
- `1m` 连续稠密网格对停机维护空档补齐 `Halted` Bar（四价继承前收、量额为 `0`）；超过 `24h` 异常断档直接失败拦截。

```bash
# 全量/增量同步 BTCUSDT 现货与永续（1m 抓取 + 确定性离线聚合 15m/1h/4h/1d）
qdata --market crypto sync \
  --symbol BTCUSDT \
  --start 2020-01-01 \
  --intervals 1m,15m,1h,4h,1d

# 查看已发布快照水位线与覆盖范围
qdata --market crypto status
```

### 六维数据覆盖起点

| 数据维度 | 说明 | 覆盖起点 / 周期 |
| --- | --- | --- |
| 现货 / 永续 K 线 | OHLCV、成交额、笔数、主动买量/买额 | `2019-09`（永续）/ `2017-08`（现货），`1m / 15m / 1h / 4h / 1d` |
| 标记价格（Mark Price） | 盯市未实现盈亏与强平判定价（防插针） | 与永续同周期 |
| 标的现货指数（Index Price） | 现货综合公允价，用于计算期现基差 | 与永续同周期 |
| 资金费率（Funding Rate） | UTC `00:00 / 08:00 / 16:00` 8h 结算事件序列 | 事件驱动（无 Bar 污染） |
| 持仓量（Open Interest） | 币安 `metrics` `5m` 持仓量与多空比 | **自 `2021-12-01` 起** |

---

## 2. 因子 DSL 与 `MarketMask` 约束

编写因子前先执行能力自省：

```bash
qsuite capabilities --market crypto --json
qsuite factor check factors/btc_mom.toml --market crypto --json
```

### 硬约束（静态类型检查直接拦截）

- **禁用全部横截面与行业算子**：`cs_rank`、`cs_zscore`、`cs_scale`、`cs_ind_neutralize_sector`、`cs_ind_neutralize_industry` 在 `crypto` 市场直接报错。
- **禁用 A 股专属字段**：涨跌停、行业归属、股本市值、ST/停牌、ETF 份额等。
- **新增 17 个加密内置字段**：`funding_rate`、`mark_close`、`mark_high`、`mark_low`、`index_close`、`perp_basis`、`open_interest`、`oi_value`、`taker_buy_volume`、`taker_buy_quote`、`net_taker_vol`、`trade_count`、`top_long_short_ratio`、`long_short_ratio`、`taker_ls_vol_ratio`、`funding_cum_24h`、`is_perp`（全部严格按 Bar 收盘点 Point-in-Time 对齐）。
- **无 `returns` 内置字段**：请使用 `ts_ret(close, 1)`。
- **最大滚动窗口**：A 股为 `252`，加密货币提升至 **`2880`**（可覆盖 `1h` 120 天或 `15m` 30 天）。

### `ts_*` 窗口周期换算速查

| 物理时长 | `15m` | `1h` | `4h` | `1d` |
| --- | ---: | ---: | ---: | ---: |
| 1 天 | `96` | `24` | `6` | `1` |
| 7 天 | `672` | `168` | `42` | `7` |
| 30 天 | `2880` | `720` | `180` | `30` |
| 90 天 | —（超上限） | `2160` | `540` | `90` |

---

## 3. 创建课题与 CTA 扣费时序评测

```bash
qsuite study create \
  --market crypto \
  --name "BTC 1h CTA 择时" \
  --template standard \
  --universe BTCUSDT-PERP.BINANCE \
  --benchmark BTCUSDT.BINANCE \
  --bar-interval 1h \
  --fee-bps 5 \
  --segment 2020-01-01:2024-12-31 \
  --segment 2025-01-01:
```

加密单因子评测采用 **CTA 扣费时序回测口径**：

- 因果 MAD 缩尾滚动 Z-Score 映射目标仓位（`Delay = 1 Bar`、`Halted` 冻结持仓、1x 复利破产锁定）。
- 扣除单边 Taker 手续费（默认永续 `5 bps`、现货 `10 bps`）及事件驱动 8h 资金费。
- 核心指标：**`net_sharpe`**（扣费净夏普）、**`net_sortino`**、**`net_calmar`**、**`profit_factor`**、**`max_drawdown`**、**`daily_turnover`**、**`net_bps_per_turnover`**、多空独立夏普、手续费/资金费拖累、相对 BTC HODL 超额及 **`positive_subperiod_ratio`**。

---

## 4. 时序 ML 建模（LightGBM 与 GRU）

- **LightGBM**：加密课题强制使用因果预处理 **`FeaturePreprocess::TsZscore`** 与波动率标准化标签 **`LabelMode::VolScaledReturn`**（`schedule_strict` 双侧隔离期 `embargo >= H + 1`）。
- **GRU**：支持 **`GruLoss::NetSharpe`** 可微扣费夏普轨迹损失（连续序列前向、`tanh` 多空 / `sigmoid` 仅多仓位头、平滑换手惩罚、多种子有界平均）。

---

## 5. 策略开发（SDK ABI v3 统一 USDT 保证金账户）

新建加密策略内置两套开箱即编译模板：

- `crypto_factor_cta`：时序信号多空仓位跟踪（`order_target_weight_bps` 支持永续负权重做空 + 换手死区防抖）。
- `crypto_funding_arb`：现货 + 永续 1:1 资金费率期现套利骨架。

关键约束：
- `Money` / `Price` / `Qty` 为携带 `(Currency, scale)` 单位的 16 字节自描述定点类型，跨币种混算/比较会触发 `CurrencyMismatch` 或编译拦截。
- 统一 USDT 账户同时可见全部已入库现货（`BTCUSDT.BINANCE`）与永续（`BTCUSDT-PERP.BINANCE`）。
- 强平严格按 **Mark Price** 盘中极值判定，支持 `StopMarket`、`reduce_only`、`post_only` 与可选 `intrabar_1m: true`。
- 验收与对账工具链见 [`tools/crypto_reconcile/README.md`](../../tools/crypto_reconcile/README.md)。
