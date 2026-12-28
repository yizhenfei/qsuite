# 加密货币（比特币）全栈接入架构设计

本文档定义 QSuite 在保持既有沪深 A 股生产数据与截面选股体系零破坏的前提下，新增**加密货币多周期时序研究与现货/永续合约回测体系**的完整工程架构，覆盖：多市场物理隔离存储、币安（Binance）六维零鉴权数据采集与多周期确定性上卷、声明式数据引擎与微观衍生品字段扩展、CTA 原生时序评测与挖掘门禁、LightGBM / GRU 时序波动率标准化与可微扣费夏普建模、统一 USDT 保证金回测引擎（SDK ABI v3）、SQLite 单库无损 Schema 演进，以及 Web 控制台顶栏市场域切换规范。

底层存储与单库治理遵循[常驻服务数据库与文件存储正式架构设计](storage-architecture.md)，声明式面板调度遵循[声明式数据引擎架构设计](declarative-data-plan.md)，研究课题多样本段单向推进防火墙遵循[研究课题（`Study`）与可配置「样本段 × 研究环节」架构设计](study-workflow.md)，无状态算力节点协议遵循[`qworker` 无状态纯算力节点与分布式算力集群设计](qworker.md)。

## 设计状态与变更约定

本文档为 `bitcoin_data_integration` 分支的待审设计基线。经用户审阅确认后再启动正式代码实现；实施过程中若需调整存储协议、评测指标公式、账本强平规则或数据库表契约，须先同步更新本文档并获得确认。

---

## 1. 设计目标、职责边界与关键架构取舍（Design Rationale）

### 1.1 目标范围

1. **市场与品种定位**：聚焦以 **比特币（`BTCUSDT`）** 为核心的主流加密货币**时序择时、趋势跟踪与期现套利**（不做百币横截面选币）；底层配置采用交易对列表（默认 `symbols = ["BTCUSDT"]`），后续增加 `ETHUSDT` 等核心币种仅需修改配置而无需改动表结构或代码。
2. **全量币安原生零鉴权六维数据**：以 **Binance** 为标准交易所（标识保留 `exchange` 维度，不跨所硬拼早期异构历史），一次性覆盖：
   - 现货 `1m` K 线（`2017-08-17` 起，含成交笔数与主动买盘量/额 CVD 订单流）；
   - U 本位永续合约 `1m` K 线（`2019-09-08` 起，含成交笔数与主动买盘量/额）；
   - 永续标记价格 `1m` K 线（`markPriceKlines`）与标的现货指数 `1m` K 线（`indexPriceKlines`）；
   - 永续历史资金费率结算序列（`fundingRate`）；
   - 永续 `5m` 衍生品持仓与多空情绪序列（`metrics`，`2021-12-01` 起：总持仓量/额 Open Interest、大户持仓/账户多空比、全市场账户多空比、主动买卖量比）。
3. **端到端全链路闭环**：打通 `qdata` 离线采集构建校验 → `qsuite-data-engine` 多周期面板 → `Study` 时序课题（LLM 公式挖掘 + LightGBM 合成 + GRU 时序神经网络训练/挖掘） → `qbacktest` / 全局策略库统一 USDT 保证金回测 → `qsuited` / `qworker` CAS 内网算力分发 → Web 控制台与远程 `qsuite` CLI。
4. **运维与网络边界**：日常行情增量同步坚持与现有 A 股一致的**纯外部 `qdata` CLI / 宿主机 Cron 驱动**，`qsuited` 不耦合 `qdata` 子进程，仅动态热感知磁盘最新快照清单、维护独立仓的历史清单 并只读展示水位线；采集网络完全复用宿主机 Mihomo（TUN 透明代理）规则层分流币安域名，QSuite 代码与应用配置内零代理逻辑侵入。

### 1.2 关键架构取舍依据（Design Rationale）

1. **为何采用 `<market_dir>/crypto/` 子目录隔离，而非混入现有 A 股表或彻底拆分顶层目录**：
   - **不可混表**：A 股 `TradingCalendar` 为工作日离散日历（年均约 242 日，北京时间收盘）且强制校验每只挂牌证券在每个开市日无缺漏、整数股成交量、`DECIMAL(18, 4)` 人民币计价；加密货币为 7×24 UTC 连续时间轴、小数持仓（`10^-8 BTC`）、USDT 计价且无涨跌停与除权除息。混入同一套 `manifest.json` 会直接击穿现有全表不变量校验并互相拖累同步水位线。
   - **置于 `<market_dir>/crypto/` 而非全新顶层路径**：现有 A 股文件保留在 `<market_dir>/` 原位无需迁移任何存量生产文件；同时由于 `qsuited` 内网算力集群（`WorkerCluster`）与开发沙盒脚本（`scripts/init-dev-home.sh`）均以 `market_dir` 为只读共享与 CAS 分发根，将加密行情置于 `<market_dir>/crypto/` 可使无公网 IP 的阿里云抢占式 `qworker` 节点直接复用同一套 CAS 传输通道按相对路径 `crypto/data/...` 拉取分片，零额外端口与权限改造。
2. **为何以 `1m` 为唯一采集真源、离线确定性物化多周期，并对交易所停机窗执行等距网格补齐（`Halted`）**：
   - **单真源防漂移**：直接分别抓取多个周期的公开接口不仅请求量翻倍，且在停机恢复边界容易出现跨周期高低收不自洽；仅采集 `1m` 原子序列并在 `qdata build` 离线确定性上卷物化 `1m / 15m / 1h / 4h / 1d`（单币 9 年全套 ZSTD Parquet 总体积仅约 `150~200 MiB`），既满足 8 小时资金费率精确对齐，又让粗周期课题秒级加载无需每次扫描 `1m`。
   - **等距连续网格防滑窗扭曲**：币安在 2017–2023 年间存在约 25 次系统维护停机窗（30 分钟至数小时不等），源端 CSV 在停机期直接缺行。若原样稀疏落盘，下游因子算子 `ts_delay(close, 60)` 与 GRU 滑窗张量 `[T, F]` 会跨过停机缺口把 5 小时前的价格当成 60 分钟前，造成严重的静默时间扭曲。在 `build` 阶段补齐完整等距 UTC 时间网格并将停机缺口显式标记为 `TradeStatus::Halted`（四价继承前收、成交量为 `0`），既保证数组下标差严格等于物理时间差，又能在回测撮合层精准拦截停机期假成交。
3. **为何在加密课题中彻底废除截面 IC / 五分组，改用 CTA 原生扣费时序评测体系**：
   - 单标的（`N = 1`）在同一时刻横截面方差恒为 `0`，截面 IC、`CsRank` 与 Q1~Q5 分组在数学上退化无定义。
   - 更本质的是，比特币有效策略多具有**右偏凸性**（如趋势突破、波动率扩张与资金费率逼空：胜率仅 38%~45%，多数震荡期低仓或空仓，逐根 K 线的简单秩相关系数极低，但盈亏比高、尾部爆发力强）；反之，高频均值回归信号虽然单步自相关显著，却会在单边 `4~5 bps` Taker 手续费下迅速归零。因此不硬套股票截面指标，直接以**因果滚动标准化仓位模拟下的扣费+资金费率净夏普（Net Sharpe）、索提诺（Sortino）、卡玛（Calmar）、获利因子（Profit Factor）、单位换手边际净收益（Net Bps/Turnover）、多空独立归因（剔除纯死多 Beta 幻觉）与跨时段稳健性**作为评测与 Gate 1 准入核心。
4. **为何 LightGBM / GRU 采用因果波动率标准化标签，且为 GRU 引入端到端可微扣费夏普损失**：
   - 比特币跨年波动率差异高达 5~8 倍（如 2020-03 / 2021-05 狂暴期 vs 2023 窄幅期）。直接拟合原始收益率会让高波极端样本垄断梯度；改用因果事前 EWMA 波动率标准化标签 $r^{(H)}_t / (\hat{\sigma}_t \sqrt{H})$ 可使各时期样本处于同量纲信噪比。
   - 对于时序神经网络 GRU，在回归模式之外原生提供**可微扣费净夏普损失（Differentiable Net Sharpe Loss）**，将 `tanh` 输出直接视为目标仓位并在损失函数内显式扣除 $|\hat{w}_t - \hat{w}_{t-1}| \cdot c_{\text{fee}}$，使网络在反向传播中自发抑制不能覆盖手续费的微幅仓位抖动。
5. **为何采用统一 USDT 保证金账本 + 自带币种与小数刻度的强类型 `Money / Price / Qty`**：
   - 同一策略账本内同时支持现货（`BTCUSDT.BINANCE`，纯多头）与 U 本位永续（`BTCUSDT-PERP.BINANCE`，双向多空），既满足单腿现货/永续择时，又能原生闭环表达「买入现货 + 做空等量永续吃资金费率」的期现套利，无需跨账户拼凑净值。
   - 跨 FFI 与策略层**严禁继续传递无单位的裸 `i64` 金额/价格/数量**：将 `Money`、`Price` 与 `Qty` 统一升级为携带计价币种（`Currency::{Cny, Usdt, ...}`）与十进制小数位数（`scale: u8`）的自描述 `#[repr(C)]` 值类型，隐藏裸整数内部表示，在类型与撮合边界直接拦截跨币种混算（如拿 `CNY` 价格下 `USDT` 限价单）与跨刻度（A 股 `10^0` 股 vs 比特币 `10^-8` 枚）乘除量纲错位事故。

---

## 2. 系统分层架构总览

```mermaid
flowchart TD
    subgraph Ingest["数据采集与离线构建层 (bins/qdata + qsuite-ingest)"]
        BN["Binance Vision 归档包 (.zip + .CHECKSUM)<br/>+ Binance REST 尾部已完成窗口补齐"] -->|宿主机 Mihomo 透明分流| Raw["market/crypto/raw/"]
        Raw -->|"qdata --market crypto build (纯离线确定性)"| Parquet["market/crypto/data/*.parquet<br/>+ market/crypto/manifest.json"]
    end

    subgraph DataLayer["统一存储与声明式数据引擎 (qsuite-store + qsuite-data-engine)"]
        Parquet --> CStore["CryptoDataStore + CAS 分发 (/internal/v1/cas/crypto/...)"]
        CStore --> DE["DataEngine (磁盘按市场保真 → 内存统一 Vec<BarTime>)"]
    end

    subgraph Compute["研究、挖掘与回测算力面 (qworker 无状态集群)"]
        DE --> Factor["qsuite-factor (ts_* 时序算子 + 订单流/基差/资金费率/OI 字段)"]
        Factor --> TSEval["qsuite-eval::time_series (CTA 扣费净夏普 / Sortino / 获利因子 / 时序去重)"]
        Factor --> Combine["qsuite-combine (TsZscore + 因果波动率标准化收益回归)"]
        Factor --> GRU["qsuite-gru (因果滑窗 + VolScaled Huber / 可微扣费 NetSharpe Loss)"]
        DE --> BT["qsuite-backtest (统一 USDT 保证金账本 + 8h 资金费率 + 标记价高低点强平)"]
    end

    subgraph Control["控制面与交互入口 (qsuited + Web + qsuite CLI)"]
        DB[("db/qsuite.db (market='cn_a'|'crypto')")]
        Web["Web 控制台 (顶栏「沪深 A 股 / 加密货币」市场域切换)"]
        CLI["远程轻量 CLI (qsuite)"]
        Web <--> DB
        CLI <--> DB
        DB <--> Compute
    end
```

---

## 3. 多市场核心领域模型与 Parquet 存储协议

### 3.1 市场域与标的标识体系（`crates/qsuite-core`）

为遵循分层命名不撞车原则，保留既有沪深 A 股 `SecurityId` 不变，新增市场域枚举 `MarketDomain` 与加密标的标识 `CryptoInstrumentId`（以及跨层枚举/字符串桥接）：

- **`MarketDomain`**：
  - `CnA`（序列化字面量 `"cn_a"`）：沪深 A 股、场内 ETF 与宽基指数；
  - `Crypto`（序列化字面量 `"crypto"`）：加密货币现货与衍生品。
- **`CryptoExchange`**：一期定义 `Binance`（字面量 `"BINANCE"`），预留后续扩展其他交易所。
- **`CryptoProductKind`**：
  - `Spot`（现货，字面量 `"Spot"`）；
  - `UsdtPerp`（U 本位永续合约，字面量 `"UsdtPerp"`）。
- **`CryptoInstrumentId` 规范字符串格式**：
  - 现货：`<BASE><QUOTE>.<EXCHANGE>`，例如 **`BTCUSDT.BINANCE`**；
  - U 本位永续：`<BASE><QUOTE>-PERP.<EXCHANGE>`，例如 **`BTCUSDT-PERP.BINANCE`**；
  - 长度上限约束为 `24` 字节 ASCII 图形字符，严格区分现货与永续，避免套利策略中同账户双腿符号冲突。
- **`BarTime(pub i64)` 与 `BarInterval`（全市场内存统一时间坐标）**：
  - `BarTime(pub i64)` 为 8 字节 `#[repr(transparent)]` 值类型（`Copy + Ord + Eq + Hash`），统一表示单根 K 线的物理 **UTC 开盘毫秒时间戳**，贯穿 `DataEngine`、`MarketPanel`、LGBM/GRU 滚动折切分、`BacktestEngine` 与 `qsuite-strategy-sdk`；
  - `BarInterval` 定义受控周期：`M1`（`"1m"`, `60_000 ms`）、`M15`（`"15m"`, `900_000 ms`）、`H1`（`"1h"`, `3_600_000 ms`）、`H4`（`"4h"`, `14_400_000 ms`）、`D1`（`"1d"`, `86_400_000 ms`）；
  - 加密货币所有周期严格按 **UTC 零点整数倍对齐**（`open_time_ms % interval_ms == 0`），表示左闭右开区间 $[t,\ t + \Delta)$；沪深 A 股磁盘层继续保留 `TradeDate`（`DATE32`）不动，在加载入内存时确定性映射为当日开盘时刻 `09:30:00+08:00`（`UTC 01:30:00Z`，收盘时刻为 `15:00:00+08:00` = `UTC 07:00:00Z`），并支持通过 `(ms + 8h).div_euclid(86_400_000)` 与 `TradeDate` 无损双向互转。

### 3.2 目录布局与 `crypto/manifest.json` 协议（`crates/qsuite-store`）

```text
<market_dir>/
├── manifest.json                                        # 既有沪深 A 股快照清单（原位零改动）
├── manifest.history/
├── patches/
├── raw/
├── data/
└── crypto/                                              # 新增：加密货币独立行情空间
    ├── .lock                                            # 加密数据集单写者排他锁
    ├── manifest.json                                    # 加密行情唯一原子快照指针
    ├── manifest.history/                                # 最近 N 份历史加密清单留档（供回滚与 GC 追踪）
    ├── patches/                                         # 可选确定性修正补丁目录（如异常脏点修正）
    ├── raw/
    │   └── binance/
    │       ├── spot/klines_1m/<symbol>/{monthly,daily,rest}/...
    │       └── um_perp/
    │           ├── klines_1m/<symbol>/{monthly,daily,rest}/...
    │           ├── mark_klines_1m/<symbol>/{monthly,daily,rest}/...
    │           ├── index_klines_1m/<symbol>/{monthly,daily,rest}/...
    │           ├── funding_rate/<symbol>/{monthly,rest}/...
    │           └── oi_metrics_5m/<symbol>/{daily,rest}/...
    ├── logs/                                            # 加密采集与离线构建 JSONL 审计日志
    └── data/
        ├── crypto_instrument.<sha256_16>.parquet
        ├── crypto_funding_rate.<sha256_16>.parquet
        ├── crypto_kline/<interval>/<YYYY>.<sha256_16>.parquet
        ├── crypto_mark_index/<interval>/<YYYY>.<sha256_16>.parquet
        └── crypto_oi_metrics/<interval>/<YYYY>.<sha256_16>.parquet
```

**`crypto/manifest.json` 结构规范**：

```json
{
  "schema_version": 1,
  "market": "crypto",
  "generated_at": "2026-12-19T12:00:00Z",
  "cutoff_time_ms": 1797638400000,
  "cutoff_time_utc": "2026-12-19T00:00:00Z",
  "intervals": ["1m", "15m", "1h", "4h", "1d"],
  "symbols": ["BTCUSDT"],
  "tables": {
    "crypto_instrument": { "path": "data/crypto_instrument.4a9c...parquet", "row_count": 2, "byte_size": 3120, "sha256": "..." },
    "crypto_funding_rate": { "path": "data/crypto_funding_rate.91be...parquet", "row_count": 7960, "byte_size": 148200, "sha256": "..." },
    "crypto_kline": {
      "1m": { "row_count": 8742100, "partitions": [{ "year": 2017, "path": "data/crypto_kline/1m/2017.c301...parquet", "row_count": 195600, "byte_size": 3412090, "sha256": "..." }] },
      "15m": { "row_count": 582806, "partitions": [...] },
      "1h": { "row_count": 145701, "partitions": [...] },
      "4h": { "row_count": 36425, "partitions": [...] },
      "1d": { "row_count": 6071, "partitions": [...] }
    },
    "crypto_mark_index": { "1m": { ... }, "15m": { ... }, "1h": { ... }, "4h": { ... }, "1d": { ... } },
    "crypto_oi_metrics": { "15m": { ... }, "1h": { ... }, "4h": { ... }, "1d": { ... }, "5m": { ... } }
  }
}
```

- **GC 与开发沙盒联动**
  - `StorageMaintenanceWorker` 在外仓维护后对可写的 `<market_dir>/crypto` 调用独立的 `gc_unreferenced_crypto_parquet`。它与 `qdata --market crypto gc` 只按本仓规则裁剪可识别的历史清单。Parquet 与遗留 staging 全部保留。
  - `scripts/init-dev-home.sh` 在只读模式下天然共享 `<market_dir>/crypto`，在 `--writable-market` 模式下同步使用 `cp -c` / `--reflink=auto` 克隆 `crypto/{manifest.json,data,patches}`。
- **CAS 分发与读租约**
  - `qsuited` 内网 CAS 服务提供 `/internal/v1/cas/crypto/{manifest,manifests/{manifest_id},blobs/{sha256}}` 并放行 `crypto/data/*` 内容哈希校验读取。无公网 `qworker` 将清单与 Parquet 分片分别缓存于 `<cache_root>/crypto/manifests/<manifest_id>.json` 与 `<cache_root>/crypto/blobs/<sha256[..2]>/<sha256>.parquet`。
  - `verify_crypto` 逐文件预检清单中的全部引用。`MarketFileResolver` 返回已打开的文件时，`CryptoDataStore` 在读租约内从该句柄流式复核字节数和 SHA-256，随后释放租约。解码时按同一清单重新取租约，已淘汰的分片可按摘要重新拉取。`qworker` 的计算批次另有整批保护，独立预检每次只占用一个文件的读租约。

### 3.3 5 张核心 Parquet 表结构与全定点精度规范

严禁使用 `f32` / `f64` 落盘，统一使用 `DECIMAL(18, S)`（物理 `INT64`）与 `INT64`：

| 精度常量 | Parquet 逻辑类型 | 最小刻度 | 最大绝对值范围 | 适用列 |
| --- | --- | --- | --- | --- |
| `CRYPTO_PRICE_SCALE = 4` | `DECIMAL(18, 4)` | `0.0001 USDT` | `±99,999,999,999,999.9999` | 四价、标记价、指数价、成交额、持仓额、最小变动价位 |
| `CRYPTO_QTY_SCALE = 8` | `DECIMAL(18, 8)` | `0.00000001 BTC`（1 sat） | `±9,999,999,999.99999999` | 成交量、主买成交量、合约持仓量（OI）、最小下单量与步长 |
| `CRYPTO_RATE_SCALE = 8` | `DECIMAL(18, 8)` | `10^-8`（`0.0001 bps`） | `±9,999,999,999.99999999` | 资金费率、多空比、维持保证金率、手续费率 |

#### 表 1：`CryptoInstrument`（加密标的档案）
- **主键**：`instrument_id`
- **字段**：
  - `instrument_id`（`STRING`，如 `"BTCUSDT.BINANCE"`、`"BTCUSDT-PERP.BINANCE"`）
  - `product_kind`（`STRING`：`"Spot"` | `"UsdtPerp"`）
  - `exchange`（`STRING`：`"BINANCE"`）
  - `symbol`（`STRING`：`"BTCUSDT"`）
  - `base_asset` / `quote_asset`（`STRING`：`"BTC"` / `"USDT"`）
  - `list_time_ms`（`INT64`，首根有效 `1m` K 线 UTC 起始毫秒时间戳；币安 `BTCUSDT` 现货为 `2017-08-17T04:00:00Z`，U 本位永续为 `2019-09-08T17:57:00Z`）
  - `delist_time_ms`（`INT64`，可空，在市为 `null`）
  - `tick_size`（`DECIMAL(18, 4)`，如现货 `0.0100`、永续 `0.1000`）
  - `min_order_qty` / `order_qty_step`（`DECIMAL(18, 8)`，如现货 `0.00001000`、永续 `0.00100000`）
  - `default_maker_fee_rate` / `default_taker_fee_rate`（`DECIMAL(18, 8)`，默认现货 `0.0010` / `0.0010` 或 VIP/BNB 折扣可覆盖；永续 `0.0002` / `0.0005`）
  - `maintenance_margin_rate`（`DECIMAL(18, 8)`，现货为 `0`，BTC 永续默认 `0.0050` 即 `0.5%`）

#### 表 2：`CryptoKline`（现货与永续多周期 K 线，含主动买盘 CVD）
- **主键**：`(instrument_id, open_time_ms)`，按 `(interval, year)` 分区存储并严格升序排列。
- **字段**：
  - `instrument_id`（`STRING`）
  - `open_time_ms`（`INT64`，UTC 毫秒）
  - `open`、`high`、`low`、`close`（`DECIMAL(18, 4)`）
  - `volume`（`DECIMAL(18, 8)`，标的币成交量，单位 BTC）
  - `quote_amount`（`DECIMAL(18, 4)`，计价币成交额，单位 USDT）
  - `trade_count`（`INT64`，成交笔数，`>= 0`）
  - `taker_buy_volume`（`DECIMAL(18, 8)`，买方主动吃单成交量，`0 <= taker_buy_volume <= volume`）
  - `taker_buy_quote_amount`（`DECIMAL(18, 4)`，买方主动吃单成交额，`0 <= taker_buy_quote_amount <= quote_amount`）
  - `trade_status`（`STRING`：`"Trading"` | `"Halted"`）

#### 表 3：`CryptoMarkIndexKline`（永续标记价格与现货指数价格多周期 K 线）
- **适用标的**：`product_kind = UsdtPerp`
- **主键**：`(instrument_id, open_time_ms)`，按 `(interval, year)` 分区。
- **字段**：
  - `instrument_id`（`STRING`）
  - `open_time_ms`（`INT64`）
  - `mark_open`、`mark_high`、`mark_low`、`mark_close`（`DECIMAL(18, 4)`；`2019-09 ~ 2019-12` Vision 标记价归档起点前的极早期永续记录回退采用合约价格并在审计日志标注 `SingleSourceFallback`）
  - `index_open`、`index_high`、`index_low`、`index_close`（`DECIMAL(18, 4)`，可空；早期缺失时为 `null`）

#### 表 4：`CryptoFundingRate`（永续资金费率结算事件表）
- **适用标的**：`product_kind = UsdtPerp`
- **主键**：`(instrument_id, funding_time_ms)`，单文件按主键严格升序。
- **字段**：
  - `instrument_id`（`STRING`）
  - `funding_time_ms`（`INT64`，对齐至整秒/整分钟结算边界，如 UTC `00:00` / `08:00` / `16:00`，注意币安源端偶有几毫秒时间戳尾数如 `:00.003`，清洗时归一化对齐至最近整分钟 `round_to_minute` 并校验偏差 `< 1000 ms`）
  - `funding_rate`（`DECIMAL(18, 8)`，有符号：正数表示多头付给空头，负数表示空头付给多头）
  - `mark_price`（`DECIMAL(18, 4)`，可空；源端未附带早期结算标记价时，在 `build` 阶段对齐关联该结算时刻对应的 `mark_open`）

#### 表 5：`CryptoOiMetrics`（永续持仓量与大户/全市场多空比）
- **适用标的**：`product_kind = UsdtPerp`（自 `2021-12-01` 起覆盖，原始粒度 `5m`，同步按 Point-in-Time 采样对齐物化 `15m / 1h / 4h / 1d`）
- **主键**：`(instrument_id, sample_time_ms)`（`sample_time_ms` 为该快照实际发布观测时刻，对应 Bar 收盘或开盘边界，绝不向前泄露）。
- **字段**：
  - `instrument_id`（`STRING`）
  - `sample_time_ms`（`INT64`）
  - `open_interest`（`DECIMAL(18, 8)`，合约总持仓量 BTC）
  - `open_interest_value`（`DECIMAL(18, 4)`，合约总持仓额 USDT）
  - `top_trader_ls_acc_ratio`（`DECIMAL(18, 8)`，可空，大户账户数多空比）
  - `top_trader_ls_pos_ratio`（`DECIMAL(18, 8)`，可空，大户持仓量多空比）
  - `global_ls_acc_ratio`（`DECIMAL(18, 8)`，可空，全市场账户多空比）
  - `taker_ls_vol_ratio`（`DECIMAL(18, 8)`，可空，主动买卖量比）

---

## 4. `qdata` 加密数据采集、透明网络分流与离线清洗规范

### 4.1 配置文件 `[crypto]` 与宿主机 Mihomo 透明分流

在 `qsuited.toml` 中新增极简可选 `[crypto]` 段（继续保持 `deny_unknown_fields`）：

```toml
[crypto]
# 默认采集交易对列表（每个交易对自动同步 Spot 与 USDT-M Perp）
symbols = ["BTCUSDT"]
```

**宿主机 Mihomo 透明分流（应用层零代理配置）**：由于宿主机 Mihomo 以 TUN 透明代理模式接管系统网络栈，`qsuite-ingest` 无需引入任何 `proxy_url` 配置、环境变量或 `ureq` 代理构造代码，`qdata` 直接发起标准 HTTPS 请求即可；仅需在宿主机 Mihomo 配置文件的 `rules:` 中确保包含币安域名分流规则（沪深交易所/东财/Tushare 继续保持 `DIRECT`）：
```yaml
- DOMAIN-SUFFIX,binance.vision,PROXY
- DOMAIN-SUFFIX,binance.com,PROXY
```

### 4.2 CLI 命令契约（纯外部 CLI / Cron 驱动）

扩展 `bins/qdata` 支持 `--market <cn-a|crypto>`（默认 `cn-a`，100% 兼容既有脚本与 Cron）：

```bash
# 一键增量同步（拉取 -> 离线构建多周期 -> 全表不变量校验）
qdata --market crypto sync

# 指定截止 UTC 时间（默认自动截断至当前时刻前一个完整闭合的 UTC 日线 00:00:00Z；传入 --until-latest <1h|15m|1m> 可追平至最近一个已闭合周期）
qdata --market crypto sync --until-latest 1h
qdata --market crypto sync --until 2026-12-19T00:00:00Z

# 分步执行与状态巡检
qdata --market crypto fetch [--symbol BTCUSDT] [--force]
qdata --market crypto build [--force]
qdata --market crypto verify
qdata --market crypto status
qdata --market crypto gc
```

### 4.3 「Vision 归档主干 + REST 尾部补齐」两级缓存抓取算法

1. **历史已归档月包（`monthly`）优先**：
   - 对早于当月的历史月份，优先下载 `data.binance.vision/data/.../monthly/.../<SYMBOL>-1m-YYYY-MM.zip` 及其同路径 `.CHECKSUM` 文件，在内存校验 ZIP 字节流的 `SHA-256` 与官方 `.CHECKSUM` 完全一致后原子落盘 `raw/`；已落盘且校验通过的历史月包永久冻结跳过。
   - **时间戳单位自适应兼容**：币安现货 Vision 归档自 `2025-01-01` 起将 CSV 时间戳从 **毫秒（13 位，`10^12` 级）切换为微秒（16 位，`10^15` 级）**，而永续合约仍保持毫秒！解析器统一执行确定性量纲识别（`ts >= 10_000_000_000_000_000` 或 `>= 10^15` 时整除 `1_000` 折算为毫秒并断言余数为 `0`），彻底杜绝 2025 年后时间戳膨胀 1000 倍的经典解析 Bug。
2. **当月已归档日包（`daily`）次之**：
   - 对当月已发布的自然日（含 `5m` `metrics` 全历史日包，按并发度受控连接池批量拉取并永久冻结往期日包），下载 `.zip` + `.CHECKSUM` 校验落盘。
3. **尾部未归档窗口 REST 补齐**：
   - 对 Vision 最新日包截止点至目标 `cutoff_time_ms` 之间（通常仅 1~2 天，最多不超过 30 天）的缺口，按分页窗口调用币安公开免鉴权 REST 接口拉取已闭合记录（严格过滤 `close_time >= cutoff_time_ms` 的未收盘动态 Bar），落盘 `raw/.../rest/`。

### 4.4 离线确定性清洗、等距网格补齐与多周期上卷不变量

1. **等距 `1m` 网格与停机补齐**：
   - 在 `[first_bar_aligned, cutoff_time_ms)` 内以 `60_000 ms` 步长扫描：
   - 源端存在记录：置 `trade_status = Trading`（若源端罕见出现 `volume == 0` 且四价相等，仍保留 `Trading`）；
   - 源端缺行：置 `trade_status = Halted`，令 `open = high = low = close = prev_close`，`volume = quote_amount = taker_buy_volume = taker_buy_quote_amount = 0`，`trade_count = 0`，并将连续停机起止区间与持续分钟数写入 `logs/*_build.jsonl` 审计日志（若单次连续缺口超过 `24 小时` 且不在已知维护补丁白名单内，直接报错阻断防止漏抓整月数据静默补平）。
2. **多周期（`15m / 1h / 4h / 1d`）离线确定性上卷公式**：
   - 设大周期窗口 $[T,\ T + k \cdot 60\,000)$ 包含 $k$ 根 `1m` 子 Bar（需 $T \ge \text{instrument.list\_time\_aligned}$ 且 $T + k \cdot 60\,000 \le \text{cutoff\_time\_ms}$，首尾不完整残缺窗口不生成不完整大 Bar）：
   - 若窗口内**全部 $k$ 根**子 Bar 均为 `Halted`：大 Bar 记 `trade_status = Halted`，四价取前一根大 Bar 收盘价，量额笔数全为 `0`；
   - 若窗口内**至少存在 1 根** `Trading` 子 Bar：记 `trade_status = Trading`，仅在 `Trading` 子集 $S_{\text{trd}}$ 上取：
     $$\text{open} = \text{open}(\min S_{\text{trd}}),\quad \text{close} = \text{close}(\max S_{\text{trd}}),\quad \text{high} = \max_{u \in S_{\text{trd}}} \text{high}(u),\quad \text{low} = \min_{u \in S_{\text{trd}}} \text{low}(u)$$
     成交量、成交额、成交笔数、主动买量、主动买额取窗口内精确十进制求和 $\sum$。
3. **6 条强制不变量（`verify` 门禁）**：
   1. **网格连续无洞无重**：每个已发布周期在有效区间内相邻两行恒满足 `t[i] - t[i-1] == interval_ms`；
   2. **价格序合法**：`0 < low <= open <= high` 且 `low <= close <= high`；
   3. **主动买盘有界**：`0 <= taker_buy_volume <= volume` 且 `0 <= taker_buy_quote_amount <= quote_amount`；
   4. **均价包络自洽**：当 `volume > 0` 时，成交均价 `quote_amount / volume` 落在 `[low - tick_size, high + tick_size]` 容差包络内；
   5. **跨周期守恒**：任意 `1d` / `1h` / `4h` / `15m` 分区的总成交量与总成交额与同区间 `1m` 子集之和逐分逐厘相等；
   6. **资金费率单调不重**：`funding_time_ms` 严格递增且 `|funding_rate| <= 0.05`（5% 物理硬边界防解析错位）。

---

## 5. 声明式数据引擎与加密原生因子 DSL 扩展

### 5.1 内存统一时间轴 `Vec<BarTime>`（磁盘各自保真、计算层零分支）

- **边界划分原则（磁盘保真 vs 内存大一统）**：
  - **磁盘存储层不强改存量 A 股格式**：A 股存量 20 余张 Parquet 表（含无时分秒的财报公告日 `ann_date`、除权日 `ex_date`、行业与指数调样日）继续保持 `DATE32`（`TradeDate`）一字节不动，零生产数据迁移风险；`DataEngine` 内部先按无时区歧义的 `TradeDate` 完成全部 A 股基本面与事件表的 Point-in-Time 对齐；
  - **进入内存面板后统一为 `bar_times: Vec<BarTime>`**：将 `MarketPanel`（及下游 `qsuite-combine`、`qsuite-gru`、`qsuite-backtest`）原本的 `dates: Vec<TradeDate>` 统一升级为严格递增的 `bar_times: Vec<BarTime>` + `(market: MarketDomain, interval: BarInterval)`，**彻底不引入双分支 `enum TimeAxis`**，下游计算与切折代码零 `match` 分支，且天然为未来 A 股接入日内分钟/小时线预留同构通道：

| 市场与周期 | 磁盘 Parquet 时间列 | 内存 `BarTime` (`open_ms`) 示例 | 该根 Bar 收盘就绪时刻 (`close_ms`) | 报表序列化输出格式 |
| --- | --- | --- | --- | --- |
| 沪深 A 股 `1d` | `DATE32` (`2026-12-18`) | `2026-12-18 01:30:00Z` (北京时间 `09:30`) | `2026-12-18 07:00:00Z` (北京时间 `15:00`) | `"2026-12-18"`（与存量 API/库表 100% 兼容） |
| 加密货币 `1h` | `INT64` (`1797638400000`) | `2026-12-19 00:00:00Z` | `2026-12-19 01:00:00Z` | `"2026-12-19T00:00:00Z"` |
| 加密货币 `1d` | `INT64` (`1797638400000`) | `2026-12-19 00:00:00Z` | `2026-12-20 00:00:00Z` | `"2026-12-19T00:00:00Z"` |

- **时序算子 100% 零改动复用**：面板底层数值矩阵保持 `[T_rows × N_assets]`（单课题锁定 `BTCUSDT-PERP.BINANCE` 时 `N = 1`）；`crates/qsuite-factor/src/ts_ops.rs` 中已做过纵向条带滑窗优化的全部 `ts_mean / ts_std / ts_corr / ts_rank / ts_zscore / ts_wma / ts_regbeta / ts_argmax` 等时序算子只依赖行长度 $T$ 与窗口步数 $d$（在 `1h` 课题下 `d = 24` 即 24 小时，`d = 168` 即 7 天），可直接无损运行。
- **单一真源驱动的双向市场域静态检查拦截**：
  - 在 `qsuite-factor` 的 `Op` 与 `BuiltinField` 定义处直接绑定 `supported_markets(self) -> MarketMask`（编译期常量真源，同时驱动静态检查器、`GET /api/capabilities` 自省输出与 LLM 挖掘 Prompt 算子字典，杜绝多处手写白名单产生漂移）：
    - **当 `market == Crypto` 时**：静态拒绝所有 `cs_*` 横截面算子、`cs_ind_neutralize*` 申万行业中性化算子、基准指数截面字段（`bench_open` / `bench_close` 等）及 A 股专属基本面/两融/股本字段，返回明确诊断：*“加密货币时序模式不支持横截面或 A 股专属算子/字段 `<name>`，请查阅 `qsuite capabilities --market crypto` 改用 `ts_*` 时序算子与加密衍生字段”*；
    - **当 `market == CnA` 时**：对称静态拒绝 `funding_rate`、`open_interest`、`perp_basis`、`taker_buy_vol` 等加密货币专属字段，防止跨市场误用。

### 5.2 新增加密货币原生内置字段（`BuiltinField`）与零穿越对齐

在观察 Bar $t$（物理区间 $[T_t,\ T_t + \Delta)$ 收盘时刻 $T_t + \Delta$）求值时，严格按 **Point-in-Time（截至 $T_t + \Delta$ 已公开信息）** 对齐加载以下字段：

| 字段分类 | DSL 字段名 | 量纲类型 (`Dim`) | 物理含义与防未来函数对齐口径 |
| --- | --- | --- | --- |
| 基础量价 | `open`, `high`, `low`, `close`, `vwap`, `volume`, `amount`, `returns` | `Price` / `Volume` / `Amount` / `Ratio` | 本品种当前周期真实价格与量额（无除权，`adj_factor ≡ 1.0`；`Halted` 时 `vwap` 取 `close`） |
| 订单流（CVD） | `taker_buy_vol`, `taker_buy_amount` | `Volume` / `Amount` | 买方主动吃单成交量与成交额 |
| 订单流派生 | `net_taker_vol` | `Volume` | 单 Bar 主动净买量 $= 2 \cdot \text{taker\_buy\_vol} - \text{volume}$（累计和即为 CVD） |
| 订单流派生 | `taker_buy_ratio` | `Ratio` | 主动买盘占比 $= \text{taker\_buy\_vol} / \text{volume}$（`volume == 0` 时置 `NaN`） |
| 微观活跃度 | `trade_count` | `Dimensionless` | 单 Bar 成交笔数 |
| 期现与基差 | `mark_close`, `index_close`, `spot_close`, `spot_volume` | `Price` / `Volume` | 同周期同时间戳对齐的标记收盘价、现货指数收盘价及对应现货品种收盘价与成交量 |
| 期现与基差 | `perp_basis` | `Ratio` | 期现相对基差 $= (\text{perp\_close} - \text{index\_close}) / \text{index\_close}$ |
| 资金费率 | `funding_rate` | `Ratio` | 截至当前 Bar 收盘时刻 $T_t + \Delta$ **最近一次已发生结算**（`funding_time_ms <= T_t + \Delta`）的真实资金费率前向填充（严禁提前读取尚未到达结算点的未来费率） |
| 持仓与多空情绪 | `open_interest`, `open_interest_value`, `top_ls_pos_ratio`, `top_ls_acc_ratio`, `global_ls_acc_ratio`, `taker_ls_vol_ratio` | `Volume` / `Amount` / `Ratio` | 取满足 `sample_time_ms <= T_t + \Delta` 的最近一条 `5m` 快照（超过 `2 * max(interval, 1h)` 未更新或早于 `2021-12-01` 时置 `NaN`） |

---

## 6. CTA / 加密原生时序评测、去重与挖掘体系

### 6.1 因果连续仓位映射与扣费模拟（`crates/qsuite-eval`）

针对 `market = crypto` 的时序评测请求，独立走 `evaluate_time_series_factor` 管线（不触碰既有 A 股六步截面模拟器）：

1. **因果滚动标准化映射仓位（严禁使用全样本统计量）**：
   - 在观察 Bar $t - 1$ 收盘得到原始因子值 $\alpha_{t-1}$；
   - 取截至 $t - 1$ 的过去 $W_{\text{norm}}$ 根有效 Bar（按周期提供合理默认值并支持课题配置：`15m` 取 `2880` 根=30天、`1h` 取 `720` 根=30天、`4h` 取 `360` 根=60天、`1d` 取 `180` 根=180天；有效样本至少满 $\max(30, W_{\text{norm}}/4)$ 根后开始建仓）：
     - 计算窗口中位数 $m_{t-1}$ 与绝对中位差 $\text{MAD}_{t-1} = \text{median}(|\alpha - m_{t-1}|)$，按 $m_{t-1} \pm 3 \times 1.4826 \times \text{MAD}_{t-1}$ 缩尾后计算窗口均值 $\mu_{t-1}$ 与标准差 $\sigma_{t-1}$；
     - 因果 Z 值 $z_{t-1} = (\tilde{\alpha}_{t-1} - \mu_{t-1}) / \sigma_{t-1}$（$\sigma_{t-1} \le 10^{-12}$ 时置 `0`）；
   - **目标仓位权重 $w^{\text{target}}_t$**（设饱和截断阈值 $z_{\max} = 2.0$）：
     - 永续合约课题（支持多空）：$w^{\text{target}}_t = \text{clip}(z_{t-1} / z_{\max},\ -1.0,\ +1.0)$；
     - 现货课题（仅多头）：$w^{\text{target}}_t = \text{clip}(z_{t-1} / z_{\max},\ 0.0,\ +1.0)$；
   - **晚起步字段的无偏缺失处理口径**：允许在起始日期早于 `2021-12-01` 的课题中自由引用 `open_interest` 或多空比等晚起步字段（或配合 `where` 与全历史量价字段复合）；因子输出 `NaN` 的早期 Bar 统一置目标仓位 $w^{\text{target}}_t = 0.0$（空仓持币现金），**严格计入课题完整样本段分母**（严禁偷缩统计区间制造局部高夏普假象），并在报告中输出透明诊断字段 `valid_coverage_ratio` 与 `first_valid_time_ms`。
2. **`Delay = 1 Bar` 执行、停机冻结与手续费/资金费率扣减**：
   - Bar $t$ 开盘若 `trade_status == Halted`，仓位冻结 $w_t = w_{t-1}$；否则 $w_t = w^{\text{target}}_t$；
   - 单期标的价格收益率（对齐 `exec_price = open` 或 `vwap`）：$r_t = P_{\text{exec}}(t + 1) / P_{\text{exec}}(t) - 1$；
   - 单步交易手续费损耗：$c_t = c_{\text{fee}} \cdot |w_t - w_{t-1}|$（永续默认 Taker `5 bps` = `0.0005`，现货默认 `10 bps` = `0.0010`，新建课题可指定）；
   - 单步资金费率损益（仅永续品种，按表内真实事件时间戳触发，原生兼容 8h / 4h / 1h 任意动态结算间隔；当区间 $(T_t,\ T_{t+1}]$ 内包含结算点 $u$ 时）：$f_t = \sum_{u \in (T_t, T_{t+1}]} w_t \cdot \text{funding\_rate}_u \cdot \frac{P_{\text{mark}}(u)}{P_{\text{exec}}(t)}$；
   - **单步扣费净收益率与等权 1x 复利净值**：
     $$R^{\text{net}}_t = w_t \cdot r_t - c_t - f_t, \qquad R^{\text{gross}}_t = w_t \cdot r_t - f_t, \qquad E_t = \max\!\left(0,\ E_{t-1}(1 + R^{\text{net}}_t)\right)$$
     若单因子模拟净值 $E_t$ 归零（爆仓熔断），后续 Bar 权益锁死为 `0` 并标记爆仓失效。

### 6.2 加密时序核心评价指标（`TimeSeriesEvalMetrics`）

设评测期每年包含 $A = 365 \times \frac{86\,400\,000}{\Delta_{\text{ms}}}$ 根 Bar（如 `1h` 为 `8,760`，`1d` 为 `365`）：

| 指标字段 | 计算定义 | 核心评价作用 |
| --- | --- | --- |
| `net_sharpe` / `gross_sharpe` | $\frac{\bar{R}^{\text{net}}}{\text{std}(R^{\text{net}})} \sqrt{A}$ | **第一核心指标**：真实扣费与资金费率后的风险调整收益；毛/净夏普对比直接暴露手续费敏感度 |
| `net_sortino` | $\frac{\bar{R}^{\text{net}}}{\sqrt{\frac{1}{M}\sum \min(R^{\text{net}}_t, 0)^2}} \sqrt{A}$ | 只惩罚下行亏损波动，不惩罚比特币趋势暴涨带来的右偏正波动 |
| `net_calmar` | $\text{年化净收益} / |\text{max\_drawdown}|$ | 衡量极端回撤承受性价比 |
| `max_drawdown` / `max_dd_duration_days` | 复利净值曲线最大峰谷回撤幅度与最长水下恢复自然日数 | 风控生存边界 |
| `profit_factor` | $\frac{\sum_{R^{\text{net}}_t > 0} R^{\text{net}}_t}{\left|\sum_{R^{\text{net}}_t < 0} R^{\text{net}}_t\right|}$ | **获利因子**（总毛利/总毛损，`> 1.15` 代表稳健正期望，天然适配低胜率高赔率趋势信号） |
| `net_bps_per_turnover` | $\frac{\sum R^{\text{net}}_t}{\sum |w_t - w_{t-1}|} \times 10^4$ | **单位换手边际净收益（bps）**：衡量实盘滑点安全垫 |
| `daily_turnover` | $\frac{1}{D_{\text{days}}} \sum_t |w_t - w_{t-1}|$ | 折算至每自然日的平均换手倍数，跨周期统一可比 |
| `long_net_sharpe` / `short_net_sharpe` | 分别仅保留 $w_t > 0$ 与 $w_t < 0$ 贡献计算的净夏普与累计净收益 | **剥离死多 Beta 幻觉**：识别信号是真双向择时还是单纯常年满仓做多躺吃牛市涨幅 |
| `benchmark_net_return` / `excess_vs_hodl` | 同期等区间 BTC 买入持有收益率及策略相对超额/回撤压缩比 | 与被动持币基准对照 |
| `positive_subperiod_ratio` / `worst_subperiod_sharpe` | 将评测期等分为 $\min(8, \max(4, \lfloor D_{\text{days}}/90 \rfloor))$ 个连续子段，统计正净收益段占比与最差段净夏普 | **跨牛熊稳健性**：防止仅靠单一季度极端行情做出漂亮全期夏普 |
| `active_exposure_ratio` / `valid_coverage_ratio` / `signal_half_life_bars` | $\frac{1}{M}\sum |w_t|$、非缺失样本占全段比与信号一阶自相关折算半衰期 Bar 数 | 防止极低仓位偶发偷鸡、透明披露晚起步字段覆盖度并诊断信号自然衰减周期 |

### 6.3 LLM 与 GRU 挖掘门禁（Gate 1 & Gate 2 时序适配）

- **Gate 1（时序质量准入门槛，支持课题级配置覆盖）**：
  - `net_sharpe >= 1.0`（默认）、`profit_factor >= 1.10`、`net_bps_per_turnover >= 1.5`（至少留出 1.5 bps 滑点安全垫）、`positive_subperiod_ratio >= 0.60`、`active_exposure_ratio >= 0.10`（拒绝常年空仓偶发偷鸡）。
- **Gate 2（时序相关性去重）**：
  - 将评测期按自然日（或至多 `2,048` 个等距时间桶）聚合该因子的**日均目标仓位序列 $\bar{w}_d$ 与日度净收益序列 $R^{\text{net}}_d$**，量化编码为紧凑二进制指纹存入 CAS `blobs/`；
  - 新候选与当前课题 `accepted` 池计算**仓位皮尔逊相关系数 $|\rho_w|$ 与日净收益相关系数 $\rho_{\text{pnl}}$**：若 $\max(|\rho_w|, \rho_{\text{pnl}}) > 0.75$（默认），判定为高度同质化时序信号（`gate2_dup`）予以拦截，驱动 LLM 探索低相关的正交择时维度（如趋势 × 资金费率拥挤度 × 订单流背离）。
- **LLM 提示词模板路由**：当 `study.market == Crypto` 时，`qsuite-mining` 自动切换至加密微观结构与 CTA 提示词模板，注入所选周期（如 `1h = 24 根/日`）的物理窗口尺度对照表与六维字段清单，不出现任何 A 股涨跌停/申万行业话术。

---

## 7. LightGBM 与 GRU 时序建模适配

### 7.1 因果时序特征预处理与波动率标准化标签（`crates/qsuite-combine` & `crates/qsuite-gru`）

1. **特征预处理 `FeaturePreprocess::TsZscore`**：
   - 在加密课题下默认采用因果滚动窗口 $W_{\text{norm}}$ 时序缩尾 Z-Score（每个时间步 $t$ 仅使用 $[t - W_{\text{norm}} + 1,\ t]$ 的历史特征分布），绝不使用未来均值方差。
2. **波动率标准化远期收益标签 `LabelMode::VolScaledReturn`（LGBM 与 GRU 共享默认回归标签）**：
   - 设预测前瞻步数为 $H = \text{label\_horizon} \ge 1$（如 `1h` 周期下 $H = 4$ 或 $H = 24$），观察时刻 $t$ 的远期收益率为 $r^{(H)}_t = P_{\text{exec}}(t + 1 + H) / P_{\text{exec}}(t + 1) - 1$；
   - 计算截至时刻 $t$ 的因果单步收益 EWMA 波动率 $\hat{\sigma}_t$（半衰期默认等同 `30` 个自然日对应的 Bar 数，下限保护 $\sigma_{\min} = 10^{-5}$）：
     $$y^{(H)}_t = \text{clip}\!\left(\frac{r^{(H)}_t}{\hat{\sigma}_t \sqrt{H}},\ -5.0,\ +5.0\right)$$
   - **双侧隔离期（Embargo Gap）**：严格按 Bar 步数执行 $E \ge H + 1$，确保训练集末尾样本的远期收益揭晓时刻绝不越过验证集或预测折起点。

### 7.2 GRU 端到端可微扣费净夏普损失（`GruLoss::NetSharpe`）

在 `crates/qsuite-gru` 中新增专门面向时序交易的 **`GruLoss::NetSharpe`**：

- **网络输出层**：线性头输出标量 $u_t$，永续多空课题经 $w_t = \tanh(u_t) \in (-1, 1)$ 激活为连续仓位，现货纯多课题经 $w_t = \text{sigmoid}(u_t) \in (0, 1)$ 激活；
- **连续时间块采样（Contiguous Trajectory Batching）**：训练 batch 不随机打散单点，而是采样长度为 $L_{\text{traj}}$（如 `256` 根连续 Bar）的连续轨迹片段，以便在序列上前向递推换手项 $|w_t - w_{t-1}|$；
- **损失函数形式化定义**：
  对轨迹内每一步 $t \in [1, L_{\text{traj}}]$，计入真实费率系数 $c_{\text{fee}}$ 与当步资金费率项 $f^{\text{unit}}_t$：
  $$\tilde{R}_t = w_t \cdot r^{(1)}_t - c_{\text{fee}} \cdot \sqrt{(w_t - w_{t-1})^2 + \delta^2} - w_t \cdot f^{\text{unit}}_t \quad (\delta = 10^{-4}\text{ 平滑绝对值导数})$$
  $$\mathcal{L}_{\text{NetSharpe}} = -\frac{\frac{1}{L_{\text{traj}}}\sum_t \tilde{R}_t}{\sqrt{\frac{1}{L_{\text{traj}}}\sum_t (\tilde{R}_t - \bar{\tilde{R}})^2 + 10^{-10}}} \cdot \sqrt{A} + \lambda_{\text{tv}} \cdot \frac{1}{L_{\text{traj}}}\sum_t |w_t - w_{t-1}|$$
- **同折多种子集成**：推理时直接对同折多种子模型输出的仓位 $w^{(s)}_t$ 取算术平均（已是同量纲 $[-1, 1]$ 有界仓位，不做截面 Z-Score），并直接送入 `evaluate_time_series_positions` 评测与 CAS Blob 归档。

---

## 8. 统一 USDT 保证金回测引擎与策略 SDK ABI v3

### 8.1 `qsuite-strategy-sdk` ABI v3 升级契约

将 `ABI_VERSION` 升级至 **`3`**（按 ABI 隔离缓存目录 `abi-v3-<HASH>-<OS>-<ARCH>`）。遵循“生产历史数据零丢失、代码直接演进到位不留双轨包袱”原则：**存量已完成的回测报告、净值与成交明细 100% 保留只读可查**；仓库内置策略模板、`examples/` 与 `reconcile/strategies/` 一步迁移至 ABI v3 强类型接口；生产库中既有的旧自定义 A 股策略草稿若需再次发起新回测，按清晰编译诊断将裸 `i64` 更新为 `Qty::ZERO` / `Money::cny(...)` 后编译出新版本即可，不在 SDK 内长期保留裸整数隐式转换后门：

1. **符号扩容**：`Symbol { pub bytes: [u8; 24], pub len: u8 }`，无损容纳 `"BTCUSDT-PERP.BINANCE"`（20 字节）。
2. **携带币种单位与小数刻度的自描述定点值类型（废除裸 `i64` 透传）**：
   - 引入 `#[repr(u8)] pub enum Currency { None = 0, Cny = 1, Usdt = 2, Usd = 3, Btc = 4 }`，并将 `Money`、`Price`、`Qty` 统一升级为**私有 `raw: i64` + 显式单位/刻度元数据**的 `16` 字节 `Copy` `#[repr(C)]` 结构体（零堆分配，杜绝策略绕过单位直接拿裸整数乱做乘除）：
     ```rust
     #[repr(C)]
     #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
     pub struct Money {
         raw: i64,
         pub currency: Currency,
         pub scale: u8,
     }

     #[repr(C)]
     #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
     pub struct Price {
         raw: i64,
         pub currency: Currency,
         pub scale: u8,
     }

     #[repr(C)]
     #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
     pub struct Qty {
         raw: i64,
         pub scale: u8, // A 股为 0（整股/份），BTC 为 8（10^-8 BTC），永续空单 raw < 0
     }
     ```
   - **编译期与运行期双重单位防呆**：
     - **构造显式带单位**：不再允许 `Price(100)` / `Money(0)` 裸数字构造，统一走带单位构造器（如 `Money::cny_str("1000000")`、`Money::usdt_str("100000")`、`Price::usdt_str("104250.5")`、`Qty::shares(100)`、`Qty::from_decimal_str("0.025", 8)`），`Display` 格式化自动输出 `"100000.0000 USDT"` 等带币种文本；
     - **同币种强制校验与跨刻度对齐**：`Money` 与 `Price` 的加减及大小比较强制校验 `lhs.currency == rhs.currency`（跨币种运算直接返回 `Err(SdkError::CurrencyMismatch)`；同币种不同 `scale` 内部以 `i128` 自动对齐小数位）；
     - **内置跨量纲安全换算原语**：提供 `price.notional(qty) -> Result<Money, SdkError>`（内部 `i128` 自动消去 `qty.scale` 并继承 `price.currency`）与 `budget.affordable_qty(price, step) -> Result<Qty, SdkError>`（校验预算与报价同币种，自动对齐刻度并按标的 `order_qty_step` 取整），策略代码全程无需手写 `10_000` 或 `100_000_000` 缩放常数；
     - **撮合边界币种拦截**：`RejectReason` 新增 `CurrencyMismatch`，若限价单 `Limit { price }` 的 `price.currency` 与标的 `quote_currency` 不一致（如误传 `CNY` 价格下 `BTCUSDT` 订单），撮合层直接显式拒单告警；
     - **有符号权重下单扩展**：`ctx.order_target_weight_bps(symbol, weight_bps, order_type)` 在永续合约上支持有符号万分比（如 `+10000` 为 1x 做多、`-10000` 为 1x 做空），同步迁移更新仓库内置策略模板、`examples/` 与 `reconcile/strategies/`。
3. **CTA 与永续合约完备委托原语（一次随 ABI v3 到位）**：
   - **`OrderType` 扩展**：在 `Market` 与 `Limit { price: Price }` 基础上新增 **`StopMarket { trigger_price: Price }`**（止损/突破触发市价单：买单盘中 `high >= trigger_price` 触发、卖单盘中 `low <= trigger_price` 触发；触发价同样强制校验 `trigger_price.currency == quote_currency`）；
   - **`OrderRequest` 新增两个永续/做市常用轻量布尔标志位**：
     - `reduce_only: bool`（默认 `false`）：仅允许减仓平仓，绝不反向开新仓；若请求数量超出当前可平仓位绝对值则自动裁剪至可平总量，若当前无同向可平持仓则拒单 `RejectReason::ReduceOnlyRejected`；
     - `post_only: bool`（默认 `false`，仅适用于 `OrderType::Limit`）：强制仅作被动 Maker 挂单；若开盘即满足穿价吃单条件，不按 Taker 成交而是直接拒单 `RejectReason::PostOnlyRejected`，防止套利或挂单策略意外支付高额 Taker 手续费。
4. **时间戳与加密扩展视图**：
   - `StrategyContext` 新增 `current_time_ms() -> i64`（统一 `BarTime` UTC 毫秒时间戳）与 `bar_interval() -> BarIntervalView`；
   - `BarView` / `CryptoQuoteView` 暴露：`mark_price`、`index_price`、`funding_rate`、`open_interest`（盘前/开盘阶段严格只暴露截至开盘可见快照，屏蔽当根 Bar 未发生的 `high / low / close / volume`）；
   - `AccountView` 新增：`unrealized_pnl: Money`、`margin_used: Money`、`available_margin: Money`、`equity: Money`、`effective_leverage_bps: i64`、`cumulative_funding: Money`。

### 8.2 统一 USDT 保证金账本、多腿可见性、资金费率与强平状态机（`crates/qsuite-backtest`）

全程采用 `rust_decimal::Decimal`（`i128` 中间精度，`ROUND_HALF_UP`）执行账本记账，严禁浮点：

1. **多腿标的可见性与统一账户权益恒等式**：
   - **回测多腿默认全暴露**：加密课题虽锁定单一主研究腿（如 `BTCUSDT-PERP.BINANCE`）用于单因子/LGBM/GRU 评测，但进入策略回测阶段时，`MarketView` 默认向策略暴露已入库的全部加密标的（同时包含 `BTCUSDT.BINANCE` 现货与 `BTCUSDT-PERP.BINANCE` 永续，未来扩展 `ETHUSDT` 后同步可见），原生支持单腿择时、期现资金费率套利与跨币种对冲；
   - 设账户持有 `USDT` 现金余额 $C$（已包含历次永续平仓已实现盈亏、累计已扣手续费与累计已结算资金费），现货多头持仓集合 $\mathcal{S}$（$q_i \ge 0$），U 本位永续持仓集合 $\mathcal{P}$（$q_j \in \mathbb{R}$，正为多、负为空，开仓均价 $P^{\text{entry}}_j$）：
   - 在任意盯市时刻（现货取成交价 $P_i$，永续**严格取标记价 $P^{\text{mark}}_j$** 防止盘口插针误爆仓）：
     $$\text{uPnL}_j = q_j \cdot \left(P^{\text{mark}}_j - P^{\text{entry}}_j\right)$$
     $$\text{AccountEquity} = C + \sum_{i \in \mathcal{S}} q_i P_i + \sum_{j \in \mathcal{P}} \text{uPnL}_j$$
   - **保证金占用与可用资金**（设回测配置最大杠杆倍数为 $L_{\max} \ge 1$，默认 `1` 倍，可配如 `1 ~ 20` 倍）：
     - 永续仓位初始保证金占用：$\text{IM} = \sum_{j \in \mathcal{P}} \frac{|q_j| \cdot P^{\text{mark}}_j}{L_{\max}}$；
     - 维持保证金要求：$\text{MM} = \sum_{j \in \mathcal{P}} \text{mmr}_j \cdot |q_j| \cdot P^{\text{mark}}_j$（BTC 永续默认 $\text{mmr} = 0.005$）；
     - 购买现货需占用真实可用现金（不可超借负现金，即现货买入后须满足 $C_{\text{after}} \ge 0$ 且账户整体 $\text{MarginEquity} = C_{\text{after}} + \sum \text{uPnL}_j \ge \text{IM}$，既支持纯永续杠杆交易，也使「半仓买现货 + 半仓做保证金开等量永续空单」的真实期现套利资金约束与币安实盘一致！）。
2. **单根 Bar $[T_t,\ T_t + \Delta)$ 内严格因果事件推进序与盘中撮合模式**：
   - **默认模式（当前周期 Bar 保守最差序撮合）**：速度极快（毫秒级完成 9 年回测），与 `NautilusTrader` Bar 模式 `R3` 逐笔对齐；当同一根大周期 Bar 内同时出现有利止盈限价与不利强平/止损触发时，严格遵循**先判强平与不利止损、后判有利止盈**的保守顺序，绝不虚构乐观收益：
     - **Step 1 — 开盘点资金费率结算**：若 `CryptoFundingRate` 表存在 `funding_time_ms == T_t` 事件且对应永续持仓 $q_j \ne 0$，按结算标记价计入现金 $C \leftarrow C - q_j \cdot P^{\text{mark}}_{\text{fund}} \cdot \text{funding\_rate}$ 并累加 `total_funding_pnl`（事件驱动，原生兼容 8h / 4h / 1h 动态结算间隔）；
     - **Step 2 — 盘前/开盘回调与订单撮合**：依次调用 `on_before_trading`、`on_bar_open`；若当前 Bar `trade_status == Halted`，本根 Bar 不撮合任何挂单；否则按规则撮合：
       - `Market`：按 `open` 叠滑点成交，计 **Taker 费率**；
       - `Limit`：开盘穿价成交（买单 `limit >= open` 或卖单 `limit <= open`）时，若 `post_only == true` 则拒单 `PostOnlyRejected`，否则按 `open` 成交计 **Taker 费率**；盘中 `[low, high]` 被动触价则按 `limit` 成交计 **Maker 费率**；
       - `StopMarket { trigger_price }`：买单盘中 `high >= trigger_price` 触发（若开盘已跳空 `open >= trigger_price` 按 `open` 成交，否则按 `trigger_price` 成交），卖单盘中 `low <= trigger_price` 触发（若 `open <= trigger_price` 按 `open` 成交，否则按 `trigger_price` 成交），均叠滑点并计 **Taker 费率**；
       - `reduce_only`：仅允许减仓平仓，超额部分自动裁剪至当前可平仓位绝对值，无同向可平持仓时拒单 `ReduceOnlyRejected`；
     - **Step 3 — 盘中子时间点资金费率与标记价极值强平检验**：先结算落在 $(T_t,\ T_t + \Delta)$ 内部的资金费率事件；当 $\mathcal{P}$ 非空时，用当根 Bar 标记价不利极值（多头取 `mark_low`，空头取 `mark_high`）计算最差保证金权益 $E^{\text{margin}}_{\text{worst}}$，若 $E^{\text{margin}}_{\text{worst}} \le \sum \text{mmr}_j |q_j| P^{\text{mark,worst}}_j$ 则触发强平（反解精确强平标记价平掉全部永续头寸，扣强平清算费默认 `0.5%`，保证金余额下限钳制 `0`，记 `TradeSide::Liquidation` 与 `LiquidationEvent`）；
     - **Step 4 — 收盘盯市与 `on_bar_close`**：按 `close` / `mark_close` 更新净值快照，`on_bar_close` 提交订单排队至下一根 Bar `t + 1` 开盘撮合。
   - **高精度可选模式（`intrabar_1m: bool`，默认 `false`）**：针对 `15m / 1h / 4h / 1d` 高杠杆或带盘中止损/止盈的策略，开启后策略回调仍在主周期（如 `1h`）触发，但 Bar 内部 Step 2~3 的挂单撮合、止损触发、资金费率与标记价强平改由底层 `1m` K 线与 `1m` 标记价逐分钟按真实时间顺序推进，用于在策略定版前消除大 K 线内先后顺序歧义。

---

## 9. 数据库 Schema 无损演进（完整逻辑 DDL）

所有迁移继续在 `qsuited` 启动阶段由 `SqlitePool` 单连接事务统一执行，**100% 保留全部存量 A 股课题、因子、模型权重指针与回测记录**。

### 9.1 `factor` 命名空间 Migration `v18`（`schema_v18.sql`）

```sql
-- 1. 研究课题扩展市场域、K 线周期与时序交易费率契约（存量课题自动归为 'cn_a' + '1d'）
ALTER TABLE studies ADD COLUMN market TEXT NOT NULL DEFAULT 'cn_a'
    CHECK (market IN ('cn_a', 'crypto'));
ALTER TABLE studies ADD COLUMN bar_interval TEXT NOT NULL DEFAULT '1d'
    CHECK (bar_interval IN ('15m', '1h', '4h', '1d'));
ALTER TABLE studies ADD COLUMN fee_bps REAL NOT NULL DEFAULT 0.0
    CHECK (fee_bps >= 0.0);

CREATE INDEX idx_studies_market ON studies(market, id DESC);

-- 2. 取消全局仅允许 1 个默认课题的单列唯一索引，升级为「每个市场域各自允许 1 个默认活跃课题」
DROP INDEX IF EXISTS idx_studies_single_default;
CREATE UNIQUE INDEX idx_studies_default_per_market
    ON studies(market) WHERE is_default = 1;

-- 3. 无损重建 factors 表（declare disable_foreign_keys: true），将全局 UNIQUE(expr_hash)/UNIQUE(name) 升级为按市场隔离的 UNIQUE(market, expr_hash) 与 UNIQUE(market, name)
-- 设计依据：同一纯量价公式（如 ts_zscore(returns, 20)）在 A 股库与加密库各自独立存档与演化，防止跨市场 expr_hash 冲突及「同步全局因子」串入 A 股公式
CREATE TEMP TABLE saved_factor_seq AS SELECT seq FROM sqlite_sequence WHERE name='factors';
CREATE TABLE factors_new (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    market         TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    name           TEXT,
    description    TEXT,
    expr_toml      TEXT NOT NULL,
    expr_hash      TEXT NOT NULL,
    source         TEXT NOT NULL CHECK (source IN ('manual', 'llm', 'gru')),
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    kind           TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm', 'gru')),
    source_model   TEXT,
    canonical_hash TEXT,
    UNIQUE (market, expr_hash),
    UNIQUE (market, name)
);
INSERT INTO factors_new (
    id, market, name, description, expr_toml, expr_hash, source,
    created_at, updated_at, kind, source_model, canonical_hash
)
SELECT id, 'cn_a', name, description, expr_toml, expr_hash, source,
       created_at, updated_at, kind, source_model, canonical_hash
FROM factors;
DROP TABLE factors;
ALTER TABLE factors_new RENAME TO factors;
UPDATE sqlite_sequence SET seq=max(seq, coalesce((SELECT seq FROM saved_factor_seq), 0)) WHERE name='factors';
DROP TABLE saved_factor_seq;
CREATE INDEX idx_factors_market_kind ON factors(market, kind, id DESC);
CREATE INDEX idx_factors_market_canonical_hash ON factors(market, canonical_hash) WHERE canonical_hash IS NOT NULL;

-- 4. 因子评测记录表扩展周期与结构化时序指标列（A 股继续读写既有 ic/sharpe 列，加密时序指标完整序列化于 ts_metrics_json 并将 net_sharpe / max_drawdown / daily_turnover 映射至主索引列便于统一排序）
ALTER TABLE factor_evals ADD COLUMN market TEXT NOT NULL DEFAULT 'cn_a'
    CHECK (market IN ('cn_a', 'crypto'));
ALTER TABLE factor_evals ADD COLUMN bar_interval TEXT NOT NULL DEFAULT '1d'
    CHECK (bar_interval IN ('15m', '1h', '4h', '1d'));
ALTER TABLE factor_evals ADD COLUMN fee_bps REAL NOT NULL DEFAULT 0.0;
ALTER TABLE factor_evals ADD COLUMN ts_metrics_json TEXT;
```

- **字段复用与同步隔离说明**：在 `studies` 表中，当 `market = 'crypto'` 时，`universe` 列直接承载选定的加密交易标的（如 `"BTCUSDT-PERP.BINANCE"` 或 `"BTCUSDT.BINANCE"`），`benchmark` 承载同期买入持有基准标的（如 `"BTCUSDT.BINANCE"`），`neutralize` 固定为 `"none"`，`min_list_days` 设为 `0`；`study_segments` 的 `start_date` / `end_date` 支持精确日期 `"YYYY-MM-DD"`（按 UTC `00:00:00Z` 至次日 `00:00:00Z` 左闭右开解释）或完整 UTC 时间戳，与既有样本段防火墙无缝兼容。`sync_study_factors` 同步全局因子时严格按 `WHERE market = study.market` 过滤，杜绝跨市场公式串入。

### 9.2 `backtest` 命名空间 Migration `v5`（`schema_v5.sql`）

由于 SQLite `ALTER TABLE` 不支持直接修改既有列类型，需将 `backtest_trades.qty` 从整数 `INTEGER` 无损重建为精确十进制文本 `TEXT`（存量整数 `100` 无损转为 `'100'`，加密小数存为 `'0.02500000'`），同步补充永续回测专属审计列：

```sql
-- 1. 全局策略库标注所属市场域（顶栏切换市场后策略库列表直接按 market 过滤，新建加密策略提供加密专属起始模板）
ALTER TABLE strategies ADD COLUMN market TEXT NOT NULL DEFAULT 'cn_a'
    CHECK (market IN ('cn_a', 'crypto'));
CREATE INDEX idx_strategies_market ON strategies(market, updated_at DESC);

-- 2. 回测运行主表补充市场、K 线周期、计价币种、资金费汇总与强平计数
ALTER TABLE backtest_runs ADD COLUMN market TEXT NOT NULL DEFAULT 'cn_a'
    CHECK (market IN ('cn_a', 'crypto'));
ALTER TABLE backtest_runs ADD COLUMN bar_interval TEXT NOT NULL DEFAULT '1d'
    CHECK (bar_interval IN ('1m', '15m', '1h', '4h', '1d'));
ALTER TABLE backtest_runs ADD COLUMN quote_currency TEXT NOT NULL DEFAULT 'CNY'
    CHECK (quote_currency IN ('CNY', 'USDT'));
ALTER TABLE backtest_runs ADD COLUMN max_leverage TEXT NOT NULL DEFAULT '1';
ALTER TABLE backtest_runs ADD COLUMN total_funding_pnl TEXT NOT NULL DEFAULT '0';
ALTER TABLE backtest_runs ADD COLUMN liquidation_count INTEGER NOT NULL DEFAULT 0;

CREATE INDEX idx_backtest_runs_market ON backtest_runs(market, id DESC);

-- 3. 净值曲线表补充未实现盈亏、保证金占用与累计资金费（trade_date 主键兼容 'YYYY-MM-DD' 与日内 UTC 'YYYY-MM-DDTHH:MM:SSZ'）
ALTER TABLE backtest_equity ADD COLUMN unrealized_pnl TEXT NOT NULL DEFAULT '0';
ALTER TABLE backtest_equity ADD COLUMN margin_used TEXT NOT NULL DEFAULT '0';
ALTER TABLE backtest_equity ADD COLUMN cumulative_funding TEXT NOT NULL DEFAULT '0';

-- 4. 重建成交明细表（declare disable_foreign_keys: true），将 qty 升级为精确十进制 TEXT 并增加 liquidity_role (maker/taker/liquidation) 与 realized_pnl
CREATE TEMP TABLE saved_trades_seq AS SELECT seq FROM sqlite_sequence WHERE name='backtest_trades';
CREATE TABLE backtest_trades_new (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id         INTEGER NOT NULL REFERENCES backtest_runs(id) ON DELETE CASCADE,
    order_id       INTEGER NOT NULL,
    trade_date     TEXT NOT NULL,
    security_id    TEXT NOT NULL,
    side           TEXT NOT NULL,
    qty            TEXT NOT NULL,
    price          TEXT NOT NULL,
    amount         TEXT NOT NULL,
    commission     TEXT NOT NULL,
    stamp_duty     TEXT NOT NULL,
    transfer_fee   TEXT NOT NULL,
    slippage_cost  TEXT NOT NULL,
    liquidity_role TEXT NOT NULL DEFAULT 'taker' CHECK (liquidity_role IN ('maker', 'taker', 'liquidation')),
    realized_pnl   TEXT
);
INSERT INTO backtest_trades_new (
    id, run_id, order_id, trade_date, security_id, side, qty, price, amount,
    commission, stamp_duty, transfer_fee, slippage_cost, liquidity_role, realized_pnl
)
SELECT id, run_id, order_id, trade_date, security_id, side, CAST(qty AS TEXT), price, amount,
       commission, stamp_duty, transfer_fee, slippage_cost, 'taker', NULL
FROM backtest_trades;
DROP TABLE backtest_trades;
ALTER TABLE backtest_trades_new RENAME TO backtest_trades;
UPDATE sqlite_sequence SET seq=max(seq, coalesce((SELECT seq FROM saved_trades_seq), 0)) WHERE name='backtest_trades';
DROP TABLE saved_trades_seq;
CREATE INDEX idx_backtest_trades_run ON backtest_trades(run_id, trade_date);
```

---

## 10. Web 控制台与远程 `qsuite` CLI 交互规范

### 10.1 Web 控制台多市场极简交互准则

1. **顶栏轻量市场域切换器**：
   - 在顶栏品牌标志右侧、一级业务下拉菜单（`研究 ▾`、`任务与算力 ▾`、`维护任务 ▾`）左侧放置分段切换控件 **`沪深 A 股` | `加密货币`**（选中态持久化至 `localStorage` 并同步 URL 查询参数/状态）；
   - **严禁状态重复表达**：切换到「加密货币」域后，课题列表、因子表格、策略库表格中**绝不**在每一行重复展示“加密货币”徽章标签；进入具体课题工作区后，顶栏市场切换收起为右侧路径面包屑上下文（如 `加密货币 / 研究课题 / BTC 1 小时趋势与资金费率择时`），点击面包屑上级即可平滑返回。
2. **两套市场表格列彻底解耦（零空白废列）**：
   - **加密货币 · 研究课题列表**：展示 `课题名称`、`交易标的`（如 `BTCUSDT U本位永续`）、`K 线周期`（`1 小时`）、`手续费率`（`5 bps`）、`当前样本段`、`已采纳因子`、`状态`。
   - **加密货币 · 研究因子列表**：彻底移除 `Rank IC`、`ICIR`、`五分组单调性` 列，改为展示 **`扣费净夏普`**、**`索提诺`**、**`获利因子`**、**`最大回撤`**、**`日均换手`**、**`换手边际 (bps)`**、**`跨段正收益比`**；点开因子抽屉（`FactorDrawer`）展示模拟扣费净值 vs BTC 买入持有对比曲线、多空收益拆解与各子时段稳健性明细。
   - **新建加密课题弹窗（模板即契约）**：移除不适用的「基准指数 / 申万行业中性化 / 最少上市天数」，仅暴露 `课题名称`、`交易标的`（`BTCUSDT U本位永续` / `BTCUSDT 现货`）、`K 线周期`（`15 分钟` / `1 小时` / `4 小时` / `日线`，默认 `1 小时`）、`成交价口径`、`单边手续费率 (bps)` 与选定工作流模板的各段日期。
   - **策略库与回测详情抽屉**：加密市场下新建策略内置两套开箱即编译的起始模板——**`时序信号多空仓位跟踪`**（挂载 `signal` 因子槽位驱动永续/现货目标仓位，带换手死区防抖）与 **`现货-永续资金费率套利骨架`**；回测详情展示 `USDT` 计价权益曲线、累计资金费收益、Maker/Taker 成交比例、盘中最大有效杠杆及强平次数。
   - **维护页面水位线展示**：在「维护任务 → 全站配置 / 维护事件」顶部只读展示双市场行情快照状态（A 股最新交易日 + 加密行情最新 UTC 收盘水位线、已入库交易对与周期覆盖情况）。

### 10.2 `GET /api/capabilities` 自省契约与远程统一 CLI（`bins/qsuite`）扩展

为确保人类研究者与外部 AI Agent 在编写公式、发起建模或编写策略前拥有零歧义的单一能力真源（Single Source of Truth），对 `GET /api/capabilities`（支持可选查询参数 `?market=cn_a|crypto`）与 `qsuite` CLI 做如下显式扩展：

1. **`GET /api/capabilities` 结构化契约显式声明市场边界**：
   - `data_store`：按市场分列 `cn_a`（A 股最新交易日、指数池、基准列表、年份覆盖）与 `crypto`（是否就绪、最新闭合 UTC 时间戳 `cutoff_time_utc`、已入库交易对与标的 ID 列表 `["BTCUSDT.BINANCE", "BTCUSDT-PERP.BINANCE"]`、可用物化周期 `["1m", "15m", "1h", "4h", "1d"]` 及各子表起始时间，如 `oi_metrics_start = "2021-12-01T00:00:00Z"`）；
   - `factor_dsl`：
     - `builtin_fields[]` 与 `operators[]` 每项新增 **`markets: ["cn_a", "crypto"]`** 适用市场域标注（若请求传入 `?market=crypto`，则直接过滤仅返回 `crypto` 可用字段与算子）；
     - `typing_rules.market_constraints` 显式输出人类与 Agent 可读的市场域硬约束说明（明确列出 `crypto` 模式禁用全部 `cs_*` 横截面算子、行业中性化算子与 A 股财报/两融字段的原因及替代时序算子规范）；
   - `research_modes`：按市场显式声明评测与建模差异：
     - `cn_a`：截面评测（`rank_ic` / `ic_ir` / `Q1..Q5`）、预处理 `none | cs_zscore | cs_rank`、标签 `cs_rank | excess_return`、GRU 损失 `ic_loss | mse | huber`；
     - `crypto`：CTA 扣费时序评测（`net_sharpe` / `net_sortino` / `net_calmar` / `profit_factor` / `net_bps_per_turnover` / 多空归因 / 分段稳健性）、预处理 `none | ts_zscore`、标签 `vol_scaled_return`、GRU 损失 `net_sharpe | huber | mse`；
   - `strategy_sdk.templates[]`：每套内置策略模板标注适用 `market` 及因子槽位/参数契约。
2. **`qsuite` CLI 命令与 `POST /api/factors/check` 市场联动**：
   - `qsuite capabilities [--market <cn-a|crypto>] [--json]`：按市场过滤或完整输出双市场能力字典；
   - `qsuite factor check`（对应 `POST /api/factors/check`）：支持 `--market <cn-a|crypto>` 或自动继承当前绑定课题 `--study` 的市场域，在提交入库前直接执行对应市场的算子与字段合法性静态校验；
   - `qsuite study create --market crypto --universe BTCUSDT-PERP.BINANCE --interval 1h --fee-bps 5 ...` 及后续 `factor create / eval`、`combine`、`gru`、`strategy push / backtest` 均按课题锁定的 `market` 自动路由；
   - `qsuite init` 生成外部研究仓库的引导文件（`AGENTS.md`）时，显式写入先执行 `qsuite capabilities --market <market> --json` 核对当前市场可用算子、字段与评测口径的规范说明。

### 10.3 相关设计文档、使用手册与 Agent Skill 同步更新清单

在交付代码的同时，必须同步完成以下面向研究者与 AI Agent 的全套文档对齐（均由人工/Gemini 亲自撰写审校）：

| 文档类别 | 文件路径 | 必补核心内容 |
| --- | --- | --- |
| 新增用户手册 | `docs/guides/crypto-research.md` | 加密货币研究与回测完整手册：`qdata --market crypto` 同步指令、六维字段口径与覆盖起点（如 OI 自 `2021-12` 起）、**禁用 `cs_*` 截面算子与 `ts_*` 窗口换算对照表**、CTA 扣费时序评测指标解读、LGBM/GRU 时序参数建议及统一 USDT 现货/永续策略编写示例 |
| 既有设计同步 | `docs/design/factor-compute.md` | 补充内置字段（`BuiltinField`）与算子（`Op`）的 `MarketMask` 市场作用域矩阵及跨市场静态类型拦截规则 |
| 既有设计同步 | `docs/design/strategy-sdk.md` | 同步 SDK ABI v3 规范：携带 `(Currency, scale)` 单位的 `Money / Price / Qty` 结构体、跨量纲安全运算原语与加密扩展视图 |
| 既有设计同步 | `docs/design/external-repo-cli.md` | 同步 `GET /api/capabilities`、`POST /api/factors/check` 与 `qsuite` CLI 的多市场参数契约 |
| 既有手册同步 | `docs/guides/factor-combine.md`、`docs/guides/gru-mining.md` | 补充加密时序课题下的 `ts_zscore` 因果预处理、`vol_scaled_return` 波动率标准化标签与 GRU `net_sharpe` 可微扣费夏普损失用法 |
| README 与研究 Skill | `README.md`、`qsuite-research` Skill（`SKILL.md`） | 更新 QSuite 双市场定位说明；在外部研究 Skill 中明确写入加密课题自省命令、禁用截面算子约束与 CTA 指标决策准则 |

---

## 11. 独立跨源与跨引擎三层对账验收体系（`tools/crypto_reconcile`）

对标 A 股的聚宽交叉对账工具链（`tools/jq_reconcile`，见[本地行情数据与聚宽交叉对账设计](jq-reconcile.md)），为加密货币模块建立独立只读旁路对账套件 **`tools/crypto_reconcile/`** 与配套基准策略集，无需网页浏览器登录态即可对**数据底座、因子与时序评测、回测账本**三个环节逐层执行外部权威参照对账验收。

### 11.1 第一层：行情数据跨通道与跨所对账（`R1` 数据验收）

利用与 Vision S3 归档包物理独立的**币安官方公开 REST API**（及 OKX 公开现货日线抽样）交叉核验本地 `<market_dir>/crypto/` Parquet 快照：

| Case ID | 验收场景 | 抽样窗口与对象 | 参照源与容差门禁 | 目标捕获缺陷 |
| --- | --- | --- | --- | --- |
| `R1.1` | 常态多周期 K 线与上卷精确性 | 随机抽样 20 个自然日，核对现货与永续 `1m / 15m / 1h / 4h / 1d` | 币安官方 REST `/api/v3/klines` 与 `/fapi/v1/klines`：四价、成交量、成交额、成交笔数、主动买量/额**逐位 `0` 误差** | `1m -> 15m/1h/4h/1d` 聚合边界错位、左闭右开偏差或 `DECIMAL` 舍入丢失 |
| `R1.2` | 2025 现货微秒时间戳切换边界 | `2024-12-30 ~ 2025-01-03` 跨年窗口 | 与 REST 毫秒返回逐根对齐，时间戳与量价 **`0` 误差** | 2025 年起 Vision 现货 CSV 16 位微秒时间戳未除 `1000` 导致时间错位 |
| `R1.3` | 历史停机维护窗补齐核验 | 已知币安维护停机日（如 `2021-08-13`、`2023-03-24`）前后各 12 小时 | 停机前与恢复首根 `Trading` Bar 与 REST 完全一致；停机期间本地标记 `Halted` 且四价继承前收、量额为 `0` | 停机缺行未补齐导致时间网格断洞，或把停机恢复首根开盘价污染进停机期 |
| `R1.4` | 永续标记价、指数价与 8h 资金费率 | `2020-03-12`（极端暴跌负费率）、`2021-05-19`（极端高正费率）及近 3 年抽样 | REST `/fapi/v1/markPriceKlines`、`indexPriceKlines`、`fundingRate`：费率数值 **`0` 误差**，结算时间戳整分归一化偏差 `< 1s` | 正负号搞反、结算时间戳毫秒尾数未对齐导致回测漏扣 8h 资金费 |
| `R1.5` | 跨所公允价格合理性抽检 | 2019–2026 全区间日线收盘价 | 与 OKX `BTC-USDT` 现货日线及币安 `index_close` 比对，常态日偏差 `<= 0.3%`（超出自动列入极端行情归因报告） | 单源解析整体移位或品种挂错代码 |

### 11.2 第二层：因子 DSL、防穿越对齐与 CTA 时序评测对账（`R2` 研究与建模验收）

使用本地独立 Python 向量化参考内核（基于 `Polars / NumPy`，复用 `/Volumes/TI600/environments/quant` 环境通过 `uv run` 执行，不共享任何 Rust 计算代码）与 QSuite Rust 计算结果逐时间步对拍：

| Case ID | 验收场景 | 对账内容 | 判定门禁 |
| --- | --- | --- | --- |
| `R2.1` | 六维衍生字段 PIT 零穿越对齐 | 对比 `1h` / `4h` 面板在每个 Bar 收盘点读取到的 `funding_rate`、`open_interest`、`perp_basis`、`net_taker_vol` | 非 `NaN` 掩码 100% 一致，数值相对误差 `< 1e-12`；断言未到结算整点的未来资金费率绝不提前可见 |
| `R2.2` | 因果滚动仓位映射与扣费净值 | 选取趋势、均值回归、订单流、基差 4 类典型公式因子，对比每根 Bar 的因果滚动 Z-Score 仓位 $w_t$、扣费及 8h 资金费后的单步净收益 $R^{\text{net}}_t$ | 全序列最大绝对误差 `< 1e-9`；汇总指标（`net_sharpe`、`net_sortino`、`net_calmar`、`profit_factor`、`net_bps_per_turnover`、多空独立夏普）误差 `< 1e-8` |
| `R2.3` | LGBM / GRU 标签与隔离期一致性 | 对比 `VolScaledReturn` 因果 EWMA 波动率标准化标签序列及双侧隔离期 $E \ge H + 1$ 折边界 | 标签数值误差 `< 1e-7`，各滚动折训练/验证/预测起止 `BarTime` 完全相等 |

### 11.3 第三层：策略回测账本跨引擎逐笔对账（`R3` 回测验收）

以开源工业级引擎 **`NautilusTrader`**（本地 Python `uv` 隔离环境离线运行同一份币安现货/永续 Parquet 数据，辅以 **`QuantConnect LEAN`** 币安保证金与资金费率公式交叉核对）作为独立第三方账本标尺，编写 5 套覆盖全部交易机制的标准验收策略逐笔比对：

| Case ID | 标准验收策略 | 覆盖的核心账本与撮合机制 | 对账核验项与容差标准 |
| --- | --- | --- | --- |
| `R3.1` | **现货双均线趋势择时**（`BTCUSDT` Spot） | `10^-8 BTC` 小数持仓步长取整、`T+0` 连续 Bar 开盘市价撮合、Taker 比例手续费扣减、无最低 5 元佣金 | 每笔成交时间戳、`qty`（精确至 `10^-8`）、成交价、手续费与期末 `USDT` 现金余额相对差异 `< 1e-8` |
| `R3.2` | **永续多空双向翻转**（`BTCUSDT-PERP`） | 多翻空反手（平多 + 开空）、正负仓位 `uPnL` 按 **标记价（Mark Price）** 盯市、跨多个 UTC `00:00 / 08:00 / 16:00` 结算点的正负资金费现金划扣 | 逐次 8h 资金费划扣金额误差 `<= 0.0001 USDT`（1 最小货币刻度），逐 Bar 总权益曲线完全重合 |
| `R3.3` | **限价单被动 Maker vs 穿价主动 Taker 及委托标志位** | 限价买单低于 `open` 但盘中 `low <= limit` 按 `limit` 成交计 **Maker 费率（2 bps）**；限价买单 `limit >= open` 按 `open` 成交计 **Taker 费率（5 bps）**；验证 `post_only` 穿价拒单（`PostOnlyRejected`）与 `reduce_only` 超额裁剪/无持仓拒单（`ReduceOnlyRejected`） | 逐笔订单的成交价、`liquidity_role`（`Maker` vs `Taker`）、佣金金额与拒单/裁剪行为 100% 一致 |
| `R3.4` | **现货 + 永续 1:1 资金费率期现套利** | 统一 `USDT` 账户内半仓买 `BTCUSDT` 现货 + 半仓做保证金开等量 `BTCUSDT-PERP` 空单，验证价格大幅涨跌时净值平稳吃进每 8h 资金费 | 价格波动对冲残差为 `0`，累计净收益严格等于 `累计资金费净收入 - 双腿建平仓手续费` |
| `R3.5` | **高杠杆极端行情标记价强平、止损触发与 `intrabar_1m`** | 在 `2021-05-19` 暴跌窗口开启 `10x` 杠杆做多，验证盘中 `mark_low` 击穿维持保证金率（`mmr = 0.5%`）触发强平、同时构造“合约成交价插针跌破强平线、但 `mark_low` 未破”的反例确认**不误触发假爆仓**；并验证 `StopMarket` 止损触发及 `intrabar_1m = true` 下与纯 `1m` 逐分钟推进的一致性 | 强平触发与否 100% 吻合；强平触发 Bar 一致，强平参考价、剩余账户权益及 `StopMarket` / `intrabar_1m` 成交顺序按各自公式逐项归因闭合 |

---

## 12. 模块落地与工程质量门禁

1. **离线确定性单元测试与集成测试（零真实外网依赖）**：
   - 在 `qsuite-ingest` 中内置覆盖币安「2024 毫秒 CSV + 2025 微秒 CSV 切换、停机缺行补齐 `Halted`、多周期精确上卷守恒、`.CHECKSUM` 篡改拦截」的离线黄金测试集；
   - 在 `qsuite-eval` / `qsuite-combine` / `qsuite-gru` 中覆盖时序因果滚动标准化无未来泄露单测（修改 $t+1$ 未来行情断言 $t$ 及以前特征/仓位逐位不变）、`NetSharpe` 可微损失反向传播收敛单测；
   - 在 `qsuite-backtest` 中覆盖 `Money / Price / Qty` 跨币种混算拦截（`CurrencyMismatch`）、统一 USDT 账本下的现货+永续对冲套利、UTC 8h 资金费率正负双向结算、Maker/Taker 限价穿价区分及标记价极值强平边界单测；
   - 在 `qsuite-factor-store` / `qsuite-backtest-store` 中覆盖存量 A 股数据库升级至 `factor v18` + `backtest v5` 的零数据丢失迁移测试。
2. **全仓静态检查与测试门禁**：
   - `cargo fmt --check`
   - `cargo clippy --all-targets -- -D warnings`（严守存储与账本路径零浮点 `float_arithmetic = "deny"` 与 `unsafe_code = "forbid"` 边界）
   - `cargo nextest run`（隔离工作区预构建 `qworker` 并对齐 `CARGO_BUILD_BUILD_DIR` 与 `CARGO_TARGET_DIR`）+ `web/` 前端 TypeScript 类型检查与构建通过。
3. **本机隔离沙盒实盘数据联调与三层外部对账验收**：
   - 通过 `scripts/init-dev-home.sh --writable-market` 初始化沙盒并配合宿主机 Mihomo 透明分流，实测跑通 `BTCUSDT` 现货与永续同步校验；
   - 完整运行第 11 节 **`tools/crypto_reconcile`（`R1` 数据跨通道对账 + `R2` Python 参考内核因子评测对账 + `R3` `NautilusTrader` 五大基准策略账本逐笔对账）** 并输出零未解释差异的对账验收报告。
