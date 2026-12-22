# 分钟线（`minute_bar`）与日内聚合量价特征（`intraday_agg_daily`）技术设计

> **状态**：已确认（按「两段式规范化 `minute_bar` + `intraday_agg_daily`」与「一字板 `id_vol` 输出 `NaN`」口径实施）。
>
> **关联文档**：
> - 底层基础行情与 Parquet 物理格式：[回测历史数据结构设计](backtest-data.md)
> - 采集架构、`raw/` 分层与原子发布协议：[历史数据工具 `qdata` 设计](qdata.md)
> - 扩展日频表与 PIT 接入范式：[Tushare Pro 基本面与资金面扩展数据设计](tushare-datasets.md)
> - 因子类型系统与求值模型：[因子表达与计算设计](factor-compute.md)

---

## 1. 背景、目标与边界

### 1.1 背景与目标

现有 QSuite 因子库（9,300+ 因子）的头部信号高度集中在低频财报现金流、估值倍数与负波动率赛道，缺少与低频基本面正交的日内微观结构与短期资金博弈维度。

本设计采用**两段式规范化架构**：
1. **`minute_bar` 规范化行情真源层**：将 4 类异构分钟源（`neigezhu`、`CryUshio`、东财 `trends2`、BaoStock 5m）清洗、去重、时段过滤、单位统一并按 `(security_id, trade_date)` 单源裁决后，以全定点 `DECIMAL(18, 4)` + `INT64` 按月分区落盘 `data/minute_bar/{YYYY}-{MM}.<sha256_16>.parquet`，提供 `DataStore` 流式读取 API 与 OOM-proof 流式 `verify`。
2. **`intraday_agg_daily` 纯离线派生特征层**：完全基于已发布的 `minute_bar` 按交易日聚合出 16 个日频标量特征列，以独立按年分区 Parquet 宽表 `intraday_agg_daily` 落盘，并接入 `factor_dsl` 作为 `cn_a` 内置 `Panel<Number>` 字段（统一前缀 `id_`），直接供日频因子挖掘（LLM / GP）、评估与组合训练消费。全链路保持纯日频矩阵求值速度，不引入分钟级回测引擎。

### 1.2 范围与边界

| 维度 | 规格约束 |
| --- | --- |
| **市场域** | 仅 `cn_a`（`MarketMask::CN_A`），`AssetScope::StockOnly` |
| **证券范围** | `SecurityInfo` 中的沪深 A 股（`security_type = Stock`，含已退市股票）；严格排除北交所（`*.BJ`）与场内 ETF（`SecurityType::Etf`） |
| **历史起点** | **`2010-01-04`**（与 `money_flow` 精确对齐） |
| **时间对齐与防火墙** | 交易日 $T$ 的全部 `id_*` 特征仅使用 $T$ 日常规交易时段（`09:30–11:30`、`13:00–15:00`，`Asia/Shanghai` UTC+8）数据，按 `trade_date = T` 落表，零前视泄露；在 `MarketPanel` 中自动受 Study Segment 防火墙约束，不暴露未解锁区间数据 |
| **计算与采集分离** | `fetch` 阶段唯一允许联网并持久化至 `<data_root>/raw/intraday/`；`build` 与 `verify` 为 100% 纯离线确定性计算，可重复离线重算 |
| **非目标** | 本期不做分钟级回测、不接入场内 ETF 分钟特征、不新增 Tushare 付费 `stk_mins` 接口依赖（仅预留本地目录导入覆盖口） |

---

## 2. 分层系统架构与数据流

```mermaid
flowchart TB
    subgraph Sources["外部与本地分钟数据源"]
        L1["本地覆盖源: local_1m_dir (可选)"]
        T1["Tier 1: HF neigezhu/china-a-share-1min-ohlcv (1m, 2010-01-04..2026-08-06)"]
        T2["Tier 2: HF CryUshio/ashare-market-base (1m 按月, 2026-08-07..最新水位)"]
        T3["Tier 3: 东财 trends2/get (1m, 近 5 交易日滚动增量)"]
        L5["本地覆盖源: local_5m_dir (可选)"]
        T4["Tier 4 兜底: BaoStockPool (5m, 缺失尾部日)"]
    end

    subgraph Raw["原始数据层: data_root/raw/intraday/"]
        RN["neigezhu_1m/{SH,SZ}/{code}.parquet (永久冻结)"]
        RC["cryushio_1m/year=YYYY/month=MM/part-0.parquet (按 SHA-256 冻结/更新)"]
        RE["eastmoney_1m/YYYY/YYYY-MM-DD.parquet (待上游覆盖后可 GC)"]
        RB["baostock_5m/YYYY/YYYY-MM-DD.parquet (兜底, 待 1m 覆盖升级)"]
    end

    subgraph Offline["两段式离线构建与原子发布 (qdata build / verify / gc)"]
        SEL["优先级解析: 按 (security_id, trade_date) 选择唯一最高优先级源"]
        NORM["时段过滤 + 合法性校验 + 单位统一"]
        MB["data/minute_bar/{YYYY}-{MM}.{sha256_16}.parquet (全定点 ZSTD, 按月分区)"]
        AGG["纯离线聚合引擎 (aggregate.rs): 09:30 归并 + 16 个 Float64 特征"]
        PARQ["data/intraday_agg_daily/{YYYY}.{sha256_16}.parquet (ZSTD, 按年分区)"]
        MF["manifest.json (Route B 单指针原子切换)"]
    end

    subgraph Read["控制面 / 算力面只读消费链路"]
        DS["qsuite-store::DataStore (visit_intraday_agg_daily_columns)"]
        ENG["qsuite-data-engine (MarketPanel / SharedPanelCache)"]
        CAP["qsuite-research (capabilities) & Web Console"]
        DOWN["qsuite-factor / qsuite-eval / qsuite-gp / qsuite-combine"]
    end

    T1 -->|"fetch (HF_ENDPOINT)"| RN
    T2 -->|"fetch (HF_ENDPOINT)"| RC
    T3 -->|"fetch (盘后滚动)"| RE
    T4 -->|"fetch (仅缺失日)"| RB

    L1 --> SEL
    RN --> SEL
    RC --> SEL
    RE --> SEL
    L5 --> SEL
    RB --> SEL

    SEL --> NORM --> MB --> AGG --> PARQ --> MF
    MB --> DS
    MF --> DS --> ENG --> DOWN
    MF --> CAP
```

---

## 3. 多源分钟数据接入、原始层布局与磁盘规划

### 3.1 分层数据源规格与实测事实

| 优先级 | 数据源标识 | 分辨率 | 覆盖区间 | 单位与时间戳实测口径 | 退市股覆盖 | 体积 / 频次特征 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `local_1m` | 1m | 取决于本地档案 | 同下标准 Parquet 契约 | 取决于档案 | 可选离线覆盖口（供未来 Tushare `stk_mins` 或外购历史包无缝接入） |
| 2 | `neigezhu_1m` (`neigezhu/china-a-share-1min-ohlcv`, Apache 2.0) | 1m | **`2010-01-04`..`2026-08-06`** | `data/stock_1m/{SH,SZ}/{code}.parquet`；不复权元、`volume` 股、`turnover` 元、UTC+8。常规日 241 根（`09:30` 竞价 + `09:31..11:30` + `13:01..15:00`）。**显式忽略截断的 `2026-08-07`（仅 52 根）** | 完整包含（经审计覆盖率 99.48%，市场级整日缺失为 0） | 剔除北交所后约 **~42 GB**，一次性拉取后永久冻结 |
| 3 | `cryushio_1m` (`CryUshio/ashare-market-base`) | 1m | **`2026-08-07` 起**（当前水位 `2026-12-18`） | `base/bars_1m/year=YYYY/month=MM/part-0.parquet`；含 `manifest.json`（SHA-256）与 `state.json`；列为 `stock_code, exchange, date, datetime, open, high, low, close, volume(股), amount(元)`，不复权。注：`2026-08-07 10:21..2026-11-03` 为 L2 逐笔聚合，`2026-11-04+` 为腾讯 1m | 2026-08 起在市及期间退市股 | 月均 **550–650 MB**（2026-08..12 合计 ~2.76 GB），上游约周更 |
| 4 | `eastmoney_1m` (`push2his.eastmoney.com` `trends2/get?ndays=5`) | 1m | `> cryushio_watermark` 的最近 **1–5 个交易日** | 返回近 5 日 1m 序列（含 `09:30` 集合竞价、`volume` 手需 ×100 折算为股、真实 `amount` 元） | 在市股票 | 填补 `CryUshio` 周更间隙，日常盘后同步仅数分钟 |
| 5 | `local_5m` | 5m | 取决于本地档案 | 同下标准 Parquet 契约 | 取决于档案 | 可选离线 5m 覆盖口 |
| 6 | `baostock_5m`（按需惰性连接） | 5m | 仅针对 `> cryushio_watermark` 且 `eastmoney_1m` 缺失的交易日 | `frequency="5"`, `adjustflag="3"`（不复权），`time` 为 K 线结束时刻（`09:35..15:00`），`volume` 股、`amount` 元 | 含退市股（仅 2020-01-02+） | 最终兜底，`source_bar_mins = 5`；无缺失日时零 TCP 登录；待上游 `CryUshio` 更新后自动升级为 1m |

> **BaoStock 限流与黑名单防呆加固**：
> - `BAOSTOCK_MAX_CONCURRENCY` 从 `5` 下调至 **`2`**，避免高并发触发服务端风控；
> - 进程级全局请求节流（`GLOBAL_BAOSTOCK_PACER`，覆盖 `login()` 与全部 TCP 查询），默认最小间隔 **`200ms`**（≤ 5 req/s），可通过环境变量 `QSUITE_BAOSTOCK_MIN_INTERVAL_MS` 调整，并同步对齐 `BatchConfig.source_intervals[BAOSTOCK_HOST]`；
> - 命中错误码 `10001011` 或消息含「黑名单」/`blacklist` 时统一归类为不可重试 `IngestError::Parse`（禁止自动断连重连/重登），批调度器立即触发 `cancel` 熔断停止后续任务，`intraday` 兜底循环立即中止；
> - `fetch_intraday_raw` 仅在 `fallback_dates` 非空时才调用 `baostock_factory` 建连登录，日常 HF + 东财覆盖完整时零 BaoStock 请求。

> **关键边界校验**：
> - `CryUshio` 中 `2026-08-07..2026-11-03` 来自 L2 逐笔聚合，实测部分交易日深市收盘集合竞价缺 `14:58`/`14:59` 两条记录（约 239 根），因此时间窗口判断必须基于**真实时钟分钟区间**（而非硬编码行下标偏移）。
> - `neigezhu_1m` 在 `2026-08-07` 仅含上午 `09:30..10:21` 共 52 根截断数据，解析与优先级裁决时固定以 `date <= 2026-08-06` 截断，`2026-08-07` 全天由 `cryushio_1m` 接管。
> - `local_1m` / `neigezhu_1m` / `cryushio_1m` / `eastmoney_1m` / `local_5m` / `baostock_5m` 统一按 **`(security_id, trade_date)`** 粒度按上述严格优先级选取唯一数据源，不允许跨源混拼同一证券同一天的分钟 bar。

### 3.2 `<data_root>/raw/intraday/` 目录布局与冻结规则

```text
<data_root>/raw/intraday/
  neigezhu_1m/
    _meta/
      revision.json                  # 记录固定的 HF commit SHA 与拉取时间
    SH/
      600000.parquet                 # 原始 Parquet + 同名 .meta.json (SHA-256)
      600000.parquet.meta.json
    SZ/
      000001.parquet
      000001.parquet.meta.json
  cryushio_1m/
    _meta/
      manifest.json                  # 上游 manifest 快照（含各月 sha256 与 bytes）
      state.json                     # 上游 watermark 快照
    year=2026/
      month=08/
        part-0.parquet
        part-0.parquet.meta.json
      month=12/
        part-0.parquet
        part-0.parquet.meta.json
  eastmoney_1m/
    2026/
      2026-12-21.parquet             # 按交易日汇总全市场紧凑 ZSTD Parquet
      2026-12-21.parquet.meta.json
  baostock_5m/
    2026/
      2026-12-21.parquet             # 仅在 eastmoney_1m 缺失且未达 CryUshio 水位时落盘
      2026-12-21.parquet.meta.json
```

**缓存冻结与刷新策略**：
1. **`neigezhu_1m`**：已落盘且 `.meta.json` SHA-256 校验通过的股票文件**永久冻结**（仅 `--force` 重抓）。
2. **`cryushio_1m`**：每次 `fetch` 先拉取上游 `state.json` 与 `manifest.json`。对任意 `year=YYYY/month=MM/part-0.parquet`：若本地 `.meta.json` 记录的 SHA-256 与上游 `manifest.json` 一致则直接跳过；已封闭历史月（`month < current_month` 且校验通过）无需重复下载，仅当上游 SHA-256 变更或新月出现时原子下载替换。
3. **`eastmoney_1m` & `baostock_5m`**：仅对满足 `trade_date > cryushio_watermark` 且 `<= cutoff_date` 的缺失交易日发起抓取；已落盘 `eastmoney_1m` 的日期默认跳过。一旦 `cryushio_watermark >= trade_date`，对应日期的 `eastmoney_1m` 与 `baostock_5m` 文件可在 `qdata gc`（保留保护窗）中安全回收。
4. **单文件写盘原子性**：所有下载均先写同目录 `.tmp`、`sync_all()`、校验 SHA-256（上游提供时），再原子 `rename` 到目标路径并同步写入 `.meta.json`。
5. **跨源容错与 `raw_cache` 兼容**：`raw/intraday/` 下所有文件均采用 ZSTD Parquet 存储，`maintain_raw_cache` 不再对其做二次外层 ZSTD 包裹，避免浪费 CPU。

### 3.3 配置项设计（`crates/qsuite-storage/src/config.rs`）

在 `ConfigFile` 中新增可选 `[intraday]` 配置节（完全向后兼容既有 `qsuited.toml`）：

```toml
[intraday]
# Hugging Face 下载端点（默认 https://huggingface.co；生产机 qsuite-prod 设为 https://hf-mirror.com）
hf_endpoint = "https://huggingface.co"
# 可选：固定 neigezhu 数据集 commit SHA 以保证严格可复现
# neigezhu_revision = ""
# HF 并发下载数（默认 4，避免触发镜像限流）
hf_concurrency = 4
# 东财 trends2 最小请求间隔（毫秒，默认 250）
eastmoney_min_interval_ms = 250
# 可选：本地离线 1m / 5m 目录覆盖（目录内按 <root>/{SH,SZ}/{code}.parquet 或 <root>/YYYY/YYYY-MM-DD.parquet 组织）
# local_1m_dir = ""
# local_5m_dir = ""
```

**端点解析优先级**：环境变量 `QSUITE_HF_ENDPOINT` > `HF_ENDPOINT` > `qsuited.toml` 的 `[intraday].hf_endpoint` > 默认值 `"https://huggingface.co"`。

### 3.4 生产机磁盘容量预算（`qsuite-prod`）

当前 `qsuite-prod` `/dev/vdb` 总容量 118 GB，已用 67 GB，剩余 46 GB：

| 存储项 | 初始体积 | 年增量 | 备注 |
| --- | ---: | ---: | --- |
| `raw/intraday/neigezhu_1m/` | ~42 GB | 0 GB/年 | 永久冻结 |
| `raw/intraday/cryushio_1m/` | ~2.8 GB | ~7 GB/年 | 按月 ZSTD Parquet |
| `raw/intraday/eastmoney_1m/` | ~0.2 GB | ~1 GB/年 | 上游覆盖后可 GC |
| `data/minute_bar/` | ~35 GB | ~7 GB/年 | 全定点按月分区 ZSTD Parquet |
| `data/intraday_agg_daily/` | ~1.5 GB | ~0.1 GB/年 | ~1,450 万行 × 20 列 ZSTD Parquet |
| `.staging/`、双版本发布与热备安全余量 | ~20 GB | — | 原子切换与备份窗口缓冲 |
| **合计（本需求 3 年累计）** | **~102 GB** | **~145 GB** | **建议扩至 300 GB** |

---

## 4. 业务表 `intraday_agg_daily` 物理 Schema、不变量与设计依据

### 4.1 物理存储与分区规范

- **表名（`manifest.json` 键）**：`intraday_agg_daily`（`PartitionedTableManifest`）
- **文件布局**：`data/intraday_agg_daily/{YYYY}.<sha256_16>.parquet`（自然年分区，2010..=`latest_trade_date.year()`）
- **压缩算法**：ZSTD（与 `qsuite-store::verify::check_physical_layout` 强制约束一致）
- **主键**：`(security_id, trade_date)`，分区内严格升序且唯一
- **稀疏落盘语义**：停牌日、全天零成交/零成交额日、有效 bar 数低于阈值（1m `< 30` / 5m `< 12`）或无任何分钟源覆盖的 `(security_id, trade_date)` **不落盘行**（与 `money_flow` 稀疏策略一致）；`MarketPanel` 预初始化所有网格单元为 `f64::NAN`，未命中即自然暴露为 `NaN`。

### 4.2 完整列 Schema（20 列）

| 序号 | 列名 | Arrow / Parquet 类型 | 可空 | 值域约束 / 说明 |
| ---: | --- | --- | :---: | --- |
| 1 | `security_id` | `Utf8` | 否 | 统一证券标识，如 `600000.SH` |
| 2 | `trade_date` | `Date32` | 否 | 交易日，须属于分区年份及 `TradingCalendar` |
| 3 | `source_bar_mins` | `Int32` | 否 | 源分钟周期，仅允许 `1` 或 `5` |
| 4 | `valid_bars` | `Int32` | 否 | 标准化后的有效 bar 数（1m：`[30, 240]`；5m：`[12, 48]`） |
| 5 | `id_ret_first30m` | `Float64` | 是 | 有限数 |
| 6 | `id_ret_last30m` | `Float64` | 是 | 有限数 |
| 7 | `id_vol_share_first30m` | `Float64` | 是 | `[0, 1]` |
| 8 | `id_vol_share_last30m` | `Float64` | 是 | `[0, 1]` |
| 9 | `id_vol` | `Float64` | 是 | `>= 0` |
| 10 | `id_skew` | `Float64` | 是 | 有限数 |
| 11 | `id_kurt` | `Float64` | 是 | `>= -2`（超额峰度理论下界 `-2`） |
| 12 | `id_down_vol_share` | `Float64` | 是 | `[0, 1]` |
| 13 | `id_corr_close_vol` | `Float64` | 是 | `[-1, 1]` |
| 14 | `id_corr_ret_vol` | `Float64` | 是 | `[-1, 1]` |
| 15 | `id_corr_ret_vol_lag1` | `Float64` | 是 | `[-1, 1]` |
| 16 | `id_smart_vwap_ratio` | `Float64` | 是 | `> -1` |
| 17 | `id_smart_q_vwap_ratio` | `Float64` | 是 | `> -1` |
| 18 | `id_up_vol_share` | `Float64` | 是 | `[0, 1]` |
| 19 | `id_amihud` | `Float64` | 是 | `>= 0`（每万元成交额冲击中位数） |
| 20 | `id_path_efficiency` | `Float64` | 是 | `[0, 1]` |

### 4.3 `qdata verify` 完整性与不变量门禁

1. **物理格式**：每个分区文件必须通过 `check_physical_layout`（Schema 一致且全列 ZSTD 压缩）及 `manifest.json` SHA-256 / `byte_size` / `row_count` 校验。
2. **主键与外键**：分区内 `(security_id, trade_date)` 严格升序唯一；`trade_date.year() == partition.year`；全部 `security_id` 存在于 `SecurityInfo` 且 `security_type == Stock`；全部 `trade_date` 存在于 `TradingCalendar`。
3. **数值卫生与值域**：所有非空 `Float64` 值必须满足 `v.is_finite()`（严禁落盘 `NaN`、`+Inf`、`−Inf`）；逐列校验 §4.2 所列闭/开区间约束（为浮点舍入预留 `1e-9` 边界容差，如 `[-1e-9, 1 + 1e-9]`）。
4. **覆盖水位对齐**：沿用 `PartitionedDataset` 规则（`START_DATE = Some((2010, 1, 4))`），默认要求 `intraday_agg_daily.latest_trade_date == manifest.latest_trade_date` 且中间无整日交易断层；仅在显式传入 `--allow-coverage-lag` 时放宽尾部暂缺校验。

### 4.4 关键设计依据（Design Rationale）

1. **为何采用可空 `Float64` 而非 `DECIMAL(18, S)`**：
   - QSuite 的定点红线严格约束「行情存储、订单价格、成交额与资金记账」路径。`intraday_agg_daily` 仅承载从原始分钟行情派生的无量纲统计量（相关系数、偏度、超额峰度、Amihud 冲击系数、收益率占比），不参与任何价格撮合或资金记账。
   - `id_amihud` 在高流动性蓝筹与极微盘冷门股之间跨度可达 $10^{-10}$ 至 $10^{1}$；`id_kurt` 在单日脉冲股上可达 $200+$。使用 `DECIMAL(18, S)` 会同时面临低值下溢归零和高值溢出的两难。
   - 配套守卫：在 `scripts/check-invariants.py` 的 `FLOAT_ALLOWLIST_IN_FIXED_POINT_DIRS` 中仅精确豁免 `crates/qsuite-ingest/src/intraday/aggregate.rs`（并附理由说明其为无量纲统计聚合，不触碰价格/账本存储）；`qsuite-core` 中的 `IntradayAggDaily` 结构体字段仅透传 `Option<f64>`、不做任何浮点算术；`qsuite-store` 仅做 Arrow `Float64Array` 读写与 `is_finite()` / 范围校验。
2. **为何拆为独立按年分区表而非合入 `daily_bar`**：
   - `daily_bar` 覆盖 `1990–2026` 且被回测引擎、撮合器与复权流水线高频全量扫描，且全列严格定点。合入 16 个仅从 `2010` 起、可空 `Float64` 的因子特征列会膨胀回测 IO、污染 `daily_bar` 定点契约，并在补算特征时触发全量日线重发与哈希失效。
   - 独立表支持 `--only intraday-agg` 局部增建、与 `daily_bar` 解耦缓存（`SharedPanelCache` 仅在表达式引用 `id_*` 时按需加载）。
3. **为何保留全量原始 1m Parquet 而非流式聚合即删**：
   - 扩容至 250–300 GB 后空间充裕。完整留盘严格满足 `qdata`「采集与构建彻底分离」原则：未来新增第 17~N 个日内特征、修正口径或重做跨源核验时，无需再向 Hugging Face 或东财发起任何网络请求，可 100% 离线确定性重算。

---

## 5. 分钟线标准化与 16 个日频特征形式化数学规格

### 5.1 常规时段过滤与 `09:30` 集合竞价归并

给定单只证券单个交易日 $T$ 的原始分钟 bar 序列（UTC+8，升序去重）：

1. **常规交易时段过滤**：仅保留时间戳位于 `[09:30, 11:30]`（上午盘）或 `[13:00, 15:00]`（下午盘）的 bar；剔除盘前/盘后无效记录。
2. **基础合法性过滤**：保留满足 `open > 0 && high > 0 && low > 0 && close > 0 && high >= low && volume >= 0 && amount >= 0`（且全部有限）的 bar。
3. **`09:30` 集合竞价归并（仅 1m 模式）**：
   - 若同时存在 `09:30` 与 `09:31` 两根 bar，将 `09:30` 归并入 `09:31`：
     - `open = open_0930`
     - `high = max(high_0930, high_0931)`
     - `low = min(low_0930, low_0931)`
     - `close = close_0931`
     - `volume = volume_0930 + volume_0931`
     - `amount = amount_0930 + amount_0931`
   - 若仅有 `09:30` 而无 `09:31`，将 `09:30` 的时段标记重映射为 `09:31` 后参与常规处理。
   - 归并后 1m 与标准 240 根日内结构对齐（上午 `09:31..=11:30` 120 根，下午 `13:01..=15:00` 120 根），与 BaoStock 5m 首根 `09:35` 语义一致，既保留集合竞价成交量，又消除 `open == close == 0 收益` 的伪样本对相关性、峰度与聪明钱排序的扭曲。
4. **整日有效门槛判定**：
   - 令标准化后 bar 数为 $N$，全天总成交量 $V = \sum_{i=0}^{N-1} v_i$，全天总成交额 $A = \sum_{i=0}^{N-1} a_i$。
   - 最低 bar 数门槛：`min_bars = 30`（`source_bar_mins == 1`）或 `min_bars = 12`（`source_bar_mins == 5`）。
   - 若 $N < \text{min\_bars}$ 或 $V \le 0$ 或 $A \le 0$，**跳过该日不落盘**。
   - 全天成交额加权均价：$\text{vwap}_{\text{all}} = A / V$。

### 5.2 分钟收益率 $r_i$ 与时段归属定义

设标准化后按时间升序排列的 $N$ 根 bar 为 $\{b_0, b_1, \dots, b_{N-1}\}$，每根 bar 具备结束时刻 `hhmm`（如 `0931`..`1500`）与所属半场 `session ∈ {AM, PM}`（`hhmm <= 1130` 为 `AM`，`hhmm >= 1300` 为 `PM`）：

$$
r_i = \begin{cases}
\dfrac{c_0}{o_0} - 1, & i = 0 \\
\dfrac{c_i}{o_i} - 1, & i > 0 \text{ 且 } \text{session}_i = \text{PM},\ \text{session}_{i-1} = \text{AM} \\
\dfrac{c_i}{c_{i-1}} - 1, & \text{其他情形}
\end{cases}
$$

对应的前置基准价记为：

$$
p^{\text{prev}}_i = \begin{cases}
o_i, & i = 0 \text{ 或跨午休首根} \\
c_{i-1}, & \text{其他情形}
\end{cases}
$$

> **说明**：开盘首根与午盘首根采用自身 `close / open - 1`，将隔夜跳空与午间公告跳空从日内分钟波动率、偏度、峰度与 Amihud 冲击中隔离；而连续竞价 bar 采用 `close_i / close_{i-1} - 1`，完整刻画相邻分钟价格变化。

### 5.3 16 个日频特征精确公式与边界处理

通用防呆约定：凡分母为 0、样本数不足、方差为 0 或中间结果非有限（`NaN`/`Inf`），对应特征一律输出 `None`（Parquet `null`，加载到面板为 `f64::NAN`）。

#### 分组一：分时段收益与成交结构（4 个）

定义两个固定时钟窗口（1m 与 5m 均按结束时刻归属）：
- **开盘 30 分钟窗口** $W_{\text{first}}$：`09:31 <= hhmm <= 10:00`（1m 最多 30 根；5m 为 `09:35..=10:00` 最多 6 根）
- **尾盘 30 分钟窗口** $W_{\text{last}}$：`14:31 <= hhmm <= 15:00`（1m 最多 30 根；5m 为 `14:35..=15:00` 最多 6 根）

| 字段名 | 数学定义 | 边界与空值条件 | 值域 |
| --- | --- | --- | --- |
| `id_ret_first30m` | $\dfrac{c_{\text{last}(W_{\text{first}})}}{o_{\text{first}(W_{\text{first}})}} - 1$ | $W_{\text{first}}$ 为空则 `null` | 有限数 |
| `id_ret_last30m` | $\dfrac{c_{\text{last}(W_{\text{last}})}}{o_{\text{first}(W_{\text{last}})}} - 1$ | $W_{\text{last}}$ 为空则 `null` | 有限数 |
| `id_vol_share_first30m` | $\dfrac{\sum_{i \in W_{\text{first}}} v_i}{V}$ | $W_{\text{first}}$ 为空则 `null`（正常有 bar 时在 `[0, 1]`） | `[0, 1]` |
| `id_vol_share_last30m` | $\dfrac{\sum_{i \in W_{\text{last}}} v_i}{V}$ | $W_{\text{last}}$ 为空则 `null` | `[0, 1]` |

#### 分组二：日内高阶矩与下行风险（4 个）

令 $\mu_r = \frac{1}{N} \sum_{i=0}^{N-1} r_i$，总体中心矩 $m_k = \frac{1}{N} \sum_{i=0}^{N-1} (r_i - \mu_r)^k$，总体标准差 $\sigma_r = \sqrt{m_2}$：

| 字段名 | 数学定义 | 边界与空值条件 | 值域 |
| --- | --- | --- | --- |
| `id_vol` | $\sigma_r \cdot \sqrt{N}$ | 归一化到日度尺度；全天一字板 $\sigma_r \le 10^{-12}$ 时输出 `null`（面板为 `NaN`），与高阶矩及相关性保持一致 | `>= 0` |
| `id_skew` | $\dfrac{m_3}{\sigma_r^3}$ | $\sigma_r \le 10^{-12}$ 则 `null` | 有限数 |
| `id_kurt` | $\dfrac{m_4}{\sigma_r^4} - 3$（超额峰度，正态分布为 0） | $\sigma_r \le 10^{-12}$ 则 `null` | `>= -2` |
| `id_down_vol_share` | $\dfrac{\sum_{i:\, r_i < 0} r_i^2}{\sum_{i=0}^{N-1} r_i^2}$ | 分母 $\sum r_i^2 \le 0$（如全天一字板）则 `null` | `[0, 1]` |

#### 分组三：日内量价相关性（3 个）

Pearson 相关系数 $\text{corr}(X, Y) = \dfrac{\sum (x_k - \bar{x})(y_k - \bar{y})}{\sqrt{\sum (x_k - \bar{x})^2 \cdot \sum (y_k - \bar{y})^2}}$，样本数 $< 3$ 或任一序列方差 $\le 10^{-24}$ 时输出 `null`，结果钳制在 `[-1.0, 1.0]` 以消除极小浮点越界：

| 字段名 | 配对序列 | 边界说明 | 值域 |
| --- | --- | --- | --- |
| `id_corr_close_vol` | $\{(c_i, v_i)\}_{i=0}^{N-1}$ | 同分钟收盘价与成交量 | `[-1, 1]` |
| `id_corr_ret_vol` | $\{(r_i, v_i)\}_{i=0}^{N-1}$ | 同分钟收益率与成交量 | `[-1, 1]` |
| `id_corr_ret_vol_lag1` | $\{(r_i, v_{i-1}) \mid i \ge 1,\ \text{session}_i = \text{session}_{i-1}\}$ | **排除跨午休配对**，避免用 `11:30` 成交量去对齐 `13:01` 收益率（量在价先） | `[-1, 1]` |

#### 分组四：聪明钱 / 放量价位结构（3 个）

| 字段名 | 数学定义 | 边界与实现细节 | 值域 |
| --- | --- | --- | --- |
| `id_smart_vwap_ratio` | $\dfrac{\text{vwap}_{\text{top20}}}{\text{vwap}_{\text{all}}} - 1$ | 按 $v_i$ 降序（同量按时间升序稳定排序）取前 $k = \lceil 0.2 \cdot N \rceil$ 根 bar 计算 $\text{vwap}_{\text{top20}} = \frac{\sum_{j \in \text{top20}} a_j}{\sum_{j \in \text{top20}} v_j}$；若 $\sum v_j \le 0$ 则 `null` | `> -1` |
| `id_smart_q_vwap_ratio` | $\dfrac{\text{vwap}_{\text{smart}}}{\text{vwap}_{\text{all}}} - 1$ | 过滤 $v_i > 0$ 的 bar，计算聪明钱指标 $S_i = \dfrac{|r_i|}{\sqrt{v_i}}$ 并按 $S_i$ 降序排列（同值按时间升序）；从高到低累加成交量至目标 $V_{\text{target}} = 0.2 \cdot V$，**跨阈值那根 bar 按剩余配额比例 $w = \frac{V_{\text{target}} - V_{\text{acc}}}{v_j} \in (0, 1]$ 拆分其 $v_j$ 与 $a_j$**，计算 $\text{vwap}_{\text{smart}} = A_{\text{smart}} / V_{\text{target}}$（消除 5m 仅 48 根时的离散阶跃噪声） | `> -1` |
| `id_up_vol_share` | $\dfrac{\sum_{i:\, r_i > 0} v_i}{V}$ | 全天 $V > 0$ 已由门槛保证，平盘分钟（$r_i = 0$）不计入分子 | `[0, 1]` |

#### 分组五：精细日内流动性冲击与振幅效率（2 个）

| 字段名 | 数学定义 | 边界与实现细节 | 值域 |
| --- | --- | --- | --- |
| `id_amihud` | $\text{median}\!\left\{\dfrac{|r_i|}{a_i / 10^4} \;\middle|\; a_i > 0\right\}$ | 按每**万元**成交额冲击缩放，取有效成交分钟中位数（抗单分钟异常值）；无 $a_i > 0$ 的 bar 则 `null` | `>= 0` |
| `id_path_efficiency` | $\dfrac{|c_{N-1} - o_0|}{\sum_{i=0}^{N-1} |r_i| \cdot p^{\text{prev}}_i + \sum_{i \in \text{midday\_jump}} |o_i - c_{i-1}|}$ | 分母等价于 $|c_0 - o_0| + \sum_{i=1}^{N-1} |c_i - c_{i-1}|$（含开盘首根与午休跳空的完整价格总路程），由三角不等式**严格保证值域 $\in [0, 1]$**；分母 $\le 0$（全天一字板价格零波动）则 `null` | `[0, 1]` |

---

## 6. 全链路跨层接入规格（Crate-by-Crate Contract）

为避免半重构与词典漂移，按模块列出全部必改触点：

| Crate / 路径 | 改动内容 |
| --- | --- |
| `crates/qsuite-core` | 新增 `src/intraday_agg.rs` 定义 `IntradayAggDaily`（`security_id`, `trade_date`, `source_bar_mins: i32`, `valid_bars: i32`, 以及 16 个 `Option<f64>` 字段），并在 `lib.rs` 导出。 |
| `crates/qsuite-storage` | 在 `src/config.rs` 的 `ConfigFile` 中新增 `pub intraday: Option<IntradayConfig>`（支持 `hf_endpoint`, `neigezhu_revision`, `hf_concurrency`, `eastmoney_min_interval_ms`, `local_1m_dir`, `local_5m_dir`）。 |
| `crates/qsuite-store` | ① `src/dataset_codec.rs` 新增 `opt_float`（Arrow `DataType::Float64`, nullable）与 `int32` 字段宏支持；② 新增 `src/intraday_agg.rs` 实现 `PartitionedDataset`（`NAME = "intraday_agg_daily"`, `DIR = "data/intraday_agg_daily"`, `START_DATE = Some((2010, 1, 4))`）及完整数值有限性/区间校验；③ `src/manifest.rs` 的 `ManifestTables` 新增 `intraday_agg_daily: Option<PartitionedTableManifest>` 并纳入 `referenced_files()`（自动接入 `qdata gc`）；④ `src/store.rs` 通过 `partitioned_table_methods!` 暴露 `read_intraday_agg_daily_{year,range}`、`stage_intraday_agg_daily`、`publish_intraday_agg_daily`、`visit_intraday_agg_daily_columns`；⑤ `src/verify.rs` 新增 `intraday_agg_daily` 校验分支。 |
| `crates/qsuite-ingest` | 新增 `src/intraday/` 模块：`aggregate.rs`（时段过滤、09:30 归并、16 特征纯函数计算）、`neigezhu.rs`、`cryushio.rs`、`eastmoney.rs`、`baostock_5m.rs`、`local.rs`、`build.rs`（优先级解析、增量构建与审计留痕）；复用现有 `HttpClient`、`RawCache` 与 `BaoStockPool`。 |
| `bins/qdata` | ① `src/cli.rs` 的 `Dataset` 枚举新增 `IntradayAgg`（CLI 值 `intraday-agg`）；② 新增 `src/intraday_runner.rs` 编排 `fetch`/`build`/`sync`（支持 `--force`、`--allow-coverage-lag` 与增量年分区复用：已发布且 `year < prev_year`、源优先级未升级且哈希未变的往年分区直接复用）；③ `src/status.rs` 展示 `intraday_agg_daily` 行数与覆盖年份。 |
| `crates/qsuite-factor` | ① `src/ast.rs` 的 `Dataset` 新增 `IntradayAgg`，**严格在 `TakerLsVolRatio` 之后追加** 16 个 `BuiltinField` 变体（保证已有 A 股与 Crypto 全部 `code()` 及历史 `expr_hash` 零变化），并更新 `supported_markets()` 返回 `MarketMask::CN_A` 与 `metadata_tests`；② `src/typecheck.rs` 将 16 个字段映射为 `Shape::Panel` + `ValueType::Number`，新增 `Group::Intraday`（`name() = "intraday"`），纳入 `AssetScope::StockOnly`。 |
| `crates/qsuite-data-engine` | ① `src/panel/tushare.rs` 接入 `(Dataset::IntradayAgg, "intraday_agg_daily", (2010, 1, 4))`，新增 `BatchValue::Float64(&'a Float64Array)` 分支，缺表时优雅降级为全 `NaN` 并打印 warning；② `src/shared.rs` 的 `DatasetKey` 复用 `Self::Tushare(Dataset::IntradayAgg)`（自动按年懒加载与 LRU 淘汰，Study Segment 防火墙自动生效）。 |
| `crates/qsuite-research` | `src/capabilities.rs` 的 `Tables` 新增 `intraday_agg_daily: bool` 与 `intraday_agg_daily_years: Vec<i32>`（与 `daily_bar_years` 风格一致）；`factor_dsl.builtin_fields` 自动枚举并暴露 16 个 `id_*` 字段元信息。 |
| `crates/qsuite-factor-types` / `qsuite-gp` / `qsuite-factor-store` / `web/` | ① `gp.rs` 的 `GpFieldGroup` 新增 `Intraday => "intraday"`；② `grammar.rs` 的 `field_group_of` 映射 `Dataset::IntradayAgg => Some(GpFieldGroup::Intraday)`；③ `mining.rs` 的 `dataset_family` 补充 `IntradayAgg` 独立家族编号（避免与低频/资金流混淆）；④ `web/src/api/types.ts` 与 `web/src/components/NewGpRunModal.tsx` 新增 `'intraday'` / `'日内量价'` 选项。 |
| `scripts/check-invariants.py` | ① `JQ_UNSUPPORTED_FIELDS` 新增 16 个 `id_*` 条目及说明；② `FLOAT_ALLOWLIST_IN_FIXED_POINT_DIRS` 新增 `crates/qsuite-ingest/src/intraday/aggregate.rs` 窄范围豁免及理由。 |

---

## 7. 测试、验证与生产上线步骤

### 7.1 离线单元测试与集成测试

1. **聚合算法精确单测（`crates/qsuite-ingest/src/intraday/aggregate.rs`）**：
   - 构造确定性 1m（含 `09:30` 竞价归并、缺失 `14:58`/`14:59` 场景）与 5m fixture，逐项断言全部 16 个指标数值（误差 `< 1e-12`）。
   - 边界回归：停牌/空序列/`valid_bars < min_bars` 跳过不落盘；全天一字板（`std == 0`、`path_efficiency` 分母为 0）安全输出 `0.0` / `null` 且无 `Inf`/`NaN`；`id_smart_q_vwap_ratio` 跨 20% 成交量阈值按比例拆分精确核验；`id_corr_ret_vol_lag1` 排除跨午休配对核验；`id_path_efficiency` 在剧烈午休跳空下仍严格落在 `[0, 1]`。
2. **存储与清单集成测试（`crates/qsuite-store`）**：
   - 验证 `intraday_agg_daily` 年分区读写、ZSTD 物理格式、`NaN`/`Inf`/越界拒绝、主键乱序/重复拒绝、`manifest.json` 原子发布、往年分区复用与 `qdata gc` 引用保护。
3. **DSL / 面板 / 防火墙 / GP 回归**：
   - 断言原有全部 `BuiltinField`（`AdjOpen..=TakerLsVolRatio`）的 `code()` 与典型因子 `expr_hash` 100% 不变；新增 16 个 `id_*` 字段均解析为 `cn_a` 专属 `Panel<Number>` + `AssetScope::StockOnly`。
   - `MarketPanel` 验证 `trade_date = T` 精确对齐、缺失行落为 `NaN`、Study Segment 截断边界外零泄露。
   - `capabilities` 验证 `data_store.tables.intraday_agg_daily`、`intraday_agg_daily_years` 与 `factor_dsl.builtin_fields` 同步暴露；`GpGrammar` 验证仅选 `["intraday"]` 时可生成合法 `Panel<Number>` 因子树。
4. **全量门禁**：`./scripts/qa-check.sh all`（含 `static` 不变量守卫、web 构建、clippy、doctests 与 `QSUITE_NEXTEST_PROFILE=ci` 全量测试）。

### 7.2 生产上线顺序（待代码合入 `main` 后执行）

1. **磁盘扩容**：将 `qsuite-prod` `/data` 所在云盘扩至 **250–300 GB** 并在线扩容文件系统。
2. **配置更新**：在 `/data/qsuite/qsuited.toml` 中追加：
   ```toml
   [intraday]
   hf_endpoint = "https://hf-mirror.com"
   hf_concurrency = 4
   ```
3. **首次全量构建**：
   ```bash
   qdata fetch --only intraday-agg --allow-coverage-lag
   qdata build --only intraday-agg
   qdata verify --only intraday-agg
   ```
   （首次拉取 `neigezhu_1m` ~42 GB 视镜像带宽约需 1–3 小时，支持断点续传；后续离线重算仅需数分钟。）
4. **日常增量**：并入盘后定时 `qdata sync` 流水线；`CryUshio` 上游更新后自动用 1m 覆盖近期 `eastmoney_1m` / `baostock_5m` 分区并释放过期临时文件。
5. **效果核查**：通过 `qsuite capabilities` 确认 `intraday_agg_daily_years` 覆盖 `2010..=2026` 与 16 个 `id_*` 字段；抽检因子评估与现有低频头部因子的截面相关性矩阵验证正交性。
