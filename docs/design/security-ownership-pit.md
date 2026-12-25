# A 股企业所有制（`security_ownership`）PIT 历史底座与年报语料库技术设计

> **状态**：已确认（Phase 1 与 Phase 2 均已实施合入）。
>
> **关联文档**：
> - 底层基础行情与 Parquet 物理格式：[回测历史数据结构设计](backtest-data.md)
> - 采集架构、`raw/` 分层与原子发布协议：[历史数据工具 `qdata` 设计](qdata.md)
> - 扩展日频表与 PIT 接入范式：[Tushare Pro 基本面与资金面扩展数据设计](tushare-datasets.md)
> - 因子类型系统与求值模型：[因子表达与计算设计](factor-compute.md)
> - 存储分层与目录规范：[QSuite 存储架构设计](storage-architecture.md)

---

## 1. 背景、目标与容量实测

### 1.1 背景与目标

在没有 Wind / Choice / CSMAR 等商业数据库权限的前提下，公开结构化接口（Tushare `stock_basic.act_ent_type`、东财 F10、新浪历史主要股东）均**不提供**严格 Point-in-Time（PIT）的 A 股历史企业所有制（中央国企 / 地方国企 / 民营企业 / 外资 / 无实控人 / 其他）变更时间轴。若直接以当前最新快照向前平移参与历史回测与因子挖掘，会引入严重前视偏差（例如 2018–2023 年大量困境民企被地方国资纾困入主）。

本设计以 **零数据费、官方权威披露源（巨潮资讯网 Cninfo）** 构建严格按公告日（`ann_date`）生效的 PIT `security_ownership` 历史底座，并同步沉淀一套**可复用的全量 A 股年报纯文本语料库**（一次抓取，后续可秒级用 DuckDB / Polars 二次抽取 MD&A、研发人员、客户集中度、审计意见等任意文本指标）。

### 1.2 磁盘容量与压缩比实测

| 实测项 | 实测结果 | 架构推论 |
| --- | --- | --- |
| `/data` 磁盘余量 | 总计 `196 GB`，已用 `115 GB`，**仅剩 `80 GB`**（需为 Rust 编译/覆盖率常备 `25–30 GB`） | `/data` 物理上放不下全量原始 PDF |
| 2010–2025 全量年报原始 PDF（~5.5 万份） | 均值 `3.5–4.5 MB/份`（如 `000651` 2018 年报 `6.4 MB`）→ **`190–250 GB`** | 90%+ 体积为内嵌字体子集与公司彩图/方框图 |
| **逐页完整 UTF-8 纯文本 + ZSTD-9 Parquet** | `000651` 2018 年报（206 页）：`6,561 KB PDF → 446 KB UTF-8 → 123 KB ZSTD-9`（**53.4× 压缩比**）→ 5.5 万份全量仅 **`5.5–7.5 GB`** | 100% 保留每页完整原文，且二次检索仅需几十秒 |
| 纯图片扫描件 PDF（`chars/page < 30`） | 预计 `< 1%`（集中在 2010–2012）→ **`< 1.5 GB`** | 仅对扫描件单独落盘原 PDF 并标记 `needs_ocr` |

**持久化选址**：独立存放在 **`/data/datasets/cninfo_filings/`**，与 QSuite `home_dir/market/` 物理隔离，不被 `qdata gc` 清理，也不拖慢 `qsuited` 备份与 `qworker` 同步。下载器另保留可选 `--keep-pdfs <dir>` 开关（默认关闭）。

---

## 2. 分层架构与两段式生命周期

```mermaid
flowchart TB
    subgraph Offline["离线一次性语料与基线构建 (tools/cninfo_ownership/, Python uv)"]
        S1["巨潮 Cninfo 公开披露 API<br/>2010-2025 全量年报全文 + 控制权变更公告"]
        S2["QSuite SecurityInfo 真源<br/>(沪深在市 + 退市 A 股名录)"]
        S3["Tushare stock_basic<br/>当前最新 (act_name, act_ent_type) 终点锚"]
        CORPUS["持久化通用语料库<br/>/data/datasets/cninfo_filings/<br/>annual_reports/{YYYY}.parquet (~6-8GB)<br/>control_notices/{YYYY}.parquet (~15MB)<br/>scanned_pdfs/{YYYY}/*.pdf (<1.5GB)"]
        EXT["两级抽取引擎<br/>L1 确定性正则/字典 (~70% 零成本)<br/>L2 现有 LLM API 兜底 (~30% 结构化 JSON)"]
        MERGE["双日期因果归并引擎<br/>(effective_as_of + ann_date)"]
        REV["低置信度/冲突复核队列<br/>review_queue.csv -> overrides.csv"]
        BASE["冻结历史基线<br/>ownership_baseline/baseline.parquet (~300KB)<br/>+ evidence_audit.parquet"]
    end

    subgraph QData["QSuite 日常增量采集与原子发布 (qdata, Rust 纯离线构建)"]
        TS["qdata fetch --only ownership<br/>Tushare stock_basic (L/D/P)<br/>-> raw/tushare/stock_basic/{YYYY-MM-DD}.json"]
        BUILD["qdata build --only ownership<br/>baseline + 增量快照 (> baseline_cutoff)<br/>+ ownership_overrides.csv"]
        PARQ["data/security_ownership.{sha256_16}.parquet (~300KB)<br/>-> manifest.json 原子切换 + verify"]
    end

    subgraph Phase1["Phase 1: 因子挖掘消费链路"]
        ENG["qsuite-data-engine<br/>MarketPanel PIT 投影"]
        FAC["qsuite-factor<br/>is_soe / is_central_soe / is_local_soe /<br/>is_private / own_change_days"]
        CAP["capabilities / GP / LLM 挖掘"]
    end

    subgraph Phase2["Phase 2: 股票池过滤与风格归因 (待 Phase 1 数据验收后启动)"]
        SDK["qsuite-strategy-sdk<br/>ctx.ownership(symbol) + SecurityFilter.ownership_mask"]
        SF["qsuite-data-engine<br/>SampleFilter.ownership_types"]
        ATTR["qsuite-backtest<br/>HoldingsAttribution.ownership_weights"]
    end

    S1 --> CORPUS
    S2 --> S1
    CORPUS --> EXT
    S3 --> MERGE
    EXT --> MERGE
    MERGE --> REV --> MERGE
    MERGE --> BASE --> BUILD
    TS --> BUILD --> PARQ
    PARQ --> ENG --> FAC --> CAP
    PARQ --> SDK
    PARQ --> SF
    PARQ --> ATTR
```

---

## 3. 核心领域不变量与双日期因果归并规则（PIT 防火墙）

1. **严格零未来函数（`ann_date` 锚点）**：所有属性变更的 `in_date` 必须为**信息公开日**（变更完成公告 `ann_date`、年报披露 `ann_date` 或 `Tushare stock_basic` 增量快照拉取日），严禁以报告期截止日（如 `12-31`）作为生效日。
2. **仅「已完成」事件触发切变**：标题或正文属于“拟变更 / 筹划 / 框架协议 / 进展 / 未发生变更 / 法律意见书 / 停牌”的公告一律标记为非切换事件（`non_transitioning`），防止流产交易污染状态。
3. **双日期因果归并（反覆写规则）**：
   - 每条观测携带 `effective_as_of`（事实基准日）与 `ann_date`（公开知晓日）。
   - 按 `(ann_date, effective_as_of)` 升序推进单股状态机；若 `obs.effective_as_of < current_state.effective_as_of`，则说明该年报反映的是已被更早公告覆写的旧事实，**仅记录审计日志，严禁回滚当前状态**。
   - **反例（格力电器 `000651.SZ`）**：
     - `2019-04-29`（2018 年报，`eff=2018-12-31`）→ `local_soe`（珠海市国资委）
     - `2020-02-04`（过户完成公告，`eff=2020-01-23`）→ `no_controller`
     - `2020-04-30`（2019 年报，`eff=2019-12-31`）→ 因 `2019-12-31 < 2020-01-23` 被忽略，状态保持 `no_controller`。
4. **首期无变更回锚**：对首份年报明确披露 `changed_in_period == False` 且无更早变更公告的股票，将其初始不变状态回锚至 `max(2010-01-04, list_date)`；若首份年报即发生变更，严禁向前回锚，必须以变更公告 `ann_date` 为起点。
5. **退市/重新上市代码防串号**：从 QSuite `SecurityInfo` 导出全量沪深 A 股（含退市），巨潮查询窗口严格裁剪在 `[list_date - 30d, delist_date + 180d]`。
6. **增量快照防抖与显式失败**：`qdata build` 仅处理 `snapshot_date > baseline_cutoff_date`；Tushare `act_ent_type` 为空/null 时**绝不覆写**已有状态（仅记审计告警）；遇未登记的新枚举字符串直接报错阻断。
7. **`--until` 历史重放一致性**：`qdata build --until D` 丢弃 `in_date > D` 的区间，并将 `out_date > D` 的区间置为 `None`。
8. **新股首快照回锚上市日（`ipo_list_date_anchored`）**：对于尚无任何历史区间的新上市股票（含尚未披露首份年报的新股及 Tushare 字段上市初期滞后补齐的场景），若首次非空 `stock_basic` 快照满足 `0 <= snapshot_date - list_date <= 365` 天，依据 A 股招股书上市前已公开披露且实控人股份法定锁定 36 个月的事实，将初始区间 `in_date` 回锚至 `max(2010-01-04, list_date)` 并记录审计事件（Rust `qdata` 与 Python `build_baseline.py` 同口径）。对滞后超过 365 天的老股严禁回锚（严格保持 `in_date = snapshot_date`），防止引入前视偏差；`--until D` 仅消费 `<= D` 快照，确保历史重放零泄漏。

---

## 4. 数据契约与物理 Schema

### 4.1 持久化通用年报语料库（`/data/datasets/cninfo_filings/`）

```text
/data/datasets/cninfo_filings/
├── state/
│   ├── fetch_ledger.sqlite               # announcement_id 幂等去重与 orgId 缓存
│   └── llm_cache.sqlite                  # sha256(model + prompt_version + excerpt) 幂等缓存
├── annual_reports/{YYYY}.parquet         # 2010..2025 按报告年份分区，ZSTD(9)
├── control_notices/{YYYY}.parquet        # 2010..2026 控制权/实控人变更公告全文，ZSTD(9)
├── scanned_pdfs/{YYYY}/{sec}_{ann}.pdf   # 仅保留纯图片扫描件 (<1%)
└── ownership_baseline/
    ├── baseline.parquet                  # 冻结历史区间基线（与 QSuite security_ownership 同 schema）
    ├── baseline.meta.json                # baseline_cutoff_date、覆盖率、sha256
    ├── evidence_audit.parquet            # 原文摘录(<=2KB) + cninfo_url + confidence
    ├── review_queue.csv                  # 低置信度 / Tushare 终点冲突 / 异常往返变动的复核队列
    └── overrides.csv                     # 人工复核确认的覆写表
```

`annual_reports/{YYYY}.parquet` 字段：
`security_id (Utf8)`、`report_year (Int16)`、`ann_date (Date32)`、`announcement_id (Utf8)`、`title (Utf8)`、`is_revision (Bool)`、`cninfo_url (Utf8)`、`pdf_sha256 (Utf8)`、`page_count (Int32)`、`extract_status (Utf8: ok | needs_ocr | parse_error)`、`pages_text (List<Utf8>)`。

### 4.2 QSuite 领域模型与运行时表（与 `SecurityIndustry` 对称）

`crates/qsuite-core/src/ownership.rs`：

```rust
pub const SECURITY_OWNERSHIP_START_DATE: (i32, u8, u8) = (2010, 1, 4);

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnershipType {
    CentralSoe = 1,
    LocalSoe = 2,
    Private = 3,
    Foreign = 4,
    NoController = 5,
    Other = 6,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecurityOwnership {
    pub security_id: SecurityId,
    pub in_date: TradeDate,
    pub out_date: Option<TradeDate>,
    pub ownership_type: OwnershipType,
    pub controller_name: String, // NoController 必须为 ""；其余必须非空
}
```

`data/security_ownership.<sha256_16>.parquet`（单文件，接入 `ManifestTables::security_ownership: Option<TableEntry>`）：
- 列：`security_id (Utf8)`、`in_date (Date32)`、`out_date (Date32, nullable)`、`ownership_type (Utf8)`、`controller_name (Utf8)`。
- 约束：按 `(security_id, in_date)` 严格升序；区间两两不重叠（`prev.out_date <= next.in_date`）；`out_date > in_date`；所有 `security_id` 必为 `SecurityInfo` 中的 `Stock`；`in_date <= latest_trade_date`。
- 配置项（`qsuited.toml`）：
  ```toml
  [ownership]
  baseline_path = "/data/datasets/cninfo_filings/ownership_baseline/baseline.parquet"
  ```

### 4.3 Phase 1 因子引擎内置字段（追加在 `BuiltinField` 末尾）

新增 `Dataset::SecurityOwnership`，并在 `IdPathEfficiency` 之后追加 5 个正交字段（均为 `MarketMask::CN_A`、`AssetScope::StockOnly`，零既有 `expr_hash` 破坏）：

| 字段名 | `ValueType` | 语义 |
| :--- | :--- | :--- |
| `is_soe` | `Bool` | `CentralSoe \| LocalSoe` |
| `is_central_soe` | `Bool` | 仅 `CentralSoe` |
| `is_local_soe` | `Bool` | 仅 `LocalSoe` |
| `is_private` | `Bool` | 仅 `Private` |
| `own_change_days` | `Number` | 距最近一次 `ownership_type` 变化的自然日数（首次初始区间或仅同类别内改名不重置，未发生类型变化时为 `NaN`） |

### 4.4 Phase 2 消费链路（已落地）

1. **策略 SDK 与插件加载器（`ABI_VERSION = 6`）**：
   - `OwnershipType`（6 枚举 + `MASK_CENTRAL_SOE` / `MASK_LOCAL_SOE` / `MASK_PRIVATE` / `MASK_FOREIGN` / `MASK_NO_CONTROLLER` / `MASK_OTHER` / `MASK_SOE` / `MASK_ALL`、`bit()`、`is_soe()`、`as_str()`、`parse()`、`Display`/`FromStr`）；
   - `ctx.ownership(symbol) -> Option<OwnershipType>`（`StrategyContext` / `BaseContext` / `InitContext` / `HostVTable` / `MockContext`）；
   - `SecurityFilter.ownership_mask: u8`（`with_ownership_mask`）与 `PoolFilter.ownership_mask: u8`（`0` 表示不限制，非 `0` 时排除缺失或未命中标的）；`CryptoMarketView` 在 `ownership_mask != 0` 时返回空集、`ownership()` 固定返回 `None`；
   - 未新增 SDK 源码文件，`EMBEDDED_STRATEGY_SDK_FILES` 无需扩展，但 `LAYOUT_HASH` 与 `ABI_VERSION` 均已更新。
2. **多因子 / GRU 训练样本过滤（`PROTOCOL_VERSION = 47`）**：
   - `SampleFilter.ownership_types: Option<Vec<OwnershipType>>`（`#[serde(default, skip_serializing_if = "Option::is_none")]`，空数组 `[]` 校验报错；未携带时保持既有序列化字节不变）；
   - `qsuite-data-engine` 在截面分位阈值之前按严格 PIT 半开区间 `[in_date, out_date)` 过滤，若启用 `ownership_types` 但快照缺少 `security_ownership` 表则返回 `DataEngineError::DataError`；
   - `crypto` 市场的 combine / GRU 入口在业务锁校验之前先拒绝 `sample_filter.ownership_types` 并返回参数错误（`InvalidInput` / `JobsError::Invalid`）；
   - `qsuite-worker-proto` 缓存键摘要覆盖 `ownership_types`。
3. **持仓风格归因**：
   - `HoldingsAttribution.ownership_coverage: Option<f64>` 与 `ownership_weights: Option<BTreeMap<String, f64>>`（均带 `#[serde(default)]` 兼容历史 `metrics_json`）；
   - 有持仓但无覆盖时 `ownership_coverage = Some(0.0)`、`ownership_weights = None`；有覆盖时 `ownership_weights` 固定包含全部 6 个规范 `snake_case` 键且权重之和等于 `ownership_coverage`。

---

## 5. 设计取舍（Design Rationale）与 Non-Goals

- **为何存逐页纯文本 ZSTD Parquet 而非原 PDF**：`/data` 仅余 80 GB，无法容纳 200+ GB 原始 PDF；53.4× 压缩比使 16 年全量原文仅占 ~6–8 GB，且支持 DuckDB/Polars 秒级二次抽取。
- **为何只新增 `own_change_days` 而不加 `own_changed_60d`/`252d`**：避免魔数窗口列膨胀，单个连续字段配合 `lt`/`le`/`log1p` 即可完整表达。
- **为何不将 `evidence_excerpt` / `cninfo_url` / `confidence` 放进运行时表**：审计溯源留离线 `evidence_audit.parquet`，运行时表保持 `< 300 KB` 极简热负载。
- **Non-Goals**：
  - 不对 `< 1%` 扫描版老 PDF 集成重型本地 OCR 引擎（保留原 PDF + 进入 `review_queue.csv`）。
  - 不新增 `cs_own_neutralize` 算子（仅 2 个主导桶，收益远不如行业中性化）。
  - 不将 6–8 GB 语料同步至生产机 `qsuite-prod`（生产机仅需 `~300 KB` 的 `baseline.parquet` 与每日 Tushare 增量）。

---

## 6. 防退化门禁

1. **编译期强类型**：`OwnershipType` 为 `qsuite-core` 闭集枚举；`qworker` 继续保持零 SQLite / 零出网 / 零 PDF 依赖（`check-invariants.py`）。
2. **因子哈希稳定性**：`metadata_tests` 断言既有 `BuiltinField` 的 `code()` 严格不变，新增 5 字段紧随 `IdPathEfficiency`。
3. **回归测试覆盖**：固化格力电器迟到年报反覆写反例、`--until` 截断重放、Tushare 空白快照防抖、未知枚举硬失败，以及跨语言 Python→Rust Parquet schema 兼容性测试。
