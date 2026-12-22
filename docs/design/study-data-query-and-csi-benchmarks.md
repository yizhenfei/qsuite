# Study 防火墙只读历史数据查询与中证全收益/红利低波基准指数

## 1. 背景与目标

1. **基准指数缺失**：研究需要 7 只中证（`.CSI`）指数进行 20 年长历史含息收益评估与红利低波对比：`H00300.CSI`、`H00905.CSI`、`H00852.CSI`、`H00922.CSI`、`000922.CSI`（价格）、`H20269.CSI`（全收益）、`H30269.CSI`（价格）。此前 `Exchange` 仅支持 `SSE / SZSE / CFFEX`，`SecurityId` 仅允许 6 位纯数字。
2. **只读数据出口缺失**：服务端存有 1990 至今完整行情，但 CLI 无受 Study 防火墙约束的只读导出入口，导致长历史假设检验被迫绕出平台抓取不稳定外部接口。

## 2. 既有设计对齐与核心差异

- **复用既有抽象**：
  - `qsuite-core::index_registry::BROAD_INDICES`、`index_daily_bar` / `index_info` 表及 `/api/mining/benchmarks` 链路。
  - Study 鉴权（`research` / `admin`）、`--study` 全局配置、Parquet/CSV 格式推断与防覆盖原子落盘、`qworker` → CAS 分块传输与 24h TTL GC（对齐 [factor-score-export.md](factor-score-export.md)）。
- **核心差异**：
  - `factor export-scores` 强制起止日落在单个已解锁 Segment 内，越界即拒绝。
  - `qsuite data` 允许 `--start` 向左突破 Segment 1 起点（如回溯至 `2005-01-04`），但**右边界由服务端强制硬截断在当前已解锁 Segment 的 `end_date`**；仅当截断后 `start_date > effective_end` 或无交易日时返回 `422` 拒绝。

## 3. 中证（`.CSI`）基准指数补齐

### 3.1 标识符扩展（零布局膨胀、零 SDK ABI 变动）
- `Exchange` 新增 `Csi => "CSI"`（`market_suffix() = "CSI"`，`from_market_suffix("CSI") = Some(Exchange::Csi)`）。
- `SecurityId` 维持 `[u8; 6] + Exchange`（7 字节 `Copy`）：
  - `Exchange::Sse | Exchange::Szse`：维持严格 6 位 ASCII 数字。
  - `Exchange::Csi`：接受 6 位数字或大写 `'H'` + 5 位数字（如 `H00300.CSI`、`000922.CSI`）。
  - `Exchange::Cffex`：继续拒收。
- `qsuite-backtest::symbol()` 改为按 `market_suffix().len()` 动态复制至 `Symbol.bytes[..24]`，避免 `"CSI"`（3 字节）越界 panic。
- `SecurityInfoView` 不对指数暴露，故 `qsuite-strategy-sdk` 的 `ABI_VERSION` 保持 `5`。

### 3.2 指数清单与数据源（`CsIndexOnly`）
实测中证官网 `www.csindex.com.cn/csindex-home/perf/index-perf` 免费提供全部 7 只指数自基日起的连续历史，无需 Tushare Token。新增 `IndexDailySource::CsIndexOnly`（单源 5 年分片直取，跳过搜狐/腾讯）与 `IndexConstituentSource::None`（`index_info.constituent_source = "none"`，`constituent_start = None`，自动进入 `benchmarks` 而不进入 `universes`）。

| 代码 | 元数据 `display_name` | 口径 | `list_date` | `daily_source` | `constituent_source` |
| --- | --- | --- | --- | --- | --- |
| `H00300.CSI` | 沪深300（全收益） | 全收益（close-only） | `2005-01-04` | `CsIndexOnly` | `None` |
| `H00905.CSI` | 中证500（全收益） | 全收益（close-only） | `2005-01-04` | `CsIndexOnly` | `None` |
| `H00852.CSI` | 中证1000（全收益） | 全收益（close-only） | `2005-01-04` | `CsIndexOnly` | `None` |
| `H00922.CSI` | 中证红利（全收益） | 全收益（close-only） | `2005-01-04` | `CsIndexOnly` | `None` |
| `000922.CSI` | 中证红利（价格） | 价格（完整 OHLC） | `2005-01-04` | `CsIndexOnly` | `None` |
| `H20269.CSI` | 中证红利低波（全收益） | 全收益（close-only） | `2006-01-04` | `CsIndexOnly` | `None` |
| `H30269.CSI` | 中证红利低波（价格） | 价格（完整 OHLC） | `2006-01-04` | `CsIndexOnly` | `None` |

**Design Rationale**：5 只全收益指数官网返回 `open/high/low = null`。为保持 `index_daily_bar` Parquet Schema 零破坏，新增 `parse_csindex_daily_bars_allow_close_only`：缺失 `open/high/low`（或 `<= 0`）时以 `close` 填充并夹紧 `low <= open,close <= high`；缺失 `tradingVol` 填 `0`，缺失 `tradingValue` 填 `0`；利用 `CSINDEX_PRE_LAUNCH_DAYS` 抓到的基日收盘作为首日 `pre_close`。

## 4. Study 防火墙只读数据查询（`qsuite data`）

### 4.1 边界与权限
- 仅支持 `cn_a` Study（`crypto` Study 返回 `422`）。
- 权限：允许 `research` 与 `admin`，拒绝 `readonly`（`403`）。
- `unlocked_end_date = min(current_segment.end_date.unwrap_or(calendar.last()), calendar.last())`。
- `effective_end = min(requested_end.unwrap_or(unlocked_end_date), unlocked_end_date)`。
- `truncated_by_firewall = requested_end.is_some_and(|e| e > unlocked_end_date)`。
- 若 `requested_start > effective_end` 或区间内无交易日，直接返回 `422`。

### 4.2 控制面与算力面分工
- `qsuite data index`（同步）：`GET /api/studies/{target}/data/index?symbols=...&start=...&end=...&format=parquet|csv`，直接读取轻量 `index_daily_bar`（1..=50 个已知指数代码），通过响应头返回 `X-Study-Id`、`X-Effective-End-Date`、`X-Unlocked-End-Date`、`X-Truncated-By-Firewall`、`X-Row-Count`、`X-Day-Count`、`X-File-Sha256`、`X-Format`。
- `qsuite data market-stats`（异步下沉 `qworker`）：
  - `POST /api/studies/{target}/data/market-stats`（按 `(market_manifest, start_date, effective_end, format)` 命中未过期 CAS 缓存时直接返回 `200 OK`，未命中时提交 `TaskKind::FactorEval` 子类型 `market_stats` 返回 `202 Accepted`）。
  - `GET /api/studies/{target}/data/market-stats/{job_id}`、`POST .../cancel`、`GET .../chunks/{part}`（过期返回 `410 Gone`）。
  - `qworker` 校验 `market_manifest` SHA-256，按年流式读取 `[prewarm_date..=effective_end]`（向左预热最多 90 个交易日，严禁读取 `> effective_end` 的年份分区），每只股票仅维护 60 日 `adj_close` 与 20 日 `ret` 环形队列。
  - **Design Rationale**：复用 `factor_eval_tasks`（`factor_id = NULL`, `target_kind = 'expr'`, `request_json.kind = 'market_stats'`）与 24h TTL CAS 分块，实现零 SQLite Schema 迁移并完整接入 `tasks` 投影与 GC。

### 4.3 输出 Schema
- **`index`**（10 列，按 `(index_id, trade_date)` 升序）：`index_id (Utf8)`, `trade_date (Date32)`, `pre_close / open / high / low / close / pct_chg (Float64)`, `volume (Int64)`, `amount (Float64)`。
- **`market-stats`**（11 列，仅含 `SecurityType::Stock` 且 `trade_status == Trading` 的股票，滚动窗口仅计入真实交易日）：
  - `trade_date (Date32)`, `active_count (UInt32)`, `ew_ret (Float64)`, `median_ret (Float64)`, `limit_up_count (UInt32)`, `limit_down_count (UInt32)`, `total_amount (Float64)`, `ret_std (Float64?, ddof=1)`, `pct_above_ma20 (Float64?)`, `pct_above_ma60 (Float64?)`, `median_vol_20d (Float64?, ddof=1 × sqrt(252) 年化)`。

## 5. 协议与版本影响
- `PROTOCOL_VERSION`：`36 → 37`（新增 `ComputeRequest::ComputeMarketStats` / `ComputeResponse::MarketStatsComputed`，载荷经 `#[serde(skip)]` + 帧尾二进制附件传输）。
- `ABI_VERSION`：保持 `5`。
- SQLite Schema：零迁移。
