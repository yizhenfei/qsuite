# QSuite 多宽基指数扩展与基准联动开发计划（`more_index`）

本计划在独立分支 `feat/more-index` 上推进，将 QSuite 的宽基指数覆盖范围从单一 `000300.SH`（沪深300）扩展至 **7 只核心宽基指数**，并打通因子评测与回测基准的自动联动与显式覆盖能力。每个节点生产代码变更严格控制在 500 行以内（不含注释与测试代码）。

## 目标宽基指数清单

| 指数代码 | 名称 | 发布日期 | 日线三源 | Point-in-Time 历史成分源 |
| --- | --- | --- | --- | --- |
| `000300.SH` | 沪深300 | `2005-04-08` | 中证（5年分段）+ 搜狐 + 腾讯 | BaoStock + 中证 `cons.xls` + 新浪（既有） |
| `000016.SH` | 上证50 | `2004-01-02` | 中证（5年分段）+ 搜狐 + 腾讯 | BaoStock `query_sz50_stocks` + 中证 `cons.xls` + 新浪 |
| `000905.SH` | 中证500 | `2007-01-15` | 中证（5年分段）+ 搜狐 + 腾讯 | BaoStock `query_zz500_stocks` + 中证 `cons.xls` + 新浪 |
| `399006.SZ` | 创业板指 | `2010-06-01` | 东财 `push2his` + 搜狐 + 腾讯 | 国证官网当期 `.xls` + 历史调样 `.xlsx` |
| `000510.SH` | 中证A500 | `2024-09-23` | 中证（5年分段）+ 搜狐 + 腾讯 | 中证 `cons.xls` + 官方历次调样记录 |
| `000688.SH` | 科创50 | `2020-07-23` | 中证（5年分段）+ 搜狐 + 腾讯 | 中证 `cons.xls` + 官方历次调样记录 |
| `000852.SH` | 中证1000 | `2014-10-17` | 中证（5年分段）+ 搜狐 + 腾讯 | 中证 `cons.xls` + 官方历次调样记录 |

---

## N1：宽基指数注册表、全 7 只指数日线三源与基准联动

### [ ] N1.1：宽基指数注册表与全 7 只指数日线三源采集（`qsuite-ingest`、`bins/qdata`）

- **目标**：建立统一的宽基指数注册表，将全部 7 只核心宽基注册进 `SecurityInfo`，并打通全部 7 只指数的三源 `IndexDailyBar` 采集与离线构建。
- **范围**：
  - `crates/qsuite-ingest/src/index/registry.rs`（及 `index/mod.rs`、`lib.rs`）：
    - 定义 `BroadIndexSpec { id, name, list_date, daily_source: IndexDailySource, constituent_source: IndexConstituentSource }` 与 `BROAD_INDICES`（7 只指数单一事实来源）。
  - `crates/qsuite-ingest/src/security/build.rs`：
    - 将全部 `BROAD_INDICES` 写入 `SecurityInfo`（取代单一 `CSI300_INDEX_ID` 硬编码，同时保留 `CSI300_INDEX_ID` 常量兼容）。
  - `crates/qsuite-ingest/src/index/mod.rs`、`parsers.rs`、`daily_bar.rs`：
    - 中证 `index-perf` 改为按 5 年窗口分段缓存（`csindex/{start_year}_{end_year}.json`）并合并去重，消除长历史单次请求超时；
    - 新增深市/创业板指东财主源（`push2his.eastmoney.com`，`secid=0.399006`）解析与按年/全量缓存，叠加搜狐与腾讯构成三源交叉校验；
    - 保持多指数 `IndexDailyBar` 合并按 `(index_id, trade_date)` 严格升序排列并通过 `qsuite-store` 校验。
  - `bins/qdata/src/runner.rs`：
    - `index` 数据集分组循环抓取并构建全部 7 只指数的 `IndexDailyBar`（历史成分在 N2 节点中逐类补齐，当前保留既有 `000300.SH` 成分构建不回归）。
- **验收**：离线单元测试覆盖 7 只指数注册表、中证 5 年分段抓取与合并、东财 `399006.SZ` 解析与三源仲裁、多指数 `IndexDailyBar` 排序与 `DataStore` 校验；全 Workspace 通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings` 与 `cargo test`。

### [ ] N1.2：评测基准联动、显式 `--benchmark` 与 `factor_evals` 幂等列迁移（`qsuite-eval`、`qsuite-factor-store`、`bins/qfactor`）

- **目标**：完善多宽基下的基准自动联动与显式覆盖，确保不同基准评测结果在指纹与 SQLite 存储中严格隔离。
- **范围**：
  - `crates/qsuite-eval/src/config.rs`、`lib.rs`、`universe.rs`：
    - 在 `EvalConfig` 中增加 `benchmark: Option<SecurityId>` 与 `resolved_benchmark() -> SecurityId`（`--universe <index>` 默认跟随该指数，`all-stock` / `all-etf` 默认 `000300.SH`，显式 `--benchmark` 优先并校验为有效 `Index`）；
    - 在 `EvalSummaryConfig` 与 `eval_config_hash` 指纹计算中纳入 `benchmark: String`（向后兼容旧 JSON 反序列化默认 `000300.SH`）；
    - 当 `eval_start` 早于目标指数发布日导致无成分股或基准全缺时，返回明确可读的 `EvalError::DataError`。
  - `crates/qsuite-factor-store/src/store.rs`、`types.rs`：
    - 为 `factor_evals` 增加 `benchmark TEXT NOT NULL DEFAULT '000300.SH'` 列；采用幂等列检查迁移（检查 `PRAGMA table_info(factor_evals)`，缺失则 `ALTER TABLE` 补齐），确保与并行演进的 `v7` Schema v2 无冲突兼容；
    - 读写 `FactorEvalRecord` 与查询详情时透出 `benchmark`。
  - `bins/qfactor/src/lib.rs`、`report.rs`：
    - `qfactor eval` 新增 `--benchmark <INDEX_ID>` 选项，终端报告与 `qfactor show` 展示实际生效基准。
- **验收**：离线单元测试覆盖默认基准联动（`000905.SH` → `000905.SH`、`all-stock` → `000300.SH`）、显式 `--benchmark` 覆盖与不同基准 `eval_config_hash` 区分、旧库幂等迁移与早于发布日错误提示；全 Workspace 通过格式、Clippy 与测试校验。

---

## N2：多宽基 Point-in-Time 历史成分采集

### [ ] N2.1：上证50（`000016.SH`）与中证500（`000905.SH`）三源历史成分（`qsuite-ingest`、`bins/qdata`）

- **目标**：复刻沪深300三源 Point-in-Time 精度，补齐 `000016.SH` 与 `000905.SH` 的历史成分区间。
- **范围**：
  - `crates/qsuite-ingest/src/index/baostock.rs`：
    - 泛化 `BaoStockTransport`：新增 `BaoStockIndexKind::{Hs300, Sz50, Zz500}` 及统一方法 `query_index_stocks(kind, date)`（消息码分别为 `"61"` / `"59"` / `"63"`，接口分别为 `query_hs300_stocks` / `query_sz50_stocks` / `query_zz500_stocks`）；
    - 泛化二分变点探测与按年缓存函数，按 `index_id` 独立落盘。
  - `crates/qsuite-ingest/src/index/constituent.rs`、`constituent_sources.rs`、`bins/qdata/src/runner.rs`：
    - 为 `000016.SH` 与 `000905.SH` 接入 BaoStock + 中证 `{code}cons.xls` + 新浪 `vII_HistoryComponent.php` 采集与合并构建；
    - 保留 `000300.SH` 既有早期公告回推与补丁逻辑，确保零回归。
- **验收**：离线单元测试覆盖 `query_sz50_stocks` / `query_zz500_stocks` 协议编码解析、多指数合并输出 `(index_id, security_id, in_date)` 严格排序及 `DataStore` 校验；全 Workspace 通过格式、Clippy 与测试校验。

### [ ] N2.2：创业板指（`399006.SZ`）国证官方当期与历史调样还原（`qsuite-ingest`、`bins/qdata`）

- **目标**：基于国证官网官方当期成分（`.xls`）与全量历史调样表（`.xlsx`），无前视偏差地还原 `399006.SZ` 自 `2010-06-01` 至今的 Point-in-Time 成分区间。
- **范围**：
  - `crates/qsuite-ingest/src/index/cnindex.rs`（及 `index/mod.rs`、`bins/qdata/src/runner.rs`）：
    - 抓取并缓存 `sample-detail/download?indexcode=399006`（当期 `.xls`）与 `sample-detail/download-history?indexcode=399006`（历史调样 `.xlsx`）；
    - 使用 `calamine` 解析两张表，基于当期成分逆向回放历次调入/调出事件（校验样本数与边界日期），生成左闭右开 `IndexConstituent` 区间并纳入 `qdata` 索引构建管道。
- **验收**：离线单元测试使用脱敏的真实国证 `.xls`/`.xlsx` 结构夹具验证逆向回放与多次进出同一标的区间拼接；全 Workspace 通过格式、Clippy 与测试校验。

### [ ] N2.3：中证A500（`000510.SH`）、科创50（`000688.SH`）与中证1000（`000852.SH`）历史成分还原（`qsuite-ingest`、`bins/qdata`）

- **目标**：打通中证官网官方历次调样公告/历史调样数据源，结合当期 `{code}cons.xls` 还原 `000510.SH`、`000688.SH`、`000852.SH` 的 Point-in-Time 成分区间。
- **范围**：
  - 执行前置数据源探针确认中证官网调样公告检索接口或公开历史调样源；
  - 在 `crates/qsuite-ingest/src/index/` 实现三只指数的历史调样解析与逆向回放构建，并接入 `bins/qdata/src/runner.rs`；
  - 所有 7 只宽基指数纳入 `qdata` 端到端集成测试。
- **验收**：离线单测与集成测试覆盖 7 只宽基完整构建与 `qdata verify` 跨表不变量校验；全 Workspace 通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings` 与 `cargo test`。
