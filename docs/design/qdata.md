# 历史数据工具 `qdata` 设计

本文档定义 QSuite 历史数据工具 `qdata` 的职责边界、Cargo workspace 模块划分、命令行交互语义、`<data_root>/raw/` 原始数据层、多源表决机制及 8 张业务表的数据源与清洗规范。落盘业务模型与 Parquet 物理格式遵循[回测历史数据结构设计](backtest-data.md)。

## 设计状态与变更约定

本文档记录 `qdata` 当前确定的工程与数据源方案。后续在各数据源接入、反爬限流适配或清洗规则验证过程中，若发现接口选型、表决策略或 CLI 交互需要调整，应先提出修改建议与原因，**经用户确认后再修改文档与代码**。

## 1. 定位与范围边界

`qdata` 负责将外部免费、免 Token 的公开金融数据源转化为满足严格不变量的本地回测 Parquet 数据集，统一打包下载、清洗、校验与状态查看工作：

- **市场与品种范围**：
  - **交易日历**：自上交所正式开市日 **`1990-12-19`** 起至目标截止交易日。
  - **可交易证券**：上交所、深交所主板、创业板、科创板 A 股（含已退市股票）与场内 ETF（含已清盘/终止上市基金），不含北交所。
  - **沪深宽基指数**：首版（`v1`）纳入 **`000300.SH`（沪深300）** 的指数日线与历史成分股变动；数据结构与管道按指数列表参数化设计，便于后续扩展更多宽基指数。（上证综指 `000001.SH` 的原始日线仅作为交易日历交叉核验信源保存在 `raw/` 中，不写入指数业务表。）
- **网络采集与离线构建彻底分离**：
  - `fetch` 阶段唯一允许发起外部网络请求，只负责将原始响应字节与抓取元数据持久化到 `<data_root>/raw/`。
  - `build` 与 `verify` 阶段为 **100% 纯离线确定性计算**，仅读取本地文件，保证清洗规则或制度边界调整时无需重复请求外部公开接口即可全量重算。

## 2. Workspace 架构与 Crate 划分

按职责拆分为 3 个库 crate 与 1 个可执行程序 crate，确保未来回测与交易程序复用领域模型和 Parquet 读取能力时不引入网络抓取依赖：

| Crate 路径 | 类型 | 核心职责 |
| --- | --- | --- |
| `crates/qsuite-core` | Library | 共享领域实体、受控枚举、`TradeDate` / `SecurityId` 值类型，以及基于 `i64` 存储、`i128` 中间精度的十进制精确算术与 `ROUND_HALF_UP` 定点舍入（严禁 `f32` / `f64`）。 |
| `crates/qsuite-store` | Library | `<data_root>` 目录协议、`manifest.json` 读写、Parquet `DECIMAL(18, S)` / `DATE32` 编解码、单表及跨表数据不变量校验器、同盘临时文件刷盘与 `rename` 原子发布。 |
| `crates/qsuite-ingest` | Library | HTTP 限速重试客户端、`<data_root>/raw/` 原始层存取、多源表决引擎、各公开数据源解析器、数据清洗与交易规则计算管线（停牌补齐、复权因子递推、涨跌停价计算）及审计日志输出。 |
| `bins/qdata` | Binary | 基于 `clap` 的 CLI 参数与环境变量解析、运行参数校验及子命令流程编排。 |

## 3. CLI 交互与时间上界规则

### 3.1 全局参数与配置方式

零配置文件起步，所有运行参数通过 CLI 选项或环境变量传递：

- `--data-root <PATH>`（环境变量 `QSUITE_DATA_ROOT`，默认 `./data`）：指定本地数据根目录。
- `--patch-dir <PATH>`（可选，`build` 与 `sync` 支持；省略时默认加载仓库内置 `data/patches/` 修正补丁集）：指定 `market` 主源修正补丁集目录。

### 3.2 同步截止日期（`cutoff_date`）判定规则

由于东方财富、腾讯等公开日 K 接口在交易时段会直接返回当日尚未收盘的动态 K 线，为防止未收盘数据污染日历与历史行情，严格执行以下截止日期规则（以北京时间 `Asia/Shanghai` 为准）：

1. **默认截止至昨日**：未指定特殊参数时，`cutoff_date` 固定为运行时刻的**前一个自然日**（`today - 1 day`），任何等于或晚于 `today` 的源端记录在 `build` 时一律截断忽略。
2. **显式纳入当日（`--include-today`）**：仅当用户显式传入 `--include-today` 时，检查当前北京时间是否已满 **`15:30`**（收盘归档安全窗口）；若早于 `15:30` 直接报错退出，已满则将 `cutoff_date` 设为 `today`。
3. **指定历史截止日（`--until <YYYY-MM-DD>`）**：显式锁定历史截止日期（不得晚于上述允许的最大日期），用于回归测试与可复现快照构建。

### 3.3 子命令定义

| 子命令 | 联网 | 说明与常用选项 |
| --- | --- | --- |
| `qdata fetch` | 是 | 拉取外部公开源数据并写入 `<data_root>/raw/`。支持 `--only <dataset>`、`--include-today`、`--until <DATE>`、`--force`（忽略已冻结历史缓存强制重抓）。 |
| `qdata build` | 否 | 读取 `<data_root>/raw/`，执行多源表决、数据清洗（含停牌补齐、复权递推与涨跌停等交易规则字段计算）及不变量校验，通过不可变文件与单指针原子发布更新数据集。默认按旧快照边界增量更新，仅 `--only <dataset>` 允许在**不改变既有 `latest_trade_date`**（或尚无其他表时）局部重算单表；`--force` 强制全量重算所有年份分区。 |
| `qdata verify` | 否 | 离线加载 `<data_root>` 下已发布的 `manifest.json` 与对应 Parquet 文件，执行文件哈希、引用、价格边界及除权勾稽不变量检查。 |
| `qdata status` | 否 | 读取并打印 `manifest.json` 摘要（协议版本、最新交易日、各表行数与分区清单）及 `raw/` 缓存概况。 |
| `qdata gc` | 否 | 校验行情引用并按保留规则裁剪本仓历史清单。保留 Parquet 和遗留 staging。 |
| `qdata sync` | 是 | 按依赖顺序一键串联 `fetch -> build -> verify`，支持透传 `--only <dataset>`、`--include-today`、`--until <DATE>`、`--force`。 |

其中 `--only <dataset>` 用于限定本次操作的数据集分组（省略时按序执行全部 6 组）：

- `calendar`：交易日历（对应 `TradingCalendar`）
- `security`：证券基础档案（对应 `SecurityInfo`）
- `index`：宽基指数日线与历史成分股（对应 `IndexDailyBar`、`IndexConstituent`）
- `market`：可交易证券日线与除权事件（对应 `DailyBar`、`CorporateAction`）
- `industry`：证券申万行业分类（对应 `SecurityIndustry`）
- `share-capital`：证券股本变动历史（对应 `ShareCapital`）

另有显式选择的离线派生数据集 [`cne5`](cne5.md#1-风险模型预计算)。在股票行情、行业、股本、日频基础表和财报发布后，运行 `qdata build --only cne5`，再运行 `qdata verify --only cne5`。两张派生表在同一份清单中发布。`--force` 重算全部年份，`status` 显示配对状态。该数据集不参与默认抓取，显式传入 `fetch` 或 `sync` 会返回错误。

### 3.4 采集阶段（`fetch`）内部依赖与内存预归并衔接

虽然 `fetch` 只写 `raw/`、不读写落盘 Parquet，但后续数据集的抓取目标客观依赖前置数据集的列表信息：

1. **模块内两步抓取（`security`）**：先拉取沪深交易所与门户的全市场在市/终止上市列表落盘 `raw/security_info/`；再从列表响应中提取候选代码，补抓 ETF 细分资产类别/跟踪指数或个别早年退市证券缺失的概况字段。
2. **跨模块内存预归并驱动（`security -> market / industry`）**：`fetch` 严格按 `calendar -> security -> index -> market -> industry` 拓扑顺序推进。进入 `market` 或 `industry` 抓取前，`fetch` 直接调用 `security` 模块无副作用的纯内存解析与多源表决函数，从最新的 `raw/security_info/` 中即时算出全市场 `(security_id, list_date, delist_date)` 种子清单，据此：
   - 确定全市场需抓取的在市/退市 A 股与 ETF 集合（包括刚上市的新股，不依赖旧版 `security_info.parquet`，保证空库直接执行 `qdata fetch && qdata build` 一次跑通）；
   - 按每只证券的 `[list_date, delist_date)` 裁剪按年分段的请求年份范围，并对本地 `raw/` 已归档完整的退市证券直接跳过网络请求。
   - 若用户单独执行 `qdata fetch --only market` 或 `--only industry` 而本地尚无 `raw/security_info/`，则直接报错提示先执行 `qdata fetch --only security`。

## 4. 原始数据层（`raw/`）、审计日志（`logs/`）与原子发布

### 4.1 `<data_root>/raw/` 布局与缓存策略

原始响应与伴随元数据成对保存，元数据文件（`*.meta.json`）记录请求 URL、抓取时间戳（UTC）、HTTP 状态码与原始响应字节的 `SHA-256` 校验和：

```text
<data_root>/raw/
  calendar/
    sina_klc_td_sh.{txt,meta.json}
    sohu_000001_sh/{1990..2026}.{json,meta.json}
    tencent_000001_sh/{1990..2026}.{json,meta.json}
    szse_month/{YYYY-MM}.{json,meta.json}
  security_info/
    sse/{stock_active,stock_delisted,etf_active,etf_delisted}.{json,meta.json}
    szse/{stock_active,stock_delisted,etf_active,etf_delisted}.{json,meta.json}
    eastmoney/...
    sina/...
  index/
    000300.SH/{daily_bar,constituent}/...
  market/
    daily_bar/<source>/<security_id>/...
    corporate_action/<source>/<security_id>/...
    risk_history/<source>/<security_id>/...
  industry/
    swsresearch/...
    baostock/...
    eastmoney/...
  share_capital/
    eastmoney/{YYYY}/page_{N}.{json,meta.json}
    sina/{security_id}.{html,meta.json}
```

- **历史分段冻结**：按历史年份或月份切分的接口（如腾讯分年日线、深交所往年月度日历），只要所属自然年/月已早于当前日期且校验完整，日常增量 `fetch` 自动跳过，仅拉取当年或滚动全量文件，最大限度降低对外部公开源的请求频次。
- **断点续抓与温和限流**：全市场数千只证券拉取时按单源独立令牌桶限速，单只证券写盘采用临时文件原子落盘；中途中断后再次执行 `qdata fetch` 自动跳过已完成项。
- **并发维护**　普通写入、分页和离线维护共用活动响应父目录的 `.write.lock`。不同 `home_dir` 只要共用同一行情目录，也须遵守这把锁。升级或回退前，先停止所有不遵守该约定的旧写入和回收进程。不要在运行期间删除或替换锁文件。
- **封存代回收**　离线 `qdata gc --dry-run` 只计入本轮开始前已有归档、已封存满 30 天且不再活跃的响应代。原件和归档均须通过流式核验，执行时仅删除归属明确的载荷及其配对元数据。新归档留到后续维护复核。在线维护和 `qsuited storage gc` 保留原件，若不再运行离线维护，原件会持续占用磁盘。
- **计数与重试**　目录忙或锁不可用时，`qdata gc` 输出警告，跳过该目录的剩余操作，继续处理其他目录。预览和执行都不把跳过的配对计入 `raw_deleted`。`raw_uneligible_bytes` 按压缩前实际扫描到的封存目录直属常规文件大小，扣除本轮可回收配对的大小。未扫描的忙目录会使这一数值低于实际留存量。待写入结束后重跑预览和维护。详见[原始响应与日志](research-contracts-and-market-gc.md#原始响应与日志)。

### 4.2 `<data_root>/logs/` 审计日志

每次运行 `fetch`、`build` 或 `verify` 均在 `logs/` 下生成独立 JSON Lines 审计文件（如 `20261205T010000Z_build.jsonl`），结构化记录：

- 运行参数、`cutoff_date` 与耗时统计；
- `2:1` 多数表决消歧记录（标明主键、多数派取值、偏离源及其原始值）；
- 长尾历史数据的单源兜底记录（标明主键、兜底源与原因）；
- 历史特殊制度日（如股改复牌、早年深市收市均价涨跌停微调）核实留痕；
- 校验失败或表决失败的阻断错误详情。

### 4.3 `manifest.json` 与不可变原子发布协议

同一份 `manifest.json` 下的所有已发布表严格对齐到同一个全局水位线 **`latest_trade_date`**（不允许跨表日期撕裂），因此表级与分区级不再保存冗余日期字段，只保留纯完整性元数据：

```json
{
  "schema_version": 1,
  "generated_at": "2026-12-05T03:30:00Z",
  "calendar_start_date": "1990-12-19",
  "latest_trade_date": "2026-12-04",
  "tables": {
    "trading_calendar": {
      "path": "data/trading_calendar.a3f19c04e8b2104d.parquet",
      "row_count": 8762,
      "byte_size": 24180,
      "sha256": "a3f19c04e8b2104d..."
    },
    "daily_bar": {
      "row_count": 18420310,
      "partitions": [
        {
          "year": 1990,
          "path": "data/daily_bar/1990.8e026f11c3a40912.parquet",
          "row_count": 72,
          "byte_size": 4120,
          "sha256": "8e026f11c3a40912..."
        }
      ]
    }
  }
}
```

- **字段约束**：
  - `schema_version`：底层数据集与清单协议主版本号（初始为 `1`，格式不兼容变更时递增；读取时版本不匹配立即报错拒绝）。
  - `generated_at`：本次发布的 UTC 时间戳（RFC 3339 秒级）。
  - `calendar_start_date`：固定 `"1990-12-19"`。
  - `latest_trade_date`：全库统一的最新已收盘交易日（`"YYYY-MM-DD"`）。
  - `tables`：固定包含 8 张业务表槽位（`trading_calendar`、`security_info`、`security_industry`、`share_capital`、`corporate_action`、`index_daily_bar`、`index_constituent` 与按年分区的 `daily_bar`）；尚未构建的表省略/为 `null`。单表记录 `{ path, row_count, byte_size, sha256 }`，`daily_bar` 记录总行数与按 `year` 升序排列的分区清单。
- **Route B 单指针原子发布与并发控制**：
  1. **单写者排他锁**：`build` 与 `gc` 启动前须对 `<data_root>/.lock` 获取非阻塞排他文件锁，防止多写者并发踩踏。
  2. **不可变文件与单次原子切换**：`build` 将待发布 Parquet 写入同盘 `<data_root>/.staging/<run_id>/`，`sync_all()` 并计算 `byte_size` 与 `sha256`；结合既有冻结文件通过全部不变量校验后，移入 `data/<stem>.<sha256_16>.parquet`（或 `data/daily_bar/<year>.<sha256_16>.parquet`）并刷盘父目录——**永不覆盖既有文件**。随后将新清单写入 `manifest.json.tmp` 并 `sync_all()`，执行**单次原子 `rename` 替换 `<data_root>/manifest.json`** 完成提交，再清理 `.staging/<run_id>/`。
  3. **无锁只读与跨年冻结**：读端（`verify`、`status` 与回测引擎）先读 `manifest.json` 再打开其中引用的不可变文件，全程无锁且绝不读到新旧混杂快照。默认增量 `build` 根据旧 `manifest.json` 的 `latest_trade_date.year()` 判断冻结边界：`year < prev_year` 且哈希一致的历史分区直接复用原路径，`prev_year..=target_year` 分区重新生成（确保跨年首日同步自动补齐上年尾部交易日）。
  4. **历史清单回收**　`qdata gc` 持本仓写锁校验当前清单及受保护的历史，只裁剪可确认归属的归档。其他仓可复用已有分片，过龄 Parquet 和遗留 `.staging/` 仍占用磁盘。详见[跨仓归属与空间](research-contracts-and-market-gc.md#跨仓归属与空间)。

## 5. 多源表决规则与各表数据源设计

### 5.1 表决与主源补丁准则

针对不同业务实体的源端独立性与数据特征，采用两类清洗策略：

1. **多源表决（适用于 `calendar`、`security`、`index`、`industry`）**：
   - **常规三源多数表决（`2/3 Quorum`）**：标准路径下接入 **3 个独立公开源**，至少 2 个来源取值一致即采信该多数值，第 3 源偏离或缺失写入审计日志；3 源两两不同且无法通过制度公式证伪时报错阻断。
   - **双源一致校验（`2/2 Consensus`）**：某历史区间仅 2 个公开源覆盖时，两源一致直接放行；冲突时优先用跨字段物理约束裁决，仍无法自动裁决则阻断待查。
   - **长尾单源兜底（`1/1 Fallback`）**：早年退市老股、早期指数调样等客观不足多源覆盖的长尾记录，回退至高可信单源并通过物理不变量校验后放行，强制逐条写入 `logs/` 审计日志。
2. **单主源基线 + 确定性修正补丁集 + 强不变量校验门禁（适用于 `market`：`DailyBar` 与 `CorporateAction`）**：
   - 因免费门户日线与除权表普遍存在同源互抄、量纲舍入与小数截断差异，机械 `2/3` 投票既防不住同源错误，又引入大量伪冲突与冗余抓取。
   - `market` 改为以 **BaoStock 未复权日线**为唯一主源基线，以**东方财富除权/配股与 ETF 拆分表**做跨表参考价双向勾稽校验；对校验暴露的主源脏数据、日期错位或历史特殊制度日，经人工/多源核实后固化到受版本控制的修正补丁集 `data/patches/`（`daily_bar.toml`、`corporate_action.toml`、`regime.toml`，每条必填 `reason`）。
   - `build` 阶段加载主源后，**先在内存中应用确定性补丁，再执行零模糊妥协的领域不变量校验**；任何未被补丁显式覆盖的新异常一律报错阻断。

### 5.2 各业务表数据源与清洗细则

#### 1. `TradingCalendar`（交易日历）

- **主表决三源（全量覆盖 `1990-12-19` 至 `cutoff_date`）**：
  1. **新浪财经**：`klc_td_sh.txt` 全量 A 股历史交易日序列（Rust 原生实现其位压缩字符串解码）。
  2. **搜狐证券**：上证综指（`code=zs_000001`）自 `1990` 年起按自然年分段拉取的历史日线交易日期集合。
  3. **腾讯证券**：上证综指（`sh000001`）自 `1990` 年起按自然年分段拉取的日 K 线交易日期集合。
- **官方辅助核验源**：**深交所官网月度日历接口**（`szse.cn/api/report/exchange/onepersistenthour/monthList`），用于对近年（如 2005 年起）月度开休市安排做权威交叉抽检。
- **表决规则**：对 `[1990-12-19, cutoff_date]` 区间内每一自然日执行严格的 **3 源 2 一致（`2/3 Quorum`）** 表决；任何单源多日或少日均在审计日志留痕，有效源不足 2 个时拒绝构建。

#### 2. `SecurityInfo`（证券基础档案）

- **数据源组合**：
  1. **上交所官网**（`query.sse.com.cn`）：`COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L`（主板/科创板在市与终止上市 A 股列表）及 `FUND_LIST`（`fundType=00` 场内 ETF 列表）。
  2. **深交所官网**（`szse.cn/api/report/ShowReport?SHOWTYPE=xlsx`）：单次全量导出 `1110 tab1`（在市 A 股）、`1793_ssgs tab2`（终止上市 A 股）、`1105 tab1`（在市 ETF）与 `1105 tab2`（20% 涨跌幅限制基金），共 4 次请求并设置 `1000ms` 限流。
  3. **东方财富 & 新浪财经**：东财数据中心 `RPT_F10_BASIC_ORGINFO`（A 股全市场基础档案与上市日期）及天天基金 `fundcode_search.js`（含历史/清盘 ETF 目录）；新浪财经个股概况页 `vCI_CorpInfo` 改为按需补抓（仅当交易所与东财 `list_date` 冲突、任一源缺失或退市股需核验 `delist_date` 时抓取，主同步链路不再拉取不含上市日期的 `Market_Center.getHQNodeData` 列表）及按需补抓的 `CaihuiFundInfoService.getFundInfo`（提取 `fxsytz` 首句与 `tzfw` 显式跨境/商品关键词，识别分类不明 ETF 的 `T+0` 属性与双创 20% 涨跌幅属性）。
  4. **历史已清盘/终止上市场内 ETF 扩源**（BaoStock `query_stock_basic` + 搜狐/腾讯历史日线）：由于天天基金 `fundcode_search.js` 仅保留当前存续基金，额外接入 **BaoStock** `query_stock_basic`（`type = 5` 全量在市与已退市 ETF 名录及 `ipoDate`/`outDate`），并对沪深在市列表缺失的清盘 ETF 候选结合搜狐 `hisHq` / 腾讯 `fqkline` 历史行情首尾交易日交叉核验 `(list_date, delist_date = last_trade.next_day())`；从未成交的无效候选记录 `SpecialRuleApplied` 后跳过。
  5. **换码承继证券 Point-in-Time 切分**：针对同一存续主体重组/借壳后变更证券代码的 `1:1` 换码对（如 `600849.SH -> 601607.SH`、`601313.SH -> 601360.SH`、`000022.SZ -> 001872.SZ`、`000043.SZ -> 001914.SZ`、`300114.SZ -> 302132.SZ`），通过受版本控制的生命周期补丁按真实挂牌期切分：老代码设置 `delist_date = 换码生效日`，新代码设置 `list_date = 换码生效日` 并标记换码承继属性，消除横截面双代码克隆重叠与老代码尾部僵尸停牌行。
- **表决、缓存与清洗规则**：
  - 9 份交易所与东财列表在 `fetch` 阶段启用同日缓存复用（`RawCache::is_fresh_on`：北京时间抓取日期 `>= cutoff_date` 且通过 SHA-256 校验，除非指定 `--force`），同时按数据集（`list`）与分页（`list_page`）实时向标准输出汇报进度。
  - 证券池取沪深交易所官方在市与终止上市名录并集，并与门户退市板块及清盘 ETF 目录交叉核对；内置常量注册 `000300.SH` 沪深 300 指数基础档案（`list_date = 2005-04-08`）。
  - `list_date` 与 `delist_date` 优先在交易所官方记录、东财、新浪间执行 `2/3` 表决；仅获两票且交易所官方记录与东财/新浪冲突时，以交易所官方记录仲裁并写入 `DiscrepancyResolved` 审计日志；早年退市股若门户缺失以交易所官方记录单源兜底，清盘 ETF 以搜狐历史行情推断日期单源兜底并记录 `SingleSourceFallback`。
  - `tick_size`、`min_order_qty`、`order_qty_step`、`settlement_cycle`、`fee_type` 根据 `security_type`、`board` 与核实后的 ETF 资产类别确定性生成。

#### 3. `IndexDailyBar` 与 `IndexConstituent`（`000300.SH` 沪深300）

- **`IndexDailyBar` 三源**：**中证指数官网**（`csindex.com.cn` `index-perf` 权威全量接口）、**搜狐证券**（`zs_000300` 按年历史日线）与**腾讯证券**（`sh000300` 按年历史日线）。
  - 表决前先过滤物理非法候选（非正价格、负成交量如早年 32 位整型溢出值、负成交额），有效源仅剩 1 个时走 `AllowSingleFallback` 并记录 `SingleSourceFallback`。
  - OHLC 执行 `2/3` 多数表决；若无精确多数但中证与至少另一源同落在 `0.02` 点舍入误差内（2/3 近似多数），以中证官方为准并记 `DiscrepancyResolved` 审计日志。
  - `pre_close` 常规交易日取前一日已表决 `close(t-1)`，首发日（`2005-04-08`）回溯中证 `2005-04-07` 收盘价并交叉核验官方涨跌额。
  - `volume`（折算为股）执行 `2/3` 表决；若无精确多数但中证与至少另一源同落在相对中证 `0.1%`（最低 `1,000` 股）容差内，以中证为准并记审计日志。
  - `amount`（折算为元）以中证（亿元）校验搜狐（万元）：当搜狐收盘价与成交量均与已表决结果一致且成交额差值不超过 `0.01 亿元` 时优先采信高精度搜狐成交额；若搜狐当天行情停滞（收盘价或成交量偏离已表决结果）或差值在 `1%` 以内，以中证为准并记 `DiscrepancyResolved`，单源缺失时兜底记录 `SingleSourceFallback`。
- **`IndexConstituent` 数据源**：
  - **BaoStock**（`public-api.baostock.com:10030` 匿名 TCP `query_hs300_stocks`）：覆盖 `2006-01-02` 至 `cutoff_date` 每周一 300 只历史成分快照（按年采用“月首锚点 + 差异区间二分查找”抓取并冻结往年原始快照，去噪停牌期单周抖动，2010 年起单源长尾记录写 `SingleSourceFallback` 审计日志）。
  - **中证指数官网**（`oss-ch.csindex.com.cn` `000300cons.xls` 与 2005 年两次官方调样公告 `id=87` / `id=1593`）：用于最新交易日 300 只官方成分交叉核验与仲裁，以及结合 BaoStock `2006-01-02` 首期快照回推 `2005-04-08..=2006-01-03` 历史成分。
  - **新浪财经**（`vip.stock.finance.sina.com.cn` `vII_HistoryComponent.php`）：用于 `2005-04-08..=2009-12-31` 历史调出记录交叉核验并记录审计差异；弃用提前一周切换未生效名单且无历史接口的东方财富 `RPT_INDEX_COMPONENT`。
  - **退市、换股吸收合并与源端断更校准**：结合 `SecurityInfo`（`list_date` / `delist_date`）与 `TradingCalendar` 对齐生效日与失效日，将退市/换股吸收合并剔除成分的 `out_date` 校准至 `delist_date`（保留 `N - k` 过渡期或即时换股接替如 `000024.SZ -> 001979.SZ`，写 `SpecialRuleApplied` 审计日志）；针对 BaoStock 在 `2022-12-12..2023-03-19` 期间的半年度调样断更滞后、周中生效调样及早年换码前真实交易代码（如 2005–2008 年 `600849.SH`），依据中证官方调样公告与多源历史成分记录精确校准，确保全部成分股属于当时有效挂牌的 `SecurityInfo`（`Stock`）且满足左闭右开不重叠约束。

#### 4. `DailyBar` 与 `CorporateAction`（可交易证券日线与除权事件）

- **主源基线（精简冗余门户抓取）**：
  1. **日线主源 — BaoStock**（`public-api.baostock.com:10030` 匿名 TCP `query_history_k_data_plus`，`adjustflag=3`）：覆盖全市场 A 股（含 1990 年起老股与退市股）及场内 ETF 全历史不复权日 K（提供官方 `pre_close`、四价、精确股/份成交量、元级成交额、`trade_status` 与日度 `isST` 标志，保留 ETF `0.001` 元 3 位小数精度）。仅对 BaoStock 无记录的极少数清盘沪深 ETF 补充**上交所官方行情 `yunhq.sse.com.cn`** 或**腾讯/搜狐历史日线**兜底并记审计日志；不再全量抓取搜狐 `hisHq` 与新浪 `klc_kl.js`。
  2. **除权核验主源 — 东方财富（辅以缺漏标的新浪补齐）**：
     - **A 股分红送转与配股**：全市场带确定性排序参数（`sortColumns=SECURITY_CODE,EX_DIVIDEND_DATE`）批量分页拉取 `RPT_SHAREBONUS_DET` 与 `RPT_IPO_ALLOTMENT`；针对 `RPT_SHAREBONUS_DET` 未收录的已退市股、吸收合并换码旧代码及个别缺漏标的，按需补充新浪财经 `vISSUE_ShareBonus` 全历史分红配股页（及退市股 `PC_HSF10/BonusFinancing/PageAjax`），不再对全市场在市股无差别抓取多门户分红表。
     - **场内 ETF 分红与份额拆分/合并**：采集**东方财富基金 F10** `fundf10.eastmoney.com/fhsp_{code}.html`（精确限定本基金分红与拆分明细表，清盘 ETF 补充 `fund.eastmoney.com/pingzhongdata/{code}.js`）；针对场外基准日 `T` 登记而二级市场于下一交易日生效的拆分与场内货基/债基分红，按交易日历与盘面跳空对齐至实际除权生效日 `ex_date`。
- **历史风险状态（`risk_status`）还原**：
  - **`ST` / `*ST`**：直接采用 **BaoStock 日线 `isST` 序列**（以及日线补丁覆盖值），不再拉取东财/新浪静态曾用名表。
  - **`Delisting`（退市整理期）**：结合 `SecurityInfo.delist_date`、退市简称/曾用名退市整理标识（`退市XX` / `XX退`）与制度实施起点（`2012-07-01` 前无退市整理期制度），仅对真实进入退市整理期的退市股（严格排除换股吸收合并、换码注销、主动退市及连续 20 日面值低于 1 元直接摘牌的交易类退市股），按实际有成交交易日倒推法定上限（`2021-07-01` 前 30 个交易日、起 15 个交易日）；其余特例由 `regime.toml` 补丁精确指定起始日或标记无退市整理期。
- **确定性修正补丁集（`data/patches/`）**：
  - 仓库版本化维护三份结构化 TOML 补丁文件（每条记录必填非空 `reason` 说明核实依据，命中时逐条写入 `logs/` 审计日志）：
    1. `daily_bar.toml`：修正主源个别脏行字段、补齐缺行，或裁剪主源尾段异常区间；
    2. `corporate_action.toml`：剔除源端错记日期、未实施或破产重整不除权的名义转增记录；新增或覆盖源端遗漏的分红与配股（保留原始 `rights_ratio` 与 `rights_price`）；显式标注破产重整非对称除权（`action_kind = "Restructuring"`，仅填原公众股东实际无偿获配乘数，零获配填 `1.0`）与 2005–2009 全市场股权分置改革自然除权正股/派现对价（`action_kind = "ShareReform"`，纯派发权证或非流通股单向缩股等不增加流通股东正股份额的方案不伪造送股乘数）；
    3. `regime.toml`：显式登记换码承继证券 Point-in-Time 挂牌边界（及换码首日非 IPO 属性）、已核实的无涨跌幅限制交易日（2005–2009 股权分置改革复牌首日、暂停上市恢复上市首日、破产重整复牌首日、早期 PT 股交易日等）、未股改 `S` 股 `±5%` 涨跌停区间及退市整理期起止特例。
- **内存打补丁与严格不变量闭环**：
  1. 在 `[max(list_date, 1990-12-19), min(delist_date, cutoff_date + 1))` 内加载主源日线并应用 `daily_bar.toml` 补丁；主源因盘中临停将有真实成交（`volume > 0`、`amount > 0` 且量价自洽）的交易日标为停牌状态时，按实际成交还原为 `Trading` 并记审计日志；交易日历开市但无主源成交的日期生成 `Suspended` 记录，停牌日优先保留主源合法官方 `pre_close`（缺失时继承前收），令四价等于 `pre_close`、`volume = 0`、`amount = 0`；正常开市但全天零成交（`Trading` 且 `volume = 0`）原样保留 `Trading`。
  2. 加载主源除权记录（支持同源同日多笔不同分红累加与 ETF 分红/拆分 `T -> T+1` 场内生效日映射）并应用 `corporate_action.toml` 补丁，输出含 `action_kind`、原股东无偿实得 `share_multiplier`（纯配股及零获配重整均为 `1.0`）、`rights_ratio` 与 `rights_price` 的 8 列 `CorporateAction`。若 `ex_date` 落在连续停牌期内且主源延迟至复牌首日才下调官方 `pre_close`，经与复牌日官方 `pre_close` 勾稽确认后将 `[ex_date, resume_date)` 停牌参考价与四价同步回填为除权参考价。按 `action_kind` 与日线 `close(t-1)` 及 `pre_close(t)` 执行严格双向勾稽（覆盖常规分红送转、ETF 净值基准折算、配股有效配售比 $\beta \in (0, 1]$ 区间、补丁确认的 `Restructuring` 非对称除权及 `ShareReform` 自然除权），以 `i128` 中间精度递推 10 位小数 `cum_adj_factor`（`ShareReform` 自然除权日按对价理论除权参考价递推，其余按 `F(t) = F(t-1) * close(t-1) / pre_close(t)` 递推）；任何未解释的价格跳空或无跳空伪除权直接报错阻断。
  3. 结合历史制度规则与 `regime.toml` 补丁计算 `has_price_limit`、`limit_up` 与 `limit_down`（十进制 `ROUND_HALF_UP`），通过全部不变量校验后按自然年切分写入 `daily_bar/YYYY.parquet`。

#### 5. `SecurityIndustry`（证券申万行业分类）

- **数据源组合**：
  1. **申万宏源研究官网**（`swsresearch.com`）：申万行业分类标准表、行业指数成分与历史行业归属记录（主源，提供申万一级 `sector` 与二级 `industry` 名称及生效日期）。
  2. **新浪财经 & 东方财富**：新浪申万一级/二级行业板块成分列表，以及东财数据中心批量分页 `RPT_F10_BASIC_ORGINFO`（`EM2016` 与证监会行业 `INDUSTRYCSRC1` 字段），共同提供在市股票行业交叉核验及退市老股行业映射兜底。
  3. **BaoStock**（匿名 TCP `query_stock_industry`）：全市场 A 股证监会行业归属辅助快照，作为退市或冷门标的的补充兜底源（若全量行情同步后触发匿名 IP 限流黑名单 `10001011`，允许跳过并在构建审计日志留痕）。
**按生效日构建**

1. 只处理截至构建日已上市的沪深 A 股，包括已退市股票。申万一至三级成员的 `beginningdate` 当日生效。先排除晚于截止日的成员，再判断来源覆盖、去重和表决。同一证券、级别、来源、生效日的同名记录归并，名称冲突则报错。原始页保留完整内容，推迟截止日重建时可重新筛选。
2. 从上市日起按生效日分段。每个来源只取段首已生效的最近记录，单条记录和同名记录也遵守生效日。各级优先取申万官方分类，分歧记入 `DiscrepancyResolved`。新浪板块参与一、二级核验，东财 EM2016 在已有一级来源的时段参与一级核验。无官方记录时，其他来源的冲突记入 `QuorumError`，该级不采信冲突值。可靠二级可按字典确定一级，无法细分时沿用上一级名称。
3. 缺生效日的分类按静态快照使用，包括首次有日期记录之前的时段。无法确定一级时依次尝试东财 EM2016、东财证监会行业、BaoStock 证监会行业的既有映射。静态来源可从上市日回填，快照更新日不代表调入日。单源与静态回退在 `SingleSourceFallback` 写明来源和依据，多源一致或静态裁决可查 `SpecialRuleApplied` 的 `industry_source`。无可靠依据的时段留空并记录 `IndustryUnassigned`。
4. 只合并相邻且分类相同的区间，保留中间空窗。区间在退市日结束。静态回填和可回溯使用的 2021 版名称字典均不能证明当年的成员身份。构建不会补采缺失的历史成员、推断旧分类或重写既有快照。

**发布前检查覆盖**

单表和整库的 `build`、`sync` 以及重新提交清单都在发布锁内对照当前版本。比较范围从日历起点到新旧清单较早的最后交易日（含当日），逐证券按自然日比较各自在上市期内的有效区间。单表构建不推进日历。更名、改类、等价拆并段及扩展范围均可发布。首次构建、原有空窗和新增日期没有旧覆盖要求。

出现 `security_industry coverage loss` 时，错误列出每只证券缺失的 `[起日, 止日)`。例如 `600000.SH [2022-07-05, 2022-07-06)` 表示缺少 7 月 5 日。发布在切换前停止，原清单仍可读。已抓取的原始页可能已更新。

1. 保留失败日志和原始页。用 `qdata verify --only industry` 核对当前已发布表，对照缺段证券的上市、退市日期及 `raw/industry/` 成员页的日期、分页与静态映射。
2. 来源不完整时，核实并恢复完整输入后重试原命令。真实纠错也导致覆盖减少时，保留差异交人工复核。禁止拼入旧分类或直接替换清单，`--force` 不能跳过检查。

#### 6. `ShareCapital`（证券股本变动历史）

- **数据源组合**：
  1. **东方财富数据中心 `RPT_F10_EH_EQUITY`（主源）**：免费免 Token 批量分页接口，覆盖在市与已退市沪深 A 股自 1991 年以来的历史股本变动（返回 `SECUCODE`、`END_DATE`、`TOTAL_SHARES`、`LISTED_A_SHARES`）。按自然年（`1990..=cutoff_date.year()`）过滤 `END_DATE` 分页拉取并缓存至 `raw/share_capital/eastmoney/{year}/`，往年冻结复用，日常增量仅拉取当年。
  2. **新浪财经 `vCI_StockStructure`（兜底源）**：对主源未覆盖到的个别退市老股按需单票补抓历史股本变动表，缓存至 `raw/share_capital/sina/{security_id}.html` 并在审计日志中记录 `SingleSourceFallback`。
- **清洗与裁剪规则**：
  - 仅保留 `SecurityInfo` 中 `security_type = Stock` 的沪深 A 股（过滤北交所 `.BJ`、新三板 `.NQ` 等非目标标的）；
  - 严格截断 `change_date > cutoff_date` 的未来解禁/变动计划记录，防止未来函数泄露；
  - 结合 `SecurityInfo` 的 `[list_date, delist_date)` 生命周期裁剪：丢弃 `delist_date` 当日及之后的退市后股本记录（含换码老代码注销后的记录）；对 `list_date` 之前的招股/首发前记录，若 `list_date` 当日无新记录则保留最近一条作为上市初始股本；
  - 过滤非法行（`total_shares <= 0` 或 `circulating_shares < 0` 或 `circulating_shares > total_shares`）；同日多条记录合并取当日最终股本并按 `(security_id, change_date)` 严格升序落盘。
