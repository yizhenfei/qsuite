# 股票课题回测的债券与货币 ETF 访问

> [!NOTE]
> **已由 [etf-and-index-futures.md](etf-and-index-futures.md)（Phase A）替代**：平台已按聚宽一等证券模型全面开放所有已上市场内 ETF（`SecurityType::Etf`），不再维护 5 只 `safe_haven_etf` 白名单门禁或 `safe_haven` 清单摘要。下文保留作为历史背景与交易规则核实记录。

## 背景与影响

股票选股课题在减仓后可将现金投入策略指定的场内 ETF。买卖时点与金额由策略决定，闲置资金收益率、基准、股票因子评测与组合训练的样本定义保持不变。覆盖清单来自所用行情快照，生产补采、核验与发布由数据维护流程独立执行。

## 调查与验证

行情路径从交易所证券目录采集 ETF，market 构建日线、成交量和基金分红拆分，支持强制重建冻结年份。证券分类已有四只的费率用例。回测底座载入全部证券，策略可直接读取 ETF，原任务没有逐单约束。股票因子按 UniverseSpec 构建独立面板。现有 CorporateAction 描述除权事件，EtfNav 的单位和累计净值无法表达投资人每日收益账户。

[上交所规则修订](https://www.sse.com.cn/aboutus/mediacenter/hotandd/c/c_20150912_3988816.shtml)和[交易所问答](https://etf.sse.com.cn/fund/quertion/)支持债券与货币 ETF 当日回转、100 份整手、报价步长 0.001 元。按已核实规则保守取 2015-01-19 为可交易下界，同时受实际上市与快照覆盖限制。历史日线保留更早记录。[2013 年问答](https://edu.sse.com.cn/best/article/mcontent/c/4731123.shtml)说明此前已有部分品种实行当日回转，下界不用于推断更早时期为 T+1。

| 标的 | 类别 | 二级市场回转 | T+0 校验起算日 | 费率组 | 权益处理 |
| --- | --- | --- | --- | --- | --- |
| [511010.SH](https://www.sse.com.cn/disclosure/fund/announcement/c/new/2025-09-30/511010_20250930_WRH7.pdf) 与 [511260.SH](https://www.sse.com.cn/disclosure/fund/announcement/c/new/2026-03-19/511260_20260319_NNHW.pdf) | `treasury` | T+0 | `2015-01-19` | `ETF` | 国债 ETF，按除权表记现金和拆分，计普通 ETF 佣金 |
| [511880.SH](https://www.sse.com.cn/disclosure/fund/announcement/c/new/2025-12-26/511880_20251226_IIQW.pdf) | `money` | T+0 | `2015-01-19` | `MoneyMarketEtf` | 货币 ETF，年度派现按项目除权日入账约定，实际到账日可能更晚 |
| [511990.SH](https://big5.sse.com.cn/site/cht/www.sse.com.cn/disclosure/fund/announcement/c/new/2026-09-30/511990_20260930_CXW4.pdf#page=55) | `money` | T+0 | `2015-01-19` | `MoneyMarketEtf` | 货币 ETF，另有按日分配、满额转份额与清仓结息的收益账户，单靠场内日线及除权表只支持价格与除权口径 |
| `518880.SH` | `gold` | T+0 | `2013-07-29` | `ETF` | 黄金 ETF，按除权表记现金和拆分，计普通 ETF 佣金（上市日起上交所实行黄金 ETF 当日回转） |

离线实验以四只各 3500 个交易日删除一只第 71 日，首尾日期完全不变，逐日对齐准确识别一个缺口。整数日序列的 JSON 为 79616 字节，首尾加缺口为 122 字节。十进制验算 100.007 元买 100 份为 10000.70 元，银华公告每十份 11.553 元在 100 份时为 115.53 元。假设每百份每天 0.25 元，万份持有 20 日漏计的简单收益达 500 元，不能用缺失收益默认为零的结果宣称总回报。实测使用合成数据，未读取生产行情。

## 推荐方案

- 在 qdata 发布 market 时把五只避险 ETF 日线覆盖摘要随 `daily_bar` 同版提交。`Year.valid` 使用按证券代码索引的 `BTreeMap<String, [u64; 6]>` 存储（替代旧版定长数组），使未来扩缩容白名单不破坏存量 `manifest.json`；反序列化时对旧版数组格式宽容降级为 `None`（`capabilities` 返回 `unverified` 等待重跑发布）。用交易日历、证券有效期、显式停牌、可交易行量价、费率和回转校验覆盖，保留逐年摘要支持增量续接（扩充白名单时自动重扫缺少新代码键的年份分区）。分红、拆分沿用 market 审核后的事件表，披露事件数量与覆盖口径。旧快照缺摘要、无事件表、规则不符、缺行或零成交交易行均不猜测。缺档拆成连续可用区间，列出未覆盖情况。外部源是否遗漏全部事件仍由采集对账核实。授权数据维护者可在隔离数据目录更新证券和 market 原始缓存，执行 `qdata fetch --only market --force`、`qdata build --only market --force` 和 `qdata verify`，检查五只上市日至水位的日线、成交量单位和事件后再发布。禁止直接修补生产快照。
- `qsuite capabilities --json` 的 `data_store` 增加 `available_safe_haven_etfs`，披露证券、类别（`treasury` / `money` / `gold`）、有效起止日期、交易规则和收益口径，另给覆盖诊断。仅依赖快照元数据，避免每次查询全量解码。全局日期是数据目录信息，不返回日线值或未来权益。
- 新建 `all-stock` 或指数成分股课题的回测，服务器默认隐藏五只，`--param safe_haven_etf=511260.SH,518880.SH` 支持逗号分隔多值显式授权并保留策略参数（拒绝空项、重复和白名单外代码）。只要列表含 `511990.SH`，仍须另传 `--param safe_haven_income=price_only` 明确只研究场内价格与除权，未确认则拒绝，禁用净值反推利息；不含 `511990.SH` 时禁止传 `safe_haven_income`。其他 ETF 的既有轮动、`all-etf` 与历史任务按原约定运行。交易范围控制针对这五只，不能用作策略代码安全沙箱。
- 严格区分「数据缺档」与「上市前空窗」：通过 `Catalog::resolve_window(id, trading_days)` 校验全生命周期 `status == "covered"`、仅存在单一连续有效区间且覆盖至窗口期末（`end >= window_end`）。若标的数据校验完好但 `active_from > window_start`，允许提交并将空窗期（`date < active_from`）标记为降级不可交易（返回 `PartialPreListing` / `AllPreListing`）：空窗期内 `bar` / `history` / `security_info` / `all_securities` / `all_bars` 均隐藏该 ETF，强行下单按 `NotListedOrDelisted` 拒单；同时在回测 `Init` 日志写入 `[SAFE_HAVEN] <id> active from <date>; prior <N> trading days degraded`（全窗未上市时写入 `available from <date>; all <N> trading days degraded`），并持久化至 `BacktestMetrics.notices`（`metrics_json`，零 Schema 迁移）。任何 `unverified` / `incomplete` / `rule_mismatch` / 内部缺口或尾部未覆盖均严格拒绝。
- 服务端复用解锁段校验，按实际交易日检查整个申请窗口（`phase-sweep` 逐 phase 检查）并锁定快照摘要，拒绝外部指定内部模式。qworker 校验相同修订，按任务限定放行列表、枚举、历史、直接订单，附加 ETF 历史从 `active_from` 开始。复用只读行情底座，过滤状态限单次视图。协议升级至 **`PROTOCOL_VERSION = 30`** 阻止旧节点忽略多值或空窗语义。股票样本与因子缓存不拼接 ETF。沿用定点撮合、ETF 零印花税、货币 ETF 零佣金与 T+0 可卖量，成交时机遵守日线撮合阶段。
- 直接开放所有品种会让缺档和收益口径静默影响结果。构建独立行情副本会产生重复同步，直接把 `511990` 收益写成股息会错误改变可用现金。保留原始场内数据及清晰的价格研究入口，完整日收益核算须另有逐日份额收益、转份额与结息真源。

## 用户意见落实

- 显式多值准入：保留 `--param safe_haven_etf=...` 门禁，支持逗号多值（如 `511260.SH,518880.SH`），`511990.SH` 仍须显式 `safe_haven_income=price_only`。
- 纳入黄金 ETF `518880.SH`（`category = "gold"`, `rule_start = 2013-07-29`, `FeeType::Etf`）。
- 上市前空窗降级放行：回测起点早于某只已校验 ETF 上市/规则起算日时允许提交，空窗期不可交易并在日志与 `BacktestMetrics.notices` 双通道输出显式提示。

## 验收与回退

隔离发布五只避险 ETF 与股票样本，运行 `qsuite capabilities --json` 检查覆盖，删交易日、错费率、旧定长数组快照需排除不可用日期或安全降级为 `unverified`。用已解锁课题和显式使用参数的策略执行 `qsuite backtest --study 3 run --strategy r30_risk_lab --build-id 1 --name safe-haven --param safe_haven_etf=511260.SH,518880.SH --wait --json`，验证 100 份成交、零印花税、三位 tick、可卖量、非整手和越权拒绝、多视图互不污染、股票池不变、上市前空窗降级与 `[SAFE_HAVEN]` 日志/`metrics.notices`。检查 `511990` 口径、退市、跨段、变版与旧任务。

回退时停止提交新模式，排空或保留新任务，控制面与节点配套回退，不把新任务交给旧执行器。旧快照与分支可恢复，清单为可重建摘要，保留原始行情、历史报告与账户记录。
