# 回测引擎与命令行工具 `qbacktest` 设计

> **部分设计已被替代**。旧回测命令与任务执行路径以[远程 CLI](external-repo-cli.md)、[任务与算力模型](task-compute-model.md)、[控制面与恢复](control-plane-and-recovery.md)为准。历史示例仅供追溯。

本文档定义 QSuite 日线事件驱动回测引擎（`crates/qsuite-backtest`）、原生动态库策略开发 SDK（`crates/qsuite-strategy-sdk`）、动态库插件加载器（`crates/qsuite-plugin-loader`）、回测记录存储（`crates/qsuite-backtest-store`）与命令行工具 `qbacktest`（`bins/qbacktest`）的架构、交易制度撮合口径、零拷贝 FFI 加载协议与命令行规范。策略生命周期回调函数、`StrategyContext` 完整 API 与 `#[repr(C)]` ABI 协议明细见[策略回调函数与 SDK API 设计](strategy-sdk.md)，底层行情与权益事件模型遵循[回测历史数据结构设计](backtest-data.md)，统一数据库共享规范遵循[因子存储与命令行工具 `qfactor` 设计](factor-store.md)。

## 设计状态与变更约定

本文档记录 `qbacktest` 当前阶段确定的工程设计方案。后续在实现或使用过程中，若发现 FFI ABI、撮合规则、数据库表结构或命令行选项需要调整，应先提出修改建议与原因，**经用户确认后再修改文档与代码**。

## 1. 定位与 Workspace 模块划分

`qbacktest` 定位为**极致性能、严格遵循沪深真实交易制度的离线日线事件驱动回测系统**。用户可使用纯 Rust 编写任意自定义策略并编译为原生动态库（macOS `.dylib` / Linux `.so`），由 `qbacktest` 运行时通过 `#[repr(C)]` 零拷贝 FFI 动态加载执行，无需重新编译回测引擎。

系统按职责拆分为五个 crate，全部离线运行，与 `qdata` 互不依赖：

| Crate 路径 | 类型 | 依赖的内部包 | `unsafe_code` 策略 | 职责说明 |
| --- | --- | --- | --- | --- |
| `crates/qsuite-strategy-sdk` | Library | 无（零重型依赖） | `deny`（仅 `ffi.rs` 局部 `allow`） | 定义 `#[repr(C)]` 零拷贝值类型与视图、ABI v1 协议与布局校验指纹、`Strategy` trait、`StrategyContext` 接口及 `export_strategy!` 动态库导出宏。 |
| `crates/qsuite-backtest` | Library | `qsuite-core`, `qsuite-store`, `qsuite-strategy-sdk` | `forbid`（100% safe Rust） | Point-in-Time 防未来函数行情视图、全定点账户账本、盘前 `T+1`/退市/除权除息配股处理、日线真实制度撮合、绩效统计与报告导出。 |
| `crates/qsuite-plugin-loader` | Library | `qsuite-strategy-sdk` | `deny`（仅加载器胶水层局部 `allow`） | 基于 `libloading` 动态加载 `.dylib`/`.so` 策略插件，校验 `ABI_VERSION` 与结构体布局指纹，将 `HostVTable` 桥接为 `Strategy` trait。 |
| `crates/qsuite-backtest-store` | Library | `qsuite-core`, `qsuite-backtest` | `forbid` | 基于统一 `qsuite.db`（Schema v2）按需持久化回测运行记录、净值曲线与成交明细，支持列表、详情、对比与导出。 |
| `bins/qbacktest` | Binary | `qsuite-core`, `qsuite-store`, `qsuite-backtest`, `qsuite-plugin-loader`, `qsuite-backtest-store` | `forbid` | 基于 `clap` 解析 CLI 参数，编排原生动态库加载、回测运行、插件检查、可选入库/导出与历史回测查询对比。 |

**将 `qsuite-plugin-loader` 拆分为独立库 crate 的架构考量**：

1. **严格隔离 `unsafe` 边界**：Workspace 根配置强制 `unsafe_code = "forbid"`（不可在子模块通过 `#[allow]` 放开）。将基于 `libloading` 的动态库加载与 `HostVTable` FFI 胶水收敛在独立薄 crate 后，核心回测引擎 `qsuite-backtest`（账本、除权、撮合与行情视图）得以完整保留编译期 `forbid` 约束，无需为 FFI 降级 lint。
2. **面向未来实盘复用**：`qsuite-plugin-loader` 仅依赖 `qsuite-strategy-sdk`，与回测引擎解耦。后续构建实盘/仿真交易引擎时可直接复用同一加载器动态加载同一套 `.dylib`/`.so` 策略产物，无需依赖 `qsuite-backtest`。

## 2. 原生动态库（`cdylib`）零拷贝插件架构

### 2.1 性能与安全设计原则

- **极致原生性能**：策略直接由 `rustc --release` 编译为本机原生机器码，无虚拟机/沙箱开销；行情切片与未复权历史 K 线均以 `#[repr(C)]` 只读内存切片指针（`FfiSlice<T>`）跨边界零拷贝传递，无序列化与反序列化成本。
- **最小化 `unsafe` 边界**：回测引擎核心账本、撮合、数据视图与持久化 100% 维持 `unsafe_code = "forbid"`；`unsafe` 仅严格收敛在 `qsuite-strategy-sdk::ffi` 与 `qsuite-plugin-loader` 的极薄 FFI 胶水层，策略开发者编写业务代码全程 100% safe Rust。
- **ABI 安全防护**：
  - 所有跨边界结构体均标记 `#[repr(C)]`，使用定长 `Symbol([u8; 12])` 与定点整数（`i32`/`i64`），避免跨动态库分配器释放堆内存；
  - 插件入口导出 `ABI_VERSION` 与编译期结构体布局指纹 `LAYOUT_HASH`（覆盖所有核心 FFI 结构的 `size_of` 与 `align_of`），不匹配时拒绝加载；
  - 所有插件导出函数内部包裹 `std::panic::catch_unwind`，防止策略 panic 跨越 FFI 边界引发未定义行为（UB）；策略回调返回 `Err`、触发 `panic` 或 SDK 交易调用失败时，引擎均自动向日志流（`--log-file` 或 `stderr`）写入 `ERROR` 日志并刷新落盘，撮合拒单自动写入 `WARN` 日志。
- **原生与动态库双态一致**：引擎核心驱动的是纯 Rust `Strategy` trait，动态库插件由 `qsuite-plugin-loader` 适配为该 trait。同一策略源码既可直接原生运行于离线测试，也可编译为 `.dylib`/`.so` 动态加载，两者结果**逐分逐厘完全一致**。

### 2.2 策略编译与生命周期

策略开发者在独立 Cargo 项目中配置 `crate-type = ["cdylib"]`，依赖 `qsuite-strategy-sdk`，实现 `Strategy` trait 并调用 `export_strategy!(MyStrategy);`，执行 `cargo build --release` 即可产出可动态加载的 `.dylib`（macOS）或 `.so`（Linux）。

引擎在回测期间按严格时间顺序调用策略回调：

1. `metadata() -> StrategyMeta`：返回策略名称、版本与简要描述（用于 `qbacktest inspect` 与报告元信息）。
2. `init(ctx, params)`：回测启动前调用一次，接收命令行透传的自定义参数键值对，用于初始化参数与内部状态。
3. 每个交易日 $T \in [\text{start\_date}, \text{end\_date}]$：
   - **盘前**（完成 `T+1` 解锁、退市结算与除权除息/配股入账后）：调用 `on_before_trading(ctx)`；
   - **开盘**（仅暴露当日 `open` 与制度字段，屏蔽 `high/low/close/volume/amount`）：调用 `on_bar_open(ctx)`；
   - **收盘**（当日撮合、撤余与盯市完成，完整 OHLCV 就绪后）：调用 `on_bar_close(ctx)`（可通过 `today_orders` / `today_fills` 查看当日成交与拒单）；
   - **盘后**（盘后收尾，不可下单）：调用 `on_after_trading(ctx)`。
4. `on_finish(ctx)`：回测结束时调用一次，供策略输出收尾日志。

## 3. 防未来函数行情视图与动态复权

`MarketView` 基于 `DataStore` 预加载回测区间及 lookback 窗口数据，并在运行时按当前所处交易阶段强制收窄数据可见性：

| 交易阶段 | 当日 $T$ `DailyBar` 可见字段 | 历史 $t < T$ 行情与前复权基准日 |
| --- | --- | --- |
| `BeforeTrading` | 仅开盘前确定信息：`pre_close`、`trade_status`、`risk_status`、`has_price_limit`、`limit_up`、`limit_down`；`open`/`high`/`low`/`close`/`volume`/`amount` 不可见 | $t \le T-1$；前复权基准因子取 $F(T)$（已纳入 $T$ 日开盘前生效的除权事件） |
| `OnBarOpen` | 仅 `pre_close`、`open` 及上述制度字段；`high`/`low`/`close`/`volume`/`amount` 不可见 | $t \le T-1$（及当日 `open`）；基准因子 $F(T)$ |
| `OnBarClose` | 完整 `DailyBar`（`open`/`high`/`low`/`close`/`volume`/`amount`） | $t \le T$；基准因子 $F(T)$ |
| `AfterTrading` | 完整 `DailyBar` | $t \le T$；基准因子 $F(T)$ |

历史前复权价严格按 `backtest-data.md` 公式以 `i128` 精确计算并 `ROUND_HALF_UP` 至 `PRICE_SCALE`：
$$P_{\text{adj}}(t; T) = P_{\text{raw}}(t) \times \frac{F(t)}{F(T)}$$

为支撑零拷贝查询，引擎在加载阶段将每只证券的未复权日线与当日可见行情截面按连续 `Vec` 紧凑布局；动态前复权历史查询复用引擎内部预分配缓冲原地填充并返回只读切片，避免高频堆分配。

## 4. 全定点账户账本与盘前权益结算

账户账本、持仓成本、税费与除权计算**严禁使用浮点数**，全程采用 `Decimal`（`i64` / `i128` 精确算术），保留 4 位小数（`0.0001` 元），现金账本内部以 `PRICE_SCALE` 精确记账。

### 4.1 账户与持仓状态

- **账户级**：`initial_cash`、`available_cash`（可用现金）、`frozen_cash`（未成交买单冻结现金）、`total_commission`、`total_stamp_duty`、`total_transfer_fee`、`total_slippage_cost`、`realized_pnl`。
- **持仓级**（按 `SecurityId` 索引）：`total_qty`、`sellable_qty`（当前可卖股数）、`today_bought_qty`（`T+1` 品种当日新买冻结股数）、`frozen_sell_qty`（挂单卖出冻结股数）、`avg_cost`（持仓均价）、`last_price`（最近有效估值价）。

### 4.2 每日盘前结算流程（严格按顺序执行）

1. **`T+1` 持仓解锁**：对于 `settlement_cycle == T1` 的持仓，将前一日的 `today_bought_qty` 并入 `sellable_qty` 并清零 `today_bought_qty`；`T0` 品种买入成交后即刻计入 `sellable_qty`。
2. **退市摘牌结算**：若某持仓标的在当日满足 `delist_date <= T` 且 `total_qty > 0`，触发退市强制平仓/摘牌结算：默认按最后有效交易日收盘价 × `delist_recovery_ratio`（默认 `1.0`，可配置为 `0.0` 或折价系数模拟退市损失）折算现金入账并清零持仓，同时记录 `DelistEvent`。
3. **除权除息与配股入账**：若存在 `(security_id, T)` 的 `CorporateAction` 且 `total_qty > 0`，严格按 `backtest-data.md` 第 4 节执行：
   - **无偿派现**：$\Delta \text{cash}_{\text{div}} = \text{qty} \times \text{cash\_dividend\_per\_unit}$，计入 `available_cash`；
   - **无偿份额变动**：$\text{qty}_1 = \lfloor \text{qty} \times \text{share\_multiplier} \rfloor$，小数碎股余量 $(\text{qty} \times \text{share\_multiplier} - \text{qty}_1) \times P_{\text{ref}}(T)$ 折现计入 `available_cash`（`ShareReform` 取理论除权参考价 $P_{\text{theo}}(T)$，其余取 `pre_close(T)`）；`sellable_qty` 与 `total_qty` 同步更新；
   - **折价配股（`RightsIssue`）**：仅当 `rights_price < pre_close(T)` 时触发自动认购，$q_{\max} = \lfloor \text{qty} \times \text{rights\_ratio} \rfloor$，$q_{\text{sub}} = \min(q_{\max},\ \lfloor \text{available\_cash} / \text{rights\_price} \rfloor)$，扣减现金 $q_{\text{sub}} \times \text{rights\_price}$ 并追加至持仓；配股价倒挂时自动放弃认购；
   - **破产重整稀释（`Restructuring`）**：原股东零获配时现金与股数不变，真实承受盘面除权稀释损益；
   - **均价重算**：派现扣减持仓总成本、送转摊薄单位成本、配股叠加认购成本，保持 `realized_pnl` 与 `unrealized_pnl` 恒等闭合。

## 5. 日线真实制度撮合规则

### 5.1 严格因果律下单时机与撮合基准价

撮合严格遵守物理时间因果律，彻底杜绝未来函数：

- **`on_before_trading` / `on_bar_open` 提交的订单**：处于交易日 $T$ 盘前或开盘时点，在**当日 $T$** 撮合；
- **`on_bar_close` 提交的订单**：处于交易日 $T$ 收盘之后，**一律排队至下一交易日 $T+1$** 撮合。

支持 **市价单（`Market`）** 与 **限价单（`Limit { price }`）**，订单在其目标撮合日当日有效（Day Order），该日收盘未成交部分自动撤销并释放冻结资金/股数：

- **市价单**：统一以目标撮合日开盘价 `open` 为基准成交价（叠加滑点）；
- **限价单**：在目标撮合日，若 `open` 已优于或等于限价（买单 `open <= limit_price`，卖单 `open >= limit_price`），按 `open` 为基准成交价；否则若盘中 `[low, high]` 触及限价（买单 `low <= limit_price`，卖单 `high >= limit_price`），按 `limit_price` 为基准成交价；全天未触及则收盘自动撤单。

### 5.2 制度校验、涨跌停与量能限制

撮合前按顺序执行真实制度校验，未通过时显式标记 `OrderStatus::Rejected` 并记录 `RejectReason`：

1. **标的与状态校验**：标的不存在、未上市、已退市或当日无行情 → `NotListedOrDelisted`；全天停牌（`TradeStatus::Suspended`）→ `Suspended`。
2. **数量与手数校验**：
   - 买入：`qty < min_order_qty`（主板/创业板/ETF 为 100，科创板为 200）或 `(qty - min_order_qty) % order_qty_step != 0`（主板/创业板/ETF 为 100，科创板为 1）→ `InvalidLotSize`（SDK 提供 `round_buy_qty` 辅助函数）。
   - 卖出：`qty > sellable_qty` → `InsufficientSellableQty`（`T+1` 拦截）；允许任意整手卖出或一次性清仓，不足最小单位的零股须一次性全部卖出，否则 → `InvalidLotSize`。
3. **涨跌停拦截**：
   - 当 `has_price_limit == true` 时：
     - 买入方向：若全天一字涨停（`low >= limit_up`）或基准成交价 $\ge \text{limit\_up}$ → `LimitUpBlocked`；
     - 卖出方向：若全天一字跌停（`high <= limit_down`）或基准成交价 $\le \text{limit\_down}$ → `LimitDownBlocked`。
4. **限价单价格条件**：
   - 限价超出当日 `[limit_down, limit_up]`（当 `has_price_limit == true`）直接拒单 `PriceOutOfLimit`；
   - 买单限价低于当日 `low` 或卖单限价高于当日 `high` 则当日不成交，收盘自动撤单。
5. **成交量占比上限（部分成交）**：
   - 默认 `max_volume_ratio = 0.10`（单日单标的成交量不超过市场当日 `volume` 的 10%，设为 `0` 表示不限制）。
   - 当委托量超过上限时，可成交上限按买入步长向下取整（卖出允许清零股），剩余部分标记为 `PartiallyFilled`（收盘撤余），并累计受限统计。
6. **资金校验**：买入成交前校验 `available_cash >= fill_amount + commission + transfer_fee`；资金不足时拒绝（`InsufficientCash`）。

### 5.3 滑点与真实税费模型

- **滑点**：支持小数基点（`slippage_bps: Decimal`，默认 `0`，可配置如 `12.3`）或固定跳数（`slippage_ticks`）。买入向上偏移、卖出向下偏移，偏移后按 `tick_size` 执行 `ROUND_HALF_UP` 舍入；若 `has_price_limit == true`，最终成交价截断在 `[limit_down, limit_up]` 内。
- **佣金**：$\max(\text{amount} \times \text{commission\_rate},\ \text{min\_commission})$，默认费率 `0.00025`（万分之 2.5），股票最低 `5.00` 元，普通 ETF 最低佣金独立可配（默认 `5.00` 元，可设为 `0`）；**货币 ETF（`FeeType::MoneyMarketEtf`）免佣金、免印花税、免过户费**。
- **红利税**：股票（`FeeType::Stock`）现金分红默认按中国 A 股法定差异化税率（`DividendTaxMode::Statutory`）依持仓 FIFO 批次自然日持有期代扣（$\le 30$ 日 20%、$31\sim 365$ 日 10%、$> 365$ 日免税）；ETF 派现免税；可通过 `--dividend-tax none` 切换税前口径。
- **印花税**：仅 `FeeType::Stock` 卖出方向收取；`FeeType::Etf` 恒为 `0`。支持 `Historical`（默认：2023-08-28 前千分之 1、2023-08-28 起万分之 5）与 `Fixed(rate)` 两种模式。
- **过户费**：仅 `FeeType::Stock` 双向收取，默认 `0.00001`（十万分之 1）；`FeeType::Etf` 恒为 `0`。

## 6. 绩效指标、导出与 `qsuite.db` 可选持久化

### 6.1 核心绩效指标

每日收盘以真实 `close`（停牌日沿用最近有效 `close`）计算账户总权益 $E_t = \text{cash}_t + \sum \text{qty}_{i,t} \cdot P_{i,t}$ 与基准指数收益率，汇总以下指标（纯统计聚合模块允许局部使用 `f64` 计算开根号、标准差等统计量）：

- **收益与超额**：总收益率、年化收益率（252 交易日）、基准总/年化收益率、累计/年化超额收益率。
- **风险与风险调整收益**：年化波动率、夏普比率（无风险利率可配，默认 `0`）、索提诺比率、最大回撤（幅度、峰值日、谷值日、修复日与最大回撤持续天数）、卡玛比率、信息比率（IR）。
- **交易与成本统计**：总成交笔数、日胜率、逐笔闭环交易胜率与盈亏比、日均/年化双边换手率、总佣金/总印花税/总过户费/估算滑点成本、各原因拒单次数分布、分年度绩效明细表。

### 6.2 `qsuite.db` Schema v2 升级与兼容

`qbacktest` 默认仅输出终端报告，不写数据库；仅当用户显式传入 `--save` 时写入统一的 `qsuite.db`。

- 将 `qsuite.db` 的 `PRAGMA user_version` 从 `1` 升级至 `2`；
- 在 `qsuite-factor-store` 中调整版本校验为兼容 `user_version` 在 `[1, 2]`，确保 `qfactor` 与 `qbacktest` 共用同一数据库文件互不破坏；
- Schema v2 新增三张表：
  - `backtest_runs`：保存 `id`、`name`、`strategy_name`、`strategy_version`、`plugin_sha256`、`start_date`、`end_date`、`data_latest_date`、`benchmark`、`initial_cash`、`config_json`、`params_json`、`metrics_json`、`created_at`；
  - `backtest_equity`：保存 `(run_id, trade_date)` 对应的总权益、现金、持仓市值、日收益率、基准净值与回撤；
  - `backtest_trades`：保存每笔成交明细（`run_id`、`trade_date`、`security_id`、`side`、`qty`、`price`、`amount`、`commission`、`stamp_duty`、`transfer_fee`、`slippage_cost`、`liquidity_role`、`realized_pnl`）。
    - **`realized_pnl` 净双边费闭合口径**：
      - 开仓/加仓（股票/ETF 买入、股指期货 `PositionEffect::Open`）固定记为 `NULL`（JSON `null` / CSV 空串），以区别于平仓打平 `0.0000`；
      - 股票/ETF 卖出记为单笔净双边费实现盈亏 `proceeds - cost_released`（已摊销买入佣金与过户费，并扣减卖出佣金、印花税与过户费）；
      - 股指期货平仓/减仓记为按全量开仓名义成本与开仓手续费按平仓手数比例摊销后的净双边费累计实现盈亏 `s * (P_exit * qty * multiplier - released_open_notional) - alloc_open_commission - close_commission`（清仓释放精确余量避免舍入尾差，且绝不改变每日盯市资金曲线）；
      - 对账时**切勿再重复扣减**成交表中的 `commission`、`stamp_duty`、`transfer_fee` 列；无交割/强平/退市/分红碎股时，全平仓直接满足 `Σ trade.realized_pnl == Δ NAV`，未平仓时满足 `Σ trade.realized_pnl + Δ_open_pnl == Δ NAV`。期货到期交割（`FutureDelivery`）、维持保证金强平（`FutureForceClose`）以及股票退市（`Delist`）/分红税/碎股折现另记入结算事件（`SettlementEvent`），不伪造 `order_id = 0` 成交行。

## 7. `qbacktest` 命令行规范

命令风格与 `qdata`、`qfactor` 保持一致，全部支持 `--db <path>`（默认 `./qsuite.db`）与 `--data-dir <dir>`（支持环境变量 `QSUITE_DATA_DIR`）：

```text
qbacktest run <strategy.dylib|.so> [OPTIONS]
    --data-dir <DIR>              行情数据目录（也可通过 QSUITE_DATA_DIR 指定）
    --start <YYYY-MM-DD>          回测起始日期
    --end <YYYY-MM-DD>            回测结束日期
    --cash <AMOUNT>               初始资金（默认 1000000）
    --benchmark <SECURITY_ID>     业绩基准（默认 000300.SH；优先查指数日线，缺失时自动回退查个股/ETF 复权净值）
    --commission <RATE>           佣金费率（默认 0.00025）
    --min-commission <AMOUNT>     最低佣金（默认 5）
    --etf-min-commission <AMOUNT> ETF 最低佣金（默认 5）
    --stamp-duty <historical|RATE> 印花税模式（默认 historical）
    --dividend-tax <statutory|none> 红利税模式（默认 statutory，按 A 股法定持有期代扣）
    --transfer-fee <RATE>         过户费率（默认 0.00001）
    --slippage-bps <DECIMAL>      滑点基点，支持小数如 12.3（默认 0）
    --max-volume-ratio <RATIO>    单日成交量占比上限（默认 0.10，0 为不限）
    --param <KEY=VALUE>           透传策略自定义参数（可重复）
    --params-file <FILE.toml>     从 TOML 文件加载策略参数
    --factor <ID_OR_NAME>         挂载因子库中的公式因子或 LightGBM 组合因子（可重复，策略内按名称或 ID 查询）
    --format <text|json>          终端输出格式（默认 text）
    --log-level <off|error|warn|info|debug> 策略日志级别（默认 info）
    --log-file <FILE>             可选：将策略日志写入指定文件（未指定时输出至 stderr）
    --export-dir <DIR>            可选：导出 summary.json 及 equity/trades/orders/positions CSV
    --save                        可选：将本次回测结果持久化至 qsuite.db
    --name <RUN_NAME>             配合 --save 为本次回测命名

qbacktest inspect <strategy.dylib|.so>
    离线校验原生策略插件 ABI 版本、布局指纹并打印策略元数据

qbacktest list [--limit <N>] [--format <text|json>]
qbacktest show <run_id_or_name> [--format <text|json>]
qbacktest compare <run_a> <run_b>
qbacktest export <run_id_or_name> --out <DIR>
qbacktest delete <run_id_or_name>
```
