# 策略 SDK ABI v4 防呆体系、参数单一数据源与本地预检

## 1. 背景与问题

1. `on_before_trading` / `on_bar_open` 中被掩码的当日行情字段（如 `bar.close`、`circulating_market_cap`）在旧版 ABI v3 下均以 `NONE` 静默返回，编译期与运行期均无提示，容易导致选股逻辑静默筛空。
2. `strategy.toml` 中的 `[[param_specs]]` 与策略源码 `init()` 内的参数解析/校验双处手写，容易漂移或拼写错位。
3. 缺少纯本地预检命令，修改少量代码仍需推送远端编译并递增 `build_seq`。

## 2. 架构设计

### 2.1 分层数据流

```text
strategy.rs (#[derive(StrategyParams)] + impl Strategy)
    -> qsuite-strategy-sdk-macros (纯 std::proc_macro 零依赖)
    -> qsuite-strategy-sdk (ABI v4, 6 个阶段专属 Context + MockContext)
    -> PluginDescriptor FFI (含回调式 param_specs JSON 导出)
    -> 本地: qsuite strategy check <PATH> (零远端调用)
    -> 远端: StrategyCompiler / qworker (--offline 编译 + inspect-strategy 提取 param_specs)
    -> qsuited BacktestStore (原子落库 strategy_builds & strategies.param_specs_json)
```

### 2.2 类型级阶段隔离（ABI v4）

- `ABI_VERSION` 由 `3` 升至 `4`，`LAYOUT_HASH` 与 `strategy_sdk_fingerprint` 随之轮换，旧缓存自动失效重建。
- `ShareCapitalView` 新增无前视前收盘市值字段：`prev_total_market_cap` 与 `prev_circulating_market_cap`（按当日除权除息对齐的 `pre_close × 股本` 计算；`pre_close` 缺失或股本 `<= 0` 时为 `Money::NONE`）。
- 拆分基础能力 trait `BaseContext` 与下单能力 trait `TradingContext: BaseContext`，并提供 6 个阶段专属 Context 视图：
  - `InitContext`：元数据/日历/账户/日志（无 `bar`、`share_capital`、`index_bar` 与下单方法）。
  - `BeforeTradingContext`：实现 `TradingContext`；`bar()` 返回 `PreOpenBarView`（仅 `pre_close`、状态、涨跌停），`share_capital()` 返回 `PreOpenShareCapitalView`（股本与 `prev_*_market_cap`），`index_bar()` 返回 `PreOpenIndexBarView`。
  - `BarOpenContext`：实现 `TradingContext`；`bar()` 返回 `BarOpenView`（`pre_close` + `open`、状态、涨跌停），`share_capital()` 返回 `PreOpenShareCapitalView`，`index_bar()` 返回 `IndexBarOpenView`。
  - `BarCloseContext`：实现 `TradingContext`；返回完整 `BarView` / `ShareCapitalView` / `IndexBarView`。
  - `AfterTradingContext`：仅实现 `BaseContext`（编译期禁下单）；返回完整视图。
  - `FinishContext`：仅实现 `BaseContext`（编译期禁下单，无当日行情视图）。
- 提供公共只读 trait `BarStatusView` 与零拷贝切片视图 `BarViewSlice<'a, V>`，便于策略复用过滤辅助函数。

### 2.3 零依赖 `#[derive(StrategyParams)]` 与单一数据源

- **Design Rationale**：`StrategyCompiler` 与 `qworker::builder` 在 `CARGO_NET_OFFLINE=true` 下使用 `EMBEDDED_STRATEGY_SDK_FILES` 离线编译，因此过程宏 crate `qsuite-strategy-sdk-macros` 仅使用编译器内置 `proc_macro`，零外部依赖。
- 支持字段类型：`i32` / `i64` / `u32` / `u64` / `usize` / `isize` / `f64`（强制 `is_finite()`）/ `bool` / `String` / `Symbol`。
- 支持属性：`#[param(default = ..., desc = "...", range = lo..=hi | lo..hi, choices = ["a", "b"])]`，其中 `default` 与 `desc` 必填。
- 派生 macro 自动生成 `Default` 与 `StrategyParams`（含 `param_specs()` 与 `from_map()`）。
- `from_map()` 默认严格拒绝未声明的多余参数键，仅放行引擎级保留键 `safe_haven_etf` 与 `safe_haven_income`（若策略结构体显式声明了同名字段，则仍按普通字段解析与校验）。
- `PluginDescriptor` 通过回调式 `param_specs(state, emit, user_data)` 导出 JSON，避免固定栈缓冲区导致 44+ 参数被截断。
- `strategy.toml` 移除 `[[param_specs]]`：`init`/`pull` 不再写入，`check`/`push` 检测到手写 `[[param_specs]]` 直接报错；服务端以编译产物提取的 `param_specs` 为唯一真源，原子更新 `strategy_builds.param_specs_json` 与 `strategies.param_specs_json`。
- `PROTOCOL_VERSION` 递增至 `31`，`CompileStrategyOutcome::Succeeded` 携带 `param_specs`。

### 2.4 本地极速预检 `qsuite strategy check <PATH>`

- 遵循 `qsuite` CLI 瘦客户端约束，仅使用 `std::process::Command`、`toml`、`serde_json` 与文件系统，零网络、零远端构建号。
- 校验流水线：
  1. `strategy.toml` 合法性（必填项、禁止 `[[param_specs]]`、槽位命名去重、源码存在且 `<= 256 KiB` 且无 `unsafe`）。
  2. 本地 SDK 完整性检查（含 `src/mock.rs` 与 `macros/Cargo.toml`）。
  3. 生成临时包装 crate 并复用共享构建缓存执行 `cargo check --offline`。
  4. 调用 `qbt_plugin_entry()` 驱动 `MockContext` 完成 3 个合成交易日全生命周期冒烟测试，提取 `param_specs` 与运行期 `queried_factor_slots`，并执行策略文件内用户 `#[cfg(test)]` 单测。
  5. 合并源码静态字面量扫描与 `MockContext` 运行期实测读取集合校验 `factor_slots`（引用未声明槽位报错，声明未引用槽位告警）。
