# `qsuite-factor-types` 边界解耦与内部收敛设计文档

> **状态**：待评审（分支 `refactor/factor-types`，基线 `origin/main` @ `7257e86e`）  
> **已拍板决策**：
> 1. 重构节奏：**选项 A**（边界拆分 + 内部去重 + 强类型一致性收敛一次规划、分里程碑 M0–M4 实施）。
> 2. 模型归档编解码落点：**选项 A**（保留在 `qsuite-factor-types` 内部并收敛至默认关闭的 `codec` feature，不新增独立 crate；同时补齐 `decode_fold_models_blob` 解压字节上限）。
> 3. 历史 `v20` TOML 升级函数（`upgrade_mining_toml` / `upgrade_gru_toml`）：**按干净归属保留**——mining 配置的升级/校验/脱敏逻辑随 `MineConfig` 一并迁入 `qsuite-mining`；`qsuite-factor-service` **不新增**任何公共配置升级模块（其已冻结的 `v19 → v20` 历史迁移 `store/upgrade_v20.rs` 在文件内部私有内联改写逻辑）；删除 0 调用方的死代码 `check_legacy_gru_toml_keys`；`qsuited storage upgrade-config --kind gru` 的 ~10 行 GRU 节改名直接收在 `bins/qsuited/src/storage_cli.rs` 内部。

---

## 1. 背景与现状量化诊断

`qsuite-factor-types` 位于依赖 DAG 最底层，原本用于解耦持久化层（`qsuite-factor-service`）、网络协议层（`qsuite-worker-proto`）与计算引擎层（`qsuite-eval` / `qsuite-combine` / `qsuite-lgbm` / `qsuite-gru` / `qsuite-gp`）。当前该 crate 已膨胀至 **6,632 行（10 个源文件）**、**14 个直接依赖**，并被 **16 个 workspace crate** 依赖（几乎覆盖整个 workspace）：

| 文件 | 行数 | 当前职责 | 主要问题与风险 |
| :--- | ---: | :--- | :--- |
| `src/combine.rs` | 1,945 | 组合模型配置/报告 + `zstd` 模型包编解码 + 私有 `display_serde` | `decode_fold_models_blob` 解压无最大字节上限（损坏或高压缩比 blob 可触发 OOM）；复制了仅用于 `TradeDate` 序列化的私有 `display_serde` 适配代码；仍使用 `#[allow(clippy::float_cmp*)]`（重构后不会像 `#[expect]` 那样报警失效，可能静默掩盖后续真实浮点等值/NaN 比较 Bug） |
| `src/gru.rs` | 1,313 | GRU 配置/报告 + `flate2` 模型包编解码 + `ChaCha8Rng` 随机搜索展开 + `v20` TOML 升级 | 把随机搜索算法和历史迁移塞进类型库，迫使全部依赖方拉入 `rand`/`rand_chacha`/`toml`；编解码未受 feature 隔离；含 0 调用方的死代码 `check_legacy_gru_toml_keys` |
| `src/eval.rs` | 965 | 评测配置/报告/指纹 + `optional_display` + `annualization_periods` | 新类型半途而废（与 `identity.rs` 标准不一）；`annualization_periods` 用裸 `&str` 静默回退易掩盖传参错误；多出一套 `optional_display` 序列化适配代码 |
| `src/gp.rs` | 644 | GP 配置/精英结果 + `GpWindowProbeConfig` + `gp_enum!` | 重复实现 `WindowProbeConfig` 与枚举宏；保留旧术语 `RangeAccepted`；文件级 `#[allow(clippy::float_*)]` 关掉了整份 644 行文件的浮点安全检查，后续新增代码不受保护 |
| `src/backtest.rs` | 601 | 回测结果/指标/ABI + `EMBEDDED_STRATEGY_SDK_FILES` + CSV 文件写入 | **跨领域倒挂 `qsuite-strategy-sdk`**；12 处 `include_str!` 放大编译爆炸半径；`std::fs::File::create` 违反纯数据契约定位 |
| `src/identity.rs` | 576 | 因子标识、哈希新类型、`FactorSourceSpec`、`FingerprintRecord` | 日期/中性化/宇宙字段仍为裸 `String`，导致校验延迟到运行期（如 `pack.rs`） |
| `src/mining.rs` | 199 | `MineConfig` / `MineEvalConfig` / `BudgetConfig` + `impl From<EvalTypeError> for LlmError` | 受 `mining-config` 控制拉入 `qsuite-llm-client`（含 `ureq` 出网客户端），威胁 `qworker` 零出网红线；把评测错误塞进 `LlmError` 造成抽象倒置 |
| `src/gate.rs` | 196 | 门禁配置 + `v20` TOML 升级 + `redact_mining_toml` | 混入凭据脱敏与历史迁移，迫使全部 16 个依赖方拉入 `toml`（`display` feature）；与 `gru.rs` 共用 `rename_toml_section_strict` 放大了历史迁移耦合面 |
| `src/meta.rs` | 166 | 通用标签/备注规范化（纯 `std::collections::BTreeSet`） | 与因子域无关，迫使 `qsuite-backtest-store` 等非因子域模块跨库依赖 `qsuite-factor-types` |
| `src/lib.rs` | 27 | 模块声明 + `pub use identity::*;` + `display_serde` | 仅根导出 `identity::*` 导致引用风格割裂；维护了本可由 `qsuite-core` 原生序列化支持取代的 `display_serde` 适配代码 |
| **合计** | **6,632** | — | — |

当前直接依赖该 crate 的 16 个 workspace 成员：`qsuite-worker-proto`、`qsuite-jobs`（`features = ["mining-config"]`）、`qsuite-backtest`、`qsuite-backtest-store`、`qsuite-lgbm`、`qsuite-combine`、`qsuite-mining`（`features = ["mining-config"]`）、`qsuited`、`qsuite-data-engine`、`qworker`、`qsuite-eval`、`qsuite-factor-service`、`qsuite-research`、`qsuite-gp`、`qsuite-strategy-compiler`、`qsuite-gru`。

### 量化结构缺陷清单

1. **跨领域污染与编译爆炸半径（P0）**：
   - `crates/qsuite-factor-types/Cargo.toml:15` 直接依赖 `qsuite-strategy-sdk`（间接拉入过程宏 crate `qsuite-strategy-sdk-macros`）。
   - `src/backtest.rs:134-191` 通过 12 处 `include_str!` 硬编码嵌入 `qsuite-strategy-sdk` 与 `qsuite-strategy-sdk-macros` 的整棵源码树（`EMBEDDED_STRATEGY_SDK_FILES`）。
   - `src/backtest.rs:549-593`（`export_equity_csv` / `write_csv`）直接调用 `fs::File::create` 写磁盘。
   - **扇出实测**：`qsuite-backtest`、`qsuite-backtest-store`、`qsuite-strategy-compiler` 3 个策略/回测 crate 对因子域类型引用为 **0**；`qsuite-data-engine`、`qsuite-lgbm`、`qsuite-eval`、`qsuite-combine`、`qsuite-gp`、`qsuite-gru`、`qsuite-mining`、`qsuite-factor-service`、`qsuite-research` 9 个因子域 crate 对 `backtest` 模块引用为 **0**。改动 `qsuite-strategy-sdk` 中任意一行源码，会因 `include_str!` 触发全仓 16 个 crate 级联重编。
2. **Cargo 特性合并（Feature Unification）隐患与错误抽象倒置（P0）**：
   - `Cargo.toml:10` 声明 `mining-config = ["dep:qsuite-llm-client"]`，而 `qsuite-llm-client` 依赖 `ureq`（完整 HTTP/TLS 出网客户端）。
   - **什么是 Cargo 特性合并隐患**：在同一次构建（如 `cargo test --workspace`，或某个二进制同时依赖 A 和 B）中，Cargo 不会把同一个 crate 编译两份，而是将所有依赖方声明的 feature **取并集**统一编译。因此只要构建图中任意一方开启了 `mining-config`，所有共享该 crate 的包都会被强行打开 `qsuite-llm-client` / `ureq`。
   - **已发生的隐式蹭 feature 编译**：`bins/qsuited/src/storage_cli.rs:291` 直接调用 `qsuite_factor_types::mining::upgrade_mining_toml`，但 `bins/qsuited/Cargo.toml:12` 并未开启 `mining-config`，完全依赖 workspace 内 `qsuite-jobs` 顺带统一开启 feature 才侥幸编译通过。
   - **对 `qworker` 边界的威胁与 `codec` 的本质区别**：`qworker` 依赖 `qsuite-factor-types`，当前仅靠单独构建 `-p qworker` 避免 `ureq` 渗入；一旦跨包统一 feature，立即破坏纯无状态算力节点“零出网”红线。**对比之下**，本文保留的 `codec` feature（`zstd` / `flate2`）仅是纯本地压缩库且 `qworker` 已通过 `qsuite-worker-proto` 使用它们，不触碰安全红线；而 `qsuite-llm-client` / `ureq` 必须从 `qsuite-factor-types` **彻底删除**，不能仅靠 feature 遮挡。
   - `crates/qsuite-jobs/Cargo.toml:12` 已直接依赖 `qsuite-mining`，`mining-config` 的历史存在前提已经消失；同时 `src/mining.rs:190-194` 在底层契约 crate 中反向编写 `impl From<crate::eval::EvalTypeError> for LlmError`，将因子评测配置错误耦合进外部 LLM 客户端错误类型。
3. **非契约运行时逻辑与解压 OOM 风险（P1）**：
   - `src/combine.rs:1337-1349` 的 `decode_fold_models_blob` 直接调用 `zstd::stream::decode_all(bytes)`，**解压时没有任何最大输出字节数上限**；遇到损坏的 blob 或高压缩比异常数据（zip-bomb 风险，如几十 KB 解压出数 GB）会持续申请内存直至被 OOM 杀掉。对比之下，`src/gru.rs:637-661` 的 `decode_gru_models_blob` 已实现 512 MiB 上限（`MAX_GRU_TOTAL_BYTES`）、尾字节校验与分片 SHA-256 校验。
   - `src/gru.rs:899-931` 的 `GruMineConfig::expand_candidates` 是全仓引入 `rand` + `rand_chacha` 的唯一位置，且全仓唯一业务调用方为 `crates/qsuite-research/src/gru.rs`。
   - `src/gate.rs:87-196` 与 `src/gru.rs:1018-1051` 的历史 `v20` TOML 迁移与 `redact_mining_toml` 脱敏函数迫使全部 16 个依赖方拉入 `toml`（含 `display` feature）。
4. **通用元数据错位与因 `qsuite-core` 未提供原生序列化支持造成的大量重复适配代码（P1）**：
   - `src/meta.rs` 仅依赖 `std::collections::BTreeSet`，却同时被 `qsuite-backtest-store`、`qsuite-factor-service`、`qsuite-jobs`、`qsuite-worker-proto`、`qsuited` 引用。
   - 存在 4 套重复的 `Display`/`FromStr` 序列化适配代码（`lib.rs::display_serde`、`eval.rs::optional_display`、`combine.rs::display_serde`、`backtest.rs::{iso_date, optional_string}`），并在全仓散落 **~90 处**字段级 `#[serde(with = "...")]` 标注（`TradeDate` 72 处、`SecurityId` 10 处、`MarketDomain` 3 处、`BarInterval` 2 处、`CryptoInstrumentId` 1 处、`ExprEquivalence` 1 处）。
   - **根因实测**：之所以写这么多重复的序列化适配代码，唯一原因是 `qsuite-core` 和 `qsuite-factor` 没有直接实现 `Serialize`/`Deserialize`——但实际上根 `Cargo.toml:62-65` 的 `chrono` 已开启 `features = ["serde"]`，`rust_decimal` 已开启 `features = ["serde-with-str"]`，**`serde` 依赖早就已经在 `qsuite-core` 的传递依赖树里了**，且依赖 `qsuite-core` 的全部 18 个 crate（17 个直接 + 1 个通过 `toml` 传递）100% 都在使用序列化框架。
   - `mining.rs::WindowProbeConfig`（`mining.rs:64-77`）与 `gp.rs::GpWindowProbeConfig`（`gp.rs:367-395`）字段和 `normalized_grid()` 完全同构。
   - `gate.rs:2` 与 `mining.rs:25` 复制两份 `section!` 宏；`eval.rs:36`、`combine.rs:241`、`gp.rs:9` 各自维护相似的字符串枚举宏。
5. **新类型未贯通、术语残留与粗放 Lint 抑制（P2）**：
   - `identity.rs::FingerprintRecord`（`375-387`）使用 `FingerprintConfigHash`/`BlobSha256`，但 `data_latest_date`/`start_date`/`end_date`/`neutralize` 为裸 `String`；而 `eval.rs::FactorFingerprint`/`CompressedFingerprint`（`461-492`）使用 `TradeDate`/`NeutralizeMode`，却把 `fp_config_hash`/`blob_sha256` 留在裸 `String`。
   - `identity.rs::FactorSourceSpec::{Combine, Gru}`（`339-370`）使用裸 `String` 保存 `train_universe`/`train_benchmark`，导致 `crates/qsuite-worker-proto/src/pack.rs:49-54,84-89` 在运行时重复解析。
   - `eval.rs::annualization_periods(market: &str, bar_interval: &str)`（`118-126`）对未知市场静默回退 `242.0`，对非法周期静默回退 `365.0`。
   - `gp.rs:55` 仍保留 `GpSeedSource::RangeAccepted => "range_accepted"`，滞后于全仓 `MiningRange` → `MiningArena` 重命名。
   - `gp.rs:1` 对整份 644 行文件加 `#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]`；`combine.rs:499,1217` 仍使用 `#[allow(clippy::float_cmp, clippy::float_cmp_const)]` 而非局部 `#[expect(..., reason = "...")]`——后者在代码重构不再触发告警时会主动报错提醒清理，防止未来意外引入的浮点等值比较或 `NaN` 比较 Bug 被静默吞掉。

---

## 2. 第一性原理目标架构、核心不变量与 Non-Goals

### 核心不变量

`qsuite-factor-types` 与新拆出的 `qsuite-backtest-types` 作为叶子数据契约（leaf contract）crate，共同遵守 5 条硬不变量：

1. **领域单一**：`qsuite-factor-types` 仅承载因子域纯契约；`qsuite-backtest-types` 仅承载回测与策略 ABI 纯契约；通用资产标签/备注收归 `qsuite-core::meta`。
2. **零文件系统 I/O 与零跨 crate 源码嵌入**：两者非测试代码中禁止出现 `std::fs`（含 `use std::fs`）；对 `include_str!` / `include_bytes!` **不做一刀切禁用**——本 crate 自身目录内的 `#[cfg(test)]` 测试夹具、说明文档或只读静态数据表允许正常使用，仅禁止**跨 crate 路径穿越（含 `..`）**以及在非测试代码中嵌入 `.rs` / `Cargo.toml` 源码文件。禁止跨 crate 源码嵌入的原因有三点：① **隔离编译爆炸半径**（避免改动 `qsuite-strategy-sdk` 任意文件导致 16 个下游 crate 全部重编）；② **消除脆弱的跨 crate 人工清单同步**；③ **避免产物体积无谓膨胀**（仅策略编译器与 `qworker` 需要解压 SDK 源码）。
3. **零网络 / 零 LLM / 零 SQLite**：禁止直接或传递依赖 `ureq`、`reqwest`、`qsuite-llm-client`、`rusqlite`、`libsqlite3-sys`。
4. **最小默认依赖面**：编解码（`zstd` / `flate2`）仅允许在默认关闭的 `codec` feature 下按需开启；策略源码嵌入仅允许在 `qsuite-strategy-sdk` 的默认关闭 `embed-sources` feature 下开启。
5. **存储与传输格式兼容的强类型化**：所有新增强类型在序列化后与原字符串**一字节不变**。例如：`fp_config_hash: String` 改为 `FingerprintConfigHash`（带 `#[serde(transparent)]`）后，JSON 输出仍是 `"fp_v2:abc123"` 而非 `{"0": "fp_v2:abc123"}`；`start_date: String` 改为 `TradeDate`（原生字符串序列化支持）后，输出仍是 `"2025-01-02"`。因此**只有 Rust 编译期类型检查收紧，SQLite 落盘内容与 `qsuited` ↔ `qworker` 的 JSON 传输格式完全不变**，不需要编写 SQLite `v27` 迁移，也不需要递增 `PROTOCOL_VERSION`。

### 目标 Crate 依赖拓扑

```mermaid
flowchart TD
    Core["qsuite-core (+ meta + 核心值类型原生序列化支持)"]
    Factor["qsuite-factor (+ ExprEquivalence 原生序列化支持)"]
    Sdk["qsuite-strategy-sdk (+ feature embed-sources)"]
    BtTypes["qsuite-backtest-types (new leaf crate)"]
    FtTypes["qsuite-factor-types (default: 6 deps; opt-in: codec)"]
    Backtest["qsuite-backtest (+ equity CSV File wrapper)"]
    BtStore["qsuite-backtest-store (+ equity CSV File wrapper)"]
    Compiler["qsuite-strategy-compiler (embed-sources)"]
    QWorker["qworker (embed-sources; no ureq)"]
    FService["qsuite-factor-service (codec; 零公共迁移模块)"]
    Research["qsuite-research (+ expand_gru_candidates; codec)"]
    Mining["qsuite-mining (+ MineConfig 及 mining 旧配置升级/脱敏)"]
    WProto["qsuite-worker-proto (codec)"]
    Combine["qsuite-combine (codec)"]
    Gru["qsuite-gru (codec)"]
    PureLeaf["qsuite-data-engine / qsuite-eval / qsuite-gp / qsuite-lgbm"]

    Core --> Factor
    Core --> BtTypes
    Sdk --> BtTypes
    Core --> FtTypes
    Factor --> FtTypes

    BtTypes --> Backtest
    BtTypes --> BtStore
    BtTypes --> Compiler
    Sdk --> Compiler
    Sdk --> QWorker
    BtTypes --> QWorker
    BtTypes --> WProto

    FtTypes --> PureLeaf
    FtTypes --> FService
    FtTypes --> Research
    FtTypes --> Mining
    FtTypes --> WProto
    FtTypes --> Combine
    FtTypes --> Gru
    FService --> Mining
    FService --> Research
```

### `qsuite-factor-types` 依赖变化总览（14 → 6 默认 + 2 可选）

| 依赖 | 现状 | 目标 | 处置说明 |
| :--- | :--- | :--- | :--- |
| `qsuite-core` | 必需 | 必需 | 保留（`TradeDate` / `SecurityId` / `MarketDomain` / `BarInterval` / `CryptoInstrumentId`） |
| `qsuite-factor` | 必需 | 必需 | 保留 |
| `serde` | 必需 | 必需 | 保留 |
| `serde_json` | 必需 | 必需 | 保留 |
| `sha2` | 必需 | 必需 | 保留（`identity` / `gp` / `gru` 哈希计算） |
| `thiserror` | 必需 | 必需 | 保留 |
| `zstd` | 必需 | `optional`（`codec`） | 收敛至 `codec` feature，仅 5 个运行期 crate + `qsuite-jobs` dev-dep 开启 |
| `flate2` | 必需 | `optional`（`codec`） | 同上 |
| `qsuite-strategy-sdk` | 必需 | **移除** | 随 `backtest.rs` 迁出至 `qsuite-backtest-types` |
| `rust_decimal` | 必需 | **移除** | 仅 `backtest.rs` 使用，随其迁出 |
| `qsuite-llm-client` | `optional`（`mining-config`） | **移除** | 随 `mining.rs` 迁入 `qsuite-mining`，彻底删除 `mining-config` feature |
| `toml` | 必需（`display`） | **移除** | mining 旧配置校验/升级/脱敏迁入 `qsuite-mining`；`v20` 历史迁移逻辑私有冻结在 `upgrade_v20.rs`；解析由调用方完成（单测若需则仅放 `[dev-dependencies]`） |
| `rand` | 必需 | **移除** | 随 `expand_candidates` 迁入 `qsuite-research` |
| `rand_chacha` | 必需 | **移除** | 同上 |

### Explicit Non-Goals

1. **不将 `qsuite-factor-types` 拆成 5–6 个微型碎片 crate**（如 `qsuite-eval-types` / `qsuite-gp-types` / `qsuite-gru-types` / `qsuite-combine-types`）：`eval` / `combine` / `gru` / `gp` / `gate` / `identity` 高度共享 `EvalConfig`、`NeutralizeMode`、`UniverseSpec`、`QualityGateConfig`、`DedupGateConfig`、`FingerprintConfigHash`，强拆只会增加跨 crate 胶水与协同成本。
2. **不执行 SQLite Schema 迁移（`v27`），也不重命名 `GpEliteOutcome::Gate1Failed` / `Gate2Dup` 的序列化字符串**：`crates/qsuite-factor-service/src/schema_v26.sql:203-211` 对 `gp_mining_elites.outcome` 的 `CHECK` 约束与前端 `web/src/components/GpRunDrawer.tsx` 已锁定上述取值，本次不触碰历史表结构。
3. **不破坏既有 SQLite JSON / TOML / worker 存储与传输格式兼容性**：所有新类型保持字符串透传序列化；`GpSeedSource::ArenaAccepted` 通过 `#[serde(alias = "range_accepted")]` 与 `FromStr` 兼容旧存储；`WireFingerprint` 协议字段保持向后兼容，避免无意义的 `PROTOCOL_VERSION` 递增。

---

## 3. 逐项拆解方案与 Design Rationale

### 3.1 `qsuite-core` 补齐 `meta` 模块与核心值类型原生序列化支持（并补齐 `qsuite-factor::ExprEquivalence`）

- **改动**：
  1. 原样迁移 `src/meta.rs`（仅依赖 `std::collections::BTreeSet`）至 `crates/qsuite-core/src/meta.rs`，在 `crates/qsuite-core/src/lib.rs` 导出 `pub mod meta;`。更新 5 处调用方：`qsuite-backtest-store`、`qsuite-factor-service`、`qsuite-jobs`、`qsuite-worker-proto`、`qsuited`。
  2. 在 `crates/qsuite-core/Cargo.toml` 添加 `serde = { workspace = true, default-features = false }`（无需 `derive` 宏），按现有 `Display`/`FromStr` 格式为当前需要适配代码的 5 个核心值类型手写 `Serialize`/`Deserialize`：
     - `TradeDate`（原 72 处 `#[serde(with = "...")]`）
     - `SecurityId`（原 10 处）
     - `MarketDomain`（原 3 处）
     - `BarInterval`（原 2 处）
     - `CryptoInstrumentId`（原 1 处）
  3. 在 `crates/qsuite-factor` 中同样按字符串为 `ExprEquivalence` 手写 `Serialize`/`Deserialize`（原 1 处）。
- **Design Rationale**：
  - **零新增传递依赖与零过程宏开销**：根 `Cargo.toml:62-65` 中 `chrono`（`features = ["serde"]`）与 `rust_decimal`（`features = ["serde-with-str"]`）已引入 `serde`，依赖 `qsuite-core` 的 18 个 crate（17 个直接 + `qsuite-factor` 经 `toml` 传递）100% 已在使用序列化框架，而独立的用户策略库 `qsuite-strategy-sdk` 不依赖 `qsuite-core`。给 `qsuite-core` 和 `qsuite-factor` 原生实现 `Serialize`/`Deserialize` 不会引入任何新包，却能一次性消除 4 套重复的序列化适配代码和全仓 ~90 处样板标注，并让 `TradeDate` / `Option<TradeDate>` / `SecurityId` 等开箱即用。
  - **通用元数据归位**：标签与备注规范化属于跨回测/因子/任务的通用实验资产原语，放在 `qsuite-core` 可避免 `qsuite-backtest-store` 为引用纯字符串函数而依赖 `qsuite-factor-types`。

### 3.2 `EMBEDDED_STRATEGY_SDK_FILES` → `crates/qsuite-strategy-sdk/src/embed.rs`（`embed-sources` feature）

- **改动**：
  - `crates/qsuite-strategy-sdk/Cargo.toml` 新增 `[features] embed-sources = []`（默认关闭）。
  - 新增 `crates/qsuite-strategy-sdk/src/embed.rs`，承载 `EMBEDDED_STRATEGY_SDK_FILES` 与 `strategy_sdk_fingerprint()`；在 `crates/qsuite-strategy-sdk/src/lib.rs` 添加 `#[cfg(feature = "embed-sources")] pub mod embed;`。
  - 仅在全仓唯二消费者 `crates/qsuite-strategy-compiler/Cargo.toml` 与 `bins/qworker/Cargo.toml` 开启 `qsuite-strategy-sdk = { workspace = true, features = ["embed-sources"] }`。
  - 同步更新 `AGENTS.md` 中的 SDK 修改检查清单（原 `EMBEDDED_STRATEGY_SDK_FILES` 路径改为 `crates/qsuite-strategy-sdk/src/embed.rs`）。
- **关键编译期不变量（防踩坑）**：
  - `EMBEDDED_STRATEGY_SDK_FILES` 内嵌的虚拟 `Cargo.toml` 字符串（用于在临时目录中离线编译用户策略 `.so` 插件）**不得**开启 `embed-sources` feature，且清单中**不得**打包 `src/embed.rs`。虽然打包进去的 `src/lib.rs` 仍保留 `#[cfg(feature = "embed-sources")] pub mod embed;`，但在该 feature 关闭时 `rustc` 会完全跳过 `mod embed;` 的解析与加载，确保用户策略编译产物既不会嵌入 SDK 源码，也不会因相对路径 `include_str!("../../qsuite-strategy-sdk-macros/...")` 找不到文件而编译失败。
- **Design Rationale**：SDK 源码清单与 SDK 本体同库管理后，修改 `qsuite-strategy-sdk` 不再穿透 `qsuite-factor-types` 触发 9 个因子 crate 重编，同时也消除了跨 crate 维护文件清单的架构错位。

### 3.3 `backtest.rs` → 新 crate `crates/qsuite-backtest-types`

- **改动**：
  - 在根 `Cargo.toml` 的 `[workspace].members` 与 `[workspace.dependencies]` 中注册 `qsuite-backtest-types`。
  - `crates/qsuite-backtest-types/Cargo.toml` 仅依赖：`qsuite-core`、`qsuite-strategy-sdk`（**不开启** `embed-sources`）、`rust_decimal`、`serde`、`serde_json`。
  - 迁入 `backtest.rs` 全部纯数据契约：`SubPortfolioKind`、`SubPortfolioConfig`、`StrategyFactorSlot`、`StrategyParamSpec`、`CompilerDiagnostic`、`WorkerTargetAbi`、`STRATEGY_ABI_VERSION`、`STRATEGY_LAYOUT_HASH`、`strategy_sdk_fingerprint`（复用或重导出自 `qsuite-strategy-sdk`）、`DailyEquityRow`、`RejectStats`、`YearlyMetrics`、`IndexExposure`、`HoldingsAttribution`、`BacktestMetrics`、`BacktestTiming`、`CacheLookupStatus`、`FactorSignalTiming`、`StoredTradeInput`、`BacktestRunInput`。
  - **清理日期/字符串的序列化适配代码，仅保留 `exact_decimal`（含 `optional_decimal`）**：因 `TradeDate`、`BarInterval`、`CryptoInstrumentId` 已在 `qsuite-core` 原生支持序列化，**不再迁入** `iso_date`、`optional_string` 或 `display_serde`；仅保留 `exact_decimal`（含 `optional_decimal`），其真实语义是在反序列化 `Decimal` 时显式拒绝 JSON 浮点数，防止二进制浮点引入精度损失。
  - **剥离 `std::fs` 文件 I/O**：将 `export_equity_csv(equity, dir: &Path)` 与 `write_csv(dir: &Path, name, header, rows)` 替换为纯 `std::io::Write` 流式格式化原语：
    ```rust
    pub fn write_equity_csv<W: Write>(equity: &[DailyEquityRow], out: &mut W) -> io::Result<()>;
    pub fn write_csv_rows<W: Write, const N: usize>(
        out: &mut W,
        header: &str,
        rows: impl IntoIterator<Item = [String; N]>,
    ) -> io::Result<()>;
    ```
    在 `crates/qsuite-backtest/src/report.rs` 与 `crates/qsuite-backtest-store/src/store.rs` 各自保留 3–5 行 `File::create(dir.join(...))` 薄封装。
  - **解绑**：从 `qsuite-backtest`、`qsuite-backtest-store`、`qsuite-strategy-compiler` 的 `Cargo.toml` 中**完全移除** `qsuite-factor-types`，改依赖 `qsuite-backtest-types`（以及 `qsuite-core::meta`）。
  - 在 `qsuite-worker-proto`、`qsuite-jobs`、`bins/qsuited`、`bins/qworker` 中新增 `qsuite-backtest-types` 依赖，更新其 `qsuite_factor_types::backtest::*` 导入路径。
- **Design Rationale**：
  - 为何不并入 `qsuite-backtest`：`qsuite-backtest-store`、`qsuite-strategy-compiler`、`qsuite-jobs` 和未开启 `backtest` feature 的 `qsuite-worker-proto` 仅需要结果/ABI 类型，不能因此引入完整撮合引擎与 Arrow/Parquet 依赖。
  - 为何不并入 `qsuite-core`：`qsuite-core` 保持与 `qsuite-strategy-sdk` 及回测域概念解耦（不含策略 ABI 与回测报表结构体），而非因为“不能引 `serde`”。
  - 为何保留 `std::io::Write` CSV 格式化在 `qsuite-backtest-types`：`qsuite-backtest-store` 不依赖 `qsuite-backtest`，两者共用同一套 `equity.csv` 列顺序与转义规则；收口为纯内存/流式 `Write` 函数既消除了 `std::fs`，又保证了单一真源。

### 3.4 `mining.rs` + `mining-config` feature + mining 旧配置升级/脱敏 → `crates/qsuite-mining/src/config.rs`

- **改动**：
  - 从 `crates/qsuite-factor-types/Cargo.toml` 删除 `mining-config` feature 与可选依赖 `qsuite-llm-client`；从 `crates/qsuite-jobs/Cargo.toml` 与 `crates/qsuite-mining/Cargo.toml` 删除 `features = ["mining-config"]`。
  - 将 `MineConfig`、`MineEvalConfig`、`BudgetConfig` 连同全部 mining 旧配置 TOML 辅助（`UpgradeTomlOutcome`、`check_legacy_mining_toml_keys`、`upgrade_mining_toml`、`redact_mining_toml` 以及私有 `rename_toml_section_strict`）一并迁入 `crates/qsuite-mining/src/config.rs`，并在 `qsuite-mining` 根模块及 `policy` 模块重导出。
  - 移除 `impl From<EvalTypeError> for LlmError` 跨 crate 反转实现：在 `qsuite-mining/src/config.rs` 内使用局部转换函数 `fn eval_err(err: EvalTypeError) -> LlmError { LlmError::ConfigValue(err.to_string()) }`，避免破坏 40 余处既有 `MineConfig::parse_toml` 单测与调用方的返回签名，同时彻底切断底层契约对 `LlmError` 的反向耦合。
  - 消除 `MineConfig::config_hash`（原 `mining.rs:171-185`）中的 `.expect(...)` 与 `.unwrap()`（改为确定性 `serde_json::to_value` 匹配，避免 panic）。
  - **调用方更新**：`crates/qsuite-jobs`（`manager.rs`、`manager/wave.rs`、`mining_defaults.rs`、`store.rs` 的 `v18` 迁移、`tests/workflow.rs`）已直接依赖 `qsuite-mining`，改从 `qsuite_mining` 导入即可；`bins/qsuited`（原本已通过 `qsuite-jobs` 间接链接 `qsuite-mining`）显式添加 `qsuite-mining` 依赖，让 `storage_cli.rs` 直接调用 `qsuite_mining::upgrade_mining_toml`，顺带修复此前未声明 `mining-config` feature 的隐式依赖问题。
- **Design Rationale**：
  - `qsuite-jobs` 已直接依赖 `qsuite-mining`，`mining-config` 不仅冗余，而且是 `ureq` 经 `qsuite-factor-types` 渗透进 workspace 的唯一通道。
  - 将 mining 配置的解析、校验、旧节升级与密钥脱敏**全部内聚在 `qsuite-mining` 一处**，避免把本属于 mining 域的配置升级拆散塞进 `qsuite-factor-service`。

### 3.5 RNG 搜索展开与历史 `v20` TOML 迁移剥离（清零 `rand` / `rand_chacha` / 运行时 `toml`）

1. **GRU 随机候选展开 → `crates/qsuite-research/src/gru.rs`**：
   - 将 `GruMineConfig::expand_candidates`（`gru.rs:899-931`）与私有的 `space_size` / `train_config` / `lengths` 辅助逻辑迁至唯一业务调用方 `crates/qsuite-research/src/gru.rs`（暴露 `expand_gru_candidates(cfg: &GruMineConfig) -> Result<Vec<GruMineCandidate>, GruTypeError>`）；纯数据结构体 `GruMineCandidate` 留在 `qsuite-factor-types::gru`。
   - 从 `crates/qsuite-factor-types/Cargo.toml` 移除 `rand` 与 `rand_chacha`。
2. **历史 `v20` 迁移私有冻结 & 删除死代码**：
   - **`qsuite-factor-service` 保持干净，不新增任何公共配置升级模块**：按照“已冻结的历史数据库迁移应当自包含、不暴露为活业务 API”的原则，`crates/qsuite-factor-service/src/store/upgrade_v20.rs` 在文件内部私有保留约 45 行 `toml::Table` 节改名与脱敏逻辑，确保旧库迁移与测试 100% 通过，同时零污染 `qsuite-factor-service` 的领域接口。
   - **删除死代码**：全仓 0 调用方的 `check_legacy_gru_toml_keys` 直接删除。
   - **局部保留 CLI GRU 节改名**：`bins/qsuited/src/storage_cli.rs` 中 `upgrade-config --kind gru` 仅需把 `[gate1]`/`[gate2]` 改名为 `[quality_gate]`/`[dedup_gate]`（约 10 行），直接保留在 `storage_cli.rs` 内部，不再跨 crate 暴露 `upgrade_gru_toml`。
3. **移除运行时 `toml` 依赖**：
   - `GpMineConfig::parse_toml`（仅 `gp.rs` 内部单测使用）与 `GruMineConfig::deserialize_toml`（仅 `upgrade_v20.rs`、`qsuite-research/src/tests/gru.rs`、`gru.rs` 内部单测使用）改为调用方显式 `toml::from_str::<T>(raw)` + `cfg.validate()`（或纯 JSON/结构体构造）。
   - 从 `crates/qsuite-factor-types/Cargo.toml` 的 `[dependencies]` 移除 `toml`（仅在单测确实需要保留 TOML 样例断言时放入 `[dev-dependencies]`，确保 `cargo tree -p qsuite-factor-types -e normal` 零 `toml`）。

### 3.6 模型归档编解码收敛至 `codec` feature + 有界 `decode_fold_models_blob`

- **改动**：
  - `crates/qsuite-factor-types/Cargo.toml`：
    ```toml
    [features]
    default = []
    codec = ["dep:zstd", "dep:flate2"]
    ```
  - 将 `encode_fold_models_blob` / `decode_fold_models_blob`（`src/combine.rs`）与 `encode_gru_models_blob` / `decode_gru_models_blob` / `inspect_gru_models_header`（`src/gru.rs`）加上 `#[cfg(feature = "codec")]` 门控。
  - 仅在真正调用编解码函数的 crate 启用 `features = ["codec"]`：
    - 运行期依赖：`qsuite-factor-service`、`qsuite-research`、`qsuite-worker-proto`、`qsuite-combine`、`qsuite-gru`。
    - 仅测试依赖：`qsuite-jobs`（仅 `src/maintenance_tests.rs` 与 `tests/distributed_cluster.rs` 调用 `decode_fold_models_blob`）。
    - 保持默认无 `codec`：`qsuite-data-engine`、`qsuite-eval`、`qsuite-gp`、`qsuite-lgbm`、`qsuite-mining`、`qsuited`、`qworker`。
- **修复 `decode_fold_models_blob` 解压无上限的 OOM 风险**：
  - 定义常量 `pub const MAX_FOLD_MODELS_JSON_BYTES: usize = 512 * 1024 * 1024;`（对齐 `gru.rs` 中 `MAX_GRU_TOTAL_BYTES` 上限）。
  - 将 `zstd::stream::decode_all(bytes)` 替换为流式 `zstd::stream::Decoder::new(Cursor::new(bytes))`，配合 `.take((MAX_FOLD_MODELS_JSON_BYTES as u64) + 1).read_to_end(&mut json)` 校验：
    1. 解压后长度不得超过 `MAX_FOLD_MODELS_JSON_BYTES`，否则返回 `bundle_error("fold model bundle exceeds maximum decompressed size")`。
    2. 校验流结束无非法尾字节（拒绝拼接垃圾数据或损坏帧）。
    3. 补充单测覆盖：正常 roundtrip、超限解压拒绝（可用小阈值内部 helper `decode_fold_models_blob_with_limit` 测精确边界）、损坏 zstd 帧拒绝、尾部多余字节拒绝。
- **Design Rationale**：`qsuite-factor-service`（存储）与 `qsuite-research`（增量 fold 合并与 GRU 头校验）均需要读写模型归档 blob，但不能因此链接 LightGBM C++ FFI（`qsuite-lgbm`）或 Candle/CUDA/Metal（`qsuite-gru`）。保留在 `codec` feature 下既满足零重运行时依赖，又避免为此多建一个微型 `qsuite-model-archive` crate。

---

## 4. `qsuite-factor-types` 内部去重、新类型贯通与规范化

### 4.1 彻底删除重复的序列化适配代码，统一配置结构体与宏

1. **彻底删除 4 套重复的序列化适配代码**：在 3.1 完成 `qsuite-core`（5 个核心值类型）与 `qsuite-factor::ExprEquivalence` 原生 `Serialize`/`Deserialize` 后，直接删除 `lib.rs::display_serde`、`eval.rs::optional_display`、`combine.rs::display_serde` 与 `backtest.rs::{iso_date, optional_string}`，并移除全仓 ~90 处冗余 `#[serde(with = "...")]` 标注。
2. **统一 `WindowProbeConfig`**：将 `WindowProbeConfig` 收归 `src/gate.rs`（新增 `WindowProbeConfig::default_gp()` 返回默认 `grid = [5, 20, 60, 120]`），供 `qsuite-mining::MineConfig` 与 `qsuite-factor-types::gp::GpMineConfig` 共同复用；删除重复的 `GpWindowProbeConfig`。
3. **统一内部宏**：新增私有的 `src/macros.rs`，集中 `section!` 与 `str_enum!`，消除 `gate.rs` / `mining.rs` / `eval.rs` / `combine.rs` / `gp.rs` 中的重复宏定义。

### 4.2 强类型贯通（存储与传输格式兼容）

| 位置 | 现状 | 目标 | 兼容策略与收益 |
| :--- | :--- | :--- | :--- |
| `eval.rs::FactorFingerprint` | `fp_config_hash: String` | `fp_config_hash: FingerprintConfigHash` | 字符串透明序列化，存储与传输格式不变 |
| `eval.rs::CompressedFingerprint` | `fp_config_hash: String`, `blob_sha256: String` | `FingerprintConfigHash`, `BlobSha256` | 内存结构，零序列化格式变化 |
| `identity.rs::FingerprintRecord` | `data_latest_date` / `start_date` / `end_date` / `neutralize`: `String` | 3× `TradeDate` + `NeutralizeMode` | 直接复用 `qsuite-core` 原生序列化支持（无需 `#[serde(with = "...")]`）；消除 `qsuite-worker-proto/src/pack.rs:127-130` 运行期 `.parse()`，校验前移至 SQLite 读取边界 |
| `identity.rs::FactorSourceSpec::{Combine, Gru}` | `train_universe` / `train_benchmark`: `String` | `UniverseSpec`, `SecurityId` | 直接复用原生序列化支持（无需 `#[serde(with = "...")]`）；消除 `pack.rs:49-54,84-89` 运行期 `.parse()`（**见下方实施前核查提示**） |
| `eval.rs::annualization_periods` | `(&str, &str) -> f64`（静默兜底） | `(MarketDomain, BarInterval) -> f64` | 穷举 `match MarketDomain`，消除未知市场静默回退 `242.0` / `365.0`；调用方（`qsuite-research/src/factor_sets.rs`、`qsuite-factor-service/src/store/factor_sets.rs`）显式解析 |
| `gp.rs::GpSeedSource` | `RangeAccepted => "range_accepted"` | `ArenaAccepted => "arena_accepted"` | `#[serde(alias = "range_accepted")]` + `FromStr` 兼容旧值；同步更新 `qsuite-gp`、`qsuite-research`、`web/src/api/types.ts`、`web/src/components/NewGpRunModal.tsx` |

> **实施前核查提示（`FactorSourceSpec` 加密市场兼容性）**：在 M3 将 `FactorSourceSpec::Combine` 的 `train_universe` / `train_benchmark` 收敛为 `UniverseSpec` / `SecurityId` 之前，必须确认加密市场（`ts_combine`）路径是否会构造 `FactorSourceSpec::Combine` 并填入非 A 股字符串；若存在，则应保留市场分流或改用市场感知枚举，严禁强套 A 股 `UniverseSpec`。

### 4.3 导出对称性与 Lint 收敛

- 在 `src/lib.rs` 顶部以模块文档明确导出约定：**仅 `identity::*` 核心标识符允许 crate 根重导出**，其余域配置与报告（`eval::*`、`combine::*`、`gru::*`、`gp::*`、`gate::*`）一律保持模块限定访问，避免后续继续混用根导出与子模块导出。
- 移除 `src/gp.rs:1` 覆盖全文件的 `#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]`，以及 `src/combine.rs:499,1217` 的旧式 `#[allow(clippy::float_cmp, clippy::float_cmp_const)]`，改为精确定位到具体函数/表达式并附带说明的 `#[expect(..., reason = "...")]`。

---

## 5. 防退化硬约束（Compile-Time + `scripts/check-invariants.py`）

在 `scripts/check-invariants.py` 中新增与 `QWORKER_FORBIDDEN_DEPS` 同级别的自动化守卫：

1. **`FACTOR_TYPES_FORBIDDEN_DEPS` & `FACTOR_TYPES_FORBIDDEN_DIRECT_DEPS`（基于 `cargo metadata` / `cargo tree` 默认特征依赖图）**：
   - 传递禁止 `qsuite-factor-types`（default features）依赖：
     `qsuite-strategy-sdk`、`qsuite-strategy-sdk-macros`、`qsuite-llm-client`、`ureq`、`reqwest`、`rusqlite`、`libsqlite3-sys`、`rand`、`rand_chacha`、`zstd`、`flate2`。
   - 直接禁止 `qsuite-factor-types` 在 `[dependencies]` 声明：`toml`（`qsuite-factor` 传递依赖）与 `rust_decimal`（`qsuite-core` 传递依赖）。
   - 注：`zstd` 与 `flate2` 仅允许在显式开启 `--features codec` 时出现；默认特征检查确保纯叶节点不会意外拉入压缩库。
2. **`BACKTEST_TYPES_FORBIDDEN_DEPS`（基于 `cargo metadata`）**：
   - 禁止 `qsuite-backtest-types` 直接或传递依赖：
     `qsuite-factor-types`、`qsuite-factor`、`qsuite-llm-client`、`ureq`、`reqwest`、`rusqlite`、`libsqlite3-sys`、`zstd`、`flate2`、`rand`、`rand_chacha`、`toml`。
3. **源码级静态守卫**（同时扫描 `crates/qsuite-factor-types/src` 与 `crates/qsuite-backtest-types/src`）：
   - 非测试代码中禁止出现 `std::fs`（含 `use std::fs` 或 `fs::File` 磁盘写入）。
   - 对 `include_str!` / `include_bytes!` **不做一刀切禁用**，仅精准禁止：① 路径含 `..` 的跨 crate 目录穿越；② 非测试代码中嵌入 `.rs` / `Cargo.toml` 源码文件（本 crate 目录内的 `#[cfg(test)]` 测试夹具与自有静态说明/只读数据表允许正常使用）。
   - 禁止文件级或无 `reason` 的 `#[allow(clippy::float_*)]`（强制局部 `#[expect(..., reason = "...")]`）。
4. **扩展既有二进制附件检查**：将 `check_binary_attachments()`（`scripts/check-invariants.py:728-742`）的扫描目录同步扩展至 `crates/qsuite-backtest-types/src`。

---

## 6. 实施里程碑（M0–M4）与验证门禁

每个里程碑保持独立可编译、可测试，按顺序推进：

| 里程碑 | 范围 | 关键验证 |
| :--- | :--- | :--- |
| **M0** | `meta.rs` → `qsuite-core::meta`；为 `qsuite-core` 5 个核心值类型（`TradeDate` / `SecurityId` / `MarketDomain` / `BarInterval` / `CryptoInstrumentId`）与 `qsuite-factor::ExprEquivalence` 补齐原生字符串序列化支持；`EMBEDDED_STRATEGY_SDK_FILES` → `qsuite-strategy-sdk/src/embed.rs`（`embed-sources` feature）；更新 `AGENTS.md` | `cargo nextest run -p qsuite-core -p qsuite-factor -p qsuite-strategy-compiler`；验证内嵌虚拟 `Cargo.toml` 不含 `embed-sources` 与 `src/embed.rs` |
| **M1** | 新建 `crates/qsuite-backtest-types`（纯类型 + 仅保留 `exact_decimal`/`optional_decimal` + `io::Write` CSV，无 `iso_date`/`optional_string`/`display_serde`）；`File::create` 薄封装归位 `qsuite-backtest` / `qsuite-backtest-store`；3 个策略/回测 crate 彻底解绑 `qsuite-factor-types` | `cargo check -p qsuite-backtest -p qsuite-backtest-store -p qsuite-strategy-compiler` 依赖图零 `qsuite-factor-types` |
| **M2** | `mining.rs` 及 mining 旧配置升级/校验/脱敏 → `qsuite-mining/src/config.rs`（删 `mining-config` 与 `qsuite-llm-client`；`bins/qsuited` 显式依赖 `qsuite-mining`）；`expand_candidates` → `qsuite-research/src/gru.rs`（删 `rand`/`rand_chacha`）；`upgrade_v20.rs` 私有内联冻结（`qsuite-factor-service` 零新增公共模块）；删除死代码 `check_legacy_gru_toml_keys`；`storage_cli.rs` 局部保留 GRU 节改名；删除运行时 `toml`；启用 `codec` feature + 修复 `decode_fold_models_blob` 有界解压与单测 | `cargo tree -p qsuite-factor-types --no-default-features -e normal` 仅剩 6 个核心依赖；`cargo tree -p qworker -e normal` 零 `ureq`/`qsuite-llm-client`；`decode_fold_models_blob` 超限/损坏/尾字节单测通过 |
| **M3** | 删除 `lib.rs::display_serde`、`eval::optional_display`、`combine::display_serde` 及全仓 ~90 处冗余 `#[serde(with = "...")]` 标注；统一 `WindowProbeConfig` 与 `macros.rs`；强类型收敛（`FingerprintRecord`、`FactorFingerprint`、`CompressedFingerprint`、`FactorSourceSpec`、`annualization_periods`）；`GpSeedSource::ArenaAccepted` 全栈改名（Rust + `web/`）；收敛 `#[expect(..., reason = "...")]` | 先核实加密 `FactorSourceSpec::Combine` 兼容性；Rust + `web` 类型检查与既有序列化兼容单测全绿 |
| **M4** | 在 `scripts/check-invariants.py` 落地全部防退化守卫与 `check_binary_attachments` 扩展 | `./scripts/qa-check.sh all`（`QSUITE_NEXTEST_PROFILE=ci`）、`cargo nextest run -p qsuite-strategy-compiler`、`./scripts/qa-check.sh diff-cov origin/main`（`>= 90.0%`） |

### 验收硬指标

- `cargo tree -p qsuite-factor-types --no-default-features -e normal`：直接依赖精确为 6 个（`qsuite-core`、`qsuite-factor`、`serde`、`serde_json`、`sha2`、`thiserror`），传递依赖零 `qsuite-strategy-sdk`、`qsuite-llm-client`、`ureq`、`rand`、`toml`、`zstd`、`flate2`、`rust_decimal`。
- `cargo tree -p qsuite-backtest-types -e normal`：传递依赖零 `qsuite-factor-types`、`qsuite-factor`、`zstd`、`flate2`、`rand`、`toml`、`ureq`。
- `cargo tree -p qworker -e normal`：传递依赖零 `ureq`、`qsuite-llm-client`、`rusqlite`。
- `scripts/check-invariants.py` 全部新老守卫通过，增量 Rust diff 覆盖率 `>= 90.0%`。
