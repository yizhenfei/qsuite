# 评测与挖掘层市值正交中性化（`market_size` / `sector_size` / `industry_size`）技术设计

本文档定义 QSuite 在单因子评测、挖掘靶场（`MiningRange`）、Gate 2 相关性排斥圈指纹及研究课题（`Study`）中新增流通市值正交中性化模式的技术方案，涵盖领域模型与校验契约、截面中性化数学规范（含 MAD 去极值与组合截断循环正交投影）、退化保护规则、缓存隔离与 `factor v24` 无损迁移、跨层改动清单及验收基线。

相关既有设计参见：[全局因子库与挖掘靶场](global-factor-mining.md)、[LightGBM 多头排序与多种子集成](combine-ranking-ensemble.md)、[因子评测指标与口径](factor-eval.md)、[LLM 自动因子挖掘](llm-gen.md)、[多周期与风格暴露指标](factor-horizon-exposure.md)。

## 设计状态与变更约定

本文档为「方案 A：评测与挖掘层新增 `market_size` / `sector_size` / `industry_size` 中性化模式」的**待审阅设计基线**。在获得用户明确确认前，不进入代码实现阶段；后续如需调整去极值系数、小行业合桶阈值、市值变量定义、协议版本或数据库 Schema，须先更新本文档再修改代码。

---

## 1. 背景痛点、设计目标与同仓一致性

### 1.1 现状问题

1. **上游挖掘与单因子评测缺少市值正交模式**：
   - 当前 `NeutralizeMode`（[eval.rs](file:///data/projects/qsuite/crates/qsuite-factor-types/src/eval.rs#L54)）仅定义 `none`、`market`、`sector`、`industry` 四种模式，均只做分组去均值，无法在单因子评测阶段剥离连续市值风格暴露。
   - 在全市场 A 股（`all-stock`）或中证 1000/2000 等宽基池上执行 LLM 自动挖掘时，微盘股效应显著；大量与 `circ_cap` 强负相关的粗放表达式可轻易通过 Gate 1 并占据 Gate 2 排斥圈，导致 LLM 额度与 `qworker` 算力向小盘因子聚集。
2. **上下游中性化口径割裂**：
   - 下游因子合成模块 `qsuite-combine` 已在训练标签层实现了 `LabelNeutralize::SectorSize`（[engine.rs](file:///data/projects/qsuite/crates/qsuite-combine/src/engine.rs#L386-L523)），采用 Point-in-Time 流通市值 `log1p(circ_cap)` 与申万一级行业做 Frisch-Waugh 两步 OLS 残差；
   - 上游挖掘靶场与研究课题缺少与之同源的市值中性化口径，无法实现「挖掘 → 筛选 → 合成」全链路同口径对齐。

### 1.2 设计目标与零破坏不变量

- **新增 3 种市值正交模式**：在 `NeutralizeMode` 中新增 `market_size`（全市场 + 流通市值）、`sector_size`（申万一级行业 + 流通市值）、`industry_size`（申万二级行业 + 流通市值）。
- **一次贯通全链路**：同时覆盖挖掘靶场（`MiningRange`）、单因子评测与多周期研究指标（`qsuite-eval`）、Gate 2 相关性排斥圈指纹（`factor_fingerprints`）及研究课题（`Study`）。
- **零破坏不变量**：存量 4 种模式（`none` / `market` / `sector` / `industry`）的计算路径、输出数值、序列化格式与缓存哈希必须保持 100% `bit-exact` 不变。
- **零额外行情 I/O**：`EvalConfig::data_request`（[config.rs](file:///data/projects/qsuite/crates/qsuite-eval/src/config.rs#L18-L22)）已默认加载 `BuiltinField::CircCap`，新增模式直接复用已加载的 Point-in-Time 流通市值矩阵，不引入额外磁盘读取或数据加载步骤。

### 1.3 与同仓既有设计的对照

| 维度 | 与既有 `qsuite-combine` `LabelNeutralize::SectorSize` 保持一致 | 因单因子评测本质差异所做的必要扩展 |
| --- | --- | --- |
| **市值代理变量** | Point-in-Time `BuiltinField::CircCap`，变换为 `ln(1 + circ_cap)`，过滤非有限与 `<= 0.0` | 无（完全同源，避免引入 `total_mv` / `free_cap` 双口径） |
| **特征标准化** | 当日有效截面上按稳定均值/标准差标准化为 $z_i$；标准差 $\le \epsilon$ 时退化为纯分组去均值 | 无 |
| **小行业合桶** | 当日有效股票数 `< 3` 的行业并入杂项桶 `MISSING_GROUP`；若合桶后仍 `< 3` 或总有效样本 `< 3`，退化为全市场共同截距 | 无 |
| **OLS 求解算法** | Frisch-Waugh 两步组内去均值 + 共同市值斜率，$O(N)$ 零稠密矩阵 | 无 |
| **输入离群值治理** | 训练标签为涨跌停约束下的股票收益率，天然有界，无需去极值 | **单因子信号为任意表达式，存在极端离群值**；新增 `MAD` 缩尾（$k=5$，退化 1%/99% 分位数缩尾）防止单点拉崩全市场斜率 $\beta$ |
| **组合截断重平衡** | 无（`combine` 不构建受单票权重上限约束的模拟组合） | **`sim::truncate` 存在最多 5 轮单票权重截断**；在自由集合 $F$ 上执行精确两步正交投影，恢复行业与市值双中性 |
| **诊断暴露指标** | 不涉及单因子暴露报告 | `report.research.corr_size`、`corr_liq`、`corr_vol` 保持在**原始信号** `obs.signal` 上计算，保留原始风格偏离诊断 |

---

## 2. 领域模型与校验契约（`NeutralizeMode`）

### 2.1 枚举定义与语义辅助方法

在 [eval.rs](file:///data/projects/qsuite/crates/qsuite-factor-types/src/eval.rs#L54-L67) 中扩展 `NeutralizeMode` 枚举，并将散落在各 crate 的手写 `matches!` 判据收敛为统一方法：

```rust
modes!(NeutralizeMode {
    Sector       => "sector",
    Industry     => "industry",
    Market       => "market",
    None         => "none",
    MarketSize   => "market_size",
    SectorSize   => "sector_size",
    IndustrySize => "industry_size",
});

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NeutralizeGroupLevel {
    None,
    Sector,
    Industry,
}

impl NeutralizeMode {
    pub fn default_for(u: &UniverseSpec) -> Self {
        if matches!(u, UniverseSpec::AllEtf) {
            Self::Market
        } else {
            Self::Sector
        }
    }

    /// 是否需要行业分组标签（obs_groups 非空且剔除 MISSING_GROUP）。
    pub fn grouped(self) -> bool {
        matches!(
            self,
            Self::Sector | Self::Industry | Self::SectorSize | Self::IndustrySize
        )
    }

    /// 是否需要 Point-in-Time 流通市值（CircCap）参与正交回归。
    pub fn uses_size(self) -> bool {
        matches!(
            self,
            Self::MarketSize | Self::SectorSize | Self::IndustrySize
        )
    }

    /// 是否仅适用于 A 股股票池（ETF 与 Crypto 禁用）。
    pub fn requires_stock_universe(self) -> bool {
        self.grouped() || self.uses_size()
    }

    /// 映射到数据引擎的行业分组层级。
    pub fn group_level(self) -> NeutralizeGroupLevel {
        match self {
            Self::Sector | Self::SectorSize => NeutralizeGroupLevel::Sector,
            Self::Industry | Self::IndustrySize => NeutralizeGroupLevel::Industry,
            Self::Market | Self::MarketSize | Self::None => NeutralizeGroupLevel::None,
        }
    }
}
```

### 2.2 市场与股票池校验红线

| 市场 / 股票池 | 允许的 `NeutralizeMode` | 拦截规则 |
| --- | --- | --- |
| A 股股票池（`all-stock`、指数成分池） | 全部 7 种模式 | 无 |
| 场内 ETF（`all-etf`） | `none`、`market` | 凡 `mode.requires_stock_universe()` 为 `true` 一律拒绝（返回配置错误 / `400`）。**重点**：`market_size` 虽非 `grouped()`，但依赖 `CircCap`，ETF 无有效股票流通市值，必须拦截 |
| Crypto（`crypto`） | 仅 `none` | 其余模式一律拒绝 |

须同步将以下位置原有的 `mode.grouped()` 或 `neutralize === 'sector' || neutralize === 'industry'` 判据统一替换为 `requires_stock_universe()`（前端使用等价常量集合）：
- `crates/qsuite-factor-types/src/eval.rs`（`EvalConfig::validate_mode`）
- `crates/qsuite-factor-types/src/mining.rs`（`MineEvalConfig::to_eval_config`）
- `crates/qsuite-factor-types/src/gru.rs`（GRU 评估配置校验）
- `crates/qsuite-factor-store/src/store/mining_ranges.rs`（`validate_range_contract`）
- `crates/qsuite-factor-store/src/store/study.rs`（`validate_study_contract`）
- `web/src/components/MiningSettingsCard.tsx`、`NewStudyModal.tsx`、`MiningRangeModal.tsx`

---

## 3. 截面中性化数学规范与退化规则

### 3.1 数据流总览

```mermaid
flowchart LR
    Inputs["当日截面输入\nobs.signal + CircCap + obs_groups"]
    Filter["1. 有效截面过滤 investable\nuses_size 时要求 circ_cap > 0 且有限"]
    RawDiag["保留原始信号诊断\nresearch.corr_size / corr_liq / corr_vol"]
    Mad["2. MAD 去极值缩尾\n(仅 uses_size 回归输入)"]
    Fw["3. 小行业合桶 + Frisch-Waugh OLS\n剥离组均值与 log1p(circ_cap)"]
    Alpha["中性化残差 alpha_i"]
    Downstream["IC / RankIC · 五分组 · 多头模拟\n(含 truncate 自由权重正交投影)"]
    Fp["Gate 2 相关性指纹\n(dedup::neutralized_values)"]

    Inputs --> Filter
    Filter --> RawDiag
    Filter --> Mad
    Mad --> Fw
    Fw --> Alpha
    Alpha --> Downstream
    Alpha --> Fp
```

### 3.2 有效截面过滤（`investable`）

在 [universe.rs](file:///data/projects/qsuite/crates/qsuite-eval/src/universe.rs#L50-L61) 中扩展 `investable` 判定：
- 既有条件：`member && risk == Some(RiskStatus::Normal) && signal.is_finite() && (!mode.grouped() || group != MISSING_GROUP)`；
- 当 `mode.uses_size()` 时，追加硬条件：当日 `CircCap` 行存在且 `circ_cap.is_finite() && circ_cap > 0.0`。

在当日有效截面 $I$ 上，定义对数流通市值：

$$x_i = \ln(1 + \text{circ\_cap}_i), \qquad i \in I$$

采用与 `qsuite-combine` 同款的数值稳定缩放标准化（先除以截面最大绝对值缩放，再求均值与总体标准差）：

$$z_i = \frac{x_i - \bar{x}}{\sigma_x}$$

若 $|I| < 3$ 或 $\sigma_x \le \epsilon$（固定常数 $\epsilon = 10^{-12}$），跳过市值回归步骤，退化为对应无市值模式（`market_size → market`，`sector_size → sector`，`industry_size → industry`）。

### 3.3 MAD 去极值缩尾（仅 `uses_size()` 生效）

在 `uses_size()` 模式下，对用于 OLS 回归的信号值 $\{s_i\}_{i \in I}$ 执行截面双边缩尾（不修改存量 `obs.signal` 切片，也不影响存量 4 种模式）：

1. 计算截面中位数与绝对中位差：
   $$m = \operatorname{median}_{i \in I}(s_i), \qquad \operatorname{MAD} = \operatorname{median}_{i \in I}(|s_i - m|)$$
2. 若 $\operatorname{MAD} > \epsilon$（$\epsilon = 10^{-12}$），取 $k = 5$（等价正态分布约 $3.37\sigma$）：
   $$s_i^{\text{win}} = \operatorname{clip}\bigl(s_i,\; m - 5 \cdot \operatorname{MAD},\; m + 5 \cdot \operatorname{MAD}\bigr)$$
3. 若 $\operatorname{MAD} \le \epsilon$（例如超过半数股票信号并列为常数），自动回退到当日有效截面 1% / 99% 线性插值分位数缩尾：
   $$s_i^{\text{win}} = \operatorname{clip}\bigl(s_i,\; q_{0.01},\; q_{0.99}\bigr)$$
   若 $q_{0.99} - q_{0.01} \le \epsilon$，则信号在主分布上为常数，直接输出中性化残差全 `0.0`。

### 3.4 小行业合桶与 Frisch-Waugh 两步 OLS 残差

设有效截面 $I$ 的分组映射 $g(i)$ 如下：
- `market_size`：所有 $i \in I$ 统一归入单组 `0`；
- `sector_size` / `industry_size`：统计当日各原始分组 $g$ 在 $I$ 中的股票数 $n_g$：
  - 将 $n_g < 3$ 的极小行业统一重映射为杂项桶 `MERGED_GROUP = MISSING_GROUP`；
  - 若合桶后杂项桶样本数 $0 < n_{\text{merged}} < 3$ 或 $|I| < 3$，则整体退化为全市场单截距（所有样本归入单组 `0`，与 `qsuite-combine` 规则严格一致）。

在最终分组 $G$ 上，分别计算信号与标准化市值的组内去均值残差：

$$\tilde{s}_i = s_i^{\text{win}} - \frac{1}{|I \cap g(i)|} \sum_{j \in I \cap g(i)} s_j^{\text{win}}, \qquad \tilde{z}_i = z_i - \frac{1}{|I \cap g(i)|} \sum_{j \in I \cap g(i)} z_j$$

计算共同市值斜率并取正交残差：

$$\text{denom} = \sum_{i \in I} \tilde{z}_i^2$$

- 若 $|I| < 3$ 或 $\text{denom} \le \epsilon$（$\epsilon = 10^{-12}$），退化为纯组内去均值：$\alpha_i = \tilde{s}_i$；
- 否则：
  $$\beta = \frac{\sum_{i \in I} \tilde{z}_i \tilde{s}_i}{\sum_{i \in I} \tilde{z}_i^2}, \qquad \alpha_i = \tilde{s}_i - \beta \tilde{z}_i$$

上述 $\alpha_i$ 同时供以下两个下游复用（通过 `qsuite-eval` 内共享的截面中性化内核统一实现，禁止双份拷贝）：
1. `sim::prepare_alpha`（主周期与 1/5/10 日 IC/RankIC、五分组单调性、模拟组合初始权重、Top5%/Top10% 头部超额）；
2. `dedup::neutralized_values`（Gate 2 相关性排斥圈指纹 `factor_fingerprints` 与精确相关面板）。

### 3.5 组合权重截断循环（`sim::truncate`）的两步正交投影

在 [sim.rs](file:///data/projects/qsuite/crates/qsuite-eval/src/sim.rs#L91-L144) 的最多 5 轮权重截断重分配循环中，权重满足 $w_i \in [-\tau, \tau]$（天然有界），因此**不做 MAD 缩尾**。设锁定集合 $C = \{i \in I \mid \text{capped}[i]\}$，自由集合 $F = I \setminus C$。每轮截断后，保持锁定权重 $w_i\;(i \in C)$ 不动，对自由权重执行精确两步正交投影：

1. **组内均值校正**（与现有 `means.demean(obs, w, Some(&capped))` 等价，复用合桶分组 $g(i)$）：
   对每个存在自由股票的组 $g$，调整 $w_i\;(i \in F \cap g)$ 使整组权重和满足 $\sum_{i \in I \cap g} w_i = 0$。
2. **自由集合市值正交校正**：
   对自由集合内的标准化市值 $z_i$ 在各自组内自由子集 $F \cap g(i)$ 上去均值：
   $$\tilde{z}_{F,i} = z_i - \frac{1}{|F \cap g(i)|} \sum_{j \in F \cap g(i)} z_j, \qquad i \in F$$
   计算投影系数并更新自由权重：
   $$c = \frac{\sum_{i \in I} w_i z_i}{\sum_{i \in F} \tilde{z}_{F,i}^2}, \qquad w_i \leftarrow w_i - c \cdot \tilde{z}_{F,i}\;(i \in F)$$
   若 $\sum_{i \in F} \tilde{z}_{F,i}^2 \le \epsilon$，跳过第二步仅保留第一步组内中性校正。

**代数正交性验证**：
- 因每个组内 $\sum_{i \in F \cap g} \tilde{z}_{F,i} = 0$，第二步不改变任何分组的权重和（仍严格为 $0$）；
- 更新后总市值暴露为：
  $$\sum_{i \in I} w'_i z_i = \sum_{i \in I} w_i z_i - c \sum_{i \in F} \tilde{z}_{F,i} z_i = \sum_{i \in I} w_i z_i - c \sum_{i \in F} \tilde{z}_{F,i}^2 = 0$$
  （其中 $\sum_{i \in F \cap g} \tilde{z}_{F,i} z_i = \sum_{i \in F \cap g} \tilde{z}_{F,i}^2$ 由组内均值常数项与零均值向量正交直接得出）。整个投影保持 $O(N)$ 时间复杂度与零稠密矩阵分配。

### 3.6 退化边界汇总

| 退化场景 | 判定条件 | 降级行为 |
| --- | --- | --- |
| 流通市值缺失或非正 | `circ_cap` 无列 / 非有限 / `<= 0.0` | 该证券当日不进入有效截面 $I$ |
| 有效样本过少 | $\|I\| < 3$ | 退化为全市场单截距去均值，跳过市值回归 |
| 市值方差坍缩 | $\sigma_x \le 10^{-12}$ 或 $\sum \tilde{z}_i^2 \le 10^{-12}$ | 跳过市值回归，仅执行组内去均值 |
| 小行业样本稀疏 | 原始行业 $n_g < 3$ | 并入杂项桶 `MISSING_GROUP`；若杂项桶仍 $< 3$ 则退化为全市场单截距 |
| MAD 坍缩（大量并列） | $\operatorname{MAD} \le 10^{-12}$ | 回退至 1% / 99% 分位数缩尾；若仍为常数则输出全 `0.0` |
| 截断循环自由市值退化 | $\sum_{i \in F} \tilde{z}_{F,i}^2 \le 10^{-12}$ | 跳过第二步市值校正，仅保持组内权重和为 0 |

### 3.7 原始风格诊断保留

`report.research.corr_size`、`corr_liq`、`corr_vol`（[research.rs](file:///data/projects/qsuite/crates/qsuite-eval/src/research.rs#L111-L150)）继续在**原始信号 `obs.signal`** 上计算，不切换为残差信号。由此研究员可在报告中同时观察「原始表达式原本偏小盘的程度」与「剥离行业和流通市值后的纯选股 Alpha」。

---

## 4. 缓存隔离、存储迁移与协议兼容性

### 4.1 缓存哈希天然隔离

以下三处哈希计算已完整序列化 `NeutralizeMode`，新增 3 个枚举变体后会自动落入全新的缓存键，与存量 4 种模式零冲突：
- 单因子评测哈希 `eval_v3`（[lib.rs](file:///data/projects/qsuite/crates/qsuite-eval/src/lib.rs#L64-L82)）
- 排斥圈指纹哈希 `fp_v2`（[dedup.rs](file:///data/projects/qsuite/crates/qsuite-eval/src/dedup.rs#L909-L934)）
- 面板缓存域键 `panel_v2`（[dedup.rs](file:///data/projects/qsuite/crates/qsuite-eval/src/dedup.rs#L890-L907)）

### 4.2 SQLite 逻辑 DDL 演进（`factor v24: size_neutralize_modes`）

- `studies.neutralize` 无表级 `CHECK` 约束，无需重建表；
- `mining_ranges.neutralize` 在 `schema_v23.sql`（[schema_v23.sql](file:///data/projects/qsuite/crates/qsuite-factor-store/src/schema_v23.sql#L13)）中存在 `CHECK (neutralize IN ('none', 'market', 'sector', 'industry', 'subindustry'))`，需通过 `disable_foreign_keys: true` 无损重建表。

实施前须在迁移逻辑（Rust 侧）执行前置校验：若 `mining_ranges` 中存在 `neutralize = 'subindustry'` 的历史脏行，则**显式报错阻断升级**，避免静默丢弃或篡改历史口径。

```sql
-- Migration v24: size_neutralize_modes (disable_foreign_keys: true)
-- 重建 mining_ranges 前先删除引用它的触发器，避免 RENAME 校验失败
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;

CREATE TEMP TABLE saved_mining_range_seq AS
    SELECT seq FROM sqlite_sequence WHERE name = 'mining_ranges';

CREATE TABLE mining_ranges_new (
    id                       INTEGER PRIMARY KEY AUTOINCREMENT,
    market                   TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    bar_interval             TEXT NOT NULL DEFAULT '1d' CHECK (bar_interval IN ('15m', '1h', '4h', '1d')),
    fee_bps                  REAL NOT NULL DEFAULT 0.0 CHECK (fee_bps >= 0.0),
    name                     TEXT NOT NULL UNIQUE,
    description              TEXT NOT NULL DEFAULT '',
    universe                 TEXT NOT NULL,
    benchmark                TEXT NOT NULL,
    min_list_days            INTEGER NOT NULL DEFAULT 60 CHECK (min_list_days >= 0),
    neutralize               TEXT NOT NULL CHECK (neutralize IN (
        'none', 'market', 'sector', 'industry', 'market_size', 'sector_size', 'industry_size'
    )),
    exec_price               TEXT NOT NULL CHECK (exec_price IN ('open', 'vwap')),
    start_date               TEXT NOT NULL,
    end_date                 TEXT NOT NULL,
    status                   TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'archived')),
    accepted_expr_generation INTEGER NOT NULL DEFAULT 0,
    created_at               TEXT NOT NULL,
    updated_at               TEXT NOT NULL,
    CHECK (start_date <= end_date)
);

INSERT INTO mining_ranges_new(
    id, market, bar_interval, fee_bps, name, description, universe, benchmark,
    min_list_days, neutralize, exec_price, start_date, end_date, status,
    accepted_expr_generation, created_at, updated_at
)
SELECT
    id, market, bar_interval, fee_bps, name, description, universe, benchmark,
    min_list_days, neutralize, exec_price, start_date, end_date, status,
    accepted_expr_generation, created_at, updated_at
FROM mining_ranges;

DROP TABLE mining_ranges;
ALTER TABLE mining_ranges_new RENAME TO mining_ranges;

UPDATE sqlite_sequence
SET seq = max(seq, coalesce((SELECT seq FROM saved_mining_range_seq), 0))
WHERE name = 'mining_ranges';
DROP TABLE saved_mining_range_seq;

CREATE INDEX idx_mining_ranges_market ON mining_ranges(market, status, id DESC);
CREATE INDEX idx_mining_ranges_status ON mining_ranges(status, id DESC);
CREATE INDEX idx_mining_ranges_universe ON mining_ranges(universe, status);

-- 重建与 schema_v23.sql 完全一致的 4 个触发器
CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_insert
AFTER INSERT ON mining_range_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.range_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_update
AFTER UPDATE OF status ON mining_range_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.range_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_delete
AFTER DELETE ON mining_range_factors
WHEN OLD.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = OLD.range_id;
END;

CREATE TRIGGER trg_factors_accepted_expr_update
AFTER UPDATE OF expr_toml, expr_hash ON factors
WHEN OLD.kind = 'expr'
 AND (OLD.expr_toml != NEW.expr_toml OR OLD.expr_hash != NEW.expr_hash)
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT study_id FROM study_factors WHERE factor_id = NEW.id AND status = 'accepted');
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT range_id FROM mining_range_factors WHERE factor_id = NEW.id AND status = 'accepted');
END;
```

*(注：重建 `mining_ranges` 前须先删除 `mining_range_factors` 与 `factors` 上引用 `mining_ranges` 的 4 个代际触发器并在重建索引后原样恢复；`mining_range_factors`、`mining_runs`、`gru_mining_runs`、`factor_eval_tasks` 与 `jobs` 仅持有指向 `mining_ranges(id)` 的外键，迁移提交前须执行 `PRAGMA foreign_key_check` 校验零违例。)*

### 4.3 Worker 协议版本兼容性

`NeutralizeMode` 经 `ComputeRequest` / `WireFingerprint`（[frame.rs](file:///data/projects/qsuite/crates/qsuite-worker-proto/src/frame.rs#L121)、[protocol.rs](file:///data/projects/qsuite/crates/qsuite-worker-proto/src/protocol.rs#L1331)）在控制面与 `qworker` 间序列化传输。实施时须将 `PROTOCOL_VERSION`（[lib.rs](file:///data/projects/qsuite/crates/qsuite-worker-proto/src/lib.rs#L23)）从 **`25` 递增至 `26`**，部署时保持 `qsuited` 与所有 `qworker` 节点同版升级，防止旧版节点无法反序列化新增枚举值。

---

## 5. 跨层改动清单（全链路收口）

| 层 / 文件路径 | 核心变更职责 |
| --- | --- |
| `crates/qsuite-factor-types/src/eval.rs` | `NeutralizeMode` 新增 `MarketSize` / `SectorSize` / `IndustrySize`；新增 `NeutralizeGroupLevel`、`uses_size()`、`requires_stock_universe()`、`group_level()`；`validate_mode` 改用 `requires_stock_universe()` |
| `crates/qsuite-factor-types/src/mining.rs` | `MineEvalConfig::to_eval_config` 中 `AllEtf` 校验改用 `requires_stock_universe()` |
| `crates/qsuite-factor-types/src/gru.rs` | GRU 配置校验中 `AllEtf` 判据改用 `requires_stock_universe()` |
| `crates/qsuite-data-engine/src/simulation.rs` | `obs_groups` 构建改为按 `mode.group_level()` 映射（`SectorSize → sector_group`、`IndustrySize → industry_group`、`MarketSize → MISSING_GROUP`） |
| `crates/qsuite-eval/src/universe.rs` | `Observation<'a>` 透传当日 `circ_cap` 行切片（`Option<&'a [f64]>` 或仅 `uses_size` 填充）；`investable` 增加流通市值有限且 `> 0.0` 过滤 |
| `crates/qsuite-eval/src/neutralize.rs`（新增）及 `sim.rs` / `dedup.rs` | 抽象共享的截面中性化内核（MAD 缩尾、1%/99% 分位数回退、小行业合桶、Frisch-Waugh 两步 OLS 残差、`truncate` 两步正交投影），统一服务 `sim::prepare_alpha`、`sim::truncate` 与 `dedup::neutralized_values`；存量 4 模式保持原路径 `bit-exact` |
| `crates/qsuite-worker-proto/src/lib.rs` | `PROTOCOL_VERSION` 由 `25` 递增至 `26` |
| `crates/qsuite-factor-store/src/schema_v24.sql` & `store.rs` | 新增 `factor v24` 迁移文件并在 `FACTOR_MIGRATIONS` 注册，执行 `'subindustry'` 前置检查与 `PRAGMA foreign_key_check` |
| `crates/qsuite-factor-store/src/store/mining_ranges.rs` & `study.rs` | `AllEtf` 校验改用 `requires_stock_universe()` |
| `crates/qsuite-mining/src/prompt.rs` | 核查并按需在评测口径上下文中准确说明 `market_size` / `sector_size` / `industry_size` 语义，避免引导 LLM 重复手写冗余市值剥离或误判口径 |
| `bins/qsuite/src/research.rs` | 同步 CLI `--neutralize` 参数帮助文案，确保新枚举透传与错误提示清晰 |
| `web/src/components/studyLabels.ts` | 新增词典：`market_size: '全市场+市值'`、`sector_size: '一级行业+市值'`、`industry_size: '细分行业+市值'` |
| `web/src/components/miningSettings.ts`、`MiningRangeModal.tsx`、`NewStudyModal.tsx`、`MiningSettingsCard.tsx`、`JobConfigForm.tsx` | 选项列表接入 3 个新模式；`all-etf` 下统一禁用全部 5 个股票专属模式（含 `market_size`）；表单/详情文案由写死的「行业中性化」统一改为「中性化方式」，避免与 `market_size` / `sector_size` 语义冲突 |
| `scripts/check-invariants.py` | 核查是否存在硬编码中性化枚举集合，若有则同步收口 |

---

## 6. 关键架构取舍（Design Rationale）

1. **为何在评测层内置 `*_size`，而非仅靠 DSL 算子或 Gate 1 `corr_size` 门禁？**
   - 仅加 Gate 1 `corr_size` 门禁而无中性化机制会错杀换手率、波动率等天然与市值相关的优质原料字段；
   - 在评测层内置 `market_size` / `sector_size` / `industry_size` 可在统一口径下彻底剔除市值线性暴露对 IC、模拟组合与 Gate 2 排斥圈的污染，无需依赖 LLM 自行凑出低市值暴露表达式，且与下游 `qsuite-combine` 的 `label_neutralize = "sector_size"` 无缝对齐。
2. **为何在 OLS 前固定采用 MAD（$k=5$，退化 1%/99% 分位数）缩尾，而非无去极值直接 OLS 或强行 Rank-Gauss？**
   - 纯行业 `demean` 的异常值仅在单个行业内产生常数平移，不跨行业污染且不影响组内排序；而行业+市值 OLS 由全市场共享同一个斜率 $\beta$，单只股票异常值（如分母趋零的估值比）会拉偏全部行业的残差与 RankIC；
   - 强行先做 Rank-Gauss 会抹平原始因子的非线性尾部幅度信息（等价于强制套一层 `cs_rank`）；MAD（$k=5$）缩尾兼顾机构标准稳健性与幅度信息保留，并在 `MAD = 0`（大量并列）时安全回退至 1%/99% 分位缩尾。
3. **为何统一采用 `ln(1 + circ_cap)` 与 `qsuite-combine` 同源，而非同时引入 `total_mv` / `free_cap`？**
   - 单一市值代理口径确保挖掘靶场、单因子研究暴露 `corr_size` 与 LightGBM `label_neutralize = "sector_size"` 定义完全一致，避免跨环节口径偏移与枚举膨胀；且 `EvalConfig::data_request` 已默认加载 `CircCap`，实现零额外行情 I/O。
4. **为何在 `sim::truncate` 循环内执行两步正交投影，而非截断后跳过市值校正？**
   - 截断重分配会将单票超额权重摊回自由集合，若仅恢复行业均值而不恢复市值正交性，最终模拟持仓在重仓头部股票时会重新引入系统性市值偏离；利用组内自由去均值后的 $\tilde{z}_{F,i}$ 可在不破坏组和为 0 的前提下以 $O(N)$ 精确恢复市值中性。
5. **为何保留 `report.research.corr_size` 在原始信号上计算？**
   - 若改用残差信号计算，`corr_size` 会恒接近 `0`，丧失诊断价值；保留原始信号相关性可同时看清「因子原本是否押小盘」与「去市值后的纯选股 Alpha」。

---

## 7. 验收基线与回退策略

### 7.1 数学正确性单元测试（`qsuite-eval`）

1. **稠密矩阵 OLS 对照**：构造含多行业、跨量级流通市值与正常信号的合成截面，将 `market_size` / `sector_size` / `industry_size` 输出与显式构造哑变量矩阵 + `log1p(circ_cap)` 的多元 OLS 残差比对，最大绝对误差 $\le 10^{-12}$。
2. **极端离群值与 MAD 坍缩**：
   - 插入单只 `1e8` 异常信号股，验证 MAD 缩尾后其余正常样本的市值斜率 $\beta$ 与无异常点基准接近、不被单点拉崩；
   - 构造超过 50% 股票值相等的稀疏截面（`MAD = 0`），验证正确触发 1%/99% 分位数缩尾回退，且全常数截面对照输出全 `0.0`。
3. **退化路径覆盖**：验证小行业（$< 3$ 股）合桶、杂项桶仍不足 3 股退化为全市场单截距、零市值方差退化为纯行业去均值、缺失/非正 `circ_cap` 证券被排除出有效截面。
4. **截断投影正交性**：触发 `sim::truncate` 多轮截断后，校验每个含自由股行业的权重和及全截面总市值暴露 $\sum w_i z_i$ 均满足绝对值 $\le 10^{-12}$。
5. **存量模式回归**：`none` / `market` / `sector` / `industry` 既有输出、指纹及哈希 100% `bit-exact` 不变。

### 7.2 跨层集成测试与门禁

1. **校验拦截**：`all-etf` 拒绝 `market_size` / `sector_size` / `industry_size`；`crypto` 拒绝除 `none` 外全部模式。
2. **Schema 迁移**：基于 `factor v23` 存量快照升级至 `v24`，验证记录零丢失、`sqlite_sequence` 对齐、`PRAGMA foreign_key_check` 零违例，且存在 `'subindustry'` 脏行时显式报错阻断。
3. **端到端链路**：
   - 创建 `MiningRange(neutralize = "sector_size")` → 执行评测与挖掘 → 校验 `factor_evals`、`factor_fingerprints` 生成独立哈希缓存且不污染同区间 `sector` 缓存；
   - 创建 `Study(neutralize = "sector_size")` → 执行因子同步与多段评测；
   - 核对 `report.research.corr_size` 仍反映原始信号与 `log1p(circ_cap)` 的秩相关。
4. **前端与全量 QA**：验证词典完备性、ETF 下拉禁用与 `neutralize` 文案统一；实施阶段须通过 `./scripts/qa-check.sh all`。

### 7.3 回退策略

- 在未创建 `market_size` / `sector_size` / `industry_size` 靶场或课题前，代码回退完全平滑，存量 4 模式数据与缓存不受影响；
- 若已创建新模式靶场并需回退至旧版本，先归档对应新模式靶场并确保无在途任务，再同步回退 `qsuited` 与 `qworker` 至匹配 `PROTOCOL_VERSION = 25` 的版本。
