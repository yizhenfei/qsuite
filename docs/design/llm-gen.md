# LLM 驱动的盲测因子自动挖掘与去重设计

> **部分设计已被替代**。旧命令、凭据示例与调度流程以[远程 CLI](external-repo-cli.md)、[主节点配置](../../qsuited.toml.example)、[控制面与恢复](control-plane-and-recovery.md)为准。历史示例仅供追溯。

本文档定义由 `qfactor` 驱动的外部大语言模型（如 DeepSeek 等 OpenAI-compatible 接口）自动化因子挖掘与去重系统的架构方案，涵盖**信息防火墙与盲测遮罩规范**、**四维评测准入门槛（Gate 1）**、**两阶段截面相关性去重引擎（Gate 2）**、**SQLite Schema 增量设计**、**CLI 交互接口**及**分阶段开发计划**。

因子语法与公式指纹遵循[因子表达与计算设计](factor-compute.md)，模拟流程与指标公式遵循[因子评测设计](factor-eval.md)，基础表结构与 CLI 规范遵循[因子存储与命令行工具 qfactor 设计](factor-store.md)。

## 设计状态与变更约定

本文保留自动挖掘与去重的设计依据。

---

## 1. 定位、核心原则与模块边界

### 1.1 核心设计原则

1. **`qfactor` 作为唯一状态机与信息防火墙**：研究循环完全由本地 `qfactor` 进程驱动，外部 LLM 仅作为无状态的“公式生成器”，通过受控接口接收脱敏上下文并输出候选因子表达式，无法直接访问本地文件系统、数据库或任意评测命令。
2. **彻底盲测（Blind Alpha Discovery）**：外部 LLM 仅知道自己在为“横截面股票排序策略”设计日频因子，**严禁向其暴露目标市场、具体股票池、回测起止年份、池内绝对股票数及任何验证集/测试集信息**，从根源阻断大模型调用预训练记忆对特定指数或历史风格进行事后拟合。
3. **先质检、后去重**：绝大多数生成因子会止步于语法检查或训练集质量门槛；将相关性去重放在 Gate 1 通过之后，既大幅降低去重开销，又能保留 `rejected` 记录用于 `expr_hash` 拦截与迭代负样本反馈。
4. **网络与计算分层隔离边界**：`qsuite-factor`、`qsuite-eval` 与 `qsuite-factor-store` 继续保持 100% 离线、无网络依赖；通用大模型 HTTP / Codex CLI 客户端封装在零领域耦合的 `crates/qsuite-llm-client` 中，Prompt 组装、信息遮罩与研究循环编排封装在 `crates/qsuite-mining` 中。

### 1.2 Workspace 模块增量划分

| Crate 路径 | 类型 | 依赖的内部包 | 新增职责说明 |
| --- | --- | --- | --- |
| `crates/qsuite-factor` | Library | `qsuite-core`, `qsuite-store` | 新增 AST 复杂度度量（节点数、嵌套深度、参数数），提供纯 DSL 元数据（字段、算子签名与类型规则）供脱敏上下文组装复用。 |
| `crates/qsuite-eval` | Library | `qsuite-core`, `qsuite-store`, `qsuite-factor` | 新增截面标准化 Rank 指纹提取器（抽样 `i8` 量化）与两阶段相关性去重引擎（内存粗筛 + 全量严格交集精算），纯离线运行。 |
| `crates/qsuite-factor-store` | Library | `qsuite-core`, `qsuite-factor`, `qsuite-factor-types`, `qsuite-storage` | SQLite Schema 升级，维护 `factor_fingerprints`、`mining_runs`、`mining_attempts` 与 `mining_messages` 表及匿名摘要查询接口，零计算引擎与网络依赖。 |
| `crates/qsuite-llm-client` | Library | 无（零内部领域依赖） | OpenAI-compatible HTTP 客户端（复用 `ureq`）、Codex CLI 子进程客户端、Token 用量与 `LlmConfig` 校验。 |
| `crates/qsuite-mining` | Library | `qsuite-core`, `qsuite-data-engine`, `qsuite-factor`, `qsuite-eval`, `qsuite-factor-types`, `qsuite-factor-store`, `qsuite-llm-client` | 信息防火墙与脱敏上下文组装器、结构化输出解析与自动修复、Gate 0/1/2 裁决、单主窗口探测与研究循环编排器。 |
| `bins/qfactor` | Binary | 上述全部库 crate | 新增 `qfactor dedup` 与 `qfactor mine` 子命令，仅保留 CLI 参数解析、配置加载与终端报告输出。 |

---

## 2. 信息防火墙与盲测遮罩规范

为了防止外部 LLM 从直接上下文或旁路反馈中反推出市场、股票池或回测区间，所有发往外部模型的数据必须经过 `qsuite-mining` 的**白名单序列化器**，未在白名单内的字段在类型系统层面不可进入 Prompt。

### 2.1 上下文白名单（允许发送给 LLM）

1. **纯 DSL 能力规范**：
   - 仅提供通用字段定义（`open`、`high`、`low`、`close`、`volume`、`amount`、`vwap`、`cap`、`circ_cap` 等）、算子签名、类型推导规则与 TOML 语法示例。
   - **严格剔除** `qfactor capabilities` 中的 `Environment`（本地路径）、`DataStoreReport`（日期范围、交易日年份、可用指数列表）与 `EvalOptions`（具体股票池、本金、中性化配置）。
2. **抽象任务描述**：
   - 仅声明：“为日频横截面股票排序策略设计新因子，追求统计显著的截面排序预测力、分组单调性、低换手稳定性以及与已有因子的低相关性。”
   - 不出现“A 股”“沪深300”“中证500/1000”“涨跌停”“申万行业”等任何市场或指数专有名词。
3. **客观的库内覆盖统计（`LibraryCoverageStats`）与任务级可选策略（`llm.extra_prompt`）**：
   - 系统层坚持“机制与策略分离”原则：不再固化预设探索方向，也不再把几十条历史有效公式塞进 Prompt 造成锚定效应。
   - 每次 `mining_run` 启动时，解析当前全部 `accepted` 因子的 AST，提供纯客观的已入库总数 `accepted_count` 以及各允许字段、各允许算子的使用因子计数（含 `0` 次项）。
   - 任务可通过 `llm.extra_prompt` 传入探索偏好。配置[风格准入](mining-style-exposure.md#单因子准入)时，开场提示词展示生效的市值和波动率相关限制。
4. **高频重复 / 已拒绝黑名单（`Avoid-List`）**：
   - `mining_run` 启动时从历史 `mining_attempts` 与 `factors(rejected)` 提取 `hash_dup` 次数最高及近期被拒的表达式摘要（配置项 `llm.rejected_avoid_limit`，默认 `20`，设为 `0` 可关闭），仅附带 180 字符公式预览、失败类别与重复次数，严禁包含任何数值指标或 `status_note`。
5. **连续多轮对话与直白脱敏反馈**：
   - **1 次 `mining_run` = 1 场纯追加（append-only）的连续多轮对话**：Round 1 发送 `System Message`（含 6 种反馈语义说明与 `snake_case` 因子命名规则）与开场 `User Message`；Round 2 起仅追加上一轮的 `assistant` 回复与本轮按 `candidate_index` 对齐的脱敏裁决结果，最大化单次 run 内的前缀缓存命中率。
   - **新 `mining_run` 轻装重启**：不回放上一次 run 的对话历史，直接基于最新数据库统计与黑名单开启新对话；同一 `mining_run` 的 `--resume <run_id>` 则从该 run 的历史 `mining_attempts` 还原已完成轮次继续对话。
   - **6 种直白脱敏裁决结果**：
     - `accepted`：通过全部质检与去重，落盘入库，并按 `^[a-z][a-z0-9_]*$` 校验落盘 LLM 提出的因子名（重名自动加 `_2` 等短后缀，`rejected` 因子不占名）与 `description`（`hypothesis`）；
     - `quality_failed` 提供 `coverage` / `stability` 定性分桶（`low`/`medium`/`high`）和 `failed_checks` 未通过项列表。`style_failures` 记录触发的风格限制，隐藏实测暴露数值。
     - `too_correlated`：直接附带全库中被撞因子的 180 字符 `conflict_expr_preview` 与 `correlation` 定性分桶，100% 覆盖全库；
     - `exact_duplicate`：附带 `previous_status`（`accepted` 或 `rejected`）；
     - `too_complex`：附带超限项 `reasons`；
     - `syntax_or_type_error`：附带 `qsuite-factor` 的精确静态报错 `error`，不再发起独立的 Repair HTTP 请求，由模型在下一轮自主决定是否修复重提或换新思路。

### 2.2 信息黑名单（严禁离开本地进程）

- 任何验证集（Val）与测试集（Test）的起止日期、评测指标与通过状态；
- 训练集（Train）的具体起止年份、目标股票池代码（`universe`）、股票池绝对数量（`avg_pool_count`）；
- 任何个股代码、行情序列、逐日收益率明细、分年度明细与原始 `detail_json`。

### 2.3 防火墙审计机制

`qfactor mine` 必须提供 `--dry-run` 模式：不发起任何网络请求，直接将组装完成的 System Prompt 与 User Prompt 打印至 `stdout`（或写入指定文件），供研究者在正式接入外部 API 前人工核验零信息泄露；同时在单元测试中对脱敏输出做黑名单关键字断言（如池代码、日期格式、路径片段均不得出现）。

---

## 3. 端到端研究循环与状态流转

每轮迭代默认采用**小批量生成**（`batch_size = 5 ~ 8` 个候选因子），既摊薄 System Prompt 的 Token 成本，又能利用矩阵乘法批量去重。

```text
[1. 组装连续多轮对话上下文] (Round 1: DSL 规范 + 可选 extra_prompt + 客观库统计 + 黑名单；Round 2+: 纯追加上轮回复与本轮脱敏反馈)
        │
        ▼
[2. 调用 LLM API] (OpenAI-compatible 多轮对话，要求返回含 name/hypothesis/expr_toml 的 JSON)
        │
        ▼
[3. Gate 0：本地静态检查、复杂度限制与语法去重]
        ├── 解析 / 类型报错 ──► 记录 syntax_or_type_error（附精确 error 交由下轮模型自主决定修复或放弃）
        ├── AST 复杂度超限 ──► 记录 too_complex，丢弃
        └── expr_hash 命中已有库（含 rejected）──► 记录 exact_duplicate(previous_status)，跳过回测
        │
        ▼
[4. Gate 1：训练集评测与四维质量裁决] (仅跑 Train 区间)
        ├── 若 rank_ic_mean < 0 且开启 auto_flip_sign ──► 取反表达式复核 expr_hash 并重判
        ├── 最终方向的风格暴露未通过 ──► 写入 mining_attempts 并反馈 style_failures
        └── 其他质量检查未通过 ──► 依候补规则保留因子并反馈失败原因
        │
        ▼
[5. Gate 2：两阶段相关性去重] (仅与 Train 同口径 accepted 库比对)
        ├── 撞车 ──► 默认写入 factors(rejected, "dup of #<id>")；
        │            若开启优胜劣汰且显著优于旧因子 ──► 新因子 accepted，旧因子降级
        └── 通过 ──► 写入 factors(accepted) + factor_evals + factor_fingerprints
        │
        ▼
[6. 预算检查] (轮数 / Token 上限) ──► 下一轮或结束
```

### 3.1 结构化响应协议

要求 LLM 返回严格 JSON（支持 OpenAI `response_format` JSON 模式，并兼容去除 Markdown 代码块包裹的容错解析）：

```json
{
  "candidates": [
    {
      "hypothesis": "量价背离下的短期流动性冲击均值回归",
      "expr_toml": "expr = \"-cs_rank(ts_corr(close, volume, 10))\"",
      "parent_refs": ["F012"]
    }
  ]
}
```

- `parent_refs` 为可选的匿名编号列表；若存在，`qfactor` 在入库时自动将其反向映射回真实的 `factors.id` 并写入 `factor_parents` 谱系表（不向 LLM 暴露真实 ID）。

### 3.2 反向因子自动处理（`auto_flip_sign`）

LLM 经常提出经济直觉正确但符号相反的表达式。开启 `auto_flip_sign = true`（默认开启）时：
- 若原始表达式在训练集上 `rank_ic_mean < 0` 且 `|rank_ic_mean|` 达到门槛，系统自动构造取反表达式 `-(<raw_expr>)`，重新计算规范化 `expr_hash` 检查是否与库内已有因子冲突；
- 无冲突则直接以取反后的表达式执行一次完整评测与 Gate 1 / Gate 2 裁决，避免误杀高质量反向因子。

---

## 4. 评测准入门槛（Gate 0 & Gate 1）

普通任务与[定向提案](targeted-llm-mining-proposals.md)都将任务、站点与靶场的风格限制取交集。普通任务在提交的写事务中复核站点配置和靶场，期间若发生变化则返回冲突。试运行和实际运行使用同一组阈值，主评、探窗和表达式重评按最终信号方向检查。以下为股票池任务的配置示例。

```toml
[eval]
# 仅限训练集区间，严禁配置验证集或测试集日期
start_date = "2018-01-01"
end_date = "2022-12-31"
universe = "000905.SH"
min_list_days = 60
neutralize = "sector"
exec_price = "open"
truncation = 0.08
decay = 0
booksize = 10000000.0
ic_horizon = 1

[complexity_gate]
max_ast_nodes = 64
max_ast_depth = 10
max_params = 6

[quality_gate]
auto_flip_sign = true
# 1. 有效性与可交易底线
min_coverage_ratio = 0.70          # avg_pool_count / 股票池日均有效总数
min_ic_periods = 200               # 显式值不随主周期折算，false 关闭
max_limit_up_blocked_ratio = 0.05  # 涨停拒买阻塞比例上限
# 2. 信号预测力与显著性
min_rank_ic_mean = 0.020
min_rank_ic_ann_ir = 1.20
min_rank_ic_t_stat = 2.50
min_monotonicity_corr = 0.80       # 五分组单调性相关系数
# 3. 组合收益与换手性价比
min_ir = 1.00
min_fitness = 1.00
min_margin_bps = 5.0               # 单次换手边际收益（覆盖交易成本底线）
max_two_sided_turnover = 1.20      # 可选上限，防止极端高频噪声
# 4. 自然年和自然月稳定性，false 关闭，省略则继承靶场
min_positive_year_ratio = 0.75     # 正超额年份占比
max_single_year_pnl_share = 0.50   # 单年最大超额贡献占比上限
# min_positive_month_ratio = 0.60  # 正超额月份占比下限
# max_single_month_pnl_share = 0.40 # 单月正超额贡献占比上限

[style_gate]                       # 可选，省略时继承站点和靶场限制
min_corr_vol = -0.15
max_corr_vol = 0.30
max_abs_corr_size = 0.20

[dedup_gate]
max_abs_rank_corr = 0.60           # 相关性去重阈值
coarse_margin = 0.10               # 粗筛缓冲带：>= 0.50 进入精算
sample_days = 60                   # 抽样指纹交易日数
low_coverage_fallback = 0.50       # 覆盖率低于此值直接跳过粗筛进入精算
allow_replace = false              # 默认严格拒绝；开启后按下方条件优胜劣汰
replace_min_fitness_gain = 0.20    # 替换旧因子需 fitness 提升 >= 20%
replace_max_turnover_ratio = 1.10  # 且换手不超过旧因子的 1.1 倍
```

---

## 5. 两阶段相关性去重引擎（Gate 2）

去重的核心指标为：**同一训练集区间、同一股票池与同一中性化口径下，逐交易日计算中性化后截面信号 $\alpha^{(1)}_{i, t}$ 的 Spearman 秩相关系数 $\rho_t$，再取时序均值绝对值 $|\bar{\rho}|$**。

### 5.1 第一阶段：抽样 `i8` 指纹内存粗筛

为避免因子库扩大到数千个后逐对重算排序成为瓶颈：
1. **固定抽样日网格**：根据 `(start_date, end_date, sample_days)` 确定性地等间隔选取 $T'$ 个交易日（默认 `60` 天，覆盖训练集全周期），并对全局股票全集按有序 `security_id` 建立固定列索引 $N$。
2. **截面 Rank 标准化与 `i8` 量化**：
   - 在每个抽样日 $t$ 的可投资集合 $\mathcal{U}_{t-1}$ 上，对中性化后的信号 $\alpha^{(1)}_{i, t}$ 计算平均秩并做零均值、单位方差标准化；不在 $\mathcal{U}_{t-1}$ 内的位置填 `0`。
   - 将标准化后的截面 Rank 线性映射并钳制到 `[-127, 127]` 的 `i8`（1 字节），单因子指纹体积约为 $60 \times 5000 \times 1\text{B} \approx 300\text{ KB}$（ZSTD 压缩落盘后更小），1000 个因子常驻内存仅约 `300 MB`。
3. **批量点积检索**：新因子提取抽样指纹后，与内存中已有 `accepted` 因子指纹矩阵逐日计算整数点积并归一化为余弦相似度均值 $|\hat{\rho}|$，筛选出满足以下任一条件的冲突候选集：
   - $|\hat{\rho}| \ge \theta_{\text{corr}} - \text{coarse\_margin}$；
   - 新因子或已有因子的抽样日平均覆盖率低于 `low_coverage_fallback`（防止低覆盖率因子因补 `0` 低估相关性）。

### 5.2 第二阶段：全量严格交集精算

仅对第一阶段命中的极少数候选冲突因子（通常 `0 ~ 5` 个），在完整训练集所有交易日上重新对齐**两者的共同有效交集** $\mathcal{U}^{(A)}_{t-1} \cap \mathcal{U}^{(B)}_{t-1}$，计算精确的逐日 Spearman 秩相关系数均值 $|\bar{\rho}|$，作为 Gate 2 最终裁决依据。

> 浮点隔离约定：指纹量化与相关系数计算位于 `qsuite-eval` 内部统计模块，遵循既有 `#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]` 局部边界，不触碰行情存储与记账路径。

---

## 6. 多重检验防护纪律（三段式数据切分）

即使对 LLM 实施了完美的信息遮罩，在训练集上持续迭代数百轮仍会引入**多重检验偏差（Multiple Testing Bias）**。工程上通过流程纪律建立三道防线：

1. **Train（训练集）**：`qfactor mine` 唯一允许使用的区间，负责驱动 Gate 1 与 Gate 2。
2. **Val（验证集）**：挖掘循环全程不可见；每攒够一批（如 `20 ~ 50` 个）`accepted` 因子，由研究者离线手动执行一次 `qfactor eval` 集中验收，剔除过拟合假阳性。
3. **Test（锁仓测试集）**：仅在最终多因子合成与策略回测前使用一次。

---

## 7. 数据库 Schema 增量设计（`user_version = 2`）

沿用 [factor-store.md](factor-store.md) 中的 `PRAGMA user_version` 单调迁移机制，在 `qsuite.db` 中增量新增三张表（不修改既有 `factors`、`factor_parents`、`factor_evals` 结构）：

```sql
-- 4. 因子抽样截面 Rank 指纹缓存表（用于快速去重粗筛）
CREATE TABLE factor_fingerprints (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    factor_id          INTEGER NOT NULL REFERENCES factors(id),
    fp_config_hash     TEXT NOT NULL,     -- 覆盖 data_latest_date / start / end / universe / neutralize / sample_days
    data_latest_date   TEXT NOT NULL,
    start_date         TEXT NOT NULL,
    end_date           TEXT NOT NULL,
    universe           TEXT NOT NULL,
    neutralize         TEXT NOT NULL,
    sample_days        INTEGER NOT NULL,
    security_count     INTEGER NOT NULL,
    coverage_ratio     REAL NOT NULL,
    fingerprint_zstd   BLOB NOT NULL,     -- ZSTD 压缩的 [sample_days * security_count] i8 矩阵
    created_at         TEXT NOT NULL,
    UNIQUE (factor_id, fp_config_hash)
);

CREATE INDEX idx_factor_fingerprints_cfg ON factor_fingerprints(fp_config_hash);

-- 5. LLM 挖掘会话主表
CREATE TABLE mining_runs (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    model              TEXT NOT NULL,
    endpoint           TEXT NOT NULL,
    config_hash        TEXT NOT NULL,
    config_toml        TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN ('running', 'completed', 'stopped', 'failed')),
    rounds_completed   INTEGER NOT NULL DEFAULT 0,
    total_generated    INTEGER NOT NULL DEFAULT 0,
    total_accepted     INTEGER NOT NULL DEFAULT 0,
    prompt_tokens      INTEGER NOT NULL DEFAULT 0,
    completion_tokens  INTEGER NOT NULL DEFAULT 0,
    started_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

-- 6. LLM 单次候选生成与裁决审计表
CREATE TABLE mining_attempts (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id             INTEGER NOT NULL REFERENCES mining_runs(id),
    round_no           INTEGER NOT NULL,
    candidate_index    INTEGER NOT NULL,
    factor_id          INTEGER REFERENCES factors(id),
    expr_hash          TEXT,
    hypothesis         TEXT,
    raw_expr_toml      TEXT NOT NULL,
    repair_count       INTEGER NOT NULL DEFAULT 0,
    outcome            TEXT NOT NULL CHECK (outcome IN (
                           'parse_error', 'type_error', 'complexity_exceeded',
                           'hash_dup', 'gate1_failed', 'gate2_dup', 'accepted'
                       )),
    diagnostic_json    TEXT NOT NULL,     -- 仅记录结构化裁决明细与脱敏诊断
    created_at         TEXT NOT NULL
);

CREATE INDEX idx_mining_attempts_run ON mining_attempts(run_id, round_no);
```

---

## 8. CLI 命令接口设计

在 `bins/qfactor` 中新增两个顶层子命令：

### 8.1 `qfactor dedup`（离线去重工具）

```bash
# 1. 为已有 accepted 因子批量构建/回填抽样 Rank 指纹
qfactor dedup build --universe 000905.SH --start 2018-01-01 --end 2022-12-31 --neutralize sector

# 2. 检查单个候选因子（文件 / stdin / 已有 ID）与当前 accepted 库的相关性
qfactor dedup check candidate.toml --universe 000905.SH --start 2018-01-01 --end 2022-12-31 --threshold 0.60

# 3. 审计现有 accepted 因子库内部的两两高相关冲突对
qfactor dedup audit --universe 000905.SH --start 2018-01-01 --end 2022-12-31 --threshold 0.60 --json
```

### 8.2 `qfactor mine`（LLM 盲测挖掘驱动器）

```bash
# 1. 防火墙审计模式：仅打印脱敏后的 Prompt，不发起网络请求
qfactor mine --config mine.toml --dry-run

# 2. 启动自动挖掘循环（API Key 仅从环境变量读取，默认 QSUITE_DEEPSEEK_APIKEY）
qfactor mine --config mine.toml --max-rounds 20 --max-accepted 10

# 3. 中断后续跑指定会话
qfactor mine --config mine.toml --resume 3
```

---

## 9. 开发计划

按项目约定采用两级结构（里程碑 `N*` / 节点 `N*.*`），每个节点生产代码变更控制在 **500 行以内**（不含注释与测试代码），每个节点交付前均需通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings` 与 `cargo test`。

### N1：截面 Rank 指纹与两阶段相关性去重引擎

#### [x] N1.1：`qsuite-eval` 截面 Rank 指纹提取与两阶段相关性计算

- **目标**：在 `qsuite-eval` 中实现抽样 `i8` 指纹提取、批量粗筛点积与全量严格交集 Spearman 精算核心能力。
- **范围**：
  - `crates/qsuite-eval/src/dedup.rs`（及 `lib.rs`）：
    - 定义 `FingerprintConfig`、`FactorFingerprint`、`DedupCandidate` 与 `CorrMatch` 数据结构；
    - 实现确定性等间隔抽样日选择、截面中性化后 Rank 标准化与 `i8` 量化编码；
    - 实现 `coarse_screen`（`i8` 矩阵点积 + 低覆盖率回退）与 `exact_rank_corr`（全区间严格有效交集 Spearman 时序均值）；
    - 编写离线单元测试：验证 `i8` 量化与精确 Rank Corr 误差 `< 0.005`、反号因子相关度绝对值一致、低覆盖率回退触发与缺失值交集对齐正确性。
- **验收**：离线单元测试覆盖上述全部边界场景，Workspace 静态检查与测试全绿。

#### [x] N1.2：`qsuite-factor-store` Schema v2 迁移与 `factor_fingerprints` 持久化

- **目标**：将 `qsuite.db` 升级至 `user_version = 2`，支持 `factor_fingerprints` 表的 ZSTD 压缩读写与配置哈希隔离查询。
- **范围**：
  - `crates/qsuite-factor-store/src/schema.sql`、`store.rs`、`types.rs`、`fingerprint.rs`（及 `tests.rs`）：
    - 实现 `user_version` 1 → 2 单事务增量迁移（向后兼容已有 v1 数据库）；
    - 实现 `upsert_fingerprint`、`list_accepted_fingerprints(fp_config_hash)` 与 `list_missing_fingerprint_factors`（结合 `flate2` 或 ZSTD 压缩二进制 BLOB）；
    - 编写单元测试覆盖 v1 → v2 迁移幂等性、指纹往返读写与不同 `fp_config_hash` 隔离性。
- **验收**：v1 旧库迁移测试与指纹读写测试通过，Workspace 静态检查与测试全绿。

#### [x] N1.3：`qfactor dedup` 子命令落地与存量因子库实测验收

- **目标**：在 `bins/qfactor` 暴露 `dedup build` / `dedup check` / `dedup audit` 三个离线命令，并在本地真实行情库完成端到端验收。
- **范围**：
  - `bins/qfactor/src/dedup.rs`、`lib.rs`、`report.rs`：
    - 接入 `qfactor dedup build`（为 `accepted` 因子批量补齐指纹）、`check`（支持文件 / `stdin` / ID 输入并输出 Top-K 冲突报告）与 `audit`（全库两两相关性扫描，支持 `--json`）；
    - 在本地存量因子库运行 `qfactor dedup build` 与 `audit`，核验耗时与相关性结果合理性。
- **验收**：CLI 离线集成测试通过，本地真实库实测无异常，Workspace 静态检查与测试全绿。

---

### N2：复杂度约束、准入门槛引擎与信息防火墙

#### [x] N2.1：`qsuite-factor` AST 复杂度度量与 `qsuite-llm` 准入裁决引擎

- **目标**：建立新库 crate `crates/qsuite-llm`，实现表达式复杂度检查（Gate 0）与配置化四维评测准入裁决（Gate 1）。
- **范围**：
  - `crates/qsuite-factor/src/ast.rs`、`typecheck.rs`：新增 `AstComplexity { nodes, depth, params }` 统计函数与纯 DSL 元数据导出辅助函数；
  - `Cargo.toml`、`crates/qsuite-llm/src/policy.rs`、`gate.rs`、`lib.rs`：
    - 定义 `MineConfig`、`Gate0Config`、`Gate1Config`、`Gate2Config` TOML 反序列化与合法性校验；
    - 实现 `evaluate_gate1(&FactorEvalReport, universe_avg_size, &Gate1Config)`，覆盖四维硬门槛与 `detail_json` 分年度稳健性判定，并输出结构化失败原因枚举（供脱敏反馈使用）。
- **验收**：单元测试覆盖各维度门槛边界、分年占比计算与反向因子翻转逻辑，Workspace 静态检查与测试全绿。

#### [x] N2.2：`qsuite-llm` 信息防火墙与脱敏上下文组装器

- **目标**：实现严格白名单的 Prompt 组装器、已有库匿名摘要生成器与相对化诊断反馈序列化器，确保零泄露。
- **范围**：
  - `crates/qsuite-llm/src/firewall.rs`、`prompt.rs`：
    - 从 `qsuite-factor` 纯 DSL 元数据生成系统提示词，严禁引入本地路径、日期、指数与交易制度名词；
    - 实现 `AnonymizedLibrary`（`F001..F040` 双向映射表，剥离原始名称与市场标签）与 `SanitizedFeedback`（仅含相对覆盖率、定性短板标签与匿名冲突编号）；
    - 编写零泄露单元测试：构造含真实指数代码（`000300.SH`、`000905.SH`）、起止日期、本地路径与绝对池数的输入，断言最终 Prompt 字符串中绝不包含任何黑名单信息。
- **验收**：零泄露测试与双向编号映射测试通过，Workspace 静态检查与测试全绿。

---

### N3：OpenAI-Compatible 客户端与 `qfactor mine` 研究闭环

#### [x] N3.1：`qsuite-llm` OpenAI-Compatible 客户端、响应解析与自动修复器

- **目标**：基于 workspace 现有 `ureq` 实现兼容 DeepSeek 等模型的 HTTP 客户端、JSON 候选解析与语法错误自动修复循环。
- **范围**：
  - `crates/qsuite-llm/src/client.rs`、`parser.rs`：
    - 定义 `LlmProvider` trait（便于离线单元测试注入 Mock 实现）与 `OpenAiCompatClient`（支持自定义 `base_url`、`model`、环境变量 API Key、超时与 429/5xx 指数退避重试，统计 `prompt_tokens` / `completion_tokens`）；
    - 实现结构化候选 JSON 解析（兼容 Markdown 代码块剥离）与最多 `max_repairs` 次语法/类型错误自动修复流程；
    - 编写全离线 Mock 测试覆盖正常生成、畸形 JSON 容错、报错自动修复成功与超次放弃。
- **验收**：离线 Mock 测试覆盖全部异常分支，Workspace 静态检查与测试全绿。

#### [x] N3.2：`qsuite-factor-store` 挖掘审计表与 `qsuite-llm` 研究循环编排器

- **目标**：落地 `mining_runs` / `mining_attempts` 持久化与完整的 `MineOrchestrator` 闭环调度（含预算控制、早停与断点续跑）。
- **范围**：
  - `crates/qsuite-factor-store/src/mining.rs`（及 `schema.sql`、`store.rs`）：实现 `mining_runs` 与 `mining_attempts` 的创建、增量更新与断点恢复查询；
  - `crates/qsuite-llm/src/orchestrator.rs`：串联 `Prompt → LLM → Gate 0 (复杂度 + expr_hash) → Gate 1 (Train 评测 + auto_flip_sign) → Gate 2 (两阶段去重 + 可选替换) → 入库与反馈`，支持最大轮数、最大入库数、Token 预算上限与连续无进展早停。
- **验收**：使用 Mock LLM + 最小离线行情夹具完成完整多轮闭环集成测试（覆盖语法修复、重复拦截、Gate 1 淘汰、Gate 2 撞车、成功入库与断点续跑），Workspace 静态检查与测试全绿。

#### [x] N3.3：`qfactor mine` CLI 接入、`--dry-run` 防火墙审计与实盘模型联调

- **目标**：在 `bins/qfactor` 中接入 `qfactor mine` 子命令，完成 `--dry-run` 审计与 DeepSeek API 的端到端小规模联调验收。
- **范围**：
  - `bins/qfactor/src/mine.rs`、`lib.rs`：解析 `--config`、`--dry-run`、`--max-rounds`、`--max-accepted`、`--resume`，支持优雅中断（捕获 `Ctrl+C` 落盘当前轮状态）与结构化轮次进度输出；
  - 编写 `--dry-run` 离线 CLI 测试与 `#[ignore]` 隔离的外部 API 联调探针；
  - 使用 DeepSeek API 在本地训练集上运行 `2 ~ 3` 轮小规模验收，核验零泄露、入库质量、去重指纹生成与审计日志完整性。
- **验收**：全 Workspace 通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings` 与 `cargo test`；`--dry-run` 审计零泄露；真实 DeepSeek 小规模联调成功产出并通过去重校验。
