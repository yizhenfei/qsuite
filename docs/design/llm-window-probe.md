# LLM 因子挖掘单主窗口跨尺度探测设计（Window Probe）

> **部分设计已被替代**。旧命令、凭据示例与调度流程以[远程 CLI](external-repo-cli.md)、[主节点配置](../../qsuited.toml.example)、[控制面与恢复](control-plane-and-recovery.md)为准。历史示例仅供追溯。

## 1. 背景与目标

在 LLM 自动因子挖掘的实际运行中（基于 Job 8 / Job 9 实测统计），约 **65%** 的候选因子止步于 `quality_gate`。其中相当一部分候选并非逻辑无效，而是 **LLM 写出了有效逻辑，但默认选择的时间窗口尺度不匹配**（例如将适合月频 `20d` 或季频 `60d` 的结构误设为 `5d`，导致换手率超标或年际稳定性不足）。

`window_probe` **不是一个 Gate（门槛）**，而是**因子衍生（Factor Derivation）**逻辑：它对未通过 `quality_gate` 但具备基本信号潜力的候选调整主窗口参数，衍生出的新候选同样需要完整经过 `quality_gate` 与 `dedup_gate` 裁决。

另一方面，如果对因子中的所有魔术数字做多参数细粒度网格搜索（如每个参数 10 档、$10^k$ 笛卡尔积），会引发严重的**多重检验过拟合（Data Snooping）**与算力爆炸，破坏盲测防火墙的设计初衷。

本方案采用克制的 **「单主窗口 × 5 档跨尺度探测（`5 / 20 / 60 / 120 / 250`）」** 机制：

1. **只救近达标候选**：默认参数已过 Gate 1 的候选零额外开销；数据质量不合格或无基本信号的噪声候选直接丢弃。
2. **严格单自由度**：仅当公式 `[params]` 中恰有 1 个被 `ts_*` 算子用作窗口的整型参数时触发，绝不做多参数笛卡尔积。
3. **跨经济周期探测 + 邻域高原护栏**：在周（`5`）、月（`20`）、季（`60`）、半年（`120`）、年（`250`）五个自然尺度上探测，并结合邻域同向支持校验，防止捡到孤立尖峰噪声。
4. **复用 `DataEngine` 批次列加载与并发池**：探测阶段独立成批执行，零重复读盘、并发受 `max_eval_concurrency` 封顶。
5. **保持盲测防火墙零泄露**：不向 LLM 暴露任何扫描细节或数值指标，仅在本地审计日志中记录探测溯源。

---

## 2. 配置项设计

在 `crates/qsuite-factor-types/src/mining.rs`（由 `crates/qsuite-mining` 重导出）中定义独立的 `[window_probe]`（`WindowProbeConfig`）配置节（不归属于 `quality_gate`，默认开启）：

```toml
[window_probe]
enabled = true
grid = [5, 20, 60, 120, 250]
require_neighbor_support = true
```

| 配置项 | 类型 | 默认值 | 校验与说明 |
| --- | --- | --- | --- |
| `enabled` | `bool` | `true` | 是否开启单主窗口跨尺度衍生探测 |
| `grid` | `Vec<i64>` | `[5, 20, 60, 120, 250]` | 探测窗口档位列表；每个值须在 `1..=252` 内，去重并按升序归一化；开启时不能为空 |
| `require_neighbor_support` | `bool` | `true` | 是否要求优胜尺度至少有一个相邻已测尺度保持同向信号（防孤立尖峰过拟合） |

- 前端 `NewJobModal` 可在高级选项中暴露 `启用窗口尺度衍生探测` 开关（默认勾选），其余参数保持默认值或通过 TOML 模式微调。

---

## 3. 触发条件与单主窗口识别

### 3.1 候选触发条件（需同时满足）

在常规 Gate 1 评测完成后，对未通过 Gate 1（`!verdict.passed`）的候选检查以下条件：

1. **配置开启**：`gate1.window_probe == true`；
2. **数据质量合格**：`verdict.failures` 中**不包含**以下硬性数据缺陷：
   - `InsufficientCoverage`（覆盖率不足）
   - `InsufficientPeriods`（有效样本期数不足）
   - `LimitUpBlocked`（涨跌停受阻过高）
3. **具备基本信号潜力**：默认参数下的 `report.ic.rank_ic_mean.abs() >= gate1.min_rank_ic_mean * 0.5`（默认门槛 `0.015` 时即 `>= 0.0075`），过滤掉纯随机噪声公式；
4. **单主窗口结构**：AST 静态分析确认 `[params]` 中恰有 1 个合法主窗口参数。

### 3.2 单主窗口参数识别规则（AST 静态分析）

遍历 `FactorSpec.steps` 全部表达式节点，分类收集 `[params]` 中整型参数（`ParamValue::Int`）的引用位置：

- **窗口位置集合 `window_uses`**：
  - 所有单窗口滚动算子（`TsDelay`、`TsDelta`、`TsMean`、`TsStd`、`TsMax`、`TsMin`、`TsDecayLinear`、`TsWma`、`TsSumacMax`、`TsSumacMin`、`TsRet`、`TsRank`、`TsArgMax`、`TsArgMin`、`TsProduct`、`TsCorr`、`TsRegBetaIf`）的**最后一个参数**；
  - `TsSma(x, n, m)` 的第 2 个参数 `n`（窗口长度）。
- **非窗口位置集合 `non_window_uses`**：
  - 上述窗口位置之外的一切标识符引用（包括算术运算、`TsSma` 的权重参数 `m`、`Clip` 边界等）。

**判定规则**：
- 候选主窗口集合为 `candidates = window_uses \ non_window_uses`（排除既当窗口又当普通数值常数复用的参数）；
- **仅当 `candidates.len() == 1`** 时，返回该唯一参数名 `param_name` 及其默认值 `default_window`；
- 若为 0 个（窗口写死在表达式里）或 `>= 2` 个（如 `short_win` / `long_win` 双窗口组合），不触发探测，避免破坏多窗口配对约束。

---

## 4. 两阶段批次执行流程

为避免破坏 `evaluate_batch` 的并行与内存封顶特性，同时避免 `120 / 250` 长窗口导致重复加载 `EvalContext`，将每轮的本地评测扩展为**两阶段批次流**：

```text
[Stage A: 常规批次评测]
  对本轮全部 survivors 并发执行 evaluate_candidate（沿用现有逻辑）
         │
         ▼
[筛选触发探测的候选集合]
  找出 !verdict.passed 且满足 3.1 全部触发条件的候选
  若为空 ──► 直接进入 Gate 2 与入库流程（零额外开销）
         │
         ▼
[展开探测变体并做前置过滤]
  对每个触发候选，枚举 w ∈ window_probe_grid \ {default_window}：
    1. 用 toml_edit 仅替换 [params].<param_name> = w，保持 [steps] 原样
    2. FactorSpec::parse_toml + check_factor 校验（例如 ts_sma 中 n < m 或无效窗口自动跳过）
    3. 批量 lookup_factor_hashes 过滤掉 expr_hash 已存在于数据库或本轮已出现的变体
         │
         ▼
[Stage B: 统一批次列加载 + 并发探测评测]
  1. 计算所有探测变体的最大 probe_warmup_days
  2. 调用一次 prepare_batch(&mut self.engine, probe_warmup_days, eval, probe_specs)
     （复用 DataEngine 已有缓存，按需补充更早的历史窗口与 Tushare 列，0 重复读盘）
  3. 用 evaluate_batch(..., self.max_eval_concurrency, ...) 并发评测所有探测变体
         │
         ▼
[防过拟合裁决与优胜尺度回填]
  对每个触发候选，按第 5 节规则从通过 Gate 1 的变体中选出最优尺度：
    - 若存在合法优胜变体 ──► 用该变体的 (spec, checked, expr_toml, flipped_hash, evaluation)
                            替换原 PendingCandidate，并记录 probe_meta { param, from, to }
    - 否则 ──► 保留原默认参数的 Gate1Failed 结果
         │
         ▼
[Gate 2 相关性去重 & 落盘审计]（沿用现有流程）
```

> **说明**：`250` 档在嵌套滚动表达式（如 `ts_mean(ts_ret(close, win), win)`）下总 `warmup_days` 可能达到 `500`。若目标行情起始日期前的可用历史交易日不足导致某变体在 `prepare_batch` 或求值阶段出现窗口不足错误，应单变体安全跳过该长窗口档位，不影响其余较短档位与整轮执行。

---

## 5. 防过拟合裁决与优胜选择

对单个触发候选，将**默认尺度**与所有成功求值的**探测尺度**按窗口值升序排列为序列 `S = [(w_1, res_1), (w_2, res_2), ...]`：

1. **独立符号对齐**：每个尺度均按既有 `auto_flip_sign` 规则独立决定是否取反（考虑到 A 股中 `5d` 短期反转与 `120d / 250d` 中长周期动量天然可能反向，不强求 `250d` 必须与 `5d` 同号）。
2. **邻域高原支持校验**（当 `window_probe_require_neighbor_support == true` 时启用）：
   - 对某个通过 Gate 1 的探测尺度 `w_i`（设其最终方向在取反前的原始符号为 `sign_i = sign(raw_rank_ic_i)`）：
   - 检查有序序列 `S` 中紧邻 `w_i` 的左侧元素 `w_{i-1}` 与右侧元素 `w_{i+1}`（至少存在其一）；
   - 要求至少一个相邻尺度的**同向原始 RankIC** 满足 `raw_rank_ic_neighbor * sign_i >= gate1.min_rank_ic_mean * 0.25`（默认 `>= 0.00375`）；
   - 含义：允许跨大尺度发生“短反转 → 长动量”的平滑切换（例如 `60d / 120d / 250d` 同向有效而 `5d` 反向），但**拒绝**“仅某一个孤立尺度突然达标、左右相邻尺度都接近 0 或强烈反向”的过拟合尖峰。
3. **优胜尺度选择**：
   - 在通过 Gate 1（且通过邻域支持校验）的探测变体中，按 **`portfolio.fitness` 降序**（若相等则按 `two_sided_turnover` 升序）选出最优变体进入 Gate 2 去重与入库。
   - 注意：因为已过滤掉 `expr_hash` 重复项，且优胜变体仍需完整通过 Gate 2 相关性去重，不会因为窗口探测引入高相关重复因子。

---

## 6. 审计记录与盲测防火墙

- **对 LLM 的反馈（零泄露）**：
  - 探测救回并最终入库的候选，向 LLM 返回标准 `accepted`（或若撞 Gate 2 则返回标准 `too_correlated`）；
  - 探测未救回的候选，返回原默认参数的 `quality_failed`；
  - **绝不向 LLM 暴露探测网格、各尺度 IC 对比或替换后的具体窗口值**，避免模型依赖外部搜索而偷懒或过拟合。
- **本地审计留痕**：
  - 在 `mining_attempts.diagnostic_json` 中增加可选字段：
    ```json
    "window_probe": {
      "param": "win",
      "from": 5,
      "to": 60,
      "tested": [20, 60, 120, 250],
      "passed": [60, 120]
    }
    ```
  - 落盘至 `factors.expr_toml` 的是优胜尺度的完整规范 TOML（`factors.expr_hash` 与之一致），保证 `qfactor eval` / `qbacktest` 复现结果 100% 一致。

---

## 7. 涉及模块与测试验收

### 改动范围（集中且低侵入）

| 文件 | 改动内容 |
| --- | --- |
| `crates/qsuite-factor-types/src/mining.rs` | 定义 `WindowProbeConfig`（`[window_probe]`）及参数校验 |
| `crates/qsuite-mining/src/probe.rs` | AST 单主窗口参数识别、参数替换、邻域高原校验与优胜尺度选择（纯函数，易单测） |
| `crates/qsuite-mining/src/orchestrator.rs` | 在 `run_with_hooks` 中接入 Stage B 探测批次，`diagnostic_json` 记录 `window_probe` 元数据 |
| `web/src/components/NewJobModal.tsx` | 高级设置「质量门槛」中增加「启用窗口尺度探测」复选框（默认勾选） |

### 离线单元测试与 E2E 验收

1. **AST 识别单测**：覆盖单主窗口（触发）、双窗口 `short_win/long_win`（跳过）、窗口常量写死（跳过）、窗口参数同时参与算术运算（跳过）、`ts_sma(x, n, m)` 仅识别 `n` 排除 `m`。
2. **TOML 参数替换单测**：保留 `[steps]` 顺序与格式，仅替换目标整型参数，且兼容后续 `negate_factor_toml`。
3. **邻域高原校验单测**：
   - 孤立尖峰（左右相邻尺度均反向或近 0）被拒；
   - 相邻尺度同向支持（如 `60d` 与 `120d` 同向，`5d` 反向）正常通过；
   - 多个尺度通过时选 `fitness` 最高者。
4. **Orchestrator E2E 测试**：构造默认窗口失败但另一尺度通过 Gate 1 的合成数据夹具，验证候选被成功救回入库、落盘 TOML 为优胜尺度、且 `diagnostic_json` 包含 `window_probe` 溯源信息；同时验证关闭 `window_probe = false` 时行为与原版完全一致。
