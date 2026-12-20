# 因子定向优化设计

> **部分设计已被替代**。旧本地命令与任务提交方式以[远程 CLI](external-repo-cli.md)、[控制面与恢复](control-plane-and-recovery.md)、[组合使用指南](../guides/factor-combine.md)为准。历史示例仅供追溯。

本文档定义 QSuite 在 `v3` 阶段引入的因子定向优化库（`crates/qsuite-optimize`）及 `qfactor optimize` 子命令的职责范围、样本内外隔离与时间盲化原则、基于父子谱系树的择优迭代流程、`qsuite.db` 增量表结构与大语言模型（LLM）接口规范。底层公式检查、模拟评测与数据库存储分别遵循[因子表达与计算设计](factor-compute.md)、[因子评测设计](factor-eval.md)与[因子存储与命令行工具 `qfactor` 设计](factor-store.md)。

## 设计状态与变更约定

本文档记录因子定向优化当前确定的工程方案（归属 `v3` 开发范围，`v2` 离线因子计算与评测不依赖本模块）。后续在模型提示词调优或迭代策略验证过程中，若发现节点选择规则、剪枝条件或 CLI 参数需要调整，应先提出修改建议与原因，**经用户确认后再修改文档与代码**。

## 1. 定位与模块边界

`qsuite-optimize` 以 `qsuite.db` 中已有的单个因子为起点（种子因子），根据其在样本内区间的评测成绩短板驱动 LLM 迭代生成改进变体，自动完成静态类型检查、入库建谱系、样本内对比评测与样本外验证：

- **职责边界**：复用 `qsuite-factor`、`qsuite-eval` 与 `qsuite-factor-store` 的全部离线能力，仅新增 LLM HTTP 客户端封装、演化树节点调度器与优化任务记录表。
- **单同步客户端依赖**：直接复用 Workspace 已有的同步 HTTP 库 `ureq` 调用 OpenAI Chat Completions 兼容接口，不引入异步运行时。
- **人工终审保留**：优化流程自动将明显劣化的后代标记为 `rejected`，但对表现优异的后代仅保持 `evaluated` 状态并展示样本内外对比成绩，最终是否标记为 `accepted` 由研究者人工确认。

Workspace 中的包依赖关系如下：

| Crate 路径 | 类型 | 依赖的内部包 | 新增或扩展职责 |
| --- | --- | --- | --- |
| `crates/qsuite-optimize` | Library | `qsuite-core`, `qsuite-store`, `qsuite-factor`, `qsuite-eval`, `qsuite-factor-store` | OpenAI 兼容接口客户端、提示词上下文组装、树状择优迭代状态机与 `optimize_runs` 记录读写。 |
| `bins/qfactor` | Binary | 在 `v2` 基础上新增依赖 `qsuite-optimize` | 扩展唯一允许发起外部网络请求的子命令 `qfactor optimize`。 |

## 2. 核心防过拟合原则：样本隔离与时间盲化

为防止多轮定向修改对全历史区间过度拟合，或利用大模型预训练语料中的历史行情记忆“看年份凑公式”，所有基于 LLM 的因子生成与优化必须遵守以下两项隔离原则：

### 2.1 样本内外单向隔离

1. **区间划分**：命令行必填样本内优化区间 `[is_start, is_end]`；可选指定互不重叠的样本外验证区间 `[oos_start, oos_end]`（若指定，须满足对齐开市日后 `is_end < oos_start < oos_end`）。
2. **根基准（Root Baseline）初始化**：任务启动时，按本次指定的模拟参数（股票池、中性化模式、成交价模式、截断阈值、衰减天数、本金与 IC 前瞻期）计算样本内 `eval_config_hash`，查询种子因子是否已有对应的 `factor_evals` 记录；若不存在，先自动运行一次样本内评测并写入 `factor_evals` 作为根基准成绩（若种子因子原本为 `draft`，同步推进为 `evaluated`）。
3. **样本外信息屏障**：
   - 在全部迭代轮次中，向 LLM 提供的成绩明细与演化对比**严格限制在样本内区间**；
   - 仅当某个新生成的子因子在样本内超越根基准时（判定条件见 3.2 节），系统才自动对其执行一次样本外评测并写入 `factor_evals`；样本外评测结果仅用于任务结束时的终端汇总表，绝不拼入后续轮次的提示词上下文。

### 2.2 时间盲化原则（Date Blinding）

任何发往 LLM 的提示词上下文**严禁暴露回测所处的真实日历时间信息**，切断模型通过识别具体历史年份（如某年特定板块牛熊或流动性事件）调动先验行情记忆作弊的路径：

1. **隐去起止日期与时间戳**：提示词中禁止包含 `is_start`、`is_end`、`data_latest_date` 以及因子的 `created_at` / `evaluated_at` 等任何真实年月日字符串，仅提供样本内总持仓交易日数 `trading_days` 反映统计样本规模。
2. **分年度明细匿名重编号**：传入父因子样本内 `yearly_breakdown` 时，必须抹去真实自然年标签（如 `2019`、`2020`），按时间先后统一重编号为匿名相对序号 `Y1, Y2, Y3...`，使模型仅能观察跨期稳定性与回撤分布，无法反推对应现实年份。
3. **输入输出双端无绝对日历**：配合[因子表达与计算设计](factor-compute.md)不提供任何绝对年月日内置字段的设计，从上下文输入与表达式输出两端彻底屏蔽绝对日历坐标（人工编写 `--hint` 或种子因子 `description` 时同样不应写入具体年份）。

## 3. 树状择优迭代流程

### 3.1 父节点选择规则（防单链退化）

若仅沿单条链条 `v1 -> v2 -> v3` 顺序修改，一旦中间某轮改动使因子劣化，后续轮次将陷入错误分支。调度器基于 `factor_parents` 维护以种子因子为根的局部演化树，每轮按确定性规则选择本轮父因子 `parent`：

1. 候选父节点集合初始包含根种子因子，以及本次运行中已生成且未被标记为 `rejected` 的后代因子；
2. 统计每个候选节点在本次任务中已派生的**未超越该父节点**的直接子因子数量：若达到上限 `max_stagnant_children`（默认 `4` 个），将该节点视为局部饱和并移出活跃父节点候选集；
3. 从剩余活跃候选集中选取样本内 **`Fitness` 最高**（并列时取 `IR` 较高者，再并列取 `id` 较小者）的因子作为本轮 `parent`；若所有候选节点均已饱和，提前结束循环。

### 3.2 单轮执行五步法

对第 $r = 1 \dots R$ 轮迭代，按顺序执行以下五步：

1. **组装上下文请求 LLM**：
   构造包含以下四部分的结构化提示词请求模型生成改进方案：
   - **语法与建模约束**：纯公式 TOML 格式规范、内置数据字段表、算子签名与类型规则、本次复杂度上限与离散窗口约束、本次固定的模拟环境参数（`universe`、`neutralize`、`exec_price`、`truncation`、`decay`），以及**禁止靠做空成交额规模押注微盘股**的显式提示规则（禁止直接叠加 `-cs_rank(amount)` 或负向成交额绝对水平来虚增全市场超额收益，`amount` / `volume` 仅允许用于刻画个股自身放缩量变化率或量价配合结构）；
   - **优化方向指引**：若用户传入 `--hint <TEXT>` 则附上人工提示；同时附上根据父因子样本内成绩自动提取的客观特征提示（如换手过高导致 `margin_bps` 偏薄、五分组单调系数偏低、线性 IC 与 Rank IC 偏离过大、涨停受阻占比偏高等）；
   - **父因子脱敏档案**：本轮 `parent` 的 `description`、完整 `expr_toml` 及其经 2.2 节时间盲化处理后的样本内评测摘要（仅含总交易日数、核心指标、五组年化超额及年份重编号为 `Y1, Y2...` 的分段明细，不含任何真实日期）；
   - **同辈尝试记录**：查询 `factor_parents` 中 `parent_id = parent.id` 的既有直接子因子，列出各自的修改说明 `description`、`expr_toml` 及相对父因子的样本内 `IR`、`Fitness`、`Turnover` 变化值，明确指示模型避免重复已失败的改动方向。

2. **输出解析与回测前静态检查重试**：
   要求模型输出修改说明（`description`）与完整的新 `expr_toml`。在不加载行情、不启动回测的前提下，对内联展开后的 AST 依次执行四项静态检查：
   - **语法与表达式类型检查**：调用 `qsuite-factor` 校验语法、类型规则及 `expr_hash` 未在 `factors` 表中重复，并禁止调用显式脱量纲原语 `to_raw_number`（防止模型绕过量纲约束生成跨年漂移或物理量纲混乱的公式）；
   - **公式复杂度预算检查**：展开后 AST 总节点数不超过 `--max-ast-nodes`（默认 `32`）、最大嵌套深度不超过 `--max-ast-depth`（默认 `6`）、不重复自由数值常量（不含 `0`、`1`、`-1`）个数不超过 `--max-constants`（默认 `4`），防止无限堆砌补丁；
   - **标准离散窗口检查**：所有 `ts_*` 算子的窗口长度须属于标准离散刻度集合 `{1, 2, 3, 5, 10, 15, 20, 30, 40, 60, 120, 240}`，阻断 `20 -> 21` 式的逐日微调凑数；
   - **AST 结构骨架去重（防纯调参混轮次）**：将展开后 AST 中的所有窗口长度与数值常量统一抹平为占位符计算骨架指纹 `skeleton_hash`；若与父因子或当前演化树内任一既有节点的 `skeleton_hash` 相同，判定为“仅微调数字参数、未改变算子结构”直接拦截。
   上述任一静态检查未通过时，将具体原因回传模型要求重生成（单轮最多重试 `max_syntax_retries` 次，默认 `3` 次）；若重试耗尽仍未产出合法新公式，记录本轮跳过并进入下一轮。

3. **注册子因子入库**：
   在 `qsuite.db` 单事务内插入 `factors` 表（`name = NULL`、`description` 填入模型输出的修改说明、`source = 'llm'`、`status = 'draft'`）及 `factor_parents (child_id, parent_id)`，获取新因子整数 `id`。

4. **样本内评测与劣化剪枝**：
   在 `[is_start, is_end]` 运行与根基准完全一致的评测配置，写入 `factor_evals` 并将状态推进为 `evaluated`：
   - **劣化自动淘汰**：若子因子样本内满足 `ir <= 0.0`，或同时满足 `fitness < parent.fitness` 且 `ir < parent.ir`，自动将其 `status` 更新为 `rejected`，并在 `status_note` 中写入与父因子的指标对比摘要（例如 `"vs #12: IR 1.15->0.68, Fitness 0.92->0.41"`）；
   - 未触发淘汰的子因子保留 `evaluated` 状态，加入活跃候选父节点集合。

5. **达标后代的样本外验证**：
   当配置了 `[oos_start, oos_end]`，且新子因子在样本内同时满足 `fitness > root.fitness` 与 `ir >= root.ir` 时，自动在 `[oos_start, oos_end]` 运行一次评测并将样本外成绩写入 `factor_evals`。

## 4. 数据库增量表与外部接口配置

### 4.1 `qsuite.db` 增量迁移（`user_version = 2`）

通过 `PRAGMA user_version` 从版本 `1` 迁移至版本 `2`，在 `qsuite.db` 中新增 `optimize_runs` 表记录每次优化任务的元数据与结果统计：

```sql
CREATE TABLE optimize_runs (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    seed_factor_id     INTEGER NOT NULL REFERENCES factors(id),
    model_name         TEXT NOT NULL,
    hint               TEXT,
    universe           TEXT NOT NULL,
    neutralize         TEXT NOT NULL,
    exec_price         TEXT NOT NULL,
    is_start_date      TEXT NOT NULL,
    is_end_date        TEXT NOT NULL,
    oos_start_date     TEXT,
    oos_end_date       TEXT,
    rounds_requested   INTEGER NOT NULL,
    rounds_completed   INTEGER NOT NULL,
    children_created   INTEGER NOT NULL,
    children_beat_root INTEGER NOT NULL,
    best_factor_id     INTEGER REFERENCES factors(id),
    started_at         TEXT NOT NULL,
    finished_at        TEXT
);
```

### 4.2 LLM 接口环境变量

API 连接信息统一通过环境变量读取（命令行支持覆盖模型名与温度，但**不提供明文传入密钥的命令行参数**，防止密钥残留于 Shell 历史或进程列表）：

| 环境变量 | 必填 | 默认值与说明 |
| --- | --- | --- |
| `QSUITE_LLM_API_BASE` | 否 | 默认 `https://api.openai.com/v1`，支持任意兼容 `/chat/completions` 的服务端地址。 |
| `QSUITE_LLM_API_KEY` | 是 | 接口访问密钥（仅在内存请求头中使用，严禁写入日志或 `qsuite.db`）。 |
| `QSUITE_LLM_MODEL` | 是 | 默认使用的模型标识（可通过 CLI `--model` 临时覆盖）。 |

HTTP 请求设置单次连接与读取超时（默认 `120` 秒），遇到 `429` 限流或 `5xx` 瞬时错误时执行最多 `3` 次指数退避重试。

## 5. `qfactor optimize` 命令行规范

### 5.1 命令语法与选项

```text
qfactor optimize <TARGET> --is-start <YYYY-MM-DD> --is-end <YYYY-MM-DD> [OPTIONS]
```

`<TARGET>` 指定待优化的已入库种子因子 `id` 或 `name`。支持以下选项：

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `--is-start <YYYY-MM-DD>` | 必填 | 样本内优化起始日期。 |
| `--is-end <YYYY-MM-DD>` | 必填 | 样本内优化结束日期。 |
| `--oos-start <YYYY-MM-DD>` | 无 | 可选样本外验证起始日期（与 `--oos-end` 成对提供，须晚于 `--is-end`）。 |
| `--oos-end <YYYY-MM-DD>` | `latest_trade_date`（当提供 `--oos-start` 时） | 样本外验证结束日期。 |
| `--rounds <N>` | `10` | 最大优化迭代轮数（取值 `1..=100`）。 |
| `--max-stagnant-children <M>` | `4` | 单个父节点连续未产出更优子因子时的饱和上限。 |
| `--max-ast-nodes <N>` | `32` | 展开后 AST 允许的最大节点总数。 |
| `--max-ast-depth <D>` | `6` | 展开后 AST 允许的最大嵌套深度。 |
| `--max-constants <C>` | `4` | 允许的最大自由数值常量个数（不含 `0`、`1`、`-1`）。 |
| `--hint <TEXT>` | 无 | 人工指定的优化方向说明。 |
| `--model <MODEL>` | `QSUITE_LLM_MODEL` | 覆盖本次运行使用的模型名称。 |
| `--temperature <FLOAT>` | `0.7` | 模型采样温度（取值 `0.0..=1.5`）。 |
| `--universe` / `--min-list-days` / `--neutralize` / `--exec-price` / `--truncation` / `--decay` / `--booksize` / `--ic-horizon` | 同 `qfactor eval` | 样本内与样本外评测共用的模拟环境参数。 |

### 5.2 终端输出与退出码

- **运行期逐轮输出**：每完成一轮打印紧凑单行进度（轮次号、本轮所选 `parent #ID`、新生成 `#child_id`、样本内 `IR` / `Fitness` / `Turnover` 对比父节点的变化及是否触发样本外评测）。
- **结束汇总表**：打印根基准因子与所有超越根基准后代因子的对比表（含演化路径 `Parent -> Child`、样本内 `IR` / `Fitness` / `Turnover` / `Margin`，以及样本外对应指标），提示可使用 `qfactor show <ID>` 查看完整公式并用 `qfactor status <ID> accepted` 确认采纳。
- **退出码**：在[因子存储与命令行工具 `qfactor` 设计](factor-store.md)退出码 `0..=3` 基础上，新增退出码 **`4`** 表示 LLM 环境变量缺失或外部模型 API 请求失败。
