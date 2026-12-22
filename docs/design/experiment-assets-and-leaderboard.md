# 实验资产元数据、归档、折叠排行榜与按名引用

## 1. 背景与目标

在多轮研究迭代（大量单次 run、phase-sweep 多相位组、合成任务与因子集）后，平铺列表难以区分实验轮次、相位组与已废弃资产，对比命令也需频繁复制 32 位哈希 ID。本设计落地：

1. 三类实验资产（`backtest`、`combine`、`factor-set`）统一支持 `--tag`、`--note` 与正交的 `archived_at` 归档状态。
2. `qsuite backtest list` 默认按 `phase_group_id` 折叠展示排行榜指标（支持 `--expand-phases`、`--include-archived`、`--tag`、`--strategy`、`--factor`、`--sort`）。
3. `backtest report` / `show` / `compare` / `tag` / `archive` 统一支持 `run_id`、`group_id`（含唯一 `>=8` 位十六进制前缀）以及当前 Study 内唯一人类可读 `name` / `group_name`。

## 2. 数据模型与无损迁移

### Design Rationale

- 将 `phase_group_id` / `phase_offset` / `phase_count` / `group_name` 物化至 `backtest_runs`，避免每次列表查询 `JOIN backtest_tasks` 并反复解析 JSON。
- `archived_at` 与自由标签 `tags_json` 正交分离，不污染执行状态枚举，并支持在 `factor_sets::validate_link` 层硬拦截新任务误引已归档因子集。
- `backtest_runs` 新增独立 `note` 列；`study_combine_runs` 与 `study_factor_sets` 的 `--note` 复用既有 `description` 列（避免两套重复文本字段）。
- 标签规范：去首尾空白、转小写、允许非控制/非空白/非逗号字符、长度 1..=40、最多 20 个、字典序去重后存为 JSON 数组；备注最长 1000 字符。

### 2.1 `qsuite-backtest-store` 迁移 v11 (`schema_v11.sql`)

```sql
ALTER TABLE backtest_runs ADD COLUMN phase_group_id TEXT;
ALTER TABLE backtest_runs ADD COLUMN phase_offset INTEGER;
ALTER TABLE backtest_runs ADD COLUMN phase_count INTEGER;
ALTER TABLE backtest_runs ADD COLUMN group_name TEXT;
ALTER TABLE backtest_runs ADD COLUMN tags_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE backtest_runs ADD COLUMN note TEXT;
ALTER TABLE backtest_runs ADD COLUMN archived_at TEXT;

-- 从 backtest_tasks.request_json 全量回填历史 phase-sweep 分组信息
-- 从历史 `<base>-p00` 名称反推 group_name
-- 索引：idx_backtest_runs_study_group / idx_backtest_runs_study_archived / idx_backtest_runs_study_group_name
```

保留既有迁移 v10（`holdout_replay_lineage`）的全部 `source_run_id` 列、唯一索引与零调优重放语义不变。

### 2.2 `qsuite-factor-store` 迁移 v27 (`schema_v27.sql`, `CURRENT_DB_VERSION = 27`)

- `study_combine_runs` 新增 `tags_json TEXT NOT NULL DEFAULT '[]'`、`archived_at TEXT`，索引 `(study_id, archived_at, task_id DESC)`（主键为 `task_id`）。
- `study_factor_sets` 新增 `tags_json TEXT NOT NULL DEFAULT '[]'`、`archived_at TEXT`，索引 `(study_id, archived_at, id DESC)`。
- 归档因子集拦截：`factor_sets::validate_link` 校验 `archived_at IS NULL`。

## 3. 目标解析优先级

在当前 Study 可见段（`segment_seq <= current_segment_seq`）内：

1. 正整数 -> 精确匹配 `backtest_runs.id`。
2. `8..=32` 位小写/大写十六进制串 -> 匹配 `phase_group_id`（32 位精确匹配，8..31 位前缀匹配）；若命中多个 distinct group 则返回 `Conflict` 并列出候选 ID；若非 32 位且 0 命中则回退到名称匹配。
3. 精确匹配 `group_name`（按 `phase_group_id` 聚合）与 `name`（单次 run 或显式子相位名）；唯一命中返回，0 命中报 `NotFound`，重名报 `Conflict` 并列出候选 ID。

## 4. HTTP API 契约

- `GET /studies/{target}/backtests/experiments`：折叠排行榜分页查询（`segment_seq`、`tag`、`strategy`、`factor`、`include_archived`、`sort`、`limit`、`offset`）。
- `GET /studies/{target}/backtests`：平铺列表（支持 `--expand-phases` 与相同筛选/排序参数）。
- `GET /studies/{target}/backtests/resolve/{exp_target}`：解析单 run 或 phase-sweep 组完整报告。
- `GET /studies/{target}/backtests/compare-targets?targets=...&baseline=...&sort=...`：混合目标对比（2..=64 个）。
- `PATCH /studies/{target}/backtests/targets/{exp_target}/meta`：单事务更新 `add_tags` / `remove_tags` / `note` / `archived`（对组作用于全部成员 run）。
- `GET /studies/{target}/combine-runs`、`PATCH /studies/{target}/combine-runs/{run_id}/meta`。
- `GET /studies/{target}/factor-sets`、`GET /studies/{target}/factor-sets/page`、`POST /studies/{target}/factor-sets`、`PATCH /studies/{target}/factor-sets/{set_id}/meta`。

## 5. CLI 命令

- 创建时：`backtest run`、`combine run`、`factor-set create` 均支持 `--tag`（可重复）与 `--note`。
- 事后治理：`backtest|combine|factor-set tag <target> [--add ...] [--remove ...] [--note ...]`、`archive <target>`、`unarchive <target>`。
- 检索与对比：`backtest list`（默认折叠排行榜，`--expand-phases` 展开）、`backtest report <target>`、`backtest show <target>`、`backtest compare [targets...] [--targets ...] [--baseline ...] [--sort ...]`。
