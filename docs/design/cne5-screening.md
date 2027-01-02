# CNE5 因子筛选与滚动选片

[信号诊断](cne5.md) · [交互原型](cne5-screening.html) · [滚动评测](rolling-factor-set-performance.md) · [需求 #367](https://github.com/yizhenfei/qsuite/issues/367)

股票课题可以按行业与风格解释度限制因子暴露，并按剔除这些暴露后的 5 日 RankIC 年化信息比率择优。诊断沿用 `cne5_cn_v1_hist`。挖掘、靶场、主评测、曲线编码和下游合成的选片规则保持原样。

## 查询与建集

| 参数 | 判断方式 |
| --- | --- |
| `max_r2_total` | 行业与十维风格联合回归的日均 R² ≤ 上限 |
| `max_r2_style` | 仅含截距和十维风格的日均 R² ≤ 上限 |
| `min_pure_rank_ic_ann_ir_5d` | 有符号纯 ICIR ≥ 下限 |
| `min_abs_pure_rank_ic_ann_ir_5d` | 纯 ICIR 绝对值 ≥ 非负下限 |
| `cne5_ret_kind` | 默认 `o2o`，可选 `c2c` |

阈值须有限，R² 上限用 0 到 1 的小数。多个条件同时生效。列表排序支持 `r2_total`、`r2_style`、`pure_rank_ic_ann_ir_5d`、`ic_retention_5d`。因子集新增 `sort_by: "pure_rank_ic_ann_ir_5d"`，按有符号值降序，同分按 ID 升序。独立排序也触发诊断。单传收益口径、在全局列表、加密或 ETF 课题使用时返回 400。两张预计算表不配对或过期时返回 409。

CLI 中 `min_pure_ic_ir_5d` 和 `min_abs_pure_ic_ir_5d` 可分别简写两个纯 ICIR 阈值。HTTP 使用表中的完整字段名。

列表限定单一已解锁样本段，默认当前段。静态建集采用当前段。保留既有静态粗筛预览。指定评测区间（PIT）和滚动仍通过创建任务构建，就绪后在集合详情查看指标。

```bash
qsuite factor list --study 29 --segment 1 --filter 'max_r2_total=0.20,min_abs_pure_ic_ir_5d=1.5' --sort pure_rank_ic_ann_ir_5d --order desc --limit 50 --json
qsuite factor-set preview --study 29 --filter '{"max_r2_total":0.20,"sort_by":"pure_rank_ic_ann_ir_5d"}'
qsuite factor-set create --study 29 --name clean --spec '{"max_r2_total":0.45,"sort_by":"pure_rank_ic_ann_ir_5d","max_factors":35,"rolling":{"step_bars":242,"window_bars":484,"eval_horizon":5,"head_quantile":0.05,"max_replacements":10}}'
```

## 静态诊断与补算

按市场、可见性、来源、发现日期、既有指标及名单规则确定候选池。先匹配全部候选，再排序和分页或做名额分配。按版本、收益口径、快照可见区间摘要和逐因子窗口身份匹配诊断。缺失和过期记录交给已有 CNE5 任务按原口径补齐，复用在途任务。CLI 和控制台自动处理补算、等待及重新查询。查询缺少权限、任务失败或取消时停止并报告原因，不返回残缺的排名。有效诊断中因样本不足而为空的指标不重复补算，仅在需要该指标时淘汰。固定名单逐项校验，任一不合格则整单拒绝。

HTTP 客户端按以下步骤补齐静态诊断。

1. 列表在 `GET /api/factors` 的 `filter` JSON 中传阈值，`cne5_ret_kind` 和 `sort` 是独立查询参数。静态粗筛和创建沿用因子集接口，阈值、收益口径与排序均位于筛选规格顶层。
2. 缺诊断时返回 HTTP 202，响应只含 `cne5_pending`。其中 `study_id`、`segment`、`ret_kind` 固定口径，`missing_count` 为总缺口，`factor_ids` 按 ID 升序列出前 100 个待补项。此时未创建集合，也未提交任务。只读角色返回 403，课题已关闭返回 409。
3. 将 `segment`、`ret_kind`、`factor_ids` 和 `apply: true` 发到 `POST /api/studies/{study_id}/factors/cne5-backfill`。明确名单与 `scope`、`after`、`limit` 互斥，只接受本课题内 1–100 个互异的正整数 ID。任务可能由其他请求先行补齐，允许 `tasks` 为空。
4. 等待本批任务成功后重发原请求，直至返回完整结果。重复缺口或口径漂移时停止。创建请求返回常规 202 建集任务后不得重发。`--no-wait` 仅跳过建集任务的等待，仍会完成必要的静态诊断。

列表和预览返回的 `cne5_coverage` 按分页或截断前的候选统计。结果项的 `cne5` 给出两种 R²、纯 ICIR 和保留率。彻底关闭 CNE5 时省略所有新增字段，不加载风险数据。已有课题与因子身份、缓存键、合成计划和检查点保持原编码。

## 时点与滚动

按窗口先应用原有基础筛选。启用 CNE5 时对通过初筛的全部候选执行窗口诊断，关闭 Top 5% 优先级的延迟补评，保持冷热缓存的覆盖统计一致。qworker 在实际选片股票池上读取年度暴露，在相同交易日、相同有效股票集合间复用回归分解。使用原始表达式信号、窗口内已结算的非重叠 5 日标签和相同的收益口径。窗口终点之后的行情和暴露不可参与。禁止使用全段聚合和日曲线替代窗口评测。

指定纳入的因子仍需满足来源、水印和 `accepted_only` 等基础条件。合规的 `include_ids` 沿用现有豁免规则，跳过四个新增阈值。纯 ICIR 参与排序时必须有限。滚动保留阶段检查 R² 硬约束，补位和配额兜底执行完整门槛。按同一排名完成正交去重与配额选择。空窗记进度，下一次发布前沿用上一有效片。初建所有窗口为空时失败。选择规则随计划冻结，续滚与检查点恢复使用相同算法。

集合保存建集时的诊断，滚动按片记录选中成员和分布摘要，重读不依赖当前行情。数据库 v47 → v48 增加诊断覆盖索引及集合和切片的可空诊断列。qworker 与 qsuited 一同升级至协议 58。按[发布规范](release-model.md)执行迁移前热备与恢复。

## 验收

- 静态结果覆盖冷启动、已缓存、过期、补算失败、指标无效、阈值等号和分页。检查市场、快照、角色和锁段限制。
- 单窗与独立诊断核对 R² 和纯 ICIR，覆盖两种收益口径、缺失样本、未来数据扰动、跨年与子池。验证留存、补位、强制纳入、配额、空窗、断点与续滚。
- 比较关闭功能前后的序列化与计划身份，检查无新增风险表读取。对 5,000 个已有诊断的表达式候选测量热缓存下批量匹配、窗口核验和筛选耗时，目标低于 20 毫秒。补算、网络和完整接口耗时另计。

### 性能复现

日常测试写入 5,000 个不同的表达式及诊断，核对筛选成员、排名和首页结果。Release 模式预热 5 轮后采样 101 轮，并逐轮核对结果。`total` 统计批量匹配、窗口核验、筛选与排序，`list_page_50` 还计入服务层扫描候选、读取前 50 条记录、分段历史和状态统计。两项均不含 HTTP 传输与首次补算。

```bash
CARGO_TARGET_DIR="$PWD/target/cne5-bench" CARGO_BUILD_BUILD_DIR="$PWD/target/cne5-bench" \
  cargo nextest run --locked --release -p qsuite-factor-service --lib --no-capture cne5::tests::benchmark
```
