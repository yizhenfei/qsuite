---
name: qsuite-arch-audit
description: >-
  Run a full-repository senior architect audit on QSuite to uncover legacy designs
  incompatible with new working modes and incomplete refactoring remnants, walk through
  topics one by one with the user, and file deduplicated, properly split GitHub Issues.
  Use when the user asks for an architecture audit, legacy debt review, refactor backlog
  triage, or systematic codebase health check.
---

# QSuite 资深架构师全仓审计与工单沉淀工作流

用于系统性盘点 QSuite 中不再适应新工作模式的过往设计、跨模块结构性错配及日常开发未彻底重构的残留，经用户逐项确认后沉淀为去重、粒度清晰的 GitHub Issue。

## 1. 多域并行只读审计与一手核验

1. **建立目标基线**：先读 `AGENTS.md`、`Cargo.toml`、`scripts/check-invariants.py`、近期 `git log` 及最新 `docs/design/`，锁定当前已确立的新工作模式与架构不变量。
2. **拉取在途工单查重表**：执行 `gh issue list --state open --limit 100 --json number,title,labels`，提前建立开放工单索引，避免与在途需求或 QA 验收单重复。
3. **按当前拓扑动态划分正交域并并行扫描**：根据当时仓库的实际目录与 `Cargo.toml` 成员边界，将全仓拆分为若干职责正交、覆盖无遗漏的架构域（数量随仓库演进动态决定，不写死固定个数），每域派发 1 个只读 `research` 子代理并行深扫，并参考 [高频腐化探针清单](./references/audit-checklist.md)。当前常见划分参考如下（后续新增子系统如实盘托管、风控、独立服务等时按需拆出独立域）：
   - **存储与数据面**（如 `qsuite-storage`、`qsuite-store`、`qsuite-data-engine`、`*-store`、`qsuite-ingest`、`bins/qdata`、`storage_cli*`）；
   - **调度与算力协议面**（如 `qsuite-jobs`、`qsuite-worker-proto`、`bins/qworker`、`qsuite-pricing`）；
   - **领域计算引擎**（如 `qsuite-mining`、`qsuite-research`、`qsuite-eval`、`qsuite-factor*`、`qsuite-combine`、`qsuite-lgbm`、`qsuite-gru`、`qsuite-backtest`、`qsuite-strategy-*`、`qsuite-plugin-loader`、`qsuite-llm-client`）；
   - **API / CLI / Web 前端**（如 `bins/qsuited`、`bins/qsuite`、`web/src/`）；
   - **运维 / CI / 守卫 / 文档**（如 `scripts/`、`deploy/`、`infra/`、`Dockerfile`、`.github/`、`*.toml.example`、`docs/`、`.agents/skills/`）。
4. **严格定性与一手复核**：
   - 每个发现必须附精确 `file:line` 与符号名，并明确标注为 **[结构性错配]**（过往假设与新模式根本冲突）或 **[半重构残留]**（部分迁移留下的死分支/漂移/假列）；
   - 对所有 P0/P1 关键发现亲自只读核验源码行号与调用方，杜绝凭静态猜测下结论。

## 2. 专题聚类与默认拆单准则

将全仓发现按根因收敛为若干正交专题，每个专题按以下经用户验证的拆单原则给出建议：

1. **现网 Bug 与结构重构默认拆分**：同一专题若同时包含零争议的现网缺陷与跨模块设计改造，默认建议拆为：
   - `bug` + `status:ready-for-rd`（立即可认领止血，不改业务语义）；
   - `enhancement` + `status:needs-design`（需先出设计文档并经风险分流/人工审阅）。
2. **例外——不修补即将拆除的旧胶水**：若局部缺陷属于即将整块拔除的旧过渡层（如旧子表双向触发器），应提供「合入同一架构重构单一次性彻底替换」的选项，避免打补丁浪费工时。
3. **独立子系统与量化口径严格独立立项**：
   - 耦合度低的子系统拆分为独立工单以支持 RD/QA 并行交付；
   - **涉及量化数值、预处理公式或样本边界口径变更**的事项，严禁混入纯工程 bit-exact 重构单，也不应仅以评论附挂在其他工单下，必须单独建 `enhancement` + `status:needs-design` 工单显式标注协同关系并走人工拍板。
4. **关联既有工单**：与开放中工单存在前置或重叠时，在边界节显式注明去重与依赖关系。
5. **不引入 CI 鸡生蛋死锁**：在加固 `check-invariants.py` 类 `bug` 单中，凡现存且已由其他设计单跟踪的违例，须明确按声明式 allowlist 标注对应 Issue 编号放行，避免守卫单被前置重构阻塞。

## 3. 逐项三段式过堂与即时建单

1. **先给全仓总览**（按「结构性错配 → 现网级断裂缝 → 历史包袱与守卫盲区 → 4 阶段收敛建议」输出），再按用户节奏进入逐项过堂。
2. **每次只展开 1 个专题**，固定按「**① 背景（现有卡点 + 代码现场链接）→ ② 具体需求（最小规格与边界）→ ③ 未来怎么做（现有 vs 改造后对比表）**」讲透，并在存在拆单权衡时给出清晰的 A/B 选项。
3. **用户确认即落单并无缝衔接下一项**：
   - 使用 `gh issue create --repo yizhenfei/qsuite --label ... --title ... --body-file -` 规范建单（正文含 `问题概述/动机`、`精确 file:line`、`修复目标与明确边界`、`最小验收标准`、`基线 commit`）；
   - 建单后立即执行 `gh issue view <num> --repo yizhenfei/qsuite --json number,url,title,labels` 核验 URL 与双标签正确无误；
   - 在同一轮回复中给出已建 Issue 链接并直接展开下一专题，直至全部专题完成，最后输出按 `bug` 与 `enhancement` 分组的工单总表及跨单依赖顺序。
