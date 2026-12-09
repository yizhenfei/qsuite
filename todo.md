# WorldQuant 101 因子复现待办清单（TODO）

基于 Zura Kakushadze (2016) *101 Formulaic Alphas*（arXiv:1601.00991）原文，在完成 `v5 N1.1`（观察日动态前复权齐次还原）、`v5 N1.2`（表达式内申万一/二级行业中性化、`ts_argmax`/`ts_argmin`/`ts_product` 与 `d = 2` 窗口支持）以及 `v5 N1.3`（显式脱量纲原语 `to_raw_number(x)`）后，全部 101 个因子的最新状态如下：

- **已原样复现并完成训练集回测**：`96` 个（见 `factors/wq101/` 及 `qsuite.db`）
- **暂无法原样复现（本清单跟踪）**：`5` 个（全部为纯基础数据缺失：市值 `cap` 1 个 + 申万三级行业 `IndClass.subindustry` 4 个）

---

## 一、按缺失能力分类汇总

- [ ] **市值数据 `cap`**（阻塞 `1` 个因子；长期战略价值最高，支持规模中性化与风格监控）
  - **现状**：`qsuite-store` 与 `qsuite-factor` 当前仅包含日线量价、除权事件、行业与宽基指数表，不含总市值/流通市值历史表。
  - **涉及因子**：`Alpha#56`
- [ ] **申万三级行业分类 `IndClass.subindustry`**（阻塞 `4` 个因子；待补齐三级行业表与 `cs_ind_neutralize_subindustry`）
  - **现状**：`SecurityIndustry` 当前仅覆盖申万一级（`sector`）与申万二级（`industry`），不含三级行业。
  - **涉及因子**：`Alpha#48, #67, #90, #100`

---

## 二、暂无法回测因子逐项明细（共 5 个）

| 因子 | 主要阻塞类别 | 具体缺失说明 |
| --- | --- | --- |
| Alpha#48 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
| Alpha#56 | 数据 | 缺少市值数据字段 `cap`。 |
| Alpha#67 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
| Alpha#90 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
| Alpha#100 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
