# WorldQuant 101 因子复现待办清单（TODO）

基于 Zura Kakushadze (2016) *101 Formulaic Alphas*（arXiv:1601.00991）原文，在完成 `v5`（观察日动态前复权齐次还原、申万一/二级行业中性化、`ts_argmax`/`ts_argmin`/`ts_product`、`d = 2` 窗口与 `to_raw_number(x)`）以及 `v6`（全市场历史股本表 `ShareCapital` 与因子市值字段 `cap`/`circ_cap`）后，全部 101 个因子的最新状态如下：

- **已原样复现并完成训练集回测**：`97` 个（见 `factors/wq101/` 及 `qsuite.db`）
- **暂无法原样复现（本清单跟踪）**：`4` 个（全部为单一数据缺失：申万三级行业 `IndClass.subindustry`）

---

## 一、剩余缺失能力

- [ ] **申万三级行业分类 `IndClass.subindustry`**（阻塞 `4` 个因子；待补齐三级行业表与 `cs_ind_neutralize_subindustry`）
  - **现状**：`SecurityIndustry` 当前仅覆盖申万一级（`sector`）与申万二级（`industry`），不含三级行业。
  - **涉及因子**：`Alpha#48, #67, #90, #100`

---

## 二、暂无法回测因子逐项明细（共 4 个）

| 因子 | 主要阻塞类别 | 具体缺失说明 |
| --- | --- | --- |
| Alpha#48 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
| Alpha#67 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
| Alpha#90 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
| Alpha#100 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
