# WorldQuant 101 与 Alpha191 因子复现总待办清单（TODO）

本清单统一跟踪 **WorldQuant 101**（Kakushadze 2016，arXiv:1601.00991）与 **国泰君安 Alpha191**（共 **292** 个原版公式因子）在 QSuite 上的复现进度与剩余待补能力。

- **总体已完成**：**`257 / 292（88.0%）`**
  - WorldQuant 101：**`97 / 101（96.0%）`**（见 `factors/wq101/`）
  - 国泰君安 Alpha191：**`160 / 191（83.8%）`**（见 `factors/alpha191/`，其中 24 个与 WQ101 `expr_hash` 等价去重）
- **总体剩余未复现（本清单跟踪）**：**`35` 个**（WQ101 剩 `4` 个 + Alpha191 剩 `31` 个）

---

## 一、按落地梯队与所需能力汇总

### 第 1 梯队：零引擎改动，现已可直接复现（23 个 → 累计 `280 / 292`，95.9%）

- [ ] **使用 `to_raw_number(x)` 补齐 Alpha191 跨量纲因子**（`23` 个）
  - **现状**：`v5 N1.3` 已上线显式脱量纲原语 `to_raw_number(x)`，无需修改任何 Rust 代码即可原样复现并批量回测。
  - **涉及因子（Alpha191）**：`#9, #10, #13, #17, #26, #54, #68, #76, #86, #114, #122, #128, #144, #150, #154, #157, #163, #164, #170, #173, #180, #181, #191`

### 第 2 梯队：极小纯引擎字段/算子补充，零新数据源（5 个 → 累计 `285 / 292`，97.6%）

- [ ] **暴露基准开盘价内置字段 `bench_open`**（阻塞 `2` 个）
  - **现状**：`IndexDailyBar` 表已存储指数 `open`，只需在 `MarketPanel` 与 `BuiltinField` 中暴露 `bench_open`（`(Series, AdjPrice)`）。
  - **涉及因子（Alpha191）**：`#75, #182`
- [ ] **新增指数衰减加权平均算子 `ts_wma(x, d)`**（阻塞 `1` 个）
  - **现状**：需要按权重 $0.9^{d-i}$ 衰减的滚动加权平均。
  - **涉及因子（Alpha191）**：`#27`
- [ ] **新增窗内累计和极值算子 `ts_sumac_max(x, d)` / `ts_sumac_min(x, d)`**（阻塞 `2` 个）
  - **现状**：需要滚动窗口内部分和序列（`SUMAC`）的最大/最小值（用于 R/S 极差统计）。
  - **涉及因子（Alpha191）**：`#165, #183`

### 第 3 梯队：补齐申万三级行业数据与中性化算子（4 个 → 累计 `289 / 292`，99.0%，WQ101 达 101/101）

- [ ] **申万三级行业分类 `IndClass.subindustry` 与 `cs_ind_neutralize_subindustry(x)`**（阻塞 `4` 个）
  - **现状**：`SecurityIndustry` 当前仅覆盖申万一级（`sector`）与申万二级（`industry`），不含三级行业。需在 `qdata` / `qsuite-store` 扩展 `subindustry` 字段，并在 `qsuite-factor` 复用现有分组去均值实现 `cs_ind_neutralize_subindustry(x)`。
  - **涉及因子（WQ101）**：`Alpha#48, #67, #90, #100`

### 第 4 梯队：特殊长尾原语/财报三因子数据（最后 3 个 → 累计 `292 / 292`，100%）

- [ ] **条件样本过滤回归 `FILTER` + `REGBETA`**（阻塞 `1` 个）
  - **现状**：需要在滚动窗口内先按布尔条件过滤样本点（如大盘下跌日），再对剩余子样本执行线性回归求斜率。
  - **涉及因子（Alpha191）**：`#149`
- [ ] **自引用递归求值 `SELF`**（阻塞 `1` 个）
  - **现状**：表达式直接引用自身前一日输出，会打破 `qsuite-factor` 当前无状态 DAG 求值模型，需单独评估是否引入状态递推原语。
  - **涉及因子（Alpha191）**：`#143`
- [ ] **Fama-French 三因子数据（`MKT`/`SMB`/`HML`）+ 多元回归残差 `REGRESI` + `WMA`**（阻塞 `1` 个）
  - **现状**：`HML` 依赖上市公司财报净资产/账面市值比（BM）历史数据，且需多元线性回归残差算子，超出当前纯量价数据边界。
  - **涉及因子（Alpha191）**：`#30`

---

## 二、剩余 35 个因子逐项明细

### A. WorldQuant 101（剩余 4 个）

| 因子 | 梯队 | 阻塞类别 | 具体说明 |
| --- | --- | --- | --- |
| `WQ101 #48` | 第 3 梯队 | 数据 + 算子 | 缺少申万三级行业 `IndClass.subindustry` 及 `cs_ind_neutralize_subindustry`。 |
| `WQ101 #67` | 第 3 梯队 | 数据 + 算子 | 缺少申万三级行业 `IndClass.subindustry` 及 `cs_ind_neutralize_subindustry`。 |
| `WQ101 #90` | 第 3 梯队 | 数据 + 算子 | 缺少申万三级行业 `IndClass.subindustry` 及 `cs_ind_neutralize_subindustry`。 |
| `WQ101 #100` | 第 3 梯队 | 数据 + 算子 | 缺少申万三级行业 `IndClass.subindustry` 及 `cs_ind_neutralize_subindustry`。 |

### B. 国泰君安 Alpha191（剩余 31 个）

| 因子 | 梯队 | 阻塞类别 | 具体说明 |
| --- | --- | --- | --- |
| `Alpha191 #9, #10, #13, #17, #26, #54, #68, #76, #86, #114, #122, #128, #144, #150, #154, #157, #163, #164, #170, #173, #180, #181, #191`（23 个） | 第 1 梯队 | 待编写（已解锁） | 含跨量纲算术/比较/非线性，现已可直接用 `to_raw_number(x)` 复现并回测。 |
| `Alpha191 #75, #182`（2 个） | 第 2 梯队 | 内置字段 | 缺少基准开盘价 `bench_open`（`BANCHMARKINDEXOPEN`）。 |
| `Alpha191 #27` | 第 2 梯队 | 算子 | 缺少指数衰减加权平均 `ts_wma(x, d)`。 |
| `Alpha191 #165, #183`（2 个） | 第 2 梯队 | 算子 | 缺少滚动窗内累计和极值 `SUMAC`（R/S 极差）。 |
| `Alpha191 #149` | 第 4 梯队 | 算子 | 缺少条件样本过滤 `FILTER` 与过滤后回归斜率 `REGBETA`。 |
| `Alpha191 #143` | 第 4 梯队 | 架构/原语 | 缺少自引用递归 `SELF`（引用前一日自身输出）。 |
| `Alpha191 #30` | 第 4 梯队 | 数据 + 算子 | 缺少 `MKT`/`SMB`/`HML` 三因子数据（含财报 BM）与多元回归残差 `REGRESI`、`WMA`。 |

---

## 三、CLI 工具链与 Agent 研究体验优化

- [x] **CLI 全局用户级配置与默认数据路径解析（`qfactor` / `qdata`）**
  - **现状**：已由 `qsuite-storage` 架构统一收口为 `--config` / `qsuited.toml` 配置入口，并在 `qfactor capabilities --json` 的 `env` 字段中输出解析路径与生效来源（`cli` / `env` / `config` / `derived`）。
- [x] **增强 `qfactor capabilities --json` 自省信息粒度**
  - **现状**：已在 `factor_dsl` 中补齐 13 个中缀/一元语法运算符（`syntax_operators`）、逐算子 `type_rule` 与物理量纲推导规则（`typing_rules`），并在 `eval_options` 中补齐 `qfactor eval` 常用 `cli_flags` 与内置评测预处理口径（`preprocessing`）。

---

## 四、常驻后台服务 `qsuited` 与 Web 控制台演进

- [ ] **Web 控制台与 HTTP API 鉴权（面向局域网 / 远程部署）**
  - **背景**：`qsuited` 一期面向本机使用，默认监听 `127.0.0.1` 且不启用鉴权；未来部署至 Linux 服务器并开放局域网或远程访问时，需要保护任务提交、取消与日志读取接口。
  - **目标**：
    - 服务端支持静态 Bearer Token / API Key 配置（`qsuited.toml` 与环境变量 `QSUITED_API_TOKEN`），除 `/api/health` 外所有 `/api/*` 请求校验 `Authorization: Bearer <token>`；
    - 当监听非回环地址（如 `0.0.0.0`）且未配置 Token 时给出强警告或拒绝启动；
    - Web 前端增加 Token 登录/配置弹窗与 401 自动引导重登机制。
- [ ] **盘后定时任务调度器（Cron / 交易日历触发）**
  - **目标**：内置基于交易日历的定时触发器，支持收盘后自动排队执行 `data_sync`、健康校验与失败告警。
- [ ] **行情面板常驻内存与因子/回测直连加速**
  - **目标**：在服务层引入常驻行情数据缓存，逐步减少重复冷启动加载开销。
- [ ] **模拟盘与实盘策略托管**
  - **目标**：复用 `qsuite-plugin-loader` 接入实时行情与策略生命周期托管。
