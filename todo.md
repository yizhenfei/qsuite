# WorldQuant 101 与 Alpha191 因子复现总待办清单（TODO）

本清单统一跟踪 **WorldQuant 101**（Kakushadze 2016，arXiv:1601.00991）与 **国泰君安 Alpha191**（共 **292** 个原版公式因子）在 QSuite 上的复现进度与剩余待补能力。

- **总体已完成**：**`290 / 292（99.3%）`**
  - WorldQuant 101：**`101 / 101（100.0%）`**（见 `factors/wq101/`）
  - 国泰君安 Alpha191：**`189 / 191（99.0%）`**（见 `factors/alpha191/`，其中 25 个与 WQ101 `expr_hash` 等价去重）
- **总体剩余未复现（本清单跟踪）**：**`2` 个**（WQ101 剩 `0` 个 + Alpha191 剩 `2` 个）

---

## 一、按落地梯队与所需能力汇总

### 第 1 梯队：零引擎改动，已完成（23 个 → 累计 `280 / 292`，95.9%）

- [x] **使用 `to_raw_number(x)` 补齐 Alpha191 跨量纲因子**（`23` 个）
  - **现状**：已全部编写并通过 `qfactor check`（其中 `to_raw_number(x)` 亦同步放宽至支持 `Series<numeric>` 以解锁 `#181`；`#86` 与 `wq101_alpha046` 的 `expr_hash` 等价）。
  - **涉及因子（Alpha191）**：`#9, #10, #13, #17, #26, #54, #68, #76, #86, #114, #122, #128, #144, #150, #154, #157, #163, #164, #170, #173, #180, #181, #191`

### 第 2 梯队：极小纯引擎字段/算子补充，已完成（5 个 → 累计 `285 / 292`，97.6%）

- [x] **暴露基准开盘价内置字段 `bench_open`**（`2` 个）
  - **现状**：已在 `MarketPanel` 与 `BuiltinField` 中暴露 `bench_open`（`(Series, AdjPrice)`），并完成 `#75, #182` 复现与校验。
  - **涉及因子（Alpha191）**：`#75, #182`
- [x] **新增指数衰减加权平均算子 `ts_wma(x, d)`**（`1` 个）
  - **现状**：已实现权重按 $0.9^{d-i}$ 衰减的滚动加权平均 `ts_wma(x, d)`，并完成 `#27` 复现与校验。
  - **涉及因子（Alpha191）**：`#27`
- [x] **新增窗内累计和极值算子 `ts_sumac_max(x, d)` / `ts_sumac_min(x, d)`**（`2` 个）
  - **现状**：已实现滚动窗口部分和极值算子，并完成 `#165, #183` 复现与校验。
  - **涉及因子（Alpha191）**：`#165, #183`

### 第 3 梯队：补齐申万三级行业数据与中性化算子，已完成（4 个 → 累计 `289 / 292`，99.0%，WQ101 达 101/101）

- [x] **申万三级行业分类 `IndClass.subindustry` 与 `cs_ind_neutralize_subindustry(x)`**（`4` 个）
  - **现状**：已在 `qsuite-core` / `qsuite-store`（兼容旧版 Parquet 回退至 `industry`）/ `qsuite-ingest`（申万三级行业采集与对账）/ `qsuite-factor` 完整打通 `subindustry` 与 `cs_ind_neutralize_subindustry(x)`，并完成 WQ101 `#48, #67, #90, #100` 复现与校验。
  - **涉及因子（WQ101）**：`Alpha#48, #67, #90, #100`

### 第 4 梯队：特殊长尾原语/财报三因子数据（剩余 2 个 → 累计 `292 / 292`，100%）

- [x] **条件样本过滤回归 `ts_regbeta_if(y, x, cond, d)`**（`1` 个）
  - **现状**：已实现带布尔掩码的滚动窗口一元 OLS 斜率算子 `ts_regbeta_if(y, x, cond, d)`，并完成 `#149` 复现与校验。
  - **涉及因子（Alpha191）**：`#149`
- [ ] **自引用递归求值 `SELF`**（阻塞 `1` 个）
  - **现状**：表达式直接引用自身前一日输出，会打破 `qsuite-factor` 当前无状态 DAG 求值模型，需单独评估是否引入状态递推原语。
  - **涉及因子（Alpha191）**：`#143`
- [ ] **Fama-French 三因子数据（`MKT`/`SMB`/`HML`）+ 多元回归残差 `REGRESI` + `WMA`**（阻塞 `1` 个）
  - **现状**：`HML` 依赖上市公司财报净资产/账面市值比（BM）历史数据，且需多元线性回归残差算子，超出当前纯量价数据边界。
  - **涉及因子（Alpha191）**：`#30`

---

## 二、剩余 2 个因子逐项明细

### A. WorldQuant 101（已全部完成 `101 / 101`）

无剩余未复现因子。

### B. 国泰君安 Alpha191（剩余 2 个）

| 因子 | 梯队 | 阻塞类别 | 具体说明 |
| --- | --- | --- | --- |
| `Alpha191 #143` | 第 4 梯队 | 架构/原语 | 缺少自引用递归 `SELF`（引用前一日自身输出）。 |
| `Alpha191 #30` | 第 4 梯队 | 数据 + 算子 | 缺少 `MKT`/`SMB`/`HML` 三因子数据（含财报 BM）与多元回归残差 `REGRESI`。 |

---

## 三、CLI 工具链与 Agent 研究体验优化

- [x] **CLI 全局用户级配置与默认数据路径解析（`qfactor` / `qdata`）**
  - **现状**：已由 `qsuite-storage` 架构统一收口为 `--config` / `qsuited.toml` 配置入口，并在 `qfactor capabilities --json` 的 `env` 字段中输出解析路径与生效来源（`cli` / `env` / `config` / `derived`）。
- [x] **增强 `qfactor capabilities --json` 自省信息粒度**
  - **现状**：已在 `factor_dsl` 中补齐 13 个中缀/一元语法运算符（`syntax_operators`）、逐算子 `type_rule` 与物理量纲推导规则（`typing_rules`），并在 `eval_options` 中补齐 `qfactor eval` 常用 `cli_flags` 与内置评测预处理口径（`preprocessing`）。

---

## 四、常驻后台服务 `qsuited` 与 Web 控制台演进

- [x] **Web 控制台与 HTTP API 鉴权（面向局域网 / 远程部署）**
  - **现状**：已落地内置单用户登录方案（见 `docs/design/qsuited-auth.md`）：在 `qsuited.toml` 中通过可选 `[auth]` 段配置 `username` 与 Argon2id `password_hash`（配套 `qsuited auth hash-password` 生成命令）；采用 30 天长效 `HttpOnly; SameSite=Lax` 签名 Cookie（持久化密钥重启不掉线、改密码自动失效、半期滑动续期）、IP 维度登录防爆破限速（`429` + `Retry-After`）、非回环无鉴权启动告警、基础跨站 `Origin` 校验，以及 Web 登录页、401 自动退回登录与顶栏退出入口。本机未配置 `[auth]` 时保持免登兼容。
- [ ] **盘后定时任务调度器（Cron / 交易日历触发）**
  - **目标**：内置基于交易日历的定时触发器，支持收盘后自动排队执行 `data_sync`、健康校验与失败告警。
- [ ] **行情面板常驻内存与因子/回测直连加速**
  - **目标**：在服务层引入常驻行情数据缓存，逐步减少重复冷启动加载开销（见 `docs/design/qworker.md`）。
- [ ] **模拟盘与实盘策略托管**
  - **目标**：复用 `qsuite-plugin-loader` 接入实时行情与策略生命周期托管。
- [ ] **移除 `MineConfig` 中旧版 `[gate0_complexity]` / `[gate1_quality]` / `[gate2_dedup]` TOML 段落兼容别名**
  - **目标**：待阿里云及本机所有使用旧段落名的历史/在途挖掘任务结束不再续跑后，删除 `crates/qsuite-factor-types/src/mining.rs` 中的 3 处 `#[serde(alias = ...)]` 及对应兼容单测，彻底清理历史兼容包袱。

---

## 五、计算引擎性能与缓存局部性优化

- [ ] **算子内部分块工作窃取并行（消除批次尾声慢因子长尾）**
  - **背景**：`qworker` 一期仅按 `compute_threads` 在因子粒度共享全局线程池，不动算子内部逻辑，并在 `eval_breakdown` 中记录长尾空等时间 `tail_idle_ms`。
  - **目标**：根据生产环境真实 `tail_idle_ms` 占比决定是否引入 `rayon` 两级工作窃取并行，使空闲核自动协助计算尾声慢因子（及手动单因子 `qfactor eval`）的内部分块。
- [x] **时序滚动算子按连续标的条带（Tile）纵向滑窗求值**
  - **现状**：已在 `crates/qsuite-factor/src/ts_ops.rs` 中将全部窗口型时序算子改为 `TILE = 16` 列分块转置 + 按窗口长度 `d` 分块的无减法前缀/后缀合并（`TsStd` / `TsCorr` 采用 Welford + Chan/Pébay 矩合并，`TsDelay` / `TsDelta` / `TsRet` 行级顺序扫描）；在 `5,568 标的 × 1,460 交易日` 基准下 `d = 20` 提速 **11x ~ 30x**、`d = 120` 提速 **15x ~ 161x**。
- [ ] **事件驱动稀疏标的宽字段点查局部性评估**
  - **背景**：纯列存（SoA）下同一标的的不同字段分布在独立内存块中；未来若回测/实盘出现“少量触发标的 × 同时随机读取数十个字段”的访问模式，会产生多路 Cache Miss / TLB 开销，届时按实测决定是否引入紧凑行视图或混合布局。
