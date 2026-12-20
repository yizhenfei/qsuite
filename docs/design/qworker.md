# `qworker` 无状态纯算力节点与分布式算力集群设计

> **部分设计已被替代**。早期调度和缓存预算以[任务与算力模型](task-compute-model.md)、[计量与调度](compute-accounting-and-scheduler.md)、[快照与缓存隔离](snapshot-isolation-and-equivalence.md)为准。历史示例仅供追溯。

本文档定义 QSuite 计算面（`bins/qworker` 与 `crates/qsuite-worker-proto`）与控制面（`bins/qsuited` / `crates/qsuite-jobs`）彻底解耦后的正式架构设计，涵盖职责边界、跨任务三维增量共享数据引擎（`SharedDataEngine`）、全局线程池（`ComputePool`）、两阶段分布式挖掘与严格去重流水线、内网双通道协议（WebSocket 多路复用 RPC + HTTP 流式 CAS 缓存）、硬件自省弹性调度与断线零损耗容错机制。

---

## 1. 设计目标与架构原则

在单机阶段，`qsuited` 只能通过本地匿名管道拉起单个同机 `qworker` 子进程，且 `qworker` 直接读写本地 SQLite 数据库（`db/qsuite.db`）并持有明文外部模型密钥，导致常驻主节点必须长期租用高规格 CPU/内存机型，无法按需横向接入多台廉价按量或抢占式（Spot）实例叠加算力。

正式分布式算力架构遵循以下 6 条核心原则：

1. **编排大脑与纯计算肌肉彻底分离**：
   - **`qsuited`（唯一有状态控制面）**：独占本地 SSD 上的单库 SQLite（`db/qsuite.db`）、独占全部外部凭证（`[llm.api_keys]`、本机 `codex` CLI 登录态、Tushare Token）、独占挖掘对话编排（Prompt 构建、异步等待大模型推理响应、边际成本熔断、最终事务落盘）。
   - **`qworker`（100% 无状态纯函数算力节点）**：不链接 SQLite、不持有任何业务 API Key、不需要公网出网带宽，仅常驻 `SharedDataEngine`、`DedupPanelCache`、`EphemeralPanelStash` 与 `ComputePool` 执行确定性纯计算原语。
2. **零外部中间件与零云厂商增值绑定**：
   - 不引入 PostgreSQL（唯一控制面串行落库，单库 SQLite WAL 吞吐余量超过 3 个数量级）；
   - 不引入外部 Message Queue（由 `qsuited` 内置 `WorkerCluster` 基于全局缓存亲和度与实时空闲核数精准点对点调度）；
   - 不依赖宿主机 NFS 或云厂商托管 ACR/NAS。
3. **子批次（Sub-batch）跨机扇出与 Spot 抢占零损耗容错**：
   - LLM 生成的候选先持久化至 `qsuited` 本地库，再将高 CPU 消耗的求值与窗口探测按各在线节点可用核数权重拆分为多个子批次并发扇出（单任务亦可吃满多台算力机）；
   - 任意 Spot 实例中途被回收或断连时，`WorkerCluster` 毫秒级将未完子批次改派至存活节点重算，**已消耗的大模型响应 0 Token 丢失，且无任何半事务脏状态**。
4. **内容寻址（CAS）本地高速行情缓存**：
   - 依托 `market/` 现有的 `manifest.json` + `sha256` 不可变 Parquet 分片，远程 `qworker` 在本地磁盘维护带容量上限（LRU）的 `CasMarketStore`，通过独立 HTTP 流按需拉取（Pull-on-Miss）并做流式 `SHA-256` 强校验原子落盘。
5. **本机与远程 100% 协议同构**：
   - 主节点按需托管的本机 `qworker` 子进程同样通过回环 WebSocket 接入 `WorkerCluster`（仅行情直指本地 `market/` 目录免去二次磁盘缓存），彻底消除双轨通信代码。
6. **100% 数值无损（Bit-Exact）与分布式严格去重**：
   - 多节点分片求值、窗口探测、符号翻转与竞争替换结果与单节点逐位一致；通过控制面内存 `FingerprintIndex` 粗筛 + 课题级 `accepted_epoch` 乐观并发复核，确保多机并发提交绝不漏进高相关重复因子。

---

## 2. 总体拓扑与模块职责

```mermaid
flowchart LR
    subgraph Master["常驻主节点 (轻量控制面, 本地 SSD /data)"]
        subgraph QSuited["qsuited 守护进程"]
            Web["公网 Web & 管理 API (:7878)"]
            Orch["挖掘编排器 (MineOrchestrator / LLM & Codex I/O)"]
            Cluster["内存亲和调度器 (WorkerCluster + FingerprintIndex)"]
            WServer["内网 Worker 服务 (:7879 WS RPC + HTTP CAS)"]
            Web --> Orch --> Cluster <--> WServer
        end
        DB[("SQLite (db/qsuite.db)")]
        Market[("主行情目录 (market/ Parquet)")]
        LocalW["本机按需托管 qworker (并发上限 0..=64)"]

        Orch --> DB
        WServer --> Market
        LocalW <-->|"127.0.0.1 回环 WS"| WServer
        LocalW -->|"直读只读目录"| Market
    end

    subgraph SpotPool["弹性算力池 (同 VPC 按量/Spot Linux + Docker, 免公网 IP)"]
        subgraph RemoteW["远程算力机 1..N: qworker 容器"]
            RPC["WS 多路复用客户端"]
            Kernel["ComputeKernel (ComputePool + SharedDataEngine + DedupPanelCache)"]
            CAS[("本地磁盘 CAS 缓存 (<sha256>.parquet)")]
            RPC --> Kernel --> CAS
        end
    end

    LLM["外部 LLM API / 主节点 Codex CLI"]
    Orch <-->|"仅主节点出网"| LLM
    RemoteW <-->|"私网 :7879 WS RPC + HTTP CAS 流"| WServer
```

| Crate / Binary | 核心职责与依赖边界 |
| --- | --- |
| `crates/qsuite-factor-types` | 定义评测配置/报告、指纹、LightGBM 组合规格、门禁配置（`ComplexityGateConfig` / `QualityGateConfig` / `DedupGateConfig`）、挖掘配置（`MineConfig`）及回测持久化输入的纯数据契约层，切断存储层与协议层对上层业务引擎的反向依赖。 |
| `crates/qsuite-worker-proto` | 定义编译期 `QSUITE_BUILD_ID`、纯 Rust RFC 6455 WebSocket 编解码（`ws`）、`QSW1` `zstd` + JSON + 二进制附件帧协议（`frame`）、硬件自省探测（`hw`）、`KernelBackend` 统一同步计算抽象（含子批次切分与合并）、无状态纯计算原语（覆盖因子挖掘、全局因子治理、课题种子筛选、研究课题因子合成与组合评测 `RunCombine`/`EvalLgbm` 及策略回测 `RunBacktest`）及无状态执行内核 `ComputeKernel`（含 `EphemeralPanelStash`）。**零 `rusqlite`、`qsuite-factor-store`、`qsuite-llm-client`、`ureq` 依赖。** |
| `crates/qsuite-data-engine` | 提供跨会话三维增量共享的 `SharedDataEngine`（按 `(ManifestId, AssetAxis, TimePartition, BuiltinField)` 切块缓存与 Single-Flight 合并加载）。 |
| `crates/qsuite-store` | 管理不可变 Parquet 快照与 `MarketFileResolver` 按需解析钩子，支撑远程节点透明触发 CAS 拉取。 |
| `crates/qsuite-factor-store` | 纯 SQLite 持久化层（零计算引擎、零 `qsuite-worker-proto`、零 `arrow`/`parquet` 依赖），管理研究课题、因子库、因子治理与种子筛选的状态机及批次检查点事务。 |
| `crates/qsuite-research` | 编排研究课题种子筛选与全局因子治理状态流转，通过 `KernelBackend` 将全市场行情面板计算卸载至无状态算力节点（或离线 CLI 会话）。 |
| `crates/qsuite-llm-client` | 零量化领域耦合的通用大模型客户端层（OpenAI 兼容 HTTP 接口、Codex CLI 子进程封装、Token 用量与 `LlmConfig` 校验）。 |
| `crates/qsuite-mining` | 维护盲测信息防火墙、`ComputeBackend` 抽象、按研究课题隔离的内存 `FingerprintIndex`（含 `accepted_epoch` 乐观版本控制）及两阶段 `MineOrchestrator`。 |
| `crates/qsuite-jobs` | 实现 `WorkerCluster`（节点注册、本机子进程按需启停、远程优先三级亲和路由、按 `WorkloadId` 共享本机槽位、加权子批次切分、断线重派）、`CloudAutoscaler`（阿里云 ECS 阶梯自动扩缩容、Spot→按量回退、排空退机与孤儿实例回收）、挖掘波次与后台治理/课题种子异步运行器，以及内网 Axum WS/CAS 服务端。 |
| `bins/qworker` | 纯无状态计算守护进程，仅接收 `--config <qworker.toml>` 单一配置入口，彻底不含任何数据库或外部大模型调用逻辑。 |

---

## 3. `SharedDataEngine` 与 `ComputePool`：单节点内资源共享

在每台 `qworker` 节点内部，所有并发到达的计算批次共享同一套内存行情块与固定大小线程池：

1. **`SharedDataEngine` 三维增量共享**：
   - **最小共享原子块 `FieldBlock`**：以 `(ManifestId, AssetAxis, TimePartition, BuiltinField)` 为键存储 `Arc` 列切片（日频按年切块，单块约 `10.3 MiB`），天然兼容未来分钟线按月/按日切块；
   - **字段级 `Weak` 注册表 + 有界 LRU 保活池（`field_cache_mb`）**：跨批次 100% 共享相同物理内存页；空闲块在 `field_cache_mb` 预算内按 LRU 延迟释放，日终 `ManifestId` 切换时自动淘汰旧世代缓存；
   - **零拷贝时间步视图与统一标的轴**：不同时间窗或 `warmup` 仅增量加载缺失分区；`AllStock` 与宽基指数（如 `000300.SH`）在底层共享同一套全市场标准轴数据块，指数股票池仅做毫秒级内存窄投影，0 重复读盘；
   - **Single-Flight 读盘锁**：按 `(ManifestId, DatasetKey, TimePartition)` 合并并发未命中请求，不同数据集或不同年份分区完全并行加载。
2. **`ComputePool` 固定线程预算与拖尾遥测**：
   - 远程纯算力节点默认开启 `compute_threads = cpu_cores`（100% 吃满可见核心，自动识别 Linux 容器 `cgroup` 配额）；本机托管节点默认开启 `max(cpu_cores - 1, 1)`；
   - 批次内每个候选因子求值、采样指纹提取与历史去重面板重算均拆为单因子工作项投入全局队列公平执行，并在 `eval_breakdown` 中持续输出 `worker_busy_sum_ms` 与 `tail_idle_ms` 拖尾观测指标。

---

## 4. 两阶段分布式挖掘与严格去重流水线

单轮因子挖掘拆分为控制面与计算面协同的两阶段纯函数流水线：

1. **阶段 0：控制面轻量前置拦截与历史指纹同步**
   - `qsuited` 收到大模型响应后立即写入 `mining_messages`，在本地微秒级完成 TOML 解析、强类型量纲检查（`check_factor`）、复杂度门控与课题内 `canonical_hash` 历史查重；
   - `qsuited` 检查内存 `FingerprintIndex`：若当前课题在目标 `(fp_config_hash, expected_dims)` 下存在尚未生成采样指纹的历史 `Accepted` 因子，先通过 `ComputeFingerprints` 分片扇出至 `qworker` 补算并落库。
2. **阶段 1：候选求值与窗口探测跨机子批次扇出（`EvalCandidates`）**
   - **初始求值扇出**：`WorkerCluster` 按在线节点有效空闲核数权重将待测候选切分为多个子批次并发下发；各节点完成求值、自动符号翻转（`sign_flip`）、质量门控与信号健康度检查；对通过质量门控的候选提取约 `80 KB` 的 `WireFingerprint` 回传，并将体积较大的 `DedupRankPanel` 暂存于节点本地有界 **`EphemeralPanelStash`**（默认上限 `512 MiB`、TTL `180s`）；
   - **窗口探测扇出**：若开启 `window_probe`，`qsuited` 统一生成主窗口网格变体并完成跨候选及历史哈希去重后，按候选分组边界（保持同候选变体落在同一节点以共享公共子表达式缓存）再次扇出求值；若更大窗口触发 `warmup` 抬升导致极短日历下采样维度变化，通过 `RefreshFingerprints` 对齐维度。
3. **阶段 2：控制面粗筛 + 亲和节点精算（`ExactDedup`）+ `accepted_epoch` 乐观并发闭环**
   - `qsuited` 记录当前课题 `seen_epoch = accepted_epoch`，在内存 `FingerprintIndex` 上对本轮通过质量门控的优胜候选做微秒级 `screen_prepared_batch` 粗筛（若与历史库及同轮优胜候选均 0 粗筛命中，直接跳过精算判定无冲突）；
   - 若存在疑似冲突，`qsuited` 将优胜候选与疑似冲突因子表达式发往暂存面板命中率最高的亲和 `qworker` 执行 `ExactDedup`（复用 `EphemeralPanelStash` 与 `DedupPanelCache` 算出精确截面秩相关系数、同轮两两精确相关性，以及 `allow_replace` 模式下冲突旧因子的组合指标）；
   - `qsuited` 按候选原始顺序串行决议入库与竞争替换：提交前校验 `accepted_epoch` 是否被同课题并发任务推进；若期间有新入库因子 $\Delta F$，立即对 $\Delta F$ 补做粗筛与按需精算复核，消除并发漏网；
   - 轮次结束下发 `FinalizeRound`（将新入库候选暂存面板晋升至亲和节点 `DedupPanelCache`，并向集群广播被替换旧因子的缓存失效指令 `InvalidateFactors`）。

### 4.1 后台因子库治理与课题种子筛选的无状态卸载

除因子挖掘外，所有涉及多年全市场行情面板（`DataView`）的后台批处理任务同样遵循「**控制面管 SQLite 检查点事务、计算面跑无状态行情求值**」的统一范式，经 `KernelBackend` 接入 `WorkerCluster`：

1. **后台因子库治理（`BackgroundTaskKind::FactorCuration`）**：
   - **控制面零指纹常驻与批量证据预取（Design Rationale：消除控制面内存峰值与单核解压阻塞）**：`qsuited` 启动治理时仅经 `UNIQUE(factor_id, fp_config_hash)` 覆盖索引扫描 `keep` 代表轻量元数据（几万代表仅占数十 MiB，零 `fingerprint_blob` I/O 与零 Zlib 解压），每批历史评估证据通过单条 `IN (...)` 批量查询预取，确保控制面进程常驻内存恒定平滑；
   - **双缓冲 `CurateInspect` 流水线与动态批次缩放**：批大小随集群在线活跃线程数 `parallel_threads()` 自适应缩放（`256..=1024`）；在主线程对当前批执行相关性筛选与 SQLite 原子检查点提交的同时，通过 `KernelBackend::fork()` 在后台预取下一批无状态 `CurateInspect`（跨在线节点加权拆批扇出），并在回放聚类前复核前一批新晋升的高优先级静态同构代表，在保持每条记录 `100%` 逐字段确定性等价的前提下消除批间切换断档；
   - **跨机一致性分片筛选与内存有界流式回退（`CurateScreen`）**：代表指纹库按 `factor_id mod total_shards` 经定向节点路由（`execute_on_worker`）均匀分片至所有活跃 `qworker` 并行筛选（通过 `bucket_key` 隔离桶命名空间，仅 `shard 0` 开启 `include_intra_candidates` 计算同批候选互筛，控制面归并排序后与单机逐位一致）；修订号由各分片有序活跃代表 ID 集的 `SHA-256` 摘要确定性派生，使连续增量治理在缓存未淘汰时实现 `0` 字节历史指纹重传；冷同步时由主线程顺序分块读取压缩态 Blob 并经有界双缓冲通道交由各分片线程并行 Zlib 解压与推送；当单节点分片预估体积超出节点 `memory_limit_mb` 的 `45%` 安全预算（或捕获 `InsufficientMemory`）时，自动倍增逻辑子分片轮转流式筛选，从根源上突破单机物理内存上限；节点扩缩容或 Spot 断连时自动重探测拓扑并自愈重分片。
2. **课题全局因子增量同步（`StudySeedRun`）与统一积压预测 / 核时记账**：
   - `qsuited` 驱动 `study_seed_runs` 状态机与固定 `128` 条粒度的原子检查点：先经 `PrepareSeedEval` 解析评估与指纹配置哈希，本地复用已命中的 `factor_evals` / `factor_fingerprints`，仅将缺失项打包为 `EvalSeeds` 跨集群扇出单遍求值落库；
   - `FactorCuration` 与 `StudySeedRun` 在运行期实时向调度器申报剩余未派发工作量的 `SupplyForecast`（退出时 RAII 自动归零），使 `CloudAutoscaler` 准确感知全量积压按需横向扩容；所有经 `WorkerCluster` 执行的子批次（含同步帧与失败重试尝试）均通过 `BatchAccounting` 守卫在单次 `write_tx` 内原子累加回写 `task_stats.total_core_secs`。
3. **课题因子合成与推进后组合评测（`StudyCombineRun` / `EvalLgbm`）**：
   - `qsuited` 从 SQLite 读取课题样本段契约与入模公式因子的 `expr_toml` 快照，按 FIFO 单并发串行经 `WorkerCluster` 向 `qworker` 下发无状态 `RunCombine` 请求（主节点全程零 `DataEngine` 行情加载）；
   - `qworker` 利用本地 CAS 行情缓存并行求值入模特征和截面预处理，按[组合训练窗口](factor-combine.md#按折推进特征窗口)追加有效样本。训练缓存超过 512 MiB 时按行循环读写匿名临时文件，每折建完 LightGBM `Dataset` 后释放 `train_x` 和 `valid_x`。预测只为依赖递推起点的输入维护独立状态。训练期间通过 `WorkerToMaster::Progress` 帧流式回传总折数与逐折进度，完成后将 `CombineReport` 与各折模型文本一次性回传 `qsuited` 落盘写库。
   - 课题推进解锁新样本段后，`qsuited` 读取已采纳组合模型的归档折模型文件，下发无状态 `EvalLgbm` 至 `qworker` 完成样本外推理与六步模拟评测。
4. **研究课题策略回测（`WorkloadId::BacktestTask` / `RunBacktest`）**：
   - `qsuited` 仅读取 SQLite 中的课题口径、策略构建二进制与挂载的公式因子/LightGBM 折模型元数据，通过 `QSW1` 原始二进制附件下发至 `qworker`；
   - `qworker` 利用 `ComputePool` + `SharedDataEngine` 并行求值所有挂载因子日频信号，并在节点本地驱动 `DynamicStrategy` 与 `BacktestEngine`（远程节点透明经 `CasMarketStore` 按需拉取行情与权益事件 Parquet），将汇总指标、净值序列、成交明细与策略日志回传 `qsuited` 单事务落库。
5. **本机槽位共享与 `0` 槽位挂起保护**：
   - `WorkerCluster` 按 `WorkloadId`（`MiningJob` / `BackgroundTask` / `CurationRun` / `SeedRun` / `CombineRun` / `SegmentLgbmEval` / `BacktestTask`）统一计量本机节点并发度：走本机 `qworker` 时后台治理、种子筛选、因子合成与策略回测同挖掘任务共享 `local_max_concurrent_jobs` 上限，杜绝本机多套全市场面板并发撑爆内存；同时 `/api/workers` 的 `active_jobs` 仅暴露挖掘任务 ID，保持算力归属视图干净；
   - 当主节点本机槽位设为 `0` 且暂无远程算力机在线时，`qsuited` **绝不在进程内回退加载全市场行情**，任务自动挂起等待算力（期间计入 `CloudAutoscaler` `demand_cores` 并随时响应暂停、取消与优雅停机排空），远程节点接入或调大本机槽位后毫秒级自动恢复推进。

---

## 5. 内网双通道协议、版本硬拦截与本地 CAS 缓存

`qsuited` 在内部专用端口（`[worker_server].bind`，外加供本机子进程使用的 `127.0.0.1:0` 随机回环端口）提供统一的内部 Axum 服务：

1. **安全鉴权与版本硬拦截**：
   - 所有 `/internal/v1/*` 请求强制通过 `subtle::ConstantTimeEq` 恒定时间校验 `Authorization: Bearer <auth_token>`（失败返回 `401`）；
   - 强制校验 `X-QSuite-Build-Id` 与主节点编译期 `QSUITE_BUILD_ID` 逐字符一致：若不一致，固定返回 HTTP **`426 Upgrade Required`**，`qworker` 捕获后立即以退出码 **`75`（`EX_TEMPFAIL`）** 退出，由宿主机守护脚本自动拉取最新容器镜像重启对齐。
2. **双通道解耦防队头阻塞**：
   - **`GET /internal/v1/ws`（WebSocket 二进制多路复用帧）**：采用 `QSW1` 帧格式（`zstd` Level 1 实时压缩的 `serde_json` 信封 + 原始二进制指纹附件段，零 Base64 膨胀且 100% 兼容 `Decimal` 与复杂 Serde 标签），承载 `WorkerHello`、并发 `req_id` 请求/响应、`Cancel` 协作中断、`Draining` 排空通知与周期 `Ping/Pong` 保活；
   - **`GET /internal/v1/cas/manifest` 与 `GET /internal/v1/cas/blobs/{sha256}`**：基于主节点 `manifest.json`（含 `manifest.history/`）建立合法 `.parquet` 哈希白名单并以异步文件流零拷贝输出，彻底避免几十 MB 行情分片传输阻塞 WebSocket 心跳与取消指令。
3. **`CasMarketStore` 按需拉取与磁盘 LRU**：
   - 远程 `qworker` 接到请求后先对齐 `manifest.json`，仅在 `DataStore` 实际读取某张表或年份分区且本地缺失时，通过每哈希 Single-Flight 锁流式拉取一次，边收边算 `SHA-256` 与字节长度，校验无误后原子落盘；总缓存超出 `max_cache_gb`（默认 `20 GiB`）时自动按 LRU 清理未锁定旧分片。

---

## 6. 硬件自省弹性容量与调度容错（`WorkerCluster`）

1. **硬件自省与零机型参数配置**：
   - `qworker` 启动自动探测可见 CPU 核数（`cpu_cores`）与物理内存（`total_memory_mb`）并在 `WorkerHello` 上报；远程算力机的 `qworker.toml` 无需配置任何与机型规格绑定的并发槽位数，同一份配置在 16 核、32 核、64 核实例上通用。
2. **本机 `0..=64` 可调兜底与集群动态容量**：
   - Web「全站配置」的「本机挖掘并发上限」控制主节点本机容量（支持 `0..=64`）：设为 `0` 时主节点彻底禁用本机计算（化身纯控制面，可安全降配至 `2C4G` / `2C8G`）；大于 `0` 时无远程算力机将按需自动唤醒本机 `qworker`，空闲满 `idle_timeout_secs`（默认 `300s`）或被远程算力机接管后自动退出归还内存；
   - 每台活跃远程节点按 $\max(\lfloor \text{compute\_threads} / 4 \rfloor, 1)$ 自动向集群叠加并发任务容量。
3. **三级路由与无损恢复**：
   - 派单严格遵循：**远程活跃节点绝对优先（本机仅在无远程节点时兜底） → `panel_scope` 已热缓存软亲和 → 可用核数权重 $\text{compute\_threads} / (\text{active\_batches} + 1)$ 均衡/切分**；
   - 算力机收到 `SIGTERM`（`docker stop`）立即上报 `Draining` 停止接新单，算完在途批次后 `0` 码优雅退出；若遭遇 Spot 强杀或心跳超时断连，在途子批次自动透明重派至其他存活节点，零任务报错、零退避等待。

---

## 7. 云原生按需自动扩缩容（`CloudAutoscaler`）

在手动接入远程算力机之外，`qsuited` 内置纯 Rust 实现的阿里云 ECS OpenAPI（`2014-05-26` + `ACS3-HMAC-SHA256` V3 签名）弹性扩缩容控制器 `CloudAutoscaler`，实现真正的 **按需阶梯扩容与空闲自动归零（Scale-to-Zero）**：

1. **基于物理核数（`demand_cores`）的负载感知弹性扩容**：
   - 废除一刀切的虚拟「4 核槽位」，直接按不同负载的 **CPU 占空比与待处理规模** 折算目标物理核数需求（先扣除已在线的手动远程节点核数 `manual_cores`）：
     - **LLM 因子挖掘任务**（大部分时间等待大模型响应，可多路错峰复用 CPU）：每个排队或运行中的挖掘任务计 **`4` 核**；
     - **后台因子库治理任务（`FactorCuration`）**（100% 连续纯 CPU 满载，支持单批跨机扇出）：每个活跃治理任务保底申请 **1 台整机核数（`max(首选机型 vCPU, 16)` 核）**，绝不与满载挖掘任务挤车；且当剩余待扫因子量大时按 $\lceil \text{remaining} / 8 \rceil$ 动态放大核数需求（上限对齐单批有效并行度 `max(batch_cap, unit_cores)`），自动并发拉起多台云实例速战速决；
     - **课题种子导入筛选（`StudySeedRun`）**（100% 连续纯 CPU 回测与正交去重）：每个活跃种子任务同样保底申请 **1 台整机核数（`>= 16` 核）**，并按剩余待评/待去重候选数 $\lceil \text{remaining} / 4 \rceil$（启动排队阶段即从 SQLite 预估候选池规模，无需等首台开机后再串行补机）动态放大至 `128` 核上限；同时 `evaluate_seeds` 与 `orthogonal` 分块大小随当前后端总线程数动态伸缩（分别自适应 `16..=128` 与 `8..=32`），充分喂饱多机集群；
     - **课题因子合成与跨段组合评测（`StudyCombineRun` / `SegmentLgbmEval`）**（单节点全核并行特征求值 + LightGBM 多线程训练，FIFO 单并发串行执行）：只要存在排队/运行中的合成任务或待执行的推进后组合评测，自动申请 **1 台整机核数（`unit_cores`）** 并立即唤醒 `CloudAutoscaler` 拉起算力机；
   - 只要存在未覆盖的核数缺口且已启用自动扩缩容，按每台实例真实/规格 `vCPU` 核数逐台拉起云实例直至覆盖缺口或达到 `max_instances`（`0..=16`）硬上限。
2. **多机型 × 多可用区 Spot 优先抢购与按量兜底**：
   - 创建实例时强制设置 `InternetMaxBandwidthOut = 0`（零公网 IP，全程纯私网通信），先按配置的 `instance_types × vswitch_ids` 顺序逐一尝试 `SpotAsPriceGo` 抢占式实例（若遇 `InvalidSystemDiskCategory` 自动在同一候选上从 `cloud_essd` 回退尝试 `cloud_efficiency`）；
   - 当全部抢占式候选均因库存不足失败且开启了 `allow_pay_as_you_go_fallback` 时，自动回退尝试 `PostPaid + NoSpot` 按量付费实例；若遇凭证错误或账户余额不足（`NotEnoughBalance`）等致命错误则立即中止回退并上报明确错误。
3. **免公网 `UserData` 自举（兼容官方 Debian 镜像与预装 Docker 自定义镜像）**：
   - 未指定 `image_id` 时自动调用 `DescribeImages` 解析当前地域最新官方 Debian 13/12 `x86_64` 系统镜像并按规格缓存；
   - 开机 `UserData` 自动检测环境：若为纯净官方镜像，直接走阿里云内网源 `mirrors.cloud.aliyuncs.com` 安装 Docker（约 35–45 秒）；若为预装 Docker 的自定义镜像，直接跳过安装在约 10–12 秒内从主节点 `<master_private_ip>:5000` 拉取 `qsuite:latest` 并接入 `:7879`。
4. **优雅排空退机、发版重连宽限与四重防误删护栏**：
   - **空闲归零**：超出当前需求槽位的实例在 `active_batches == 0` 持续满 `idle_shutdown_secs`（默认 `600s`）后，先在 `WorkerCluster` 置为 `Draining` 排空在途计算，确认 `0` 在途后再调用 `DeleteInstances(Force=true)` 释放计费；
   - **发版不杀算力机**：`qsuited` 容器滚动重启时**不销毁**运行中的云算力机，新进程启动后通过实例标签自动重新纳管，并预留重连宽限窗口供远程节点完成 `426 -> exit 75 -> docker pull` 热升级重连；超时未接入（`boot_timeout_secs`）或已关机（`Stopped`）的异常孤儿实例无论开关是否开启均自动回收防漏费；
   - **四重代码级硬护栏**：`delete_managed_instance` 在发起 HTTP 请求前强制校验：① `InstanceChargeType == "PostPaid"`（严禁触碰包年包月机器）；② `qsuite:managed == "cloud-worker"`；③ `qsuite:cluster == <cluster_id>`；④ 私网 IP 不等于 `master_private_ip`；配合阿里云 RAM 标签条件策略，从物理上杜绝误删主节点。
