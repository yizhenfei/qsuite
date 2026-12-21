# QSuite 架构腐化高频探针清单

执行全仓或专题架构审计时，优先按以下常见高命中模式逐一核验源码（并随新架构演进持续扩充）：

1. **SQLite 事务与锁边界**：
   - 在线热备（`VACUUM INTO`）或只读巡检是否误占 `pool.with_writer` 或做整库拷贝（如 `--dry-run`）；
   - `IMMEDIATE write_tx` 内是否夹带 `zlib`/CAS `put_blob` + `fsync` 或网络 I/O；
   - WAL 读事务是否跨海量磁盘文件读取阻塞 `wal_checkpoint`；纯 `SELECT` 是否误用 `write_tx`；异步 Tokio 线程是否直接执行同步 SQLite 调用。
2. **多快照隔离与数据发布**：
   - `qdata sync` 是否把多张表拆成多次独立 `manifest.json` 发布（撕裂快照、击穿 `market_snapshots_keep`）；
   - `DataStore` / 本地 `qworker` / 远端 `CasMarketStore` 是否仍依赖覆写单一 `manifest.json` 或在切快照时清空全量缓存；
   - 持久化缓存哈希（`eval_config_hash`、`combo_hash`、`spec_hash` 等）是否漏加 `manifest_id`；`snapshot_ref` 是否真正落库并接入 GC Pin。
3. **统一任务控制面（`tasks` 单真源）**：
   - 子表是否冗余 `status`/时间戳/进度列并依赖双向触发器胶水；
   - 异步取消 `cancelling` 与两级 `TaskWriteFence`（`write_tx` vs `write_tx_finalizing`）在所有 `TaskKind`、课题级联与子表同步间是否一致；
   - 是否存在游离于 `tasks` 之外的内存队列、单变体空壳表或假抽象 `match TaskKind` 巨型分发。
4. **控制面瘦身与镜像/工具链隔离**：
   - `qsuited` 是否滞留全量解压资产（如指纹/模型）、无用 `SharedDataEngine` 或宿主机同步编译（强绑本机 `WorkerTargetAbi`）；
   - `qworker` 镜像是否混入控制面/编译工具链（`rustc`/`node`/`codex`/`python`/`web/dist`）；动态库插件是否每次新建临时路径 `dlopen`。
5. **算力调度、内存治理与扩缩容**：
   - 旧内存治理器是否已停刷却仍控管压力淘汰分支；是否存在脱离统一预算与 `WorkerTelemetry` 的黑盒缓存；
   - `SupplyForecast` 单位是否与 `estimated_units`/`completed_units` 一致、是否携带硬件能力（GPU/ABI/内存）；
   - `CloudAutoscaler` 从 `plan` 到 `launch_worker` 是否丢弃能力约束，删机复检是否漏掉 `is_drain_complete`。
6. **执行器零拓扑感知**：
   - 领域 crate（`qsuite-research`/`qsuite-mining`）是否枚举节点、硬算节点内存比例、手搓 `thread::scope` / `mpsc` 轮询或与调度器 `PER_TASK` 硬顶冲突；长任务是否漏接进度心跳或不可取消调用。
7. **大载荷序列化与跨引擎数值语义**：
   - 二进制载荷（如 `Vec<u8>` 权重、多 MB 模型树）是否被 `serde_json` 编为整数数组或内联 JSON RPC；
   - 因子引擎 / 评测 / LGBM / GRU 的截面预处理（`cs_zscore`/`rank`/`median`）、`embargo` 天数、基础可投资掩码是否悄悄分叉；`DataStore` 是否对 CAS 已校验文件重复算 SHA-256。
8. **跨层契约、权限与守卫盲区**：
   - 前后端字段改名是否同步（如鉴权响应、任务错误外壳、`error_message`、`/workers` 字段、TS 重名接口合并、8 处私有重复状态词典、旧并发字段残留）；
   - 远程 CLI / RBAC 是否存在写旁路、双 ID 命名空间碰撞、`/api/capabilities` 表清单滞后或 `--json` 非 JSON 错误；
   - `sre_probe.py` 白名单、`systemd`/`launchd` 停机超时、`infra/devbox/test.sh`、CI 门禁、`check-invariants.py` 与文档/样例配置是否随代码演进同步。
