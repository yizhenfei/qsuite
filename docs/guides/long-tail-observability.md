# 长尾诊断日志

用于隔离环境中追踪单因子评测、回测、滚动建集和 A 股 GRU 训练。控制端按任务代次记录，qworker 按收到的实际请求记录。进程不保存诊断文件，不新增 RPC、查询或任务事件。

## 启用与提取

默认关闭。用同一构建的 qsuited 和 qworker，沿用隔离实例的启动命令。在各进程启动环境中设置下表变量。本机子进程继承，单独启动的 qworker 需分别设置。诊断行直接进入 stderr，与 RUST_LOG 和日志目录无关。不要将混合 stderr 原样分享。

|环境变量|默认值|作用|
|---|---|---|
|QSUITE_TAIL_SECS|0|首次检查开关起计的秒数，最大 86400。缺失、非法或 0 关闭|
|QSUITE_TAIL_EVERY|16|ScreenTop5、EvalSeeds 和 RankCorrelation 的请求抽样分母，1 全取，两端保持一致。0 按 1 处理|
|QSUITE_TAIL_GRU|1|0 关闭线程、计划和峰值探针|
|QSUITE_TAIL_RANK|1|0 关闭初筛执行图探针|

单代约 2544 秒的排查可预留启动、排队和收尾时间，在两个独立终端分别启动已配对的回环沙盒。下例只使用隔离配置和私有采集目录。

```bash
umask 077
QSUITE_TAIL_SECS=5400 QSUITE_TAIL_EVERY=1 qsuited --config "$SANDBOX/qsuited.toml" 2>"$CAPTURE/control.stderr"
# 独立节点所在终端也设置 umask 和目录变量
umask 077
QSUITE_TAIL_SECS=5400 QSUITE_TAIL_EVERY=1 qworker --config "$SANDBOX/qworker.toml" 2>"$CAPTURE/node.stderr"
```

各进程独立起算，qworker 在首次会话处理请求前初始化。重连不重置期限。到期停止新增行，在途请求的收尾也可能缺失，已入队行仍可能写出。缺少结束行的请求按不完整统计，不能由最后一行推断成功、取消或超时。600 或 900 秒只适合短测。重新启动不带变量的进程即可关闭。容器启动脚本 `deploy/run-remote-worker.sh` 没有透传这些变量，需要另行注入并在容器回收前独立采集 stderr。

本机离线测试在工作树下生成临时产物。

```bash
export CARGO_NET_OFFLINE=true
export CARGO_TARGET_DIR="$PWD/target" CARGO_BUILD_BUILD_DIR="$PWD/target"
cargo build --offline --locked -j2 --bin qworker
umask 077
QSUITE_TEST_TAIL_CHILD=1 QSUITE_TAIL_SECS=600 QSUITE_TAIL_EVERY=1 \
  cargo nextest run --locked --offline --build-jobs 2 --no-capture -p qsuite-jobs \
  --test distributed_cluster -E 'test(long_tail::local_round_trip) | test(rolling_factor_set_distributed) | test(sharded_gru_across_two_workers)' \
  >target/tail.stdout 2>target/tail.stderr
jq -Rc 'fromjson? | select(.qsuite_tail == 1)' target/tail.stderr >target/tail.jsonl
```

测试 `long_tail::local_round_trip` 另起隔离进程设置开关，验证本机单评和滚动的端到端关联。单独采集时可在该测试的命令前加 `QSUITE_TEST_TAIL_CHILD=1`，将子进程 stderr 直接留给采集端。

每进程有一个 256 行队列。生产者只尝试入队，stage 和 span 直接传递定长字段。独立线程复用缓冲区逐行序列化并写 JSON Lines，不等凑批。队满、写入失败、消费端已关闭均丢弃诊断。进程退出不等待排空，任务截断、进程终止与丢行可能没有结束记录。节点每分钟最多入选 60 次，普通动作至多使用前 48 个名额。汇总数字是消费时读取的进程累计快照，`eligible` 为候选请求、`sampled` 为抽中请求、`emitted` 为此前已写行数、`dropped` 包括限额及队列或写入丢弃。其中 rate_dropped 是限额丢失子集，预热也消耗普通配额。按 process 取各计数最大可见值，不跨进程相减。已解析记录数与 emitted 最大值加一核对。sampled/eligible 为请求抽样比例，rate_dropped/sampled 为节点限额损失。消费时的快照并非原子，最后一次写出后发生的丢失仍然未知。即便正常退出也不保证尾部写出。按动作核对可配对请求数和控制端已发抽中请求数，单列缺失，不拿事件行数减请求数。

## 关联与时钟

- 顶层 `process` 是随机进程号，`build` 是构建标识摘要。事件在 `data.event`，字段在 `data.fields`。同一进程按 `data.at_us` 排序。它是相对于诊断启动的单调微秒，所有 `*_us` 时间点共享该原点。以认领的 `commit_us` 为零点计算任务偏移。绝对 `utc_us` 和 `enqueued_utc_us` 只用于对照外部时间及估算排队，负差或时钟跳变归未知。
- 控制端以 `process + scope.task_id + scope.run_epoch` 分组。批次加 `batch_id`，逻辑块加 `range.start/end`（左闭右开），尝试加 `chunk_id + attempt_id`。同窗可有多批从零开始的范围。请求级键为 `key.session + key.req_id + request.kind + request.action`。会话与构建标识均以原 UTF-8 字节的 SHA-256 前 32 个小写十六进制字符代替。跨端对同一键要求恰一条可识别的 attempt、一条 worker，并核对完整 request。仅使用 identifiable=true。原执行器从 TaskContext 同代的 scoped manager 取得认领身份，首次 pin 前若已被恢复重领，实际读取的代次与原认领不一致则 run_epoch 为空。出现代次不明、多进程多候选、会话缺失或重连歧义时不配对。节点没有任务号。日志不含节点原名、地址、路径、配置正文、策略、表达式、模型或错误原文。
- `registered` 给出 worker_id 与会话在控制端的映射。跨进程不做单调时间作差。节点执行取 worker.elapsed_us，控制端 RTT 取 attempt.rtt_us。不能从线程数或进程年龄推断云实例类型或年龄。按 g、批宽和动作分别报告可配对数、候选数和未配对率，不能只保留成功匹配样本。
- 只合并具备独立业务起止点的白名单区间。先核验身份、因果和阶段结果，再算区间并集。缺点、非法倒序、冲突的胜出键或重复提交单列。并发区间取并集，RTT 内部、嵌套阶段、预取和前台不能重复相加。不得将未解释差额补入某个阶段。

### 节点执行与回包

节点 `start_us` 取阻塞执行入口，与业务排队计时共用时点。内核返回时一次取点，同时计算 `worker_elapsed_ms` 和日志 `data.at_us`。`elapsed_us = data.at_us − start_us`，与毫秒值比较允许取整差。排空拒绝未运行内核，标为 draining。节点行在检查 CAS 并尝试提交有序回包后构造，`report_us` 和 `utc_us` 对应报告阶段。所有事件的 `built_us` 取字段构造后、尝试入队前，不含队列写出。

`kernel_status` 记录计算结果。`reply` 为 cas_failed、fallback（编码降级为错误回包）、send_failed 或 submitted。前三种的 `status` 都为 error，submitted 沿用内核状态。提交有序缓冲后仍可能断连。成功样本要求同键 worker 的内核和状态均为 ok、reply=submitted，并核对控制端 written、delivered、验收、结算和最终任务结果。

### 计时口径

单评和回测创建成功时，`submit` 以 task_id 关联同进程首次认领。start_us 为提交入口，blocking_enter_us 为回测阻塞线程实际进入，tx_start_us 和 commit_us 包围创建事务。批量创建的多个任务共享同一段耗时。样本外批量评测仅记录创建事务。进程内排队以创建提交至首次认领提交为界，含认领事务，claim.start_us 标记该次认领调用，claim.commit_us 取认领事务返回点，claim.at_us 在控制信号注册并释放认领锁后采集。重启、重复认领、时间倒序或缺提交时不推算单调排队时长。

嵌入 JobManager 的离线驱动可用同一进程的 `qsuite_worker_proto::observe::now()` 在提交前和终态读回后各取一次偏移。驱动提交前到 submit.start_us、finish 返回点到驱动读回属驱动边界开销。控制端任务窗从 claim.commit_us 到 finish.at_us，回测保存成功的 backtest_commit 与 finish 之间仍有任务收尾。主口径为单次请求从 attempt.grant_us 至该 attempt 事件的 data.at_us。grant_us 取调度器在授权后、登记 pending 前的时点，allocated_us 为调用方恢复。接着分别看 cleared_us、rtt_start_us、encoded_us、enqueued_us、wire 写入与读回、resumed_us、joined_us、accept_us、validated_us、settle_return_us 和 inserted_us。RTT 是其中 rtt_start_us 到 resumed_us，不作为内部缺测段的替代值。settle_return_us 包括等待调度锁和结算，inserted_us 在插入成功并放锁后，之后至 attempt 记录是进度与记账收尾。batch.scan_us 可早于本批 call_us。写方可能先于 enqueued_us 收到消息，核对 pending 需重新取得节点锁，因此实际起写晚于或等于 enqueued_us。接收方可能先于 delivered 记录恢复。重叠区间取并集，缺失或倒序的等待段不补零。迟到回包不参与成功样本。以各自单调边界求交并，微秒取整可能相差 1 微秒。独立驱动进程只能用自己的本地耗时核对，不能直接拼接各自偏移。

单评和回测的 runtime 记录运行时切入 start_us、进入后 entered_us 和异步体首轮执行 at_us。affinity 从 compute_us 到亲和选择完成，回测内含 lock_us 到 locked_us 的节点锁等待。batch.ready 是首轮就绪检查及等待状态更新，locking_us 到 call_us 包含取得调度器和节点双锁。attempt.decision_us 是实际获批轮取得双锁后的时点，可能晚于首次 call_us。post_accept 是验收返回后的进度与本次记账调用。batch.collect 是非流式末轮取出连续结果及核对剩余任务的起止。

请求归因可取清等待、刷账、编码、入队、写帧、解码、交付、验收、结算、插入和进度记账的实际区间。写完到收帧仅作 RPC 在途区间单列，内含链路、排队和执行，不能作为节点耗时。分别报告不含和包含在途区间的剩余时间。授权到分配返回、入队返回到写帧开始、交付返回到接收方恢复、异步任务恢复到 join 等交接差值单列，禁止用相邻时间点、RTT 或总时长补齐未解释区间。

### 控制端交接

抽中的请求在原有 attempt、wire 事件的 `fields.handoff` 中携带以下时间点。按同一进程、会话、请求及上述完整身份检查，要求 written 与 delivered 各一条、节点回包成功、验收和唯一插入有效。失败、取消、未采样和旧日志可能没有这些边界。缺点单列，不能计入完整链。

|交接|同一请求的起止与核验|
|---|---|
|发送通道|attempt.submit_us（handoff 内）在发送调用前，written.dequeued_us 在 writer 取走消息时。与编码后的入队调用有重叠。written.locked_us 为取得节点锁，checked_us 为核验 pending 并放锁后。单列收件到取锁、取锁到检查结束，要求 enqueued_us ≤ locked_us ≤ checked_us ≤ 起写。|
|回包通道|delivered.send_us、sent_us 包围 oneshot 发送。attempt.poll_us、received_us 包围实际读到回包的那次轮询。last_pending_us 为最近一次未就绪轮询结束，可为空。发送开始到读到回包是交接历时，要求 send_us ≤ received_us。轮询可先于发送开始，sent_us 可晚于 received_us。|
|结果收取|子任务在返回结果前记 ready_us，父端成功取出后、处理其他字段前记 taken_us。branch 的 try、select 对应普通和流式的两种取出方式，ordered_try、ordered_select 对应有序流。要求 resumed_us ≤ ready_us ≤ taken_us ≤ joined_us。|

按请求保留原区间结果。补充口径只将上述发送到取走、节点检查、回包发送到接收和 ready_us 到 taken_us 的独立区间与原区间取并集，裁到 grant_us 至 attempt.at_us。两种口径均单列在途。交接历时可能包含任务收尾、唤醒、协调方其他工作及背压，无法单独证明 CPU 调度等待。其他请求、批次刷账与外层任务耗时均不能抵扣本次缺口。

## 请求与提交

|事件|含义|
|---|---|
|claim、stage、finish|认领提交、执行与各阻塞队列边界、finish_enter、终态事务开始 tx_start_us、返回 committed 和真实 status。elapsed_ms 沿用原执行口径|
|span、bind_tx|assemble 包围请求组装，snapshot 区分首次绑定、复用与无清单。start_us、stamp_us、commit_us 分别是绑定事务请求、业务戳和成功返回。accounting 记录统计刷盘调用，returned 只代表函数返回。serialize 后的 result_tx 记录结果事务外层，异常退出标 interrupted|
|admit、batch|check_start_us 至 admit 为任务状态校验和入场准备，admit_rejected 记录超大输入。实际输入规模，首次批数或字节拒绝、准入挂起累计 admission_wait_us、入队、首次本批调用 call_us、扫描 scan_us、候选 candidate_us、授权 grant_us。本机准备分别记录开始、获得 child 锁、排空、开始注册和返回。same_flow、cross_flow、backoff、ineligible、resources 是扫描计数，包含别批发起的扫描。wait_us 是本批 pending 时等待事件的累计时间|
|dispatch、attempt|实际动作及派发 UTC、请求范围、清等待、RTT 开始、编码、入队、接收方恢复、验收和 stats。send 区分未入队与已入队。status、error、settled、disposition 区分超时、断线、拒绝、重派、拆块重试、失效、取消、中间瓦片和唯一插入。abandoned 表示持有上下文的工作被丢弃。另查 stream_cancelled、request_cancelled 和同代终态。失败尝试与采纳成本分开|
|wire|写帧起止和结果，收帧、解码、交付。written 才表示写帧成功。late、unmatched、wrong_session、unsent_closed 都不能作为成功回包。无写帧记录时发送结果未知|
|merge、backtest_commit|merge.start_us 至该条事件为响应汇集到合并返回。回测从 backtest_read、backtest_planned、plugin_select、backtest_dispatch_queued 到 backtest_dispatch 分开查看构造前准备，backtest_compute_return、backtest_supply_cleared 和 backtest_dispatch_return 分别标记合并返回后恢复、撤销需求和派发线程返回。backtest_save_queued 和 backtest_save 区分收尾排队。归档 archive 与 backtest_tx 之后，backtest_save_return、backtest_save_resumed 和 execute_return 分别标记保存函数返回、异步恢复和执行器返回。单评用 eval_compute_return、eval_save_return 与 eval_save_resumed 对照。pin_start 到 snapshot 开始含首次绑定上下文校验，batch_drain 是非流式收齐后的末次检查与等待清理。回测还要求唯一插入、合并成功、归档成功、complete_with_archive 返回真实 run_id。winner 内含任务代次、请求键、节点和尝试。另核对同代 finish 成功。plugin_retry、abi_retry 只作重派提示|

回测统计只纳入 `cn_a=true`、有完整 timing、`n>0`、唯一提交和唯一匹配的已完成 run。依次报告各层样本数和剔除数。空挂载保留 0，缺 timing 保留 null。直接命中率取 Σhits/Σn，合流率取 Σcoalesced/Σn，未中率取 Σ(n−hits−coalesced)/Σn。无分母不出比率。

## 滚动窗口与执行图

`scope` 增加 set_id、segment、从零开始的 window、prefetch、wave、comparison 和评排周期 h。下一窗的预取标在目标窗，父窗为其前一窗。恢复用 task_id、run_epoch 和 commit_seq 区分。按执行角色统计成本，按目标窗去重业务结果。

- window_enter、window、prefetch_plan、spawn、prefetch、foreground、prefetch_stop 和 join 描述窗口、子线程与前台区间。foreground 覆盖选择至完成窗检查点。prefetch_stop.overlap_us 取两个回调的区间交集，tail_us 从前台回调返回到 join 返回，包含轮询等待。join 自身为调用耗时。精确到断点的总等待取 join 返回减完成窗提交。未启用、仅前台、争用、启动失败和取消分别查看 prefetch_disabled、foreground_only、fill_contended、spawn_failed 和 span.status。
- evaluation 中 g 为 Gate::for_spec 选出的实际初筛周期。screened、evaluated 分别表示计划初筛、全评数量，required 是本窗必须全评的候选数。分开记录屏选及全评缓存读取、写入的次数和累计微秒。full_hits 取最后一次查缺时的命中数量，回读新写入行不算命中。
- corr.phase 区分 kept 与 peer。expected、valid 表示逻辑块应收与实际验收数。previous、last 是按成功验收顺序保留的 [块下标, 单调微秒]。单块无 previous。流成功关闭、校验去重且全部收齐才标 complete。空、缺块、重复、取消或失败均不产生完整末块。close_us 是流调用返回。wave_decided 中 kept_checked、peer_checked 为 false 表示本波跳过该比较。决策后核对 checkpoint 的 candidates、wave、window 阶段和提交序号。publish 单独计量最终替换切片与重建并集的整个事务。
- batch.widths、expressions、core_us 分别按 1、2–8、9–32、33–128、129–256、257 以上分桶汇总采纳块数、表达式数和记账核微秒。仅统计请求 items 长度等于 end−start 且与 completed_units 相符的 ScreenTop5 和 EvalSeeds。估算核秒沿用 stats.is_cpu_time_exact 的口径。
- worker.rank 的 cols 为实际行情列宽。expressions、with_rank 在参数覆盖后按可达图统计，operators 和 ranks 只统计实际调用，缓存命中不重复算共享初始化。eligible 要求实际初筛 g>1、d>1、Panel、同一节点仅一次使用、已有输出行掩码许可、没有下游时序依赖、非共享初始化、非流式且整图没有 TsSma。命名节点被两次引用与分别展开两个调用分开统计，g=1 的预热前缀不产生可裁量。calls 以 Lane::rank 的有限输出数还原有效 rank_window 次数，skippable 仅取可裁节点中未选行的有效调用，beneficiaries 要求存在这样的调用。rank_ns、eligible_ns 为算子累计工作时间。分别看 Σeligible/Σranks、Σbeneficiaries/Σexpressions 和 Σskippable/Σcalls。没有裁剪运算，耗时不能直接解释成可节省的墙钟。

## 相关性选点与阶段观测（RankCorrelation）

仅面向 `ComputeKind::RankCorrelation`（`CorrMatrix` 与 `CorrPairSpill`）补齐派发帧与 worker 分阶段本机单调计时；不改变选点比较式、立即派发、锁序、计量、缓存键或协议。沿用 `QSUITE_TAIL_SECS`、`QSUITE_TAIL_EVERY` 与 `QSUITE_TAIL_RANK`（`0` 仅关闭 worker 侧 `worker.rank_corr` 与初筛执行图探针，若 `QSUITE_TAIL_SECS > 0` 控制端仍会产出 `rank_placement`）。默认关闭（`QSUITE_TAIL_SECS = 0`）时，控制端与 worker 仅做缓存开关检查，不构造 `RankPlacementCapture`、`RankCorrObservation`、`Action` 或节点本地 `Arc/Mutex`（仅保留 `ChunkAdmission` 内两个轻量 `AtomicU64` 按请求缓存计数）；开启总开关（`QSUITE_TAIL_SECS > 0`）时，控制端每次 `allocate` 在锁外预分配定长 `RankPlacementCapture`，双锁内零堆分配。

- **请求键与动作**：`rank_placement.action`、`dispatch.request.action`、`attempt.request.action` 与 `worker.rank_corr.mode` 共享同一实际载荷判定（`Action::new(&payload)` 与 `RankCorrObservation::for_request` 均调用 `observe::rank_corr_action(&payload)`）：`allocate_observed` 返回的 `PendingRankPlacement` 在所有锁外由 `Dispatch::send` 于最终载荷构造且入队成功后，直接取同一次 `Action::new(&payload)` 的动作发出（不增加锁内查找/重算/载荷复制，不改变 `#298` `enqueued` 打点时序）。直传 `CorrPairSpill` 与切块派生溢写均输出 `corr_pair_spill`，普通/非溢写 `CorrMatrix` 输出 `corr_matrix`；非 `granted` 帧（含 `send_failed` 与 `not_dispatched`）输出 `action: null`、`key: null`、`identifiable: false`（不参与配对或分母）。`Action` 补充 `queries`、`targets` 和精确 `pairs`（空矩阵为 `0`，不做 `.max(1)` 钳制）。控制端与 worker 复用 `key.session`（会话 SHA-256 前 32 位小写十六进制）、`key.req_id`、`request.kind` 与 `request.action` 配对；严禁输出原始会话、节点地址、路径、表达式、因子名或错误原文。
- **控制端 `rank_placement` 事件**：在 `WorkerCluster::allocate` 持有 `scheduler` 与 `nodes` 锁期间，仅在 `next_observed` 筛选和打分当帧向栈上/锁外预分配的定长只追加阶段缓冲区（`RankPlacementCapture`）O(1) 记录原分支已求得标量（零堆分配、零线性查找、零额外遍历、零格式化、零日志、零阻塞、零二次调用资格检查/`idle_fits`/`now_fits`/`rejected`/`can_admit`/`score`/`gap()`/`Plan::tile()`/`Tile::units()`/`Tile::identity()`），并在显式 `drop(nodes); drop(scheduler);` 后才补齐 `granted` 帧的 `Attempt` 元数据、构造 `PendingRankPlacement`、做线性归并、状态签名计算、JSON 构造并尝试入队；凡当帧或该节点未求值的字段一律显式输出 `null`，严禁以 `false` 或 `0` 填充。
  - **关联与身份**：含 `frame_id`、`scope`、`batch_id`、`chunk_id`、`range`（左闭右开）、`is_ordered`、`batch_len`、`is_retry`、`memory_retry`、`busy_retries`、`avoid_worker`、`tile`（`rows`/`cols`/`spill`/`units`；仅在进入打分循环且存在分块计划时直接复用该次已求得的 `(tile, tile.units())` 经 `identity_from_units` 写入，覆盖 `granted`、`lost_cross_flow`、`send_failed` 与 `not_dispatched`；未进入打分的前置退出 `no_candidate`/`no_eligible_nodes`/`lookahead_cap`/`backoff`/`hard_error`/`same_flow`/`paused`/`buffer_watermark`/`no_ready_item`/`missing_spec` 及未分块矩阵一律显式为 `null`，不在 `budgets()` 中预读、也不在锁内外二次求值）、`local_enabled`、`concentrate`、`unit_core_secs`、`cold_fetch_secs` 与 `outcome`（`granted`、`lost_cross_flow`、`no_eligible_nodes`、`no_candidate`、`lookahead_cap`、`same_flow`、`backoff`、`no_ready_item`、`buffer_watermark`、`paused`、`hard_error`、`missing_spec`、`send_failed`、`not_dispatched`）。
  - **筛选失败不缺失、不冒充 `0`**：非 `granted` 帧显式写 `key: null`、`attempt_id: null`、`winner: null`、`identifiable: false`（与 `Trace::start` 同一 `identifiable` 判定），严禁省略失败帧或伪造 `req_id = 0`。仅当目标批次当帧真实产出 `Choice` 并参与跨流 WFQ 比较落败时才记 `lost_cross_flow`；若在同流排队（`same_flow`）、无合格节点（`no_eligible_nodes`）、筛选无候选（`no_candidate`）、退避（`backoff`）或预取上限（`lookahead_cap`）等前置阶段已退出且当帧有其他批次获选，保留原真实 `outcome` 并仅在 `winning_other_batch_id` 记录获选批次。`backoff` 退避时若 `retries.len() == 1`，零扫描绑定该唯一重试的 `chunk_id`/`range`/`memory_retry`/`busy_retries`/`avoid_worker`；若 `retries.len() > 1` 无法在 O(1) 内唯一确定，上述字段显式为 `null`（不伪造新块下标或默认 `0`）；`no_ready_item` 的 `chunk_id`/`range` 同为 `null`。
  - **候选与赢家字段**：每节点记录 `worker_id`、`remote`、`state`（`scored`、`admitted`、`eligible_pending_budget`、`ineligible_*`、`excluded_*`）；`effective_threads` 仅在原路径已求值（`gap` 或打分阶段）时写入，未求值节点（例如 `local=false` 时的 `ineligible_local_disabled`）显式写 `null`，不填 `0`；其余阶段标量（`in_dispatch_pool`、`has_gap`、`mem_pressured`、`avoid`、`demand_memory_mb`、`current_mem_avail_mb`、`idle_mem_limit_mb`）仅在原分支已求值时写入，未求值显式为 `null`；已打分节点附加 `gap_secs`、`queue_secs`、`fetch_secs`、`fetch_source`（`warm_affinity`、`warm_scope`、`observed_worker`、`cold_global`、`cold_global_local_half`、`default_cold`、`default_local_half`）、`estimate_core_secs`、`compute_secs`、`avoid_penalty_secs`、`finish_secs`、`item_max_parallelism`、`scoring_parallelism`、`units`（非有限浮点或未求值项写 `null`）。`granted` 帧另记 `winner`（`worker_id`、`remote`、`effective_threads`、`reserved_threads`、`occupancy`、`requested_mb`、`deadline_ms`、`finish_secs` 与完整 `details`，即便赢家位于截断区也保留）。`granted` 帧使用无副作用的 `observe::is_selected` 与 `Dispatch::send` 保持同键抽样且不重复计入 `eligible`/`sampled`。
  - **有界容量与截断计数**：单帧最多保留 `MAX_RANK_CANDIDATES = 32` 个节点，超出部分计入 `truncated_nodes`（且 `total_nodes = recorded_nodes + truncated_nodes`）；同一批次非 `granted` 帧按状态签名去重并限制最多输出 `MAX_RANK_FAILED_FRAMES_PER_BATCH = 32` 条，被抑制次数写入后续 emitted 帧的 `suppressed_before`，并在批次结束的 `batch.rank_placement` 汇总 `granted_frames`、`failed_frames`、`failed_emitted`、`failed_suppressed`、`failed_suppressed_pending`、`truncated_frames`。
- **Worker `worker.rank_corr` 字段**：仅在 `RankCorrelation` 且 `QSUITE_TAIL_RANK != 0` 时附加到 `worker` 事件，使用本机单调微秒与 `ChunkAdmission` 按请求原子计数（不混入并发请求的节点全局缓存计数，且仅用非破坏性 `ComputePool::peek_batch_meter` / `peek_external_meter` 保持 `ChunkExecStats` 不变；未执行的阶段计时与未采集字段显式输出 `null`，不用 `0` 或 `false` 填充，例如 `same_factor=true` 时 `sync_wall_us`/`right_visit_wall_us`/`scratch_bytes_written` 为 `null`，全命中跳过投影时 `pool_project` 的墙钟与池指标为 `null`）：
  - 顶层：`mode`、`manifest_wall_us`、`entry_reserve_wall_us`、`entry_memory_wait_us`、`pool_threads`、`effective_pool_threads`、`total_field_cache_hits`、`total_field_cache_requests`、可选 `failed_phase` 与结构化 `error_kind`（无错误原文；覆盖 `draining`、`pre_kernel`、`manifest`、`entry_reserve`、`prepare`、`gru_project`、`pool_project`、`pairwise`、`spill`、`panic`）。
  - `CorrMatrix` 分阶段：`prepare`（`base_prepare_wall_us`、`cache_lookup_wall_us`、`unique_sources`、`panel_cache_hits`、`panel_cache_misses`、`gru_miss_sources`、`pool_miss_sources`、`skipped_projection`、字段缓存命中/请求）、`gru_project`（`executed`、`completed_sources`、`wall_us`、`lease_wait_us`、`ext_wall_us`/`ext_busy_us`/`ext_queue_us`、字段缓存命中/请求）、`pool_project`（`waves`、`wave_size`、`completed_sources`、`executed`、`wall_us` 与显式分离的线程累加池指标 `pool_wall_us`/`pool_busy_us`/`pool_queue_us`/`pool_queue_max_ms`/`pool_tail_idle_ms`/`pool_active_workers_max`、字段缓存命中/请求）、`pairwise`（`pairs_planned`、`pairs_completed` 与同构池指标）。
  - `CorrPairSpill` 分阶段：`spill`（`same_factor`、`base_prepare_wall_us`、`left_visit_wall_us`、`sync_wall_us`、`right_visit_wall_us`、`scratch_bytes_written`、`pairs_planned`、`pairs_completed`、池指标与字段缓存命中/请求）。
- **跨机关联与离线复原比例口径**：跨机只按键关联，禁止跨机单调时间相减，也禁止把 `pool_busy_us`/`pool_queue_us`/`ext_busy_us` 等线程累加量当作墙钟或与 `wall_us` 相减。离线统计两项比例时必须单独分列下列各桶，**缺项（任意所需字段为 `null`/非有限）、截断（`truncated_nodes > 0` 或 `candidates.len() != total_nodes`，即便 `winner.details` 已保留上限外赢家，也不计入完整候选分母）与筛选失败（`outcome != "granted"`）一律剔除，严禁误计为可重放；零分母一律标 `未知`，严禁报 `0%`**：
  - 截断帧：`truncated_nodes > 0` 或 `candidates.len() != total_nodes`；
  - 筛选失败帧：`outcome != "granted"`，分别报告 `failed_emitted`、`failed_suppressed`、`failed_suppressed_pending`；
  - 重复帧：按 `(process, frame_id)` 去重并单列重复数；
  - 丢样与限速：`dropped` 为进程累计总丢弃，`rate_dropped` 为其中限速丢弃子集，**分别报告且严禁重复扣减**；
  - 缺回包：`missing`（已抽中派发但缺 `attempt` 或 `worker` 回包）；
  - 退出尾损：进程退出时未刷出或最后一次写出后发生的尾部丢行；**未观测时必须标 `未知`，严禁填 `0`**；
  - 无法复原：缺项、非有限浮点或离线按原 `scoring_parallelism` 复原赢家不符。
  - 同分规则：与 `scheduler.rs` 一致，按 `worker_id` 升序（`BTreeMap` 遍历序）严格 `<` 比较（`finish < best_finish`），同分保留较小 `worker_id`。
  - 比例 1（本地获选帧中同时存在合格且 `effective_threads` 更高的远端）：仅纳入 `outcome == "granted"`、`winner.remote == false`、`truncated_nodes == 0`、`candidates.len() == total_nodes` 且候选完整的派发帧。
  - 比例 2（离线按另一并行度可能换点）：仅纳入 `outcome == "granted"`、`truncated_nodes == 0`、`candidates.len() == total_nodes`、存在非空 `state == "scored"` 候选、所有 `state == "scored"` 候选均具备非空有限 `queue_secs`/`fetch_secs`/`estimate_core_secs`/`avoid_penalty_secs`/`item_max_parallelism`/`scoring_parallelism`/`effective_threads`、且按原 `scoring_parallelism` 离线复原严格等于原赢家的帧；仅离线将并行度替换为 `alt_parallel = min(item_max_parallelism, effective_threads).max(1)` 重算 `finish` 并统计赢家变化数 / 有效分母。
- **未覆盖场景与有界成本**：不覆盖非 `RankCorrelation` 任务的候选打分帧、不采集实例单价/账单、不改变 `INFO` 阈值（`< 5s` 仍不在主日志打印，但若启用尾日志且命中抽样仍可见完整 `rank_placement` 与 `worker.rank_corr`）、不覆盖容器未透传环境变量时的远程自动采集、进程退出或 256 行满队列仍可能丢行（由 `dropped`/`rate_dropped` 显式暴露，退出尾损未观测标 `未知`），单进程仅保留 1 条 256 行非阻塞队列、单帧 `<= 32` 候选、每批失败帧 `<= 32` 条。

## GRU 预算

`request.action` 区分 prepare、train、shard 和 finalize。控制端研究试验号在 scope.model，样本段续训使用 scope.continuation 中的因子编号和 segment。分片保留未压缩的原始折范围 [fold_start,fold_end)、offset、total_folds 和种子数，续训全局折号加 offset。恢复时看 gru_plan 的 restored 和 pending，不能用 stream 的局部下标代替折号。gru_shard_save、gru_pack、gru_save 分别记录分片保存、汇集准备和最终保存，异常提前退出的 span 标 interrupted。整训实际范围来自 worker.train.plan。队列 queue_us 是阻塞执行入口前的等待。按节点执行与回包口径另核控制端验收与提交。

- worker-proto/kernel/gru.rs 从实际请求计算 desired。kernel.rs 的 ExecutionBroker 在同一次授予取 effective、available、granted、pressure 和 wait_us。available 已扣外部租约，尚未扣忙线程。qsuite-eval/src/batch.rs 在队列锁内从可用额度扣除 busy_threads 后按 desired 上限授予。仅 granted>0 表示实授。pressure 缺失表示尚无对应遥测。未走授予路径时没有实授值。
- gru/train.rs 在 resolve_device 后取 device，在 plan_gru_parallelism 后取物理核、线程、内存预算、估计折内存、折数及种子计划并发。fold_peak、seed_peak 为同一请求活跃折和活跃种子峰值，starts 是实际进入次数。GPU 租约宽度、种子并发和设备并行度须分开解读。

## 隔离实跑样例

下表节选本机回环测试的真实字段。各行用 session、req_id 与两列动作配对。同一个 session 可服务不同任务。每次重跑会产生新的标识与耗时。

|key.session|req_id|request.kind|request.action|控制端 RTT μs|节点 elapsed μs|观测值|
|---|---:|---|---|---:|---:|---|
|1608ad947c810191937f1eadf43e0a02|10|ScreenTop5|request|52587|3852|g=1，4 个表达式，40 列，1 个 TsRank，560 次有效调用|
|1608ad947c810191937f1eadf43e0a02|197|EvalSingleFactor|request|44431|1757|task_id 2，run_epoch 1，settled 为 true，disposition 为 inserted|
|1608ad947c810191937f1eadf43e0a02|205|RunGruTrain|train|55016|12442|cpu，2 折各 1 种子，desired、effective、granted 均为 2|
|8d23490ad74ca69709602cc68194e52a|11|RunGruTrain|shard|135010|90070|cpu，12 折中的 [0,6)，各 2 种子，granted 为 4，seed_peak 为 4|
|dc854c62b102edae4f629cec0587eef5|4|RunBacktest|request|24648|18841|run_id 1，n 为 1，hits 和 coalesced 均为 0|

回测另用同一环境执行 `cargo nextest run --locked --offline --build-jobs 2 --no-capture -p qsuited --test strategy_workbench -E 'test(backtest_progress_heartbeat_and_phased_timing_api)'`，分别重定向 stdout、stderr。在 attempt 与 worker 配对后，再以控制进程、代次、batch_id、attempt_id、worker_id 和 key 匹配 backtest_commit.winner。run_id 独立取自该提交，不按任务号或先后顺序推定。
