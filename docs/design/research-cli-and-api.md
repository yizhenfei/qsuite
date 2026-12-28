# 远程研究命令与服务端授权

[外部研究仓 CLI](external-repo-cli.md) 的 Bearer 客户端通过同一套研究接口提交、查询和取消任务。[认证设计](qsuited-auth.md) 的管理员会话、同源校验与本机无认证模式保持原有语义。以下规则取代旧权限矩阵中对研究令牌开放所有读取的部分。

## 授权范围

HTTP 各域注册路由时同步指定操作标识。认证中间件解析身份，授权模块按操作、方法、主体及目标检查访问，HEAD 与 GET 使用同一策略。未登记操作拒绝非管理员访问。保留公开健康检查和登录流程。拒绝未认证请求返回 401，角色不足返回 403 与 forbidden_role。认证失败的 Bearer 不降级到 Cookie。

| 操作 | ReadOnly | Research | Admin |
| --- | --- | --- | --- |
| 身份、脱敏能力、SDK、研究目录与结果、任务摘要及事件 | 可读 | 可读 | 可读 |
| 完整 status、配置、供应商、定价、节点、扩缩容、告警、维护、原始运行日志与挖掘对话 | 拒绝 | 拒绝 | 可读 |
| 研究提交、基础信息更新与课题单向收口（`active` → `completed` / `voided`） | 拒绝 | 仅已授权操作及字段 | 允许 |
| 统一任务取消与领域取消 | 拒绝 | 仅本人提交且允许的类型 | 允许 |
| 挖掘控制、任务提权与通用重试、暂停、恢复、危险删除、默认课题与样本外推进 | 拒绝 | 拒绝 | 允许 |

研究侧只读响应使用字段白名单投影。任务事件、失败原因、策略诊断和异常响应只返回业务标识、脱敏说明及必要的错误码，隔离宿主路径、原始环境信息和供应商配置。保留研究所需的回测业务日志与 SDK 包内相对路径。研究端使用 capabilities 发现能力。创建课题的 set_default、更新课题的 `status=active` 等限制由同一策略函数检查，校验先于任何写入：`research` 角色仅可将 `active` 课题单向关闭为 `completed` 或 `voided`，请求 `status=active` 时一律优先返回 `403`；终态课题（`completed` / `voided`）不可逆，`admin` 与 `research` 均受服务端只读硬锁约束（终态课题上的重复关闭或修改一律返回 `409`，其中 `research` 发起 `status=active` 仍先命中 `403`）。对未知写字段报错。

### 任务失败诊断

ReadOnly 和 Research 读取任务列表、详情、事件以及回测和单因子评测详情时，服务端将诊断中的宿主绝对路径和指向历史行情清单的相对路径替换为 `[REDACTED_PATH]`。回测任务日志中的失败诊断和单评任务日志沿用相同的展示规则。路径识别不依赖部署目录、当前配置或错误文案，迁移目录前的失败记录也在读取时处理。数据库和原始日志保留原文。Admin 可读原始任务与业务详情，回测任务的 `view=summary` 对所有角色均隐藏路径和凭据。

保留锁文件类型错误、锁忙、等待超时、清单缺失或损坏等具体原因、快照标识及系统错误码。任务状态、业务标识、API 路由、策略业务日志和 SDK 相对路径保持原义。CLI 的 `tasks show`、`tasks wait`、`backtest wait` 与 `factor eval-show` 使用服务端按角色返回的诊断，失败终态沿用 `task_failed`。

### 任务归属与取消

- 现有 token 的显示名称可复用。认证层为每个有效令牌生成稳定的内部主体标识，使用独立域分隔的令牌校验值摘要，不在 API、日志、工单、事件中暴露。轮换凭据不继承旧任务写权限。数据库仅为 tasks 增加可空的提交主体标识，已有任务保持空值，管理员可管理。无权按令牌名、任务标题或课题名推断归属。
- 新建任务时由服务端传入主体，在创建业务记录和 tasks 的同一 SqlitePool::write_tx 内登记。自动任务、管理员任务和历史未标识任务禁止 Research 取消。重复请求返回已存在的任务时保留原归属。研究侧领域重试先校验原归属，成功新建的任务登记当前主体。对既有系统自动派生任务不扩大授权。
- 允许 Research 取消自己的 Seed、FactorSet、FactorEval、Combine、Gru、Gp、Backtest、Curation，以及由本人提交、绑定 `llm_providers.requires_approval = 0`（免审批）供应商且关联 `llm_mining_proposals` 的定向 LLM 挖掘任务；同时保留 Research 通过 `POST /api/llm-proposals/{id}/cancel`（`qsuite llm-mine cancel`）撤回本人 `pending` 提案及取消本人已批定向挖掘任务用于异常止损（含非活跃运行态任务防悬挂收敛到 `cancelled`）。统一 POST /api/tasks/{id}/cancel 要求 expected_state_version。旧领域入口在事务内从业务 ID 解析真实 task_id 并核对所属课题，调用同一取消原语。校验归属、类型、状态版本和状态迁移在一个写事务内完成，提交后再发中断通知。禁止先查归属再独立写库。版本冲突返回 409 和允许查看的当前摘要，无权时不返回目标详情。
- 任务列表、计数和事件共用读取范围。研究令牌沿用已有研究数据可读范围，不引入按课题划分的新用户体系。对于 `kind=mining` 任务，仅向提交者本人展示并允许通过 `/api/tasks/{id}/cancel` 取消绑定免审批供应商的定向挖掘任务（同时继续隐藏 LLM token/成本字段，自动审批提案 `review_note` 固定脱敏为 `"auto-approved"`，不暴露供应商 ID、协议或配置键名）；管理员挖掘任务、他人任务、绑定需审批供应商（`requires_approval = 1`）的挖掘任务与 `/api/jobs/*` 路由继续严格拦截。对不可读任务先过滤再分页，详情与事件采取同样过滤。统一取消只开放 cancel，禁止对挖掘任务开放 pause/resume/retry/priority。`qsuite tasks wait` 仅在终态任务为 `kind=mining` 且关联 `/api/jobs/{id}` 返回 `403` 时回退输出任务摘要并退出 0，其他类型或非目标路径的 `403` 保持报错退出。

## CLI 契约

所有命令继承全局连接、课题选择、轮询和 JSON 选项。课题可用名称或 ID，路径段单独编码。以 serde 类型描述命令输入、分页结果、任务状态、错误与编译结果。动态用户配置及透传报告可保留 JSON，禁止靠缺字段默认为空值判断成功。保持薄客户端的依赖边界。

| 命令 | 请求及行为 |
| --- | --- |
| gru start、list、show、cancel | 对应课题下的 gru-runs，start 读取训练配置并可 --wait，show 包含试验明细 |
| tasks list、show、events、cancel | 对应全局 tasks，列表支持课题、类型、状态、关键词、优先级和分页，事件按游标翻页。取消使用显式版本或先读详情取得版本，冲突不盲重试 |
| factor eval-show、eval-cancel | 使用课题内 factor-evals 的评测 ID 读取或取消，结果保留原报告结构 |
| study seed-runs list、show、cancel、retry | 使用课题下 seed-runs，重试轮询新返回的运行 ID |
| study create、update、single-factor-benchmark | 创建增加 --exec-price 和 --min-list-days。更新仅发送显式字段，拒绝空更新。基准查询可选 segment_seq，无记录返回 null |
| factor-set create、show、cancel、retry、update | 异步创建和重试支持 --wait，保留手工建集与预览操作。只发送服务端允许更新的元数据。已同步完成的集合直接返回 |
| universes、benchmarks | 分别调用 mining/universes 和 mining/benchmarks，保留服务端范围与覆盖信息 |
| study list、combine list、factor list | 支持 --q、--status、--limit、--offset。Study 支持 universe，Factor 保留来源、类型、样本段、排序等已有筛选，并支持 `--proposal <id>` / `--job <id>` 血缘归因筛选与全局无筛选血缘回显（CLI 显式 `--study` 与 `--arena`/`--proposal`/`--job` 互斥并本地报 exit 2，避免静默忽略显式参数；`.qsuite.toml` 隐式默认课题不阻断全局/靶场查询；服务端 `study_id` 与 `proposal_id`/`job_id` 组合返回 `400`；`Research` 角色直接核验 `jobs`/`llm_mining_proposals`/`tasks` 真实归属，对 GP/GRU 任务可见 `job_id`，对 LLM 任务仅在关联本人提交的 `llm_mining_proposals` 时可见并可过滤双 ID，跨来源挂接他人/管理员 LLM 任务者亦统一脱敏为 `null` 且过滤命中返回空集零 Oracle）。Combine 在存储查询补关键词和偏移，沿用原列表响应，先过滤后分页，以唯一 ID 作并列排序键 |
| backtest run --factor SLOT=TARGET | 兼容正整数 ID，名称按当前课题与已解锁段精确解析。支持 name: 前缀区分纯数字名称。重复槽位、空名、歧义、无权限或越界时在提交前失败，提交事务复核最终绑定 ID |

strategy push --wait 仅可与 --compile 或 --force-compile 一起使用。当前编译为同步操作，显式等待时验证终态、源码摘要、槽位及参数签名，已有构建复用也执行相同验证。若返回异步记录则按构建 ID 轮询。curate override 移除服务端不支持的 --note，解析失败时提示用法，不发请求。更新 CLI 帮助、外部仓库示例及参数回归测试。

### 机器可读结果

解析前识别独立全局 --json 标志，遵守参数终止符，使用 try_parse_from 接收 clap 错误。成功继续向 stdout 写一个 JSON 值。失败也向 stdout 写且只写一个对象，例如

```json
{"error":{"code":"forbidden_role","message":"当前身份无权执行此操作","status":403}}
```

HTTP 错误保留真实状态码，非 JSON 上游响应使用稳定错误码和安全摘要。无 HTTP 状态时 status 为 null，区分 invalid_argument、configuration、transport、timeout、invalid_response 与 task_failed 等。参数错误退出 2，其余失败退出 1。保留帮助和版本查询的成功语义。等待失败附可用任务 ID 与状态，暂停和取消明确区分，超时不取消服务端任务。stderr 仅承载诊断，不输出凭据、原始异常正文或路径。文本模式维持原退出行为。

## HTTP 模块与一致性

http.rs 只组装路由、中间件和静态资源。复用已有 control、research、strategies、backtests、gru、universes 子模块。按职责迁移课题与种子、因子与集合、组合、精选、挖掘、配置与定价、节点与扩缩容、认证与公共提取器。各域使用同一错误映射、分页校验和响应构造器。

- GET /api/workers 始终返回含 nodes、node_count、线程、需求和 ETA 的对象。兼容既有 summary 查询参数并保持同一结构，空集返回空数组与零节点。同步更新 Web client、Compute、SRE 读取和 HTTP 测试，客户端过渡期可先适配旧数组，服务端只输出一种结构。
- 异步受理统一 202，返回可轮询的标识与当前状态。同步创建普通资源用 201，查询、同步完成或显式等待后得到终态用 200。统一以查询串 wait 为准，过渡期既有 body.wait 同值可接受，冲突报 400。未支持服务端等待的入口明确拒绝 wait=true，CLI 默认异步提交后本地轮询，遵守总时限。提交结果不明时不自动重复写入。
- JobManager 使用现有池的同一个只读事务，调用 get_study_detail_in、任务计数和活跃回测计数的事务原语，集中生成有序 advance_warnings。保留当前样本段与课题状态限制，HTTP 只序列化。各存储库只返回本域事实，跨域拼装在 jobs 层，无新增反向依赖。
- conversations 在同一读事务先确认 job 存在，再使用按 job_id 限定的 CTE 提取去重的 wave_no 与 run_id，未出现的 current_run_id 以 waves_completed + 1 追加。左连接 mining_runs 和 mining_messages，按追加标志、波次、运行 ID、消息 seq 和 id 排序并逐行分组。保留缺失运行、空消息、多个波次复用运行与未知任务 404。用查询计数断言查询次数与波次数无关。

## 验收与回退

用隔离数据库、真实 qsuited 和 CLI 测试三角色与两枚独立研究令牌。覆盖 GET 与 HEAD、创建与更新字段、本人和他人任务、历史无主任务、精选取消、重复取消、竞态冲突与领域入口。对研究响应扫描预置的路径标记。逐个命令核对发出的路径、参数、返回 ID、轮询终态与 JSON，覆盖解析、配置、HTTP、超时、协议错误和未知状态。并发写入课题时验证同一快照。对 0、1、32 波次验证消息完整性与固定查询次数。运行 HTTP、CLI、Web、脚本与全量离线门禁。

按顺序升级兼容客户端和服务端。保留原表及新增可空列，回退客户端时维持服务端权限收紧。回退服务端先禁用不兼容研究令牌并保留受限授权层，核对历史任务和结果后恢复兼容接口，禁止恢复无差别读取或丢失任务历史。

正交建集规格与相关矩阵、回测专属任务及日志关联、批量扫描与多路比较、避险 ETF 能力分别由 #60、#73、#76、#79 维护。这里仅共享命令基础设施与错误契约。
