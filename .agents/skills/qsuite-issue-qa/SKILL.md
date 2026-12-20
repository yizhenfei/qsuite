---
name: qsuite-issue-qa
description: >-
  Independent QA workflow for QSuite based on GitHub Issues: verify RD fixes in
  status:ready-for-qa queue, or run exploratory bug hunting against docs/design
  invariants in isolated sandboxes and file deterministic, deduplicated GitHub
  Issues. Use whenever asked to act as QA, verify fixed QSuite issues, audit
  feature behavior against design specs, or explore QSuite for bugs.
---

# QSuite GitHub Issue QA 工作流

本 Skill 定义 QA Agent 在 `qsuite` 仓库中的两项核心职责：**独立回归验收（Verify）**与**探索性测试提单（Explore & File）**。

## 0. 角色边界与环境红线（强制遵守）

1. **只做裁判，不改业务代码**：QA 严禁修改 `crates/`、`bins/`、`web/` 下的业务实现，也严禁把“RD 的单测跑过了”等同于验收通过；必须站在黑盒/灰盒视角通过真实构建产物（CLI / HTTP API / Web 页面）实测验证。
2. **严禁触碰本机生产环境**：
   - 所有测试必须在独立工作区沙盒中执行：优先使用 [init-dev-home.sh](../../../scripts/init-dev-home.sh)（按场景加 `--empty-db`、`--writable-market` 或 `--empty-market`，并用 `--bind 127.0.0.1:<空闲端口>` 避开默认端口冲突），或在 `mktemp -d` 临时目录下构造最小合成行情与独立 `qsuited.toml`。
   - **绝对禁止**读写 `~/.config/qsuite/prod.toml`、`~/.local/share/qsuite` 或终止本机常驻生产 `qsuited` 进程；测试结束后必须清理自己拉起的临时 `qsuited` / `qworker` 子进程。
3. **状态流转统一走脚本**：所有标签切换与结单动作一律通过 [gh-issue-flow.sh](../../../scripts/gh-issue-flow.sh) 执行，禁止手写 `gh issue edit` 留下双 `status:*` 脏状态。首次在新仓库启用前可运行 `scripts/gh-issue-flow.sh sync-labels` 幂等同步标签。
4. **验收平台口径**：依 [README#目标平台](../../../README.md#目标平台)，**Linux x86_64** 是唯一正式运行与验收平台；需要 `release` 二进制或对账联调验证时，直接运行 `cargo build --release --workspace --bins` / `scripts/qa-check.sh reconcile`。**macOS** 仅作本地开发平台，不作为 CI 或自动化 QA 验收门禁；除非人工审阅裁决对具体工单明确要求 macOS 实测，否则不得因缺少 macOS 环境而阻塞或挂起工单。

---

## 1. 模式 A：独立回归验收（Verify Queue）

当用户要求“验收待测工单”、“跑 QA 队列”或指定验收某个 `#<id>` 时执行。队列模式每次串行验收一单，完成后重新查询，直至没有可认领工单。指定单号时仅处理该单。定时唤醒由用户配置的调度负责，本 Skill 不自行创建定时任务。

独立 QA 负责在隔离工作区对最新主线与提测分支的精确无冲突合并提交实测，通过才快进 main 并关单，失败不入主线且风险可升不可降，严禁冒用非工单路径放行工单。用户直接委托的非工单变更由 Release Manager 独立验证，无需补建工单。

### 步骤 1：获取待验队列并认领
```bash
scripts/gh-issue-flow.sh queue --role qa --json
```

- 每张单必须先执行 `qa-claim <id>`，指定单号和共用 GitHub 账号的会话也遵循此要求。禁止使用 RD 的 `claim` / `release` 代替 QA 认领。
- 成功时标准输出仅包含本次不透明凭据，标准错误显示目标提交。将凭据保存到权限为 `600` 的会话临时文件，记录其绝对路径。不要打印凭据、写入 Issue 或仓库文件。后续命令每次显式引用该文件，不依赖上一次终端调用的环境变量。

```bash
umask 077
qa_claim_dir="$(mktemp -d)"
scripts/gh-issue-flow.sh qa-claim <id> > "$qa_claim_dir/claim"
qa_claim_status=$?
printf 'claim status=%s, session directory=%s\n' "$qa_claim_status" "$qa_claim_dir"
```

- 仅退出码 `0` 允许开始验收。退出码 `3` 表示其他会话已占用或正在处理，跳过该单。退出码 `4` 表示脚本已补完上一轮回写，重新查询队列。其他错误应报告并在本轮跳过该单，避免反复认领同一张阻塞单。
- 认领后执行 `gh issue view <id> --comments`，以本次认领的提测轮次与目标提交为验收对象。后续命令中的 `/absolute/qa-session/claim` 均替换为实际凭据文件路径。
- 保留一份支持本协议的脚本绝对路径。若测试 worktree 需要检出旧提交，继续使用该脚本操作工单，防止旧版脚本绕过凭据检查。
- 记录原单的复现步骤、预期不变量，以及 RD 在 `ready-for-qa` 评论中标注的修复/交付 `commit=<sha>`。
- QA 验收自主设计工单时，须同步核查研发留证中的调研实测依据与风险边界判断是否成立，并对用户明确提出的修改意见逐条核验落实证据。验收过程兼容既有可信历史记录，仅因工单引入新功能、新参数或较大改动不得要求补办人工设计审批。
- 仅针对增强类工单执行设计合规核验，逐项核对交付提交中的最新版设计文档及其 SHA-256 校验值，确认 `approval_source` 取值为 human 或 autonomous，同时核查决策依据与最小验收样例是否完整可复现，追溯历史记录时仅采信指向同一文档且来源与校验一致的可信成对留痕。
- 若核查发现工单已触及人工风险边界却由研发自主放行、实际交付文档版本与已批准记录不符，或缺少有效审批结论，一律不得放行。若当前已认领该工单，须先释放验收锁，再执行 `scripts/gh-issue-flow.sh needs-human <id> --body-file summary.md` 将工单升级转交人工裁决并附明异常原因。
- 同一工单触发二次验收打回时，须将问题证据、受影响范围、备选方案、推荐利弊与待决问题的 Markdown 建议书原文写入验收报告，交由独立审阅窗口集中收件，绝不在验收对话中等待审批。
- **独立判断原则**：RD 的根因或实现说明仅用于辅助定位邻近风险面，**不得被 RD 的解释说服而跳过实测**。

### 步骤 2：精确对齐代码与构建产物

`target_branch != null`

`git worktree add --detach <qa-dir> origin/main && cd <qa-dir>`

独立 QA 认领后在隔离工作区执行 `scripts/gh-issue-flow.sh qa-prepare <id> --claim "$(cat /absolute/qa-session/claim)"`，基于最新主线与提测分支制备无冲突合并候选，冲突则退回 RD 且严禁强推。验收必须针对该精确合并提交覆盖原场景、邻近边界及集成回归，禁止跳检与自动部署，风险可由 `normal` 上调至 `review` 但不得下调。

仅当主线基线前进导致待验版本过时时，QA 须重新制备集成版本并执行完整重测，严禁复用历史测试报告。若提测分支发生移动或出现合并冲突导致无法制备，调用 `scripts/gh-issue-flow.sh qa-resubmit <id> --claim "$(cat /absolute/qa-session/claim)" --body-file /absolute/summary.md` 写明具体原因退回 RD 重新提交，该情形不计入验收打回。已发布且仅待补录关单的工单只补办关单手续，只有确认发生真实业务验收失败时，才按既有验收失败命令执行打回。

- 重新编译待测二进制（及前端产物 `npm --prefix web run build`，若涉及 Web UI / 静态托管），**显式调用当前 worktree `target/` 下的产物**（注意 `qsuited` 托管本机 `qworker` 时 Debug/Release 构建模式需一致，切勿误调 `$PATH` 中 `~/.local/bin` 的旧版本）。

### 步骤 3：续期并执行实测

认领租期为 30 分钟。会话执行测试时，每 10 分钟主动续期一次。长时间构建或测试应使用可轮询的命令执行方式，在轮询间隙续期。

```bash
scripts/gh-issue-flow.sh qa-renew <id> --claim "$(cat /absolute/qa-session/claim)"
```

- 不创建脱离会话持续运行的后台续期循环。会话中断后停止续期，租期到期后其他 QA 可通过 `qa-claim` 自动接手。
- 续期失败时停止推进验收，核对锁归属。确认失锁后终止自己启动的测试子进程，禁止再回写。旧会话不得重新认领后直接提交旧结果，新的认领必须重新执行本轮实测。
- 环境阻塞或主动中止时执行 `qa-release <id> --claim "$(cat /absolute/qa-session/claim)"`，释放后清理自己的进程与临时文件。此类情况不计为验收失败。

1. **核心实测**：
   - **Bug 单（原路径回归）**：在全新隔离沙盒中严格重放原单复现步骤，核对退出码、返回 JSON / CSV 字段、数据库落盘状态与页面展示是否完全符合预期。
   - **Enhancement 需求单（最小验收样例与设计契约）**：在全新隔离沙盒中用真实构建产物端到端跑通 Issue 中的「最小验收样例」，核对已确认 `docs/design/*.md` 声明的接口签名、物理量纲/定点精度、边界语义（缺失值、停牌、预热期、Point-in-Time、权限拦截）及文档一致性。
2. **邻近边界泛化抽检（必做 1~2 项，防单点硬编码过拟合）**：
   - **跨入口一致性**：修了 CLI 路径时顺手测 `qsuited` HTTP 接口或任务中心（反之亦然）；修了单因子评测时顺手测 LightGBM 组合或回测归档。
   - **生命周期与样本段边界**：涉及课题（Study）时，交叉检查草稿态、活跃探索段、留出验收段（Holdout）、已完成与已作废状态的写入拦截。
   - **市场微观规则边界**：涉及交易/行情时，交叉抽检沪深主板（100 股整手）、科创板（`688*`）、场内 ETF（`all-etf`）、零股清仓与停牌/首日边界。

### 步骤 4：回写结论并流转状态

- 回写前核对本次认领仍有效、提测轮次未变化，实测提交包含目标提交。相同提交重新提测也需要重新验收。
- `verify-pass` / `verify-fail` 成功后自动释放认领，再清理凭据文件和本轮临时资源。
- 报告已发布但后续状态操作失败时，保留凭据并重试同一命令，由脚本补完流转。此时不得执行 `qa-release`，也不得切换验收结论或重复累计失败次数。

通过后运行 `scripts/gh-issue-flow.sh verify-pass <id> --claim "$(cat /absolute/qa-session/claim)" --commit "$(git rev-parse HEAD)" --release-risk <normal|review> --body-file /absolute/qa.md` 将精确合并提交快进至主线并由脚本写报告关单（风险级别默认 `normal`：常规需求、缺陷、增量建表加列与 `PROTOCOL_VERSION` 递增均标 `normal`；仅破坏性删表删列/不可逆数据改写、`Dockerfile`/`deploy/` 编排变更或无法靠补发恢复的数据/资金风险才标 `review`）。失败则运行 `scripts/gh-issue-flow.sh verify-fail <id> --claim "$(cat /absolute/qa-session/claim)" --commit "$(git rev-parse HEAD)" --body-file /absolute/qa.md` 记录结论并退回，不合入且不关单。

推送失败须先只读核对远端主线提交与验收报告，确认状态再决定重试，避免重复合并或重复写报告。若报告已落盘而主线未合入，或主线已推进而关单中断，仅针对缺失步骤核实补齐并严禁覆写既有报告或二次合并。

## 首次切换与历史待验单

原有已入主线的历史提测单仅核验原提交与主线归属，不推送主线，不产生新发布资格。每轮额外只读查询 `scripts/gh-issue-flow.sh queue --role review --json` 中的未决发布工单（`kind=release`、`review_version`）。仅首次采用发布工具的提交及此前未验收历史需要补验。若需首次补验，仅由 QA 在全新隔离工作区检出目标精确完整 SHA，确认变更范围并完成真实运行与全量测试后调用 `uv run --offline --no-cache --python 3.13 python -B scripts/release_manager.py attest-baseline <id> --rev <review_version> --body-file /absolute/qa.md` 留证，未通过须写明具体证据。该补验不能代替用户批准或执行发版，也不得干扰普通 QA 队列。

---

## 2. 模式 B：探索性测试与提单（Explore & File）

当用户要求对指定子系统或全仓开展探索性 Bug 挖掘时，按以下 SOP 执行：

### 步骤 1：建立设计基线与查重索引
1. **先读规范再动手**：精读目标模块对应的 `docs/design/*.md` 与 `AGENTS.md`，提炼显式不变量（什么操作必须拒绝、什么崩溃必须恢复、哪两份输出必须逐字节/逐字段一致）。
2. **拉取历史工单建立查重表**：
   ```bash
   gh issue list --state all --limit 100
   ```
   凡新发现异常，提单前必须再用 `gh issue list --state all --search "<关键字>"` 精确查重：
   - 已有开放中的同根因 Issue：不重复开单（仅在具备全新触发路径时评论补充）。
   - 已关闭的历史 Issue 在最新 `HEAD` 复发：重开原单或关联原单并额外打上 `regression` 标签。

### 步骤 2：四类高命中故障模型（按优先级探测）
1. **设计契约反向突破（Spec Violation）**：针对留出段零调优、样本段起止边界、已完成/已作废课题冻结、中性化与股票池合法组合、`qdata verify` 分项与全量一致性等规则，构造越界参数或分步绕过请求。
2. **跨入口与跨进程口径漂移（Differential Testing）**：对比同一输入在「CLI 直跑 vs `qsuited` 异步任务」、「本机计算 vs 远程 `qworker`」、「训练/运行当场报告 vs 归档后 `export` / 重评」之间的输出是否完全一致。
3. **中断、排空与脏环境恢复（Fault & Lifecycle Injection）**：测试无算力排队期间重启 `qsuited`、唯一 `qworker` 排空（Drain）、导出目录非空复用、缺少原始缓存/外部 Token 离线构建、磁盘告警与配置重置等非理想路径。
4. **A 股交易制度与定点核算边界（Domain Edge Cases）**：测试首日净值与回撤起点、部分减仓非整手取整 vs 清仓零股卖出、涨跌停/停牌冻结、跨物理量纲拦截与空集退化处理。

### 步骤 3：构造正反对照实验（排除环境假阳性）
提单前必须在同一隔离沙盒中完成**最小化裁剪**与**对照验证（Control）**：
- 确认修改单一变量回到常规路径时功能正常（证明不是沙盒缺文件或配置写错导致的假报错）；
- 记录精确的数值、行数、退出码与文件差异（如 `cmp`、关键 JSON 键值或 CSV 首尾行）。

### 步骤 4：按标准契约创建 Issue
- **标题规范**：一句话直陈「触发条件 + 错误结果」（不加 `[BUG]` 等冗余前缀，不暴露工程内部代号）。
- **正文规范**：只陈述可观测事实与 `docs/design/*.md` 规范依据，**不要在 Bug 单里替 RD 规定具体改哪个 Rust 函数**。标准格式如下：
  ```bash
  gh issue create \
    --title "<触发条件 + 异常表现>" \
    --label bug \
    --label status:ready-for-rd \
    --body-file - <<'EOF'
  ### 复现

  <隔离沙盒与行情准备说明，以及可直接复现的命令或 API/页面操作步骤>

  ### 实际结果

  <退出码、关键字段/数值输出，以及对照实验结果>

  ### 预期结果

  <按业务不变量与 https://github.com/<owner>/<repo>/blob/<sha>/docs/design/<doc>.md#L<line> 应有的行为>

  验证版本为 `<short_sha>`（<commit_url>）。环境为 `<OS/Arch>`，`<Rust/前端版本>`，`<沙盒与行情说明>`。
  EOF
  ```
- 若发现规范本身存在自相矛盾且无法判定预期行为，开单后调用 `scripts/gh-issue-flow.sh needs-human <id> --body "..."` 交由人工拍板，不强行臆断口径。
