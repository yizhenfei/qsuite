# 长周期任务巡检

> **部分设计已被替代**。旧巡检周期以[DevBox、自动化](devbox-automation.md)为准。历史示例仅供追溯。

## 目标与架构

面向由控制端与无状态计算节点组成的通用批处理集群，本方案对已落盘的任务进度与节点分钟统计执行低侵入稳定性巡检。专用采集脚本通过 SSH 在远端仅执行定长只读查询，SQLite 以 WAL `mode=ro` 和 `query_only` 打开，禁止复制生产库。采集结果仅保留白名单字段与脱敏错误类别，凭据与原始日志不出生产机。脚本只输出结构化 JSON，由 Agent 负责分析、查重、提单及修复上线后的持续跟踪。

## 观察周期与状态跟踪

巡检默认每 5 分钟扫描活跃任务与新增失败，并按小时与按日汇总。巡检机本地仅保存可丢弃的观察历史，按任务、运行轮次和阶段跟踪。初次观察不报停滞。出现观察间隔超过 15 分钟的跳采、重启、进度回退或等待态切换时，对应计时器立即重置。

## 异常判定规则

连续 20 分钟无有效进展时，结合检查点推进与耗时区分正在长算、等待算力、内存压力、外部依赖、退避重试以及取消或暂停未收敛。线程忙比例属于抽样近似，仅在连续 3 次采样跨 20 分钟、存在真实可并行积压与空闲容量、分钟采样完整且各分钟忙比例低于 40% 时提示低利用率排查，同时排除采样缺失、串行尾段与内存等待，无节点时不计为零利用率。慢任务筛选取过去 7 天同类同量纲、相近规模为 0.8 至 1.25 倍且排除恢复轮次的至少 5 个已完成样本，按每单位耗时中位数找出超过 2 倍且耗时至少 60 秒的任务。运行中任务只取开始前完成的对照，排除等待，按预计完整耗时比较。

回测同时按策略构建、挂载数、缓存状态与[槽位和因子对应关系](sre-backtest-binding-baseline.md)分组。采集端仅返回快照内组号，0 表示明确无挂载。缺少构建或无法确定绑定时不纳入慢任务比较，覆盖项 `backtest_binding_unknown` 记录数量。`backtest_insufficient_peers` 统计已知分组中对照不足的新完成和运行中回测。组号不进入观察历史。

## 数据局限、恢复与验收

本方案基于分钟级抽样与脱敏错误分类，无法替代全量日志排查，且历史任务的部署版本须另行核实。观察历史损坏或丢失时可直接清空重建，采集失败或遇到并发锁时不覆盖既有基线。离线验收通过回放脱敏快照与构造边界样本，校验状态重置、停滞归类、低利用率过滤和慢任务基线计算。

## 使用说明

| 入口 | 命令或配置 |
|---|---|
| 生产巡检 | `uv run --offline --no-cache --python 3.13 python -B scripts/sre_inspect.py --production` |
| 单次只读诊断，不更新观察历史 | `uv run --offline --no-cache --python 3.13 python -B scripts/sre_inspect.py --production --no-state` |
| 离线合成库 | `uv run --offline --no-cache --python 3.13 python -B scripts/sre_inspect.py --db ./fixture.db --state-dir ./scratch` |
| 本地历史 | `.dev-home/sre/`，可用 `--state-dir` 指定 |
| 采集源 | SSH `aliyun`，`/data/qsuite/db/qsuite.db`，`127.0.0.1:7878` 的 `GET /api/health`、`GET /api/workers?summary=true`、`GET /api/autoscaler` |
| 认证优先级 | `QSUITE_SRE_READ_TOKEN`（建议只读角色）→ `~/.config/qsuite/client.toml`（仅当前用户私有文件，默认 profile 与 SSH 主机、端口 7878 完全匹配）→ 无令牌采集，缺测见 `coverage.gaps` |
| 时间 | UTC，Unix 秒 |
| 退出码 | `0` 已采集，`1` 采集错误，`3` 已有巡检正在采集 |
| [巡检技能](../../.agents/skills/qsuite-issue-sre/SKILL.md) | [定时巡检启动提示](../../.agents/skills/qsuite-issue-sre/heartbeat.md) |
