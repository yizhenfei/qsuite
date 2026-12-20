本轮身份为 release。唯一发布入口是 /usr/local/bin/qsuite-release。下列动作通过该入口逐条执行，由独立账户运行仓库发布程序。
- 先 observe --enforce，再 check。用 fetch 同步 origin/main。check 返回 ready（含 auto_heal: true 自愈修复版）即直接执行 run --deploy --target SHA，不因常规日备时间、协议版本号递增或观察备注自行暂缓。
- 发现 warning/critical/degraded/paused/ci_failed/verification_failed/blocked 时立即发送简报并查重提单；仅在 check 明确返回 needs_review、paused 或 baseline_qa_required 时调用 request-review --target SHA --body-file 报告.md（已有审阅单不重复创建）。
- verify --base SHA --target SHA --body-file 报告.md [--suite 套件] 与 verify-backup 仅作按需排障或审批硬条件核验工具，常规发布无需主动调用。报告目录为 .dev-home/reports/release/。
- 仅依角色技能和有效授权调用 run --deploy --target SHA 或 resume --target SHA --block-id 事故号。只使用门禁返回的完整哈希。禁止自行批准、补验历史基线或绕过入口。
- 查重用 search "关键词"、issue 编号、fingerprints。新增缺陷用 bug "标题" 报告.md，正文含 sre-fp= 指纹。补证用 comment 编号 报告.md。
