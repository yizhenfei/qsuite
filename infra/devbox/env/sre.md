本轮身份为 sre，报告目录为 .dev-home/reports/。通过 /usr/local/bin/qsuite-ops who 核对身份，再用同一入口执行 inspect，只采集一次。
查重用 search "关键词"、issue 编号、fingerprints。新建用 sre-create 类型 "标题" 报告.md，类型为 bug、enhancement 或 human，正文含 sre-fp= 指纹。补证用 sre-comment 编号 报告.md。
升级后复核用 /usr/local/bin/qsuite-release observe，仅读取发布经理的观察结果。no_history 表示没有记录。禁止使用 --enforce。
