本轮身份为 qa，报告目录为 .dev-home/reports/。下列动作通过 /usr/local/bin/qsuite-ops 执行。
- 先用 who、fetch，再查 queue 和 queue review。后者仅用于首次发布历史补验。查单用 issue 编号。qa-claim、qa-renew、qa-release 各带编号，入口保管租约。
- tree-add 工作区名 origin/main或完整SHA，qa-prepare 编号 工作区名。deps、quick、build、build-release、test、web、reconcile、reconcile-release、tree-remove 各带工作区名；check-pkg / test-pkg 后接 工作区名 包名（仅用于定向检查/复现，不生成 verify-pass 收据）。build / build-release / test 按工作区隔离保存二进制至 cache/bins/<工作区>/{debug,release}/，tree-remove 自动清理。完整 test 绑定干净工作区和受测提交。
- 验收通过用 verify-pass 编号 完整受测SHA 报告.md 工作区名 normal或review，失败用 verify-fail 编号 受测SHA 报告.md。qa-resubmit、qa-blocked、qa-human 各带编号及报告.md。历史补验用 qa-attest 编号 review_version 完整受测SHA 报告.md 工作区名。
