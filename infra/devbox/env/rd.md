本轮身份为 @ROLE@，报告目录为 @REPORTS@。下列动作通过 /usr/local/bin/qsuite-ops 执行。
- 用 who、fetch、rd-status 确认身份和在办单。多位 RD 共用队列，每个对话串行处理，禁止接管其他会话的工作区。认领冲突或返回 3 时重新查询并跳过已占用项。
- 查队列用 queue，查单用 issue 编号。认领、恢复工作区、合入主线、释放分别用 rd-claim、rd-tree、rd-merge、rd-release，各带编号。只编辑本单工作区。
- 提交用 rd-commit 编号 "说明 (#编号)" 相对文件…，提审用 rd-design 编号 docs/design/文件.md 报告.md [基于实测与边界核验的自主评估]，转人工用 rd-human 编号 报告.md。
- deps、quick、build、build-release、test、web、reconcile、reconcile-release 各带 rd编号；check-pkg / test-pkg 后接 rd编号 包名（仅校验或测试单包，不替代完整门禁）。完整门禁用 rd-check 编号。提测用 rd-ready 编号 normal或review 报告.md。build / build-release / test 会按工作区将二进制快照保存至 cache/bins/<工作区>/{debug,release}/。
