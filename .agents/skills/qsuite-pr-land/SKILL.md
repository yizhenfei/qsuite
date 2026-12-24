---
name: qsuite-pr-land
description: >-
  Rebase, audit semantic drift, verify diff coverage safely within /data disk limits,
  fix CI failures, and merge QSuite pull requests when multiple PRs land concurrently on main.
  Use when rebasing a QSuite feature branch onto an advanced origin/main, resolving version/schema
  collisions, closing the 90% CI/diff-coverage gate, or landing a QSuite PR end to end.
---

# QSuite PR Rebase, Diff-Coverage & Landing Runbook

## 1. Check Remote Drift Before Rebase or Push

Always inspect whether `origin/main` moved before pushing or calling `gh pr merge`:

```bash
git fetch origin
git log --oneline <old-base>..origin/main
echo "main PROTOCOL=$(git show origin/main:crates/qsuite-worker-proto/src/lib.rs | rg -o 'PROTOCOL_VERSION: u32 = [0-9]+')"
echo "main DB=$(git show origin/main:crates/qsuite-factor-store/src/lib.rs | rg -o 'CURRENT_DB_VERSION: i32 = [0-9]+')"
```

If the branch has multiple WIP commits, squash them into one clean commit before rebasing so each conflicting file is resolved only once (`git reset --soft <merge-base> && git commit --no-verify -m "..."`).

## 2. Rebase & Semantic Drift Audit (Beyond Text Conflicts)

After `git rebase origin/main`, explicitly verify every contract that Git can merge silently:

1. **Strict version monotonicity**:
   - `PROTOCOL_VERSION` strictly `>` `origin/main`
   - `CURRENT_DB_VERSION` strictly `>` `origin/main` (keep `origin/main`'s `schema_v{N}.sql`, move branch migration to `schema_v{N+1}.sql`, update `FACTOR_MIGRATIONS` and `crates/qsuite-jobs/tests/workflow.rs`, and keep test assertions as `assert_eq!(CURRENT_DB_VERSION, N+1)`—never `assert!(>= ...)` which trips `clippy::assertions_on_constants`).
   - Cache keys (e.g., `BacktestSignalKey::for_combine`, `eval_v*`) bumped if semantics changed.
2. **Contract whitelists & manual deserializers**:
   - `COMBINE_CONFIG_FIELDS` (`crates/qsuite-factor-types/src/combine.rs`)
   - `FACTOR_SET_SPEC_OWN_FIELDS` and `FactorSetFilterSpec::deserialize` (`crates/qsuite-factor-store/src/types.rs`)
   - `dry_run_*` endpoints/store methods (ensure new config fields are validated consistently with execution paths)
3. **Sharded checkpoint resume parity**:
   - When adding inputs/metadata to `Combine` or `GRU`, thread them through `Prepare*`, `compute_*_plan_hash`, `*ShardCheckpoint`, `Run*Shard`, and `Finalize*` (`crates/qsuite-research/src/shard_checkpoint.rs`).
4. **SDK ABI & embedded compiler sync**:
   - If `qsuite-strategy-sdk` traits/modules change, update `EMBEDDED_STRATEGY_SDK_FILES` (`crates/qsuite-factor-types/src/backtest.rs`), `bins/qsuite/tests/remote.rs`, and inline fixture strings in `crates/qsuite-strategy-compiler/tests/offline.rs`.
   - Keep any `f64` statistical helpers strictly in `crates/qsuite-strategy-sdk/src/stats.rs` (zero new `check-invariants.py` float allowlist entries), and ensure new re-exported traits do not collide with `StrategyContext` method names (`E0034` under `pub use ...::*`).
5. **No lint escape hatches**:
   - Use `#[expect(..., reason = "...")]` on new code, never `#[allow(...)]` or coverage exclusion attributes.
6. **HTTP RBAC route parity (`bins/qsuited/src/auth.rs`)**:
   - Every new `qsuited` HTTP route must be explicitly handled in `authorize()` for `Research` / `ReadOnly` roles (admin-only tests will not catch missing allowlist entries) and verified with an auth test.

## 3. Disk-Safe Local Verification & `diff-cov`

Check disk space first (`df -h /data`): a worktree `target/debug` (~25 GB) plus `target/llvm-cov` (~14 GB) can exhaust `/data`.

1. Run static + fast + full lint gates:
   ```bash
   cargo fmt --all
   ./scripts/qa-check.sh fast
   ./scripts/qa-check.sh rust-lint
   ```
2. Run targeted `nextest` with `QSUITE_NEXTEST_PROFILE=ci` (always read `target/nextest/ci/junit.xml` on failure instead of relying on PTY output; include `-p qsuite-strategy-compiler` whenever `qsuite-strategy-sdk` changed).
3. Before running `diff-cov`, **commit locally** (`scripts/qa-check.sh diff-cov` diffs `origin/main...HEAD`); if `/data` has `< 40 GB` free, remove your own worktree `target/debug` or `target/llvm-cov` first. `qa-check.sh diff-cov` defaults to `<worktree>/target/llvm-cov` (isolated from `target/debug` and removed with the worktree):
   ```bash
   QSUITE_NEXTEST_PROFILE=ci ./scripts/qa-check.sh diff-cov origin/main
   ```
   Confirm `>= 90.0%`. When `/data` has `>= 40 GB` free, **keep and reuse `<worktree>/target/llvm-cov`** across PRs in the same worktree instead of creating disposable per-PR `/data/build/coverage/<branch>` directories that force full cold recompiles; delete `./target/llvm-cov` only when `/data` drops `< 40 GB` or when tearing down the worktree. When `sccache` is configured globally, multi-worktree builds automatically share cached crates. (Never delete another session's worktree or build directories.)

## 4. Push, Watch CI, Merge & Clean Up

1. Re-run `git fetch origin` right before pushing.
2. Push (`git push` or `git push --force-with-lease` after rebase) and wait for all required checks:
   ```bash
   gh pr checks <num> --repo yizhenfei/qsuite --watch --interval 15
   ```
3. Merge using `--merge` only (do not run `deploy-prod.sh`). When running as a Worker under `qsuite-batch-fix`, **skip `gh pr merge`** and report Ready to Merge back to the Coordinator for Merge Train serialization:
   ```bash
   gh pr merge <num> --repo yizhenfei/qsuite --merge
   ```
   If merge reports conflicts because `origin/main` moved mid-CI, loop back to Step 1.
4. Fast-forward `/data/projects/qsuite` `main` and clean up temporary worktree/branch (preserve session-managed worktrees under `~/.gemini/antigravity/worktrees/`):
   ```bash
   git -C /data/projects/qsuite fetch origin && git -C /data/projects/qsuite checkout main && git -C /data/projects/qsuite pull --ff-only origin main
   ```
