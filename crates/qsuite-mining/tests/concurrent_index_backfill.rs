//! Real-kernel dual-`MineOrchestrator` end-to-end regression test for Blocker ② Entry B:
//! On an index universe (`000300.SH`) where 2 constituents exit at day indices 88 and 132
//! (eval starting at index 270 -> 110d warmup yields 34 cols, 250d warmup yields 36 cols):
//! 1) Orchestrator 1 evaluates a 110d candidate (`session.context.warmup_days = 110`, 34 cols).
//! 2) Concurrently (both right after Orchestrator 1's `EvalCandidates` and right before commit),
//!    Orchestrator 2 accepts a 250d factor (`ts_mean(close, 250)`, 36-col fingerprint) into the
//!    same arena.
//! 3) Orchestrator 1's `sync_history_meta_and_backfill` must NOT call `ComputeFingerprints` at
//!    `warmup_days = 110` for the 250d factor, must route it cleanly to `ExactDedup` at
//!    `warmup_days >= 250` on the aligned 36-col universe, and must detect duplicates without
//!    crashing `kernel.rs:1534` or `dedup.rs:714-720`.

use qsuite_core::*;
use qsuite_data_engine::SharedDataEngine;
use qsuite_eval::{ComputePool, DedupPanelCache};
use qsuite_factor_service::*;
use qsuite_mining::*;
use qsuite_storage::sqlite::{SqliteConfig, SqlitePool};
use qsuite_store::DataStore;
use qsuite_worker_proto::{ComputeKernel, ComputeRequest, ComputeResponse};
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tempfile::tempdir;

struct MockProvider {
    responses: RefCell<VecDeque<String>>,
}

impl MockProvider {
    fn new(responses: Vec<String>) -> Self {
        Self {
            responses: RefCell::new(responses.into()),
        }
    }
}

impl LlmProvider for MockProvider {
    fn complete(
        &self,
        _: &str,
        _: &str,
    ) -> Result<CompletionResponse, qsuite_llm_client::LlmError> {
        panic!("mining should send chat messages")
    }

    fn complete_messages(
        &self,
        _messages: &[ChatMessage],
    ) -> Result<CompletionResponse, qsuite_llm_client::LlmError> {
        Ok(CompletionResponse {
            content: self
                .responses
                .borrow_mut()
                .pop_front()
                .expect("unexpected provider call"),
            reasoning_content: None,
            usage: TokenUsage {
                prompt_tokens: 10,
                cached_tokens: 0,
                prompt_cache_miss_tokens: None,
                completion_tokens: 5,
                reported_cost: None,
            },
        })
    }
}

fn candidate_json(name: &str, expr: &str) -> String {
    serde_json::json!({
        "candidates": [{
            "name": name,
            "hypothesis": "index constituent exit dedup test",
            "expr_toml": format!("[steps]\noutput = '{expr}'"),
            "parent_refs": [],
        }]
    })
    .to_string()
}

/// Deterministic 36-stock, 532-day `000300.SH` dataset (seed 28142) with 2 constituents exiting
/// at day indices 88 and 132 so eval starting at index 270 produces 34 cols at 110d warmup and
/// 36 cols at 250d warmup.
fn seed_index_store_28142(path: &Path) -> (DataStore, Vec<TradeDate>) {
    let store = DataStore::new(path);
    let mut days = Vec::with_capacity(532);
    let mut y = 2020i32;
    let mut m = 1u32;
    let mut d = 2u32;
    let mut dow = 3u32;
    let days_in_month = |yr: i32, mo: u32| -> u32 {
        match mo {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 => {
                if (yr % 4 == 0 && yr % 100 != 0) || yr % 400 == 0 {
                    29
                } else {
                    28
                }
            }
            _ => unreachable!(),
        }
    };
    while days.len() < 532 {
        if dow < 5 {
            days.push(
                format!("{y:04}-{m:02}-{d:02}")
                    .parse::<TradeDate>()
                    .unwrap(),
            );
        }
        dow = (dow + 1) % 7;
        d += 1;
        if d > days_in_month(y, m) {
            d = 1;
            m += 1;
            if m > 12 {
                m = 1;
                y += 1;
            }
        }
    }
    let cal_start: TradeDate = "1990-12-19".parse().unwrap();
    let mut calendar = vec![cal_start];
    calendar.extend_from_slice(&days);
    store
        .publish_trading_calendar(&TradingCalendar::new(calendar).unwrap())
        .unwrap();

    let index_id: SecurityId = "000300.SH".parse().unwrap();
    let mut info = vec![SecurityInfo::index(index_id, "CSI 300", cal_start, None).unwrap()];
    let mut bars = Vec::with_capacity(36 * days.len());
    let mut members = Vec::with_capacity(36);

    let mut rng_state: u64 = 28142;
    let mut next_u64 = || {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        rng_state
    };

    for s in 0..36usize {
        let code = format!("{:06}.SH", 600000 + s);
        let security_id: SecurityId = code.parse().unwrap();
        info.push(
            SecurityInfo::stock(
                security_id,
                infer_stock_board(security_id).unwrap(),
                &code,
                "2010-01-04".parse().unwrap(),
                None,
            )
            .unwrap(),
        );
        let out_date = match s {
            0 => Some(days[88]),
            1 => Some(days[132]),
            _ => None,
        };
        members.push(IndexConstituent {
            index_id,
            security_id,
            in_date: cal_start,
            out_date,
        });

        let vol_rank = ((s * 7 + 5) % 36) as i64;
        // Scale prices in 1e-6 yuan units (pure fixed-point integer math) with multiplicative
        // daily return bps = 2 + (s * 8 + vol_rank * 8) / 36 + jitter.
        let mut price_micro: i64 = 10_000_000 + (s as i64) * 500_000;
        let daily_bps_x10: i64 = 20 + ((s as i64) * 80 + vol_rank * 80) / 36;
        for (day_idx, &trade_date) in days.iter().enumerate() {
            let pre_cents = (price_micro / 10_000).max(100);
            let pre_close = Decimal::from_i128_with_scale(i128::from(pre_cents), 2);
            let noise_bps_x10 = ((next_u64() % 11) as i64) - 5;
            let num = 100_000 + daily_bps_x10 + noise_bps_x10;
            price_micro =
                ((i128::from(price_micro) * i128::from(num)) / 100_000).max(1_000_000) as i64;
            let close_cents = (price_micro / 10_000).max(100);
            let close = Decimal::from_i128_with_scale(i128::from(close_cents), 2);
            let open = pre_close;
            let high = close.max(open);
            let low = close.min(open);
            let vol = 100_000
                + (vol_rank * 25_000)
                + (((day_idx as i64) % 13) * 1_000)
                + ((next_u64() % 5_000) as i64);
            bars.push(DailyBar {
                security_id,
                trade_date,
                open,
                high,
                low,
                close,
                pre_close,
                volume: vol,
                amount: Decimal::from(vol) * close,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    info.sort_by_key(|s| s.security_id);
    store.publish_security_info(&info).unwrap();

    let idx_price = Decimal::from(3000);
    let idx_bars: Vec<_> = days
        .iter()
        .map(|&trade_date| IndexDailyBar {
            index_id,
            trade_date,
            open: idx_price,
            high: idx_price,
            low: idx_price,
            close: idx_price,
            pre_close: idx_price,
            volume: 1_000_000,
            amount: Decimal::from(3_000_000_000i64),
        })
        .collect();
    let mut bars_by_year: BTreeMap<i32, Vec<DailyBar>> = BTreeMap::new();
    for bar in bars {
        bars_by_year
            .entry(bar.trade_date.year())
            .or_default()
            .push(bar);
    }
    store.publish_index_tables(&idx_bars, &members).unwrap();
    store
        .publish_market_tables(&[], &bars_by_year, true)
        .unwrap();
    (store, days)
}

fn make_mine_config_toml(start: TradeDate, end: TradeDate) -> (MineConfig, String) {
    let raw = format!(
        r#"
[llm]
model = "mock-model"
endpoint = "http://localhost"
feedback_window_rounds = 1
batch_size = 1

[eval]
start_date = "{start}"
end_date = "{end}"
universe = "000300.SH"
benchmark = "000300.SH"
min_list_days = 0
neutralize = "none"
exec_price = "open"
fee_bps = 0.0
truncation = 0.25

[quality_gate]
auto_flip_sign = true
min_ic_periods = 5
max_limit_up_blocked_ratio = 1.0
min_rank_ic_mean = 0.0
min_rank_ic_ann_ir = -100.0
min_rank_ic_t_stat = -100.0
min_monotonicity_corr = -1.0
min_ir = -100.0
min_fitness = -100.0
min_margin_bps = -1000000.0
max_two_sided_turnover = 2.0
min_positive_year_ratio = 0.0
max_single_year_pnl_share = 1.0
min_coverage_ratio = 0.0

[window_probe]
enabled = false

[dedup_gate]
max_abs_rank_corr = 0.91
allow_replace = false
sample_days = 60

[budget]
max_rounds = 1
"#
    );
    let cfg = MineConfig::parse_toml(&raw).unwrap();
    (cfg, raw)
}

fn make_local_backend(data_dir: &Path) -> LocalComputeBackend {
    let store = DataStore::new(data_dir);
    let engine = Arc::new(SharedDataEngine::new(store));
    let pool = Arc::new(ComputePool::new(2));
    let cache = Arc::new(DedupPanelCache::new(64 * 1024 * 1024));
    LocalComputeBackend::new(ComputeKernel::new(engine, pool, cache))
}

#[test]
fn dual_orchestrator_concurrent_250d_admission_does_not_abort_110d_index_backfill() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("market");
    let (_store, days) = seed_index_store_28142(&data_dir);

    let db_path = dir.path().join("qsuite.db");
    let pool =
        SqlitePool::open_with_init(&db_path, &SqliteConfig::default(), 4, migrate_factor_schema)
            .unwrap();
    let factor_store = FactorService::from_pool(pool);
    let start = days[270];
    let end = *days.last().unwrap();
    let arena = factor_store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "dual-orch-index-arena",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &start.to_string(),
            end_date: &end.to_string(),
            ..Default::default()
        })
        .unwrap();

    let (cfg, raw_cfg) = make_mine_config_toml(start, end);

    // Helper that runs a second independent `MineOrchestrator` to accept a 250d factor
    // (36-col fingerprint) into the shared arena.
    let run_orch2 = |name: &str, expr: &str| {
        let provider2 = MockProvider::new(vec![candidate_json(name, expr)]);
        let backend2 = make_local_backend(&data_dir);
        let stop2 = Arc::new(AtomicBool::new(false));
        let mut orch2 =
            MineOrchestrator::new(&factor_store, cfg.clone(), raw_cfg.clone(), stop2, backend2)
                .with_mining_arena_id(arena.id);
        let res = orch2.run_with_hooks(&provider2, None, None, None).unwrap();
        let attempts = factor_store.list_mining_attempts(res.run_id).unwrap();
        assert_eq!(
            res.total_accepted, 1,
            "orchestrator 2 must accept 250d factor {name}; summary={res:?}, attempts={attempts:?}"
        );
    };

    // Case A: Orchestrator 1 evaluates 110d candidate (`warmup_days = 110`, 34 cols).
    // Right after `EvalCandidates` finishes (before `prepare_dedup_gate` ->
    // `sync_history_meta_and_backfill`), Orchestrator 2 concurrently accepts `ts_mean(close, 250)`
    // (36-col fingerprint) into the same arena.
    struct HookedBackend<'a, F: FnMut()> {
        inner: LocalComputeBackend,
        on_after_eval_candidates: Option<F>,
        on_after_first_exact: Option<Box<dyn FnMut() + 'a>>,
        backfill_calls: Arc<AtomicUsize>,
        exact_warmups: Arc<Mutex<Vec<usize>>>,
    }

    impl<F: FnMut()> ComputeBackend for HookedBackend<'_, F> {
        fn manifest_id(&self) -> Option<String> {
            self.inner.manifest_id()
        }

        fn execute(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            match req {
                ComputeRequest::EvalCandidates(batch) => {
                    let resp = self
                        .inner
                        .execute(ComputeRequest::EvalCandidates(batch), stop)?;
                    if let Some(mut hook) = self.on_after_eval_candidates.take() {
                        hook();
                    }
                    Ok(resp)
                }
                ComputeRequest::ComputeFingerprints(batch) => {
                    self.backfill_calls.fetch_add(1, Ordering::Relaxed);
                    self.inner
                        .execute(ComputeRequest::ComputeFingerprints(batch), stop)
                }
                ComputeRequest::ExactDedup(batch) => {
                    self.exact_warmups.lock().unwrap().push(batch.warmup_days);
                    let resp = self
                        .inner
                        .execute(ComputeRequest::ExactDedup(batch), stop)?;
                    if let Some(mut hook) = self.on_after_first_exact.take() {
                        hook();
                    }
                    Ok(resp)
                }
                other => self.inner.execute(other, stop),
            }
        }
    }

    let backfill_calls_a = Arc::new(AtomicUsize::new(0));
    let exact_warmups_a = Arc::new(Mutex::new(Vec::new()));
    let provider1 = MockProvider::new(vec![candidate_json("cand_110_dup", "ts_mean(close, 110)")]);
    let backend1 = HookedBackend {
        inner: make_local_backend(&data_dir),
        on_after_eval_candidates: Some(|| run_orch2("orch2_250_close", "ts_mean(close, 250)")),
        on_after_first_exact: None,
        backfill_calls: backfill_calls_a.clone(),
        exact_warmups: exact_warmups_a.clone(),
    };
    let stop1 = Arc::new(AtomicBool::new(false));
    let mut orch1 =
        MineOrchestrator::new(&factor_store, cfg.clone(), raw_cfg.clone(), stop1, backend1)
            .with_mining_arena_id(arena.id);
    let res1 = orch1
        .run_with_hooks(&provider1, None, None, None)
        .expect("110d orchestrator must handle concurrent 250d index admission cleanly");
    assert_eq!(
        res1.total_accepted, 0,
        "110d close candidate correlates >0.99 with 250d close factor and must be rejected as duplicate"
    );
    assert_eq!(
        backfill_calls_a.load(Ordering::Relaxed),
        0,
        "250d factor must bypass 110d ComputeFingerprints backfill"
    );
    assert!(
        exact_warmups_a.lock().unwrap().iter().any(|&w| w >= 250),
        "ExactDedup must dynamically adapt warmup to >=250d: {:?}",
        exact_warmups_a.lock().unwrap()
    );

    // Case B: Orchestrator 3 evaluates a 110d volume candidate (orthogonal to 250d close), passes
    // initial `ExactDedup`, and right BEFORE commit (`live_gen != seen_generation`), Orchestrator 4
    // concurrently accepts `ts_mean(volume, 250)` (36-col fingerprint). Orchestrator 3 must sync,
    // route the newly added 250d volume factor straight to `recheck_delta` -> `ExactDedup` at >=250d,
    // and reject its duplicate 110d volume candidate without crashing!
    let backfill_calls_b = Arc::new(AtomicUsize::new(0));
    let exact_warmups_b = Arc::new(Mutex::new(Vec::new()));
    let provider3 = MockProvider::new(vec![candidate_json(
        "cand_110_vol_dup",
        "ts_mean(volume, 110)",
    )]);
    let backend3 = HookedBackend {
        inner: make_local_backend(&data_dir),
        on_after_eval_candidates: None::<fn()>,
        on_after_first_exact: Some(Box::new(|| {
            run_orch2("orch4_250_vol", "ts_mean(volume, 250)")
        })),
        backfill_calls: backfill_calls_b.clone(),
        exact_warmups: exact_warmups_b.clone(),
    };
    let stop3 = Arc::new(AtomicBool::new(false));
    let mut orch3 =
        MineOrchestrator::new(&factor_store, cfg.clone(), raw_cfg.clone(), stop3, backend3)
            .with_mining_arena_id(arena.id);
    let res3 = orch3
        .run_with_hooks(&provider3, None, None, None)
        .expect("commit-time generation mismatch with concurrent 250d factor must succeed cleanly");
    assert_eq!(
        res3.total_accepted, 0,
        "commit-time recheck_delta must intercept concurrent 250d volume duplicate"
    );
    assert_eq!(
        backfill_calls_b.load(Ordering::Relaxed),
        0,
        "250d volume factor must bypass 110d ComputeFingerprints backfill during generation resync"
    );
    let warmups_b = exact_warmups_b.lock().unwrap();
    assert!(
        warmups_b.len() >= 2 && warmups_b.iter().all(|&w| w >= 250),
        "both initial ExactDedup and commit-time recheck_delta must run at >=250d: {:?}",
        *warmups_b
    );

    // Final arena state: exactly the 2 accepted 250d factors (close + volume), zero duplicates.
    let accepted = factor_store.accepted_factor_ids_in_arena(arena.id).unwrap();
    assert_eq!(
        accepted.len(),
        2,
        "arena must contain exactly the 2 accepted 250d factors: {accepted:?}"
    );
}

#[derive(Clone, Copy)]
enum InjectTiming {
    /// Concurrent writer accepts `ts_mean(close, 250)` right after `EvalCandidates` (before `prepare_dedup_gate`).
    AfterEvalCandidates,
    /// Concurrent writer accepts `ts_mean(close, 250)` right after initial `ExactDedup` returns (before candidate 0 commits).
    AfterInitialDedupBeforeCommit,
}

fn assert_dual_orchestrator_second_candidate_matrix(index_universe: bool) {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("market");
    let (_store, days) = seed_index_store_28142(&data_dir);
    let start = days[270];
    let end = *days.last().unwrap();
    let universe = if index_universe {
        "000300.SH"
    } else {
        "all-stock"
    };

    for (case_idx, (cands, timing)) in [
        (
            [
                ("cand_amount_10", "ts_mean(amount, 10)"),
                ("cand_close_110", "ts_mean(close, 110)"),
            ],
            InjectTiming::AfterInitialDedupBeforeCommit,
        ),
        (
            [
                ("cand_close_110", "ts_mean(close, 110)"),
                ("cand_amount_10", "ts_mean(amount, 10)"),
            ],
            InjectTiming::AfterInitialDedupBeforeCommit,
        ),
        (
            [
                ("cand_amount_10", "ts_mean(amount, 10)"),
                ("cand_close_110", "ts_mean(close, 110)"),
            ],
            InjectTiming::AfterEvalCandidates,
        ),
        (
            [
                ("cand_close_110", "ts_mean(close, 110)"),
                ("cand_amount_10", "ts_mean(amount, 10)"),
            ],
            InjectTiming::AfterEvalCandidates,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let db_path = dir.path().join(format!("qsuite_{case_idx}.db"));
        let pool = SqlitePool::open_with_init(
            &db_path,
            &SqliteConfig::default(),
            4,
            migrate_factor_schema,
        )
        .unwrap();
        let factor_store = FactorService::from_pool(pool);
        let arena = factor_store
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: &format!("dual-orch-matrix-{universe}-{case_idx}"),
                description: "",
                universe,
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                start_date: &start.to_string(),
                end_date: &end.to_string(),
                ..Default::default()
            })
            .unwrap();

        let (_, base_raw) = make_mine_config_toml(start, end);
        let raw_cfg_1 = base_raw
            .replace(
                "universe = \"000300.SH\"",
                &format!("universe = \"{universe}\""),
            )
            .replace("max_abs_rank_corr = 0.91", "max_abs_rank_corr = 0.97");
        let cfg_batch1 = MineConfig::parse_toml(&raw_cfg_1).unwrap();
        let raw_cfg_2 = raw_cfg_1.replace("batch_size = 1", "batch_size = 2");
        let cfg_batch2 = MineConfig::parse_toml(&raw_cfg_2).unwrap();

        let run_orch2 = || {
            let provider2 = MockProvider::new(vec![candidate_json(
                "orch2_250_close",
                "ts_mean(close, 250)",
            )]);
            let backend2 = make_local_backend(&data_dir);
            let stop2 = Arc::new(AtomicBool::new(false));
            let mut orch2 = MineOrchestrator::new(
                &factor_store,
                cfg_batch1.clone(),
                raw_cfg_1.clone(),
                stop2,
                backend2,
            )
            .with_mining_arena_id(arena.id);
            let res = orch2.run_with_hooks(&provider2, None, None, None).unwrap();
            assert_eq!(
                res.total_accepted, 1,
                "orch2 must accept ts_mean(close, 250)"
            );
        };

        struct MatrixHookBackend<F: FnMut()> {
            inner: LocalComputeBackend,
            timing: InjectTiming,
            on_inject: Option<F>,
            exact_calls: Arc<AtomicUsize>,
        }

        impl<F: FnMut()> ComputeBackend for MatrixHookBackend<F> {
            fn manifest_id(&self) -> Option<String> {
                self.inner.manifest_id()
            }

            fn execute(
                &mut self,
                req: ComputeRequest,
                stop: &AtomicBool,
            ) -> Result<ComputeResponse, LlmError> {
                match req {
                    ComputeRequest::EvalCandidates(batch) => {
                        let resp = self
                            .inner
                            .execute(ComputeRequest::EvalCandidates(batch), stop)?;
                        if matches!(self.timing, InjectTiming::AfterEvalCandidates)
                            && let Some(mut hook) = self.on_inject.take()
                        {
                            hook();
                        }
                        Ok(resp)
                    }
                    ComputeRequest::ExactDedup(batch) => {
                        self.exact_calls.fetch_add(1, Ordering::Relaxed);
                        let resp = self
                            .inner
                            .execute(ComputeRequest::ExactDedup(batch), stop)?;
                        if matches!(self.timing, InjectTiming::AfterInitialDedupBeforeCommit)
                            && let Some(mut hook) = self.on_inject.take()
                        {
                            hook();
                        }
                        Ok(resp)
                    }
                    other => self.inner.execute(other, stop),
                }
            }
        }

        let two_cands = serde_json::json!({
            "candidates": [
                {
                    "name": cands[0].0,
                    "hypothesis": "first candidate",
                    "expr_toml": format!("[steps]\noutput = '{}'", cands[0].1),
                    "parent_refs": [],
                },
                {
                    "name": cands[1].0,
                    "hypothesis": "second candidate",
                    "expr_toml": format!("[steps]\noutput = '{}'", cands[1].1),
                    "parent_refs": [],
                },
            ]
        })
        .to_string();
        let exact_calls = Arc::new(AtomicUsize::new(0));
        let provider1 = MockProvider::new(vec![two_cands]);
        let backend1 = MatrixHookBackend {
            inner: make_local_backend(&data_dir),
            timing,
            on_inject: Some(run_orch2),
            exact_calls: exact_calls.clone(),
        };
        let stop1 = Arc::new(AtomicBool::new(false));
        let mut orch1 =
            MineOrchestrator::new(&factor_store, cfg_batch2, raw_cfg_2, stop1, backend1)
                .with_mining_arena_id(arena.id);
        let res1 = orch1
            .run_with_hooks(&provider1, None, None, None)
            .expect("multi-candidate round must handle concurrent 250d close admission");
        let attempts = factor_store.list_mining_attempts(res1.run_id).unwrap();
        assert_eq!(
            res1.total_accepted, 1,
            "universe={universe} case={case_idx}: only ts_mean(amount,10) should be accepted, got attempts={attempts:?}"
        );
        assert!(
            attempts
                .iter()
                .any(|a| a.raw_expr_toml.contains("ts_mean(amount, 10)")
                    && a.outcome == MiningOutcome::Accepted),
            "universe={universe} case={case_idx}: ts_mean(amount,10) must be Accepted: {attempts:?}"
        );
        assert!(
            attempts
                .iter()
                .any(|a| a.raw_expr_toml.contains("ts_mean(close, 110)")
                    && a.outcome == MiningOutcome::TooCorrelated),
            "universe={universe} case={case_idx}: ts_mean(close,110) must be TooCorrelated: {attempts:?}"
        );
        assert!(
            exact_calls.load(Ordering::Relaxed) >= 1,
            "universe={universe} case={case_idx}: ExactDedup must run"
        );

        let accepted = factor_store.accepted_factor_ids_in_arena(arena.id).unwrap();
        assert_eq!(
            accepted.len(),
            2,
            "universe={universe} case={case_idx}: arena must hold exactly 2 factors (close 250d + amount 10d), not 3: {accepted:?}"
        );
    }
}

#[test]
fn dual_orchestrator_second_candidate_rechecks_concurrent_delta_all_stock_order_and_timing() {
    assert_dual_orchestrator_second_candidate_matrix(false);
}

#[test]
fn dual_orchestrator_second_candidate_rechecks_concurrent_delta_index_order_and_timing() {
    assert_dual_orchestrator_second_candidate_matrix(true);
}

#[test]
fn dual_orchestrator_second_candidate_catches_concurrent_exact_hash_dup_and_mixed_backfill() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("market");
    let (_store, days) = seed_index_store_28142(&data_dir);
    let start = days[270];
    let end = *days.last().unwrap();

    let db_path = dir.path().join("qsuite_hashdup.db");
    let pool =
        SqlitePool::open_with_init(&db_path, &SqliteConfig::default(), 4, migrate_factor_schema)
            .unwrap();
    let factor_store = FactorService::from_pool(pool);
    let arena = factor_store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "dual-orch-hashdup-mixed",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &start.to_string(),
            end_date: &end.to_string(),
            ..Default::default()
        })
        .unwrap();

    let (_, base_raw) = make_mine_config_toml(start, end);
    let raw_cfg_1 = base_raw.replace("max_abs_rank_corr = 0.91", "max_abs_rank_corr = 0.97");
    let cfg_batch1 = MineConfig::parse_toml(&raw_cfg_1).unwrap();
    let raw_cfg_2 = raw_cfg_1.replace("batch_size = 1", "batch_size = 2");
    let cfg_batch2 = MineConfig::parse_toml(&raw_cfg_2).unwrap();

    // Seed a 20d factor and delete its fingerprint so the next orchestrator's
    // `sync_history_meta_and_backfill` exercises `backfill_items` (<= 110d) alongside concurrent
    // external delta detection.
    {
        let provider_seed = MockProvider::new(vec![candidate_json(
            "seed_std_vol_20",
            "ts_std(volume, 20)",
        )]);
        let mut orch_seed = MineOrchestrator::new(
            &factor_store,
            cfg_batch1.clone(),
            raw_cfg_1.clone(),
            Arc::new(AtomicBool::new(false)),
            make_local_backend(&data_dir),
        )
        .with_mining_arena_id(arena.id);
        assert_eq!(
            orch_seed
                .run_with_hooks(&provider_seed, None, None, None)
                .unwrap()
                .total_accepted,
            1
        );
        factor_store
            .write_tx(|tx| {
                tx.execute("DELETE FROM factor_fingerprints", [])?;
                Ok(())
            })
            .unwrap();
    }

    // Concurrent writer accepts the EXACT same expression as candidate 1 (`ts_mean(close, 110)`)
    // right after `ExactDedup` returns and before candidate 0 commits.
    let run_orch2 = || {
        let provider2 = MockProvider::new(vec![candidate_json(
            "orch2_exact_close_110",
            "ts_mean(close, 110)",
        )]);
        let mut orch2 = MineOrchestrator::new(
            &factor_store,
            cfg_batch1.clone(),
            raw_cfg_1.clone(),
            Arc::new(AtomicBool::new(false)),
            make_local_backend(&data_dir),
        )
        .with_mining_arena_id(arena.id);
        assert_eq!(
            orch2
                .run_with_hooks(&provider2, None, None, None)
                .unwrap()
                .total_accepted,
            1
        );
    };

    struct ExactHookBackend<F: FnMut()> {
        inner: LocalComputeBackend,
        on_after_exact: Option<F>,
        backfill_calls: Arc<AtomicUsize>,
    }
    impl<F: FnMut()> ComputeBackend for ExactHookBackend<F> {
        fn manifest_id(&self) -> Option<String> {
            self.inner.manifest_id()
        }
        fn execute(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            match req {
                ComputeRequest::ComputeFingerprints(b) => {
                    self.backfill_calls.fetch_add(1, Ordering::Relaxed);
                    self.inner
                        .execute(ComputeRequest::ComputeFingerprints(b), stop)
                }
                ComputeRequest::ExactDedup(b) => {
                    let resp = self.inner.execute(ComputeRequest::ExactDedup(b), stop)?;
                    if let Some(mut hook) = self.on_after_exact.take() {
                        hook();
                    }
                    Ok(resp)
                }
                other => self.inner.execute(other, stop),
            }
        }
    }

    let two_cands = serde_json::json!({
        "candidates": [
            {
                "name": "cand0_amount_10",
                "hypothesis": "amount",
                "expr_toml": "[steps]\noutput = 'ts_mean(amount, 10)'",
                "parent_refs": [],
            },
            {
                "name": "cand1_close_110_exact_dup",
                "hypothesis": "close",
                "expr_toml": "[steps]\noutput = 'ts_mean(close, 110)'",
                "parent_refs": [],
            },
        ]
    })
    .to_string();
    let backfill_calls = Arc::new(AtomicUsize::new(0));
    let provider1 = MockProvider::new(vec![two_cands]);
    let mut orch1 = MineOrchestrator::new(
        &factor_store,
        cfg_batch2,
        raw_cfg_2,
        Arc::new(AtomicBool::new(false)),
        ExactHookBackend {
            inner: make_local_backend(&data_dir),
            on_after_exact: Some(run_orch2),
            backfill_calls: backfill_calls.clone(),
        },
    )
    .with_mining_arena_id(arena.id);
    let res1 = orch1.run_with_hooks(&provider1, None, None, None).unwrap();
    assert_eq!(res1.total_accepted, 1);
    assert!(
        backfill_calls.load(Ordering::Relaxed) >= 1,
        "missing <=110d historical factor must be backfilled via ComputeFingerprints"
    );
    let attempts = factor_store.list_mining_attempts(res1.run_id).unwrap();
    assert!(
        attempts
            .iter()
            .any(|a| a.raw_expr_toml.contains("ts_mean(close, 110)")
                && a.outcome == MiningOutcome::HashDup),
        "second candidate must catch concurrent exact HashDup even after candidate 0 advanced seen_generation: {attempts:?}"
    );
    assert_eq!(
        factor_store
            .accepted_factor_ids_in_arena(arena.id)
            .unwrap()
            .len(),
        3
    );
}
