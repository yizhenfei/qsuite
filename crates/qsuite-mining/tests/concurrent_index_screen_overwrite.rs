//! Reproduction and regression tests for concurrent Arena 7 (`000852.SH`) mining tasks
//! with different `warmup_days` overwriting shared `factor_fingerprints` rows mid-`CurateScreen`.

use qsuite_core::*;
use qsuite_data_engine::SharedDataEngine;
use qsuite_eval::{ComputePool, DedupPanelCache};
use qsuite_factor_service::*;
use qsuite_mining::*;
use qsuite_storage::sqlite::{SqliteConfig, SqlitePool};
use qsuite_store::DataStore;
use qsuite_worker_proto::{
    ComputeKernel, ComputeRequest, ComputeResponse, LogicalScreenRequest, ScreenChunkCallback,
    ScreenShardProvider,
};
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    path::Path,
    sync::{
        Arc,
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
            "hypothesis": "concurrent 000852.SH CurateScreen regression test",
            "expr_toml": format!("[steps]\noutput = '{expr}'"),
            "parent_refs": [],
        }]
    })
    .to_string()
}

fn seed_000852_store(path: &Path) -> (DataStore, Vec<TradeDate>) {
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

    let index_id: SecurityId = "000852.SH".parse().unwrap();
    let mut info = vec![SecurityInfo::index(index_id, "CSI 1000", cal_start, None).unwrap()];
    let mut bars = Vec::with_capacity(36 * days.len());
    let mut stock_ids = Vec::with_capacity(36);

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
        stock_ids.push(security_id);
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

        let vol_rank = ((s * 7 + 5) % 36) as i64;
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
            let vol = 100_000
                + (vol_rank * 25_000)
                + (((day_idx as i64) % 13) * 1_000)
                + ((next_u64() % 5_000) as i64);
            bars.push(DailyBar {
                security_id,
                trade_date,
                open,
                high: close.max(open),
                low: close.min(open),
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
    // 000852.SH derives constituents from MonthlyWeight snapshots (constant size 34 with replacements):
    // month 0 end -> 0..34 (34 stocks); month 4 end -> 1..35 (0 exits, 34 enters);
    // month 6 end -> 2..36 (1 exits, 35 enters).
    let month_ends: Vec<TradeDate> = days
        .windows(2)
        .filter_map(|w| {
            ((w[0].year(), w[0].month()) != (w[1].year(), w[1].month())).then_some(w[0])
        })
        .collect();
    let mut weights = Vec::new();
    for (me_date, start_s) in [
        (month_ends[0], 0usize),
        (month_ends[4], 1usize),
        (month_ends[6], 2usize),
    ] {
        for (s, &security_id) in stock_ids.iter().enumerate().skip(start_s).take(34) {
            weights.push(IndexWeight {
                index_id,
                security_id,
                trade_date: me_date,
                weight: if s == 2 { Decimal::ONE } else { Decimal::ZERO },
            });
        }
    }
    weights.sort_by_key(|w| (w.index_id, w.trade_date, w.security_id));
    store.publish_index_tables(&idx_bars, &[]).unwrap();
    store.publish_index_weight(&weights).unwrap();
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
universe = "000852.SH"
benchmark = "000852.SH"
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
max_abs_rank_corr = 0.99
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

struct ScreenHookBackend<F: FnOnce()> {
    inner: LocalComputeBackend,
    on_before_screen: Option<F>,
}

impl<F: FnOnce()> ComputeBackend for ScreenHookBackend<F> {
    fn manifest_id(&self) -> Option<String> {
        self.inner.manifest_id()
    }

    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, LlmError> {
        self.inner.execute(req, stop)
    }

    fn execute_screen_stream(
        &mut self,
        req: LogicalScreenRequest,
        provider: &dyn ScreenShardProvider,
        stop: &AtomicBool,
        on_chunk: &mut ScreenChunkCallback<'_>,
    ) -> Result<(), LlmError> {
        if let Some(hook) = self.on_before_screen.take() {
            hook();
        }
        self.inner
            .execute_screen_stream(req, provider, stop, on_chunk)
    }
}

struct BackfillCountingBackend {
    inner: LocalComputeBackend,
    backfill_calls: Arc<AtomicUsize>,
}

impl ComputeBackend for BackfillCountingBackend {
    fn manifest_id(&self) -> Option<String> {
        self.inner.manifest_id()
    }

    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, LlmError> {
        if matches!(req, ComputeRequest::ComputeFingerprints(_)) {
            self.backfill_calls.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.execute(req, stop)
    }
}

fn setup_arena(
    dir: &Path,
    db_name: &str,
) -> (
    FactorService,
    std::path::PathBuf,
    MiningArenaRecord,
    MineConfig,
    String,
) {
    let data_dir = dir.join("market");
    let (_store, days) = seed_000852_store(&data_dir);
    let db_path = dir.join(db_name);
    let pool =
        SqlitePool::open_with_init(&db_path, &SqliteConfig::default(), 4, migrate_factor_schema)
            .unwrap();
    let factor_store = FactorService::from_pool(pool);
    let start = days[280];
    let end = *days.last().unwrap();
    let arena = factor_store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "arena7-000852-concurrent",
            description: "",
            universe: "000852.SH",
            benchmark: "000852.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &start.to_string(),
            end_date: &end.to_string(),
            ..Default::default()
        })
        .unwrap();
    let (cfg, raw_cfg) = make_mine_config_toml(start, end);
    (factor_store, data_dir, arena, cfg, raw_cfg)
}

#[test]
fn concurrent_250d_task_mid_screen_does_not_overwrite_canonical_000852_fingerprints() {
    let dir = tempdir().unwrap();
    let (factor_store, data_dir, arena, cfg, raw_cfg) = setup_arena(dir.path(), "qsuite_canon.db");

    // Seed an accepted short-warmup historical factor (20d -> canonical 34 cols).
    let seed_provider =
        MockProvider::new(vec![candidate_json("seed_vol_20", "ts_mean(volume, 20)")]);
    let mut seed_orch = MineOrchestrator::new(
        &factor_store,
        cfg.clone(),
        raw_cfg.clone(),
        Arc::new(AtomicBool::new(false)),
        make_local_backend(&data_dir),
    )
    .with_mining_arena_id(arena.id);
    let seed_res = seed_orch
        .run_with_hooks(&seed_provider, None, None, None)
        .unwrap();
    let seed_attempts = factor_store.list_mining_attempts(seed_res.run_id).unwrap();
    assert_eq!(
        seed_res.total_accepted, 1,
        "seed must be accepted: {seed_attempts:?}"
    );

    let orch2_backfills = Arc::new(AtomicUsize::new(0));
    let orch2_backfills_c = orch2_backfills.clone();
    let run_orch2_250d = || {
        // Simulates P#87 running with warmup_days = 250 on the same 000852.SH arena.
        let provider2 =
            MockProvider::new(vec![candidate_json("p87_close_250", "ts_mean(close, 250)")]);
        let mut orch2 = MineOrchestrator::new(
            &factor_store,
            cfg.clone(),
            raw_cfg.clone(),
            Arc::new(AtomicBool::new(false)),
            BackfillCountingBackend {
                inner: make_local_backend(&data_dir),
                backfill_calls: orch2_backfills_c,
            },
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

    // Orchestrator 1 runs a 110d candidate; right before `MiningShardProvider::load_reps`
    // inside `execute_screen_stream`, Orchestrator 2 (250d) runs end-to-end and accepts F#2.
    let provider1 = MockProvider::new(vec![candidate_json(
        "cand_amount_110",
        "ts_mean(amount, 110)",
    )]);
    let mut orch1 = MineOrchestrator::new(
        &factor_store,
        cfg.clone(),
        raw_cfg.clone(),
        Arc::new(AtomicBool::new(false)),
        ScreenHookBackend {
            inner: make_local_backend(&data_dir),
            on_before_screen: Some(run_orch2_250d),
        },
    )
    .with_mining_arena_id(arena.id);
    let res1 = orch1
        .run_with_hooks(&provider1, None, None, None)
        .expect("concurrent 250d task must not cause fingerprint context mismatch in CurateScreen");
    assert_eq!(res1.total_accepted, 1);
    assert_eq!(
        orch2_backfills.load(Ordering::Relaxed),
        0,
        "250d task must reuse canonical 34-col historical fingerprint with zero ComputeFingerprints backfills"
    );

    let conn = rusqlite::Connection::open(factor_store.path()).unwrap();
    let dims: Vec<usize> = conn
        .prepare("SELECT security_count FROM factor_fingerprints")
        .unwrap()
        .query_map([], |r| r.get::<_, usize>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(dims, vec![34, 34, 34]);
}

#[test]
fn concurrent_250d_upgrade_of_preexisting_stale_36_col_row_mid_screen_succeeds() {
    let dir = tempdir().unwrap();
    let (factor_store, data_dir, arena, cfg, raw_cfg) = setup_arena(dir.path(), "qsuite_stale.db");

    // Seed two accepted short-warmup factors: factor 1 stays canonical 34 cols (visible to orch1
    // screen), factor 2 is overwritten with a pre-upgrade stale 36-col fingerprint.
    for (name, expr) in [
        ("seed_vol_20", "ts_mean(volume, 20)"),
        ("seed_ret_5", "ts_ret(close, 5)"),
    ] {
        let p = MockProvider::new(vec![candidate_json(name, expr)]);
        let mut o = MineOrchestrator::new(
            &factor_store,
            cfg.clone(),
            raw_cfg.clone(),
            Arc::new(AtomicBool::new(false)),
            make_local_backend(&data_dir),
        )
        .with_mining_arena_id(arena.id);
        let r = o.run_with_hooks(&p, None, None, None).unwrap();
        let a = factor_store.list_mining_attempts(r.run_id).unwrap();
        assert_eq!(r.total_accepted, 1, "seed {name} must be accepted: {a:?}");
    }

    let conn = rusqlite::Connection::open(factor_store.path()).unwrap();
    let (stale_id, fp_hash): (i64, String) = conn
        .query_row(
            "SELECT factor_id, fp_config_hash FROM factor_fingerprints ORDER BY factor_id DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let orig = factor_store
        .list_fingerprints(&fp_hash, &[stale_id])
        .unwrap()
        .pop()
        .unwrap();

    // Right before Orchestrator 1 (110d) enters `MiningShardProvider::load_reps` during
    // `CurateScreen`, simulate a pre-upgrade stale 36-col row appearing for factor 2, then have
    // Orchestrator 2 (250d) backfill it back to the exact canonical 34-col blob_sha256 and accept
    // a new 250d factor.
    let orch2_backfills = Arc::new(AtomicUsize::new(0));
    let orch2_backfills_c = orch2_backfills.clone();
    let run_orch2_upgrade = || {
        factor_store
            .upsert_fingerprint(
                stale_id,
                &qsuite_factor_types::eval::FactorFingerprint {
                    fp_config_hash: orig.fp_config_hash,
                    data_latest_date: orig.data_latest_date,
                    start_date: orig.start_date,
                    end_date: orig.end_date,
                    universe: orig.universe,
                    neutralize: orig.neutralize,
                    sample_days: orig.sample_days,
                    security_count: 36,
                    coverage_ratio: 1.0,
                    data: vec![1; 36 * orig.sample_days],
                },
            )
            .unwrap();
        let p2 = MockProvider::new(vec![candidate_json("p87_close_250", "ts_mean(close, 250)")]);
        let mut o2 = MineOrchestrator::new(
            &factor_store,
            cfg.clone(),
            raw_cfg.clone(),
            Arc::new(AtomicBool::new(false)),
            BackfillCountingBackend {
                inner: make_local_backend(&data_dir),
                backfill_calls: orch2_backfills_c,
            },
        )
        .with_mining_arena_id(arena.id);
        assert_eq!(
            o2.run_with_hooks(&p2, None, None, None)
                .unwrap()
                .total_accepted,
            1
        );
    };

    let p1 = MockProvider::new(vec![candidate_json(
        "cand_amount_110",
        "ts_mean(amount, 110)",
    )]);
    let mut o1 = MineOrchestrator::new(
        &factor_store,
        cfg.clone(),
        raw_cfg.clone(),
        Arc::new(AtomicBool::new(false)),
        ScreenHookBackend {
            inner: make_local_backend(&data_dir),
            on_before_screen: Some(run_orch2_upgrade),
        },
    )
    .with_mining_arena_id(arena.id);
    let res1 = o1
        .run_with_hooks(&p1, None, None, None)
        .expect("concurrent upgrade of stale 36-col row mid-screen must succeed");
    assert_eq!(res1.total_accepted, 1);
    assert!(
        orch2_backfills.load(Ordering::Relaxed) >= 1,
        "250d task should backfill stale 36-col row back to canonical 34 cols"
    );

    let dims: Vec<usize> = conn
        .prepare("SELECT security_count FROM factor_fingerprints")
        .unwrap()
        .query_map([], |r| r.get::<_, usize>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(dims, vec![34, 34, 34, 34]);
}
