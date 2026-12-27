use qsuite_core::*;
use qsuite_factor_service::*;
use qsuite_mining::*;
use qsuite_store::DataStore;
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

struct Temp(PathBuf);
impl Temp {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "mining-legacy-5d-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn calendar_start() -> TradeDate {
    "1990-12-19".parse().unwrap()
}

fn fixture(path: &Path) -> DataStore {
    let store = DataStore::new(path);
    let mut dates = Vec::new();
    for day in 1..=31 {
        dates.push(format!("2024-01-{day:02}").parse::<TradeDate>().unwrap());
    }
    for day in 1..=29 {
        dates.push(format!("2024-02-{day:02}").parse::<TradeDate>().unwrap());
    }
    let mut calendar = vec![calendar_start()];
    calendar.extend_from_slice(&dates);
    store
        .publish_trading_calendar(&TradingCalendar::new(calendar).unwrap())
        .unwrap();
    let index_id = "000300.SH".parse().unwrap();
    let mut info = vec![SecurityInfo::index(index_id, "CSI 300", calendar_start(), None).unwrap()];
    let mut bars = Vec::new();
    for stock in 0..10 {
        let code = format!("60000{stock}.SH");
        let security_id = code.parse().unwrap();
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
        let price = |day: usize| {
            let base = 10_000 + 100 * stock + day * (3 + 6 * stock);
            let noise = (day * (stock + 1) + stock) % 13;
            format!("{}.{:02}", (base + noise) / 100, (base + noise) % 100)
                .parse::<Decimal>()
                .unwrap()
        };
        for (day, &trade_date) in dates.iter().enumerate() {
            let close = price(day + 1);
            bars.push(DailyBar {
                security_id,
                trade_date,
                open: close,
                high: close,
                low: close,
                close,
                pre_close: price(day),
                volume: (10_000 + 100 * stock + ((day * (stock + 3) * 17) % 180)) as i64,
                amount: "1000000".parse().unwrap(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    info.sort_by_key(|security| security.security_id);
    store.publish_security_info(&info).unwrap();
    let index_price = "3000".parse().unwrap();
    let index_bars: Vec<_> = dates
        .iter()
        .map(|&trade_date| IndexDailyBar {
            index_id,
            trade_date,
            open: index_price,
            high: index_price,
            low: index_price,
            close: index_price,
            pre_close: index_price,
            volume: 1000,
            amount: "3000000".parse().unwrap(),
        })
        .collect();
    let members: Vec<_> = info
        .iter()
        .filter(|s| s.security_id != index_id)
        .map(|s| IndexConstituent {
            index_id,
            security_id: s.security_id,
            in_date: dates[0],
            out_date: None,
        })
        .collect();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store
        .publish_market_tables(&[], &BTreeMap::from([(2024, bars)]), true)
        .unwrap();
    store
}

struct MockProvider {
    responses: RefCell<VecDeque<String>>,
}

impl MockProvider {
    fn new(responses: impl IntoIterator<Item = Value>) -> Self {
        Self {
            responses: RefCell::new(
                responses
                    .into_iter()
                    .map(|value| value.to_string())
                    .collect(),
            ),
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
        _: &[ChatMessage],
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

fn expr(output: &str) -> String {
    format!("[steps]\noutput = '{output}'")
}

fn candidate(expr_toml: &str) -> Value {
    json!({"hypothesis": "legacy 5d test", "expr_toml": expr_toml, "parent_refs": []})
}

fn base_config(
    ic_horizon: usize,
    min_margin_bps: f64,
    max_abs_rank_corr: f64,
    allow_replace: bool,
    auto_flip_sign: bool,
) -> String {
    format!(
        r#"
[llm]
model = "mock"
endpoint = "http://localhost"
feedback_window_rounds = 1

[eval]
start_date = "2024-01-05"
end_date = "2024-02-29"
universe = "all-stock"
neutralize = "none"
truncation = 0.25
ic_horizon = {ic_horizon}

[complexity_gate]
max_ast_depth = 4

[quality_gate]
auto_flip_sign = {auto_flip_sign}
min_ic_periods = 2
min_rank_ic_mean = 0.001
min_rank_ic_ann_ir = -100.0
min_rank_ic_t_stat = -100.0
min_monotonicity_corr = -1.0
min_ir = -100.0
min_fitness = -100.0
min_margin_bps = {min_margin_bps}
min_positive_year_ratio = 0.0
max_single_year_pnl_share = 1.0

[dedup_gate]
max_abs_rank_corr = {max_abs_rank_corr}
coarse_margin = 0.01
allow_replace = {allow_replace}
replace_min_fitness_gain = 0.0
replace_max_turnover_ratio = 100.0

[budget]
max_rounds = 1
"#
    )
}

fn create_arena(store: &FactorService, name: &str, end_date: &str, ic_horizon: u32) -> i64 {
    store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-05",
            end_date,
            ic_horizon: Some(ic_horizon),
            ..Default::default()
        })
        .unwrap()
        .id
}

#[test]
fn legacy_5d_same_batch_after_1d_accept_completes_both_and_protects_1d_member() {
    let tmp = Temp::new("batch-cont");
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_id = create_arena(&store, "arena_1d", "2024-02-29", 1);
    let stop = Arc::new(AtomicBool::new(false));

    // 1. Primary 1d run accepts `volume`.
    let cfg_1d_raw = base_config(1, -1_000_000.0, 0.8, false, false);
    let cfg_1d = MineConfig::parse_toml(&cfg_1d_raw).unwrap();
    let mut miner_1d = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        cfg_1d,
        cfg_1d_raw,
        stop.clone(),
    )
    .with_mining_arena_id(arena_id);
    let provider_1d = MockProvider::new([json!({"candidates": [candidate(&expr("volume"))]})]);
    let run_1d = miner_1d.run(&provider_1d, None, None).unwrap();
    assert_eq!(run_1d.status, MiningRunStatus::Completed);

    let vol_1d_before = store.get_factor_in_arena(arena_id, "1").unwrap();
    assert_eq!(vol_1d_before.status, FactorStatus::Accepted);
    let eval_1d_before = store
        .get_global_factor_detail(&vol_1d_before.id.to_string())
        .unwrap()
        .evals;
    assert_eq!(eval_1d_before.len(), 1);
    assert_eq!(eval_1d_before[0].ic_horizon, 1);

    // 2. Resumed legacy 5d run proposes `[volume, ts_mean(volume, 2)]` in the same batch.
    //    Must NOT fail with GenerationMismatch / exit status 1 on candidate 2!
    let cfg_5d_raw = base_config(5, -1_000_000.0, 0.8, false, false);
    let cfg_5d = MineConfig::parse_toml(&cfg_5d_raw).unwrap();
    let mut miner_5d = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        cfg_5d,
        cfg_5d_raw,
        stop,
    )
    .with_mining_arena_id(arena_id)
    .with_preserve_legacy_ic_horizon(true);
    let provider_5d = MockProvider::new([json!({
        "candidates": [
            candidate(&expr("volume")),
            candidate(&expr("ts_mean(volume, 2)")),
        ]
    })]);
    let run_5d = miner_5d.run(&provider_5d, None, None).unwrap();
    assert_eq!(run_5d.status, MiningRunStatus::Completed);
    let late_attempts = store.list_mining_attempts(run_5d.run_id).unwrap();
    assert_eq!(
        late_attempts[0].outcome,
        MiningOutcome::Accepted,
        "late 5d pass must actually pass quality gate: {}",
        late_attempts[0].diagnostic_json
    );
    let attempts = store.list_mining_attempts(run_5d.run_id).unwrap();
    assert_eq!(
        attempts.len(),
        2,
        "both candidates in legacy 5d batch must finish cleanly"
    );
    assert_eq!(
        attempts[0].outcome,
        MiningOutcome::Accepted,
        "attempt 0 diagnostic: {}",
        attempts[0].diagnostic_json
    );
    assert_eq!(
        attempts[1].outcome,
        MiningOutcome::Accepted,
        "attempt 1 diagnostic: {}",
        attempts[1].diagnostic_json
    );

    // 3. `volume` member row remains bound to its original 1d eval and Accepted status,
    //    while its legacy 5d eval is archived in factor_evals.
    let vol_after = store
        .get_factor_in_arena(arena_id, &vol_1d_before.id.to_string())
        .unwrap();
    assert_eq!(vol_after.status, FactorStatus::Accepted);
    let bound_1d = store
        .write_tx(|tx| {
            FactorService::get_factor_in_arena_for_horizon_in(tx, arena_id, vol_after.id, Some(1))
        })
        .unwrap();
    assert!(
        bound_1d.is_some(),
        "primary 1d binding for volume must stay intact"
    );
    let evals_after = store
        .get_global_factor_detail(&vol_after.id.to_string())
        .unwrap()
        .evals;
    assert!(
        evals_after.iter().any(|e| e.ic_horizon == 1)
            && evals_after.iter().any(|e| e.ic_horizon == 5),
        "both 1d primary eval and archived 5d eval must exist"
    );
}

#[test]
fn legacy_5d_late_pass_after_1d_cost_reject_preserves_member_status_and_global_watermark() {
    let tmp = Temp::new("wm-protect");
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_early = create_arena(&store, "arena_early_1d", "2024-02-29", 1);
    let arena_late = create_arena(&store, "arena_late_1d", "2025-12-31", 1);
    let stop = Arc::new(AtomicBool::new(false));

    // Seed `volume` globally with watermark 2025-12-31 from the later arena.
    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, &expr("volume")).unwrap();
    let created = store
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some("vol_wm"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: Some("mock"),
                arena_id: arena_late,
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let vol_id = match created {
        CreateFactorOutcome::Created { factor } => factor.id,
        CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    assert_eq!(
        store
            .get_global_factor_detail(&vol_id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );

    // 1. Primary 1d run in early arena rejects `volume` on cost (`min_margin_bps = 1e9`),
    //    persisting it as a rejected reserve member without tightening watermark.
    let cfg_1d_cost_fail = base_config(1, 1_000_000_000.0, 0.8, false, false);
    let mut miner_1d = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        MineConfig::parse_toml(&cfg_1d_cost_fail).unwrap(),
        cfg_1d_cost_fail,
        stop.clone(),
    )
    .with_mining_arena_id(arena_early);
    let provider_1d = MockProvider::new([json!({"candidates": [candidate(&expr("volume"))]})]);
    miner_1d.run(&provider_1d, None, None).unwrap();
    let member_after_1d = store
        .get_factor_in_arena(arena_early, &vol_id.to_string())
        .unwrap();
    assert_eq!(member_after_1d.status, FactorStatus::Rejected);
    assert_eq!(
        store
            .get_global_factor_detail(&vol_id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );

    // 2. Resumed legacy 5d run passes `volume` with relaxed cost threshold.
    //    Member must STAY Rejected at 1d AND global discovery_end_date must STAY 2025-12-31!
    let cfg_5d_pass = base_config(5, -1_000_000.0, 0.8, false, false);
    let mut miner_5d = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        MineConfig::parse_toml(&cfg_5d_pass).unwrap(),
        cfg_5d_pass,
        stop,
    )
    .with_mining_arena_id(arena_early)
    .with_preserve_legacy_ic_horizon(true);
    let provider_5d = MockProvider::new([json!({"candidates": [candidate(&expr("volume"))]})]);
    let run_5d = miner_5d.run(&provider_5d, None, None).unwrap();
    assert_eq!(run_5d.status, MiningRunStatus::Completed);
    let late_attempts = store.list_mining_attempts(run_5d.run_id).unwrap();
    assert_eq!(
        late_attempts[0].outcome,
        MiningOutcome::Accepted,
        "late 5d pass must actually pass quality gate: {}",
        late_attempts[0].diagnostic_json
    );

    let member_after_5d = store
        .get_factor_in_arena(arena_early, &vol_id.to_string())
        .unwrap();
    assert_eq!(
        member_after_5d.status,
        FactorStatus::Rejected,
        "protected 1d rejected member must not be overwritten by late 5d pass"
    );
    assert_eq!(
        store
            .get_global_factor_detail(&vol_id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31"),
        "suppressed legacy 5d late-write must NEVER tighten global discovery_end_date watermark"
    );
}

#[test]
fn legacy_5d_orchestrator_covers_replace_correlated_reserve_quality_reserve_and_write_tx_dup() {
    let tmp = Temp::new("branches");
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_1d = create_arena(&store, "arena_1d_branches", "2024-02-29", 1);
    let arena_5d = create_arena(&store, "arena_5d_normal", "2024-02-29", 5);
    let stop = Arc::new(AtomicBool::new(false));

    // A. Normal non-legacy run on 5d arena (covers !legacy_horizon_run branch & write-tx dup on sign-flipped equivalent).
    let cfg_normal_5d = base_config(1, -1_000_000.0, 0.99, true, true);
    let mut miner_normal = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        MineConfig::parse_toml(&cfg_normal_5d).unwrap(),
        cfg_normal_5d,
        stop.clone(),
    )
    .with_mining_arena_id(arena_5d);
    let provider_normal = MockProvider::new([json!({
        "candidates": [
            candidate(&expr("volume")),
            candidate(&expr("-volume")),
        ]
    })]);
    let run_normal = miner_normal.run(&provider_normal, None, None).unwrap();
    let normal_attempts = store.list_mining_attempts(run_normal.run_id).unwrap();
    assert_eq!(normal_attempts.len(), 2);
    assert_eq!(
        normal_attempts[0].outcome,
        MiningOutcome::Accepted,
        "normal_attempts[0] diagnostic: {}",
        normal_attempts[0].diagnostic_json
    );
    assert_eq!(normal_attempts[1].outcome, MiningOutcome::HashDup);

    // B. Legacy 5d run on 1d arena with QualityFailed reserve (`min_margin_bps = 1e9`).
    let cfg_qf = base_config(5, 1_000_000_000.0, 0.8, false, false);
    let mut miner_qf = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        MineConfig::parse_toml(&cfg_qf).unwrap(),
        cfg_qf,
        stop.clone(),
    )
    .with_mining_arena_id(arena_1d)
    .with_preserve_legacy_ic_horizon(true);
    let provider_qf = MockProvider::new([json!({"candidates": [candidate(&expr("close"))]})]);
    let run_qf = miner_qf.run(&provider_qf, None, None).unwrap();
    let qf_attempts = store.list_mining_attempts(run_qf.run_id).unwrap();
    assert_eq!(qf_attempts[0].outcome, MiningOutcome::QualityFailed);
    assert!(
        qf_attempts[0].factor_id.is_some(),
        "signal-passing quality-failed candidate must persist as reserve"
    );

    // C. Legacy 5d run on 1d arena with TooCorrelated reserve (`allow_replace = false`, low corr cap).
    let cfg_corr = base_config(5, -1_000_000.0, 0.05, false, false);
    let mut miner_corr = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        MineConfig::parse_toml(&cfg_corr).unwrap(),
        cfg_corr,
        stop.clone(),
    )
    .with_mining_arena_id(arena_1d)
    .with_preserve_legacy_ic_horizon(true);
    let provider_corr = MockProvider::new([json!({
        "candidates": [
            candidate(&expr("volume")),
            candidate(&expr("ts_mean(volume, 4)")),
        ]
    })]);
    let run_corr = miner_corr.run(&provider_corr, None, None).unwrap();
    let corr_attempts = store.list_mining_attempts(run_corr.run_id).unwrap();
    assert_eq!(corr_attempts[0].outcome, MiningOutcome::Accepted);
    assert_eq!(corr_attempts[1].outcome, MiningOutcome::TooCorrelated);

    // D. Legacy 5d run on 1d arena with correlated replacement (`allow_replace = true`).
    let cfg_replace = base_config(5, -1_000_000.0, 0.05, true, false);
    let mut miner_replace = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        MineConfig::parse_toml(&cfg_replace).unwrap(),
        cfg_replace,
        stop,
    )
    .with_mining_arena_id(arena_1d)
    .with_preserve_legacy_ic_horizon(true);
    let provider_replace = MockProvider::new([json!({
        "candidates": [
            candidate(&expr("ts_mean(volume, 2)")),
        ]
    })]);
    let run_replace = miner_replace.run(&provider_replace, None, None).unwrap();
    let replace_attempts = store.list_mining_attempts(run_replace.run_id).unwrap();
    assert_eq!(replace_attempts[0].outcome, MiningOutcome::Accepted);
}

#[test]
fn legacy_5d_archive_only_conflict_does_not_evict_or_report_replaced() {
    let tmp = Temp::new("no-false-replaced");
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_id = create_arena(&store, "arena_1d_no_replace", "2024-02-29", 1);
    let stop = Arc::new(AtomicBool::new(false));

    // 1. Primary 1d run accepts `ts_mean(volume, 2)` (F1, higher fitness than `volume`).
    let cfg_1d_raw = base_config(1, -1_000_000.0, 0.8, false, false);
    let mut miner_1d = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        MineConfig::parse_toml(&cfg_1d_raw).unwrap(),
        cfg_1d_raw,
        stop.clone(),
    )
    .with_mining_arena_id(arena_id);
    let p1 = MockProvider::new([json!({"candidates": [candidate(&expr("ts_mean(volume, 2)"))]})]);
    miner_1d.run(&p1, None, None).unwrap();
    let f1_id = store.get_factor_in_arena(arena_id, "1").unwrap().id;

    // 2. Legacy 5d run accepts `volume` (F2) on the 5d horizon (highly correlated with F1).
    let cfg_5d_seed = base_config(5, -1_000_000.0, 0.8, false, false);
    let mut miner_5d_seed = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        MineConfig::parse_toml(&cfg_5d_seed).unwrap(),
        cfg_5d_seed,
        stop.clone(),
    )
    .with_mining_arena_id(arena_id)
    .with_preserve_legacy_ic_horizon(true);
    let p2 = MockProvider::new([json!({"candidates": [candidate(&expr("volume"))]})]);
    let seed_run = miner_5d_seed.run(&p2, None, None).unwrap();
    let f2_id = store.list_mining_attempts(seed_run.run_id).unwrap()[0]
        .factor_id
        .unwrap();
    assert_ne!(f1_id, f2_id);
    assert_eq!(
        store
            .get_factor_in_arena(arena_id, &f2_id.to_string())
            .unwrap()
            .status,
        FactorStatus::Accepted
    );

    // 3. Resumed legacy 5d run with `allow_replace = true` proposes `ts_mean(volume, 2)` (F1),
    //    which triggers a replacement conflict against F2 while F1 is protected at 1d
    //    (`can_update_member == false`). Neither member may be evicted, and `detail.replaced` MUST be null!
    let cfg_5d_rep = base_config(5, -1_000_000.0, 0.05, true, false);
    let mut miner_5d_rep = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        MineConfig::parse_toml(&cfg_5d_rep).unwrap(),
        cfg_5d_rep,
        stop,
    )
    .with_mining_arena_id(arena_id)
    .with_preserve_legacy_ic_horizon(true);
    let p3 = MockProvider::new([json!({"candidates": [candidate(&expr("ts_mean(volume, 2)"))]})]);
    let rep_run = miner_5d_rep.run(&p3, None, None).unwrap();
    assert_eq!(rep_run.status, MiningRunStatus::Completed);
    let attempts = store.list_mining_attempts(rep_run.run_id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].outcome, MiningOutcome::Accepted);
    let diag: Value = serde_json::from_str(&attempts[0].diagnostic_json).unwrap();
    assert_eq!(
        diag["detail"]["replaced"],
        Value::Null,
        "archive-only branch must NOT report replaced when F2 was not evicted: {diag}"
    );
    assert_eq!(
        store
            .get_factor_in_arena(arena_id, &f1_id.to_string())
            .unwrap()
            .status,
        FactorStatus::Accepted
    );
    assert_eq!(
        store
            .get_factor_in_arena(arena_id, &f2_id.to_string())
            .unwrap()
            .status,
        FactorStatus::Accepted,
        "F2 must NOT be evicted by a suppressed archive-only candidate"
    );
}
