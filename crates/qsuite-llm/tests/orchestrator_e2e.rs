use qsuite_core::*;
use qsuite_eval::{EvalContext, FingerprintConfig};
use qsuite_factor_store::*;
use qsuite_llm::*;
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
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "mining-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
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
    let dates = (1..=24)
        .map(|day| format!("2024-01-{day:02}").parse::<TradeDate>().unwrap())
        .collect::<Vec<_>>();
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
                volume: (10000 + 100 * stock + (day * (stock + 2)) % 19) as i64,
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
    responses: RefCell<VecDeque<Value>>,
    prompts: RefCell<Vec<String>>,
}

impl MockProvider {
    fn new(responses: impl IntoIterator<Item = Value>) -> Self {
        Self {
            responses: RefCell::new(responses.into_iter().collect()),
            prompts: RefCell::default(),
        }
    }
}

impl LlmProvider for MockProvider {
    fn complete(&self, _: &str, user: &str) -> Result<CompletionResponse, LlmError> {
        self.prompts.borrow_mut().push(user.into());
        Ok(CompletionResponse {
            content: self
                .responses
                .borrow_mut()
                .pop_front()
                .expect("unexpected provider call")
                .to_string(),
            usage: TokenUsage {
                prompt_tokens: 12,
                cached_tokens: 0,
                prompt_cache_miss_tokens: None,
                completion_tokens: 3,
            },
        })
    }
}

const CONFIG: &str = r#"
[llm]
model = "mock"
endpoint = "http://localhost"
feedback_window_rounds = 1
max_repairs = 1

[eval]
start_date = "2024-01-05"
universe = "all-stock"
neutralize = "none"
truncation = 0.25

[gate0_complexity]
max_ast_depth = 4

[gate1_quality]
auto_flip_sign = false
min_ic_periods = 3
min_rank_ic_mean = 0.1
min_rank_ic_ann_ir = -100.0
min_rank_ic_t_stat = -100.0
min_monotonicity_corr = -1.0
min_ir = -100.0
min_fitness = -100.0
min_margin_bps = -1000000.0
min_positive_year_ratio = 0.0
max_single_year_pnl_share = 1.0

[gate2_dedup]
max_abs_rank_corr = 0.8

[budget]
max_rounds = 2
"#;

fn expr(output: &str) -> String {
    format!("[steps]\noutput = '{output}'")
}

fn candidate(expr_toml: &str, parent_refs: &[&str]) -> Value {
    json!({"hypothesis": "offline hypothesis", "expr_toml": expr_toml, "parent_refs": parent_refs})
}

#[test]
fn mining_gates_audit_and_resume() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorStore::new(tmp.0.join("factors.db"));
    let config = MineConfig::parse_toml(CONFIG).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let miner = MineOrchestrator::new(&data, &store, config.clone(), CONFIG.into(), stop.clone());
    assert!(miner.build_dry_run_prompt().unwrap().user.contains("[]"));
    assert!(!store.path().exists());

    let signal = expr("to_raw_number(volume)");
    let provider = MockProvider::new([
        json!({"candidates": [
            candidate("[", &[]),
            candidate(&expr("abs(abs(abs(abs(abs(to_raw_number(volume))))))"), &[]),
            candidate(&signal, &[]),
            candidate(&expr("-to_raw_number(volume)"), &[]),
            candidate(&expr("ts_mean(to_raw_number(volume), 2)"), &[]),
            candidate("[invalid", &[]),
        ]}),
        json!({"expr_toml": signal}),
        json!({"expr_toml": "["}),
    ]);
    let stopped = miner
        .run(
            &provider,
            None,
            Some(&mut |round| {
                assert_eq!(round.round_no, 1);
                assert_eq!(
                    (round.generated, round.accepted),
                    (6, 1),
                    "{:?}",
                    store.list_mining_attempts(1).unwrap()
                );
                assert_eq!(
                    (round.gate1_failed, round.gate2_dup, round.hash_dup),
                    (1, 1, 1)
                );
                assert_eq!(round.rejected_syntax, 2);
                assert_eq!(round.usage.total(), 45);
                assert_eq!(store.get_mining_run(1).unwrap().rounds_completed, 1);
                stop.store(true, Ordering::Relaxed);
            }),
        )
        .unwrap();
    assert_eq!(stopped.status, MiningRunStatus::Stopped);
    assert_eq!(stopped.stop_reason, "stop_requested");
    assert_eq!(stopped.total_accepted, 1);
    let attempts = store.list_mining_attempts(stopped.run_id).unwrap();
    assert_eq!(
        attempts.iter().map(|a| a.outcome).collect::<Vec<_>>(),
        [
            MiningOutcome::Accepted,
            MiningOutcome::ComplexityExceeded,
            MiningOutcome::HashDup,
            MiningOutcome::Gate1Failed,
            MiningOutcome::Gate2Dup,
            MiningOutcome::ParseError,
        ]
    );
    assert_eq!(attempts[0].repair_count, 1);
    assert_eq!(attempts[0].raw_expr_toml, "[");
    assert_eq!(attempts[2].factor_id, attempts[0].factor_id);
    let accepted = attempts[0].factor_id.unwrap();
    for attempt in &attempts[3..5] {
        let detail = store
            .get_factor_detail(&attempt.factor_id.unwrap().to_string())
            .unwrap();
        assert_eq!(detail.factor.status, FactorStatus::Rejected);
        assert_eq!(detail.evals.len(), 1);
    }
    let eval = config.eval.to_eval_config().unwrap();
    let ctx = EvalContext::load(&data, &eval, 0).unwrap();
    let fp_hash = ctx.fingerprint_config_hash(&eval, &FingerprintConfig::default());
    assert_eq!(
        store.list_accepted_fingerprints(&fp_hash).unwrap()[0].0,
        accepted
    );

    stop.store(false, Ordering::Relaxed);
    let resumed_provider = MockProvider::new([json!({"candidates": [
        candidate(&signal, &["F001"]),
        candidate(&expr("to_raw_number(volume) + 1"), &["F001", "unknown"]),
    ]})]);
    let resumed = miner
        .run(&resumed_provider, Some(stopped.run_id), None)
        .unwrap();
    assert_eq!(resumed.run_id, stopped.run_id);
    assert_eq!(resumed.status, MiningRunStatus::Completed);
    assert_eq!(resumed.stop_reason, "max_rounds");
    assert_eq!(
        (
            resumed.rounds_completed,
            resumed.total_generated,
            resumed.total_accepted
        ),
        (2, 8, 1)
    );
    assert_eq!(resumed.usage.total(), 60);
    let prompts = resumed_provider.prompts.borrow();
    assert!(prompts[0].contains("F001"));
    assert!(prompts[0].contains("correlated_duplicate"));
    let attempts = store.list_mining_attempts(resumed.run_id).unwrap();
    assert_eq!(attempts[6].outcome, MiningOutcome::HashDup);
    assert_eq!(attempts[7].outcome, MiningOutcome::Gate2Dup);
    let derived = store
        .get_factor(&attempts[7].factor_id.unwrap().to_string())
        .unwrap();
    assert_eq!(derived.parent_ids, [accepted]);
    assert_eq!(derived.source, FactorSource::Llm);
    assert_eq!(
        store.get_mining_run(resumed.run_id).unwrap().status,
        MiningRunStatus::Completed
    );

    let mut changed = config;
    changed.budget.max_rounds += 1;
    let other = MineOrchestrator::new(&data, &store, changed, CONFIG.into(), stop);
    assert!(matches!(
        other.run(&MockProvider::new([]), Some(resumed.run_id), None),
        Err(LlmError::Config(_))
    ));
}

#[test]
fn sign_flip_and_replacement_update_the_active_library() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorStore::new(tmp.0.join("factors.db"));
    let raw = CONFIG
        .replace("auto_flip_sign = false", "auto_flip_sign = true")
        .replace(
            "[gate2_dedup]",
            "[gate2_dedup]\nallow_replace = true\nreplace_min_fitness_gain = 0.0",
        );
    let config = MineConfig::parse_toml(&raw).unwrap();
    let miner = MineOrchestrator::new(
        &data,
        &store,
        config.clone(),
        raw,
        Arc::new(AtomicBool::new(false)),
    );
    let provider = MockProvider::new([
        json!({"candidates": [candidate(&expr("-to_raw_number(volume)"), &[])]}),
        json!({"candidates": [candidate(&expr("to_raw_number(volume) * 2"), &["F001"])]}),
    ]);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.total_accepted, 2);
    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    let old = store
        .get_factor(&attempts[0].factor_id.unwrap().to_string())
        .unwrap();
    let new = store
        .get_factor(&attempts[1].factor_id.unwrap().to_string())
        .unwrap();
    assert_eq!(attempts[0].outcome, MiningOutcome::Accepted);
    assert_eq!(attempts[1].outcome, MiningOutcome::Accepted);
    assert_ne!(old.expr_toml, attempts[0].raw_expr_toml);
    assert_eq!(old.status, FactorStatus::Rejected);
    assert_eq!(new.status, FactorStatus::Accepted);
    assert_eq!(new.parent_ids, [old.id]);
    let eval = config.eval.to_eval_config().unwrap();
    let ctx = EvalContext::load(&data, &eval, 0).unwrap();
    let hash = ctx.fingerprint_config_hash(&eval, &FingerprintConfig::default());
    let fingerprints = store.list_accepted_fingerprints(&hash).unwrap();
    assert_eq!(
        fingerprints.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [new.id]
    );
}
