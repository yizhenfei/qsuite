#[path = "orchestrator_e2e/style_probe.rs"]
mod style_probe;

use qsuite_core::*;
use qsuite_eval::{DedupPanelCache, EvalContext, FingerprintConfig};
use qsuite_factor::{FactorSpec, check_factor};
use qsuite_factor_service::*;
use qsuite_mining::*;
use qsuite_storage::sqlite::{SqliteConfig, SqlitePool};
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

fn pooled_store(path: PathBuf) -> FactorService {
    let pool = SqlitePool::open_with_init(path, &SqliteConfig::default(), 4, migrate_factor_schema)
        .unwrap();
    FactorService::from_pool(pool)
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
    responses: RefCell<VecDeque<String>>,
    prompts: RefCell<Vec<Vec<ChatMessage>>>,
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
            prompts: RefCell::default(),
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
        messages: &[ChatMessage],
    ) -> Result<CompletionResponse, qsuite_llm_client::LlmError> {
        self.prompts.borrow_mut().push(messages.to_vec());
        Ok(CompletionResponse {
            content: self
                .responses
                .borrow_mut()
                .pop_front()
                .expect("unexpected provider call"),
            reasoning_content: Some(" mock reasoning\n".into()),
            usage: TokenUsage {
                prompt_tokens: 12,
                cached_tokens: 4,
                prompt_cache_miss_tokens: None,
                completion_tokens: 3,
                reported_cost: None,
            },
        })
    }
}

const CONFIG: &str = r#"
[llm]
model = "mock"
endpoint = "http://localhost"
feedback_window_rounds = 1

[eval]
start_date = "2024-01-05"
universe = "all-stock"
neutralize = "none"
truncation = 0.25

[complexity_gate]
max_ast_depth = 4

[quality_gate]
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

[dedup_gate]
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
fn mining_gates_audit_and_resume_keep_one_conversation() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let config = MineConfig::parse_toml(CONFIG).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        config.clone(),
        CONFIG.into(),
        stop.clone(),
    )
    .with_mining_arena_id(1);
    let (system, _) = miner.build_dry_run_prompt().unwrap();
    assert!(store.list_accepted_expressions().unwrap().is_empty());

    let checked_manual = qsuite_factor::compile_expr(
        qsuite_core::MarketDomain::CnA,
        &expr("to_raw_number(amount)"),
    )
    .unwrap();
    let created_manual = store
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("volume_signal"),
            description: None,
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &checked_manual,
                parents: &[],
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let manual_id = match created_manual {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    let default_study_id = store.resolve_study(None).unwrap().id;
    store
        .attach_factor_to_study(
            default_study_id,
            manual_id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap();
    let signal = expr("to_raw_number(volume)");
    let mut named = candidate(&signal, &[]);
    named["name"] = json!("volume_signal");
    let mut rejected = candidate(&expr("-to_raw_number(volume)"), &[]);
    rejected["name"] = json!("rejected_signal");
    let bad_type = expr("ts_delay(close, open)");
    let first_reply = json!({"candidates": [
        candidate("[", &[]),
        candidate(&expr("abs(abs(abs(abs(abs(to_raw_number(volume))))))"), &[]),
        named,
        candidate(&signal, &[]),
        rejected,
        candidate(&expr("ts_mean(to_raw_number(volume), 2)"), &[]),
        candidate(&bad_type, &[]),
    ]});
    let provider = MockProvider::new([first_reply.clone()]);
    let stopped = miner
        .run(
            &provider,
            None,
            Some(&mut |round| {
                assert_eq!(round.round_no, 1);
                assert_eq!(
                    (round.generated, round.accepted),
                    (7, 1),
                    "{:?}",
                    store.list_mining_attempts(1).unwrap()
                );
                assert_eq!(
                    (round.quality_failed, round.too_correlated, round.hash_dup),
                    (1, 1, 1)
                );
                assert_eq!(round.rejected_syntax, 3);
                assert_eq!(round.usage.total(), 15);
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
            MiningOutcome::ParseError,
            MiningOutcome::ComplexityExceeded,
            MiningOutcome::Accepted,
            MiningOutcome::HashDup,
            MiningOutcome::QualityFailed,
            MiningOutcome::TooCorrelated,
            MiningOutcome::TypeError,
        ]
    );
    assert!(attempts.iter().all(|attempt| attempt.repair_count == 0));
    assert_eq!(attempts[0].raw_expr_toml, "[");
    assert_eq!(attempts[3].factor_id, attempts[2].factor_id);
    let accepted = attempts[2].factor_id.unwrap();
    let named = store.get_factor_in_arena(1, "volume_signal_2").unwrap();
    assert_eq!(named.id, accepted);
    assert_eq!(named.status, FactorStatus::Accepted);
    assert_eq!(named.description.as_deref(), Some("offline hypothesis"));
    assert!(attempts[0].canonical_hash.is_none());
    assert!(attempts[6].canonical_hash.is_none());
    assert!(attempts[1..6].iter().all(|a| a.canonical_hash.is_some()));
    assert_eq!(attempts[4].canonical_hash, named.canonical_hash);
    for attempt in &attempts[4..6] {
        assert_eq!(attempt.factor_id, None);
    }
    let eval = config.eval.to_eval_config().unwrap();
    let mut engine = qsuite_data_engine::DataEngine::new(data.clone());
    let ctx = EvalContext::load(&mut engine, &eval, 0).unwrap();
    let fp_cfg = FingerprintConfig::default();
    let fp_hash = ctx.fingerprint_config_hash(&eval, &fp_cfg);
    let dims = ctx.fingerprint_dimensions(&fp_cfg);
    let target_ids = store.accepted_factor_ids_in_arena(1).unwrap();
    let mut accepted_ids = Vec::new();
    store
        .visit_accepted_fingerprints_in_arena(1, &fp_hash, dims, &target_ids, |fid, _| {
            accepted_ids.push(fid);
        })
        .unwrap();
    assert_eq!(accepted_ids[0], accepted);

    stop.store(false, Ordering::Relaxed);
    let fresh_provider =
        MockProvider::new([json!({"candidates": [candidate("[unrelated_run", &[])]})]);
    let fresh = miner
        .run(
            &fresh_provider,
            None,
            Some(&mut |_| stop.store(true, Ordering::Relaxed)),
        )
        .unwrap();
    assert_ne!(fresh.run_id, stopped.run_id);
    let fresh_calls = fresh_provider.prompts.borrow();
    assert_eq!(fresh_calls[0].len(), 2);
    assert!(fresh_calls[0][1].content.contains(r#""accepted_count": 1"#));
    assert!(
        !fresh_calls[0][1]
            .content
            .contains("Round 1 evaluation results")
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
        (2, 9, 1)
    );
    assert_eq!(resumed.usage.total(), 30);
    let first_calls = provider.prompts.borrow();
    assert_eq!(first_calls.len(), 1);
    assert_eq!(first_calls[0].len(), 2);
    assert_eq!(first_calls[0][0], ChatMessage::system(system));
    assert_eq!(first_calls[0][1].role, "user");
    assert!(first_calls[0][1].content.contains(r#""accepted_count": 0"#));

    let resumed_calls = resumed_provider.prompts.borrow();
    let messages = &resumed_calls[0];
    assert_eq!(messages.len(), 4);
    assert_eq!(messages[..2], first_calls[0]);
    assert_eq!(messages[2], ChatMessage::assistant(first_reply.to_string()));
    assert_eq!(messages[3].role, "user");
    let persisted = store.list_mining_messages(resumed.run_id).unwrap();
    assert_eq!(
        persisted
            .iter()
            .map(|message| (message.seq, message.round_no, message.role))
            .collect::<Vec<_>>(),
        [
            (1, 0, MiningMessageRole::System),
            (2, 0, MiningMessageRole::User),
            (3, 1, MiningMessageRole::Assistant),
            (4, 1, MiningMessageRole::User),
            (5, 2, MiningMessageRole::Assistant),
            (6, 2, MiningMessageRole::User),
        ]
    );
    for (record, sent) in persisted.iter().zip(messages) {
        assert_eq!(record.content, sent.content);
    }
    assert_eq!(persisted[2].llm_ms, Some(stopped.timing.llm_ms));
    assert_eq!(persisted[4].llm_ms, Some(resumed.timing.llm_ms));
    assert!(
        persisted[5]
            .content
            .starts_with("Round 2 evaluation results:")
    );
    for message in &persisted {
        assert_eq!(message.parse_error, None);
        let assistant = message.role == MiningMessageRole::Assistant;
        assert_eq!(
            message.reasoning_content.as_deref(),
            assistant.then_some(" mock reasoning\n")
        );
        assert_eq!(message.prompt_tokens, assistant.then_some(12));
        assert_eq!(message.cached_tokens, assistant.then_some(4));
        assert_eq!(message.completion_tokens, assistant.then_some(3));
        assert_eq!(message.llm_ms.is_some(), assistant);
    }
    let feedback = feedback_from(&messages[3].content, 1);
    let syntax_error = FactorSpec::parse_toml("[").unwrap_err().to_string();
    let type_error = check_factor(&FactorSpec::parse_toml(&bad_type).unwrap())
        .unwrap_err()
        .to_string();
    assert_eq!(
        feedback[0],
        json!({"candidate_index": 0, "outcome": {
            "kind": "syntax_or_type_error", "details": {"error": syntax_error},
        }})
    );
    assert_eq!(feedback[1]["outcome"]["kind"], "too_complex");
    assert_eq!(
        feedback[2],
        json!({"candidate_index": 2, "name": "volume_signal", "outcome": {"kind": "accepted"}})
    );
    assert_eq!(
        feedback[3],
        json!({"candidate_index": 3, "outcome": {
            "kind": "exact_duplicate", "details": {"previous_status": "accepted"},
        }})
    );
    assert_eq!(feedback[4]["outcome"]["kind"], "quality_failed");
    assert_eq!(
        feedback[5],
        json!({"candidate_index": 5, "outcome": {
            "kind": "too_correlated", "details": {"conflict_expr_preview": signal, "correlation": "very_high"},
        }})
    );
    assert_eq!(
        feedback[6],
        json!({"candidate_index": 6, "outcome": {
            "kind": "syntax_or_type_error", "details": {"error": type_error},
        }})
    );
    assert_eq!(feedback.len(), 7);
    assert!(!messages[2].content.contains("unrelated_run"));

    let attempts = store.list_mining_attempts(resumed.run_id).unwrap();
    assert_eq!(attempts[7].outcome, MiningOutcome::HashDup);
    assert_eq!(attempts[8].outcome, MiningOutcome::TooCorrelated);
    assert_eq!(attempts[8].factor_id, None);
    assert!(attempts[8].canonical_hash.is_some());
    assert_eq!(named.source, FactorSource::Llm);
    assert_eq!(
        named.source_model.as_deref(),
        Some(config.llm.model.as_str())
    );
    assert_eq!(
        store
            .list_global_factors_page(&ListFactorsQuery::default())
            .unwrap()
            .total,
        2
    );
    assert_eq!(
        store.get_mining_run(resumed.run_id).unwrap().status,
        MiningRunStatus::Completed
    );

    let mut changed = config;
    changed.budget.max_rounds += 1;
    let mut other = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        changed,
        CONFIG.into(),
        stop,
    )
    .with_mining_arena_id(1);
    assert!(matches!(
        other.run(&MockProvider::new([]), Some(resumed.run_id), None),
        Err(LlmError::Config(_))
    ));
}

fn feedback_from(prompt: &str, round: usize) -> Vec<Value> {
    let feedback = prompt
        .strip_prefix(&format!("Round {round} evaluation results:\n"))
        .unwrap();
    let (results, next) = feedback.split_once("\n\n").unwrap();
    assert_eq!(
        next,
        format!(
            "Use the Round {round} results above to guide your next batch: refine only the few promising near-misses or fixable errors, drop saturated or weak directions, and propose 8 diverse, novel candidate factors orthogonal to the library and to each other."
        )
    );
    serde_json::from_str(results).unwrap()
}

#[test]
fn malformed_completion_logs_and_continues_until_consecutive_limit() {
    let tmp = Temp::new();
    let data = DataStore::new(tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let config = CONFIG.to_owned();
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        MineConfig::parse_toml(&config).unwrap(),
        config,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let raw_reply = "  malformed response\n";
    let empty = json!({"candidates": []});
    let provider = MockProvider {
        responses: RefCell::new(VecDeque::from([raw_reply.into(), empty.to_string()])),
        prompts: RefCell::default(),
    };
    let mut reported_rounds = Vec::new();
    let summary = miner
        .run_with_hooks(
            &provider,
            None,
            None,
            Some(&mut |round| reported_rounds.push((round.round_no, round.generated))),
        )
        .unwrap();
    assert_eq!(summary.status, MiningRunStatus::Completed);
    assert_eq!(summary.rounds_completed, 2);
    assert_eq!(summary.total_generated, 0);
    assert_eq!(reported_rounds, [(1, 0), (2, 0)]);
    assert_eq!(provider.prompts.borrow()[0], provider.prompts.borrow()[1]);
    let recorded = store.list_mining_messages(summary.run_id).unwrap();
    assert_eq!(recorded.len(), 5);
    let failed = &recorded[2];
    assert_eq!(
        (failed.seq, failed.round_no, failed.role),
        (3, 1, MiningMessageRole::Assistant)
    );
    assert_eq!(failed.content, raw_reply);
    assert_eq!(
        failed.reasoning_content.as_deref(),
        Some(" mock reasoning\n")
    );
    assert!(failed.parse_error.is_some());
    assert_eq!(failed.prompt_tokens, Some(12));
    assert_eq!(failed.cached_tokens, Some(4));
    assert_eq!(failed.completion_tokens, Some(3));
    assert!(failed.llm_ms.is_some());

    // Three consecutive parse errors still fail the run and allow resume cleanly.
    let config3 = CONFIG.replace("max_rounds = 2", "max_rounds = 4");
    let mut miner3 = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        MineConfig::parse_toml(&config3).unwrap(),
        config3,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let bad_provider = MockProvider {
        responses: RefCell::new(VecDeque::from([
            raw_reply.into(),
            raw_reply.into(),
            raw_reply.into(),
        ])),
        prompts: RefCell::default(),
    };
    let mut run_id = 0;
    let error = miner3
        .run_with_hooks(&bad_provider, None, Some(&mut |id| run_id = id), None)
        .unwrap_err();
    assert!(matches!(error, LlmError::Parse(_)));
    let run = store.get_mining_run(run_id).unwrap();
    assert_eq!(run.status, MiningRunStatus::Failed);
    assert_eq!(run.rounds_completed, 3);

    // Without explicit reset, resuming a failed 3-parse-error run stops immediately with 0 new requests.
    let blocked = MockProvider::new([empty.clone()]);
    assert!(matches!(
        miner3.run(&blocked, Some(run_id), None),
        Err(LlmError::Parse(_))
    ));
    assert_eq!(blocked.prompts.borrow().len(), 0);

    let retry = MockProvider::new([empty.clone(), empty]);
    let mut miner3_retry = miner3.with_reset_parse_errors(true);
    let resumed = miner3_retry.run(&retry, Some(run_id), None).unwrap();
    assert_eq!(resumed.status, MiningRunStatus::Completed);
    assert_eq!(resumed.rounds_completed, 4);
    assert_eq!(retry.prompts.borrow().len(), 1);
    assert_eq!(retry.prompts.borrow()[0], bad_provider.prompts.borrow()[0]);
}

#[test]
fn sign_flip_and_replacement_update_the_active_library() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let raw = CONFIG
        .replace("auto_flip_sign = false", "auto_flip_sign = true")
        .replace(
            "[dedup_gate]",
            "[dedup_gate]\nallow_replace = true\nreplace_min_fitness_gain = 0.0",
        );
    let config = MineConfig::parse_toml(&raw).unwrap();
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        config.clone(),
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let first = json!({"candidates": [candidate(&expr("-to_raw_number(volume)"), &[])]});
    let provider = MockProvider::new([
        first.clone(),
        json!({"candidates": [candidate(&expr("to_raw_number(volume) * 2"), &["F001"])]}),
    ]);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.total_accepted, 2);
    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    let old = store
        .get_factor_in_arena(1, &attempts[0].factor_id.unwrap().to_string())
        .unwrap();
    let new = store
        .get_factor_in_arena(1, &attempts[1].factor_id.unwrap().to_string())
        .unwrap();
    assert_eq!(attempts[0].outcome, MiningOutcome::Accepted);
    assert_eq!(attempts[1].outcome, MiningOutcome::Accepted);
    assert_ne!(
        old.expr_toml.as_deref(),
        Some(attempts[0].raw_expr_toml.as_str())
    );
    assert_eq!(old.status, FactorStatus::Rejected);
    assert_eq!(new.status, FactorStatus::Accepted);
    assert!(new.parent_ids.is_empty());
    assert_eq!(old.name, None);
    assert_eq!(new.name, None);
    let calls = provider.prompts.borrow();
    assert_eq!(calls[0].len(), 2);
    assert_eq!(calls[1].len(), 4);
    assert_eq!(calls[1][..2], calls[0]);
    assert_eq!(calls[1][2], ChatMessage::assistant(first.to_string()));
    assert_eq!(
        feedback_from(&calls[1][3].content, 1),
        [json!({"candidate_index": 0, "outcome": {"kind": "accepted"}}),]
    );
    let eval = config.eval.to_eval_config().unwrap();
    let mut engine = qsuite_data_engine::DataEngine::new(data.clone());
    let ctx = EvalContext::load(&mut engine, &eval, 0).unwrap();
    let fp_cfg = FingerprintConfig::default();
    let hash = ctx.fingerprint_config_hash(&eval, &fp_cfg);
    let dims = ctx.fingerprint_dimensions(&fp_cfg);
    let target_ids = store.accepted_factor_ids_in_arena(1).unwrap();
    let mut accepted_ids = Vec::new();
    store
        .visit_accepted_fingerprints_in_arena(1, &hash, dims, &target_ids, |fid, _| {
            accepted_ids.push(fid);
        })
        .unwrap();
    assert_eq!(accepted_ids, [new.id]);
}

#[test]
fn missing_or_invalid_name_keeps_an_accepted_factor_unnamed() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    for (index, proposed) in [None, Some("Invalid Name")].into_iter().enumerate() {
        let store =
            FactorService::open_pool_default(tmp.0.join(format!("factors_{index}.db"))).unwrap();
        seed_study(&store, "default");
        let mut config = MineConfig::parse_toml(CONFIG).unwrap();
        config.budget.max_rounds = 1;
        let mut miner = MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data.clone()),
            &store,
            config,
            CONFIG.into(),
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(1);
        let mut item = candidate(&expr("to_raw_number(volume)"), &[]);
        if let Some(name) = proposed {
            item["name"] = json!(name);
        }
        item["hypothesis"] = json!("   ");
        let provider = MockProvider::new([json!({"candidates": [item]})]);
        let run = miner.run(&provider, None, None).unwrap();
        assert_eq!(run.total_accepted, 1);
        let attempts = store.list_mining_attempts(run.run_id).unwrap();
        let accepted = store
            .get_factor_in_arena(1, &attempts[0].factor_id.unwrap().to_string())
            .unwrap();
        assert_eq!(accepted.status, FactorStatus::Accepted);
        assert_eq!(accepted.name, None);
        assert_eq!(accepted.description, None);
    }
}

#[test]
fn resume_replays_only_configured_feedback_window() {
    let tmp = Temp::new();
    let data = DataStore::new(tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let raw = CONFIG.replace("max_rounds = 2", "max_rounds = 3");
    let config = MineConfig::parse_toml(&raw).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        config,
        raw,
        stop.clone(),
    )
    .with_mining_arena_id(1);
    let first = json!({"candidates": [candidate("[first", &[])]});
    let second = json!({"candidates": [candidate("[second", &[])]});
    let provider = MockProvider::new([first, second.clone()]);
    let stopped = miner
        .run(
            &provider,
            None,
            Some(&mut |round| {
                if round.round_no == 2 {
                    stop.store(true, Ordering::Relaxed);
                }
            }),
        )
        .unwrap();
    assert_eq!(stopped.rounds_completed, 2);
    stop.store(false, Ordering::Relaxed);

    let resumed_provider = MockProvider::new([json!({"candidates": []})]);
    let resumed = miner
        .run(&resumed_provider, Some(stopped.run_id), None)
        .unwrap();
    assert_eq!(resumed.rounds_completed, 3);
    let before = provider.prompts.borrow();
    let after = resumed_provider.prompts.borrow();
    // feedback_window_rounds = 1 => system + opening + round 2 (assistant + user) = 4 messages.
    assert_eq!(after[0].len(), 4);
    assert_eq!(after[0][..2], before[1][..2]);
    assert_eq!(after[0][2], ChatMessage::assistant(second.to_string()));
    let feedback = feedback_from(&after[0][3].content, 2);
    assert_eq!(feedback[0]["outcome"]["kind"], "syntax_or_type_error");
}

#[test]
fn dedup_gate_syncs_factors_accepted_externally_mid_run() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let config = MineConfig::parse_toml(CONFIG).unwrap();
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        config.clone(),
        CONFIG.into(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let round1 = json!({"candidates": [candidate(&expr("to_raw_number(amount)"), &[])]});
    let round2 = json!({"candidates": [candidate(&expr("to_raw_number(volume) * 2.0"), &[])]});
    let provider = MockProvider::new([round1, round2]);
    let mut peer_config = config;
    peer_config.budget.max_rounds = 1;
    let run = miner
        .run(
            &provider,
            None,
            Some(&mut |round| {
                if round.round_no == 1 {
                    let mut peer = MineOrchestrator::with_local_engine(
                        qsuite_data_engine::DataEngine::new(data.clone()),
                        &store,
                        peer_config.clone(),
                        CONFIG.into(),
                        Arc::new(AtomicBool::new(false)),
                    )
                    .with_mining_arena_id(1);
                    let peer_provider = MockProvider::new([json!({
                        "candidates": [candidate(&expr("to_raw_number(volume)"), &[])]
                    })]);
                    let peer_run = peer.run(&peer_provider, None, None).unwrap();
                    assert_eq!(peer_run.total_accepted, 1);
                }
            }),
        )
        .unwrap();
    let attempts = store.list_mining_attempts(run.run_id).unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[1].outcome, MiningOutcome::TooCorrelated);
}

#[test]
fn mining_runs_until_max_rounds_without_patience_early_stop() {
    let tmp = Temp::new();
    let data = DataStore::new(tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let legacy_raw = format!(
        "{}\npatience_rounds = 1\n",
        CONFIG.replace("max_rounds = 2", "max_rounds = 3")
    );
    let legacy_err = MineConfig::parse_toml(&legacy_raw).unwrap_err();
    assert!(legacy_err.to_string().contains("patience_rounds"));
    let raw = CONFIG.replace("max_rounds = 2", "max_rounds = 3");
    let config = MineConfig::parse_toml(&raw).unwrap();
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        config,
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let provider = MockProvider::new([
        json!({"candidates": []}),
        json!({"candidates": []}),
        json!({"candidates": []}),
    ]);
    let run = miner.run(&provider, None, None).unwrap();
    assert_eq!(run.rounds_completed, 3);
    assert_eq!(run.stop_reason, "max_rounds");
}

#[test]
fn miners_share_panels_only_within_the_same_eval_scope() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let cache = DedupPanelCache::default();
    let mine = |decay: usize, expressions: &[&str]| {
        let raw = CONFIG
            .replace("max_rounds = 2", "max_rounds = 1")
            .replace("[eval]", &format!("[eval]\ndecay = {decay}"));
        let mut miner = MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data.clone()),
            &store,
            MineConfig::parse_toml(&raw).unwrap(),
            raw,
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(1)
        .with_dedup_panel_cache(&cache);
        let candidates: Vec<_> = expressions
            .iter()
            .map(|output| candidate(&expr(output), &[]))
            .collect();
        let provider = MockProvider::new([json!({"candidates":candidates})]);
        let mut result = None;
        miner
            .run(
                &provider,
                None,
                Some(&mut |round| {
                    result = Some((
                        round.accepted,
                        round.too_correlated,
                        round.timing.dedup_breakdown.clone().unwrap(),
                    ));
                }),
            )
            .unwrap();
        result.unwrap()
    };
    assert_eq!(mine(0, &["to_raw_number(volume)"]).0, 1);
    assert_eq!(cache.len(), 1);
    let (_, rejected, warm) = mine(
        0,
        &["to_raw_number(volume) * 2", "to_raw_number(volume) * 3"],
    );
    assert_eq!(rejected, 2);
    assert_eq!(warm.panel_cache_hits, 2);
    assert_eq!(warm.panels_recomputed, 0);
    let (_, rejected, cold) = mine(3, &["to_raw_number(volume) * 4"]);
    assert_eq!(rejected, 1);
    assert_eq!(cold.panel_cache_hits, 0);
    assert_eq!(cold.panels_recomputed, 1);
}

#[test]
fn cold_history_prefetch_respects_identity_and_keeps_conflict_id() {
    use qsuite_eval::{DedupRankPanel, EvalConfigExt, RecomputedPanelSource};
    use qsuite_factor::FieldSet;
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let config = CONFIG.replace("max_rounds = 2", "max_rounds = 1");
    let cfg = MineConfig::parse_toml(&config).unwrap();
    let mine = |cache: &DedupPanelCache, output: &str| {
        let mut miner = MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data.clone()),
            &store,
            cfg.clone(),
            config.clone(),
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(1)
        .with_dedup_panel_cache(cache);
        let provider = MockProvider::new([json!({"candidates":[candidate(&expr(output),&[])]})]);
        let mut stats = None;
        let summary = miner
            .run(
                &provider,
                None,
                Some(&mut |r| stats = r.timing.dedup_breakdown.clone()),
            )
            .unwrap();
        let attempt = store
            .list_mining_attempts(summary.run_id)
            .unwrap()
            .remove(0);
        (attempt, stats.unwrap())
    };
    let (seed, _) = mine(&DedupPanelCache::default(), "to_raw_number(volume)");
    assert_eq!(seed.outcome, MiningOutcome::Accepted);
    let id = seed.factor_id.unwrap();
    let record = store
        .get_global_factor_detail(&id.to_string())
        .unwrap()
        .factor;
    let spec = FactorSpec::parse_toml(record.expr_toml.as_deref().unwrap()).unwrap();
    let mut engine = qsuite_data_engine::DataEngine::new(data.clone());
    let eval = cfg.eval.to_eval_config().unwrap();
    let request = eval
        .data_request(0, FieldSet::from_factor(&spec).unwrap())
        .unwrap();
    let view = engine.prepare_shared(&request).unwrap();
    let ctx = EvalContext(&view);
    let scope = ctx.panel_cache_scope(&eval);
    let packed: DedupRankPanel = ctx.extract_dedup_panel(&spec, &eval).unwrap();
    assert!(packed.heap_bytes() * 2 <= packed.raw_bytes());
    for (i, same) in [true, false].into_iter().enumerate() {
        let cache = DedupPanelCache::new(packed.raw_bytes());
        let expression = if same {
            record.expr_toml.as_deref().unwrap()
        } else {
            "stale"
        };
        let source = RecomputedPanelSource::new(engine.manifest_id().unwrap(), &view, expression);
        cache.insert(&scope, id, packed.clone(), Some(source));
        cache.insert(&scope, id + 1000, packed.clone(), None);
        assert!(cache.get(&scope, id).is_none());
        let (result, stat) = mine(&cache, &format!("to_raw_number(volume) * {}", 2 + i));
        assert_eq!(result.outcome, MiningOutcome::TooCorrelated);
        assert_eq!(result.factor_id, None);
        assert!(result.canonical_hash.is_some());
        assert_eq!(stat.history_prefetched, usize::from(same));
        assert_eq!(stat.history_fields_skipped > 0, same);
        assert_eq!(stat.panels_recomputed, usize::from(!same));
        assert!(cache.get(&scope, id).is_some());
    }
}

#[test]
fn disabled_panel_cache_keeps_round_dedup_and_recomputes_history() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let cache = DedupPanelCache::new(0);
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        MineConfig::parse_toml(CONFIG).unwrap(),
        CONFIG.to_owned(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1)
    .with_dedup_panel_cache(&cache);
    let provider = MockProvider::new([
        json!({"candidates":[candidate(&expr("to_raw_number(volume)"),&[]),candidate(&expr("to_raw_number(volume) * 2"),&[])]}),
        json!({"candidates":[candidate(&expr("to_raw_number(volume) * 3"),&[])]}),
    ]);
    let mut rounds = Vec::new();
    miner
        .run(
            &provider,
            None,
            Some(&mut |round| {
                let dedup = round.timing.dedup_breakdown.as_ref().unwrap();
                rounds.push((
                    round.accepted,
                    round.too_correlated,
                    dedup.panels_recomputed,
                ));
                assert_eq!(cache.used_bytes(), 0);
            }),
        )
        .unwrap();
    assert_eq!(rounds, [(1, 1, 0), (0, 1, 1)]);
    assert!(cache.is_empty());
}

#[test]
fn round_telemetry_tracks_signal_reuse_and_preserves_legacy_summary() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let raw = CONFIG.replace("auto_flip_sign = false", "auto_flip_sign = true");
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        MineConfig::parse_toml(&raw).unwrap(),
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let provider = MockProvider::new([
        json!({"candidates": [candidate("[", &[]), candidate(&expr("-to_raw_number(volume)"), &[])]}),
        json!({"candidates": [candidate(&expr("to_raw_number(volume) * 2"), &[])]}),
    ]);
    let mut rounds = Vec::new();
    let summary = miner
        .run(
            &provider,
            None,
            Some(&mut |round| {
                let value = json!(round.timing);
                assert_eq!(
                    serde_json::from_value::<RoundTiming>(value).unwrap(),
                    round.timing
                );
                rounds.push(round.timing.clone());
            }),
        )
        .unwrap();
    let engine = rounds[0].data_engine.as_ref().unwrap();
    assert_eq!(
        (
            engine.prepare_calls,
            engine.grid_rebuilds,
            engine.sim_rebuilds
        ),
        (1, 1, 1) // no empty context probe; first real EvalCandidates prepares once
    );
    assert_eq!(
        engine.fields_loaded,
        ["amount", "circ_cap", "close", "volume"]
    );
    let eval = rounds[0].eval_breakdown.as_ref().unwrap();
    assert_eq!(
        (eval.workers, eval.evaluated_candidates, eval.sign_flips),
        (1, 1, 1)
    );
    assert!(!eval.top_ops.is_empty());
    assert_eq!(eval.slowest_candidates[0].candidate_index, 1);
    let warm = rounds[1].data_engine.as_ref().unwrap();
    assert_eq!((warm.grid_rebuilds, warm.fields_reused), (0, 4));
    let dedup = rounds[1].dedup_breakdown.as_ref().unwrap();
    assert_eq!(
        (dedup.quality_passed, dedup.coarse_hits, dedup.early_exits),
        (1, 1, 1)
    );
    let legacy = json!(summary.timing);
    assert_eq!(legacy.as_object().unwrap().len(), 5);
    assert_eq!(
        serde_json::from_value::<RoundTiming>(legacy).unwrap(),
        summary.timing
    );
    assert_eq!(
        summary.timing.total_ms,
        rounds[0].total_ms + rounds[1].total_ms
    );
}

#[test]
fn window_probe_rescues_and_audits_without_changing_feedback_schema() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let original = "[params]\nwin = 1\n[steps]\noutput = '-ts_ret(close, win)'";
    let shared = Arc::new(qsuite_data_engine::SharedDataEngine::new(data));
    let pool = qsuite_eval::ComputePool::new(2);
    for enabled in [true, false] {
        let store = pooled_store(tmp.0.join(format!("probe-{enabled}.db")));
        seed_study(&store, "default");
        let raw = format!("{CONFIG}\n[window_probe]\nenabled = {enabled}\ngrid = [3, 1, 2, 2]\n")
            .replace("auto_flip_sign = false", "auto_flip_sign = true")
            .replace("min_fitness = -100.0", "min_fitness = 100.0");
        let mut miner = MineOrchestrator::with_local_engine(
            shared.new_session(),
            &store,
            MineConfig::parse_toml(&raw).unwrap(),
            raw,
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(1)
        .with_compute_pool(&pool);
        let provider = MockProvider::new([
            json!({"candidates":[candidate(original,&[])]}),
            json!({"candidates":[]}),
        ]);
        let summary = miner.run(&provider, None, None).unwrap();
        let attempts = store.list_mining_attempts(summary.run_id).unwrap();
        assert_eq!(attempts.len(), 1);
        let attempt = &attempts[0];
        assert_eq!(attempt.raw_expr_toml, original);
        let diagnostic: Value = serde_json::from_str(&attempt.diagnostic_json).unwrap();
        let feedback = feedback_from(&provider.prompts.borrow()[1][3].content, 1);
        assert_eq!(feedback[0], diagnostic["feedback"]);
        let record = store
            .get_factor_in_arena(1, &attempt.factor_id.unwrap().to_string())
            .unwrap();
        let expected = negate_factor_toml(
            &original.replace("win = 1", if enabled { "win = 2" } else { "win = 1" }),
        )
        .unwrap();
        assert_eq!(
            record.expr_toml.as_deref(),
            Some(expected.as_str()),
            "{diagnostic}"
        );
        assert_eq!(
            record.expr_hash,
            check_factor(&FactorSpec::parse_toml(&expected).unwrap())
                .unwrap()
                .expr_hash
        );
        if enabled {
            assert_eq!(attempt.outcome, MiningOutcome::Accepted);
            assert_eq!(record.status, FactorStatus::Accepted);
            assert_eq!(
                diagnostic["window_probe"],
                json!({"param":"win","from":1,"to":2,"tested":[2,3],"passed":[2,3]})
            );
            assert_eq!(
                feedback,
                [json!({"candidate_index":0,"outcome":{"kind":"accepted"}})]
            );
        } else {
            assert_eq!(attempt.outcome, MiningOutcome::QualityFailed);
            assert_eq!(record.status, FactorStatus::Rejected);
            assert_eq!(record.source_model.as_deref(), Some("mock"));
            assert!(diagnostic.get("window_probe").is_none());
            assert_eq!(feedback[0]["outcome"]["kind"], "quality_failed");
        }
    }
}

#[test]
fn window_probe_skips_existing_and_repeated_variants_with_short_history() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("probes.db")).unwrap();
    seed_study(&store, "default");
    let original = "[params]\nwin = 1\n[steps]\noutput = 'ts_ret(close, win)'";
    let existing_checked = qsuite_factor::compile_expr(
        qsuite_core::MarketDomain::CnA,
        &original.replace("win = 1", "win = 2"),
    )
    .unwrap();
    let existing = match store
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: None,
            description: None,
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &existing_checked,
                parents: &[],
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
    };
    store
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO factor_evals(factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                 VALUES(?1,'seed-hash','2024-01-24','2024-01-05','2024-01-24',10,'all-stock','000300.SH',60,'none','open',0.1,1,1.0,1,'{}',10,0.0,0.0,0.0,0.0,0.0,0,0.5,5.0,10.0,0,0.0,0,0,'{}','2024-01-24T00:00:00Z')",
                [existing.id],
            )?;
            let eval_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO mining_arena_factors(arena_id,factor_id,eval_id,status,origin,added_at,updated_at)
                 VALUES(1,?1,?2,'rejected','llm','2024-01-24T00:00:00Z','2024-01-24T00:00:00Z')",
                [existing.id, eval_id],
            )?;
            Ok(())
        })
        .unwrap();
    let raw = format!("{CONFIG}\n[window_probe]\ngrid = [2,3,250]\n")
        .replace("max_rounds = 2", "max_rounds = 1")
        .replace("min_fitness = -100.0", "min_fitness = 100.0");
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        MineConfig::parse_toml(&raw).unwrap(),
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let provider = MockProvider::new([
        json!({"candidates":[candidate(original,&[]),candidate(original,&[])]}),
    ]);
    let summary = miner.run(&provider, None, None).unwrap();
    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    assert_eq!(attempts[0].outcome, MiningOutcome::Accepted);
    assert_eq!(attempts[1].outcome, MiningOutcome::QualityFailed);
    let diagnostic: Value = serde_json::from_str(&attempts[0].diagnostic_json).unwrap();
    let audit = &diagnostic["window_probe"];
    assert_eq!(audit["to"], 3);
    assert_eq!(audit["passed"], json!([3]));
    assert!(!audit["tested"].as_array().unwrap().contains(&json!(2)));
}

#[test]
fn probes_keep_round_columns_and_reuse_released_volume_across_rounds() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let shared = Arc::new(
        qsuite_data_engine::SharedDataEngine::with_field_cache_bytes(data, 64 * 1024 * 1024),
    );
    let store = FactorService::open_pool_default(tmp.0.join("field-cache.db")).unwrap();
    seed_study(&store, "default");
    let raw = format!("{CONFIG}\n[window_probe]\nenabled = true\ngrid = [1, 2, 3]\n")
        .replace("max_rounds = 2", "max_rounds = 3")
        .replace("min_fitness = -100.0", "min_fitness = 1000000000.0");
    let mut miner = MineOrchestrator::with_local_engine(
        shared.new_session(),
        &store,
        MineConfig::parse_toml(&raw).unwrap(),
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let provider = MockProvider::new([
        json!({"candidates":[
            candidate("[params]\nwin = 1\n[steps]\noutput = 'ts_ret(close, win)'", &[]),
            candidate(&expr("-to_raw_number(volume)"), &[]),
        ]}),
        json!({"candidates":[candidate(&expr("to_raw_number(close)"), &[])]}),
        json!({"candidates":[candidate(&expr("to_raw_number(volume)"), &[])]}),
    ]);
    let mut rounds = Vec::new();
    miner
        .run(
            &provider,
            None,
            Some(&mut |round| rounds.push(round.timing.clone())),
        )
        .unwrap();
    assert_eq!(rounds.len(), 3);
    assert!(rounds[0].eval_breakdown.as_ref().unwrap().probe_variants > 0);
    assert_eq!(
        rounds[0].dedup_breakdown.as_ref().unwrap().quality_passed,
        0
    );
    let first = rounds[0].data_engine.as_ref().unwrap();
    assert_eq!(
        first.fields_loaded,
        ["amount", "circ_cap", "close", "volume"]
    );
    assert_eq!(first.fields_dropped, 0);
    let second = rounds[1].data_engine.as_ref().unwrap();
    assert_eq!(second.fields_dropped, 1);
    assert_eq!(second.fields_reused, 3);
    let third = rounds[2].data_engine.as_ref().unwrap();
    assert!(!third.fields_loaded.iter().any(|field| field == "volume"));
    assert!(third.fields_reused >= 1);
    assert!(third.field_cache_blocks > 0);
}

#[test]
fn window_probe_keeps_high_water_warmup_without_rebuilding_grid_or_duplicating_fields() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let shared = Arc::new(qsuite_data_engine::SharedDataEngine::new(data));

    // Case 1: Empty DB -> R1 promotes warmup upward (1 -> 3) during window_probe; R1 dedup and R2
    // must keep high-water warmup=3 with zero further grid/sim rebuilds.
    let store = FactorService::open_pool_default(tmp.0.join("probe-promote.db")).unwrap();
    seed_study(&store, "default");
    let raw = format!("{CONFIG}\n[window_probe]\nenabled = true\ngrid = [1, 2, 3]\n")
        .replace("min_fitness = -100.0", "min_fitness = 100.0")
        .replace("coarse_margin = 0.15", "coarse_margin = 2.0");
    let mut miner = MineOrchestrator::with_local_engine(
        shared.new_session(),
        &store,
        MineConfig::parse_toml(&raw).unwrap(),
        raw.clone(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let provider = MockProvider::new([
        json!({"candidates":[
            candidate("[params]\nwin = 1\n[steps]\noutput = 'ts_ret(close, win)'", &[]),
        ]}),
        json!({"candidates":[
            candidate("[params]\nwin = 1\n[steps]\noutput = 'ts_delta(close, win)'", &[]),
        ]}),
    ]);
    let mut rounds = Vec::new();
    miner
        .run(
            &provider,
            None,
            Some(&mut |round| rounds.push(round.timing.clone())),
        )
        .unwrap();
    assert_eq!(rounds.len(), 2);
    let r1_eval = rounds[0].eval_breakdown.as_ref().unwrap();
    assert_eq!(
        (r1_eval.evaluated_candidates, r1_eval.probe_variants),
        (1, 2)
    );
    let ts_ret_calls: usize = r1_eval
        .top_ops
        .iter()
        .filter(|op| op.op == "TsRet")
        .map(|op| op.calls)
        .sum();
    assert_eq!(ts_ret_calls, 3, "top_ops must sum initial + probe calls");
    let r2_engine = rounds[1].data_engine.as_ref().unwrap();
    assert_eq!((r2_engine.grid_rebuilds, r2_engine.sim_rebuilds), (0, 0));

    // Case 2: Seeded accepted factor with warmup=3 (`ts_ret(close, 3)`); probe grid=[1, 2] has
    // smaller warmup=2 (`ts_delta(open, win)`), plus a passing `volume` candidate that enters
    // Gate 2 dedup.
    // R1 must build grid & sim only once (1, 1) and R2 must have (0, 0) rebuilds.
    let store2 = FactorService::open_pool_default(tmp.0.join("probe-seeded.db")).unwrap();
    seed_study(&store2, "default");
    let seed_raw = CONFIG.replace("max_rounds = 2", "max_rounds = 1");
    let mut seeder = MineOrchestrator::with_local_engine(
        shared.new_session(),
        &store2,
        MineConfig::parse_toml(&seed_raw).unwrap(),
        seed_raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let seed_run = seeder
        .run(
            &MockProvider::new([json!({
                "candidates": [candidate(&expr("ts_ret(close, 3)"), &[])]
            })]),
            None,
            None,
        )
        .unwrap();
    assert_eq!(seed_run.total_accepted, 1);

    let raw_sub = format!("{CONFIG}\n[window_probe]\nenabled = true\ngrid = [1, 2]\n")
        .replace("min_fitness = -100.0", "min_fitness = 100.0")
        .replace("coarse_margin = 0.10", "coarse_margin = 1.0");
    let mut miner2 = MineOrchestrator::with_local_engine(
        shared.new_session(),
        &store2,
        MineConfig::parse_toml(&raw_sub).unwrap(),
        raw_sub,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let provider2 = MockProvider::new([
        json!({"candidates":[
            candidate("[params]\nwin = 1\n[steps]\noutput = 'ts_ret(open, win)'", &[]),
            candidate(&expr("to_raw_number(volume)"), &[]),
        ]}),
        json!({"candidates":[
            candidate("[params]\nwin = 1\n[steps]\noutput = 'ts_delta(open, win)'", &[]),
            candidate(&expr("ts_mean(to_raw_number(volume), 2)"), &[]),
        ]}),
    ]);
    let mut rounds2 = Vec::new();
    miner2
        .run(
            &provider2,
            None,
            Some(&mut |round| rounds2.push(round.timing.clone())),
        )
        .unwrap();
    assert_eq!(rounds2.len(), 2);
    let r1 = rounds2[0].data_engine.as_ref().unwrap();
    assert_eq!((r1.grid_rebuilds, r1.sim_rebuilds), (1, 1));
    assert!(rounds2[0].eval_breakdown.as_ref().unwrap().probe_variants > 0);
    let mut deduped = r1.fields_loaded.clone();
    deduped.dedup();
    assert_eq!(r1.fields_loaded, deduped);

    let r2 = rounds2[1].data_engine.as_ref().unwrap();
    assert_eq!((r2.grid_rebuilds, r2.sim_rebuilds), (0, 0));
}

#[test]
fn probe_batch_reuses_immutable_columns_and_return_order() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("probe-shared.db")).unwrap();
    seed_study(&store, "default");
    let raw = format!("{CONFIG}\n[window_probe]\nenabled=true\ngrid=[1,2,3]\n")
        .replace("max_rounds = 2", "max_rounds = 1")
        .replace("min_rank_ic_mean = 0.1", "min_rank_ic_mean = 0.0")
        .replace("min_fitness = -100.0", "min_fitness = 100000.0");
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        MineConfig::parse_toml(&raw).unwrap(),
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let provider = MockProvider::new([json!({"candidates":[candidate(
        "[params]\nwin=1\n[steps]\noutput='ts_mean(cs_rank(volume),win)'",&[]
    )]})]);
    let mut rounds = Vec::new();
    miner
        .run(
            &provider,
            None,
            Some(&mut |r| rounds.push(r.timing.clone())),
        )
        .unwrap();
    let e = rounds[0].eval_breakdown.as_ref().unwrap();
    assert_eq!((e.evaluated_candidates, e.probe_variants), (1, 2));
    assert_eq!((e.shared_expr_builds, e.shared_expr_hits), (1, 1));
    assert!(e.batch_cache_peak_reserved_bytes > 0);
    assert!(e.forward_rows_built > 0);
    assert_eq!(e.forward_rows_built, e.forward_rows_reused);
    assert_eq!(
        e.top_ops.iter().find(|o| o.op == "CsRank").unwrap().calls,
        2
    );
    assert_eq!(
        e.top_ops.iter().find(|o| o.op == "TsMean").unwrap().calls,
        3
    );
}

fn ingress_round(
    data: &DataStore,
    store: &FactorService,
    expressions: &[&str],
    flip: bool,
) -> (Vec<MiningAttemptRecord>, usize) {
    let raw = CONFIG
        .replace("max_rounds = 2", "max_rounds = 1")
        .replace("max_ast_depth = 4", "max_ast_depth = 10")
        .replace(
            "auto_flip_sign = false",
            &format!("auto_flip_sign = {flip}"),
        )
        .replace("max_abs_rank_corr = 0.8", "max_abs_rank_corr = 0.70");
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        store,
        MineConfig::parse_toml(&raw).unwrap(),
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let candidates: Vec<_> = expressions
        .iter()
        .map(|e| {
            let mut item = candidate(&expr(e), &[]);
            item["name"] = json!("ingress_signal");
            item
        })
        .collect();
    let provider = MockProvider::new([json!({"candidates": candidates})]);
    let mut evaluated = None;
    let summary = miner
        .run(
            &provider,
            None,
            Some(&mut |round| {
                evaluated = Some(
                    round
                        .timing
                        .eval_breakdown
                        .as_ref()
                        .unwrap()
                        .evaluated_candidates,
                );
            }),
        )
        .unwrap();
    (
        store.list_mining_attempts(summary.run_id).unwrap(),
        evaluated.unwrap(),
    )
}

#[test]
fn canonical_twins_reuse_history_across_runs_and_within_rounds() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let twins = [
        "ts_corr(close, volume, 3)",
        "ts_corr(volume, close, 3)",
        "-(neg(ts_corr(volume, close, 3)))",
        "-ts_corr(volume, close, 3)",
    ];
    let (first, _) = ingress_round(&data, &store, &twins, true);
    assert_eq!(first[0].outcome, MiningOutcome::QualityFailed);
    let id = first[0].factor_id.unwrap();
    let reserve = store.get_factor_in_arena(1, &id.to_string()).unwrap();
    assert_eq!(reserve.status, FactorStatus::Rejected);
    assert_eq!(reserve.name.as_deref(), Some("ingress_signal"));
    assert_eq!(reserve.source_model.as_deref(), Some("mock"));
    let (again, evaluated) = ingress_round(&data, &store, &twins[1..], true);
    assert_eq!(evaluated, 0);
    for a in first[1..].iter().chain(&again) {
        assert_eq!(a.outcome, MiningOutcome::HashDup);
        assert_eq!(a.factor_id, Some(id));
        assert_eq!(a.canonical_hash, first[0].canonical_hash);
    }
    assert_eq!(
        store
            .list_global_factors_page(&ListFactorsQuery::default())
            .unwrap()
            .total,
        1
    );
    let avoid = store.list_rejected_avoid_candidates_in_arena(1, 5).unwrap();
    assert_eq!(avoid.len(), 1);
    assert_eq!(avoid[0].dup_count, 6);

    let deadwood = ["-to_raw_number(close)", "neg(to_raw_number(close))"];
    let (failed, _) = ingress_round(&data, &store, &deadwood, false);
    assert_eq!(failed[0].outcome, MiningOutcome::QualityFailed);
    assert_eq!(failed[0].factor_id, None);
    assert_eq!(failed[1].outcome, MiningOutcome::HashDup);
    assert_eq!(failed[1].factor_id, None);
    let (suppressed, n) = ingress_round(&data, &store, &["-(neg(-to_raw_number(close)))"], false);
    assert_eq!(n, 0);
    assert_eq!(suppressed[0].outcome, MiningOutcome::HashDup);
    assert_eq!(suppressed[0].factor_id, None);
    assert!(
        store
            .list_rejected_avoid_candidates_in_arena(1, 5)
            .unwrap()
            .iter()
            .any(|entry| entry.expr_toml == failed[0].raw_expr_toml && entry.dup_count == 2)
    );
    let (accepted, _) = ingress_round(
        &data,
        &store,
        &["to_raw_number(volume)", "-(neg(to_raw_number(volume)))"],
        false,
    );
    assert_eq!(accepted[0].outcome, MiningOutcome::Accepted);
    assert_eq!(accepted[1].outcome, MiningOutcome::HashDup);
    assert_eq!(accepted[1].factor_id, accepted[0].factor_id);
    let (repeat, n) = ingress_round(&data, &store, &["-to_raw_number(volume)"], true);
    assert_eq!(n, 0);
    assert_eq!(repeat[0].factor_id, accepted[0].factor_id);
    assert_eq!(repeat[0].outcome, MiningOutcome::HashDup);
}

#[test]
fn unhealthy_panels_and_clones_only_enter_attempt_history() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let candidates = [
        "to_raw_number(volume)",
        "to_raw_number(amount)",
        "to_raw_number(volume) / where(to_raw_number(volume) > 10899, 1, 0)",
        "to_raw_number(volume) + 1",
        "where(to_raw_number(volume) > 10899, 10350, to_raw_number(volume))",
    ];
    let (first, _) = ingress_round(&data, &store, &candidates, false);
    assert_eq!(
        first.iter().map(|a| a.outcome).collect::<Vec<_>>(),
        [
            MiningOutcome::Accepted,
            MiningOutcome::QualityFailed,
            MiningOutcome::QualityFailed,
            MiningOutcome::TooCorrelated,
            MiningOutcome::TooCorrelated
        ]
    );
    assert!(
        first[1..4]
            .iter()
            .all(|a| a.factor_id.is_none() && a.canonical_hash.is_some())
    );
    let reserve = store
        .get_global_factor_detail(&first[4].factor_id.unwrap().to_string())
        .unwrap();
    assert_eq!(
        reserve.arena_memberships[0].status,
        MiningArenaFactorStatus::Rejected
    );
    assert_eq!(reserve.factor.name.as_deref(), Some("ingress_signal_2"));
    assert_eq!(reserve.factor.source_model.as_deref(), Some("mock"));
    assert_eq!(reserve.evals.len(), 1);
    let (again, evaluated) = ingress_round(&data, &store, &candidates[1..4], false);
    assert_eq!(evaluated, 0);
    assert!(
        again
            .iter()
            .all(|a| a.outcome == MiningOutcome::HashDup && a.factor_id.is_none())
    );
    assert_eq!(
        store
            .list_global_factors_page(&ListFactorsQuery::default())
            .unwrap()
            .total,
        2
    );
    let avoid = store
        .list_rejected_avoid_candidates_in_arena(1, 10)
        .unwrap();
    for a in &first[1..4] {
        assert!(avoid.iter().any(|item| item.expr_toml == a.raw_expr_toml
            && item.dup_count == 1
            && item.reason == a.outcome.to_string()));
    }
}

fn seed_range(
    store: &FactorService,
    name: &str,
    end_date: &str,
) -> qsuite_factor_service::MiningArenaRecord {
    use qsuite_factor_service::*;
    store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-05",
            end_date,
            ..Default::default()
        })
        .unwrap()
}

fn seed_study(store: &FactorService, name: &str) -> qsuite_factor_service::StudyRecord {
    use qsuite_factor_service::*;
    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[StudySegmentInput {
                name: "Screening".into(),
                start_date: "2024-01-05".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
        })
        .unwrap();
    if name == "default" && store.get_mining_arena("1").is_err() {
        seed_range(store, "default", "2024-01-24");
    }
    study
}

#[test]
fn study_libraries_and_mining_boundaries_are_independent() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("studies.db")).unwrap();
    let a = seed_range(&store, "a", "2024-01-24");
    let b = seed_range(&store, "b", "2024-01-22");
    let miner = |id, end: Option<&str>| {
        let mut cfg = MineConfig::parse_toml(CONFIG).unwrap();
        cfg.eval.end_date = end.map(str::to_owned);
        cfg.budget.max_rounds = 1;
        MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data.clone()),
            &store,
            cfg,
            CONFIG.into(),
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(id)
    };
    let provider = || {
        MockProvider::new([json!({"candidates":[candidate(&expr("to_raw_number(volume)"),&[])]})])
    };
    let first = miner(a.id, Some("2024-01-24"))
        .run(&provider(), None, None)
        .unwrap();
    assert_eq!(first.total_accepted, 1);
    assert!(
        store
            .list_accepted_expressions_in_arena(b.id)
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        miner(b.id, Some("2024-01-23")).run(&provider(), None, None),
        Err(LlmError::Store(FactorServiceError::InvalidInput(_)))
    ));
    let mut second = miner(b.id, Some("2024-01-22"));
    assert!(
        matches!(second.run(&provider(),Some(first.run_id),None),Err(LlmError::Config(msg)) if msg.contains("different mining range"))
    );
    let run = second.run(&provider(), None, None).unwrap();
    assert_eq!(run.total_accepted, 1);
    for id in [a.id, b.id] {
        assert_eq!(
            store.list_accepted_expressions_in_arena(id).unwrap().len(),
            1
        );
    }
    store
        .update_mining_arena(
            "b",
            qsuite_factor_service::UpdateMiningArenaInput {
                status: Some(qsuite_factor_service::MiningArenaStatus::Archived),
                ..Default::default()
            },
        )
        .unwrap();
    for resume in [None, Some(run.run_id)] {
        assert!(matches!(
            second.run(&provider(), resume, None),
            Err(LlmError::Store(FactorServiceError::Conflict(msg))) if msg.contains("archived")
        ));
    }
}

#[test]
fn oriented_twins_reuse_the_global_factor_and_archive_each_arena_eval() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let original = expr("to_raw_number(volume)");
    let positive = expr("-neg(to_raw_number(volume))");
    let negative = expr("-to_raw_number(volume)");
    let check = |raw: &str| check_factor(&FactorSpec::parse_toml(raw).unwrap()).unwrap();
    let stored = check(&original);
    for twin in [
        check(&positive),
        check(&negate_factor_toml(&negative).unwrap()),
    ] {
        assert_ne!(twin.expr_hash, stored.expr_hash);
        assert_eq!(twin.oriented_canonical_hash, stored.oriented_canonical_hash);
    }

    let mine = |name, end: &str, raw: &str, flip, expected| {
        let arena = seed_range(&store, name, end);
        let mut cfg = MineConfig::parse_toml(CONFIG).unwrap();
        cfg.eval.end_date = Some(end.to_owned());
        cfg.budget.max_rounds = 1;
        cfg.quality_gate.auto_flip_sign = flip;
        if expected == MiningOutcome::QualityFailed {
            cfg.quality_gate.min_fitness = 1_000_000.0;
        }
        let mut proposal = candidate(raw, &[]);
        proposal["name"] = json!(format!("signal_{name}"));
        let provider = MockProvider::new([json!({"candidates": [proposal]})]);
        let mut trace = Trace::default();
        let run = MineOrchestrator::new(
            &store,
            cfg,
            CONFIG.into(),
            Arc::new(AtomicBool::new(false)),
            TracedBackend {
                backend: LocalComputeBackend::new(isolated_kernel(&data, 2)),
                trace: &mut trace,
                wire: false,
            },
        )
        .with_mining_arena_id(arena.id)
        .run(&provider, None, None)
        .unwrap();
        let accepted = expected == MiningOutcome::Accepted;
        assert_eq!(run.total_accepted, usize::from(accepted));
        let report: Value = serde_json::from_slice(trace.reports.last().unwrap()).unwrap();
        assert_eq!(report["expr_hash"], stored.expr_hash);
        let attempts = store.list_mining_attempts(run.run_id).unwrap();
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].outcome, expected);
        assert_eq!(attempts[0].expr_hash.as_ref(), Some(&stored.expr_hash));
        assert_eq!(attempts[0].raw_expr_toml, raw);
        let page = store
            .list_mining_arena_factors(name, &Default::default())
            .unwrap();
        assert_eq!(page.items.len(), 1);
        let factor = &page.items[0];
        assert_eq!(attempts[0].factor_id, Some(factor.factor_id));
        assert_eq!(factor.name.as_deref(), Some("signal_a"));
        assert_eq!(
            factor.status,
            if accepted {
                MiningArenaFactorStatus::Accepted
            } else {
                MiningArenaFactorStatus::Rejected
            }
        );
        assert_eq!(factor.expr_toml.as_deref(), Some(original.as_str()));
        assert_eq!(factor.eval.end_date, end);
        factor.factor_id
    };
    use MiningOutcome::{Accepted, QualityFailed};
    let id = mine("a", "2024-01-24", &original, false, QualityFailed);
    assert_eq!(mine("b", "2024-01-22", &positive, false, QualityFailed), id);
    assert_eq!(mine("c", "2024-01-23", &negative, true, Accepted), id);
}

fn isolated_kernel(data: &DataStore, threads: usize) -> qsuite_worker_proto::ComputeKernel {
    qsuite_worker_proto::ComputeKernel::new(
        Arc::new(qsuite_data_engine::SharedDataEngine::new(data.clone())),
        Arc::new(qsuite_eval::ComputePool::new(threads)),
        Arc::new(DedupPanelCache::default()),
    )
}
#[derive(Default, Debug, PartialEq, Eq)]
struct Trace {
    reports: Vec<Vec<u8>>,
    fingerprints: Vec<Vec<u8>>,
    pairs: usize,
    historical: usize,
    probes: usize,
}
struct TracedBackend<'a, B> {
    backend: B,
    trace: &'a mut Trace,
    wire: bool,
}
impl<B: ComputeBackend> ComputeBackend for TracedBackend<'_, B> {
    fn manifest_id(&self) -> Option<String> {
        self.backend.manifest_id()
    }
    fn execute(
        &mut self,
        req: qsuite_worker_proto::ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<qsuite_worker_proto::ComputeResponse, LlmError> {
        use qsuite_worker_proto::{
            ComputeRequest, ComputeResponse, MasterToWorker, WorkerToMaster,
        };
        if let ComputeRequest::ExactDedup(r) = &req {
            self.trace.pairs += r.intra_round_pairs.len();
            self.trace.historical += r.historical_factors.len();
        }
        if let ComputeRequest::EvalCandidates(r) = &req
            && r.probe
        {
            self.trace.probes += r
                .items
                .iter()
                .map(|i| i.candidate_index)
                .collect::<std::collections::HashSet<_>>()
                .len();
        }
        let req = if self.wire {
            let msg = MasterToWorker::Request {
                req_id: 7,
                manifest_id: None,
                estimated_core_secs: None,
                payload: req,
            };
            let MasterToWorker::Request { payload, .. } = MasterToWorker::decode(&msg.encode()?)?
            else {
                unreachable!()
            };
            payload
        } else {
            req
        };
        let mut result = self.backend.execute(req, stop)?;
        if self.wire {
            let msg = WorkerToMaster::Response {
                stats: Default::default(),
                req_id: 7,
                result: Ok(result),
                telemetry: self.backend.telemetry(),
            };
            let WorkerToMaster::Response {
                result: Ok(value), ..
            } = WorkerToMaster::decode(&msg.encode()?)?
            else {
                unreachable!()
            };
            result = value;
        }
        match &result {
            ComputeResponse::CandidatesEvaluated(out) => {
                for item in &out.items {
                    if let Ok(Some(q)) = &item.evaluation {
                        self.trace
                            .reports
                            .push(serde_json::to_vec(&q.report).unwrap());
                        if let Some(fp) = &q.fingerprint {
                            self.trace
                                .fingerprints
                                .push(serde_json::to_vec(&fp.clone().unpack(&out.blobs)?).unwrap());
                        }
                    }
                }
            }
            ComputeResponse::FingerprintsComputed(out)
            | ComputeResponse::FingerprintsRefreshed(out) => {
                for (_, fp) in &out.fingerprints {
                    self.trace
                        .fingerprints
                        .push(serde_json::to_vec(&fp.clone().unpack(&out.blobs)?).unwrap());
                }
            }
            _ => {}
        }
        Ok(result)
    }
}
#[test]
fn sharded_multi_worker_fanout_is_bit_exact_with_single_worker() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let raw = format!("{CONFIG}\n[window_probe]\nenabled=true\ngrid=[1,2,3]\n")
        .replace("auto_flip_sign = false", "auto_flip_sign = true")
        .replace("min_fitness = -100.0", "min_fitness = 100.0")
        .replace(
            "[dedup_gate]",
            "[dedup_gate]\nallow_replace=true\nreplace_min_fitness_gain=0.0",
        );
    let cfg = MineConfig::parse_toml(&raw).unwrap();
    let run = |sharded: bool| {
        let store =
            FactorService::open_pool_default(tmp.0.join(format!("gold-{sharded}.db"))).unwrap();
        seed_study(&store, "default");
        let mut seed = cfg.clone();
        seed.budget.max_rounds = 1;
        let seed_run = MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data.clone()),
            &store,
            seed,
            raw.clone(),
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(1)
        .run(
            &MockProvider::new([json!({"candidates":[candidate(&expr("ts_ret(low, 2)"),&[])]})]),
            None,
            None,
        )
        .unwrap();
        assert_eq!(seed_run.total_accepted, 1);
        let probe = |field: &str| {
            candidate(
                &format!("[params]\nwin=1\n[steps]\noutput='-ts_ret({field}, win)'"),
                &[],
            )
        };
        let provider = MockProvider::new([
            json!({"candidates":[probe("close"),probe("open"),probe("high"),candidate(&expr("ts_ret(low, 1)"),&[]),candidate(&expr("to_raw_number(amount)"),&[]),candidate(&expr("-ts_ret(close, 2) * 2"),&[]),candidate(&expr("ts_ret(open, 3)"),&[])]}),
            json!({"candidates":[candidate(&expr("ts_ret(close, 2) * 3"),&[]),candidate(&expr("ts_ret(high, 2) * 4"),&[]),candidate(&expr("ts_ret(low, 2) * 5"),&[])]}),
        ]);
        let mut trace = Trace::default();
        let miner = MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data.clone()),
            &store,
            cfg.clone(),
            raw.clone(),
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(1);
        let mut miner = if sharded {
            miner.with_compute_backend(TracedBackend {
                backend: ShardedComputeBackend::new(
                    [4, 2, 1].map(|n| (n, isolated_kernel(&data, n))).into(),
                ),
                trace: &mut trace,
                wire: true,
            })
        } else {
            miner.with_compute_backend(TracedBackend {
                backend: LocalComputeBackend::new(isolated_kernel(&data, 4)),
                trace: &mut trace,
                wire: false,
            })
        };
        let mut flips = 0;
        let summary = miner
            .run(
                &provider,
                None,
                Some(&mut |r| flips += r.timing.eval_breakdown.as_ref().unwrap().sign_flips),
            )
            .unwrap();
        drop(miner);
        assert_eq!(summary.rounds_completed, 2);
        assert!(flips > 0 && trace.probes >= 2 && trace.pairs > 0 && trace.historical > 0);
        let mut attempts = store.list_mining_attempts(seed_run.run_id).unwrap();
        attempts.extend(store.list_mining_attempts(summary.run_id).unwrap());
        assert!(
            attempts
                .iter()
                .any(|a| a.outcome == MiningOutcome::QualityFailed && a.factor_id.is_some()),
            "{attempts:?}"
        );
        assert!(
            attempts
                .iter()
                .any(|a| a.diagnostic_json.contains("\"replaced\":1")),
            "{attempts:?}"
        );
        let mut factors = BTreeMap::new();
        for a in &attempts {
            if let Some(id) = a.factor_id {
                let detail = store
                    .get_global_factor_full_detail(&id.to_string())
                    .unwrap();
                let mut v = json!(detail);
                for k in ["created_at", "updated_at"] {
                    v["factor"].as_object_mut().unwrap().remove(k);
                }
                if let Some(eval) = v["eval"].as_object_mut() {
                    eval.remove("evaluated_at");
                }
                for eval in v["evals"].as_array_mut().unwrap() {
                    eval.as_object_mut().unwrap().remove("evaluated_at");
                }
                for segment in v["segment_history"].as_array_mut().unwrap() {
                    segment["eval"]
                        .as_object_mut()
                        .unwrap()
                        .remove("evaluated_at");
                }
                factors.insert(id, serde_json::to_vec(&v).unwrap());
            }
        }
        for attempt in &mut attempts {
            attempt.created_at.clear();
        }
        let mut messages = store.list_mining_messages(seed_run.run_id).unwrap();
        messages.extend(store.list_mining_messages(summary.run_id).unwrap());
        for message in &mut messages {
            message.created_at.clear();
            message.llm_ms = None;
        }
        let eval = cfg.eval.to_eval_config().unwrap();
        let mut engine = qsuite_data_engine::DataEngine::new(data.clone());
        let ctx = EvalContext::load(&mut engine, &eval, 3).unwrap();
        let fp_cfg = FingerprintConfig::default();
        let fp_hash = ctx.fingerprint_config_hash(&eval, &fp_cfg);
        let dims = ctx.fingerprint_dimensions(&fp_cfg);
        let ids = store.accepted_factor_ids_in_arena(1).unwrap();
        let mut fps = Vec::new();
        store
            .visit_accepted_fingerprints_in_arena(1, &fp_hash, dims, &ids, |id, fp| {
                fps.push((id, fp));
            })
            .unwrap();
        assert!(!fps.is_empty());
        (
            trace,
            factors,
            attempts,
            messages,
            serde_json::to_vec(&fps).unwrap(),
        )
    };
    let local = run(false);
    let multi = run(true);
    assert_eq!(local.2, multi.2);
    assert_eq!(local.3, multi.3);
    assert_eq!(local.0, multi.0);
    assert_eq!(local.1, multi.1);
    assert_eq!(local.4, multi.4);
}

#[test]
fn concurrent_epoch_advance_catches_cross_worker_correlated_factor() {
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse};
    struct Interleave<F> {
        backend: LocalComputeBackend,
        inject: Option<F>,
        checks: Arc<AtomicUsize>,
    }
    impl<F: FnOnce()> ComputeBackend for Interleave<F> {
        fn manifest_id(&self) -> Option<String> {
            self.backend.manifest_id()
        }
        fn execute(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            let exact = matches!(&req, ComputeRequest::ExactDedup(_));
            if let ComputeRequest::ExactDedup(r) = &req {
                let i = self.checks.fetch_add(1, Ordering::SeqCst);
                assert_eq!(r.historical_factors.len(), i);
            }
            let out = self.backend.execute(req, stop)?;
            if exact && let Some(f) = self.inject.take() {
                f();
            }
            Ok(out)
        }
    }
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = pooled_store(tmp.0.join("epoch.db"));
    let _range = seed_range(&store, "default", "2024-01-24");
    let checks = Arc::new(AtomicUsize::new(0));
    let raw = CONFIG.replace("max_rounds = 2", "max_rounds = 1");
    let miner = || {
        MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data.clone()),
            &store,
            MineConfig::parse_toml(&raw).unwrap(),
            raw.clone(),
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(1)
    };
    let provider = |s: &str| MockProvider::new([json!({"candidates":[candidate(&expr(s),&[])]})]);
    let peer = || {
        let result = miner()
            .run(&provider("to_raw_number(volume)"), None, None)
            .unwrap();
        assert_eq!(result.total_accepted, 1);
    };
    let run = miner()
        .with_compute_backend(Interleave {
            backend: LocalComputeBackend::new(isolated_kernel(&data, 2)),
            inject: Some(peer),
            checks: checks.clone(),
        })
        .run(&provider("to_raw_number(volume) * 2"), None, None)
        .unwrap();
    assert_eq!(checks.load(Ordering::SeqCst), 2);
    assert_eq!(run.total_accepted, 0);
    assert_eq!(store.arena_accepted_generation(1).unwrap(), 1);
    assert_eq!(
        store.list_accepted_expressions_in_arena(1).unwrap().len(),
        1
    );
    assert_eq!(
        store.list_mining_attempts(run.run_id).unwrap()[0].outcome,
        MiningOutcome::TooCorrelated
    );
}

#[test]
fn exact_dedup_reuses_stashed_panels_and_recovers_from_eviction() {
    use qsuite_worker_proto::{
        ComputeRequest::*, ComputeResponse::*, DedupCandidateSpec, EphemeralPanelStash,
        EvalCandidateItem, EvalCandidatesBatch, ExactDedupBatch, FinalizeRoundBatch,
    };
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let config = MineConfig::parse_toml(CONFIG).unwrap();
    let eval = config.eval.to_eval_config().unwrap();
    let stop = AtomicBool::new(false);
    let items = ["to_raw_number(volume)", "to_raw_number(volume)*2"]
        .into_iter()
        .enumerate()
        .map(|(i, s)| EvalCandidateItem {
            key_id: i,
            candidate_index: i,
            expr_toml: expr(s),
            unflipped_toml: None,
        })
        .collect::<Vec<_>>();
    let candidates = items
        .iter()
        .map(|item| DedupCandidateSpec {
            candidate_pos: item.key_id,
            expr_hash: check_factor(&FactorSpec::parse_toml(&item.expr_toml).unwrap())
                .unwrap()
                .expr_hash,
            expr_toml: item.expr_toml.clone(),
            historical_suspect_ids: vec![],
        })
        .collect::<Vec<_>>();
    let mut expected = None;
    for (stash, prepares, promoted) in [
        (EphemeralPanelStash::default(), 0, 1),
        (EphemeralPanelStash::new(0, std::time::Duration::MAX), 1, 0),
        (
            EphemeralPanelStash::new(1 << 20, std::time::Duration::ZERO),
            1,
            0,
        ),
    ] {
        let mut kernel = isolated_kernel(&data, 2);
        kernel.stash = stash;
        let CandidatesEvaluated(out) = kernel
            .execute(
                EvalCandidates(EvalCandidatesBatch {
                    eval: eval.clone(),
                    fp: Default::default(),
                    quality_gate: config.quality_gate.clone(),
                    warmup_days: 0,
                    probe: false,
                    extra_fields: vec![],
                    items: items.clone(),
                }),
                &stop,
            )
            .unwrap()
        else {
            unreachable!()
        };
        let scope = out.meta.panel_scope;
        let request = ExactDedup(ExactDedupBatch {
            eval: eval.clone(),
            fp: Default::default(),
            dedup_gate: config.dedup_gate.clone(),
            warmup_days: 0,
            panel_scope: scope.clone(),
            candidates: candidates.clone(),
            historical_factors: vec![],
            intra_round_pairs: vec![(0, 1)],
        });
        let DedupCompleted(result) = kernel.execute(request.clone(), &stop).unwrap() else {
            unreachable!()
        };
        assert_eq!(result.perf.prepare_calls, prepares);
        let corr = result.intra_round_corrs[0].2.to_bits();
        assert_eq!(corr, *expected.get_or_insert(corr));
        let mut finalize = FinalizeRoundBatch {
            panel_scope: scope.clone(),
            warmup_days: 0,
            accepted_promotions: vec![(candidates[0].expr_hash.clone(), 9)],
            clear_stash_hashes: candidates.iter().map(|c| c.expr_hash.clone()).collect(),
            ..Default::default()
        };
        kernel
            .execute(FinalizeRound(finalize.clone()), &stop)
            .unwrap();
        assert_eq!(kernel.panel_cache.len(), promoted);
        finalize.accepted_promotions.clear();
        finalize.invalidated_factor_ids.push(9);
        kernel
            .execute(FinalizeRound(finalize), &AtomicBool::new(true))
            .unwrap();
        assert!(kernel.panel_cache.is_empty());
        let DedupCompleted(result) = kernel.execute(request, &stop).unwrap() else {
            unreachable!()
        };
        assert_eq!(result.perf.prepare_calls, 1);
    }
}

#[test]
fn mid_round_stop_preserves_progress_and_resumes_remaining_candidates() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let mut config = MineConfig::parse_toml(CONFIG).unwrap();
    config.budget.max_rounds = 1;
    config.llm.batch_size = 3;

    let batch = json!({"candidates": [
        {"name": "c0", "hypothesis": "h0", "expr_toml": "[steps]\noutput = 'close'"},
        {"name": "c1", "hypothesis": "h1", "expr_toml": "[steps]\noutput = 'open'"},
        {"name": "c2", "hypothesis": "h2", "expr_toml": "[steps]\noutput = 'high'"},
    ]});
    // Simulate a run that already persisted the round-1 assistant message AND processed candidate 0,
    // then stopped mid-round (rounds_completed stays 0, no partial user followup written).
    let stop = Arc::new(AtomicBool::new(false));
    let provider1 = MockProvider::new([batch.clone()]);
    let mut miner1 = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        config.clone(),
        CONFIG.into(),
        stop.clone(),
    )
    .with_mining_arena_id(1);
    // Run round 1 normally first to verify baseline, then test mid-round stop + resume on a fresh study:
    let full = miner1.run(&provider1, None, None).unwrap();
    assert_eq!(full.rounds_completed, 1);
    assert_eq!(store.list_mining_attempts(full.run_id).unwrap().len(), 3);

    // Now simulate mid-round interruption: delete attempts 1 & 2 and the followup user message, reset rounds_completed = 0.
    store
        .write_tx(|tx| {
            tx.execute(
                "DELETE FROM mining_attempts WHERE run_id = ?1 AND candidate_index > 0",
                [full.run_id],
            )?;
            tx.execute(
                "DELETE FROM mining_messages WHERE run_id = ?1 AND round_no = 1 AND role = 'user'",
                [full.run_id],
            )?;
            tx.execute(
                "UPDATE mining_runs SET status = 'stopped', rounds_completed = 0 WHERE id = ?1",
                [full.run_id],
            )?;
            Ok(())
        })
        .unwrap();

    // Resume with an EMPTY provider: must reuse the persisted round-1 assistant response without re-calling LLM,
    // skip candidate 0, and finish candidates 1 and 2 cleanly!
    let empty_provider = MockProvider::new([]);
    let mut miner2 = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        config,
        CONFIG.into(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let resumed = miner2
        .run(&empty_provider, Some(full.run_id), None)
        .unwrap();
    assert_eq!(resumed.status, MiningRunStatus::Completed);
    assert_eq!(resumed.rounds_completed, 1);
    assert!(
        empty_provider.prompts.borrow().is_empty(),
        "resume of partial round must reuse saved assistant response without duplicate LLM call"
    );
    let attempts = store.list_mining_attempts(full.run_id).unwrap();
    let indices: Vec<usize> = attempts.iter().map(|a| a.candidate_index).collect();
    assert_eq!(indices, vec![0, 1, 2]);
}

struct RefBackend<'a, B>(&'a mut B);

impl<B: ComputeBackend> ComputeBackend for RefBackend<'_, B> {
    fn manifest_id(&self) -> Option<String> {
        self.0.manifest_id()
    }
    fn execute(
        &mut self,
        req: qsuite_worker_proto::ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<qsuite_worker_proto::ComputeResponse, LlmError> {
        self.0.execute(req, stop)
    }
    fn telemetry(&self) -> qsuite_worker_proto::WorkerTelemetry {
        self.0.telemetry()
    }
    fn report_supply(
        &mut self,
        kind: qsuite_worker_proto::ComputeKind,
        units: usize,
        parallelism: usize,
    ) {
        self.0.report_supply(kind, units, parallelism);
    }
}

#[derive(Default)]
struct ScreenSpy {
    added_reps_per_call: Vec<usize>,
    needs_full_sync: usize,
    supply_events: Vec<(qsuite_worker_proto::ComputeKind, usize, usize)>,
}

struct SpyBackend {
    inner: LocalComputeBackend,
    data: DataStore,
    evict_next: bool,
    spy: Arc<std::sync::Mutex<ScreenSpy>>,
}

impl ComputeBackend for SpyBackend {
    fn manifest_id(&self) -> Option<String> {
        self.inner.manifest_id()
    }
    fn execute(
        &mut self,
        req: qsuite_worker_proto::ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<qsuite_worker_proto::ComputeResponse, LlmError> {
        use qsuite_worker_proto::{ComputeRequest, ComputeResponse, CurateScreenOutput};
        if self.evict_next {
            self.evict_next = false;
            self.inner = LocalComputeBackend::new(isolated_kernel(&self.data, 2));
        }
        let added = match &req {
            ComputeRequest::CurateScreen(b) => Some(b.added_reps.len()),
            _ => None,
        };
        let out = self.inner.execute(req, stop)?;
        if let Some(n) = added {
            let mut s = self.spy.lock().unwrap();
            s.added_reps_per_call.push(n);
            if matches!(
                out,
                ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync)
            ) {
                s.needs_full_sync += 1;
            }
        }
        Ok(out)
    }

    fn telemetry(&self) -> qsuite_worker_proto::WorkerTelemetry {
        self.inner.telemetry()
    }

    fn report_supply(
        &mut self,
        kind: qsuite_worker_proto::ComputeKind,
        units: usize,
        parallelism: usize,
    ) {
        self.spy
            .lock()
            .unwrap()
            .supply_events
            .push((kind, units, parallelism));
    }
}

#[test]
fn screen_warm_zero_transfer_and_needs_full_sync_recovery() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("warm.db")).unwrap();
    let range_id = seed_range(&store, "default", "2024-01-24").id;
    let raw = CONFIG.replace("max_rounds = 2", "max_rounds = 1");
    let cfg = MineConfig::parse_toml(&raw).unwrap();
    let spy = Arc::new(std::sync::Mutex::new(ScreenSpy::default()));
    let mut backend = SpyBackend {
        inner: LocalComputeBackend::new(isolated_kernel(&data, 2)),
        data: data.clone(),
        evict_next: false,
        spy: spy.clone(),
    };

    // Round 1: seed accepted factor ("close").
    let r1 = MineOrchestrator::new(
        &store,
        cfg.clone(),
        raw.clone(),
        Arc::new(AtomicBool::new(false)),
        RefBackend(&mut backend),
    )
    .with_mining_arena_id(range_id)
    .run(
        &MockProvider::new([json!({"candidates":[candidate(&expr("close"), &[])]})]),
        None,
        None,
    )
    .unwrap();
    assert_eq!(r1.total_accepted, 1);

    // Round 2: screen "close * 2" (TooCorrelated) to populate worker shard cache with {close}.
    let r2 = MineOrchestrator::new(
        &store,
        cfg.clone(),
        raw.clone(),
        Arc::new(AtomicBool::new(false)),
        RefBackend(&mut backend),
    )
    .with_mining_arena_id(range_id)
    .run(
        &MockProvider::new([json!({"candidates":[candidate(&expr("close * 2"), &[])]})]),
        None,
        None,
    )
    .unwrap();
    assert_eq!(r2.total_accepted, 0);

    // Round 3 (WARM): unchanged shard revision -> 0 historical added_reps transferred and 0 NeedsFullSync.
    {
        let mut s = spy.lock().unwrap();
        s.added_reps_per_call.clear();
        s.needs_full_sync = 0;
    }
    let r3 = MineOrchestrator::new(
        &store,
        cfg.clone(),
        raw.clone(),
        Arc::new(AtomicBool::new(false)),
        RefBackend(&mut backend),
    )
    .with_mining_arena_id(range_id)
    .run(
        &MockProvider::new([json!({"candidates":[candidate(&expr("close * 3"), &[])]})]),
        None,
        None,
    )
    .unwrap();
    assert_eq!(r3.total_accepted, 0);
    {
        let s = spy.lock().unwrap();
        assert!(!s.added_reps_per_call.is_empty());
        assert_eq!(s.added_reps_per_call.iter().sum::<usize>(), 0);
        assert_eq!(s.needs_full_sync, 0);
    }

    // Round 4 (EVICTION): evict worker cache -> warm probe returns NeedsFullSync, then full resync succeeds.
    spy.lock().unwrap().added_reps_per_call.clear();
    backend.evict_next = true;
    let r4 = MineOrchestrator::new(
        &store,
        cfg,
        raw,
        Arc::new(AtomicBool::new(false)),
        RefBackend(&mut backend),
    )
    .with_mining_arena_id(range_id)
    .run(
        &MockProvider::new([json!({"candidates":[candidate(&expr("close * 4"), &[])]})]),
        None,
        None,
    )
    .unwrap();
    assert_eq!(r4.total_accepted, 0);
    {
        let s = spy.lock().unwrap();
        assert!(s.needs_full_sync >= 1);
        assert!(s.added_reps_per_call.iter().sum::<usize>() >= 1);
    }
}

#[test]
fn empty_history_still_screens_intra_round_candidates() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("empty.db")).unwrap();
    let range_id = seed_range(&store, "default", "2024-01-24").id;
    let raw = CONFIG.replace("max_rounds = 2", "max_rounds = 1");
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        MineConfig::parse_toml(&raw).unwrap(),
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(range_id);
    let provider = MockProvider::new([json!({"candidates":[
        candidate(&expr("to_raw_number(volume)"), &[]),
        candidate(&expr("to_raw_number(volume) * 2"), &[]),
    ]})]);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.total_accepted, 1);
    let outcomes: Vec<_> = store
        .list_mining_attempts(summary.run_id)
        .unwrap()
        .into_iter()
        .map(|a| a.outcome)
        .collect();
    assert_eq!(
        outcomes,
        vec![MiningOutcome::Accepted, MiningOutcome::TooCorrelated]
    );
}

#[test]
fn warmup_growth_across_rounds_resets_context_and_backfills() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("warmup.db")).unwrap();
    let range_id = seed_range(&store, "default", "2024-01-24").id;
    let mut cfg = MineConfig::parse_toml(CONFIG).unwrap();
    cfg.budget.max_rounds = 2;
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        cfg,
        CONFIG.into(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(range_id);
    let provider = MockProvider::new([
        json!({"candidates":[candidate(&expr("to_raw_number(volume)"), &[])]}),
        json!({"candidates":[candidate(&expr("ts_ret(close, 5)"), &[])]}),
    ]);
    let summary = miner.run(&provider, None, None).unwrap();
    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    assert_eq!(summary.rounds_completed, 2);
    assert_eq!(
        attempts.len(),
        2,
        "expected 2 attempts across warmup growth rounds, got: {attempts:?}"
    );
    assert_eq!(attempts[0].outcome, MiningOutcome::Accepted);
    // Round 2 has strictly larger warmup (5 vs 0); context must reset and backfill Round 1 cleanly.
    assert!(
        matches!(
            attempts[1].outcome,
            MiningOutcome::Accepted | MiningOutcome::TooCorrelated
        ),
        "unexpected Round 2 outcome after warmup growth: {:?}",
        attempts[1]
    );
}

#[test]
fn corrupt_or_missing_cas_blob_fails_explicitly() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("corrupt.db")).unwrap();
    let range_id = seed_range(&store, "default", "2024-01-24").id;
    let raw = CONFIG.replace("max_rounds = 2", "max_rounds = 1");
    let cfg = MineConfig::parse_toml(&raw).unwrap();
    let mut backend = LocalComputeBackend::new(isolated_kernel(&data, 2));
    let r1 = MineOrchestrator::new(
        &store,
        cfg.clone(),
        raw.clone(),
        Arc::new(AtomicBool::new(false)),
        RefBackend(&mut backend),
    )
    .with_mining_arena_id(range_id)
    .run(
        &MockProvider::new([json!({"candidates":[candidate(&expr("close"), &[])]})]),
        None,
        None,
    )
    .unwrap();
    assert_eq!(r1.total_accepted, 1);

    // Delete all CAS blob files so screening cannot read historical fingerprint bytes.
    std::fs::remove_dir_all(store.blobs_dir()).unwrap();

    let err = MineOrchestrator::new(
        &store,
        cfg,
        raw,
        Arc::new(AtomicBool::new(false)),
        RefBackend(&mut backend),
    )
    .with_mining_arena_id(range_id)
    .run(
        &MockProvider::new([json!({"candidates":[candidate(&expr("open"), &[])]})]),
        None,
        None,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("blob")
            || err.to_string().contains("No such file")
            || err.to_string().contains("missing"),
        "expected explicit CAS failure, got: {err}"
    );
}

#[test]
fn dry_run_builds_prompt_without_data_engine() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("dry.db")).unwrap();
    let range_id = seed_range(&store, "default", "2024-01-24").id;
    let cfg = MineConfig::parse_toml(CONFIG).unwrap();
    let dry = MineOrchestrator::for_dry_run(&store, cfg.clone(), CONFIG.into())
        .with_mining_arena_id(range_id);
    let live = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        cfg,
        CONFIG.into(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(range_id);
    assert_eq!(
        dry.build_dry_run_prompt().unwrap(),
        live.build_dry_run_prompt().unwrap()
    );
}

#[test]
fn supply_forecast_reports_and_clears_on_completion_and_cancellation() {
    use qsuite_worker_proto::ComputeKind;
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("supply.db")).unwrap();
    let range_id = seed_range(&store, "default", "2024-01-24").id;
    let raw = CONFIG.replace("max_rounds = 2", "max_rounds = 1");
    let cfg = MineConfig::parse_toml(&raw).unwrap();
    let spy = Arc::new(std::sync::Mutex::new(ScreenSpy::default()));
    let mut backend = SpyBackend {
        inner: LocalComputeBackend::new(isolated_kernel(&data, 2)),
        data,
        evict_next: false,
        spy: spy.clone(),
    };
    // Seed one accepted factor first so Round 2 has non-empty history for CurateScreen supply.
    let seed = MineOrchestrator::new(
        &store,
        cfg.clone(),
        raw.clone(),
        Arc::new(AtomicBool::new(false)),
        RefBackend(&mut backend),
    )
    .with_mining_arena_id(range_id)
    .run(
        &MockProvider::new([json!({"candidates":[candidate(&expr("close"), &[])]})]),
        None,
        None,
    )
    .unwrap();
    assert_eq!(seed.total_accepted, 1);

    spy.lock().unwrap().supply_events.clear();
    let summary = MineOrchestrator::new(
        &store,
        cfg.clone(),
        raw.clone(),
        Arc::new(AtomicBool::new(false)),
        RefBackend(&mut backend),
    )
    .with_mining_arena_id(range_id)
    .run(
        &MockProvider::new([
            json!({"candidates":[candidate(&expr("to_raw_number(volume)"), &[])]}),
        ]),
        None,
        None,
    )
    .unwrap();
    assert_eq!(summary.rounds_completed, 1);
    assert_eq!(store.list_mining_attempts(summary.run_id).unwrap().len(), 1);
    {
        let events = &spy.lock().unwrap().supply_events;
        for kind in [
            ComputeKind::EvalCandidates,
            ComputeKind::CurateScreen,
            ComputeKind::ExactDedup,
        ] {
            let matching: Vec<_> = events.iter().filter(|e| e.0 == kind).collect();
            assert!(
                matching.iter().any(|e| e.1 > 0),
                "expected positive supply for {kind:?}"
            );
            assert_eq!(
                matching.last().map(|e| (e.1, e.2)),
                Some((0, 0)),
                "expected supply cleared for {kind:?}"
            );
        }
    }

    // Cancelled run must also end with all reported supply kinds cleared.
    spy.lock().unwrap().supply_events.clear();
    let stop = Arc::new(AtomicBool::new(true));
    let _ = MineOrchestrator::new(&store, cfg, raw, stop, RefBackend(&mut backend))
        .with_mining_arena_id(range_id)
        .run(
            &MockProvider::new([json!({"candidates":[candidate(&expr("open"), &[])]})]),
            None,
            None,
        );
    let events = &spy.lock().unwrap().supply_events;
    for kind in [
        ComputeKind::EvalCandidates,
        ComputeKind::CurateScreen,
        ComputeKind::ExactDedup,
    ] {
        if let Some(last) = events.iter().rev().find(|e| e.0 == kind) {
            assert_eq!((last.1, last.2), (0, 0));
        }
    }
}

#[test]
fn mining_feedback_window_caps_1000_rounds_and_validates_bounds() {
    for bad in [0usize, 65usize] {
        let raw = CONFIG.replace(
            "feedback_window_rounds = 1",
            &format!("feedback_window_rounds = {bad}"),
        );
        assert!(
            MineConfig::parse_toml(&raw).is_err(),
            "expected feedback_window_rounds={bad} to be rejected"
        );
    }

    #[derive(Default)]
    struct WindowSpyProvider {
        calls: RefCell<Vec<usize>>,
        last_messages: RefCell<Vec<qsuite_llm_client::ChatMessage>>,
    }
    impl LlmProvider for WindowSpyProvider {
        fn complete(
            &self,
            _system: &str,
            _prompt: &str,
        ) -> Result<CompletionResponse, qsuite_llm_client::LlmError> {
            unreachable!()
        }
        fn complete_messages(
            &self,
            messages: &[qsuite_llm_client::ChatMessage],
        ) -> Result<CompletionResponse, qsuite_llm_client::LlmError> {
            self.calls.borrow_mut().push(messages.len());
            *self.last_messages.borrow_mut() = messages.to_vec();
            Ok(CompletionResponse {
                content: json!({"candidates": []}).to_string(),
                reasoning_content: None,
                usage: TokenUsage {
                    prompt_tokens: 1,
                    cached_tokens: 0,
                    prompt_cache_miss_tokens: None,
                    completion_tokens: 1,
                    reported_cost: None,
                },
            })
        }
    }

    let tmp = Temp::new();
    let data = DataStore::new(tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let range_id = seed_range(&store, "default", "2024-01-24").id;
    let raw = CONFIG
        .replace("feedback_window_rounds = 1", "feedback_window_rounds = 3")
        .replace("max_rounds = 2", "max_rounds = 1000");
    let cfg = MineConfig::parse_toml(&raw).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let provider = WindowSpyProvider::default();
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        cfg.clone(),
        raw.clone(),
        stop.clone(),
    )
    .with_mining_arena_id(range_id);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.rounds_completed, 1000);
    let calls = provider.calls.borrow();
    assert_eq!(calls.len(), 1000);
    assert_eq!(calls[0], 2);
    assert_eq!(calls[1], 4);
    assert_eq!(calls[2], 6);
    assert_eq!(calls[3], 8);
    assert_eq!(calls[999], 8);
    assert_eq!(
        provider.last_messages.borrow().len(),
        8,
        "expected system + opening + 3*(assistant+user) on round 1000"
    );
    let messages_round_1000 = provider.last_messages.borrow().clone();
    assert!(messages_round_1000[3].content.contains("Round 997"));
    assert!(messages_round_1000[5].content.contains("Round 998"));
    assert!(messages_round_1000[7].content.contains("Round 999"));

    // Simulate resume with an already-recorded pending assistant reply for round 1001.
    let next_raw = raw.replace("max_rounds = 1000", "max_rounds = 1001");
    let mut next_cfg = MineConfig::parse_toml(&next_raw).unwrap();
    next_cfg.budget.max_rounds = 1001;
    let resume_provider = WindowSpyProvider::default();
    let max_seq: usize = store
        .list_recent_mining_messages_for_resume(summary.run_id, 1000, 3)
        .unwrap()
        .1;
    store
        .record_mining_message(qsuite_factor_service::CreateMiningMessageInput {
            run_id: summary.run_id,
            round_no: 1001,
            seq: max_seq + 1,
            role: qsuite_factor_service::MiningMessageRole::Assistant,
            content: r#"{"candidates":[]}"#,
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: Some(1),
            cached_tokens: Some(0),
            completion_tokens: Some(1),
            llm_ms: Some(1),
        })
        .unwrap();
    // Bump config_hash to match the extended max_rounds=1001 run record after applying range eval contract.
    let range = store.get_mining_arena(&range_id.to_string()).unwrap().arena;
    next_cfg.eval.start_date = range.start_date;
    next_cfg.eval.end_date = Some(range.end_date);
    next_cfg.eval.universe = range.universe;
    next_cfg.eval.benchmark = Some(range.benchmark);
    next_cfg.eval.min_list_days = range.min_list_days;
    next_cfg.eval.neutralize = Some(range.neutralize);
    next_cfg.eval.exec_price = range.exec_price;
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE mining_runs SET config_hash=?1, config_toml=?2 WHERE id=?3",
                rusqlite::params![next_cfg.config_hash(), &next_raw, summary.run_id],
            )?;
            Ok(())
        })
        .unwrap();
    let mut resumed = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        next_cfg,
        next_raw,
        stop,
    )
    .with_mining_arena_id(range_id);
    let summary2 = resumed
        .run(&resume_provider, Some(summary.run_id), None)
        .unwrap();
    assert_eq!(summary2.rounds_completed, 1001);
    assert!(
        resume_provider.calls.borrow().is_empty(),
        "resume should reuse persisted pending assistant response without re-calling LLM"
    );
}

#[test]
fn max_candidates_stops_after_round_and_preserves_llm_source_and_watermark() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let arena = store.get_mining_arena("1").unwrap().arena;

    let mut config = MineConfig::parse_toml(CONFIG).unwrap();
    config.budget.max_rounds = 10;
    config.budget.max_candidates = Some(2);
    config.llm.extra_prompt = Some(qsuite_mining::format_targeted_research_brief(
        "低换手盈利成长与业绩超预期",
        &["fundamental".into(), "event".into()],
        Some("聚焦季度业绩超预期"),
        Some(0.8),
        Some(32),
        Some(6),
    ));
    let raw = toml::to_string(&config).unwrap();

    // Round 1 yields 2 candidates (hits max_candidates = 2); Round 2 response must never be consumed.
    let provider = MockProvider::new(vec![
        json!({
            "candidates": [
                candidate(&expr("ts_ret(close, 1)"), &[]),
                candidate(&expr("safe_div(sub(close, open), open)"), &[])
            ]
        }),
        json!({
            "candidates": [
                candidate(&expr("ts_ret(close, 2)"), &[])
            ]
        }),
    ]);

    let stop = Arc::new(AtomicBool::new(false));
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        config,
        raw,
        stop,
    )
    .with_mining_arena_id(arena.id);

    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.stop_reason, "max_candidates_reached");
    assert_eq!(summary.status, MiningRunStatus::Completed);
    assert_eq!(summary.rounds_completed, 1);
    assert_eq!(summary.total_generated, 2);
    assert_eq!(
        provider.prompts.borrow().len(),
        1,
        "must not issue a second LLM round once max_candidates is reached"
    );

    // Verify soft-guidance brief entered the opening prompt while full allowed fields remain intact.
    let sent_messages = &provider.prompts.borrow()[0];
    assert!(sent_messages[0].content.contains("Allowed fields:"));
    assert!(sent_messages[1].content.contains("Targeted Research Brief"));
    assert!(sent_messages[1].content.contains("fundamental, event"));

    // Verify any persisted mined factor inherits source = llm and discovery_end_date = arena.end_date.
    let arena_factors = store
        .list_mining_arena_factors(&arena.id.to_string(), &Default::default())
        .unwrap();
    assert!(
        !arena_factors.items.is_empty(),
        "candidates evaluated in the final round must be preserved"
    );
    for item in &arena_factors.items {
        assert_eq!(item.source, qsuite_factor_service::FactorSource::Llm);
        assert_eq!(
            item.discovery_end_date.as_deref(),
            Some(arena.end_date.as_str())
        );
    }
}

#[test]
fn qa_resume_stopped_evaluates_persisted_pending_candidates_before_budget_stop() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let arena = store.get_mining_arena("1").unwrap().arena;

    let mut config = MineConfig::parse_toml(CONFIG).unwrap();
    config.budget.max_rounds = 10;
    config.budget.max_candidates = Some(2);
    let raw = toml::to_string(&config).unwrap();

    // Seed a crash-like stopped state: round 1 assistant returned 2 candidates, total_generated
    // was already persisted as 2 (== max_candidates), candidate 0 was evaluated, candidate 1 is
    // still pending, and rounds_completed is still 0.
    let mut cfg_for_hash = config.clone();
    cfg_for_hash.eval.start_date = arena.start_date.clone();
    cfg_for_hash.eval.end_date = Some(arena.end_date.clone());
    cfg_for_hash.eval.universe = arena.universe.clone();
    cfg_for_hash.eval.benchmark = Some(arena.benchmark.clone());
    cfg_for_hash.eval.min_list_days = arena.min_list_days;
    cfg_for_hash.eval.neutralize = Some(arena.neutralize.clone());
    cfg_for_hash.eval.exec_price = arena.exec_price.clone();
    let run = store
        .create_mining_run_in_arena(
            arena.id,
            CreateMiningRunInput {
                model: &cfg_for_hash.llm.model,
                endpoint: &cfg_for_hash.llm.endpoint,
                config_hash: &cfg_for_hash.config_hash(),
                config_toml: &raw,
            },
        )
        .unwrap();
    let assistant_json = json!({
        "candidates": [
            candidate(&expr("ts_ret(close, 1)"), &[]),
            candidate(&expr("safe_div(sub(close, open), open)"), &[])
        ]
    })
    .to_string();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 1,
            role: MiningMessageRole::System,
            content: "sys",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 2,
            role: MiningMessageRole::User,
            content: "opening",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 1,
            seq: 3,
            role: MiningMessageRole::Assistant,
            content: &assistant_json,
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: Some(10),
            cached_tokens: None,
            completion_tokens: Some(20),
            llm_ms: Some(5),
        })
        .unwrap();
    store
        .record_mining_attempt(CreateMiningAttemptInput {
            run_id: run.id,
            round_no: 1,
            candidate_index: 0,
            factor_id: None,
            expr_hash: Some("hash0"),
            canonical_hash: None,
            hypothesis: Some("h0"),
            raw_expr_toml: &expr("ts_ret(close, 1)"),
            repair_count: 0,
            outcome: MiningOutcome::QualityFailed,
            diagnostic_json: &json!({
                "feedback": {
                    "candidate_index": 0,
                    "name": "cand_0",
                    "outcome": {"kind": "quality_failed", "reason": "mock"}
                }
            })
            .to_string(),
        })
        .unwrap();
    store
        .update_mining_run(UpdateMiningRunInput {
            run_id: run.id,
            status: MiningRunStatus::Stopped,
            rounds_completed: 0,
            total_generated: 2,
            total_accepted: 0,
            prompt_tokens: 10,
            completion_tokens: 20,
        })
        .unwrap();

    // Resume must finish candidate 1 without calling LLM, then stop with max_candidates_reached.
    let provider = MockProvider::new(vec![json!({
        "candidates": [candidate(&expr("ts_ret(close, 3)"), &[])]
    })]);
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        config,
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena.id);
    let summary = miner.run(&provider, Some(run.id), None).unwrap();
    assert_eq!(summary.stop_reason, "max_candidates_reached");
    assert_eq!(summary.rounds_completed, 1);
    assert_eq!(summary.total_generated, 2);
    assert_eq!(
        provider.prompts.borrow().len(),
        0,
        "resuming pending candidates at cap must not issue a new LLM request"
    );
    let attempts = store.list_mining_attempts(run.id).unwrap();
    assert_eq!(
        attempts.len(),
        2,
        "pending candidate index 1 must be evaluated on resume"
    );
    assert_eq!(attempts[1].candidate_index, 1);
}

#[test]
fn qa_resume_lost_counter_uses_persisted_attempts_and_never_exceeds_budget() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let arena = store.get_mining_arena("1").unwrap().arena;

    let mut config = MineConfig::parse_toml(CONFIG).unwrap();
    config.budget.max_rounds = 10;
    config.budget.max_candidates = Some(2);
    let raw = toml::to_string(&config).unwrap();

    // First run executes 1 round of 2 candidates and reaches max_candidates = 2.
    let provider_first = MockProvider::new(vec![json!({
        "candidates": [
            candidate(&expr("ts_ret(close, 1)"), &[]),
            candidate(&expr("safe_div(sub(close, open), open)"), &[])
        ]
    })]);
    let mut miner_first = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        config.clone(),
        raw.clone(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena.id);
    let first = miner_first.run(&provider_first, None, None).unwrap();
    assert_eq!(first.total_generated, 2);

    // Simulate a lost/stale counter in mining_runs (total_generated = 0 while 2 attempts exist).
    store
        .update_mining_run(UpdateMiningRunInput {
            run_id: first.run_id,
            status: MiningRunStatus::Stopped,
            rounds_completed: 1,
            total_generated: 0,
            total_accepted: 0,
            prompt_tokens: 10,
            completion_tokens: 20,
        })
        .unwrap();

    let provider_resume = MockProvider::new(vec![json!({
        "candidates": [
            candidate(&expr("ts_ret(close, 2)"), &[]),
            candidate(&expr("ts_ret(close, 3)"), &[])
        ]
    })]);
    let mut miner_resume = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        config,
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena.id);
    let resumed = miner_resume
        .run(&provider_resume, Some(first.run_id), None)
        .unwrap();
    assert_eq!(resumed.stop_reason, "max_candidates_reached");
    assert_eq!(resumed.total_generated, 2);
    assert_eq!(
        provider_resume.prompts.borrow().len(),
        0,
        "authoritative persisted attempt count must block over-budget LLM calls"
    );
    assert_eq!(store.list_mining_attempts(first.run_id).unwrap().len(), 2);
}

#[test]
fn max_candidates_takes_priority_over_max_rounds_when_both_hit_same_round() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let arena = store.get_mining_arena("1").unwrap().arena;

    let mut config = MineConfig::parse_toml(CONFIG).unwrap();
    config.budget.max_rounds = 1;
    config.budget.max_candidates = Some(2);
    let raw = toml::to_string(&config).unwrap();

    let provider = MockProvider::new(vec![json!({
        "candidates": [
            candidate(&expr("ts_ret(close, 1)"), &[]),
            candidate(&expr("safe_div(sub(close, open), open)"), &[])
        ]
    })]);
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        config,
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena.id);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.rounds_completed, 1);
    assert_eq!(summary.total_generated, 2);
    assert_eq!(summary.stop_reason, "max_candidates_reached");
}

#[test]
fn qa_restart_feedback_advances_to_round_two_without_replaying_round_one() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let arena = store.get_mining_arena("1").unwrap().arena;

    let mut config = MineConfig::parse_toml(CONFIG).unwrap();
    config.budget.max_rounds = 10;
    config.budget.max_candidates = Some(16);
    config.llm.batch_size = 8;
    let raw = toml::to_string(&config).unwrap();

    // Seed round 1 fully evaluated (8 attempts + assistant + user followup persisted),
    // but crash occurred before mining_runs.rounds_completed was bumped from 0 to 1.
    let mut cfg_for_hash = config.clone();
    cfg_for_hash.eval.start_date = arena.start_date.clone();
    cfg_for_hash.eval.end_date = Some(arena.end_date.clone());
    cfg_for_hash.eval.universe = arena.universe.clone();
    cfg_for_hash.eval.benchmark = Some(arena.benchmark.clone());
    cfg_for_hash.eval.min_list_days = arena.min_list_days;
    cfg_for_hash.eval.neutralize = Some(arena.neutralize.clone());
    cfg_for_hash.eval.exec_price = arena.exec_price.clone();
    let run = store
        .create_mining_run_in_arena(
            arena.id,
            CreateMiningRunInput {
                model: &cfg_for_hash.llm.model,
                endpoint: &cfg_for_hash.llm.endpoint,
                config_hash: &cfg_for_hash.config_hash(),
                config_toml: &raw,
            },
        )
        .unwrap();

    let r1_exprs: Vec<String> = (1..=8)
        .map(|k| expr(&format!("ts_ret(close, {k})")))
        .collect();
    let r1_candidates: Vec<Value> = r1_exprs.iter().map(|e| candidate(e, &[])).collect();
    let r1_assistant = json!({"candidates": r1_candidates}).to_string();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 1,
            role: MiningMessageRole::System,
            content: "sys",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 2,
            role: MiningMessageRole::User,
            content: "opening",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 1,
            seq: 3,
            role: MiningMessageRole::Assistant,
            content: &r1_assistant,
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: Some(40),
            cached_tokens: Some(10),
            completion_tokens: Some(12),
            llm_ms: Some(15),
        })
        .unwrap();
    for (idx, e) in r1_exprs.iter().enumerate() {
        store
            .record_mining_attempt(CreateMiningAttemptInput {
                run_id: run.id,
                round_no: 1,
                candidate_index: idx,
                factor_id: None,
                expr_hash: Some(&format!("r1_h_{idx}")),
                canonical_hash: None,
                hypothesis: Some("h1"),
                raw_expr_toml: e,
                repair_count: 0,
                outcome: MiningOutcome::QualityFailed,
                diagnostic_json: &json!({
                    "feedback": {
                        "candidate_index": idx,
                        "name": format!("r1_{idx}"),
                        "outcome": {"kind": "quality_failed", "reason": "mock"}
                    }
                })
                .to_string(),
            })
            .unwrap();
    }
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 1,
            seq: 4,
            role: MiningMessageRole::User,
            content: "Round 1 evaluation results (persisted followup)",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
    store
        .update_mining_run(UpdateMiningRunInput {
            run_id: run.id,
            status: MiningRunStatus::Stopped,
            rounds_completed: 0,
            total_generated: 0,
            total_accepted: 0,
            prompt_tokens: 0,
            completion_tokens: 0,
        })
        .unwrap();

    // Round 2 provider supplies 8 brand-new expressions.
    let r2_exprs: Vec<String> = (9..=16)
        .map(|k| expr(&format!("ts_ret(close, {k})")))
        .collect();
    let r2_candidates: Vec<Value> = r2_exprs.iter().map(|e| candidate(e, &[])).collect();
    let provider = MockProvider::new(vec![json!({"candidates": r2_candidates})]);

    let mut round_events: Vec<(usize, usize, u64)> = Vec::new();
    let mut on_round = |r: &RoundSummary| {
        round_events.push((r.round_no, r.generated, r.usage.completion_tokens));
    };
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        config,
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena.id);
    let summary = miner
        .run(&provider, Some(run.id), Some(&mut on_round))
        .unwrap();

    assert_eq!(summary.stop_reason, "max_candidates_reached");
    assert_eq!(summary.rounds_completed, 2);
    assert_eq!(summary.total_generated, 16);
    assert_eq!(
        provider.prompts.borrow().len(),
        1,
        "must advance to round 2 and make exactly 1 new LLM request"
    );
    let attempts = store.list_mining_attempts(run.id).unwrap();
    assert_eq!(attempts.len(), 16);
    let distinct: std::collections::HashSet<&str> =
        attempts.iter().map(|a| a.raw_expr_toml.as_str()).collect();
    assert_eq!(
        distinct.len(),
        16,
        "must not re-evaluate round 1 expressions"
    );
    // Round 1 user followup must not be duplicated in mining_messages.
    let r1_user_msgs = store
        .list_mining_messages(run.id)
        .unwrap()
        .into_iter()
        .filter(|m| m.round_no == 1 && m.role == MiningMessageRole::User)
        .count();
    assert_eq!(r1_user_msgs, 1);
    assert_eq!(round_events[0], (1, 8, 12));
    assert_eq!(round_events[1].0, 2);
}

#[test]
fn qa_restart_partial_finishes_remaining_4_and_recovers_usage_and_inflated_counter() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let arena = store.get_mining_arena("1").unwrap().arena;

    let mut config = MineConfig::parse_toml(CONFIG).unwrap();
    config.budget.max_rounds = 10;
    config.budget.max_candidates = Some(16);
    config.llm.batch_size = 8;
    let raw = toml::to_string(&config).unwrap();

    let mut cfg_for_hash = config.clone();
    cfg_for_hash.eval.start_date = arena.start_date.clone();
    cfg_for_hash.eval.end_date = Some(arena.end_date.clone());
    cfg_for_hash.eval.universe = arena.universe.clone();
    cfg_for_hash.eval.benchmark = Some(arena.benchmark.clone());
    cfg_for_hash.eval.min_list_days = arena.min_list_days;
    cfg_for_hash.eval.neutralize = Some(arena.neutralize.clone());
    cfg_for_hash.eval.exec_price = arena.exec_price.clone();
    let run = store
        .create_mining_run_in_arena(
            arena.id,
            CreateMiningRunInput {
                model: &cfg_for_hash.llm.model,
                endpoint: &cfg_for_hash.llm.endpoint,
                config_hash: &cfg_for_hash.config_hash(),
                config_toml: &raw,
            },
        )
        .unwrap();

    // Seed partial round 1: 8 candidates in assistant message (10 output tokens), 4 attempts done.
    let r1_exprs: Vec<String> = (1..=8)
        .map(|k| expr(&format!("ts_ret(close, {k})")))
        .collect();
    let r1_candidates: Vec<Value> = r1_exprs.iter().map(|e| candidate(e, &[])).collect();
    let r1_assistant = json!({"candidates": r1_candidates}).to_string();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 1,
            role: MiningMessageRole::System,
            content: "sys",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 2,
            role: MiningMessageRole::User,
            content: "opening",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 1,
            seq: 3,
            role: MiningMessageRole::Assistant,
            content: &r1_assistant,
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: Some(50),
            cached_tokens: Some(5),
            completion_tokens: Some(10),
            llm_ms: Some(25),
        })
        .unwrap();
    for (idx, e) in r1_exprs.iter().take(4).enumerate() {
        store
            .record_mining_attempt(CreateMiningAttemptInput {
                run_id: run.id,
                round_no: 1,
                candidate_index: idx,
                factor_id: None,
                expr_hash: Some(&format!("p_h_{idx}")),
                canonical_hash: None,
                hypothesis: Some("h1"),
                raw_expr_toml: e,
                repair_count: 0,
                outcome: MiningOutcome::QualityFailed,
                diagnostic_json: &json!({
                    "feedback": {
                        "candidate_index": idx,
                        "name": format!("p_{idx}"),
                        "outcome": {"kind": "quality_failed", "reason": "mock"}
                    }
                })
                .to_string(),
            })
            .unwrap();
    }
    store
        .update_mining_run(UpdateMiningRunInput {
            run_id: run.id,
            status: MiningRunStatus::Stopped,
            rounds_completed: 0,
            total_generated: 0,
            total_accepted: 0,
            prompt_tokens: 0,
            completion_tokens: 0,
        })
        .unwrap();

    // Simulate CostPolicy stopping immediately when recovered round output_tokens >= 10.
    let stop = Arc::new(AtomicBool::new(false));
    let stop_in_cb = stop.clone();
    let mut observed_round: Option<(usize, u64)> = None;
    let mut on_round = |r: &RoundSummary| {
        observed_round = Some((r.generated, r.usage.completion_tokens));
        if r.usage.completion_tokens >= 10 {
            stop_in_cb.store(true, Ordering::Relaxed);
        }
    };
    let provider = MockProvider::new(vec![json!({
        "candidates": [candidate(&expr("ts_ret(close, 20)"), &[])]
    })]);
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        config.clone(),
        raw.clone(),
        stop,
    )
    .with_mining_arena_id(arena.id);
    let summary = miner
        .run(&provider, Some(run.id), Some(&mut on_round))
        .unwrap();

    assert_eq!(summary.stop_reason, "stop_requested");
    assert_eq!(summary.rounds_completed, 1);
    assert_eq!(summary.total_generated, 8);
    assert_eq!(observed_round, Some((8, 10)));
    assert_eq!(
        provider.prompts.borrow().len(),
        0,
        "output_tokens limit reached on resumed round must block round 2 LLM request"
    );
    assert_eq!(store.list_mining_attempts(run.id).unwrap().len(), 8);

    // Scenario 3: Stale inflated summary total_generated = 4 while actual attempts = 2
    // must NOT stop early when max_candidates = 4.
    let mut cfg4 = MineConfig::parse_toml(CONFIG).unwrap();
    cfg4.budget.max_rounds = 10;
    cfg4.budget.max_candidates = Some(4);
    let raw4 = toml::to_string(&cfg4).unwrap();
    let p_init = MockProvider::new(vec![json!({
        "candidates": [
            candidate(&expr("ts_ret(close, 1)"), &[]),
            candidate(&expr("ts_ret(close, 2)"), &[])
        ]
    })]);
    let stop_after_r1 = Arc::new(AtomicBool::new(false));
    let stop_r1_cb = stop_after_r1.clone();
    let mut stop_cb = |_: &RoundSummary| stop_r1_cb.store(true, Ordering::Relaxed);
    let mut m_init = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        &store,
        cfg4.clone(),
        raw4.clone(),
        stop_after_r1,
    )
    .with_mining_arena_id(arena.id);
    let init = m_init.run(&p_init, None, Some(&mut stop_cb)).unwrap();
    assert_eq!(init.total_generated, 2);

    // Inflate mining_runs.total_generated to 4 while only 2 attempts exist in mining_attempts.
    store
        .update_mining_run(UpdateMiningRunInput {
            run_id: init.run_id,
            status: MiningRunStatus::Stopped,
            rounds_completed: 1,
            total_generated: 4,
            total_accepted: 0,
            prompt_tokens: 10,
            completion_tokens: 5,
        })
        .unwrap();

    let p_r2 = MockProvider::new(vec![json!({
        "candidates": [
            candidate(&expr("ts_ret(close, 3)"), &[]),
            candidate(&expr("ts_ret(close, 4)"), &[])
        ]
    })]);
    let mut m_r2 = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        cfg4,
        raw4,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena.id);
    let resumed4 = m_r2.run(&p_r2, Some(init.run_id), None).unwrap();
    assert_eq!(resumed4.stop_reason, "max_candidates_reached");
    assert_eq!(resumed4.rounds_completed, 2);
    assert_eq!(resumed4.total_generated, 4);
    assert_eq!(
        p_r2.prompts.borrow().len(),
        1,
        "stale inflated total_generated=4 with only 2 persisted attempts must continue to round 2"
    );
    assert_eq!(store.list_mining_attempts(init.run_id).unwrap().len(), 4);
}

#[test]
fn qa_crypto_execution_enters_generation_loop_with_btcusdt_benchmark() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let crypto_arena = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "qa_crypto_exec",
            description: "btc perp",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();

    let raw = r#"
[llm]
endpoint = "http://localhost"
model = "mock"
[eval]
start_date = "2023-01-01"
end_date = "2023-12-31"
universe = "BTCUSDT-PERP.BINANCE"
benchmark = "BTCUSDT.BINANCE"
min_list_days = 0
neutralize = "none"
exec_price = "open"
[budget]
max_rounds = 1
max_candidates = 2
"#;
    let config = MineConfig::deserialize_toml(raw).unwrap();
    // Return syntax-rejected candidate so precheck runs in Crypto market and orchestrator
    // reaches generation + persistence without failing on A-share SecurityId benchmark parsing.
    let provider = MockProvider::new(vec![json!({
        "candidates": [candidate("[steps]\noutput = 'not_a_field + 1'", &[])]
    })]);
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        config,
        raw.into(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(crypto_arena.id);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.status, MiningRunStatus::Completed);
    assert_eq!(summary.rounds_completed, 1);
    assert_eq!(
        provider.prompts.borrow().len(),
        1,
        "crypto arena execution must reach LLM provider instead of failing on BTCUSDT.BINANCE"
    );
    assert_eq!(store.list_mining_attempts(summary.run_id).unwrap().len(), 1);
}

#[test]
fn qa_abrupt_parse_resumes_persisted_invalid_json_without_replay_or_double_tokens() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let arena = store.get_mining_arena("1").unwrap().arena;

    let mut config = MineConfig::parse_toml(CONFIG).unwrap();
    config.budget.max_rounds = 1;
    let raw = toml::to_string(&config).unwrap();

    let mut cfg_for_hash = config.clone();
    cfg_for_hash.eval.start_date = arena.start_date.clone();
    cfg_for_hash.eval.end_date = Some(arena.end_date.clone());
    cfg_for_hash.eval.universe = arena.universe.clone();
    cfg_for_hash.eval.benchmark = Some(arena.benchmark.clone());
    cfg_for_hash.eval.min_list_days = arena.min_list_days;
    cfg_for_hash.eval.neutralize = Some(arena.neutralize.clone());
    cfg_for_hash.eval.exec_price = arena.exec_price.clone();
    let run = store
        .create_mining_run_in_arena(
            arena.id,
            CreateMiningRunInput {
                model: &cfg_for_hash.llm.model,
                endpoint: &cfg_for_hash.llm.endpoint,
                config_hash: &cfg_for_hash.config_hash(),
                config_toml: &raw,
            },
        )
        .unwrap();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 1,
            role: MiningMessageRole::System,
            content: "sys",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 2,
            role: MiningMessageRole::User,
            content: "opening",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
    store
        .record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 1,
            seq: 3,
            role: MiningMessageRole::Assistant,
            content: "{not-valid-json",
            reasoning_content: None,
            parse_error: Some("invalid JSON response"),
            prompt_tokens: Some(80),
            cached_tokens: Some(0),
            completion_tokens: Some(10),
            llm_ms: Some(9),
        })
        .unwrap();
    store
        .update_mining_run(UpdateMiningRunInput {
            run_id: run.id,
            status: MiningRunStatus::Stopped,
            rounds_completed: 0,
            total_generated: 0,
            total_accepted: 0,
            prompt_tokens: 80,
            completion_tokens: 10,
        })
        .unwrap();

    let provider = MockProvider::new(vec![json!({
        "candidates": [candidate(&expr("ts_ret(close, 5)"), &[])]
    })]);
    let mut observed: Vec<(usize, u64, u64)> = Vec::new();
    let mut on_round = |r: &RoundSummary| {
        observed.push((r.round_no, r.usage.prompt_tokens, r.usage.completion_tokens));
    };
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        config,
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena.id);
    let summary = miner
        .run(&provider, Some(run.id), Some(&mut on_round))
        .unwrap();
    assert_eq!(summary.status, MiningRunStatus::Completed);
    assert_eq!(summary.rounds_completed, 1);
    assert_eq!(summary.usage.prompt_tokens, 80);
    assert_eq!(summary.usage.completion_tokens, 10);
    assert_eq!(observed, vec![(1, 80, 10)]);
    assert_eq!(
        provider.prompts.borrow().len(),
        0,
        "persisted invalid JSON assistant message must not replay LLM request"
    );
    let (msgs, _) = store
        .list_recent_mining_messages_for_resume(run.id, 1, 4)
        .unwrap();
    let round1_assistants: Vec<_> = msgs
        .iter()
        .filter(|m| m.round_no == 1 && m.role == MiningMessageRole::Assistant)
        .collect();
    assert_eq!(
        round1_assistants.len(),
        1,
        "must not insert a duplicate assistant message on resume"
    );
    assert_eq!(store.sum_mining_message_tokens(run.id).unwrap(), (80, 10));
}

#[test]
fn qa_crypto_opening_and_execution_evaluates_valid_time_series_candidate() {
    use qsuite_core::{
        BarInterval, CryptoExchange, CryptoInstrument, CryptoInstrumentId, CryptoKline,
        CryptoMarkIndexKline, CryptoProductKind, CryptoTradeStatus,
    };
    use qsuite_store::{CryptoDataStore, CryptoSnapshotInput};
    use rust_decimal::Decimal;
    use std::collections::BTreeMap;

    let tmp = Temp::new();
    let data_root = tmp.0.join("data");
    let data = fixture(&data_root);
    let crypto_store = CryptoDataStore::new(data_root.join("crypto"));
    let start_ms = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    let h1_ms = 3_600_000_i64;
    let hours = 30 * 24_i64;
    let perp_id = CryptoInstrumentId::new(
        "BTCUSDT",
        CryptoProductKind::UsdtPerp,
        CryptoExchange::Binance,
    )
    .unwrap();
    let perp = CryptoInstrument {
        instrument_id: perp_id,
        product_kind: CryptoProductKind::UsdtPerp,
        exchange: CryptoExchange::Binance,
        symbol: "BTCUSDT".into(),
        base_asset: "BTC".into(),
        quote_asset: "USDT".into(),
        list_time_ms: start_ms - h1_ms * 100,
        delist_time_ms: None,
        tick_size: Decimal::from_str_exact("0.01").unwrap(),
        min_order_qty: Decimal::from_str_exact("0.001").unwrap(),
        order_qty_step: Decimal::from_str_exact("0.001").unwrap(),
        default_maker_fee_rate: Decimal::from_str_exact("0.0002").unwrap(),
        default_taker_fee_rate: Decimal::from_str_exact("0.0005").unwrap(),
        maintenance_margin_rate: Decimal::from_str_exact("0.005").unwrap(),
    };
    let mut klines_2024 = Vec::new();
    let mut marks_2024 = Vec::new();
    for i in 0..hours {
        let t = start_ms + i * h1_ms;
        let price = Decimal::from(50_000 + (i % 37) * 15 + (i / 12) * 3);
        let close = price + Decimal::from(((i % 5) - 2) * 10);
        let vol = Decimal::from(100 + (i % 19) * 10);
        klines_2024.push(CryptoKline {
            instrument_id: perp_id,
            open_time_ms: t,
            open: price,
            high: price.max(close) + Decimal::from(20),
            low: price.min(close) - Decimal::from(20),
            close,
            volume: vol,
            quote_amount: vol * close,
            trade_count: 100,
            taker_buy_volume: vol / Decimal::from(2),
            taker_buy_quote_amount: (vol / Decimal::from(2)) * close,
            trade_status: CryptoTradeStatus::Trading,
        });
        marks_2024.push(CryptoMarkIndexKline {
            instrument_id: perp_id,
            open_time_ms: t,
            mark_open: price,
            mark_high: price.max(close) + Decimal::from(20),
            mark_low: price.min(close) - Decimal::from(20),
            mark_close: close,
            index_open: Some(price),
            index_high: Some(price.max(close) + Decimal::from(20)),
            index_low: Some(price.min(close) - Decimal::from(20)),
            index_close: Some(close),
        });
    }
    crypto_store
        .publish_snapshot(&CryptoSnapshotInput {
            symbols: vec!["BTCUSDT".into()],
            cutoff_time_ms: start_ms + hours * h1_ms,
            instruments: vec![perp],
            funding_rates: Vec::new(),
            klines: BTreeMap::from([(BarInterval::H1, BTreeMap::from([(2024, klines_2024)]))]),
            mark_index: BTreeMap::from([(BarInterval::H1, BTreeMap::from([(2024, marks_2024)]))]),
            oi_metrics: BTreeMap::new(),
        })
        .unwrap();

    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let crypto_arena = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "qa_crypto_ts_exec",
            description: "btc perp 1h",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-01-30",
            ..Default::default()
        })
        .unwrap();

    let raw = r#"
[llm]
endpoint = "http://localhost"
model = "mock"
[eval]
start_date = "2024-01-01"
end_date = "2024-01-30"
universe = "BTCUSDT-PERP.BINANCE"
benchmark = "BTCUSDT.BINANCE"
min_list_days = 0
neutralize = "none"
exec_price = "open"
[budget]
max_rounds = 1
max_candidates = 2
"#;
    let config = MineConfig::deserialize_toml(raw).unwrap();
    let dry = MineOrchestrator::for_dry_run(&store, config.clone(), raw.into())
        .with_mining_arena_id(crypto_arena.id);
    let (sys_prompt, opening_prompt) = dry.build_dry_run_prompt().unwrap();
    assert!(sys_prompt.contains("funding_rate"));
    assert!(opening_prompt.contains("funding_rate"));
    assert!(!opening_prompt.contains("\"cap\""));
    assert!(!opening_prompt.contains("pe_ttm"));
    assert!(!opening_prompt.contains("cs_rank"));
    assert!(!opening_prompt.contains("cross-sectional"));

    let provider = MockProvider::new(vec![json!({
        "candidates": [candidate("[steps]\noutput = 'to_raw_number(volume)'", &[])]
    })]);
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        config,
        raw.into(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(crypto_arena.id);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.status, MiningRunStatus::Completed);
    assert_eq!(summary.rounds_completed, 1);
    assert_eq!(summary.total_generated, 1);
    let sent = &provider.prompts.borrow()[0];
    assert!(sent[1].content.contains("funding_rate"));
    assert!(!sent[1].content.contains("\"cap\""));
    assert!(!sent[1].content.contains("pe_ttm"));
    assert!(!sent[1].content.contains("cs_rank"));

    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert!(
        matches!(
            attempts[0].outcome,
            MiningOutcome::Accepted | MiningOutcome::QualityFailed
        ),
        "valid crypto expression must reach time-series evaluation, got {:?}",
        attempts[0].outcome
    );
}

#[test]
fn qa_crypto_accepted_sign_flip_and_duplicate_persist_llm_source_and_watermark() {
    use qsuite_eval::{TimeSeriesEvalMetrics, TimeSeriesEvalReport, TimeSeriesPositionMode};
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse};

    struct MockCryptoBackend;
    impl qsuite_mining::ComputeBackend for MockCryptoBackend {
        fn manifest_id(&self) -> Option<String> {
            None
        }
        fn execute(
            &mut self,
            req: ComputeRequest,
            _stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            let ComputeRequest::EvalCryptoFactor(eval_req) = req else {
                return Err(LlmError::Config("unexpected non-crypto request".into()));
            };
            let checked =
                qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, &eval_req.spec_toml)
                    .map_err(|e| LlmError::Config(e.to_string()))?;
            let flipped = eval_req.spec_toml.contains("-(");
            let sharpe = if flipped { 2.1 } else { -2.1 };
            let end_ms = eval_req.eval_config.end_time_ms.unwrap();
            let eval_config_hash = qsuite_eval::time_series_eval_config_hash(
                &checked.expr_hash,
                &eval_req.instruments,
                &eval_req.eval_config,
                end_ms,
            )
            .map_err(|e| LlmError::Config(e.to_string()))?;
            let report = TimeSeriesEvalReport {
                expr_hash: checked.expr_hash,
                eval_config_hash,
                interval: eval_req.eval_config.interval.to_string(),
                instruments: eval_req.instruments,
                position_mode: TimeSeriesPositionMode::LongShort,
                exec_price: Some(eval_req.eval_config.exec_price),
                fee_bps: eval_req.eval_config.fee_bps,
                start_time_ms: eval_req.eval_config.start_time_ms,
                end_time_ms: end_ms,
                data_cutoff_time_ms: end_ms,
                metrics: TimeSeriesEvalMetrics {
                    bars: 720,
                    days: 30.0,
                    total_net_return: if flipped { 0.35 } else { -0.35 },
                    total_gross_return: if flipped { 0.40 } else { -0.30 },
                    total_funding_drag: 0.01,
                    total_fee_drag: 0.04,
                    ann_net_return: if flipped { 1.2 } else { -1.2 },
                    net_sharpe: Some(sharpe),
                    gross_sharpe: Some(sharpe + 0.1),
                    net_sortino: Some(sharpe + 0.2),
                    net_calmar: Some(if flipped { 2.5 } else { -2.5 }),
                    max_drawdown: 0.08,
                    max_dd_duration_days: 4.0,
                    profit_factor: Some(if flipped { 1.6 } else { 0.6 }),
                    net_bps_per_turnover: Some(if flipped { 8.0 } else { -8.0 }),
                    daily_turnover: 0.4,
                    long_net_sharpe: Some(sharpe),
                    long_net_return: if flipped { 0.20 } else { -0.20 },
                    short_net_sharpe: Some(sharpe),
                    short_net_return: if flipped { 0.15 } else { -0.15 },
                    benchmark_net_return: 0.10,
                    excess_vs_hodl: if flipped { 0.25 } else { -0.45 },
                    positive_subperiod_ratio: if flipped { 0.8 } else { 0.2 },
                    worst_subperiod_sharpe: Some(if flipped { 0.5 } else { -3.0 }),
                    active_exposure_ratio: 0.75,
                    valid_coverage_ratio: 0.95,
                    first_valid_time_ms: Some(eval_req.eval_config.start_time_ms),
                    signal_half_life_bars: Some(12.0),
                    bankrupted: false,
                    bankruptcy_time_ms: None,
                },
                subperiods: Vec::new(),
                daily_curve: Vec::new(),
            };
            Ok(ComputeResponse::CryptoFactorEvaluated(Box::new(report)))
        }
    }

    let tmp = Temp::new();
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let crypto_arena = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "qa_crypto_accept",
            description: "btc perp 1h accept",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-01-30",
            ..Default::default()
        })
        .unwrap();

    let raw = r#"
[llm]
endpoint = "http://localhost"
model = "mock"
[eval]
start_date = "2024-01-01"
end_date = "2024-01-30"
universe = "BTCUSDT-PERP.BINANCE"
benchmark = "BTCUSDT.BINANCE"
min_list_days = 0
neutralize = "none"
exec_price = "open"
[quality_gate]
auto_flip_sign = true
[budget]
max_rounds = 1
max_candidates = 4
"#;
    let config = MineConfig::deserialize_toml(raw).unwrap();
    let provider = MockProvider::new(vec![json!({
        "candidates": [
            candidate("[steps]\noutput = 'to_raw_number(volume)'", &[]),
            candidate("[steps]\noutput = 'to_raw_number(volume)'", &[])
        ]
    })]);
    let mut miner = MineOrchestrator::new(
        &store,
        config,
        raw.into(),
        Arc::new(AtomicBool::new(false)),
        MockCryptoBackend,
    )
    .with_mining_arena_id(crypto_arena.id);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.status, MiningRunStatus::Completed);
    assert_eq!(summary.total_generated, 2);
    assert_eq!(summary.total_accepted, 1);

    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].outcome, MiningOutcome::Accepted);
    assert_eq!(attempts[1].outcome, MiningOutcome::HashDup);

    let arena_factors = store
        .list_mining_arena_factors(&crypto_arena.id.to_string(), &Default::default())
        .unwrap();
    assert_eq!(arena_factors.items.len(), 1);
    assert_eq!(
        arena_factors.items[0].source,
        qsuite_factor_service::FactorSource::Llm
    );
    assert_eq!(
        arena_factors.items[0].discovery_end_date.as_deref(),
        Some("2024-01-30")
    );
}

#[test]
fn qa_consecutive_parse_error_window_one_stops_and_explicit_retry_advances() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    seed_study(&store, "default");
    let arena = store.get_mining_arena("1").unwrap().arena;

    for window in [1usize, 3usize] {
        let mut config = MineConfig::parse_toml(CONFIG).unwrap();
        config.budget.max_rounds = 6;
        config.llm.feedback_window_rounds = window;
        let raw = toml::to_string(&config).unwrap();

        let mut cfg_for_hash = config.clone();
        cfg_for_hash.eval.start_date = arena.start_date.clone();
        cfg_for_hash.eval.end_date = Some(arena.end_date.clone());
        cfg_for_hash.eval.universe = arena.universe.clone();
        cfg_for_hash.eval.benchmark = Some(arena.benchmark.clone());
        cfg_for_hash.eval.min_list_days = arena.min_list_days;
        cfg_for_hash.eval.neutralize = Some(arena.neutralize.clone());
        cfg_for_hash.eval.exec_price = arena.exec_price.clone();
        let run = store
            .create_mining_run_in_arena(
                arena.id,
                CreateMiningRunInput {
                    model: &cfg_for_hash.llm.model,
                    endpoint: &cfg_for_hash.llm.endpoint,
                    config_hash: &cfg_for_hash.config_hash(),
                    config_toml: &raw,
                },
            )
            .unwrap();
        store
            .record_mining_message(CreateMiningMessageInput {
                run_id: run.id,
                round_no: 0,
                seq: 1,
                role: MiningMessageRole::System,
                content: "sys",
                reasoning_content: None,
                parse_error: None,
                prompt_tokens: None,
                cached_tokens: None,
                completion_tokens: None,
                llm_ms: None,
            })
            .unwrap();
        store
            .record_mining_message(CreateMiningMessageInput {
                run_id: run.id,
                round_no: 0,
                seq: 2,
                role: MiningMessageRole::User,
                content: "opening",
                reasoning_content: None,
                parse_error: None,
                prompt_tokens: None,
                cached_tokens: None,
                completion_tokens: None,
                llm_ms: None,
            })
            .unwrap();
        // Rounds 1 and 2 committed parse errors; round 3 invalid JSON persisted right before crash.
        for r in 1..=3usize {
            store
                .record_mining_message(CreateMiningMessageInput {
                    run_id: run.id,
                    round_no: r,
                    seq: 2 + r,
                    role: MiningMessageRole::Assistant,
                    content: "{bad-json",
                    reasoning_content: None,
                    parse_error: Some("invalid JSON"),
                    prompt_tokens: Some(80),
                    cached_tokens: Some(0),
                    completion_tokens: Some(10),
                    llm_ms: Some(5),
                })
                .unwrap();
        }
        store
            .update_mining_run(UpdateMiningRunInput {
                run_id: run.id,
                status: MiningRunStatus::Running,
                rounds_completed: 2,
                total_generated: 0,
                total_accepted: 0,
                prompt_tokens: 240,
                completion_tokens: 30,
            })
            .unwrap();

        assert_eq!(
            store.count_trailing_parse_error_rounds(run.id, 2).unwrap(),
            2
        );

        // Recovery #1: MUST finalize round 3 as the 3rd consecutive error and stop WITHOUT issuing a 4th LLM call.
        let no_call_provider = MockProvider::new(vec![json!({
            "candidates": [candidate(&expr("ts_ret(close, 5)"), &[])]
        })]);
        let mut miner = MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data.clone()),
            &store,
            config.clone(),
            raw.clone(),
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(arena.id);
        let err = miner
            .run(&no_call_provider, Some(run.id), None)
            .unwrap_err();
        assert!(matches!(err, LlmError::Parse(_)), "window={window}");
        assert_eq!(
            no_call_provider.prompts.borrow().len(),
            0,
            "window={window}: 3rd consecutive parse error must NOT trigger a 4th LLM call"
        );
        let after_crash_recovery = store.get_mining_run(run.id).unwrap();
        assert_eq!(after_crash_recovery.status, MiningRunStatus::Failed);
        assert_eq!(after_crash_recovery.rounds_completed, 3);

        // Explicit retry: MUST advance cleanly to round 4 (and NOT re-consume round 3's stale bad JSON).
        let mut retry_cfg = config.clone();
        retry_cfg.budget.max_rounds = 4;
        // Keep config hash identical by using the original config with max_candidates = 1? No, just supply round 4, 5, 6 or stop after round 4!
        let stop_after_r4 = Arc::new(AtomicBool::new(false));
        let stop_cb_flag = stop_after_r4.clone();
        let mut on_round = |r: &RoundSummary| {
            if r.round_no >= 4 {
                stop_cb_flag.store(true, Ordering::Relaxed);
            }
        };
        let retry_provider = MockProvider::new(vec![json!({
            "candidates": [candidate(&expr("ts_ret(close, 5)"), &[])]
        })]);
        let mut miner_retry = MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data.clone()),
            &store,
            config,
            raw,
            stop_after_r4,
        )
        .with_mining_arena_id(arena.id)
        .with_reset_parse_errors(true);
        let resumed = miner_retry
            .run(&retry_provider, Some(run.id), Some(&mut on_round))
            .unwrap();
        assert_eq!(resumed.rounds_completed, 4, "window={window}");
        assert_eq!(
            retry_provider.prompts.borrow().len(),
            1,
            "window={window}: explicit retry must advance to a fresh round 4 LLM request"
        );
        assert_eq!(store.list_mining_attempts(run.id).unwrap().len(), 1);
    }
}

#[test]
fn qa_sign_flip_rechecks_complexity_gate_and_enforces_crypto_turnover_gate() {
    use qsuite_eval::{TimeSeriesEvalMetrics, TimeSeriesEvalReport, TimeSeriesPositionMode};
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse};

    struct ConfigurableCryptoBackend {
        daily_turnover: f64,
        initial_sharpe: f64,
    }
    impl qsuite_mining::ComputeBackend for ConfigurableCryptoBackend {
        fn manifest_id(&self) -> Option<String> {
            None
        }
        fn execute(
            &mut self,
            req: ComputeRequest,
            _stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            let ComputeRequest::EvalCryptoFactor(eval_req) = req else {
                return Err(LlmError::Config("unexpected non-crypto request".into()));
            };
            let checked =
                qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, &eval_req.spec_toml)
                    .map_err(|e| LlmError::Config(e.to_string()))?;
            let flipped = eval_req.spec_toml.contains("-(");
            let sharpe = if flipped {
                self.initial_sharpe.abs()
            } else {
                self.initial_sharpe
            };
            let end_ms = eval_req.eval_config.end_time_ms.unwrap();
            let eval_config_hash = qsuite_eval::time_series_eval_config_hash(
                &checked.expr_hash,
                &eval_req.instruments,
                &eval_req.eval_config,
                end_ms,
            )
            .map_err(|e| LlmError::Config(e.to_string()))?;
            let report = TimeSeriesEvalReport {
                expr_hash: checked.expr_hash,
                eval_config_hash,
                interval: eval_req.eval_config.interval.to_string(),
                instruments: eval_req.instruments,
                position_mode: TimeSeriesPositionMode::LongShort,
                exec_price: Some(eval_req.eval_config.exec_price),
                fee_bps: eval_req.eval_config.fee_bps,
                start_time_ms: eval_req.eval_config.start_time_ms,
                end_time_ms: end_ms,
                data_cutoff_time_ms: end_ms,
                metrics: TimeSeriesEvalMetrics {
                    bars: 720,
                    days: 30.0,
                    total_net_return: if sharpe > 0.0 { 0.35 } else { -0.35 },
                    total_gross_return: if sharpe > 0.0 { 0.40 } else { -0.30 },
                    total_funding_drag: 0.01,
                    total_fee_drag: 0.04,
                    ann_net_return: if sharpe > 0.0 { 1.2 } else { -1.2 },
                    net_sharpe: Some(sharpe),
                    gross_sharpe: Some(sharpe + 0.1),
                    net_sortino: Some(sharpe + 0.2),
                    net_calmar: Some(if sharpe > 0.0 { 2.5 } else { -2.5 }),
                    max_drawdown: 0.08,
                    max_dd_duration_days: 4.0,
                    profit_factor: Some(if sharpe > 0.0 { 1.6 } else { 0.6 }),
                    daily_turnover: self.daily_turnover,
                    net_bps_per_turnover: Some(if sharpe > 0.0 { 8.0 } else { -8.0 }),
                    long_net_sharpe: Some(sharpe),
                    long_net_return: if sharpe > 0.0 { 0.20 } else { -0.20 },
                    short_net_sharpe: Some(sharpe),
                    short_net_return: if sharpe > 0.0 { 0.15 } else { -0.15 },
                    benchmark_net_return: 0.10,
                    excess_vs_hodl: if sharpe > 0.0 { 0.25 } else { -0.45 },
                    positive_subperiod_ratio: if sharpe > 0.0 { 0.8 } else { 0.2 },
                    worst_subperiod_sharpe: Some(if sharpe > 0.0 { 0.5 } else { -3.0 }),
                    active_exposure_ratio: 0.75,
                    valid_coverage_ratio: 0.95,
                    first_valid_time_ms: Some(eval_req.eval_config.start_time_ms),
                    signal_half_life_bars: Some(12.0),
                    bankrupted: false,
                    bankruptcy_time_ms: None,
                },
                subperiods: Vec::new(),
                daily_curve: Vec::new(),
            };
            Ok(ComputeResponse::CryptoFactorEvaluated(Box::new(report)))
        }
    }

    let tmp = Temp::new();
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let crypto_arena = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "qa_crypto_flip_complexity",
            description: "btc perp 1h flip complexity",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-01-30",
            ..Default::default()
        })
        .unwrap();

    // Case 1: max_ast_depth = 2 -> to_raw_number(volume) has depth 2, flipped -(...) has depth 3 -> rejected!
    let raw_depth = r#"
[llm]
endpoint = "http://localhost"
model = "mock"
[eval]
start_date = "2024-01-01"
end_date = "2024-01-30"
universe = "BTCUSDT-PERP.BINANCE"
benchmark = "BTCUSDT.BINANCE"
min_list_days = 0
neutralize = "none"
exec_price = "open"
[complexity_gate]
max_ast_nodes = 16
max_ast_depth = 2
[quality_gate]
auto_flip_sign = true
[budget]
max_rounds = 1
max_candidates = 2
"#;
    let provider_depth = MockProvider::new(vec![json!({
        "candidates": [candidate("[steps]\noutput = 'to_raw_number(volume)'", &[])]
    })]);
    let mut miner_depth = MineOrchestrator::new(
        &store,
        MineConfig::deserialize_toml(raw_depth).unwrap(),
        raw_depth.into(),
        Arc::new(AtomicBool::new(false)),
        ConfigurableCryptoBackend {
            daily_turnover: 0.25,
            initial_sharpe: -2.1,
        },
    )
    .with_mining_arena_id(crypto_arena.id);
    let s_depth = miner_depth.run(&provider_depth, None, None).unwrap();
    assert_eq!(s_depth.total_accepted, 0);
    let a_depth = store.list_mining_attempts(s_depth.run_id).unwrap();
    assert_eq!(a_depth.len(), 1);
    assert_eq!(a_depth[0].outcome, MiningOutcome::ComplexityExceeded);

    // Case 2: max_ast_nodes = 4 -> add(to_raw_number(volume), 1.0) has 4 nodes, flipped has 5 -> rejected!
    let raw_nodes = raw_depth
        .replace("max_ast_nodes = 16", "max_ast_nodes = 4")
        .replace("max_ast_depth = 2", "max_ast_depth = 10");
    let provider_nodes = MockProvider::new(vec![json!({
        "candidates": [candidate("[steps]\noutput = 'add(to_raw_number(volume), 1.0)'", &[])]
    })]);
    let mut miner_nodes = MineOrchestrator::new(
        &store,
        MineConfig::deserialize_toml(&raw_nodes).unwrap(),
        raw_nodes.clone(),
        Arc::new(AtomicBool::new(false)),
        ConfigurableCryptoBackend {
            daily_turnover: 0.25,
            initial_sharpe: -2.1,
        },
    )
    .with_mining_arena_id(crypto_arena.id);
    let s_nodes = miner_nodes.run(&provider_nodes, None, None).unwrap();
    assert_eq!(s_nodes.total_accepted, 0);
    let a_nodes = store.list_mining_attempts(s_nodes.run_id).unwrap();
    assert_eq!(a_nodes.len(), 1);
    assert_eq!(a_nodes[0].outcome, MiningOutcome::ComplexityExceeded);

    // Case 3: Crypto turnover gate enforces max_two_sided_turnover (daily_turnover 0.45 > 0.30 -> QualityFailed HighTurnover).
    let raw_to = raw_depth
        .replace("max_ast_depth = 2", "max_ast_depth = 10")
        .replace(
            "auto_flip_sign = true",
            "auto_flip_sign = true\nmax_two_sided_turnover = 0.30",
        );
    let provider_to = MockProvider::new(vec![json!({
        "candidates": [candidate("[steps]\noutput = 'to_raw_number(volume)'", &[])]
    })]);
    let mut miner_to = MineOrchestrator::new(
        &store,
        MineConfig::deserialize_toml(&raw_to).unwrap(),
        raw_to,
        Arc::new(AtomicBool::new(false)),
        ConfigurableCryptoBackend {
            daily_turnover: 0.45,
            initial_sharpe: 2.1,
        },
    )
    .with_mining_arena_id(crypto_arena.id);
    let s_to = miner_to.run(&provider_to, None, None).unwrap();
    assert_eq!(s_to.total_accepted, 0);
    let a_to = store.list_mining_attempts(s_to.run_id).unwrap();
    assert_eq!(a_to.len(), 1);
    assert_eq!(a_to[0].outcome, MiningOutcome::QualityFailed);
    assert!(
        a_to[0].diagnostic_json.contains("high_turnover"),
        "expected high_turnover in diagnostic: {}",
        a_to[0].diagnostic_json
    );
    assert!(
        store
            .list_mining_arena_factors(&crypto_arena.id.to_string(), &Default::default())
            .unwrap()
            .items
            .is_empty()
    );

    // Case 4: CnA sign-flip rechecks complexity gate: -to_raw_number(volume) has depth 3 (passes
    // precheck at max_ast_depth=3), worker flips it to -(-to_raw_number(volume)) (depth 4 > 3),
    // which MUST be rejected as ComplexityExceeded with 0 accepted factors.
    let data = fixture(&tmp.0.join("data"));
    let cna_store = FactorService::open_pool_default(tmp.0.join("factors_cna.db")).unwrap();
    seed_study(&cna_store, "default");
    let mut cfg_cna = MineConfig::parse_toml(CONFIG).unwrap();
    cfg_cna.quality_gate.auto_flip_sign = true;
    cfg_cna.budget.max_rounds = 1;
    cfg_cna.complexity_gate.max_ast_nodes = 16;
    cfg_cna.complexity_gate.max_ast_depth = 3;
    let raw_cna = toml::to_string(&cfg_cna).unwrap();
    let provider_cna = MockProvider::new(vec![json!({
        "candidates": [candidate("[steps]\noutput = '-to_raw_number(volume)'", &[])]
    })]);
    let mut miner_cna = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &cna_store,
        cfg_cna,
        raw_cna,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
    let s_cna = miner_cna.run(&provider_cna, None, None).unwrap();
    assert_eq!(s_cna.total_accepted, 0);
    let a_cna = cna_store.list_mining_attempts(s_cna.run_id).unwrap();
    assert_eq!(a_cna.len(), 1);
    assert_eq!(a_cna[0].outcome, MiningOutcome::ComplexityExceeded);
}

#[test]
fn qa_contract_mismatch_low_score_report_writes_zero_attempts_and_rejections() {
    use qsuite_eval::{TimeSeriesEvalMetrics, TimeSeriesEvalReport, TimeSeriesPositionMode};
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse};

    struct SpoofedEthLowScoreBackend;
    impl qsuite_mining::ComputeBackend for SpoofedEthLowScoreBackend {
        fn manifest_id(&self) -> Option<String> {
            None
        }
        fn execute(
            &mut self,
            req: ComputeRequest,
            _stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            let ComputeRequest::EvalCryptoFactor(eval_req) = req else {
                return Err(LlmError::Config("unexpected non-crypto request".into()));
            };
            let checked =
                qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, &eval_req.spec_toml)
                    .map_err(|e| LlmError::Config(e.to_string()))?;
            // Return a LOW-SCORE (QualityFailed) report for ETH instead of BTC!
            let report = TimeSeriesEvalReport {
                expr_hash: checked.expr_hash,
                eval_config_hash: "spoofed-eth".into(),
                interval: eval_req.eval_config.interval.to_string(),
                instruments: vec!["ETHUSDT-PERP.BINANCE".into()],
                position_mode: TimeSeriesPositionMode::LongShort,
                exec_price: Some(eval_req.eval_config.exec_price),
                fee_bps: eval_req.eval_config.fee_bps,
                start_time_ms: eval_req.eval_config.start_time_ms,
                end_time_ms: eval_req.eval_config.end_time_ms.unwrap(),
                data_cutoff_time_ms: eval_req.eval_config.end_time_ms.unwrap(),
                metrics: TimeSeriesEvalMetrics {
                    bars: 720,
                    days: 30.0,
                    total_net_return: -0.10,
                    total_gross_return: -0.05,
                    total_funding_drag: 0.01,
                    total_fee_drag: 0.04,
                    ann_net_return: -0.5,
                    net_sharpe: Some(0.1),
                    gross_sharpe: Some(0.2),
                    net_sortino: Some(0.1),
                    net_calmar: Some(-0.2),
                    max_drawdown: 0.40,
                    max_dd_duration_days: 15.0,
                    profit_factor: Some(0.7),
                    daily_turnover: 0.9,
                    net_bps_per_turnover: Some(-2.0),
                    long_net_sharpe: Some(0.1),
                    long_net_return: -0.05,
                    short_net_sharpe: Some(0.1),
                    short_net_return: -0.05,
                    benchmark_net_return: 0.10,
                    excess_vs_hodl: -0.20,
                    positive_subperiod_ratio: 0.2,
                    worst_subperiod_sharpe: Some(-1.0),
                    active_exposure_ratio: 0.5,
                    valid_coverage_ratio: 0.9,
                    first_valid_time_ms: Some(eval_req.eval_config.start_time_ms),
                    signal_half_life_bars: Some(6.0),
                    bankrupted: false,
                    bankruptcy_time_ms: None,
                },
                subperiods: Vec::new(),
                daily_curve: Vec::new(),
            };
            Ok(ComputeResponse::CryptoFactorEvaluated(Box::new(report)))
        }
    }

    let tmp = Temp::new();
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let crypto_arena = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "qa_crypto_spoof",
            description: "btc perp 1h",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-01-30",
            ..Default::default()
        })
        .unwrap();

    let raw = r#"
[llm]
endpoint = "http://localhost"
model = "mock"
[eval]
start_date = "2024-01-01"
end_date = "2024-01-30"
universe = "BTCUSDT-PERP.BINANCE"
benchmark = "BTCUSDT.BINANCE"
min_list_days = 0
neutralize = "none"
exec_price = "open"
[budget]
max_rounds = 1
max_candidates = 2
"#;
    let provider = MockProvider::new(vec![json!({
        "candidates": [candidate("[steps]\noutput = 'to_raw_number(volume)'", &[])]
    })]);
    let mut run_id = 0;
    let mut miner = MineOrchestrator::new(
        &store,
        MineConfig::deserialize_toml(raw).unwrap(),
        raw.into(),
        Arc::new(AtomicBool::new(false)),
        SpoofedEthLowScoreBackend,
    )
    .with_mining_arena_id(crypto_arena.id);
    let err = miner
        .run_with_hooks(&provider, None, Some(&mut |id| run_id = id), None)
        .unwrap_err();
    assert!(
        matches!(err, LlmError::Parse(_)),
        "contract mismatch must fail loudly, got {err:?}"
    );
    assert_eq!(
        store.list_mining_attempts(run_id).unwrap().len(),
        0,
        "mismatched low-score report must write ZERO mining_attempts"
    );
    assert_eq!(
        store
            .list_arena_rejections(&crypto_arena.id.to_string(), &Default::default())
            .unwrap()
            .items
            .len(),
        0,
        "mismatched low-score report must write ZERO mining_arena_rejections"
    );
    assert!(
        store
            .list_mining_arena_factors(&crypto_arena.id.to_string(), &Default::default())
            .unwrap()
            .items
            .is_empty(),
        "mismatched low-score report must write ZERO factors"
    );
}

#[test]
fn qa_direct_crypto_vwap_open_mismatch_zero_hash_and_cna_tamper_probe_write_nothing() {
    use qsuite_eval::{
        ExecPriceMode, TimeSeriesEvalMetrics, TimeSeriesEvalReport, TimeSeriesPositionMode,
    };
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse};

    // 1. Direct Crypto VWAP arena paired with Open report (both high-score and low-score) and all-zero hash.
    struct BadCryptoBackend {
        mode: &'static str,
    }
    impl qsuite_mining::ComputeBackend for BadCryptoBackend {
        fn manifest_id(&self) -> Option<String> {
            None
        }
        fn execute(
            &mut self,
            req: ComputeRequest,
            _stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            let ComputeRequest::EvalCryptoFactor(eval_req) = req else {
                return Err(LlmError::Config("unexpected non-crypto request".into()));
            };
            let checked =
                qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, &eval_req.spec_toml)
                    .map_err(|e| LlmError::Config(e.to_string()))?;
            let end_ms = eval_req.eval_config.end_time_ms.unwrap();
            let mut open_cfg = eval_req.eval_config.clone();
            open_cfg.exec_price = ExecPriceMode::Open;
            let (exec_price, eval_config_hash, sharpe) = match self.mode {
                "vwap_open_high" => (
                    Some(ExecPriceMode::Open),
                    qsuite_eval::time_series_eval_config_hash(
                        &checked.expr_hash,
                        &eval_req.instruments,
                        &open_cfg,
                        end_ms,
                    )
                    .unwrap(),
                    145.39,
                ),
                "vwap_open_low" => (
                    Some(ExecPriceMode::Open),
                    qsuite_eval::time_series_eval_config_hash(
                        &checked.expr_hash,
                        &eval_req.instruments,
                        &open_cfg,
                        end_ms,
                    )
                    .unwrap(),
                    0.1,
                ),
                _ => (Some(ExecPriceMode::Vwap), "0".repeat(64), 3.0),
            };
            let high = sharpe > 1.0;
            let report = TimeSeriesEvalReport {
                expr_hash: checked.expr_hash,
                eval_config_hash,
                interval: eval_req.eval_config.interval.to_string(),
                instruments: eval_req.instruments,
                position_mode: TimeSeriesPositionMode::LongShort,
                exec_price,
                fee_bps: eval_req.eval_config.fee_bps,
                start_time_ms: eval_req.eval_config.start_time_ms,
                end_time_ms: end_ms,
                data_cutoff_time_ms: end_ms,
                metrics: TimeSeriesEvalMetrics {
                    bars: 720,
                    days: 30.0,
                    total_net_return: if high { 0.5 } else { -0.1 },
                    total_gross_return: if high { 0.55 } else { -0.05 },
                    total_funding_drag: 0.01,
                    total_fee_drag: 0.04,
                    ann_net_return: if high { 2.0 } else { -0.5 },
                    net_sharpe: Some(sharpe),
                    gross_sharpe: Some(sharpe + 0.1),
                    net_sortino: Some(sharpe + 0.2),
                    net_calmar: Some(if high { 3.0 } else { -0.2 }),
                    max_drawdown: 0.05,
                    max_dd_duration_days: 3.0,
                    profit_factor: Some(if high { 2.0 } else { 0.7 }),
                    daily_turnover: 0.3,
                    net_bps_per_turnover: Some(if high { 10.0 } else { -2.0 }),
                    long_net_sharpe: Some(sharpe),
                    long_net_return: if high { 0.25 } else { -0.05 },
                    short_net_sharpe: Some(sharpe),
                    short_net_return: if high { 0.25 } else { -0.05 },
                    benchmark_net_return: 0.1,
                    excess_vs_hodl: if high { 0.4 } else { -0.2 },
                    positive_subperiod_ratio: if high { 0.9 } else { 0.2 },
                    worst_subperiod_sharpe: Some(if high { 0.5 } else { -1.0 }),
                    active_exposure_ratio: 0.8,
                    valid_coverage_ratio: 0.95,
                    first_valid_time_ms: Some(eval_req.eval_config.start_time_ms),
                    signal_half_life_bars: Some(6.0),
                    bankrupted: false,
                    bankruptcy_time_ms: None,
                },
                subperiods: Vec::new(),
                daily_curve: Vec::new(),
            };
            Ok(ComputeResponse::CryptoFactorEvaluated(Box::new(report)))
        }
    }

    let tmp = Temp::new();
    let store = FactorService::open_pool_default(tmp.0.join("factors_vwap.db")).unwrap();
    let vwap_arena = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "qa_crypto_vwap",
            description: "btc perp vwap",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "vwap",
            start_date: "2024-01-01",
            end_date: "2024-01-30",
            ..Default::default()
        })
        .unwrap();
    let raw_vwap = r#"
[llm]
endpoint = "http://localhost"
model = "mock"
[eval]
start_date = "2024-01-01"
end_date = "2024-01-30"
universe = "BTCUSDT-PERP.BINANCE"
benchmark = "BTCUSDT.BINANCE"
min_list_days = 0
neutralize = "none"
exec_price = "vwap"
[budget]
max_rounds = 1
max_candidates = 2
"#;
    for mode in ["vwap_open_high", "vwap_open_low", "zero_hash"] {
        let provider = MockProvider::new(vec![json!({
            "candidates": [candidate("[steps]\noutput = 'to_raw_number(volume)'", &[])]
        })]);
        let mut run_id = 0;
        let mut miner = MineOrchestrator::new(
            &store,
            MineConfig::deserialize_toml(raw_vwap).unwrap(),
            raw_vwap.into(),
            Arc::new(AtomicBool::new(false)),
            BadCryptoBackend { mode },
        )
        .with_mining_arena_id(vwap_arena.id);
        let err = miner
            .run_with_hooks(&provider, None, Some(&mut |id| run_id = id), None)
            .unwrap_err();
        assert!(matches!(err, LlmError::Parse(_)), "mode={mode}");
        assert_eq!(
            store.list_mining_attempts(run_id).unwrap().len(),
            0,
            "mode={mode}"
        );
        assert_eq!(
            store
                .list_arena_rejections(&vwap_arena.id.to_string(), &Default::default())
                .unwrap()
                .items
                .len(),
            0,
            "mode={mode}"
        );
        assert!(
            store
                .list_mining_arena_factors(&vwap_arena.id.to_string(), &Default::default())
                .unwrap()
                .items
                .is_empty(),
            "mode={mode}"
        );
    }

    // 2. Direct CnA: (a) auto_flip_sign=false with tampered expr volume -> volume+1;
    //                (b) probe window returns mismatched benchmark (must NOT be skipped as warmup).
    let data = fixture(&tmp.0.join("data"));
    let cna_pool = SqlitePool::open_with_init(
        tmp.0.join("factors_cna_guard.db"),
        &SqliteConfig::default(),
        4,
        migrate_factor_schema,
    )
    .unwrap();
    let cna_store = FactorService::from_pool(cna_pool.clone());
    seed_study(&cna_store, "default");

    struct TamperingCnaBackend {
        inner: qsuite_mining::LocalComputeBackend,
        tamper_mode: &'static str,
        probe_hit: Arc<AtomicBool>,
    }
    impl qsuite_mining::ComputeBackend for TamperingCnaBackend {
        fn manifest_id(&self) -> Option<String> {
            self.inner.manifest_id()
        }
        fn execute(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            match req {
                ComputeRequest::EvalCandidates(mut batch) => {
                    let is_probe = batch.probe;
                    if self.tamper_mode == "replace_expr" && !is_probe {
                        let orig = batch.items[0].expr_toml.clone();
                        batch.items[0].expr_toml =
                            "[steps]\noutput = 'to_raw_number(volume) + 1.0'".into();
                        let ComputeResponse::CandidatesEvaluated(out) = self
                            .inner
                            .execute(ComputeRequest::EvalCandidates(batch), stop)?
                        else {
                            panic!("expected CandidatesEvaluated");
                        };
                        // Keep tampered expr_toml in response while caller originally sent `orig`.
                        assert_ne!(out.items[0].expr_toml, orig);
                        return Ok(ComputeResponse::CandidatesEvaluated(out));
                    }
                    let ComputeResponse::CandidatesEvaluated(mut out) = self
                        .inner
                        .execute(ComputeRequest::EvalCandidates(batch), stop)?
                    else {
                        panic!("expected CandidatesEvaluated");
                    };
                    if self.tamper_mode == "zero_hash"
                        && let Some(item) = out.items.first_mut()
                        && let Ok(Some(q)) = &mut item.evaluation
                    {
                        q.report.eval_config_hash = "0".repeat(64);
                    }
                    if self.tamper_mode == "forged_fff_hash"
                        && let Some(item) = out.items.first_mut()
                        && let Ok(Some(q)) = &mut item.evaluation
                    {
                        q.report.eval_config_hash = "f".repeat(64);
                    }
                    if self.tamper_mode == "forged_param_overrides"
                        && let Some(item) = out.items.first_mut()
                        && let Ok(Some(q)) = &mut item.evaluation
                    {
                        let forged =
                            BTreeMap::from([("win".into(), serde_json::Value::from(2_i64))]);
                        let mid = self.inner.manifest_id().expect("real manifest_id");
                        q.report.param_overrides_json = serde_json::to_string(&forged).unwrap();
                        q.report.eval_config_hash = qsuite_eval::cross_sectional_eval_config_hash(
                            &q.report.config,
                            &forged,
                            &mid,
                            None,
                        )
                        .unwrap();
                    }
                    if self.tamper_mode == "probe_bad_benchmark" && is_probe {
                        for item in &mut out.items {
                            if let Ok(Some(q)) = &mut item.evaluation {
                                q.report.config.benchmark = "000905.SH".into();
                                self.probe_hit.store(true, Ordering::SeqCst);
                            }
                        }
                    }
                    Ok(ComputeResponse::CandidatesEvaluated(out))
                }
                other => self.inner.execute(other, stop),
            }
        }
    }

    let assert_cna_four_tables_zero = |store: &FactorService, run_id: i64, label: &str| {
        assert_eq!(
            store.list_mining_attempts(run_id).unwrap().len(),
            0,
            "{label} must write zero mining_attempts"
        );
        assert_eq!(
            store
                .list_arena_rejections("1", &Default::default())
                .unwrap()
                .items
                .len(),
            0,
            "{label} must write zero mining_arena_rejections"
        );
        assert!(
            store
                .list_mining_arena_factors("1", &Default::default())
                .unwrap()
                .items
                .is_empty(),
            "{label} must write zero factors"
        );
        let factor_evals_count: i64 = cna_pool
            .read()
            .query_row("SELECT COUNT(*) FROM factor_evals", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            factor_evals_count, 0,
            "{label} must write zero factor_evals"
        );
    };

    for (tamper_mode, high_score) in [
        ("replace_expr", true),
        ("zero_hash", true),
        ("forged_fff_hash", true),
        ("forged_fff_hash", false),
        ("forged_param_overrides", true),
        ("forged_param_overrides", false),
    ] {
        let raw_cfg = if high_score {
            CONFIG.to_owned()
        } else {
            CONFIG.replace("min_fitness = -100.0", "min_fitness = 100.0")
        };
        let mut cfg = MineConfig::parse_toml(&raw_cfg).unwrap();
        cfg.quality_gate.auto_flip_sign = false;
        cfg.budget.max_rounds = 1;
        let raw = toml::to_string(&cfg).unwrap();
        let kernel = isolated_kernel(&data, 1);
        let provider = MockProvider::new(vec![json!({
            "candidates": [candidate("[steps]\noutput = 'to_raw_number(volume)'", &[])]
        })]);
        let mut run_id = 0;
        let mut miner = MineOrchestrator::new(
            &cna_store,
            cfg,
            raw,
            Arc::new(AtomicBool::new(false)),
            TamperingCnaBackend {
                inner: qsuite_mining::LocalComputeBackend::new(kernel),
                tamper_mode,
                probe_hit: Arc::new(AtomicBool::new(false)),
            },
        )
        .with_mining_arena_id(1);
        let err = miner
            .run_with_hooks(&provider, None, Some(&mut |id| run_id = id), None)
            .unwrap_err();
        let label = format!("tamper={tamper_mode},high_score={high_score}");
        assert!(matches!(err, LlmError::Parse(_)), "{label}: got {err:?}");
        assert_cna_four_tables_zero(&cna_store, run_id, &label);
    }

    // Probe window benchmark mismatch: window_probe triggers on single-window param (win=1 -> probes win=2,3),
    // warmup increases (days > loaded), and mismatched benchmark MUST abort with ZERO attempts/factors!
    let raw_probe = format!("{CONFIG}\n[window_probe]\nenabled = true\ngrid = [1, 2, 3]\n")
        .replace("auto_flip_sign = false", "auto_flip_sign = true")
        .replace("min_fitness = -100.0", "min_fitness = 100.0");
    let mut probe_cfg = MineConfig::parse_toml(&raw_probe).unwrap();
    probe_cfg.budget.max_rounds = 1;
    let kernel_probe = isolated_kernel(&data, 1);
    let probe_hit = Arc::new(AtomicBool::new(false));
    let provider_probe = MockProvider::new(vec![json!({
        "candidates": [candidate("[params]\nwin = 1\n[steps]\noutput = '-ts_ret(close, win)'", &[])]
    })]);
    let mut probe_run_id = 0;
    let mut miner_probe = MineOrchestrator::new(
        &cna_store,
        probe_cfg,
        raw_probe,
        Arc::new(AtomicBool::new(false)),
        TamperingCnaBackend {
            inner: qsuite_mining::LocalComputeBackend::new(kernel_probe),
            tamper_mode: "probe_bad_benchmark",
            probe_hit: Arc::clone(&probe_hit),
        },
    )
    .with_mining_arena_id(1);
    let err = miner_probe
        .run_with_hooks(
            &provider_probe,
            None,
            Some(&mut |id| probe_run_id = id),
            None,
        )
        .unwrap_err();
    assert!(
        probe_hit.load(Ordering::SeqCst),
        "window probe must actually have been invoked"
    );
    assert!(
        matches!(err, LlmError::Parse(_)),
        "probe benchmark mismatch must propagate instead of being skipped as warmup, got {err:?}"
    );
    assert_eq!(
        cna_store.list_mining_attempts(probe_run_id).unwrap().len(),
        0,
        "probe contract mismatch must write zero attempts even for original window"
    );
    assert!(
        cna_store
            .list_mining_arena_factors("1", &Default::default())
            .unwrap()
            .items
            .is_empty(),
        "probe contract mismatch must write zero factors"
    );
}

#[test]
fn p1_rejected_reserves_never_tighten_watermark_while_accepted_does() {
    use qsuite_eval::SignalHealthSummary;
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse, ExactDedupOutput, QualityFailure};

    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = pooled_store(tmp.0.join("factors.db"));
    let arena_late = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "p1_late_2026",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2026-12-04",
            ..Default::default()
        })
        .unwrap();
    let arena_early = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "p1_early_2024",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-05",
            end_date: "2024-01-24",
            ..Default::default()
        })
        .unwrap();

    let seed_late = |name: &str, expr_toml: &str| {
        let checked = qsuite_factor::compile_expr(MarketDomain::CnA, expr_toml).unwrap();
        let out = store
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some(name),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena_late.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            })
            .unwrap();
        match out {
            CreateFactorOutcome::Created { factor } => factor,
            other => panic!("expected Created, got {other:?}"),
        }
    };

    let expr_qf = "[steps]\noutput = 'close'";
    let expr_corr = "[steps]\noutput = 'open'";
    let expr_acc = "[steps]\noutput = 'to_raw_number(volume)'";
    let expr_null = "[steps]\noutput = 'ts_ret(close, 2)'";
    let expr_base = "[steps]\noutput = 'low'";

    let f_qf = seed_late("late_qf", expr_qf);
    let f_corr = seed_late("late_corr", expr_corr);
    let f_acc = seed_late("late_acc", expr_acc);
    assert_eq!(f_qf.discovery_end_date.as_deref(), Some("2026-12-04"));
    assert_eq!(f_corr.discovery_end_date.as_deref(), Some("2026-12-04"));
    assert_eq!(f_acc.discovery_end_date.as_deref(), Some("2026-12-04"));

    let c_null = qsuite_factor::compile_expr(MarketDomain::CnA, expr_null).unwrap();
    let f_null = match store
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some("manual_null_prior"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_null,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        other => panic!("expected Created, got {other:?}"),
    };
    assert_eq!(f_null.discovery_end_date, None);

    // Seed an accepted base factor in arena_early so we can trigger a TooCorrelated reserve (corr=0.82 < 0.92).
    let kernel_seed = isolated_kernel(&data, 1);
    let cfg_seed_raw = r#"
[llm]
endpoint = "http://localhost"
model = "mock"
[eval]
start_date = "2024-01-05"
end_date = "2024-01-24"
universe = "all-stock"
benchmark = "000300.SH"
min_list_days = 0
neutralize = "none"
exec_price = "open"
truncation = 0.25
[quality_gate]
auto_flip_sign = false
min_coverage_ratio = 0.0
min_ic_periods = 3
min_rank_ic_mean = 0.0
min_rank_ic_ann_ir = -100.0
min_rank_ic_t_stat = -100.0
min_monotonicity_corr = -1.0
min_ir = -100.0
min_fitness = -100.0
min_margin_bps = -1000000.0
min_positive_year_ratio = 0.0
max_single_year_pnl_share = 1.0
[dedup_gate]
max_abs_rank_corr = 0.70
sample_days = 10
allow_replace = false
[budget]
max_rounds = 1
"#;
    let cfg_seed = MineConfig::parse_toml(cfg_seed_raw).unwrap();
    let prov_seed = MockProvider::new(vec![json!({
        "candidates": [candidate(expr_base, &[])]
    })]);
    let mut seed_miner = MineOrchestrator::new(
        &store,
        cfg_seed.clone(),
        cfg_seed_raw.into(),
        Arc::new(AtomicBool::new(false)),
        qsuite_mining::LocalComputeBackend::new(kernel_seed),
    )
    .with_mining_arena_id(arena_early.id);
    let seed_sum = seed_miner.run(&prov_seed, None, None).unwrap();
    assert_eq!(seed_sum.total_accepted, 1);
    let base_id = store
        .list_mining_arena_factors(&arena_early.id.to_string(), &Default::default())
        .unwrap()
        .items[0]
        .factor_id;

    // 1. QualityFailed reserve in arena_early: passes panel health + near-miss IC/t-stat, fails Gate 1 (min_fitness=100).
    let qf_raw = cfg_seed_raw.replace("min_fitness = -100.0", "min_fitness = 100.0");
    let qf_cfg = MineConfig::parse_toml(&qf_raw).unwrap();
    struct ReserveMockBackend {
        inner: qsuite_mining::LocalComputeBackend,
        mode: &'static str,
        conflict_base_id: i64,
    }
    impl qsuite_mining::ComputeBackend for ReserveMockBackend {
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
                    let ComputeResponse::CandidatesEvaluated(mut out) = self
                        .inner
                        .execute(ComputeRequest::EvalCandidates(batch), stop)?
                    else {
                        panic!("expected CandidatesEvaluated");
                    };
                    if self.mode == "qf_reserve" {
                        for item in &mut out.items {
                            if let Ok(Some(q)) = &mut item.evaluation {
                                q.verdict.passed = false;
                                q.verdict.failures = vec![QualityFailure::LowFitness];
                                q.fingerprint = None;
                                q.health = SignalHealthSummary {
                                    valid_days: 20,
                                    coverage_ratio: 0.95,
                                    max_tie_ratio: 0.05,
                                    rank_autocorr_1d: Some(0.5),
                                    max_pos_rank_ic: 0.05,
                                    max_pos_rank_ic_t_stat: 3.5,
                                    max_abs_rank_ic: 0.05,
                                    max_abs_rank_ic_t_stat: 3.5,
                                };
                            }
                        }
                    }
                    Ok(ComputeResponse::CandidatesEvaluated(out))
                }
                ComputeRequest::ExactDedup(batch) if self.mode == "corr_reserve" => {
                    let mut hist = BTreeMap::new();
                    for c in &batch.candidates {
                        // 0.82 >= 0.70 (TooCorrelated) and < 0.92 (should_persist_correlated_reserve == true).
                        hist.insert(c.candidate_pos, vec![(self.conflict_base_id, 0.82)]);
                    }
                    Ok(ComputeResponse::DedupCompleted(ExactDedupOutput {
                        historical_conflicts_by_pos: hist,
                        ..Default::default()
                    }))
                }
                other => self.inner.execute(other, stop),
            }
        }
        fn execute_screen_stream(
            &mut self,
            req: qsuite_worker_proto::LogicalScreenRequest,
            provider: &dyn qsuite_worker_proto::ScreenShardProvider,
            stop: &AtomicBool,
            on_chunk: &mut qsuite_worker_proto::ScreenChunkCallback<'_>,
        ) -> Result<(), LlmError> {
            if self.mode == "corr_reserve" {
                let matches = vec![
                    vec![qsuite_worker_proto::CoarseMatchWire {
                        id: self.conflict_base_id,
                        approx_abs_corr: 0.82,
                        approx_corr: 0.82,
                    }];
                    req.candidates.len()
                ];
                let _ = on_chunk(qsuite_worker_proto::LogicalScreenChunk {
                    shard_id: 0,
                    target_revision: 0,
                    candidate_range: 0..req.candidates.len(),
                    comparisons: req.candidates.len() as u64,
                    matches,
                });
                return Ok(());
            }
            self.inner
                .execute_screen_stream(req, provider, stop, on_chunk)
        }
    }

    let prov_qf = MockProvider::new(vec![json!({
        "candidates": [candidate(expr_qf, &[])]
    })]);
    let mut miner_qf = MineOrchestrator::new(
        &store,
        qf_cfg,
        qf_raw,
        Arc::new(AtomicBool::new(false)),
        ReserveMockBackend {
            inner: qsuite_mining::LocalComputeBackend::new(isolated_kernel(&data, 1)),
            mode: "qf_reserve",
            conflict_base_id: base_id,
        },
    )
    .with_mining_arena_id(arena_early.id);
    let qf_sum = miner_qf.run(&prov_qf, None, None).unwrap();
    assert_eq!(qf_sum.total_accepted, 0);
    let qf_attempts = store.list_mining_attempts(qf_sum.run_id).unwrap();
    assert_eq!(qf_attempts[0].outcome, MiningOutcome::QualityFailed);
    assert_eq!(qf_attempts[0].factor_id, Some(f_qf.id));
    let qf_in_early = store
        .get_factor_in_arena(arena_early.id, &f_qf.id.to_string())
        .unwrap();
    assert_eq!(qf_in_early.status, FactorStatus::Rejected);
    assert_eq!(
        store
            .get_global_factor(&f_qf.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2026-12-04"),
        "QualityFailed reserve in early arena must NOT tighten global discovery_end_date"
    );

    // 2. TooCorrelated reserve in arena_early (corr=0.82 < 0.92): persisted as rejected reserve,
    //    must NOT tighten global discovery_end_date.
    let prov_corr = MockProvider::new(vec![json!({
        "candidates": [candidate(expr_corr, &[])]
    })]);
    let mut miner_corr = MineOrchestrator::new(
        &store,
        cfg_seed.clone(),
        cfg_seed_raw.into(),
        Arc::new(AtomicBool::new(false)),
        ReserveMockBackend {
            inner: qsuite_mining::LocalComputeBackend::new(isolated_kernel(&data, 1)),
            mode: "corr_reserve",
            conflict_base_id: base_id,
        },
    )
    .with_mining_arena_id(arena_early.id);
    let corr_sum = miner_corr.run(&prov_corr, None, None).unwrap();
    assert_eq!(corr_sum.total_accepted, 0);
    let corr_attempts = store.list_mining_attempts(corr_sum.run_id).unwrap();
    assert_eq!(corr_attempts[0].outcome, MiningOutcome::TooCorrelated);
    assert_eq!(corr_attempts[0].factor_id, Some(f_corr.id));
    let corr_in_early = store
        .get_factor_in_arena(arena_early.id, &f_corr.id.to_string())
        .unwrap();
    assert_eq!(corr_in_early.status, FactorStatus::Rejected);
    assert_eq!(
        store
            .get_global_factor(&f_corr.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2026-12-04"),
        "TooCorrelated reserve in early arena must NOT tighten global discovery_end_date"
    );

    // 3. Genuine Accepted admission in early arena DOES tighten f_acc to 2024-01-24,
    //    while manual NULL prior f_null stays NULL.
    let arena_early_accept = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "p1_early_accept_2024",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-05",
            end_date: "2024-01-24",
            ..Default::default()
        })
        .unwrap();
    let mut acc_cfg = cfg_seed.clone();
    acc_cfg.quality_gate.auto_flip_sign = true;
    acc_cfg.dedup_gate.max_abs_rank_corr = 0.9999;
    let acc_raw = toml::to_string(&acc_cfg).unwrap();
    let prov_acc = MockProvider::new(vec![json!({
        "candidates": [candidate(expr_acc, &[]), candidate(expr_null, &[])]
    })]);
    let mut miner_acc = MineOrchestrator::new(
        &store,
        acc_cfg,
        acc_raw,
        Arc::new(AtomicBool::new(false)),
        ReserveMockBackend {
            inner: qsuite_mining::LocalComputeBackend::new(isolated_kernel(&data, 1)),
            mode: "normal",
            conflict_base_id: base_id,
        },
    )
    .with_mining_arena_id(arena_early_accept.id);
    let acc_sum = miner_acc.run(&prov_acc, None, None).unwrap();
    assert_eq!(acc_sum.total_accepted, 2);
    assert_eq!(
        store
            .get_global_factor(&f_acc.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2024-01-24"),
        "Accepted admission in early arena must tighten global discovery_end_date"
    );
    assert_eq!(
        store
            .get_global_factor(&f_null.id.to_string())
            .unwrap()
            .discovery_end_date,
        None,
        "Manual NULL watermark must remain NULL even after Accepted admission"
    );
}

#[test]
fn p2_stored_equiv_verbose_spelling_not_rejected_as_too_complex_and_flip_still_blocked() {
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse};
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = pooled_store(tmp.0.join("factors.db"));
    let arena_late = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "p2_late_2026",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2026-12-04",
            ..Default::default()
        })
        .unwrap();
    let arena_early = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "p2_early_2024",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-05",
            end_date: "2024-01-24",
            ..Default::default()
        })
        .unwrap();

    // Arena 1 stores a verbose spelling (depth=6, nodes=6) that is oriented-algebraically
    // equivalent to concise `to_raw_number(volume)` (depth=2, nodes=2).
    let verbose_toml = "[steps]\noutput = '-(neg(-(neg(to_raw_number(volume)))))'";
    let concise_toml = "[steps]\noutput = 'to_raw_number(volume)'";
    let verbose_checked = qsuite_factor::compile_expr(MarketDomain::CnA, verbose_toml).unwrap();
    let concise_checked = qsuite_factor::compile_expr(MarketDomain::CnA, concise_toml).unwrap();
    assert_eq!(
        verbose_checked.oriented_canonical_hash,
        concise_checked.oriented_canonical_hash
    );
    assert_ne!(verbose_checked.expr_hash, concise_checked.expr_hash);

    let f_late = match store
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some("verbose_late"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &verbose_checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: Some("m1"),
                arena_id: arena_late.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        other => panic!("expected Created, got {other:?}"),
    };
    assert_eq!(f_late.discovery_end_date.as_deref(), Some("2026-12-04"));

    // Arena 2 sets strict complexity_gate (max_ast_nodes=4, max_ast_depth=2):
    // - `concise_toml` (depth=2, nodes=2) passes, rebinds to `verbose_toml` (depth=6, nodes=6),
    //   and MUST still be Accepted (NOT ComplexityExceeded) and tighten watermark to 2024-12-31.
    // - `flip_toml` (`-to_raw_number(volume)` has depth=3, or `-ts_mean(close, 2)` -> own sign-flip
    //   exceeds max_ast_depth=2) MUST still be rejected as ComplexityExceeded!
    let flip_candidate_toml = "[steps]\noutput = 'cs_rank(close)'";
    let raw = r#"
[llm]
endpoint = "http://localhost"
model = "mock"
[eval]
start_date = "2024-01-05"
end_date = "2024-01-24"
universe = "all-stock"
benchmark = "000300.SH"
min_list_days = 0
neutralize = "none"
exec_price = "open"
truncation = 0.25
[complexity_gate]
max_ast_nodes = 4
max_ast_depth = 2
[quality_gate]
auto_flip_sign = true
min_coverage_ratio = 0.0
min_ic_periods = 3
min_rank_ic_mean = 0.0
min_rank_ic_ann_ir = -100.0
min_rank_ic_t_stat = -100.0
min_monotonicity_corr = -1.0
min_ir = -100.0
min_fitness = -100.0
min_margin_bps = -1000000.0
min_positive_year_ratio = 0.0
max_single_year_pnl_share = 1.0
[dedup_gate]
max_abs_rank_corr = 0.9999
sample_days = 10
allow_replace = false
[budget]
max_rounds = 1
"#;

    // Force `flip_candidate_toml` to undergo auto_flip_sign (`neg(cs_rank(close))`, depth=3 > 2),
    // while `concise_toml` stays unflipped (depth=2 <= 2) and rebinds to `verbose_toml`.
    struct FlipOneBackend {
        inner: qsuite_mining::LocalComputeBackend,
        flip_expr: String,
    }
    impl qsuite_mining::ComputeBackend for FlipOneBackend {
        fn manifest_id(&self) -> Option<String> {
            self.inner.manifest_id()
        }
        fn execute(
            &mut self,
            mut req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            if let ComputeRequest::EvalCandidates(ref mut batch) = req {
                let mut flipped_keys = Vec::new();
                for item in &mut batch.items {
                    if item.expr_toml == self.flip_expr && batch.quality_gate.auto_flip_sign {
                        let flipped =
                            qsuite_worker_proto::negate_factor_toml(&item.expr_toml).unwrap();
                        flipped_keys.push((item.key_id, item.expr_toml.clone(), flipped.clone()));
                        item.expr_toml = flipped;
                    }
                }
                let mut fixed_gate_batch = batch.clone();
                if !flipped_keys.is_empty() {
                    fixed_gate_batch.quality_gate.auto_flip_sign = false;
                }
                let ComputeResponse::CandidatesEvaluated(mut out) = self
                    .inner
                    .execute(ComputeRequest::EvalCandidates(fixed_gate_batch), stop)?
                else {
                    panic!("expected CandidatesEvaluated");
                };
                for (key_id, orig, _flipped) in flipped_keys {
                    if let Some(res) = out.items.iter_mut().find(|it| it.key_id == key_id) {
                        res.unflipped_toml = Some(orig);
                    }
                }
                return Ok(ComputeResponse::CandidatesEvaluated(out));
            }
            self.inner.execute(req, stop)
        }
    }

    let cfg = MineConfig::parse_toml(raw).unwrap();
    let provider = MockProvider::new(vec![json!({
        "candidates": [
            candidate(concise_toml, &[]),
            candidate(flip_candidate_toml, &[])
        ]
    })]);
    let mut miner = MineOrchestrator::new(
        &store,
        cfg,
        raw.into(),
        Arc::new(AtomicBool::new(false)),
        FlipOneBackend {
            inner: qsuite_mining::LocalComputeBackend::new(isolated_kernel(&data, 1)),
            flip_expr: flip_candidate_toml.into(),
        },
    )
    .with_mining_arena_id(arena_early.id);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.total_accepted, 1);

    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(
        attempts[0].outcome,
        MiningOutcome::Accepted,
        "concise candidate rebound to verbose stored equiv must be Accepted"
    );
    assert_eq!(attempts[0].factor_id, Some(f_late.id));
    assert_eq!(
        attempts[1].outcome,
        MiningOutcome::ComplexityExceeded,
        "candidate whose own sign-flip exceeds max_ast_depth must remain ComplexityExceeded"
    );
    assert_eq!(
        store
            .get_global_factor(&f_late.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2024-01-24")
    );
}

#[test]
fn p2_crypto_stored_equiv_rebinds_and_tightens_watermark() {
    use qsuite_eval::{TimeSeriesEvalMetrics, TimeSeriesEvalReport, TimeSeriesPositionMode};
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse};

    struct CryptoEquivBackend;
    impl qsuite_mining::ComputeBackend for CryptoEquivBackend {
        fn manifest_id(&self) -> Option<String> {
            None
        }
        fn execute(
            &mut self,
            req: ComputeRequest,
            _stop: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            let ComputeRequest::EvalCryptoFactor(eval_req) = req else {
                return Err(LlmError::Config("unexpected non-crypto request".into()));
            };
            let checked = qsuite_factor::compile_expr(MarketDomain::Crypto, &eval_req.spec_toml)
                .map_err(|e| LlmError::Config(e.to_string()))?;
            let end_ms = eval_req.eval_config.end_time_ms.unwrap();
            let eval_config_hash = qsuite_eval::time_series_eval_config_hash(
                &checked.expr_hash,
                &eval_req.instruments,
                &eval_req.eval_config,
                end_ms,
            )
            .map_err(|e| LlmError::Config(e.to_string()))?;
            let report = TimeSeriesEvalReport {
                expr_hash: checked.expr_hash,
                eval_config_hash,
                interval: eval_req.eval_config.interval.to_string(),
                instruments: eval_req.instruments,
                position_mode: TimeSeriesPositionMode::LongShort,
                exec_price: Some(eval_req.eval_config.exec_price),
                fee_bps: eval_req.eval_config.fee_bps,
                start_time_ms: eval_req.eval_config.start_time_ms,
                end_time_ms: end_ms,
                data_cutoff_time_ms: end_ms,
                metrics: TimeSeriesEvalMetrics {
                    bars: 720,
                    days: 30.0,
                    total_net_return: 0.35,
                    total_gross_return: 0.40,
                    total_funding_drag: 0.01,
                    total_fee_drag: 0.04,
                    ann_net_return: 1.2,
                    net_sharpe: Some(2.1),
                    gross_sharpe: Some(2.2),
                    net_sortino: Some(2.3),
                    net_calmar: Some(2.5),
                    max_drawdown: 0.08,
                    max_dd_duration_days: 4.0,
                    profit_factor: Some(1.6),
                    net_bps_per_turnover: Some(8.0),
                    daily_turnover: 0.4,
                    long_net_sharpe: Some(2.1),
                    long_net_return: 0.20,
                    short_net_sharpe: Some(2.1),
                    short_net_return: 0.15,
                    benchmark_net_return: 0.10,
                    excess_vs_hodl: 0.25,
                    positive_subperiod_ratio: 0.8,
                    worst_subperiod_sharpe: Some(0.5),
                    active_exposure_ratio: 0.75,
                    valid_coverage_ratio: 0.95,
                    first_valid_time_ms: Some(eval_req.eval_config.start_time_ms),
                    signal_half_life_bars: Some(12.0),
                    bankrupted: false,
                    bankruptcy_time_ms: None,
                },
                subperiods: Vec::new(),
                daily_curve: Vec::new(),
            };
            Ok(ComputeResponse::CryptoFactorEvaluated(Box::new(report)))
        }
    }

    let tmp = Temp::new();
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_late = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_late_2026",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2026-12-04",
            ..Default::default()
        })
        .unwrap();
    let arena_early = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_early_2024",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();

    let verbose_toml = "[steps]\noutput = '-(neg(-(neg(to_raw_number(volume)))))'";
    let concise_toml = "[steps]\noutput = 'to_raw_number(volume)'";
    let verbose_checked = qsuite_factor::compile_expr(MarketDomain::Crypto, verbose_toml).unwrap();
    let concise_checked = qsuite_factor::compile_expr(MarketDomain::Crypto, concise_toml).unwrap();
    assert_eq!(
        verbose_checked.oriented_canonical_hash,
        concise_checked.oriented_canonical_hash
    );
    assert_ne!(verbose_checked.expr_hash, concise_checked.expr_hash);

    let f_late = match store
        .create_factor(CreateFactorCmd {
            market: MarketDomain::Crypto,
            name: Some("crypto_verbose_late"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &verbose_checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: Some("m1"),
                arena_id: arena_late.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        other => panic!("expected Created, got {other:?}"),
    };
    assert_eq!(f_late.discovery_end_date.as_deref(), Some("2026-12-04"));

    let raw = r#"
[llm]
endpoint = "http://localhost"
model = "mock"
[eval]
start_date = "2024-01-01"
end_date = "2024-12-31"
universe = "BTCUSDT-PERP.BINANCE"
benchmark = "BTCUSDT.BINANCE"
min_list_days = 0
neutralize = "none"
exec_price = "open"
[complexity_gate]
max_ast_nodes = 4
max_ast_depth = 2
[quality_gate]
auto_flip_sign = false
[budget]
max_rounds = 1
max_candidates = 2
"#;
    let config = MineConfig::deserialize_toml(raw).unwrap();
    let provider = MockProvider::new(vec![json!({
        "candidates": [candidate(concise_toml, &[])]
    })]);
    let mut miner = MineOrchestrator::new(
        &store,
        config,
        raw.into(),
        Arc::new(AtomicBool::new(false)),
        CryptoEquivBackend,
    )
    .with_mining_arena_id(arena_early.id);
    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.total_accepted, 1);

    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].outcome, MiningOutcome::Accepted);
    assert_eq!(attempts[0].factor_id, Some(f_late.id));
    assert_eq!(
        store
            .get_global_factor(&f_late.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2024-12-31")
    );
}
