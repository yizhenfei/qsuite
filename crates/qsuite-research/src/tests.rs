use crate::{FactorResearchExt, test_support::FactorResearchTestExt};
mod combine_cne5;
mod distributed_curation;
mod study_discovery;
use qsuite_eval::*;
use qsuite_factor_service::*;
use rusqlite::Connection;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Fixture {
    dir: PathBuf,
    store: FactorService,
}
impl Fixture {
    fn new() -> Self {
        let fixture = Self::empty();
        seed_test_study(&fixture.store, "test", false);
        fixture
    }
    fn empty() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "qsuite-research-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        Self {
            store: FactorService::open_pool_default(dir.join("factors.db")).unwrap(),
            dir,
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
fn expression(store: &FactorService, raw: &str, source: FactorSource) -> i64 {
    let expr_toml = format!("[steps]\noutput = '{raw}'");
    let checked = qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, &expr_toml).unwrap();
    let id = match source {
        FactorSource::Manual | FactorSource::Combine => {
            match store.create_factor(CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: DuplicatePolicy::RejectExisting,
            }) {
                Ok(CreateFactorOutcome::Created { factor })
                | Ok(CreateFactorOutcome::ReusedExisting { factor, .. }) => factor.id,
                Err(FactorServiceError::DuplicateFactor {
                    equivalence:
                        qsuite_factor::ExprEquivalence::OrientedAlgebraic
                        | qsuite_factor::ExprEquivalence::RankWrapper,
                    ..
                }) => {
                    // Curation tests deliberately seed pre-v31 algebraically equivalent rows.
                    store
                        .write_tx(|tx| {
                            tx.execute(
                                "INSERT INTO factors(market,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                                 VALUES('cn_a','expr',?1,?2,?3,?4,'manual','2025-01-01','2025-01-01')",
                                rusqlite::params![
                                    checked.expr_toml,
                                    checked.expr_hash,
                                    checked.canonical_hash,
                                    checked.oriented_canonical_hash,
                                ],
                            )?;
                            let id = tx.last_insert_rowid();
                            tx.execute(
                                "INSERT INTO factor_expr_analysis(expr_hash,analysis_version,warmup_days)
                                 VALUES(?1,?2,?3)
                                 ON CONFLICT(expr_hash,analysis_version) DO UPDATE SET warmup_days=excluded.warmup_days",
                                rusqlite::params![
                                    checked.expr_hash,
                                    qsuite_factor_service::EXPR_ANALYSIS_VERSION,
                                    checked.warmup_days as i64,
                                ],
                            )?;
                            Ok(id)
                        })
                        .unwrap()
                }
                Err(e) => panic!("create_factor failed unexpectedly: {e:?}"),
            }
        }
        FactorSource::Llm | FactorSource::Gp | FactorSource::Gru => {
            let mined_src = match source {
                FactorSource::Gp => MinedFactorSource::Gp,
                FactorSource::Gru => MinedFactorSource::Gru,
                _ => MinedFactorSource::Llm,
            };
            let arena_id = store
                .list_mining_arenas(&ListMiningArenasQuery::default())
                .unwrap()
                .items
                .into_iter()
                .next()
                .map(|r| r.arena.id)
                .unwrap_or_else(|| {
                    store
                        .create_mining_arena(CreateMiningArenaInput {
                            market: "cn_a",
                            bar_interval: "1d",
                            fee_bps: 0.0,
                            name: "research_test_arena",
                            description: "",
                            universe: "all-stock",
                            benchmark: "000300.SH",
                            min_list_days: 60,
                            neutralize: "sector",
                            exec_price: "open",
                            start_date: "2020-01-01",
                            end_date: "2025-12-31",
                            ..Default::default()
                        })
                        .unwrap()
                        .id
                });
            match store
                .create_factor(CreateFactorCmd {
                    market: qsuite_core::MarketDomain::CnA,
                    name: None,
                    description: None,
                    definition: FactorDefinition::Expr {
                        checked: &checked,
                        parents: &[],
                    },
                    origin: FactorCreateOrigin::Mined {
                        source: mined_src,
                        source_model: None,
                        arena_id,
                    },
                    on_duplicate: DuplicatePolicy::ReuseOriented,
                })
                .unwrap()
            {
                CreateFactorOutcome::Created { factor }
                | CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
            }
        }
    };
    let study_id = store.resolve_study(None).unwrap().id;
    let origin = if source == FactorSource::Manual {
        StudyFactorOrigin::Manual
    } else {
        StudyFactorOrigin::Mined
    };
    store.attach_factor_to_study(study_id, id, origin).unwrap();
    id
}
fn binding(phase_kind: PhaseKind, segment_seq: i32) -> StudyPhaseBinding {
    StudyPhaseBinding {
        phase_kind,
        segment_seq,
    }
}
fn test_segments() -> [StudySegmentInput; 2] {
    [
        StudySegmentInput {
            name: "train".into(),
            start_date: "2020-01-01".into(),
            end_date: Some("2025-12-31".into()),
        },
        StudySegmentInput {
            name: "combine".into(),
            start_date: "2026-01-01".into(),
            end_date: None,
        },
    ]
}
fn study_input<'a>(
    name: &'a str,
    segments: &'a [StudySegmentInput],
    phases: &'a [StudyPhaseBinding],
) -> CreateStudyInput<'a> {
    CreateStudyInput {
        market: "cn_a",
        bar_interval: "1d",
        fee_bps: 0.0,
        name,
        description: "",
        universe: "all-stock",
        benchmark: "000300.SH",
        min_list_days: 60,
        neutralize: "sector",
        exec_price: "open",
        segments,
        phases,
        ignore_discovery_watermark: false,
        holdout_policy: HoldoutCombinePolicy::default(),
        set_default: false,
    }
}
fn seed_test_study(store: &FactorService, name: &str, split: bool) -> StudyRecord {
    let mut segments = test_segments().to_vec();
    if !split {
        segments.truncate(1);
        segments[0].end_date = None;
    }
    store
        .create_study(study_input(
            name,
            &segments,
            &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, if split { 2 } else { 1 }),
            ],
        ))
        .unwrap()
}
fn assert_fk(db: &Connection) {
    assert!(
        !db.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}
fn create_manual_in_study(
    store: &FactorService,
    study_id: i64,
    name: Option<&str>,
    expr_toml: &str,
) -> FactorRecord {
    let checked = qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, expr_toml).unwrap();
    let id = match store
        .create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    store
        .attach_factor_to_study(study_id, id, StudyFactorOrigin::Manual)
        .unwrap()
}
fn curation_market(f: &Fixture) -> qsuite_data_engine::DataEngine {
    use qsuite_core::*;
    let store = qsuite_store::DataStore::new(f.dir.join("market"));
    let dates: Vec<_> = (1..=25)
        .map(|d| TradeDate::from_ymd(2024, 1, d).unwrap())
        .collect();
    let listed = "2020-01-01".parse().unwrap();
    let mut securities =
        vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Index", listed, None).unwrap()];
    let mut bars = Vec::new();
    for i in 0..40u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        let j = i.min(39 - i);
        for (t, &trade_date) in dates.iter().enumerate() {
            let t = t as u32;
            let open = 10000 + 20 * j * t + (t * 13 + j * 23) % 83;
            let close = 10020 + 100 * j + (t * t + 17 * i + 13 * t * i) % 151;
            let volume = 1000 + (i * 19 + 3) % 41 * 30 + (t * t + 7 * t * i) % 89;
            bars.push(DailyBar {
                security_id: id,
                trade_date,
                open: open.into(),
                high: 30000.into(),
                low: (5000 + i).into(),
                close: close.into(),
                pre_close: open.into(),
                volume: volume.into(),
                amount: (volume * close).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    store
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once("1990-12-19".parse().unwrap())
                    .chain(dates)
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    store.publish_security_info(&securities).unwrap();
    store
        .publish_market_tables(&[], &[(2024, bars)].into(), true)
        .unwrap();
    qsuite_data_engine::DataEngine::new(store)
}
fn curated(store: &FactorService, id: i64) -> FactorCurationRecord {
    store.get_factor_curation(&id.to_string()).unwrap().unwrap()
}
#[test]
fn curation_checkpoints_survive_pause_and_resume_with_flat_pointers() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(2);
    let ids = [
        "close",
        "high",
        "cs_rank(close)",
        "close + low",
        "cs_rank(cs_rank(close))",
    ]
    .map(|raw| expression(s, raw, FactorSource::Manual));
    let snapshot = || {
        ids.map(|id| {
            let record = curated(s, id);
            if let Some(rep) = record.canonical_factor_id {
                assert_eq!(curated(s, rep).canonical_factor_id, Some(rep));
            }
            (
                record.verdict,
                record.canonical_factor_id,
                record.canonical_corr.map(f64::to_bits),
            )
        })
    };
    let full = CurateOptions {
        mode: CurationRunMode::FullRebuild,
        ..Default::default()
    };
    s.curate_factors(&mut data, Some(&pool), &full).unwrap();
    let expected = snapshot();
    let stop = Arc::new(AtomicBool::new(false));
    let options = CurateOptions {
        batch_size: Some(2),
        stop: Some(stop.clone()),
        ..full.clone()
    };
    let error = s
        .curate_factors_with_progress(
            &mut data,
            Some(&pool),
            &options,
            Some(&mut |p| {
                assert_eq!(p.batch_scanned, 2);
                assert_eq!(p.total_remaining_at_start, 5);
                let run = s.curation_stats().unwrap().active_run.unwrap();
                assert_eq!(run.scanned_count, 2);
                assert_eq!(run.detail, p.detail_delta);
                assert!(
                    run.anchor_config
                        .stock
                        .as_ref()
                        .and_then(|s| s.fp_config_hash.as_deref())
                        .is_some_and(|h| !h.is_empty())
                );
                stop.store(true, Ordering::Release);
            }),
        )
        .unwrap_err();
    assert_eq!(error, FactorServiceError::Interrupted("paused".into()));
    let stats = s.curation_stats().unwrap();
    assert_eq!((stats.curated_factors, stats.pending_factors), (2, 3));
    assert!(stats.active_run.is_none());
    let failed = &s.list_curation_runs(1).unwrap()[0];
    assert_eq!(failed.status, CurationRunStatus::Failed);
    assert_eq!(failed.scanned_count, 2);
    let resumed = s
        .curate_factors(&mut data, Some(&pool), &CurateOptions::default())
        .unwrap();
    assert_eq!(resumed.scanned_count, 3);
    assert_eq!(snapshot(), expected);
    let dry = CurateOptions {
        dry_run: true,
        drain: Some(Arc::new(AtomicBool::new(true))),
        batch_size: Some(1),
        ..full
    };
    assert_eq!(
        s.curate_factors(&mut data, Some(&pool), &dry).unwrap_err(),
        FactorServiceError::Interrupted("drain_requested".into())
    );
    assert_eq!(snapshot(), expected);
    assert_eq!(s.list_curation_runs(1).unwrap()[0].id, resumed.id);
}

#[test]
fn curation_drain_after_static_rejections_preserves_pending_overrides() {
    use std::sync::{Arc, atomic::AtomicBool};
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(1);
    let kept = expression(s, "close", FactorSource::Manual);
    let invalid = expression(s, "high", FactorSource::Manual);
    s.set_curation_override(&kept.to_string(), Some(CurationOverride::ForceKeep))
        .unwrap();
    s.curate_factors(&mut data, Some(&pool), &CurateOptions::default())
        .unwrap();
    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "UPDATE factors SET expr_toml='broken' WHERE id=?",
        [invalid],
    )
    .unwrap();
    let options = CurateOptions {
        mode: CurationRunMode::FullRebuild,
        drain: Some(Arc::new(AtomicBool::new(true))),
        ..Default::default()
    };
    let err = s
        .curate_factors_with_progress(
            &mut data,
            Some(&pool),
            &options,
            Some(&mut |p| {
                assert_eq!(p.stage, "校验公式静态结构");
                assert_eq!((p.batch_scanned, p.batch_low_quality), (1, 1));
                assert_eq!(p.detail_delta["mixed_invalid"], 1);
                assert_eq!(curated(s, invalid).verdict, CurationVerdict::MixedInvalid);
                let pending = curated(s, kept);
                assert_eq!(pending.manual_override, Some(CurationOverride::ForceKeep));
                assert_eq!(pending.curation_version, 0);
                assert!(pending.fp_config_hash.is_none());
                assert!(
                    !db.prepare("SELECT 1 FROM factor_fingerprints WHERE factor_id=?")
                        .unwrap()
                        .exists([kept])
                        .unwrap()
                );
            }),
        )
        .unwrap_err();
    assert_eq!(
        err,
        FactorServiceError::Interrupted("drain_requested".into())
    );
    let partial = &s.list_curation_runs(1).unwrap()[0];
    assert_eq!(partial.scanned_from_id, invalid);
    assert_eq!(partial.scanned_to_id, invalid);
    assert_eq!(partial.low_quality_count, 1);
    let resumed = s
        .curate_factors(
            &mut data,
            Some(&pool),
            &CurateOptions {
                reset_before_run: Some(false),
                drain: None,
                ..options
            },
        )
        .unwrap();
    assert_eq!(resumed.scanned_count, 1);
    assert_eq!(resumed.kept_count, 1);
    assert_eq!(s.curation_stats().unwrap().pending_factors, 0);
}

#[test]
fn curate_factors_conservative_pure_x_directed_funnel_and_flat_pointers() {
    use CurationVerdict::*;
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(2);
    let opts = CurateOptions::default();
    let neg_rank = expression(s, "-cs_rank(close)", FactorSource::Llm);
    let child = expression(s, "cs_rank(cs_rank(close))", FactorSource::Llm);
    s.curate_factors(&mut data, Some(&pool), &opts).unwrap();
    assert_eq!(curated(s, neg_rank).verdict, Keep);
    assert_eq!(curated(s, child).verdict, Keep);
    let manual = |expr| expression(s, expr, FactorSource::Manual);
    let clean = manual("close");
    let neg_clean = manual("-close");
    let a = manual("ts_corr(close,volume,3)");
    let b = manual("ts_corr(volume,close,3)");
    let rank = manual("cs_rank(close)");
    let sparse = manual("ts_mean(close,60)");
    let ties = manual("high");
    let low_expr = manual("low");
    let near = manual("close + low");
    let dense1 = manual("cs_rank(close) + 0.6 * cs_rank(volume)");
    let dense2 = manual("cs_rank(close) + 1.3 * cs_rank(volume)");
    let run = s.curate_factors(&mut data, Some(&pool), &opts).unwrap();
    // Directed curation keeps opposite-sign factors distinct; rank wrappers are no longer
    // statically folded as `dup_rank_wrapper`, so same-sign rank transforms fold via
    // Stage 3 signed fingerprint screening (`corr >= 0.98`, `dup_near_identical`).
    assert_eq!(curated(s, clean).verdict, Keep);
    assert_eq!(curated(s, neg_clean).verdict, Keep);
    assert_eq!(curated(s, neg_rank).verdict, DupNearIdentical);
    assert_eq!(curated(s, neg_rank).canonical_factor_id, Some(neg_clean));
    assert!(
        curated(s, neg_rank)
            .canonical_corr
            .is_some_and(|r| r >= 0.98)
    );
    assert_eq!(curated(s, rank).verdict, DupNearIdentical);
    assert_eq!(curated(s, rank).canonical_factor_id, Some(clean));
    assert!(curated(s, rank).canonical_corr.is_some_and(|r| r >= 0.98));
    assert_eq!(curated(s, child).verdict, DupNearIdentical);
    assert_eq!(curated(s, child).canonical_factor_id, Some(clean));
    assert!(curated(s, child).canonical_corr.is_some_and(|r| r >= 0.98));
    assert_eq!(curated(s, a).verdict, Keep, "{run:?} {:?}", curated(s, a));
    assert_eq!(curated(s, b).verdict, DupAlgebraic);
    assert_eq!(curated(s, b).canonical_factor_id, Some(a));
    // Pure-X health checks still flag low coverage and degenerate ties, while removing empirical deadwood.
    assert_eq!(curated(s, sparse).verdict, LowCoverage);
    assert_eq!(curated(s, ties).verdict, DegenerateTies);
    assert_eq!(curated(s, low_expr).verdict, Keep);
    // Near-identical positive correlation (>= 0.98) folds to the higher-priority representative.
    assert_eq!(curated(s, near).verdict, DupNearIdentical);
    assert_eq!(curated(s, near).canonical_factor_id, Some(clean));
    assert!(curated(s, near).canonical_corr.is_some_and(|r| r >= 0.98));
    // Dense-param folding is removed.
    assert_eq!(curated(s, dense1).verdict, Keep);
    assert_eq!(curated(s, dense2).verdict, Keep);
    let db = Connection::open(s.path()).unwrap();
    assert!(
        !db.prepare("SELECT 1 FROM factor_fingerprints WHERE factor_id=?")
            .unwrap()
            .exists([neg_rank])
            .unwrap()
    );
    s.set_curation_override(&sparse.to_string(), Some(CurationOverride::ForceKeep))
        .unwrap();
    s.set_curation_override(&clean.to_string(), Some(CurationOverride::ForceSkip))
        .unwrap();
    let full = CurateOptions {
        mode: CurationRunMode::FullRebuild,
        ..opts
    };
    s.curate_factors(
        &mut data,
        Some(&pool),
        &CurateOptions {
            dry_run: true,
            ..full.clone()
        },
    )
    .unwrap();
    assert_eq!(curated(s, sparse).verdict, LowCoverage);
    s.curate_factors(&mut data, Some(&pool), &full).unwrap();
    assert_eq!(curated(s, sparse).verdict, Keep);
    assert_eq!(
        curated(s, sparse).manual_override,
        Some(CurationOverride::ForceKeep)
    );
    assert_eq!(
        curated(s, clean).manual_override,
        Some(CurationOverride::ForceSkip)
    );
    assert!(
        s.get_factor_full_detail(&clean.to_string())
            .unwrap()
            .curation
            .unwrap()
            .folded_dup_count
            > 0
    );
    assert_fk(&db);
}

#[test]
fn curate_factors_exempts_sparse_input_fields_without_writing_fingerprint() {
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(1);
    // `evt_forecast_pchg` has 0% coverage on the synthetic bar-only anchor market (< 10% threshold).
    let sparse_field_id = expression(s, "evt_forecast_pchg", FactorSource::Manual);
    let run = s
        .curate_factors(&mut data, Some(&pool), &CurateOptions::default())
        .unwrap();
    assert_eq!(run.kept_count, 1);
    let rec = curated(s, sparse_field_id);
    assert_eq!(rec.verdict, CurationVerdict::Keep);
    assert!(rec.fp_config_hash.is_none());
    let db = Connection::open(s.path()).unwrap();
    let fp_exists: bool = db
        .prepare("SELECT 1 FROM factor_fingerprints WHERE factor_id=?")
        .unwrap()
        .exists([sparse_field_id])
        .unwrap();
    assert!(!fp_exists);
}

#[test]
fn curate_factors_crypto_is_static_directed_and_isolated_from_cn_a() {
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(1);
    let cn_id = expression(s, "close", FactorSource::Manual);
    let mk_crypto = |raw: &str| {
        let expr_toml = format!("[steps]\noutput = '{raw}'");
        let checked =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, &expr_toml).unwrap();
        s.write_tx(|tx| {
            tx.execute(
                "INSERT INTO factors(market,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                 VALUES('crypto','expr',?1,?2,?3,?4,'manual','2025-01-01','2025-01-01')",
                rusqlite::params![
                    checked.expr_toml,
                    checked.expr_hash,
                    checked.canonical_hash,
                    checked.oriented_canonical_hash,
                ],
            )?;
            Ok(tx.last_insert_rowid())
        })
        .unwrap()
    };
    let c_pos = mk_crypto("close");
    let c_neg = mk_crypto("-close");
    let c_sum1 = mk_crypto("close + open");
    let c_sum2 = mk_crypto("open + close");

    let run = s
        .curate_factors(
            &mut data,
            Some(&pool),
            &CurateOptions {
                market: qsuite_core::MarketDomain::Crypto,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(run.market, "crypto");
    assert!(run.anchor_config.crypto.is_some());
    assert!(run.anchor_config.stock.is_none());
    assert_eq!(run.kept_count, 3);
    assert_eq!(run.dup_count, 1);
    assert_eq!(curated(s, c_pos).verdict, CurationVerdict::Keep);
    assert_eq!(curated(s, c_neg).verdict, CurationVerdict::Keep);
    assert_eq!(curated(s, c_sum1).verdict, CurationVerdict::Keep);
    assert_eq!(curated(s, c_sum2).verdict, CurationVerdict::DupAlgebraic);
    assert_eq!(curated(s, c_sum2).canonical_factor_id, Some(c_sum1));
    assert!(curated(s, c_pos).fp_config_hash.is_none());
    // CN-A factor must remain untouched by crypto curation.
    assert!(s.get_factor_curation(&cn_id.to_string()).unwrap().is_none());
    assert_eq!(
        s.curation_stats_for_market(Some(qsuite_core::MarketDomain::CnA))
            .unwrap()
            .pending_factors,
        1
    );
}

#[test]
fn seed_study_respects_curation_verdicts_asset_scope_time_firewall() {
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(2);
    let manual = |expr| expression(s, expr, FactorSource::Manual);
    let winner = manual("close");
    let dup = manual("cs_rank(close)");
    let low = manual("ts_mean(close,60)");
    let etf = manual("volume");
    let dead = manual("open");
    let similar = manual("close * 2");
    let ops_before_curate = qsuite_factor_service::fingerprint_control_plane_codec_ops();
    s.curate_factors(&mut data, Some(&pool), &CurateOptions::default())
        .unwrap();
    assert_eq!(
        qsuite_factor_service::fingerprint_control_plane_codec_ops(),
        ops_before_curate,
        "curate_factors must not encode/decode fingerprints on control plane"
    );
    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "UPDATE factor_curations SET asset_scope='etf_only',verdict='keep',canonical_factor_id=factor_id WHERE factor_id=?",
        [etf],
    )
    .unwrap();
    db.execute(
        "UPDATE factor_curations SET verdict='degenerate_ties',canonical_factor_id=NULL WHERE factor_id=?",
        [dead],
    )
    .unwrap();
    db.execute(
        "UPDATE factor_curations SET verdict='keep',canonical_factor_id=factor_id WHERE factor_id=?",
        [similar],
    )
    .unwrap();
    db.execute(
        "UPDATE factors SET discovery_end_date='2024-01-22' WHERE id=?",
        [similar],
    )
    .unwrap();
    let mut seed = |name: &str, end: &str| {
        let segments = [StudySegmentInput {
            name: "train".into(),
            start_date: "2024-01-03".into(),
            end_date: Some(end.into()),
        }];
        let phases = [binding(PhaseKind::FactorScreening, 1)];
        let mut input = study_input(name, &segments, &phases);
        input.neutralize = "none";
        input.min_list_days = 0;
        s.create_study(input).unwrap();
        s.seed_study(Some(name), &mut data, None, &StudySeedOptions::default())
            .unwrap()
    };
    let ops_before_seed = qsuite_factor_service::fingerprint_control_plane_codec_ops();
    let current = seed("current", "2024-01-25");
    assert_eq!(
        qsuite_factor_service::fingerprint_control_plane_codec_ops(),
        ops_before_seed,
        "seed_study must not encode/decode fingerprints on control plane"
    );
    assert_eq!(current.candidates_eligible, 2, "{current:?}");
    assert_eq!(current.synced_count, 2, "{current:?}");
    assert_eq!(current.evaluated_count, 2, "{current:?}");
    assert_eq!(current.synced_factor_ids, [winner, similar]);
    let cached = seed("cached", "2024-01-25");
    assert_eq!(cached.eval_cache_hits, 2);
    let past = seed("past", "2024-01-19");
    assert_eq!(past.candidates_eligible, 1);
    assert_eq!(past.synced_factor_ids, [winner]);
    assert_eq!(past.firewall_blocked_count, 1);
    for report in [&current, &past, &cached] {
        assert_eq!(report.synced_count, report.candidates_eligible);
        let id = report.synced_factor_ids[0];
        assert!(![dup, low, etf].contains(&id));
        assert!(db.prepare("SELECT 1 FROM study_factors sf JOIN study_segment_evals e USING(study_id,factor_id) JOIN factor_evals v ON v.id=e.eval_id AND v.factor_id=sf.factor_id WHERE sf.study_id=? AND sf.factor_id=? AND sf.status='evaluated' AND sf.origin='seeded' AND e.segment_seq=1").unwrap().exists([report.study_id,id]).unwrap());
    }
    assert_fk(&db);
}

#[test]
fn curation_run_recovery_and_sync_preserves_negative_ic() {
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let original = expression(s, "-close", FactorSource::Manual);
    let stale = s.start_curation_run(CurationRunMode::Incremental).unwrap();
    assert_eq!(s.recover_stale_curation_runs().unwrap(), 1);
    assert_eq!(
        s.get_curation_run(stale.id).unwrap().status,
        CurationRunStatus::Failed
    );
    let run = s.start_curation_run(CurationRunMode::Incremental).unwrap();
    let pool = ComputePool::new(2);
    let result = s
        .curate_factors(
            &mut data,
            Some(&pool),
            &CurateOptions {
                existing_run_id: Some(run.id),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(result.id, run.id);
    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: "2024-01-03".into(),
        end_date: None,
    }];
    let phases = [binding(PhaseKind::FactorScreening, 1)];
    let mut input = study_input("flip", &segments, &phases);
    input.neutralize = "none";
    input.min_list_days = 0;
    let study = s.create_study(input).unwrap();
    let result = s
        .seed_study(
            Some("flip"),
            &mut data,
            Some(&pool),
            &StudySeedOptions {
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(result.synced_count, 1);
    let id = result.synced_factor_ids[0];
    assert_eq!(id, original);
    let db = Connection::open(s.path()).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM factors", [], |r| r.get::<_, usize>(0))
            .unwrap(),
        1
    );
    assert_eq!(s.get_study_detail("flip").unwrap().pending_sync_count, 0);
    assert_eq!(
        s.seed_study(Some("flip"), &mut data, Some(&pool), &Default::default())
            .unwrap()
            .candidates_eligible,
        0
    );
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=?",
        [study.id],
    )
    .unwrap();
    db.execute("DELETE FROM factor_fingerprints WHERE factor_id=?", [id])
        .unwrap();
    let repaired = s
        .seed_study(Some("flip"), &mut data, Some(&pool), &Default::default())
        .unwrap();
    assert_eq!((repaired.synced_count, repaired.eval_cache_hits), (0, 1));
    assert_eq!(s.get_study_detail("flip").unwrap().accepted_expr_count, 1);
    assert!(
        db.prepare("SELECT 1 FROM factor_fingerprints WHERE factor_id=?")
            .unwrap()
            .exists([id])
            .unwrap()
    );
    db.execute(
        "UPDATE study_factors SET status='rejected' WHERE study_id=?",
        [study.id],
    )
    .unwrap();
    db.execute(
        "DELETE FROM study_segment_evals WHERE study_id=?",
        [study.id],
    )
    .unwrap();
    assert_eq!(
        s.seed_study(Some("flip"), &mut data, Some(&pool), &Default::default())
            .unwrap()
            .candidates_eligible,
        0
    );

    let record = s
        .get_factor_in_study(Some(study.id), &id.to_string())
        .unwrap();
    let spec = qsuite_factor::FactorSpec::parse_toml(record.expr_toml.as_deref().unwrap()).unwrap();
    let mut cfg = EvalConfig::new("2024-01-03".parse().unwrap());
    cfg.universe = UniverseSpec::AllStock;
    cfg.neutralize = Some(NeutralizeMode::None);
    cfg.min_list_days = 0;
    let actual = evaluate_factor_report(&mut data, &spec, &cfg).unwrap();
    assert_eq!(actual.expr_hash, record.expr_hash);
    assert!(actual.rank_ic.mean.is_some_and(|x| x.is_sign_negative()));
}
#[test]
fn seed_run_resumes_partial_batch_without_replacing_checkpoints_or_admitting_twice() {
    use StudySeedExecutionOutcome::*;
    use std::sync::atomic::AtomicBool;
    let f = Fixture::new();
    let store = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(2);
    let original = expression(store, "-close", FactorSource::Manual);
    for n in 1..=258 {
        expression(store, &format!("high * {n}"), FactorSource::Manual);
    }
    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: "2024-01-03".into(),
        end_date: None,
    }];
    let phases = [binding(PhaseKind::FactorScreening, 1)];
    let mut input = study_input("resume", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    let study = store.create_study(input).unwrap();
    let opts = StudySeedOptions { auto_curate: false };
    let run = store.create_study_seed_run(Some("resume"), &opts).unwrap();
    assert!(matches!(
        store.create_study_seed_run(Some("resume"), &opts),
        Err(qsuite_factor_service::FactorServiceError::Conflict(_))
    ));
    let db = Connection::open(store.path()).unwrap();
    db.execute_batch(
        "CREATE TRIGGER take_over_after_chunk AFTER UPDATE OF progress_done ON tasks
        WHEN NEW.progress_done > 0 BEGIN
        UPDATE study_seed_runs SET resume_count=resume_count+1 WHERE task_id=NEW.task_id;
        END;",
    )
    .unwrap();
    let stop = AtomicBool::new(false);
    let execute = |data: &mut qsuite_data_engine::DataEngine| {
        store
            .execute_study_seed_run(run.id, data, Some(&pool), Some(&stop))
            .unwrap()
    };
    assert!(matches!(execute(&mut data), Interrupted));
    let partial = store.get_study_seed_run(run.id).unwrap();
    assert_eq!(partial.phase, StudySeedRunPhase::Evaluating);
    assert_eq!(partial.evaluated_count, 256);
    assert_eq!(partial.candidates_total, 259);
    assert_eq!(partial.synced_count, 256);
    assert!(
        db.prepare("SELECT 1 FROM study_seed_run_items WHERE run_id=? AND factor_id=?")
            .unwrap()
            .exists([run.id, original])
            .unwrap()
    );
    db.execute_batch("DROP TRIGGER take_over_after_chunk;
        UPDATE study_seed_run_items SET updated_at='checkpoint';
        CREATE TRIGGER reject_replay BEFORE INSERT ON study_seed_run_items
        WHEN EXISTS(SELECT 1 FROM study_seed_run_items WHERE run_id=NEW.run_id AND factor_id=NEW.factor_id)
        BEGIN SELECT RAISE(ABORT,'checkpoint replay'); END;").unwrap();
    store
        .record_study_seed_run_failure(run.id, "test", true)
        .unwrap();
    let queued = store.retry_study_seed_run(run.id).unwrap();
    assert_eq!(queued.evaluated_count, 256);
    stop.store(true, Ordering::Relaxed);
    assert!(matches!(execute(&mut data), Interrupted));
    stop.store(false, Ordering::Relaxed);
    let Completed(done) = execute(&mut data) else {
        panic!("interrupted")
    };
    assert_eq!(done.status, StudySeedRunStatus::Completed);
    assert_eq!(done.evaluated_count, 259);
    assert_eq!(done.synced_count, 259);
    let report = done.report.unwrap();
    assert_eq!(report.synced_count, report.candidates_eligible);
    assert_eq!(report.evaluated_count, 259);
    let sets = store.list_study_factor_sets(study.id).unwrap();
    assert!(sets.is_empty());
    assert_eq!(report.synced_factor_ids.len(), 259);
    assert!(matches!(execute(&mut data), Completed(_)));
    let counts: (usize, usize) = db
        .query_row(
            "SELECT count(*),sum(updated_at='checkpoint') FROM study_seed_run_items WHERE run_id=?",
            [run.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (259, 256));
    assert_eq!(db.query_row("SELECT count(*) FROM study_factors JOIN study_segment_evals USING(study_id,factor_id) WHERE study_id=?",[study.id],|r|r.get::<_,usize>(0)).unwrap(),259);
    assert_fk(&db);
}
#[test]
fn sync_options_reject_unknown_and_removed_fields() {
    assert!(
        serde_json::from_str::<StudySeedOptions>(r#"{"min_fitness":0.25,"max_abs_rank_corr":0.5}"#)
            .is_err()
    );
    assert!(serde_json::from_str::<StudySeedOptions>(r#"{"compute_threads":4}"#).is_err());
    let default: StudySeedOptions = serde_json::from_str("{}").unwrap();
    assert!(default.auto_curate);
}

#[test]
fn combine_training_diff_and_holdout_inference() {
    use std::sync::atomic::AtomicBool;
    let f = Fixture::empty();
    let s = &f.store;
    let mut segments = test_segments();
    segments[0].start_date = "2024-01-11".into();
    segments[0].end_date = Some("2024-01-17".into());
    segments[1].start_date = "2024-01-18".into();
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mut contract = study_input("combo", &segments, &phases);
    contract.neutralize = "market";
    contract.min_list_days = 0;
    let study = s.create_study(contract).unwrap();
    let mut market = curation_market(&f);
    let blobs = f.dir.join("blobs");
    let mut ids = vec![];
    for (name, expr) in [("a", "open"), ("b", "high"), ("c", "low")] {
        let factor = create_manual_in_study(
            s,
            study.id,
            Some(name),
            &format!("[steps]\noutput = '{expr} / close'"),
        );
        ids.push(factor.id);
    }
    Connection::open(s.path())
        .unwrap()
        .execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?",
            [study.id],
        )
        .unwrap();
    let mut input = CreateStudyCombineRunInput {
        input_factor_ids: Some(ids[..2].to_vec()),
        combine_config: qsuite_combine::CombineConfig {
            train_window: 4,
            valid_window: 0,
            label_horizon: 1,
            retrain_every: 3,
            ..Default::default()
        },
        ..Default::default()
    };
    input.combine_config.lgbm.num_boost_round = 3;
    let first = s.create_study_combine_run(None, &input).unwrap();
    let stop = AtomicBool::new(true);
    assert!(matches!(
        s.execute_study_combine_run(first.id, &mut market, &blobs, None, Some(1), Some(&stop))
            .unwrap(),
        StudyCombineRunRecord {
            status: StudyCombineRunStatus::Running,
            ..
        }
    ));
    assert_eq!(
        s.next_pending_combine_run().unwrap().unwrap().status,
        StudyCombineRunStatus::Running
    );
    let pool = ComputePool::new(1);
    let base =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut market, &pool, |backend| {
            s.execute_study_combine_run_with_backend(first.id, backend, &blobs, None)
        })
        .unwrap();
    assert_eq!(base.status, StudyCombineRunStatus::Completed);
    assert_eq!(base.done_folds, base.total_folds);
    assert!(base.done_folds > 1);
    let log = s.get_study_combine_run(base.id).unwrap().log_text;
    let mut lines = log.lines();
    assert!(lines.next().unwrap().starts_with("行情面板就绪"));
    assert!(lines.next().unwrap().starts_with("首折特征与远期标签就绪"));
    assert_eq!(
        lines.filter(|line| line.starts_with("Fold ")).count(),
        base.done_folds
    );
    assert_eq!(base.result_factor_name.as_deref(), Some("lgbm_1d_f2_v1"));
    let base_id = base.result_factor_id.unwrap();
    let spec = s
        .get_factor_detail("lgbm_1d_f2_v1")
        .unwrap()
        .lgbm_spec
        .unwrap();
    assert_eq!(spec.combine_config.lgbm.num_threads, 0);
    assert_eq!(spec.train_min_list_days, 0);
    assert!(
        matches!(s.create_study_combine_run(None,&input),Err(FactorServiceError::Conflict(m)) if m.contains(&format!("#{base_id}")))
    );
    input.base_factor_id = Some(base_id);
    input.input_factor_ids = Some(ids[1..].to_vec());
    input.combine_config.window_mode = qsuite_combine::WindowMode::Expanding;
    input.combine_config.lgbm.objective = "huber".parse().unwrap();
    let next = s.create_study_combine_run(None, &input).unwrap();
    let diff = next.combine_diff.unwrap();
    assert_eq!(diff.added_factors[0].id, ids[2]);
    assert_eq!(diff.removed_factors[0].id, ids[0]);
    assert_eq!(diff.param_changes.len(), 2);
    assert_eq!(diff.param_changes[0].before, "滚动窗口");
    assert_eq!(diff.param_changes[0].after, "扩展窗口");
    assert_eq!(diff.param_changes[1].field, "lgbm.objective");
    assert_eq!(diff.param_changes[1].after, "抗噪回归");
    let second = s
        .execute_study_combine_run(next.id, &mut market, &blobs, None, Some(1), None)
        .unwrap();
    assert_eq!(second.status, StudyCombineRunStatus::Completed);
    assert_eq!(second.result_factor_name.as_deref(), Some("lgbm_1d_f2_v2"));
    assert_eq!(
        s.get_factor_detail("lgbm_1d_f2_v2")
            .unwrap()
            .lgbm_spec
            .unwrap()
            .combine_diff,
        Some(diff)
    );
    for name in ["lgbm_1d_f2_v1", "lgbm_1d_f2_v2"] {
        s.update_factor_status(UpdateStatusInput {
            target: name,
            new_status: FactorStatus::Accepted,
            status_note: None,
            name: None,
            description: None,
        })
        .unwrap();
    }
    assert!(
        s.get_study_detail("combo")
            .unwrap()
            .advance_warnings
            .iter()
            .any(|w| w.code == "multiple_accepted_combo_models")
    );
    assert!(matches!(
        s.evaluate_accepted_lgbm_on_segment(study.id, 2, &mut market, &blobs, None, None),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    s.advance_study("combo").unwrap();
    let path = qsuite_storage::blobs::blob_path(&blobs, &spec.model_blob_sha256).unwrap();
    let original = std::fs::read(&path).unwrap();
    std::fs::write(&path, "corrupt").unwrap();
    assert!(
        s.evaluate_accepted_lgbm_on_segment(study.id, 2, &mut market, &blobs, None, None)
            .unwrap_err()
            .to_string()
            .contains("SHA-256")
    );
    std::fs::write(path, original).unwrap();
    assert_eq!(
        s.evaluate_accepted_lgbm_on_segment(study.id, 2, &mut market, &blobs, None, None)
            .unwrap(),
        2
    );
    assert_eq!(
        s.evaluate_accepted_lgbm_on_segment(study.id, 2, &mut market, &blobs, None, None)
            .unwrap(),
        0
    );
    assert_eq!(
        s.get_factor_detail("lgbm_1d_f2_v1")
            .unwrap()
            .segment_history
            .len(),
        2
    );
}

#[test]
fn curation_defers_collisions_and_resyncs_after_worker_change() {
    use qsuite_worker_proto::*;
    use std::sync::atomic::AtomicBool;
    struct Failover<'a, 'b> {
        session: &'a mut KernelSession<'b>,
        batches: Vec<Vec<i64>>,
        screens: Vec<(u64, usize)>,
        miss_idx: Option<usize>,
    }
    impl KernelBackend for Failover<'_, '_> {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            match &req {
                ComputeRequest::CurateInspect(b) => {
                    self.batches
                        .push(b.items.iter().map(|i| i.factor_id).collect());
                    if self.batches.len() == 1 {
                        return Err(ProtoError::TooLarge);
                    }
                }
                ComputeRequest::CurateScreen(b) => {
                    self.screens.push((b.base_revision, b.added_reps.len()));
                    if b.base_revision != 0 && self.miss_idx.is_none() {
                        let out = KernelSession::with_local_cache(
                            self.session.data,
                            self.session.pool,
                            |cold| cold.execute(req, stop),
                        )?;
                        assert!(matches!(
                            out,
                            ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync)
                        ));
                        self.miss_idx = Some(self.screens.len() - 1);
                        return Ok(out);
                    }
                }
                _ => {}
            }
            self.session.execute(req, stop)
        }
    }
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(4);
    let ids = [
        "ts_corr(close,volume,3)",
        "ts_corr(volume,close,3)",
        "ts_mean(close,60)",
        "cs_rank(close) + 0.6 * cs_rank(volume)",
        "cs_rank(close) + 1.3 * cs_rank(volume)",
    ]
    .map(|raw| expression(s, raw, FactorSource::Manual));
    let snapshot = || {
        ids.map(|id| {
            let c = curated(s, id);
            (
                c.verdict,
                c.canonical_factor_id,
                c.canonical_corr.map(f64::to_bits),
            )
        })
    };
    let mut opts = CurateOptions {
        mode: CurationRunMode::FullRebuild,
        batch_size: Some(1),
        ..Default::default()
    };
    s.curate_factors(&mut data, Some(&pool), &opts).unwrap();
    let expected = snapshot();
    assert_eq!(expected[1].1, Some(ids[0]));
    KernelSession::with_local_cache(&mut data, &pool, |session| {
        let mut backend = Failover {
            session,
            batches: vec![],
            screens: vec![],
            miss_idx: None,
        };
        opts.batch_size = Some(3);
        s.curate_factors_with_backend(&mut backend, &opts, None)
            .unwrap();
        assert_eq!(backend.batches[0].len(), 3);
        assert!(!backend.batches[0].contains(&ids[1]));
        assert_eq!(snapshot(), expected);
        // Now trigger a warm probe on the already-committed logical shards and inject a cold-worker miss.
        let _extra = expression(s, "open", FactorSource::Manual);
        opts.mode = CurationRunMode::Incremental;
        s.curate_factors_with_backend(&mut backend, &opts, None)
            .unwrap();
        let idx = backend
            .miss_idx
            .unwrap_or_else(|| panic!("expected cache miss: {:?}", backend.screens));
        assert_eq!(backend.screens[idx + 1].0, 0);
        assert!(backend.screens[idx + 1].1 > 0);
        assert_eq!(snapshot(), expected);
    });
}

#[test]
fn curation_replays_priority_demotion_before_later_hits() {
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(4);
    let opts = CurateOptions::default();
    let old = expression(s, "close + low", FactorSource::Llm);
    s.curate_factors(&mut data, Some(&pool), &opts).unwrap();
    assert_eq!(curated(s, old).verdict, CurationVerdict::Keep);
    let promoted = expression(s, "close", FactorSource::Manual);
    let later = expression(s, "close + 0.9 * low", FactorSource::Manual);
    s.curate_factors(&mut data, Some(&pool), &opts).unwrap();
    assert_eq!(curated(s, promoted).verdict, CurationVerdict::Keep);
    for id in [old, later] {
        let row = curated(s, id);
        assert_eq!(row.verdict, CurationVerdict::DupNearIdentical);
        assert_eq!(row.canonical_factor_id, Some(promoted));
    }
}

#[test]
fn seed_split_batches_merge_fingerprints() {
    use qsuite_worker_proto::*;
    use std::sync::atomic::AtomicBool;
    struct Limited<'a> {
        inner: &'a mut dyn KernelBackend,
        eval: Vec<usize>,
    }
    impl KernelBackend for Limited<'_> {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            if let ComputeRequest::EvalSeeds(b) = &req {
                self.eval.push(b.items.len());
                if b.items.len() > 3 {
                    return Err(ProtoError::TooLarge);
                }
            }
            let response = self.inner.execute_request(req, stop)?;
            Ok(response)
        }
    }
    let f = Fixture::new();
    let mut data = curation_market(&f);
    let first = expression(&f.store, "close", FactorSource::Manual);
    for n in 2..=6 {
        expression(&f.store, &format!("close * {n}"), FactorSource::Manual);
    }
    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: "2024-01-03".into(),
        end_date: Some("2024-01-25".into()),
    }];
    let phases = [binding(PhaseKind::FactorScreening, 1)];
    let mut input = study_input("split", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    f.store.create_study(input).unwrap();
    let run = f
        .store
        .create_study_seed_run(Some("split"), &StudySeedOptions { auto_curate: false })
        .unwrap();
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |inner| {
        let mut backend = Limited {
            inner,
            eval: vec![],
        };
        let StudySeedExecutionOutcome::Completed(done) = f
            .store
            .execute_study_seed_run_with_backend(run.id, &mut backend, None)
            .unwrap()
        else {
            panic!("interrupted")
        };
        assert_eq!(backend.eval, [6, 3, 3]);
        let report = done.report.unwrap();
        assert_eq!(report.synced_factor_ids[0], first);
        assert_eq!(report.synced_count, 6);
        assert_eq!(report.evaluated_count, 6);
    });
}

#[test]
fn factor_set_backfills_and_resolves_greedy_waves() {
    use qsuite_worker_proto::*;
    use std::sync::atomic::AtomicBool;
    struct Observed<'a> {
        inner: &'a mut dyn KernelBackend,
        sizes: Vec<usize>,
        screens: Vec<usize>,
        exact: Vec<(usize, usize)>,
    }
    impl KernelBackend for Observed<'_> {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            match &req {
                ComputeRequest::ComputeFingerprints(b) => {
                    self.sizes.push(b.items.len());
                    if b.items.len() > 64 {
                        return Err(ProtoError::TooLarge);
                    }
                }
                ComputeRequest::CurateScreen(b) => self.screens.push(b.candidates.len()),
                ComputeRequest::ExactDedup(b) => {
                    assert!(!b.dedup_gate.allow_replace);
                    assert_eq!(b.dedup_gate.max_abs_rank_corr, 0.99_f64.next_up());
                    self.exact
                        .push((b.intra_round_pairs.len(), b.historical_factors.len()));
                }
                _ => {}
            }
            self.inner.execute_request(req, stop)
        }
    }
    let f = Fixture::empty();
    let mut data = curation_market(&f);
    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: "2024-01-03".into(),
        end_date: Some("2024-01-25".into()),
    }];
    let phases = [binding(PhaseKind::FactorScreening, 1)];
    let mut input = study_input("build", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    let study = f.store.create_study(input).unwrap();
    let mut db = Connection::open(f.store.path()).unwrap();
    let tx = db.transaction().unwrap();
    for id in 1..=258 {
        let expr = if id == 2 {
            "low".into()
        } else {
            format!("close * {id}")
        };
        tx.execute("INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at) VALUES(?1,'expr',?2,?3,?3,?3,'manual','d','d')",
            rusqlite::params![id,format!("[steps]\noutput='{expr}'"),format!("h{id}")]).unwrap();
        tx.execute("INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at) VALUES(?,?,'evaluated','manual','d','d')",[study.id,id]).unwrap();
    }
    tx.commit().unwrap();
    let create = |name: &str, limit: f64| {
        let detail=f.store.create_study_factor_set(None,&serde_json::from_value(serde_json::json!({"name":name,"spec":{"max_abs_rank_corr":limit,"include_ids":[3]}})).unwrap()).unwrap();
        let task = detail.set.build_task_id.unwrap();
        db.execute("UPDATE tasks SET status='running' WHERE task_id=?", [task])
            .unwrap();
        task
    };
    let task = create("exact", 0.99);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |inner| {
        let mut backend = Observed {
            inner,
            sizes: vec![],
            screens: vec![],
            exact: vec![],
        };
        let mut progress = Vec::new();
        let result = f
            .store
            .execute_study_factor_set_build_with_backend(
                task,
                &mut backend,
                None,
                &mut |stage, done, total| {
                    progress.push((stage.to_string(), done, total));
                    Ok(())
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(backend.sizes, [128, 64, 64, 128, 64, 64, 2]);
        assert_eq!(backend.screens, [256, 2, 2]);
        assert_eq!(backend.exact, [(255 * 254 / 2, 0), (1, 1)]);
        assert_eq!(result.factor_ids, [1, 2, 3]);
        assert_eq!(
            result
                .items
                .iter()
                .map(|i| i.folded_count)
                .collect::<Vec<_>>(),
            [256, 0, 0]
        );
        assert_eq!(progress.last(), Some(&("正交去重".into(), 258, 258)));
        assert!(progress.contains(&("补齐截面指纹".into(), 258, 258)));
    });
    let task = create("shortcut", 0.8);
    let result = f
        .store
        .execute_study_factor_set_build(task, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap()
        .unwrap();
    assert_eq!(result.factor_ids, [1, 2, 3]);
    assert_eq!(result.items[0].folded_count, 256);
    let task = create("resume", 0.99);
    let interrupted = KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |backend| {
        f.store.execute_study_factor_set_build_with_backend(
            task,
            backend,
            None,
            &mut |stage, done, _| {
                if stage == "正交去重" && done == 256 {
                    return Err(FactorServiceError::Interrupted("test interruption".into()));
                }
                Ok(())
            },
        )
    });
    assert!(matches!(
        interrupted,
        Err(FactorServiceError::Interrupted(_))
    ));
    let plan = f.store.prepare_factor_set_build(task).unwrap();
    let saved = plan.progress.unwrap();
    assert_eq!(saved.processed, 256);
    assert_eq!(saved.representatives, [(1, 254), (2, 0)]);
    assert_eq!(
        db.query_row(
            "SELECT progress_done FROM tasks WHERE task_id=?",
            [task],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        256
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM study_factor_set_items WHERE set_id=?",
            [plan.set_id],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        0
    );
    db.execute(
        "UPDATE tasks SET run_epoch=run_epoch+1 WHERE task_id=?",
        [task],
    )
    .unwrap();
    assert!(
        !f.store
            .checkpoint_factor_set_build(task, plan.run_epoch, plan.commit_seq + 1, 258, &saved)
            .unwrap()
    );
    assert!(
        !f.store
            .complete_factor_set_build(
                task,
                plan.run_epoch,
                study.id,
                1,
                plan.set_id,
                &[(2, 0)],
                None,
                &[],
            )
            .unwrap()
    );
    let cursor: String = db
        .query_row(
            "SELECT cursor_json FROM task_checkpoints WHERE task_id=?",
            [task],
            |r| r.get(0),
        )
        .unwrap();
    db.execute("UPDATE task_checkpoints SET cursor_json=json_set(cursor_json,'$.orthogonal.input_digest','changed') WHERE task_id=?",[task]).unwrap();
    assert!(matches!(
        f.store
            .execute_study_factor_set_build(task, &mut data, Some(&ComputePool::new(2)), None),
        Err(FactorServiceError::InvalidInput(_))
    ));
    db.execute(
        "UPDATE task_checkpoints SET cursor_json=? WHERE task_id=?",
        rusqlite::params![cursor, task],
    )
    .unwrap();
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |inner| {
        let mut backend = Observed {
            inner,
            sizes: vec![],
            screens: vec![],
            exact: vec![],
        };
        let mut done = vec![];
        let result = f
            .store
            .execute_study_factor_set_build_with_backend(
                task,
                &mut backend,
                None,
                &mut |_, n, _| {
                    done.push(n);
                    Ok(())
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(done, [256, 258]);
        assert!(backend.sizes.is_empty());
        assert!(backend.screens.iter().all(|&n| n == 2));
        assert_eq!(backend.exact, [(1, 1)]);
        assert_eq!(result.factor_ids, [1, 2, 3]);
        assert_eq!(
            result
                .items
                .iter()
                .map(|i| i.folded_count)
                .collect::<Vec<_>>(),
            [256, 0, 0]
        );
    });
}

#[test]
fn factor_set_exact_history_respects_priority_before_cache_hits() {
    use qsuite_worker_proto::*;
    let f = Fixture::empty();
    let mut data = curation_market(&f);
    let segments = test_segments();
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 2),
    ];
    let mut input = study_input("priority", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    let study = f.store.create_study(input).unwrap();
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |backend| {
        let prepared = crate::prepare_seed_eval(&study, 1, backend, None).unwrap();
        let expr = "[steps]\noutput='close'".to_string();
        let checked = qsuite_factor::FactorSpec::parse_toml(&expr)
            .and_then(|s| qsuite_factor::check_factor(&s))
            .unwrap();
        let mut exact = |ids: Vec<i64>| {
            let batch = ExactDedupBatch {
                eval: prepared.eval.clone(),
                fp: FingerprintConfig::default(),
                panel_scope: prepared.panel_scope.clone(),
                warmup_days: checked.warmup_days,
                dedup_gate: DedupGateConfig {
                    max_abs_rank_corr: 0.9,
                    allow_replace: false,
                    ..Default::default()
                },
                historical_factors: ids
                    .iter()
                    .map(|&id| (id, format!("[steps]\noutput='close * {id}'")))
                    .collect(),
                candidates: vec![DedupCandidateSpec {
                    candidate_pos: 0,
                    expr_toml: expr.clone(),
                    expr_hash: checked.expr_hash.clone(),
                    historical_suspect_ids: ids,
                }],
                intra_round_pairs: vec![],
            };
            let ComputeResponse::DedupCompleted(out) =
                crate::compute(backend, ComputeRequest::ExactDedup(batch), None).unwrap()
            else {
                panic!()
            };
            out.historical_conflicts_by_pos[&0][0].0
        };
        assert_eq!(exact(vec![2]), 2);
        assert_eq!(exact(vec![3, 2]), 3);
    });
}

#[test]
fn pit_factor_set_is_bit_exact_immune_to_future_data_and_isolates_segment_evals() {
    use qsuite_core::*;

    let make_fixture = |mutate_future: bool| {
        let f = Fixture::empty();
        let store = qsuite_store::DataStore::new(f.dir.join("market"));
        let mut dates = Vec::new();
        for year in 2018..=2024 {
            for month in [1u8, 4, 7, 10] {
                for d in 1..=20u8 {
                    if let Ok(td) = TradeDate::from_ymd(year, month, d) {
                        dates.push(td);
                    }
                }
            }
        }
        let listed = "2010-01-01".parse().unwrap();
        let mut securities =
            vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Index", listed, None).unwrap()];
        let mut bars_by_year: std::collections::BTreeMap<i32, Vec<DailyBar>> =
            std::collections::BTreeMap::new();
        for i in 0..16u32 {
            let id = format!("6000{i:02}.SH").parse().unwrap();
            securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
            for (t, &td) in dates.iter().enumerate() {
                let t = t as u32;
                let mut open = 1000 + i * 37 + (t * 17 + i * 11) % 73;
                let mut close = 1005 + i * 41 + (t * t + i * 29 + 13 * t) % 97;
                let mut volume = 1000 + (i * 19 + t * 23) % 500;
                if mutate_future && td >= "2021-01-01".parse().unwrap() {
                    // Dramatically invert and rescale 2021-2024 prices/volumes.
                    open = 9000 - i * 150 + (t * 53) % 31;
                    close = 50000 - i * 500 + (t * 71) % 101;
                    volume = 100 + (16 - i) * 700;
                }
                bars_by_year.entry(td.year()).or_default().push(DailyBar {
                    security_id: id,
                    trade_date: td,
                    open: open.into(),
                    high: (open.max(close) + 100).into(),
                    low: (open.min(close).saturating_sub(100).max(1)).into(),
                    close: close.into(),
                    pre_close: open.into(),
                    volume: volume.into(),
                    amount: (volume * close).into(),
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                });
            }
        }
        store
            .publish_trading_calendar(
                &TradingCalendar::new(
                    std::iter::once(CALENDAR_START_DATE)
                        .chain(dates.iter().copied())
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        securities.sort_by_key(|s| s.security_id);
        store.publish_security_info(&securities).unwrap();
        store
            .publish_market_tables(&[], &bars_by_year, true)
            .unwrap();
        let data = qsuite_data_engine::DataEngine::new(store);
        let segments = [StudySegmentInput {
            name: "seg1".into(),
            start_date: "2018-01-01".into(),
            end_date: Some("2024-12-31".into()),
        }];
        let phases = [
            binding(PhaseKind::FactorScreening, 1),
            binding(PhaseKind::FactorCombine, 1),
        ];
        let mut s_in = study_input("pit-test", &segments, &phases);
        s_in.min_list_days = 0;
        s_in.neutralize = "none";
        let study = f.store.create_study(s_in).unwrap();
        let db = Connection::open(f.store.path()).unwrap();
        let exprs = [
            ("f1", "[steps]\noutput = 'close / open - 1'"),
            ("f2", "[steps]\noutput = '(close / open - 1) * 1.001'"), // near-duplicate of f1
            (
                "f3",
                "[steps]\noutput = 'volume / ts_sma(volume, 5, 2) - 1'",
            ),
            ("f4", "[steps]\noutput = 'ts_std(close, 5) / close'"),
        ];
        for (name, toml) in exprs {
            let factor = create_manual_in_study(&f.store, study.id, Some(name), toml);
            db.execute(
                "UPDATE study_factors SET status='evaluated' WHERE study_id=?1 AND factor_id=?2",
                [study.id, factor.id],
            )
            .unwrap();
        }
        (f, data, study)
    };

    let (clean_f, mut clean_data, clean_study) = make_fixture(false);
    let (mut_f, mut mut_data, mut_study) = make_fixture(true);

    for exact_orthogonal in [false, true] {
        let spec = FactorSetFilterSpec {
            eval_end: Some("2020-12-31".parse().unwrap()),
            max_abs_rank_corr: Some(0.5),
            exact_orthogonal,
            round_trip_cost_bps: Some(35.0),
            sort_by: FactorSetPriority::NetTop5Excess10d,
            ..Default::default()
        };
        // Sync preview must reject PIT specs.
        assert!(matches!(
            clean_f.store.preview_study_factor_set_cancellable(
                Some(&clean_study.id.to_string()),
                &spec,
                None,
            ),
            Err(FactorServiceError::InvalidInput(_))
        ));

        let name = if exact_orthogonal {
            "pit-exact"
        } else {
            "pit-coarse"
        };
        let run_one =
            |f: &Fixture, data: &mut qsuite_data_engine::DataEngine, study: &StudyRecord| {
                let created = f
                    .store
                    .create_study_factor_set(
                        Some(&study.id.to_string()),
                        &CreateStudyFactorSetInput {
                            name: name.into(),
                            description: None,
                            source_kind: FactorSetSourceKind::Derived,
                            source_model_id: None,
                            spec: spec.clone(),
                            factor_ids: None,
                            tags: vec![],
                        },
                    )
                    .unwrap();
                let task = created
                    .set
                    .build_task_id
                    .expect("PIT build must be async task");
                let db = Connection::open(f.store.path()).unwrap();
                db.execute("UPDATE tasks SET status='running' WHERE task_id=?", [task])
                    .unwrap();
                let built = f
                    .store
                    .execute_study_factor_set_build(task, data, Some(&ComputePool::new(2)), None)
                    .unwrap()
                    .unwrap();
                (built.factor_ids, built.items)
            };
        let (clean_ids, clean_items) = run_one(&clean_f, &mut clean_data, &clean_study);
        let (mut_ids, mut_items) = run_one(&mut_f, &mut mut_data, &mut_study);
        assert_eq!(clean_ids, mut_ids, "exact_orthogonal={exact_orthogonal}");
        assert_eq!(
            serde_json::to_vec(&clean_items).unwrap(),
            serde_json::to_vec(&mut_items).unwrap(),
            "exact_orthogonal={exact_orthogonal}"
        );
    }

    // Verify scalar-only PIT set (max_abs_rank_corr: None) with forced include_ids and max_factors,
    // plus empty-result error when no factor passes scalar thresholds.
    let db = Connection::open(clean_f.store.path()).unwrap();
    let all_fids: Vec<i64> = db
        .prepare("SELECT factor_id FROM study_factors WHERE study_id=?1 ORDER BY factor_id")
        .unwrap()
        .query_map([clean_study.id], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mut run_scalar_pit = |name: &str, spec: FactorSetFilterSpec| {
        let created = clean_f
            .store
            .create_study_factor_set(
                Some(&clean_study.id.to_string()),
                &CreateStudyFactorSetInput {
                    name: name.into(),
                    description: None,
                    source_kind: FactorSetSourceKind::Derived,
                    source_model_id: None,
                    spec,
                    factor_ids: None,
                    tags: vec![],
                },
            )
            .unwrap();
        let task = created.set.build_task_id.expect("async PIT task");
        db.execute("UPDATE tasks SET status='running' WHERE task_id=?", [task])
            .unwrap();
        clean_f.store.execute_study_factor_set_build(
            task,
            &mut clean_data,
            Some(&ComputePool::new(2)),
            None,
        )
    };
    let scalar_built = run_scalar_pit(
        "pit-scalar-only",
        FactorSetFilterSpec {
            eval_end: Some("2020-12-31".parse().unwrap()),
            max_abs_rank_corr: None,
            max_factors: Some(2),
            min_ir: Some(999.0),
            include_ids: vec![all_fids[0], all_fids[1]],
            exclude_ids: vec![all_fids[2]],
            min_positive_year_ratio: Some(0.0),
            ..Default::default()
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(scalar_built.factor_ids.len(), 2);
    assert!(!scalar_built.factor_ids.contains(&all_fids[2]));

    let empty_err = run_scalar_pit(
        "pit-empty-err",
        FactorSetFilterSpec {
            eval_end: Some("2020-12-31".parse().unwrap()),
            max_abs_rank_corr: None,
            min_ir: Some(999.0),
            ..Default::default()
        },
    );
    assert!(matches!(
        empty_err,
        Err(FactorServiceError::InvalidInput(_))
    ));

    // Also cover non-exact PIT orthogonal set with forced include_ids and empty-result error.
    let corr_inc_built = run_scalar_pit(
        "pit-corr-inc",
        FactorSetFilterSpec {
            eval_end: Some("2020-12-31".parse().unwrap()),
            max_abs_rank_corr: Some(0.99),
            exact_orthogonal: false,
            min_ir: Some(999.0),
            include_ids: vec![all_fids[0], all_fids[1]],
            ..Default::default()
        },
    )
    .unwrap()
    .unwrap();
    assert!(!corr_inc_built.factor_ids.is_empty());

    let corr_empty_err = run_scalar_pit(
        "pit-corr-empty-err",
        FactorSetFilterSpec {
            eval_end: Some("2020-12-31".parse().unwrap()),
            max_abs_rank_corr: Some(0.5),
            min_ir: Some(999.0),
            ..Default::default()
        },
    );
    assert!(matches!(
        corr_empty_err,
        Err(FactorServiceError::InvalidInput(_))
    ));

    // Verify PIT builds never write to study_segment_evals.
    let seg_eval_count: i64 = db
        .query_row("SELECT count(*) FROM study_segment_evals", [], |r| r.get(0))
        .unwrap();
    assert_eq!(seg_eval_count, 0);
}

#[test]
fn lgbm_eval_request_and_archived_eval_include_context_factors() {
    use qsuite_core::*;
    use qsuite_eval::{EvalConfig, EvalContext, NeutralizeMode, UniverseSpec};
    use qsuite_factor_types::combine::{CombineConfig, CombineInputFactor, FeaturePreprocess};

    let f = Fixture::empty();
    let market_dir = f.dir.join("market");
    let store = qsuite_store::DataStore::new(&market_dir);
    let first = CALENDAR_START_DATE.days_since_epoch();
    let dates: Vec<TradeDate> = (0..120i32)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Bench", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let p = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
        })
        .collect();
    let mut bars = std::collections::BTreeMap::<i32, Vec<DailyBar>>::new();
    let mut members = Vec::new();
    for col in 0..10u32 {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            let open = 100 + col * 6 + row as u32 * (col + 1);
            let close = open + col % 3;
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: open.into(),
                high: close.into(),
                low: open.into(),
                close: close.into(),
                pre_close: open.into(),
                volume: 100,
                amount: ((open + close) * 50).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();

    let mut engine = qsuite_data_engine::DataEngine::new(store);
    let eval = EvalConfig {
        start: dates[70],
        end: Some(dates[115]),
        universe: UniverseSpec::AllStock,
        benchmark: Some(index),
        neutralize: Some(NeutralizeMode::None),
        ..EvalConfig::new(dates[70])
    };
    let mut cfg = CombineConfig {
        train_window: 24,
        valid_window: 8,
        retrain_every: 4,
        label_horizon: 1,
        embargo_days: Some(2),
        extra_factor_ids: Some(vec![100]),
        ts_zscore_factor_ids: Some(vec![100]),
        ts_norm_window: Some(12),
        preprocess: FeaturePreprocess::CsRank,
        ..Default::default()
    };
    cfg.lgbm.num_boost_round = 4;
    cfg.lgbm.early_stopping_rounds = 2;
    cfg.lgbm.num_threads = 1;

    let input_exprs = [
        "[steps]\noutput = 'close / open - 1'",
        "[steps]\noutput = 'ts_sma(close, 3, 2) / close - 1'",
    ];
    let ctx_expr = "[steps]\noutput = 'ts_std(close, 3)'";
    let inputs: Vec<CombineInputFactor> = input_exprs
        .iter()
        .enumerate()
        .map(|(i, e)| CombineInputFactor {
            id: Some(i as i64 + 1),
            name: format!("f{i}"),
            spec: qsuite_factor::FactorSpec::parse_toml(e).unwrap(),
        })
        .collect();
    let ctx_inputs = vec![CombineInputFactor {
        id: Some(100),
        name: "ctx0".into(),
        spec: qsuite_factor::FactorSpec::parse_toml(ctx_expr).unwrap(),
    }];

    let (_scope, report) = qsuite_combine::run_combine_with_extra_options(
        &mut engine,
        &inputs,
        &ctx_inputs,
        &[],
        0,
        &eval,
        &cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        qsuite_combine::CombineRuntimeOptions::default(),
    )
    .unwrap();

    let blobs_dir = f.dir.join("blobs");
    let model_bytes =
        qsuite_factor_types::combine::encode_fold_models_blob(&report.fold_models).unwrap();
    let sha = qsuite_storage::blobs::put_blob(&blobs_dir, &model_bytes).unwrap();
    let spec = LgbmFactorSpec {
        selection_universe: None,
        factor_set_id: None,
        factor_set_name: None,
        base_factor_id: None,
        combine_diff: None,
        train_universe: "all_stock".into(),
        train_benchmark: "000300.SH".into(),
        train_min_list_days: 0,
        train_start_date: eval.start.to_string(),
        train_end_date: eval.end.unwrap().to_string(),
        combine_config: cfg.clone(),
        input_factors: input_exprs
            .iter()
            .enumerate()
            .map(|(i, e)| LgbmInputFactorSnapshot {
                id: Some(i as i64 + 1),
                name: format!("f{i}"),
                expr_hash: report.factors[i].expr_hash.clone(),
                warmup_days: 2,
                expr_toml: (*e).into(),
            })
            .collect(),
        extra_factors: vec![LgbmInputFactorSnapshot {
            id: Some(100),
            name: "ctx0".into(),
            expr_hash: report.extra_factors[0].expr_hash.clone(),
            warmup_days: 2,
            expr_toml: ctx_expr.into(),
        }],
        model_blob_sha256: sha,
        folds: report.folds.clone(),
        feature_importance: report.feature_importance.clone(),
        oos_predicted_cells: report.oos_predicted_cells,
    };

    let req = crate::combine::lgbm_eval_request(
        spec.clone(),
        report.combo_hash.clone(),
        eval.clone(),
        &blobs_dir,
    )
    .unwrap();
    match req {
        qsuite_worker_proto::ComputeRequest::EvalCombine(ev_req) => {
            assert!(!ev_req.diagnose_cne5);
            assert_eq!(ev_req.extra_inputs.len(), 1);
            assert_eq!(ev_req.ts_norm_window, Some(12));
            assert_eq!(ev_req.ts_zscore_col_indices, vec![2]);
        }
        _ => panic!("expected EvalCombine"),
    }

    let checked_in = spec.checked_inputs().unwrap();
    let checked_ctx = spec.checked_extra_inputs().unwrap();
    let fields =
        qsuite_combine::combine_fields_with_extra(&checked_in, &checked_ctx, &spec.combine_config);
    let eval_ctx = EvalContext::prepare(&mut engine, &eval, spec.warmup_days(), fields).unwrap();
    let dummy_factor = FactorRecord {
        id: 999,
        kind: FactorKind::Lgbm,
        name: Some("combo_ctx".into()),
        description: None,
        expr_toml: None,
        expr_hash: report.combo_hash.clone(),
        canonical_hash: None,
        oriented_canonical_hash: None,
        field_groups: Vec::new(),
        status: FactorStatus::Evaluated,
        status_note: None,
        source: FactorSource::Combine,
        source_model: None,
        discovery_end_date: None,
        created_at: String::new(),
        updated_at: String::new(),
        parent_ids: vec![],
    };
    let archived = crate::combine::evaluate_archived_lgbm_factor(
        &spec,
        &blobs_dir,
        None,
        &eval_ctx,
        &eval,
        &dummy_factor,
    )
    .unwrap();
    assert!(!archived.daily.is_empty());
}

#[test]
fn rolling_factor_set_combine_and_holdout_continuation_e2e() {
    use qsuite_core::*;
    use qsuite_factor_types::combine::{CombineConfig, LinearMethod, LinearTrainParams};

    let f = Fixture::empty();
    let market = qsuite_store::DataStore::new(f.dir.join("market"));
    let blobs_dir = f.dir.join("blobs");
    let mut dates = Vec::new();
    for year in 2018..=2024 {
        for month in [1u8, 4, 7, 10] {
            for d in 1..=20u8 {
                if let Ok(td) = TradeDate::from_ymd(year, month, d) {
                    dates.push(td);
                }
            }
        }
    }
    let listed = "2010-01-01".parse().unwrap();
    let mut securities =
        vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Index", listed, None).unwrap()];
    let mut bars_by_year: std::collections::BTreeMap<i32, Vec<DailyBar>> =
        std::collections::BTreeMap::new();
    for i in 0..16u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        for (t, &td) in dates.iter().enumerate() {
            let t = t as u32;
            let open = 1000 + i * 37 + (t * 17 + i * 11) % 73;
            let close = 1005 + i * 41 + (t * t + i * 29 + 13 * t) % 97;
            let volume = 1000 + (i * 19 + t * 23) % 500;
            bars_by_year.entry(td.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: td,
                open: open.into(),
                high: (open.max(close) + 100).into(),
                low: (open.min(close).saturating_sub(100).max(1)).into(),
                close: close.into(),
                pre_close: open.into(),
                volume: volume.into(),
                amount: (volume * close).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    market
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once(CALENDAR_START_DATE)
                    .chain(dates.iter().copied())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    market.publish_security_info(&securities).unwrap();
    market
        .publish_market_tables(&[], &bars_by_year, true)
        .unwrap();
    let mut data = qsuite_data_engine::DataEngine::new(market);

    let segments = [
        StudySegmentInput {
            name: "train".into(),
            start_date: "2019-01-01".into(),
            end_date: Some("2022-12-31".into()),
        },
        StudySegmentInput {
            name: "holdout".into(),
            start_date: "2023-01-01".into(),
            end_date: Some("2024-12-31".into()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mut s_in = study_input("rolling-e2e", &segments, &phases);
    s_in.min_list_days = 0;
    s_in.neutralize = "none";
    s_in.ignore_discovery_watermark = true;
    s_in.holdout_policy = HoldoutCombinePolicy::RollingContinuation;
    let study = f.store.create_study(s_in).unwrap();
    let db = Connection::open(f.store.path()).unwrap();

    let mut fids = Vec::new();
    for (name, toml) in [
        ("r1", "[steps]\noutput = 'close / open - 1'"),
        (
            "r2",
            "[steps]\noutput = 'volume / ts_sma(volume, 5, 2) - 1'",
        ),
        ("r3", "[steps]\noutput = 'ts_std(close, 5) / close'"),
        ("r4", "[steps]\noutput = '(high - low) / close'"),
    ] {
        let factor = create_manual_in_study(&f.store, study.id, Some(name), toml);
        db.execute(
            "UPDATE study_factors SET status='evaluated' WHERE study_id=?1 AND factor_id=?2",
            [study.id, factor.id],
        )
        .unwrap();
        fids.push(factor.id);
    }
    let f_new = create_manual_in_study(
        &f.store,
        study.id,
        Some("r5_new"),
        "[steps]\noutput = 'low / open - 1'",
    );
    db.execute(
        "UPDATE study_factors SET status='evaluated' WHERE study_id=?1 AND factor_id=?2",
        [study.id, f_new.id],
    )
    .unwrap();

    // 1. Build rolling factor set with orthogonal selection & hysteresis.
    let spec = FactorSetFilterSpec {
        exclude_ids: vec![f_new.id],
        max_abs_rank_corr: Some(0.95),
        max_factors: Some(3),
        round_trip_cost_bps: Some(15.0),
        sort_by: FactorSetPriority::CustomNetHeadExcess,
        rolling: Some(FactorSetRollingSpec {
            step_bars: 60,
            window_bars: 60,
            eval_horizon: 1,
            head_quantile: 0.25,
            max_replacements: Some(1),
            auto_import_global: true,
            watermark_mode: None,
        }),
        ..Default::default()
    };
    let created = f
        .store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "rolling-e2e-set".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec,
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let set_id = created.set.id;
    let task_id = created.set.build_task_id.expect("rolling build task");
    db.execute(
        "UPDATE tasks SET status='running' WHERE task_id=?",
        [task_id],
    )
    .unwrap();
    let built = f
        .store
        .execute_study_factor_set_build(task_id, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap()
        .unwrap();
    db.execute(
        "UPDATE tasks SET status='completed' WHERE task_id=?",
        [task_id],
    )
    .unwrap();
    assert!(!built.slices.is_empty());
    assert!(
        built
            .items
            .iter()
            .all(|i| i.total_slices == built.slices.len())
    );

    // 2. Run a rolling zero-param Linear combine with extra_factor_ids & ts_zscore_factor_ids.
    let mut lin_cfg = CombineConfig {
        train_window: 0,
        valid_window: 0,
        retrain_every: 20,
        label_horizon: 1,
        ts_norm_window: Some(10),
        preprocess: qsuite_combine::FeaturePreprocess::None,
        extra_factor_ids: Some(vec![fids[3]]),
        ts_zscore_factor_ids: Some(vec![fids[3]]),
        ..Default::default()
    };
    lin_cfg.linear = Some(LinearTrainParams {
        method: LinearMethod::EqualRank,
        ..Default::default()
    });
    let run_lin = f
        .store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("roll_lin".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: Some(set_id),
                input_factor_ids: None,
                combine_config: lin_cfg,
                tags: vec![],
            },
        )
        .unwrap();
    let lin_done = f
        .store
        .execute_study_combine_run(run_lin.id, &mut data, &blobs_dir, None, None, None)
        .unwrap();
    let lin_fid = lin_done.result_factor_id.expect("lin result factor");
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
        [study.id, lin_fid],
    )
    .unwrap();

    // 3. Also run a tiny Lgbm combine on the rolling set with monotone_by_factor.
    let mut lgbm_cfg = CombineConfig {
        train_window: 40,
        valid_window: 20,
        retrain_every: 40,
        label_horizon: 1,
        embargo_days: Some(2),
        ts_norm_window: Some(10),
        preprocess: qsuite_combine::FeaturePreprocess::None,
        extra_factor_ids: Some(vec![fids[3]]),
        ts_zscore_factor_ids: Some(vec![fids[3]]),
        monotone_by_factor: Some(std::collections::BTreeMap::from([(fids[0], 1)])),
        ..Default::default()
    };
    lgbm_cfg.lgbm.num_boost_round = 5;
    lgbm_cfg.lgbm.early_stopping_rounds = 3;
    lgbm_cfg.lgbm.num_leaves = 4;
    lgbm_cfg.lgbm.min_data_in_leaf = 4;
    lgbm_cfg.lgbm.feature_fraction = 1.0;
    let run_lgbm = f
        .store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("roll_lgbm".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: Some(set_id),
                input_factor_ids: None,
                combine_config: lgbm_cfg,
                tags: vec![],
            },
        )
        .unwrap();
    let lgbm_done = f
        .store
        .execute_study_combine_run(run_lgbm.id, &mut data, &blobs_dir, None, None, None)
        .unwrap();
    let lgbm_fid = lgbm_done.result_factor_id.expect("lgbm result factor");
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
        [study.id, lgbm_fid],
    )
    .unwrap();

    // 4. Advance study to HoldoutAudit (segment 2) and run natural extend_rolling_factor_set_slices
    //    + causal RollingContinuation evaluation first.
    f.store.advance_study(&study.id.to_string()).unwrap();
    let eval_count = f
        .store
        .evaluate_accepted_lgbm_on_segment(study.id, 2, &mut data, &blobs_dir, None, None)
        .unwrap();
    assert_eq!(eval_count, 2);
    assert!(
        f.store
            .get_segment_combine_model(lin_fid, study.id, 2)
            .unwrap()
            .is_some()
    );
    assert!(
        f.store
            .get_segment_combine_model(lgbm_fid, study.id, 2)
            .unwrap()
            .is_some()
    );

    // 4b. Append a brand-new factor in segment 2 slice and re-evaluate lin_fid to exercise
    //     idempotent extend_rolling_factor_set_slices AND active_input_indices remapping.
    let prev_slices = f.store.load_factor_set_slices(set_id).unwrap();
    let next_seq = prev_slices.last().map_or(0, |s| s.slice_seq + 1);
    f.store
        .append_rolling_factor_set_slices(
            study.id,
            set_id,
            2,
            &[FactorSetSliceRecord {
                cne5: None,
                set_id,
                segment_seq: 2,
                slice_seq: next_seq,
                window_start: "2023-06-01".into(),
                window_end: "2024-05-20".into(),
                effective_date: "2024-06-01".into(),
                eval_config_hash: "h_seg2_remap".into(),
                factor_ids: vec![fids[0], f_new.id],
                field_group_counts: std::collections::BTreeMap::new(),
                quota_shortfalls: Vec::new(),
                replaced_count: 1,
                jaccard_prev: Some(0.5),
                created_at: String::new(),
            }],
        )
        .unwrap();
    db.execute(
        "DELETE FROM factor_combine_segment_models WHERE factor_id=?1 AND study_id=?2 AND segment_seq=2",
        [lin_fid, study.id],
    )
    .unwrap();
    db.execute(
        "DELETE FROM study_segment_evals WHERE factor_id=?1 AND study_id=?2 AND segment_seq=2",
        [lin_fid, study.id],
    )
    .unwrap();
    let re_eval = f
        .store
        .evaluate_accepted_lgbm_on_segment(study.id, 2, &mut data, &blobs_dir, None, None)
        .unwrap();
    assert_eq!(re_eval, 1);
    let lin_seg2 = f
        .store
        .get_segment_combine_model(lin_fid, study.id, 2)
        .unwrap()
        .expect("lin seg2 model after remap");
    assert!(
        lin_seg2
            .input_factors
            .iter()
            .any(|x| x.id == Some(f_new.id))
    );

    // 5. Idempotency: calling extend_rolling_factor_set_slices again returns identical slices.
    let slices_before = f.store.load_factor_set_slices(set_id).unwrap();
    let pool = ComputePool::new(2);
    let slices_after =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            crate::factor_sets::extend_rolling_factor_set_slices(
                &f.store, study.id, set_id, 2, backend, None,
            )
        })
        .unwrap();
    assert_eq!(slices_before, slices_after);
}

#[test]
fn rolling_factor_set_segment_end_and_exclude_manual_e2e() {
    use qsuite_core::*;

    let f = Fixture::empty();
    let market = qsuite_store::DataStore::new(f.dir.join("market"));
    let mut dates = Vec::new();
    for year in 2018..=2024 {
        for month in [1u8, 4, 7, 10] {
            for d in 1..=20u8 {
                if let Ok(td) = TradeDate::from_ymd(year, month, d) {
                    dates.push(td);
                }
            }
        }
    }
    let listed = "2010-01-01".parse().unwrap();
    let mut securities =
        vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Index", listed, None).unwrap()];
    let mut bars_by_year: std::collections::BTreeMap<i32, Vec<DailyBar>> =
        std::collections::BTreeMap::new();
    for i in 0..16u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        for (t, &td) in dates.iter().enumerate() {
            let t = t as u32;
            let open = 1000 + i * 37 + (t * 17 + i * 11) % 73;
            let close = 1005 + i * 41 + (t * t + i * 29 + 13 * t) % 97;
            let volume = 1000 + (i * 19 + t * 23) % 500;
            bars_by_year.entry(td.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: td,
                open: open.into(),
                high: (open.max(close) + 100).into(),
                low: (open.min(close).saturating_sub(100).max(1)).into(),
                close: close.into(),
                pre_close: open.into(),
                volume: volume.into(),
                amount: (volume * close).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    market
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once(CALENDAR_START_DATE)
                    .chain(dates.iter().copied())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    market.publish_security_info(&securities).unwrap();
    market
        .publish_market_tables(&[], &bars_by_year, true)
        .unwrap();
    let mut data = qsuite_data_engine::DataEngine::new(market);

    let segments = [
        StudySegmentInput {
            name: "train".into(),
            start_date: "2019-01-01".into(),
            end_date: Some("2022-12-31".into()),
        },
        StudySegmentInput {
            name: "holdout".into(),
            start_date: "2023-01-01".into(),
            end_date: Some("2024-12-31".into()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mut s_in = study_input("rolling-seg-end-e2e", &segments, &phases);
    s_in.min_list_days = 0;
    s_in.neutralize = "none";
    s_in.ignore_discovery_watermark = false;
    s_in.holdout_policy = HoldoutCombinePolicy::RollingContinuation;
    let study = f.store.create_study(s_in).unwrap();
    let db = Connection::open(f.store.path()).unwrap();

    // Factors: one mined within Seg 1 (after early slices!), one manual stamped within Seg 1, one mined in 2024 (Holdout), one late 2026.
    let f_llm_seg1 = create_manual_in_study(
        &f.store,
        study.id,
        Some("llm_seg1"),
        "[steps]\noutput = 'close / open - 1'",
    );
    let f_man_seg1 = create_manual_in_study(
        &f.store,
        study.id,
        Some("man_seg1"),
        "[steps]\noutput = '(high - low) / close'",
    );
    let f_gp_holdout = create_manual_in_study(
        &f.store,
        study.id,
        Some("gp_holdout"),
        "[steps]\noutput = 'ts_std(close, 5) / close'",
    );
    let f_llm_2026 = create_manual_in_study(
        &f.store,
        study.id,
        Some("llm_2026"),
        "[steps]\noutput = 'low / open - 1'",
    );
    for (fid, src, wm) in [
        (f_llm_seg1.id, "llm", "2022-12-14"),
        (f_man_seg1.id, "manual", "2022-12-14"),
        (f_gp_holdout.id, "gp", "2024-06-01"),
        (f_llm_2026.id, "llm", "2026-12-04"),
    ] {
        db.execute(
            "UPDATE factors SET source=?1, discovery_end_date=?2 WHERE id=?3",
            rusqlite::params![src, wm, fid],
        )
        .unwrap();
    }

    let spec = FactorSetFilterSpec {
        exclude_sources: vec![FactorSource::Manual],
        max_factors: Some(4),
        rolling: Some(FactorSetRollingSpec {
            step_bars: 60,
            window_bars: 60,
            eval_horizon: 1,
            head_quantile: 0.25,
            max_replacements: None,
            auto_import_global: true,
            watermark_mode: Some(RollingWatermarkMode::SegmentEnd),
        }),
        ..Default::default()
    };
    let created = f
        .store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "roll-seg-end".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec,
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let set_id = created.set.id;
    let task_id = created.set.build_task_id.unwrap();
    db.execute(
        "UPDATE tasks SET status='running' WHERE task_id=?",
        [task_id],
    )
    .unwrap();
    let built = f
        .store
        .execute_study_factor_set_build(task_id, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap()
        .unwrap();
    db.execute(
        "UPDATE tasks SET status='completed' WHERE task_id=?",
        [task_id],
    )
    .unwrap();
    // Early historical slices (2019-2022) are all populated using seg1.end_date=2022-12-31,
    // excluding manual, holdout-2024, and late-2026 factors.
    assert!(!built.slices.is_empty());
    for slice in &built.slices {
        assert_eq!(slice.factor_ids, vec![f_llm_seg1.id]);
    }

    // Advance to Holdout (segment 2) and extend rolling slices.
    f.store.advance_study(&study.id.to_string()).unwrap();
    let pool = ComputePool::new(2);
    let extended =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            crate::factor_sets::extend_rolling_factor_set_slices(
                &f.store, study.id, set_id, 2, backend, None,
            )
        })
        .unwrap();
    let seg2_slices: Vec<_> = extended.iter().filter(|s| s.segment_seq == 2).collect();
    assert!(!seg2_slices.is_empty());
    for s2 in seg2_slices {
        assert!(!s2.factor_ids.contains(&f_man_seg1.id));
        assert!(!s2.factor_ids.contains(&f_llm_2026.id));
        if s2.window_end.as_str() >= "2024-06-01" {
            assert!(s2.factor_ids.contains(&f_gp_holdout.id));
        } else {
            assert!(!s2.factor_ids.contains(&f_gp_holdout.id));
        }
    }
}

fn build_style_market(
    dir: &std::path::Path,
    width: u32,
    dates: &[qsuite_core::TradeDate],
) -> qsuite_data_engine::DataEngine {
    use qsuite_core::*;
    let market = qsuite_store::DataStore::new(dir.join("market"));
    let listed = dates[0];
    let mut securities =
        vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Index", listed, None).unwrap()];
    let mut bars_by_year: std::collections::BTreeMap<i32, Vec<DailyBar>> =
        std::collections::BTreeMap::new();
    for i in 0..width {
        let id = format!("600{:03}.SH", i).parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        for (t, &td) in dates.iter().enumerate() {
            let t = t as u32;
            let base = 100 + i * 25 + (t * 7 + i * 13) % 41;
            let close = base + ((t * t + i * 17) % 19);
            let vol = 1000 + i * 300 + (t * 11 + i * 5) % 97;
            bars_by_year.entry(td.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: td,
                open: base.into(),
                high: (base.max(close) + 10).into(),
                low: base.min(close).saturating_sub(10).max(1).into(),
                close: close.into(),
                pre_close: base.into(),
                volume: vol.into(),
                amount: (vol * close).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    market
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once(CALENDAR_START_DATE)
                    .chain(dates.iter().copied())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    market.publish_security_info(&securities).unwrap();
    market
        .publish_market_tables(&[], &bars_by_year, true)
        .unwrap();
    qsuite_data_engine::DataEngine::new(market)
}

#[test]
fn rolling_factor_set_enforces_corr_size_liq_vol_in_seg1_and_seg2() {
    use qsuite_core::*;
    let f = Fixture::empty();
    let first = TradeDate::from_ymd(2023, 1, 2).unwrap().days_since_epoch();
    let dates: Vec<TradeDate> = (0..180)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i / 5) * 2).unwrap())
        .collect();
    let mut data = build_style_market(&f.dir, 36, &dates);
    let seg1_end = dates[119];
    let seg2_start = dates[120];
    let seg2_end = *dates.last().unwrap();
    let segments = [
        StudySegmentInput {
            name: "s1".into(),
            start_date: dates[0].to_string(),
            end_date: Some(seg1_end.to_string()),
        },
        StudySegmentInput {
            name: "s2".into(),
            start_date: seg2_start.to_string(),
            end_date: Some(seg2_end.to_string()),
        },
    ];
    let study = f
        .store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "style_roll_study",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &segments,
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            set_default: true,
        })
        .unwrap();
    // Positive-liq/low-vol factor vs negatively correlated amount factor.
    let f_good_id = expression(&f.store, "amount", FactorSource::Manual);
    let f_bad_id = expression(&f.store, "neg(amount)", FactorSource::Manual);
    let f_good = f
        .store
        .get_factor_in_study(Some(study.id), &f_good_id.to_string())
        .unwrap();
    let f_bad = f
        .store
        .get_factor_in_study(Some(study.id), &f_bad_id.to_string())
        .unwrap();
    let db = Connection::open(f.dir.join("factors.db")).unwrap();
    for fid in [f_good.id, f_bad.id] {
        db.execute(
            "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
             VALUES(?1, ?2, 'accepted', 'manual', '2023-01-01', '2023-01-01')
             ON CONFLICT(study_id, factor_id) DO UPDATE SET status='accepted'",
            [study.id, fid],
        )
        .unwrap();
    }
    let spec = FactorSetFilterSpec {
        include_ids: vec![],
        research: ResearchFilter {
            min_corr_liq: Some(0.5),
            max_abs_corr_vol: Some(1.0),
            ..Default::default()
        },
        rolling: Some(FactorSetRollingSpec {
            step_bars: 30,
            window_bars: 40,
            eval_horizon: 1,
            head_quantile: 0.2,
            max_replacements: Some(1),
            auto_import_global: false,
            watermark_mode: None,
        }),
        ..Default::default()
    };
    let created = f
        .store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "style_roll".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec,
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let set_id = created.set.id;
    let task_id = created.set.build_task_id.unwrap();
    db.execute(
        "UPDATE tasks SET status='running' WHERE task_id=?",
        [task_id],
    )
    .unwrap();
    let built = f
        .store
        .execute_study_factor_set_build(task_id, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap()
        .unwrap();
    db.execute(
        "UPDATE tasks SET status='completed' WHERE task_id=?",
        [task_id],
    )
    .unwrap();
    assert!(!built.slices.is_empty());
    for slice in &built.slices {
        assert_eq!(slice.factor_ids, vec![f_good.id]);
        let evals = f
            .store
            .load_window_evals_by_hash(&slice.eval_config_hash, &[f_good.id, f_bad.id])
            .unwrap();
        assert!(
            evals[&f_good.id]
                .research
                .corr_liq
                .is_some_and(|v| v >= 0.5)
        );
        assert!(evals[&f_good.id].research.corr_vol.is_some());
        assert!(evals[&f_bad.id].research.corr_liq.is_some_and(|v| v < 0.5));
    }

    // Advance to segment 2 and extend rolling slices; style exposure bounds remain enforced.
    f.store.advance_study(&study.id.to_string()).unwrap();
    let pool = ComputePool::new(2);
    let extended =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            crate::factor_sets::extend_rolling_factor_set_slices(
                &f.store, study.id, set_id, 2, backend, None,
            )
        })
        .unwrap();
    let seg2_slices: Vec<_> = extended.iter().filter(|s| s.segment_seq == 2).collect();
    assert!(!seg2_slices.is_empty());
    for s2 in seg2_slices {
        assert_eq!(s2.factor_ids, vec![f_good.id]);
    }
}

#[test]
fn gru_rolling_continuation_combo_with_slice_extension_and_standalone_e2e() {
    use qsuite_core::*;
    use qsuite_factor_types::gru::{BuiltinFeatureSet, DevicePreference, GruTrainConfig};
    use qsuite_storage::blobs::put_blob;
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse, KernelBackend, RunGruTrainRequest};
    use std::sync::atomic::AtomicBool;

    let f = Fixture::empty();
    let blobs_dir = f.dir.join("blobs");
    std::fs::create_dir_all(&blobs_dir).unwrap();
    let first = TradeDate::from_ymd(2023, 1, 2).unwrap().days_since_epoch();
    let dates: Vec<TradeDate> = (0..130)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i / 5) * 2).unwrap())
        .collect();
    let mut data = build_style_market(&f.dir, 14, &dates);
    let seg1_start = dates[30];
    let seg1_end = dates[84];
    let seg2_start = dates[85];
    let seg2_end = *dates.last().unwrap();
    let study = f
        .store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gru_cont_e2e",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "s1".into(),
                    start_date: seg1_start.to_string(),
                    end_date: Some(seg1_end.to_string()),
                },
                StudySegmentInput {
                    name: "s2".into(),
                    start_date: seg2_start.to_string(),
                    end_date: Some(seg2_end.to_string()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            set_default: true,
        })
        .unwrap();
    let f1_id = expression(&f.store, "close", FactorSource::Manual);
    let f2_id = expression(&f.store, "open", FactorSource::Manual);
    let f3_id = expression(&f.store, "high", FactorSource::Manual);
    let f1 = f
        .store
        .get_factor_in_study(Some(study.id), &f1_id.to_string())
        .unwrap();
    let f2 = f
        .store
        .get_factor_in_study(Some(study.id), &f2_id.to_string())
        .unwrap();
    let f3 = f
        .store
        .get_factor_in_study(Some(study.id), &f3_id.to_string())
        .unwrap();
    f.store
        .write_tx(|tx| {
            for fid in [f1.id, f2.id, f3.id] {
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES(?1, ?2, 'accepted', 'manual', '2023-01-01', '2023-01-01')
                     ON CONFLICT(study_id, factor_id) DO UPDATE SET status='accepted'",
                    [study.id, fid],
                )?;
            }
            Ok(())
        })
        .unwrap();
    // Create a rolling factor set with initial slice containing [f1, f2].
    let created_set = f
        .store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "gru_roll_fs".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    include_ids: vec![f1.id, f2.id],
                    rolling: Some(FactorSetRollingSpec {
                        step_bars: 20,
                        window_bars: 25,
                        eval_horizon: 1,
                        head_quantile: 0.25,
                        max_replacements: None,
                        auto_import_global: false,
                        watermark_mode: None,
                    }),
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let set_id = created_set.set.id;
    let set_task_id = created_set.set.build_task_id.unwrap();
    let db = Connection::open(f.dir.join("factors.db")).unwrap();
    db.execute(
        "UPDATE tasks SET status='running' WHERE task_id=?",
        [set_task_id],
    )
    .unwrap();
    f.store
        .execute_study_factor_set_build(set_task_id, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap()
        .unwrap();
    db.execute(
        "UPDATE tasks SET status='completed' WHERE task_id=?",
        [set_task_id],
    )
    .unwrap();

    // Small fast GRU config.
    let mut gru_cfg = GruTrainConfig {
        feature_set: BuiltinFeatureSet::None,
        train_window: 15,
        valid_window: 0,
        retrain_every: 15,
        embargo_days: Some(2),
        label_horizon: 1,
        seq_len: 3,
        min_valid_steps_ratio: 0.5,
        ..Default::default()
    };
    gru_cfg.gru.hidden_size = 4;
    gru_cfg.gru.num_layers = 1;
    gru_cfg.gru.epochs = 1;
    gru_cfg.gru.days_per_batch = 3;
    gru_cfg.gru.seeds = vec![11];
    gru_cfg.gru.device = DevicePreference::Cpu;

    let mut pv_cfg = gru_cfg.clone();
    pv_cfg.feature_set = BuiltinFeatureSet::OhlcvBasic;

    let seg1_eval = crate::segment_template(&study, 1).unwrap();
    let extra_snaps = vec![
        GruExtraFactorSnapshot {
            id: Some(f1.id),
            name: "f_one".into(),
            expr_hash: f1.expr_hash.clone(),
            expr_toml: f1.expr_toml.clone().unwrap(),
            warmup_days: 0,
        },
        GruExtraFactorSnapshot {
            id: Some(f2.id),
            name: "f_two".into(),
            expr_hash: f2.expr_hash.clone(),
            expr_toml: f2.expr_toml.clone().unwrap(),
            warmup_days: 0,
        },
    ];
    let pool = ComputePool::new(2);
    let (combo_out, pv_out) =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            let stop = AtomicBool::new(false);
            let r1 = backend
                .execute_request(
                    ComputeRequest::RunGruTrain(RunGruTrainRequest {
                        diagnose_cne5: false,
                        eval: seg1_eval.clone(),
                        gru_config: gru_cfg.clone(),
                        extra_factors: crate::gru::inputs(&extra_snaps),
                        device_preference: DevicePreference::Cpu,
                        fingerprint: None,
                        factor_set_slices: vec![],
                        fold_index_offset: 0,
                    }),
                    &stop,
                )
                .unwrap();
            let ComputeResponse::RunGruTrain(c_out) = r1 else {
                panic!("expected RunGruTrain");
            };
            let r2 = backend
                .execute_request(
                    ComputeRequest::RunGruTrain(RunGruTrainRequest {
                        diagnose_cne5: false,
                        eval: seg1_eval,
                        gru_config: pv_cfg.clone(),
                        extra_factors: vec![],
                        device_preference: DevicePreference::Cpu,
                        fingerprint: None,
                        factor_set_slices: vec![],
                        fold_index_offset: 0,
                    }),
                    &stop,
                )
                .unwrap();
            let ComputeResponse::RunGruTrain(p_out) = r2 else {
                panic!("expected RunGruTrain");
            };
            Ok::<_, FactorServiceError>((*c_out, *p_out))
        })
        .unwrap();

    let combo_sha = put_blob(
        &blobs_dir,
        combo_out.model_blob.bytes(&combo_out.blobs).unwrap(),
    )
    .unwrap();
    let pv_sha = put_blob(&blobs_dir, pv_out.model_blob.bytes(&pv_out.blobs).unwrap()).unwrap();
    let (combo_fac, _) = f
        .store
        .create_gru_factor(CreateGruFactorInput {
            name: Some("combo_gru"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Combine,
            mining_arena_id: None,
            job_id: None,
            study_id: Some(study.id),
            segment_seq: Some(1),
            model_blob_sha256: &combo_sha,
            factor_set_id: Some(set_id),
            gru_config: &gru_cfg,
            extra_factors: &extra_snaps,
            folds: &combo_out.folds,
            oos_predicted_cells: combo_out.oos_predicted_cells,
            report: &combo_out.report,
            fingerprint: None,
        })
        .unwrap();
    // Register standalone PV GRU (factor_set_id = NULL) directly in factors + study_factors (accepted).
    let pv_fid = 777_i64;
    let pv_cfg_json = serde_json::to_string(&pv_cfg).unwrap();
    let pv_folds_json = serde_json::to_string(&pv_out.folds).unwrap();
    f.store
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                 VALUES(?1, 'cn_a', 'pv_gru_standalone', 'gru', NULL, ?2, NULL, NULL, 'gru', '2023-01-01', '2023-01-01')",
                rusqlite::params![pv_fid, pv_out.report.expr_hash],
            )?;
            tx.execute(
                "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                 VALUES(?1, 'all-stock', '000300.SH', 0, ?2, ?3, ?4, '[]', ?5, ?6, ?7, NULL)",
                rusqlite::params![
                    pv_fid,
                    seg1_start.to_string(),
                    seg1_end.to_string(),
                    pv_cfg_json,
                    pv_sha,
                    pv_folds_json,
                    pv_out.oos_predicted_cells as i64,
                ],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                 VALUES(?1, ?2, 'accepted', 'seeded', '2023-01-01', '2023-01-01')",
                rusqlite::params![study.id, pv_fid],
            )?;
            Ok(())
        })
        .unwrap();

    // Advance to Seg 2 (HoldoutAudit) and append a Seg 2 slice introducing brand-new f3.
    f.store.advance_study(&study.id.to_string()).unwrap();
    let prev_slices = f.store.load_factor_set_slices(set_id).unwrap();
    let next_slice_seq = prev_slices.last().map_or(0, |s| s.slice_seq + 1);
    f.store
        .append_rolling_factor_set_slices(
            study.id,
            set_id,
            2,
            &[FactorSetSliceRecord {
                cne5: None,
                set_id,
                segment_seq: 2,
                slice_seq: next_slice_seq,
                window_start: seg1_start.to_string(),
                window_end: seg1_end.to_string(),
                effective_date: seg2_start.to_string(),
                eval_config_hash: "h_gru_seg2".into(),
                factor_ids: vec![f1.id, f3.id],
                field_group_counts: std::collections::BTreeMap::new(),
                quota_shortfalls: Vec::new(),
                replaced_count: 1,
                jaccard_prev: Some(1.0 / 3.0),
                created_at: String::new(),
            }],
        )
        .unwrap();

    // Both combo GRU and standalone PV GRU are pending for Seg 2 SegmentEval.
    let pending_gru: Vec<i64> = f
        .store
        .pending_gru_evaluations(study.id, 2)
        .unwrap()
        .1
        .into_iter()
        .map(|(rec, _)| rec.id)
        .collect();
    assert_eq!(pending_gru, vec![combo_fac.id, pv_fid]);

    // Trigger continuation + EvalGru for both models!
    let done_count = f
        .store
        .evaluate_accepted_lgbm_on_segment(study.id, 2, &mut data, &blobs_dir, None, None)
        .unwrap();
    assert_eq!(done_count, 2);

    // Verify combo GRU continuation record pinned old folds to [0, 1] and added new f3 + seg2 folds.
    let combo_seg2 = f
        .store
        .get_segment_gru_model(combo_fac.id, study.id, 2)
        .unwrap()
        .expect("combo gru seg2 model");
    assert!(combo_seg2.extra_factors.iter().any(|e| e.id == Some(f3.id)));
    assert_ne!(combo_seg2.model_blob_sha256, combo_sha);
    assert!(combo_seg2.folds.len() > combo_out.folds.len());
    let last_combo_fold = combo_seg2.folds.last().unwrap();
    assert!(last_combo_fold.pred_start >= seg2_start);
    assert!(last_combo_fold.train_end < last_combo_fold.pred_start);
    let combo_bytes =
        qsuite_storage::blobs::read_blob(&blobs_dir, &combo_seg2.model_blob_sha256).unwrap();
    let combo_headers = qsuite_factor_types::gru::inspect_gru_models_header(&combo_bytes).unwrap();
    assert_eq!(combo_headers[0].active_extra_indices, Some(vec![0, 1]));
    assert_eq!(
        combo_headers.last().unwrap().active_extra_indices,
        Some(vec![0, 2])
    );

    // Verify standalone PV GRU continuation record covers Seg 2 dates.
    let pv_seg2 = f
        .store
        .get_segment_gru_model(pv_fid, study.id, 2)
        .unwrap()
        .expect("standalone pv gru seg2 model");
    assert_ne!(pv_seg2.model_blob_sha256, pv_sha);
    assert!(pv_seg2.folds.len() > pv_out.folds.len());
    assert!(pv_seg2.folds.last().unwrap().pred_start >= seg2_start);

    // Re-check idempotency: no pending GRU evals remain.
    assert!(
        f.store
            .pending_gru_evaluations(study.id, 2)
            .unwrap()
            .1
            .is_empty()
    );

    // Verify study GRU slice resolver maps valid IDs, deduplicates, and rejects unknown IDs.
    let (wire_s, gru_s) = crate::gru::resolve_study_gru_slices(
        vec![FactorSetSliceRecord {
            cne5: None,
            set_id,
            segment_seq: 1,
            slice_seq: 0,
            window_start: seg1_start.to_string(),
            window_end: seg1_end.to_string(),
            effective_date: seg1_start.to_string(),
            eval_config_hash: "h".into(),
            factor_ids: vec![f1.id, f2.id, f1.id],
            field_group_counts: std::collections::BTreeMap::new(),
            quota_shortfalls: Vec::new(),
            replaced_count: 0,
            jaccard_prev: None,
            created_at: String::new(),
        }],
        &extra_snaps,
    )
    .unwrap();
    assert_eq!(wire_s.len(), 1);
    assert_eq!(gru_s[0].extra_indices, vec![0, 1]);
    assert!(
        crate::gru::resolve_study_gru_slices(
            vec![FactorSetSliceRecord {
                cne5: None,
                set_id,
                segment_seq: 1,
                slice_seq: 1,
                window_start: seg1_start.to_string(),
                window_end: seg1_end.to_string(),
                effective_date: seg1_start.to_string(),
                eval_config_hash: "h".into(),
                factor_ids: vec![999_999],
                field_group_counts: std::collections::BTreeMap::new(),
                quota_shortfalls: Vec::new(),
                replaced_count: 0,
                jaccard_prev: None,
                created_at: String::new(),
            }],
            &extra_snaps,
        )
        .is_err()
    );
}

#[test]
fn gru_rolling_continuation_sharded_and_idempotent_with_seg3_chain() {
    use qsuite_core::*;
    use qsuite_factor_types::gru::{BuiltinFeatureSet, DevicePreference, GruTrainConfig};
    use qsuite_storage::blobs::put_blob;
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse, KernelBackend, RunGruTrainRequest};
    use std::sync::atomic::AtomicBool;

    let f = Fixture::empty();
    let blobs_dir = f.dir.join("blobs");
    std::fs::create_dir_all(&blobs_dir).unwrap();
    let first = TradeDate::from_ymd(2023, 1, 2).unwrap().days_since_epoch();
    let dates: Vec<TradeDate> = (0..75)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i / 5) * 2).unwrap())
        .collect();
    let mut data = build_style_market(&f.dir, 14, &dates);
    let seg1_start = dates[20];
    let seg1_end = dates[35];
    let seg2_start = dates[36];
    let seg2_end = dates[59];
    let seg3_start = dates[60];
    let seg3_end = dates[74];
    let study = f
        .store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gru_sharded_e2e",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "s1".into(),
                    start_date: seg1_start.to_string(),
                    end_date: Some(seg1_end.to_string()),
                },
                StudySegmentInput {
                    name: "s2".into(),
                    start_date: seg2_start.to_string(),
                    end_date: Some(seg2_end.to_string()),
                },
                StudySegmentInput {
                    name: "s3".into(),
                    start_date: seg3_start.to_string(),
                    end_date: Some(seg3_end.to_string()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 2,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 3,
                },
            ],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            set_default: true,
        })
        .unwrap();

    // retrain_every = 2 over 24 Seg 2 days -> >= 12 folds >= MIN_GRU_SHARD_FOLDS (8) -> sharded!
    let mut cfg = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        train_window: 10,
        valid_window: 0,
        retrain_every: 2,
        embargo_days: Some(2),
        label_horizon: 1,
        seq_len: 2,
        min_valid_steps_ratio: 0.5,
        ..Default::default()
    };
    cfg.gru.hidden_size = 4;
    cfg.gru.num_layers = 1;
    cfg.gru.epochs = 1;
    cfg.gru.days_per_batch = 3;
    cfg.gru.seeds = vec![7];
    cfg.gru.device = DevicePreference::Cpu;

    let seg1_eval = crate::segment_template(&study, 1).unwrap();
    let pool = ComputePool::new(2);
    let base_out =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            let stop = AtomicBool::new(false);
            let res = backend
                .execute_request(
                    ComputeRequest::RunGruTrain(RunGruTrainRequest {
                        diagnose_cne5: false,
                        eval: seg1_eval,
                        gru_config: cfg.clone(),
                        extra_factors: vec![],
                        device_preference: DevicePreference::Cpu,
                        fingerprint: None,
                        factor_set_slices: vec![],
                        fold_index_offset: 0,
                    }),
                    &stop,
                )
                .unwrap();
            let ComputeResponse::RunGruTrain(out) = res else {
                panic!("expected RunGruTrain");
            };
            Ok::<_, FactorServiceError>(*out)
        })
        .unwrap();
    let base_sha = put_blob(
        &blobs_dir,
        base_out.model_blob.bytes(&base_out.blobs).unwrap(),
    )
    .unwrap();
    let fid = 888_i64;
    let cfg_json = serde_json::to_string(&cfg).unwrap();
    let folds_json = serde_json::to_string(&base_out.folds).unwrap();
    f.store
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                 VALUES(?1, 'cn_a', 'pv_sharded', 'gru', NULL, ?2, NULL, NULL, 'gru', '2023-01-01', '2023-01-01')",
                rusqlite::params![fid, base_out.report.expr_hash],
            )?;
            tx.execute(
                "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                 VALUES(?1, 'all-stock', '000300.SH', 0, ?2, ?3, ?4, '[]', ?5, ?6, ?7, NULL)",
                rusqlite::params![
                    fid,
                    seg1_start.to_string(),
                    seg1_end.to_string(),
                    cfg_json,
                    base_sha,
                    folds_json,
                    base_out.oos_predicted_cells as i64,
                ],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                 VALUES(?1, ?2, 'accepted', 'seeded', '2023-01-01', '2023-01-01')",
                rusqlite::params![study.id, fid],
            )?;
            Ok(())
        })
        .unwrap();

    // Advance to Seg 2 and trigger sharded continuation.
    f.store.advance_study(&study.id.to_string()).unwrap();
    let done2 = f
        .store
        .evaluate_accepted_lgbm_on_segment(study.id, 2, &mut data, &blobs_dir, None, None)
        .unwrap();
    assert_eq!(done2, 1);
    let seg2 = f
        .store
        .get_segment_gru_model(fid, study.id, 2)
        .unwrap()
        .expect("sharded seg2 model");
    assert!(seg2.folds.len() >= base_out.folds.len() + crate::gru::MIN_GRU_SHARD_FOLDS);

    // Direct re-entry is idempotent and returns the persisted seg2 record.
    let study_s2 = f.store.resolve_study(Some(&study.id.to_string())).unwrap();
    let factor_rec = f
        .store
        .get_factor_in_study(Some(study.id), &fid.to_string())
        .unwrap();
    let gru_spec = f
        .store
        .get_factor_detail_in_study(Some(study.id), &fid.to_string())
        .unwrap()
        .gru_spec
        .unwrap();
    let cached =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            crate::combine::ensure_segment_gru_continuation_model(
                &f.store,
                &study_s2,
                2,
                &factor_rec,
                &gru_spec,
                backend,
                &blobs_dir,
                &AtomicBool::new(false),
            )
        })
        .unwrap();
    assert_eq!(cached.model_blob_sha256, seg2.model_blob_sha256);

    // Advance to Seg 3 to verify chaining from latest_segment_gru_model_up_to(seg 2).
    f.store.advance_study(&study.id.to_string()).unwrap();
    let done3 = f
        .store
        .evaluate_accepted_lgbm_on_segment(study.id, 3, &mut data, &blobs_dir, None, None)
        .unwrap();
    assert_eq!(done3, 1);
    let seg3 = f
        .store
        .get_segment_gru_model(fid, study.id, 3)
        .unwrap()
        .expect("seg3 chained model");
    assert!(seg3.folds.len() > seg2.folds.len());
    assert!(seg3.folds.last().unwrap().pred_start >= seg3_start);
}

#[test]
fn open_ended_segment_gru_continuation_prepares_shards_and_matches_unsharded() {
    use qsuite_core::*;
    use qsuite_eval::ComputePool;
    use qsuite_factor_types::gru::{BuiltinFeatureSet, DevicePreference, GruTrainConfig};
    use qsuite_storage::blobs::put_blob;
    use qsuite_worker_proto::{
        ComputeDemandSpec, ComputeRequest, ComputeResponse, KernelBackend, OrderedProgressCallback,
        ProtoError, RequestStream, RunGruTrainRequest,
    };
    use std::sync::atomic::AtomicBool;

    struct RecordingBackend<'a> {
        inner: &'a mut dyn KernelBackend,
        prepare_calls: usize,
        shard_calls: usize,
        finalize_calls: usize,
        single_train_calls: usize,
        supply_reports: Vec<(String, usize, usize)>,
    }

    impl KernelBackend for RecordingBackend<'_> {
        fn report_supply_spec(
            &mut self,
            stage: &str,
            _spec: ComputeDemandSpec,
            units: usize,
            max_parallelism: usize,
        ) {
            self.supply_reports
                .push((stage.to_owned(), units, max_parallelism));
        }

        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> std::result::Result<ComputeResponse, ProtoError> {
            match &req {
                ComputeRequest::PrepareGru(_) => self.prepare_calls += 1,
                ComputeRequest::FinalizeGru(req) => {
                    assert!(!req.diagnose_cne5);
                    self.finalize_calls += 1;
                }
                ComputeRequest::RunGruTrain(_) => self.single_train_calls += 1,
                _ => {}
            }
            self.inner.execute_request(req, stop)
        }

        fn execute_request_with_progress(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
            on_progress: Option<&mut dyn FnMut(qsuite_worker_proto::KernelProgress)>,
        ) -> std::result::Result<ComputeResponse, ProtoError> {
            if matches!(&req, ComputeRequest::RunGruTrain(_)) {
                self.single_train_calls += 1;
            }
            self.inner
                .execute_request_with_progress(req, stop, on_progress)
        }

        fn execute_request_stream(
            &mut self,
            stream: RequestStream<'_>,
            stop: &AtomicBool,
            on_chunk: &mut qsuite_worker_proto::StreamChunkCallback<'_>,
        ) -> std::result::Result<(), ProtoError> {
            let mut counted = 0usize;
            let res = match stream {
                RequestStream::Ordered {
                    source,
                    on_progress,
                } => {
                    counted = source.len();
                    let progress: Option<&mut OrderedProgressCallback<'_>> = on_progress;
                    self.inner.execute_request_stream(
                        RequestStream::Ordered {
                            source,
                            on_progress: progress,
                        },
                        stop,
                        on_chunk,
                    )
                }
                other => self.inner.execute_request_stream(other, stop, on_chunk),
            };
            self.shard_calls += counted;
            res
        }
    }

    let f = Fixture::empty();
    let blobs_dir = f.dir.join("blobs");
    std::fs::create_dir_all(&blobs_dir).unwrap();
    let first = TradeDate::from_ymd(2023, 1, 2).unwrap().days_since_epoch();
    let dates: Vec<TradeDate> = (0..52)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i / 5) * 2).unwrap())
        .collect();
    let mut data = build_style_market(&f.dir, 10, &dates);
    let seg1_start = dates[20];
    let seg1_end = dates[35];
    let seg2_start = dates[36];
    // Open-ended segment (end_date = None) over 16 trading days with retrain_every = 4 -> 4 folds.
    let study = f
        .store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gru_open_ended_cont",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "s1".into(),
                    start_date: seg1_start.to_string(),
                    end_date: Some(seg1_end.to_string()),
                },
                StudySegmentInput {
                    name: "s2".into(),
                    start_date: seg2_start.to_string(),
                    end_date: None,
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            set_default: true,
        })
        .unwrap();

    // 4 folds * 2 seeds * ceil(10/10) = 8 effective work -> shards into 2 folds/shard (0..2, 2..4).
    let mut cfg = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        train_window: 10,
        valid_window: 0,
        retrain_every: 4,
        embargo_days: Some(2),
        label_horizon: 1,
        seq_len: 2,
        min_valid_steps_ratio: 0.5,
        ..Default::default()
    };
    cfg.gru.hidden_size = 4;
    cfg.gru.num_layers = 1;
    cfg.gru.epochs = 10;
    cfg.gru.days_per_batch = 3;
    cfg.gru.seeds = vec![7, 13];
    cfg.gru.device = DevicePreference::Cpu;

    let seg1_eval = crate::segment_template(&study, 1).unwrap();
    let seg2_eval = crate::segment_template(&study, 2).unwrap();
    assert!(seg2_eval.end.is_none());
    let pool = ComputePool::new(2);
    let (base_out, reference_seg2) =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            let stop = AtomicBool::new(false);
            let res1 = backend
                .execute_request(
                    ComputeRequest::RunGruTrain(RunGruTrainRequest {
                        diagnose_cne5: false,
                        eval: seg1_eval,
                        gru_config: cfg.clone(),
                        extra_factors: vec![],
                        device_preference: DevicePreference::Cpu,
                        fingerprint: None,
                        factor_set_slices: vec![],
                        fold_index_offset: 0,
                    }),
                    &stop,
                )
                .unwrap();
            let ComputeResponse::RunGruTrain(base_out) = res1 else {
                panic!("expected RunGruTrain seg1");
            };
            let res2 = backend
                .execute_request(
                    ComputeRequest::RunGruTrain(RunGruTrainRequest {
                        diagnose_cne5: false,
                        eval: seg2_eval.clone(),
                        gru_config: cfg.clone(),
                        extra_factors: vec![],
                        device_preference: DevicePreference::Cpu,
                        fingerprint: None,
                        factor_set_slices: vec![],
                        fold_index_offset: base_out.folds.len(),
                    }),
                    &stop,
                )
                .unwrap();
            let ComputeResponse::RunGruTrain(ref2) = res2 else {
                panic!("expected RunGruTrain seg2");
            };
            Ok::<_, FactorServiceError>((*base_out, *ref2))
        })
        .unwrap();
    assert_eq!(reference_seg2.folds.len(), 4);

    let base_sha = put_blob(
        &blobs_dir,
        base_out.model_blob.bytes(&base_out.blobs).unwrap(),
    )
    .unwrap();
    let fid = 990_i64;
    let cfg_json = serde_json::to_string(&cfg).unwrap();
    let folds_json = serde_json::to_string(&base_out.folds).unwrap();
    f.store
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                 VALUES(?1, 'cn_a', 'pv_open_ended', 'gru', NULL, ?2, NULL, NULL, 'gru', '2023-01-01', '2023-01-01')",
                rusqlite::params![fid, base_out.report.expr_hash],
            )?;
            tx.execute(
                "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                 VALUES(?1, 'all-stock', '000300.SH', 0, ?2, ?3, ?4, '[]', ?5, ?6, ?7, NULL)",
                rusqlite::params![
                    fid,
                    seg1_start.to_string(),
                    seg1_end.to_string(),
                    cfg_json,
                    base_sha,
                    folds_json,
                    base_out.oos_predicted_cells as i64,
                ],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                 VALUES(?1, ?2, 'accepted', 'seeded', '2023-01-01', '2023-01-01')",
                rusqlite::params![study.id, fid],
            )?;
            Ok(())
        })
        .unwrap();

    f.store.advance_study(&study.id.to_string()).unwrap();
    let study_s2 = f.store.resolve_study(Some(&study.id.to_string())).unwrap();
    let factor_rec = f
        .store
        .get_factor_in_study(Some(study.id), &fid.to_string())
        .unwrap();
    let gru_spec = f
        .store
        .get_factor_detail_in_study(Some(study.id), &fid.to_string())
        .unwrap()
        .gru_spec
        .unwrap();

    let (seg2, prepare_calls, shard_calls, finalize_calls, single_train_calls, supply_reports) =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            let mut spy = RecordingBackend {
                inner: backend,
                prepare_calls: 0,
                shard_calls: 0,
                finalize_calls: 0,
                single_train_calls: 0,
                supply_reports: Vec::new(),
            };
            let rec = crate::combine::ensure_segment_gru_continuation_model(
                &f.store,
                &study_s2,
                2,
                &factor_rec,
                &gru_spec,
                &mut spy,
                &blobs_dir,
                &AtomicBool::new(false),
            )?;
            Ok::<_, FactorServiceError>((
                rec,
                spy.prepare_calls,
                spy.shard_calls,
                spy.finalize_calls,
                spy.single_train_calls,
                spy.supply_reports,
            ))
        })
        .unwrap();

    assert_eq!(
        prepare_calls, 1,
        "open-ended continuation must call PrepareGru"
    );
    assert_eq!(
        shard_calls, 2,
        "4 folds * 2 seeds * 10 epochs must shard into 2 shards"
    );
    assert_eq!(finalize_calls, 1);
    assert_eq!(single_train_calls, 0);
    assert_eq!(
        supply_reports,
        vec![
            ("gru_continuation".to_owned(), 2, 2),
            ("gru_continuation".to_owned(), 8, 8),
            ("gru_continuation".to_owned(), 0, 0),
        ]
    );
    assert_eq!(
        seg2.folds.len(),
        base_out.folds.len() + reference_seg2.folds.len()
    );
    assert_eq!(
        &seg2.folds[base_out.folds.len()..],
        reference_seg2.folds.as_slice()
    );
    assert_eq!(
        seg2.oos_predicted_cells,
        base_out.oos_predicted_cells + reference_seg2.oos_predicted_cells
    );
    let base_models = qsuite_factor_types::gru::decode_gru_models_blob(
        base_out.model_blob.bytes(&base_out.blobs).unwrap(),
    )
    .unwrap();
    let ref_models = qsuite_factor_types::gru::decode_gru_models_blob(
        reference_seg2
            .model_blob
            .bytes(&reference_seg2.blobs)
            .unwrap(),
    )
    .unwrap();
    let combined_models = qsuite_factor_types::gru::decode_gru_models_blob(
        &qsuite_storage::blobs::read_blob(&blobs_dir, &seg2.model_blob_sha256).unwrap(),
    )
    .unwrap();
    assert_eq!(combined_models.len(), base_models.len() + ref_models.len());
    assert_eq!(&combined_models[base_models.len()..], ref_models.as_slice());
}

#[test]
fn segment_eval_allows_cross_study_static_factor_set_and_rejects_cross_study_rolling() {
    use qsuite_combine::{CombineConfig, LinearMethod, LinearTrainParams};
    use qsuite_core::*;
    use qsuite_factor_types::gru::{BuiltinFeatureSet, DevicePreference, GruTrainConfig};
    use qsuite_storage::blobs::put_blob;
    use qsuite_worker_proto::{ComputeRequest, ComputeResponse, KernelBackend, RunGruTrainRequest};
    use std::sync::atomic::AtomicBool;

    let f = Fixture::empty();
    let blobs_dir = f.dir.join("blobs");
    std::fs::create_dir_all(&blobs_dir).unwrap();
    let first = TradeDate::from_ymd(2023, 1, 2).unwrap().days_since_epoch();
    let dates: Vec<TradeDate> = (0..65)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i / 5) * 2).unwrap())
        .collect();
    let mut data = build_style_market(&f.dir, 14, &dates);
    let seg1_start = dates[20];
    let seg1_end = dates[44];
    let seg2_start = dates[45];
    let seg2_end = dates[64];
    let mk_study = |name: &str, set_default: bool| {
        f.store
            .create_study(CreateStudyInput {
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
                segments: &[
                    StudySegmentInput {
                        name: "s1".into(),
                        start_date: seg1_start.to_string(),
                        end_date: Some(seg1_end.to_string()),
                    },
                    StudySegmentInput {
                        name: "s2".into(),
                        start_date: seg2_start.to_string(),
                        end_date: Some(seg2_end.to_string()),
                    },
                ],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::HoldoutAudit,
                        segment_seq: 2,
                    },
                ],
                ignore_discovery_watermark: true,
                holdout_policy: HoldoutCombinePolicy::RollingContinuation,
                set_default,
            })
            .unwrap()
    };
    let study_a = mk_study("source_study", false);
    let study_b = mk_study("target_study", true);

    let f1_id = expression(&f.store, "close", FactorSource::Manual);
    let f2_id = expression(&f.store, "open", FactorSource::Manual);
    f.store
        .write_tx(|tx| {
            for sid in [study_a.id, study_b.id] {
                for fid in [f1_id, f2_id] {
                    tx.execute(
                        "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                         VALUES(?1, ?2, 'accepted', 'manual', '2023-01-01', '2023-01-01')
                         ON CONFLICT(study_id, factor_id) DO UPDATE SET status='accepted'",
                        [sid, fid],
                    )?;
                }
            }
            Ok(())
        })
        .unwrap();

    // Create a static factor set and a rolling factor set (with a slice row) owned by study_a.
    let static_set = f
        .store
        .create_study_factor_set(
            Some(&study_a.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "study_a_static".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f1_id, f2_id]),
                tags: vec![],
            },
        )
        .unwrap();
    let static_set_id = static_set.set.id;

    let rolling_set = f
        .store
        .create_study_factor_set(
            Some(&study_a.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "study_a_rolling".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    include_ids: vec![f1_id, f2_id],
                    rolling: Some(FactorSetRollingSpec {
                        step_bars: 20,
                        window_bars: 25,
                        eval_horizon: 1,
                        head_quantile: 0.25,
                        max_replacements: None,
                        auto_import_global: false,
                        watermark_mode: None,
                    }),
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let rolling_set_id = rolling_set.set.id;
    f.store
        .append_rolling_factor_set_slices(
            study_a.id,
            rolling_set_id,
            1,
            &[FactorSetSliceRecord {
                cne5: None,
                set_id: rolling_set_id,
                segment_seq: 1,
                slice_seq: 0,
                window_start: seg1_start.to_string(),
                window_end: seg1_end.to_string(),
                effective_date: seg1_start.to_string(),
                eval_config_hash: "h_cross_rolling".into(),
                factor_ids: vec![f1_id, f2_id],
                field_group_counts: std::collections::BTreeMap::new(),
                quota_shortfalls: Vec::new(),
                replaced_count: 0,
                jaccard_prev: None,
                created_at: String::new(),
            }],
        )
        .unwrap();

    // Train a Linear combine model in study_b and point its factor_set_id to study_a's static set.
    let mut lin_cfg = CombineConfig {
        train_window: 0,
        valid_window: 0,
        retrain_every: 10,
        label_horizon: 1,
        preprocess: qsuite_combine::FeaturePreprocess::None,
        ..Default::default()
    };
    lin_cfg.linear = Some(LinearTrainParams {
        method: LinearMethod::EqualRank,
        ..Default::default()
    });
    let lin_run = f
        .store
        .create_study_combine_run(
            Some(&study_b.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("cross_static_lin".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![f1_id, f2_id]),
                combine_config: lin_cfg,
                tags: vec![],
            },
        )
        .unwrap();
    let lin_done = f
        .store
        .execute_study_combine_run(lin_run.id, &mut data, &blobs_dir, None, None, None)
        .unwrap();
    let lin_fid = lin_done.result_factor_id.expect("linear result factor");

    // Train a standalone GRU model in study_b and point its factor_set_id to study_a's static set.
    let mut gru_cfg = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        train_window: 10,
        valid_window: 0,
        retrain_every: 10,
        embargo_days: Some(2),
        label_horizon: 1,
        seq_len: 2,
        min_valid_steps_ratio: 0.5,
        ..Default::default()
    };
    gru_cfg.gru.hidden_size = 4;
    gru_cfg.gru.num_layers = 1;
    gru_cfg.gru.epochs = 1;
    gru_cfg.gru.days_per_batch = 3;
    gru_cfg.gru.seeds = vec![7];
    gru_cfg.gru.device = DevicePreference::Cpu;
    let seg1_eval = crate::segment_template(&study_b, 1).unwrap();
    let pool = ComputePool::new(2);
    let gru_out =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            let stop = AtomicBool::new(false);
            let res = backend
                .execute_request(
                    ComputeRequest::RunGruTrain(RunGruTrainRequest {
                        diagnose_cne5: false,
                        eval: seg1_eval,
                        gru_config: gru_cfg.clone(),
                        extra_factors: vec![],
                        device_preference: DevicePreference::Cpu,
                        fingerprint: None,
                        factor_set_slices: vec![],
                        fold_index_offset: 0,
                    }),
                    &stop,
                )
                .unwrap();
            let ComputeResponse::RunGruTrain(out) = res else {
                panic!("expected RunGruTrain");
            };
            Ok::<_, FactorServiceError>(*out)
        })
        .unwrap();
    let gru_sha = put_blob(
        &blobs_dir,
        gru_out.model_blob.bytes(&gru_out.blobs).unwrap(),
    )
    .unwrap();
    let gru_fid = 999_101_i64;
    let gru_cfg_json = serde_json::to_string(&gru_cfg).unwrap();
    let gru_folds_json = serde_json::to_string(&gru_out.folds).unwrap();
    f.store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factor_combine_specs SET factor_set_id = ?1 WHERE factor_id = ?2",
                [static_set_id, lin_fid],
            )?;
            tx.execute(
                "UPDATE study_factors SET status='accepted' WHERE study_id = ?1 AND factor_id = ?2",
                [study_b.id, lin_fid],
            )?;
            tx.execute(
                "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                 VALUES(?1, 'cn_a', 'cross_static_gru', 'gru', NULL, ?2, NULL, NULL, 'gru', '2023-01-01', '2023-01-01')",
                rusqlite::params![gru_fid, gru_out.report.expr_hash],
            )?;
            tx.execute(
                "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                 VALUES(?1, 'all-stock', '000300.SH', 0, ?2, ?3, ?4, '[]', ?5, ?6, ?7, ?8)",
                rusqlite::params![
                    gru_fid,
                    seg1_start.to_string(),
                    seg1_end.to_string(),
                    gru_cfg_json,
                    gru_sha,
                    gru_folds_json,
                    gru_out.oos_predicted_cells as i64,
                    static_set_id,
                ],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                 VALUES(?1, ?2, 'accepted', 'seeded', '2023-01-01', '2023-01-01')",
                rusqlite::params![study_b.id, gru_fid],
            )?;
            Ok(())
        })
        .unwrap();

    // Advance study_b to segment 2: cross-study static factor_set_id must NOT abort segment_eval.
    f.store.advance_study(&study_b.id.to_string()).unwrap();
    let done = f
        .store
        .evaluate_accepted_lgbm_on_segment(study_b.id, 2, &mut data, &blobs_dir, None, None)
        .unwrap();
    assert_eq!(done, 2);
    assert!(
        f.store
            .get_segment_combine_model(lin_fid, study_b.id, 2)
            .unwrap()
            .is_some()
    );
    assert!(
        f.store
            .get_segment_gru_model(gru_fid, study_b.id, 2)
            .unwrap()
            .is_some()
    );

    // Cross-study rolling factor_set_id (with slices) must fail explicitly with context on both paths.
    f.store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factor_combine_specs SET factor_set_id = ?1 WHERE factor_id = ?2",
                [rolling_set_id, lin_fid],
            )?;
            tx.execute(
                "UPDATE factor_gru_specs SET factor_set_id = ?1 WHERE factor_id = ?2",
                [rolling_set_id, gru_fid],
            )?;
            tx.execute(
                "DELETE FROM factor_combine_segment_models WHERE factor_id = ?1 AND study_id = ?2 AND segment_seq = 2",
                [lin_fid, study_b.id],
            )?;
            tx.execute(
                "DELETE FROM factor_gru_segment_models WHERE factor_id = ?1 AND study_id = ?2 AND segment_seq = 2",
                [gru_fid, study_b.id],
            )?;
            tx.execute(
                "DELETE FROM study_segment_evals WHERE study_id = ?1 AND segment_seq = 2 AND factor_id IN (?2, ?3)",
                [study_b.id, lin_fid, gru_fid],
            )?;
            Ok(())
        })
        .unwrap();
    let (study_b_s2, lgbm_pending) = f.store.pending_lgbm_evaluations(study_b.id, 2).unwrap();
    let (_, gru_pending) = f.store.pending_gru_evaluations(study_b.id, 2).unwrap();
    let (lin_rec, mut lin_spec) = lgbm_pending.into_iter().next().expect("pending linear");
    let (gru_rec, gru_spec) = gru_pending.into_iter().next().expect("pending gru");
    assert_eq!(gru_spec.factor_set_id, Some(rolling_set_id));
    // lgbm::load_spec masks foreign factor_set_id to None via LEFT JOIN on study_id;
    // set it directly here so both continuation paths enforce the cross-study rolling guard.
    lin_spec.factor_set_id = Some(rolling_set_id);
    let (lin_err, gru_err, lin_static_ok) =
        qsuite_worker_proto::KernelSession::with_local_cache(&mut data, &pool, |backend| {
            let stop = AtomicBool::new(false);
            let e1 = crate::combine::ensure_segment_continuation_model(
                &f.store,
                &study_b_s2,
                2,
                &lin_rec,
                &lin_spec,
                backend,
                &blobs_dir,
                &stop,
            )
            .unwrap_err();
            let e2 = crate::combine::ensure_segment_gru_continuation_model(
                &f.store,
                &study_b_s2,
                2,
                &gru_rec,
                &gru_spec,
                backend,
                &blobs_dir,
                &stop,
            )
            .unwrap_err();
            lin_spec.factor_set_id = Some(static_set_id);
            let ok = crate::combine::ensure_segment_continuation_model(
                &f.store,
                &study_b_s2,
                2,
                &lin_rec,
                &lin_spec,
                backend,
                &blobs_dir,
                &stop,
            )?;
            Ok::<_, FactorServiceError>((e1, e2, ok))
        })
        .unwrap();
    assert!(lin_static_ok.folds.len() >= 2);
    for err in [lin_err, gru_err] {
        let msg = err.to_string();
        assert!(
            matches!(err, FactorServiceError::InvalidInput(_)),
            "expected InvalidInput, got {err:?}"
        );
        assert!(
            msg.contains(&format!("rolling factor set #{rolling_set_id}")),
            "{msg}"
        );
        assert!(msg.contains(&format!("study #{}", study_b.id)), "{msg}");
        assert!(!msg.to_lowercase().contains("not found"), "{msg}");
    }
}

mod post_neutralize;
mod scope_universe;

#[test]
fn rolling_continuation_inherits_post_neutralize_and_preserves_segment1() {
    assert_post_neutralize_continuation(qsuite_combine::PostNeutralizeStyle::Vol);
}

fn assert_post_neutralize_continuation(style: qsuite_combine::PostNeutralizeStyle) {
    use qsuite_core::*;
    use qsuite_factor_types::FactorSourceSpec;
    use qsuite_factor_types::combine::{
        CombineConfig, LinearMethod, LinearTrainParams, PostNeutralizeConfig,
        PostNeutralizeControls, PostNeutralizeStyle,
    };

    let f = Fixture::empty();
    let market = qsuite_store::DataStore::new(f.dir.join("market"));
    let blobs_dir = f.dir.join("blobs");
    let mut dates = Vec::new();
    for year in 2021..=2024 {
        for month in 1..=12u8 {
            for d in 1..=12u8 {
                if let Ok(td) = TradeDate::from_ymd(year, month, d) {
                    dates.push(td);
                }
            }
        }
    }
    let listed = "2010-01-01".parse().unwrap();
    let mut securities =
        vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Index", listed, None).unwrap()];
    let mut bars_by_year: std::collections::BTreeMap<i32, Vec<DailyBar>> =
        std::collections::BTreeMap::new();
    let mut industries = Vec::new();
    let mut capitals = Vec::new();
    let sector_names = ["银行", "电子", "医药", "化工"];
    for i in 0..36u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        let sec = sector_names[(i % 4) as usize];
        industries.push(SecurityIndustry {
            security_id: id,
            in_date: listed,
            out_date: None,
            sector: sec.into(),
            industry: format!("{sec}细分"),
            subindustry: format!("{sec}三级"),
        });
        capitals.push(ShareCapital {
            security_id: id,
            change_date: listed,
            total_shares: 1_000_000_000 + i64::from(36 - i) * 30_000_000,
            circulating_shares: 800_000_000 + i64::from(36 - i) * 20_000_000,
        });
        let mut px = 20.0_f64 + f64::from(i % 5);
        for (t, &td) in dates.iter().enumerate() {
            let sign = if (t + i as usize).is_multiple_of(2) {
                1.0
            } else {
                -1.0
            };
            let ret = sign * (0.008 + 0.0008 * f64::from(i));
            px = (px * (1.0 + ret)).max(1.0);
            let close_dec = Decimal::new((px * 100.0).round() as i64, 2);
            let open_dec = Decimal::new(((px * 0.999) * 100.0).round() as i64, 2);
            let vol = 5000_i64 + i64::from(36 - i) * 200 + (t as i64 * 13 % 100);
            bars_by_year.entry(td.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: td,
                open: open_dec,
                high: close_dec.max(open_dec),
                low: close_dec.min(open_dec),
                close: close_dec,
                pre_close: open_dec,
                volume: vol,
                amount: Decimal::from(vol * 100),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    market
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once(CALENDAR_START_DATE)
                    .chain(dates.iter().copied())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    market.publish_security_info(&securities).unwrap();
    market.publish_security_industry(&industries).unwrap();
    market.publish_share_capital(&capitals).unwrap();
    market
        .publish_market_tables(&[], &bars_by_year, true)
        .unwrap();
    let mut data = qsuite_data_engine::DataEngine::new(market);

    let segments = [
        StudySegmentInput {
            name: "train".into(),
            start_date: "2022-01-01".into(),
            end_date: Some("2023-06-30".into()),
        },
        StudySegmentInput {
            name: "holdout".into(),
            start_date: "2023-07-01".into(),
            end_date: Some("2024-12-12".into()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mut s_in = study_input("pn-rolling-e2e", &segments, &phases);
    s_in.min_list_days = 0;
    s_in.neutralize = "sector_size";
    s_in.ignore_discovery_watermark = true;
    s_in.holdout_policy = HoldoutCombinePolicy::RollingContinuation;
    let study = f.store.create_study(s_in).unwrap();
    let db = Connection::open(f.store.path()).unwrap();

    let mut fids = Vec::new();
    for (name, toml) in [
        ("v1", "[steps]\noutput = 'volume'"),
        ("v2", "[steps]\noutput = 'amount'"),
    ] {
        let rec = create_manual_in_study(&f.store, study.id, Some(name), toml);
        db.execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
            [study.id, rec.id],
        )
        .unwrap();
        fids.push(rec.id);
    }

    let pn = PostNeutralizeConfig {
        style,
        lookback_days: 20,
        strength: 0.6,
        controls: style.default_controls(),
    };
    let cfg = CombineConfig {
        train_window: 24,
        valid_window: 6,
        retrain_every: 12,
        label_horizon: 1,
        embargo_days: Some(2),
        post_neutralize: Some(pn.clone()),
        linear: Some(LinearTrainParams {
            method: LinearMethod::Regularized,
            alpha: 1.0,
            ..Default::default()
        }),
        ..Default::default()
    };
    cfg.validate().unwrap();
    let run = f
        .store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("pn_ridge".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(fids),
                combine_config: cfg,
                tags: vec![],
            },
        )
        .unwrap();
    let done = f
        .store
        .execute_study_combine_run(run.id, &mut data, &blobs_dir, None, None, None)
        .unwrap();
    let fid = done.result_factor_id.expect("result factor");
    let seg1_spec_before = f
        .store
        .get_factor_detail_in_study(Some(study.id), &fid.to_string())
        .unwrap()
        .lgbm_spec
        .unwrap();
    assert_eq!(
        seg1_spec_before.combine_config.post_neutralize,
        Some(pn.clone())
    );

    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
        [study.id, fid],
    )
    .unwrap();
    f.store.advance_study(&study.id.to_string()).unwrap();
    let eval_count = f
        .store
        .evaluate_accepted_lgbm_on_segment(study.id, 2, &mut data, &blobs_dir, None, None)
        .unwrap();
    assert_eq!(eval_count, 1);

    // Segment 1 spec and CAS blob remain immutable.
    let seg1_spec_after = f
        .store
        .get_factor_detail_in_study(Some(study.id), &fid.to_string())
        .unwrap()
        .lgbm_spec
        .unwrap();
    assert_eq!(
        seg1_spec_before.model_blob_sha256,
        seg1_spec_after.model_blob_sha256
    );
    let seg2_model = f
        .store
        .get_segment_combine_model(fid, study.id, 2)
        .unwrap()
        .expect("segment 2 continuation model");
    assert_ne!(
        seg2_model.model_blob_sha256,
        seg1_spec_before.model_blob_sha256
    );

    // FactorSourceSpec for segment 2 inherits post_neutralize and points to segment 2 blob.
    let src = f
        .store
        .get_factor_source_spec_for_study_segment(fid, study.id, 2)
        .unwrap();
    match src {
        FactorSourceSpec::Combine {
            post_neutralize,
            model_blob_sha256,
            ..
        } => {
            assert_eq!(post_neutralize, Some(pn));
            assert_eq!(model_blob_sha256.as_str(), seg2_model.model_blob_sha256);
        }
        other => panic!("expected Combine source spec, got {other:?}"),
    }

    // lgbm_eval_request_for_model & evaluate_archived_lgbm_factor must reject invalid post_neutralize upfront.
    let mut bad_cfg = seg1_spec_after.combine_config.clone();
    bad_cfg.post_neutralize = Some(PostNeutralizeConfig {
        style: PostNeutralizeStyle::Vol,
        lookback_days: 20,
        strength: 0.0,
        controls: PostNeutralizeControls::SectorSize,
    });
    assert!(
        crate::combine::lgbm_eval_request_for_model(
            None,
            seg1_spec_after.input_factors.clone(),
            seg1_spec_after.extra_factors.clone(),
            seg1_spec_after.model_blob_sha256.clone(),
            bad_cfg.clone(),
            vec![],
            "hash".into(),
            EvalConfig::new(dates[0]),
            &blobs_dir,
        )
        .is_err()
    );
    let mut bad_spec = seg1_spec_after.clone();
    bad_spec.combine_config = bad_cfg;
    let factor_rec = f
        .store
        .get_factor_detail_in_study(Some(study.id), &fid.to_string())
        .unwrap()
        .factor;
    let mut eval_check = EvalConfig::new(dates[40]);
    eval_check.end = Some(dates[50]);
    eval_check.universe = UniverseSpec::AllStock;
    eval_check.neutralize = Some(NeutralizeMode::SectorSize);
    eval_check.min_list_days = 0;
    let ctx_check =
        EvalContext::prepare(&mut data, &eval_check, 0, qsuite_factor::FieldSet::new()).unwrap();
    assert!(
        crate::combine::evaluate_archived_lgbm_factor(
            &bad_spec,
            &blobs_dir,
            None,
            &ctx_check,
            &eval_check,
            &factor_rec,
        )
        .is_err()
    );
}

#[test]
fn cn_a_study_fee_bps_flows_through_seed_factor_sets_combine_continuation_and_isolates_cache() {
    use qsuite_core::*;
    use qsuite_factor_types::combine::{CombineConfig, LinearMethod, LinearTrainParams};

    let f = Fixture::empty();
    let market = qsuite_store::DataStore::new(f.dir.join("market"));
    let blobs_dir = f.dir.join("blobs");
    let mut dates = Vec::new();
    for year in 2022..=2024 {
        for month in 1..=12u8 {
            for d in 1..=12u8 {
                if let Ok(td) = TradeDate::from_ymd(year, month, d) {
                    dates.push(td);
                }
            }
        }
    }
    let listed = "2010-01-01".parse().unwrap();
    let mut securities =
        vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Index", listed, None).unwrap()];
    let mut bars_by_year: std::collections::BTreeMap<i32, Vec<DailyBar>> =
        std::collections::BTreeMap::new();
    let mut industries = Vec::new();
    let mut capitals = Vec::new();
    let sector_names = ["银行", "电子", "医药", "化工"];
    for i in 0..24u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        let sec = sector_names[(i % 4) as usize];
        industries.push(SecurityIndustry {
            security_id: id,
            in_date: listed,
            out_date: None,
            sector: sec.into(),
            industry: format!("{sec}细分"),
            subindustry: format!("{sec}三级"),
        });
        capitals.push(ShareCapital {
            security_id: id,
            change_date: listed,
            total_shares: 1_000_000_000 + i64::from(24 - i) * 30_000_000,
            circulating_shares: 800_000_000 + i64::from(24 - i) * 20_000_000,
        });
        let mut px = 20.0_f64 + f64::from(i % 5);
        for (t, &td) in dates.iter().enumerate() {
            let sign = if (t + i as usize).is_multiple_of(2) {
                1.0
            } else {
                -1.0
            };
            let ret = sign * (0.008 + 0.0008 * f64::from(i));
            px = (px * (1.0 + ret)).max(1.0);
            let close_dec = Decimal::new((px * 100.0).round() as i64, 2);
            let open_dec = Decimal::new(((px * 0.999) * 100.0).round() as i64, 2);
            let vol = 5000_i64 + i64::from(24 - i) * 200 + (t as i64 * 13 % 100);
            bars_by_year.entry(td.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: td,
                open: open_dec,
                high: close_dec.max(open_dec),
                low: close_dec.min(open_dec),
                close: close_dec,
                pre_close: open_dec,
                volume: vol,
                amount: Decimal::from(vol * 100),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    market
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once(CALENDAR_START_DATE)
                    .chain(dates.iter().copied())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    market.publish_security_info(&securities).unwrap();
    market.publish_security_industry(&industries).unwrap();
    market.publish_share_capital(&capitals).unwrap();
    market
        .publish_market_tables(&[], &bars_by_year, true)
        .unwrap();

    let seg1_start = dates[80];
    let seg1_end = dates[dates.len() - 45];
    let seg2_start = dates[dates.len() - 44];
    let seg2_end = *dates.last().unwrap();

    // Global 0 bps arena vs Study with fee_bps = 15.0 (same segment window on seg1).
    let arena = f
        .store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "global-zero-fee",
            description: "",
            start_date: &seg1_start.to_string(),
            end_date: &seg1_end.to_string(),
            universe: "all-stock",
            benchmark: "000300.SH",
            neutralize: "sector",
            exec_price: "open",
            min_list_days: 0,
            ..Default::default()
        })
        .unwrap();

    let study = f
        .store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "study-fee-15",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "Train".into(),
                    start_date: seg1_start.to_string(),
                    end_date: Some(seg1_end.to_string()),
                },
                StudySegmentInput {
                    name: "Holdout".into(),
                    start_date: seg2_start.to_string(),
                    end_date: Some(seg2_end.to_string()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            set_default: true,
        })
        .unwrap();

    let f1_toml = "[steps]\noutput = 'ts_rank(close, 5)'";
    let f2_toml = "[steps]\noutput = '-ts_delta(close, 3)'";
    let f3_toml = "[steps]\noutput = 'ts_mean(volume, 5) / ts_mean(volume, 15)'";
    let mk_global = |name: &str, toml: &str| {
        let checked =
            qsuite_factor::check_factor(&qsuite_factor::FactorSpec::parse_toml(toml).unwrap())
                .unwrap();
        match f
            .store
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some(name),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        {
            CreateFactorOutcome::Created { factor }
            | CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
        }
    };
    let f1 = mk_global("f_fee_1", f1_toml);
    let _f2 = mk_global("f_fee_2", f2_toml);
    let _f3 = mk_global("f_fee_3", f3_toml);
    let db = Connection::open(f.store.path()).unwrap();

    let mut data = qsuite_data_engine::DataEngine::new(market);
    let pool = ComputePool::new(2);

    // 1. Evaluate f1 in 0 bps global arena first and archive it (fee_bps = 0.0).
    let mut arena_cfg = EvalConfig::new(seg1_start);
    arena_cfg.end = Some(seg1_end);
    arena_cfg.universe = UniverseSpec::AllStock;
    arena_cfg.benchmark = Some("000300.SH".parse().unwrap());
    arena_cfg.min_list_days = 0;
    arena_cfg.neutralize = Some(NeutralizeMode::Sector);
    arena_cfg.fee_bps = 0.0;
    let spec1 = qsuite_factor::FactorSpec::parse_toml(f1_toml).unwrap();
    let arena_rep = qsuite_eval::evaluate_factor_report(&mut data, &spec1, &arena_cfg).unwrap();
    assert_eq!(arena_rep.config.fee_bps, 0.0);
    let (_, arena_eval_id) = f
        .store
        .save_factor_eval_in_arena(arena.id, &f1.id.to_string(), &arena_rep)
        .unwrap();

    // 1b. Simulate pre-upgrade Study 24 state: attach f1 to the 15 bps study pointing at the old
    // 0.0 bps eval in study_segment_evals. Upgraded study seed MUST detect the fee_bps mismatch,
    // re-evaluate f1 at 15.0 bps, and overwrite study_segment_evals with the new 15.0 bps eval!
    f.store
        .save_factor_eval_in_study(study.id, Some(1), &f1.id.to_string(), &arena_rep)
        .unwrap();
    assert_eq!(
        f.store
            .get_study_detail(&study.id.to_string())
            .unwrap()
            .pending_sync_count,
        3
    );

    // 2. Run study seed on the 15 bps study: must NOT hit the 0 bps cache for f1, must re-evaluate
    // f1 (already in study with stale 0.0 eval) plus f2/f3, and must persist fee_bps=15.0.
    let seed_report = f
        .store
        .seed_study(
            Some(&study.id.to_string()),
            &mut data,
            Some(&pool),
            &StudySeedOptions::default(),
        )
        .unwrap();
    assert_eq!(seed_report.eval_cache_hits, 0);
    assert_eq!(seed_report.evaluated_count, 3);
    assert_eq!(seed_report.already_in_study_count, 1);
    assert_eq!(seed_report.synced_count, 2);
    assert_eq!(
        f.store
            .get_study_detail(&study.id.to_string())
            .unwrap()
            .pending_sync_count,
        0
    );
    // Re-running seed_study immediately after upgrade must find 0 candidates.
    let second_seed = f
        .store
        .seed_study(
            Some(&study.id.to_string()),
            &mut data,
            Some(&pool),
            &StudySeedOptions::default(),
        )
        .unwrap();
    assert_eq!(second_seed.evaluated_count, 0);
    let f1_detail = f
        .store
        .get_factor_detail_in_study(Some(study.id), &f1.id.to_string())
        .unwrap();
    let f1_seg1_eval = f1_detail
        .segment_history
        .iter()
        .find(|s| s.segment_seq == 1)
        .unwrap();
    assert_eq!(f1_seg1_eval.eval.fee_bps, 15.0);
    assert_ne!(f1_seg1_eval.eval.id, arena_eval_id);
    assert_ne!(
        f1_seg1_eval.eval.eval_config_hash,
        arena_rep.eval_config_hash
    );
    assert!(f1_seg1_eval.eval.ann_excess_return < arena_rep.portfolio.ann_excess_return);
    // Both 0.0 and 15.0 rows coexist cleanly in factor_evals without overwriting each other.
    let f1_fees: Vec<f64> = {
        let mut stmt = db
            .prepare("SELECT fee_bps FROM factor_evals WHERE factor_id=?1 ORDER BY fee_bps ASC")
            .unwrap();
        stmt.query_map([f1.id], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<f64>>>()
            .unwrap()
    };
    assert_eq!(f1_fees, vec![0.0, 15.0]);

    // 3. PIT factor set build on 15 bps study persists window evals with fee_bps = 15.0.
    let pit_spec = FactorSetFilterSpec {
        eval_start: Some(dates[90]),
        eval_end: Some(dates[200]),
        ..Default::default()
    };
    let pit_created = f
        .store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "pit-fee-15".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: pit_spec,
                factor_ids: None,
            },
        )
        .unwrap();
    let pit_task_id = pit_created.set.build_task_id.unwrap();
    db.execute(
        "UPDATE tasks SET status='running' WHERE task_id=?1",
        [pit_task_id],
    )
    .unwrap();
    let pit_detail = f
        .store
        .execute_study_factor_set_build(pit_task_id, &mut data, Some(&pool), None)
        .unwrap()
        .unwrap();
    let pit_hash: String = db
        .query_row(
            "SELECT eval_config_hash FROM study_factor_sets WHERE id=?1",
            [pit_detail.set.id],
            |r| r.get(0),
        )
        .unwrap();
    let pit_fees: Vec<f64> = {
        let mut stmt = db
            .prepare("SELECT fee_bps FROM factor_evals WHERE eval_config_hash=?1")
            .unwrap();
        stmt.query_map([pit_hash], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<f64>>>()
            .unwrap()
    };
    assert!(!pit_fees.is_empty());
    assert!(pit_fees.iter().all(|&v| v == 15.0));

    // 4. Rolling factor set build with auto_import_global=true + ScreenTop5 gate:
    // persists rolling window evals at fee_bps=15.0 and isolates factor_top5_screens under 15 bps hash.
    let mut rolling_spec = FactorSetFilterSpec {
        rolling: Some(FactorSetRollingSpec {
            step_bars: 30,
            window_bars: 40,
            eval_horizon: 5,
            head_quantile: 0.2,
            max_replacements: Some(2),
            auto_import_global: true,
            watermark_mode: None,
        }),
        ..Default::default()
    };
    rolling_spec.research.min_top5_ir_5d = Some(-100.0);
    let roll_created = f
        .store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "rolling-fee-15".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: rolling_spec,
                factor_ids: None,
            },
        )
        .unwrap();
    let roll_task_id = roll_created.set.build_task_id.unwrap();
    db.execute(
        "UPDATE tasks SET status='running' WHERE task_id=?1",
        [roll_task_id],
    )
    .unwrap();
    let roll_detail = f
        .store
        .execute_study_factor_set_build(roll_task_id, &mut data, Some(&pool), None)
        .unwrap()
        .unwrap();
    db.execute(
        "UPDATE tasks SET status='completed' WHERE task_id=?1",
        [roll_task_id],
    )
    .unwrap();
    let slices = f.store.load_factor_set_slices(roll_detail.set.id).unwrap();
    assert!(!slices.is_empty());
    for (idx, slice) in slices.iter().enumerate() {
        let slice_fees: Vec<f64> = {
            let mut stmt = db
                .prepare("SELECT fee_bps FROM factor_evals WHERE eval_config_hash=?1")
                .unwrap();
            stmt.query_map([&slice.eval_config_hash], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<f64>>>()
                .unwrap()
        };
        assert!(!slice_fees.is_empty());
        assert!(slice_fees.iter().all(|&v| v == 15.0));
        if idx == 0 {
            let screen_count: i64 = db
                .query_row(
                    "SELECT COUNT(*) FROM factor_top5_screens WHERE eval_config_hash=?1 AND horizon=5",
                    [&slice.eval_config_hash],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(
                screen_count >= 3,
                "expected ScreenTop5 rows under 15 bps hash on initial rolling window"
            );
        }
    }

    // 5. Linear combine run (sharded path: retrain_every=5) persists eval.fee_bps = 15.0.
    let combine_cfg = CombineConfig {
        window_mode: qsuite_combine::WindowMode::Rolling,
        train_window: 15,
        valid_window: 5,
        retrain_every: 5,
        embargo_days: None,
        linear: Some(LinearTrainParams {
            method: LinearMethod::Regularized,
            alpha: 1.0,
            ..Default::default()
        }),
        ..Default::default()
    };
    let run = f
        .store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("linear_fee_15".into()),
                description: None,
                factor_set_id: Some(roll_detail.set.id),
                input_factor_ids: None,
                combine_config: combine_cfg,
                base_factor_id: None,
                tags: vec![],
            },
        )
        .unwrap();
    let done = f
        .store
        .execute_study_combine_run(run.id, &mut data, &blobs_dir, None, Some(2), None)
        .unwrap();
    assert_eq!(done.status, StudyCombineRunStatus::Completed);
    let combo_id = done.result_factor_id.unwrap();
    let combo_detail = f
        .store
        .get_factor_detail_in_study(Some(study.id), &combo_id.to_string())
        .unwrap();
    let combo_seg1 = combo_detail
        .segment_history
        .iter()
        .find(|s| s.segment_seq == 1)
        .unwrap();
    assert_eq!(combo_seg1.eval.fee_bps, 15.0);

    // Accept combo factor, advance to segment 2 (holdout_audit), and run rolling_continuation evaluation.
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
        [study.id, combo_id],
    )
    .unwrap();
    f.store.advance_study(&study.id.to_string()).unwrap();
    let evaluated_holdout = f
        .store
        .evaluate_accepted_lgbm_on_segment(study.id, 2, &mut data, &blobs_dir, None, None)
        .unwrap();
    assert_eq!(evaluated_holdout, 1);
    let combo_after = f
        .store
        .get_factor_detail_in_study(Some(study.id), &combo_id.to_string())
        .unwrap();
    let combo_seg2 = combo_after
        .segment_history
        .iter()
        .find(|s| s.segment_seq == 2)
        .unwrap();
    assert_eq!(combo_seg2.eval.fee_bps, 15.0);
}

mod gp;
mod gru;
mod gru_5d_recovery;
mod shard_checkpoint;
