use crate::FactorResearchExt;
use qsuite_eval::*;
use qsuite_factor_store::*;
use rusqlite::Connection;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Fixture {
    dir: PathBuf,
    store: FactorStore,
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
            store: FactorStore::open_cli_default(dir.join("factors.db")),
            dir,
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
fn expression(store: &FactorStore, raw: &str, source: FactorSource) -> i64 {
    store
        .create_factor(CreateFactorInput {
            source,
            ..expr_input(&format!("[steps]\noutput = '{raw}'"))
        })
        .unwrap()
        .id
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
        name,
        description: "",
        universe: "all-stock",
        benchmark: "000300.SH",
        min_list_days: 60,
        neutralize: "sector",
        exec_price: "open",
        segments,
        phases,
        set_default: false,
    }
}
fn seed_test_study(store: &FactorStore, name: &str, split: bool) -> StudyRecord {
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
                binding(PhaseKind::FactorMining, 1),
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
fn expr_input(expr_toml: &str) -> CreateFactorInput<'_> {
    CreateFactorInput {
        expr_toml,
        name: None,
        description: None,
        parents: &[],
        source: FactorSource::Llm,
        source_model: None,
    }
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
fn curated(store: &FactorStore, id: i64) -> FactorCurationRecord {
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
                assert!(!run.stock_fp_hash.is_empty());
                stop.store(true, Ordering::Release);
            }),
        )
        .unwrap_err();
    assert_eq!(error, FactorStoreError::Interrupted("paused".into()));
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
        FactorStoreError::Interrupted("drain_requested".into())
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
    assert_eq!(err, FactorStoreError::Interrupted("drain_requested".into()));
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
fn curate_factors_four_stage_funnel_promotion_and_flat_pointers() {
    use CurationVerdict::*;
    let f = Fixture::new();
    let s = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(2);
    let opts = CurateOptions::default();
    let wrapper = expression(s, "-cs_rank(close)", FactorSource::Llm);
    let child = expression(s, "cs_rank(cs_rank(close))", FactorSource::Llm);
    s.curate_factors(&mut data, Some(&pool), &opts).unwrap();
    assert_eq!(curated(s, wrapper).verdict, Keep);
    assert_eq!(curated(s, child).canonical_factor_id, Some(wrapper));
    let manual = |expr| expression(s, expr, FactorSource::Manual);
    let clean = manual("close");
    let a = manual("ts_corr(close,volume,3)");
    let b = manual("ts_corr(volume,close,3)");
    let rank = manual("cs_rank(close)");
    let sparse = manual("ts_mean(close,60)");
    let ties = manual("high");
    let dead = manual("low");
    let near = manual("close + low");
    let dense1 = manual("cs_rank(close) + 0.6 * cs_rank(volume)");
    let dense2 = manual("cs_rank(close) + 1.3 * cs_rank(volume)");
    let run = s.curate_factors(&mut data, Some(&pool), &opts).unwrap();
    assert_eq!(curated(s, clean).verdict, Keep);
    for id in [wrapper, child, rank] {
        assert_eq!(curated(s, id).canonical_factor_id, Some(clean));
    }
    assert_eq!(curated(s, wrapper).verdict, DupRankWrapper);
    assert_eq!(curated(s, rank).verdict, DupRankWrapper);
    let db = Connection::open(s.path()).unwrap();
    assert!(
        !db.prepare("SELECT 1 FROM factor_fingerprints WHERE factor_id=?")
            .unwrap()
            .exists([wrapper])
            .unwrap()
    );
    assert_eq!(curated(s, a).verdict, Keep, "{run:?} {:?}", curated(s, a));
    assert_eq!(curated(s, b).verdict, DupAlgebraic);
    assert_eq!(curated(s, sparse).verdict, LowCoverage);
    assert_eq!(curated(s, ties).verdict, DegenerateTies);
    assert_eq!(curated(s, dead).verdict, EmpiricalDeadwood);
    assert_eq!(
        curated(s, dead).evidence_end_date.as_deref(),
        Some("2024-01-25")
    );
    assert_eq!(curated(s, near).verdict, DupNearIdentical);
    assert!(curated(s, near).canonical_corr.is_some_and(|r| r >= 0.95));
    assert_eq!(curated(s, dense1).verdict, Keep);
    assert_eq!(
        curated(s, dense2).verdict,
        DupDenseParam,
        "{:?}",
        curated(s, dense2)
    );
    s.set_curation_override(&dead.to_string(), Some(CurationOverride::ForceKeep))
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
    assert_eq!(curated(s, dead).verdict, EmpiricalDeadwood);
    s.curate_factors(&mut data, Some(&pool), &full).unwrap();
    assert_eq!(curated(s, dead).verdict, Keep);
    assert_eq!(
        curated(s, dead).manual_override,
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
fn seed_study_respects_curation_verdicts_asset_scope_time_firewall_and_orthogonality() {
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
    s.curate_factors(&mut data, Some(&pool), &CurateOptions::default())
        .unwrap();
    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "UPDATE factor_curations SET asset_scope='etf_only',verdict='keep',canonical_factor_id=factor_id WHERE factor_id=?",
        [etf],
    )
    .unwrap();
    db.execute("UPDATE factor_curations SET verdict='empirical_deadwood',canonical_factor_id=NULL,evidence_end_date='2024-01-25' WHERE factor_id=?",[dead]).unwrap();
    db.execute("UPDATE factor_curations SET verdict='keep',canonical_factor_id=factor_id WHERE factor_id=?",[similar]).unwrap();
    let mut seed = |name: &str, end: &str| {
        let segments = [StudySegmentInput {
            name: "train".into(),
            start_date: "2024-01-03".into(),
            end_date: Some(end.into()),
        }];
        let phases = [binding(PhaseKind::FactorMining, 1)];
        let mut input = study_input(name, &segments, &phases);
        input.neutralize = "none";
        input.min_list_days = 0;
        s.create_study(input).unwrap();
        s.seed_study(
            Some(name),
            &mut data,
            None,
            &StudySeedOptions {
                min_fitness: 0.0,
                compute_threads: Some(2),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let current = seed("current", "2024-01-25");
    assert_eq!(current.candidates_eligible, 2, "{current:?}");
    assert_eq!(current.accepted_count, 1, "{current:?}");
    assert_eq!(current.corr_rejected, 1);
    assert_eq!(current.accepted_factor_ids, [winner]);
    let cached = seed("cached", "2024-01-25");
    assert_eq!(cached.eval_cache_hits, 1);
    let past = seed("past", "2024-01-19");
    assert_eq!(past.candidates_eligible, 3);
    for report in [&current, &past, &cached] {
        assert_eq!(report.accepted_count, 1);
        let id = report.accepted_factor_ids[0];
        assert!(![dup, low, etf].contains(&id));
        assert!(db.prepare("SELECT 1 FROM study_factors sf JOIN study_segment_evals e USING(study_id,factor_id) JOIN factor_evals v ON v.id=e.eval_id AND v.factor_id=sf.factor_id WHERE sf.study_id=? AND sf.factor_id=? AND sf.status='accepted' AND sf.origin='seeded' AND e.segment_seq=1").unwrap().exists([report.study_id,id]).unwrap());
    }
    assert_fk(&db);
}

#[test]
fn curation_run_recovery_and_flipped_seed_match_stored_expression() {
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
    let phases = [binding(PhaseKind::FactorMining, 1)];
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
                min_fitness: 0.0,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(result.accepted_count, 1);
    let id = result.accepted_factor_ids[0];
    assert_ne!(id, original);
    let record = s
        .get_factor_in_study(Some(study.id), &id.to_string())
        .unwrap();
    let spec = qsuite_factor::FactorSpec::parse_toml(&record.expr_toml).unwrap();
    let mut cfg = EvalConfig::new("2024-01-03".parse().unwrap());
    cfg.universe = UniverseSpec::AllStock;
    cfg.neutralize = Some(NeutralizeMode::None);
    cfg.min_list_days = 0;
    let actual = evaluate_factor_report(&mut data, &spec, &cfg).unwrap();
    assert_eq!(actual.expr_hash, record.expr_hash);
    assert!(actual.rank_ic.mean.is_some_and(|x| x.is_sign_positive()));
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
    for n in 1..=130 {
        expression(store, &format!("high * {n}"), FactorSource::Manual);
    }
    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: "2024-01-03".into(),
        end_date: None,
    }];
    let phases = [binding(PhaseKind::FactorMining, 1)];
    let mut input = study_input("resume", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    let study = store.create_study(input).unwrap();
    let opts = StudySeedOptions {
        auto_curate: false,
        min_fitness: 0.0,
        ..Default::default()
    };
    let run = store.create_study_seed_run(Some("resume"), &opts).unwrap();
    let concurrent = store.create_study_seed_run(Some("resume"), &opts).unwrap();
    assert_ne!(run.id, concurrent.id);
    store.cancel_study_seed_run(concurrent.id).unwrap();
    let db = Connection::open(store.path()).unwrap();
    db.execute_batch(
        "CREATE TRIGGER take_over_after_chunk AFTER UPDATE OF evaluated_count ON study_seed_runs
        WHEN NEW.evaluated_count > 0 BEGIN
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
    assert_eq!(partial.evaluated_count, 128);
    assert_eq!(partial.candidates_total, 131);
    assert_eq!(partial.quality_passed_count, 1);
    assert!(db.prepare("SELECT 1 FROM study_seed_run_items WHERE run_id=? AND factor_id=? AND flipped AND eval_report_json IS NOT NULL").unwrap().exists([run.id,original]).unwrap());
    db.execute_batch("DROP TRIGGER take_over_after_chunk;
        UPDATE study_seed_run_items SET updated_at='checkpoint';
        CREATE TRIGGER reject_replay BEFORE INSERT ON study_seed_run_items
        WHEN EXISTS(SELECT 1 FROM study_seed_run_items WHERE run_id=NEW.run_id AND factor_id=NEW.factor_id)
        BEGIN SELECT RAISE(ABORT,'checkpoint replay'); END;").unwrap();
    store
        .record_study_seed_run_failure(run.id, "test", true)
        .unwrap();
    let queued = store.retry_study_seed_run(run.id).unwrap();
    assert_eq!(queued.evaluated_count, 128);
    stop.store(true, Ordering::Relaxed);
    assert!(matches!(execute(&mut data), Interrupted));
    stop.store(false, Ordering::Relaxed);
    let Completed(done) = execute(&mut data) else {
        panic!("interrupted")
    };
    assert_eq!(done.status, StudySeedRunStatus::Completed);
    assert_eq!(done.evaluated_count, 131);
    assert_eq!(done.deduped_count, 1);
    assert_eq!(done.flipped_count, 1);
    let report = done.report.unwrap();
    assert_eq!(report.accepted_count, 1);
    let sets = store.list_study_factor_sets(study.id).unwrap();
    assert_eq!(sets.len(), 1);
    assert_eq!(sets[0].name, format!("导入批次 #{}", run.id));
    assert_eq!(sets[0].source_seed_run_id, Some(run.id));
    assert_eq!(
        store
            .get_study_factor_set(Some(&study.name), sets[0].id)
            .unwrap()
            .factor_ids,
        report.accepted_factor_ids
    );
    assert!(matches!(execute(&mut data), Completed(_)));
    let counts: (usize, usize) = db
        .query_row(
            "SELECT count(*),sum(updated_at='checkpoint') FROM study_seed_run_items WHERE run_id=?",
            [run.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (131, 128));
    assert_eq!(db.query_row("SELECT count(*) FROM study_factors JOIN study_segment_evals USING(study_id,factor_id) WHERE study_id=?",[study.id],|r|r.get::<_,usize>(0)).unwrap(),1);
    assert_fk(&db);
}
#[test]
fn seed_quality_thresholds_apply_to_fresh_and_cached_evaluations() {
    let f = Fixture::new();
    let store = &f.store;
    let mut data = curation_market(&f);
    let pool = ComputePool::new(2);
    let factor = expression(store, "close", FactorSource::Manual);
    let mut run =
        |name: &str, min_ir, max_two_sided_turnover, min_positive_year_ratio, hits, accepted| {
            let segments = [StudySegmentInput {
                name: "train".into(),
                start_date: "2024-01-03".into(),
                end_date: Some("2024-01-25".into()),
            }];
            let phases = [binding(PhaseKind::FactorMining, 1)];
            let mut input = study_input(name, &segments, &phases);
            input.neutralize = "none";
            input.min_list_days = 0;
            store.create_study(input).unwrap();
            let options = StudySeedOptions {
                auto_curate: false,
                min_fitness: 0.0,
                min_ir,
                max_two_sided_turnover,
                min_positive_year_ratio,
                ..Default::default()
            };
            let report = store
                .seed_study(Some(name), &mut data, Some(&pool), &options)
                .unwrap();
            assert_eq!(report.eval_cache_hits, hits, "{name}");
            assert_eq!(report.signal_passed, 1, "{name}");
            assert_eq!(report.quality_passed, accepted, "{name}");
            assert_eq!(report.accepted_count, accepted, "{name}");
        };
    run("fresh", Some(0.0), Some(100.0), Some(1.0), 0, 1);
    let db = Connection::open(store.path()).unwrap();
    db.execute(
        "UPDATE factor_evals SET ir=0.8,two_sided_turnover=1.2,
         detail_json=json_insert(detail_json,'$.yearly_breakdown[#]',
            json_set(detail_json->'$.yearly_breakdown[0]','$.excess_pnl',0.0,'$.year',2025))
         WHERE factor_id=?",
        [factor],
    )
    .unwrap();
    run("boundary", Some(0.8), Some(1.2), Some(0.5), 1, 1);
    run("ir", Some(0.81), None, None, 1, 0);
    run("turnover", None, Some(1.19), None, 1, 0);
    run("years", None, None, Some(0.6), 1, 0);
    db.execute("UPDATE factor_evals SET ir=0,two_sided_turnover=NULL,detail_json=json_object('yearly_breakdown',json_array()) WHERE factor_id=?", [factor]).unwrap();
    run("legacy", None, None, None, 1, 0);
    run("zero", Some(0.0), None, None, 1, 1);
    run("missing-turnover", Some(0.0), Some(1.2), None, 1, 0);
    run("missing-years", Some(0.0), None, Some(0.0), 1, 0);
}

#[test]
fn seed_thresholds_default_for_legacy_options_and_reject_invalid_values() {
    let f = Fixture::new();
    let legacy: StudySeedOptions = serde_json::from_str(r#"{"min_fitness":0.25}"#).unwrap();
    assert_eq!(
        (
            legacy.min_ir,
            legacy.max_two_sided_turnover,
            legacy.min_positive_year_ratio
        ),
        (None, None, None)
    );
    for (ir, turnover, ratio) in [
        (f64::NAN, 1.0, 0.6),
        (0.8, -0.1, 0.6),
        (0.8, f64::INFINITY, 0.6),
        (0.8, 1.0, 1.1),
        (0.8, 1.0, -0.1),
        (0.8, 1.0, f64::NAN),
    ] {
        let options = StudySeedOptions {
            min_ir: Some(ir),
            max_two_sided_turnover: Some(turnover),
            min_positive_year_ratio: Some(ratio),
            ..legacy.clone()
        };
        assert!(matches!(
            f.store.create_study_seed_run(Some("test"), &options),
            Err(FactorStoreError::InvalidInput(_))
        ));
    }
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
        binding(PhaseKind::FactorMining, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mut contract = study_input("combo", &segments, &phases);
    contract.neutralize = "market";
    contract.min_list_days = 0;
    let study = s.create_study(contract).unwrap();
    let mut market = curation_market(&f);
    let models = f.dir.join("models");
    let mut ids = vec![];
    for (name, expr) in [("a", "open"), ("b", "high"), ("c", "low")] {
        let factor = s
            .create_factor(CreateFactorInput {
                name: Some(name),
                source: FactorSource::Manual,
                ..expr_input(&format!("[steps]\noutput = '{expr} / close'"))
            })
            .unwrap();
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
        s.execute_study_combine_run(first.id, &mut market, &models, None, Some(1), Some(&stop))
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
            s.execute_study_combine_run_with_backend(first.id, backend, &models, None)
        })
        .unwrap();
    assert_eq!(base.status, StudyCombineRunStatus::Completed);
    assert_eq!(base.done_folds, base.total_folds);
    assert!(base.done_folds > 1);
    let log = s.get_study_combine_run(base.id).unwrap().log_text;
    let mut lines = log.lines();
    assert!(lines.next().unwrap().starts_with("行情面板就绪"));
    assert!(
        lines
            .next()
            .unwrap()
            .starts_with("特征矩阵与远期标签构建完成")
    );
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
        matches!(s.create_study_combine_run(None,&input),Err(FactorStoreError::Conflict(m)) if m.contains(&format!("#{base_id}")))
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
        .execute_study_combine_run(next.id, &mut market, &models, None, Some(1), None)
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
        s.evaluate_accepted_lgbm_on_segment(study.id, 2, &mut market, &models, None, None),
        Err(FactorStoreError::StudyBoundaryViolation(_))
    ));
    s.advance_study("combo").unwrap();
    let path = models.join(&spec.model_artifacts[0].model_path);
    let original = std::fs::read(&path).unwrap();
    std::fs::write(&path, "corrupt").unwrap();
    assert!(
        s.evaluate_accepted_lgbm_on_segment(study.id, 2, &mut market, &models, None, None)
            .unwrap_err()
            .to_string()
            .contains("SHA-256")
    );
    std::fs::write(path, original).unwrap();
    assert_eq!(
        s.evaluate_accepted_lgbm_on_segment(study.id, 2, &mut market, &models, None, None)
            .unwrap(),
        2
    );
    assert_eq!(
        s.evaluate_accepted_lgbm_on_segment(study.id, 2, &mut market, &models, None, None)
            .unwrap(),
        0
    );
    assert_eq!(
        s.get_factor_detail("lgbm_1d_f2_v1")
            .unwrap()
            .segment_evals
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
        missed: bool,
    }
    impl KernelBackend for Failover<'_, '_> {
        fn parallel_threads(&self) -> usize {
            32
        }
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
                    if b.base_revision != 0 && !self.missed {
                        let out = KernelSession::with_local_cache(
                            self.session.data,
                            self.session.pool,
                            |cold| cold.execute(req, stop),
                        )?;
                        assert!(matches!(
                            out,
                            ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync)
                        ));
                        self.missed = true;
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
            missed: false,
        };
        assert_eq!(
            super::target_batch_size(&CurateOptions::default(), &backend),
            256
        );
        opts.batch_size = Some(3);
        s.curate_factors_with_backend(&mut backend, &opts, None)
            .unwrap();
        assert_eq!(backend.batches[0].len(), 3);
        assert!(!backend.batches[0].contains(&ids[1]));
        assert!(backend.missed, "{:?}", backend.screens);
        assert_eq!(backend.screens[2].0, 0);
        assert!(backend.screens[2].1 > 0);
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
fn seed_batch_counts_uncached_jobs_and_bounds_cache_only_checkpoints() {
    let raw = "[steps]\noutput = 'close'";
    let checked = super::compile(raw).unwrap();
    let mut seeds = (1..=1100).map(|id| super::SeedCandidate {
        id,
        raw: raw.into(),
        source: "manual".into(),
        checked: checked.clone(),
    });
    let cached = || super::CachedSeedEval {
        id: 1,
        mean: Some(0.0),
        fitness: None,
        ir: None,
        two_sided_turnover: None,
        detail: None,
    };
    let opts = StudySeedOptions::default();
    let mixed =
        super::collect_seed_chunk(&mut seeds, 128, &opts, |id| Ok((id % 3 != 0).then(cached)))
            .unwrap();
    assert_eq!(mixed.chunk.len(), 384);
    assert_eq!(
        mixed
            .jobs
            .iter()
            .map(|job| job.factor_id)
            .collect::<Vec<_>>(),
        (1..=128).map(|n| 3 * n).collect::<Vec<_>>()
    );
    let hits = super::collect_seed_chunk(&mut seeds, 128, &opts, |_| Ok(Some(cached()))).unwrap();
    assert!(hits.jobs.is_empty());
    assert_eq!(hits.chunk.len(), 512);
    assert_eq!(seeds.next().unwrap().id, 897);
}

#[test]
fn seed_exact_replay_ignores_rejected_predecessors_and_includes_gate_equality() {
    let limit = 0.88_f64;
    let exact = qsuite_worker_proto::ExactDedupOutput {
        historical_conflicts_by_pos: [(3, vec![(42, limit)])].into(),
        intra_round_corrs: vec![
            (0, 1, limit),
            (1, 2, 1.0),
            (0, 2, limit.next_down()),
            (3, 4, 1.0),
            (2, 5, limit.next_up()),
        ],
        ..Default::default()
    };
    assert_eq!(
        super::replay_seed_conflicts(6, limit, exact).unwrap(),
        [true, false, true, false, true, false]
    );
}

#[test]
fn seed_split_batches_promote_the_first_winner_for_historical_dedup() {
    use qsuite_worker_proto::*;
    use std::sync::atomic::AtomicBool;
    struct Limited<'a> {
        inner: &'a mut dyn KernelBackend,
        eval: Vec<usize>,
        exact: Vec<usize>,
        hits: Vec<u64>,
    }
    impl KernelBackend for Limited<'_> {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            match &req {
                ComputeRequest::EvalSeeds(b) => {
                    self.eval.push(b.items.len());
                    if b.items.len() > 3 {
                        return Err(ProtoError::TooLarge);
                    }
                }
                ComputeRequest::ExactDedup(b) => {
                    self.exact.push(b.candidates.len());
                    if b.candidates.len() > 3 {
                        return Err(ProtoError::TooLarge);
                    }
                    assert_eq!(b.intra_round_pairs.len(), 3);
                    assert_eq!(b.historical_factors.len(), self.hits.len());
                }
                _ => {}
            }
            let response = self.inner.execute_request(req, stop)?;
            if let ComputeResponse::DedupCompleted(out) = &response {
                self.hits.push(out.dedup.panel_cache_hits as u64);
                for &(_, _, corr) in &out.intra_round_corrs {
                    assert_eq!(corr.to_bits(), 1.0_f64.to_bits());
                }
            }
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
    let phases = [binding(PhaseKind::FactorMining, 1)];
    let mut input = study_input("split", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    f.store.create_study(input).unwrap();
    let run = f
        .store
        .create_study_seed_run(
            Some("split"),
            &StudySeedOptions {
                auto_curate: false,
                min_fitness: 0.0,
                ..Default::default()
            },
        )
        .unwrap();
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |inner| {
        let mut backend = Limited {
            inner,
            eval: vec![],
            exact: vec![],
            hits: vec![],
        };
        let StudySeedExecutionOutcome::Completed(done) = f
            .store
            .execute_study_seed_run_with_backend(run.id, &mut backend, None)
            .unwrap()
        else {
            panic!("interrupted")
        };
        assert_eq!(backend.eval, [6, 3, 3]);
        assert_eq!(backend.exact, [6, 3, 3]);
        assert_eq!(backend.hits, [0, 3]);
        let report = done.report.unwrap();
        assert_eq!(report.accepted_factor_ids, [first]);
        assert_eq!(report.corr_rejected, 5);
    });
}
