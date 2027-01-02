use super::*;
use qsuite_factor_types::{cne5::Cne5Extra, gru::GruTrainConfig};
use qsuite_storage::blobs::put_blob;
use std::sync::atomic::{AtomicUsize, Ordering};

mod benchmark;
mod screening_tests;

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "qsuite-cne5-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn seed(db: &Connection) {
    db.execute_batch(
        r#"INSERT INTO studies(id,name,universe,benchmark,neutralize,exec_price,created_at,updated_at)
           VALUES(1,'first','all-stock','000300.SH','market','open','now','now'),
                 (2,'second','all-stock','000300.SH','market','open','now','now');
           INSERT INTO study_segments(study_id,seq,name,start_date,end_date,unlocked_at)
           VALUES(1,1,'train','2025-01-01','2025-06-30','now'),(1,2,'audit','2025-07-01',NULL,NULL),
                 (2,1,'train','2025-01-01','2025-06-30','now');
           INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES(1,'holdout_audit',2);
           INSERT INTO factors(id,source,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,created_at,updated_at)
           VALUES(7,'manual','[steps]
output="close"','expr','canon','oriented','now','now');
           INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
           VALUES(1,7,'accepted','manual','now','now');"#,
    ).unwrap();
}

fn fixture() -> (TestDir, FactorService, Cne5Archive) {
    let dir = TestDir::new();
    let store = FactorService::open_pool_default(dir.0.join("factors.db")).unwrap();
    store
        .write_tx(|tx| {
            seed(tx);
            Ok(())
        })
        .unwrap();
    let input = Cne5Archive {
        study_id: 1,
        segment_seq: 1,
        start_date: "2025-01-02".parse().unwrap(),
        end_date: "2025-06-30".parse().unwrap(),
        data_latest_date: "2025-09-05".parse().unwrap(),
        universe: "all-stock".into(),
        ret_kind: Cne5ReturnKind::O2o,
        eval_config_hash: "a".repeat(64),
        cne5_spec_hash: "b".repeat(64),
        daily_blob_sha256: put_blob(&store.blobs_dir(), b"daily curve").unwrap(),
        summary: Cne5SignalSummary {
            valid_days: 100,
            avg_coverage: 0.75,
            r2_total_mean: Some(0.5),
            r2_style_mean: Some(0.25),
            exp_mean: std::array::from_fn(|i| Some(i as f64)),
            exp_tstat: std::array::from_fn(|i| Some((i + 10) as f64)),
            raw_rank_ic_1d: Some(0.01),
            pure_rank_ic_1d: Some(0.02),
            pure_rank_ic_ann_ir_1d: Some(1.0),
            raw_rank_ic_5d: Some(0.03),
            pure_rank_ic_5d: Some(0.04),
            pure_rank_ic_ann_ir_5d: Some(2.0),
            raw_rank_ic_10d: Some(0.05),
            pure_rank_ic_10d: Some(0.06),
            pure_rank_ic_ann_ir_10d: Some(3.0),
            ic_retention_5d: Some(0.9),
            fm_ann_return: Some(0.125),
            fm_ir: Some(1.25),
            fm_nw_tstat: Some(-1.5),
            pure_top5_ann_excess_5d: Some(-0.125),
            pure_top5_ir_5d: None,
            extra: Cne5Extra {
                top_industries: vec![(801010, -0.25), (801030, 0.125)],
                exp_std: [Some(0.5); 10],
                head_exposures: [None; 10],
                raw_rank_ic_ann_ir: [None, Some(2.5), Some(-1.25)],
                ridge_days: 2,
            },
        },
    };
    (dir, store, input)
}

fn save(store: &FactorService, input: &Cne5Archive) -> Result<()> {
    store.write_tx(|tx| FactorService::archive_factor_cne5_in(tx, 7, input))
}

fn get(store: &FactorService, input: &Cne5Archive) -> Result<Option<Cne5Archive>> {
    store.get_factor_cne5(input.study_id, input.segment_seq, 7, &input.cne5_spec_hash)
}

fn execute(store: &FactorService, sql: &str) {
    store.write_tx(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

#[test]
fn v45_backup_and_upgrade_preserve_primary_eval_and_add_indexes_once() {
    let dir = TestDir::new();
    let path = dir.0.join("factors.db");
    let db = FactorService::open_at_version(&path, 45).unwrap();
    seed(&db);
    let f = record(&db, 1, 7).unwrap();
    let report = crate::tests::report(&f, "all-stock");
    let eval_id = eval::upsert_eval_report(&db, 7, &f.expr_hash, &report).unwrap();
    let primary = |db: &Connection| {
        db.query_row(
            "SELECT detail_json FROM factor_evals WHERE id=?1 AND factor_id=7",
            [eval_id],
            |row| row.get::<_, String>(0),
        )
        .unwrap()
    };
    let before = primary(&db);
    assert!(active_blob_hashes_in(&db).unwrap().is_empty());
    assert!(
        !db.prepare("SELECT 1 FROM sqlite_schema WHERE name='factor_cne5_evals'")
            .unwrap()
            .exists([])
            .unwrap()
    );
    drop(db);
    for _ in 0..2 {
        let db = FactorService::open_at_version(&path, 46).unwrap();
        assert_eq!(primary(&db), before);
        let indexes: BTreeSet<String> = db
            .prepare("SELECT name FROM pragma_index_list('factor_cne5_evals') WHERE origin='c'")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            indexes,
            BTreeSet::from([
                "idx_factor_cne5_blob".into(),
                "idx_factor_cne5_factor".into(),
                "idx_factor_cne5_pure_ir".into()
            ])
        );
        assert!(
            !db.prepare("PRAGMA foreign_key_check")
                .unwrap()
                .exists([])
                .unwrap()
        );
    }
}

#[test]
fn exact_window_refresh_replaces_metrics_and_cas_pointer_atomically() {
    let (_dir, store, mut input) = fixture();
    assert!(get(&store, &input).unwrap().is_none());
    let rolled_back: Result<()> = store.write_tx(|tx| {
        FactorService::archive_factor_cne5_in(tx, 7, &input)?;
        assert!(active_blob_hashes_in(tx)?.contains(&input.daily_blob_sha256));
        Err(FactorServiceError::Interrupted("task cancelled".into()))
    });
    assert!(matches!(
        rolled_back,
        Err(FactorServiceError::Interrupted(_))
    ));
    assert!(store.active_blob_hashes().unwrap().is_empty());
    save(&store, &input).unwrap();
    save(&store, &input).unwrap();
    assert_eq!(
        serde_json::to_value(get(&store, &input).unwrap().unwrap()).unwrap(),
        serde_json::to_value(&input).unwrap()
    );
    let db = store.initialized_reader().unwrap();
    let row = || {
        db.query_row("SELECT count(*), min(id) FROM factor_cne5_evals", [], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
        })
        .unwrap()
    };
    let (count, id) = row();
    assert_eq!(count, 1);
    assert_eq!(
        store.active_blob_hashes().unwrap(),
        BTreeSet::from([input.daily_blob_sha256.clone()])
    );
    input.daily_blob_sha256 = put_blob(&store.blobs_dir(), b"refreshed curve").unwrap();
    input.data_latest_date = "2026-01-01".parse().unwrap();
    input.eval_config_hash = "c".repeat(64);
    input.summary = Cne5SignalSummary::default();
    save(&store, &input).unwrap();
    assert_eq!(row(), (1, id));
    let loaded = get(&store, &input).unwrap().unwrap();
    assert_eq!(loaded.summary, input.summary);
    assert_eq!(loaded.eval_config_hash, input.eval_config_hash);
    assert_eq!(loaded.data_latest_date, input.data_latest_date);
    assert_eq!(
        store.active_blob_hashes().unwrap(),
        BTreeSet::from([input.daily_blob_sha256.clone()])
    );
    input.ret_kind = Cne5ReturnKind::C2c;
    assert!(matches!(save(&store, &input), Err(InvalidInput(_))));
    input.cne5_spec_hash = "d".repeat(64);
    assert!(get(&store, &input).unwrap().is_none());
    save(&store, &input).unwrap();
    assert_eq!(row().0, 2);
    assert_eq!(
        get(&store, &input).unwrap().unwrap().ret_kind,
        Cne5ReturnKind::C2c
    );
    assert!(
        !db.prepare("SELECT 1 FROM factor_evals")
            .unwrap()
            .exists([])
            .unwrap()
    );
    execute(
        &store,
        "DELETE FROM study_factors; DELETE FROM factors WHERE id=7;",
    );
    assert!(store.active_blob_hashes().unwrap().is_empty());
    assert!(
        !db.prepare("SELECT 1 FROM factor_cne5_evals")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn archive_rejects_bad_hashes_invalid_metrics_and_out_of_range_dates() {
    let (_dir, store, input) = fixture();
    for change in [
        |a: &mut Cne5Archive| a.daily_blob_sha256 = "F".repeat(64),
        |a: &mut Cne5Archive| a.eval_config_hash = "e".repeat(63),
        |a: &mut Cne5Archive| a.cne5_spec_hash = "g".repeat(64),
        |a: &mut Cne5Archive| a.universe = "000905.SH".into(),
        |a: &mut Cne5Archive| a.start_date = "2024-12-31".parse().unwrap(),
        |a: &mut Cne5Archive| a.end_date = "2025-07-01".parse().unwrap(),
        |a: &mut Cne5Archive| a.end_date = "2025-01-01".parse().unwrap(),
        |a: &mut Cne5Archive| a.data_latest_date = a.start_date,
        |a: &mut Cne5Archive| a.summary.avg_coverage = 1.1,
        |a: &mut Cne5Archive| a.summary.valid_days = 200,
        |a: &mut Cne5Archive| a.summary.extra.ridge_days = 101,
        |a: &mut Cne5Archive| a.summary.extra.top_industries = vec![(801010, 0.1); 4],
        |a: &mut Cne5Archive| a.summary.extra.top_industries[0].1 = f64::NAN,
        |a: &mut Cne5Archive| a.summary.extra.head_exposures[2] = Some(f64::INFINITY),
        |a: &mut Cne5Archive| a.summary.exp_tstat[5] = Some(f64::NAN),
        |a: &mut Cne5Archive| a.summary.fm_ir = Some(f64::NEG_INFINITY),
    ] {
        let mut bad = input.clone();
        change(&mut bad);
        assert!(
            matches!(
                save(&store, &bad),
                Err(InvalidInput(_) | StudyBoundaryViolation(_))
            ),
            "{bad:?}"
        );
    }
    assert!(store.active_blob_hashes().unwrap().is_empty());
    save(&store, &input).unwrap();
    for assignment in [
        "daily_blob_sha256='bad'",
        "window_hash='bad'",
        "avg_coverage=-1",
        "ret_kind='other'",
        "extra_json='[]'",
        "start_date='2025-02-30'",
        "end_date='2025-01-01'",
    ] {
        assert!(
            store
                .write_tx(|tx| Ok(
                    tx.execute(&format!("UPDATE factor_cne5_evals SET {assignment}"), [])?
                ))
                .is_err(),
            "{assignment}"
        );
    }
    assert_eq!(get(&store, &input).unwrap().unwrap().summary, input.summary);
}

#[test]
fn reads_recheck_study_membership_visibility_market_and_closed_status() {
    let (_dir, store, input) = fixture();
    save(&store, &input).unwrap();
    let other = Cne5Archive {
        study_id: 2,
        ..input.clone()
    };
    assert!(matches!(
        get(&store, &other),
        Err(FactorServiceError::NotFound(_))
    ));
    execute(
        &store,
        "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
        VALUES(2,7,'accepted','manual','now','now')",
    );
    assert!(get(&store, &other).unwrap().is_none());
    assert!(matches!(
        store.get_factor_cne5(1, 2, 7, &input.cne5_spec_hash),
        Err(StudyBoundaryViolation(_))
    ));
    execute(
        &store,
        "UPDATE study_segments SET unlocked_at=NULL WHERE study_id=1 AND seq=1",
    );
    assert!(matches!(
        get(&store, &input),
        Err(StudyBoundaryViolation(_))
    ));
    execute(
        &store,
        "UPDATE study_segments SET unlocked_at='now'; UPDATE studies SET market='crypto', universe='BTCUSDT'",
    );
    assert!(matches!(get(&store, &input), Err(InvalidInput(_))));
    assert!(matches!(save(&store, &input), Err(InvalidInput(_))));
    execute(
        &store,
        "UPDATE studies SET market='cn_a', universe='all-etf'",
    );
    assert!(matches!(save(&store, &input), Err(InvalidInput(_))));
    execute(
        &store,
        "UPDATE studies SET universe='all-stock', status='completed'",
    );
    assert!(matches!(
        save(&store, &input),
        Err(StudyBoundaryViolation(_))
    ));
    assert!(get(&store, &input).unwrap().is_some());
    execute(&store, "UPDATE factor_cne5_evals SET end_date='2025-07-01'");
    assert!(matches!(
        get(&store, &input),
        Err(StudyBoundaryViolation(_))
    ));
}

#[test]
fn source_and_holdout_settings_invalidate_only_dependent_windows() {
    let (_dir, store, input) = fixture();
    save(&store, &input).unwrap();
    let study = store.resolve_study(Some("1")).unwrap();
    let original = store
        .factor_cne5_inputs(&study, 1, 7, input.end_date)
        .unwrap();
    execute(&store, "UPDATE studies SET fee_bps=10 WHERE id=1");
    let stale = store.write_tx(|tx| {
        FactorService::archive_factor_cne5_if_current_in(tx, 7, &input, Some(&original.window_hash))
    });
    assert!(matches!(stale, Err(StudyBoundaryViolation(_))));
    assert!(get(&store, &input).unwrap().is_none());
    execute(
        &store,
        "UPDATE studies SET fee_bps=0, current_segment_seq=2 WHERE id=1;
        UPDATE study_segments SET unlocked_at='now' WHERE study_id=1 AND seq=2",
    );
    assert!(get(&store, &input).unwrap().is_some());
    let audit = Cne5Archive {
        segment_seq: 2,
        start_date: "2025-07-01".parse().unwrap(),
        end_date: "2025-09-05".parse().unwrap(),
        summary: Default::default(),
        ..input.clone()
    };
    store.write_tx(|tx| {
        let f = record(tx, 1, 7)?;
        let report = crate::tests::report(&f, "all-stock");
        let id = eval::upsert_eval_report(tx, 7, &f.expr_hash, &report)?;
        tx.execute("INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(1,7,1,?)", [id])?;
        FactorService::archive_factor_cne5_in(tx, 7, &audit)
    }).unwrap();
    execute(
        &store,
        "UPDATE factor_evals SET eval_config_hash='another snapshot'",
    );
    assert!(get(&store, &audit).unwrap().is_some());
    execute(&store, "UPDATE factor_evals SET decay=5");
    assert!(get(&store, &audit).unwrap().is_none());
    assert!(get(&store, &input).unwrap().is_some());
    execute(
        &store,
        "UPDATE factors SET expr_toml='[steps]
output=\"open\"' WHERE id=7",
    );
    assert!(get(&store, &input).unwrap().is_none());
}

#[test]
fn rolling_gru_uses_only_the_requested_segment_model() {
    let (_dir, store, mut input) = fixture();
    execute(&store, "UPDATE studies SET current_segment_seq=2,holdout_policy='rolling_continuation' WHERE id=1;
        UPDATE study_segments SET unlocked_at='now' WHERE study_id=1 AND seq=2;
        INSERT INTO factors(id,kind,source,expr_hash,created_at,updated_at) VALUES(8,'gru','gru','gru-hash','now','now');
        INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
        VALUES(1,8,'accepted','seeded','now','now')");
    store.write_tx(|tx| {
        tx.execute("INSERT INTO factor_gru_specs(factor_id,train_universe,train_benchmark,train_min_list_days,
            train_start_date,train_end_date,gru_config_json,extra_factors_json,model_blob_sha256,folds_json,oos_predicted_cells)
            VALUES(8,'all-stock','000300.SH',60,'2025-01-02','2025-06-30',?,'[]',?,'[]',1)",
            params![serde_json::to_string(&GruTrainConfig::default())?, "1".repeat(64)])?;
        FactorService::archive_factor_cne5_in(tx, 8, &input)
    }).unwrap();
    input.segment_seq = 2;
    input.start_date = "2025-07-01".parse().unwrap();
    input.end_date = input.data_latest_date;
    input.summary.valid_days = 30;
    assert!(matches!(
        store.get_factor_cne5(1, 2, 8, &input.cne5_spec_hash),
        Err(FactorServiceError::Conflict(_))
    ));
    store.write_tx(|tx| {
        tx.execute("INSERT INTO factor_gru_segment_models(factor_id,study_id,segment_seq,model_blob_sha256,folds_json,created_at)
            VALUES(8,1,2,?,'[]','now')", ["2".repeat(64)])?;
        FactorService::archive_factor_cne5_in(tx, 8, &input)
    }).unwrap();
    let lookup = |seq| {
        store
            .get_factor_cne5(1, seq, 8, &input.cne5_spec_hash)
            .unwrap()
    };
    assert_eq!(lookup(2).unwrap().start_date, input.start_date);
    let study = store.resolve_study(Some("1")).unwrap();
    let project = |end| store.factor_cne5_inputs(&study, 2, 8, end);
    assert!(matches!(
        project(input.end_date),
        Err(FactorServiceError::Conflict(_))
    ));
    execute(
        &store,
        r#"UPDATE factor_gru_segment_models SET folds_json='[{
        "fold_index":0,"train_start":"2025-01-02","train_end":"2025-06-30",
        "valid_start":"2025-07-02","valid_end":"2025-07-15",
        "pred_start":"2025-07-16","pred_end":"2025-08-20",
        "train_samples":100,"valid_samples":10,"pred_samples":30,"seeds":[]
    }]' "#,
    );
    assert!(matches!(
        project("2025-07-14".parse().unwrap()),
        Err(FactorServiceError::Conflict(_))
    ));
    assert!(project(input.end_date).is_ok());
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factor_gru_segment_models SET model_blob_sha256=?",
                ["3".repeat(64)],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(lookup(2).is_none());
    assert!(lookup(1).is_some());
}
