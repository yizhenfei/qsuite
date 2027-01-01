use super::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "qsuite-rolling-rank-corr-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn open(&self) -> FactorService {
        FactorService::open_pool_default(self.0.join("factors.db")).unwrap()
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn key(i: usize) -> [u8; 32] {
    let mut key = [0; 32];
    key[..size_of::<usize>()].copy_from_slice(&i.to_le_bytes());
    key
}

fn corr(mean_rank_corr: Option<f64>, overlap_days: usize) -> CachedRankCorrelation {
    CachedRankCorrelation {
        mean_rank_corr,
        overlap_days,
    }
}

#[test]
fn upgrade_v46_preserves_factors_and_reopens_exact_signed_values() {
    let dir = TestDir::new();
    let db = FactorService::open_at_version(dir.0.join("factors.db"), 46).unwrap();
    db.execute_batch(
        "INSERT INTO factors(id,source,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,created_at,updated_at)
         VALUES(7,'manual','[steps]\noutput=\"close\"','expr','canon','oriented','now','now');",
    ).unwrap();
    assert!(!db.table_exists(None, "rolling_rank_corr_cache").unwrap());
    drop(db);

    let store = dir.open();
    let rows = [
        (key(0), corr(None, 0)),
        (key(1), corr(Some(-0.0), 1)),
        (key(2), corr(Some(0.0), 2)),
        (key(3), corr(Some(-1.0), 3)),
        (key(4), corr(Some(1.0), 4)),
        (key(5), corr(Some(f64::from_bits(1)), 5)),
        (key(6), corr(Some((-0.75_f64).next_up()), 6)),
    ];
    let keys = rows.map(|(key, _)| key);
    assert!(
        store
            .load_rolling_rank_correlations(&keys)
            .unwrap()
            .is_empty()
    );
    store.upsert_rolling_rank_correlations(&rows).unwrap();
    drop(store);

    let reopened = dir.open();
    let hits = reopened.load_rolling_rank_correlations(&keys).unwrap();
    assert_eq!(hits.len(), rows.len());
    for (key, expected) in rows {
        assert_eq!(
            hits[&key].mean_rank_corr.map(f64::to_bits),
            expected.mean_rank_corr.map(f64::to_bits)
        );
        assert_eq!(hits[&key].overlap_days, expected.overlap_days);
    }
    let db = reopened.pool.read();
    assert!(
        db.prepare("SELECT 1 FROM factors WHERE id=7 AND expr_hash='expr'")
            .unwrap()
            .exists([])
            .unwrap()
    );
    assert!(
        !db.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn batches_ignore_duplicate_keys_and_evict_only_the_oldest_inserts() {
    let dir = TestDir::new();
    let store = dir.open();
    let a = corr(Some(-0.5), 9);
    let b = corr(None, 0);
    let keys = [key(9), key(2), key(5), key(1), key(3), key(9)];
    let insert = |rows: &[_]| store.insert_rolling_rank_correlations(rows, 3).unwrap();
    let load = || store.load_rolling_rank_correlations(&keys).unwrap();
    insert(&[(key(9), a), (key(9), b), (key(2), b), (key(5), a)]);
    insert(&[(key(9), b)]);
    assert_eq!(
        load(),
        HashMap::from([(key(9), a), (key(2), b), (key(5), a)])
    );
    insert(&[(key(9), b), (key(1), a), (key(5), b)]);
    assert_eq!(
        load(),
        HashMap::from([(key(2), b), (key(5), a), (key(1), a)])
    );
    insert(&[(key(3), b), (key(9), b)]);
    assert_eq!(
        load(),
        HashMap::from([(key(1), a), (key(3), b), (key(9), b)])
    );
}

#[test]
fn large_batches_prevalidate_then_round_trip_across_chunks() {
    let dir = TestDir::new();
    let store = dir.open();
    let mut rows: Vec<_> = (0..1025)
        .map(|i| (key(i), corr(Some(-0.25), i + 1)))
        .collect();
    let mut keys: Vec<_> = rows.iter().map(|r| r.0).collect();
    keys.extend([key(0), key(1025)]);
    for bad in [
        corr(None, 1),
        corr(Some(0.0), 0),
        corr(Some(f64::NAN), 0),
        corr(Some(f64::INFINITY), 1),
        corr(Some(f64::NEG_INFINITY), 1),
        corr(Some(1.0_f64.next_up()), 1),
        corr(Some((-1.0_f64).next_down()), 1),
        corr(Some(0.5), usize::MAX),
    ] {
        rows.push((key(0), bad));
        assert!(matches!(
            store.upsert_rolling_rank_correlations(&rows),
            Err(FactorServiceError::InvalidInput(_))
        ));
        rows.pop();
    }
    assert!(
        store
            .load_rolling_rank_correlations(&keys)
            .unwrap()
            .is_empty()
    );
    store.upsert_rolling_rank_correlations(&rows).unwrap();
    assert_eq!(
        store.load_rolling_rank_correlations(&keys).unwrap(),
        rows.into_iter().collect()
    );
}

#[test]
fn schema_rejects_invalid_rows_and_reads_detect_corruption() {
    let dir = TestDir::new();
    let store = dir.open();
    store
        .write_tx(|tx| {
            for values in [
                "NULL,NULL,0",
                "zeroblob(31),NULL,0",
                "zeroblob(33),NULL,0",
                "zeroblob(32),NULL,-1",
                "zeroblob(32),NULL,1",
                "zeroblob(32),0.0,0",
                "zeroblob(32),1,1",
                "zeroblob(32),'0.5',1",
                "zeroblob(32),-1.1,1",
                "zeroblob(32),1.1,1",
            ] {
                assert!(
                    tx.execute(
                        &format!("INSERT INTO rolling_rank_corr_cache VALUES({values})"),
                        []
                    )
                    .is_err(),
                    "{values}"
                );
            }
            tx.execute_batch(
                "PRAGMA ignore_check_constraints=ON;
             INSERT INTO rolling_rank_corr_cache VALUES(zeroblob(32),1,1);",
            )?;
            tx.execute(
                "INSERT INTO rolling_rank_corr_cache VALUES(?1,NULL,1)",
                [key(1)],
            )?;
            tx.execute_batch("PRAGMA ignore_check_constraints=OFF;")?;
            Ok(())
        })
        .unwrap();
    for k in [key(0), key(1)] {
        assert!(matches!(
            store.load_rolling_rank_correlations(&[k]),
            Err(FactorServiceError::Storage(_))
        ));
    }
}

#[test]
fn each_write_batch_checks_the_task_epoch_and_reads_stay_available() {
    let dir = TestDir::new();
    let store = dir.open();
    store.write_tx(|tx| {
        tx.execute_batch(
            "INSERT INTO tasks(task_id,kind,title,priority,status,run_epoch,created_at,enqueued_at,updated_at)
             VALUES(1,'factor_eval','eval',10,'running',1,'now','now','now');
             CREATE TEMP TRIGGER change_epoch AFTER INSERT ON rolling_rank_corr_cache
             WHEN NEW.rowid = 512 BEGIN UPDATE tasks SET run_epoch=2 WHERE task_id=1; END;"
        )?;
        Ok(())
    }).unwrap();
    let fenced = FactorService::from_pool(store.pool.for_task(1, 1));
    let rows: Vec<_> = (0..513).map(|i| (key(i), corr(None, 0))).collect();
    assert!(fenced.upsert_rolling_rank_correlations(&rows).is_err());
    fenced.upsert_rolling_rank_correlations(&[]).unwrap();
    assert!(
        fenced
            .load_rolling_rank_correlations(&[])
            .unwrap()
            .is_empty()
    );
    let keys: Vec<_> = rows.iter().map(|r| r.0).collect();
    assert_eq!(
        fenced.load_rolling_rank_correlations(&keys).unwrap(),
        rows[..512].iter().copied().collect()
    );
}
