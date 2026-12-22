use super::*;
use qsuite_worker_proto::*;
use std::sync::{Arc, Mutex, atomic::AtomicBool};

#[derive(Default)]
struct Trace {
    second: bool,
    screen_calls: usize,
    warm_hits: usize,
    misses: usize,
    historical_uploads: Vec<i64>,
    supply: Vec<usize>,
}

#[derive(Clone)]
struct Backend {
    abort_screen: bool,
    kernel: Arc<ComputeKernel>,
    trace: Arc<Mutex<Trace>>,
}

impl Backend {
    fn new(market_dir: PathBuf, abort_screen: bool) -> Self {
        let engine =
            qsuite_data_engine::SharedDataEngine::new(qsuite_store::DataStore::new(market_dir));
        Self {
            abort_screen,
            kernel: Arc::new(ComputeKernel::new(
                Arc::new(engine),
                Arc::new(ComputePool::new(2)),
                Arc::new(DedupPanelCache::new(1024 * 1024)),
            )),
            trace: Default::default(),
        }
    }
}

impl KernelBackend for Backend {
    fn report_supply(&mut self, kind: ComputeKind, n: usize, parallel: usize) {
        assert_eq!(kind, ComputeKind::CurateInspect);
        assert_eq!(parallel, n);
        self.trace.lock().unwrap().supply.push(n);
    }
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        if self.abort_screen && matches!(&req, ComputeRequest::CurateScreen(_)) {
            return Err(ProtoError::Cancelled);
        }
        let is_screen = matches!(&req, ComputeRequest::CurateScreen(_));
        if let ComputeRequest::CurateScreen(b) = &req {
            let mut t = self.trace.lock().unwrap();
            t.screen_calls += 1;
            if t.second {
                if b.scope == ScreenScope::Bucket
                    && b.base_revision != 0
                    && !b.candidates.is_empty()
                    && b.added_reps.is_empty()
                {
                    t.warm_hits += 1;
                }
                t.historical_uploads.extend(
                    b.added_reps
                        .iter()
                        .filter(|r| r.factor_id <= INITIAL)
                        .map(|r| r.factor_id),
                );
            }
        }
        let result = self.kernel.execute(req, stop)?;
        if is_screen
            && matches!(
                &result,
                ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync)
            )
        {
            self.trace.lock().unwrap().misses += 1;
        }
        Ok(result)
    }
}

const INITIAL: i64 = 4;
type Snapshot = Vec<Vec<rusqlite::types::Value>>;
fn snapshot(store: &FactorService) -> Snapshot {
    let db = Connection::open(store.path()).unwrap();
    assert_fk(&db);
    let mut out = Vec::new();
    for table in ["factor_curations", "factor_fingerprints"] {
        let mut stmt = db
            .prepare(&format!(
                "SELECT * FROM {table} ORDER BY factor_id,fp_config_hash"
            ))
            .unwrap();
        let columns = stmt
            .column_names()
            .enumerate()
            .filter_map(|(i, name)| (!matches!(name, "created_at" | "curated_at")).then_some(i))
            .collect::<Vec<_>>();
        let mut rows = stmt.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            out.push(
                columns
                    .iter()
                    .map(|&i| {
                        let value: rusqlite::types::Value = row.get(i).unwrap();
                        match value {
                            rusqlite::types::Value::Real(n) => {
                                rusqlite::types::Value::Blob(n.to_le_bytes().to_vec())
                            }
                            other => other,
                        }
                    })
                    .collect(),
            );
        }
    }
    out
}

#[test]
fn logical_screen_stream_keeps_warm_shards_and_matches_serial_bit_for_bit() {
    use CurationVerdict::*;
    let f = Fixture::new();
    drop(curation_market(&f));
    let s = &f.store;
    let mut backend = Backend::new(f.dir.join("market"), false);
    let opts = CurateOptions {
        batch_size: Some(2),
        ..Default::default()
    };
    let manual = |raw| expression(s, raw, FactorSource::Manual);
    let wrapper = expression(s, "-cs_rank(close)", FactorSource::Llm);
    let corr = manual("ts_corr(close,volume,3)");
    let dense = manual("cs_rank(close) + 0.6 * cs_rank(volume)");
    let other = manual("cs_rank(close) + 1.3 * cs_rank(volume)");
    assert_eq!(other, INITIAL);
    s.curate_factors_with_backend(&mut backend, &opts, None)
        .unwrap();
    assert_eq!(curated(s, wrapper).verdict, Keep);
    assert_eq!(curated(s, dense).verdict, Keep);
    let row = curated(s, other);
    assert_eq!(row.verdict, Keep);
    let first = snapshot(s);
    backend.trace.lock().unwrap().second = true;
    let clean = manual("close");
    let near = manual("close + low");
    let rank = manual("cs_rank(close)");
    let algebraic = manual("ts_corr(volume,close,3)");
    manual("high");
    manual("low");
    manual("ts_mean(close,60)");
    manual("ts_corr(open,volume,3)");
    manual("ts_corr(volume,open,3)");
    s.curate_factors_with_backend(&mut backend, &opts, None)
        .unwrap();
    assert_eq!(curated(s, wrapper).verdict, Keep);
    assert_eq!(curated(s, clean).verdict, Keep);
    assert_eq!(curated(s, rank).verdict, DupNearIdentical);
    assert_eq!(curated(s, rank).canonical_factor_id, Some(clean));
    assert!(curated(s, rank).canonical_corr.unwrap() >= 0.98);
    assert_eq!(curated(s, algebraic).canonical_factor_id, Some(corr));
    assert_eq!(curated(s, algebraic).verdict, DupAlgebraic);
    assert_eq!(curated(s, near).verdict, DupNearIdentical);
    assert_eq!(curated(s, near).canonical_factor_id, Some(clean));
    assert!(curated(s, near).canonical_corr.unwrap() >= 0.98);
    let t = backend.trace.lock().unwrap();
    assert_eq!(t.supply.last(), Some(&0));
    assert!(t.supply.contains(&9));
    assert!(t.warm_hits > 0);
    assert_eq!(t.misses, 0);
    assert!(t.historical_uploads.is_empty());
    let second = snapshot(s);

    // Compare against a fresh single-call local run on the same market snapshot.
    let ref_f = Fixture::new();
    let mut ref_data =
        qsuite_data_engine::DataEngine::new(qsuite_store::DataStore::new(f.dir.join("market")));
    let rmanual = |raw| expression(&ref_f.store, raw, FactorSource::Manual);
    expression(&ref_f.store, "-cs_rank(close)", FactorSource::Llm);
    rmanual("ts_corr(close,volume,3)");
    rmanual("cs_rank(close) + 0.6 * cs_rank(volume)");
    rmanual("cs_rank(close) + 1.3 * cs_rank(volume)");
    ref_f
        .store
        .curate_factors(&mut ref_data, None, &opts)
        .unwrap();
    assert_eq!(first, snapshot(&ref_f.store));
    rmanual("close");
    rmanual("close + low");
    rmanual("cs_rank(close)");
    rmanual("ts_corr(volume,close,3)");
    rmanual("high");
    rmanual("low");
    rmanual("ts_mean(close,60)");
    rmanual("ts_corr(open,volume,3)");
    rmanual("ts_corr(volume,open,3)");
    ref_f
        .store
        .curate_factors(&mut ref_data, None, &opts)
        .unwrap();
    assert_eq!(second, snapshot(&ref_f.store));
}

#[test]
fn intra_batch_near_duplicate_is_folded_without_historical_reps() {
    let f = Fixture::new();
    drop(curation_market(&f));
    let mut backend = Backend::new(f.dir.join("market"), false);
    let clean = expression(&f.store, "close", FactorSource::Manual);
    let near = expression(&f.store, "close + low", FactorSource::Manual);
    f.store
        .curate_factors_with_backend(&mut backend, &CurateOptions::default(), None)
        .unwrap();
    let row = curated(&f.store, near);
    assert_eq!(row.verdict, CurationVerdict::DupNearIdentical);
    assert_eq!(row.canonical_factor_id, Some(clean));
    assert!(row.canonical_corr.unwrap() >= 0.95);
}

#[test]
fn failed_screen_aborts_and_clears_forecast() {
    let f = Fixture::new();
    drop(curation_market(&f));
    let mut backend = Backend::new(f.dir.join("market"), true);
    for raw in ["close", "ts_corr(close,volume,3)"] {
        expression(&f.store, raw, FactorSource::Manual);
    }
    let opts = CurateOptions {
        batch_size: Some(1),
        ..Default::default()
    };
    assert!(matches!(
        f.store
            .curate_factors_with_backend(&mut backend, &opts, None),
        Err(FactorServiceError::Interrupted(_))
    ));
    let trace = backend.trace.lock().unwrap();
    assert_eq!(trace.supply.last(), Some(&0));
}
