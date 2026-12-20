use super::*;
use qsuite_worker_proto::*;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, atomic::AtomicBool},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Local,
    Cluster,
    Warm,
    Disconnect,
    Memory,
    Abort,
}

#[derive(Default)]
struct Trace {
    second: bool,
    offline: bool,
    reduced: bool,
    inspected_in_background: bool,
    first_screens: BTreeSet<u64>,
    cancelled: bool,
    historical_uploads: Vec<i64>,
    misses: usize,
    workers: BTreeSet<u64>,
    probes: BTreeSet<u64>,
    streams: BTreeSet<u64>,
    supply: Vec<usize>,
}

#[derive(Clone)]
struct Backend {
    mode: Mode,
    forked: bool,
    nodes: Vec<Arc<ComputeKernel>>,
    trace: Arc<Mutex<Trace>>,
}

impl Backend {
    fn new(market_dir: PathBuf, mode: Mode) -> Self {
        let nodes = (0..if mode == Mode::Local { 1 } else { 3 })
            .map(|_| {
                let engine = qsuite_data_engine::SharedDataEngine::new(
                    qsuite_store::DataStore::new(market_dir.clone()),
                );
                Arc::new(ComputeKernel::new(
                    Arc::new(engine),
                    Arc::new(ComputePool::new(2)),
                    Arc::new(DedupPanelCache::new(1024 * 1024)),
                ))
            })
            .collect();
        Self {
            mode,
            forked: false,
            nodes,
            trace: Default::default(),
        }
    }
}

impl KernelBackend for Backend {
    fn fork(&self) -> Option<Box<dyn KernelBackend + Send>> {
        (self.mode != Mode::Local).then(|| {
            Box::new(Self {
                forked: true,
                ..self.clone()
            }) as Box<dyn KernelBackend + Send>
        })
    }
    fn report_supply(&mut self, kind: ComputeKind, n: usize, parallel: usize) {
        assert_eq!(kind, ComputeKind::CurateInspect);
        assert_eq!(parallel, n);
        self.trace.lock().unwrap().supply.push(n);
    }
    fn screen_nodes(&mut self, _: &AtomicBool) -> Result<Vec<ScreenShardNode>, ProtoError> {
        let offline = self.trace.lock().unwrap().offline;
        Ok((1..=self.nodes.len() as u64)
            .filter(|&id| !offline || id != 2)
            .map(|worker_id| ScreenShardNode {
                worker_id,
                memory_limit_mb: 512,
                dedup_cache_budget_bytes: 128 * 1024 * 1024,
            })
            .collect())
    }
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        if self.forked && matches!(&req, ComputeRequest::CurateInspect(_)) {
            self.trace.lock().unwrap().inspected_in_background = true;
            if self.mode == Mode::Abort {
                let start = std::time::Instant::now();
                while !stop.load(Ordering::Acquire) {
                    assert!(start.elapsed().as_secs() < 5);
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                self.trace.lock().unwrap().cancelled = true;
                return Err(ProtoError::Cancelled);
            }
        }
        self.nodes[0].execute(req, stop)
    }
    fn execute_on_worker(
        &mut self,
        id: u64,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        let ComputeRequest::CurateScreen(b) = &req else {
            panic!()
        };
        assert_eq!(self.forked, self.mode != Mode::Local);
        if self.mode == Mode::Warm && !b.candidates.is_empty() {
            let start = std::time::Instant::now();
            loop {
                let mut t = self.trace.lock().unwrap();
                t.first_screens.insert(id);
                if t.first_screens.len() == 3 && t.inspected_in_background {
                    break;
                }
                drop(t);
                assert!(
                    start.elapsed().as_secs() < 5,
                    "expected overlapping screens and inspect"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        if self.mode == Mode::Abort {
            let start = std::time::Instant::now();
            while !self.trace.lock().unwrap().inspected_in_background {
                assert!(
                    start.elapsed().as_secs() < 5,
                    "expected background inspect before aborting screen"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            return Err(ProtoError::Cancelled);
        }
        {
            let mut t = self.trace.lock().unwrap();
            if t.second && id == 2 {
                if self.mode == Mode::Disconnect && !t.offline {
                    t.offline = true;
                    return Err(ProtoError::Storage("pinned worker 2 unavailable".into()));
                }
                if self.mode == Mode::Memory && !t.reduced {
                    t.reduced = true;
                    return Err(ProtoError::InsufficientMemory("reduce".into()));
                }
            }
            if t.second {
                t.workers.insert(id);
                if b.base_revision != 0 && !b.candidates.is_empty() && b.added_reps.is_empty() {
                    t.probes.insert(id);
                }
                t.historical_uploads.extend(
                    b.added_reps
                        .iter()
                        .filter(|r| r.factor_id <= INITIAL)
                        .map(|r| r.factor_id),
                );
            }
            if let Some(key) = &b.bucket_key {
                if key.contains("#stream@") {
                    assert!(key.ends_with(&format!("#stream@{id}")));
                    assert_eq!(b.base_revision, 0);
                    t.streams.insert(id);
                } else {
                    assert_eq!(b.include_intra_candidates, key.contains("#shard0of"));
                }
            } else {
                assert_eq!(self.nodes.len(), 1);
            }
        }
        let result = self.nodes[id as usize - 1].execute(req, stop)?;
        if matches!(
            &result,
            ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync)
        ) {
            self.trace.lock().unwrap().misses += 1;
        }
        Ok(result)
    }
}

const INITIAL: i64 = 4;
type Snapshot = Vec<Vec<rusqlite::types::Value>>;
fn snapshot(store: &FactorStore) -> Snapshot {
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
            .iter()
            .enumerate()
            .filter_map(|(i, &name)| (!matches!(name, "created_at" | "curated_at")).then_some(i))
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

fn exercise(market_dir: &std::path::Path, mode: Mode) -> Vec<Snapshot> {
    use CurationVerdict::*;
    let f = Fixture::new();
    let s = &f.store;
    let mut backend = Backend::new(market_dir.to_path_buf(), mode);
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
    assert_eq!(row.verdict, DupDenseParam);
    assert!((0.88..0.95).contains(&row.canonical_corr.unwrap()));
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
    assert_eq!(curated(s, wrapper).canonical_factor_id, Some(clean));
    assert_eq!(curated(s, wrapper).verdict, DupRankWrapper);
    assert_eq!(curated(s, rank).coverage_ratio, None);
    assert_eq!(curated(s, rank).verdict, DupRankWrapper);
    assert_eq!(curated(s, algebraic).canonical_factor_id, Some(corr));
    assert_eq!(curated(s, algebraic).verdict, DupAlgebraic);
    assert_eq!(curated(s, near).verdict, DupNearIdentical);
    assert!(curated(s, near).canonical_corr.unwrap() >= 0.95);
    let t = backend.trace.lock().unwrap();
    assert_eq!(t.supply.last(), Some(&0));
    assert!(t.supply.contains(&9));
    assert_eq!(t.inspected_in_background, mode != Mode::Local);
    match mode {
        Mode::Warm => {
            assert_eq!(t.probes, [1, 2, 3].into());
            assert_eq!(t.misses, 0);
            assert!(t.historical_uploads.is_empty());
        }
        Mode::Disconnect => {
            assert!(t.offline);
            assert_eq!(t.workers, [1, 3].into());
            assert!(t.misses > 0);
        }
        Mode::Memory => assert_eq!(t.streams, [1, 2, 3].into()),
        _ => {}
    }
    vec![first, snapshot(s)]
}

#[test]
fn warm_shards_and_prefetch_match_serial_records_and_blobs_bit_for_bit() {
    let market_fixture = Fixture::new();
    drop(curation_market(&market_fixture));
    let market = market_fixture.dir.join("market");
    assert_eq!(
        exercise(&market, Mode::Local),
        exercise(&market, Mode::Warm)
    );
}

#[test]
fn intra_batch_near_duplicate_is_folded_without_historical_reps() {
    let f = Fixture::new();
    drop(curation_market(&f));
    let mut backend = Backend::new(f.dir.join("market"), Mode::Cluster);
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
fn pinned_worker_disconnect_repartitions_without_changing_results() {
    let market_fixture = Fixture::new();
    drop(curation_market(&market_fixture));
    let market = market_fixture.dir.join("market");
    assert_eq!(
        exercise(&market, Mode::Local),
        exercise(&market, Mode::Disconnect)
    );
}
#[test]
fn low_memory_retries_with_one_stream_bucket_per_worker() {
    let market_fixture = Fixture::new();
    drop(curation_market(&market_fixture));
    let market = market_fixture.dir.join("market");
    assert_eq!(
        exercise(&market, Mode::Local),
        exercise(&market, Mode::Memory)
    );
}
#[test]
fn failed_screen_aborts_and_joins_inspect_and_clears_forecast() {
    let f = Fixture::new();
    drop(curation_market(&f));
    let mut backend = Backend::new(f.dir.join("market"), Mode::Abort);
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
        Err(FactorStoreError::Interrupted(_))
    ));
    let trace = backend.trace.lock().unwrap();
    assert!(trace.cancelled);
    assert_eq!(trace.supply.last(), Some(&0));
}
