mod config;
pub mod crypto;
mod error;
mod grid;
mod loader;
mod panel;
pub mod quotes;
mod sampling;
mod scope;
mod shared;
pub use sampling::SamplePool;
mod simulation;
#[cfg(test)]
mod tests;
mod timing;

pub use config::*;
pub use crypto::{CryptoDataRequest, CryptoDataView, CryptoFundingEvent, load_crypto_view};
pub use error::DataEngineError;
use grid::Layout;
pub use panel::PanelLoadTiming;
use qsuite_core::{SecurityId, TradeDate};
use qsuite_factor::{FieldSet, MarketPanel, PanelView, UniverseMask};
use qsuite_store::DataStore;
pub use shared::{
    AssetAxis, BlockKey, DatasetKey, FieldBlock, FieldCacheStats, ManifestId, PartitionBase,
    RawSimCol, RawSimKey, SharedDataEngine, TimePartition,
};
use shared::{BaseKey, ManifestSnapshot, series};
use simulation::build_sim;
use std::time::Instant;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use timing::dur_us;
pub use timing::{ContextLoadTiming, PanelLoadTimingSummary};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Restrictions(u8);

impl Restrictions {
    pub fn from_flags(delisted: bool, suspended: bool, up: bool, down: bool) -> Self {
        Self(
            u8::from(delisted)
                | (u8::from(suspended) << 1)
                | (u8::from(up) << 2)
                | (u8::from(down) << 3),
        )
    }

    pub fn delisted(self) -> bool {
        self.0 & 1 != 0
    }

    pub fn suspended(self) -> bool {
        self.0 & (1 << 1) != 0
    }

    pub fn up(self) -> bool {
        self.0 & (1 << 2) != 0
    }

    pub fn down(self) -> bool {
        self.0 & (1 << 3) != 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SimContextRequest {
    pub scope_universe: Option<SecurityId>,
    pub neutralize: NeutralizeMode,
    pub exec_price: ExecPriceMode,
    pub decay: usize,
    pub history_days: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct DataRequest {
    pub eval_start: TradeDate,
    pub eval_end: Option<TradeDate>,
    pub warmup_days: usize,
    pub universe: UniverseSpec,
    pub benchmark: Option<SecurityId>,
    pub min_list_days: i32,
    pub fields: FieldSet,
    pub sim_context: Option<SimContextRequest>,
}

impl DataRequest {
    fn lookback(&self) -> usize {
        self.sim_context.map_or(1, |s| s.decay.max(1))
    }
    fn resolved_benchmark(&self) -> SecurityId {
        self.benchmark.unwrap_or_else(|| match self.universe {
            UniverseSpec::Index(id) => id,
            _ => qsuite_factor::DEFAULT_BENCHMARK_INDEX
                .parse()
                .expect("valid benchmark"),
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PrepareStats {
    pub grid_rebuilt: bool,
    pub sim_rebuilt: bool,
    pub fields_loaded: Vec<String>,
    pub fields_reused: usize,
    pub fields_dropped: usize,
    pub elapsed_ms: u64,
    #[serde(default)]
    pub panel_load_ms: u64,
    #[serde(default)]
    pub sim_build_ms: u64,
}

/// Canonical evaluation-window column projection for `FactorFingerprint` on
/// `UniverseSpec::Index(_)` universes, mapping panel security indices to the
/// warmup/decay-independent `[eval_start - 1, eval_end]` constituent axis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FingerprintColumns {
    width: usize,
    panel_to_fp: Vec<Option<usize>>,
}

impl FingerprintColumns {
    pub fn width(&self) -> usize {
        self.width
    }

    pub fn map(&self, panel_col: usize) -> Option<usize> {
        self.panel_to_fp.get(panel_col).copied().flatten()
    }
}

#[derive(Clone)]
pub struct DataView {
    pub sample_source: Option<Arc<SharedDataEngine>>,
    pub manifest_id: ManifestId,
    pub prepare_stats: PrepareStats,
    pub load_timing: ContextLoadTiming,
    pub price_history: Vec<f64>,
    pub sim_context: Option<SimContextRequest>,
    pub latest: TradeDate,
    pub dates: Vec<TradeDate>,
    pub eval_dates: Vec<TradeDate>,
    pub obs_dates: Vec<TradeDate>,
    pub panel: MarketPanel,
    pub fingerprint_columns: Option<FingerprintColumns>,
    pub mask: UniverseMask,
    /// Evaluation membership only. Expressions always use the original mask.
    pub scope_mask: Option<UniverseMask>,
    pub obs_groups: Vec<Vec<u16>>,
    pub first: usize,
    pub prices: Vec<Vec<f64>>,
    pub limits: Vec<Vec<Restrictions>>,
    pub initial_price_history: Vec<Option<(usize, usize)>>,
    pub max_warmup_days: usize,
    pub start: TradeDate,
    pub end: Option<TradeDate>,
    pub universe: UniverseSpec,
    pub benchmark: SecurityId,
    pub min_list_days: i32,
}

impl qsuite_factor::FactorInputs for DataView {
    fn factor_inputs(&self) -> (&MarketPanel, &UniverseMask) {
        (&self.panel, &self.mask)
    }
}

impl DataView {
    pub fn manifest_id(&self) -> &ManifestId {
        &self.manifest_id
    }

    pub fn last_prepare_stats(&self) -> &PrepareStats {
        &self.prepare_stats
    }

    pub fn panel(&self) -> &MarketPanel {
        &self.panel
    }

    pub fn mask(&self) -> &UniverseMask {
        &self.mask
    }

    pub fn obs_dates(&self) -> &[TradeDate] {
        &self.obs_dates
    }

    pub fn eval_dates(&self) -> &[TradeDate] {
        &self.eval_dates
    }

    pub fn panel_view(&self) -> PanelView<'_> {
        &self.panel
    }

    pub fn dates(&self) -> &[TradeDate] {
        &self.dates
    }

    pub fn securities(&self) -> &[qsuite_core::SecurityInfo] {
        &self.panel.securities
    }

    pub fn latest_trade_date(&self) -> TradeDate {
        self.latest
    }
}

struct Resident {
    layout: Layout,
    view: Arc<DataView>,
    has_industry: bool,
    has_active_constituents: bool,
    lookback: usize,
}

/// Thread-safe handle to spawn sibling `DataEngine` sessions that inherit a parent session's
/// `LoadAdmission` (`manifest_id` verification + `IncrementalMemoryGuard` reservation).
#[derive(Clone)]
pub struct AdmittedSessionFactory {
    shared: Arc<SharedDataEngine>,
    admission: Option<Arc<dyn LoadAdmission>>,
}

impl AdmittedSessionFactory {
    pub fn open(&self) -> DataEngine {
        let mut session = self.shared.new_session();
        session.admission = self.admission.clone();
        DataEngine { session }
    }
}

pub struct DataEngine {
    session: JobDataSession,
}
impl From<JobDataSession> for DataEngine {
    fn from(session: JobDataSession) -> Self {
        Self { session }
    }
}
impl DataEngine {
    pub fn store(&self) -> &DataStore {
        self.shared().store()
    }
    pub fn shared(&self) -> &Arc<SharedDataEngine> {
        &self.session.shared
    }
    /// Returns a `Clone + Send + Sync` factory that creates sibling sessions inheriting this
    /// session's `LoadAdmission` for concurrent `ComputePool` worker threads.
    pub fn session_factory(&self) -> AdmittedSessionFactory {
        AdmittedSessionFactory {
            shared: self.session.shared.clone(),
            admission: self.session.admission.clone(),
        }
    }
    /// Forks a sibling `DataEngine` session sharing the same `SharedDataEngine` and inheriting
    /// this session's `LoadAdmission` (`manifest_id` pinning + incremental memory reservation).
    pub fn fork_admitted_session(&self) -> Self {
        self.session_factory().open()
    }
    fn admitted_snapshot(&self) -> Result<Arc<ManifestSnapshot>, DataEngineError> {
        self.session
            .shared
            .snapshot_for_admitted(self.session.admission.as_deref())
    }
    /// Verifies that the requested/current market manifest matches this session's pinned
    /// `LoadAdmission` manifest (if any) and returns the active `ManifestId`.
    pub fn verify_pinned_manifest(&self) -> Result<ManifestId, DataEngineError> {
        Ok(self.admitted_snapshot()?.id.clone())
    }
    /// Read just the session's trading dates up to its data watermark. Calendar
    /// lookups must not materialize a market panel for every security and day.
    pub fn trading_dates_from(&self, start: TradeDate) -> Result<Vec<TradeDate>, DataEngineError> {
        let snapshot = self.admitted_snapshot()?;
        let latest = snapshot.manifest.latest_trade_date()?;
        let dates = snapshot.calendar.dates();
        let available = &dates[..dates.partition_point(|d| *d <= latest)];
        Ok(available[available.partition_point(|d| *d < start)..].to_vec())
    }
    /// Opens a read-only `DataStore` pinned to `manifest_id`, reporting manifest errors via
    /// the session's `LoadAdmission`.
    pub fn open_pinned_store(&self, manifest_id: &str) -> Result<DataStore, DataEngineError> {
        let admission = self.session.admission.as_deref();
        self.store()
            .open_snapshot(Some(manifest_id))
            .map(|(_, store)| store)
            .map_err(|err| {
                if matches!(
                    &err,
                    qsuite_store::StoreError::ManifestNotFound(_)
                        | qsuite_store::StoreError::IntegrityMismatch { .. }
                        | qsuite_store::StoreError::InvariantViolation(_)
                ) && let Some(a) = admission
                {
                    return a.report_manifest_error(err.to_string());
                }
                err.into()
            })
    }
    pub fn prepare_shared(&mut self, c: &DataRequest) -> Result<Arc<DataView>, DataEngineError> {
        self.prepare(c)?;
        Ok(self.session.resident.as_ref().unwrap().view.clone())
    }
    pub fn prepare_projection_shared(
        &mut self,
        c: &DataRequest,
    ) -> Result<Arc<DataView>, DataEngineError> {
        self.prepare_view(c, true)?;
        Ok(self.session.resident.as_ref().unwrap().view.clone())
    }
    pub fn new(store: DataStore) -> Self {
        Self {
            session: Arc::new(SharedDataEngine::new(store)).new_session(),
        }
    }
    pub fn prepare(&mut self, c: &DataRequest) -> Result<&DataView, DataEngineError> {
        self.prepare_view(c, false)
    }
    fn prepare_view(
        &mut self,
        c: &DataRequest,
        projection: bool,
    ) -> Result<&DataView, DataEngineError> {
        let admission = self.session.admission.clone();
        let start = Instant::now();
        let result = self.session.prepare_view(c, projection);
        if let Some(a) = admission {
            a.prepared(start.elapsed());
        }
        result
    }
    pub fn manifest_id(&self) -> Option<&ManifestId> {
        self.session.manifest_id()
    }
    // Read-only view for pre-prepare L2 check.
    pub fn resident_view(&self) -> Option<&DataView> {
        self.session.resident.as_ref().map(|r| r.view.as_ref())
    }
    pub fn release_idle_data(&mut self, under_pressure: bool) {
        let session = &mut self.session;
        if !under_pressure
            && let Some(r) = &mut session.resident
            && let Some(view) = Arc::get_mut(&mut r.view)
        {
            view.panel.loaded = Default::default();
        } else {
            // Drop shared resident view so loaded columns free once external refs drop.
            session.resident = None;
            session.active_bases.clear();
        }
        session.active_blocks.clear();
        session.active_raw_sim.clear();
        session.shared.prune();
    }
    pub fn field_cache_used_bytes(&self) -> usize {
        self.session.shared.field_cache_used_bytes()
    }
    pub fn field_cache_len(&self) -> usize {
        self.session.shared.field_cache_len()
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum LoadKey {
    Base(ManifestId, AssetAxis, TimePartition),
    Field(BlockKey),
    RawSim(RawSimKey),
}
#[derive(Default)]
pub struct LoadPlan {
    pub missing: Vec<LoadKey>,
    pub peak_bytes: u64,
    pub requests: usize,
}
pub trait LoadAdmission: Send + Sync {
    fn reserve(&self, plan: &mut dyn FnMut() -> LoadPlan)
    -> Result<Box<dyn Send>, DataEngineError>;
    fn prepared(&self, elapsed: std::time::Duration);
    fn check_manifest(&self, id: &ManifestId) -> Result<(), DataEngineError>;
    fn expected_manifest_id(&self) -> Option<&str> {
        None
    }
    fn report_manifest_error(&self, detail: String) -> DataEngineError {
        DataEngineError::DataError(detail)
    }
}
pub struct JobDataSession {
    admission: Option<Arc<dyn LoadAdmission>>,
    shared: Arc<SharedDataEngine>,
    active_blocks: HashMap<BlockKey, Arc<FieldBlock>>,
    active_raw_sim: HashMap<RawSimKey, Arc<[f64]>>,
    active_bases: HashMap<BaseKey, Arc<PartitionBase>>,
    resident: Option<Resident>,
}
fn sim_fields(sim: SimContextRequest) -> &'static [qsuite_factor::BuiltinField] {
    use qsuite_factor::BuiltinField::*;
    match sim.exec_price {
        ExecPriceMode::Open => &[
            AdjClose,
            AdjVolume,
            HasPriceLimit,
            LimitUp,
            LimitDown,
            AdjOpen,
        ],
        ExecPriceMode::Vwap => &[
            AdjClose,
            AdjVolume,
            HasPriceLimit,
            LimitUp,
            LimitDown,
            AdjVwap,
        ],
    }
}
fn sim_raw_cols(sim: SimContextRequest) -> &'static [RawSimCol] {
    match sim.exec_price {
        ExecPriceMode::Open => &[RawSimCol::Open],
        ExecPriceMode::Vwap => &[RawSimCol::Low, RawSimCol::High],
    }
}
fn estimate_sim_output_bytes(
    total_days: usize,
    eval_days: usize,
    obs_start_idx: usize,
    securities: usize,
    sim: SimContextRequest,
    has_projection: bool,
) -> u64 {
    let n = securities as u64;
    let exec_days = eval_days as u64;
    let quote_start = sim
        .history_days
        .map_or(total_days.saturating_sub(eval_days), |days| {
            obs_start_idx.saturating_sub(days)
        });
    let price_history_bytes = sim.history_days.map_or(0, |_| {
        (total_days.saturating_sub(quote_start) as u64) * n * size_of::<f64>() as u64
    });
    let prices_bytes = exec_days * n * size_of::<f64>() as u64;
    let limits_bytes = exec_days.saturating_sub(1) * n * size_of::<Restrictions>() as u64;
    let scratch_bytes = n
        * (size_of::<f64>() + 2 * size_of::<usize>() + 2 * size_of::<Option<(usize, usize)>>())
            as u64;
    let projected_bytes = if has_projection {
        let projected_cols: u64 = match sim.exec_price {
            ExecPriceMode::Open => 7,
            ExecPriceMode::Vwap => 8,
        };
        projected_cols * total_days as u64 * n * size_of::<f64>() as u64
    } else {
        0
    };
    prices_bytes + limits_bytes + price_history_bytes + scratch_bytes + projected_bytes
}
impl JobDataSession {
    pub fn with_admission(mut self, admission: Arc<dyn LoadAdmission>) -> Self {
        self.admission = Some(admission);
        self
    }
    fn missing(
        &mut self,
        snap: &ManifestSnapshot,
        bases: &HashSet<BaseKey>,
        required: &HashSet<BlockKey>,
        raw_sim_required: &HashSet<RawSimKey>,
        sim_output_bytes: u64,
    ) -> LoadPlan {
        let mut plan = LoadPlan {
            requests: bases.len() + required.len() + raw_sim_required.len(),
            ..Default::default()
        };
        let mut decode = 0;
        let cells = |axis, part| snap.dates(part).len() as u64 * snap.securities(axis).len() as u64;
        let shared = self.shared.clone();
        let cached = shared.bases.read().unwrap();
        for key in bases {
            if self.active_bases.contains_key(key) {
                continue;
            }
            if let Some(base) = cached.get(key).and_then(std::sync::Weak::upgrade) {
                self.active_bases.insert(key.clone(), base);
            } else {
                plan.missing
                    .push(LoadKey::Base(key.0.clone(), key.1, key.2));
                let bytes = cells(key.1, key.2)
                    * (size_of::<f64>()
                        + size_of::<Option<qsuite_core::TradeStatus>>()
                        + size_of::<Option<qsuite_core::RiskStatus>>()
                        + 3 * size_of::<u16>()) as u64;
                plan.peak_bytes += bytes;
                decode = decode.max(bytes);
            }
        }
        drop(cached);
        let blocks = shared.blocks.read().unwrap();
        let mut batches = HashMap::new();
        for key in required {
            if self.active_blocks.contains_key(key) {
                continue;
            }
            if let Some(block) = blocks.get(key).and_then(std::sync::Weak::upgrade) {
                shared.touch_block(key, &block);
                self.active_blocks.insert(key.clone(), block);
            } else {
                plan.missing.push(LoadKey::Field(key.clone()));
                let count = if series(key.field) {
                    snap.dates(key.partition).len() as u64
                } else {
                    cells(key.asset_axis, key.partition)
                };
                let width = if matches!(
                    key.field.expr_type().value_type,
                    qsuite_factor::ValueType::Bool
                ) {
                    size_of::<qsuite_factor::BoolVal>()
                } else {
                    size_of::<f64>()
                };
                let bytes = count * width as u64;
                plan.peak_bytes += bytes;
                let ds = DatasetKey::of(key.field);
                let batch = batches
                    .entry((key.asset_axis, ds, (!ds.batch()).then_some(key.partition)))
                    .or_insert(0);
                *batch += bytes;
                decode = decode.max(*batch);
            }
        }
        drop(blocks);
        let raw_sim = shared.raw_sim_blocks.read().unwrap();
        let mut raw_batches = HashMap::new();
        for key in raw_sim_required {
            if self.active_raw_sim.contains_key(key) {
                continue;
            }
            if let Some(block) = raw_sim.get(key).and_then(std::sync::Weak::upgrade) {
                shared.touch_raw_sim(key, &block);
                self.active_raw_sim.insert(key.clone(), block);
            } else {
                plan.missing.push(LoadKey::RawSim(key.clone()));
                let bytes = cells(key.asset_axis, key.partition) * size_of::<f64>() as u64;
                plan.peak_bytes += bytes;
                let batch = raw_batches
                    .entry((key.asset_axis, key.partition))
                    .or_insert(0);
                *batch += bytes;
                decode = decode.max(*batch);
            }
        }
        plan.peak_bytes += decode + sim_output_bytes;
        plan
    }
    pub fn manifest_id(&self) -> Option<&ManifestId> {
        self.resident.as_ref().map(|r| &r.layout.keys[0][0].0)
    }
    pub fn prepare(&mut self, c: &DataRequest) -> Result<&DataView, DataEngineError> {
        self.prepare_view(c, false)
    }
    fn prepare_view(
        &mut self,
        c: &DataRequest,
        projection: bool,
    ) -> Result<&DataView, DataEngineError> {
        use qsuite_factor::BuiltinField::*;
        let started = Instant::now();
        let snap = self
            .shared
            .snapshot_for_admitted(self.admission.as_deref())?;
        let end = c.eval_end.unwrap_or(snap.manifest.latest_trade_date()?);
        let mut timing = ContextLoadTiming::default();
        if self
            .resident
            .as_mut()
            .is_some_and(|r| Arc::get_mut(&mut r.view).is_none())
        {
            self.resident = None;
        }
        let same = self.resident.as_ref().is_some_and(|state| {
            let v = &state.view;
            state.layout.keys[0][0].0 == snap.id
                && v.start == c.eval_start
                && v.end.unwrap_or(v.latest) == end
                && v.max_warmup_days == c.warmup_days
                && v.universe == c.universe
                && v.benchmark == c.resolved_benchmark()
                && v.min_list_days == c.min_list_days
                && state.lookback == c.lookback()
        });
        let mut fields = c.fields.clone();
        if c.fields
            .iter()
            .any(|f| matches!(f, Cap | CircCap | FreeCap))
        {
            fields.insert(RawClose);
        }
        let benchmark = c.resolved_benchmark();
        let grid = (!same).then(|| grid::plan(&snap, c)).transpose()?;
        timing.load_metadata_us = dur_us(started.elapsed());
        let layout = match &grid {
            Some(g) => &g.layout,
            None => &self.resident.as_ref().unwrap().layout,
        };
        let bases: HashSet<_> = layout.keys.iter().flatten().cloned().collect();
        let mut user_required = HashSet::new();
        for (axis, keys) in layout.keys.iter().enumerate() {
            for key in keys {
                for &f in fields.iter() {
                    if axis == 0 || !series(f) {
                        user_required.insert(BlockKey::new(key, f, benchmark));
                    }
                }
            }
        }
        let mut required = user_required.clone();
        let will_rebuild_sim = match (&self.resident, same) {
            (Some(r), true) => {
                r.view.sim_context != c.sim_context
                    || (!projection && c.sim_context.is_some() && r.view.prices.is_empty())
            }
            _ => c.sim_context.is_some(),
        };
        let mut raw_sim_required = HashSet::new();
        let sim_output_bytes = if will_rebuild_sim
            && !projection
            && let Some(sim) = c.sim_context
        {
            for keys in &layout.keys {
                for key in keys {
                    for &f in sim_fields(sim) {
                        required.insert(BlockKey::new(key, f, benchmark));
                    }
                    for &col in sim_raw_cols(sim) {
                        raw_sim_required.insert(RawSimKey::new(key, col));
                    }
                }
            }
            let has_proj = layout.has_projection();
            match (&grid, &self.resident) {
                (Some(g), _) => {
                    let start = g.dates.partition_point(|date| *date < c.eval_start);
                    estimate_sim_output_bytes(
                        g.dates.len(),
                        g.dates.len() - start,
                        g.eval_start_idx,
                        g.securities.len(),
                        sim,
                        has_proj,
                    )
                }
                (None, Some(r)) => estimate_sim_output_bytes(
                    r.view.panel.rows(),
                    r.view.eval_dates.len(),
                    r.view.panel.eval_start_idx,
                    r.view.panel.securities.len(),
                    sim,
                    has_proj,
                ),
                (None, None) => 0,
            }
        } else {
            0
        };
        let scope_bytes =
            if will_rebuild_sim && c.sim_context.is_some_and(|s| s.scope_universe.is_some()) {
                grid.as_ref()
                    .map(|g| g.dates.len().saturating_mul(g.securities.len()))
                    .or_else(|| {
                        self.resident
                            .as_ref()
                            .map(|r| r.view.panel.rows().saturating_mul(r.view.panel.cols()))
                    })
                    .unwrap_or(0) as u64
            } else {
                0
            };
        let sim_output_bytes = sim_output_bytes.saturating_add(scope_bytes);
        let mut fields_dropped = 0;
        if let Some(r) = &mut self.resident {
            let columns = &mut Arc::make_mut(&mut r.view).panel.loaded;
            fields_dropped = columns
                .numeric
                .keys()
                .chain(columns.boolean.keys())
                .filter(|f| {
                    !c.fields.contains(f)
                        || !self
                            .active_blocks
                            .keys()
                            .any(|k| k.field == **f && required.contains(k))
                })
                .count();
            columns.numeric.retain(|field, _| c.fields.contains(field));
            columns.boolean.retain(|field, _| c.fields.contains(field));
        }
        if !same {
            self.resident = None;
        }
        self.active_blocks.retain(|key, _| required.contains(key));
        for (key, block) in &self.active_blocks {
            self.shared.touch_block(key, block);
        }
        self.active_raw_sim
            .retain(|key, _| raw_sim_required.contains(key));
        for (key, block) in &self.active_raw_sim {
            self.shared.touch_raw_sim(key, block);
        }
        self.active_bases.retain(|key, _| bases.contains(key));
        self.shared.prune();
        let _reservation = self
            .admission
            .clone()
            .map(|a| {
                a.reserve(&mut || {
                    self.missing(
                        &snap,
                        &bases,
                        &required,
                        &raw_sim_required,
                        sim_output_bytes,
                    )
                })
            })
            .transpose()?;
        let has_sim_fields = required.len() != user_required.len();
        let batches = self.schedule(required);
        if let Some(grid::Grid {
            layout,
            securities,
            fingerprint_columns,
            dates,
            latest,
            calendar_offset,
            eval_start_idx,
            membership,
            has_active_constituents,
        }) = grid
        {
            self.load_bases(&snap, &layout, &mut timing.panel_load)?;
            if projection {
                self.shared
                    .cache_projection_bases(&snap.id, &self.active_bases);
            }
            timing.panel_load.rows = dates.len();
            timing.panel_load.cols = securities.len();
            let panel = layout.panel(
                &self.active_bases,
                dates.clone(),
                securities,
                calendar_offset,
                eval_start_idx,
                latest,
            );
            let stage = Instant::now();
            let mask = grid::mask(&panel, c, membership)?;
            timing.build_universe_mask_us = dur_us(stage.elapsed());
            let has_industry = snap.manifest.tables.security_industry.is_some();
            let start = dates.partition_point(|date| *date < c.eval_start);

            let view = DataView {
                sample_source: Some(self.shared.clone()),
                manifest_id: snap.id.clone(),
                prepare_stats: PrepareStats::default(),
                latest: panel.latest_trade_date(),
                eval_dates: dates[start..].to_vec(),
                dates,
                obs_dates: vec![],
                panel,
                fingerprint_columns,
                mask,
                scope_mask: None,
                obs_groups: vec![],
                first: 0,
                prices: vec![],
                limits: vec![],
                initial_price_history: vec![],

                max_warmup_days: c.warmup_days,
                start: c.eval_start,
                end: c.eval_end,
                universe: c.universe.clone(),
                benchmark: c.resolved_benchmark(),
                min_list_days: c.min_list_days,

                load_timing: Default::default(),
                price_history: vec![],
                sim_context: None,
            };
            self.resident = Some(Resident {
                layout,
                view: Arc::new(view),
                has_industry,
                has_active_constituents,
                lookback: c.lookback(),
            });
        }
        let loaded = self.load_fields(&snap, batches, benchmark, &mut timing.panel_load)?;
        if !raw_sim_required.is_empty() {
            self.load_raw_sim(&snap, &raw_sim_required, &mut timing.panel_load)?;
        }
        let Resident {
            view,
            layout,
            has_industry,
            has_active_constituents,
            ..
        } = self.resident.as_mut().unwrap();
        let view = Arc::make_mut(view);
        view.end = c.eval_end;
        for &f in c.fields.iter() {
            if !view.panel.loaded.numeric.contains_key(&f)
                && !view.panel.loaded.boolean.contains_key(&f)
            {
                layout.attach(&mut view.panel, &self.active_blocks, f, benchmark);
            }
        }
        let rebuild = view.sim_context != c.sim_context
            || (!projection && c.sim_context.is_some() && view.prices.is_empty());
        if rebuild {
            view.scope_mask = c
                .sim_context
                .and_then(|sim| sim.scope_universe)
                .map(|id| {
                    let observations = qsuite_factor_types::eval::observation_range(
                        view.dates.len() - view.eval_dates.len()..view.dates.len(),
                        c.lookback(),
                    );
                    let members = view.index_members(&snap, id, observations)?;
                    Ok::<_, DataEngineError>(UniverseMask::new(
                        view.mask.rows(),
                        view.mask.cols(),
                        members,
                    )?)
                })
                .transpose()?;
            view.sim_context = None;
            view.obs_dates = vec![];
            view.obs_groups = vec![];
            view.prices = vec![];
            view.limits = vec![];
            view.initial_price_history = vec![];
            view.price_history = vec![];
            view.first = 0;
        }
        let sim_res = if rebuild && let Some(sim) = c.sim_context {
            if !*has_active_constituents {
                Err(DataEngineError::DataError(format!(
                    "no active constituents for {} in {}..={end}",
                    c.universe, c.eval_start
                )))
            } else if sim.neutralize.grouped() && !*has_industry {
                Err(DataEngineError::DataError(
                    "security_industry missing from manifest".into(),
                ))
            } else {
                build_sim(
                    view,
                    layout,
                    &self.active_blocks,
                    &self.active_raw_sim,
                    benchmark,
                    sim,
                    projection,
                    &mut timing,
                )
            }
        } else {
            Ok(())
        };
        if !raw_sim_required.is_empty() || has_sim_fields {
            self.active_blocks
                .retain(|key, _| user_required.contains(key));
            self.active_raw_sim.clear();
            self.shared.prune();
        }
        sim_res?;
        let fields_reused = c.fields.difference(&loaded).iter().count();
        let mut fields_loaded: Vec<_> = c
            .fields
            .intersection(&loaded)
            .iter()
            .map(|f| f.as_str().to_owned())
            .collect();
        fields_loaded.sort_unstable();
        timing.total_us = dur_us(started.elapsed());
        view.prepare_stats = PrepareStats {
            grid_rebuilt: !same,
            sim_rebuilt: rebuild && c.sim_context.is_some(),
            fields_loaded,
            fields_reused,
            fields_dropped,
            elapsed_ms: timing.total_us / 1000,
            panel_load_ms: timing.panel_load.total_us / 1000,
            sim_build_ms: (timing.read_industry_us + timing.build_prices_limits_us) / 1000,
        };
        view.load_timing = timing;
        Ok(view)
    }
}
