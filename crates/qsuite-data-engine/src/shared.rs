use super::*;
use qsuite_core::{
    IndexConstituent, RiskStatus, SecurityInfo, SecurityType, TradeStatus, TradingCalendar,
};
use qsuite_factor::{BoolVal, BuiltinField, Dataset};
use qsuite_store::Manifest;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Mutex, RwLock, Weak},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TimePartition {
    Year(i32),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum AssetAxis {
    Stock,
    Etf,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ManifestId(String);
impl ManifestId {
    pub fn digest(bytes: &[u8]) -> Self {
        Self(format!("{:x}", Sha256::digest(bytes)))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BlockKey {
    pub manifest_id: ManifestId,
    pub asset_axis: AssetAxis,
    pub partition: TimePartition,
    pub field: BuiltinField,
    pub benchmark: Option<SecurityId>,
}
pub(super) type BaseKey = (ManifestId, AssetAxis, TimePartition);
pub(super) fn series(field: BuiltinField) -> bool {
    use BuiltinField::*;
    matches!(field, BenchOpen | BenchClose | BenchAmount)
}
impl BlockKey {
    pub(super) fn new(base: &BaseKey, field: BuiltinField, benchmark: SecurityId) -> Self {
        Self {
            manifest_id: base.0.clone(),
            asset_axis: base.1,
            partition: base.2,
            field,
            benchmark: series(field).then_some(benchmark),
        }
    }
}
#[derive(Debug)]
pub enum FieldBlock {
    Numeric(Arc<[f64]>),
    Boolean(Arc<[BoolVal]>),
    Series(Arc<[f64]>),
}
impl FieldBlock {
    pub fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + match self {
                Self::Numeric(v) | Self::Series(v) => v.len() * size_of::<f64>(),
                Self::Boolean(v) => v.len() * size_of::<BoolVal>(),
            }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RawSimCol {
    Open,
    Low,
    High,
}

impl RawSimCol {
    pub(super) fn column_name(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Low => "low",
            Self::High => "high",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RawSimKey {
    pub manifest_id: ManifestId,
    pub asset_axis: AssetAxis,
    pub partition: TimePartition,
    pub col: RawSimCol,
}

impl RawSimKey {
    pub(super) fn new(base: &BaseKey, col: RawSimCol) -> Self {
        Self {
            manifest_id: base.0.clone(),
            asset_axis: base.1,
            partition: base.2,
            col,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
enum CacheEntryKey {
    Field(BlockKey),
    RawSim(RawSimKey),
}

pub(super) fn raw_sim_heap_bytes(len: usize) -> usize {
    size_of::<Arc<[f64]>>() + len * size_of::<f64>()
}

struct CachedFieldBlock {
    block: Arc<FieldBlock>,
    tick: u64,
    last_used: std::time::Instant,
}

struct CachedRawSimBlock {
    block: Arc<[f64]>,
    tick: u64,
    last_used: std::time::Instant,
}

const MAX_RESIDENT_MANIFESTS: usize = 2;

#[derive(Default)]
struct FieldCacheState {
    blocks: HashMap<BlockKey, CachedFieldBlock>,
    raw_sim: HashMap<RawSimKey, CachedRawSimBlock>,
    bases: HashMap<BaseKey, Arc<PartitionBase>>,
    base_bytes: usize,
    bases_last_used: Option<std::time::Instant>,
    order: BTreeMap<u64, CacheEntryKey>,
    tick: u64,
    used_bytes: usize,
    target: Option<usize>,
    /// MRU at back; at most `MAX_RESIDENT_MANIFESTS` generations retained under the shared budget.
    retained_manifests: Vec<ManifestId>,
}

impl FieldCacheState {
    fn clear_bases(&mut self) -> Vec<Arc<PartitionBase>> {
        self.used_bytes = self.used_bytes.saturating_sub(self.base_bytes);
        self.base_bytes = 0;
        self.bases_last_used = None;
        self.bases.drain().map(|(_, base)| base).collect()
    }
    fn trim(
        &mut self,
        limit: usize,
        evicted: &mut Vec<Arc<FieldBlock>>,
        evicted_raw: &mut Vec<Arc<[f64]>>,
    ) {
        if self.base_bytes > limit / 4 {
            let _ = self.clear_bases();
        }
        while self.used_bytes > limit {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            match oldest {
                CacheEntryKey::Field(key) => {
                    if let Some(old) = self.blocks.remove(&key) {
                        self.used_bytes = self.used_bytes.saturating_sub(old.block.heap_bytes());
                        evicted.push(old.block);
                    }
                }
                CacheEntryKey::RawSim(key) => {
                    if let Some(old) = self.raw_sim.remove(&key) {
                        self.used_bytes = self
                            .used_bytes
                            .saturating_sub(raw_sim_heap_bytes(old.block.len()));
                        evicted_raw.push(old.block);
                    }
                }
            }
        }
    }

    fn evict_manifest(
        &mut self,
        id: &ManifestId,
        evicted_blocks: &mut Vec<Arc<FieldBlock>>,
        evicted_raw: &mut Vec<Arc<[f64]>>,
        evicted_bases: &mut Vec<Arc<PartitionBase>>,
    ) {
        let base_keys: Vec<BaseKey> = self.bases.keys().filter(|k| &k.0 == id).cloned().collect();
        for key in base_keys {
            if let Some(base) = self.bases.remove(&key) {
                let b = base.heap_bytes();
                self.base_bytes = self.base_bytes.saturating_sub(b);
                self.used_bytes = self.used_bytes.saturating_sub(b);
                evicted_bases.push(base);
            }
        }
        if self.bases.is_empty() {
            self.bases_last_used = None;
        }
        let block_keys: Vec<(u64, BlockKey)> = self
            .blocks
            .iter()
            .filter(|(k, _)| &k.manifest_id == id)
            .map(|(k, entry)| (entry.tick, k.clone()))
            .collect();
        for (tick, key) in block_keys {
            self.order.remove(&tick);
            if let Some(entry) = self.blocks.remove(&key) {
                self.used_bytes = self.used_bytes.saturating_sub(entry.block.heap_bytes());
                evicted_blocks.push(entry.block);
            }
        }
        let raw_keys: Vec<(u64, RawSimKey)> = self
            .raw_sim
            .iter()
            .filter(|(k, _)| &k.manifest_id == id)
            .map(|(k, entry)| (entry.tick, k.clone()))
            .collect();
        for (tick, key) in raw_keys {
            self.order.remove(&tick);
            if let Some(entry) = self.raw_sim.remove(&key) {
                self.used_bytes = self
                    .used_bytes
                    .saturating_sub(raw_sim_heap_bytes(entry.block.len()));
                evicted_raw.push(entry.block);
            }
        }
    }

    fn retain_manifest(
        &mut self,
        id: &ManifestId,
        evicted_blocks: &mut Vec<Arc<FieldBlock>>,
        evicted_raw: &mut Vec<Arc<[f64]>>,
        evicted_bases: &mut Vec<Arc<PartitionBase>>,
    ) {
        if let Some(pos) = self.retained_manifests.iter().position(|m| m == id) {
            if pos + 1 != self.retained_manifests.len() {
                let item = self.retained_manifests.remove(pos);
                self.retained_manifests.push(item);
            }
            return;
        }
        self.retained_manifests.push(id.clone());
        while self.retained_manifests.len() > MAX_RESIDENT_MANIFESTS {
            let oldest = self.retained_manifests.remove(0);
            self.evict_manifest(&oldest, evicted_blocks, evicted_raw, evicted_bases);
        }
    }
}

#[derive(Debug)]
pub struct PartitionBase {
    pub adj_factor: Arc<[f64]>,
    pub trade_status: Arc<[Option<TradeStatus>]>,
    pub risk_status: Arc<[Option<RiskStatus>]>,
    pub sector_group: Arc<[u16]>,
    pub industry_group: Arc<[u16]>,
    pub subindustry_group: Arc<[u16]>,
}
impl PartitionBase {
    fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + std::mem::size_of_val(&*self.adj_factor)
            + std::mem::size_of_val(&*self.trade_status)
            + std::mem::size_of_val(&*self.risk_status)
            + std::mem::size_of_val(&*self.sector_group)
            + std::mem::size_of_val(&*self.industry_group)
            + std::mem::size_of_val(&*self.subindustry_group)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DatasetKey {
    DailyBarBase,
    DailyBarField,
    IndexDailyBar,
    ShareCapitalCap,
    Tushare(Dataset),
}
impl DatasetKey {
    pub(super) fn of(f: BuiltinField) -> Self {
        if let Some(ds) = f.dataset() {
            Self::Tushare(ds)
        } else if series(f) {
            Self::IndexDailyBar
        } else if matches!(f, BuiltinField::Cap | BuiltinField::CircCap) {
            Self::ShareCapitalCap
        } else {
            Self::DailyBarField
        }
    }
    pub(super) fn batch(self) -> bool {
        use Dataset::*;
        matches!(
            self,
            Self::IndexDailyBar
                | Self::Tushare(
                    FinancialReport
                        | Forecast
                        | Express
                        | ShareFloat
                        | HolderTrade
                        | Repurchase
                        | HolderNumber
                        | PledgeStat
                        | SecurityOwnership
                )
        )
    }
}

pub(super) struct ManifestSnapshot {
    pub id: ManifestId,
    pub store: DataStore,
    pub manifest: Manifest,
    pub calendar: TradingCalendar,
    pub all_securities: Vec<SecurityInfo>,
    stock_securities: Vec<SecurityInfo>,
    etf_securities: Vec<SecurityInfo>,
    pub metadata: panel::Metadata,
    pub constituents: Vec<IndexConstituent>,
}
impl ManifestSnapshot {
    pub fn securities(&self, axis: AssetAxis) -> &[SecurityInfo] {
        match axis {
            AssetAxis::Stock => &self.stock_securities,
            AssetAxis::Etf => &self.etf_securities,
        }
    }
    pub fn dates(&self, part: TimePartition) -> &[TradeDate] {
        let TimePartition::Year(y) = part;
        let d = self.calendar.dates();
        &d[d.partition_point(|t| t.year() < y)..d.partition_point(|t| t.year() <= y)]
    }
}
type FlightKey = (ManifestId, AssetAxis, DatasetKey, TimePartition);
#[derive(Default)]
pub(super) struct Flight {
    pub pending: Mutex<HashMap<Option<SecurityId>, FieldSet>>,
    pub result: Mutex<FlightResult>,
}
#[derive(Default)]
pub(super) struct FlightResult {
    pub blocks: Vec<Arc<FieldBlock>>,
    pub base: Option<Arc<PartitionBase>>,
}
#[derive(Default)]
struct SnapshotLru {
    tick: u64,
    entries: HashMap<ManifestId, (u64, Arc<ManifestSnapshot>)>,
}

impl SnapshotLru {
    fn get(&mut self, id: &ManifestId) -> Option<Arc<ManifestSnapshot>> {
        let entry = self.entries.get_mut(id)?;
        self.tick += 1;
        entry.0 = self.tick;
        Some(entry.1.clone())
    }
    fn insert(&mut self, snap: Arc<ManifestSnapshot>) -> Vec<ManifestId> {
        self.tick += 1;
        self.entries.insert(snap.id.clone(), (self.tick, snap));
        let mut evicted = Vec::new();
        while self.entries.len() > MAX_RESIDENT_MANIFESTS {
            let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (t, _))| *t)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            self.entries.remove(&oldest);
            evicted.push(oldest);
        }
        evicted
    }
    fn latest(&self) -> Option<Arc<ManifestSnapshot>> {
        self.entries
            .values()
            .max_by_key(|(t, _)| *t)
            .map(|(_, s)| s.clone())
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct FieldCacheStats {
    pub used_bytes: usize,
    pub reclaimable_bytes: usize,
    pub entries: usize,
    pub oldest_idle: Option<std::time::Instant>,
}

pub struct SharedDataEngine {
    max_field_cache_bytes: usize,
    field_cache: Mutex<FieldCacheState>,
    pub(super) store: DataStore,
    snapshots: RwLock<SnapshotLru>,
    snapshot_flights: Mutex<HashMap<ManifestId, Weak<Mutex<()>>>>,
    pub(super) blocks: RwLock<HashMap<BlockKey, Weak<FieldBlock>>>,
    pub(super) raw_sim_blocks: RwLock<HashMap<RawSimKey, Weak<[f64]>>>,
    pub(super) bases: RwLock<HashMap<BaseKey, Weak<PartitionBase>>>,
    flights: Mutex<HashMap<FlightKey, Weak<Flight>>>,
    raw_sim_flights: Mutex<HashMap<BaseKey, Weak<Mutex<()>>>>,
}

impl DataEngine {
    /// Return security count, watermark and maximum annual CNE5 rows in the admitted snapshot.
    /// A cold estimate reads only the manifest, before reserving panel memory.
    pub fn pinned_market_shape(&self) -> Result<Option<(usize, TradeDate, u64)>, DataEngineError> {
        let Some(admission) = self.session.admission.as_deref() else {
            return Ok(None);
        };
        let Some(expected) = admission.expected_manifest_id() else {
            return Ok(None);
        };
        let id = ManifestId(
            qsuite_store::normalize_manifest_id(expected)
                .map_err(|e| admission.report_manifest_error(e.to_string()))?,
        );
        admission.check_manifest(&id)?;
        let cached = self
            .shared()
            .snapshots
            .read()
            .unwrap()
            .entries
            .get(&id)
            .map(|(_, snap)| Arc::clone(snap));
        // Use the same manifest fields as dispatch, independent of LRU residency.
        let manifest = match &cached {
            Some(snap) => &snap.manifest,
            None => &self.open_pinned_store(id.as_str())?.read_manifest()?,
        };
        let count = manifest
            .tables
            .security_info
            .as_ref()
            .and_then(|s| usize::try_from(s.row_count).ok())
            .filter(|&n| n > 0)
            .ok_or_else(|| {
                DataEngineError::DataError("missing or invalid security_info row count".into())
            })?;
        let cne5_rows = manifest
            .tables
            .cne5_exposure
            .as_ref()
            .filter(|_| manifest.tables.cne5_factor_return.is_some())
            .and_then(|table| table.partitions.iter().map(|p| p.row_count).max())
            .unwrap_or(0);
        Ok(Some((count, manifest.latest_trade_date()?, cne5_rows)))
    }

    /// Count securities and available trading dates in an inclusive window
    /// from a single snapshot, even if its LRU entry is concurrently evicted.
    pub fn market_window_shape(
        &self,
        start: TradeDate,
        end: Option<TradeDate>,
    ) -> Result<(usize, usize), DataEngineError> {
        let snap = self.admitted_snapshot()?;
        let latest = snap.manifest.latest_trade_date()?;
        let end = end.unwrap_or(latest).min(latest);
        let dates = snap.calendar.dates();
        let first = dates.partition_point(|d| *d < start);
        let stop = dates.partition_point(|d| *d <= end);
        Ok((snap.all_securities.len(), stop.saturating_sub(first)))
    }
}

impl SharedDataEngine {
    pub fn store(&self) -> &DataStore {
        &self.store
    }
    /// Best-effort estimate of total securities in the active market snapshot (used for
    /// private peak memory reservation before a chunk allocates feature/backtest buffers).
    pub fn security_count_hint(&self) -> usize {
        if let Some(snap) = self.snapshots.read().unwrap().latest() {
            return snap.all_securities.len();
        }
        self.store
            .read_manifest()
            .ok()
            .and_then(|m| m.tables.security_info.map(|s| s.row_count as usize))
            .unwrap_or(0)
    }
    pub fn new(store: DataStore) -> Self {
        Self::with_field_cache_bytes(store, 0)
    }
    pub fn with_field_cache_bytes(store: DataStore, max_field_cache_bytes: usize) -> Self {
        Self {
            max_field_cache_bytes,
            field_cache: Default::default(),
            store,
            snapshots: Default::default(),
            snapshot_flights: Default::default(),
            blocks: Default::default(),
            raw_sim_blocks: Default::default(),
            bases: Default::default(),
            flights: Default::default(),
            raw_sim_flights: Default::default(),
        }
    }
    fn cache_state(&self) -> std::sync::MutexGuard<'_, FieldCacheState> {
        self.field_cache.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn field_cache_max_bytes(&self) -> usize {
        self.max_field_cache_bytes
    }
    pub fn set_field_cache_target(&self, bytes: usize) {
        let target = bytes.min(self.max_field_cache_bytes);
        let mut evicted = Vec::new();
        let mut evicted_raw = Vec::new();
        let mut state = self.cache_state();
        state.target = Some(target);
        state.trim(target, &mut evicted, &mut evicted_raw);
        drop(state);
    }
    pub fn evict_idle_fields(&self) {
        let mut evicted_blocks = Vec::new();
        let mut evicted_raw = Vec::new();
        let mut state = self.cache_state();
        let evicted_bases = state.clear_bases();
        let idle: Vec<_> = state
            .order
            .iter()
            .filter(|(_, key)| match key {
                CacheEntryKey::Field(k) => Arc::strong_count(&state.blocks[k].block) == 1,
                CacheEntryKey::RawSim(k) => Arc::strong_count(&state.raw_sim[k].block) == 1,
            })
            .map(|(&tick, _)| tick)
            .collect();
        for tick in idle {
            match state.order.remove(&tick).unwrap() {
                CacheEntryKey::Field(key) => {
                    let old = state.blocks.remove(&key).unwrap();
                    state.used_bytes = state.used_bytes.saturating_sub(old.block.heap_bytes());
                    evicted_blocks.push(old.block);
                }
                CacheEntryKey::RawSim(key) => {
                    let old = state.raw_sim.remove(&key).unwrap();
                    state.used_bytes = state
                        .used_bytes
                        .saturating_sub(raw_sim_heap_bytes(old.block.len()));
                    evicted_raw.push(old.block);
                }
            }
        }
        drop(state);
        drop(evicted_bases);
        drop(evicted_raw);
        drop(evicted_blocks);
    }
    pub fn oldest_idle_instant(&self) -> Option<std::time::Instant> {
        let state = self.cache_state();
        let block_oldest = state
            .blocks
            .values()
            .filter(|entry| Arc::strong_count(&entry.block) == 1)
            .map(|entry| entry.last_used)
            .min();
        let raw_oldest = state
            .raw_sim
            .values()
            .filter(|entry| Arc::strong_count(&entry.block) == 1)
            .map(|entry| entry.last_used)
            .min();
        let base_oldest = (!state.bases.is_empty()
            && state
                .bases
                .values()
                .all(|base| Arc::strong_count(base) == 1))
        .then_some(state.bases_last_used)
        .flatten();
        [block_oldest, raw_oldest, base_oldest]
            .into_iter()
            .flatten()
            .min()
    }
    pub fn evict_one_oldest_idle(&self) -> usize {
        let mut state = self.cache_state();
        let entry_oldest = state.order.iter().find_map(|(&tick, key)| match key {
            CacheEntryKey::Field(k) => {
                let entry = state.blocks.get(k)?;
                (Arc::strong_count(&entry.block) == 1).then_some((tick, entry.last_used))
            }
            CacheEntryKey::RawSim(k) => {
                let entry = state.raw_sim.get(k)?;
                (Arc::strong_count(&entry.block) == 1).then_some((tick, entry.last_used))
            }
        });
        let base_oldest = (!state.bases.is_empty()
            && state
                .bases
                .values()
                .all(|base| Arc::strong_count(base) == 1))
        .then_some(state.bases_last_used)
        .flatten();
        let evict_bases = match (entry_oldest, base_oldest) {
            (Some((_, bt)), Some(base_t)) => base_t < bt,
            (None, Some(_)) => true,
            _ => false,
        };
        if evict_bases {
            let freed = state.base_bytes;
            let bases = state.clear_bases();
            drop(state);
            drop(bases);
            return freed;
        }
        if let Some((tick, _)) = entry_oldest {
            match state.order.remove(&tick).unwrap() {
                CacheEntryKey::Field(key) => {
                    let old = state.blocks.remove(&key).unwrap();
                    let freed = old.block.heap_bytes();
                    state.used_bytes = state.used_bytes.saturating_sub(freed);
                    drop(state);
                    drop(old);
                    return freed;
                }
                CacheEntryKey::RawSim(key) => {
                    let old = state.raw_sim.remove(&key).unwrap();
                    let freed = raw_sim_heap_bytes(old.block.len());
                    state.used_bytes = state.used_bytes.saturating_sub(freed);
                    drop(state);
                    drop(old);
                    return freed;
                }
            }
        }
        0
    }
    pub fn field_cache_used_bytes(&self) -> usize {
        self.cache_state().used_bytes
    }
    pub fn field_cache_len(&self) -> usize {
        let state = self.cache_state();
        state.blocks.len() + state.raw_sim.len() + state.bases.len()
    }
    pub fn field_cache_stats(&self) -> FieldCacheStats {
        let state = self.cache_state();
        let mut reclaimable_bytes = 0usize;
        let mut oldest_idle: Option<std::time::Instant> = None;
        let mut consider = |t: std::time::Instant| {
            if oldest_idle.is_none_or(|best| t < best) {
                oldest_idle = Some(t);
            }
        };
        for entry in state.blocks.values() {
            if Arc::strong_count(&entry.block) == 1 {
                reclaimable_bytes = reclaimable_bytes.saturating_add(entry.block.heap_bytes());
                consider(entry.last_used);
            }
        }
        for entry in state.raw_sim.values() {
            if Arc::strong_count(&entry.block) == 1 {
                reclaimable_bytes =
                    reclaimable_bytes.saturating_add(raw_sim_heap_bytes(entry.block.len()));
                consider(entry.last_used);
            }
        }
        if !state.bases.is_empty()
            && state
                .bases
                .values()
                .all(|base| Arc::strong_count(base) == 1)
        {
            reclaimable_bytes = reclaimable_bytes.saturating_add(state.base_bytes);
            if let Some(t) = state.bases_last_used {
                consider(t);
            }
        }
        FieldCacheStats {
            used_bytes: state.used_bytes,
            reclaimable_bytes,
            entries: state.blocks.len() + state.raw_sim.len() + state.bases.len(),
            oldest_idle,
        }
    }
    pub(super) fn cache_projection_bases(
        &self,
        id: &ManifestId,
        bases: &HashMap<BaseKey, Arc<PartitionBase>>,
    ) {
        if self.max_field_cache_bytes == 0 {
            return;
        }
        let incoming_bytes: usize = bases.values().map(|base| base.heap_bytes()).sum();
        let mut evicted_blocks = Vec::new();
        let mut evicted_raw = Vec::new();
        let mut evicted_bases = Vec::new();
        let mut state = self.cache_state();
        let target = state.target.unwrap_or(self.max_field_cache_bytes);
        if !state.retained_manifests.contains(id) || incoming_bytes > target / 4 {
            return;
        }
        for (key, base) in bases {
            if let Some(old) = state.bases.insert(key.clone(), Arc::clone(base)) {
                let b = old.heap_bytes();
                state.base_bytes = state.base_bytes.saturating_sub(b);
                state.used_bytes = state.used_bytes.saturating_sub(b);
                evicted_bases.push(old);
            }
            let b = base.heap_bytes();
            state.base_bytes += b;
            state.used_bytes += b;
        }
        state.bases_last_used = Some(std::time::Instant::now());
        state.trim(target, &mut evicted_blocks, &mut evicted_raw);
        drop(state);
        drop(evicted_bases);
        drop(evicted_raw);
        drop(evicted_blocks);
    }
    fn retain_manifest(&self, id: &ManifestId) {
        if self.max_field_cache_bytes != 0 {
            let mut evicted_blocks = Vec::new();
            let mut evicted_raw = Vec::new();
            let mut evicted_bases = Vec::new();
            self.cache_state().retain_manifest(
                id,
                &mut evicted_blocks,
                &mut evicted_raw,
                &mut evicted_bases,
            );
            drop(evicted_bases);
            drop(evicted_raw);
            drop(evicted_blocks);
        }
    }
    pub(super) fn touch_block(&self, key: &BlockKey, block: &Arc<FieldBlock>) {
        if self.max_field_cache_bytes == 0 {
            return;
        }
        let bytes = block.heap_bytes();
        let mut evicted_blocks = Vec::new();
        let mut evicted_raw = Vec::new();
        let mut evicted_bases = Vec::new();
        let mut state = self.cache_state();
        state.retain_manifest(
            &key.manifest_id,
            &mut evicted_blocks,
            &mut evicted_raw,
            &mut evicted_bases,
        );
        state.tick += 1;
        let tick = state.tick;
        let now = std::time::Instant::now();
        if let Some(entry) = state.blocks.get_mut(key)
            && Arc::ptr_eq(&entry.block, block)
        {
            let previous = std::mem::replace(&mut entry.tick, tick);
            entry.last_used = now;
            let entry_key = state.order.remove(&previous).unwrap();
            state.order.insert(tick, entry_key);
            drop(state);
            drop(evicted_bases);
            drop(evicted_raw);
            drop(evicted_blocks);
            return;
        }
        if let Some(old) = state.blocks.remove(key) {
            state.order.remove(&old.tick);
            state.used_bytes = state.used_bytes.saturating_sub(old.block.heap_bytes());
            evicted_blocks.push(old.block);
        }
        let target = state.target.unwrap_or(self.max_field_cache_bytes);
        if bytes > target {
            drop(state);
            drop(evicted_bases);
            drop(evicted_raw);
            drop(evicted_blocks);
            return;
        }
        state.order.insert(tick, CacheEntryKey::Field(key.clone()));
        state.blocks.insert(
            key.clone(),
            CachedFieldBlock {
                block: Arc::clone(block),
                tick,
                last_used: now,
            },
        );
        state.used_bytes += bytes;
        state.trim(target, &mut evicted_blocks, &mut evicted_raw);
        drop(state);
        drop(evicted_bases);
        drop(evicted_raw);
        drop(evicted_blocks);
    }
    pub(super) fn touch_raw_sim(&self, key: &RawSimKey, block: &Arc<[f64]>) {
        if self.max_field_cache_bytes == 0 {
            return;
        }
        let bytes = raw_sim_heap_bytes(block.len());
        let mut evicted_blocks = Vec::new();
        let mut evicted_raw = Vec::new();
        let mut evicted_bases = Vec::new();
        let mut state = self.cache_state();
        state.retain_manifest(
            &key.manifest_id,
            &mut evicted_blocks,
            &mut evicted_raw,
            &mut evicted_bases,
        );
        state.tick += 1;
        let tick = state.tick;
        let now = std::time::Instant::now();
        if let Some(entry) = state.raw_sim.get_mut(key)
            && Arc::ptr_eq(&entry.block, block)
        {
            let previous = std::mem::replace(&mut entry.tick, tick);
            entry.last_used = now;
            let entry_key = state.order.remove(&previous).unwrap();
            state.order.insert(tick, entry_key);
            drop(state);
            drop(evicted_bases);
            drop(evicted_raw);
            drop(evicted_blocks);
            return;
        }
        if let Some(old) = state.raw_sim.remove(key) {
            state.order.remove(&old.tick);
            state.used_bytes = state
                .used_bytes
                .saturating_sub(raw_sim_heap_bytes(old.block.len()));
            evicted_raw.push(old.block);
        }
        let target = state.target.unwrap_or(self.max_field_cache_bytes);
        if bytes > target {
            drop(state);
            drop(evicted_bases);
            drop(evicted_raw);
            drop(evicted_blocks);
            return;
        }
        state.order.insert(tick, CacheEntryKey::RawSim(key.clone()));
        state.raw_sim.insert(
            key.clone(),
            CachedRawSimBlock {
                block: Arc::clone(block),
                tick,
                last_used: now,
            },
        );
        state.used_bytes += bytes;
        state.trim(target, &mut evicted_blocks, &mut evicted_raw);
        drop(state);
        drop(evicted_bases);
        drop(evicted_raw);
        drop(evicted_blocks);
    }
    pub fn new_session(self: &Arc<Self>) -> JobDataSession {
        JobDataSession {
            shared: self.clone(),
            admission: None,
            active_blocks: Default::default(),
            active_raw_sim: Default::default(),
            active_bases: Default::default(),
            resident: None,
        }
    }
    fn snapshot_flight(&self, id: &ManifestId) -> Arc<Mutex<()>> {
        let mut flights = self.snapshot_flights.lock().unwrap();
        flights.retain(|_, v| v.strong_count() > 0);
        if let Some(f) = flights.get(id).and_then(Weak::upgrade) {
            f
        } else {
            let f = Arc::new(Mutex::new(()));
            flights.insert(id.clone(), Arc::downgrade(&f));
            f
        }
    }
    pub(super) fn snapshot_for_admitted(
        &self,
        admission: Option<&dyn LoadAdmission>,
    ) -> Result<Arc<ManifestSnapshot>, DataEngineError> {
        let expected = admission.and_then(|a| a.expected_manifest_id());
        let report_if_manifest = |err: qsuite_store::StoreError| -> DataEngineError {
            if expected.is_some()
                && matches!(
                    &err,
                    qsuite_store::StoreError::ManifestNotFound(_)
                        | qsuite_store::StoreError::IntegrityMismatch { .. }
                        | qsuite_store::StoreError::InvariantViolation(_)
                )
                && let Some(a) = admission
            {
                return a.report_manifest_error(err.to_string());
            }
            err.into()
        };
        let (target_id, pinned_store) = if let Some(req) = expected {
            let norm = qsuite_store::normalize_manifest_id(req).map_err(report_if_manifest)?;
            let id = ManifestId(norm.clone());
            if let Some(hit) = self.snapshots.write().unwrap().get(&id) {
                self.retain_manifest(&hit.id);
                if let Some(a) = admission {
                    a.check_manifest(&hit.id)?;
                }
                return Ok(hit);
            }
            (
                id,
                self.store
                    .open_snapshot(Some(&norm))
                    .map_err(report_if_manifest)?
                    .1,
            )
        } else {
            let (norm, store) = self.store.open_snapshot(None)?;
            let id = ManifestId(norm);
            if let Some(hit) = self.snapshots.write().unwrap().get(&id) {
                self.retain_manifest(&hit.id);
                if let Some(a) = admission {
                    a.check_manifest(&hit.id)?;
                }
                return Ok(hit);
            }
            (id, store)
        };
        let snap = self.load_snapshot_from(target_id, pinned_store)?;
        if let Some(a) = admission {
            a.check_manifest(&snap.id)?;
        }
        Ok(snap)
    }
    pub(super) fn snapshot_for(
        &self,
        expected: Option<&str>,
    ) -> Result<Arc<ManifestSnapshot>, DataEngineError> {
        let (target_id, pinned_store) = if let Some(req) = expected {
            let norm = qsuite_store::normalize_manifest_id(req)?;
            let id = ManifestId(norm.clone());
            if let Some(hit) = self.snapshots.write().unwrap().get(&id) {
                self.retain_manifest(&hit.id);
                return Ok(hit);
            }
            (id, self.store.open_snapshot(Some(&norm))?.1)
        } else {
            let (norm, store) = self.store.open_snapshot(None)?;
            let id = ManifestId(norm);
            if let Some(hit) = self.snapshots.write().unwrap().get(&id) {
                self.retain_manifest(&hit.id);
                return Ok(hit);
            }
            (id, store)
        };
        self.load_snapshot_from(target_id, pinned_store)
    }
    fn load_snapshot_from(
        &self,
        target_id: ManifestId,
        pinned_store: DataStore,
    ) -> Result<Arc<ManifestSnapshot>, DataEngineError> {
        let flight = self.snapshot_flight(&target_id);
        let _guard = flight.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(hit) = self.snapshots.write().unwrap().get(&target_id) {
            self.retain_manifest(&hit.id);
            return Ok(hit);
        }
        let manifest = pinned_store.read_manifest()?;
        let mut all_securities = pinned_store.read_security_info()?;
        all_securities.sort_by_key(|s| s.security_id);
        let axis = |ty| {
            all_securities
                .iter()
                .filter(|s| s.security_type == ty)
                .cloned()
                .collect()
        };
        let snapshot = Arc::new(ManifestSnapshot {
            calendar: pinned_store.read_trading_calendar()?,
            stock_securities: axis(SecurityType::Stock),
            etf_securities: axis(SecurityType::Etf),
            all_securities,
            metadata: panel::Metadata::read(&pinned_store)?,
            constituents: if manifest.tables.index_constituent.is_some() {
                pinned_store.read_index_constituent()?
            } else {
                vec![]
            },
            id: target_id,
            store: pinned_store,
            manifest,
        });
        let evicted = self.snapshots.write().unwrap().insert(snapshot.clone());
        if !evicted.is_empty() && self.max_field_cache_bytes != 0 {
            let mut evicted_blocks = Vec::new();
            let mut evicted_raw = Vec::new();
            let mut evicted_bases = Vec::new();
            let mut state = self.cache_state();
            for old in &evicted {
                state.retained_manifests.retain(|m| m != old);
                state.evict_manifest(
                    old,
                    &mut evicted_blocks,
                    &mut evicted_raw,
                    &mut evicted_bases,
                );
            }
            drop(state);
            drop(evicted_bases);
            drop(evicted_raw);
            drop(evicted_blocks);
        }
        self.retain_manifest(&snapshot.id);
        self.prune();
        Ok(snapshot)
    }
    pub(super) fn flight(&self, key: &BaseKey, ds: DatasetKey) -> Arc<Flight> {
        let mut flights = self.flights.lock().unwrap();
        let slot = flights
            .entry((key.0.clone(), key.1, ds, key.2))
            .or_default();
        if let Some(f) = slot.upgrade() {
            return f;
        }
        let f = Arc::new(Flight::default());
        *slot = Arc::downgrade(&f);
        f
    }
    pub(super) fn raw_sim_flight(&self, key: &BaseKey) -> Arc<Mutex<()>> {
        let mut flights = self.raw_sim_flights.lock().unwrap();
        let slot = flights.entry(key.clone()).or_default();
        if let Some(f) = slot.upgrade() {
            return f;
        }
        let f = Arc::new(Mutex::new(()));
        *slot = Arc::downgrade(&f);
        f
    }
    pub(super) fn prune(&self) {
        self.flights
            .lock()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
        self.raw_sim_flights
            .lock()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
        self.blocks
            .write()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
        self.raw_sim_blocks
            .write()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
        self.bases
            .write()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
    }
}
