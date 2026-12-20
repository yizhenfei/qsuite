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
    YearMonth(i32, u8),
    TradeDate(TradeDate),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum AssetAxis {
    Stock,
    Etf,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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

struct CachedFieldBlock {
    block: Arc<FieldBlock>,
    tick: u64,
    last_used: std::time::Instant,
}

#[derive(Default)]
struct FieldCacheState {
    blocks: HashMap<BlockKey, CachedFieldBlock>,
    bases: HashMap<BaseKey, Arc<PartitionBase>>,
    base_bytes: usize,
    bases_last_used: Option<std::time::Instant>,
    order: BTreeMap<u64, BlockKey>,
    tick: u64,
    used_bytes: usize,
    target: Option<usize>,
    manifest_id: Option<ManifestId>,
}

impl FieldCacheState {
    fn clear_bases(&mut self) -> Vec<Arc<PartitionBase>> {
        self.used_bytes -= self.base_bytes;
        self.base_bytes = 0;
        self.bases_last_used = None;
        self.bases.drain().map(|(_, base)| base).collect()
    }
    fn trim(&mut self, limit: usize, evicted: &mut Vec<Arc<FieldBlock>>) {
        if self.base_bytes > limit / 4 {
            let _ = self.clear_bases();
        }
        while self.used_bytes > limit {
            let (_, oldest) = self.order.pop_first().unwrap();
            let old = self.blocks.remove(&oldest).unwrap();
            self.used_bytes -= old.block.heap_bytes();
            evicted.push(old.block);
        }
    }

    fn retain_manifest(&mut self, id: &ManifestId, evicted: &mut Vec<Arc<FieldBlock>>) {
        if self.manifest_id.as_ref() != Some(id) {
            let _ = self.clear_bases();
            evicted.extend(self.blocks.drain().map(|(_, entry)| entry.block));
            self.order.clear();
            self.used_bytes = 0;
            self.tick = 0;
            self.manifest_id = Some(id.clone());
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
                )
        )
    }
}

pub(super) struct ManifestSnapshot {
    pub id: ManifestId,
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
        let TimePartition::Year(y) = part else {
            unreachable!()
        };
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
pub struct SharedDataEngine {
    max_field_cache_bytes: usize,
    field_cache: Mutex<FieldCacheState>,
    pub(super) store: DataStore,
    snapshot: RwLock<Option<Arc<ManifestSnapshot>>>,
    metadata_flight: Mutex<()>,
    pub(super) blocks: RwLock<HashMap<BlockKey, Weak<FieldBlock>>>,
    pub(super) bases: RwLock<HashMap<BaseKey, Weak<PartitionBase>>>,
    flights: Mutex<HashMap<FlightKey, Weak<Flight>>>,
}

impl SharedDataEngine {
    pub fn store(&self) -> &DataStore {
        &self.store
    }
    /// Best-effort estimate of total securities in the active market snapshot (used for
    /// private peak memory reservation before a chunk allocates feature/backtest buffers).
    pub fn security_count_hint(&self) -> usize {
        if let Some(snap) = self.snapshot.read().unwrap().as_ref() {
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
            snapshot: Default::default(),
            metadata_flight: Default::default(),
            blocks: Default::default(),
            bases: Default::default(),
            flights: Default::default(),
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
        let mut state = self.cache_state();
        state.target = Some(target);
        state.trim(target, &mut evicted);
        drop(state);
    }
    pub fn evict_idle_fields(&self) {
        let mut evicted_blocks = Vec::new();
        let mut state = self.cache_state();
        let evicted_bases = state.clear_bases();
        let idle: Vec<_> = state
            .order
            .iter()
            .filter(|(_, key)| Arc::strong_count(&state.blocks[*key].block) == 1)
            .map(|(&tick, _)| tick)
            .collect();
        for tick in idle {
            let key = state.order.remove(&tick).unwrap();
            let old = state.blocks.remove(&key).unwrap();
            state.used_bytes -= old.block.heap_bytes();
            evicted_blocks.push(old.block);
        }
        drop(state);
        drop(evicted_bases);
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
        let base_oldest = (!state.bases.is_empty()
            && state
                .bases
                .values()
                .all(|base| Arc::strong_count(base) == 1))
        .then_some(state.bases_last_used)
        .flatten();
        match (block_oldest, base_oldest) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }
    pub fn evict_one_oldest_idle(&self) -> usize {
        let mut state = self.cache_state();
        let block_oldest = state.order.iter().find_map(|(&tick, key)| {
            let entry = state.blocks.get(key)?;
            (Arc::strong_count(&entry.block) == 1).then_some((tick, entry.last_used))
        });
        let base_oldest = (!state.bases.is_empty()
            && state
                .bases
                .values()
                .all(|base| Arc::strong_count(base) == 1))
        .then_some(state.bases_last_used)
        .flatten();
        let evict_bases = match (block_oldest, base_oldest) {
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
        if let Some((tick, _)) = block_oldest {
            let key = state.order.remove(&tick).unwrap();
            let old = state.blocks.remove(&key).unwrap();
            let freed = old.block.heap_bytes();
            state.used_bytes -= freed;
            drop(state);
            drop(old);
            return freed;
        }
        0
    }
    pub fn field_cache_used_bytes(&self) -> usize {
        self.cache_state().used_bytes
    }
    pub fn field_cache_len(&self) -> usize {
        let state = self.cache_state();
        state.blocks.len() + state.bases.len()
    }
    pub(super) fn cache_projection_bases(
        &self,
        id: &ManifestId,
        bases: &HashMap<BaseKey, Arc<PartitionBase>>,
    ) {
        if self.max_field_cache_bytes == 0 {
            return;
        }
        let bytes: usize = bases.values().map(|base| base.heap_bytes()).sum();
        let mut evicted = Vec::new();
        let mut state = self.cache_state();
        let target = state.target.unwrap_or(self.max_field_cache_bytes);
        if state.manifest_id.as_ref() != Some(id) || bytes > target / 4 {
            return;
        }
        let _old_bases = state.clear_bases();
        state.bases.clone_from(bases);
        state.base_bytes = bytes;
        state.bases_last_used = Some(std::time::Instant::now());
        state.used_bytes += bytes;
        state.trim(target, &mut evicted);
        drop(state);
        drop(_old_bases);
    }
    fn retain_manifest(&self, id: &ManifestId) {
        if self.max_field_cache_bytes != 0 {
            let mut evicted = Vec::new();
            self.cache_state().retain_manifest(id, &mut evicted);
        }
    }
    pub(super) fn touch_block(&self, key: &BlockKey, block: &Arc<FieldBlock>) {
        if self.max_field_cache_bytes == 0 {
            return;
        }
        let bytes = block.heap_bytes();
        let mut evicted = Vec::new();
        let mut state = self.cache_state();
        state.retain_manifest(&key.manifest_id, &mut evicted);
        state.tick += 1;
        let tick = state.tick;
        let now = std::time::Instant::now();
        if let Some(entry) = state.blocks.get_mut(key)
            && Arc::ptr_eq(&entry.block, block)
        {
            let previous = std::mem::replace(&mut entry.tick, tick);
            entry.last_used = now;
            let key = state.order.remove(&previous).unwrap();
            state.order.insert(tick, key);
            return;
        }
        if let Some(old) = state.blocks.remove(key) {
            state.order.remove(&old.tick);
            state.used_bytes -= old.block.heap_bytes();
            evicted.push(old.block);
        }
        let target = state.target.unwrap_or(self.max_field_cache_bytes);
        if bytes > target {
            return;
        }
        state.order.insert(tick, key.clone());
        state.blocks.insert(
            key.clone(),
            CachedFieldBlock {
                block: Arc::clone(block),
                tick,
                last_used: now,
            },
        );
        state.used_bytes += bytes;
        state.trim(target, &mut evicted);
        drop(state);
        drop(evicted);
    }
    pub fn new_session(self: &Arc<Self>) -> JobDataSession {
        JobDataSession {
            shared: self.clone(),
            admission: None,
            active_blocks: Default::default(),
            active_bases: Default::default(),
            resident: None,
        }
    }
    fn bytes(&self) -> Result<(ManifestId, Vec<u8>), DataEngineError> {
        let bytes =
            std::fs::read(self.store.manifest_path()).map_err(qsuite_store::StoreError::from)?;
        Ok((ManifestId::digest(&bytes), bytes))
    }
    pub(super) fn ensure_current(&self, id: &ManifestId) -> Result<(), DataEngineError> {
        if self.bytes()?.0 != *id {
            return Err(DataEngineError::DataError(
                "manifest changed during prepare".into(),
            ));
        }
        Ok(())
    }
    pub(super) fn snapshot(&self) -> Result<Arc<ManifestSnapshot>, DataEngineError> {
        let (id, bytes) = self.bytes()?;
        let cached = || {
            self.snapshot
                .read()
                .unwrap()
                .as_ref()
                .filter(|s| s.id == id)
                .cloned()
        };
        if let Some(s) = cached() {
            return Ok(s);
        }
        let _guard = self.metadata_flight.lock().unwrap();
        if let Some(s) = cached() {
            return Ok(s);
        }
        let manifest: Manifest =
            serde_json::from_slice(&bytes).map_err(qsuite_store::StoreError::from)?;
        manifest.validate_header()?;
        let mut all_securities = self.store.read_security_info()?;
        all_securities.sort_by_key(|s| s.security_id);
        let axis = |ty| {
            all_securities
                .iter()
                .filter(|s| s.security_type == ty)
                .cloned()
                .collect()
        };
        let snapshot = Arc::new(ManifestSnapshot {
            calendar: self.store.read_trading_calendar()?,
            stock_securities: axis(SecurityType::Stock),
            etf_securities: axis(SecurityType::Etf),
            all_securities,
            metadata: panel::Metadata::read(&self.store)?,
            constituents: if manifest.tables.index_constituent.is_some() {
                self.store.read_index_constituent()?
            } else {
                vec![]
            },
            id,
            manifest,
        });
        self.ensure_current(&snapshot.id)?;
        let old = self.snapshot.write().unwrap().replace(snapshot.clone());
        drop(old);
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
    pub(super) fn prune(&self) {
        self.flights
            .lock()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
        self.blocks
            .write()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
        self.bases
            .write()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
    }
}
