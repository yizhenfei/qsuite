use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use qsuite_backtest::{DailyFactorTable, MarketSnapshotBase};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_eval::UniverseSpec;
use qsuite_factor::CheckedFactor;
use qsuite_factor_types::{
    combine::FeaturePreprocess,
    gru::{DevicePreference, GruBackendCapability, GruTrainConfig},
};
use sha2::{Digest, Sha256};

use crate::{ProtoError, WireCombineInputFactor, memory::ChunkAdmission};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MarketSnapshotKey {
    pub manifest_id: String,
    pub first_date: TradeDate,
    pub last_date: TradeDate,
}

impl MarketSnapshotKey {
    fn covers(&self, target: &Self) -> bool {
        self.manifest_id == target.manifest_id
            && self.first_date <= target.first_date
            && target.last_date <= self.last_date
    }

    fn span_days(&self) -> i32 {
        self.last_date
            .days_since_epoch()
            .saturating_sub(self.first_date.days_since_epoch())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BacktestSignalKey {
    pub manifest_id: String,
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub source_digest: [u8; 32],
}

fn feed_bytes(h: &mut Sha256, bytes: &[u8]) {
    h.update((bytes.len() as u64).to_le_bytes());
    h.update(bytes);
}

fn feed_json<T: serde::Serialize + ?Sized>(h: &mut Sha256, value: &T) {
    let encoded = serde_json::to_vec(value).expect("serializable signal cache key component");
    feed_bytes(h, &encoded);
}

impl BacktestSignalKey {
    #[expect(clippy::too_many_arguments)]
    pub fn for_expr(
        manifest_id: String,
        start_date: TradeDate,
        end_date: TradeDate,
        checked: &CheckedFactor,
        expr_toml: &str,
        study_universe: &UniverseSpec,
        study_benchmark: Option<SecurityId>,
        study_min_list_days: i32,
    ) -> Self {
        let mut h = Sha256::new();
        feed_bytes(&mut h, b"expr:v2");
        feed_bytes(&mut h, checked.expr_hash.as_bytes());
        feed_bytes(&mut h, expr_toml.as_bytes());
        feed_json(&mut h, study_universe);
        feed_bytes(
            &mut h,
            study_benchmark
                .map_or_else(String::new, |b| b.to_string())
                .as_bytes(),
        );
        h.update(study_min_list_days.to_le_bytes());
        Self {
            manifest_id,
            start_date,
            end_date,
            source_digest: h.finalize().into(),
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub fn for_combine(
        manifest_id: String,
        start_date: TradeDate,
        end_date: TradeDate,
        model_kind: qsuite_factor_types::combine::CombineModelKind,
        preprocess: FeaturePreprocess,
        sampling: Option<&qsuite_combine::Sampling>,
        signal_ema_halflife: Option<f64>,
        winsor_clip_sigma: Option<f64>,
        train_universe: &UniverseSpec,
        train_benchmark: SecurityId,
        train_min_list_days: i32,
        checked_inputs: &[CheckedFactor],
        input_exprs: &[String],
        extra_checked: &[CheckedFactor],
        extra_exprs: &[String],
        ts_norm_window: Option<usize>,
        ts_zscore_col_indices: &[usize],
        model_sha256: &str,
    ) -> Self {
        let mut h = Sha256::new();
        feed_bytes(&mut h, b"combine:v8");
        feed_bytes(&mut h, model_kind.to_string().as_bytes());
        feed_json(&mut h, &preprocess);
        if let Some(s) = sampling {
            feed_json(&mut h, s);
        }
        if let Some(hl) = signal_ema_halflife {
            h.update(hl.to_bits().to_le_bytes());
        }
        if let Some(sigma) = winsor_clip_sigma {
            h.update(sigma.to_bits().to_le_bytes());
        }
        feed_json(&mut h, train_universe);
        feed_bytes(&mut h, train_benchmark.to_string().as_bytes());
        h.update(train_min_list_days.to_le_bytes());
        h.update((checked_inputs.len() as u64).to_le_bytes());
        for (checked, expr) in checked_inputs.iter().zip(input_exprs) {
            feed_bytes(&mut h, checked.expr_hash.as_bytes());
            feed_bytes(&mut h, expr.as_bytes());
        }
        if !extra_checked.is_empty() || !extra_exprs.is_empty() {
            feed_bytes(&mut h, b"extra");
            h.update((extra_checked.len() as u64).to_le_bytes());
            for (checked, expr) in extra_checked.iter().zip(extra_exprs) {
                feed_bytes(&mut h, checked.expr_hash.as_bytes());
                feed_bytes(&mut h, expr.as_bytes());
            }
        }
        if !ts_zscore_col_indices.is_empty() {
            feed_bytes(&mut h, b"ts_zscore");
            h.update((ts_norm_window.unwrap_or(0) as u64).to_le_bytes());
            h.update((ts_zscore_col_indices.len() as u64).to_le_bytes());
            for &idx in ts_zscore_col_indices {
                h.update((idx as u64).to_le_bytes());
            }
        }
        feed_bytes(&mut h, model_sha256.as_bytes());
        Self {
            manifest_id,
            start_date,
            end_date,
            source_digest: h.finalize().into(),
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub fn for_gru(
        manifest_id: String,
        start_date: TradeDate,
        end_date: TradeDate,
        spec_hash: &str,
        train_universe: &UniverseSpec,
        train_benchmark: SecurityId,
        train_min_list_days: i32,
        backend: GruBackendCapability,
        gru_config: &GruTrainConfig,
        extra_factors: &[WireCombineInputFactor],
        model_sha256: &str,
    ) -> Self {
        let mut normalized = gru_config.clone();
        // Never allow unresolved Auto inside the cache key.
        normalized.gru.device = match backend {
            GruBackendCapability::Cpu => DevicePreference::Cpu,
            GruBackendCapability::Metal => DevicePreference::Metal,
            GruBackendCapability::Cuda => DevicePreference::Cuda,
        };
        let mut h = Sha256::new();
        feed_bytes(&mut h, b"gru:v3");
        feed_bytes(&mut h, spec_hash.as_bytes());
        feed_json(&mut h, train_universe);
        feed_bytes(&mut h, train_benchmark.to_string().as_bytes());
        h.update(train_min_list_days.to_le_bytes());
        feed_json(&mut h, &backend);
        feed_json(&mut h, &normalized);
        h.update((extra_factors.len() as u64).to_le_bytes());
        for extra in extra_factors {
            feed_bytes(&mut h, extra.expr_toml.as_bytes());
        }
        feed_bytes(&mut h, model_sha256.as_bytes());
        Self {
            manifest_id,
            start_date,
            end_date,
            source_digest: h.finalize().into(),
        }
    }

    fn covers(&self, target: &Self) -> bool {
        self.manifest_id == target.manifest_id
            && self.source_digest == target.source_digest
            && self.start_date <= target.start_date
            && target.end_date <= self.end_date
    }

    fn span_days(&self) -> i32 {
        self.end_date
            .days_since_epoch()
            .saturating_sub(self.start_date.days_since_epoch())
    }
}

/// Aligns `[first, last]` outward to calendar-month trading-day boundaries, capped at
/// `latest_trade_date.max(last)`. Nearby staggered windows inside the same month range
/// share a single cache entry without over-fetching far future dates.
pub(super) fn align_calendar_month_window(
    calendar: &[TradeDate],
    first: TradeDate,
    last: TradeDate,
    latest_trade_date: TradeDate,
) -> (TradeDate, TradeDate) {
    if calendar.is_empty() || first > last {
        return (first, last);
    }
    let Ok(month_start) = TradeDate::from_ymd(first.year(), first.month(), 1) else {
        return (first, last);
    };
    let (next_year, next_month) = if last.month() == 12 {
        (last.year() + 1, 1)
    } else {
        (last.year(), last.month() + 1)
    };
    let Ok(next_month_start) = TradeDate::from_ymd(next_year, next_month, 1) else {
        return (first, last);
    };
    let end_cap = latest_trade_date.max(last);
    let start_idx = calendar.partition_point(|&d| d < month_start);
    let aligned_first = calendar
        .get(start_idx)
        .copied()
        .filter(|&d| d <= first)
        .unwrap_or(first);
    let end_idx = calendar.partition_point(|&d| d < next_month_start && d <= end_cap);
    let aligned_last = end_idx
        .checked_sub(1)
        .and_then(|i| calendar.get(i).copied())
        .filter(|&d| d >= last)
        .unwrap_or(last);
    (aligned_first, aligned_last)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheOrigin {
    Hit,
    SingleFlightShared,
    Miss,
}

pub type MarketLoadOrigin = CacheOrigin;

enum FlightFailure {
    Config(String),
    InsufficientMemory(String),
    Storage(String),
}

impl FlightFailure {
    fn from_error(err: &ProtoError) -> Self {
        match err {
            ProtoError::InsufficientMemory(msg) => Self::InsufficientMemory(msg.clone()),
            ProtoError::Config(msg) => Self::Config(msg.clone()),
            other => Self::Storage(other.to_string()),
        }
    }

    fn clone_into_error(&self) -> ProtoError {
        match self {
            Self::Config(msg) => ProtoError::Config(msg.clone()),
            Self::InsufficientMemory(msg) => ProtoError::InsufficientMemory(msg.clone()),
            Self::Storage(msg) => ProtoError::Storage(msg.clone()),
        }
    }
}

enum FlightOutcome<V> {
    Pending,
    Ready(Arc<V>),
    Aborted,
    Failed(FlightFailure),
}

pub(crate) struct ArtifactFlight<V> {
    state: Mutex<FlightOutcome<V>>,
    wake: Condvar,
}

impl<V> ArtifactFlight<V> {
    fn new() -> Self {
        Self {
            state: Mutex::new(FlightOutcome::Pending),
            wake: Condvar::new(),
        }
    }

    fn finish(&self, outcome: FlightOutcome<V>) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        *s = outcome;
        self.wake.notify_all();
    }

    pub(crate) fn wait(
        &self,
        stop: &AtomicBool,
        admission: Option<&ChunkAdmission>,
    ) -> Result<Option<Arc<V>>, ProtoError> {
        let park = admission.map(ChunkAdmission::park_for_flight);
        let value = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                match &*s {
                    FlightOutcome::Ready(value) => break Ok(Some(Arc::clone(value))),
                    FlightOutcome::Aborted => break Ok(None),
                    FlightOutcome::Failed(failure) => break Err(failure.clone_into_error()),
                    FlightOutcome::Pending => {}
                }
                if stop.load(Ordering::Acquire) {
                    break Err(ProtoError::Cancelled);
                }
                s = self
                    .wake
                    .wait_timeout(s, Duration::from_millis(50))
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
        }?;
        if let Some(park) = park {
            park.resume()?;
        }
        Ok(value)
    }
}

struct CachedEntry<V> {
    value: Arc<V>,
    bytes: usize,
    tick: u64,
    last_used: Instant,
}

const MAX_RESIDENT_MANIFESTS: usize = 2;

trait HasManifestId {
    fn manifest_id(&self) -> &str;
}

impl HasManifestId for MarketSnapshotKey {
    fn manifest_id(&self) -> &str {
        &self.manifest_id
    }
}

impl HasManifestId for BacktestSignalKey {
    fn manifest_id(&self) -> &str {
        &self.manifest_id
    }
}

struct CacheState<K, V> {
    retained_manifests: Vec<String>,
    weak: HashMap<K, Weak<V>>,
    lru: HashMap<K, CachedEntry<V>>,
    order: BTreeMap<u64, K>,
    used_bytes: usize,
    tick: u64,
    flights: HashMap<K, Arc<ArtifactFlight<V>>>,
}

impl<K, V> Default for CacheState<K, V> {
    fn default() -> Self {
        Self {
            retained_manifests: Vec::new(),
            weak: HashMap::new(),
            lru: HashMap::new(),
            order: BTreeMap::new(),
            used_bytes: 0,
            tick: 0,
            flights: HashMap::new(),
        }
    }
}

impl<K: Clone + Eq + std::hash::Hash + HasManifestId, V> CacheState<K, V> {
    fn has_manifest(&self, manifest_id: &str) -> bool {
        self.retained_manifests.iter().any(|m| m == manifest_id)
    }

    fn retain_manifest(&mut self, manifest_id: &str, retired: &mut Vec<Arc<V>>) {
        if let Some(pos) = self
            .retained_manifests
            .iter()
            .position(|m| m == manifest_id)
        {
            if pos + 1 != self.retained_manifests.len() {
                let id = self.retained_manifests.remove(pos);
                self.retained_manifests.push(id);
            }
            return;
        }
        self.retained_manifests.push(manifest_id.to_owned());
        while self.retained_manifests.len() > MAX_RESIDENT_MANIFESTS {
            let evicted = self.retained_manifests.remove(0);
            self.weak.retain(|k, _| k.manifest_id() != evicted);
            let drop_keys: Vec<K> = self
                .lru
                .keys()
                .filter(|k| k.manifest_id() == evicted)
                .cloned()
                .collect();
            for key in drop_keys {
                if let Some(entry) = self.lru.remove(&key) {
                    self.order.remove(&entry.tick);
                    self.used_bytes -= entry.bytes;
                    retired.push(entry.value);
                }
            }
        }
    }

    fn touch_lru(&mut self, key: &K) -> Option<Arc<V>> {
        let entry = self.lru.get_mut(key)?;
        self.tick += 1;
        let prev = std::mem::replace(&mut entry.tick, self.tick);
        entry.last_used = Instant::now();
        let value = Arc::clone(&entry.value);
        self.order.remove(&prev);
        self.order.insert(self.tick, key.clone());
        Some(value)
    }

    fn insert_lru(&mut self, key: K, value: Arc<V>, bytes: usize, retired: &mut Vec<Arc<V>>) {
        self.weak.insert(key.clone(), Arc::downgrade(&value));
        if let Some(old) = self.lru.remove(&key) {
            self.order.remove(&old.tick);
            self.used_bytes -= old.bytes;
            retired.push(old.value);
        }
        self.tick += 1;
        let tick = self.tick;
        self.order.insert(tick, key.clone());
        self.lru.insert(
            key,
            CachedEntry {
                value,
                bytes,
                tick,
                last_used: Instant::now(),
            },
        );
        self.used_bytes += bytes;
    }

    fn stats(&self) -> (usize, usize, usize, Option<Instant>) {
        let mut reclaimable = 0usize;
        let mut oldest_idle: Option<Instant> = None;
        for entry in self.lru.values() {
            if Arc::strong_count(&entry.value) == 1 {
                reclaimable = reclaimable.saturating_add(entry.bytes);
                if oldest_idle.is_none_or(|best| entry.last_used < best) {
                    oldest_idle = Some(entry.last_used);
                }
            }
        }
        (self.used_bytes, reclaimable, self.lru.len(), oldest_idle)
    }

    fn oldest_idle_instant(&self) -> Option<Instant> {
        self.lru
            .values()
            .filter(|entry| Arc::strong_count(&entry.value) == 1)
            .map(|entry| entry.last_used)
            .min()
    }

    fn pop_one_oldest_idle(&mut self) -> Option<(Arc<V>, usize)> {
        let oldest = self.order.iter().find_map(|(&tick, key)| {
            let entry = self.lru.get(key)?;
            (Arc::strong_count(&entry.value) == 1).then_some(tick)
        })?;
        let key = self.order.remove(&oldest).unwrap();
        let old = self.lru.remove(&key).unwrap();
        self.used_bytes -= old.bytes;
        self.weak.retain(|_, w| w.strong_count() > 0);
        Some((old.value, old.bytes))
    }

    fn drain_idle(&mut self) -> Vec<Arc<V>> {
        let mut retired = Vec::new();
        let idle: Vec<_> = self
            .order
            .iter()
            .filter(|(_, key)| {
                self.lru
                    .get(*key)
                    .is_some_and(|e| Arc::strong_count(&e.value) == 1)
            })
            .map(|(&tick, _)| tick)
            .collect();
        for tick in idle {
            let key = self.order.remove(&tick).unwrap();
            let old = self.lru.remove(&key).unwrap();
            self.used_bytes -= old.bytes;
            retired.push(old.value);
        }
        self.weak.retain(|_, w| w.strong_count() > 0);
        retired
    }
}

impl CacheState<MarketSnapshotKey, MarketSnapshotBase> {
    fn find_superset_hit(&mut self, target: &MarketSnapshotKey) -> Option<Arc<MarketSnapshotBase>> {
        let lru_match = self
            .lru
            .keys()
            .filter(|k| k.covers(target))
            .min_by_key(|k| k.span_days())
            .cloned();
        if let Some(k) = lru_match {
            return self.touch_lru(&k);
        }
        let mut dead = Vec::new();
        let mut best: Option<(i32, MarketSnapshotKey, Arc<MarketSnapshotBase>)> = None;
        for (k, weak) in &self.weak {
            if !k.covers(target) {
                continue;
            }
            if let Some(base) = weak.upgrade() {
                let span = k.span_days();
                if best.as_ref().is_none_or(|(b_span, _, _)| span < *b_span) {
                    best = Some((span, k.clone(), base));
                }
            } else {
                dead.push(k.clone());
            }
        }
        for k in dead {
            self.weak.remove(&k);
        }
        best.map(|(_, _, base)| base)
    }

    fn find_covering_flight(
        &self,
        target: &MarketSnapshotKey,
    ) -> Option<Arc<ArtifactFlight<MarketSnapshotBase>>> {
        if let Some(flight) = self.flights.get(target) {
            return Some(Arc::clone(flight));
        }
        self.flights
            .iter()
            .filter(|(k, _)| k.covers(target))
            .min_by_key(|(k, _)| k.span_days())
            .map(|(_, f)| Arc::clone(f))
    }
}

impl CacheState<BacktestSignalKey, DailyFactorTable> {
    fn find_superset_hit(&mut self, target: &BacktestSignalKey) -> Option<Arc<DailyFactorTable>> {
        let lru_match = self
            .lru
            .keys()
            .filter(|k| k.covers(target))
            .min_by_key(|k| k.span_days())
            .cloned();
        if let Some(k) = lru_match {
            return self.touch_lru(&k);
        }
        let mut dead = Vec::new();
        let mut best: Option<(i32, BacktestSignalKey, Arc<DailyFactorTable>)> = None;
        for (k, weak) in &self.weak {
            if !k.covers(target) {
                continue;
            }
            if let Some(table) = weak.upgrade() {
                let span = k.span_days();
                if best.as_ref().is_none_or(|(b_span, _, _)| span < *b_span) {
                    best = Some((span, k.clone(), table));
                }
            } else {
                dead.push(k.clone());
            }
        }
        for k in dead {
            self.weak.remove(&k);
        }
        best.map(|(_, _, table)| table)
    }

    fn find_covering_flight(
        &self,
        target: &BacktestSignalKey,
    ) -> Option<Arc<ArtifactFlight<DailyFactorTable>>> {
        if let Some(flight) = self.flights.get(target) {
            return Some(Arc::clone(flight));
        }
        self.flights
            .iter()
            .filter(|(k, _)| k.covers(target))
            .min_by_key(|(k, _)| k.span_days())
            .map(|(_, f)| Arc::clone(f))
    }
}

struct LeaderGuard<'a> {
    cache: &'a MarketSnapshotCache,
    key: MarketSnapshotKey,
    flight: Arc<ArtifactFlight<MarketSnapshotBase>>,
    active: bool,
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self.cache.lock();
        if state
            .flights
            .get(&self.key)
            .is_some_and(|current| Arc::ptr_eq(current, &self.flight))
        {
            state.flights.remove(&self.key);
        }
        self.flight.finish(FlightOutcome::Aborted);
    }
}

#[derive(Default)]
pub struct MarketSnapshotCache {
    state: Mutex<CacheState<MarketSnapshotKey, MarketSnapshotBase>>,
}

impl MarketSnapshotCache {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CacheState<MarketSnapshotKey, MarketSnapshotBase>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn used_bytes(&self) -> usize {
        self.lock().used_bytes
    }

    pub fn len(&self) -> usize {
        self.lock().lru.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn oldest_idle_instant(&self) -> Option<Instant> {
        self.lock().oldest_idle_instant()
    }

    pub fn evict_one_oldest_idle(&self) -> usize {
        let popped = self.lock().pop_one_oldest_idle();
        let Some((old, freed)) = popped else {
            return 0;
        };
        drop(old);
        freed
    }

    pub fn stats(&self) -> (usize, usize, usize, Option<Instant>) {
        self.lock().stats()
    }

    pub fn evict_idle(&self) {
        let retired = self.lock().drain_idle();
        drop(retired);
    }

    pub(crate) fn get_or_load(
        &self,
        key: MarketSnapshotKey,
        admission: Option<&ChunkAdmission>,
        stop: &AtomicBool,
        load: impl FnOnce() -> Result<Arc<MarketSnapshotBase>, ProtoError>,
    ) -> Result<(Arc<MarketSnapshotBase>, MarketLoadOrigin), ProtoError> {
        loop {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let mut retired = Vec::new();
            let flight = {
                let mut state = self.lock();
                state.retain_manifest(&key.manifest_id, &mut retired);
                if let Some(base) = state.touch_lru(&key) {
                    drop(state);
                    drop(retired);
                    return Ok((base, CacheOrigin::Hit));
                }
                if let Some(base) = state.weak.get(&key).and_then(Weak::upgrade) {
                    drop(state);
                    drop(retired);
                    return Ok((base, CacheOrigin::Hit));
                }
                if let Some(base) = state.find_superset_hit(&key) {
                    drop(state);
                    drop(retired);
                    return Ok((base, CacheOrigin::Hit));
                }
                if let Some(existing) = state.find_covering_flight(&key) {
                    drop(state);
                    drop(retired);
                    if let Some(base) = existing.wait(stop, admission)? {
                        return Ok((base, CacheOrigin::SingleFlightShared));
                    }
                    continue;
                }
                let created = Arc::new(ArtifactFlight::new());
                state.flights.insert(key.clone(), Arc::clone(&created));
                created
            };
            drop(retired);
            let mut guard = LeaderGuard {
                cache: self,
                key: key.clone(),
                flight: Arc::clone(&flight),
                active: true,
            };
            match load() {
                Ok(base) => {
                    let mut retired = Vec::new();
                    let mut state = self.lock();
                    if state.has_manifest(base.manifest_id()) {
                        let bytes = base.heap_bytes();
                        state.insert_lru(key.clone(), Arc::clone(&base), bytes, &mut retired);
                    }
                    if state
                        .flights
                        .get(&key)
                        .is_some_and(|current| Arc::ptr_eq(current, &flight))
                    {
                        state.flights.remove(&key);
                    }
                    flight.finish(FlightOutcome::Ready(Arc::clone(&base)));
                    guard.active = false;
                    drop(state);
                    drop(retired);
                    return Ok((base, CacheOrigin::Miss));
                }
                Err(ProtoError::Cancelled) => {
                    drop(guard);
                    return Err(ProtoError::Cancelled);
                }
                Err(err) => {
                    let failure = FlightFailure::from_error(&err);
                    let mut state = self.lock();
                    if state
                        .flights
                        .get(&key)
                        .is_some_and(|current| Arc::ptr_eq(current, &flight))
                    {
                        state.flights.remove(&key);
                    }
                    flight.finish(FlightOutcome::Failed(failure));
                    guard.active = false;
                    return Err(err);
                }
            }
        }
    }
}

pub(crate) enum SignalClaim {
    Hit(Arc<DailyFactorTable>),
    Follower(Arc<ArtifactFlight<DailyFactorTable>>),
    Leader(SignalLeaderGuard),
}

pub(crate) struct SignalLeaderGuard {
    cache: Arc<BacktestSignalCache>,
    key: BacktestSignalKey,
    flight: Arc<ArtifactFlight<DailyFactorTable>>,
    active: bool,
}

impl SignalLeaderGuard {
    pub(crate) fn publish(mut self, table: Arc<DailyFactorTable>) {
        let mut retired = Vec::new();
        let mut state = self.cache.lock();
        if state.has_manifest(&self.key.manifest_id) {
            let bytes = table.heap_bytes();
            state.insert_lru(self.key.clone(), Arc::clone(&table), bytes, &mut retired);
        }
        if state
            .flights
            .get(&self.key)
            .is_some_and(|current| Arc::ptr_eq(current, &self.flight))
        {
            state.flights.remove(&self.key);
        }
        self.flight.finish(FlightOutcome::Ready(table));
        self.active = false;
        drop(state);
        drop(retired);
    }

    pub(crate) fn fail(mut self, err: &ProtoError) {
        let failure = FlightFailure::from_error(err);
        let mut state = self.cache.lock();
        if state
            .flights
            .get(&self.key)
            .is_some_and(|current| Arc::ptr_eq(current, &self.flight))
        {
            state.flights.remove(&self.key);
        }
        self.flight.finish(FlightOutcome::Failed(failure));
        self.active = false;
    }
}

impl Drop for SignalLeaderGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self.cache.lock();
        if state
            .flights
            .get(&self.key)
            .is_some_and(|current| Arc::ptr_eq(current, &self.flight))
        {
            state.flights.remove(&self.key);
        }
        self.flight.finish(FlightOutcome::Aborted);
    }
}

#[derive(Default)]
pub struct BacktestSignalCache {
    state: Mutex<CacheState<BacktestSignalKey, DailyFactorTable>>,
}

impl BacktestSignalCache {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CacheState<BacktestSignalKey, DailyFactorTable>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn used_bytes(&self) -> usize {
        self.lock().used_bytes
    }

    pub fn len(&self) -> usize {
        self.lock().lru.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn oldest_idle_instant(&self) -> Option<Instant> {
        self.lock().oldest_idle_instant()
    }

    pub fn evict_one_oldest_idle(&self) -> usize {
        let popped = self.lock().pop_one_oldest_idle();
        let Some((old, freed)) = popped else {
            return 0;
        };
        drop(old);
        freed
    }

    pub fn stats(&self) -> (usize, usize, usize, Option<Instant>) {
        self.lock().stats()
    }

    pub fn evict_idle(&self) {
        let retired = self.lock().drain_idle();
        drop(retired);
    }

    pub(crate) fn claim_or_probe(self: &Arc<Self>, key: BacktestSignalKey) -> SignalClaim {
        let mut retired = Vec::new();
        let claim = {
            let mut state = self.lock();
            state.retain_manifest(&key.manifest_id, &mut retired);
            if let Some(table) = state.touch_lru(&key) {
                SignalClaim::Hit(table)
            } else if let Some(table) = state.weak.get(&key).and_then(Weak::upgrade) {
                SignalClaim::Hit(table)
            } else if let Some(table) = state.find_superset_hit(&key) {
                SignalClaim::Hit(table)
            } else if let Some(existing) = state.find_covering_flight(&key) {
                SignalClaim::Follower(existing)
            } else {
                let created = Arc::new(ArtifactFlight::new());
                state.flights.insert(key.clone(), Arc::clone(&created));
                SignalClaim::Leader(SignalLeaderGuard {
                    cache: Arc::clone(self),
                    key,
                    flight: created,
                    active: true,
                })
            }
        };
        drop(retired);
        claim
    }

    pub(crate) fn get_or_load(
        self: &Arc<Self>,
        key: BacktestSignalKey,
        admission: Option<&ChunkAdmission>,
        stop: &AtomicBool,
        load: impl FnOnce() -> Result<Arc<DailyFactorTable>, ProtoError>,
    ) -> Result<(Arc<DailyFactorTable>, CacheOrigin), ProtoError> {
        loop {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            match self.claim_or_probe(key.clone()) {
                SignalClaim::Hit(table) => return Ok((table, CacheOrigin::Hit)),
                SignalClaim::Follower(flight) => {
                    if let Some(table) = flight.wait(stop, admission)? {
                        return Ok((table, CacheOrigin::SingleFlightShared));
                    }
                }
                SignalClaim::Leader(guard) => match load() {
                    Ok(table) => {
                        guard.publish(Arc::clone(&table));
                        return Ok((table, CacheOrigin::Miss));
                    }
                    Err(ProtoError::Cancelled) => {
                        drop(guard);
                        return Err(ProtoError::Cancelled);
                    }
                    Err(err) => {
                        guard.fail(&err);
                        return Err(err);
                    }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_core::{
        Board, CALENDAR_START_DATE, DailyBar, Exchange, RiskStatus, SecurityId, SecurityInfo,
        TradeStatus, TradingCalendar,
    };
    use qsuite_store::DataStore;
    use rust_decimal::Decimal;
    use std::sync::atomic::AtomicUsize;

    fn make_store(dates: &[TradeDate], close: &str) -> (tempfile::TempDir, DataStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let mut cal = vec![CALENDAR_START_DATE];
        cal.extend_from_slice(dates);
        cal.sort_unstable();
        cal.dedup();
        store
            .publish_trading_calendar(&TradingCalendar::new(cal).unwrap())
            .unwrap();
        let id = SecurityId::new("600000", Exchange::Sse).unwrap();
        let info = SecurityInfo::stock(id, Board::Main, "PFYH", dates[0], None).unwrap();
        store.publish_security_info(&[info]).unwrap();
        let price: Decimal = close.parse().unwrap();
        let mut by_year = BTreeMap::<i32, Vec<DailyBar>>::new();
        for &d in dates {
            by_year.entry(d.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: d,
                pre_close: price,
                open: price,
                high: price,
                low: price,
                close: price,
                volume: 1000,
                amount: price * Decimal::from(1000),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
        }
        store.publish_market_tables(&[], &by_year, true).unwrap();
        (dir, store)
    }

    #[test]
    fn market_cache_single_flight_superset_cancel_takeover_and_manifest_invalidation() {
        let d1: TradeDate = "2024-01-02".parse().unwrap();
        let d2: TradeDate = "2024-01-03".parse().unwrap();
        let d3: TradeDate = "2024-01-04".parse().unwrap();
        let (_dir, store) = make_store(&[d1, d2, d3], "10.00");
        let w1 = MarketSnapshotBase::resolve_window(&store, d1, d3, 0).unwrap();
        let (manifest1, first, last) = (w1.manifest_id, w1.first_date, w1.last_date);

        let cache = Arc::new(MarketSnapshotCache::new());
        let loads = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let key = MarketSnapshotKey {
            manifest_id: manifest1.clone(),
            first_date: first,
            last_date: last,
        };
        let results: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    let cache = cache.clone();
                    let loads = loads.clone();
                    let stop = stop.clone();
                    let key = key.clone();
                    let store = &store;
                    scope.spawn(move || {
                        cache
                            .get_or_load(key, None, &stop, || {
                                loads.fetch_add(1, Ordering::SeqCst);
                                std::thread::sleep(Duration::from_millis(60));
                                MarketSnapshotBase::load_range(store, d1, d3)
                                    .map_err(|e| ProtoError::Config(e.to_string()))
                            })
                            .unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert_eq!(
            results
                .iter()
                .filter(|(_, origin)| *origin == CacheOrigin::Miss)
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|(_, origin)| *origin == CacheOrigin::SingleFlightShared)
                .count(),
            3
        );
        for (base, _) in &results[1..] {
            assert!(Arc::ptr_eq(&results[0].0, base));
        }

        // Sub-range hits cached superset with zero extra load.
        let (sub, sub_origin) = cache
            .get_or_load(
                MarketSnapshotKey {
                    manifest_id: manifest1.clone(),
                    first_date: d2,
                    last_date: d3,
                },
                None,
                &stop,
                || panic!("superset hit must not reload"),
            )
            .unwrap();
        assert_eq!(sub_origin, CacheOrigin::Hit);
        assert!(Arc::ptr_eq(&results[0].0, &sub));

        // Active references prevent evict_idle from removing entry from LRU.
        cache.evict_idle();
        assert_eq!(cache.len(), 1);
        drop(sub);
        drop(results);
        cache.evict_idle();
        assert_eq!(cache.len(), 0);

        // Leader cancellation wakes surviving follower to take over cleanly.
        let leader_stop = Arc::new(AtomicBool::new(false));
        let follower_stop = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let (leader_res, follower_res) = std::thread::scope(|scope| {
            let l_cache = cache.clone();
            let l_stop = leader_stop.clone();
            let l_started = started.clone();
            let l_loads = loads.clone();
            let l_key = key.clone();
            let l_store = &store;
            let leader = scope.spawn(move || {
                l_cache
                    .get_or_load(l_key, None, &l_stop, || {
                        l_loads.fetch_add(1, Ordering::SeqCst);
                        l_started.store(true, Ordering::Release);
                        while !l_stop.load(Ordering::Acquire) {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(ProtoError::Cancelled)
                    })
                    .map(|v| (v.1, l_store.root().to_owned()))
            });
            while !started.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            let f_cache = cache.clone();
            let f_stop = follower_stop.clone();
            let f_loads = loads.clone();
            let f_key = key.clone();
            let f_store = &store;
            let follower = scope.spawn(move || {
                f_cache.get_or_load(f_key, None, &f_stop, || {
                    f_loads.fetch_add(1, Ordering::SeqCst);
                    MarketSnapshotBase::load_range(f_store, d1, d3)
                        .map_err(|e| ProtoError::Config(e.to_string()))
                })
            });
            std::thread::sleep(Duration::from_millis(30));
            leader_stop.store(true, Ordering::Release);
            (leader.join().unwrap(), follower.join().unwrap())
        });
        assert!(matches!(leader_res, Err(ProtoError::Cancelled)));
        let (taken_over, origin) = follower_res.unwrap();
        assert_eq!(origin, CacheOrigin::Miss);
        assert_eq!(loads.load(Ordering::SeqCst), 3);

        // Two manifests coexist in the LRU; a third evicts the least-recently-used one.
        let id = SecurityId::new("600000", Exchange::Sse).unwrap();
        let publish_price = |price: &str| {
            let p: Decimal = price.parse().unwrap();
            let mut by_year = BTreeMap::<i32, Vec<DailyBar>>::new();
            for &d in &[d1, d2, d3] {
                by_year.entry(d.year()).or_default().push(DailyBar {
                    security_id: id,
                    trade_date: d,
                    pre_close: p,
                    open: p,
                    high: p,
                    low: p,
                    close: p,
                    volume: 1000,
                    amount: p * Decimal::from(1000),
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                });
            }
            store.publish_market_tables(&[], &by_year, true).unwrap();
        };
        publish_price("10.50");
        let w2 = MarketSnapshotBase::resolve_window(&store, d1, d3, 0).unwrap();
        let (manifest2, f2, l2) = (w2.manifest_id, w2.first_date, w2.last_date);
        assert_ne!(manifest2, manifest1);
        let (new_base, new_origin) = cache
            .get_or_load(
                MarketSnapshotKey {
                    manifest_id: manifest2.clone(),
                    first_date: f2,
                    last_date: l2,
                },
                None,
                &stop,
                || {
                    loads.fetch_add(1, Ordering::SeqCst);
                    let (_, pinned2) = store
                        .open_snapshot(Some(&manifest2))
                        .map_err(|e| ProtoError::Config(e.to_string()))?;
                    MarketSnapshotBase::load_range(&pinned2, f2, l2)
                        .map_err(|e| ProtoError::Config(e.to_string()))
                },
            )
            .unwrap();
        assert_eq!(new_origin, CacheOrigin::Miss);
        assert!(!Arc::ptr_eq(&taken_over, &new_base));
        assert_eq!(cache.len(), 2);

        // Touching manifest1 hits cache and promotes manifest1 to MRU (making manifest2 LRU).
        let (rehit_v1, rehit_origin) = cache
            .get_or_load(
                MarketSnapshotKey {
                    manifest_id: manifest1.clone(),
                    first_date: first,
                    last_date: last,
                },
                None,
                &stop,
                || panic!("manifest1 should still be cached"),
            )
            .unwrap();
        assert_eq!(rehit_origin, CacheOrigin::Hit);
        assert!(Arc::ptr_eq(&taken_over, &rehit_v1));
        assert_eq!(cache.len(), 2);

        // Publishing and loading manifest3 evicts manifest2 (LRU), keeping manifest1 and manifest3.
        publish_price("11.00");
        let w3 = MarketSnapshotBase::resolve_window(&store, d1, d3, 0).unwrap();
        let (manifest3, f3, l3) = (w3.manifest_id, w3.first_date, w3.last_date);
        assert_ne!(manifest3, manifest1);
        assert_ne!(manifest3, manifest2);
        let (_base3, origin3) = cache
            .get_or_load(
                MarketSnapshotKey {
                    manifest_id: manifest3,
                    first_date: f3,
                    last_date: l3,
                },
                None,
                &stop,
                || {
                    loads.fetch_add(1, Ordering::SeqCst);
                    MarketSnapshotBase::load_range(&store, f3, l3)
                        .map_err(|e| ProtoError::Config(e.to_string()))
                },
            )
            .unwrap();
        assert_eq!(origin3, CacheOrigin::Miss);
        assert_eq!(cache.len(), 2);
        drop(new_base);
        drop(rehit_v1);
        drop(taken_over);
        // manifest1 must still be a cache hit.
        let (_, origin_v1_again) = cache
            .get_or_load(
                MarketSnapshotKey {
                    manifest_id: manifest1,
                    first_date: first,
                    last_date: last,
                },
                None,
                &stop,
                || panic!("manifest1 should remain resident as MRU after manifest3 load"),
            )
            .unwrap();
        assert_eq!(origin_v1_again, CacheOrigin::Hit);
        // manifest2 was evicted, so loading it must miss.
        let (_, origin_v2_reloaded) = cache
            .get_or_load(
                MarketSnapshotKey {
                    manifest_id: manifest2.clone(),
                    first_date: f2,
                    last_date: l2,
                },
                None,
                &stop,
                || {
                    loads.fetch_add(1, Ordering::SeqCst);
                    let (_, pinned2) = store
                        .open_snapshot(Some(&manifest2))
                        .map_err(|e| ProtoError::Config(e.to_string()))?;
                    MarketSnapshotBase::load_range(&pinned2, f2, l2)
                        .map_err(|e| ProtoError::Config(e.to_string()))
                },
            )
            .unwrap();
        assert_eq!(origin_v2_reloaded, CacheOrigin::Miss);
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn shared_65_percent_cache_pool_evicts_oldest_idle_across_caches() {
        let d1: TradeDate = "2024-01-02".parse().unwrap();
        let d2: TradeDate = "2024-01-03".parse().unwrap();
        let (_dir, store) = make_store(&[d1, d2], "12.00");
        let w = MarketSnapshotBase::resolve_window(&store, d1, d2, 0).unwrap();
        let (manifest_id, first, last) = (w.manifest_id, w.first_date, w.last_date);

        let panel_cache = Arc::new(qsuite_eval::DedupPanelCache::new(1024 * 1024));
        let raw_panel = qsuite_eval::NeutralizedPanel::from_rows(
            vec![d1],
            2,
            vec![vec![(0usize, 1.0), (1usize, 2.0)]],
            1.0,
        );
        let panel = qsuite_eval::DedupRankPanel::new(Arc::new(raw_panel));
        let panel_bytes = panel.heap_bytes();
        panel_cache.insert("scope", 1, panel, None);

        std::thread::sleep(Duration::from_millis(5));
        let base = MarketSnapshotBase::load_range(&store, first, last).unwrap();
        let base_bytes = base.heap_bytes();

        let engine =
            Arc::new(qsuite_data_engine::SharedDataEngine::with_field_cache_bytes(store, 0));
        let pool = Arc::new(qsuite_eval::ComputePool::new(1));
        let kernel = crate::ComputeKernel::new(engine, pool, panel_cache.clone())
            .with_shared_cache_budget(base_bytes.max(panel_bytes));

        let stop = AtomicBool::new(false);
        let (_loaded, origin) = kernel
            .market_cache
            .get_or_load(
                MarketSnapshotKey {
                    manifest_id,
                    first_date: first,
                    last_date: last,
                },
                None,
                &stop,
                || Ok(base),
            )
            .unwrap();
        assert_eq!(origin, CacheOrigin::Miss);
        kernel.enforce_shared_cache_budget(base_bytes.max(panel_bytes));
        // Older idle panel entry is evicted while newer market base stays resident.
        assert_eq!(panel_cache.used_bytes(), 0);
        assert_eq!(kernel.market_cache.len(), 1);
    }

    #[test]
    fn market_cache_four_concurrent_tight_512m_guard_succeeds_without_cascade_oom() {
        let d1: TradeDate = "2024-01-02".parse().unwrap();
        let d2: TradeDate = "2024-01-03".parse().unwrap();
        let (_dir, store) = make_store(&[d1, d2], "12.00");
        let w = MarketSnapshotBase::resolve_window(&store, d1, d2, 0).unwrap();
        let guard = crate::memory::IncrementalMemoryGuard::test_tight_512m_guard();
        let cache = Arc::new(MarketSnapshotCache::new());
        let key = MarketSnapshotKey {
            manifest_id: w.manifest_id,
            first_date: w.first_date,
            last_date: w.last_date,
        };
        let stop = Arc::new(AtomicBool::new(false));
        let mib = 1024 * 1024u64;
        let results: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4u64)
                .map(|i| {
                    let guard = guard.clone();
                    let cache = cache.clone();
                    let key = key.clone();
                    let stop = stop.clone();
                    let store = &store;
                    scope.spawn(move || {
                        let adm = guard.enter(i + 1, stop.clone(), Arc::default(), None);
                        let _entry = adm.reserve_entry(48 * mib).unwrap();
                        cache
                            .get_or_load(key, Some(&adm), &stop, || {
                                let _load = adm.reserve_private(283 * mib)?;
                                std::thread::sleep(Duration::from_millis(50));
                                MarketSnapshotBase::load_range(store, d1, d2)
                                    .map_err(|e| ProtoError::Config(e.to_string()))
                            })
                            .unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(results.len(), 4);
        assert_eq!(
            results
                .iter()
                .filter(|(_, o)| *o == CacheOrigin::Miss)
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|(_, o)| *o == CacheOrigin::SingleFlightShared)
                .count(),
            3
        );
    }

    #[test]
    fn signal_cache_single_flight_hit_cancel_takeover_manifest_invalidation_and_last_resort_eviction()
     {
        let d1: TradeDate = "2024-01-02".parse().unwrap();
        let d2: TradeDate = "2024-01-03".parse().unwrap();
        let (_dir, store) = make_store(&[d1, d2], "12.00");
        let w = MarketSnapshotBase::resolve_window(&store, d1, d2, 0).unwrap();
        let (manifest_id, first, last) = (w.manifest_id, w.first_date, w.last_date);
        let sid = SecurityId::new("600000", Exchange::Sse).unwrap();
        let make_table = |v: f64| {
            Arc::new(DailyFactorTable::from_daily_rows(BTreeMap::from([(
                d1,
                vec![(sid, v)],
            )])))
        };

        let cache = Arc::new(BacktestSignalCache::new());
        let loads = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let key = BacktestSignalKey {
            manifest_id: manifest_id.clone(),
            start_date: d1,
            end_date: d2,
            source_digest: [7u8; 32],
        };

        // 4 concurrent callers -> 1 Miss + 3 SingleFlightShared, all sharing the same Arc.
        let results: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    let cache = cache.clone();
                    let loads = loads.clone();
                    let stop = stop.clone();
                    let key = key.clone();
                    scope.spawn(move || {
                        cache
                            .get_or_load(key, None, &stop, || {
                                loads.fetch_add(1, Ordering::SeqCst);
                                std::thread::sleep(Duration::from_millis(50));
                                Ok(make_table(1.25))
                            })
                            .unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert_eq!(
            results
                .iter()
                .filter(|(_, o)| *o == CacheOrigin::Miss)
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|(_, o)| *o == CacheOrigin::SingleFlightShared)
                .count(),
            3
        );
        for (tbl, _) in &results[1..] {
            assert!(Arc::ptr_eq(&results[0].0, tbl));
        }

        // 5th call is an immediate cache Hit with zero recompute.
        let (hit, origin) = cache
            .get_or_load(key.clone(), None, &stop, || {
                panic!("hot hit must not recompute")
            })
            .unwrap();
        assert_eq!(origin, CacheOrigin::Hit);
        assert!(Arc::ptr_eq(&results[0].0, &hit));
        drop(hit);
        drop(results);

        // Leader cancellation lets surviving follower take over cleanly.
        let cancel_key = BacktestSignalKey {
            source_digest: [9u8; 32],
            ..key.clone()
        };
        let l_stop = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let (l_res, f_res) = std::thread::scope(|scope| {
            let l_cache = cache.clone();
            let l_key = cancel_key.clone();
            let l_stop_c = l_stop.clone();
            let l_started = started.clone();
            let leader = scope.spawn(move || {
                l_cache.get_or_load(l_key, None, &l_stop_c, || {
                    l_started.store(true, Ordering::Release);
                    while !l_stop_c.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(ProtoError::Cancelled)
                })
            });
            while !started.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            let f_cache = cache.clone();
            let f_key = cancel_key.clone();
            let f_stop = AtomicBool::new(false);
            let follower = scope
                .spawn(move || f_cache.get_or_load(f_key, None, &f_stop, || Ok(make_table(2.5))));
            std::thread::sleep(Duration::from_millis(25));
            l_stop.store(true, Ordering::Release);
            (leader.join().unwrap(), follower.join().unwrap())
        });
        assert!(matches!(l_res, Err(ProtoError::Cancelled)));
        let (_taken, origin) = f_res.unwrap();
        assert_eq!(origin, CacheOrigin::Miss);
        assert_eq!(cache.len(), 2);

        // Two manifests coexist in the LRU; a third evicts the least-recently-used one.
        let next_key = BacktestSignalKey {
            manifest_id: "manifest-v2".into(),
            ..key.clone()
        };
        let (_fresh, origin) = cache
            .get_or_load(next_key, None, &stop, || Ok(make_table(3.0)))
            .unwrap();
        assert_eq!(origin, CacheOrigin::Miss);
        assert_eq!(cache.len(), 3);
        let third_key = BacktestSignalKey {
            manifest_id: "manifest-v3".into(),
            ..key
        };
        let (_third, origin_third) = cache
            .get_or_load(third_key, None, &stop, || Ok(make_table(4.0)))
            .unwrap();
        assert_eq!(origin_third, CacheOrigin::Miss);
        assert_eq!(cache.len(), 2);

        // Two-tier eviction via memory_guard: normal evict drops market_cache but keeps
        // signal_cache intact; last_resort drops signal_cache.
        let base = MarketSnapshotBase::load_range(&store, first, last).unwrap();
        let engine =
            Arc::new(qsuite_data_engine::SharedDataEngine::with_field_cache_bytes(store, 0));
        let pool = Arc::new(qsuite_eval::ComputePool::new(1));
        let panel_cache = Arc::new(qsuite_eval::DedupPanelCache::new(1024 * 1024));
        let kernel = crate::ComputeKernel::new(engine, pool, panel_cache);
        let (_m, _) = kernel
            .market_cache
            .get_or_load(
                MarketSnapshotKey {
                    manifest_id: manifest_id.clone(),
                    first_date: first,
                    last_date: last,
                },
                None,
                &stop,
                || Ok(base),
            )
            .unwrap();
        let (_s, _) = kernel
            .signal_cache
            .get_or_load(
                BacktestSignalKey {
                    manifest_id,
                    start_date: d1,
                    end_date: d2,
                    source_digest: [11u8; 32],
                },
                None,
                &stop,
                || Ok(make_table(4.0)),
            )
            .unwrap();
        assert_eq!(kernel.market_cache.len(), 1);
        assert_eq!(kernel.signal_cache.len(), 1);
        drop(_m);
        drop(_s);

        let hello = crate::WorkerHello {
            worker_id: "w".into(),
            session_id: "s".into(),
            memory_limit_mb: 128,
            capabilities: crate::WorkerCapabilities::new(false),
            name: "test".into(),
            kind: crate::WorkerKind::Local,
            build_id: "b".into(),
            protocol_version: crate::PROTOCOL_VERSION,
            pid: 1,
            cpu_cores: 1,
            compute_threads: 1,
            total_memory_mb: 1024,
            field_cache_limit_mb: 0,
            dedup_cache_limit_mb: 0,
            cas_disk_limit_mb: 0,
            combine_slots: 1,
            scratch_volume_id: None,
            scratch_total_bytes: 0,
            scratch_reserve_bytes: 0,
        };
        let guard = kernel.memory_guard(&hello);
        // Trigger normal evict via low sample headroom? Directly verify the two closures.
        guard.run_evict_for_test();
        assert_eq!(kernel.market_cache.len(), 0);
        assert_eq!(kernel.signal_cache.len(), 1);
        guard.run_last_resort_for_test();
        assert_eq!(kernel.signal_cache.len(), 0);
    }

    #[test]
    fn broker_thread_conservation_under_multi_core_backtest_lease() {
        let pool = Arc::new(qsuite_eval::ComputePool::new(4));
        let broker = Arc::new(crate::ExecutionBroker::new(pool.clone()));
        let stop = AtomicBool::new(false);
        let lease = broker.lease_external(pool.num_threads(), &stop).unwrap();
        assert_eq!(lease.threads(), 4);
        assert_eq!(broker.external_leased(), 4);
        assert!(pool.busy_threads() + broker.external_leased() <= 4);
        // Second caller observes full saturation and cancels cleanly.
        let cancel = AtomicBool::new(true);
        assert!(matches!(
            broker.lease_external(1, &cancel),
            Err(ProtoError::Cancelled)
        ));
        drop(lease);
        assert_eq!(broker.external_leased(), 0);
        let lease2 = broker.lease_external(2, &stop).unwrap();
        assert_eq!(lease2.threads(), 2);
        assert!(pool.busy_threads() + broker.external_leased() <= 4);
    }

    #[test]
    fn align_calendar_month_window_handles_rollover_and_latest_cap() {
        let d = |s: &str| s.parse::<TradeDate>().unwrap();
        let cal = vec![
            d("2024-11-29"),
            d("2024-12-02"),
            d("2024-12-03"),
            d("2024-12-30"),
            d("2024-12-31"),
            d("2025-01-02"),
            d("2025-01-03"),
            d("2025-01-31"),
        ];
        // Normal window inside Dec -> Jan is capped at latest_trade_date.
        assert_eq!(
            align_calendar_month_window(&cal, d("2024-12-03"), d("2025-01-02"), d("2025-01-03")),
            (d("2024-12-02"), d("2025-01-03"))
        );
        // Dec -> Dec does not cross into 2025-01 when latest_trade_date is later.
        assert_eq!(
            align_calendar_month_window(&cal, d("2024-12-03"), d("2024-12-30"), d("2025-01-31")),
            (d("2024-12-02"), d("2024-12-31"))
        );
        // Sparse / empty calendar falls back safely.
        assert_eq!(
            align_calendar_month_window(&[], d("2024-12-03"), d("2024-12-30"), d("2024-12-31")),
            (d("2024-12-03"), d("2024-12-30"))
        );
    }

    #[test]
    fn signal_cache_superset_hit_and_covering_single_flight() {
        let d1: TradeDate = "2024-01-02".parse().unwrap();
        let d2: TradeDate = "2024-01-03".parse().unwrap();
        let d3: TradeDate = "2024-01-04".parse().unwrap();
        let cache = Arc::new(BacktestSignalCache::new());
        let stop = AtomicBool::new(false);
        let wide = BacktestSignalKey {
            manifest_id: "m1".into(),
            start_date: d1,
            end_date: d3,
            source_digest: [7u8; 32],
        };
        let inner = BacktestSignalKey {
            manifest_id: "m1".into(),
            start_date: d2,
            end_date: d2,
            source_digest: [7u8; 32],
        };
        let other_digest = BacktestSignalKey {
            manifest_id: "m1".into(),
            start_date: d2,
            end_date: d2,
            source_digest: [8u8; 32],
        };
        // Covering flight: inner follows wide while wide is in flight.
        let guard = match cache.claim_or_probe(wide) {
            SignalClaim::Leader(g) => g,
            _ => panic!("expected leader"),
        };
        let follower = match cache.claim_or_probe(inner.clone()) {
            SignalClaim::Follower(f) => f,
            _ => panic!("expected follower"),
        };
        let id = SecurityId::new("600000", Exchange::Sse).unwrap();
        let table = Arc::new(DailyFactorTable::from_daily_rows(BTreeMap::from([(
            d1,
            vec![(id, 9.0)],
        )])));
        guard.publish(Arc::clone(&table));
        let shared = follower.wait(&stop, None).unwrap().unwrap();
        assert!(shared.shares_storage_with(&table));
        // Subsequent probe for inner hits superset LRU entry.
        match cache.claim_or_probe(inner) {
            SignalClaim::Hit(hit) => assert!(hit.shares_storage_with(&table)),
            _ => panic!("expected superset hit"),
        }
        // Different digest does not hit.
        assert!(matches!(
            cache.claim_or_probe(other_digest),
            SignalClaim::Leader(_)
        ));
    }

    #[test]
    fn aligned_expr_and_market_superset_windows_are_bit_exact_across_staggered_phases() {
        let dates: Vec<TradeDate> = [
            "2024-01-02",
            "2024-01-03",
            "2024-01-04",
            "2024-01-05",
            "2024-01-08",
            "2024-01-09",
            "2024-01-10",
            "2024-01-11",
        ]
        .iter()
        .map(|s| s.parse().unwrap())
        .collect();
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let mut cal = vec![CALENDAR_START_DATE];
        cal.extend_from_slice(&dates);
        store
            .publish_trading_calendar(&TradingCalendar::new(cal.clone()).unwrap())
            .unwrap();
        let s1 = SecurityId::new("000001", Exchange::Szse).unwrap();
        let bench = SecurityId::new("000300", Exchange::Sse).unwrap();
        let s2 = SecurityId::new("600000", Exchange::Sse).unwrap();
        let mut secs = vec![
            SecurityInfo::stock(s1, Board::Main, "A", dates[0], None).unwrap(),
            SecurityInfo::index(bench, "HS300", dates[0], None).unwrap(),
            SecurityInfo::stock(s2, Board::Main, "B", dates[0], None).unwrap(),
        ];
        secs.sort_by_key(|s| s.security_id);
        store.publish_security_info(&secs).unwrap();
        let mut bars = Vec::new();
        for (j, sec) in [s1, s2].into_iter().enumerate() {
            for (i, &d) in dates.iter().enumerate() {
                let px = Decimal::from(10 + i as i64 * 2 + j as i64);
                bars.push(DailyBar {
                    security_id: sec,
                    trade_date: d,
                    pre_close: px,
                    open: px,
                    high: px + Decimal::ONE,
                    low: px - Decimal::ONE,
                    close: px,
                    volume: 1000 + (i as i64) * 100 + (j as i64) * 50,
                    amount: px * Decimal::from(1000 + (i as i64) * 100 + (j as i64) * 50),
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                });
            }
        }
        store
            .publish_market_tables(&[], &BTreeMap::from([(2024, bars)]), true)
            .unwrap();
        let idx_bars: Vec<qsuite_core::IndexDailyBar> = dates
            .iter()
            .map(|&d| qsuite_core::IndexDailyBar {
                index_id: bench,
                trade_date: d,
                pre_close: Decimal::from(3000),
                open: Decimal::from(3000),
                high: Decimal::from(3010),
                low: Decimal::from(2990),
                close: Decimal::from(3000),
                volume: 10000,
                amount: Decimal::from(30_000_000),
            })
            .collect();
        store.publish_index_tables(&idx_bars, &[]).unwrap();

        let manifest = store.read_manifest().unwrap();
        let latest: TradeDate = manifest.latest_trade_date.parse().unwrap();
        let calendar = store.read_trading_calendar().unwrap();
        let cal_dates = calendar.dates();
        let manifest_id = MarketSnapshotBase::resolve_window(&store, dates[2], dates[5], 0)
            .unwrap()
            .manifest_id;

        let expr_toml = "[steps]\noutput = 'cs_rank(ts_mean(close, 2))'";
        let spec = qsuite_factor::FactorSpec::parse_toml(expr_toml).unwrap();
        let checked = qsuite_factor::check_factor(&spec).unwrap();
        assert!(checked.is_start_date_invariant());

        let stop = AtomicBool::new(false);
        let market_cache = Arc::new(MarketSnapshotCache::new());
        let signal_cache = Arc::new(BacktestSignalCache::new());
        let p00 = (dates[2], dates[5]);
        let p01 = (dates[3], dates[6]);
        let (a0, b0) = align_calendar_month_window(cal_dates, p00.0, p00.1, latest);
        let (a1, b1) = align_calendar_month_window(cal_dates, p01.0, p01.1, latest);
        assert_eq!((a0, b0), (a1, b1));
        // Holiday date (2024-01-01) resolved to first trading day aligns identically to 2024-01-02.
        let holiday: TradeDate = "2024-01-01".parse().unwrap();
        let resolved_holiday = cal_dates[cal_dates.partition_point(|&d| d < holiday)];
        assert_eq!(resolved_holiday, dates[0]);
        assert_eq!(
            align_calendar_month_window(cal_dates, resolved_holiday, p00.1, latest),
            (a0, b0)
        );

        // Phase p00 populates both caches; phase p01 hits both caches.
        let run_phase = |start: TradeDate, end: TradeDate| {
            let (sig_s, sig_e) = align_calendar_month_window(cal_dates, start, end, latest);
            let key = BacktestSignalKey::for_expr(
                manifest_id.clone(),
                sig_s,
                sig_e,
                &checked,
                expr_toml,
                &qsuite_eval::UniverseSpec::AllStock,
                None,
                0,
            );
            let (raw_sig, sig_origin) = signal_cache
                .get_or_load(key, None, &stop, || {
                    let mut data = qsuite_data_engine::DataEngine::new(store.clone());
                    let rows = qsuite_combine::compute_factor_signals_cancellable(
                        &mut data,
                        sig_s,
                        sig_e,
                        &qsuite_eval::UniverseSpec::AllStock,
                        None,
                        0,
                        &spec,
                        &stop,
                    )
                    .unwrap();
                    Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                })
                .unwrap();
            let eval_first = cal_dates[cal_dates.partition_point(|&d| d < start)];
            let prev_before = cal_dates
                .partition_point(|&d| d < eval_first)
                .checked_sub(1)
                .map_or(eval_first, |i| cal_dates[i]);
            let sig = raw_sig.windowed(prev_before, end);
            let mkey = MarketSnapshotKey {
                manifest_id: manifest_id.clone(),
                first_date: sig_s,
                last_date: sig_e,
            };
            let (_base, mkt_origin) = market_cache
                .get_or_load(mkey, None, &stop, || {
                    Ok(MarketSnapshotBase::load_range(&store, sig_s, sig_e).unwrap())
                })
                .unwrap();
            (sig, sig_origin, mkt_origin)
        };

        let (_sig0, so0, mo0) = run_phase(p00.0, p00.1);
        assert_eq!(so0, CacheOrigin::Miss);
        assert_eq!(mo0, CacheOrigin::Miss);

        let (sig1, so1, mo1) = run_phase(p01.0, p01.1);
        assert_eq!(so1, CacheOrigin::Hit);
        assert_eq!(mo1, CacheOrigin::Hit);

        // Compare bit-for-bit against exact unaligned computation on p01.
        let mut data = qsuite_data_engine::DataEngine::new(store.clone());
        let exact_rows = qsuite_combine::compute_factor_signals_cancellable(
            &mut data,
            p01.0,
            p01.1,
            &qsuite_eval::UniverseSpec::AllStock,
            None,
            0,
            &spec,
            &stop,
        )
        .unwrap();
        let exact = DailyFactorTable::from_daily_rows(exact_rows);
        for &d in &dates {
            let a = sig1.slice_on(d);
            let b = exact.slice_on(d);
            assert_eq!(a.len(), b.len(), "date {d}");
            for (x, y) in a.iter().zip(b.iter()) {
                assert_eq!(x.symbol, y.symbol);
                assert_eq!(x.value.to_bits(), y.value.to_bits(), "date {d}");
            }
        }
        // Strictly before p01's T-1 session (`dates[2]`) and after `end` (`dates[6]`) must stay empty.
        assert!(!sig1.slice_on(dates[2]).is_empty());
        assert!(sig1.slice_on(dates[1]).is_empty());
        assert!(sig1.slice_on(dates[7]).is_empty());

        // Start-date-dependent operator (`ts_sma`) stays flagged non-invariant.
        let sma = qsuite_factor::check_factor(
            &qsuite_factor::FactorSpec::parse_toml("[steps]\noutput = 'ts_sma(close, 3, 2)'")
                .unwrap(),
        )
        .unwrap();
        assert!(!sma.is_start_date_invariant());
    }

    #[test]
    fn combine_cache_key_tracks_winsor_clip_sigma() {
        let start = TradeDate::from_ymd(2024, 1, 2).unwrap();
        let end = TradeDate::from_ymd(2024, 1, 10).unwrap();
        let bench: SecurityId = "000300.SH".parse().unwrap();
        let expr = "[steps]\noutput = 'close'".to_string();
        let checked = vec![
            qsuite_factor::check_factor(&qsuite_factor::FactorSpec::parse_toml(&expr).unwrap())
                .unwrap(),
        ];
        let exprs = vec![expr];
        let key = |sigma: Option<f64>| {
            BacktestSignalKey::for_combine(
                "m1".into(),
                start,
                end,
                qsuite_factor_types::combine::CombineModelKind::Linear,
                FeaturePreprocess::CsZscore,
                None,
                Some(3.0),
                sigma,
                &UniverseSpec::AllStock,
                bench,
                60,
                &checked,
                &exprs,
                &[],
                &[],
                None,
                &[],
                "sha-1",
            )
        };
        let k_none = key(None);
        let k_25 = key(Some(2.5));
        let k_30 = key(Some(3.0));
        assert_ne!(k_none, k_25);
        assert_ne!(k_25, k_30);
        assert_eq!(k_25, key(Some(2.5)));

        let k_ts = BacktestSignalKey::for_combine(
            "m1".into(),
            start,
            end,
            qsuite_factor_types::combine::CombineModelKind::Linear,
            FeaturePreprocess::CsZscore,
            None,
            Some(3.0),
            None,
            &UniverseSpec::AllStock,
            bench,
            60,
            &checked,
            &exprs,
            &[],
            &[],
            Some(20),
            &[0],
            "sha-1",
        );
        assert_ne!(k_none, k_ts);
    }
}
