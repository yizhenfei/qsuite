#[cfg(feature = "backtest")]
mod backtest;
#[cfg(feature = "backtest")]
mod backtest_cache;
mod cne5;
mod combine;
mod feature;
pub use feature::{FeatureDemand, feature_workspace_bytes};
mod corr_pair;
#[cfg(test)]
mod observation_tests;
pub use corr_pair::{EvalMemoryPlan, corr_pair_scratch_bytes};
mod crypto;
mod curation;
mod gru;
#[cfg(feature = "backtest")]
mod market_stats;
#[cfg(test)]
mod monthly_tests;
#[cfg(feature = "backtest")]
pub mod plugin_cache;
#[cfg(feature = "backtest")]
mod portfolio_cne5;
#[cfg(feature = "backtest")]
mod score_export;
use crate::*;
pub use curation::*;
use qsuite_data_engine::{DataEngine, DataView, SharedDataEngine};
use qsuite_eval::{
    ComputePool, DedupPanelCache, DedupRankPanel, EvalBatch, EvalConfig, EvalConfigExt,
    EvalContext, FactorEvalReport, FactorFingerprint, FingerprintConfig, RecomputedPanelSource,
};
use qsuite_factor::{BuiltinField, CheckedFactor, FactorSpec, FieldSet, check_factor};
use std::path::{Path, PathBuf};
use std::{
    cell::Cell,
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Default)]
struct ExternalMeter {
    wall: Duration,
    busy: Duration,
    queue: Duration,
}

thread_local! {
    static EXTERNAL_METER: Cell<ExternalMeter> = const { Cell::new(ExternalMeter {
        wall: Duration::ZERO,
        busy: Duration::ZERO,
        queue: Duration::ZERO,
    }) };
}

fn take_external_meter() -> ExternalMeter {
    EXTERNAL_METER.replace(ExternalMeter::default())
}

fn meter_external_segment(started: Instant, threads: usize) -> Instant {
    let now = Instant::now();
    let elapsed = now.duration_since(started);
    EXTERNAL_METER.with(|cell| {
        let mut m = cell.get();
        m.wall += elapsed;
        if threads == 0 {
            m.queue += elapsed;
        } else {
            m.busy += elapsed.saturating_mul(threads.min(u32::MAX as usize) as u32);
        }
        cell.set(m);
    });
    now
}

struct BrokerState {
    pressure: Option<bool>,
    effective_threads: usize,
    external_leased: usize,
    // Threads being drained for combine startup are not yet billable leases.
    combine_draining: usize,
}

impl BrokerState {
    fn unleased(&self) -> usize {
        self.effective_threads.saturating_sub(self.external_leased)
    }

    fn pool_budget(&self) -> usize {
        self.unleased().saturating_sub(self.combine_draining)
    }
}

/// 统一执行线程预算协调器：将 ComputePool 与外部计算引擎（LightGBM / GRU / Backtest）
/// 纳入单一有效线程预算，防止多层嵌套超卖并为遥测提供真实 busy_threads 与核秒计量。
pub struct ExecutionBroker {
    state: Mutex<BrokerState>,
    wake: Condvar,
    pool: Arc<ComputePool>,
}

impl ExecutionBroker {
    pub fn new(pool: Arc<ComputePool>) -> Self {
        let effective_threads = pool.num_threads().max(1);
        Self {
            state: Mutex::new(BrokerState {
                pressure: None,
                effective_threads,
                external_leased: 0,
                combine_draining: 0,
            }),
            wake: Condvar::new(),
            pool,
        }
    }

    pub fn set_effective_threads(&self, threads: usize) {
        self.set_budget(threads, None)
    }
    fn set_budget(&self, threads: usize, pressure: Option<bool>) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.pressure = pressure;
        s.effective_threads = threads.clamp(1, self.pool.num_threads());
        self.refresh_budget(&s);
    }

    fn refresh_budget(&self, state: &BrokerState) {
        self.pool.set_execution_budget(state.pool_budget(), 0);
        self.wake.notify_all();
    }

    pub fn external_leased(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .external_leased
    }

    pub fn lease_external(
        self: &Arc<Self>,
        desired: usize,
        stop: &AtomicBool,
    ) -> Result<ExternalThreadLease, ProtoError> {
        self.lease_observed(desired, stop, None)
    }
    fn lease_observed(
        self: &Arc<Self>,
        desired: usize,
        stop: &AtomicBool,
        probe: Option<&mut crate::observe::Probe>,
    ) -> Result<ExternalThreadLease, ProtoError> {
        let started = probe.as_ref().map(|_| Instant::now());
        let desired = desired.max(1);
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let available = s.pool_budget();
            let granted = self.pool.set_execution_budget(available, desired);
            if granted > 0 {
                s.external_leased += granted;
                let lease = ExternalThreadLease {
                    broker: self.clone(),
                    threads: granted,
                    started: Instant::now(),
                };
                if let (Some(probe), Some(start)) = (probe, started) {
                    let (effective, pressure) = (s.effective_threads, s.pressure);
                    drop(s);
                    probe.lease = Some(
                        serde_json::json!({"desired":desired,"available":available,"effective":effective,
                        "pressure":pressure,"granted":granted,"wait_us":crate::observe::us(lease.started.saturating_duration_since(start))}),
                    );
                }
                return Ok(lease);
            }
            s = self
                .wake
                .wait_timeout(s, Duration::from_millis(50))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    fn lease_combine_features(
        self: &Arc<Self>,
        features: usize,
        stop: &AtomicBool,
    ) -> Result<ExternalThreadLease, ProtoError> {
        const GRACE: Duration = Duration::from_millis(150);
        let desired = features.clamp(1, qsuite_combine::MAX_FEATURE_THREADS);
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // Lower the dequeue limit under the pool's queue lock before reading
        // busy_threads. Even concurrent heartbeats and other lease releases
        // must keep that headroom until the handoff or cancellation.
        s.combine_draining += desired;
        self.pool.set_execution_budget(s.pool_budget(), 0);
        let start = Instant::now();
        let granted = loop {
            if stop.load(Ordering::Acquire) {
                break 0;
            }
            let idle = s.unleased().saturating_sub(self.pool.busy_threads());
            if idle >= desired.min(s.effective_threads) || (idle > 0 && start.elapsed() >= GRACE) {
                break idle.min(desired);
            }
            // Pool jobs finish independently of the broker. After the grace
            // period the first free thread suffices, even under continuous load.
            s = self
                .wake
                .wait_timeout(s, Duration::from_millis(10))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        };
        s.combine_draining -= desired;
        s.external_leased += granted;
        self.refresh_budget(&s);
        let started = meter_external_segment(start, 0);
        if granted == 0 {
            return Err(ProtoError::Cancelled);
        }
        Ok(ExternalThreadLease {
            broker: self.clone(),
            threads: granted,
            started,
        })
    }
}

pub struct ExternalThreadLease {
    broker: Arc<ExecutionBroker>,
    threads: usize,
    started: Instant,
}

impl ExternalThreadLease {
    pub fn threads(&self) -> usize {
        self.threads
    }
}

impl qsuite_combine::CombineThreadLease for ExternalThreadLease {
    fn resize(&mut self, target: usize) -> Option<usize> {
        let target = target.max(1);
        if target == self.threads {
            return Some(self.threads);
        }
        let mut s = self.broker.state.lock().unwrap_or_else(|e| e.into_inner());
        let next = if target < self.threads {
            s.external_leased -= self.threads - target;
            self.broker.refresh_budget(&s);
            target
        } else {
            let available = s.pool_budget();
            let pool = &self.broker.pool;
            if pool.busy_threads() >= available {
                return Some(self.threads);
            }
            // The idle check avoids waking a full pool on each training poll.
            // Only the atomic grant under the queue lock establishes ownership.
            let added = pool.set_execution_budget(available, target - self.threads);
            s.external_leased += added;
            self.threads + added
        };
        self.started = meter_external_segment(self.started, self.threads);
        self.threads = next;
        Some(next)
    }
}

impl Drop for ExternalThreadLease {
    fn drop(&mut self) {
        meter_external_segment(self.started, self.threads);
        let mut s = self.broker.state.lock().unwrap_or_else(|e| e.into_inner());
        s.external_leased = s.external_leased.saturating_sub(self.threads);
        self.broker.refresh_budget(&s);
    }
}
const ROUND_MEMO_BYTES: usize = 192 * 1024 * 1024;
type PanelKey = (String, usize, String);
#[derive(Clone)]
pub struct EphemeralPanelStash(Arc<std::sync::Mutex<Panels>>);
struct StashedPanel {
    last: Instant,
    panel: DedupRankPanel,
    source: Option<RecomputedPanelSource>,
}
struct Panels {
    limit: usize,
    ttl: Duration,
    used: usize,
    entries: HashMap<PanelKey, StashedPanel>,
    clock: Arc<dyn Fn() -> Instant + Send + Sync>,
}
impl Default for EphemeralPanelStash {
    fn default() -> Self {
        Self::new(512 * 1024 * 1024, Duration::from_secs(180))
    }
}
impl EphemeralPanelStash {
    pub fn new(limit: usize, ttl: Duration) -> Self {
        Self::with_clock(limit, ttl, Arc::new(Instant::now))
    }
    pub fn with_clock(
        limit: usize,
        ttl: Duration,
        clock: Arc<dyn Fn() -> Instant + Send + Sync>,
    ) -> Self {
        Self(Arc::new(std::sync::Mutex::new(Panels {
            limit,
            ttl,
            used: 0,
            entries: HashMap::new(),
            clock,
        })))
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, Panels> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn used_bytes(&self) -> usize {
        self.lock().used
    }
    pub fn len(&self) -> usize {
        self.lock().entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn set_limit(&self, limit: usize) {
        let mut expired = Vec::new();
        let mut retired = Vec::new();
        {
            let mut state = self.lock();
            state.limit = limit;
            state.expire_into(&mut expired);
            while state.used > limit {
                let Some(oldest) = state.oldest_idle_key() else {
                    break;
                };
                if let Some(entry) = state.remove(&oldest) {
                    retired.push(entry);
                }
            }
        }
        drop(expired);
        drop(retired);
    }
    pub fn expire(&self) {
        let mut expired = Vec::new();
        self.lock().expire_into(&mut expired);
        drop(expired);
    }
    pub fn stats(&self) -> (usize, usize, usize, Option<Instant>) {
        let mut expired = Vec::new();
        let result = {
            let mut state = self.lock();
            state.expire_into(&mut expired);
            let mut reclaimable = 0usize;
            let mut oldest_idle: Option<Instant> = None;
            for entry in state.entries.values() {
                if entry.panel.is_unshared() {
                    reclaimable = reclaimable.saturating_add(entry.panel.heap_bytes());
                    if oldest_idle.is_none_or(|best| entry.last < best) {
                        oldest_idle = Some(entry.last);
                    }
                }
            }
            (state.used, reclaimable, state.entries.len(), oldest_idle)
        };
        drop(expired);
        result
    }
    pub fn oldest_idle_instant(&self) -> Option<Instant> {
        let mut expired = Vec::new();
        let oldest = {
            let mut state = self.lock();
            state.expire_into(&mut expired);
            state
                .entries
                .values()
                .filter(|entry| entry.panel.is_unshared())
                .map(|entry| entry.last)
                .min()
        };
        drop(expired);
        oldest
    }
    pub fn evict_one_oldest_idle(&self) -> usize {
        let mut expired = Vec::new();
        let removed = {
            let mut state = self.lock();
            state.expire_into(&mut expired);
            let oldest = state.oldest_idle_key();
            oldest.and_then(|key| state.remove(&key))
        };
        let mut freed = expired
            .iter()
            .fold(0usize, |acc, e| acc.saturating_add(e.panel.heap_bytes()));
        if let Some(entry) = removed {
            freed = freed.saturating_add(entry.panel.heap_bytes());
            drop(entry);
        }
        drop(expired);
        freed
    }
    pub fn evict_idle(&self) {
        let mut expired = Vec::new();
        let mut retired = Vec::new();
        {
            let mut state = self.lock();
            state.expire_into(&mut expired);
            let idle: Vec<_> = state
                .entries
                .iter()
                .filter(|(_, e)| e.panel.is_unshared())
                .map(|(k, _)| k.clone())
                .collect();
            for key in idle {
                if let Some(entry) = state.remove(&key) {
                    retired.push(entry);
                }
            }
        }
        drop(expired);
        drop(retired);
    }
}
impl Panels {
    fn expire_into(&mut self, retired: &mut Vec<StashedPanel>) {
        let now = (self.clock)();
        let ttl = self.ttl;
        let expired: Vec<_> = self
            .entries
            .iter()
            .filter(|(_, entry)| now.saturating_duration_since(entry.last) >= ttl)
            .map(|(k, _)| k.clone())
            .collect();
        for key in expired {
            if let Some(entry) = self.remove(&key) {
                retired.push(entry);
            }
        }
    }
    fn expire(&mut self) {
        let mut retired = Vec::new();
        self.expire_into(&mut retired);
        drop(retired);
    }
    fn oldest_idle_key(&self) -> Option<PanelKey> {
        self.entries
            .iter()
            .filter(|(_, v)| v.panel.is_unshared())
            .min_by_key(|(_, v)| v.last)
            .map(|(k, _)| k.clone())
    }
    fn remove(&mut self, key: &PanelKey) -> Option<StashedPanel> {
        let entry = self.entries.remove(key)?;
        self.used = self.used.saturating_sub(entry.panel.heap_bytes());
        Some(entry)
    }
    fn get(&mut self, key: &PanelKey) -> Option<(DedupRankPanel, Option<RecomputedPanelSource>)> {
        self.expire();
        let now = (self.clock)();
        let entry = self.entries.get_mut(key)?;
        entry.last = now;
        Some((entry.panel.clone(), entry.source.clone()))
    }
    fn put(&mut self, key: PanelKey, panel: DedupRankPanel, source: Option<RecomputedPanelSource>) {
        let mut retired = Vec::new();
        self.expire_into(&mut retired);
        if let Some(old) = self.remove(&key) {
            retired.push(old);
        }
        let size = panel.heap_bytes();
        if size > self.limit {
            drop(retired);
            return;
        }
        while size > self.limit.saturating_sub(self.used) {
            let Some(oldest) = self.oldest_idle_key() else {
                drop(retired);
                return;
            };
            if let Some(old) = self.remove(&oldest) {
                retired.push(old);
            }
        }
        self.used = self.used.saturating_add(size);
        let now = (self.clock)();
        self.entries.insert(
            key,
            StashedPanel {
                last: now,
                panel,
                source,
            },
        );
        drop(retired);
    }
}
pub struct ChunkContext {
    pub req_id: u64,
    pub guard: Arc<IncrementalMemoryGuard>,
    pub stop: Arc<AtomicBool>,
    pub drain: Arc<AtomicBool>,
    pub manifest: Option<String>,
}

// Publish the peak on early admission errors and on unwinding to qworker as well.
struct ReservationPeak<'a> {
    admission: &'a ChunkAdmission,
    bytes: &'a mut u64,
}
impl Drop for ReservationPeak<'_> {
    fn drop(&mut self) {
        *self.bytes = self.admission.peak_reserved_bytes();
    }
}

pub struct ComputeKernel {
    pub lgbm_library_path: Option<PathBuf>,
    pub engine: Arc<SharedDataEngine>,
    pub crypto_store: Option<qsuite_store::CryptoDataStore>,
    pub pool: Arc<ComputePool>,
    pub broker: Arc<ExecutionBroker>,
    local_guard: Arc<IncrementalMemoryGuard>,
    pub panel_cache: Arc<DedupPanelCache>,
    pub stash: EphemeralPanelStash,
    pub curation: Arc<CurationRepCache>,
    #[cfg(feature = "backtest")]
    pub market_cache: Arc<backtest_cache::MarketSnapshotCache>,
    #[cfg(feature = "backtest")]
    pub signal_cache: Arc<backtest_cache::BacktestSignalCache>,
    #[cfg(feature = "backtest")]
    pub plugin_cache: Arc<plugin_cache::StrategyPluginCache>,
    shared_cache_budget_bytes: usize,
    explicit_field_cap: Option<usize>,
    explicit_panel_cap: Option<usize>,
    screen_cap_bytes: Option<usize>,
}
impl ComputeKernel {
    pub fn memory_guard(&self, hello: &WorkerHello) -> Arc<IncrementalMemoryGuard> {
        let fields = self.engine.clone();
        let panels = self.panel_cache.clone();
        let stash = self.stash.clone();
        let reps = self.curation.clone();
        #[cfg(feature = "backtest")]
        let markets = self.market_cache.clone();
        #[cfg(feature = "backtest")]
        let signals = self.signal_cache.clone();
        Arc::new(
            IncrementalMemoryGuard::new(hello, move || {
                fields.evict_idle_fields();
                stash.evict_idle();
                panels.evict_idle();
                #[cfg(feature = "backtest")]
                markets.evict_idle();
            })
            .with_last_resort(move || {
                reps.evict_idle();
                #[cfg(feature = "backtest")]
                signals.evict_idle();
            }),
        )
    }
    pub fn with_shared_cache_budget(mut self, bytes: usize) -> Self {
        self.shared_cache_budget_bytes = bytes;
        self
    }
    pub fn with_explicit_cache_caps(
        mut self,
        field_cap: Option<usize>,
        panel_cap: Option<usize>,
        screen_cap: Option<usize>,
    ) -> Self {
        self.explicit_field_cap = field_cap;
        self.explicit_panel_cap = panel_cap;
        self.screen_cap_bytes = screen_cap;
        self
    }
    fn total_resident_cache_bytes(&self) -> usize {
        self.engine
            .field_cache_used_bytes()
            .saturating_add(self.panel_cache.used_bytes())
            .saturating_add(self.curation.usage().0)
            .saturating_add(self.stash.used_bytes())
            .saturating_add({
                #[cfg(feature = "backtest")]
                {
                    self.market_cache
                        .used_bytes()
                        .saturating_add(self.signal_cache.used_bytes())
                }
                #[cfg(not(feature = "backtest"))]
                {
                    0
                }
            })
    }
    pub(crate) fn enforce_shared_cache_budget(&self, target_bytes: usize) {
        self.stash.expire();
        while self.total_resident_cache_bytes() > target_bytes {
            let mut oldest: Option<(Instant, u8)> = None;
            let mut consider = |instant: Option<Instant>, id: u8| {
                if let Some(t) = instant
                    && oldest.is_none_or(|(best, _)| t < best)
                {
                    oldest = Some((t, id));
                }
            };
            consider(self.engine.oldest_idle_instant(), 0);
            consider(self.panel_cache.oldest_idle_instant(), 1);
            consider(self.curation.oldest_idle_instant(), 2);
            #[cfg(feature = "backtest")]
            consider(self.market_cache.oldest_idle_instant(), 3);
            #[cfg(feature = "backtest")]
            consider(self.signal_cache.oldest_idle_instant(), 4);
            consider(self.stash.oldest_idle_instant(), 5);
            let Some((_, winner)) = oldest else {
                break;
            };
            let freed = match winner {
                0 => self.engine.evict_one_oldest_idle(),
                1 => self.panel_cache.evict_one_oldest_idle(),
                2 => self.curation.evict_one_oldest_idle(),
                #[cfg(feature = "backtest")]
                3 => self.market_cache.evict_one_oldest_idle(),
                #[cfg(feature = "backtest")]
                4 => self.signal_cache.evict_one_oldest_idle(),
                5 => self.stash.evict_one_oldest_idle(),
                _ => 0,
            };
            if freed == 0 {
                break;
            }
        }
    }
    pub fn report(&self, guard: &IncrementalMemoryGuard) -> WorkerTelemetry {
        let mut t = self.telemetry();
        guard.report(&mut t);
        t.effective_threads = if t.memory_pressure {
            self.num_threads().div_ceil(2)
        } else {
            self.num_threads()
        };
        self.broker
            .set_budget(t.effective_threads, Some(t.memory_pressure));
        let external = self.broker.external_leased();
        t.busy_threads = self
            .pool
            .busy_threads()
            .saturating_add(external)
            .min(t.effective_threads);
        self.rebalance_caches(&t);
        t
    }
    fn rebalance_caches(&self, t: &WorkerTelemetry) {
        let divisor = if t.memory_pressure { 2 } else { 1 };
        let effective_shared = self.shared_cache_budget_bytes / divisor;
        let field_cap = self
            .explicit_field_cap
            .unwrap_or_else(|| self.engine.field_cache_max_bytes())
            / divisor;
        let panel_cap = self
            .explicit_panel_cap
            .unwrap_or_else(|| self.panel_cache.max_bytes())
            / divisor;
        let screen_base = self
            .screen_cap_bytes
            .unwrap_or_else(|| self.panel_cache.max_bytes());
        self.engine
            .set_field_cache_target(field_cap.min(effective_shared));
        let screen_limit = screen_cache_budget_bytes(
            screen_base as u64,
            t.memory_safe_limit_mb,
            t.memory_pressure,
        ) as usize;
        let screen_bytes = self.curation.trim_idle(screen_limit);
        self.panel_cache
            .set_resident_target(panel_cap.min(effective_shared).saturating_sub(screen_bytes));
        self.stash
            .set_limit((512 * 1024 * 1024 / divisor).min(effective_shared));
        if t.memory_pressure {
            self.panel_cache.evict_idle();
            self.stash.evict_idle();
            #[cfg(feature = "backtest")]
            self.market_cache.evict_idle();
        }
        self.enforce_shared_cache_budget(effective_shared);
    }
    pub fn with_lgbm_library_path(mut self, path: Option<PathBuf>) -> Self {
        self.lgbm_library_path = path;
        self
    }
    #[cfg(feature = "backtest")]
    pub fn with_plugin_cache(mut self, cache: Arc<plugin_cache::StrategyPluginCache>) -> Self {
        self.plugin_cache = cache;
        self
    }
    #[cfg(feature = "backtest")]
    pub fn with_plugin_cache_dir(
        mut self,
        cache_dir: Option<PathBuf>,
        limits: plugin_cache::PluginCacheLimits,
    ) -> Result<Self, ProtoError> {
        self.plugin_cache = Arc::new(plugin_cache::StrategyPluginCache::new(cache_dir, limits)?);
        Ok(self)
    }
    pub fn with_crypto_store(mut self, store: qsuite_store::CryptoDataStore) -> Self {
        self.crypto_store = Some(store);
        self
    }
    pub fn num_threads(&self) -> usize {
        self.pool.num_threads()
    }
    pub fn manifest_id(&self) -> Option<String> {
        let engine = DataEngine::from(self.engine.new_session());
        engine
            .verify_pinned_manifest()
            .ok()
            .map(|id| id.as_str().to_owned())
    }

    pub fn new(
        engine: Arc<SharedDataEngine>,
        pool: Arc<ComputePool>,
        panel_cache: Arc<DedupPanelCache>,
    ) -> Self {
        let shared_cache_budget_bytes = engine
            .field_cache_max_bytes()
            .saturating_add(panel_cache.max_bytes());
        let broker = Arc::new(ExecutionBroker::new(pool.clone()));
        let stash = EphemeralPanelStash::default();
        let fields_evict = engine.clone();
        let panels_evict = panel_cache.clone();
        let stash_evict = stash.clone();
        let local_guard = Arc::new(IncrementalMemoryGuard::local_default(move || {
            fields_evict.evict_idle_fields();
            stash_evict.evict_idle();
            panels_evict.evict_idle();
        }));
        Self {
            engine,
            crypto_store: None,
            lgbm_library_path: None,
            local_guard,
            pool,
            broker,
            panel_cache,
            stash,
            curation: Default::default(),
            #[cfg(feature = "backtest")]
            market_cache: Default::default(),
            #[cfg(feature = "backtest")]
            signal_cache: Default::default(),
            #[cfg(feature = "backtest")]
            plugin_cache: Arc::new(
                plugin_cache::StrategyPluginCache::new(None, Default::default())
                    .expect("create private strategy plugin cache"),
            ),
            shared_cache_budget_bytes,
            explicit_field_cap: None,
            explicit_panel_cap: None,
            screen_cap_bytes: None,
        }
    }
    pub fn invalidate_factors(&self, ids: &[i64]) {
        for &id in ids {
            self.panel_cache.invalidate_factor(id);
        }
    }
    pub fn execute(
        &self,
        request: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_with_progress(request, stop, None)
    }
    pub fn execute_with_progress(
        &self,
        request: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeResponse, ProtoError> {
        let finalize = matches!(request, ComputeRequest::FinalizeRound(_));
        if !finalize && stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        let _sync_stop = if finalize {
            None
        } else {
            Some(
                self.local_guard
                    .enter(0, Arc::new(AtomicBool::new(false)), Arc::default(), None),
            )
        };
        self.run_session(
            request,
            stop,
            on_progress,
            self.engine.new_session().into(),
            None,
            None,
        )
    }
    #[cfg(test)]
    fn estimate_private_bytes(&self, request: &ComputeRequest) -> Result<u64, ProtoError> {
        self.estimate_private_bytes_for_limit(request, 0, &self.engine.new_session().into())
    }
    fn market_hint(
        &self,
        data: &DataEngine,
    ) -> Result<(usize, Option<qsuite_core::TradeDate>, u64), ProtoError> {
        Ok(match data.pinned_market_shape()? {
            Some((count, latest, cne5_rows)) => (count, Some(latest), cne5_rows),
            None => (self.engine.security_count_hint(), None, 0),
        })
    }
    fn estimate_private_bytes_for_limit(
        &self,
        request: &ComputeRequest,
        safe_limit_bytes: u64,
        data: &DataEngine,
    ) -> Result<u64, ProtoError> {
        let (securities, latest, cne5_rows) = match request {
            ComputeRequest::EvalGru(r) => match &r.task {
                GruEvalTask::CorrPairSpill { .. } => {
                    // No smaller tile remains. Reserve the actual calendar rows.
                    let (sec, days) = data.market_window_shape(r.eval.start, r.eval.end)?;
                    return estimate_eval_gru_private_bytes(
                        r,
                        days.max(1) as u64,
                        sec as u64,
                        self.pool.num_threads(),
                    );
                }
                GruEvalTask::Screen { history, .. }
                    if history
                        .iter()
                        .all(|(_, item)| matches!(item, GruReference::Cached(_))) =>
                {
                    (self.engine.security_count_hint(), None, 0)
                }
                _ => self.market_hint(data)?,
            },
            ComputeRequest::FinalizeCombine(_) => self.market_hint(data)?,
            ComputeRequest::FinalizeGru(r)
                if r.diagnose_cne5 || r.gru_config.scope_universe.is_some() =>
            {
                self.market_hint(data)?
            }
            ComputeRequest::EvalFactorCne5(_)
            | ComputeRequest::ScreenCne5(_)
            | ComputeRequest::RunCombine(_)
            | ComputeRequest::RunCombineShard(_)
            | ComputeRequest::EvalCombine(_)
            | ComputeRequest::EvalGpBatch(_)
            | ComputeRequest::RunGruTrain(_)
            | ComputeRequest::RunGruShard(_) => self.market_hint(data)?,
            _ => (0, None, 0),
        };
        let trading_days =
            |start: qsuite_core::TradeDate, end: Option<qsuite_core::TradeDate>| -> u64 {
                let end = end.or(latest).or_else(|| {
                    self.engine
                        .store()
                        .read_manifest()
                        .ok()
                        .and_then(|m| m.latest_trade_date().ok())
                });
                estimate_trading_days(start, end, latest)
            };
        let sec = securities as u64;
        // Only a final study result uses this memory. Shards, continuation
        // training, mining and snapshots without a CNE5 pair have no surcharge.
        let auto_cne5 = match request {
            ComputeRequest::RunCombine(r) => r.fold_index_offset == 0,
            ComputeRequest::FinalizeCombine(_) => true,
            ComputeRequest::EvalCombine(r) => r.diagnose_cne5,
            ComputeRequest::RunGruTrain(r) => r.diagnose_cne5,
            ComputeRequest::FinalizeGru(r) => r.diagnose_cne5,
            _ => false,
        };
        // Exposure decoding retains one year of Rust rows and a Parquet batch.
        let exposure_bytes = cne5_rows
            .saturating_mul(std::mem::size_of::<qsuite_core::cne5::Cne5ExposureRow>() as u64)
            .saturating_add(64 << 20);
        let base = match request {
            ComputeRequest::ScreenCne5(r) => r.private_memory_bytes(
                trading_days(r.eval.start, r.eval.end),
                sec,
                exposure_bytes,
                r.items.len(),
            ),
            ComputeRequest::EvalFactorCne5(r) => {
                let days = trading_days(r.eval.start, r.eval.end);
                estimate_source_recompute_bytes(&r.source, days, sec)?
                    .saturating_add(r.blobs.len() as u64)
                    .saturating_add(exposure_bytes.max(264 * 1024 * 1024))
            }
            ComputeRequest::CurateScreen(r) => r.private_memory_bytes()?,
            ComputeRequest::EvalGru(r) => {
                let days = trading_days(r.eval.start, r.eval.end);
                estimate_eval_gru_private_bytes(r, days, sec, self.pool.num_threads())?
            }
            ComputeRequest::RunCryptoBacktest(r) => r.blobs.len() as u64,
            ComputeRequest::PrepareCombine(_) => 0,
            ComputeRequest::FinalizeCombine(r) => (r.blobs.len() as u64)
                .saturating_mul(4)
                .saturating_add(r.scope_pool_bytes(latest, sec)),
            ComputeRequest::RunCombine(r) => {
                let days = trading_days(r.segment_start, r.segment_end);
                r.estimate_resources(days, securities, safe_limit_bytes)
                    .private_bytes
            }
            ComputeRequest::RunCombineShard(r) => {
                r.estimate_resources(securities, safe_limit_bytes)
                    .private_bytes
            }
            ComputeRequest::EvalCombine(r) => {
                let days = trading_days(r.segment_start, r.segment_end);
                r.estimate_private_bytes(days, sec)
            }
            ComputeRequest::EvalGpBatch(r) => {
                let days =
                    trading_days(r.eval.start, r.eval.end).saturating_add(r.warmup_days as u64);
                estimate_eval_gp_batch_private_bytes(r, days, sec, self.pool.num_threads())
            }
            ComputeRequest::PrepareGru(_) => 0,
            ComputeRequest::FinalizeGru(r) => (r.blobs.len() as u64)
                .saturating_mul(4)
                .saturating_add(r.scope_pool_bytes(latest, sec)),
            ComputeRequest::RunGruTrain(r) => {
                let days = trading_days(r.eval.start, r.eval.end)
                    .saturating_add(r.gru_config.required_history_days() as u64);
                let builtin = match r.gru_config.feature_set {
                    qsuite_factor_types::gru::BuiltinFeatureSet::None => 0u64,
                    qsuite_factor_types::gru::BuiltinFeatureSet::OhlcvBasic => 8,
                    qsuite_factor_types::gru::BuiltinFeatureSet::PriceVolumeStd => 16,
                };
                let features = builtin.saturating_add(r.extra_factors.len() as u64).max(1);
                let gru_cap = adaptive_gru_memory_limit_bytes(safe_limit_bytes) as u64;
                let fold_bytes =
                    estimate_gru_fold_bytes(&r.gru_config, sec as usize, features as usize) as u64;
                let grid = days
                    .saturating_mul(sec)
                    .saturating_mul(features)
                    .saturating_mul(4)
                    .min(gru_cap);
                let cache_budget = fold_bytes.min(gru_cap);
                grid.saturating_add(cache_budget)
                    .saturating_add(feature_workspace_bytes(
                        r.gru_config.feature_neutralize.as_ref(),
                        days.saturating_add(r.gru_config.seq_len.saturating_sub(1) as u64),
                        sec,
                        features,
                    ))
                    .saturating_add(sample_bytes(
                        r.gru_config.sample_filter.is_some()
                            || r.gru_config.scope_universe.is_some(),
                        days,
                        sec,
                    ))
            }
            ComputeRequest::RunGruShard(r) => {
                let days = trading_days(r.eval.start, r.eval.end)
                    .saturating_add(r.gru_config.required_history_days() as u64);
                let builtin = match r.gru_config.feature_set {
                    qsuite_factor_types::gru::BuiltinFeatureSet::None => 0u64,
                    qsuite_factor_types::gru::BuiltinFeatureSet::OhlcvBasic => 8,
                    qsuite_factor_types::gru::BuiltinFeatureSet::PriceVolumeStd => 16,
                };
                let features = builtin.saturating_add(r.extra_factors.len() as u64).max(1);
                let gru_cap = adaptive_gru_memory_limit_bytes(safe_limit_bytes) as u64;
                let fold_bytes =
                    estimate_gru_fold_bytes(&r.gru_config, sec as usize, features as usize) as u64;
                let grid = days
                    .saturating_mul(sec)
                    .saturating_mul(features)
                    .saturating_mul(4)
                    .min(gru_cap);
                let cache_budget = fold_bytes.min(gru_cap);
                grid.saturating_add(cache_budget)
                    .saturating_add(feature_workspace_bytes(
                        r.gru_config.feature_neutralize.as_ref(),
                        days.saturating_add(r.gru_config.seq_len.saturating_sub(1) as u64),
                        sec,
                        features,
                    ))
                    .saturating_add(sample_bytes(
                        r.gru_config.sample_filter.is_some()
                            || r.gru_config.scope_universe.is_some(),
                        days,
                        sec,
                    ))
            }
            ComputeRequest::RunBacktest(r) => {
                // Both shared compact MarketSnapshotBase and shared DailyFactorTable are
                // reserved on-demand only by the single-flight Leader on cache miss; entry
                // reserves only per-task private scratch (ledger, order book, cursor, plugin).
                const PER_TASK_SCRATCH: u64 = 64 * 1024 * 1024;
                (r.blobs.len() as u64).saturating_add(PER_TASK_SCRATCH)
            }
            ComputeRequest::ExportFactorScores(r) => {
                const PER_TASK_SCRATCH: u64 = 64 * 1024 * 1024;
                (r.blobs.len() as u64).saturating_add(PER_TASK_SCRATCH)
            }
            ComputeRequest::ComputeMarketStats(_) => 64 * 1024 * 1024,
            ComputeRequest::PortfolioCne5(req) => req.memory_bytes(),
            _ => 0,
        };
        Ok(if auto_cne5 && cne5_rows != 0 {
            base.saturating_add(exposure_bytes)
        } else {
            base
        })
    }

    fn admitted_session(&self, admission: Arc<ChunkAdmission>) -> DataEngine {
        self.engine.new_session().with_admission(admission).into()
    }

    pub fn execute_chunk(
        &self,
        request: ComputeRequest,
        context: ChunkContext,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
        stats: &mut ChunkExecStats,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_chunk_observed(request, context, on_progress, stats, None)
    }
    pub fn execute_chunk_observed(
        &self,
        request: ComputeRequest,
        context: ChunkContext,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
        stats: &mut ChunkExecStats,
        probe: Option<&mut crate::observe::Probe>,
    ) -> Result<ComputeResponse, ProtoError> {
        let ChunkContext {
            req_id,
            guard,
            stop,
            drain,
            manifest,
        } = context;
        let admission = guard.enter(req_id, stop.clone(), drain, manifest);
        let _peak = ReservationPeak {
            admission: &admission,
            bytes: &mut stats.peak_reserved_bytes,
        };
        let _combine_slot = if matches!(
            request,
            ComputeRequest::RunCombine(_) | ComputeRequest::RunCombineShard(_)
        ) {
            Some(
                guard
                    .try_acquire_combine_slot()
                    .ok_or_else(|| ProtoError::ResourceBusy("combine training slot busy".into()))?,
            )
        } else {
            None
        };
        let data = self.admitted_session(admission.clone());
        if !matches!(request, ComputeRequest::FinalizeRound(_)) {
            check_stop(&stop)?;
        }
        let bytes = self
            .estimate_private_bytes_for_limit(&request, guard.safe_limit_bytes(), &data)
            .map_err(|e| admission.failure.lock().unwrap().take().unwrap_or(e))?;
        let held = admission.reserve_entry(bytes);
        stats.memory_wait_ms = admission.wait.lock().unwrap().as_millis() as u64;
        let _private = held?;
        let initial_wait = *admission.wait.lock().unwrap();
        let started = Instant::now();
        ComputePool::take_batch_meter();
        take_external_meter();
        let input_units = request.estimated_units();
        let result = self.run_session(
            request,
            &stop,
            on_progress,
            data,
            Some(admission.clone()),
            probe,
        );
        let pool = ComputePool::take_batch_meter();
        let ext = take_external_meter();
        let wait = *admission.wait.lock().unwrap();
        let run_wait = wait.saturating_sub(initial_wait);
        let fetch = admission.prepare.lock().unwrap().saturating_sub(run_wait);
        stats.data_fetch_ms += fetch.as_millis() as u64;
        stats.memory_wait_ms = wait.as_millis() as u64;
        stats.queue_wait_ms += (pool.queue + ext.queue).as_millis() as u64;
        stats.compute_core_secs =
            compute_chunk_core_secs(started.elapsed(), pool, ext, fetch, run_wait);
        stats.is_cpu_time_exact = false;
        if let Some(error) = admission.failure.lock().unwrap().take() {
            return Err(error);
        }
        if let Ok(out) = &result {
            stats.completed_units = out.completed_units(input_units);
        }
        result
    }
    pub(crate) fn cache_pressure(&self, admission: Option<&ChunkAdmission>) -> bool {
        admission.map_or_else(
            || self.local_guard.memory_pressure(),
            ChunkAdmission::memory_pressure,
        )
    }
    #[cfg(feature = "backtest")]
    pub(crate) fn backtest_budget(&self, admission: Option<&ChunkAdmission>) -> usize {
        self.shared_cache_budget_bytes / if self.cache_pressure(admission) { 2 } else { 1 }
    }
    pub(crate) fn release_after_session(
        &self,
        admission: Option<&ChunkAdmission>,
        release: bool,
        mut evict: impl FnMut(bool),
    ) {
        let pressure = self.cache_pressure(admission);
        if release || pressure {
            evict(pressure);
        }
    }
    fn run_session(
        &self,
        request: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
        mut data: DataEngine,
        admission: Option<Arc<ChunkAdmission>>,
        probe: Option<&mut crate::observe::Probe>,
    ) -> Result<ComputeResponse, ProtoError> {
        let scratch = admission
            .as_ref()
            .map(|a| a.guard().scratch_admission() as Arc<dyn qsuite_combine::ScratchAdmission>);
        let combine_memory_limit_bytes = admission
            .as_ref()
            .map(|a| adaptive_combine_memory_limit_bytes(a.guard().safe_limit_bytes()));
        let gru_memory_limit_bytes = admission
            .as_ref()
            .map(|a| adaptive_gru_memory_limit_bytes(a.guard().safe_limit_bytes()));
        let crypto_manifest = request
            .is_crypto()
            .then(|| admission.as_ref().and_then(|a| a.manifest.as_deref()))
            .flatten();
        let mut session = KernelSession {
            lgbm_library_path: self.lgbm_library_path.as_deref(),
            crypto_store: self.crypto_store.as_ref(),
            crypto_manifest,
            data: &mut data,
            pool: &self.pool,
            broker: Some(&self.broker),
            panel_cache: &self.panel_cache,
            stash: &self.stash,
            curation: &self.curation,
            scratch,
            combine_memory_limit_bytes,
            gru_memory_limit_bytes,
        };
        let release = should_release_idle_data(&request);
        let is_curate_inspect = matches!(request, ComputeRequest::CurateInspect(_));
        let stash_before = self.stash.used_bytes();
        let result = match request {
            #[cfg(feature = "backtest")]
            ComputeRequest::RunBacktest(req) => {
                let (sec_hint, ..) = self.market_hint(session.data)?;
                session.run_backtest(
                    *req,
                    stop,
                    self.lgbm_library_path.as_deref(),
                    &self.market_cache,
                    &self.signal_cache,
                    &self.plugin_cache,
                    admission.clone(),
                    sec_hint,
                    on_progress,
                    || self.enforce_shared_cache_budget(self.backtest_budget(admission.as_deref())),
                )
            }
            #[cfg(feature = "backtest")]
            ComputeRequest::ExportFactorScores(req) => {
                let (sec_hint, ..) = self.market_hint(session.data)?;
                session.export_factor_scores(
                    *req,
                    stop,
                    self.lgbm_library_path.as_deref(),
                    &self.signal_cache,
                    admission.clone(),
                    sec_hint,
                    || self.enforce_shared_cache_budget(self.backtest_budget(admission.as_deref())),
                )
            }
            #[cfg(feature = "backtest")]
            ComputeRequest::ComputeMarketStats(req) => session.compute_market_stats(*req, stop),
            #[cfg(feature = "backtest")]
            ComputeRequest::PortfolioCne5(req) => session.portfolio_cne5(*req, stop),
            #[cfg(feature = "backtest")]
            ComputeRequest::RunCryptoBacktest(req) => session.run_crypto_backtest(*req, stop),
            other => session.execute_observed(other, stop, on_progress, probe),
        };
        if release || is_curate_inspect {
            self.release_after_session(admission.as_deref(), release, |pressure| {
                data.release_idle_data(pressure);
            });
        }
        if self.shared_cache_budget_bytes > 0 && self.stash.used_bytes() > stash_before {
            let divisor = if self.cache_pressure(admission.as_deref()) {
                2
            } else {
                1
            };
            let target = self.shared_cache_budget_bytes / divisor;
            if self.total_resident_cache_bytes() > target {
                self.enforce_shared_cache_budget(target);
            }
        }
        result
    }
    pub fn telemetry(&self) -> WorkerTelemetry {
        let field = self.engine.field_cache_stats();
        let (dedup_bytes, dedup_reclaimable, dedup_entries, _) = self.panel_cache.stats();
        let (curation_bytes, curation_reclaimable, curation_entries, _) = self.curation.stats();
        let (stash_bytes, stash_reclaimable, stash_entries, _) = self.stash.stats();
        #[cfg(feature = "backtest")]
        let (market_bytes, market_reclaimable, market_entries, _) = self.market_cache.stats();
        #[cfg(not(feature = "backtest"))]
        let (market_bytes, market_reclaimable, market_entries) = (0usize, 0usize, 0usize);
        #[cfg(feature = "backtest")]
        let (signal_bytes, signal_reclaimable, signal_entries, _) = self.signal_cache.stats();
        #[cfg(not(feature = "backtest"))]
        let (signal_bytes, signal_reclaimable, signal_entries) = (0usize, 0usize, 0usize);

        let total_cache_bytes = (field.used_bytes as u64)
            .saturating_add(dedup_bytes as u64)
            .saturating_add(curation_bytes as u64)
            .saturating_add(stash_bytes as u64)
            .saturating_add(market_bytes as u64)
            .saturating_add(signal_bytes as u64);
        let reclaimable_cache_bytes = (field.reclaimable_bytes as u64)
            .saturating_add(dedup_reclaimable as u64)
            .saturating_add(curation_reclaimable as u64)
            .saturating_add(stash_reclaimable as u64)
            .saturating_add(market_reclaimable as u64)
            .saturating_add(signal_reclaimable as u64);

        #[cfg_attr(not(feature = "backtest"), allow(unused_mut))]
        let mut stats = WorkerTelemetry {
            field_cache_used_mb: field.used_bytes as u64 / 1048576,
            field_cache_blocks: field.entries,
            dedup_cache_used_mb: (dedup_bytes.saturating_add(curation_bytes)) as u64 / 1048576,
            dedup_cache_entries: dedup_entries.saturating_add(curation_entries),
            reclaimable_cache_mb: reclaimable_cache_bytes / 1048576,
            cache_telemetry_v2: true,
            field_cache_bytes: field.used_bytes as u64,
            dedup_cache_bytes: dedup_bytes as u64,
            curation_cache_bytes: curation_bytes as u64,
            curation_cache_entries: curation_entries,
            ephemeral_stash_bytes: stash_bytes as u64,
            ephemeral_stash_entries: stash_entries,
            market_cache_bytes: market_bytes as u64,
            market_cache_entries: market_entries,
            signal_cache_bytes: signal_bytes as u64,
            signal_cache_entries: signal_entries,
            total_cache_bytes,
            reclaimable_cache_bytes,
            ..Default::default()
        };
        #[cfg(feature = "backtest")]
        {
            let pm = self.plugin_cache.metrics();
            stats.cached_plugins = self.plugin_cache.warm_plugin_hashes();
            stats.plugin_cache_hits = pm.hits;
            stats.plugin_cache_loads = pm.loads;
            stats.plugin_cache_evictions = pm.evictions;
            stats.plugin_cache_failures = pm.load_failures;
            stats.plugin_cache_handles = pm.cached_handles;
            stats.plugin_cache_mapped_libraries = pm.mapped_libraries;
        }
        stats
    }
}

fn should_release_idle_data(request: &ComputeRequest) -> bool {
    matches!(
        request,
        ComputeRequest::FinalizeRound(_)
            | ComputeRequest::RunCombine(_)
            | ComputeRequest::RunCombineShard(_)
            | ComputeRequest::FinalizeCombine(_)
            | ComputeRequest::EvalCombine(_)
            | ComputeRequest::EvalFactorCne5(_)
            | ComputeRequest::EvalSingleFactor(_)
            | ComputeRequest::RunGruTrain(_)
            | ComputeRequest::RunGruShard(_)
            | ComputeRequest::FinalizeGru(_)
            | ComputeRequest::EvalGru(_)
            | ComputeRequest::RunBacktest(_)
            | ComputeRequest::ExportFactorScores(_)
            | ComputeRequest::ComputeMarketStats(_)
            | ComputeRequest::PortfolioCne5(_)
            | ComputeRequest::RunCryptoBacktest(_)
    )
}

fn compute_chunk_core_secs(
    elapsed: Duration,
    pool: qsuite_eval::BatchMeter,
    ext: ExternalMeter,
    fetch: Duration,
    run_wait: Duration,
) -> f64 {
    let gross = elapsed.saturating_sub(pool.wall + ext.wall) + pool.busy + ext.busy;
    gross.saturating_sub(fetch + run_wait).as_secs_f64()
}

pub fn telemetry(data: &DataEngine, cache: &DedupPanelCache) -> WorkerTelemetry {
    WorkerTelemetry {
        field_cache_used_mb: data.field_cache_used_bytes() as u64 / 1048576,
        field_cache_blocks: data.field_cache_len(),
        dedup_cache_used_mb: cache.used_bytes() as u64 / 1048576,
        dedup_cache_entries: cache.len(),
        ..Default::default()
    }
}
pub struct KernelSession<'a> {
    pub lgbm_library_path: Option<&'a Path>,
    pub crypto_store: Option<&'a qsuite_store::CryptoDataStore>,
    pub crypto_manifest: Option<&'a str>,
    pub data: &'a mut DataEngine,
    pub pool: &'a ComputePool,
    pub broker: Option<&'a Arc<ExecutionBroker>>,
    pub panel_cache: &'a DedupPanelCache,
    pub stash: &'a EphemeralPanelStash,
    pub curation: &'a CurationRepCache,
    pub scratch: Option<Arc<dyn qsuite_combine::ScratchAdmission>>,
    pub combine_memory_limit_bytes: Option<usize>,
    pub gru_memory_limit_bytes: Option<usize>,
}
fn check_stop(stop: &AtomicBool) -> Result<(), ProtoError> {
    if stop.load(Ordering::Relaxed) {
        Err(ProtoError::Cancelled)
    } else {
        Ok(())
    }
}
fn meta(view: &DataView, eval: &EvalConfig, fp: &FingerprintConfig) -> ContextMeta {
    let ctx = EvalContext(view);
    ContextMeta {
        warmup_days: view.max_warmup_days,
        panel_scope: ctx.panel_cache_scope(eval),
        fp_config_hash: ctx.fingerprint_config_hash(eval, fp),
        expected_dims: ctx.fingerprint_dimensions(fp),
    }
}
fn elapsed_ms(start: Instant) -> u64 {
    start.elapsed().as_millis() as u64
}
fn prepare_batch<'b>(
    engine: &mut DataEngine,
    warmup: usize,
    config: &EvalConfig,
    specs: impl IntoIterator<Item = &'b FactorSpec>,
    perf: &mut DataEnginePerf,
    phase: PreparePhase,
) -> Result<Arc<DataView>, ProtoError> {
    let fields = batch_fields(config, specs)?;
    prepare_fields(engine, warmup, config, fields, perf, phase)
}

fn batch_fields<'b>(
    config: &EvalConfig,
    specs: impl IntoIterator<Item = &'b FactorSpec>,
) -> Result<FieldSet, ProtoError> {
    let mut fields = FieldSet::new();
    for spec in specs {
        fields = fields.union(&FieldSet::from_factor(
            &spec.with_param_overrides(&config.param_overrides)?,
        )?);
    }
    Ok(fields)
}

fn prepare_fields(
    engine: &mut DataEngine,
    warmup: usize,
    config: &EvalConfig,
    fields: FieldSet,
    perf: &mut DataEnginePerf,
    phase: PreparePhase,
) -> Result<Arc<DataView>, ProtoError> {
    let request = config.data_request(warmup, fields)?;
    let ctx = if matches!(phase, PreparePhase::Dedup) {
        engine.prepare_projection_shared(&request)?
    } else {
        engine.prepare_shared(&request)?
    };
    perf.record(phase, ctx.last_prepare_stats());
    Ok(ctx)
}

struct PendingCandidate {
    spec: FactorSpec,
    checked: CheckedFactor,
    expr_toml: String,
    unflipped_toml: Option<String>,
    raw_rank_ic_mean: Option<f64>,
    probe_screened_out: bool,
}
struct QualityEvaluation {
    report: FactorEvalReport,
    verdict: QualityVerdict,
    health: qsuite_eval::SignalHealthSummary,
    universe_avg: f64,
    panel_and_fp: Option<(DedupRankPanel, FactorFingerprint)>,
}

pub(super) fn eval_pool_with_progress<T: Send + 'static, U: Send + 'static>(
    pool: &ComputePool,
    jobs: Vec<T>,
    stop: &AtomicBool,
    mut on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    evaluate: impl Fn(T, &AtomicBool) -> U + Send + Sync + 'static,
) -> (Vec<U>, qsuite_eval::BatchPoolStats) {
    let has_progress = on_progress.is_some();
    let mut adapter = |done: usize, total: usize| {
        if total > 0
            && let Some(cb) = on_progress.as_deref_mut()
        {
            #[allow(clippy::float_arithmetic, reason = "progress fraction ratio")]
            let fraction = (done as f64 / total as f64).clamp(0.0, 1.0);
            cb(KernelProgress {
                stage: None,
                done,
                total,
                line: String::new(),
                fraction: Some(fraction),
            });
        }
    };
    let progress_cb: Option<&mut dyn FnMut(usize, usize)> = if has_progress {
        Some(&mut adapter)
    } else {
        None
    };
    pool.evaluate_cancellable_with_progress(jobs, stop, progress_cb, evaluate)
}

impl KernelSession<'_> {
    pub(super) fn lease_external(
        &self,
        desired: usize,
        stop: &AtomicBool,
    ) -> Result<Option<ExternalThreadLease>, ProtoError> {
        self.broker
            .map(|broker| broker.lease_external(desired, stop))
            .transpose()
    }
    pub fn with_local_cache<T>(
        data: &mut DataEngine,
        pool: &ComputePool,
        run: impl FnOnce(&mut KernelSession<'_>) -> T,
    ) -> T {
        Self::with_local_cache_and_lgbm(data, pool, None, run)
    }
    pub fn with_local_cache_and_lgbm<T>(
        data: &mut DataEngine,
        pool: &ComputePool,
        lgbm_library_path: Option<&Path>,
        run: impl FnOnce(&mut KernelSession<'_>) -> T,
    ) -> T {
        const LIMIT: usize = 64 * 1024 * 1024;
        run(&mut KernelSession {
            lgbm_library_path,
            crypto_store: None,
            crypto_manifest: None,
            data,
            pool,
            broker: None,
            panel_cache: &DedupPanelCache::new(LIMIT),
            stash: &EphemeralPanelStash::new(LIMIT, Duration::from_secs(180)),
            curation: &CurationRepCache::default(),
            scratch: None,
            combine_memory_limit_bytes: None,
            gru_memory_limit_bytes: None,
        })
    }

    pub fn execute(
        &mut self,
        request: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_with_progress(request, stop, None)
    }
    pub fn execute_with_progress(
        &mut self,
        request: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_observed(request, stop, on_progress, None)
    }
    fn execute_observed(
        &mut self,
        request: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
        probe: Option<&mut crate::observe::Probe>,
    ) -> Result<ComputeResponse, ProtoError> {
        use ComputeResponse::*;
        if !matches!(request, ComputeRequest::FinalizeRound(_)) {
            check_stop(stop)?
        }
        Ok(match request {
            ComputeRequest::PrepareGru(req) => GruPrepared(self.prepare_gru(req, stop)?),
            ComputeRequest::RunGruTrain(req) => RunGruTrain(Box::new(self.run_gru_train(
                req,
                stop,
                on_progress,
                probe,
            )?)),
            ComputeRequest::RunGruShard(req) => GruShardCompleted(Box::new(self.run_gru_shard(
                req,
                stop,
                on_progress,
                probe,
            )?)),
            ComputeRequest::FinalizeGru(req) => {
                RunGruTrain(Box::new(self.finalize_gru(req, stop)?))
            }
            ComputeRequest::EvalGru(req) => EvalGru(Box::new(self.eval_gru(req, stop)?)),
            ComputeRequest::PrepareCombine(req) => {
                CombinePrepared(self.prepare_combine(req, stop)?)
            }
            ComputeRequest::RunCombine(req) => {
                CombineCompleted(Box::new(self.run_combine(req, stop, on_progress)?))
            }
            ComputeRequest::RunCombineShard(req) => {
                CombineShardCompleted(Box::new(self.run_combine_shard(req, stop, on_progress)?))
            }
            ComputeRequest::FinalizeCombine(req) => {
                CombineCompleted(Box::new(self.finalize_combine(req, stop)?))
            }
            ComputeRequest::EvalFactorCne5(req) => {
                FactorCne5(Box::new(self.eval_factor_cne5(*req, stop)?))
            }
            ComputeRequest::EvalSingleFactor(req) => {
                let _lease = self.lease_external(1, stop)?;
                let spec = FactorSpec::parse_toml(&req.spec_toml)?;
                let mut config = req.eval_config;
                config.param_overrides = req.params.into_iter().collect();
                let (mut report, _) =
                    qsuite_eval::evaluate_factor_report_with_timing(self.data, &spec, &config)?;
                check_stop(stop)?;
                if !req.include_series {
                    report.daily = Vec::new();
                    report.ic_series = Vec::new();
                }
                SingleFactorEvaluated(Box::new(EvalSingleFactorOutput { report }))
            }
            ComputeRequest::EvalCombine(req) => {
                CombineEvaluated(Box::new(self.eval_combine(req, stop)?))
            }
            ComputeRequest::RunBacktest(_) | ComputeRequest::RunCryptoBacktest(_) => {
                return Err(ProtoError::Invalid("backtest requires qworker"));
            }
            ComputeRequest::ExportFactorScores(_) => {
                return Err(ProtoError::Invalid("factor score export requires qworker"));
            }
            ComputeRequest::PortfolioCne5(_) => {
                return Err(ProtoError::Invalid(
                    "portfolio attribution requires qworker",
                ));
            }
            ComputeRequest::ComputeMarketStats(_) => {
                return Err(ProtoError::Invalid("market-stats export requires qworker"));
            }
            ComputeRequest::CompileStrategy(_) => {
                return Err(ProtoError::CapabilityUnavailable(
                    "strategy compilation requires an authorized build qworker".into(),
                ));
            }
            ComputeRequest::EvalCryptoFactor(req) => {
                CryptoFactorEvaluated(Box::new(self.eval_crypto_factor(*req, stop)?))
            }
            ComputeRequest::RunCryptoCombine(req) => {
                CryptoCombineCompleted(Box::new(self.run_crypto_combine(*req, stop)?))
            }
            ComputeRequest::RunCryptoGru(req) => {
                CryptoGruCompleted(Box::new(self.run_crypto_gru(*req, stop)?))
            }
            ComputeRequest::PrepareCuration(req) => CurationPrepared(self.prepare_curation(req)?),
            ComputeRequest::CurateInspect(req) => {
                CurationInspected(self.curate_inspect(req, stop, on_progress)?)
            }
            ComputeRequest::CurateScreen(req) => CurationScreened(self.curate_screen(req, stop)?),
            ComputeRequest::PrepareSeedEval(req) => SeedEvalPrepared(self.prepare_seed_eval(req)?),
            ComputeRequest::EvalSeeds(req) => {
                SeedsEvaluated(self.eval_seeds(req, stop, on_progress)?)
            }
            ComputeRequest::ScreenTop5(req) => Top5Screened(self.screen_top5(
                req,
                stop,
                on_progress,
                probe.and_then(|p| p.rank.clone()),
            )?),
            ComputeRequest::ScreenCne5(req) => Cne5Screened(self.screen_cne5(req, stop)?),
            ComputeRequest::ComputeFingerprints(req) => {
                FingerprintsComputed(self.fingerprints(req, false, stop, on_progress)?)
            }
            ComputeRequest::RefreshFingerprints(req) => {
                FingerprintsRefreshed(self.fingerprints(req, true, stop, on_progress)?)
            }
            ComputeRequest::EvalCandidates(req) => {
                CandidatesEvaluated(self.eval_candidates(req, stop, on_progress)?)
            }
            ComputeRequest::EvalGpBatch(req) => {
                GpBatchEvaluated(self.eval_gp_batch(req, stop, on_progress)?)
            }
            ComputeRequest::ExactDedup(req) => DedupCompleted(self.exact(req, stop)?),
            ComputeRequest::FinalizeRound(req) => {
                self.stash.lock().expire();
                for id in req.invalidated_factor_ids {
                    self.panel_cache.invalidate_factor(id);
                }
                for (hash, id) in req.accepted_promotions {
                    if let Some((panel, source)) =
                        self.stash
                            .lock()
                            .get(&(req.panel_scope.clone(), req.warmup_days, hash))
                    {
                        self.panel_cache.insert(&req.panel_scope, id, panel, source);
                    }
                }
                for hash in req.clear_stash_hashes {
                    self.stash
                        .lock()
                        .remove(&(req.panel_scope.clone(), req.warmup_days, hash));
                }
                RoundFinalized
            }
        })
    }
    fn fingerprints(
        &mut self,
        req: ComputeFingerprintsBatch,
        refresh: bool,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeFingerprintsOutput, ProtoError> {
        let ComputeFingerprintsBatch {
            eval,
            fp,
            warmup_days,
            items,
        } = req;
        let jobs = items
            .into_iter()
            .map(|(id, t)| Ok((id, FactorSpec::parse_toml(&t)?, t)))
            .collect::<Result<Vec<_>, ProtoError>>()?;
        let mut perf = DataEnginePerf::default();
        let view = prepare_batch(
            self.data,
            warmup_days,
            &eval,
            jobs.iter().map(|(_, s, _)| s),
            &mut perf,
            PreparePhase::Sync,
        )?;
        let meta = meta(&view, &eval, &fp);
        let (results, _) = eval_pool_with_progress(
            self.pool,
            jobs,
            stop,
            on_progress,
            move |(id, s, raw_toml), stop| -> Result<_, ProtoError> {
                check_stop(stop)?;
                let ctx = EvalContext(&view);
                if refresh {
                    let checked = check_factor(&s)?;
                    let signal =
                        qsuite_factor::evaluate_on_panel(&checked, ctx.panel_view(), ctx.mask())?
                            .values;
                    check_stop(stop)?;
                    let (panel, fingerprint) =
                        ctx.dedup_panel_and_fingerprint(&signal, checked.warmup_days, &eval, &fp)?;
                    check_stop(stop)?;
                    let source = RecomputedPanelSource::new(view.manifest_id(), &view, &raw_toml);
                    Ok((id, fingerprint, Some((checked.expr_hash, panel, source))))
                } else {
                    let fingerprint = ctx.extract_fingerprint(&s, &eval, &fp)?;
                    check_stop(stop)?;
                    Ok((id, fingerprint, None))
                }
            },
        );
        check_stop(stop)?;
        let mut blobs = Vec::new();
        let mut fingerprints = Vec::new();
        let mut stashed = Vec::new();
        for result in results {
            check_stop(stop)?;
            let (id, fp, panel) = result?;
            if let Some((hash, p, source)) = panel {
                stashed.push(((meta.panel_scope.clone(), warmup_days, hash), p, source));
            }
            fingerprints.push((id, WireFingerprint::attach(fp, &mut blobs)?));
        }
        check_stop(stop)?;
        if !stashed.is_empty() {
            let mut stash = self.stash.lock();
            for (key, p, source) in stashed {
                stash.put(key, p, Some(source));
            }
        }
        Ok(ComputeFingerprintsOutput {
            meta,
            perf,
            fingerprints,
            blobs,
        })
    }
    #[allow(clippy::too_many_arguments)]
    fn evaluate_candidate(
        pending: &mut PendingCandidate,
        batch: &EvalBatch,
        fp: &FingerprintConfig,
        quality_gate: &QualityGateConfig,
        universe_avg: f64,
        timing: &mut CandidateTiming,
        probe: bool,
        stop: &AtomicBool,
    ) -> Result<Option<QualityEvaluation>, ProtoError> {
        check_stop(stop)?;
        let ctx = batch.context();
        let eval = batch.config();
        let passes = |ic: &qsuite_eval::IcSummary, pool| {
            gate::passes_signal_gate(ic, pool, universe_avg, quality_gate)
        };
        let (mut report, mut signal) = if probe {
            let run = batch.evaluate_screened(&pending.spec, None, |ic, pool| {
                !gate::should_flip_mean(ic.mean, quality_gate) && passes(ic, pool)
            })?;
            timing.initial = run.timing;
            timing.probe_screen_us = run.screen_us;
            pending.raw_rank_ic_mean = run.rank_ic.mean;
            (run.report, run.signal)
        } else {
            let (report, signal, initial) = batch.evaluate_with_signal_and_timing(&pending.spec)?;
            timing.initial = initial;
            pending.raw_rank_ic_mean = report.rank_ic.mean;
            (Some(report), signal)
        };
        check_stop(stop)?;
        if gate::should_flip_mean(pending.raw_rank_ic_mean, quality_gate) {
            let flipped_toml = negate_factor_toml(&pending.expr_toml)?;
            pending.unflipped_toml = Some(std::mem::replace(&mut pending.expr_toml, flipped_toml));
            pending.spec = FactorSpec::parse_toml(&pending.expr_toml)?;
            pending.checked = check_factor(&pending.spec)?;
            for value in &mut signal {
                *value = f64::from_bits(value.to_bits() ^ (-0.0_f64).to_bits());
            }
            if probe {
                let flipped = batch.evaluate_screened(&pending.spec, Some(signal), passes)?;
                timing.flipped = Some(flipped.timing);
                timing.probe_screen_us += flipped.screen_us;
                signal = flipped.signal;
                report = flipped.report;
            } else {
                let (flipped, run) =
                    batch.evaluate_signal_for_spec_with_timing(&pending.spec, &signal)?;
                report = Some(flipped);
                timing.flipped = Some(run);
            }
            check_stop(stop)?;
        }
        let Some(report) = report else {
            pending.probe_screened_out = true;
            timing.probe_screened_out = true;
            return Ok(None);
        };
        timing.probe_simulated = probe;
        let verdict = evaluate_quality_gate(&report, universe_avg, quality_gate);
        let panel_and_fp = if verdict.passed {
            check_stop(stop)?;
            let start = Instant::now();
            let (ranked, fingerprint) =
                ctx.dedup_panel_and_fingerprint(&signal, report.config.warmup_days, eval, fp)?;
            timing.panel_extract = start.elapsed();
            Some((ranked, fingerprint))
        } else {
            None
        };
        check_stop(stop)?;
        let health = ctx.inspect_signal_health(
            &signal,
            report.config.warmup_days,
            eval,
            Some(&report.rank_ic),
        )?;
        Ok(Some(QualityEvaluation {
            report,
            verdict,
            panel_and_fp,
            universe_avg,
            health,
        }))
    }

    fn eval_gp_batch(
        &mut self,
        req: EvalGpBatchRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<EvalGpBatchOutput, ProtoError> {
        let EvalGpBatchRequest {
            eval,
            fp,
            warmup_days,
            extra_fields,
            subperiod_count,
            min_coverage_ratio,
            max_tie_ratio,
            min_ic_periods,
            min_rank_autocorr,
            style_gate,
            auto_flip_sign,
            items,
        } = req;
        if !style_gate.is_empty() {
            style_gate
                .validate_for_market(qsuite_core::MarketDomain::CnA, &eval.universe.to_string())
                .map_err(ProtoError::Config)?;
        }
        let jobs = items
            .into_iter()
            .map(|item| {
                let spec = FactorSpec::parse_toml(&item.expr_toml)?;
                let checked = check_factor(&spec)?;
                Ok((item.key_id, spec, checked))
            })
            .collect::<Result<Vec<_>, ProtoError>>()?;
        let mut fields = batch_fields(&eval, jobs.iter().map(|(_, s, _)| s))?;
        for name in extra_fields {
            fields.insert(
                BuiltinField::from_ident(&name)
                    .ok_or(ProtoError::Invalid("unknown extra field"))?,
            );
        }
        let mut perf = DataEnginePerf::default();
        let view = prepare_fields(
            self.data,
            warmup_days,
            &eval,
            fields,
            &mut perf,
            PreparePhase::Eval,
        )?;
        let fp_for_meta = fp.clone().unwrap_or_default();
        let meta = meta(&view, &eval, &fp_for_meta);
        let start = Instant::now();
        let mut batch = EvalBatch::new(self.pool, view, eval.clone(), jobs.len());
        let forward_shared_batches = usize::from(batch.shared_forward_returns());
        let forward_prepare_ms = elapsed_ms(start);
        if jobs.len() >= 2 {
            batch = batch.with_shared_expressions(jobs.iter().map(|(_, _, c)| c));
        }
        let peak_reserved_bytes = batch.reserved_bytes();
        check_stop(stop)?;
        let fp_cfg = fp;
        let (results, stats) = eval_pool_with_progress(
            self.pool,
            jobs,
            stop,
            on_progress,
            move |(key_id, spec, _checked), stop| -> (usize, Result<_, ProtoError>) {
                if let Err(e) = check_stop(stop) {
                    return (key_id, Err(e));
                }
                let res = (|| -> Result<_, ProtoError> {
                    let (metrics, signal, w) = batch.evaluate_gp_fast(
                        &spec,
                        subperiod_count,
                        min_coverage_ratio,
                        max_tie_ratio,
                        min_ic_periods,
                        min_rank_autocorr,
                        &style_gate,
                        auto_flip_sign,
                    )?;
                    check_stop(stop)?;
                    let fingerprint = if metrics.viable
                        && let Some(ref cfg) = fp_cfg
                    {
                        let (_panel, fp_val) = batch
                            .context()
                            .dedup_panel_and_fingerprint(&signal, w, &eval, cfg)?;
                        Some(fp_val)
                    } else {
                        None
                    };
                    Ok((metrics, fingerprint))
                })();
                (key_id, res)
            },
        );
        check_stop(stop)?;
        let mut out_items = Vec::with_capacity(results.len());
        let mut blobs = Vec::new();
        for (key_id, res) in results {
            check_stop(stop)?;
            match res {
                Ok((metrics, fp_opt)) => {
                    let fingerprint = match fp_opt {
                        Some(fp_val) => Some(WireFingerprint::attach(fp_val, &mut blobs)?),
                        None => None,
                    };
                    out_items.push(EvalGpBatchItemResult {
                        key_id,
                        metrics: Ok(metrics),
                        fingerprint,
                    });
                }
                Err(e) => {
                    out_items.push(EvalGpBatchItemResult {
                        key_id,
                        metrics: Err(e.into()),
                        fingerprint: None,
                    });
                }
            }
        }
        Ok(EvalGpBatchOutput {
            meta,
            items: out_items,
            perf,
            batch: EvalBatchPerf {
                timings: Vec::new(),
                stats,
                forward_shared_batches,
                forward_prepare_ms,
                peak_reserved_bytes,
            },
            blobs,
        })
    }

    fn eval_candidates(
        &mut self,
        req: EvalCandidatesBatch,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<EvalCandidatesOutput, ProtoError> {
        let EvalCandidatesBatch {
            eval,
            fp,
            quality_gate,
            warmup_days,
            probe,
            extra_fields,
            items,
        } = req;
        let jobs = items
            .into_iter()
            .map(|item| {
                let spec = FactorSpec::parse_toml(&item.expr_toml)?;
                Ok((
                    item.key_id,
                    item.candidate_index,
                    PendingCandidate {
                        checked: check_factor(&spec)?,
                        spec,
                        expr_toml: item.expr_toml,
                        unflipped_toml: item.unflipped_toml,
                        raw_rank_ic_mean: None,
                        probe_screened_out: false,
                    },
                ))
            })
            .collect::<Result<Vec<_>, ProtoError>>()?;
        let mut fields = batch_fields(&eval, jobs.iter().map(|(_, _, p)| &p.spec))?;
        for name in extra_fields {
            fields.insert(
                BuiltinField::from_ident(&name)
                    .ok_or(ProtoError::Invalid("unknown extra field"))?,
            );
        }
        let mut perf = DataEnginePerf::default();
        let view = prepare_fields(
            self.data,
            warmup_days,
            &eval,
            fields,
            &mut perf,
            PreparePhase::Eval,
        )?;
        let meta = meta(&view, &eval, &fp);
        let universe_avg = EvalContext(&view).avg_universe_size();
        let start = Instant::now();
        let view_for_source = view.clone();
        let mut batch = EvalBatch::new(self.pool, view, eval, jobs.len());
        let forward_shared_batches = usize::from(batch.shared_forward_returns());
        let forward_prepare_ms = elapsed_ms(start);
        if probe && jobs.len() >= 2 {
            batch = batch.with_shared_expressions(jobs.iter().map(|(_, _, p)| &p.checked));
        }
        let peak_reserved_bytes = batch.reserved_bytes();
        check_stop(stop)?;
        let (results, stats) = eval_pool_with_progress(
            self.pool,
            jobs,
            stop,
            on_progress,
            move |(key_id, candidate_index, mut p), stop| {
                let start = Instant::now();
                let mut timing = CandidateTiming {
                    candidate_index,
                    ..Default::default()
                };
                let result = Self::evaluate_candidate(
                    &mut p,
                    &batch,
                    &fp,
                    &quality_gate,
                    universe_avg,
                    &mut timing,
                    probe,
                    stop,
                );
                timing.total_ms = elapsed_ms(start);
                (key_id, p, timing, result)
            },
        );
        check_stop(stop)?;
        let mut items = Vec::new();
        let mut blobs = Vec::new();
        let mut timings = Vec::new();
        let mut stashed = Vec::new();
        for (key_id, p, timing, result) in results {
            check_stop(stop)?;
            timings.push(timing);
            let evaluation = match result {
                Ok(Some(q)) => {
                    let fingerprint = if let Some((panel, fp)) = q.panel_and_fp {
                        let source = RecomputedPanelSource::new(
                            view_for_source.manifest_id(),
                            &view_for_source,
                            &p.expr_toml,
                        );
                        stashed.push((
                            (meta.panel_scope.clone(), warmup_days, p.checked.expr_hash),
                            panel,
                            source,
                        ));
                        Some(WireFingerprint::attach(fp, &mut blobs)?)
                    } else {
                        None
                    };
                    Ok(Some(CandidateEvaluation {
                        report: q.report,
                        verdict: q.verdict,
                        health: q.health,
                        universe_avg: q.universe_avg,
                        fingerprint,
                    }))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(e.into()),
            };
            items.push(EvalCandidateResult {
                key_id,
                expr_toml: p.expr_toml,
                unflipped_toml: p.unflipped_toml,
                raw_rank_ic_mean: p.raw_rank_ic_mean,
                evaluation,
            });
        }
        check_stop(stop)?;
        if !stashed.is_empty() {
            let mut stash = self.stash.lock();
            for (key, panel, source) in stashed {
                stash.put(key, panel, Some(source));
            }
        }
        Ok(EvalCandidatesOutput {
            meta,
            perf,
            items,
            blobs,
            memory: None,
            batch: EvalBatchPerf {
                timings,
                stats,
                forward_shared_batches,
                forward_prepare_ms,
                peak_reserved_bytes,
            },
        })
    }
    fn exact(
        &mut self,
        mut req: ExactDedupBatch,
        stop: &AtomicBool,
    ) -> Result<ExactDedupOutput, ProtoError> {
        let mut cand_positions = HashSet::with_capacity(req.candidates.len());
        for c in &req.candidates {
            if !cand_positions.insert(c.candidate_pos) {
                return Err(ProtoError::Invalid("duplicate candidate position"));
            }
        }
        for &(a, b) in &req.intra_round_pairs {
            if !cand_positions.contains(&a) || !cand_positions.contains(&b) {
                return Err(ProtoError::Invalid("pair position"));
            }
        }

        let mut effective_warmup = req.warmup_days;
        let mut hist_specs: HashMap<i64, (FactorSpec, FieldSet)> =
            HashMap::with_capacity(req.historical_factors.len());
        for (id, raw_toml) in &req.historical_factors {
            match prepare_dedup_spec(raw_toml, &req.eval.param_overrides) {
                Ok((spec, fields, warmup)) => {
                    effective_warmup = effective_warmup.max(warmup);
                    hist_specs.insert(*id, (spec, fields));
                }
                Err(err) => {
                    tracing::warn!(
                        factor_id = *id,
                        error = %err,
                        "skipping invalid historical factor during ExactDedup"
                    );
                }
            }
        }

        let initial_warmup = effective_warmup;
        let mut panels = HashMap::new();
        let mut missing = Vec::new();
        let mut stashed_cands = Vec::new();
        for c in &req.candidates {
            let key = (
                req.panel_scope.clone(),
                effective_warmup,
                c.expr_hash.clone(),
            );
            if let Some((p, _)) = self.stash.lock().get(&key) {
                panels.insert(c.candidate_pos, p);
                stashed_cands.push(c);
            } else {
                let (spec, warmup) = validate_dedup_candidate(c, &req.eval.param_overrides)?;
                effective_warmup = effective_warmup.max(warmup);
                missing.push((c.candidate_pos, key, spec, c.expr_toml.clone()));
            }
        }
        if effective_warmup > initial_warmup {
            panels.clear();
            for (_, key, _, _) in &mut missing {
                key.1 = effective_warmup;
            }
            for c in stashed_cands {
                let (spec, _) = validate_dedup_candidate(c, &req.eval.param_overrides)?;
                let key = (
                    req.panel_scope.clone(),
                    effective_warmup,
                    c.expr_hash.clone(),
                );
                missing.push((c.candidate_pos, key, spec, c.expr_toml.clone()));
            }
        }
        let mut work = DedupWork {
            pool: self.pool,
            panel_cache: self.panel_cache,
            eval: &req.eval,
            accepted: req
                .historical_factors
                .iter()
                .map(|(id, s)| (*id, s.as_str()))
                .collect(),
            perf: Default::default(),
        };
        if !missing.is_empty() {
            let ctx = prepare_batch(
                self.data,
                effective_warmup,
                &req.eval,
                missing.iter().map(|(_, _, s, _)| s),
                &mut work.perf.engine,
                PreparePhase::Dedup,
            )?;
            if EvalContext(&ctx).panel_cache_scope(&req.eval) != req.panel_scope {
                return Err(ProtoError::Invalid("panel scope"));
            }
            let eval = req.eval.clone();
            let (rows, _) = self.pool.evaluate_cancellable(
                missing,
                stop,
                move |(pos, key, s, raw_toml), stop| {
                    if let Err(e) = check_stop(stop) {
                        return (pos, key, raw_toml, Err(e));
                    }
                    let res = EvalContext(&ctx)
                        .extract_dedup_panel(&s, &eval)
                        .map_err(ProtoError::from);
                    (pos, key, raw_toml, res)
                },
            );
            check_stop(stop)?;
            let mut stashed = Vec::new();
            for (pos, key, raw_toml, result) in rows {
                check_stop(stop)?;
                let p = result?;
                let source = self
                    .data
                    .resident_view()
                    .map(|v| RecomputedPanelSource::new(v.manifest_id(), v, &raw_toml));
                stashed.push((key, p.clone(), source));
                panels.insert(pos, p);
            }
            check_stop(stop)?;
            if !stashed.is_empty() {
                let mut stash = self.stash.lock();
                for (key, p, source) in stashed {
                    stash.put(key, p, source);
                }
            }
        }
        let mut conflicts = vec![Vec::new(); req.candidates.len()];
        work.history(
            self.data,
            &req,
            effective_warmup,
            &hist_specs,
            &panels,
            &mut conflicts,
            stop,
        )?;
        let mut out = ExactDedupOutput {
            historical_conflicts_by_pos: req
                .candidates
                .iter()
                .map(|c| c.candidate_pos)
                .zip(conflicts)
                .collect(),
            ..Default::default()
        };
        let correlate = move |(a, b): (usize, usize), stop: &AtomicBool| -> Result<_, ProtoError> {
            check_stop(stop)?;
            let panel = |pos| panels.get(&pos).ok_or(ProtoError::Invalid("pair position"));
            Ok((
                a,
                b,
                panel(b)?.correlate(a as i64, panel(a)?)?.abs_mean_rank_corr,
            ))
        };
        let start = Instant::now();
        if req.intra_round_pairs.len() > 1 {
            let (rows, _) = self
                .pool
                .evaluate_cancellable(req.intra_round_pairs, stop, correlate);
            check_stop(stop)?;
            out.intra_round_corrs = rows.into_iter().collect::<Result<_, _>>()?;
        } else if let Some(pair) = req.intra_round_pairs.pop() {
            out.intra_round_corrs.push(correlate(pair, stop)?);
        }
        work.perf.corr += start.elapsed();
        if req.dedup_gate.allow_replace {
            let ids = out
                .historical_conflicts_by_pos
                .values()
                .flatten()
                .map(|v| v.0)
                .collect::<std::collections::BTreeSet<_>>();
            if !ids.is_empty() {
                check_stop(stop)?;
                let jobs = ids
                    .into_iter()
                    .filter_map(|id| hist_specs.get(&id).map(|(s, _)| (id, s.clone())))
                    .collect::<Vec<_>>();
                if !jobs.is_empty() {
                    let view = prepare_batch(
                        self.data,
                        effective_warmup,
                        &req.eval,
                        jobs.iter().map(|(_, s)| s),
                        &mut work.perf.engine,
                        PreparePhase::Replacement,
                    )?;
                    let eval = req.eval.clone();
                    let (rows, _) = self.pool.evaluate_cancellable(
                        jobs,
                        stop,
                        move |(id, s), stop| -> (i64, Result<FactorEvalReport, ProtoError>) {
                            if let Err(e) = check_stop(stop) {
                                return (id, Err(e));
                            }
                            (
                                id,
                                EvalContext(&view)
                                    .evaluate(&s, &eval)
                                    .map_err(ProtoError::from),
                            )
                        },
                    );
                    check_stop(stop)?;
                    for (id, r) in rows {
                        check_stop(stop)?;
                        match r {
                            Ok(report) => {
                                let p = report.portfolio;
                                out.replacement_portfolios
                                    .insert(id, (p.fitness, p.two_sided_turnover));
                            }
                            Err(ProtoError::Cancelled) => return Err(ProtoError::Cancelled),
                            Err(err) => {
                                tracing::warn!(
                                    factor_id = id,
                                    error = %err,
                                    "skipping replacement portfolio eval for historical factor during ExactDedup"
                                );
                            }
                        }
                    }
                }
            }
        }
        out.perf = work.perf.engine;
        out.dedup = work.perf.dedup;
        out.dedup.corr_ms = work.perf.corr.as_millis() as u64;
        out.dedup.extract_ms = work.perf.extract.as_millis() as u64;
        Ok(out)
    }
}
fn prepare_dedup_spec(
    raw_toml: &str,
    overrides: &[(String, String)],
) -> Result<(FactorSpec, FieldSet, usize), ProtoError> {
    let spec = FactorSpec::parse_toml(raw_toml)?;
    let effective = spec.with_param_overrides(overrides)?;
    let checked = check_factor(&effective)?;
    let fields = FieldSet::from_factor(&effective)?;
    Ok((spec, fields, checked.warmup_days))
}

fn validate_dedup_candidate(
    c: &DedupCandidateSpec,
    overrides: &[(String, String)],
) -> Result<(FactorSpec, usize), ProtoError> {
    let spec = FactorSpec::parse_toml(&c.expr_toml)?;
    if check_factor(&spec)?.expr_hash != c.expr_hash {
        return Err(ProtoError::Invalid("candidate hash"));
    }
    let effective = spec.with_param_overrides(overrides)?;
    let warmup = check_factor(&effective)?.warmup_days;
    Ok((spec, warmup))
}

#[derive(Default)]
struct DedupPerf {
    engine: DataEnginePerf,
    dedup: DedupWorkerPerf,
    extract: Duration,
    corr: Duration,
}
type HistoryPair = (usize, i64, DedupRankPanel, DedupRankPanel);

struct DedupWork<'a> {
    pool: &'a ComputePool,
    panel_cache: &'a DedupPanelCache,
    eval: &'a EvalConfig,
    accepted: BTreeMap<i64, &'a str>,
    perf: DedupPerf,
}
impl DedupWork<'_> {
    fn compare(
        &mut self,
        pairs: Vec<HistoryPair>,
        conflicts: &mut [Vec<(i64, f64)>],
        gate: &DedupGateConfig,
        stop: &AtomicBool,
    ) -> Result<(), ProtoError> {
        let start = Instant::now();
        let (rows, _) =
            self.pool
                .evaluate_cancellable(pairs, stop, |(pos, id, panel, other), stop| {
                    if let Err(e) = check_stop(stop) {
                        return (pos, id, Err(e));
                    }
                    let res = panel
                        .correlate(id, &other)
                        .map(|r| r.abs_mean_rank_corr)
                        .map_err(ProtoError::from);
                    (pos, id, res)
                });
        check_stop(stop)?;
        self.perf.corr += start.elapsed();
        self.perf.dedup.history_pairs += rows.len();
        for (pos, id, row) in rows {
            let corr = match row {
                Ok(c) => c,
                Err(ProtoError::Cancelled) => return Err(ProtoError::Cancelled),
                Err(err) => {
                    tracing::warn!(
                        candidate_idx = pos,
                        factor_id = id,
                        error = %err,
                        "skipping historical comparison after rank correlation failure"
                    );
                    continue;
                }
            };
            if corr >= gate.max_abs_rank_corr && (gate.allow_replace || conflicts[pos].is_empty()) {
                conflicts[pos].push((id, corr));
                self.perf.dedup.early_exits += usize::from(!gate.allow_replace);
            }
        }
        Ok(())
    }
    fn history_sources(
        &self,
        manifest: Option<&qsuite_data_engine::ManifestId>,
        view: &DataView,
        needed: &HashSet<i64>,
    ) -> HashMap<i64, RecomputedPanelSource> {
        let Some(manifest) = manifest else {
            return HashMap::new();
        };
        needed
            .iter()
            .filter_map(|&id| {
                self.accepted
                    .get(&id)
                    .map(|raw| (id, RecomputedPanelSource::new(manifest, view, raw)))
            })
            .collect()
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "internal dedup helper threading prepared history context and scratch slices"
    )]
    fn history(
        &mut self,
        data: &mut DataEngine,
        req: &ExactDedupBatch,
        warmup: usize,
        hist_specs: &HashMap<i64, (FactorSpec, FieldSet)>,
        panels: &HashMap<usize, DedupRankPanel>,
        conflicts: &mut [Vec<(i64, f64)>],
        stop: &AtomicBool,
    ) -> Result<(), ProtoError> {
        let panel_scope = &req.panel_scope;
        let expected_width = panels.values().next().map(DedupRankPanel::security_count);
        let gate = &req.dedup_gate;
        let mut priority_hits = HashMap::new();
        let mut cached = Vec::new();
        let mut planned = Vec::new();
        for (i, c) in req.candidates.iter().enumerate() {
            check_stop(stop)?;
            let mut prefix = true;
            for &id in &c.historical_suspect_ids {
                if let std::collections::hash_map::Entry::Vacant(slot) = priority_hits.entry(id)
                    && let Some(other) = self.panel_cache.get_checked(
                        panel_scope,
                        id,
                        self.accepted.get(&id).copied(),
                        data.manifest_id().map(|m| m.as_str()),
                        expected_width,
                    )
                {
                    slot.insert(other);
                }
                if prefix && let Some(other) = priority_hits.get(&id) {
                    cached.push((i, id, panels[&c.candidate_pos].clone(), other.clone()));
                } else {
                    prefix = false;
                    planned.push((i, id));
                }
            }
        }
        self.perf.dedup.panel_cache_hits += cached.len();
        self.compare(cached, conflicts, gate, stop)?;
        planned.retain(|&(i, _)| gate.allow_replace || conflicts[i].is_empty());
        if planned.is_empty() {
            return Ok(());
        }
        let mut needed = HashSet::new();
        let mut missing_logged = HashSet::new();
        for &(_, id) in &planned {
            if priority_hits.contains_key(&id) {
                continue;
            }
            if hist_specs.contains_key(&id) {
                needed.insert(id);
            } else if !self.accepted.contains_key(&id) && missing_logged.insert(id) {
                tracing::warn!(
                    factor_id = id,
                    "skipping missing historical factor expression during ExactDedup"
                );
            }
        }
        planned.retain(|&(_, id)| priority_hits.contains_key(&id) || needed.contains(&id));
        if planned.is_empty() {
            return Ok(());
        }
        let specs: HashMap<i64, FactorSpec> = needed
            .iter()
            .map(|&id| (id, hist_specs[&id].0.clone()))
            .collect();
        // Validate specs; prefetch <=192MiB (plans order), no LRU write.
        let mut prefetched = HashMap::new();
        let mut retained = 0;
        let mut sources = HashMap::new();
        if let Some(view) = data.resident_view()
            && view.max_warmup_days == warmup
            && EvalContext(view).panel_cache_scope(self.eval) == *panel_scope
        {
            sources = self.history_sources(data.manifest_id(), view, &needed);
            for &(_, id) in &planned {
                if priority_hits.contains_key(&id) || prefetched.contains_key(&id) {
                    continue;
                }
                if let Some(hit) = sources
                    .get(&id)
                    .and_then(|s| self.panel_cache.reusable(panel_scope, id, s))
                    && hit.heap_bytes() <= ROUND_MEMO_BYTES - retained
                {
                    retained += hit.heap_bytes();
                    prefetched.insert(id, hit);
                }
            }
        }
        let mut full = FieldSet::new();
        let mut required = FieldSet::new();
        for &id in &needed {
            let fields = &hist_specs[&id].1;
            full = full.union(fields);
            if !prefetched.contains_key(&id) {
                required = required.union(fields);
            }
        }
        let skipped = full.difference(&required).iter().count();
        let mut ctx = prepare_fields(
            data,
            warmup,
            self.eval,
            required,
            &mut self.perf.engine,
            PreparePhase::Dedup,
        )?;
        let current = self.history_sources(data.manifest_id(), &ctx, &needed);
        if !prefetched.is_empty()
            && (EvalContext(&ctx).panel_cache_scope(self.eval) != *panel_scope
                || prefetched
                    .keys()
                    .any(|id| sources.get(id) != current.get(id)))
        {
            // Re-prepare all fields on identity/scope drift.
            prefetched.clear();
            retained = 0;
            ctx = prepare_fields(
                data,
                warmup,
                self.eval,
                full,
                &mut self.perf.engine,
                PreparePhase::Dedup,
            )?;
            sources = self.history_sources(data.manifest_id(), &ctx, &needed);
        } else {
            sources = current;
            self.perf.dedup.history_fields_skipped += skipped;
        }
        self.perf.dedup.history_prefetched += prefetched.len();
        self.perf.dedup.history_memo_peak_bytes =
            self.perf.dedup.history_memo_peak_bytes.max(retained);
        let workers = self.pool.effective_threads().max(1);
        let specs = Arc::new(specs);
        let mut inserted = HashSet::new();
        let mut failed_hist = HashSet::new();
        let mut last_chunk = HashMap::new();
        for (index, chunk) in planned.chunks(workers).enumerate() {
            for &(_, id) in chunk {
                last_chunk.insert(id, index);
            }
        }
        for (index, chunk) in planned.chunks(workers).enumerate() {
            check_stop(stop)?;
            let active: Vec<_> = chunk
                .iter()
                .copied()
                .filter(|&(i, id)| {
                    !failed_hist.contains(&id) && (gate.allow_replace || conflicts[i].is_empty())
                })
                .collect();
            let mut ready = HashMap::new();
            let mut jobs = Vec::new();
            for &(_, id) in &active {
                if ready.contains_key(&id) || jobs.contains(&id) {
                    continue;
                }
                if let Some(hit) = priority_hits.get(&id) {
                    ready.insert(id, hit.clone());
                    self.perf.dedup.panel_cache_hits += 1;
                } else if let Some(hit) = prefetched.get(&id).cloned().or_else(|| {
                    sources
                        .get(&id)
                        .and_then(|origin| self.panel_cache.reusable(panel_scope, id, origin))
                }) {
                    ready.insert(id, hit);
                    self.perf.dedup.panels_reused += 1;
                } else {
                    jobs.push(id);
                }
            }
            let start = Instant::now();
            let (view, specs, eval) = (ctx.clone(), specs.clone(), self.eval.clone());
            let (loaded, stats) = self.pool.evaluate_cancellable(jobs, stop, move |id, stop| {
                if let Err(e) = check_stop(stop) {
                    return (id, Err(e));
                }
                let res = EvalContext(&view)
                    .extract_dedup_panel(&specs[&id], &eval)
                    .map_err(ProtoError::from);
                (id, res)
            });
            check_stop(stop)?;
            self.perf.extract += start.elapsed();
            self.perf.dedup.extract_busy_sum_ms += stats.worker_busy_sum_ms;
            self.perf.dedup.extract_queue_wait_sum_ms += stats.queue_wait_sum_ms;
            self.perf.dedup.panels_recomputed += loaded.len();
            for (id, result) in loaded {
                let other = match result {
                    Ok(panel) => panel,
                    Err(ProtoError::Cancelled) => return Err(ProtoError::Cancelled),
                    Err(err) => {
                        tracing::warn!(
                            factor_id = id,
                            error = %err,
                            "skipping historical factor after dedup panel extraction failure"
                        );
                        failed_hist.insert(id);
                        continue;
                    }
                };
                if last_chunk[&id] > index && other.heap_bytes() <= ROUND_MEMO_BYTES - retained {
                    retained += other.heap_bytes();
                    prefetched.insert(id, other.clone());
                }
                ready.insert(id, other);
            }
            for &(_, id) in &active {
                if !priority_hits.contains_key(&id)
                    && let Some(other) = ready.get(&id)
                    && inserted.insert(id)
                {
                    self.perf.dedup.rank_panel_raw_bytes += other.raw_bytes() as u64;
                    self.perf.dedup.rank_panel_stored_bytes += other.heap_bytes() as u64;
                    self.panel_cache.insert(
                        panel_scope,
                        id,
                        other.clone(),
                        sources.get(&id).cloned(),
                    );
                }
            }
            self.perf.dedup.history_memo_peak_bytes =
                self.perf.dedup.history_memo_peak_bytes.max(retained);
            self.perf.dedup.history_chunk_peak =
                self.perf.dedup.history_chunk_peak.max(ready.len());
            let pairs = active
                .into_iter()
                .filter_map(|(i, id)| {
                    let other = ready.get(&id)?;
                    let pos = req.candidates[i].candidate_pos;
                    Some((i, id, panels[&pos].clone(), other.clone()))
                })
                .collect();
            self.compare(pairs, conflicts, gate, stop)?;
            for &(_, id) in chunk {
                if last_chunk[&id] == index {
                    priority_hits.remove(&id);
                    if let Some(panel) = prefetched.remove(&id) {
                        retained -= panel.heap_bytes();
                    }
                }
            }
        }
        Ok(())
    }
}

/// Inclusive weekday upper bound for an A-share window, reserving at least one row.
pub fn estimate_trading_days(
    start: qsuite_core::TradeDate,
    end: Option<qsuite_core::TradeDate>,
    latest: Option<qsuite_core::TradeDate>,
) -> u64 {
    let end = end.into_iter().chain(latest).min().unwrap_or(start);
    // Epoch day zero was Thursday. Count weekdays before each boundary
    // relative to the preceding Monday, including dates before the epoch.
    let weekdays_before = |day: i32| {
        let offset = day + 3;
        offset.div_euclid(7) * 5 + offset.rem_euclid(7).min(5)
    };
    let days =
        weekdays_before(end.days_since_epoch() + 1) - weekdays_before(start.days_since_epoch());
    days.max(1) as u64
}

impl WorkerHello {
    /// Match IncrementalMemoryGuard::new. Live pressure reduces available
    /// memory but does not change the worker's training spill threshold.
    pub fn static_safe_limit_bytes(&self) -> u64 {
        let scratch = (self.memory_limit_mb / 32).clamp(64, 1024);
        self.memory_limit_mb
            .saturating_sub(scratch)
            .saturating_mul(1024 * 1024)
    }
}

pub struct CombineResourceEstimate {
    pub private_bytes: u64,
    pub scratch_bytes: u64,
    pub combine_slots: usize,
}

impl RunCombineRequest {
    pub fn estimate_resources(
        &self,
        segment_days: u64,
        securities: usize,
        safe_limit_bytes: u64,
    ) -> CombineResourceEstimate {
        if !self.leg_sources.is_empty() {
            let days =
                segment_days.saturating_add(self.combine_config.required_history_days() as u64);
            let legs: Vec<&WireFactorSource> = self.leg_sources.iter().map(|l| &l.source).collect();
            let private_bytes = estimate_meta_combine_ref_bytes(
                &legs,
                days,
                securities as u64,
                self.combine_config.sample_filter.is_some(),
            );
            return CombineResourceEstimate {
                private_bytes: private_bytes.saturating_add(feature_workspace_bytes(
                    self.combine_config.feature_neutralize.as_ref(),
                    days,
                    securities as u64,
                    legs.len() as u64,
                )),
                scratch_bytes: 0,
                combine_slots: 1,
            };
        }
        estimate_combine_resources(
            &self.combine_config,
            self.inputs.len(),
            self.extra_inputs.len(),
            segment_days,
            securities,
            safe_limit_bytes,
        )
    }
}

impl RunCombineShardRequest {
    pub fn estimate_resources(
        &self,
        securities: usize,
        safe_limit_bytes: u64,
    ) -> CombineResourceEstimate {
        let days = (self.fold_end.saturating_sub(self.fold_start).max(1) as u64)
            .saturating_mul(self.combine_config.retrain_every.max(1) as u64);
        estimate_combine_resources(
            &self.combine_config,
            self.inputs.len(),
            self.extra_inputs.len(),
            days,
            securities,
            safe_limit_bytes,
        )
    }
}

fn estimate_combine_resources(
    config: &qsuite_combine::CombineConfig,
    inputs: usize,
    extras: usize,
    segment_days: u64,
    securities: usize,
    safe_limit_bytes: u64,
) -> CombineResourceEstimate {
    let cap = adaptive_combine_memory_limit_bytes(safe_limit_bytes) as u64;
    let features = inputs.max(1);
    let days = segment_days.saturating_add(config.required_history_days() as u64);
    let row_bytes = (securities as u64)
        .saturating_mul(features as u64)
        .saturating_mul(4);
    let grid = days.saturating_mul(row_bytes).min(cap);
    let train = (config.train_window as u64)
        .saturating_mul(row_bytes)
        .min(cap);
    let samples = sample_bytes(
        config.sample_filter.is_some() || config.scope_universe.is_some(),
        days,
        securities as u64,
    );
    let window = config
        .train_window
        .saturating_add(config.valid_window)
        .max(1);
    let scratch_bytes = estimate_combine_window_bytes(window, securities, features)
        .and_then(|bytes| combine_scratch_required_bytes(bytes, cap))
        .unwrap_or(u64::MAX);
    CombineResourceEstimate {
        private_bytes: grid
            .saturating_add(train)
            .saturating_add(samples)
            .saturating_add(feature_workspace_bytes(
                config.feature_neutralize.as_ref(),
                days,
                securities as u64,
                features.saturating_add(extras) as u64,
            ))
            .saturating_add(feature::training_history_bytes(config, securities as u64)),
        scratch_bytes,
        combine_slots: 1,
    }
}

// Finalization reconstructs the prediction pool for the coverage denominators.
impl FinalizeCombineRequest {
    pub fn scope_pool_bytes(&self, latest: Option<qsuite_core::TradeDate>, sec: u64) -> u64 {
        sample_bytes(
            self.combine_config.scope_universe.is_some(),
            estimate_trading_days(self.segment_start, self.segment_end, latest)
                .saturating_add(self.combine_config.required_history_days() as u64),
            sec,
        )
    }
}

impl FinalizeGruRequest {
    pub fn scope_pool_bytes(&self, latest: Option<qsuite_core::TradeDate>, sec: u64) -> u64 {
        gru_scope_pool_bytes(&self.gru_config, &self.eval, latest, sec)
    }
}

pub fn gru_scope_pool_bytes(
    config: &qsuite_factor_types::gru::GruTrainConfig,
    eval: &EvalConfig,
    latest: Option<qsuite_core::TradeDate>,
    sec: u64,
) -> u64 {
    sample_bytes(
        config.scope_universe.is_some(),
        estimate_trading_days(eval.start, eval.end, latest)
            .saturating_add(config.required_history_days() as u64),
        sec,
    )
}

fn sample_bytes(enabled: bool, days: u64, sec: u64) -> u64 {
    // Two daily masks, one calendar year's fixed-point projection and rolling windows.
    if enabled {
        sec.saturating_mul(days.saturating_mul(2).saturating_add(366 * 16 + 1024))
    } else {
        0
    }
}

fn estimate_meta_combine_bytes(
    legs: &[WireFactorSource],
    days: u64,
    sec: u64,
    has_sampling: bool,
) -> u64 {
    let refs: Vec<&WireFactorSource> = legs.iter().collect();
    estimate_meta_combine_ref_bytes(&refs, days, sec, has_sampling)
}

fn estimate_meta_combine_ref_bytes(
    legs: &[&WireFactorSource],
    days: u64,
    sec: u64,
    has_sampling: bool,
) -> u64 {
    // Every leg's DailySignals (Vec<(SecurityId, f64)> ~ 16 B/cell) is held concurrently in RAM
    // alongside the fused output matrix (8 B/cell) plus the peak scratch of the heaviest leg.
    let cells = days.saturating_mul(sec);
    let per_leg_signals = cells.saturating_mul(16);
    let retained_legs = per_leg_signals.saturating_mul(legs.len().max(1) as u64);
    let fused_output = cells.saturating_mul(8);
    let leg_peak = legs
        .iter()
        .map(|leg| estimate_source_recompute_bytes(leg, days, sec).unwrap_or(u64::MAX))
        .max()
        .unwrap_or(0);
    retained_legs
        .saturating_add(fused_output)
        .saturating_add(leg_peak)
        .saturating_add(sample_bytes(has_sampling, days, sec))
}

fn checked_mul(a: u64, b: u64, label: &'static str) -> Result<u64, ProtoError> {
    a.checked_mul(b)
        .ok_or_else(|| ProtoError::Config(format!("EvalGru memory estimate overflow: {label}")))
}

fn checked_add(a: u64, b: u64, label: &'static str) -> Result<u64, ProtoError> {
    a.checked_add(b)
        .ok_or_else(|| ProtoError::Config(format!("EvalGru memory estimate overflow: {label}")))
}

fn estimate_source_recompute_bytes(
    source: &WireFactorSource,
    days: u64,
    securities: u64,
) -> Result<u64, ProtoError> {
    let base = estimate_source_base_bytes(source, days, securities)?;
    checked_add(
        base,
        source.own_feature_bytes(days, securities),
        "feature_neutralize",
    )
}

fn estimate_source_base_bytes(
    source: &WireFactorSource,
    days: u64,
    securities: u64,
) -> Result<u64, ProtoError> {
    const SPILL_CAP_BYTES: u64 = 512 * 1024 * 1024;
    let cells = checked_mul(days, securities, "cells")?;
    let signal_f64 = checked_mul(cells, 8, "signal_f64")?;
    match source {
        WireFactorSource::Expr { .. } => Ok(signal_f64),
        WireFactorSource::Combine {
            input_exprs,
            extra_exprs,
            leg_sources,
            sampling,
            ..
        } => {
            if !leg_sources.is_empty() {
                let mut leg_peak = 0u64;
                for leg in leg_sources {
                    leg_peak =
                        leg_peak.max(estimate_source_recompute_bytes(leg, days, securities)?);
                }
                let leg_signals = checked_mul(signal_f64, leg_sources.len() as u64, "meta_legs")?;
                return checked_add(leg_peak, leg_signals, "meta_combine_total");
            }
            let features = ((input_exprs.len() + extra_exprs.len()).max(1)) as u64;
            let raw_grid =
                checked_mul(checked_mul(cells, features, "lgbm_cells")?, 4, "lgbm_grid")?;
            let pool = sample_bytes(
                sampling
                    .as_ref()
                    .is_some_and(|s| s.scope_universe.is_some()),
                days,
                securities,
            );
            checked_add(
                raw_grid.min(SPILL_CAP_BYTES),
                checked_add(signal_f64, pool, "lgbm_pool")?,
                "lgbm_total",
            )
        }
        WireFactorSource::Gru {
            gru_config,
            extra_factors,
            ..
        } => {
            let builtin = match gru_config.feature_set {
                qsuite_factor_types::gru::BuiltinFeatureSet::None => 0u64,
                qsuite_factor_types::gru::BuiltinFeatureSet::OhlcvBasic => 8,
                qsuite_factor_types::gru::BuiltinFeatureSet::PriceVolumeStd => 16,
            };
            let features = checked_add(builtin, extra_factors.len() as u64, "gru_features")?.max(1);
            let total_days = checked_add(
                days,
                gru_config.required_history_days() as u64,
                "gru_total_days",
            )?;
            let feature_cells = checked_mul(total_days, securities, "gru_feature_cells")?;
            let feature_grid = checked_mul(
                checked_mul(feature_cells, features, "gru_grid_cells")?,
                4,
                "gru_grid_bytes",
            )?;
            let seq_batch_days = gru_config.gru.days_per_batch.max(1) as u64;
            let seq_len = gru_config.seq_len.max(1) as u64;
            let seq_batch = checked_mul(
                checked_mul(
                    checked_mul(seq_batch_days, securities, "gru_batch_cells")?,
                    seq_len,
                    "gru_batch_seq",
                )?,
                checked_mul(features, 4, "gru_batch_feat_bytes")?,
                "gru_batch_bytes",
            )?;
            let with_batch = checked_add(feature_grid, seq_batch, "gru_grid_plus_batch")?;
            let pool = sample_bytes(gru_config.scope_universe.is_some(), total_days, securities);
            checked_add(
                with_batch,
                checked_add(signal_f64, pool, "gru_pool")?,
                "gru_total",
            )
        }
    }
}

/// Checked peak private host memory estimate for `EvalGruRequest` across all sub-modes.
/// Counts `req.blobs` exactly once, sums coexisting allocations, and takes the max across
/// mutually exclusive phases. Shared market cache hits are not double-counted.
fn estimate_eval_gp_batch_private_bytes(
    r: &EvalGpBatchRequest,
    days: u64,
    securities: u64,
    threads: usize,
) -> u64 {
    let grid = days.saturating_mul(securities);
    let f64_grid = grid.saturating_mul(8);
    let fields = 8u64.saturating_add(r.extra_fields.len() as u64);
    let panel_bytes = f64_grid.saturating_mul(fields);
    let worker_lanes = (threads.max(1) as u64).min(r.items.len().max(1) as u64);
    let scratch_bytes = f64_grid.saturating_mul(4).saturating_mul(worker_lanes);
    let shared_forward_bytes = if r.items.len() >= 2 {
        f64_grid.saturating_mul(2)
    } else {
        0
    };
    let cse_bytes = (r.items.len() as u64)
        .saturating_mul(f64_grid / 4)
        .min(panel_bytes);
    panel_bytes
        .saturating_add(shared_forward_bytes)
        .saturating_add(scratch_bytes)
        .saturating_add(cse_bytes)
}

/// Cap concurrent per-source factor projections inside a single `CorrMatrix`
/// request so wide worker pools do not multiply transient expression/model
/// workspaces across every core while pairwise correlation still uses all cores.
pub const MAX_CORR_PROJECTION_CONCURRENCY: usize = 8;

pub fn estimate_eval_gru_private_bytes(
    req: &EvalGruRequest,
    days: u64,
    securities: u64,
    threads: usize,
) -> Result<u64, ProtoError> {
    EvalMemoryPlan::from_eval(req)?.estimate(req, days, securities, threads)
}

impl EvalMemoryPlan {
    /// Estimate the original request or a tile containing a subset of its sources.
    pub fn estimate(
        &self,
        req: &EvalGruRequest,
        days: u64,
        securities: u64,
        threads: usize,
    ) -> Result<u64, ProtoError> {
        const MIB: u64 = 1024 * 1024;
        const CACHED_FP_BYTES: u64 = 8 * 1024;
        if days == 0 || securities == 0 {
            return Ok(req.blobs.len() as u64);
        }
        let cells = checked_mul(days, securities, "eval_gru_cells")?;
        let rank_panel = checked_mul(cells, 4, "rank_panel")?;
        let signal_f64 = checked_mul(cells, 8, "signal_f64")?;
        let blob_once = req.blobs.len() as u64;
        let par = threads.max(1) as u64;
        let peak = match &req.task {
            GruEvalTask::Prepare => {
                let index_bytes = checked_mul(cells, 2, "prepare_index")?;
                checked_add(index_bytes, 8 * MIB, "prepare_total")?
            }
            GruEvalTask::Evaluate(source) => {
                let recompute = estimate_source_recompute_bytes(source, days, securities)?;
                let workspace = checked_add(signal_f64, 16 * MIB, "eval_workspace")?;
                checked_add(recompute, workspace, "eval_total")?
            }
            GruEvalTask::Fingerprints { sources } => {
                let mut serial = 0;
                let mut pooled = Vec::new();
                for (id, source) in sources {
                    let workspace = match source {
                        WireFactorSource::Expr { .. } => {
                            self.expression_bytes(*id, days, securities, false)?
                        }
                        _ => checked_add(
                            estimate_source_recompute_bytes(source, days, securities)?,
                            signal_f64,
                            "fingerprint_alignment",
                        )?,
                    };
                    if source.has_gru() {
                        serial = serial.max(workspace);
                    } else {
                        pooled.push(workspace);
                    }
                }
                pooled.sort_unstable_by(|a, b| b.cmp(a));
                let parallel = pooled
                    .into_iter()
                    .take(threads.max(1))
                    .try_fold(0, |a, b| checked_add(a, b, "fingerprint_parallel"))?;
                let projection = checked_add(
                    self.base_bytes(days, securities)?,
                    serial.max(parallel),
                    "fingerprint_projection",
                )?;
                let sample = checked_mul(
                    days.min(req.fp.sample_days as u64),
                    securities,
                    "fingerprint_sample",
                )?;
                // Retained rows, compressed attachments and one encoder/verification workspace.
                let response =
                    checked_mul(sample, 2 * sources.len() as u64 + 2, "fingerprint_response")?;
                checked_add(projection, response, "fingerprint_total")?
            }
            GruEvalTask::Screen { history, .. } => {
                let mut cached_bytes = 0u64;
                let mut source_peaks = Vec::new();
                for (_, item) in history {
                    match item {
                        GruReference::Cached(_) => {
                            cached_bytes = checked_add(cached_bytes, CACHED_FP_BYTES, "screen_fp")?;
                        }
                        GruReference::Source(src) => {
                            let s = estimate_source_recompute_bytes(src, days, securities)?;
                            source_peaks.push(checked_add(s, rank_panel, "screen_source_panel")?);
                        }
                    }
                }
                source_peaks.sort_unstable_by(|a, b| b.cmp(a));
                let mut concurrent = 0u64;
                for p in source_peaks.into_iter().take(par as usize) {
                    concurrent = checked_add(concurrent, p, "screen_concurrent")?;
                }
                let cand_fp = checked_add(CACHED_FP_BYTES, cached_bytes, "screen_fps")?;
                checked_add(cand_fp, concurrent, "screen_total")?
            }
            GruEvalTask::Exact { candidate, history } => {
                let cand_recompute = estimate_source_recompute_bytes(candidate, days, securities)?;
                let mut hist_peaks = Vec::with_capacity(history.len());
                for (_, src) in history {
                    let s = estimate_source_recompute_bytes(src, days, securities)?;
                    let with_panel = checked_add(s, rank_panel, "exact_hist_panel")?;
                    // Correlation workspace alongside candidate and history rank panels.
                    hist_peaks.push(checked_add(with_panel, rank_panel, "exact_corr_ws")?);
                }
                hist_peaks.sort_unstable_by(|a, b| b.cmp(a));
                let mut concurrent_hist = 0u64;
                for p in hist_peaks.into_iter().take(par as usize) {
                    concurrent_hist = checked_add(concurrent_hist, p, "exact_concurrent")?;
                }
                let phase_peak = cand_recompute.max(concurrent_hist);
                checked_add(rank_panel, phase_peak, "exact_total")?
            }
            GruEvalTask::CorrPairSpill { left, right } => {
                let obs = checked_add(days, req.eval.decay.max(1) as u64, "corr_observations")?;
                self.spill_bytes(left, right, obs, securities)?
            }
            GruEvalTask::CorrMatrix { queries, targets } => {
                let obs = checked_add(days, req.eval.decay.max(1) as u64, "corr_observations")?;
                let mut seen = HashSet::new();
                let mut source_peaks = Vec::new();
                let mut unique_count = 0u64;
                for (id, src) in queries.iter().chain(targets.iter()) {
                    if seen.insert(*id) {
                        unique_count += 1;
                        let peak = match src {
                            WireFactorSource::Expr { .. } => {
                                self.expression_bytes(*id, obs, securities, false)?
                            }
                            _ => estimate_source_recompute_bytes(src, days, securities)?,
                        };
                        source_peaks.push(peak);
                    }
                }
                source_peaks.sort_unstable_by(|a, b| b.cmp(a));
                let proj_par = par.min(MAX_CORR_PROJECTION_CONCURRENCY as u64);
                let mut concurrent = 0u64;
                for p in source_peaks.into_iter().take(proj_par as usize) {
                    concurrent = checked_add(concurrent, p, "corr_matrix_concurrent")?;
                }
                let all_panels = checked_mul(unique_count, rank_panel, "corr_matrix_panels")?;
                let n = queries.len() as u64;
                let pairs = if targets.is_empty() {
                    n.saturating_mul(n.saturating_add(1)) / 2
                } else {
                    n.saturating_mul(targets.len() as u64)
                };
                // Pairwise rank correlation scans one cross-section day at a time
                // (DenseRanks / Raw per-day vectors are O(securities), not O(days * securities)).
                let pair_ws = checked_add(
                    64 * 1024,
                    checked_mul(securities, 128, "corr_pair_ws_sec")?,
                    "corr_pair_ws",
                )?;
                let corr_ws = checked_mul(par.min(pairs), pair_ws, "corr_matrix_ws")?;
                let evaluation = checked_add(
                    concurrent,
                    self.base_bytes(obs, securities)?,
                    "corr_matrix_base",
                )?;
                checked_add(all_panels, evaluation.max(corr_ws), "corr_matrix_total")?
            }
        };
        checked_add(blob_once, peak, "eval_gru_with_blobs")
    }
}

fn factor_signal_memory_parts(source: &WireFactorSource, eval_days: u64, sec: u64) -> (u64, u64) {
    const SPILL_CAP_BYTES: u64 = 512 * 1024 * 1024;
    let retained_signals = eval_days.saturating_mul(sec).saturating_mul(24);
    let signal_gen = match source {
        WireFactorSource::Combine {
            input_exprs,
            extra_exprs,
            leg_sources,
            ..
        } => {
            if !leg_sources.is_empty() {
                let mut leg_peak = 0u64;
                for leg in leg_sources {
                    let (a, b) = factor_signal_memory_parts(leg, eval_days, sec);
                    leg_peak = leg_peak.max(a.saturating_add(b));
                }
                let retained_legs = eval_days
                    .saturating_mul(sec)
                    .saturating_mul(16)
                    .saturating_mul(leg_sources.len() as u64);
                retained_legs.saturating_add(leg_peak)
            } else {
                eval_days
                    .saturating_mul(sec)
                    .saturating_mul((input_exprs.len() + extra_exprs.len()).max(1) as u64)
                    .saturating_mul(4)
                    .min(SPILL_CAP_BYTES)
            }
        }
        WireFactorSource::Gru {
            gru_config,
            extra_factors,
            ..
        } => {
            let builtin = match gru_config.feature_set {
                qsuite_factor_types::gru::BuiltinFeatureSet::None => 0u64,
                qsuite_factor_types::gru::BuiltinFeatureSet::OhlcvBasic => 8,
                qsuite_factor_types::gru::BuiltinFeatureSet::PriceVolumeStd => 16,
            };
            let features = builtin.saturating_add(extra_factors.len() as u64).max(1);
            eval_days
                .saturating_add(gru_config.required_history_days() as u64)
                .saturating_mul(sec)
                .saturating_mul(features)
                .saturating_mul(4)
                .min(SPILL_CAP_BYTES)
        }
        WireFactorSource::Expr { .. } => eval_days.saturating_mul(sec).saturating_mul(16),
    };
    let filtered = match source {
        WireFactorSource::Combine { sampling, .. } => sampling.is_some(),
        WireFactorSource::Gru { gru_config, .. } => {
            gru_config.sample_filter.is_some() || gru_config.scope_universe.is_some()
        }
        _ => false,
    };
    (
        retained_signals,
        signal_gen
            .saturating_add(sample_bytes(filtered, eval_days, sec))
            .saturating_add(source.own_feature_bytes(eval_days, sec)),
    )
}

pub fn estimate_factor_signal_bytes(source: &WireFactorSource, eval_days: u64, sec: u64) -> u64 {
    let (retained, transient) = factor_signal_memory_parts(source, eval_days, sec);
    retained.saturating_add(transient)
}

/// Peak memory estimate for admission and scheduling of a `RunBacktestRequest`.
///
/// Worker `reserve_entry` only reserves `blobs.len() + 64 MiB` because shared
/// market and factor caches are reserved on demand on cache miss. Before
/// dispatch the scheduler cannot assume warm caches, so it accounts for the
/// market base snapshot, retained mounted factor signals, and peak transient
/// signal-generation workspace.
pub fn estimate_backtest_memory_bytes(
    req: &RunBacktestRequest,
    latest: Option<qsuite_core::TradeDate>,
    sec: u64,
) -> u64 {
    const MIB: u64 = 1024 * 1024;
    const PER_TASK_SCRATCH: u64 = 64 * MIB;
    // MarketSnapshotBase::load_range reserves 192 B/cell over eval + lookback trading days.
    const MARKET_BYTES_PER_CELL: u64 = 192;
    let base = (req.blobs.len() as u64).saturating_add(PER_TASK_SCRATCH);
    if sec == 0 {
        return base;
    }
    let eval_days = estimate_trading_days(req.start_date, req.end_date, latest);
    let mkt_days = eval_days.saturating_add(req.lookback_days as u64);
    let market_bytes = mkt_days
        .saturating_mul(sec)
        .saturating_mul(MARKET_BYTES_PER_CELL);
    let mut retained_factors = 0u64;
    let mut peak_gen = 0u64;
    for factor in &req.mounted_factors {
        let (retained, transient) = factor_signal_memory_parts(&factor.source, eval_days, sec);
        retained_factors = retained_factors.saturating_add(retained);
        peak_gen = peak_gen.max(transient);
    }
    base.saturating_add(market_bytes)
        .saturating_add(retained_factors)
        .saturating_add(peak_gen)
}

#[cfg(test)]
mod snapshot_tests;

#[cfg(test)]
mod broker_tests {
    use super::*;
    use qsuite_combine::CombineThreadLease;

    #[test]
    fn combine_lease_resizes_against_other_leases_and_meters_each_width() {
        let pool = Arc::new(ComputePool::new(6));
        let broker = Arc::new(ExecutionBroker::new(pool.clone()));
        let stop = AtomicBool::new(false);
        let other = broker.lease_external(1, &stop).unwrap();
        let mut lease = broker.lease_combine_features(2, &stop).unwrap();
        take_external_meter();
        let start = lease.started;
        assert_eq!(lease.threads(), 2);
        assert_eq!(lease.resize(usize::MAX), Some(5));
        let grown = lease.started;
        assert_eq!(pool.effective_threads(), 0);
        assert_eq!(lease.resize(5), Some(5));
        broker.set_effective_threads(3);
        assert_eq!(lease.resize(6), Some(5));
        assert_eq!(lease.started, grown);
        assert_eq!(lease.resize(1), Some(1));
        let shrunk = lease.started;
        assert_eq!(broker.external_leased(), 2);
        assert_eq!(pool.effective_threads(), 1);
        drop(lease);
        let meter = take_external_meter();
        let first = grown.duration_since(start);
        let second = shrunk.duration_since(grown);
        assert_eq!(meter.busy, meter.wall + first + second * 4);
        drop(other);
        assert_eq!(pool.effective_threads(), 3);
    }

    fn wait_for_combine_drain(broker: &ExecutionBroker) {
        let start = Instant::now();
        while broker.state.lock().unwrap().combine_draining == 0 {
            assert!(start.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn combine_starts_on_first_free_thread_under_sustained_pool_load() {
        use std::sync::mpsc;
        let pool = Arc::new(ComputePool::new(2));
        let broker = Arc::new(ExecutionBroker::new(pool.clone()));
        let stop = AtomicBool::new(false);
        let (started, ready) = mpsc::channel();
        let (release_first, first) = mpsc::channel();
        let (release_second, second) = mpsc::channel();
        let timeout = Duration::from_secs(10);
        std::thread::scope(|s| {
            let work = s.spawn(|| {
                pool.evaluate(vec![Some(first), Some(second), None], move |gate| {
                    started.send(()).unwrap();
                    if let Some(rx) = gate {
                        rx.recv_timeout(timeout).unwrap();
                    }
                })
            });
            ready.recv_timeout(timeout).unwrap();
            ready.recv_timeout(timeout).unwrap();
            let pending = s.spawn(|| {
                let lease = broker.lease_combine_features(2, &stop).unwrap();
                (lease, take_external_meter())
            });
            wait_for_combine_drain(&broker);
            broker.set_effective_threads(2);
            assert_eq!(pool.effective_threads(), 0);
            assert_eq!(broker.external_leased(), 0);
            release_first.send(()).unwrap();
            let (mut lease, waiting) = pending.join().unwrap();
            assert_eq!(waiting.busy, Duration::ZERO);
            assert_eq!(waiting.wall, waiting.queue);
            assert!(waiting.queue >= Duration::from_millis(150));
            assert_eq!(lease.threads(), 1);
            assert_eq!(lease.resize(2), Some(1));
            assert_eq!(pool.busy_threads(), 1);
            assert!(ready.try_recv().is_err());
            release_second.send(()).unwrap();
            ready.recv_timeout(timeout).unwrap();
            assert_eq!(work.join().unwrap().0.len(), 3);
            let start = Instant::now();
            while lease.resize(2) != Some(2) {
                assert!(start.elapsed() < timeout);
                std::thread::yield_now();
            }
            assert_eq!(pool.effective_threads(), 0);
        });
        assert_eq!(pool.effective_threads(), 2);
    }

    #[test]
    fn cancelled_combine_drain_releases_headroom_and_preserves_existing_lease() {
        let pool = Arc::new(ComputePool::new(2));
        let broker = Arc::new(ExecutionBroker::new(pool.clone()));
        let stop = AtomicBool::new(false);
        let held = broker.lease_external(2, &stop).unwrap();
        std::thread::scope(|s| {
            let pending = s.spawn(|| broker.lease_combine_features(2, &stop));
            wait_for_combine_drain(&broker);
            stop.store(true, Ordering::Release);
            broker.set_effective_threads(1);
            assert!(matches!(
                pending.join().unwrap(),
                Err(ProtoError::Cancelled)
            ));
        });
        assert_eq!(broker.external_leased(), 2);
        assert_eq!(pool.effective_threads(), 0);
        drop(held);
        assert_eq!(pool.effective_threads(), 1);
    }

    #[test]
    fn execution_broker_leases_threads_and_reports_busy_threads_and_core_secs() {
        let kernel = ComputeKernel::new(
            Arc::new(SharedDataEngine::new(qsuite_store::DataStore::new(
                "unused",
            ))),
            Arc::new(ComputePool::new(4)),
            Arc::new(DedupPanelCache::new(0)),
        );
        let hello = WorkerHello {
            worker_id: "w1".into(),
            session_id: "s1".into(),
            memory_limit_mb: 4096,
            capabilities: WorkerCapabilities::new(true),
            name: "w1".into(),
            kind: WorkerKind::Local,
            build_id: QSUITE_BUILD_ID.into(),
            protocol_version: PROTOCOL_VERSION,
            pid: 1,
            cpu_cores: 4,
            compute_threads: 4,
            total_memory_mb: 8192,
            field_cache_limit_mb: 128,
            dedup_cache_limit_mb: 128,
            cas_disk_limit_mb: 0,
            combine_slots: 1,
            scratch_volume_id: None,
            scratch_total_bytes: 0,
            scratch_reserve_bytes: 0,
        };
        let guard = kernel.memory_guard(&hello);
        let stop = AtomicBool::new(false);
        take_external_meter();
        let lease = kernel.broker.lease_external(3, &stop).unwrap();
        assert_eq!(lease.threads(), 3);
        let report = kernel.report(&guard);
        assert_eq!(report.busy_threads, 3);
        assert_eq!(kernel.pool.effective_threads(), 1);
        std::thread::sleep(Duration::from_millis(20));
        drop(lease);
        let meter = take_external_meter();
        assert!(meter.busy >= meter.wall.saturating_mul(3));
        assert_eq!(kernel.broker.external_leased(), 0);
        assert_eq!(kernel.report(&guard).busy_threads, 0);
        assert_eq!(kernel.pool.effective_threads(), 4);
    }

    #[test]
    fn full_lease_suspends_pool_and_restores_capacity() {
        let pool = Arc::new(ComputePool::new(2));
        let broker = Arc::new(ExecutionBroker::new(pool.clone()));
        let stop = AtomicBool::new(false);
        let lease = broker.lease_external(2, &stop).unwrap();
        assert_eq!(pool.effective_threads(), 0);
        broker.set_effective_threads(1);
        assert_eq!(pool.effective_threads(), 0);
        std::thread::scope(|s| {
            let queued = s.spawn(|| pool.evaluate(vec![1], |i| i).0);
            std::thread::sleep(Duration::from_millis(10));
            let blocked = !queued.is_finished();
            drop(lease);
            assert!(blocked);
            assert_eq!(queued.join().unwrap(), [1]);
        });
        assert_eq!(pool.effective_threads(), 1);
    }
    #[test]
    fn execution_broker_wait_respects_stop_cancellation() {
        let pool = Arc::new(ComputePool::new(1));
        let broker = Arc::new(ExecutionBroker::new(pool));
        let stop = AtomicBool::new(false);
        let held = broker.lease_external(1, &stop).unwrap();
        let cancel = AtomicBool::new(false);
        std::thread::scope(|s| {
            let h = s.spawn(|| broker.lease_external(1, &cancel));
            std::thread::sleep(Duration::from_millis(30));
            cancel.store(true, Ordering::Release);
            assert!(matches!(h.join().unwrap(), Err(ProtoError::Cancelled)));
        });
        drop(held);
        assert_eq!(broker.external_leased(), 0);
    }

    fn admission_fixture() -> (tempfile::TempDir, qsuite_core::TradeDate, ComputeKernel) {
        use qsuite_core::{
            Board, DailyBar, RiskStatus, SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
        };
        let dir = tempfile::tempdir().unwrap();
        let store = qsuite_store::DataStore::new(dir.path());
        let day = TradeDate::from_ymd(2024, 1, 2).unwrap();
        let listed = TradeDate::from_ymd(2020, 1, 1).unwrap();
        let sec = "600000.SH".parse().unwrap();
        store
            .publish_trading_calendar(
                &TradingCalendar::new(vec![TradeDate::from_ymd(1990, 12, 19).unwrap(), day])
                    .unwrap(),
            )
            .unwrap();
        store
            .publish_security_info(&[
                SecurityInfo::index("000300.SH".parse().unwrap(), "Idx", listed, None).unwrap(),
                SecurityInfo::stock(sec, Board::Main, "Stock", listed, None).unwrap(),
            ])
            .unwrap();
        store
            .publish_market_tables(
                &[],
                &[(
                    2024,
                    vec![DailyBar {
                        security_id: sec,
                        trade_date: day,
                        open: 10.into(),
                        high: 10.into(),
                        low: 10.into(),
                        close: 10.into(),
                        pre_close: 10.into(),
                        volume: 1000,
                        amount: 10000.into(),
                        has_price_limit: false,
                        limit_up: Default::default(),
                        limit_down: Default::default(),
                        trade_status: TradeStatus::Trading,
                        risk_status: RiskStatus::Normal,
                    }],
                )]
                .into(),
                true,
            )
            .unwrap();
        let kernel = ComputeKernel::new(
            Arc::new(SharedDataEngine::new(store)),
            Arc::new(ComputePool::new(2)),
            Arc::new(DedupPanelCache::new(0)),
        );
        (dir, day, kernel)
    }

    #[cfg(feature = "backtest")]
    #[test]
    fn chunk_peak_survives_success_and_errors_and_excludes_rejected_entry() {
        let (_dir, day, kernel) = admission_fixture();
        let data: DataEngine = kernel.engine.new_session().into();
        let manifest = data.verify_pinned_manifest().unwrap();
        let guard = IncrementalMemoryGuard::test_tight_512m_guard();
        let run = |market_manifest, cancelled| {
            let request = ComputeRequest::ComputeMarketStats(Box::new(ComputeMarketStatsRequest {
                market_manifest,
                start_date: day,
                end_date: day,
                format: ExportScoreFormat::Parquet,
            }));
            let context = ChunkContext {
                req_id: 7,
                guard: guard.clone(),
                stop: Arc::new(AtomicBool::new(cancelled)),
                drain: Arc::default(),
                manifest: Some(manifest.as_str().to_owned()),
            };
            let mut stats = ChunkExecStats::default();
            let result = kernel.execute_chunk(request, context, None, &mut stats);
            (result, stats)
        };
        let (result, stats) = run(manifest.as_str().to_owned(), false);
        let ComputeResponse::MarketStatsComputed(out) = result.unwrap() else {
            panic!("expected market stats");
        };
        assert_eq!(out.row_count, 1);
        assert_eq!(stats.completed_units, 1);
        assert_eq!(stats.peak_reserved_bytes, 64 << 20);

        let (result, stats) = run("stale".into(), false);
        assert!(matches!(result, Err(ProtoError::ManifestMismatch(_))));
        assert_eq!(stats.completed_units, 0);
        assert_eq!(stats.peak_reserved_bytes, 64 << 20);

        let (result, stats) = run(manifest.as_str().to_owned(), true);
        assert!(matches!(result, Err(ProtoError::Cancelled)));
        assert_eq!(stats.peak_reserved_bytes, 0);
    }

    #[test]
    fn admitted_session_factory_enforces_manifest_mismatch_and_private_memory() {
        let (_dir, day, kernel) = admission_fixture();
        let shared = &kernel.engine;
        let hello = WorkerHello {
            worker_id: "w-adm".into(),
            session_id: "s-adm".into(),
            memory_limit_mb: 4096,
            capabilities: WorkerCapabilities::new(true),
            name: "w-adm".into(),
            kind: WorkerKind::Local,
            build_id: QSUITE_BUILD_ID.into(),
            protocol_version: PROTOCOL_VERSION,
            pid: 1,
            cpu_cores: 2,
            compute_threads: 2,
            total_memory_mb: 8192,
            field_cache_limit_mb: 128,
            dedup_cache_limit_mb: 128,
            cas_disk_limit_mb: 0,
            combine_slots: 1,
            scratch_volume_id: None,
            scratch_total_bytes: 0,
            scratch_reserve_bytes: 0,
        };
        let guard = kernel.memory_guard(&hello);
        let stale_manifest = "0".repeat(64);
        let admission = guard.enter(
            1,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            Some(stale_manifest.clone()),
        );
        let parent: DataEngine = shared
            .new_session()
            .with_admission(admission.clone())
            .into();
        let forked = parent.fork_admitted_session();
        assert!(forked.verify_pinned_manifest().is_err());
        assert!(matches!(
            admission.failure.lock().unwrap().take(),
            Some(ProtoError::ManifestMismatch(_))
        ));

        // Private peak memory estimates are strictly positive for heavy compute kinds.
        let gru_req = ComputeRequest::RunGruTrain(RunGruTrainRequest {
            diagnose_cne5: false,
            eval: EvalConfig::new(day),
            gru_config: Default::default(),
            extra_factors: vec![],
            device_preference: qsuite_factor_types::gru::DevicePreference::Cpu,
            fingerprint: None,
            factor_set_slices: vec![],
            fold_index_offset: 0,
        });
        assert!(kernel.estimate_private_bytes(&gru_req).unwrap() > 0);
        let combine_req = ComputeRequest::RunCombine(RunCombineRequest {
            segment_start: day,
            segment_end: Some(day),
            eval_template: EvalConfig::new(day),
            combine_config: Default::default(),
            inputs: vec![],
            extra_inputs: vec![],
            factor_set_slices: vec![],
            fold_index_offset: 0,
            leg_sources: vec![],
            blobs: vec![],
        });
        assert!(kernel.estimate_private_bytes(&combine_req).unwrap() > 0);

        // Both training paths run in worker-proto consumers without backtest support.
        for mut req in [combine_req, gru_req] {
            let base = kernel.estimate_private_bytes(&req).unwrap();
            match &mut req {
                ComputeRequest::RunCombine(r) => {
                    r.combine_config.sample_filter = Some(Box::default())
                }
                ComputeRequest::RunGruTrain(r) => r.gru_config.sample_filter = Some(Box::default()),
                _ => unreachable!(),
            }
            assert!(kernel.estimate_private_bytes(&req).unwrap() > base);
        }
    }

    #[test]
    fn compute_chunk_core_secs_excludes_fetch_and_wait_inside_metered_regions() {
        use qsuite_eval::BatchMeter;
        let ms = Duration::from_millis;

        // A 150 ms combine startup wait, then 500 ms at width 2 and 1 s at
        // width 4, with 100 ms of single-threaded work outside the lease.
        let combine = compute_chunk_core_secs(
            ms(1_750),
            BatchMeter::default(),
            ExternalMeter {
                wall: ms(1_650),
                busy: ms(5_000),
                queue: ms(150),
            },
            Duration::ZERO,
            Duration::ZERO,
        );
        assert!((combine - 5.1).abs() < 1e-6, "got {combine}");

        // Cold backtest task (#53): 17.6s cold fetch occurred inside ComputePool (68s) + 46s backtest engine.
        let cold_fetch = compute_chunk_core_secs(
            ms(115_000),
            BatchMeter {
                wall: ms(68_000),
                busy: ms(68_000),
                queue: Duration::ZERO,
            },
            ExternalMeter {
                wall: ms(46_000),
                busy: ms(46_000),
                queue: Duration::ZERO,
            },
            ms(17_600),
            Duration::ZERO,
        );
        assert!((cold_fetch - 97.4).abs() < 1e-6, "got {cold_fetch}");

        // Sibling concurrent backtest task blocked 17.0s on load/memory wait inside ComputePool.
        let cold_wait = compute_chunk_core_secs(
            ms(114_600),
            BatchMeter {
                wall: ms(67_600),
                busy: ms(67_600),
                queue: Duration::ZERO,
            },
            ExternalMeter {
                wall: ms(46_000),
                busy: ms(46_000),
                queue: Duration::ZERO,
            },
            Duration::ZERO,
            ms(17_000),
        );
        assert!((cold_wait - 97.6).abs() < 1e-6, "got {cold_wait}");

        // Prepare outside ComputePool (e.g., EvalCandidates: 10s fetch + 5s overhead + 4x15s pool).
        let outside = compute_chunk_core_secs(
            ms(30_000),
            BatchMeter {
                wall: ms(15_000),
                busy: ms(60_000),
                queue: Duration::ZERO,
            },
            ExternalMeter::default(),
            ms(10_000),
            Duration::ZERO,
        );
        assert!((outside - 65.0).abs() < 1e-6, "got {outside}");
    }

    #[test]
    fn backtest_private_memory_estimate_and_idle_release() {
        use qsuite_core::{Board, SecurityId, SecurityInfo, TradingCalendar};
        let dir = tempfile::tempdir().unwrap();
        let store = qsuite_store::DataStore::new(dir.path());
        let listed: qsuite_core::TradeDate = "2018-01-01".parse().unwrap();
        store
            .publish_trading_calendar(
                &TradingCalendar::new(vec![
                    "1990-12-19".parse().unwrap(),
                    "2024-12-31".parse().unwrap(),
                ])
                .unwrap(),
            )
            .unwrap();
        let securities: Vec<_> = (1..=100)
            .map(|i| {
                let sec: SecurityId = format!("{:06}.SH", 600000 + i).parse().unwrap();
                SecurityInfo::stock(sec, Board::Main, format!("S{i}"), listed, None).unwrap()
            })
            .collect();
        store.publish_security_info(&securities).unwrap();
        let shared = Arc::new(SharedDataEngine::new(store));
        let kernel = ComputeKernel::new(
            shared,
            Arc::new(ComputePool::new(2)),
            Arc::new(DedupPanelCache::new(0)),
        );
        let start: qsuite_core::TradeDate = "2020-01-01".parse().unwrap();
        let end: qsuite_core::TradeDate = "2024-12-31".parse().unwrap();
        let make_req = |mounted_factors: Vec<WireBacktestFactor>| {
            ComputeRequest::RunBacktest(Box::new(RunBacktestRequest {
                plugin_sha256: "0".repeat(64),
                plugin_target_abi: WorkerTargetAbi::current(),
                plugin_blob: Some(BlobRef { offset: 0, len: 0 }),
                blobs: vec![],
                start_date: start,
                end_date: Some(end),
                lookback_days: 250,
                study_universe: qsuite_eval::UniverseSpec::AllStock,
                study_benchmark: None,
                study_min_list_days: 0,
                benchmark: None,
                stamp_duty: "historical".into(),
                dividend_tax: "statutory".into(),
                initial_cash: rust_decimal::Decimal::from(1_000_000),
                subportfolios: Vec::new(),
                future_margin_rate: rust_decimal::Decimal::new(12, 2),
                future_maintenance_margin_rate: rust_decimal::Decimal::new(8, 2),
                future_open_commission_rate: rust_decimal::Decimal::new(23, 6),
                future_close_yesterday_commission_rate: rust_decimal::Decimal::new(23, 6),
                future_close_today_commission_rate: rust_decimal::Decimal::new(23, 5),
                future_slippage_ticks: 1,
                future_product_overrides: BTreeMap::new(),
                commission_rate: rust_decimal::Decimal::ZERO,
                min_commission: rust_decimal::Decimal::ZERO,
                etf_min_commission: rust_decimal::Decimal::ZERO,
                transfer_fee_rate: rust_decimal::Decimal::ZERO,
                slippage_bps: rust_decimal::Decimal::ZERO,
                slippage_ticks: 0,
                etf_slippage_bps: None,
                etf_slippage_ticks: None,
                money_market_etf_slippage_bps: None,
                money_market_etf_slippage_ticks: None,
                risk_free_rate: rust_decimal::Decimal::ZERO,
                holdings_attribution: false,
                market_manifest: None,
                max_volume_ratio: rust_decimal::Decimal::ONE,
                mounted_factors,
                params: BTreeMap::new(),
            }))
        };
        let plain = make_req(vec![]);
        let plain_bytes = kernel.estimate_private_bytes(&plain).unwrap();
        assert!(should_release_idle_data(&plain));
        // Entry reservation covers only per-task private scratch (64 MiB); shared market base
        // and mounted factor signals are reserved on-demand exclusively by single-flight Leaders.
        assert_eq!(plain_bytes, 64 * 1024 * 1024);

        let lgbm_source = |inputs: usize| WireFactorSource::Combine {
            model_kind: qsuite_factor_types::combine::CombineModelKind::Lgbm,
            preprocess: qsuite_factor_types::combine::FeaturePreprocess::CsRank,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            train_universe: qsuite_eval::UniverseSpec::AllStock,
            train_benchmark: "000300.SH".parse().unwrap(),
            train_min_list_days: 0,
            input_exprs: (0..inputs).map(|i| format!("close + {i}")).collect(),
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![],
            model_sha256: "0".repeat(64),
            model_blob: BlobRef { offset: 0, len: 0 },
        };
        let with_lgbm = |inputs: usize| {
            make_req(vec![WireBacktestFactor {
                slots: vec!["alpha".into()],
                source: lgbm_source(inputs),
            }])
        };
        assert_eq!(
            kernel.estimate_private_bytes(&with_lgbm(58)).unwrap(),
            plain_bytes
        );
        let eval_days = ((end.days_since_epoch() - start.days_since_epoch()).max(1) as u64) * 5 / 7;
        let lgbm_58 = estimate_factor_signal_bytes(&lgbm_source(58), eval_days, 100);
        let lgbm_120 = estimate_factor_signal_bytes(&lgbm_source(120), eval_days, 100);
        assert!(lgbm_58 > 0);
        assert!(lgbm_120 > lgbm_58);

        let expr_source = |i: usize| WireBacktestFactor {
            slots: vec![format!("e{i}")],
            source: WireFactorSource::Expr {
                expr_toml: format!("[steps]\noutput = 'close + {i}'"),
            },
        };
        let gru_source = WireBacktestFactor {
            slots: vec!["g".into()],
            source: WireFactorSource::Gru {
                spec_hash: "spec".into(),
                train_universe: qsuite_eval::UniverseSpec::AllStock,
                train_benchmark: "000300.SH".parse().unwrap(),
                train_min_list_days: 0,
                gru_config: qsuite_factor_types::gru::GruTrainConfig::default(),
                extra_factors: vec![],
                model_sha256: "1".repeat(64),
                model_blob: BlobRef { offset: 0, len: 0 },
            },
        };
        let mounted_req = |factors| {
            let ComputeRequest::RunBacktest(r) = make_req(factors) else {
                unreachable!()
            };
            *r
        };
        let unmounted = mounted_req(vec![]);
        let single_expr = mounted_req(vec![expr_source(0)]);
        let three_exprs = mounted_req((0..3).map(expr_source).collect());
        let twenty_exprs = mounted_req((0..20).map(expr_source).collect());
        let full_mounted = mounted_req(vec![
            expr_source(0),
            gru_source,
            WireBacktestFactor {
                slots: vec!["alpha".into()],
                source: lgbm_source(40),
            },
        ]);
        assert!(!unmounted.has_mounted_model_factors());
        assert_eq!(unmounted.estimated_parallelism(), 1);
        assert_eq!(single_expr.estimated_parallelism(), 1);
        assert_eq!(three_exprs.estimated_parallelism(), 3);
        assert_eq!(
            twenty_exprs.estimated_parallelism(),
            MOUNTED_BACKTEST_MODEL_PARALLELISM
        );
        assert!(full_mounted.has_mounted_model_factors());
        assert_eq!(
            full_mounted.estimated_parallelism(),
            MOUNTED_BACKTEST_MODEL_PARALLELISM
        );
        assert_eq!(
            estimate_backtest_memory_bytes(&full_mounted, Some(end), 0),
            64 * 1024 * 1024
        );
        let unmounted_mem = estimate_backtest_memory_bytes(&unmounted, Some(end), 5500);
        let mounted_mem = estimate_backtest_memory_bytes(&full_mounted, Some(end), 5500);
        assert!(unmounted_mem > 100 * 1024 * 1024);
        assert!(mounted_mem > unmounted_mem);
    }

    #[test]
    fn cancelling_fingerprints_and_candidates_returns_cancelled_without_partial_stash() {
        use qsuite_core::{
            Board, DailyBar, RiskStatus, SecurityId, SecurityInfo, TradeDate, TradeStatus,
            TradingCalendar,
        };
        use qsuite_store::DataStore;
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let mut dates: Vec<TradeDate> = vec!["1990-12-19".parse().unwrap()];
        dates.extend((0..10).map(|d| {
            format!("2024-01-{:02}", 2 + d)
                .parse::<TradeDate>()
                .unwrap()
        }));
        let securities: Vec<_> = (1..=4)
            .map(|i| {
                let sec: SecurityId = format!("{:06}.SH", 600000 + i).parse().unwrap();
                SecurityInfo::stock(sec, Board::Main, format!("S{i}"), dates[1], None).unwrap()
            })
            .collect();
        let mut bars = Vec::new();
        for s in &securities {
            for &date in &dates[1..] {
                let open = rust_decimal::Decimal::from(10);
                let close = rust_decimal::Decimal::from(11);
                bars.push(DailyBar {
                    security_id: s.security_id,
                    trade_date: date,
                    open,
                    high: close,
                    low: open,
                    close,
                    pre_close: open,
                    volume: 1000,
                    amount: rust_decimal::Decimal::from(100_000),
                    has_price_limit: false,
                    limit_up: rust_decimal::Decimal::ZERO,
                    limit_down: rust_decimal::Decimal::ZERO,
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                });
            }
        }
        store
            .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
            .unwrap();
        store.publish_security_info(&securities).unwrap();
        store
            .publish_market_tables(&[], &BTreeMap::from([(2024, bars)]), true)
            .unwrap();
        let shared = Arc::new(SharedDataEngine::new(store));
        let pool = Arc::new(ComputePool::new(1));
        let kernel = ComputeKernel::new(shared, pool, Arc::new(DedupPanelCache::new(0)));
        let mut eval = EvalConfig::new(dates[3]);
        eval.end = Some(*dates.last().unwrap());
        eval.universe = qsuite_eval::UniverseSpec::AllStock;
        eval.min_list_days = 0;
        let stop = AtomicBool::new(true);
        let fp_req = ComputeRequest::RefreshFingerprints(RefreshFingerprintsBatch {
            eval: eval.clone(),
            fp: FingerprintConfig::default(),
            warmup_days: 0,
            items: vec![
                (1, "name = \"f1\"\nexpr = \"close\"\n".into()),
                (2, "name = \"f2\"\nexpr = \"open\"\n".into()),
            ],
        });
        assert!(matches!(
            kernel.execute(fp_req, &stop),
            Err(ProtoError::Cancelled)
        ));
        assert!(kernel.stash.lock().entries.is_empty());
        let cand_req = ComputeRequest::EvalCandidates(EvalCandidatesBatch {
            eval,
            fp: FingerprintConfig::default(),
            quality_gate: QualityGateConfig::default(),
            warmup_days: 0,
            probe: false,
            extra_fields: vec![],
            items: vec![
                EvalCandidateItem {
                    key_id: 1,
                    candidate_index: 0,
                    expr_toml: "name = \"c1\"\nexpr = \"close\"\n".into(),
                    unflipped_toml: None,
                },
                EvalCandidateItem {
                    key_id: 2,
                    candidate_index: 1,
                    expr_toml: "name = \"c2\"\nexpr = \"open\"\n".into(),
                    unflipped_toml: None,
                },
            ],
        });
        assert!(matches!(
            kernel.execute(cand_req, &stop),
            Err(ProtoError::Cancelled)
        ));
        assert!(kernel.stash.lock().entries.is_empty());

        // Verify mid-batch early abort: item 0 flips stop=true so remaining items never run.
        let mid_stop = AtomicBool::new(false);
        let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ran_cb = ran.clone();
        let (results, _) = ComputePool::new(1).evaluate_cancellable(
            vec![1usize, 2, 3, 4],
            &mid_stop,
            move |i, s| {
                check_stop(s)?;
                ran_cb.fetch_add(1, Ordering::AcqRel);
                if i == 1 {
                    s.store(true, Ordering::Release);
                }
                Ok::<_, ProtoError>(i)
            },
        );
        assert!(
            results
                .iter()
                .any(|r| matches!(r, Err(ProtoError::Cancelled)))
        );
        assert_eq!(ran.load(Ordering::Acquire), 1);
    }

    #[test]
    fn eval_gru_private_bytes_models_four_modes_and_overflow() {
        use qsuite_factor_types::gru::{BuiltinFeatureSet, GruHyperParams, GruTrainConfig};
        let eval = EvalConfig::new("2024-01-02".parse().unwrap());
        let fp = FingerprintConfig::default();
        let make_gru = || {
            Box::new(WireFactorSource::Gru {
                train_universe: qsuite_eval::UniverseSpec::AllStock,
                train_benchmark: "000300.SH".parse().unwrap(),
                train_min_list_days: 0,
                gru_config: GruTrainConfig {
                    feature_set: BuiltinFeatureSet::PriceVolumeStd,
                    seq_len: 20,
                    gru: GruHyperParams {
                        days_per_batch: 16,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                extra_factors: vec![],
                spec_hash: "h".into(),
                model_sha256: "0".repeat(64),
                model_blob: BlobRef { offset: 0, len: 0 },
            })
        };
        let make_expr = || {
            Box::new(WireFactorSource::Expr {
                expr_toml: "[steps]\noutput = 'close'".into(),
            })
        };
        let prep = EvalGruRequest {
            eval: eval.clone(),
            fp: fp.clone(),
            task: GruEvalTask::Prepare,
            blobs: vec![0; 4096],
        };
        let eval_req = EvalGruRequest {
            eval: eval.clone(),
            fp: fp.clone(),
            task: GruEvalTask::Evaluate(make_gru()),
            blobs: vec![0; 4096],
        };
        let screen_req = EvalGruRequest {
            eval: eval.clone(),
            fp: fp.clone(),
            task: GruEvalTask::Screen {
                candidate: WireFingerprint {
                    fp_config_hash: "h".into(),
                    data_latest_date: "2024-01-02".into(),
                    start_date: "2024-01-02".into(),
                    end_date: "2024-01-02".into(),
                    universe: "all-stock".into(),
                    neutralize: qsuite_eval::NeutralizeMode::None,
                    sample_days: 1,
                    security_count: 1,
                    coverage_ratio: 1.0,
                    encoding: FingerprintEncoding::Zlib,
                    expanded_len: 1,
                    blob_sha256: String::new(),
                    data: BlobRef { offset: 0, len: 0 },
                },
                threshold: 0.7,
                history: vec![(1, GruReference::Source(make_gru()))],
            },
            blobs: vec![0; 4096],
        };
        let exact_req = EvalGruRequest {
            eval,
            fp,
            task: GruEvalTask::Exact {
                candidate: make_gru(),
                history: vec![(1, *make_expr()), (2, *make_gru())],
            },
            blobs: vec![0; 4096],
        };

        let p_bytes = estimate_eval_gru_private_bytes(&prep, 252, 1000, 4).unwrap();
        let e_bytes = estimate_eval_gru_private_bytes(&eval_req, 252, 1000, 4).unwrap();
        let s_bytes = estimate_eval_gru_private_bytes(&screen_req, 252, 1000, 4).unwrap();
        let x_bytes = estimate_eval_gru_private_bytes(&exact_req, 252, 1000, 4).unwrap();
        assert!(p_bytes > 8 * 1024 * 1024);
        assert!(e_bytes > p_bytes);
        assert!(e_bytes > 4096 * 2); // Vastly exceeds legacy blobs.len() * 2!
        assert!(s_bytes > 0 && x_bytes > s_bytes);

        // Overflow must return explicit ProtoError::Config instead of wrapping.
        assert!(matches!(
            estimate_eval_gru_private_bytes(&eval_req, u64::MAX, 2, 1),
            Err(ProtoError::Config(_))
        ));
    }

    #[test]
    fn ephemeral_stash_controllable_clock_ttl_borrow_and_zero_session_telemetry() {
        use std::sync::Mutex;
        let now = Arc::new(Mutex::new(Instant::now()));
        let clock = {
            let now = now.clone();
            Arc::new(move || *now.lock().unwrap())
        };
        let stash = EphemeralPanelStash::with_clock(1024 * 1024, Duration::from_secs(10), clock);
        let dates = vec!["2024-01-02".parse().unwrap()];
        let panel = DedupRankPanel::new(Arc::new(qsuite_eval::NeutralizedPanel::from_rows(
            dates,
            1,
            vec![vec![(0, 1.0)]],
            1.0,
        )));
        let size = panel.heap_bytes();
        assert!(size > 0);
        let k1 = ("s".into(), 0, "p1".into());
        let k2 = ("s".into(), 0, "p2".into());
        stash.lock().put(k1.clone(), panel.clone(), None);
        // Borrowed entry is resident but NOT reclaimable.
        let (used, reclaimable, entries, oldest) = stash.stats();
        assert_eq!((used, reclaimable, entries), (size, 0, 1));
        assert!(oldest.is_none());
        // Cannot evict borrowed entry.
        assert_eq!(stash.evict_one_oldest_idle(), 0);
        assert_eq!(stash.len(), 1);
        // Release external borrow -> becomes reclaimable.
        drop(panel);
        let (used, reclaimable, entries, oldest) = stash.stats();
        assert_eq!((used, reclaimable, entries), (size, size, 1));
        assert!(oldest.is_some());

        // Advance clock by 5s and add a second entry; oldest should expire first at t+10s.
        *now.lock().unwrap() += Duration::from_secs(5);
        let p2 = DedupRankPanel::new(Arc::new(qsuite_eval::NeutralizedPanel::from_rows(
            vec!["2024-01-02".parse().unwrap()],
            1,
            vec![vec![(0, 2.0)]],
            1.0,
        )));
        stash.lock().put(k2.clone(), p2, None);
        assert_eq!(stash.len(), 2);

        *now.lock().unwrap() += Duration::from_secs(6);
        // k1 expired (11s >= 10s), k2 still live (6s < 10s).
        let (used, reclaimable, entries, _) = stash.stats();
        assert_eq!((used, reclaimable, entries), (size, size, 1));

        // Verify ComputeKernel::telemetry() aggregates all 6 categories cleanly.
        let mut kernel = ComputeKernel::new(
            Arc::new(SharedDataEngine::new(qsuite_store::DataStore::new(
                "unused",
            ))),
            Arc::new(ComputePool::new(1)),
            Arc::new(DedupPanelCache::new(1024 * 1024)),
        );
        kernel.stash = stash;
        let t = kernel.telemetry();
        assert!(t.cache_telemetry_v2);
        assert_eq!(t.ephemeral_stash_bytes, size as u64);
        assert_eq!(t.ephemeral_stash_entries, 1);
        assert_eq!(
            t.total_cache_bytes,
            t.field_cache_bytes
                + t.dedup_cache_bytes
                + t.curation_cache_bytes
                + t.ephemeral_stash_bytes
                + t.market_cache_bytes
                + t.signal_cache_bytes
        );
        assert_eq!(t.reclaimable_cache_bytes, size as u64);
    }

    #[test]
    fn estimate_private_bytes_models_eval_gp_batch_and_scales_with_inputs() {
        let (_dir, _day, kernel) = admission_fixture();
        let make_req = |start: &str, end: &str, warmup: usize, extra: usize, items: usize| {
            let mut eval = EvalConfig::new(start.parse().unwrap());
            eval.end = Some(end.parse().unwrap());
            EvalGpBatchRequest {
                eval,
                fp: None,
                warmup_days: warmup,
                extra_fields: (0..extra).map(|i| format!("f{i}")).collect(),
                subperiod_count: 4,
                min_coverage_ratio: 0.5,
                max_tie_ratio: 0.5,
                min_ic_periods: 10,
                min_rank_autocorr: 0.0,
                style_gate: Default::default(),
                auto_flip_sign: true,
                items: (0..items)
                    .map(|key_id| EvalGpBatchItem {
                        key_id,
                        expr_toml: "expr = 'close'".into(),
                    })
                    .collect(),
            }
        };
        let req_1 = ComputeRequest::EvalGpBatch(make_req("2024-01-01", "2024-03-31", 20, 0, 1));
        assert!(kernel.estimate_private_bytes(&req_1).unwrap() > 0);

        let est = |days, sec, extra, items| {
            let req = make_req("2024-01-01", "2024-03-31", 20, extra, items);
            estimate_eval_gp_batch_private_bytes(&req, days, sec, 4)
        };
        let base = est(60, 500, 0, 1);
        let more_items = est(60, 500, 0, 4);
        let more_fields = est(60, 500, 4, 4);
        let longer_span = est(240, 500, 4, 4);
        let large_batch = est(240, 500, 4, 128);
        assert!(base > 0);
        assert!(more_items > base);
        assert!(more_fields > more_items);
        assert!(longer_span > more_fields);
        assert!(large_batch > longer_span);
        assert!(large_batch < longer_span * 4);
        // More warmup days strictly increases estimate_private_bytes.
        let r_short = ComputeRequest::EvalGpBatch(make_req("2024-01-01", "2024-03-31", 20, 2, 4));
        let r_warm = ComputeRequest::EvalGpBatch(make_req("2024-01-01", "2024-03-31", 60, 2, 4));
        assert!(
            kernel.estimate_private_bytes(&r_warm).unwrap()
                > kernel.estimate_private_bytes(&r_short).unwrap()
        );
    }
}
