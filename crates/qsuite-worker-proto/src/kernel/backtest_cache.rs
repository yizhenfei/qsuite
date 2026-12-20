use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use qsuite_backtest::MarketSnapshotBase;
use qsuite_core::TradeDate;

use crate::{ProtoError, memory::ChunkAdmission};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketLoadOrigin {
    Hit,
    SingleFlightShared,
    Miss,
}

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

    fn into_error(self) -> ProtoError {
        match self {
            Self::Config(msg) => ProtoError::Config(msg),
            Self::InsufficientMemory(msg) => ProtoError::InsufficientMemory(msg),
            Self::Storage(msg) => ProtoError::Storage(msg),
        }
    }
}

enum FlightOutcome {
    Pending,
    Ready(Arc<MarketSnapshotBase>),
    Aborted,
    Failed(FlightFailure),
}

struct MarketFlight {
    state: Mutex<FlightOutcome>,
    wake: Condvar,
}

impl MarketFlight {
    fn new() -> Self {
        Self {
            state: Mutex::new(FlightOutcome::Pending),
            wake: Condvar::new(),
        }
    }

    fn finish(&self, outcome: FlightOutcome) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        *s = outcome;
        self.wake.notify_all();
    }

    fn wait(
        &self,
        stop: &AtomicBool,
        admission: Option<&ChunkAdmission>,
    ) -> Result<Option<Arc<MarketSnapshotBase>>, ProtoError> {
        let park = admission.map(ChunkAdmission::park_for_flight);
        let value = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                match &*s {
                    FlightOutcome::Ready(base) => break Ok(Some(Arc::clone(base))),
                    FlightOutcome::Aborted => break Ok(None),
                    FlightOutcome::Failed(failure) => {
                        let failure = match failure {
                            FlightFailure::Config(msg) => FlightFailure::Config(msg.clone()),
                            FlightFailure::InsufficientMemory(msg) => {
                                FlightFailure::InsufficientMemory(msg.clone())
                            }
                            FlightFailure::Storage(msg) => FlightFailure::Storage(msg.clone()),
                        };
                        break Err(failure.into_error());
                    }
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

struct CachedMarketEntry {
    base: Arc<MarketSnapshotBase>,
    tick: u64,
    last_used: Instant,
}

#[derive(Default)]
struct MarketCacheState {
    manifest_id: Option<String>,
    weak: HashMap<MarketSnapshotKey, Weak<MarketSnapshotBase>>,
    lru: HashMap<MarketSnapshotKey, CachedMarketEntry>,
    order: BTreeMap<u64, MarketSnapshotKey>,
    used_bytes: usize,
    tick: u64,
    flights: HashMap<MarketSnapshotKey, Arc<MarketFlight>>,
}

impl MarketCacheState {
    fn retain_manifest(&mut self, manifest_id: &str, retired: &mut Vec<Arc<MarketSnapshotBase>>) {
        if self.manifest_id.as_deref() != Some(manifest_id) {
            self.weak.clear();
            retired.extend(self.lru.drain().map(|(_, entry)| entry.base));
            self.order.clear();
            self.used_bytes = 0;
            self.tick = 0;
            self.manifest_id = Some(manifest_id.to_owned());
        }
    }

    fn touch_lru(&mut self, key: &MarketSnapshotKey) -> Option<Arc<MarketSnapshotBase>> {
        let entry = self.lru.get_mut(key)?;
        self.tick += 1;
        let prev = std::mem::replace(&mut entry.tick, self.tick);
        entry.last_used = Instant::now();
        let base = Arc::clone(&entry.base);
        self.order.remove(&prev);
        self.order.insert(self.tick, key.clone());
        Some(base)
    }

    fn insert_lru(
        &mut self,
        key: MarketSnapshotKey,
        base: Arc<MarketSnapshotBase>,
        retired: &mut Vec<Arc<MarketSnapshotBase>>,
    ) {
        self.weak.insert(key.clone(), Arc::downgrade(&base));
        let bytes = base.heap_bytes();
        if let Some(old) = self.lru.remove(&key) {
            self.order.remove(&old.tick);
            self.used_bytes -= old.base.heap_bytes();
            retired.push(old.base);
        }
        self.tick += 1;
        let tick = self.tick;
        self.order.insert(tick, key.clone());
        self.lru.insert(
            key,
            CachedMarketEntry {
                base,
                tick,
                last_used: Instant::now(),
            },
        );
        self.used_bytes += bytes;
    }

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

    fn find_covering_flight(&self, target: &MarketSnapshotKey) -> Option<Arc<MarketFlight>> {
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
    flight: Arc<MarketFlight>,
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
    state: Mutex<MarketCacheState>,
}

impl MarketSnapshotCache {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MarketCacheState> {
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
        let state = self.lock();
        state
            .lru
            .values()
            .filter(|entry| Arc::strong_count(&entry.base) == 1)
            .map(|entry| entry.last_used)
            .min()
    }

    pub fn evict_one_oldest_idle(&self) -> usize {
        let mut state = self.lock();
        let oldest = state.order.iter().find_map(|(&tick, key)| {
            let entry = state.lru.get(key)?;
            (Arc::strong_count(&entry.base) == 1).then_some(tick)
        });
        let Some(tick) = oldest else {
            return 0;
        };
        let key = state.order.remove(&tick).unwrap();
        let old = state.lru.remove(&key).unwrap();
        let freed = old.base.heap_bytes();
        state.used_bytes -= freed;
        state.weak.retain(|_, w| w.strong_count() > 0);
        drop(state);
        drop(old);
        freed
    }

    pub fn evict_idle(&self) {
        let mut retired = Vec::new();
        let mut state = self.lock();
        let idle: Vec<_> = state
            .order
            .iter()
            .filter(|(_, key)| {
                state
                    .lru
                    .get(*key)
                    .is_some_and(|e| Arc::strong_count(&e.base) == 1)
            })
            .map(|(&tick, _)| tick)
            .collect();
        for tick in idle {
            let key = state.order.remove(&tick).unwrap();
            let old = state.lru.remove(&key).unwrap();
            state.used_bytes -= old.base.heap_bytes();
            retired.push(old.base);
        }
        state.weak.retain(|_, w| w.strong_count() > 0);
        drop(state);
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
                    return Ok((base, MarketLoadOrigin::Hit));
                }
                if let Some(base) = state.weak.get(&key).and_then(Weak::upgrade) {
                    drop(state);
                    drop(retired);
                    return Ok((base, MarketLoadOrigin::Hit));
                }
                if let Some(base) = state.find_superset_hit(&key) {
                    drop(state);
                    drop(retired);
                    return Ok((base, MarketLoadOrigin::Hit));
                }
                if let Some(existing) = state.find_covering_flight(&key) {
                    drop(state);
                    drop(retired);
                    if let Some(base) = existing.wait(stop, admission)? {
                        return Ok((base, MarketLoadOrigin::SingleFlightShared));
                    }
                    continue;
                }
                let created = Arc::new(MarketFlight::new());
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
                    if state.manifest_id.as_deref() == Some(base.manifest_id()) {
                        state.insert_lru(key.clone(), Arc::clone(&base), &mut retired);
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
                    return Ok((base, MarketLoadOrigin::Miss));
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
                .filter(|(_, origin)| *origin == MarketLoadOrigin::Miss)
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|(_, origin)| *origin == MarketLoadOrigin::SingleFlightShared)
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
        assert_eq!(sub_origin, MarketLoadOrigin::Hit);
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
        assert_eq!(origin, MarketLoadOrigin::Miss);
        assert_eq!(loads.load(Ordering::SeqCst), 3);

        // Changing manifest_id invalidates old cache generation.
        let id = SecurityId::new("600000", Exchange::Sse).unwrap();
        let new_price: Decimal = "10.50".parse().unwrap();
        let mut by_year = BTreeMap::<i32, Vec<DailyBar>>::new();
        for &d in &[d1, d2, d3] {
            by_year.entry(d.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: d,
                pre_close: new_price,
                open: new_price,
                high: new_price,
                low: new_price,
                close: new_price,
                volume: 1000,
                amount: new_price * Decimal::from(1000),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
        }
        store.publish_market_tables(&[], &by_year, true).unwrap();
        let w2 = MarketSnapshotBase::resolve_window(&store, d1, d3, 0).unwrap();
        let (manifest2, f2, l2) = (w2.manifest_id, w2.first_date, w2.last_date);
        assert_ne!(manifest2, manifest1);
        let (new_base, new_origin) = cache
            .get_or_load(
                MarketSnapshotKey {
                    manifest_id: manifest2,
                    first_date: f2,
                    last_date: l2,
                },
                None,
                &stop,
                || {
                    loads.fetch_add(1, Ordering::SeqCst);
                    MarketSnapshotBase::load_range(&store, f2, l2)
                        .map_err(|e| ProtoError::Config(e.to_string()))
                },
            )
            .unwrap();
        assert_eq!(new_origin, MarketLoadOrigin::Miss);
        assert!(!Arc::ptr_eq(&taken_over, &new_base));
        assert_eq!(cache.len(), 1);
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
        assert_eq!(origin, MarketLoadOrigin::Miss);
        // Drop active reference so market entry becomes idle too, then enforce pool cap.
        drop(_loaded);
        kernel.enforce_shared_cache_budget(base_bytes);
        assert_eq!(panel_cache.len(), 0);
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
                .filter(|(_, o)| *o == MarketLoadOrigin::Miss)
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|(_, o)| *o == MarketLoadOrigin::SingleFlightShared)
                .count(),
            3
        );
    }
}
