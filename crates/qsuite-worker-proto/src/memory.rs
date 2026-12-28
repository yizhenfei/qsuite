use std::{
    path::Path,
    sync::{
        Condvar, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

const MIB: u64 = 1024 * 1024;

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct MiningMemoryStats {
    pub available_mb: Option<u64>,
    pub low_water_mb: Option<u64>,
    pub pressure_events: u64,
    pub active_rounds: usize,
    pub round_limit: usize,
    pub wait_ms: u64,
    pub pressure: u8,
}

#[derive(Clone, Copy)]
struct Capacity {
    total: u64,
    available: u64,
}

impl Capacity {
    fn host(source: &str) -> Option<Self> {
        let bytes = |name: &str| {
            let mut parts = source
                .lines()
                .find_map(|line| line.strip_prefix(name))?
                .split_whitespace();
            let value = parts.next()?.parse::<u64>().ok()?.checked_mul(1024)?;
            (parts.next() == Some("kB")).then_some(value)
        };
        let total = bytes("MemTotal:")?;
        (total > 0).then_some(Self {
            total,
            available: bytes("MemAvailable:")?.min(total),
        })
    }

    fn constrain(&mut self, limit: &str, current: &str, stat: &str) {
        if let (Ok(limit), Ok(used)) = (limit.trim().parse::<u64>(), current.trim().parse::<u64>())
            && limit > 0
        {
            // Exclude reclaimable `inactive_file` from `memory.current` to match MemAvailable.
            let inactive = stat
                .lines()
                .find_map(|l| l.strip_prefix("inactive_file ")?.trim().parse::<u64>().ok())
                .unwrap_or_default();
            let used = used.saturating_sub(inactive);
            self.total = self.total.min(limit);
            self.available = self.available.min(limit.saturating_sub(used));
        }
    }

    fn read() -> Option<Self> {
        if !cfg!(target_os = "linux") {
            return None;
        }
        let mut cap = Self::host(&std::fs::read_to_string("/proc/meminfo").ok()?)?;
        let groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
        for (base, limit_file, used_file, v1) in [
            ("/sys/fs/cgroup", "memory.max", "memory.current", false),
            (
                "/sys/fs/cgroup/memory",
                "memory.limit_in_bytes",
                "memory.usage_in_bytes",
                true,
            ),
        ] {
            let relative = groups
                .lines()
                .find_map(|s| {
                    let mut fields = s.splitn(3, ':');
                    fields.next()?;
                    let controllers = fields.next()?;
                    let matches = if v1 {
                        controllers.split(',').any(|v| v == "memory")
                    } else {
                        controllers.is_empty()
                    };
                    matches
                        .then(|| fields.next())?
                        .map(|s| s.trim_start_matches('/'))
                })
                .unwrap_or("");
            let base = Path::new(base);
            let path = Path::new(relative);
            let mut dir = if path
                .components()
                .all(|c| matches!(c, std::path::Component::Normal(_)))
            {
                base.join(path)
            } else {
                base.to_owned()
            };
            loop {
                if let Ok(limit) = std::fs::read_to_string(dir.join(limit_file))
                    && let Ok(bytes) = limit.trim().parse::<u64>()
                {
                    cap.total = cap.total.min(bytes);
                    if let Ok(used) = std::fs::read_to_string(dir.join(used_file)) {
                        let stat =
                            std::fs::read_to_string(dir.join("memory.stat")).unwrap_or_default();
                        cap.constrain(&limit, &used, &stat);
                    }
                }
                if dir == base || !dir.pop() {
                    break;
                }
            }
        }
        Some(cap)
    }

    #[cfg(test)]
    fn level(self, previous: u8) -> u8 {
        let reserve = (self.total / 4).min(6 * 1024 * MIB);
        if self.available < reserve / 2 || (previous == 2 && self.available < reserve) {
            2
        } else if self.available < reserve
            || (previous > 0 && self.available < reserve + reserve * 3 / 4)
        {
            1
        } else {
            0
        }
    }
}

pub(crate) fn linux_memory_mb() -> Option<(u64, u64)> {
    Capacity::read().map(|c| (c.total / MIB, c.available.min(c.total) / MIB))
}

use crate::{ProtoError, WorkerHello, WorkerTelemetry};
use qsuite_data_engine::{DataEngineError, LoadAdmission, LoadKey, LoadPlan, ManifestId};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Instant,
};

#[derive(Default)]
struct AdmissionState {
    memory_waiters: HashMap<u64, Arc<AtomicU64>>,
    flight_waiters: HashMap<u64, Arc<AtomicU64>>,
    reserved: u64,
    flights: HashSet<LoadKey>,
    executing: usize,
    waiting: usize,
    flight_waiting: usize,
    hits: u64,
    requests: u64,
}
impl AdmissionState {
    // A detached reservation can still be released when every admission
    // is waiting (on memory or an in-flight key). Read live balances under
    // the same lock as Reservation::drop so deadlock detection sees bytes
    // held by both waiter sets without reporting flight waiters as memory waits.
    fn waiting_bytes(&self) -> u64 {
        self.memory_waiters
            .values()
            .chain(self.flight_waiters.values())
            .map(|bytes| bytes.load(Ordering::Relaxed))
            .sum()
    }
}
pub(crate) struct CombineSlotGuard {
    total: usize,
    used: std::sync::atomic::AtomicUsize,
}
impl CombineSlotGuard {
    pub(crate) fn new(total: usize) -> Self {
        Self {
            total: total.max(1),
            used: std::sync::atomic::AtomicUsize::new(0),
        }
    }
    pub(crate) fn try_acquire(self: &Arc<Self>) -> Option<CombineSlotLease> {
        loop {
            let current = self.used.load(Ordering::Acquire);
            if current >= self.total {
                return None;
            }
            if self
                .used
                .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(CombineSlotLease(self.clone()));
            }
        }
    }
    pub(crate) fn total(&self) -> usize {
        self.total
    }
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}
pub(crate) struct CombineSlotLease(Arc<CombineSlotGuard>);
impl Drop for CombineSlotLease {
    fn drop(&mut self) {
        self.0.used.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Default)]
struct ScratchState {
    next_id: u64,
    active_leases: HashMap<u64, (u64, u64)>,
}
impl ScratchState {
    fn totals(&self) -> (u64, u64) {
        let mut reserved = 0u64;
        let mut written = 0u64;
        for &(r, w) in self.active_leases.values() {
            reserved = reserved.saturating_add(r);
            written = written.saturating_add(w.min(r));
        }
        (reserved, written)
    }
}
type ScratchProbeFn =
    Box<dyn Fn(&Path) -> Option<qsuite_combine::ScratchVolumeStats> + Send + Sync>;

pub(crate) struct ScratchDiskGuard {
    dir: std::path::PathBuf,
    configured_reserve_bytes: Option<u64>,
    state: Arc<Mutex<ScratchState>>,
    probe: ScratchProbeFn,
}
impl ScratchDiskGuard {
    pub(crate) fn new(dir: std::path::PathBuf, configured_reserve_bytes: Option<u64>) -> Self {
        Self {
            dir,
            configured_reserve_bytes,
            state: Arc::default(),
            probe: Box::new(qsuite_combine::probe_scratch_volume),
        }
    }
    #[cfg(test)]
    pub(crate) fn with_probe(
        configured_reserve_bytes: Option<u64>,
        probe: impl Fn(&Path) -> Option<qsuite_combine::ScratchVolumeStats> + Send + Sync + 'static,
    ) -> Self {
        Self {
            dir: qsuite_combine::default_scratch_dir(),
            configured_reserve_bytes,
            state: Arc::default(),
            probe: Box::new(probe),
        }
    }
    pub(crate) fn report(&self, t: &mut WorkerTelemetry) {
        let (reserved, written) = self
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .totals();
        t.scratch_reserved_bytes = reserved;
        t.scratch_written_bytes = written;
        if let Some(stats) = (self.probe)(&self.dir) {
            t.scratch_volume_id = Some(stats.volume_id);
            t.scratch_total_bytes = stats.total_bytes;
            t.scratch_available_bytes = stats.available_bytes;
            t.scratch_reserve_bytes = qsuite_combine::scratch_reserve_bytes(
                stats.total_bytes,
                self.configured_reserve_bytes,
            );
            t.scratch_probe_ok = true;
        } else {
            t.scratch_probe_ok = false;
        }
    }
}
struct WorkerScratchLease {
    id: u64,
    state: Arc<Mutex<ScratchState>>,
}
impl qsuite_combine::ScratchLease for WorkerScratchLease {
    fn record_high_water(&self, bytes: u64) {
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((reserved, written)) = st.active_leases.get_mut(&self.id) {
            *written = (*written).max(bytes).min(*reserved);
        }
    }
}
impl Drop for WorkerScratchLease {
    fn drop(&mut self) {
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        st.active_leases.remove(&self.id);
    }
}
impl qsuite_combine::ScratchAdmission for ScratchDiskGuard {
    fn reserve(
        &self,
        logical_bytes: u64,
        required_bytes: u64,
    ) -> Result<Box<dyn qsuite_combine::ScratchLease>, qsuite_combine::CombineError> {
        let Some(stats) = (self.probe)(&self.dir) else {
            return Err(qsuite_combine::CombineError::Data(
                "scratch volume probe failed".into(),
            ));
        };
        let reserve =
            qsuite_combine::scratch_reserve_bytes(stats.total_bytes, self.configured_reserve_bytes);
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let (total_reserved, total_written) = st.totals();
        let unwritten = total_reserved.saturating_sub(total_written);
        let current_budget = stats
            .available_bytes
            .saturating_sub(reserve)
            .saturating_sub(unwritten);
        let idle_budget = stats
            .available_bytes
            .saturating_add(total_written)
            .saturating_sub(reserve)
            .min(stats.total_bytes.saturating_sub(reserve));
        if required_bytes <= current_budget {
            st.next_id = st.next_id.wrapping_add(1);
            let id = st.next_id;
            st.active_leases.insert(id, (required_bytes, 0));
            return Ok(Box::new(WorkerScratchLease {
                id,
                state: self.state.clone(),
            }));
        }
        if required_bytes <= idle_budget && !st.active_leases.is_empty() {
            return Err(qsuite_combine::CombineError::ScratchBusy(format!(
                "logical_bytes={logical_bytes} required_bytes={required_bytes} \
                 current_budget_bytes={current_budget} idle_budget_bytes={idle_budget} \
                 reserve_bytes={reserve} active_leases={}",
                st.active_leases.len()
            )));
        }
        Err(qsuite_combine::CombineError::InsufficientScratch(format!(
            "logical_bytes={logical_bytes} required_bytes={required_bytes} \
             available_bytes={} idle_budget_bytes={idle_budget} total_bytes={} reserve_bytes={reserve}",
            stats.available_bytes, stats.total_bytes
        )))
    }
}

pub struct IncrementalMemoryGuard {
    state: Mutex<AdmissionState>,
    wake: Condvar,
    safe_static: u64,
    headroom: u64,
    sample: Box<dyn Fn() -> (u64, u64) + Send + Sync>,
    evict: Box<dyn Fn() + Send + Sync>,
    last_resort: Option<Box<dyn Fn() + Send + Sync>>,
    combine_slots: Arc<CombineSlotGuard>,
    scratch: Arc<ScratchDiskGuard>,
}
struct Reservation {
    owner_bytes: Arc<AtomicU64>,
    guard: Arc<IncrementalMemoryGuard>,
    plan: LoadPlan,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let mut state = self.guard.lock_state();
        state.reserved -= self.plan.peak_bytes;
        self.owner_bytes
            .fetch_sub(self.plan.peak_bytes, Ordering::Relaxed);
        for key in &self.plan.missing {
            state.flights.remove(key);
        }
        self.guard.wake.notify_all();
    }
}
pub(crate) struct ChunkAdmission {
    req_id: u64,
    guard: Arc<IncrementalMemoryGuard>,
    stop: Arc<AtomicBool>,
    drain: Arc<AtomicBool>,
    pub(crate) manifest: Option<String>,
    // Many pool threads may open sessions for one request. Only one can
    // transition that request between executing and waiting at a time.
    acquisition: Mutex<()>,
    // Includes entry, data loads and private scratch. Updated under the guard mutex.
    owned: Arc<AtomicU64>,
    peak_owned: AtomicU64,
    entry_reserved: AtomicU64,
    field_cache_hits: AtomicU64,
    field_cache_requests: AtomicU64,
    pub(crate) failure: Mutex<Option<ProtoError>>,
    pub(crate) wait: Mutex<Duration>,
    pub(crate) prepare: Mutex<Duration>,
}
impl Drop for ChunkAdmission {
    fn drop(&mut self) {
        self.guard.lock_state().executing -= 1;
        self.guard.wake.notify_all();
    }
}
impl IncrementalMemoryGuard {
    pub fn new(hello: &WorkerHello, evict: impl Fn() + Send + Sync + 'static) -> Self {
        let scratch = (hello.memory_limit_mb / 32).clamp(64, 1024);
        let configured_reserve =
            (hello.scratch_reserve_bytes > 0).then_some(hello.scratch_reserve_bytes);
        Self {
            state: Mutex::default(),
            wake: Condvar::new(),
            safe_static: hello.memory_limit_mb.saturating_sub(scratch) * MIB,
            headroom: (crate::system_reserve_mb(hello.kind, hello.total_memory_mb) + scratch) * MIB,
            sample: Box::new(|| {
                (
                    crate::process_rss_mb() * MIB,
                    crate::detect_available_memory_mb() * MIB,
                )
            }),
            evict: Box::new(evict),
            last_resort: None,
            combine_slots: Arc::new(CombineSlotGuard::new(hello.combine_slots)),
            scratch: Arc::new(ScratchDiskGuard::new(
                qsuite_combine::default_scratch_dir(),
                configured_reserve,
            )),
        }
    }
    pub(crate) fn try_acquire_combine_slot(&self) -> Option<CombineSlotLease> {
        self.combine_slots.try_acquire()
    }
    pub(crate) fn scratch_admission(&self) -> Arc<ScratchDiskGuard> {
        self.scratch.clone()
    }
    pub(crate) fn safe_limit_bytes(&self) -> u64 {
        self.safe_static
    }
    pub(crate) fn memory_pressure(&self) -> bool {
        let (rss, safe) = self.limits();
        let state = self.lock_state();
        self.pressured(rss, safe, state.reserved)
    }
    pub fn local_default(evict: impl Fn() + Send + Sync + 'static) -> Self {
        let total = crate::detect_total_memory_mb().max(512);
        let limit = total.saturating_mul(4) / 5;
        let scratch = (limit / 32).clamp(64, 1024);
        Self {
            state: Mutex::default(),
            wake: Condvar::new(),
            safe_static: limit.saturating_sub(scratch) * MIB,
            headroom: (crate::system_reserve_mb(crate::WorkerKind::Local, total) + scratch) * MIB,
            sample: Box::new(move || (crate::process_rss_mb() * MIB, limit * MIB)),
            evict: Box::new(evict),
            last_resort: None,
            combine_slots: Arc::new(CombineSlotGuard::new(1)),
            scratch: Arc::new(ScratchDiskGuard::new(
                qsuite_combine::default_scratch_dir(),
                None,
            )),
        }
    }
    pub(crate) fn with_last_resort(mut self, evict: impl Fn() + Send + Sync + 'static) -> Self {
        self.last_resort = Some(Box::new(evict));
        self
    }
    #[cfg(test)]
    pub(crate) fn with_scratch_for_test(mut self, scratch: Arc<ScratchDiskGuard>) -> Self {
        self.scratch = scratch;
        self
    }
    #[cfg(test)]
    pub(crate) fn test_tight_512m_guard() -> Arc<IncrementalMemoryGuard> {
        Arc::new(Self {
            state: Mutex::default(),
            wake: Condvar::new(),
            safe_static: 448 * MIB,
            headroom: 64 * MIB,
            sample: Box::new(|| (43 * MIB, 512 * MIB)),
            evict: Box::new(|| {}),
            last_resort: None,
            combine_slots: Arc::new(CombineSlotGuard::new(1)),
            scratch: Arc::new(ScratchDiskGuard::new(
                qsuite_combine::default_scratch_dir(),
                None,
            )),
        })
    }
    #[cfg(all(test, feature = "backtest"))]
    pub(crate) fn run_evict_for_test(&self) {
        (self.evict)();
    }
    #[cfg(all(test, feature = "backtest"))]
    pub(crate) fn run_last_resort_for_test(&self) {
        if let Some(evict) = &self.last_resort {
            evict();
        }
    }
    fn lock_state(&self) -> MutexGuard<'_, AdmissionState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
    fn limits(&self) -> (u64, u64) {
        let (rss, avail) = (self.sample)();
        (
            rss,
            self.safe_static
                .min(rss.saturating_add(avail.saturating_sub(self.headroom))),
        )
    }
    pub fn wake_waiters(&self) {
        self.wake.notify_all();
    }
    pub(crate) fn enter(
        self: &Arc<Self>,
        req_id: u64,
        stop: Arc<AtomicBool>,
        drain: Arc<AtomicBool>,
        manifest: Option<String>,
    ) -> Arc<ChunkAdmission> {
        self.lock_state().executing += 1;
        Arc::new(ChunkAdmission {
            req_id,
            guard: self.clone(),
            stop,
            drain,
            manifest,
            acquisition: Mutex::default(),
            owned: Arc::default(),
            peak_owned: AtomicU64::new(0),
            entry_reserved: AtomicU64::new(0),
            field_cache_hits: AtomicU64::new(0),
            field_cache_requests: AtomicU64::new(0),
            failure: Mutex::default(),
            wait: Mutex::default(),
            prepare: Mutex::default(),
        })
    }
    fn pressured(&self, rss: u64, safe: u64, reserved: u64) -> bool {
        rss.saturating_add(reserved) >= safe.saturating_sub(safe / 10)
            || safe.saturating_sub(rss) < self.safe_static / 32
    }
    pub(crate) fn report(&self, t: &mut WorkerTelemetry) {
        let (rss, safe) = self.limits();
        let state = self.lock_state();
        t.memory_used_mb = rss / MIB;
        t.memory_safe_limit_mb = safe / MIB;
        t.memory_reserved_mb = state.reserved.div_ceil(MIB);
        t.cache_hits = state.hits;
        t.cache_requests = state.requests;
        t.memory_pressure = self.pressured(rss, safe, state.reserved);
        if state.waiting > 0 {
            t.wait_reason = Some("memory".into());
            t.memory_waiters.extend(state.memory_waiters.keys());
        }
        t.inflight_chunks = state.executing + state.waiting + state.flight_waiting;
        t.combine_slots_total = self.combine_slots.total();
        t.combine_slots_used = self.combine_slots.used();
        t.non_reclaimable_baseline_mb = t
            .memory_used_mb
            .saturating_sub(t.reclaimable_cache_mb)
            .saturating_sub(t.memory_reserved_mb);
        self.scratch.report(t);
    }
}
impl ChunkAdmission {
    pub(crate) fn peak_reserved_bytes(&self) -> u64 {
        self.peak_owned.load(Ordering::Relaxed)
    }
    pub(crate) fn field_cache_counts(&self) -> (u64, u64) {
        (
            self.field_cache_hits.load(Ordering::Relaxed),
            self.field_cache_requests.load(Ordering::Relaxed),
        )
    }
    pub(crate) fn guard(&self) -> &Arc<IncrementalMemoryGuard> {
        &self.guard
    }
    pub(crate) fn memory_pressure(&self) -> bool {
        let (rss, safe) = self.guard.limits();
        self.guard
            .pressured(rss, safe, self.guard.lock_state().reserved)
    }
    fn acquire(&self, plan: &mut dyn FnMut() -> LoadPlan) -> Result<Reservation, ProtoError> {
        // Drop this lock before returning the reservation. Loading, use and
        // release of different fields can still overlap within this chunk.
        let _acquiring = self.acquisition.lock().unwrap_or_else(|p| p.into_inner());
        let g = &self.guard;
        let mut state = g.lock_state();
        let mut evicted = false;
        let mut last_resort = g.last_resort.as_ref();
        let mut waited = false;
        loop {
            if self.stop.load(Ordering::Acquire) || (waited && self.drain.load(Ordering::Acquire)) {
                return Err(ProtoError::Cancelled);
            }
            let pending = plan();
            let conflict = pending
                .missing
                .iter()
                .any(|key| state.flights.contains(key));
            if !conflict {
                let (rss, safe) = g.limits();
                if rss
                    .saturating_add(state.reserved)
                    .saturating_add(pending.peak_bytes)
                    <= safe
                {
                    state.reserved += pending.peak_bytes;
                    let previous = self.owned.fetch_add(pending.peak_bytes, Ordering::Relaxed);
                    self.peak_owned
                        .fetch_max(previous + pending.peak_bytes, Ordering::Relaxed);
                    state.flights.extend(pending.missing.iter().cloned());
                    let reqs = pending.requests as u64;
                    let hits = pending.requests.saturating_sub(pending.missing.len()) as u64;
                    state.requests += reqs;
                    state.hits += hits;
                    self.field_cache_requests.fetch_add(reqs, Ordering::Relaxed);
                    self.field_cache_hits.fetch_add(hits, Ordering::Relaxed);
                    return Ok(Reservation {
                        owner_bytes: self.owned.clone(),
                        guard: g.clone(),
                        plan: pending,
                    });
                }
                if !evicted {
                    drop(state);
                    (g.evict)();
                    state = g.lock_state();
                    evicted = true;
                    continue;
                }
                let owned = self.owned.load(Ordering::Relaxed);
                let peers = state.reserved.saturating_sub(owned);
                // Only a reservation owner can break a cycle by returning.
                let stalled = state.executing == 1
                    && (state.waiting == 0 || waited)
                    && (peers == 0 || (owned > 0 && peers == state.waiting_bytes()));
                // A peer may need this very pool slot before it can release
                // its reservation. Yield to the scheduler instead of parking
                // every thread behind an executing (but queued) peer.
                if stalled || qsuite_eval::ComputePool::is_worker_thread() {
                    if stalled
                        && peers == 0
                        && let Some(evict) = last_resort.take()
                    {
                        drop(state);
                        evict();
                        state = g.lock_state();
                        continue;
                    }
                    let msg = format!(
                        "rss={} MiB, missing peak={} MiB, safe={} MiB",
                        rss / MIB,
                        pending.peak_bytes.div_ceil(MIB),
                        safe / MIB
                    );
                    if !stalled || peers > 0 {
                        return Err(ProtoError::ResourceBusy(msg));
                    }
                    return Err(ProtoError::InsufficientMemory(msg));
                }
            }
            if self.drain.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let memory_wait_start = (!conflict).then(Instant::now);
            state.executing -= 1;
            if conflict {
                state.flight_waiting += 1;
                state.flight_waiters.insert(self.req_id, self.owned.clone());
                g.wake.notify_all();
            } else {
                state.waiting += 1;
                state.memory_waiters.insert(self.req_id, self.owned.clone());
            }
            waited = true;
            state = g
                .wake
                .wait_timeout(state, Duration::from_millis(50))
                .unwrap_or_else(|p| p.into_inner())
                .0;
            if conflict {
                state.flight_waiting -= 1;
                state.flight_waiters.remove(&self.req_id);
            } else {
                state.waiting -= 1;
                state.memory_waiters.remove(&self.req_id);
            }
            state.executing += 1;
            if let Some(start) = memory_wait_start {
                *self.wait.lock().unwrap() += start.elapsed();
            }
            evicted = false;
        }
    }
    #[cfg(any(feature = "backtest", test))]
    pub(crate) fn park_for_flight(&self) -> FlightParkGuard<'_> {
        let mut state = self.guard.lock_state();
        let yielded = self.entry_reserved.swap(0, Ordering::Relaxed);
        state.reserved = state.reserved.saturating_sub(yielded);
        self.owned.fetch_sub(yielded, Ordering::Relaxed);
        state.executing -= 1;
        state.flight_waiting += 1;
        self.guard.wake.notify_all();
        FlightParkGuard {
            admission: self,
            yielded,
            active: true,
        }
    }
    pub(crate) fn reserve_entry(
        self: &Arc<Self>,
        bytes: u64,
    ) -> Result<EntryReservation, ProtoError> {
        if bytes > 0 {
            let mut res = self.acquire(&mut || LoadPlan {
                peak_bytes: bytes,
                ..Default::default()
            })?;
            let _state = self.guard.lock_state();
            res.plan.peak_bytes = 0;
            self.entry_reserved.store(bytes, Ordering::Relaxed);
        }
        Ok(EntryReservation {
            admission: self.clone(),
        })
    }
    #[cfg(any(feature = "backtest", test))]
    pub(crate) fn reserve_private(&self, bytes: u64) -> Result<Box<dyn Send>, ProtoError> {
        self.acquire(&mut || LoadPlan {
            peak_bytes: bytes,
            ..Default::default()
        })
        .map(|r| Box::new(r) as Box<dyn Send>)
    }
    fn record(&self, error: ProtoError) -> DataEngineError {
        let msg = error.to_string();
        *self.failure.lock().unwrap() = Some(error);
        DataEngineError::DataError(msg)
    }
}
pub(crate) struct EntryReservation {
    admission: Arc<ChunkAdmission>,
}
impl Drop for EntryReservation {
    fn drop(&mut self) {
        let mut state = self.admission.guard.lock_state();
        let held = self.admission.entry_reserved.swap(0, Ordering::Relaxed);
        state.reserved = state.reserved.saturating_sub(held);
        self.admission.owned.fetch_sub(held, Ordering::Relaxed);
        self.admission.guard.wake.notify_all();
    }
}
#[cfg(any(feature = "backtest", test))]
pub(crate) struct FlightParkGuard<'a> {
    admission: &'a ChunkAdmission,
    yielded: u64,
    active: bool,
}
#[cfg(any(feature = "backtest", test))]
impl FlightParkGuard<'_> {
    pub(crate) fn resume(mut self) -> Result<(), ProtoError> {
        self.active = false;
        {
            let mut state = self.admission.guard.lock_state();
            state.flight_waiting -= 1;
            state.executing += 1;
            self.admission.guard.wake.notify_all();
        }
        if self.yielded > 0 {
            let mut res = self.admission.acquire(&mut || LoadPlan {
                peak_bytes: self.yielded,
                ..Default::default()
            })?;
            let _state = self.admission.guard.lock_state();
            res.plan.peak_bytes = 0;
            self.admission
                .entry_reserved
                .store(self.yielded, Ordering::Relaxed);
        }
        Ok(())
    }
}
#[cfg(any(feature = "backtest", test))]
impl Drop for FlightParkGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self.admission.guard.lock_state();
        state.flight_waiting -= 1;
        state.executing += 1;
        self.admission.guard.wake.notify_all();
    }
}
impl LoadAdmission for ChunkAdmission {
    fn reserve(
        &self,
        plan: &mut dyn FnMut() -> LoadPlan,
    ) -> Result<Box<dyn Send>, DataEngineError> {
        self.acquire(plan)
            .map(|r| Box::new(r) as Box<dyn Send>)
            .map_err(|e| self.record(e))
    }
    fn prepared(&self, elapsed: Duration) {
        *self.prepare.lock().unwrap() += elapsed;
    }
    fn check_manifest(&self, id: &ManifestId) -> Result<(), DataEngineError> {
        if self
            .manifest
            .as_deref()
            .is_some_and(|expected| expected != id.as_str())
        {
            return Err(self.record(ProtoError::ManifestMismatch(
                "market snapshot changed".into(),
            )));
        }
        Ok(())
    }
    fn expected_manifest_id(&self) -> Option<&str> {
        self.manifest.as_deref()
    }
    fn report_manifest_error(&self, detail: String) -> DataEngineError {
        self.record(ProtoError::ManifestMismatch(detail))
    }
}
#[cfg(test)]
mod admission_tests {
    use super::*;
    use qsuite_data_engine::{AssetAxis, TimePartition};
    use std::sync::atomic::AtomicUsize;
    const GB: u64 = 1024 * MIB;
    fn guard(evictions: Arc<AtomicUsize>) -> Arc<IncrementalMemoryGuard> {
        Arc::new(IncrementalMemoryGuard {
            state: Mutex::default(),
            wake: Condvar::new(),
            safe_static: 28 * GB,
            headroom: 2 * GB,
            sample: Box::new(|| (20 * GB, 8 * GB)),
            evict: Box::new(move || {
                evictions.fetch_add(1, Ordering::Relaxed);
            }),
            last_resort: None,
            combine_slots: Arc::new(CombineSlotGuard::new(1)),
            scratch: Arc::new(ScratchDiskGuard::new(
                qsuite_combine::default_scratch_dir(),
                None,
            )),
        })
    }
    fn chunk(g: &Arc<IncrementalMemoryGuard>) -> Arc<ChunkAdmission> {
        g.enter(0, Arc::default(), Arc::default(), None)
    }
    #[test]
    fn pressure_reduces_capacity_and_recovers() {
        use qsuite_data_engine::SharedDataEngine;
        use qsuite_eval::{ComputePool, DedupPanelCache};
        let mut g = guard(Arc::default());
        let kernel = crate::ComputeKernel::new(
            Arc::new(SharedDataEngine::new(qsuite_store::DataStore::new(
                "unused",
            ))),
            Arc::new(ComputePool::new(4)),
            Arc::new(DedupPanelCache::new(0)),
        )
        .with_shared_cache_budget(8192);
        Arc::get_mut(&mut g).unwrap().sample = Box::new(|| (20 * GB, 2 * GB));
        let pressured = kernel.report(&g);
        assert!(pressured.memory_pressure);
        assert!(kernel.cache_pressure(Some(&chunk(&g))));
        #[cfg(feature = "backtest")]
        assert_eq!(kernel.backtest_budget(Some(&chunk(&g))), 4096);
        let mut released = None;
        kernel.release_after_session(Some(&chunk(&g)), false, |pressure| {
            released = Some(pressure)
        });
        assert_eq!(released, Some(true));
        assert_eq!(pressured.effective_threads, 2);
        assert_eq!(kernel.pool.effective_threads(), 2);
        Arc::get_mut(&mut g).unwrap().sample = Box::new(|| (20 * GB, 15 * GB));
        let normal = kernel.report(&g);
        assert!(!normal.memory_pressure);
        #[cfg(feature = "backtest")]
        assert_eq!(kernel.backtest_budget(Some(&chunk(&g))), 8192);
        assert!(!kernel.cache_pressure(Some(&chunk(&g))));
        kernel.release_after_session(Some(&chunk(&g)), false, |_| {
            panic!("inspect retains idle data")
        });
        assert_eq!(normal.memory_safe_limit_mb, 28 * 1024);
        assert_eq!(normal.effective_threads, 4);
    }
    fn wait(g: &IncrementalMemoryGuard) {
        let start = Instant::now();
        while g.lock_state().waiting == 0 {
            assert!(start.elapsed() < Duration::from_secs(2));
            std::thread::yield_now();
        }
    }
    fn wait_flight(g: &IncrementalMemoryGuard, expected: usize) {
        let start = Instant::now();
        while g.lock_state().flight_waiting < expected {
            assert!(start.elapsed() < Duration::from_secs(2));
            std::thread::yield_now();
        }
    }
    fn key() -> LoadKey {
        LoadKey::Base(
            ManifestId::digest(b"snapshot"),
            AssetAxis::Stock,
            TimePartition::Year(2025),
        )
    }
    #[test]
    fn peak_counts_only_overlapping_reservations_of_one_admission() {
        let g = guard(Arc::default());
        let c = chunk(&g);
        let peer = g.enter(1, Arc::default(), Arc::default(), None);
        let other = peer.reserve_private(GB).unwrap();
        let entry = c.reserve_entry(GB).unwrap();
        let load = c
            .reserve(&mut || LoadPlan {
                peak_bytes: 2 * GB,
                missing: vec![key()],
                requests: 1,
            })
            .unwrap();
        let scratch = c.reserve_private(GB + 7).unwrap();
        assert_eq!(c.peak_reserved_bytes(), 4 * GB + 7);
        assert_eq!(peer.peak_reserved_bytes(), GB);
        drop((load, scratch, other, peer));
        drop(c.reserve_private(3 * GB).unwrap());
        assert!(matches!(
            c.reserve_private(6 * GB),
            Err(ProtoError::InsufficientMemory(_))
        ));
        drop(entry);
        assert_eq!(g.lock_state().reserved, 0);
        assert_eq!(c.peak_reserved_bytes(), 4 * GB + 7);
        assert_eq!(chunk(&g).peak_reserved_bytes(), 0);
    }

    #[test]
    fn cached_increment_and_idle_rejection() {
        let evictions = Arc::new(AtomicUsize::new(0));
        let g = guard(evictions.clone());
        let c = chunk(&g);
        let held = c
            .acquire(&mut || LoadPlan {
                peak_bytes: 12 * GB - 10 * GB,
                missing: vec![key()],
                requests: 2,
            })
            .unwrap();
        assert_eq!(g.lock_state().reserved, 2 * GB);
        assert_eq!(g.lock_state().hits, 1);
        drop(held);
        assert!(matches!(
            c.reserve_private(7 * GB),
            Err(ProtoError::InsufficientMemory(_))
        ));
        assert_eq!(evictions.load(Ordering::Relaxed), 1);
    }
    #[test]
    fn memory_admission_rechecks_before_and_after_last_resort() {
        for (reclaimed, expected, allowed) in [(4, 1, true), (2, 2, true), (0, 2, false)] {
            let mut g = guard(Arc::default());
            let calls = Arc::new(AtomicUsize::new(0));
            let reads = calls.clone();
            let normal = calls.clone();
            let final_evict = calls.clone();
            let config = Arc::get_mut(&mut g).unwrap();
            config.sample = Box::new(move || {
                let freed = reads.load(Ordering::Relaxed) as u64 * reclaimed;
                ((26 - freed) * GB, 16 * GB)
            });
            config.evict = Box::new(move || {
                assert_eq!(normal.fetch_add(1, Ordering::Relaxed), 0);
            });
            config.last_resort = Some(Box::new(move || {
                assert_eq!(final_evict.fetch_add(1, Ordering::Relaxed), 1);
            }));
            let request = chunk(&g);
            let held = request.reserve_private(5 * GB);
            if allowed {
                assert!(held.is_ok());
                assert_eq!(g.lock_state().reserved, 5 * GB);
            } else {
                assert!(matches!(held, Err(ProtoError::InsufficientMemory(_))));
            }
            assert_eq!(calls.load(Ordering::Relaxed), expected);
            drop(held);
            assert_eq!(g.lock_state().reserved, 0);
        }
    }
    #[test]
    fn memory_admission_rejects_impossible_requests_when_all_peers_are_waiting() {
        let g = guard(Arc::default());
        let (tx, rx) = std::sync::mpsc::channel();
        let requests = [chunk(&g), g.enter(1, Arc::default(), Arc::default(), None)];
        let stops = requests.each_ref().map(|c| c.stop.clone());
        std::thread::scope(|scope| {
            for r in requests {
                let tx = tx.clone();
                scope.spawn(move || {
                    let result = r.reserve_private(7 * GB);
                    tx.send(matches!(result, Err(ProtoError::InsufficientMemory(_))))
                        .unwrap();
                });
            }
            let completed = (0..2).all(|_| rx.recv_timeout(Duration::from_secs(2)) == Ok(true));
            for stop in stops {
                stop.store(true, Ordering::Release);
            }
            g.wake_waiters();
            assert!(completed);
        });
        assert_eq!(g.lock_state().executing, 0);
        assert_eq!(g.lock_state().waiting, 0);
    }

    #[test]
    fn pool_load_yields_to_a_queued_peer_instead_of_blocking_its_only_slot() {
        let g = guard(Arc::default());
        let pool = qsuite_eval::ComputePool::new(1);
        let c = g.enter(17, Arc::default(), Arc::default(), None);
        let peer = g.enter(18, Arc::default(), Arc::default(), None);
        let held = peer.reserve_entry(3 * GB).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let requesting = c.clone();
            let running = scope.spawn(|| {
                pool.evaluate(vec![()], move |_| {
                    tx.send(matches!(
                        requesting.reserve_private(5 * GB),
                        Err(ProtoError::ResourceBusy(_))
                    ))
                    .unwrap();
                })
            });
            let yielded = rx.recv_timeout(Duration::from_secs(2));
            drop((held, peer));
            running.join().unwrap();
            assert_eq!(yielded, Ok(true));
        });
        assert_eq!(g.lock_state().waiting, 0);
        let (alone, _) = pool.evaluate(vec![()], move |_| {
            matches!(
                c.reserve_private(7 * GB),
                Err(ProtoError::InsufficientMemory(_))
            ) && c.reserve_private(5 * GB).is_ok()
        });
        assert_eq!(alone, [true]);
        assert_eq!(g.lock_state().reserved, 0);
    }

    #[test]
    fn parallel_field_loads_wait_as_one_chunk_and_release_on_pressure() {
        // CorrMatrix opens one admitted data session per pool thread. All
        // sessions belong to one request and share the entry reservation.
        let g = guard(Arc::default());
        let detached = chunk(&g).reserve_private(3 * GB).unwrap();
        let c = g.enter(42, Arc::default(), Arc::default(), None);
        let entry = c.reserve_entry(2 * GB).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        const THREADS: usize = 16;
        let ready = std::sync::Barrier::new(THREADS + 1);
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                let (ready, c, tx) = (&ready, c.clone(), tx.clone());
                scope.spawn(move || {
                    ready.wait();
                    let held = c.acquire(&mut || LoadPlan {
                        peak_bytes: 5 * GB,
                        requests: 1,
                        ..Default::default()
                    });
                    tx.send(matches!(held, Err(ProtoError::InsufficientMemory(_))))
                        .unwrap();
                });
            }
            ready.wait();
            wait(&g);
            let mut stats = WorkerTelemetry::default();
            g.report(&mut stats);
            let early = rx.recv_timeout(Duration::from_millis(80));
            drop(detached);
            let completed =
                (0..THREADS).all(|_| rx.recv_timeout(Duration::from_secs(2)) == Ok(true));
            c.stop.store(true, Ordering::Release);
            g.wake_waiters();
            assert_eq!(stats.inflight_chunks, 1);
            assert_eq!(stats.memory_waiters, vec![42]);
            assert_eq!(stats.memory_reserved_mb, 5 * 1024);
            assert_eq!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout));
            assert!(completed);
        });
        assert_eq!(g.lock_state().executing, 1);
        assert_eq!(g.lock_state().waiting, 0);
        assert!(g.lock_state().memory_waiters.is_empty());
        drop((entry, c));
        assert_eq!(g.lock_state().reserved, 0);
        assert_eq!(g.lock_state().executing, 0);
    }

    #[test]
    fn flight_park_allows_leader_last_resort_and_does_not_report_memory_wait() {
        let mut g = guard(Arc::default());
        let last_resort_calls = Arc::new(AtomicUsize::new(0));
        let calls = last_resort_calls.clone();
        Arc::get_mut(&mut g).unwrap().last_resort = Some(Box::new(move || {
            calls.fetch_add(1, Ordering::Relaxed);
        }));
        let leader = chunk(&g);
        let followers = [
            g.enter(1, Arc::default(), Arc::default(), None),
            g.enter(2, Arc::default(), Arc::default(), None),
            g.enter(3, Arc::default(), Arc::default(), None),
        ];
        let _parks: Vec<_> = followers.iter().map(|c| c.park_for_flight()).collect();
        let mut t = WorkerTelemetry::default();
        g.report(&mut t);
        assert_eq!(t.wait_reason, None);
        assert_eq!(t.inflight_chunks, 4);
        assert!(t.memory_waiters.is_empty());
        assert_eq!(g.lock_state().executing, 1);
        assert_eq!(g.lock_state().flight_waiting, 3);
        let res = leader.reserve_private(7 * GB);
        assert!(matches!(res, Err(ProtoError::InsufficientMemory(_))));
        assert_eq!(last_resort_calls.load(Ordering::Relaxed), 1);
        drop(_parks);
        assert_eq!(g.lock_state().executing, 4);
        assert_eq!(g.lock_state().flight_waiting, 0);
    }

    #[test]
    fn flight_park_yields_entry_reservation_and_resumes_without_cascade_oom() {
        let g = IncrementalMemoryGuard::test_tight_512m_guard();
        let leader = g.enter(1, Arc::default(), Arc::default(), None);
        let f1 = g.enter(2, Arc::default(), Arc::default(), None);
        let f2 = g.enter(3, Arc::default(), Arc::default(), None);
        let f3 = g.enter(4, Arc::default(), Arc::default(), None);
        let e_l = leader.reserve_entry(48 * MIB).unwrap();
        let e1 = f1.reserve_entry(48 * MIB).unwrap();
        let e2 = f2.reserve_entry(48 * MIB).unwrap();
        let e3 = f3.reserve_entry(48 * MIB).unwrap();
        assert_eq!(g.lock_state().reserved, 192 * MIB);

        // 3 followers park and yield 144 MiB so leader can reserve 283 MiB (43+48+283=374 <= 448).
        let p1 = f1.park_for_flight();
        let p2 = f2.park_for_flight();
        let p3 = f3.park_for_flight();
        assert_eq!(g.lock_state().reserved, 48 * MIB);
        assert_eq!(g.lock_state().executing, 1);
        assert_eq!(g.lock_state().flight_waiting, 3);

        let shared_load = leader.reserve_private(283 * MIB).unwrap();
        drop(shared_load);

        // Followers resume cleanly once leader releases transient load reservation.
        p1.resume().unwrap();
        p2.resume().unwrap();
        assert_eq!(g.lock_state().reserved, 144 * MIB);
        assert_eq!(leader.peak_reserved_bytes(), 331 * MIB);
        assert_eq!(f1.peak_reserved_bytes(), 48 * MIB);
        // Cancelled follower drops FlightParkGuard without calling resume().
        drop(p3);
        drop(e3);
        drop(e2);
        drop(e1);
        drop(e_l);
        assert_eq!(g.lock_state().reserved, 0);
        assert_eq!(g.lock_state().flight_waiting, 0);
        assert_eq!(g.lock_state().executing, 4);
    }

    #[test]
    fn detached_reservation_releases_before_last_resort() {
        let g = guard(Arc::default());
        let held = chunk(&g).reserve_private(4 * GB).unwrap();
        let other = g.enter(1, Arc::default(), Arc::default(), None);
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| other.reserve_private(4 * GB));
            let start = Instant::now();
            while !waiter.is_finished()
                && g.lock_state().waiting == 0
                && start.elapsed() < Duration::from_secs(1)
            {
                std::thread::yield_now();
            }
            drop(held);
            assert!(waiter.join().unwrap().is_ok());
        });
    }
    fn two_waiters_with_detached_reservation(load: bool, entry_mb: u64) {
        let g = Arc::new(IncrementalMemoryGuard {
            state: Mutex::default(),
            wake: Condvar::new(),
            safe_static: 1024 * MIB,
            headroom: 0,
            sample: Box::new(|| (512 * MIB, 1024 * MIB)),
            evict: Box::new(|| {}),
            last_resort: None,
            combine_slots: Arc::new(CombineSlotGuard::new(1)),
            scratch: Arc::new(ScratchDiskGuard::new(
                qsuite_combine::default_scratch_dir(),
                None,
            )),
        });
        let held = chunk(&g).reserve_private(448 * MIB).unwrap();
        let requests = [2, 3].map(|id| g.enter(id, Arc::default(), Arc::default(), None));
        let entries = requests
            .each_ref()
            .map(|r| r.reserve_entry(entry_mb * MIB).unwrap());
        std::thread::scope(|scope| {
            let workers = requests.each_ref().map(|r| {
                scope.spawn(move || {
                    if load {
                        r.reserve(&mut || LoadPlan {
                            peak_bytes: 128 * MIB,
                            ..Default::default()
                        })
                        .map_err(|_| r.failure.lock().unwrap().take().unwrap())
                    } else {
                        r.reserve_private(128 * MIB)
                    }
                })
            });
            let started = Instant::now();
            while g.lock_state().waiting != 2
                && !workers.iter().any(|w| w.is_finished())
                && started.elapsed() < Duration::from_secs(2)
            {
                std::thread::yield_now();
            }
            std::thread::sleep(Duration::from_millis(160));
            let early = workers.iter().filter(|w| w.is_finished()).count();
            let reserved = g.lock_state().reserved;
            drop(held);
            let results = workers.map(|w| w.join().unwrap());
            assert_eq!(
                early,
                0,
                "errors: {:?}",
                results.each_ref().map(|r| r.as_ref().err())
            );
            assert_eq!(reserved, (448 + entry_mb * 2) * MIB);
            assert!(requests.iter().all(|r| !r.wait.lock().unwrap().is_zero()));
            assert!(results.iter().all(Result::is_ok));
            assert_eq!(g.lock_state().reserved, (256 + entry_mb * 2) * MIB);
        });
        drop(entries);
        assert_eq!(g.lock_state().reserved, 0);
    }

    #[test]
    fn private_waiters_wait_for_detached_reservation() {
        two_waiters_with_detached_reservation(false, 0);
    }

    #[test]
    fn load_waiters_wait_for_detached_reservation() {
        two_waiters_with_detached_reservation(true, 0);
    }

    #[test]
    fn waiters_with_entries_still_wait_for_detached_reservation() {
        two_waiters_with_detached_reservation(true, 32);
    }

    #[test]
    fn blocked_reservation_owners_break_cycle_and_release_capacity() {
        let g = guard(Arc::default());
        let requests = [1, 2].map(|id| g.enter(id, Arc::default(), Arc::default(), None));
        let stops = requests.each_ref().map(|r| r.stop.clone());
        let entries = requests
            .each_ref()
            .map(|r| r.reserve_entry(2 * GB).unwrap());
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            for (r, entry) in requests.into_iter().zip(entries) {
                let tx = tx.clone();
                scope.spawn(move || {
                    let result = r.reserve_private(3 * GB);
                    drop(entry);
                    tx.send(result.map(drop)).unwrap();
                });
            }
            let results = [0, 1].map(|_| rx.recv_timeout(Duration::from_secs(2)));
            for stop in stops {
                stop.store(true, Ordering::Release);
            }
            g.wake_waiters();
            assert_eq!(
                results
                    .iter()
                    .filter(|r| matches!(r, Ok(Err(ProtoError::ResourceBusy(_)))))
                    .count(),
                1
            );
            assert_eq!(
                results.iter().filter(|r| matches!(r, Ok(Ok(())))).count(),
                1
            );
        });
        assert_eq!(g.lock_state().reserved, 0);
    }

    #[test]
    fn concurrent_reservations_release_cancel_and_drain() {
        for action in 0..3 {
            let mut g = guard(Arc::default());
            Arc::get_mut(&mut g).unwrap().last_resort = Some(Box::new(|| {
                panic!("concurrent reservations must wait for release")
            }));
            let c = chunk(&g);
            let held = c.reserve_private(4 * GB).unwrap();
            let other = chunk(&g);
            std::thread::scope(|scope| {
                let waiter = scope.spawn(|| other.reserve_private(4 * GB));
                wait(&g);
                assert_eq!(g.lock_state().reserved, 4 * GB);
                match action {
                    0 => drop(held),
                    1 => other.stop.store(true, Ordering::Release),
                    _ => other.drain.store(true, Ordering::Release),
                }
                g.wake_waiters();
                let result = waiter.join().unwrap();
                if action == 0 {
                    assert!(result.is_ok())
                } else {
                    assert!(matches!(result, Err(ProtoError::Cancelled)))
                }
            });
            assert_eq!(g.lock_state().reserved, 0);
        }
    }
    #[test]
    fn shared_load_rechecks_after_publish_or_failure() {
        for success in [true, false] {
            let g = guard(Arc::default());
            let c = g.enter(1, Arc::default(), Arc::default(), None);
            let cached = AtomicBool::new(false);
            let plan = || {
                if cached.load(Ordering::Acquire) {
                    LoadPlan {
                        requests: 1,
                        ..Default::default()
                    }
                } else {
                    LoadPlan {
                        peak_bytes: 2 * GB,
                        missing: vec![key()],
                        requests: 1,
                    }
                }
            };
            let leader = c.acquire(&mut { plan }).unwrap();
            let other = g.enter(2, Arc::default(), Arc::default(), None);
            std::thread::scope(|scope| {
                let waiter = scope.spawn(|| other.acquire(&mut { plan }).unwrap());
                wait_flight(&g, 1);
                let mut stats = WorkerTelemetry::default();
                g.report(&mut stats);
                assert_eq!(stats.wait_reason, None);
                assert!(stats.memory_waiters.is_empty());
                assert_eq!(stats.inflight_chunks, 2);
                assert_eq!(g.lock_state().waiting, 0);
                assert!(g.lock_state().memory_waiters.is_empty());
                assert!(g.lock_state().flight_waiters.contains_key(&2));
                assert_eq!(g.lock_state().reserved, 2 * GB);
                cached.store(success, Ordering::Release);
                drop(leader);
                let _second = waiter.join().unwrap();
                assert_eq!(g.lock_state().reserved, if success { 0 } else { 2 * GB });
                assert!(other.wait.lock().unwrap().is_zero());
            });
            assert!(g.lock_state().flights.is_empty());
            assert_eq!(g.lock_state().flight_waiting, 0);
            assert!(g.lock_state().flight_waiters.is_empty());
        }
    }

    #[test]
    fn single_flight_conflict_tracks_flight_waiting_not_memory_wait() {
        let g = guard(Arc::default());
        let cached = AtomicBool::new(false);
        let plan = || {
            if cached.load(Ordering::Acquire) {
                LoadPlan {
                    requests: 1,
                    ..Default::default()
                }
            } else {
                LoadPlan {
                    peak_bytes: GB,
                    missing: vec![key()],
                    requests: 1,
                }
            }
        };
        let leader = g.enter(2681, Arc::default(), Arc::default(), None);
        let followers =
            [2678, 2679, 2680].map(|id| g.enter(id, Arc::default(), Arc::default(), None));
        let held = leader.acquire(&mut { plan }).unwrap();
        std::thread::scope(|scope| {
            let handles = followers.each_ref().map(|f| {
                let plan_ref = &plan;
                scope.spawn(move || f.acquire(&mut { plan_ref }).map(drop))
            });
            wait_flight(&g, 3);
            // Cross at least one 50 ms wait_timeout poll while the flight is held.
            std::thread::sleep(Duration::from_millis(75));
            let mut stats = WorkerTelemetry::default();
            g.report(&mut stats);
            assert_eq!(stats.wait_reason, None);
            assert!(stats.memory_waiters.is_empty());
            assert_eq!(stats.inflight_chunks, 4);
            {
                let state = g.lock_state();
                assert_eq!(state.executing, 1);
                assert_eq!(state.waiting, 0);
                assert_eq!(state.flight_waiting, 3);
                assert!(state.memory_waiters.is_empty());
                assert_eq!(state.flight_waiters.len(), 3);
            }
            cached.store(true, Ordering::Release);
            let cleared = Instant::now();
            drop(held);
            for h in handles {
                assert!(h.join().unwrap().is_ok());
            }
            assert!(cleared.elapsed() < Duration::from_secs(1));
        });
        assert!(followers.iter().all(|f| f.wait.lock().unwrap().is_zero()));
        assert_eq!(g.lock_state().hits, 3);
        assert_eq!(g.lock_state().flight_waiting, 0);
        assert!(g.lock_state().flight_waiters.is_empty());
        assert_eq!(g.lock_state().executing, 4);
    }

    #[test]
    fn single_flight_conflict_supports_cancel_drain_and_leader_last_resort() {
        for action in 0..2 {
            let mut g = guard(Arc::default());
            let last_resort_calls = Arc::new(AtomicUsize::new(0));
            let calls = last_resort_calls.clone();
            Arc::get_mut(&mut g).unwrap().last_resort = Some(Box::new(move || {
                calls.fetch_add(1, Ordering::Relaxed);
            }));
            let leader = g.enter(1, Arc::default(), Arc::default(), None);
            let follower = g.enter(2, Arc::default(), Arc::default(), None);
            let held = leader
                .acquire(&mut || LoadPlan {
                    peak_bytes: 0,
                    missing: vec![key()],
                    requests: 1,
                })
                .unwrap();
            std::thread::scope(|scope| {
                let waiter = scope.spawn(|| {
                    follower.acquire(&mut || LoadPlan {
                        peak_bytes: GB,
                        missing: vec![key()],
                        requests: 1,
                    })
                });
                wait_flight(&g, 1);
                // Follower holds 0 bytes and is flight-waiting, so leader can still run last_resort.
                let res = leader.reserve_private(7 * GB);
                assert!(matches!(res, Err(ProtoError::InsufficientMemory(_))));
                assert_eq!(last_resort_calls.load(Ordering::Relaxed), 1);
                if action == 0 {
                    follower.stop.store(true, Ordering::Release);
                } else {
                    follower.drain.store(true, Ordering::Release);
                }
                g.wake_waiters();
                assert!(matches!(waiter.join().unwrap(), Err(ProtoError::Cancelled)));
            });
            drop(held);
            assert!(follower.wait.lock().unwrap().is_zero());
            assert_eq!(g.lock_state().waiting, 0);
            assert_eq!(g.lock_state().flight_waiting, 0);
            assert!(g.lock_state().flight_waiters.is_empty());
            assert_eq!(g.lock_state().executing, 2);
        }
    }

    #[test]
    fn single_flight_waiter_holding_entry_allows_leader_to_break_cycle() {
        let mut g = guard(Arc::default());
        Arc::get_mut(&mut g).unwrap().safe_static = 25 * GB;
        let leader = g.enter(1, Arc::default(), Arc::default(), None);
        let follower = g.enter(2, Arc::default(), Arc::default(), None);
        let held = leader
            .acquire(&mut || LoadPlan {
                peak_bytes: 2 * GB,
                missing: vec![key()],
                requests: 1,
            })
            .unwrap();
        let entry = follower.reserve_entry(2 * GB).unwrap();
        let cached = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                follower.acquire(&mut || {
                    if cached.load(Ordering::Acquire) {
                        LoadPlan {
                            requests: 1,
                            ..Default::default()
                        }
                    } else {
                        LoadPlan {
                            peak_bytes: 2 * GB,
                            missing: vec![key()],
                            requests: 1,
                        }
                    }
                })
            });
            wait_flight(&g, 1);
            let mut stats = WorkerTelemetry::default();
            g.report(&mut stats);
            assert_eq!(stats.wait_reason, None);
            assert!(stats.memory_waiters.is_empty());
            assert_eq!(stats.inflight_chunks, 2);
            // rss=20 + leader=2 + follower_entry=2 + req=2 = 26 > 25; cycle must yield ResourceBusy.
            let res = leader.reserve_private(2 * GB);
            assert!(matches!(res, Err(ProtoError::ResourceBusy(_))));
            cached.store(true, Ordering::Release);
            drop(held);
            assert!(waiter.join().unwrap().is_ok());
        });
        drop(entry);
        assert!(follower.wait.lock().unwrap().is_zero());
        assert_eq!(g.lock_state().reserved, 0);
        assert_eq!(g.lock_state().waiting, 0);
        assert_eq!(g.lock_state().flight_waiting, 0);
        assert!(g.lock_state().flight_waiters.is_empty());
        assert_eq!(g.lock_state().executing, 2);
    }

    #[test]
    fn flight_wait_then_memory_wait_records_only_memory_wait() {
        let g = guard(Arc::default());
        let detached = chunk(&g).reserve_private(4 * GB).unwrap();
        let leader = g.enter(1, Arc::default(), Arc::default(), None);
        let follower = g.enter(2, Arc::default(), Arc::default(), None);
        let held = leader
            .acquire(&mut || LoadPlan {
                peak_bytes: 2 * GB,
                missing: vec![key()],
                requests: 1,
            })
            .unwrap();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                follower.acquire(&mut || LoadPlan {
                    peak_bytes: 3 * GB,
                    missing: vec![key()],
                    requests: 1,
                })
            });
            wait_flight(&g, 1);
            assert_eq!(g.lock_state().waiting, 0);
            assert!(follower.wait.lock().unwrap().is_zero());
            // Flight fails without caching; now 20 + 4 (detached) + 3 (follower) = 27 > 26 safe (20+8-2).
            drop(held);
            wait(&g);
            let mut stats = WorkerTelemetry::default();
            g.report(&mut stats);
            assert_eq!(stats.wait_reason.as_deref(), Some("memory"));
            assert_eq!(stats.memory_waiters, vec![2]);
            assert_eq!(g.lock_state().flight_waiting, 0);
            assert!(g.lock_state().flight_waiters.is_empty());
            drop(detached);
            assert!(waiter.join().unwrap().is_ok());
        });
        assert!(!follower.wait.lock().unwrap().is_zero());
        assert_eq!(g.lock_state().reserved, 0);
        assert_eq!(g.lock_state().waiting, 0);
        assert!(g.lock_state().memory_waiters.is_empty());
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn host_and_cgroup_choose_tightest_available_budget() {
        let mut cap =
            Capacity::host("MemTotal: 16777216 kB\nMemFree: 0 kB\nMemAvailable: 10485760 kB")
                .unwrap();
        assert_eq!(cap.available, 10240 * MIB);
        cap.constrain("max", "1", "");
        let mut cold = cap;
        cold.constrain(
            "8589934592",
            "7516192768",
            "file 4000000000\ninactive_file 1073741824\nactive_file 1048576",
        );
        assert_eq!(cold.available, 2048 * MIB);
        cap.constrain("8589934592", "7516192768", "");
        assert_eq!((cap.total, cap.available), (8192 * MIB, 1024 * MIB));
        cap.constrain("17179869184", "17179869185", "");
        assert_eq!(cap.available, 0);
        assert!(Capacity::host("MemAvailable: 1 kB").is_none());
        assert!(Capacity::host("MemTotal: 100 kB\nMemAvailable: 1 MB").is_none());
    }
    #[test]
    fn pressure_uses_hysteresis() {
        let cap = |gb: u64| Capacity {
            total: 32 * 1024 * MIB,
            available: gb * 1024 * MIB,
        };
        assert_eq!(cap(2).level(0), 2);
        assert_eq!(cap(4).level(2), 2);
        assert_eq!(cap(7).level(2), 1);
        assert_eq!(cap(9).level(1), 1);
        assert_eq!(cap(11).level(1), 0);
    }

    #[test]
    fn combine_slot_guard_enforces_limit_and_releases_on_drop() {
        let g1 = Arc::new(CombineSlotGuard::new(1));
        let l1 = g1.try_acquire().expect("first slot");
        assert!(g1.try_acquire().is_none());
        assert_eq!((g1.total(), g1.used()), (1, 1));
        drop(l1);
        assert_eq!(g1.used(), 0);
        assert!(g1.try_acquire().is_some());

        let g3 = Arc::new(CombineSlotGuard::new(3));
        let a = g3.try_acquire().unwrap();
        let b = g3.try_acquire().unwrap();
        let c = g3.try_acquire().unwrap();
        assert!(g3.try_acquire().is_none());
        assert_eq!((g3.total(), g3.used()), (3, 3));
        drop(b);
        assert_eq!(g3.used(), 2);
        let _d = g3.try_acquire().unwrap();
        drop((a, c, _d));
        assert_eq!(g3.used(), 0);
    }

    #[test]
    fn scratch_disk_guard_accounts_unwritten_margin_busy_and_insufficient() {
        use qsuite_combine::{ScratchAdmission, ScratchVolumeStats};
        let avail = Arc::new(AtomicU64::new(1000));
        let guard = ScratchDiskGuard::with_probe(Some(100), {
            let avail = avail.clone();
            move |_| {
                Some(ScratchVolumeStats {
                    volume_id: "vol:test".into(),
                    total_bytes: 2000,
                    available_bytes: avail.load(Ordering::Acquire),
                })
            }
        });
        // current_budget = 1000 - 100 = 900.
        let l1 = guard.reserve(600, 600).unwrap();
        // Remaining budget = 1000 - 100 - (600 - 0) = 300.
        assert!(matches!(
            guard.reserve(500, 500),
            Err(qsuite_combine::CombineError::ScratchBusy(_))
        ));
        // Even idle budget (1900) cannot fit 2500 -> InsufficientScratch.
        assert!(matches!(
            guard.reserve(2500, 2500),
            Err(qsuite_combine::CombineError::InsufficientScratch(_))
        ));
        // Simulate 400 bytes written to disk (filesystem free drops to 600).
        l1.record_high_water(400);
        avail.store(600, Ordering::Release);
        // unwritten = 600 - 400 = 200; current_budget = 600 - 100 - 200 = 300.
        let mut t = WorkerTelemetry::default();
        guard.report(&mut t);
        assert!(t.scratch_probe_ok);
        assert_eq!(t.scratch_reserved_bytes, 600);
        assert_eq!(t.scratch_written_bytes, 400);
        let l2 = guard.reserve(300, 300).unwrap();
        assert!(matches!(
            guard.reserve(100, 100),
            Err(qsuite_combine::CombineError::ScratchBusy(_))
        ));
        drop(l2);
        drop(l1);
        avail.store(1000, Ordering::Release);
        guard.report(&mut t);
        assert_eq!((t.scratch_reserved_bytes, t.scratch_written_bytes), (0, 0));
        assert!(guard.reserve(900, 900).is_ok());
    }

    #[test]
    fn chunk_admission_returns_busy_when_peer_squeezes_and_insufficient_when_solo() {
        let g = Arc::new(IncrementalMemoryGuard {
            state: Mutex::default(),
            wake: Condvar::new(),
            safe_static: 1000 * MIB,
            headroom: 0,
            sample: Box::new(|| (0, 1000 * MIB)),
            evict: Box::new(|| {}),
            last_resort: None,
            combine_slots: Arc::new(CombineSlotGuard::new(1)),
            scratch: Arc::new(ScratchDiskGuard::with_probe(Some(0), |_| None)),
        });
        let solo = g.enter(1, Arc::default(), Arc::default(), None);
        assert!(matches!(
            solo.reserve_private(1200 * MIB),
            Err(ProtoError::InsufficientMemory(_))
        ));
        let peer = g.enter(2, Arc::default(), Arc::default(), None);
        let h1 = solo.reserve_private(500 * MIB).unwrap();
        let h2 = peer.reserve_private(500 * MIB).unwrap();
        let solo_ref = solo.clone();
        std::thread::scope(|scope| {
            let t1 = scope.spawn(move || {
                let res = solo_ref.reserve_private(400 * MIB).map(drop);
                drop(h1);
                res
            });
            let t2 = scope.spawn(move || {
                let res = peer.reserve_private(400 * MIB).map(drop);
                drop(h2);
                res
            });
            let r1 = t1.join().unwrap();
            let r2 = t2.join().unwrap();
            let busy = [&r1, &r2]
                .iter()
                .filter(|r| matches!(r, Err(ProtoError::ResourceBusy(_))))
                .count();
            let ok = [&r1, &r2].iter().filter(|r| r.is_ok()).count();
            assert_eq!((busy, ok), (1, 1), "r1={r1:?} r2={r2:?}");
        });
        assert!(solo.reserve_private(600 * MIB).is_ok());
    }
}
