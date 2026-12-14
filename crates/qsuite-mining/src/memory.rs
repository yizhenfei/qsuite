use qsuite_data_engine::SharedDataEngine;
use qsuite_eval::{ComputePool, DedupPanelCache};
use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        Condvar, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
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
        let base = Path::new("/sys/fs/cgroup");
        let groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
        let relative = groups
            .lines()
            .find_map(|s| s.strip_prefix("0::/"))
            .unwrap_or("");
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
            if let Ok(limit) = std::fs::read_to_string(dir.join("memory.max"))
                && limit.trim() != "max"
                && let Ok(used) = std::fs::read_to_string(dir.join("memory.current"))
            {
                let stat = std::fs::read_to_string(dir.join("memory.stat")).unwrap_or_default();
                cap.constrain(&limit, &used, &stat);
            }
            if dir == base || !dir.pop() {
                break;
            }
        }
        Some(cap)
    }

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

struct State {
    stats: MiningMemoryStats,
    next: u64,
    waiters: VecDeque<u64>,
}

pub struct MiningMemory {
    workers: usize,
    state: Mutex<State>,
    wake: Condvar,
}

impl MiningMemory {
    pub fn new(threads: usize) -> Self {
        let workers = threads.max(1);
        Self {
            workers,
            state: Mutex::new(State {
                stats: MiningMemoryStats {
                    round_limit: workers,
                    ..Default::default()
                },
                next: 0,
                waiters: VecDeque::new(),
            }),
            wake: Condvar::new(),
        }
    }
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn refresh(&self, fields: &SharedDataEngine, panels: &DedupPanelCache, pool: &ComputePool) {
        if let Some(cap) = Capacity::read() {
            self.adjust(cap, fields, panels, pool);
        }
    }

    fn adjust(
        &self,
        cap: Capacity,
        fields: &SharedDataEngine,
        panels: &DedupPanelCache,
        pool: &ComputePool,
    ) {
        let mut state = self.lock();
        let stats = &mut state.stats;
        let level = cap.level(stats.pressure);
        let max_rounds = ((cap.total / (4096 * MIB)) as usize).clamp(1, self.workers);
        let new_limit = max_rounds.min(match level {
            2 => 1,
            1 => 2,
            _ => self.workers,
        });
        let available = cap.available / MIB;
        stats.available_mb = Some(available);
        stats.low_water_mb = Some(
            stats
                .low_water_mb
                .map_or(available, |old| old.min(available)),
        );
        let changed = stats.pressure != level;
        if !changed && stats.round_limit == new_limit {
            return;
        }
        if level > stats.pressure {
            stats.pressure_events += 1;
        }
        stats.pressure = level;
        stats.round_limit = new_limit;
        drop(state);
        if changed {
            let budget = |max| match level {
                2 => 0,
                1 => max / 2,
                _ => max,
            };
            pool.set_worker_limit(if level == 2 { 2 } else { self.workers });
            panels.set_resident_target(budget(panels.max_bytes()));
            fields.set_field_cache_target(budget(fields.field_cache_max_bytes()));
        }
        self.wake.notify_all();
    }

    // Cap concurrent compute phases only; LLM I/O remains concurrent and cancel-responsive.
    pub(crate) fn acquire(&self, stop: &AtomicBool) -> Option<RoundPermit<'_>> {
        let mut state = self.lock();
        let ticket = state.next;
        state.next = state.next.wrapping_add(1);
        state.waiters.push_back(ticket);
        loop {
            if stop.load(Ordering::Relaxed) {
                state.waiters.retain(|&v| v != ticket);
                self.wake.notify_all();
                return None;
            }
            if state.stats.active_rounds < state.stats.round_limit
                && state.waiters.front() == Some(&ticket)
            {
                state.waiters.pop_front();
                state.stats.active_rounds += 1;
                self.wake.notify_all();
                return Some(RoundPermit(self));
            }
            state = self
                .wake
                .wait_timeout(state, Duration::from_millis(100))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    pub(crate) fn snapshot(&self) -> MiningMemoryStats {
        self.lock().stats.clone()
    }
}

pub(crate) struct RoundPermit<'a>(&'a MiningMemory);
impl Drop for RoundPermit<'_> {
    fn drop(&mut self) {
        self.0.lock().stats.active_rounds -= 1;
        self.0.wake.notify_all();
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
    fn adjusts_active_rounds_and_recovers_after_memory_pressure() {
        let temp = tempfile::tempdir().unwrap();
        let fields = SharedDataEngine::new(qsuite_store::DataStore::new(temp.path()));
        let panels = DedupPanelCache::new(0);
        let workers = ComputePool::new(3);
        let governor = MiningMemory::new(3);
        for (gb, level, limit, events) in [
            (19u64, 0, 3, 0),
            (5, 1, 2, 1),
            (2, 2, 1, 2),
            (4, 2, 1, 2),
            (8, 1, 2, 2),
            (12, 0, 3, 2),
        ] {
            governor.adjust(
                Capacity {
                    total: 30 * 1024 * MIB,
                    available: gb * 1024 * MIB,
                },
                &fields,
                &panels,
                &workers,
            );
            let s = governor.snapshot();
            assert_eq!(
                (s.pressure, s.round_limit, s.pressure_events),
                (level, limit, events)
            );
            assert_eq!(s.available_mb, Some(gb * 1024));
            assert_eq!(workers.evaluate(vec![3, 1, 2], |x| x).0, vec![3, 1, 2]);
        }
        assert_eq!(governor.snapshot().low_water_mb, Some(2048));
    }

    #[test]
    fn cancellation_and_unwind_return_capacity() {
        let guard = MiningMemory::new(1);
        let stop = AtomicBool::new(false);
        let permit = guard.acquire(&stop).unwrap();
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| guard.acquire(&stop).is_none());
            while guard.lock().waiters.is_empty() {
                std::thread::yield_now();
            }
            stop.store(true, Ordering::Relaxed);
            assert!(waiting.join().unwrap());
        });
        assert!(guard.lock().waiters.is_empty());
        drop(permit);
        stop.store(false, Ordering::Relaxed);
        let _ = std::panic::catch_unwind(|| {
            let _p = guard.acquire(&stop).unwrap();
            panic!("test unwind");
        });
        assert_eq!(guard.snapshot().active_rounds, 0);
        assert!(guard.acquire(&stop).is_some());
    }
}
