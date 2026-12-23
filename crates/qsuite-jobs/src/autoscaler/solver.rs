#![allow(
    clippy::float_arithmetic,
    reason = "Estimated execution times and core-seconds"
)]
use super::*;
use crate::SchedulerDemandSnapshot;
use qsuite_worker_proto::{ComputeKind, GruBackendCapability, WorkerCapabilities, WorkerTargetAbi};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DemandSource {
    #[default]
    Actual,
    Forecast,
}

#[derive(Clone, Debug, Serialize)]
pub struct DemandSlice {
    pub task_id: Option<i64>,
    pub kind: ComputeKind,
    pub lightgbm: bool,
    #[serde(default)]
    pub required_gru_backend: Option<GruBackendCapability>,
    #[serde(default)]
    pub required_target_abi: Option<WorkerTargetAbi>,
    pub min_memory_mb: u64,
    pub core_secs: f64,
    pub parallelism: usize,
    #[serde(default)]
    pub source: DemandSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Capacity {
    pub threads: usize,
    pub ready_secs: f64,
    pub memory_mb: u64,
    pub capabilities: WorkerCapabilities,
}

impl Capacity {
    pub fn supports(&self, w: &DemandSlice) -> bool {
        self.threads > 0
            && self.memory_mb >= w.min_memory_mb
            && self.capabilities.compute_kinds.contains(&w.kind)
            && (!w.lightgbm || self.capabilities.lightgbm_available)
            && w.required_gru_backend
                .is_none_or(|req| self.capabilities.gru_backend == req)
            && w.required_target_abi
                .as_ref()
                .is_none_or(|req| &self.capabilities.target_abi == req)
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct AutoscalerDecisionSnapshot {
    pub demand: SchedulerDemandSnapshot,
    pub demand_core_secs: f64,
    pub online_threads: usize,
    pub booting_threads: usize,
    pub reserved_threads: usize,
    pub existing_capacity_core_secs: f64,
    pub gap_core_secs: f64,
    pub gap_duration_secs: u64,
    pub target_backlog_secs: u64,
    pub boot_estimate_secs: u64,
    pub eta_secs: Option<f64>,
    pub projected_eta_secs: Option<f64>,
    pub requested_instances: usize,
    pub reason: String,
    pub scale_down_candidates: Vec<String>,
    pub pending_operations: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shadow_plan: Option<super::multi_slice::ShadowMultiSlicePlan>,
}

fn simulate(work: &[DemandSlice], pool: &[Capacity], horizon: f64) -> f64 {
    let mut remaining: Vec<_> = work.iter().map(|w| w.core_secs).collect();
    let mut order: Vec<_> = (0..work.len()).collect();
    let compatible: Vec<Vec<_>> = work
        .iter()
        .map(|w| {
            pool.iter()
                .enumerate()
                .filter_map(|(i, n)| n.supports(w).then_some(i))
                .collect()
        })
        .collect();
    order.sort_by(|&a, &b| {
        compatible[a].len().cmp(&compatible[b].len()).then_with(|| {
            (remaining[b] / work[b].parallelism.max(1) as f64)
                .total_cmp(&(remaining[a] / work[a].parallelism.max(1) as f64))
        })
    });
    let mut now = 0.;
    while remaining.iter().any(|&r| r > 0.) {
        let mut next = f64::INFINITY;
        let mut free: Vec<_> = pool
            .iter()
            .map(|n| {
                if n.ready_secs > now {
                    next = next.min(n.ready_secs);
                    0
                } else {
                    n.threads
                }
            })
            .collect();
        let mut rates = vec![0.; work.len()];
        for &i in &order {
            if remaining[i] <= 0. {
                continue;
            }
            let mut limit = work[i].parallelism;
            for &j in &compatible[i] {
                let take = free[j].min(limit);
                free[j] -= take;
                limit -= take;
                rates[i] += take as f64;
                if limit == 0 {
                    break;
                }
            }
            if rates[i] > 0. {
                next = next.min(now + remaining[i] / rates[i]);
            }
        }
        if !next.is_finite() {
            return if horizon.is_finite() {
                remaining.iter().sum()
            } else {
                next
            };
        }
        let until = next.min(horizon);
        for (r, rate) in remaining.iter_mut().zip(rates) {
            if rate > 0. {
                *r = if now + *r / rate <= until {
                    0.
                } else {
                    (*r - rate * (until - now)).max(0.)
                };
            }
        }
        if until >= horizon {
            return remaining.iter().sum();
        }
        now = until;
    }
    if horizon.is_finite() { 0. } else { now }
}

pub(super) fn fits(demand: &SchedulerDemandSnapshot, pool: &[Capacity], target: u64) -> bool {
    simulate(&demand.work, pool, target as f64) <= 1e-8
}

pub(super) fn retained(
    d: &SchedulerDemandSnapshot,
    pool: &[Capacity],
    groups: &[std::ops::Range<usize>],
    target: u64,
) -> Vec<bool> {
    let Some(first) = groups.first() else {
        return vec![];
    };
    let fixed = &pool[..first.start];
    if fits(d, fixed, target) {
        return vec![false; groups.len()];
    }
    if !fits(d, pool, target) {
        return vec![true; groups.len()];
    }
    let capacity = |nodes: &[Capacity]| -> f64 {
        nodes
            .iter()
            .map(|n| n.threads as f64 * (target as f64 - n.ready_secs).max(0.))
            .sum()
    };
    let needed = d.scalable_core_secs() - capacity(fixed);
    let contributions: Vec<_> = groups.iter().map(|g| capacity(&pool[g.clone()])).collect();
    let mut largest = contributions.clone();
    largest.sort_by(|a, b| b.total_cmp(a));
    let mut upper = 0.;
    let mut trial = fixed.to_vec();
    for size in 1..groups.len() {
        upper += largest[size - 1];
        if upper + 1e-8 < needed {
            continue;
        }
        let mut selected: Vec<_> = (0..size).collect();
        loop {
            if selected.iter().map(|&i| contributions[i]).sum::<f64>() + 1e-8 >= needed {
                trial.truncate(fixed.len());
                for &i in &selected {
                    trial.extend_from_slice(&pool[groups[i].clone()]);
                }
                if fits(d, &trial, target) {
                    let mut keep = vec![false; groups.len()];
                    for i in selected {
                        keep[i] = true;
                    }
                    return keep;
                }
            }
            let Some(pos) = (0..size)
                .rev()
                .find(|&i| selected[i] < groups.len() - size + i)
            else {
                break;
            };
            let next = selected[pos] + 1;
            for (offset, value) in selected[pos..].iter_mut().enumerate() {
                *value = next + offset;
            }
        }
    }
    vec![true; groups.len()]
}

#[derive(Default)]
pub struct ScalingPolicy {
    pub(super) gap_since: Option<Instant>,
    pub(super) idle_since: HashMap<String, Instant>,
}

impl ScalingPolicy {
    pub fn idle_expired(&mut self, id: &str, idle: bool, now: Instant, delay: u64) -> bool {
        if !idle {
            self.idle_since.remove(id);
            return false;
        }
        now.saturating_duration_since(*self.idle_since.entry(id.to_owned()).or_insert(now))
            .as_secs()
            >= delay
    }

    pub fn decide(
        &mut self,
        now: Instant,
        settings: &AutoscalerRuntimeSettings,
        demand: SchedulerDemandSnapshot,
        pool: &[Capacity],
        candidate: &Capacity,
        managed: usize,
    ) -> AutoscalerDecisionSnapshot {
        let work = &demand.work;
        let target = settings.target_backlog_secs as f64;
        let w = demand.scalable_core_secs();
        let capacity: f64 = pool
            .iter()
            .filter(|n| work.is_empty() || work.iter().any(|x| n.supports(x)))
            .map(|n| n.threads as f64 * (target - n.ready_secs).max(0.))
            .sum();
        let gap = simulate(work, pool, target);
        let eta = simulate(work, pool, f64::INFINITY);
        let mut projected = eta;
        let mut remaining_gap = gap;
        let cold = work
            .iter()
            .any(|x| candidate.supports(x) && !pool.iter().any(|n| n.supports(x)));
        let quota = settings.max_instances.saturating_sub(managed);
        let contribution = candidate.threads as f64 * (target - candidate.ready_secs).max(0.);
        let mut count = 0;
        if gap > 1e-8 {
            let mut expanded = pool.to_vec();
            let limit = if contribution <= 0. || cold {
                1
            } else if work.len() == 1
                && work[0].parallelism
                    >= pool.iter().map(|n| n.threads).sum::<usize>()
                        + candidate.threads * quota.max(1)
            {
                (((w - capacity).max(0.) / contribution).ceil() as usize).min(quota.max(1))
            } else {
                quota.max(1)
            };
            for _ in 0..limit {
                expanded.push(candidate.clone());
                let next_gap = simulate(work, &expanded, target);
                let faster = simulate(work, &expanded, f64::INFINITY);
                let reduces_gap = next_gap + 1e-8 < remaining_gap;
                let reduces_eta = faster + 1e-8 < projected;
                if !cold && !reduces_gap && !reduces_eta {
                    break;
                }
                count += 1;
                remaining_gap = next_gap;
                projected = faster;
                if remaining_gap <= 1e-8 || projected <= target {
                    break;
                }
            }
        }
        let elapsed = if count == 0 {
            self.gap_since = None;
            0
        } else {
            now.saturating_duration_since(*self.gap_since.get_or_insert(now))
                .as_secs()
        };
        let reason = if w <= 0. {
            "no_demand"
        } else if gap <= 1e-8 {
            "within_target"
        } else if !settings.enabled {
            "disabled"
        } else if quota == 0 {
            "at_capacity"
        } else if !work.iter().any(|x| candidate.supports(x)) {
            "incompatible"
        } else if count == 0 {
            "no_speedup"
        } else if cold {
            "cold_start"
        } else if elapsed < settings.scale_up_debounce_secs {
            "debouncing"
        } else {
            "scale_up"
        };
        if !matches!(reason, "cold_start" | "scale_up") {
            count = 0;
            projected = eta;
        }
        let reserved_threads = demand
            .releases
            .values()
            .flatten()
            .map(|(threads, _)| threads)
            .sum();
        AutoscalerDecisionSnapshot {
            reserved_threads,
            demand,
            demand_core_secs: w,
            online_threads: pool
                .iter()
                .filter(|n| n.ready_secs <= 0.)
                .map(|n| n.threads)
                .sum(),
            booting_threads: pool
                .iter()
                .filter(|n| n.ready_secs > 0.)
                .map(|n| n.threads)
                .sum::<usize>()
                .saturating_sub(reserved_threads),
            existing_capacity_core_secs: capacity,
            gap_core_secs: gap,
            gap_duration_secs: elapsed,
            target_backlog_secs: settings.target_backlog_secs,
            boot_estimate_secs: candidate.ready_secs as u64,
            eta_secs: eta.is_finite().then_some(eta),
            projected_eta_secs: projected.is_finite().then_some(projected),
            requested_instances: count,
            reason: reason.into(),
            ..Default::default()
        }
    }
}

#[test]
fn minimum_retention_precedes_cache_preference_for_mixed_sizes() {
    let node = |threads| Capacity {
        threads,
        ready_secs: 0.,
        memory_mb: 8192,
        capabilities: WorkerCapabilities::new(true),
    };
    let pool = [node(2), node(4), node(4), node(8)];
    let groups = [1..2, 2..3, 3..4];
    let mut demand = SchedulerDemandSnapshot {
        unassigned: 3000.,
        work: vec![DemandSlice {
            task_id: None,
            kind: ComputeKind::EvalSeeds,
            lightgbm: false,
            required_gru_backend: None,
            required_target_abi: None,
            min_memory_mb: 0,
            core_secs: 3000.,
            parallelism: 32,
            source: DemandSource::Actual,
            stage: None,
        }],
        ..Default::default()
    };
    assert_eq!(retained(&demand, &pool, &groups, 300), [false, false, true]);
    demand.unassigned = 1800.;
    demand.work[0].core_secs = 1800.;
    assert_eq!(retained(&demand, &pool, &groups, 300), [true, false, false]);
}
