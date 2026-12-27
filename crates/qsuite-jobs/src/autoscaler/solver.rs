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

fn is_zero_f64(v: &f64) -> bool {
    *v <= 0.
}

fn is_false(v: &bool) -> bool {
    !*v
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
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub queue_wait_secs: f64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub in_flight: bool,
    #[serde(skip)]
    pub host_worker_id: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct Capacity {
    pub worker_id: Option<u64>,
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

#[derive(Clone, Copy, Debug)]
pub(super) struct SimMetrics {
    pub gap_core_secs: f64,
    /// Core-seconds remaining past `target_horizon` from now (ignoring past `queue_wait_secs`).
    pub forward_gap_core_secs: f64,
    pub eta_secs: f64,
    pub total_tardiness_secs: f64,
    pub any_overdue: bool,
}

pub(super) fn constraint_specificity(s: &DemandSlice) -> u8 {
    u8::from(s.lightgbm)
        + u8::from(s.required_gru_backend.is_some())
        + u8::from(s.required_target_abi.is_some())
        + u8::from(s.min_memory_mb > 0)
}

pub(super) fn simulate_work(
    work: &[DemandSlice],
    pool: &[Capacity],
    base_pool_len: usize,
    target_horizon: f64,
) -> SimMetrics {
    let active_work: Vec<&DemandSlice> = work.iter().filter(|w| w.core_secs > 0.).collect();
    if active_work.is_empty() {
        return SimMetrics {
            gap_core_secs: 0.,
            forward_gap_core_secs: 0.,
            eta_secs: 0.,
            total_tardiness_secs: 0.,
            any_overdue: false,
        };
    }
    let n = active_work.len();
    let mut remaining: Vec<f64> = active_work.iter().map(|w| w.core_secs).collect();
    let wait_secs: Vec<f64> = active_work
        .iter()
        .map(|w| w.queue_wait_secs.max(0.))
        .collect();
    let deadlines: Vec<f64> = wait_secs
        .iter()
        .map(|&wait| {
            if target_horizon.is_finite() {
                (target_horizon - wait).max(0.)
            } else {
                f64::INFINITY
            }
        })
        .collect();
    let mut gap_recorded: Vec<Option<f64>> = deadlines
        .iter()
        .enumerate()
        .map(|(i, &d)| (d <= 0.).then_some(remaining[i]))
        .collect();
    let mut forward_gap_recorded: Option<f64> =
        (target_horizon.is_finite() && target_horizon <= 0.).then(|| remaining.iter().sum());
    let mut finish_time: Vec<Option<f64>> = vec![None; n];
    let compatible: Vec<Vec<usize>> = active_work
        .iter()
        .map(|w| {
            pool.iter()
                .enumerate()
                .filter_map(|(j, cap)| {
                    let eligible_host = if w.in_flight {
                        j < base_pool_len
                            && cap.ready_secs <= 0.
                            && w.host_worker_id
                                .is_none_or(|wid| cap.worker_id == Some(wid))
                    } else {
                        true
                    };
                    (eligible_host && cap.supports(w)).then_some(j)
                })
                .collect()
        })
        .collect();
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| {
        active_work[b]
            .in_flight
            .cmp(&active_work[a].in_flight)
            .then_with(|| compatible[a].len().cmp(&compatible[b].len()))
            .then_with(|| {
                constraint_specificity(active_work[b]).cmp(&constraint_specificity(active_work[a]))
            })
            .then_with(|| deadlines[a].total_cmp(&deadlines[b]))
            .then_with(|| {
                (remaining[b] / active_work[b].parallelism.max(1) as f64)
                    .total_cmp(&(remaining[a] / active_work[a].parallelism.max(1) as f64))
            })
    });

    let mut now = 0.;
    while remaining.iter().any(|&r| r > 0.) {
        for i in 0..n {
            if gap_recorded[i].is_none() && now + 1e-9 >= deadlines[i] {
                gap_recorded[i] = Some(remaining[i]);
            }
        }
        if forward_gap_recorded.is_none()
            && target_horizon.is_finite()
            && now + 1e-9 >= target_horizon
        {
            forward_gap_recorded = Some(remaining.iter().sum());
        }
        let mut next = f64::INFINITY;
        let mut has_future_node = false;
        let mut free_threads = vec![0usize; pool.len()];
        let mut free_mem = vec![0u64; pool.len()];
        for (j, cap) in pool.iter().enumerate() {
            if cap.ready_secs > now {
                has_future_node = true;
                next = next.min(cap.ready_secs);
            } else {
                free_threads[j] = cap.threads;
                free_mem[j] = cap.memory_mb;
            }
        }
        let mut rates = vec![0.; n];
        let mut any_running = false;
        for &i in &order {
            if remaining[i] <= 0. {
                continue;
            }
            let mem_need = active_work[i].min_memory_mb;
            let mut limit = active_work[i].parallelism.max(1);
            for &j in &compatible[i] {
                if free_threads[j] == 0 {
                    continue;
                }
                if !active_work[i].in_flight {
                    if mem_need > 0 && free_mem[j] < mem_need {
                        continue;
                    }
                    if pool[j].memory_mb > 0 && free_mem[j] == 0 {
                        continue;
                    }
                }
                let take = free_threads[j].min(limit);
                free_threads[j] -= take;
                free_mem[j] = free_mem[j].saturating_sub(mem_need);
                limit -= take;
                rates[i] += take as f64;
                if limit == 0 {
                    break;
                }
            }
            if rates[i] > 0. {
                any_running = true;
                next = next.min(now + remaining[i] / rates[i]);
            }
        }
        if !any_running && !has_future_node {
            break;
        }
        for i in 0..n {
            if remaining[i] > 0.
                && gap_recorded[i].is_none()
                && deadlines[i].is_finite()
                && deadlines[i] > now + 1e-9
            {
                next = next.min(deadlines[i]);
            }
        }
        if forward_gap_recorded.is_none()
            && target_horizon.is_finite()
            && target_horizon > now + 1e-9
        {
            next = next.min(target_horizon);
        }
        if !next.is_finite() {
            break;
        }
        let dt = (next - now).max(0.);
        for i in 0..n {
            let rate = rates[i];
            if rate > 0. {
                if now + remaining[i] / rate <= next + 1e-12 {
                    remaining[i] = 0.;
                    finish_time[i] = Some(next);
                    if gap_recorded[i].is_none() && next <= deadlines[i] + 1e-9 {
                        gap_recorded[i] = Some(0.);
                    }
                } else {
                    remaining[i] = (remaining[i] - rate * dt).max(0.);
                }
            }
        }
        now = next;
    }

    let mut gap_core_secs = 0.;
    let mut total_tardiness_secs = 0.;
    let mut eta_secs = 0.0_f64;
    let mut all_finished = true;
    for i in 0..n {
        let gap_i = gap_recorded[i].unwrap_or(remaining[i]);
        gap_core_secs += gap_i;
        if let Some(ft) = finish_time[i] {
            eta_secs = eta_secs.max(ft);
            if target_horizon.is_finite() {
                total_tardiness_secs += (wait_secs[i] + ft - target_horizon).max(0.);
            }
        } else {
            all_finished = false;
        }
    }
    if !all_finished {
        eta_secs = f64::INFINITY;
    }
    let forward_gap_core_secs = forward_gap_recorded.unwrap_or_else(|| remaining.iter().sum());
    let any_overdue = gap_core_secs > 1e-8
        || forward_gap_core_secs > 1e-8
        || total_tardiness_secs > 1e-8
        || !eta_secs.is_finite()
        || (target_horizon.is_finite() && eta_secs > target_horizon + 1e-8);
    SimMetrics {
        gap_core_secs,
        forward_gap_core_secs,
        eta_secs,
        total_tardiness_secs,
        any_overdue,
    }
}

pub(super) fn fits(demand: &SchedulerDemandSnapshot, pool: &[Capacity], target: u64) -> bool {
    !simulate_work(&demand.work, pool, pool.len(), target as f64).any_overdue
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
    pub(super) non_scalable_since: Option<Instant>,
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

    #[expect(
        clippy::too_many_arguments,
        reason = "Active multi-slice planning inputs"
    )]
    pub fn decide_multi_slice(
        &mut self,
        now: Instant,
        settings: &AutoscalerRuntimeSettings,
        demand: SchedulerDemandSnapshot,
        pool: &[Capacity],
        specs: &[VerifiedInstanceSpec],
        disabled_specs: Vec<DisabledInstanceSpec>,
        managed: usize,
    ) -> (AutoscalerDecisionSnapshot, Vec<SpecLaunchPlan>) {
        let active_cloud_instances = managed.min(pool.len());
        self.decide_with_specs(
            now,
            settings,
            demand,
            pool,
            specs,
            disabled_specs,
            None,
            managed,
            active_cloud_instances,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Cluster tick distinguishes total quota from active/booting pool capacity"
    )]
    pub(super) fn decide_multi_slice_for_cluster(
        &mut self,
        now: Instant,
        settings: &AutoscalerRuntimeSettings,
        demand: SchedulerDemandSnapshot,
        pool: &[Capacity],
        specs: &[VerifiedInstanceSpec],
        disabled_specs: Vec<DisabledInstanceSpec>,
        managed: usize,
        active_cloud_instances: usize,
    ) -> (AutoscalerDecisionSnapshot, Vec<SpecLaunchPlan>) {
        self.decide_with_specs(
            now,
            settings,
            demand,
            pool,
            specs,
            disabled_specs,
            None,
            managed,
            active_cloud_instances,
        )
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
        let single_spec = (candidate.threads > 0).then(|| VerifiedInstanceSpec {
            instance_type: "candidate".into(),
            vcpus: candidate.threads,
            safe_memory_mb: candidate.memory_mb,
            capabilities: candidate.capabilities.clone(),
        });
        let specs = single_spec.as_slice();
        let active_cloud_instances = managed.min(pool.len());
        self.decide_with_specs(
            now,
            settings,
            demand,
            pool,
            specs,
            Vec::new(),
            Some(candidate.ready_secs),
            managed,
            active_cloud_instances,
        )
        .0
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Internal multi-slice solver entry"
    )]
    fn decide_with_specs(
        &mut self,
        now: Instant,
        settings: &AutoscalerRuntimeSettings,
        demand: SchedulerDemandSnapshot,
        pool: &[Capacity],
        specs: &[VerifiedInstanceSpec],
        disabled_specs: Vec<DisabledInstanceSpec>,
        boot_secs_override: Option<f64>,
        managed: usize,
        active_cloud_instances: usize,
    ) -> (AutoscalerDecisionSnapshot, Vec<SpecLaunchPlan>) {
        let work = &demand.work;
        let target = settings.target_backlog_secs.max(1) as f64;
        let work_core_secs: f64 = work.iter().map(|x| x.core_secs.max(0.)).sum();
        let w = demand.scalable_core_secs().max(work_core_secs);
        let capacity: f64 = pool
            .iter()
            .filter(|n| work.is_empty() || work.iter().any(|x| n.supports(x)))
            .map(|n| n.threads as f64 * (target - n.ready_secs).max(0.))
            .sum();
        let overall = simulate_work(work, pool, pool.len(), target);
        let gap = overall.gap_core_secs;
        let eta = overall.eta_secs;
        let quota = settings.max_instances.saturating_sub(managed);
        let outcome = multi_slice::plan_active(
            &demand,
            pool,
            specs,
            disabled_specs,
            settings,
            boot_secs_override,
            managed,
            active_cloud_instances,
        );

        let no_demand = w <= 0. && work_core_secs <= 0.;
        // Once active or booting cloud capacity already finishes all remaining work
        // within target_backlog_secs (forward_gap == 0 and ETA <= target), sunk past
        // queue_wait_secs must not trigger additional cross-tick scale-up.
        let forward_covered_by_cloud = active_cloud_instances > 0
            && overall.forward_gap_core_secs <= 1e-8
            && overall.eta_secs <= target + 1e-8
            && outcome.cold_instances == 0;
        let within_target = !no_demand && (!overall.any_overdue || forward_covered_by_cloud);
        let (reason, elapsed, selected_launches, projected) = if no_demand {
            self.gap_since = None;
            self.non_scalable_since = None;
            ("no_demand", 0, Vec::new(), eta)
        } else if within_target {
            self.gap_since = None;
            self.non_scalable_since = None;
            ("within_target", 0, Vec::new(), eta)
        } else if !settings.enabled {
            self.gap_since = None;
            self.non_scalable_since = None;
            ("disabled", 0, Vec::new(), eta)
        } else if !outcome.any_spec_compatible {
            self.gap_since = None;
            self.non_scalable_since = None;
            ("incompatible", 0, Vec::new(), eta)
        } else if !outcome.would_speedup_with_quota {
            // Overdue backlog exists, but adding capacity cannot speed up this tick
            // (e.g., lone serial/in-flight task, or brief dip while starving tasks wait).
            // Never start a fresh debounce from no_speedup; preserve an already-active
            // debounce briefly across transient dips so pulse workloads do not reset to 0s.
            let elapsed = if let Some(since) = self.gap_since {
                let ns_since = *self.non_scalable_since.get_or_insert(now);
                let grace = settings.scale_up_debounce_secs;
                if grace > 0 && now.saturating_duration_since(ns_since).as_secs() < grace {
                    now.saturating_duration_since(since).as_secs()
                } else {
                    self.gap_since = None;
                    self.non_scalable_since = None;
                    0
                }
            } else {
                self.non_scalable_since = None;
                0
            };
            ("no_speedup", elapsed, Vec::new(), eta)
        } else if quota == 0 {
            self.non_scalable_since = None;
            let since = *self.gap_since.get_or_insert(now);
            let elapsed = now.saturating_duration_since(since).as_secs();
            ("at_capacity", elapsed, Vec::new(), eta)
        } else {
            self.non_scalable_since = None;
            let since = *self.gap_since.get_or_insert(now);
            let elapsed = now.saturating_duration_since(since).as_secs();
            if outcome.cold_instances > 0 {
                if elapsed >= settings.scale_up_debounce_secs {
                    (
                        "cold_start",
                        elapsed,
                        outcome.launches.clone(),
                        outcome.projected_eta_secs.unwrap_or(f64::INFINITY),
                    )
                } else {
                    (
                        "cold_start",
                        elapsed,
                        outcome.cold_launches.clone(),
                        outcome.cold_projected_eta_secs.unwrap_or(f64::INFINITY),
                    )
                }
            } else if elapsed < settings.scale_up_debounce_secs {
                ("debouncing", elapsed, Vec::new(), eta)
            } else {
                (
                    "scale_up",
                    elapsed,
                    outcome.launches.clone(),
                    outcome.projected_eta_secs.unwrap_or(f64::INFINITY),
                )
            }
        };

        let count: usize = selected_launches.iter().map(|l| l.count).sum();
        let shadow_reason = if !outcome.unsolvable_groups.is_empty() && count == 0 {
            "unsolvable".into()
        } else if count > 0 {
            "active_scale_up".into()
        } else if reason == "at_capacity" {
            "quota_exhausted".into()
        } else if reason == "debouncing" {
            "debouncing".into()
        } else {
            "sufficient".into()
        };
        let shadow_plan = (!specs.is_empty() || !outcome.disabled_specs.is_empty()).then_some(
            ShadowMultiSlicePlan {
                recommended_launches: outcome.launches,
                total_recommended_instances: outcome.total_instances,
                unsolvable_groups: outcome.unsolvable_groups,
                disabled_specs: outcome.disabled_specs,
                diff_from_active_launches: 0,
                shadow_reason,
            },
        );

        let reserved_threads = demand
            .releases
            .values()
            .flatten()
            .map(|(threads, _)| threads)
            .sum();
        let snapshot = AutoscalerDecisionSnapshot {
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
            boot_estimate_secs: boot_secs_override
                .map_or(settings.boot_estimate_secs, |v| v.max(0.) as u64),
            eta_secs: eta.is_finite().then_some(eta),
            projected_eta_secs: projected.is_finite().then_some(projected),
            requested_instances: count,
            reason: reason.into(),
            shadow_plan,
            ..Default::default()
        };
        (snapshot, selected_launches)
    }
}

#[test]
fn minimum_retention_precedes_cache_preference_for_mixed_sizes() {
    let node = |threads| Capacity {
        worker_id: None,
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
            queue_wait_secs: 0.,
            in_flight: false,
            host_worker_id: None,
        }],
        ..Default::default()
    };
    assert_eq!(retained(&demand, &pool, &groups, 300), [false, false, true]);
    demand.unassigned = 1800.;
    demand.work[0].core_secs = 1800.;
    assert_eq!(retained(&demand, &pool, &groups, 300), [true, false, false]);
}
