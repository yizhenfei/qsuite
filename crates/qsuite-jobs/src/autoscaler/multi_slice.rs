#![allow(
    clippy::float_arithmetic,
    reason = "Estimated execution times and core-seconds for shadow planning"
)]
use super::solver::{SimMetrics, constraint_specificity, simulate_work};
use super::specs::{DisabledInstanceSpec, VerifiedInstanceSpec};
use super::{AutoscalerRuntimeSettings, Capacity, DemandSlice};
use crate::SchedulerDemandSnapshot;
use qsuite_worker_proto::{ComputeKind, GruBackendCapability, WorkerTargetAbi};
use serde::Serialize;
use std::collections::BTreeMap;

#[cfg(test)]
#[path = "precision_tests.rs"]
mod precision_tests;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SpecLaunchPlan {
    pub instance_type: String,
    pub count: usize,
    pub vcpus: usize,
    pub safe_memory_mb: u64,
    pub fallback_types: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct UnsolvableDemandGroup {
    pub kind: ComputeKind,
    pub lightgbm: bool,
    pub required_gru_backend: Option<GruBackendCapability>,
    pub required_target_abi: Option<WorkerTargetAbi>,
    pub min_memory_mb: u64,
    pub core_secs: f64,
    pub reason: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ShadowMultiSlicePlan {
    pub recommended_launches: Vec<SpecLaunchPlan>,
    pub total_recommended_instances: usize,
    pub unsolvable_groups: Vec<UnsolvableDemandGroup>,
    pub disabled_specs: Vec<DisabledInstanceSpec>,
    pub diff_from_active_launches: i64,
    pub shadow_reason: String,
}

#[derive(Clone, Debug)]
pub(super) struct ActiveMultiSliceOutcome {
    pub launches: Vec<SpecLaunchPlan>,
    pub cold_launches: Vec<SpecLaunchPlan>,
    pub total_instances: usize,
    pub cold_instances: usize,
    pub any_spec_compatible: bool,
    pub would_speedup_with_quota: bool,
    pub projected_eta_secs: Option<f64>,
    pub cold_projected_eta_secs: Option<f64>,
    pub unsolvable_groups: Vec<UnsolvableDemandGroup>,
    pub disabled_specs: Vec<DisabledInstanceSpec>,
    pub remaining_quota: usize,
    pub current_gap: f64,
    pub current_overdue: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct GroupKey {
    kind: String,
    lightgbm: bool,
    gru: String,
    abi: String,
    min_memory_mb: u64,
}

struct DemandGroup {
    key: GroupKey,
    representative: DemandSlice,
    slices: Vec<DemandSlice>,
    total_core_secs: f64,
    compatible_spec_indices: Vec<usize>,
    specificity: u8,
}

fn spec_capacity(spec: &VerifiedInstanceSpec, boot_secs: f64) -> Capacity {
    Capacity::host(
        spec.vcpus,
        boot_secs,
        spec.safe_memory_mb,
        spec.capabilities.clone(),
    )
}

fn group_key(s: &DemandSlice) -> GroupKey {
    GroupKey {
        kind: format!("{:?}", s.kind),
        lightgbm: s.lightgbm,
        gru: s
            .required_gru_backend
            .map_or_else(String::new, |g| format!("{g:?}")),
        abi: s
            .required_target_abi
            .as_ref()
            .map_or_else(String::new, |a| format!("{}/{}", a.os, a.arch)),
        min_memory_mb: s.min_memory_mb,
    }
}

/// Prefer non-scarce CPU over GPU when GPU is not required, then lower excess memory,
/// then configured whitelist order.
fn spec_waste_key(spec: &VerifiedInstanceSpec, target: &DemandSlice) -> (u8, u64, usize) {
    let gpu_waste = u8::from(
        spec.capabilities.gru_backend != GruBackendCapability::Cpu
            && target.required_gru_backend.is_none(),
    );
    let mem_excess = spec.safe_memory_mb.saturating_sub(target.min_memory_mb);
    (gpu_waste, mem_excess, 0)
}

fn speedup_metrics(
    current: SimMetrics,
    next: SimMetrics,
    allow_tardiness_only: bool,
) -> (f64, f64, f64) {
    let forward_gap_reduction =
        (current.forward_gap_core_secs - next.forward_gap_core_secs).max(0.);
    let gap_reduction =
        forward_gap_reduction.max((current.gap_core_secs - next.gap_core_secs).max(0.));
    if !allow_tardiness_only {
        // After at least one cloud node has already been planned and covers the
        // forward backlog, never buy extra nodes merely to shave seconds off
        // sunk queue_wait_secs on an already-overdue slice.
        return (forward_gap_reduction, 0., 0.);
    }
    let tardiness_reduction = (current.total_tardiness_secs - next.total_tardiness_secs).max(0.);
    let eta_reduction = match (current.eta_secs.is_finite(), next.eta_secs.is_finite()) {
        (true, true) => (current.eta_secs - next.eta_secs).max(0.),
        (false, true) => f64::INFINITY,
        _ => 0.,
    };
    (gap_reduction, tardiness_reduction, eta_reduction)
}

fn build_launch_plans(
    chosen_indices: &[usize],
    served_groups_by_spec: &BTreeMap<usize, Vec<usize>>,
    solvable: &[DemandGroup],
    specs: &[VerifiedInstanceSpec],
    boot_secs: f64,
) -> (Vec<SpecLaunchPlan>, usize) {
    let mut counts: BTreeMap<usize, usize> = BTreeMap::new();
    for &si in chosen_indices {
        *counts.entry(si).or_insert(0) += 1;
    }
    let mut plans = Vec::new();
    let mut total = 0usize;
    for (si, count) in counts {
        let sp = &specs[si];
        let served = served_groups_by_spec
            .get(&si)
            .map_or(&[][..], Vec::as_slice);
        let fallback_types: Vec<String> = specs
            .iter()
            .enumerate()
            .filter(|(other_idx, other_sp)| {
                *other_idx != si
                    && served.iter().all(|&gi| {
                        spec_capacity(other_sp, boot_secs).supports(&solvable[gi].representative)
                    })
            })
            .map(|(_, other_sp)| other_sp.instance_type.clone())
            .collect();
        total = total.saturating_add(count);
        plans.push(SpecLaunchPlan {
            instance_type: sp.instance_type.clone(),
            count,
            vcpus: sp.vcpus,
            safe_memory_mb: sp.safe_memory_mb,
            fallback_types,
        });
    }
    (plans, total)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Multi-slice planner receives pool, specs, settings, and active cloud count"
)]
pub(super) fn plan_active(
    demand: &SchedulerDemandSnapshot,
    base_pool: &[Capacity],
    specs: &[VerifiedInstanceSpec],
    disabled_specs: Vec<DisabledInstanceSpec>,
    settings: &AutoscalerRuntimeSettings,
    boot_secs_override: Option<f64>,
    current_instances: usize,
    active_cloud_instances: usize,
) -> ActiveMultiSliceOutcome {
    let horizon = settings.target_backlog_secs.max(1) as f64;
    let boot_secs = boot_secs_override.unwrap_or(settings.boot_estimate_secs as f64);
    let mut grouped: BTreeMap<GroupKey, Vec<DemandSlice>> = BTreeMap::new();
    for s in &demand.work {
        if s.core_secs <= 0. {
            continue;
        }
        grouped.entry(group_key(s)).or_default().push(s.clone());
    }

    let mut solvable: Vec<DemandGroup> = Vec::new();
    let mut unsolvable_groups: Vec<UnsolvableDemandGroup> = Vec::new();
    for (key, slices) in grouped {
        let rep = slices[0].clone();
        let total_core_secs: f64 = slices.iter().map(|s| s.core_secs).sum();
        let compatible_spec_indices: Vec<usize> = specs
            .iter()
            .enumerate()
            .filter_map(|(idx, sp)| spec_capacity(sp, boot_secs).supports(&rep).then_some(idx))
            .collect();
        let has_base = base_pool
            .iter()
            .any(|c| c.accepts_new_queued && c.supports(&rep))
            || slices
                .iter()
                .all(|s| s.in_flight && base_pool.iter().any(|c| c.hosts_in_flight(s)));
        if compatible_spec_indices.is_empty() && !has_base {
            unsolvable_groups.push(UnsolvableDemandGroup {
                kind: rep.kind,
                lightgbm: rep.lightgbm,
                required_gru_backend: rep.required_gru_backend,
                required_target_abi: rep.required_target_abi.clone(),
                min_memory_mb: rep.min_memory_mb,
                core_secs: total_core_secs,
                reason: "no online node or verified instance spec can satisfy constraints".into(),
            });
            continue;
        }
        let specificity = constraint_specificity(&rep);
        solvable.push(DemandGroup {
            key,
            representative: rep,
            slices,
            total_core_secs,
            compatible_spec_indices,
            specificity,
        });
    }

    // Order strictly: fewest compatible specs -> highest specificity -> largest backlog -> stable key.
    solvable.sort_by(|a, b| {
        a.compatible_spec_indices
            .len()
            .cmp(&b.compatible_spec_indices.len())
            .then_with(|| b.specificity.cmp(&a.specificity))
            .then_with(|| b.total_core_secs.total_cmp(&a.total_core_secs))
            .then_with(|| a.key.cmp(&b.key))
    });

    let any_spec_compatible = solvable
        .iter()
        .any(|g| !g.compatible_spec_indices.is_empty());
    let solvable_work: Vec<DemandSlice> = solvable
        .iter()
        .flat_map(|g| g.slices.iter().cloned())
        .collect();
    let base_pool_len = base_pool.len();
    let mut sim_pool: Vec<Capacity> = base_pool.to_vec();
    let mut cold_sim_pool: Vec<Capacity> = base_pool.to_vec();
    let starvation_threshold = demand.effective_starvation_threshold_secs();
    let mut current = simulate_work(
        &solvable_work,
        &sim_pool,
        base_pool_len,
        horizon,
        starvation_threshold,
    );
    let remaining_quota = settings.max_instances.saturating_sub(current_instances);
    let probe_quota = remaining_quota.max(1);
    let mut chosen_indices: Vec<usize> = Vec::new();
    let mut cold_chosen_indices: Vec<usize> = Vec::new();
    let mut served_groups_by_spec: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    let mut cold_served_groups_by_spec: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    let mut would_speedup_with_quota = false;

    for step in 0..probe_quota {
        if !current.any_overdue || specs.is_empty() {
            break;
        }
        // Step 1: cold-start priority for the highest-priority solvable group with 0 pool nodes.
        let uncovered_idx = solvable.iter().position(|g| {
            !g.compatible_spec_indices.is_empty()
                && g.slices.iter().any(|s| !s.in_flight)
                && !sim_pool
                    .iter()
                    .any(|c| c.accepts_new_queued && c.supports(&g.representative))
        });
        let has_cloud_capacity = active_cloud_instances > 0 || !chosen_indices.is_empty();
        if uncovered_idx.is_none() && has_cloud_capacity && current.forward_gap_core_secs <= 1e-8 {
            break;
        }
        let allow_tardiness_only = !has_cloud_capacity;
        let (picked, is_cold_step, picked_gap_reduction) = if let Some(g_idx) = uncovered_idx {
            let g = &solvable[g_idx];
            let si = g.compatible_spec_indices.iter().copied().min_by_key(|&si| {
                let (gpu_w, mem_e, _) = spec_waste_key(&specs[si], &g.representative);
                (gpu_w, mem_e, si)
            });
            (si, true, f64::INFINITY)
        } else {
            // Step 2: evaluate +1 of every verified spec on the shared pool.
            let mut best: Option<(f64, f64, f64, u8, u64, usize)> = None;
            for (si, sp) in specs.iter().enumerate() {
                let cap = spec_capacity(sp, boot_secs);
                if !solvable.iter().any(|g| {
                    g.slices.iter().any(|s| !s.in_flight) && cap.supports(&g.representative)
                }) {
                    continue;
                }
                let mut trial = sim_pool.clone();
                trial.push(cap.clone());
                let next = simulate_work(
                    &solvable_work,
                    &trial,
                    base_pool_len,
                    horizon,
                    starvation_threshold,
                );
                let (gap_red, tard_red, eta_red) =
                    speedup_metrics(current, next, allow_tardiness_only);
                if gap_red <= 1e-8 && tard_red <= 1e-8 && eta_red <= 1e-8 {
                    continue;
                }
                let any_gpu_group = solvable.iter().any(|g| {
                    g.representative.required_gru_backend.is_some()
                        && cap.supports(&g.representative)
                });
                let gpu_waste = u8::from(
                    sp.capabilities.gru_backend != GruBackendCapability::Cpu && !any_gpu_group,
                );
                let min_mem_excess = solvable
                    .iter()
                    .filter(|g| cap.supports(&g.representative))
                    .map(|g| {
                        sp.safe_memory_mb
                            .saturating_sub(g.representative.min_memory_mb)
                    })
                    .min()
                    .unwrap_or(sp.safe_memory_mb);
                let replace = match best {
                    None => true,
                    Some((bg, bt, be, bw, bm, bi)) => {
                        if (gap_red - bg).abs() > 1e-6 {
                            gap_red > bg
                        } else if (tard_red - bt).abs() > 1e-6 {
                            tard_red > bt
                        } else if (eta_red - be).abs() > 1e-6 {
                            eta_red > be
                        } else {
                            (gpu_waste, min_mem_excess, si) < (bw, bm, bi)
                        }
                    }
                };
                if replace {
                    best = Some((gap_red, tard_red, eta_red, gpu_waste, min_mem_excess, si));
                }
            }
            match best {
                Some((gap_red, _, _, _, _, si)) => (Some(si), false, gap_red),
                None => (None, false, 0.),
            }
        };
        let Some(si) = picked else {
            break;
        };
        would_speedup_with_quota = true;
        if step >= remaining_quota {
            break;
        }
        let cap = spec_capacity(&specs[si], boot_secs);
        let served: Vec<usize> = solvable
            .iter()
            .enumerate()
            .filter_map(|(gi, g)| cap.supports(&g.representative).then_some(gi))
            .collect();
        served_groups_by_spec
            .entry(si)
            .or_default()
            .extend(served.iter().copied());
        sim_pool.push(cap.clone());
        chosen_indices.push(si);
        if is_cold_step {
            cold_served_groups_by_spec
                .entry(si)
                .or_default()
                .extend(served);
            cold_sim_pool.push(cap);
            cold_chosen_indices.push(si);
        }
        current = simulate_work(
            &solvable_work,
            &sim_pool,
            base_pool_len,
            horizon,
            starvation_threshold,
        );
        // When boot time meets or exceeds the target horizon, adding nodes cannot
        // reduce gap within the window; cap at one speculative launch per tick.
        if !is_cold_step && boot_secs >= horizon && picked_gap_reduction <= 1e-8 {
            break;
        }
    }

    let (launches, total_instances) = build_launch_plans(
        &chosen_indices,
        &served_groups_by_spec,
        &solvable,
        specs,
        boot_secs,
    );
    let (cold_launches, cold_instances) = build_launch_plans(
        &cold_chosen_indices,
        &cold_served_groups_by_spec,
        &solvable,
        specs,
        boot_secs,
    );
    let projected_eta_secs = if total_instances > 0 {
        let sim = simulate_work(
            &demand.work,
            &sim_pool,
            base_pool_len,
            horizon,
            starvation_threshold,
        );
        sim.eta_secs.is_finite().then_some(sim.eta_secs)
    } else {
        None
    };
    let cold_projected_eta_secs = if cold_instances > 0 {
        let sim = simulate_work(
            &demand.work,
            &cold_sim_pool,
            base_pool_len,
            horizon,
            starvation_threshold,
        );
        sim.eta_secs.is_finite().then_some(sim.eta_secs)
    } else {
        None
    };

    ActiveMultiSliceOutcome {
        launches,
        cold_launches,
        total_instances,
        cold_instances,
        any_spec_compatible,
        would_speedup_with_quota,
        projected_eta_secs,
        cold_projected_eta_secs,
        unsolvable_groups,
        disabled_specs,
        remaining_quota,
        current_gap: current.gap_core_secs,
        current_overdue: current.any_overdue,
    }
}

pub fn plan_shadow(
    demand: &SchedulerDemandSnapshot,
    base_pool: &[Capacity],
    specs: &[VerifiedInstanceSpec],
    disabled_specs: Vec<DisabledInstanceSpec>,
    settings: &AutoscalerRuntimeSettings,
    current_instances: usize,
    active_requested_instances: usize,
) -> ShadowMultiSlicePlan {
    let active_cloud_instances = current_instances.min(base_pool.len());
    let outcome = plan_active(
        demand,
        base_pool,
        specs,
        disabled_specs,
        settings,
        None,
        current_instances,
        active_cloud_instances,
    );
    let diff_from_active_launches =
        outcome.total_instances as i64 - active_requested_instances as i64;
    let shadow_reason = if !outcome.unsolvable_groups.is_empty() && outcome.total_instances == 0 {
        "unsolvable".into()
    } else if outcome.total_instances > 0 {
        "shadow_scale_up".into()
    } else if outcome.remaining_quota == 0
        && (outcome.current_gap > 1e-8 || outcome.current_overdue)
    {
        "quota_exhausted".into()
    } else {
        "sufficient".into()
    };

    ShadowMultiSlicePlan {
        recommended_launches: outcome.launches,
        total_recommended_instances: outcome.total_instances,
        unsolvable_groups: outcome.unsolvable_groups,
        disabled_specs: outcome.disabled_specs,
        diff_from_active_launches,
        shadow_reason,
    }
}
