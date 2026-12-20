#![allow(
    clippy::float_arithmetic,
    reason = "Estimated execution times and core-seconds for shadow planning"
)]
use super::specs::{DisabledInstanceSpec, VerifiedInstanceSpec};
use super::{AutoscalerRuntimeSettings, Capacity, DemandSlice};
use crate::SchedulerDemandSnapshot;
use qsuite_worker_proto::{ComputeKind, GruBackendCapability, WorkerTargetAbi};
use serde::Serialize;
use std::collections::BTreeMap;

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
    Capacity {
        threads: spec.vcpus,
        ready_secs: boot_secs,
        memory_mb: spec.safe_memory_mb,
        capabilities: spec.capabilities.clone(),
    }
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

fn constraint_specificity(s: &DemandSlice) -> u8 {
    u8::from(s.lightgbm)
        + u8::from(s.required_gru_backend.is_some())
        + u8::from(s.required_target_abi.is_some())
        + u8::from(s.min_memory_mb > 0)
}

/// Simulate all solvable groups sharing one unified node pool so no node's capacity
/// is ever double-counted across groups. Returns remaining core-secs at `horizon`.
fn simulate_shared_pool(groups: &[&DemandGroup], pool: &[Capacity], horizon: f64) -> f64 {
    let mut work: Vec<DemandSlice> = Vec::new();
    for g in groups {
        for s in &g.slices {
            if s.core_secs > 0. {
                work.push(s.clone());
            }
        }
    }
    if work.is_empty() {
        return 0.;
    }
    let mut remaining: Vec<f64> = work.iter().map(|w| w.core_secs).collect();
    let compatible: Vec<Vec<usize>> = work
        .iter()
        .map(|w| {
            pool.iter()
                .enumerate()
                .filter_map(|(i, n)| n.supports(w).then_some(i))
                .collect()
        })
        .collect();
    let mut order: Vec<usize> = (0..work.len()).collect();
    order.sort_by(|&a, &b| {
        compatible[a].len().cmp(&compatible[b].len()).then_with(|| {
            let sa = constraint_specificity(&work[a]);
            let sb = constraint_specificity(&work[b]);
            sb.cmp(&sa).then_with(|| {
                (remaining[b] / work[b].parallelism.max(1) as f64)
                    .total_cmp(&(remaining[a] / work[a].parallelism.max(1) as f64))
            })
        })
    });
    let mut now = 0.;
    while remaining.iter().any(|&r| r > 0.) {
        let mut next = f64::INFINITY;
        let mut free: Vec<usize> = pool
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
            let mut limit = work[i].parallelism.max(1);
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
            return remaining.iter().sum();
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
    0.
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

pub fn plan_shadow(
    demand: &SchedulerDemandSnapshot,
    base_pool: &[Capacity],
    specs: &[VerifiedInstanceSpec],
    disabled_specs: Vec<DisabledInstanceSpec>,
    settings: &AutoscalerRuntimeSettings,
    current_instances: usize,
    active_requested_instances: usize,
) -> ShadowMultiSlicePlan {
    let horizon = settings.target_backlog_secs.max(1) as f64;
    let boot_secs = settings.boot_estimate_secs as f64;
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
        let has_base = base_pool.iter().any(|c| c.supports(&rep));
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

    let solvable_refs: Vec<&DemandGroup> = solvable.iter().collect();
    let mut sim_pool: Vec<Capacity> = base_pool.to_vec();
    let mut current_gap = simulate_shared_pool(&solvable_refs, &sim_pool, horizon);
    let remaining_quota = settings.max_instances.saturating_sub(current_instances);
    let mut chosen_indices: Vec<usize> = Vec::new();
    let mut served_groups_by_spec: BTreeMap<usize, Vec<usize>> = BTreeMap::new();

    for _ in 0..remaining_quota {
        if current_gap <= 1e-8 || specs.is_empty() {
            break;
        }
        // Step 1: cold-start priority for the highest-priority solvable group with 0 pool nodes.
        let uncovered_idx = solvable.iter().position(|g| {
            !g.compatible_spec_indices.is_empty()
                && !sim_pool.iter().any(|c| c.supports(&g.representative))
        });
        let picked = if let Some(g_idx) = uncovered_idx {
            let g = &solvable[g_idx];
            g.compatible_spec_indices.iter().copied().min_by_key(|&si| {
                let (gpu_w, mem_e, _) = spec_waste_key(&specs[si], &g.representative);
                (gpu_w, mem_e, si)
            })
        } else {
            // Step 2: evaluate +1 of every verified spec on the shared pool.
            let mut best: Option<(f64, u8, u64, usize)> = None;
            for (si, sp) in specs.iter().enumerate() {
                let cap = spec_capacity(sp, boot_secs);
                if !solvable.iter().any(|g| cap.supports(&g.representative)) {
                    continue;
                }
                let mut trial = sim_pool.clone();
                trial.push(cap.clone());
                let next_gap = simulate_shared_pool(&solvable_refs, &trial, horizon);
                let reduction = current_gap - next_gap;
                if reduction <= 1e-8 {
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
                    Some((br, bg, bm, bi)) => {
                        if (reduction - br).abs() > 1e-6 {
                            reduction > br
                        } else {
                            (gpu_waste, min_mem_excess, si) < (bg, bm, bi)
                        }
                    }
                };
                if replace {
                    best = Some((reduction, gpu_waste, min_mem_excess, si));
                }
            }
            best.map(|(_, _, _, si)| si)
        };
        let Some(si) = picked else {
            break;
        };
        let cap = spec_capacity(&specs[si], boot_secs);
        let served: Vec<usize> = solvable
            .iter()
            .enumerate()
            .filter_map(|(gi, g)| cap.supports(&g.representative).then_some(gi))
            .collect();
        served_groups_by_spec.entry(si).or_default().extend(served);
        sim_pool.push(cap);
        chosen_indices.push(si);
        current_gap = simulate_shared_pool(&solvable_refs, &sim_pool, horizon);
    }

    let mut counts: BTreeMap<usize, usize> = BTreeMap::new();
    for si in chosen_indices {
        *counts.entry(si).or_insert(0) += 1;
    }
    let mut recommended_launches = Vec::new();
    let mut total_recommended_instances = 0usize;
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
        total_recommended_instances = total_recommended_instances.saturating_add(count);
        recommended_launches.push(SpecLaunchPlan {
            instance_type: sp.instance_type.clone(),
            count,
            vcpus: sp.vcpus,
            safe_memory_mb: sp.safe_memory_mb,
            fallback_types,
        });
    }

    let diff_from_active_launches =
        total_recommended_instances as i64 - active_requested_instances as i64;
    let shadow_reason = if !unsolvable_groups.is_empty() && total_recommended_instances == 0 {
        "unsolvable".into()
    } else if total_recommended_instances > 0 {
        "shadow_scale_up".into()
    } else if remaining_quota == 0 && current_gap > 1e-8 {
        "quota_exhausted".into()
    } else {
        "sufficient".into()
    };

    ShadowMultiSlicePlan {
        recommended_launches,
        total_recommended_instances,
        unsolvable_groups,
        disabled_specs,
        diff_from_active_launches,
        shadow_reason,
    }
}
