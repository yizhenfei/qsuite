use super::*;
use qsuite_factor_types::eval::Top5Screen;
use std::{
    path::PathBuf,
    sync::{Condvar, LazyLock, Mutex, MutexGuard},
    time::Duration,
};

// The registry coordinates writers only. Each task reads its own persisted
// reports and applies its own gates, mandatory members and ranking.
#[derive(Clone, Eq, Hash, PartialEq)]
struct WindowKey {
    db: PathBuf,
    eval: String,
    candidates: String,
    horizon: Option<usize>,
}

static FILLING: LazyLock<Mutex<HashSet<WindowKey>>> = LazyLock::new(Mutex::default);
static FILL_FINISHED: Condvar = Condvar::new();

fn filling() -> MutexGuard<'static, HashSet<WindowKey>> {
    FILLING.lock().unwrap_or_else(|e| e.into_inner())
}

struct CacheFill(WindowKey);

impl WindowKey {
    fn try_start(&self) -> Option<CacheFill> {
        filling()
            .insert(self.clone())
            .then(|| CacheFill(self.clone()))
    }

    fn wait(
        &self,
        stop: Option<&AtomicBool>,
        notify: impl FnOnce() -> Result<()>,
    ) -> Result<CacheFill> {
        let mut active = filling();
        if active.contains(self) {
            drop(active);
            notify()?;
            active = filling();
            while active.contains(self) {
                check_stop(stop)?;
                active = FILL_FINISHED
                    .wait_timeout(active, Duration::from_millis(100))
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
        }
        check_stop(stop)?;
        active.insert(self.clone());
        Ok(CacheFill(self.clone()))
    }
}

impl Drop for CacheFill {
    fn drop(&mut self) {
        filling().remove(&self.0);
        FILL_FINISHED.notify_all();
    }
}

#[test]
fn window_registration_is_scoped_and_unwind_safe() {
    let key = WindowKey {
        db: "one.db".into(),
        eval: "first".into(),
        candidates: "set".into(),
        horizon: Some(5),
    };
    let guard = key.try_start().unwrap();
    assert!(key.try_start().is_none());
    for independent in [
        WindowKey {
            db: "two.db".into(),
            ..key.clone()
        },
        WindowKey {
            eval: "second".into(),
            ..key.clone()
        },
        WindowKey {
            candidates: "other".into(),
            ..key.clone()
        },
        WindowKey {
            horizon: Some(10),
            ..key.clone()
        },
        WindowKey {
            horizon: None,
            ..key.clone()
        },
    ] {
        assert!(independent.try_start().is_some());
    }
    let result = std::panic::catch_unwind(move || {
        let _guard = guard;
        panic!("simulated backend panic");
    });
    assert!(result.is_err());
    assert!(key.try_start().is_some());
}

#[derive(Default)]
pub(super) struct EvaluationStats {
    reads: usize,
    screen_reads: usize,
    screen_hits: usize,
    full_hits: usize,
    screen_writes: usize,
    full_writes: usize,
    screen_write: Duration,
    screen_read: Duration,
    pub screened: usize,
    pub evaluated: usize,
    pub wait: Duration,
    pub read: Duration,
    pub write: Duration,
}

impl EvaluationStats {
    fn record(
        &self,
        scope: qsuite_worker_proto::observe::Scope,
        gate: Option<&Gate>,
        candidates: usize,
        required: usize,
    ) {
        use qsuite_worker_proto::observe::{event, us};
        event("evaluation", || {
            serde_json::json!({"scope":scope,"g":gate.map(|g|g.horizon),
            "candidates":candidates,"required":required,"screened":self.screened,"evaluated":self.evaluated,
            "full_hits":self.full_hits,"screen_hits":self.screen_hits,
            "screen_reads":self.screen_reads,"full_reads":self.reads,"screen_writes":self.screen_writes,"full_writes":self.full_writes,
            "screen_read_us":us(self.screen_read),"screen_write_us":us(self.screen_write),
            "full_read_us":us(self.read.saturating_sub(self.screen_read)),"full_write_us":us(self.write.saturating_sub(self.screen_write)),
            "wait_us":us(self.wait)})
        });
    }
}

fn timed<T>(elapsed: &mut Duration, operation: impl FnOnce() -> Result<T>) -> Result<T> {
    let start = Instant::now();
    let result = operation();
    *elapsed += start.elapsed();
    result
}

struct Gate {
    horizon: usize,
    min_ir: Option<f64>,
    min_net: Option<f64>,
    cost_bps: f64,
    ann: f64,
}

impl Gate {
    fn for_spec(spec: &FactorSetFilterSpec, ann: f64, study_fee_bps: f64) -> Option<Self> {
        let r = &spec.research;
        let options = [
            (5, r.min_top5_ir_5d, spec.min_net_top5_excess_5d),
            (10, r.min_top5_ir_10d, spec.min_net_top5_excess_10d),
            (20, r.min_top5_ir_20d, None),
            (1, r.min_top5_ir, None),
        ];
        let (horizon, min_ir, min_net) = options
            .into_iter()
            .find(|v| v.1.is_some())
            .or_else(|| options.into_iter().find(|v| v.2.is_some()))?;
        Some(Self {
            horizon,
            min_ir,
            min_net,
            cost_bps: spec.effective_round_trip_cost_bps(study_fee_bps),
            ann,
        })
    }

    fn rejects(&self, item: &Top5Screen) -> bool {
        // A full report also passes through JSON in storage. Resolve ties and
        // possible round-trip differences (including cancellation) there.
        let below = |metric: Option<f64>, bound: Option<f64>, scale: f64| {
            bound.is_some_and(|limit| {
                metric.is_none_or(|v| {
                    let tolerance =
                        16. * f64::EPSILON * scale.max(v.abs()).max(limit.abs()).max(1.);
                    v + tolerance < limit
                })
            })
        };
        below(item.ir, self.min_ir, 1.)
            || below(
                net_head_excess(
                    item.ann_excess,
                    item.one_sided_turnover,
                    self.horizon,
                    self.cost_bps,
                    self.ann,
                ),
                self.min_net,
                item.ann_excess.unwrap_or_default().abs(),
            )
    }
}

#[test]
fn gate_uses_only_configured_thresholds_and_defers_rounding_boundaries() {
    let mut item = Top5Screen {
        factor_id: 1,
        expr_hash: "expr".into(),
        ir: Some(2.8),
        ann_excess: Some(0.25),
        one_sided_turnover: Some(0.4),
    };
    assert!(Gate::for_spec(&FactorSetFilterSpec::default(), 242., 0.0).is_none());
    for (field, horizon) in [
        ("min_top5_ir", 1),
        ("min_top5_ir_5d", 5),
        ("min_top5_ir_10d", 10),
        ("min_top5_ir_20d", 20),
    ] {
        let spec = serde_json::from_value(serde_json::json!({ (field): 2.8 })).unwrap();
        let gate = Gate::for_spec(&spec, 242., 0.0).unwrap();
        assert_eq!(gate.horizon, horizon);
        for (ir, reject) in [
            (Some(2.8), false),
            (Some(2.8_f64.next_down()), false),
            (Some(2.7), true),
            (None, true),
        ] {
            item.ir = ir;
            assert_eq!(gate.rejects(&item), reject);
        }
    }
    for (field, horizon) in [
        ("min_net_top5_excess_5d", 5),
        ("min_net_top5_excess_10d", 10),
    ] {
        let bound = net_head_excess(Some(0.25), Some(0.4), horizon, 30., 365.).unwrap();
        let spec = serde_json::from_value(serde_json::json!({
            (field):bound, "round_trip_cost_bps":30.
        }))
        .unwrap();
        let gate = Gate::for_spec(&spec, 365., 0.0).unwrap();
        assert_eq!(gate.horizon, horizon);
        assert!(gate.min_ir.is_none());
        for (turnover, reject) in [
            (Some(0.4), false),
            (Some(0.4_f64.next_up()), false),
            (Some(0.5), true),
            (None, true),
        ] {
            item.one_sided_turnover = turnover;
            assert_eq!(gate.rejects(&item), reject);
        }
    }
}

pub(super) struct WindowEvaluation<'a> {
    pub store: &'a FactorService,
    pub prepared: &'a PrepareSeedEvalOutput,
    pub spec: &'a FactorSetFilterSpec,
    pub compiled: &'a [Candidate],
    pub input_digest: &'a str,
    pub ann: f64,
    pub stop: Option<&'a AtomicBool>,
}

type StageProgress<'a> = dyn FnMut(&str, usize, usize) -> Result<()> + 'a;

impl WindowEvaluation<'_> {
    /// Only missing, non-mandatory reports are eligible for early rejection.
    /// Without a backend, apply cached screens only and leave all misses pending.
    fn screen(
        &self,
        backend: Option<&mut dyn KernelBackend>,
        gate: &Gate,
        pending: &mut Vec<&Candidate>,
        required: &HashSet<i64>,
        progress: &mut StageProgress<'_>,
        stats: &mut EvaluationStats,
    ) -> Result<()> {
        let hash = &self.prepared.eval_config_hash;
        let ids: Vec<_> = pending
            .iter()
            .map(|c| c.id)
            .filter(|id| !required.contains(id))
            .collect();
        let before = stats.read;
        let mut screens = timed(&mut stats.read, || {
            self.store.load_top5_screens(hash, gate.horizon, &ids)
        })?;
        stats.screen_reads += 1;
        stats.screen_hits = screens.len();
        stats.screen_read += stats.read.saturating_sub(before);
        let missing: Vec<_> = pending
            .iter()
            .copied()
            .filter(|c| !required.contains(&c.id) && !screens.contains_key(&c.id))
            .collect();
        let total = missing.len();
        if total > 0
            && let Some(backend) = backend
        {
            stats.screened = total;
            let stage = format!("{} 日 Top 5% 初筛", gate.horizon);
            let count = self
                .compiled
                .iter()
                .filter(|c| !required.contains(&c.id))
                .count();
            progress(&stage, count - total, count)?;
            let supply = SupplyClear(backend, ComputeKind::ScreenTop5);
            supply.0.report_supply(supply.1, total, total);
            let req = ComputeRequest::ScreenTop5(ScreenTop5Batch {
                eval: self.prepared.eval.clone(),
                warmup_days: self.warmup_days(),
                horizon: gate.horizon,
                items: missing.iter().map(|c| (c.id, c.expr.clone())).collect(),
            });
            stream_compute(
                supply.0,
                req,
                Some(512),
                self.stop,
                |_backend, range, resp| {
                    let ComputeResponse::Top5Screened(out) = resp else {
                        return Err(invalid("expected Top5Screened"));
                    };
                    if out.eval_config_hash != *hash
                        || out.horizon != gate.horizon
                        || out.items.len() != range.len()
                        || out
                            .items
                            .iter()
                            .zip(&missing[range.clone()])
                            .any(|(item, c)| item.factor_id != c.id || item.expr_hash != c.hash)
                    {
                        return Err(invalid("rolling Top 5% batch mismatch"));
                    }
                    check_stop(self.stop)?;
                    let before = stats.write;
                    timed(&mut stats.write, || {
                        self.store
                            .upsert_top5_screens(hash, gate.horizon, &out.items)
                    })?;
                    stats.screen_writes += 1;
                    stats.screen_write += stats.write.saturating_sub(before);
                    screens.extend(out.items.into_iter().map(|s| (s.factor_id, s)));
                    let left = total - range.end;
                    progress(&stage, count - left, count)
                },
            )?;
        }
        pending.retain(|c| {
            required.contains(&c.id)
                || !screens
                    .get(&c.id)
                    .is_some_and(|s| s.expr_hash == c.hash && gate.rejects(s))
        });
        Ok(())
    }

    fn warmup_days(&self) -> usize {
        self.compiled
            .iter()
            .map(|c| c.warmup)
            .max()
            .unwrap_or_default()
    }

    fn evaluate_full(
        &self,
        backend: &mut dyn KernelBackend,
        pending: &[&Candidate],
        cached: usize,
        progress: &mut StageProgress<'_>,
        stats: &mut EvaluationStats,
    ) -> Result<()> {
        let total = pending.len();
        stats.evaluated = total;
        let prep = self.prepared;
        let supply = SupplyClear(backend, ComputeKind::EvalSeeds);
        supply.0.report_supply(supply.1, total, total);
        let req = ComputeRequest::EvalSeeds(EvalSeedBatch {
            eval: prep.eval.clone(),
            warmup_days: self.warmup_days(),
            fp: FingerprintConfig::default(),
            omit_series: true,
            items: pending
                .iter()
                .map(|c| EvalSeedItem {
                    factor_id: c.id,
                    expr_toml: c.expr.clone(),
                    need_eval: true,
                    need_fingerprint: false,
                })
                .collect(),
        });
        progress("完整评测", cached, cached + total)?;
        stream_compute(
            supply.0,
            req,
            Some(256),
            self.stop,
            |_backend, range, resp| {
                let ComputeResponse::SeedsEvaluated(out) = resp else {
                    return Err(invalid("expected SeedsEvaluated for rolling slice"));
                };
                if out.panel_scope != prep.panel_scope
                    || out.meta.panel_scope != prep.panel_scope
                    || out.meta.fp_config_hash != prep.fp_config_hash
                    || out.items.len() != range.len()
                {
                    return Err(invalid("rolling eval batch mismatch"));
                }
                check_window_scope(prep, &out.items)?;
                let mut reports = Vec::with_capacity(out.items.len());
                for (item, c) in out.items.iter().zip(&pending[range.clone()]) {
                    let report = item
                        .report
                        .as_ref()
                        .ok_or_else(|| invalid("missing rolling evaluation"))?;
                    if item.factor_id != c.id
                        || report.expr_hash != c.hash
                        || report.eval_config_hash != prep.eval_config_hash
                    {
                        return Err(invalid("rolling factor or evaluation hash mismatch"));
                    }
                    qsuite_worker_proto::gate::verify_eval_report_fee_bps(
                        report,
                        prep.eval.fee_bps,
                    )
                    .map_err(proto_error)?;
                    reports.push((item.factor_id, report));
                }
                check_stop(self.stop)?;
                timed(&mut stats.write, || {
                    self.store
                        .upsert_window_evals_and_fingerprints(&reports, &[])
                })?;
                stats.full_writes += 1;
                progress("完整评测", cached + range.end, cached + total)
            },
        )
    }

    fn key(&self, gate: Option<&Gate>) -> WindowKey {
        WindowKey {
            db: self.store.path().to_owned(),
            eval: self.prepared.eval_config_hash.clone(),
            candidates: self.input_digest.to_owned(),
            horizon: gate.map(|g| g.horizon),
        }
    }

    /// Fill only independent caches. The foreground always re-reads the
    /// window and backfills incumbents and final-window detail rows.
    pub(super) fn prefetch(&self, backend: &mut dyn KernelBackend) -> Result<()> {
        let gate = Gate::for_spec(self.spec, self.ann, self.prepared.eval.fee_bps);
        let Some(_fill) = self.key(gate.as_ref()).try_start() else {
            backend.observation().mark("fill_contended");
            return Ok(());
        };
        let ids: Vec<_> = self.compiled.iter().map(|c| c.id).collect();
        let mut stats = EvaluationStats::default();
        let cached = timed(&mut stats.read, || {
            self.store
                .cached_window_eval_ids(&self.prepared.eval_config_hash, &ids)
        })?;
        stats.reads += 1;
        stats.full_hits = cached.len();
        let mut pending: Vec<_> = self
            .compiled
            .iter()
            .filter(|c| !cached.contains(&c.id))
            .collect();
        let mut silent = |_: &str, _, _| Ok(());
        if !pending.is_empty()
            && let Some(gate) = &gate
        {
            let known = self.spec.include_ids.iter().copied().collect();
            self.screen(
                Some(backend),
                gate,
                &mut pending,
                &known,
                &mut silent,
                &mut stats,
            )?;
        }
        if !pending.is_empty() {
            self.evaluate_full(backend, &pending, cached.len(), &mut silent, &mut stats)?;
        }
        if qsuite_worker_proto::observe::enabled() {
            let required: HashSet<_> = self.spec.include_ids.iter().copied().collect();
            stats.record(
                backend.observation(),
                gate.as_ref(),
                ids.len(),
                ids.iter().filter(|id| required.contains(id)).count(),
            );
        }
        tracing::info!(
            window_end = %self.prepared.resolved_end,
            screened = stats.screened,
            evaluated = stats.evaluated,
            "rolling window prefetch completed"
        );
        Ok(())
    }

    pub fn ranked(
        &self,
        backend: &mut dyn KernelBackend,
        required: &HashSet<i64>,
        previous: &[i64],
        mut progress: impl FnMut(&str, usize, usize) -> Result<()>,
    ) -> Result<(Vec<FactorSetItemSummary>, EvaluationStats)> {
        let mut stats = EvaluationStats::default();
        let prev_set: HashSet<i64> = previous.iter().copied().collect();
        let mandatory_owned;
        let mandatory = if prev_set.is_empty() {
            required
        } else {
            let mut merged = required.clone();
            merged.extend(prev_set.iter().copied());
            mandatory_owned = merged;
            &mandatory_owned
        };
        let ids: Vec<_> = self.compiled.iter().map(|c| c.id).collect();
        let hash = &self.prepared.eval_config_hash;
        let study_fee_bps = self.prepared.eval.fee_bps;
        let gate = Gate::for_spec(self.spec, self.ann, study_fee_bps);
        let key = self.key(gate.as_ref());
        // Claim before reading so the uncontended path needs a single lookup.
        // A concurrent reader can still finish on a warm cache without waiting.
        let mut fill = key.try_start();
        let (mut reports, pending) = loop {
            check_stop(self.stop)?;
            let reports = timed(&mut stats.read, || {
                self.store.load_window_evals_by_hash(hash, &ids)
            })?;
            stats.reads += 1;
            stats.full_hits = reports.len();
            let mut pending: Vec<_> = self
                .compiled
                .iter()
                .filter(|c| !reports.contains_key(&c.id))
                .collect();
            if !pending.is_empty()
                && let Some(gate) = &gate
            {
                self.screen(
                    if fill.is_some() {
                        Some(&mut *backend)
                    } else {
                        None
                    },
                    gate,
                    &mut pending,
                    mandatory,
                    &mut progress,
                    &mut stats,
                )?;
            }
            if pending.is_empty() || fill.is_some() {
                break (reports, pending);
            }
            // The preceding fill may have committed only part of the window.
            // Discard the probe and reload under our own registration.
            drop(pending);
            drop(reports);
            fill = Some(timed(&mut stats.wait, || {
                key.wait(self.stop, || progress("等待同窗评测", 0, 0))
            })?);
        };
        if !pending.is_empty() {
            self.evaluate_full(backend, &pending, reports.len(), &mut progress, &mut stats)?;
            // Read back only the newly written rows, using the same stored
            // representation and rounding as historical reports.
            let written: Vec<_> = pending.iter().map(|c| c.id).collect();
            let more = timed(&mut stats.read, || {
                self.store.load_window_evals_by_hash(hash, &written)
            })?;
            stats.reads += 1;
            if more.len() != written.len() {
                return Err(invalid("incomplete rolling evaluation cache"));
            }
            reports.extend(more);
        }
        drop(fill);
        let spec = self.spec;
        let rolling = spec
            .rolling
            .as_ref()
            .ok_or_else(|| invalid("missing rolling spec"))?;
        let allow_soft_retain =
            rolling_select::retain_goal(spec.max_factors, rolling.max_replacements, prev_set.len())
                > 0;
        let included: HashSet<_> = spec.include_ids.iter().copied().collect();
        let mut items: Vec<_> = reports
            .into_values()
            .filter(|item| {
                !spec.exclude_ids.contains(&item.factor_id)
                    && (included.contains(&item.factor_id)
                        || rolling_select::passes_challenger_gate(
                            item,
                            spec,
                            self.ann,
                            study_fee_bps,
                        )
                        || (allow_soft_retain
                            && prev_set.contains(&item.factor_id)
                            && rolling_select::passes_incumbent_retain_gate(
                                item,
                                spec,
                                rolling,
                                self.ann,
                                study_fee_bps,
                            )))
            })
            .collect();
        sort_factor_set_items_with_ann(
            &mut items,
            spec.sort_by,
            spec.effective_round_trip_cost_bps(study_fee_bps),
            self.ann,
            rolling.eval_horizon,
        );
        if qsuite_worker_proto::observe::enabled() {
            stats.record(
                backend.observation(),
                gate.as_ref(),
                ids.len(),
                ids.iter().filter(|id| mandatory.contains(id)).count(),
            );
        }
        Ok((items, stats))
    }
}
