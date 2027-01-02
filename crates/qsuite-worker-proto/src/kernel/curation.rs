#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use super::*;
use qsuite_core::TradeDate;
use qsuite_eval::{NeutralizeMode, UniverseSpec};
use qsuite_factor::evaluate_on_panel;
type Result<T> = std::result::Result<T, ProtoError>;
#[cfg(test)]
mod unreadable_fingerprint;

fn date(value: &str) -> TradeDate {
    value.parse().expect("valid anchor date")
}
pub const SCREEN_BLOB_BUDGET: usize = MAX_MESSAGE_BYTES - 4 * 1024 * 1024;
pub const CURATION_FP: FingerprintConfig = FingerprintConfig {
    sample_days: 64,
    coarse_margin: 0.0,
    low_coverage_fallback: 0.20,
};
pub(super) fn calendar(data: &DataEngine) -> Result<Vec<TradeDate>> {
    Ok(data.trading_dates_from(date("1990-01-01"))?)
}

fn anchor(
    dates: &[TradeDate],
    etf: bool,
    window: qsuite_factor_types::CurationAnchorWindow,
    default_window: qsuite_factor_types::CurationAnchorWindow,
) -> Result<(EvalConfig, TradeDate, TradeDate)> {
    let first = dates[0];
    let latest = *dates.last().unwrap();
    let clamped_start = first.max(window.start_date);
    let clamped_end = latest.min(window.end_date);
    let overlap = if clamped_start <= clamped_end {
        dates
            .iter()
            .filter(|&&d| d >= clamped_start && d <= clamped_end)
            .count()
    } else {
        0
    };
    let (start, end) = if overlap >= 10 {
        (clamped_start, clamped_end)
    } else if window == default_window {
        (first, latest)
    } else {
        (window.start_date, window.end_date)
    };
    if start > end {
        return Err(ProtoError::Config("reversed anchor dates".into()));
    }
    let mut cfg = EvalConfig::new(start.max(dates[1]));
    cfg.end = Some(end);
    cfg.universe = if etf {
        UniverseSpec::AllEtf
    } else {
        UniverseSpec::AllStock
    };
    cfg.neutralize = Some(if etf {
        NeutralizeMode::None
    } else {
        NeutralizeMode::Sector
    });
    if dates.len() < 60 {
        cfg.min_list_days = 0;
    }

    Ok((cfg, start, end))
}
fn anchor_view(
    data: &mut DataEngine,
    cfg: &mut EvalConfig,
    warmup: usize,
    fields: FieldSet,
) -> Result<Arc<DataView>> {
    if cfg.neutralize == Some(NeutralizeMode::Sector) {
        match data.prepare_shared(&cfg.data_request(warmup, fields.clone())?) {
            Ok(view)
                if view
                    .obs_groups
                    .iter()
                    .flatten()
                    .any(|&g| g != qsuite_factor::MISSING_GROUP) =>
            {
                return Ok(view);
            }
            Err(e)
                if !e
                    .to_string()
                    .contains("security_industry missing from manifest") =>
            {
                return Err(e.into());
            }
            _ => cfg.neutralize = Some(NeutralizeMode::None),
        }
    }
    Ok(data.prepare_shared(&cfg.data_request(warmup, fields)?)?)
}
pub(super) fn compile(raw: &str) -> Result<CheckedFactor> {
    Ok(check_factor(&FactorSpec::parse_toml(raw)?)?)
}

#[cfg(test)]
thread_local! {
    static SEED_BATCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
pub(crate) fn classify_curate_health(
    forced: bool,
    obs_days: usize,
    health: &qsuite_eval::SignalXHealthSummary,
) -> (CurateHealthVerdict, bool) {
    use CurateHealthVerdict::*;
    if health.min_input_coverage.is_finite() && health.min_input_coverage < 0.10 {
        (Keep, true)
    } else if forced {
        (Keep, false)
    } else if !health.coverage_ratio.is_finite()
        || health.coverage_ratio < 0.05
        || health.valid_days < (obs_days / 10).clamp(1, 20)
    {
        (LowCoverage, false)
    } else if !health.max_tie_ratio.is_finite() || health.max_tie_ratio > 0.98 {
        (DegenerateTies, false)
    } else {
        (Keep, false)
    }
}

impl KernelSession<'_> {
    pub(super) fn prepare_curation(
        &mut self,
        r: PrepareCurationRequest,
    ) -> Result<PrepareCurationOutput> {
        r.anchor_config.validate().map_err(ProtoError::Config)?;
        if r.market == qsuite_core::MarketDomain::Crypto {
            return Ok(PrepareCurationOutput {
                market: r.market,
                stock: None,
                etf: None,
                crypto_window: Some(r.anchor_config.crypto),
            });
        }
        let dates = calendar(self.data)?;
        if dates.len() < 3 {
            return Err(ProtoError::Config(
                "curation requires three trading days".into(),
            ));
        }
        let defaults = qsuite_factor_types::CurationAnchorConfig::default();
        let (mut stock_cfg, stock_start, stock_end) = anchor(
            &dates,
            false,
            r.anchor_config.cn_a_stock,
            defaults.cn_a_stock,
        )?;
        let (etf_cfg, etf_start, etf_end) =
            anchor(&dates, true, r.anchor_config.cn_a_etf, defaults.cn_a_etf)?;
        let view = anchor_view(self.data, &mut stock_cfg, 0, FieldSet::new())?;
        let ctx = EvalContext(&view);
        Ok(PrepareCurationOutput {
            market: r.market,
            stock: Some(PreparedCurationAxis {
                fp_hash: Some(ctx.fingerprint_config_hash(&stock_cfg, &CURATION_FP)),
                panel_scope: Some(ctx.panel_cache_scope(&stock_cfg)),
                cfg: stock_cfg,
                start: stock_start,
                end: stock_end,
            }),
            etf: Some(PreparedCurationAxis {
                fp_hash: None,
                panel_scope: None,
                cfg: etf_cfg,
                start: etf_start,
                end: etf_end,
            }),
            crypto_window: None,
        })
    }

    pub(super) fn curate_inspect(
        &mut self,
        r: CurateInspectBatch,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<CurateInspectOutput> {
        let CurateInspectBatch {
            mut eval,
            fp,
            warmup_days,
            items,
        } = r;
        let jobs = items
            .into_iter()
            .map(|item| Ok((compile(&item.expr_toml)?, item)))
            .collect::<Result<Vec<_>>>()?;
        let fields = FieldSet::from_batch(jobs.iter().map(|(checked, _)| checked));
        let view = anchor_view(self.data, &mut eval, warmup_days, fields)?;
        let meta = meta(&view, &eval, &fp);
        let resolved_eval = eval.clone();
        let (results, _) = eval_pool_with_progress(
            self.pool,
            jobs,
            stop,
            on_progress,
            move |(checked, item), stop| -> Result<_> {
                use CurateHealthVerdict::*;
                check_stop(stop)?;
                let ctx = EvalContext(&view);
                let signal = evaluate_on_panel(&checked, ctx.panel_view(), ctx.mask())?.values;
                check_stop(stop)?;
                let health = ctx.inspect_signal_x_health(
                    &signal,
                    checked.warmup_days,
                    &FieldSet::from_checked(&checked),
                )?;
                let (verdict, sparse_input_exempt) =
                    classify_curate_health(item.forced, ctx.obs_dates.len(), &health);

                let fingerprint = if verdict == Keep && !sparse_input_exempt {
                    Some(
                        ctx.dedup_panel_and_fingerprint(&signal, checked.warmup_days, &eval, &fp)?
                            .1,
                    )
                } else {
                    None
                };
                Ok((
                    CurateInspectResult {
                        factor_id: item.factor_id,
                        verdict,
                        sparse_input_exempt,
                        coverage_ratio: health.coverage_ratio,
                        max_tie_ratio: health.max_tie_ratio,
                        rank_autocorr_1d: health.rank_autocorr_1d,
                        fingerprint: None,
                    },
                    fingerprint,
                ))
            },
        );
        check_stop(stop)?;
        let mut blobs = Vec::new();
        let mut items = Vec::with_capacity(results.len());
        for result in results {
            let (mut item, fp) = result?;
            item.fingerprint = fp
                .map(|fp| WireFingerprint::attach(fp, &mut blobs))
                .transpose()?;
            items.push(item);
        }
        if blobs.len() > SCREEN_BLOB_BUDGET {
            return Err(ProtoError::TooLarge);
        }
        Ok(CurateInspectOutput {
            meta,
            resolved_eval,
            items,
            blobs,
        })
    }

    pub(super) fn prepare_seed_eval(
        &mut self,
        r: PrepareSeedEvalRequest,
    ) -> Result<PrepareSeedEvalOutput> {
        let dates = calendar(self.data)?;
        if dates.len() < 3 {
            return Err(ProtoError::Config(
                "seeding requires three trading days".into(),
            ));
        }
        let latest = *dates.last().unwrap();
        let resolved_end = r.segment_end.unwrap_or(latest).min(latest);
        let mut eval = EvalConfig::new(dates[1].max(r.segment_start));
        eval.end = Some(resolved_end);
        eval.universe = r.universe;
        eval.scope_universe = r.scope_universe;
        eval.benchmark = Some(r.benchmark);
        eval.min_list_days = r
            .min_list_days
            .try_into()
            .map_err(|_| ProtoError::Config("invalid min_list_days".into()))?;
        eval.neutralize = Some(r.neutralize);
        eval.exec_price = r.exec_price;
        eval.fee_bps = qsuite_eval::validate_fee_bps(r.fee_bps)
            .map_err(|e| ProtoError::Config(e.to_string()))?;
        eval.custom_head = r.custom_head;
        eval.periods_per_year = r.periods_per_year;
        let view = self
            .data
            .prepare_projection_shared(&eval.signal_data_request(0, FieldSet::new())?)?;
        let ctx = EvalContext(&view);
        Ok(PrepareSeedEvalOutput {
            eval_config_hash: ctx.base_eval_config_hash(&eval),
            fp_config_hash: ctx.fingerprint_config_hash(&eval, &FingerprintConfig::default()),
            panel_scope: ctx.panel_cache_scope(&eval),
            eval,
            resolved_end,
            calendar_dates: dates.iter().map(|d| d.to_string()).collect(),
        })
    }

    pub(super) fn screen_top5(
        &mut self,
        r: ScreenTop5Batch,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
        probe: Option<Arc<qsuite_factor::RankObservation>>,
    ) -> Result<ScreenTop5Output> {
        r.validate()?;
        let jobs = r
            .items
            .into_iter()
            .map(|(id, raw)| {
                check_stop(stop)?;
                Ok((id, compile(&raw)?))
            })
            .collect::<Result<Vec<_>>>()?;
        let fields = FieldSet::from_batch(jobs.iter().map(|(_, c)| c));
        let view = self
            .data
            .prepare_shared(&r.eval.signal_data_request(r.warmup_days, fields)?)?;
        check_stop(stop)?;
        let eval_config_hash = EvalContext(&view).base_eval_config_hash(&r.eval);
        let mut batch = EvalBatch::without_forward_returns(self.pool, view, r.eval);
        if jobs.len() >= 2 {
            batch = batch.with_shared_expressions(jobs.iter().map(|(_, c)| c));
        }
        let horizon = r.horizon;
        let (results, _) = eval_pool_with_progress(
            self.pool,
            jobs,
            stop,
            on_progress,
            move |(factor_id, checked), stop| -> Result<_> {
                check_stop(stop)?;
                let (ann_excess, ir, one_sided_turnover) =
                    batch.evaluate_top5_observed(&checked.spec, horizon, probe.as_deref())?;
                Ok(qsuite_factor_types::eval::Top5Screen {
                    factor_id,
                    expr_hash: checked.expr_hash,
                    ann_excess,
                    ir,
                    one_sided_turnover,
                })
            },
        );
        check_stop(stop)?;
        let output = ScreenTop5Output {
            eval_config_hash,
            horizon,
            items: results.into_iter().collect::<Result<_>>()?,
        };
        output.validate_metrics()?;
        Ok(output)
    }

    pub(super) fn eval_seeds(
        &mut self,
        r: EvalSeedBatch,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<EvalSeedOutput> {
        let EvalSeedBatch {
            eval,
            warmup_days,
            omit_series,
            fp,
            items,
        } = r;
        let jobs = items
            .into_iter()
            .map(|item| Ok((compile(&item.expr_toml)?, item)))
            .collect::<Result<Vec<_>>>()?;
        let fields = FieldSet::from_batch(jobs.iter().map(|(c, _)| c));
        let view = self
            .data
            .prepare_shared(&eval.data_request(warmup_days, fields)?)?;
        let meta = super::meta(&view, &eval, &fp);
        let panel_scope = meta.panel_scope.clone();
        let eval_count = jobs.iter().filter(|(_, item)| item.need_eval).count();
        let (results, _) = if eval_count == 0 {
            eval_pool_with_progress(
                self.pool,
                jobs,
                stop,
                on_progress,
                move |(checked, item), stop| -> Result<_> {
                    check_stop(stop)?;
                    let ctx = EvalContext(&view);
                    let fingerprint = item
                        .need_fingerprint
                        .then(|| ctx.extract_fingerprint(&checked.spec, &eval, &fp))
                        .transpose()?;
                    Ok((item.factor_id, None, fingerprint))
                },
            )
        } else {
            #[cfg(test)]
            SEED_BATCHES.set(SEED_BATCHES.get() + 1);
            let mut batch = EvalBatch::new(self.pool, view, eval, eval_count);
            if eval_count >= 2 {
                batch = batch.with_shared_expressions(
                    jobs.iter()
                        .filter(|(_, item)| item.need_eval)
                        .map(|(c, _)| c),
                );
            }
            eval_pool_with_progress(
                self.pool,
                jobs,
                stop,
                on_progress,
                move |(checked, item), stop| -> Result<_> {
                    check_stop(stop)?;
                    let ctx = batch.context();
                    let (report, fingerprint) = if item.need_eval {
                        let (mut report, signal, _) =
                            batch.evaluate_with_signal_and_timing(&checked.spec)?;
                        if omit_series {
                            report.daily = Vec::new();
                            report.ic_series = Vec::new();
                        }
                        let fingerprint = item
                            .need_fingerprint
                            .then(|| {
                                ctx.fingerprint_from_signal(
                                    &signal,
                                    report.config.warmup_days,
                                    batch.config(),
                                    &fp,
                                )
                            })
                            .transpose()?;
                        (Some(report), fingerprint)
                    } else {
                        (
                            None,
                            item.need_fingerprint
                                .then(|| {
                                    ctx.extract_fingerprint(&checked.spec, batch.config(), &fp)
                                })
                                .transpose()?,
                        )
                    };
                    Ok((item.factor_id, report, fingerprint))
                },
            )
        };
        check_stop(stop)?;
        let mut blobs = Vec::new();
        let mut items = Vec::with_capacity(results.len());
        for result in results {
            let (factor_id, report, fingerprint) = result?;
            items.push(EvalSeedResult {
                factor_id,
                report,
                fingerprint: fingerprint
                    .map(|v| WireFingerprint::attach(v, &mut blobs))
                    .transpose()?,
            });
        }
        Ok(EvalSeedOutput {
            panel_scope,
            meta,
            items,
            blobs,
        })
    }
}

use qsuite_eval::{PreparedFingerprint, screen_prepared, screen_prepared_signed};
use std::sync::Mutex;

#[derive(Default)]
struct RepBucket {
    revision: u64,
    reps: HashMap<i64, Arc<PreparedFingerprint>>,
    bytes: usize,
    last_used: Option<Instant>,
}

#[derive(Default)]
pub struct CurationRepCache(Mutex<HashMap<String, RepBucket>>);

impl CurationRepCache {
    pub(super) fn evict_idle(&self) {
        self.trim_idle(0);
    }
    pub(super) fn trim_idle(&self, target: usize) -> usize {
        let mut cache = self.0.lock().unwrap();
        let mut used = cache.values().map(|b| b.bytes).sum::<usize>();
        if target > 0 && used <= target {
            return used;
        }
        let mut idle: Vec<_> = cache
            .iter()
            .filter(|(_, b)| b.reps.values().all(|r| Arc::strong_count(r) == 1))
            .map(|(key, b)| (b.bytes <= target, b.last_used, key.clone()))
            .collect();
        idle.sort_unstable();
        let mut retired = Vec::new();
        for (_, _, key) in idle {
            if target > 0 && used <= target {
                break;
            }
            if let Some(bucket) = cache.remove(&key) {
                used -= bucket.bytes;
                retired.push(bucket);
            }
        }
        drop(cache);
        used
    }
    pub(super) fn oldest_idle_instant(&self) -> Option<Instant> {
        let cache = self.0.lock().unwrap();
        cache
            .values()
            .filter(|b| b.reps.values().all(|r| Arc::strong_count(r) == 1))
            .filter_map(|b| b.last_used)
            .min()
    }
    pub(super) fn evict_one_oldest_idle(&self) -> usize {
        let mut cache = self.0.lock().unwrap();
        let oldest = cache
            .iter()
            .filter(|(_, b)| b.reps.values().all(|r| Arc::strong_count(r) == 1))
            .min_by_key(|(_, b)| b.last_used)
            .map(|(k, _)| k.clone());
        let Some(key) = oldest else {
            return 0;
        };
        let bucket = cache.remove(&key).unwrap();
        let freed = bucket.bytes;
        drop(cache);
        drop(bucket);
        freed
    }
    pub(super) fn usage(&self) -> (usize, usize) {
        self.0
            .lock()
            .unwrap()
            .values()
            .fold((0, 0), |(bytes, count), bucket| {
                (bytes + bucket.bytes, count + bucket.reps.len())
            })
    }
    pub(super) fn stats(&self) -> (usize, usize, usize, Option<Instant>) {
        let cache = self.0.lock().unwrap();
        let mut used = 0usize;
        let mut reclaimable = 0usize;
        let mut entries = 0usize;
        let mut oldest_idle: Option<Instant> = None;
        for bucket in cache.values() {
            used = used.saturating_add(bucket.bytes);
            entries = entries.saturating_add(bucket.reps.len());
            if bucket.reps.values().all(|r| Arc::strong_count(r) == 1) {
                reclaimable = reclaimable.saturating_add(bucket.bytes);
                if let Some(t) = bucket.last_used
                    && oldest_idle.is_none_or(|best| t < best)
                {
                    oldest_idle = Some(t);
                }
            }
        }
        (used, reclaimable, entries, oldest_idle)
    }
}

impl KernelSession<'_> {
    pub fn curate_screen(
        &self,
        r: CurateScreenBatch,
        stop: &AtomicBool,
    ) -> Result<CurateScreenOutput> {
        use CurateScreenOutput::*;
        r.expanded_bytes()?;
        let CurateScreenBatch {
            bucket_key,
            include_intra_candidates,
            signed,
            scope,
            fp_config_hash,
            threshold,
            fp,
            base_revision,
            new_revision,
            representative_count: _,
            added_reps,
            removed_rep_ids,
            candidates,
            blobs,
        } = r;
        let cache_key = bucket_key.unwrap_or_else(|| fp_config_hash.clone());
        if scope == ScreenScope::Bucket
            && base_revision != 0
            && self
                .curation
                .0
                .lock()
                .unwrap()
                .get(&cache_key)
                .map(|b| b.revision)
                != Some(base_revision)
        {
            return Ok(NeedsFullSync);
        }
        let added = added_reps.len();
        let jobs = added_reps
            .into_iter()
            .chain(candidates)
            .enumerate()
            .collect();
        let hash = fp_config_hash;
        let (prepared, _) =
            self.pool
                .evaluate_cancellable(jobs, stop, move |(idx, rep), stop| -> Result<_> {
                    check_stop(stop)?;
                    if rep.fingerprint.fp_config_hash != hash {
                        return Err(ProtoError::Invalid("curation fingerprint config"));
                    }
                    let rep_id = (idx < added).then_some(rep.factor_id);
                    let fp = rep.fingerprint.unpack_with_rep_id(&blobs, rep_id)?;
                    Ok((rep.factor_id, Arc::new(PreparedFingerprint::new(fp))))
                });
        check_stop(stop)?;
        let mut prepared = prepared.into_iter().collect::<Result<Vec<_>>>()?;
        let candidates = prepared.split_off(added);
        // Phase 1: Under short lock, validate base_revision and construct an immutable
        // read-only view WITHOUT mutating bucket.reps or bucket.revision until compute finishes.
        let removed_set: HashSet<i64> = removed_rep_ids.iter().copied().collect();
        let mut added_dedup: HashMap<i64, Arc<PreparedFingerprint>> =
            HashMap::with_capacity(prepared.len());
        for (id, rep) in &prepared {
            added_dedup.insert(*id, rep.clone());
        }
        let existing: Vec<(i64, Arc<PreparedFingerprint>)> = match scope {
            ScreenScope::Frame => prepared.clone(),
            ScreenScope::Bucket => {
                let cache = self.curation.0.lock().unwrap();
                if base_revision == 0 {
                    added_dedup
                        .iter()
                        .map(|(&id, rep)| (id, rep.clone()))
                        .collect()
                } else {
                    let Some(bucket) = cache.get(&cache_key) else {
                        return Ok(NeedsFullSync);
                    };
                    if bucket.revision != base_revision {
                        return Ok(NeedsFullSync);
                    }
                    let mut merged = Vec::with_capacity(bucket.reps.len() + added_dedup.len());
                    for (&id, rep) in &bucket.reps {
                        if !removed_set.contains(&id) && !added_dedup.contains_key(&id) {
                            merged.push((id, rep.clone()));
                        }
                    }
                    for (&id, rep) in &added_dedup {
                        merged.push((id, rep.clone()));
                    }
                    merged
                }
            }
        };
        let positions: HashMap<_, _> = candidates
            .iter()
            .enumerate()
            .map(|(index, (id, _))| (*id, index))
            .collect();
        let existing = existing
            .into_iter()
            .map(|(id, rep)| (positions.get(&id).copied().unwrap_or(usize::MAX), (id, rep)))
            .collect::<Vec<_>>();
        let n = candidates.len() as u64;
        let intra_pairs = if include_intra_candidates {
            n * n.saturating_sub(1) / 2
        } else {
            0
        };
        let comparisons = existing
            .iter()
            .map(|(position, _)| (*position).min(candidates.len()) as u64)
            .sum::<u64>()
            + intra_pairs;
        // Phase 2: Cancellable screening outside lock.
        let (rows, _) = self.pool.evaluate_cancellable(
            (0..candidates.len()).collect(),
            stop,
            move |idx, stop| -> Result<_> {
                check_stop(stop)?;
                let (_, cand) = &candidates[idx];
                let intra = if include_intra_candidates {
                    &candidates[..idx]
                } else {
                    &[]
                };
                let reps = existing
                    .iter()
                    .filter_map(|(position, rep)| (*position > idx).then_some(rep))
                    .chain(intra)
                    .map(|(i, p)| (*i, p.as_ref()));
                let mut hits = if signed {
                    screen_prepared_signed(cand.raw(), reps, threshold, &fp)?
                } else {
                    screen_prepared(cand.raw(), reps, threshold, &fp)?
                };
                if signed {
                    hits.sort_by(|a, b| {
                        b.approx_corr
                            .total_cmp(&a.approx_corr)
                            .then(a.id.cmp(&b.id))
                    });
                } else {
                    hits.sort_by(|a, b| {
                        b.approx_abs_corr
                            .total_cmp(&a.approx_abs_corr)
                            .then(a.id.cmp(&b.id))
                    });
                }
                Ok(hits
                    .into_iter()
                    .map(|hit| CoarseMatchWire {
                        id: hit.id,
                        approx_abs_corr: hit.approx_abs_corr,
                        approx_corr: hit.approx_corr,
                    })
                    .collect())
            },
        );
        check_stop(stop)?;
        let matches: Vec<Vec<CoarseMatchWire>> = rows.into_iter().collect::<Result<_>>()?;
        // Phase 3: Commit new revision atomically only after screening completes cleanly.
        // Passthrough frames (`Frame` with `new_revision == 0`) intentionally bypass the cache.
        if !(scope == ScreenScope::Frame && new_revision == 0) {
            let mut cache = self.curation.0.lock().unwrap();
            let bucket = if base_revision == 0 {
                let entry = cache.entry(cache_key).or_default();
                *entry = RepBucket::default();
                Some(entry)
            } else {
                cache
                    .get_mut(&cache_key)
                    .filter(|b| b.revision == base_revision)
            };
            if let Some(bucket) = bucket {
                for id in removed_rep_ids {
                    if let Some(old) = bucket.reps.remove(&id) {
                        bucket.bytes -= old.heap_bytes();
                    }
                }
                for (id, rep) in prepared {
                    bucket.bytes += rep.heap_bytes();
                    if let Some(old) = bucket.reps.insert(id, rep) {
                        bucket.bytes -= old.heap_bytes();
                    }
                }
                bucket.revision = new_revision;
                bucket.last_used = Some(Instant::now());
            }
        }
        Ok(Screened {
            comparisons,
            matches,
        })
    }
}

#[cfg(test)]
fn screen_kernel() -> ComputeKernel {
    ComputeKernel::new(
        Arc::new(SharedDataEngine::new(qsuite_store::DataStore::new(
            "unused",
        ))),
        Arc::new(ComputePool::new(4)),
        Arc::new(DedupPanelCache::new(1024)),
    )
}

#[cfg(test)]
fn screen_batch(
    base_revision: u64,
    new_revision: u64,
    added: &[i64],
    removed: &[i64],
    candidates: &[i64],
) -> CurateScreenBatch {
    let mut blobs = Vec::new();
    let mut wire = |&factor_id: &i64| WireCurationRep {
        factor_id,
        fingerprint: WireFingerprint::attach(test_fingerprint(factor_id), &mut blobs).unwrap(),
    };
    CurateScreenBatch {
        bucket_key: None,
        include_intra_candidates: true,
        signed: false,
        scope: ScreenScope::Bucket,
        fp_config_hash: "test".into(),
        threshold: 0.88,
        fp: CURATION_FP,
        base_revision,
        new_revision,
        representative_count: added.len(),
        added_reps: added.iter().map(&mut wire).collect(),
        removed_rep_ids: removed.to_vec(),
        candidates: candidates.iter().map(&mut wire).collect(),
        blobs,
    }
}

#[cfg(test)]
fn test_fingerprint(id: i64) -> FactorFingerprint {
    let d = date("2024-01-01");
    FactorFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("test").unwrap(),
        data_latest_date: d,
        start_date: d,
        end_date: d,
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::None,
        sample_days: 1,
        security_count: 4,
        coverage_ratio: 1.0,
        data: if id == 9 {
            vec![1, 3, -3, -1]
        } else {
            vec![1, 4, -4, -1]
        },
    }
}

#[test]
fn screen_buckets_isolate_revisions_and_representatives() {
    use CurateScreenOutput::*;
    let kernel = screen_kernel();
    let run = |key: &str, mut batch: CurateScreenBatch| {
        batch.bucket_key = Some(key.into());
        let ComputeResponse::CurationScreened(out) = kernel
            .execute(ComputeRequest::CurateScreen(batch), &AtomicBool::new(false))
            .unwrap()
        else {
            panic!()
        };
        out
    };
    run("a", screen_batch(0, 1, &[3], &[], &[]));
    assert!(matches!(
        run("b", screen_batch(1, 2, &[], &[], &[])),
        NeedsFullSync
    ));
    run("b", screen_batch(0, 1, &[4], &[], &[]));
    for (key, rep) in [("a", 3), ("b", 4)] {
        let Screened {
            matches,
            comparisons: 1,
        } = run(key, screen_batch(1, 2, &[], &[], &[1]))
        else {
            panic!()
        };
        assert_eq!(matches[0].iter().map(|m| m.id).collect::<Vec<_>>(), [rep]);
    }
}

#[test]
fn full_screen_tail_after_eviction_never_publishes_an_incomplete_revision() {
    use CurateScreenOutput::*;
    let kernel = screen_kernel();
    let stop = AtomicBool::new(false);
    let run = |batch| {
        let ComputeResponse::CurationScreened(out) = kernel
            .execute(ComputeRequest::CurateScreen(batch), &stop)
            .unwrap()
        else {
            panic!()
        };
        out
    };
    let mut head = screen_batch(0, 10, &[3], &[], &[1]);
    head.scope = ScreenScope::Frame;
    assert!(matches!(run(head), Screened { comparisons: 1, .. }));
    kernel.curation.evict_idle();
    assert_eq!(kernel.curation.usage().1, 0);
    let mut tail = screen_batch(10, 20, &[4], &[], &[1]);
    tail.scope = ScreenScope::Frame;
    tail.include_intra_candidates = false;
    let Screened {
        matches,
        comparisons: 1,
    } = run(tail.clone())
    else {
        panic!()
    };
    assert_eq!(matches[0][0].id, 4);
    assert!(matches!(
        run(screen_batch(20, 20, &[], &[], &[1])),
        NeedsFullSync
    ));
    run(screen_batch(0, 30, &[6], &[], &[]));
    assert!(matches!(run(tail), Screened { comparisons: 1, .. }));
    let Screened {
        matches,
        comparisons: 1,
    } = run(screen_batch(30, 30, &[], &[], &[1]))
    else {
        panic!()
    };
    assert_eq!(matches[0][0].id, 6);
}

#[test]
fn screen_cache_trims_cold_buckets_and_keeps_live_references() {
    let kernel = screen_kernel();
    let run = |key: &str, mut batch: CurateScreenBatch| {
        batch.bucket_key = Some(key.into());
        kernel
            .execute(ComputeRequest::CurateScreen(batch), &AtomicBool::new(false))
            .unwrap()
    };
    for key in ["a", "b", "c"] {
        run(key, screen_batch(0, 1, &[3], &[], &[]));
    }
    let (bytes, count) = kernel.curation.usage();
    assert_eq!(count, 3);
    let one = bytes / 3;
    let held = {
        let mut cache = kernel.curation.0.lock().unwrap();
        cache.get_mut("b").unwrap().last_used =
            Some(Instant::now() - std::time::Duration::from_secs(1));
        cache["c"].reps[&3].clone()
    };
    run("a", screen_batch(1, 2, &[], &[], &[1]));
    assert_eq!(kernel.curation.trim_idle(bytes), bytes);
    assert_eq!(kernel.curation.trim_idle(2 * one), 2 * one);
    assert!(!kernel.curation.0.lock().unwrap().contains_key("b"));
    assert!(matches!(
        run("a", screen_batch(2, 3, &[], &[], &[1])),
        ComputeResponse::CurationScreened(CurateScreenOutput::Screened { comparisons: 1, .. })
    ));
    assert_eq!(kernel.curation.trim_idle(0), one);
    assert!(kernel.curation.0.lock().unwrap().contains_key("c"));
    drop(held);
    kernel.curation.evict_idle();
    assert_eq!(kernel.curation.usage(), (0, 0));
}

#[test]
fn pressure_preserves_small_screen_deltas_and_drops_oversized_buckets() {
    let kernel = screen_kernel();
    let run = |batch| {
        kernel
            .execute(ComputeRequest::CurateScreen(batch), &AtomicBool::new(false))
            .unwrap()
    };
    run(screen_batch(0, 1, &[3], &[], &[]));
    let mut telemetry = kernel.telemetry();
    telemetry.memory_pressure = true;
    telemetry.memory_safe_limit_mb = 1024;
    kernel.rebalance_caches(&telemetry);
    assert!(matches!(
        run(screen_batch(1, 2, &[], &[], &[1])),
        ComputeResponse::CurationScreened(CurateScreenOutput::Screened { comparisons: 1, .. })
    ));
    let ids: Vec<_> = (10..30).collect();
    run(screen_batch(2, 3, &ids, &[], &[]));
    assert!(kernel.curation.usage().0 > kernel.panel_cache.max_bytes() / 8);
    kernel.rebalance_caches(&telemetry);
    assert_eq!(kernel.curation.usage(), (0, 0));
}

#[test]
fn memory_pressure_evicts_idle_screen_buckets() {
    let kernel = screen_kernel();
    let stop = AtomicBool::new(false);
    kernel
        .execute(
            ComputeRequest::CurateScreen(screen_batch(0, 1, &[3], &[], &[])),
            &stop,
        )
        .unwrap();
    assert_eq!(kernel.curation.usage().1, 1);
    let guard = kernel.memory_guard(&WorkerHello {
        worker_id: "test".into(),
        session_id: "test".into(),
        name: "test".into(),
        kind: WorkerKind::Local,
        memory_limit_mb: 1,
        capabilities: WorkerCapabilities::new(false),
        build_id: QSUITE_BUILD_ID.into(),
        protocol_version: PROTOCOL_VERSION,
        pid: 1,
        cpu_cores: 4,
        compute_threads: 4,
        total_memory_mb: 1024,
        field_cache_limit_mb: 0,
        dedup_cache_limit_mb: 0,
        cas_disk_limit_mb: 0,
        combine_slots: 1,
        scratch_volume_id: None,
        scratch_total_bytes: 0,
        scratch_reserve_bytes: 0,
    });
    assert!(kernel.report(&guard).memory_pressure);
    assert_eq!(kernel.curation.usage(), (0, 0));
    assert!(matches!(
        kernel.execute(
            ComputeRequest::CurateScreen(screen_batch(1, 2, &[], &[], &[1])),
            &stop
        ),
        Ok(ComputeResponse::CurationScreened(
            CurateScreenOutput::NeedsFullSync
        ))
    ));
}

#[test]
fn screen_intra_candidate_flag_controls_estimate_comparisons_and_matches() {
    let kernel = screen_kernel();
    for (include, expected, hits) in [(false, 2, vec![3]), (true, 3, vec![1, 3])] {
        let mut batch = screen_batch(0, 1, &[3], &[], &[1, 2]);
        batch.include_intra_candidates = include;
        let req = ComputeRequest::CurateScreen(batch);
        assert_eq!(req.estimated_units(), expected);
        let ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
            comparisons,
            matches,
        }) = kernel.execute(req, &AtomicBool::new(false)).unwrap()
        else {
            panic!()
        };
        assert_eq!(comparisons, expected as u64);
        assert_eq!(matches[1].iter().map(|m| m.id).collect::<Vec<_>>(), hits);
    }
}

#[test]
fn parallel_screen_preserves_bits_ties_and_cache_revisions() {
    let kernel = screen_kernel();
    let stop = AtomicBool::new(false);
    let run = |base_revision, new_revision, added: &[i64], removed: &[i64], candidates: &[i64]| {
        let req = screen_batch(base_revision, new_revision, added, removed, candidates);
        let msg = MasterToWorker::Request {
            req_id: 1,
            manifest_id: None,
            estimated_core_secs: None,
            payload: ComputeRequest::CurateScreen(req),
        };
        let MasterToWorker::Request { payload, .. } =
            MasterToWorker::decode(&msg.encode().unwrap()).unwrap()
        else {
            panic!()
        };
        let ComputeResponse::CurationScreened(out) = kernel.execute(payload, &stop).unwrap() else {
            panic!()
        };
        out
    };
    use CurateScreenOutput::*;
    assert!(matches!(run(2, 3, &[], &[], &[1]), NeedsFullSync));
    let Screened { matches, .. } = run(0, 4, &[9, 7, 3], &[], &[7, 2, 1]) else {
        panic!()
    };
    let mut reps =
        BTreeMap::from([9, 7, 3].map(|id| (id, PreparedFingerprint::new(test_fingerprint(id)))));
    for (id, row) in [7, 2, 1].into_iter().zip(matches) {
        reps.remove(&id);
        let fp = test_fingerprint(id);
        let expected =
            screen_prepared(&fp, reps.iter().map(|(&i, p)| (i, p)), 0.88, &CURATION_FP).unwrap();
        assert_eq!(
            row.iter()
                .map(|h| (h.id, h.approx_abs_corr.to_bits()))
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(|h| (h.id, h.approx_abs_corr.to_bits()))
                .collect::<Vec<_>>()
        );
        reps.insert(id, PreparedFingerprint::new(fp));
    }
    assert_eq!(kernel.telemetry().dedup_cache_entries, 3);
    assert!(matches!(run(3, 5, &[], &[7], &[]), NeedsFullSync));
    let Screened { matches, .. } = run(4, 6, &[8], &[7, 9], &[1]) else {
        panic!()
    };
    assert_eq!(matches[0].iter().map(|m| m.id).collect::<Vec<_>>(), [3, 8]);
    assert_eq!(kernel.telemetry().dedup_cache_entries, 2);
    let Screened { matches, .. } = run(0, 7, &[], &[], &[1]) else {
        panic!()
    };
    assert!(matches[0].is_empty());
    assert_eq!(kernel.curation.usage(), (0, 0));
}

#[cfg(test)]
pub(super) fn seed_market() -> (tempfile::TempDir, DataEngine) {
    use qsuite_core::*;
    let dir = tempfile::tempdir().unwrap();
    let store = qsuite_store::DataStore::new(dir.path());
    let days = (1..=20)
        .map(|day| TradeDate::from_ymd(2024, 1, day).unwrap())
        .collect::<Vec<_>>();
    let listed = date("2020-01-01");
    let mut securities =
        vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Index", listed, None).unwrap()];
    let mut bars = Vec::new();
    for i in 0..32u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        let mut previous = 10000 + i;
        for (t, &trade_date) in days.iter().enumerate() {
            let price = 10000 + i * (1 + t as u32);
            bars.push(DailyBar {
                security_id: id,
                trade_date,
                open: price.into(),
                high: price.into(),
                low: price.into(),
                close: price.into(),
                pre_close: previous.into(),
                volume: 1000.into(),
                amount: (1000 * price).into(),
                has_price_limit: false,
                limit_up: Default::default(),
                limit_down: Default::default(),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
            previous = price;
        }
    }
    store
        .publish_trading_calendar(
            &TradingCalendar::new(std::iter::once(date("1990-12-19")).chain(days).collect())
                .unwrap(),
        )
        .unwrap();
    store.publish_security_info(&securities).unwrap();
    store
        .publish_market_tables(&[], &[(2024, bars)].into(), true)
        .unwrap();
    (dir, DataEngine::new(store))
}

#[test]
fn fingerprint_only_seeds_skip_forward_batch() {
    let (_dir, mut data) = seed_market();
    let mut eval = EvalConfig::new(date("2024-01-03"));
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::None);
    eval.min_list_days = 0;
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
        for need_eval in [false, true] {
            let items = (1..=2)
                .map(|factor_id| EvalSeedItem {
                    factor_id,
                    expr_toml: "[steps]\noutput='close'".into(),
                    need_eval,
                    need_fingerprint: true,
                })
                .collect();
            let before = SEED_BATCHES.get();
            let out = session
                .eval_seeds(
                    EvalSeedBatch {
                        omit_series: false,
                        eval: eval.clone(),
                        fp: Default::default(),
                        warmup_days: 0,
                        items,
                    },
                    &AtomicBool::new(false),
                    None,
                )
                .unwrap();
            assert_eq!(SEED_BATCHES.get() - before, usize::from(need_eval));
            assert_eq!(out.items.len(), 2);
            assert!(
                out.items
                    .iter()
                    .all(|r| r.report.is_some() == need_eval && r.fingerprint.is_some())
            );
        }
    });
}

#[test]
fn index_universe_keeps_panel_scope_consistent_across_warmup_turnover() {
    use qsuite_core::*;
    let dir = tempfile::tempdir().unwrap();
    let store = qsuite_store::DataStore::new(dir.path());
    let days = (1..=20)
        .map(|day| TradeDate::from_ymd(2024, 1, day).unwrap())
        .collect::<Vec<_>>();
    let index: SecurityId = "000300.SH".parse().unwrap();
    let listed = date("2020-01-01");
    let mut securities = vec![SecurityInfo::index(index, "Index", listed, None).unwrap()];
    let mut constituents = Vec::new();
    let mut bars = Vec::new();
    let mut industries = Vec::new();
    for i in 0..8u32 {
        let id: SecurityId = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        // Stock 0 exits during the warmup lookback [days[2], days[8]), so warmup=5 includes it
        // while warmup=0 excludes it; stock 1 stays throughout.
        let out_date = (i == 0).then_some(days[5]);
        constituents.push(IndexConstituent::new(index, id, days[0], out_date).unwrap());
        industries.push(SecurityIndustry {
            security_id: id,
            in_date: listed,
            out_date: None,
            sector: if i % 2 == 0 { "A" } else { "B" }.into(),
            industry: if i % 2 == 0 { "A1" } else { "B1" }.into(),
            subindustry: "S1".into(),
        });
        let mut previous = 10000 + i;
        for (t, &trade_date) in days.iter().enumerate() {
            let price = 10000 + i * (1 + t as u32) + (t as u32 % 3) * 10;
            bars.push(DailyBar {
                security_id: id,
                trade_date,
                open: price.into(),
                high: price.into(),
                low: price.into(),
                close: price.into(),
                pre_close: previous.into(),
                volume: 1000.into(),
                amount: (1000 * price).into(),
                has_price_limit: false,
                limit_up: Default::default(),
                limit_down: Default::default(),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
            previous = price;
        }
    }
    store
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once(date("1990-12-19"))
                    .chain(days.clone())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    store.publish_security_info(&securities).unwrap();
    store.publish_security_industry(&industries).unwrap();
    let idx_bars: Vec<_> = days
        .iter()
        .map(|&d| {
            IndexDailyBar::new(
                index,
                d,
                10.into(),
                8.into(),
                10.into(),
                8.into(),
                10.into(),
                100,
                1000.into(),
            )
            .unwrap()
        })
        .collect();
    store
        .publish_index_tables(&idx_bars, &constituents)
        .unwrap();
    store
        .publish_market_tables(&[], &[(2024, bars)].into(), true)
        .unwrap();
    let mut data = DataEngine::new(store);
    let stop = AtomicBool::new(false);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
        let prepared = session
            .prepare_seed_eval(PrepareSeedEvalRequest {
                segment_start: days[8],
                segment_end: Some(days[19]),
                universe: UniverseSpec::Index(index),
                scope_universe: None,
                benchmark: index,
                min_list_days: 0,
                neutralize: NeutralizeMode::Sector,
                exec_price: qsuite_eval::ExecPriceMode::Open,
                fee_bps: 0.0,
                custom_head: None,
                periods_per_year: Some(242.0),
            })
            .unwrap();
        let close_fields: FieldSet = [qsuite_factor::BuiltinField::AdjClose]
            .into_iter()
            .collect();
        let narrow_view = session
            .data
            .prepare_projection_shared(
                &prepared
                    .eval
                    .signal_data_request(0, close_fields.clone())
                    .unwrap(),
            )
            .unwrap();
        let wide_view = session
            .data
            .prepare_projection_shared(&prepared.eval.signal_data_request(5, close_fields).unwrap())
            .unwrap();
        assert_eq!(narrow_view.securities().len(), 7);
        assert_eq!(wide_view.securities().len(), 8);
        assert_eq!(
            EvalContext(&narrow_view).panel_cache_scope(&prepared.eval),
            prepared.panel_scope
        );
        assert_eq!(
            EvalContext(&wide_view).panel_cache_scope(&prepared.eval),
            prepared.panel_scope
        );

        let expr_short = "[steps]\noutput='close'";
        let expr_warm = "[steps]\noutput='ts_mean(close, 5)'";
        for omit_series in [true, false] {
            let ComputeResponse::SeedsEvaluated(out) = session
                .execute(
                    ComputeRequest::EvalSeeds(EvalSeedBatch {
                        eval: prepared.eval.clone(),
                        warmup_days: 5,
                        omit_series,
                        fp: FingerprintConfig::default(),
                        items: vec![
                            EvalSeedItem {
                                factor_id: 1,
                                expr_toml: expr_warm.into(),
                                need_eval: true,
                                need_fingerprint: !omit_series,
                            },
                            EvalSeedItem {
                                factor_id: 2,
                                expr_toml: expr_short.into(),
                                need_eval: true,
                                need_fingerprint: false,
                            },
                        ],
                    }),
                    &stop,
                )
                .unwrap()
            else {
                panic!("expected SeedsEvaluated")
            };
            assert_eq!(out.panel_scope, prepared.panel_scope);
            assert_eq!(out.meta.panel_scope, prepared.panel_scope);
            assert_eq!(out.meta.fp_config_hash, prepared.fp_config_hash);
            assert_eq!(
                out.items[0].report.as_ref().unwrap().eval_config_hash,
                prepared.eval_config_hash
            );
        }

        // Seed the shared cache with a narrower warmup=0 panel for factor 2, then run ExactDedup
        // at warmup=5 with prepared.panel_scope. It must accept panel_scope, bypass the mismatched
        // width-7 cache entry, recompute at width-8, and return exact correlation cleanly.
        let narrow_panel = EvalContext(&narrow_view)
            .extract_dedup_panel(&FactorSpec::parse_toml(expr_short).unwrap(), &prepared.eval)
            .unwrap();
        let wide_short = EvalContext(&wide_view)
            .extract_dedup_panel(&FactorSpec::parse_toml(expr_short).unwrap(), &prepared.eval)
            .unwrap();
        let wide_warm = EvalContext(&wide_view)
            .extract_dedup_panel(&FactorSpec::parse_toml(expr_warm).unwrap(), &prepared.eval)
            .unwrap();
        assert_eq!(narrow_panel.security_count(), 7);
        assert_eq!(wide_short.security_count(), 8);
        let expected_corr = wide_warm
            .correlate(2, &wide_short)
            .unwrap()
            .abs_mean_rank_corr;
        session.panel_cache.insert(
            &prepared.panel_scope,
            2,
            narrow_panel,
            Some(RecomputedPanelSource::new(
                narrow_view.manifest_id(),
                &narrow_view,
                expr_short,
            )),
        );
        let warm_checked = check_factor(&FactorSpec::parse_toml(expr_warm).unwrap()).unwrap();
        let ComputeResponse::DedupCompleted(dedup) = session
            .execute(
                ComputeRequest::ExactDedup(ExactDedupBatch {
                    eval: prepared.eval.clone(),
                    fp: FingerprintConfig::default(),
                    panel_scope: prepared.panel_scope.clone(),
                    warmup_days: 5,
                    dedup_gate: DedupGateConfig {
                        max_abs_rank_corr: 0.0,
                        allow_replace: false,
                        ..Default::default()
                    },
                    candidates: vec![DedupCandidateSpec {
                        candidate_pos: 0,
                        expr_toml: expr_warm.into(),
                        expr_hash: warm_checked.expr_hash,
                        historical_suspect_ids: vec![2],
                    }],
                    historical_factors: vec![(2, expr_short.into())],
                    intra_round_pairs: vec![],
                }),
                &stop,
            )
            .unwrap()
        else {
            panic!("expected DedupCompleted")
        };
        let hits = &dedup.historical_conflicts_by_pos[&0];
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0, 2);
        assert_eq!(hits[0].1.to_bits(), expected_corr.to_bits());
        assert_eq!(
            session
                .panel_cache
                .get_checked(
                    &prepared.panel_scope,
                    2,
                    Some(expr_short),
                    Some(wide_view.manifest_id().as_str()),
                    Some(8),
                )
                .unwrap()
                .security_count(),
            8
        );
    });
}

#[test]
fn top5_matches_prepared_seed_metrics_and_omission_preserves_fingerprints() {
    let (dir, mut data) = seed_market();
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
        let prepared = session
            .prepare_seed_eval(PrepareSeedEvalRequest {
                segment_start: date("2024-01-05"),
                segment_end: None,
                universe: UniverseSpec::AllStock,
                scope_universe: None,
                benchmark: "000300.SH".parse().unwrap(),
                min_list_days: 0,
                neutralize: NeutralizeMode::None,
                exec_price: qsuite_eval::ExecPriceMode::Open,
                fee_bps: 0.0,
                custom_head: None,
                periods_per_year: Some(242.0),
            })
            .unwrap();
        let metadata = session.data.resident_view().unwrap();
        assert!(metadata.prices.is_empty());
        assert!(metadata.panel.loaded.numeric.is_empty());
        let screen = ScreenTop5Batch {
            eval: prepared.eval.clone(),
            warmup_days: 3,
            horizon: 5,
            items: vec![
                (17, "[steps]\noutput='ts_mean(close, 3)'".into()),
                (9, "[steps]\noutput='close'".into()),
            ],
        };
        let stop = AtomicBool::new(false);
        let mut progress = Vec::new();
        let mut insufficient = screen.clone();
        insufficient.warmup_days = 2;
        assert!(matches!(
            session.execute(ComputeRequest::ScreenTop5(insufficient), &stop),
            Err(ProtoError::Eval(qsuite_eval::EvalError::InvalidConfig(_)))
        ));
        let req = ComputeRequest::ScreenTop5(screen.clone());
        let worker = ComputeKernel::new(
            Arc::new(SharedDataEngine::new(qsuite_store::DataStore::new(
                dir.path(),
            ))),
            Arc::new(ComputePool::new(2)),
            Arc::new(DedupPanelCache::new(1024)),
        );
        let mut stats = ChunkExecStats::default();
        let response = worker
            .execute_chunk(
                req.clone(),
                ChunkContext {
                    req_id: 7,
                    guard: worker.local_guard.clone(),
                    stop: Arc::default(),
                    drain: Arc::default(),
                    manifest: None,
                },
                Some(&mut |p| progress.push((p.done, p.total, p.fraction))),
                &mut stats,
            )
            .unwrap();
        assert_eq!(stats.completed_units, 2);
        assert!(stats.compute_core_secs > 0.);
        assert_eq!(progress.last(), Some(&(2, 2, Some(1.0))));
        assert_eq!(response.completed_units(0), 2);
        let ComputeResponse::Top5Screened(out) = response else {
            panic!()
        };
        assert_eq!(out.eval_config_hash, prepared.eval_config_hash);
        assert_eq!(out.horizon, screen.horizon);
        assert_eq!(out.items.len(), 2);
        let seeds = ComputeRequest::EvalSeeds(EvalSeedBatch {
            fp: Default::default(),
            eval: prepared.eval,
            warmup_days: screen.warmup_days,
            omit_series: false,
            items: screen
                .items
                .iter()
                .map(|(id, expr)| EvalSeedItem {
                    factor_id: *id,
                    expr_toml: expr.clone(),
                    need_eval: true,
                    need_fingerprint: true,
                })
                .collect(),
        });
        let ComputeResponse::SeedsEvaluated(mut full) =
            session.execute(seeds.clone(), &stop).unwrap()
        else {
            panic!()
        };
        assert_eq!(full.items.len(), out.items.len());
        assert!(!full.blobs.is_empty());
        for (result, item) in full.items.iter_mut().zip(&out.items) {
            let report = result.report.as_mut().unwrap();
            let metrics = report.research.unwrap();
            assert_eq!(item.factor_id, result.factor_id);
            assert_eq!(item.expr_hash, report.expr_hash);
            assert!(item.ir.is_some());
            assert_eq!(item.ir, metrics.top5_ir_5d);
            assert_eq!(item.ann_excess, metrics.top5_ann_excess_5d);
            assert_eq!(item.one_sided_turnover, metrics.top5_one_sided_turnover_5d);
            assert!(!report.daily.is_empty() && !report.ic_series.is_empty());
            report.daily.clear();
            report.ic_series.clear();
        }
        let ComputeRequest::EvalSeeds(mut short) = seeds else {
            panic!()
        };
        short.omit_series = true;
        let short = slice_request_range(&ComputeRequest::EvalSeeds(short), 0..2);
        let ComputeResponse::SeedsEvaluated(trimmed) = session.execute(short, &stop).unwrap()
        else {
            panic!()
        };
        assert_eq!(
            serde_json::to_value(&trimmed).unwrap(),
            serde_json::to_value(&full).unwrap()
        );
        assert_eq!(trimmed.blobs, full.blobs);
        let mut shards = Vec::new();
        session
            .execute_request_stream(
                RequestStream::Request {
                    req: req.clone(),
                    max_chunk_items: Some(1),
                },
                &stop,
                &mut |_, range, result| {
                    assert_eq!(range, shards.len()..shards.len() + 1);
                    shards.push(result?);
                    Ok(StreamDecision::Continue)
                },
            )
            .unwrap();
        let ComputeResponse::Top5Screened(merged) = merge_compute_responses(shards).unwrap() else {
            panic!()
        };
        assert_eq!(merged.items, out.items);
        assert!(matches!(
            session.execute_with_progress(
                req,
                &stop,
                Some(&mut |_| stop.store(true, Ordering::Release))
            ),
            Err(ProtoError::Cancelled)
        ));
    });
}

#[test]
fn curate_screen_cancel_preserves_base_revision_for_idempotent_retry() {
    use CurateScreenOutput::*;
    let kernel = screen_kernel();

    // Establish revision 1 cleanly.
    let ComputeResponse::CurationScreened(Screened { .. }) = kernel
        .execute(
            ComputeRequest::CurateScreen(screen_batch(0, 1, &[1, 2], &[], &[3])),
            &AtomicBool::new(false),
        )
        .unwrap()
    else {
        panic!("expected initial Screened");
    };

    // Cancel revision 1 -> 2 mid-screening: bucket MUST stay at revision 1!
    let cancelled = AtomicBool::new(true);
    assert!(matches!(
        kernel.execute(
            ComputeRequest::CurateScreen(screen_batch(1, 2, &[4], &[], &[5])),
            &cancelled,
        ),
        Err(ProtoError::Cancelled)
    ));

    // Retry with the exact same base_revision = 1 -> MUST succeed incrementally (zero NeedsFullSync)!
    let ComputeResponse::CurationScreened(out) = kernel
        .execute(
            ComputeRequest::CurateScreen(screen_batch(1, 2, &[4], &[], &[5])),
            &AtomicBool::new(false),
        )
        .unwrap()
    else {
        panic!("expected CurationScreened");
    };
    assert!(
        matches!(out, Screened { .. }),
        "retry after cancel must not degrade to NeedsFullSync: {out:?}"
    );
}

#[test]
fn curate_health_pure_x_thresholds_and_sparse_input_exemption() {
    use CurateHealthVerdict::*;
    let healthy = || qsuite_eval::SignalXHealthSummary {
        valid_days: 150,
        coverage_ratio: 0.85,
        max_tie_ratio: 0.10,
        rank_autocorr_1d: Some(-0.90), // High flicker no longer rejects in conservative pure-X mode
        min_input_coverage: 0.80,
    };
    assert_eq!(
        classify_curate_health(false, 200, &healthy()),
        (Keep, false)
    );

    let mut sparse = healthy();
    sparse.min_input_coverage = 0.05;
    sparse.coverage_ratio = 0.01;
    sparse.max_tie_ratio = 0.99;
    assert_eq!(classify_curate_health(false, 200, &sparse), (Keep, true));

    let mut nan_cov = healthy();
    nan_cov.coverage_ratio = f64::NAN;
    assert_eq!(
        classify_curate_health(false, 200, &nan_cov),
        (LowCoverage, false)
    );

    let mut low_cov = healthy();
    low_cov.coverage_ratio = 0.04;
    assert_eq!(
        classify_curate_health(false, 200, &low_cov),
        (LowCoverage, false)
    );

    let mut keep_cov = healthy();
    keep_cov.coverage_ratio = 0.06;
    assert_eq!(classify_curate_health(false, 200, &keep_cov), (Keep, false));

    let mut nan_tie = healthy();
    nan_tie.max_tie_ratio = f64::NAN;
    assert_eq!(
        classify_curate_health(false, 200, &nan_tie),
        (DegenerateTies, false)
    );

    let mut keep_tie = healthy();
    keep_tie.max_tie_ratio = 0.97;
    assert_eq!(classify_curate_health(false, 200, &keep_tie), (Keep, false));
}

#[test]
fn trim_idle_evicts_oversized_bucket_before_smaller_warm_buckets() {
    let cache = CurationRepCache::default();
    let older = Instant::now() - Duration::from_secs(10);
    let newer = Instant::now();
    {
        let mut map = cache.0.lock().unwrap();
        map.insert(
            "small-warm".into(),
            RepBucket {
                revision: 1,
                reps: HashMap::new(),
                bytes: 400_000,
                last_used: Some(older),
            },
        );
        map.insert(
            "oversized-frame".into(),
            RepBucket {
                revision: 2,
                reps: HashMap::new(),
                bytes: 5_000_000,
                last_used: Some(newer),
            },
        );
    }
    let remaining = cache.trim_idle(1_048_576);
    assert_eq!(remaining, 400_000);
    let map = cache.0.lock().unwrap();
    assert!(map.contains_key("small-warm"));
    assert!(!map.contains_key("oversized-frame"));
}
