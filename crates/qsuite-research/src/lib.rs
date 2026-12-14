#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use CurationVerdict::*;
use qsuite_core::TradeDate;
use qsuite_data_engine::{DataEngine, DataView};
use qsuite_eval::*;
use qsuite_factor::{CheckedFactor, FieldSet, evaluate_on_panel};
use qsuite_factor_store::{curation::*, *};
use qsuite_factor_types::eval::FactorFingerprint;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

type Result<T> = std::result::Result<T, FactorStoreError>;
fn eval_error(e: EvalError) -> FactorStoreError {
    FactorStoreError::Storage(e.to_string())
}
fn parse_stored<T: std::str::FromStr>(value: String) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    value
        .parse::<T>()
        .map_err(|e| FactorStoreError::Storage(e.to_string()))
}
fn invalid(msg: impl ToString) -> FactorStoreError {
    FactorStoreError::InvalidInput(msg.to_string())
}

pub trait FactorResearchExt {
    fn curate_factors(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
    ) -> Result<CurationRunRecord>;
    fn curate_factors_with_progress(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord>;
    fn seed_study(
        &self,
        study_target: Option<&str>,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &StudySeedOptions,
    ) -> Result<StudySeedReport>;
    fn execute_study_seed_run(
        &self,
        run_id: i64,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        stop: Option<&AtomicBool>,
    ) -> Result<StudySeedExecutionOutcome>;
}
impl FactorResearchExt for FactorStore {
    fn curate_factors(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
    ) -> Result<CurationRunRecord> {
        curate_factors(self, data, pool, opts)
    }
    fn curate_factors_with_progress(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord> {
        curate_factors_with_progress(self, data, pool, opts, on_progress)
    }
    fn seed_study(
        &self,
        study_target: Option<&str>,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &StudySeedOptions,
    ) -> Result<StudySeedReport> {
        seed_study(self, study_target, data, pool, opts)
    }
    fn execute_study_seed_run(
        &self,
        run_id: i64,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        stop: Option<&AtomicBool>,
    ) -> Result<StudySeedExecutionOutcome> {
        execute_study_seed_run(self, run_id, data, pool, stop)
    }
}
#[cfg(test)]
mod tests;
const FP: FingerprintConfig = FingerprintConfig {
    sample_days: 64,
    coarse_margin: 0.0,
    low_coverage_fallback: 0.20,
};
fn calendar(data: &mut DataEngine) -> Result<Vec<TradeDate>> {
    let mut cfg = EvalConfig::new(parse_stored("1990-01-01".into())?);
    cfg.universe = UniverseSpec::AllStock;
    let mut req = cfg.data_request(0, FieldSet::new()).map_err(eval_error)?;
    req.sim_context = None;
    Ok(data.prepare(&req).map_err(eval_error)?.eval_dates.clone())
}

struct Anchor {
    cfg: EvalConfig,
    start: TradeDate,
    end: TradeDate,
    hash: Option<String>,
}
impl Anchor {
    fn new(
        dates: &[TradeDate],
        etf: bool,
        start: Option<TradeDate>,
        end: Option<TradeDate>,
    ) -> Result<Self> {
        let first = dates[0];
        let latest = *dates.last().unwrap();
        let lo = first.max(parse_stored(
            if etf { "2018-01-02" } else { "2016-01-04" }.into(),
        )?);
        let hi = latest.min(parse_stored("2020-12-31".into())?);
        let (lo, hi) = if dates.iter().filter(|&&d| d >= lo && d <= hi).count() >= 10 {
            (lo, hi)
        } else {
            (first, latest)
        };
        let start = start.unwrap_or(lo);
        let end = end.unwrap_or(hi);
        if start > end {
            return Err(invalid("reversed anchor dates"));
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
        Ok(Self {
            cfg,
            start,
            end,
            hash: None,
        })
    }
    fn range(&self) -> String {
        format!("{}..{}", self.start, self.end)
    }
    fn prepare(
        &mut self,
        data: &mut DataEngine,
        warmup: usize,
        fields: FieldSet,
    ) -> Result<Arc<DataView>> {
        let view = match data.prepare_shared(
            &self
                .cfg
                .data_request(warmup, fields.clone())
                .map_err(eval_error)?,
        ) {
            Ok(v)
                if self.cfg.neutralize != Some(NeutralizeMode::Sector)
                    || v.obs_groups
                        .iter()
                        .flatten()
                        .any(|&g| g != qsuite_factor::MISSING_GROUP) =>
            {
                v
            }
            Err(e) if !e.to_string().contains("security_industry") => return Err(eval_error(e)),
            _ => {
                self.cfg.neutralize = Some(NeutralizeMode::None);
                data.prepare_shared(&self.cfg.data_request(warmup, fields).map_err(eval_error)?)
                    .map_err(eval_error)?
            }
        };
        self.hash = Some(EvalContext(&view).fingerprint_config_hash(&self.cfg, &FP));
        Ok(view)
    }
}

#[derive(Clone)]
struct Candidate {
    c: FactorCurationRecord,
    source: FactorSource,
}
impl Candidate {
    fn priority(&self) -> (bool, bool, bool, usize, usize, bool, i64) {
        let c = &self.c;
        (
            !self.forced(),
            self.source != FactorSource::Manual,
            c.has_outer_ind_neut,
            c.ast_nodes,
            c.ast_depth,
            !c.has_standard_windows,
            c.factor_id,
        )
    }
    fn forced(&self) -> bool {
        self.c.manual_override == Some(CurationOverride::ForceKeep)
    }
    fn fold(&mut self, id: i64, verdict: CurationVerdict, corr: f64) {
        self.c.verdict = verdict;
        self.c.canonical_factor_id = Some(id);
        self.c.canonical_corr = Some(corr);
        self.c.fp_config_hash = None;
    }
}
struct Target {
    cand: Candidate,
    checked: CheckedFactor,
    shortcut: bool,
}
fn check_drain(opts: &CurateOptions) -> Result<()> {
    if opts
        .drain
        .as_ref()
        .is_some_and(|flag| flag.load(Ordering::Relaxed))
    {
        return Err(FactorStoreError::Interrupted("drain_requested".into()));
    }
    Ok(())
}

fn targets(
    db: &ResearchSession,
    full: bool,
    opts: &CurateOptions,
) -> Result<(Vec<Target>, Vec<FactorCurationRecord>)> {
    let mut valid = Vec::new();
    let mut rejected = Vec::new();

    db.visit_targets(full, opts, |c, target| {
        let Some((checked, source)) = target else {
            rejected.push(c);
            return;
        };
        valid.push(Target {
            cand: Candidate { c, source },
            checked,
            shortcut: false,
        });
    })?;
    valid.sort_by_key(|t| t.cand.priority());
    Ok((valid, rejected))
}

#[derive(Default)]
struct Representatives {
    active: BTreeMap<i64, Candidate>,
    canon: HashMap<String, i64>,
    rank: HashMap<String, i64>,
    prepared: BTreeMap<i64, PreparedFingerprint>,
    pending: BTreeMap<i64, FactorFingerprint>,
    redirects: Vec<(i64, i64)>,
    demoted: Vec<FactorCurationRecord>,
}
impl Representatives {
    fn register(&mut self, cand: Candidate, fp: Option<FactorFingerprint>) {
        let id = cand.c.factor_id;
        for (map, key) in [
            (&mut self.canon, &cand.c.canonical_hash),
            (&mut self.rank, &cand.c.rank_equiv_hash),
        ] {
            if map
                .get(key)
                .is_none_or(|r| cand.priority() < self.active[r].priority())
            {
                map.insert(key.clone(), id);
            }
        }
        if let Some(fp) = fp {
            self.prepared.insert(id, PreparedFingerprint::new(fp));
        }
        self.active.insert(id, cand);
    }
    fn static_hit(&self, c: &FactorCurationRecord) -> Option<(i64, CurationVerdict, f64)> {
        self.canon
            .get(&c.canonical_hash)
            .map(|&id| (id, DupAlgebraic, 1.0))
            .or_else(|| {
                self.rank
                    .get(&c.rank_equiv_hash)
                    .map(|&id| (id, DupRankWrapper, 1.0))
            })
    }
    fn cluster(
        &mut self,
        mut cand: Candidate,
        fp: FactorFingerprint,
    ) -> Result<FactorCurationRecord> {
        let id = cand.c.factor_id;
        let mut conflicts = Vec::new();
        if let Some(hit) = self.static_hit(&cand.c) {
            conflicts.push(hit);
        }
        let reps = self
            .prepared
            .iter()
            .filter(|(i, _)| self.active[i].c.fp_config_hash.as_ref() == Some(&fp.fp_config_hash))
            .map(|(&i, p)| (i, p));
        for hit in screen_prepared(&fp, reps, 0.88, &FP).map_err(eval_error)? {
            let corr = hit.approx_abs_corr;
            let verdict = if corr >= 0.95 {
                DupNearIdentical
            } else if corr >= 0.88 && self.active[&hit.id].c.skeleton_hash == cand.c.skeleton_hash {
                DupDenseParam
            } else {
                continue;
            };
            if conflicts.first().is_none_or(|h| h.0 != hit.id) {
                conflicts.push((hit.id, verdict, corr));
                break;
            }
        }
        if !cand.forced()
            && let Some(&(other, v, r)) = conflicts
                .iter()
                .find(|(i, _, _)| self.active[i].priority() < cand.priority())
        {
            cand.fold(other, v, r);
            return Ok(cand.c);
        }
        for (other, v, r) in conflicts {
            if self.active[&other].forced() {
                continue;
            }
            let mut old = self.active.remove(&other).unwrap();
            self.prepared.remove(&other);
            self.pending.remove(&other);
            self.canon.remove(&old.c.canonical_hash);
            self.rank.remove(&old.c.rank_equiv_hash);
            old.fold(id, v, r);
            old.c.curated_at = FactorStore::timestamp();
            self.redirects.push((other, id));
            self.demoted.push(old.c);
        }
        cand.c.verdict = Keep;
        cand.c.canonical_factor_id = Some(id);
        cand.c.fp_config_hash = Some(fp.fp_config_hash.clone());
        self.pending.insert(id, fp.clone());
        self.register(cand.clone(), Some(fp));
        Ok(cand.c)
    }
}

fn inspect(
    mut target: Target,
    view: &DataView,
    cfg: &EvalConfig,
    stop: Option<&AtomicBool>,
) -> Result<(Candidate, Option<FactorFingerprint>)> {
    check_stop(stop)?;
    let checked = &target.checked;
    let ctx = EvalContext(view);
    let signal = evaluate_on_panel(checked, ctx.panel_view(), ctx.mask())
        .map_err(FactorStoreError::Factor)?
        .values;
    check_stop(stop)?;
    let health = ctx
        .inspect_signal_health(&signal, checked.warmup_days, cfg, None)
        .map_err(eval_error)?;
    let force = target.cand.forced();
    let c = &mut target.cand.c;
    c.coverage_ratio = Some(health.coverage_ratio);
    c.max_tie_ratio = Some(health.max_tie_ratio);
    c.rank_autocorr_1d = health.rank_autocorr_1d;
    c.anchor_max_abs_ic = Some(health.max_abs_rank_ic);
    c.verdict = if force {
        Keep
    } else if health.coverage_ratio < 0.20
        || health.valid_days < (ctx.obs_dates.len() / 2).clamp(1, 120)
    {
        LowCoverage
    } else if health.max_tie_ratio > 0.85 {
        DegenerateTies
    } else if health.rank_autocorr_1d.is_some_and(|r| r < -0.25) {
        UntradableFlicker
    } else if !target.shortcut
        && health.max_abs_rank_ic < 0.010
        && health.max_abs_rank_ic_t_stat < 1.65
    {
        EmpiricalDeadwood
    } else {
        Keep
    };
    let fp = if c.verdict == Keep {
        Some(
            ctx.dedup_panel_and_fingerprint(&signal, checked.warmup_days, cfg, &FP)
                .map_err(eval_error)?
                .1,
        )
    } else {
        None
    };
    Ok((target.cand, fp))
}
struct Checkpoints<'a, 's, 'cb> {
    db: &'a mut ResearchSession,
    run: &'a mut CurationRunRecord,
    opts: &'a CurateOptions,
    seed: Option<&'s SeedExecution<'s>>,
    reps: Representatives,
    start: Instant,
    total: usize,
    on_progress: Option<&'cb mut dyn FnMut(CurationProgress)>,
}

impl Checkpoints<'_, '_, '_> {
    fn evaluate_batch(
        &mut self,
        data: &mut DataEngine,
        pool: &ComputePool,
        anchor: &mut Anchor,
        targets: Vec<Target>,
    ) -> Result<Vec<FactorCurationRecord>> {
        let mut out = Vec::with_capacity(targets.len());
        let mut queue = targets.into_iter().peekable();
        while queue.peek().is_some() {
            check_stop(self.opts.stop.as_deref())?;
            if let Some(seed) = self.seed
                && seed.interrupted(self.db)?
            {
                return Err(invalid("study seed interrupted"));
            }
            let mut batch = Vec::new();
            let mut ranks = HashSet::new();
            let mut hashes = HashSet::new();
            while batch.len() < 128
                && let Some(t) = queue.peek()
            {
                check_stop(self.opts.stop.as_deref())?;
                let c = &t.cand.c;
                if !ranks.insert(c.rank_equiv_hash.clone())
                    || !hashes.insert(c.canonical_hash.clone())
                {
                    break;
                }
                let mut t = queue.next().unwrap();
                if let Some((id, v, r)) = self.reps.static_hit(&t.cand.c)
                    && !t.cand.forced()
                    && self.reps.active[&id].priority() < t.cand.priority()
                {
                    t.cand.fold(id, v, r);
                    out.push(t.cand.c);
                    continue;
                }
                let c = &mut t.cand.c;
                c.evidence_start_date = Some(anchor.start.to_string());
                c.evidence_end_date = Some(anchor.end.to_string());
                t.shortcut = self
                    .db
                    .has_curation_evidence(c, &anchor.cfg.universe.to_string())?;
                batch.push(t);
            }
            if batch.is_empty() {
                continue;
            }
            let fields = FieldSet::from_batch(batch.iter().map(|t| &t.checked));
            let view = anchor.prepare(
                data,
                batch.iter().map(|t| t.checked.warmup_days).max().unwrap(),
                fields,
            )?;
            let cfg = anchor.cfg.clone();
            let stop = self.opts.stop.clone();
            for result in pool
                .evaluate(batch, move |t| inspect(t, &view, &cfg, stop.as_deref()))
                .0
            {
                check_stop(self.opts.stop.as_deref())?;
                let (cand, fp) = result?;
                out.push(if let Some(fp) = fp {
                    self.reps.cluster(cand, fp)?
                } else {
                    cand.c
                });
            }
        }
        Ok(out)
    }

    fn process_axis(
        &mut self,
        data: &mut DataEngine,
        pool: &ComputePool,
        anchor: &mut Anchor,
        targets: Vec<Target>,
        etf: bool,
    ) -> Result<()> {
        let mut queue = targets.into_iter();
        let size = self.opts.batch_size.unwrap_or(128).max(1);
        while queue.len() > 0 {
            check_stop(self.opts.stop.as_deref())?;
            if let Some(seed) = self.seed
                && seed.interrupted(self.db)?
            {
                return Err(invalid("study seed interrupted"));
            }
            let batch = queue.by_ref().take(size).collect();
            let records = self.evaluate_batch(data, pool, anchor, batch)?;
            let stage = if etf {
                if anchor.hash.is_none() {
                    anchor.prepare(data, 0, FieldSet::new())?;
                }
                self.run.etf_anchor_range = Some(anchor.range());
                self.run.etf_fp_hash.clone_from(&anchor.hash);
                "评估 ETF 域因子"
            } else {
                self.run.stock_fp_hash = anchor.hash.clone().unwrap();
                "评估股票域因子"
            };
            self.commit(stage, &records)?;
        }
        Ok(())
    }

    fn commit(&mut self, stage: &str, records: &[FactorCurationRecord]) -> Result<()> {
        let run = &mut *self.run;
        let mut progress = CurationProgress {
            stage: stage.into(),
            batch_scanned: records.len(),
            batch_kept: 0,
            batch_dup: 0,
            batch_low_quality: 0,
            total_remaining_at_start: self.total,
            stock_anchor_range: run.stock_anchor_range.clone(),
            etf_anchor_range: run.etf_anchor_range.clone(),
            detail_delta: BTreeMap::new(),
        };
        for c in records {
            if run.scanned_count == 0 || c.factor_id < run.scanned_from_id {
                run.scanned_from_id = c.factor_id;
            }
            run.scanned_to_id = run.scanned_to_id.max(c.factor_id);
            run.scanned_count += 1;
            *progress
                .detail_delta
                .entry(c.verdict.to_string())
                .or_default() += 1;
            if c.verdict == Keep {
                progress.batch_kept += 1;
            } else if c.canonical_factor_id.is_some() {
                progress.batch_dup += 1;
            } else {
                progress.batch_low_quality += 1;
            }
        }
        run.kept_count += progress.batch_kept;
        run.dup_count += progress.batch_dup;
        run.low_quality_count += progress.batch_low_quality;
        for (key, count) in &progress.detail_delta {
            *run.detail.entry(key.clone()).or_default() += count;
        }
        let reps = &mut self.reps;
        check_stop(self.opts.stop.as_deref())?;
        if let Some(seed) = self.seed
            && seed.interrupted(self.db)?
        {
            return Err(invalid("study seed interrupted"));
        }
        if !self.opts.dry_run {
            self.db.commit_curation_batch(
                run,
                CurationBatch {
                    records,
                    demoted: &reps.demoted,
                    redirects: &reps.redirects,
                    pending: &reps.pending,
                },
                self.opts,
                self.seed,
                self.start,
            )?;
        }
        reps.redirects.clear();
        reps.demoted.clear();
        reps.pending.clear();
        if let Some(callback) = &mut self.on_progress {
            callback(progress);
        }
        check_drain(self.opts)
    }
}

fn temp_pool(pool: Option<&ComputePool>, threads: Option<usize>) -> Option<ComputePool> {
    pool.is_none()
        .then(|| ComputePool::new(threads.unwrap_or_else(default_compute_threads).max(1)))
}
pub fn curate_factors(
    store: &FactorStore,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    opts: &CurateOptions,
) -> Result<CurationRunRecord> {
    curate(store, data, pool, opts, None, None)
}

pub fn curate_factors_with_progress(
    store: &FactorStore,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    opts: &CurateOptions,
    on_progress: Option<&mut dyn FnMut(CurationProgress)>,
) -> Result<CurationRunRecord> {
    curate(store, data, pool, opts, None, on_progress)
}

fn curate(
    store: &FactorStore,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    opts: &CurateOptions,
    seed: Option<&SeedExecution<'_>>,
    on_progress: Option<&mut dyn FnMut(CurationProgress)>,
) -> Result<CurationRunRecord> {
    let run = store.prepare_curation_run(opts, seed)?;
    let id = run.id;
    let result = curate_inner(store, data, pool, opts, run, seed, on_progress);
    if !opts.dry_run
        && let Err(e) = &result
    {
        store.fail_curation_run(id, &e.to_string())?;
    }
    result
}
fn curate_inner(
    store: &FactorStore,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    opts: &CurateOptions,
    mut run: CurationRunRecord,
    seed: Option<&SeedExecution<'_>>,
    on_progress: Option<&mut dyn FnMut(CurationProgress)>,
) -> Result<CurationRunRecord> {
    let start = Instant::now();
    check_stop(opts.stop.as_deref())?;
    let owned = temp_pool(pool, opts.compute_threads);
    let pool = pool.or(owned.as_ref()).unwrap();
    let dates = calendar(data)?;
    if dates.len() < 3 {
        return Err(invalid("curation requires three trading days"));
    }
    let mut stock = Anchor::new(
        &dates,
        false,
        opts.stock_anchor_start,
        opts.stock_anchor_end,
    )?;
    let mut etf = Anchor::new(&dates, true, opts.etf_anchor_start, opts.etf_anchor_end)?;
    let mut db = store.research_session(opts.dry_run)?;
    let should_reset = opts
        .reset_before_run
        .unwrap_or(opts.mode == CurationRunMode::FullRebuild);
    if should_reset && !opts.dry_run {
        check_stop(opts.stop.as_deref())?;
        db.reset_curation(run.id)?;
    }
    let simulate_reset = opts.dry_run && opts.mode == CurationRunMode::FullRebuild;
    let (valid, rejected) = targets(&db, simulate_reset, opts)?;
    let mut reps = Representatives::default();
    if !simulate_reset {
        db.visit_representatives(opts, |c, source, fp| {
            reps.register(Candidate { c, source }, fp)
        })?;
    }
    stock.prepare(data, 0, FieldSet::new())?;
    run.stock_anchor_range = stock.range();
    run.stock_fp_hash = stock.hash.clone().unwrap();
    let mut checkpoints = Checkpoints {
        db: &mut db,
        run: &mut run,
        opts,
        seed,
        reps,
        start,
        total: valid.len() + rejected.len(),
        on_progress,
    };
    if !rejected.is_empty() {
        checkpoints.commit("校验公式静态结构", &rejected)?;
    }
    let (funds, stocks) = valid
        .into_iter()
        .partition(|t| t.cand.c.asset_scope == CurationAssetScope::EtfOnly);
    checkpoints.process_axis(data, pool, &mut stock, stocks, false)?;
    checkpoints.process_axis(data, pool, &mut etf, funds, true)?;
    check_stop(opts.stop.as_deref())?;
    check_drain(opts)?;
    run.status = CurationRunStatus::Completed;
    run.elapsed_ms = start.elapsed().as_millis() as u64;
    run.finished_at = Some(FactorStore::timestamp());
    if !opts.dry_run {
        db.complete_curation(&run)?;
    }
    Ok(run)
}
struct Winner {
    seed: SeedCandidate,
    score: (f64, f64),
    flipped: bool,
}
enum SeedEval {
    Cached(i64),
    New(Box<FactorEvalReport>),
}
fn positive_year_ratio(yearly: &[YearlyMetrics]) -> Option<f64> {
    if yearly.is_empty() || yearly.iter().any(|y| !y.excess_pnl.is_finite()) {
        return None;
    }
    Some(yearly.iter().filter(|y| y.excess_pnl > 0.0).count() as f64 / yearly.len() as f64)
}

struct Score {
    mean: Option<f64>,
    fitness: Option<f64>,
    ir: Option<f64>,
    two_sided_turnover: Option<f64>,
    positive_year_ratio: Option<f64>,
    eval: SeedEval,
}
impl Score {
    fn new(report: FactorEvalReport) -> Self {
        Self {
            mean: report.rank_ic.mean,
            fitness: report.portfolio.fitness,
            ir: report.portfolio.ir,
            two_sided_turnover: report.portfolio.two_sided_turnover,
            positive_year_ratio: positive_year_ratio(&report.yearly_breakdown),
            eval: SeedEval::New(Box::new(report)),
        }
    }
}
fn score_seed(
    mut seed: SeedCandidate,
    cached: Option<Score>,
    batch: &EvalBatch,
    opts: &StudySeedOptions,
) -> Result<(bool, Option<(Winner, SeedEval)>)> {
    let mut score = if let Some(s) = cached {
        s
    } else {
        let result = batch
            .evaluate_screened(&seed.checked.spec, None, |ic, _| {
                ic.mean.is_some_and(|m| m.abs() >= opts.min_rank_ic_mean)
            })
            .map_err(eval_error)?;
        let Some(report) = result.report else {
            return Ok((false, None));
        };
        Score::new(report)
    };
    let flipped = opts.auto_flip_sign && score.mean.is_some_and(|m| m <= -opts.min_rank_ic_mean);
    if flipped {
        seed.flip()?;
        let result = batch
            .evaluate_screened(&seed.checked.spec, None, |ic, _| {
                ic.mean.is_some_and(|m| m >= opts.min_rank_ic_mean)
            })
            .map_err(eval_error)?;
        let Some(report) = result.report else {
            return Ok((false, None));
        };
        score = Score::new(report);
    }
    if !score.mean.is_some_and(|m| m >= opts.min_rank_ic_mean) {
        return Ok((false, None));
    }
    let (Some(fitness), Some(ir)) = (score.fitness, score.ir) else {
        return Ok((true, None));
    };
    let ir_passes = opts.min_ir.map_or(ir > 0.0, |min| ir >= min);
    if fitness < opts.min_fitness
        || !ir_passes
        || opts.max_two_sided_turnover.is_some_and(|max| {
            !score
                .two_sided_turnover
                .is_some_and(|t| t.is_finite() && t <= max)
        })
        || opts
            .min_positive_year_ratio
            .is_some_and(|min| !score.positive_year_ratio.is_some_and(|r| r >= min))
    {
        return Ok((true, None));
    }
    Ok((
        true,
        Some((
            Winner {
                seed,
                score: (fitness, ir),
                flipped,
            },
            score.eval,
        )),
    ))
}
const SEED_CHUNK: usize = 16;

fn evaluate_seeds(
    execution: &SeedExecution<'_>,
    db: &mut ResearchSession,
    data: &mut DataEngine,
    pool: &ComputePool,
    cfg: &EvalConfig,
    seeds: Vec<SeedCandidate>,
    report: &mut StudySeedReport,
) -> Result<Option<Vec<Winner>>> {
    let mut items = db.seed_items(execution.id)?;
    let mut winners = Vec::new();
    let mut remaining = Vec::new();
    for mut seed in seeds {
        let Some(item) = items.remove(&seed.id) else {
            remaining.push(seed);
            continue;
        };
        report.eval_cache_hits += usize::from(item.cache_hit);
        report.signal_passed += usize::from(item.signal_passed);
        if let Some(score) = item.score {
            if item.flipped {
                seed.flip()?;
            }
            winners.push(Winner {
                seed,
                score,
                flipped: item.flipped,
            });
        }
    }
    report.quality_passed = winners.len();
    let mut count = report.candidates_eligible - remaining.len();
    if !execution.start_evaluating(db, report, count)? {
        return Ok(None);
    }
    let mut seeds = remaining.into_iter();
    while seeds.len() > 0 {
        if execution.interrupted(db)? {
            return Ok(None);
        }
        let chunk: Vec<_> = seeds.by_ref().take(SEED_CHUNK).collect();
        let fields = FieldSet::from_batch(chunk.iter().map(|s| &s.checked));
        let warmup = chunk.iter().map(|s| s.checked.warmup_days).max().unwrap();
        let view = data
            .prepare_shared(&cfg.data_request(warmup, fields).map_err(eval_error)?)
            .map_err(eval_error)?;
        let hash = seed_config_hash(&view, cfg)?;
        let batch = EvalBatch::new(pool, view, cfg.clone(), chunk.len())
            .with_shared_expressions(chunk.iter().map(|s| &s.checked));
        let mut jobs = Vec::new();
        for seed in chunk {
            let cached = db
                .cached_seed_eval(
                    seed.id,
                    &hash,
                    execution.opts.min_positive_year_ratio.is_some(),
                )?
                .map(|c| Score {
                    mean: c.mean,
                    fitness: c.fitness,
                    ir: c.ir,
                    two_sided_turnover: c.two_sided_turnover,
                    positive_year_ratio: c
                        .detail
                        .and_then(|d| positive_year_ratio(&d.yearly_breakdown)),
                    eval: SeedEval::Cached(c.id),
                });
            jobs.push((seed, cached));
        }
        let options = execution.opts.clone();
        let results = pool
            .evaluate(jobs, move |(seed, cached)| {
                let id = seed.id;
                let hit = cached.is_some();
                let (passed, winner) = score_seed(seed, cached, &batch, &options)?;
                let (winner, cached_id, json) = match winner {
                    Some((w, SeedEval::Cached(id))) => (Some(w), Some(id), None),
                    Some((w, SeedEval::New(r))) => {
                        (Some(w), None, Some(serde_json::to_string(&r)?))
                    }
                    None => (None, None, None),
                };
                Ok::<_, FactorStoreError>((id, hit, passed, winner, cached_id, json))
            })
            .0;

        let checkpoints = results.into_iter().map(|result| {
            let (factor_id, cache_hit, signal_passed, winner, cached_eval_id, eval_report_json) =
                result?;
            let item = SeedRunItem {
                cache_hit,
                signal_passed,
                flipped: winner.as_ref().is_some_and(|w| w.flipped),
                score: winner.as_ref().map(|w| w.score),
            };
            winners.extend(winner);
            Ok(SeedCheckpoint {
                factor_id,
                item,
                cached_eval_id,
                eval_report_json,
            })
        });
        if !execution.commit_chunk(db, checkpoints, report, &mut count)? {
            return Ok(None);
        }
    }
    winners.sort_by(|a, b| {
        b.score
            .0
            .total_cmp(&a.score.0)
            .then_with(|| b.score.1.total_cmp(&a.score.1))
            .then_with(|| a.seed.id.cmp(&b.seed.id))
    });
    Ok(Some(winners))
}
fn project(
    data: &mut DataEngine,
    cfg: &EvalConfig,
    checked: &CheckedFactor,
) -> Result<(DedupRankPanel, FactorFingerprint)> {
    let ctx = EvalContext::prepare(
        data,
        cfg,
        checked.warmup_days,
        FieldSet::from_checked(checked),
    )
    .map_err(eval_error)?;
    let signal = evaluate_on_panel(checked, ctx.panel_view(), ctx.mask())
        .map_err(FactorStoreError::Factor)?;
    ctx.dedup_panel_and_fingerprint(
        &signal.values,
        checked.warmup_days,
        cfg,
        &FingerprintConfig::default(),
    )
    .map_err(eval_error)
}
struct Accepted {
    checked: CheckedFactor,
    fp: PreparedFingerprint,
}
type SelectedSeeds = Vec<(Winner, FactorFingerprint)>;
fn orthogonal(
    execution: &SeedExecution<'_>,
    db: &ResearchSession,
    store: &FactorStore,
    data: &mut DataEngine,
    cfg: &EvalConfig,
    winners: Vec<Winner>,
    report: &mut StudySeedReport,
) -> Result<Option<SelectedSeeds>> {
    let limit = execution.opts.max_abs_rank_corr;
    if winners.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let fp_cfg = FingerprintConfig::default();
    let ctx = EvalContext::load(data, cfg, 0).map_err(eval_error)?;
    let hash = ctx.fingerprint_config_hash(cfg, &fp_cfg);
    let mut cached: BTreeMap<_, _> = store
        .list_accepted_fingerprints_in_study(report.study_id, &hash)?
        .into_iter()
        .collect();
    let mut active = BTreeMap::new();
    for f in store.list_accepted_expressions_in_study(report.study_id)? {
        if execution.interrupted(db)? {
            return Ok(None);
        }
        let checked = compile(&f.expr_toml).map_err(FactorStoreError::Factor)?;
        let fp = if let Some(fp) = cached.remove(&f.id) {
            fp
        } else {
            project(data, cfg, &checked)?.1
        };
        active.insert(
            f.id,
            Accepted {
                checked,
                fp: PreparedFingerprint::new(fp),
            },
        );
    }
    let mut selected = Vec::new();
    let total = winners.len();
    for (index, winner) in winners.into_iter().enumerate() {
        if execution.interrupted(db)? {
            return Ok(None);
        }
        let (panel, fp) = project(data, cfg, &winner.seed.checked)?;
        let hits = screen_prepared(&fp, active.iter().map(|(&i, r)| (i, &r.fp)), limit, &fp_cfg)
            .map_err(eval_error)?;
        let mut rejected = false;
        for hit in hits {
            let other = &active[&hit.id].checked;
            let ctx =
                EvalContext::prepare(data, cfg, other.warmup_days, FieldSet::from_checked(other))
                    .map_err(eval_error)?;
            let comparison = ctx
                .extract_dedup_panel(&other.spec, cfg)
                .map_err(eval_error)?;
            if panel
                .correlate(hit.id, &comparison)
                .map_err(eval_error)?
                .abs_mean_rank_corr
                >= limit
            {
                report.corr_rejected += 1;
                rejected = true;
                break;
            }
        }
        if !rejected {
            active.insert(
                winner.seed.id,
                Accepted {
                    checked: winner.seed.checked.clone(),
                    fp: PreparedFingerprint::new(fp.clone()),
                },
            );
            selected.push((winner, fp));
        }
        let done = index + 1;
        if done % 8 == 0 || done == total {
            execution.record_dedup_progress(db, done, report)?;
        }
    }
    Ok(Some(selected))
}
pub fn seed_study(
    store: &FactorStore,
    study_target: Option<&str>,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    opts: &StudySeedOptions,
) -> Result<StudySeedReport> {
    let run = store.create_study_seed_run(study_target, opts)?;
    match store.execute_study_seed_run(run.id, data, pool, None) {
        Ok(StudySeedExecutionOutcome::Completed(run)) => {
            run.report.ok_or_else(|| invalid("missing seed report"))
        }
        Ok(StudySeedExecutionOutcome::Interrupted) => {
            Err(FactorStoreError::Conflict("study seed interrupted".into()))
        }
        Err(err) => {
            store.record_study_seed_run_failure(run.id, &err.to_string(), true)?;
            Err(err)
        }
    }
}

pub fn execute_study_seed_run(
    store: &FactorStore,
    run_id: i64,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    stop: Option<&AtomicBool>,
) -> Result<StudySeedExecutionOutcome> {
    use StudySeedExecutionOutcome::*;
    use StudySeedRunPhase as Phase;
    let started = Instant::now();
    let mut run = store.get_study_seed_run(run_id)?;
    if run.status == StudySeedRunStatus::Queued {
        run = store.mark_study_seed_run_running(run_id, false)?;
    }
    match run.status {
        StudySeedRunStatus::Completed => return Ok(Completed(run)),
        StudySeedRunStatus::Running => {}
        _ => return Ok(Interrupted),
    }
    let opts = &run.options;
    let execution = SeedExecution {
        id: run_id,
        resume_count: run.resume_count,
        opts,
        stop,
    };
    let mut db = store.research_session(false)?;
    if !execution.phase(&db, Phase::Curating)? {
        return Ok(Interrupted);
    }
    let study = db.mining_study(run.study_id)?;
    let seq = run.segment_seq;
    if study.current_segment_seq != seq {
        return Err(FactorStoreError::StudyBoundaryViolation(
            "mining segment changed".into(),
        ));
    }
    let owned = temp_pool(pool, opts.compute_threads);
    let pool = pool.or(owned.as_ref()).unwrap();
    if opts.auto_curate && store.curation_stats()?.pending_factors > 0 {
        let result = curate(
            store,
            data,
            Some(pool),
            &CurateOptions::default(),
            Some(&execution),
            None,
        );
        if execution.interrupted(&db)? {
            return Ok(Interrupted);
        }
        result?;
    }
    if !execution.phase(&db, Phase::Selecting)? {
        return Ok(Interrupted);
    }
    let seg = study
        .segment(seq)
        .ok_or_else(|| invalid("missing mining segment"))?;
    let dates = calendar(data)?;
    if dates.len() < 3 {
        return Err(invalid("seeding requires three trading days"));
    }
    let latest = *dates.last().unwrap();
    let end = seg
        .end_date
        .clone()
        .map(parse_stored)
        .transpose()?
        .unwrap_or(latest);
    let mut cfg = EvalConfig::new(dates[1].max(parse_stored(seg.start_date.clone())?));
    cfg.end = Some(end.min(latest));
    cfg.universe = parse_stored(study.universe.clone())?;
    cfg.benchmark = Some(parse_stored(study.benchmark.clone())?);
    cfg.min_list_days = study.min_list_days;
    cfg.neutralize = Some(if study.neutralize == "none" {
        NeutralizeMode::None
    } else {
        parse_stored(study.neutralize.clone())?
    });
    cfg.exec_price = parse_stored(study.exec_price.clone())?;
    let seeds = db.seed_candidates(&study, end.min(latest), &execution)?;
    if execution.interrupted(&db)? {
        return Ok(Interrupted);
    }
    let mut report = StudySeedReport {
        study_id: study.id,
        study_name: study.name.clone(),
        segment_seq: seq,
        candidates_eligible: seeds.len(),
        ..Default::default()
    };
    let Some(winners) = evaluate_seeds(&execution, &mut db, data, pool, &cfg, seeds, &mut report)?
    else {
        return Ok(Interrupted);
    };
    if !execution.phase(&db, Phase::Deduping)? {
        return Ok(Interrupted);
    }
    let Some(selected) = orthogonal(&execution, &db, store, data, &cfg, winners, &mut report)?
    else {
        return Ok(Interrupted);
    };
    if !execution.phase(&db, Phase::Admitting)? {
        return Ok(Interrupted);
    }
    execution.complete(
        &mut db,
        &study,
        selected
            .into_iter()
            .map(|(winner, fingerprint)| SelectedSeed {
                seed: winner.seed,
                flipped: winner.flipped,
                fingerprint,
            }),
        report,
        started,
    )
}
