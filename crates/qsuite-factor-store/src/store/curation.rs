#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use super::*;
mod seed_runs;
use CurationVerdict::*;
use qsuite_core::TradeDate;
use qsuite_data_engine::DataEngine;
use qsuite_eval::*;
use qsuite_factor::{CheckedFactor, measure_complexity};
use qsuite_worker_proto::{CURATION_FP as FP, *};
pub(super) use seed_runs::cancel_study_seeds;
use seed_runs::seed_run_by_id;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

impl From<EvalError> for FactorStoreError {
    fn from(err: EvalError) -> Self {
        Self::Storage(err.to_string())
    }
}
fn invalid(msg: impl ToString) -> FactorStoreError {
    FactorStoreError::InvalidInput(msg.to_string())
}
fn read_record(r: &rusqlite::Row<'_>) -> Result<FactorCurationRecord> {
    Ok(FactorCurationRecord {
        factor_id: r.get("factor_id")?,
        curation_version: r.get("curation_version")?,
        verdict: parse_stored(r.get("verdict")?)?,
        manual_override: r
            .get::<_, Option<String>>("manual_override")?
            .map(parse_stored)
            .transpose()?,
        canonical_hash: r.get("canonical_hash")?,
        rank_equiv_hash: r.get("rank_equiv_hash")?,
        skeleton_hash: r.get("skeleton_hash")?,
        canonical_factor_id: r.get("canonical_factor_id")?,
        canonical_corr: r.get("canonical_corr")?,
        asset_scope: parse_stored(r.get("asset_scope")?)?,
        field_groups: r.get("field_groups")?,
        has_outer_ind_neut: r.get("has_outer_ind_neut")?,
        has_standard_windows: r.get("has_standard_windows")?,
        ast_nodes: r.get("ast_nodes")?,
        ast_depth: r.get("ast_depth")?,
        warmup_days: r.get("warmup_days")?,
        fp_config_hash: r.get("fp_config_hash")?,
        evidence_start_date: r.get("evidence_start_date")?,
        evidence_end_date: r.get("evidence_end_date")?,
        coverage_ratio: r.get("coverage_ratio")?,
        max_tie_ratio: r.get("max_tie_ratio")?,
        rank_autocorr_1d: r.get("rank_autocorr_1d")?,
        anchor_max_abs_ic: r.get("anchor_max_abs_ic")?,
        curated_at: r.get("curated_at")?,
        folded_dup_count: r.get("folded_dup_count")?,
    })
}

fn read_run(r: &rusqlite::Row<'_>) -> Result<CurationRunRecord> {
    Ok(CurationRunRecord {
        id: r.get("id")?,
        mode: parse_stored(r.get("mode")?)?,
        status: parse_stored(r.get("status")?)?,
        curation_version: r.get("curation_version")?,
        stock_anchor_range: r.get("stock_anchor_range")?,
        etf_anchor_range: r.get("etf_anchor_range")?,
        stock_fp_hash: r.get("stock_fp_hash")?,
        etf_fp_hash: r.get("etf_fp_hash")?,
        scanned_from_id: r.get("scanned_from_id")?,
        scanned_to_id: r.get("scanned_to_id")?,
        scanned_count: r.get("scanned_count")?,
        kept_count: r.get("kept_count")?,
        dup_count: r.get("dup_count")?,
        low_quality_count: r.get("low_quality_count")?,
        elapsed_ms: r.get("elapsed_ms")?,
        detail: serde_json::from_str(&r.get::<_, String>("detail_json")?)?,
        error_message: r.get("error_message")?,
        started_at: r.get("started_at")?,
        finished_at: r.get("finished_at")?,
    })
}

fn save(tx: &Connection, c: &FactorCurationRecord) -> Result<()> {
    tx.prepare_cached("INSERT OR REPLACE INTO factor_curations (factor_id,curation_version,verdict,manual_override,canonical_hash,rank_equiv_hash,skeleton_hash,canonical_factor_id,canonical_corr,asset_scope,field_groups,has_outer_ind_neut,has_standard_windows,ast_nodes,ast_depth,warmup_days,fp_config_hash,evidence_start_date,evidence_end_date,coverage_ratio,max_tie_ratio,rank_autocorr_1d,anchor_max_abs_ic,curated_at)
 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")?.execute(params![c.factor_id,
c.curation_version,
c.verdict.to_string(),
c.manual_override.map(|v|v.to_string()),
c.canonical_hash,
c.rank_equiv_hash,
c.skeleton_hash,
c.canonical_factor_id,
c.canonical_corr,
c.asset_scope.to_string(),
c.field_groups,
c.has_outer_ind_neut,
c.has_standard_windows,
c.ast_nodes,
c.ast_depth,
c.warmup_days,
c.fp_config_hash,
c.evidence_start_date,
c.evidence_end_date,
c.coverage_ratio,
c.max_tie_ratio,
c.rank_autocorr_1d,
c.anchor_max_abs_ic,
c.curated_at])?;
    Ok(())
}
pub(super) fn lookup(db: &Connection, id: i64) -> Result<Option<FactorCurationRecord>> {
    let mut stmt=db.prepare("SELECT c.*, (SELECT count(*) FROM factor_curations d WHERE d.canonical_factor_id=c.factor_id AND d.factor_id!=c.factor_id) folded_dup_count FROM factor_curations c WHERE c.factor_id=?")?;
    stmt.query([id])?.next()?.map(read_record).transpose()
}
fn run_by_id(db: &Connection, id: i64) -> Result<CurationRunRecord> {
    let mut stmt = db.prepare("SELECT * FROM factor_curation_runs WHERE id=?")?;
    read_run(
        stmt.query([id])?
            .next()?
            .ok_or_else(|| invalid("unknown curation run"))?,
    )
}
fn expression_id(tx: &Connection, target: &str) -> Result<i64> {
    let id = resolve(tx, target)?;
    if !tx.query_row("SELECT kind='expr' FROM factors WHERE id=?", [id], |r| {
        r.get::<_, bool>(0)
    })? {
        return Err(invalid("curation applies only to expression factors"));
    }
    Ok(id)
}

fn require_idle(tx: &Connection) -> Result<()> {
    if tx
        .prepare("SELECT 1 FROM factor_curation_runs WHERE status='running'")?
        .exists([])?
    {
        return Err(FactorStoreError::Conflict(
            "curation is already running".into(),
        ));
    }
    Ok(())
}

impl FactorStore {
    pub fn get_curation_run(&self, id: i64) -> Result<CurationRunRecord> {
        run_by_id(&self.open_rw()?, id)
    }
    pub fn list_curation_runs(&self, limit: usize) -> Result<Vec<CurationRunRecord>> {
        let db = self.open_rw()?;
        let mut stmt = db.prepare("SELECT * FROM factor_curation_runs ORDER BY id DESC LIMIT ?")?;
        let mut rows = stmt.query([limit])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(read_run(row)?)
        }
        Ok(out)
    }
    pub fn get_factor_curation(&self, target: &str) -> Result<Option<FactorCurationRecord>> {
        let mut db = self.open_rw()?;
        let tx = db.transaction()?;
        lookup(&tx, expression_id(&tx, target)?)
    }
    pub fn get_factor_curation_detail(&self, target: &str) -> Result<FactorCurationDetail> {
        let mut db = self.open_rw()?;
        let tx = db.transaction()?;
        let id = expression_id(&tx, target)?;
        let curation =
            lookup(&tx, id)?.ok_or_else(|| FactorStoreError::NotFound(id.to_string()))?;
        let canonical_expr_toml = tx
            .query_row(
                "SELECT expr_toml FROM factors WHERE id=?",
                [curation.canonical_factor_id],
                |r| r.get(0),
            )
            .optional()?;
        let mut stmt=tx.prepare("SELECT f.id,f.name,c.verdict,c.canonical_corr,f.expr_toml FROM factor_curations c JOIN factors f ON f.id=c.factor_id WHERE c.canonical_factor_id=?1 AND c.factor_id!=?1 ORDER BY f.id")?;
        let mut rows = stmt.query([id])?;
        let mut folded_variants = Vec::new();
        while let Some(r) = rows.next()? {
            folded_variants.push(FoldedVariantSummary {
                factor_id: r.get(0)?,
                name: r.get(1)?,
                verdict: parse_stored(r.get(2)?)?,
                canonical_corr: r.get(3)?,
                expr_toml: r.get(4)?,
            });
        }
        Ok(FactorCurationDetail {
            curation,
            canonical_expr_toml,
            folded_variants,
        })
    }
    pub fn set_curation_override(
        &self,
        target: &str,
        value: Option<CurationOverride>,
    ) -> Result<FactorCurationRecord> {
        let mut db = self.open_rw()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_idle(&tx)?;
        let id = expression_id(&tx, target)?;
        let Some(previous) = lookup(&tx, id)? else {
            let (hash, raw): (String, String) = tx.query_row(
                "SELECT expr_hash, expr_toml FROM factors WHERE id=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let (mut record, _) = static_record(id, hash, &raw, value)?;
            record.curation_version = 0;
            record.verdict = Keep;
            record.canonical_factor_id = Some(id);
            save(&tx, &record)?;
            tx.commit()?;
            return Ok(record);
        };
        if previous.manual_override != value
            && [previous.manual_override, value].contains(&Some(CurationOverride::ForceKeep))
        {
            tx.execute("UPDATE factor_curations SET curation_version=0 WHERE factor_id=?1 OR canonical_factor_id=?1",[id])?;
        }
        tx.execute(
            "UPDATE factor_curations SET manual_override=? WHERE factor_id=?",
            params![value.map(|v| v.to_string()), id],
        )?;
        let record = lookup(&tx, id)?.ok_or_else(|| FactorStoreError::NotFound(id.to_string()))?;
        tx.commit()?;
        Ok(record)
    }
    pub fn curation_stats(&self) -> Result<CurationStats> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(Default::default());
        };
        let db = conn.transaction()?;
        let mut stats = CurationStats {
            total_expr_factors: db.query_row(
                "SELECT count(*) FROM factors WHERE kind='expr'",
                [],
                |r| r.get(0),
            )?,
            ..Default::default()
        };
        let mut stmt=db.prepare("SELECT verdict,asset_scope,manual_override,count(*),curation_version FROM factor_curations GROUP BY verdict,asset_scope,manual_override,curation_version")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let verdict: String = r.get(0)?;
            let count: usize = r.get(3)?;
            if r.get::<_, i32>(4)? >= CURATION_VERSION {
                stats.curated_factors += count;
            }
            match verdict.as_str() {
                "keep" => stats.kept_count += count,
                v if v.starts_with("dup_") => stats.dup_count += count,
                _ => stats.low_quality_count += count,
            }
            match r.get::<_, Option<String>>(2)?.as_deref() {
                Some("force_keep") => stats.override_keep_count += count,
                Some("force_skip") => stats.override_skip_count += count,
                _ => {}
            }
            *stats.by_verdict.entry(verdict).or_default() += count;
            *stats.by_asset_scope.entry(r.get(1)?).or_default() += count;
        }
        stats.pending_factors = stats
            .total_expr_factors
            .saturating_sub(stats.curated_factors);
        let mut latest = db.prepare(
            "SELECT * FROM factor_curation_runs WHERE status=? ORDER BY id DESC LIMIT 1",
        )?;
        stats.active_run = latest
            .query(["running"])?
            .next()?
            .map(read_run)
            .transpose()?;
        stats.last_completed_run = latest
            .query(["completed"])?
            .next()?
            .map(read_run)
            .transpose()?;
        Ok(stats)
    }
    pub fn start_curation_run(&self, mode: CurationRunMode) -> Result<CurationRunRecord> {
        self.start_owned_curation(mode, None)
    }
    fn start_owned_curation(
        &self,
        mode: CurationRunMode,
        seed: Option<&SeedExecution<'_>>,
    ) -> Result<CurationRunRecord> {
        let mut conn = self.open_rw()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(seed) = seed
            && seed.should_stop(&tx)?
        {
            return Err(invalid("inactive study seed run"));
        }
        require_idle(&tx)?;
        tx.execute(
            "INSERT INTO factor_curation_runs(seed_run_id,mode,status,curation_version,
             stock_anchor_range,stock_fp_hash,scanned_from_id,scanned_to_id,scanned_count,
             kept_count,dup_count,low_quality_count,elapsed_ms,detail_json,started_at)
             VALUES (?,?,'running',?,'','',0,0,0,0,0,0,0,'{}',?)",
            params![
                seed.map(|s| s.id),
                mode.to_string(),
                CURATION_VERSION,
                now()
            ],
        )?;
        let run = run_by_id(&tx, tx.last_insert_rowid())?;
        tx.commit()?;
        Ok(run)
    }

    pub fn start_curation_run_in(
        tx: &rusqlite::Transaction<'_>,
        mode: CurationRunMode,
    ) -> Result<CurationRunRecord> {
        require_idle(tx)?;
        tx.execute("INSERT INTO factor_curation_runs(mode,status,curation_version,stock_anchor_range,stock_fp_hash,scanned_from_id,scanned_to_id,scanned_count,kept_count,dup_count,low_quality_count,elapsed_ms,detail_json,started_at)
 VALUES (?,'running',?,'','',0,0,0,0,0,0,0,'{}',?)",params![mode.to_string(),CURATION_VERSION,now()])?;
        run_by_id(tx, tx.last_insert_rowid())
    }

    pub fn reset_curation_for_full_rebuild(&self) -> Result<()> {
        let mut db = self.open_rw()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::reset_curation_in(&tx)?;
        tx.commit()?;
        Ok(())
    }

    pub fn reset_curation_in(tx: &rusqlite::Transaction<'_>) -> Result<()> {
        require_idle(tx)?;
        reset_curations(tx)
    }

    pub fn fail_curation_run(&self, run_id: i64, err: &str) -> Result<()> {
        self.open_rw()?.execute("UPDATE factor_curation_runs SET status='failed',error_message=?,finished_at=? WHERE id=? AND status='running'",params![err,now(),run_id])?;
        Ok(())
    }
    pub fn recover_stale_curation_runs(&self) -> Result<usize> {
        if !self.path().exists() {
            return Ok(0);
        }
        Ok(self.open_rw()?.execute("UPDATE factor_curation_runs SET status='failed',error_message='interrupted by restart',finished_at=? WHERE status='running'",[now()])?)
    }
}

impl From<ProtoError> for FactorStoreError {
    fn from(error: ProtoError) -> Self {
        match error {
            ProtoError::Cancelled => Self::Interrupted("paused".into()),
            ProtoError::Factor(e) => Self::Factor(e),
            ProtoError::Eval(e) => Self::Storage(e.to_string()),
            ProtoError::Parse(s) | ProtoError::Config(s) => Self::InvalidInput(s),
            other => Self::Storage(other.to_string()),
        }
    }
}

fn compute(
    backend: &mut dyn KernelBackend,
    req: ComputeRequest,
    stop: Option<&AtomicBool>,
) -> Result<ComputeResponse> {
    Ok(backend.execute_request(req, stop.unwrap_or(&AtomicBool::new(false)))?)
}

struct Anchor {
    cfg: EvalConfig,
    start: TradeDate,
    end: TradeDate,
    hash: Option<String>,
}
impl Anchor {
    fn range(&self) -> String {
        format!("{}..{}", self.start, self.end)
    }
    fn inspect(
        &mut self,
        backend: &mut dyn KernelBackend,
        batch: &[Target],
        stop: Option<&AtomicBool>,
    ) -> Result<CurateInspectOutput> {
        let req = CurateInspectBatch {
            eval: self.cfg.clone(),
            fp: FP,
            warmup_days: batch
                .iter()
                .map(|t| t.cand.c.warmup_days)
                .max()
                .unwrap_or_default(),
            items: batch
                .iter()
                .map(|t| CurateInspectItem {
                    factor_id: t.cand.c.factor_id,
                    expr_toml: t.raw.clone(),
                    forced: t.cand.forced(),
                    shortcut: t.shortcut,
                })
                .collect(),
        };
        let ComputeResponse::CurationInspected(out) =
            compute(backend, ComputeRequest::CurateInspect(req), stop)?
        else {
            return Err(ProtoError::Invalid("expected CurationInspected").into());
        };
        if out.items.len() != batch.len() {
            return Err(ProtoError::Invalid("curation batch length").into());
        }
        self.cfg = out.resolved_eval.clone();
        self.hash = Some(out.meta.fp_config_hash.clone());
        Ok(out)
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
    raw: String,
    shortcut: bool,
}
fn compile(raw: &str) -> std::result::Result<CheckedFactor, qsuite_factor::FactorError> {
    FactorSpec::parse_toml(raw).and_then(|s| check_factor(&s))
}
fn static_record(
    id: i64,
    hash: String,
    raw: &str,
    manual_override: Option<CurationOverride>,
) -> Result<(FactorCurationRecord, Option<CheckedFactor>)> {
    let mut c = FactorCurationRecord {
        factor_id: id,
        curation_version: CURATION_VERSION,
        manual_override,
        verdict: MixedInvalid,
        asset_scope: CurationAssetScope::MixedInvalid,
        canonical_hash: hash.clone(),
        rank_equiv_hash: hash.clone(),
        skeleton_hash: hash,
        canonical_factor_id: None,
        canonical_corr: None,
        field_groups: String::new(),
        has_outer_ind_neut: false,
        has_standard_windows: true,
        ast_nodes: 0,
        ast_depth: 0,
        warmup_days: 0,
        fp_config_hash: None,
        evidence_start_date: None,
        evidence_end_date: None,
        coverage_ratio: None,
        max_tie_ratio: None,
        rank_autocorr_1d: None,
        anchor_max_abs_ic: None,
        curated_at: now(),
        folded_dup_count: 0,
    };
    let Ok(checked) = compile(raw) else {
        return Ok((c, None));
    };
    let ast = measure_complexity(&checked.spec);
    c.ast_nodes = ast.nodes;
    c.ast_depth = ast.depth;
    c.warmup_days = checked.warmup_days;
    c.canonical_hash = checked.canonical_hash.clone();
    c.rank_equiv_hash = checked.rank_equiv_hash.clone();
    c.skeleton_hash = checked.skeleton_hash.clone();
    c.asset_scope = checked.asset_scope.as_str().parse()?;
    c.field_groups = checked.field_groups.join(",");
    c.has_outer_ind_neut = checked.has_outer_ind_neut;
    c.has_standard_windows = checked.has_standard_windows;

    Ok((c, Some(checked)))
}

fn reset_curations(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    tx.execute_batch("DELETE FROM factor_fingerprints
        WHERE (factor_id, fp_config_hash) IN (
            SELECT factor_id, fp_config_hash FROM factor_curations WHERE fp_config_hash IS NOT NULL
        );
        UPDATE factor_curations SET curation_version=0, verdict='keep', canonical_factor_id=factor_id,
            canonical_corr=NULL, fp_config_hash=NULL WHERE manual_override IS NOT NULL;
        DELETE FROM factor_curations WHERE manual_override IS NULL;")?;
    Ok(())
}

fn check_stop(stop: Option<&AtomicBool>) -> Result<()> {
    if stop.is_some_and(|flag| flag.load(Ordering::Acquire)) {
        return Err(FactorStoreError::Interrupted("paused".into()));
    }
    Ok(())
}

fn check_drain(opts: &CurateOptions) -> Result<()> {
    if opts
        .drain
        .as_ref()
        .is_some_and(|flag| flag.load(Ordering::Acquire))
    {
        return Err(FactorStoreError::Interrupted("drain_requested".into()));
    }
    Ok(())
}

fn targets(
    db: &Connection,
    full: bool,
    opts: &CurateOptions,
) -> Result<(Vec<Target>, Vec<FactorCurationRecord>)> {
    let mut stmt=db.prepare("SELECT f.id,f.expr_hash,f.expr_toml,f.source,c.manual_override FROM factors f LEFT JOIN factor_curations c ON f.id=c.factor_id WHERE f.kind='expr' AND (?1 OR c.factor_id IS NULL OR c.curation_version<?2) ORDER BY f.id")?;
    let mut rows = stmt.query(params![full, CURATION_VERSION])?;
    let mut valid = Vec::new();
    let mut rejected = Vec::new();
    while let Some(row) = rows.next()? {
        let id = row.get(0)?;
        check_stop(opts.stop.as_deref())?;
        let hash: String = row.get(1)?;
        let raw: String = row.get(2)?;
        let manual_override = row
            .get::<_, Option<String>>(4)?
            .map(parse_stored)
            .transpose()?;
        let (c, checked) = static_record(id, hash, &raw, manual_override)?;
        let Some(_) = checked else {
            rejected.push(c);
            continue;
        };
        valid.push(Target {
            cand: Candidate {
                c,
                source: parse_stored(row.get(3)?)?,
            },
            raw,
            shortcut: false,
        });
    }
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
    fn load(&mut self, db: &Connection, opts: &CurateOptions) -> Result<()> {
        let mut stmt=db.prepare("SELECT c.*,0 folded_dup_count,f.source FROM factor_curations c JOIN factors f ON f.id=c.factor_id WHERE verdict='keep' AND curation_version>=? ORDER BY c.factor_id")?;
        let mut rows = stmt.query([CURATION_VERSION])?;
        let mut fps =
            db.prepare("SELECT * FROM factor_fingerprints WHERE factor_id=? AND fp_config_hash=?")?;
        while let Some(row) = rows.next()? {
            check_stop(opts.stop.as_deref())?;
            let c = read_record(row)?;
            let fp = fps
                .query(params![c.factor_id, c.fp_config_hash])?
                .next()?
                .map(fingerprint::read_fingerprint)
                .transpose()?;
            self.register(
                Candidate {
                    c,
                    source: parse_stored(row.get("source")?)?,
                },
                fp,
            );
        }
        Ok(())
    }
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
        for hit in screen_prepared(&fp, reps, 0.88, &FP)? {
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
            old.c.curated_at = now();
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

struct Checkpoints<'a, 's, 'cb> {
    db: &'a mut Connection,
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
        backend: &mut dyn KernelBackend,
        anchor: &mut Anchor,
        targets: Vec<Target>,
    ) -> Result<Vec<FactorCurationRecord>> {
        let mut out = Vec::with_capacity(targets.len());
        let mut queue = targets.into_iter().peekable();
        let mut shortcut = self.db.prepare("SELECT 1 FROM factor_evals WHERE factor_id=? AND end_date<=? AND universe=? AND trading_days>=120 AND abs(rank_ic_mean)>=0.010")?;
        while queue.peek().is_some() {
            check_stop(self.opts.stop.as_deref())?;
            if let Some(seed) = self.seed
                && seed.should_stop(self.db)?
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
                t.shortcut = shortcut.exists(params![
                    c.factor_id,
                    c.evidence_end_date,
                    anchor.cfg.universe.to_string()
                ])?;
                batch.push(t);
            }
            if batch.is_empty() {
                continue;
            }
            let result = anchor.inspect(
                backend,
                &batch,
                self.opts.stop.as_deref().or(self.seed.and_then(|s| s.stop)),
            )?;
            for (target, item) in batch.into_iter().zip(result.items) {
                check_stop(self.opts.stop.as_deref())?;
                let mut cand = target.cand;
                let c = &mut cand.c;
                if c.factor_id != item.factor_id
                    || (item.verdict == CurateHealthVerdict::Keep) != item.fingerprint.is_some()
                {
                    return Err(ProtoError::Invalid("curation item").into());
                }
                c.coverage_ratio = Some(item.coverage_ratio);
                c.max_tie_ratio = Some(item.max_tie_ratio);
                c.rank_autocorr_1d = item.rank_autocorr_1d;
                c.anchor_max_abs_ic = Some(item.anchor_max_abs_ic);
                c.verdict = match item.verdict {
                    CurateHealthVerdict::Keep => Keep,
                    CurateHealthVerdict::LowCoverage => LowCoverage,
                    CurateHealthVerdict::DegenerateTies => DegenerateTies,
                    CurateHealthVerdict::UntradableFlicker => UntradableFlicker,
                    CurateHealthVerdict::EmpiricalDeadwood => EmpiricalDeadwood,
                };
                let fp = item
                    .fingerprint
                    .map(|f| f.unpack(&result.blobs))
                    .transpose()?;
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
        backend: &mut dyn KernelBackend,
        anchor: &mut Anchor,
        targets: Vec<Target>,
        etf: bool,
    ) -> Result<()> {
        let mut queue = targets.into_iter();
        let size = self.opts.batch_size.unwrap_or(128).max(1);
        while queue.len() > 0 {
            check_stop(self.opts.stop.as_deref())?;
            if let Some(seed) = self.seed
                && seed.should_stop(self.db)?
            {
                return Err(invalid("study seed interrupted"));
            }
            let batch = queue.by_ref().take(size).collect();
            let records = self.evaluate_batch(backend, anchor, batch)?;
            let stage = if etf {
                if anchor.hash.is_none() {
                    anchor.inspect(
                        backend,
                        &[],
                        self.opts.stop.as_deref().or(self.seed.and_then(|s| s.stop)),
                    )?;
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
            && seed.should_stop(self.db)?
        {
            return Err(invalid("study seed interrupted"));
        }
        if !self.opts.dry_run {
            let tx = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_stop(self.opts.stop.as_deref())?;
            if let Some(seed) = self.seed
                && seed.should_stop(&tx)?
            {
                return Err(invalid("study seed interrupted"));
            }
            require_running(&tx, run.id)?;
            for c in records.iter().chain(&reps.demoted) {
                tx.prepare_cached("DELETE FROM factor_fingerprints WHERE factor_id=?1 AND fp_config_hash=(SELECT fp_config_hash FROM factor_curations WHERE factor_id=?1)")?.execute([c.factor_id])?;
                save(&tx, c)?;
            }
            for (old, new) in reps.redirects.drain(..) {
                tx.execute("UPDATE factor_curations SET canonical_factor_id=?1 WHERE canonical_factor_id=?2", [new, old])?;
            }
            FactorStore::write_fingerprints(
                &tx,
                &reps
                    .pending
                    .iter()
                    .map(|(&id, fp)| (id, fp))
                    .collect::<Vec<_>>(),
            )?;
            run.elapsed_ms = self.start.elapsed().as_millis() as u64;
            tx.execute("UPDATE factor_curation_runs SET stock_anchor_range=?, etf_anchor_range=?, stock_fp_hash=?, etf_fp_hash=?,
                scanned_from_id=?, scanned_to_id=?, scanned_count=?, kept_count=?, dup_count=?, low_quality_count=?, elapsed_ms=?, detail_json=? WHERE id=?",
                params![run.stock_anchor_range, run.etf_anchor_range, run.stock_fp_hash, run.etf_fp_hash,
                    run.scanned_from_id, run.scanned_to_id, run.scanned_count, run.kept_count, run.dup_count,
                    run.low_quality_count, run.elapsed_ms, serde_json::to_string(&run.detail)?, run.id])?;
            tx.commit()?;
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

fn require_running(db: &Connection, id: i64) -> Result<()> {
    if run_by_id(db, id)?.status != CurationRunStatus::Running {
        return Err(invalid("inactive curation run"));
    }
    Ok(())
}

fn temp_pool(pool: Option<&ComputePool>, threads: Option<usize>) -> Option<ComputePool> {
    pool.is_none()
        .then(|| ComputePool::new(threads.unwrap_or_else(default_compute_threads).max(1)))
}
impl FactorStore {
    pub fn curate_factors(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
    ) -> Result<CurationRunRecord> {
        self.curate_factors_with_progress(data, pool, opts, None)
    }

    pub fn curate_factors_with_progress(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord> {
        let owned = temp_pool(pool, opts.compute_threads);
        KernelSession::with_local_cache(data, pool.or(owned.as_ref()).unwrap(), |backend| {
            self.curate_factors_with_backend(backend, opts, on_progress)
        })
    }

    pub fn curate_factors_with_backend(
        &self,
        backend: &mut dyn KernelBackend,
        opts: &CurateOptions,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord> {
        self.curate(backend, opts, None, on_progress)
    }

    fn curate(
        &self,
        backend: &mut dyn KernelBackend,
        opts: &CurateOptions,
        seed: Option<&SeedExecution<'_>>,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord> {
        let run = if opts.dry_run {
            CurationRunRecord {
                id: 0,
                mode: opts.mode,
                status: CurationRunStatus::Running,
                curation_version: CURATION_VERSION,
                stock_anchor_range: String::new(),
                etf_anchor_range: None,
                stock_fp_hash: String::new(),
                etf_fp_hash: None,
                scanned_from_id: 0,
                scanned_to_id: 0,
                scanned_count: 0,
                kept_count: 0,
                dup_count: 0,
                low_quality_count: 0,
                elapsed_ms: 0,
                detail: BTreeMap::new(),
                error_message: None,
                started_at: now(),
                finished_at: None,
            }
        } else if let Some(id) = opts.existing_run_id {
            let r = self.get_curation_run(id)?;
            if r.mode != opts.mode || r.status != CurationRunStatus::Running {
                return Err(invalid("curation run mode or state mismatch"));
            }
            r
        } else {
            self.start_owned_curation(opts.mode, seed)?
        };
        let id = run.id;
        let result = self
            .curate_inner(backend, opts, run, seed, on_progress)
            .or_else(|error| {
                if matches!(error, FactorStoreError::Interrupted(_)) {
                    check_drain(opts)?;
                }
                Err(error)
            });
        if !opts.dry_run
            && let Err(e) = &result
        {
            self.fail_curation_run(id, &e.to_string())?;
        }
        result
    }
    fn curate_inner(
        &self,
        backend: &mut dyn KernelBackend,
        opts: &CurateOptions,
        mut run: CurationRunRecord,
        seed: Option<&SeedExecution<'_>>,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord> {
        let start = Instant::now();
        check_stop(opts.stop.as_deref())?;
        let request = PrepareCurationRequest {
            stock_anchor_start: opts.stock_anchor_start,
            stock_anchor_end: opts.stock_anchor_end,
            etf_anchor_start: opts.etf_anchor_start,
            etf_anchor_end: opts.etf_anchor_end,
        };
        let ComputeResponse::CurationPrepared(out) = compute(
            backend,
            ComputeRequest::PrepareCuration(request),
            opts.stop.as_deref().or(seed.and_then(|s| s.stop)),
        )?
        else {
            return Err(ProtoError::Invalid("expected CurationPrepared").into());
        };
        let mut stock = Anchor {
            cfg: out.stock_cfg,
            start: out.stock_start,
            end: out.stock_end,
            hash: Some(out.stock_fp_hash),
        };
        let mut etf = Anchor {
            cfg: out.etf_cfg,
            start: out.etf_start,
            end: out.etf_end,
            hash: None,
        };
        let mut db = if opts.dry_run {
            self.open_reader(false)?
                .ok_or_else(|| invalid("missing factor database"))?
        } else {
            self.open_rw()?
        };
        let should_reset = opts
            .reset_before_run
            .unwrap_or(opts.mode == CurationRunMode::FullRebuild);
        if should_reset && !opts.dry_run {
            check_stop(opts.stop.as_deref())?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            require_running(&tx, run.id)?;
            reset_curations(&tx)?;
            tx.commit()?;
        }
        let simulate_reset = opts.dry_run && opts.mode == CurationRunMode::FullRebuild;
        let (valid, rejected) = targets(&db, simulate_reset, opts)?;
        let mut reps = Representatives::default();
        if !simulate_reset {
            reps.load(&db, opts)?;
        }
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
        checkpoints.process_axis(backend, &mut stock, stocks, false)?;
        checkpoints.process_axis(backend, &mut etf, funds, true)?;
        check_stop(opts.stop.as_deref())?;
        check_drain(opts)?;
        run.status = CurationRunStatus::Completed;
        run.elapsed_ms = start.elapsed().as_millis() as u64;
        run.finished_at = Some(now());
        if !opts.dry_run {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            require_running(&tx, run.id)?;
            tx.execute("UPDATE factor_curation_runs SET status='completed', stock_anchor_range=?, etf_anchor_range=?,
                stock_fp_hash=?, etf_fp_hash=?, elapsed_ms=?, finished_at=? WHERE id=?",
                params![run.stock_anchor_range, run.etf_anchor_range, run.stock_fp_hash, run.etf_fp_hash, run.elapsed_ms, run.finished_at, run.id])?;
            tx.commit()?;
        }
        Ok(run)
    }
}

struct Seed {
    id: i64,
    raw: String,
    source: String,
    checked: CheckedFactor,
}
impl Seed {
    fn flip(&mut self) -> Result<()> {
        self.raw = negate_factor_toml(&self.raw)?;
        self.checked = compile(&self.raw).map_err(FactorStoreError::Factor)?;
        Ok(())
    }
}
struct Winner {
    seed: Seed,
    score: (f64, f64),
    flipped: bool,
}
struct CachedScore {
    id: i64,
    metrics: SeedScoreMetrics,
}
fn seed_candidates(
    db: &Connection,
    study: &StudyRecord,
    end: TradeDate,
    execution: &SeedExecution<'_>,
) -> Result<Vec<Seed>> {
    let scope = if study.universe == "all-etf" {
        "etf_only"
    } else {
        "stock_only"
    };
    let mut stmt=db.prepare("SELECT f.id,f.expr_toml,f.source FROM factors f LEFT JOIN factor_curations c ON c.factor_id=f.id
 WHERE f.kind='expr' AND NOT EXISTS (SELECT 1 FROM study_factors sf WHERE sf.study_id=?1 AND sf.factor_id=f.id)
 AND (c.factor_id IS NULL OR c.asset_scope IN ('universal',?2))
 AND (?3 IS NULL OR c.rank_autocorr_1d IS NULL OR c.rank_autocorr_1d>=?3)
 AND COALESCE(c.manual_override,'')!='force_skip'
 AND (c.factor_id IS NULL OR c.manual_override='force_keep' OR c.verdict='keep'
 OR (c.verdict='empirical_deadwood' AND c.evidence_end_date>?4)) ORDER BY f.id")?;
    let mut rows = stmt.query(params![
        study.id,
        scope,
        execution.opts.min_autocorr,
        end.to_string()
    ])?;
    let mut seeds = Vec::new();
    while let Some(r) = rows.next()? {
        if execution.stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
            break;
        }
        let raw: String = r.get(1)?;
        if let Ok(checked) = compile(&raw)
            && ["universal", scope].contains(&checked.asset_scope.as_str())
        {
            seeds.push(Seed {
                id: r.get(0)?,
                raw,
                source: r.get(2)?,
                checked,
            });
        }
    }
    Ok(seeds)
}
const SEED_CHUNK: usize = 16;

struct SeedExecution<'a> {
    id: i64,
    resume_count: usize,
    opts: &'a StudySeedOptions,
    stop: Option<&'a AtomicBool>,
}

impl SeedExecution<'_> {
    fn should_stop(&self, db: &Connection) -> Result<bool> {
        Ok(self.stop.is_some_and(|s| s.load(Ordering::Relaxed)) || !self.is_current(db)?)
    }

    fn is_current(&self, db: &Connection) -> Result<bool> {
        Ok(db
            .prepare_cached(
                "SELECT 1 FROM study_seed_runs WHERE id=? AND status='running' AND resume_count=?",
            )?
            .exists(params![self.id, self.resume_count])?)
    }

    fn phase(&self, db: &Connection, phase: StudySeedRunPhase) -> Result<bool> {
        Ok(!self.stop.is_some_and(|s| s.load(Ordering::Relaxed))
            && db.execute(
                "UPDATE study_seed_runs SET phase=?,updated_at=?
            WHERE id=? AND status='running' AND resume_count=?",
                params![phase.to_string(), now(), self.id, self.resume_count],
            )? == 1)
    }

    fn progress(&self, db: &Connection, report: &StudySeedReport, count: usize) -> Result<bool> {
        Ok(db.execute(
            "UPDATE study_seed_runs SET phase='evaluating',candidates_total=?,evaluated_count=?,
             eval_cache_hits=?,signal_passed_count=?,quality_passed_count=?,deduped_count=0,
             corr_rejected_count=0,updated_at=? WHERE id=? AND status='running' AND resume_count=?",
            params![
                report.candidates_eligible,
                count,
                report.eval_cache_hits,
                report.signal_passed,
                report.quality_passed,
                now(),
                self.id,
                self.resume_count
            ],
        )? == 1)
    }

    fn evaluate_seeds(
        &self,
        db: &mut Connection,
        backend: &mut dyn KernelBackend,
        prepared: &PrepareSeedEvalOutput,
        seeds: Vec<Seed>,
        report: &mut StudySeedReport,
    ) -> Result<Option<Vec<Winner>>> {
        let mut items = load_seed_items(db, self.id)?;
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
        if !self.progress(db, report, count)? {
            return Ok(None);
        }
        let mut seeds = remaining.into_iter();
        while seeds.len() > 0 {
            if self.should_stop(db)? {
                return Ok(None);
            }
            let chunk: Vec<_> = seeds.by_ref().take(SEED_CHUNK).collect();
            let mut jobs = Vec::new();
            let mut cached_scores = Vec::with_capacity(chunk.len());
            let mut cache = db.prepare_cached(
                "SELECT id,rank_ic_mean,fitness,ir,two_sided_turnover,detail_json
                 FROM factor_evals WHERE factor_id=? AND eval_config_hash=?",
            )?;
            for seed in &chunk {
                let cached = cache
                    .query_row(params![seed.id, prepared.eval_config_hash], |r| {
                        Ok(CachedScore {
                            id: r.get(0)?,
                            metrics: SeedScoreMetrics {
                                mean: r.get(1)?,
                                fitness: r.get(2)?,
                                ir: r.get(3)?,
                                two_sided_turnover: r.get(4)?,
                                positive_year_ratio: if self.opts.min_positive_year_ratio.is_some()
                                {
                                    serde_json::from_str::<StoredEvalDetail>(
                                        &r.get::<_, String>(5)?,
                                    )
                                    .ok()
                                    .and_then(|detail| {
                                        seed_positive_year_ratio(&detail.yearly_breakdown)
                                    })
                                } else {
                                    None
                                },
                            },
                        })
                    })
                    .optional()?;
                let flip_only = seed_should_flip(
                    cached.as_ref().and_then(|c| c.metrics.mean),
                    self.opts.auto_flip_sign,
                    self.opts.min_rank_ic_mean,
                );
                if cached.is_none() || flip_only {
                    jobs.push(EvalSeedItem {
                        factor_id: seed.id,
                        expr_toml: seed.raw.clone(),
                        flip_only,
                    });
                }
                cached_scores.push((cached, flip_only));
            }
            drop(cache);
            let gates = SeedScoreGates {
                min_ic: self.opts.min_rank_ic_mean,
                min_fitness: self.opts.min_fitness,
                min_ir: self.opts.min_ir,
                max_two_sided_turnover: self.opts.max_two_sided_turnover,
                min_positive_year_ratio: self.opts.min_positive_year_ratio,
            };
            let mut remote = if jobs.is_empty() {
                Vec::new()
            } else {
                let req = EvalSeedBatch {
                    eval: prepared.eval.clone(),
                    warmup_days: chunk.iter().map(|s| s.checked.warmup_days).max().unwrap(),
                    shared_exprs: chunk.iter().map(|s| s.raw.clone()).collect(),
                    auto_flip_sign: self.opts.auto_flip_sign,
                    min_fitness: self.opts.min_fitness,
                    min_rank_ic_mean: self.opts.min_rank_ic_mean,
                    min_ir: self.opts.min_ir,
                    max_two_sided_turnover: self.opts.max_two_sided_turnover,
                    min_positive_year_ratio: self.opts.min_positive_year_ratio,
                    items: jobs,
                };
                let ComputeResponse::SeedsEvaluated(out) =
                    compute(backend, ComputeRequest::EvalSeeds(req), self.stop)?
                else {
                    return Err(ProtoError::Invalid("expected SeedsEvaluated").into());
                };
                if out.panel_scope != prepared.panel_scope {
                    return Err(ProtoError::Invalid("seed panel scope").into());
                }
                out.items
            }
            .into_iter();
            let mut results = Vec::with_capacity(chunk.len());
            for (mut seed, (cached, flip_only)) in chunk.into_iter().zip(cached_scores) {
                let id = seed.id;
                let hit = cached.is_some();
                let (passed, winner, cached_id, json) = if let Some(c) =
                    cached.filter(|_| !flip_only)
                {
                    let (passed, score) = seed_score(c.metrics, gates);
                    (
                        passed,
                        score.map(|score| Winner {
                            seed,
                            score,
                            flipped: false,
                        }),
                        score.map(|_| c.id),
                        None,
                    )
                } else {
                    let result = remote
                        .next()
                        .filter(|r| r.factor_id == id)
                        .ok_or(ProtoError::Invalid("seed result order"))?;
                    if let Some(w) = result.winner {
                        if w.flipped {
                            seed.raw = w.expr_toml;
                            seed.checked = compile(&seed.raw).map_err(FactorStoreError::Factor)?;
                        }
                        (
                            result.signal_passed,
                            Some(Winner {
                                seed,
                                score: (w.fitness, w.ir),
                                flipped: w.flipped,
                            }),
                            None,
                            Some(serde_json::to_string(&w.report)?),
                        )
                    } else {
                        (result.signal_passed, None, None, None)
                    }
                };
                results.push((id, hit, passed, winner, cached_id, json));
            }
            if remote.next().is_some() {
                return Err(ProtoError::Invalid("extra seed results").into());
            }
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if !self.is_current(&tx)? {
                return Ok(None);
            }
            let mut insert = tx.prepare_cached("INSERT INTO study_seed_run_items(run_id,factor_id,signal_passed,
                quality_passed,flipped,eval_cache_hit,score_fitness,score_ir,cached_eval_id,eval_report_json,updated_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?)")?;
            let stamp = now();
            for (id, hit, passed, winner, cached_id, json) in results {
                let w = winner.as_ref();
                insert.execute(params![
                    self.id,
                    id,
                    passed,
                    w.is_some(),
                    w.is_some_and(|w| w.flipped),
                    hit,
                    w.map(|w| w.score.0),
                    w.map(|w| w.score.1),
                    cached_id,
                    json,
                    stamp
                ])?;
                count += 1;
                report.eval_cache_hits += usize::from(hit);
                report.signal_passed += usize::from(passed);
                winners.extend(winner);
            }
            drop(insert);
            report.quality_passed = winners.len();
            if !self.progress(&tx, report, count)? {
                return Ok(None);
            }
            tx.commit()?;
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
}

struct SeedRunItem {
    signal_passed: bool,
    cache_hit: bool,
    flipped: bool,
    score: Option<(f64, f64)>,
}

fn load_seed_items(db: &Connection, id: i64) -> Result<HashMap<i64, SeedRunItem>> {
    let mut stmt = db.prepare(
        "SELECT factor_id,signal_passed,eval_cache_hit,flipped,quality_passed,
        score_fitness,score_ir FROM study_seed_run_items WHERE run_id=?",
    )?;
    Ok(stmt
        .query_map([id], |r| {
            Ok((
                r.get(0)?,
                SeedRunItem {
                    signal_passed: r.get(1)?,
                    cache_hit: r.get(2)?,
                    flipped: r.get(3)?,
                    score: if r.get(4)? {
                        Some((r.get(5)?, r.get(6)?))
                    } else {
                        None
                    },
                },
            ))
        })?
        .collect::<rusqlite::Result<_>>()?)
}
struct Accepted {
    raw: String,
    warmup: usize,
    fp: PreparedFingerprint,
}
type SelectedSeeds = Vec<(Winner, FactorFingerprint)>;
fn unpack_fingerprints(
    out: ComputeFingerprintsOutput,
    prepared: &PrepareSeedEvalOutput,
) -> Result<BTreeMap<i64, FactorFingerprint>> {
    if out.meta.fp_config_hash != prepared.fp_config_hash
        || out.meta.panel_scope != prepared.panel_scope
    {
        return Err(ProtoError::Invalid("seed fingerprint context").into());
    }
    out.fingerprints
        .into_iter()
        .map(|(id, fp)| Ok((id, fp.unpack(&out.blobs)?)))
        .collect()
}
impl SeedExecution<'_> {
    fn orthogonal(
        &self,
        db: &Connection,
        store: &FactorStore,
        backend: &mut dyn KernelBackend,
        prepared: &PrepareSeedEvalOutput,
        winners: Vec<Winner>,
        report: &mut StudySeedReport,
    ) -> Result<Option<SelectedSeeds>> {
        if winners.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let limit = self.opts.max_abs_rank_corr;
        let fp_cfg = FingerprintConfig::default();
        let mut cached: BTreeMap<_, _> = store
            .list_accepted_fingerprints_in_study(report.study_id, &prepared.fp_config_hash)?
            .into_iter()
            .collect();
        let mut missing = ComputeFingerprintsBatch {
            eval: prepared.eval.clone(),
            fp: fp_cfg.clone(),
            warmup_days: 0,
            items: Vec::new(),
        };
        let mut accepted = Vec::new();
        for f in store.list_accepted_expressions_in_study(report.study_id)? {
            if self.should_stop(db)? {
                return Ok(None);
            }
            let warmup = compile(&f.expr_toml)
                .map_err(FactorStoreError::Factor)?
                .warmup_days;
            if !cached.contains_key(&f.id) {
                missing.warmup_days = missing.warmup_days.max(warmup);
                missing.items.push((f.id, f.expr_toml.clone()));
            }
            accepted.push((f.id, f.expr_toml, warmup));
        }
        if !missing.items.is_empty() {
            let ComputeResponse::FingerprintsComputed(out) = compute(
                backend,
                ComputeRequest::ComputeFingerprints(missing),
                self.stop,
            )?
            else {
                return Err(ProtoError::Invalid("expected FingerprintsComputed").into());
            };
            cached.extend(unpack_fingerprints(out, prepared)?);
        }
        let mut active = BTreeMap::new();
        for (id, raw, warmup) in accepted {
            let fp = cached
                .remove(&id)
                .ok_or(ProtoError::Invalid("missing accepted fingerprint"))?;
            active.insert(
                id,
                Accepted {
                    raw,
                    warmup,
                    fp: PreparedFingerprint::new(fp),
                },
            );
        }
        let mut selected = Vec::new();
        let mut stashed = BTreeMap::<usize, BTreeSet<String>>::new();
        let total = winners.len();
        let mut winners = winners.into_iter();
        while winners.len() > 0 {
            if self.should_stop(db)? {
                return Ok(None);
            }
            let chunk = winners.by_ref().take(8).collect::<Vec<_>>();
            let warmup_days = chunk
                .iter()
                .map(|w| w.seed.checked.warmup_days)
                .max()
                .unwrap();
            let req = RefreshFingerprintsBatch {
                eval: prepared.eval.clone(),
                fp: fp_cfg.clone(),
                warmup_days,
                items: chunk
                    .iter()
                    .map(|w| (w.seed.id, w.seed.raw.clone()))
                    .collect(),
            };
            let ComputeResponse::FingerprintsRefreshed(out) =
                compute(backend, ComputeRequest::RefreshFingerprints(req), self.stop)?
            else {
                return Err(ProtoError::Invalid("expected FingerprintsRefreshed").into());
            };
            let mut fps = unpack_fingerprints(out, prepared)?;
            for winner in chunk {
                let seed = &winner.seed;
                stashed
                    .entry(warmup_days)
                    .or_default()
                    .insert(seed.checked.expr_hash.clone());
                let fp = fps
                    .remove(&seed.id)
                    .ok_or(ProtoError::Invalid("missing seed fingerprint"))?;
                let hits = screen_prepared(
                    &fp,
                    active.iter().map(|(&id, r)| (id, &r.fp)),
                    limit,
                    &fp_cfg,
                )?;
                if !hits.is_empty() {
                    let warmup = hits
                        .iter()
                        .map(|h| active[&h.id].warmup)
                        .fold(seed.checked.warmup_days, usize::max);
                    let req = ExactDedupBatch {
                        eval: prepared.eval.clone(),
                        fp: fp_cfg.clone(),
                        warmup_days: warmup,
                        panel_scope: prepared.panel_scope.clone(),
                        dedup_gate: DedupGateConfig {
                            max_abs_rank_corr: limit,
                            allow_replace: false,
                            ..Default::default()
                        },
                        candidates: vec![DedupCandidateSpec {
                            candidate_pos: 0,
                            expr_toml: seed.raw.clone(),
                            expr_hash: seed.checked.expr_hash.clone(),
                            historical_suspect_ids: hits.iter().map(|h| h.id).collect(),
                        }],
                        historical_factors: hits
                            .iter()
                            .map(|h| (h.id, active[&h.id].raw.clone()))
                            .collect(),
                        intra_round_pairs: vec![],
                    };
                    let ComputeResponse::DedupCompleted(out) =
                        compute(backend, ComputeRequest::ExactDedup(req), self.stop)?
                    else {
                        return Err(ProtoError::Invalid("expected DedupCompleted").into());
                    };
                    stashed
                        .entry(warmup)
                        .or_default()
                        .insert(seed.checked.expr_hash.clone());
                    if out
                        .historical_conflicts_by_pos
                        .get(&0)
                        .is_some_and(|c| !c.is_empty())
                    {
                        report.corr_rejected += 1;
                        continue;
                    }
                }
                active.insert(
                    seed.id,
                    Accepted {
                        raw: seed.raw.clone(),
                        warmup: seed.checked.warmup_days,
                        fp: PreparedFingerprint::new(fp.clone()),
                    },
                );
                selected.push((winner, fp));
            }
            if db.execute(
                "UPDATE study_seed_runs SET deduped_count=?,corr_rejected_count=?,updated_at=?
                WHERE id=? AND status='running' AND resume_count=?",
                params![
                    total - winners.len(),
                    report.corr_rejected,
                    now(),
                    self.id,
                    self.resume_count
                ],
            )? != 1
            {
                return Ok(None);
            }
        }
        for (warmup_days, hashes) in stashed {
            let req = FinalizeRoundBatch {
                panel_scope: prepared.panel_scope.clone(),
                warmup_days,
                clear_stash_hashes: hashes.into_iter().collect(),
                ..Default::default()
            };
            let ComputeResponse::RoundFinalized =
                compute(backend, ComputeRequest::FinalizeRound(req), self.stop)?
            else {
                return Err(ProtoError::Invalid("expected RoundFinalized").into());
            };
        }
        Ok(Some(selected))
    }
}
impl FactorStore {
    pub fn seed_study(
        &self,
        study_target: Option<&str>,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &StudySeedOptions,
    ) -> Result<StudySeedReport> {
        let run = self.create_study_seed_run(study_target, opts)?;
        match self.execute_study_seed_run(run.id, data, pool, None) {
            Ok(StudySeedExecutionOutcome::Completed(run)) => {
                run.report.ok_or_else(|| invalid("missing seed report"))
            }
            Ok(StudySeedExecutionOutcome::Interrupted) => {
                Err(FactorStoreError::Conflict("study seed interrupted".into()))
            }
            Err(err) => {
                self.record_study_seed_run_failure(run.id, &err.to_string(), true)?;
                Err(err)
            }
        }
    }

    pub fn execute_study_seed_run(
        &self,
        run_id: i64,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        stop: Option<&AtomicBool>,
    ) -> Result<StudySeedExecutionOutcome> {
        let owned = temp_pool(
            pool,
            self.get_study_seed_run(run_id)?.options.compute_threads,
        );
        KernelSession::with_local_cache(data, pool.or(owned.as_ref()).unwrap(), |backend| {
            self.execute_study_seed_run_with_backend(run_id, backend, stop)
        })
    }

    pub fn execute_study_seed_run_with_backend(
        &self,
        run_id: i64,
        backend: &mut dyn KernelBackend,
        stop: Option<&AtomicBool>,
    ) -> Result<StudySeedExecutionOutcome> {
        match self.execute_seed_inner(run_id, backend, stop) {
            Err(FactorStoreError::Interrupted(_)) => Ok(StudySeedExecutionOutcome::Interrupted),
            result => result,
        }
    }
    fn execute_seed_inner(
        &self,
        run_id: i64,
        backend: &mut dyn KernelBackend,
        stop: Option<&AtomicBool>,
    ) -> Result<StudySeedExecutionOutcome> {
        use StudySeedExecutionOutcome::*;
        use StudySeedRunPhase as Phase;
        let started = Instant::now();
        let mut run = self.get_study_seed_run(run_id)?;
        if run.status == StudySeedRunStatus::Queued {
            run = self.mark_study_seed_run_running(run_id, false)?;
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
        let mut db = self.open_rw()?;
        if !execution.phase(&db, Phase::Curating)? {
            return Ok(Interrupted);
        }
        let study = load_study(&db, Some(run.study_id))?;
        require_phase(&study, PhaseKind::FactorMining)?;
        let seq = run.segment_seq;
        if study.current_segment_seq != seq {
            return Err(FactorStoreError::StudyBoundaryViolation(
                "mining segment changed".into(),
            ));
        }
        if opts.auto_curate && self.curation_stats()?.pending_factors > 0 {
            let result = self.curate(backend, &CurateOptions::default(), Some(&execution), None);
            if execution.should_stop(&db)? {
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
        let request = PrepareSeedEvalRequest {
            segment_start: parse_stored(seg.start_date.clone())?,
            segment_end: seg.end_date.clone().map(parse_stored).transpose()?,
            universe: parse_stored(study.universe.clone())?,
            benchmark: parse_stored(study.benchmark.clone())?,
            min_list_days: study
                .min_list_days
                .try_into()
                .map_err(|_| invalid("invalid min_list_days"))?,
            neutralize: if study.neutralize == "none" {
                NeutralizeMode::None
            } else {
                parse_stored(study.neutralize.clone())?
            },
            exec_price: parse_stored(study.exec_price.clone())?,
        };
        let ComputeResponse::SeedEvalPrepared(prepared) =
            compute(backend, ComputeRequest::PrepareSeedEval(request), stop)?
        else {
            return Err(ProtoError::Invalid("expected SeedEvalPrepared").into());
        };
        let seeds = seed_candidates(&db, &study, prepared.resolved_end, &execution)?;
        if execution.should_stop(&db)? {
            return Ok(Interrupted);
        }
        let mut report = StudySeedReport {
            study_id: study.id,
            study_name: study.name.clone(),
            segment_seq: seq,
            candidates_eligible: seeds.len(),
            ..Default::default()
        };
        let Some(winners) =
            execution.evaluate_seeds(&mut db, backend, &prepared, seeds, &mut report)?
        else {
            return Ok(Interrupted);
        };
        if !execution.phase(&db, Phase::Deduping)? {
            return Ok(Interrupted);
        }
        let Some(selected) =
            execution.orthogonal(&db, self, backend, &prepared, winners, &mut report)?
        else {
            return Ok(Interrupted);
        };
        if !execution.phase(&db, Phase::Admitting)? {
            return Ok(Interrupted);
        }
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if execution.should_stop(&tx)? {
            return Ok(Interrupted);
        }
        let current = load_study(&tx, Some(study.id))?;
        require_phase(&current, PhaseKind::FactorMining)?;
        if (
            current.status,
            current.current_segment_seq,
            &current.universe,
            &current.benchmark,
            current.min_list_days,
            &current.neutralize,
            &current.exec_price,
            &current.segments,
            &current.phases,
        ) != (
            study.status,
            study.current_segment_seq,
            &study.universe,
            &study.benchmark,
            study.min_list_days,
            &study.neutralize,
            &study.exec_price,
            &study.segments,
            &study.phases,
        ) {
            return Err(FactorStoreError::StudyBoundaryViolation(
                "study changed during seeding".into(),
            ));
        }
        let mut flipped = 0;
        let mut already = 0;
        for (winner, fp) in selected {
            let seed = winner.seed;
            let id = if winner.flipped {
                tx.execute("INSERT INTO factors(expr_toml,expr_hash,source,created_at,updated_at,canonical_hash) VALUES(?1,?2,?3,?4,?4,?5) ON CONFLICT(expr_hash) DO NOTHING",params![seed.raw,seed.checked.expr_hash,seed.source,now(),seed.checked.canonical_hash])?;
                tx.query_row(
                    "SELECT id FROM factors WHERE expr_hash=?",
                    [&seed.checked.expr_hash],
                    |r| r.get(0),
                )?
            } else {
                seed.id
            };
            if tx
                .prepare_cached("SELECT 1 FROM study_factors WHERE study_id=? AND factor_id=?")?
                .exists([study.id, id])?
            {
                already += 1;
                continue;
            }
            flipped += usize::from(winner.flipped);
            tx.execute("INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at) VALUES(?1,?2,'accepted','seeded',?3,?3)",params![study.id,id,now()])?;
            let (cached,json): (Option<i64>,Option<String>) = tx.prepare_cached(
                "SELECT cached_eval_id,eval_report_json FROM study_seed_run_items WHERE run_id=? AND factor_id=?")?
                .query_row([run_id,seed.id],|r| Ok((r.get(0)?,r.get(1)?)))?;
            if let Some(eval_id) = cached {
                tx.execute("INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?,?,?,?)",params![study.id,id,seq,eval_id])?;
            } else {
                let r = serde_json::from_str(
                    &json.ok_or_else(|| invalid("missing checkpointed evaluation"))?,
                )?;
                eval::archive_eval(&tx, &study, seq, &record(&tx, study.id, id)?, &r)?;
            }
            Self::write_fingerprints(&tx, &[(id, &fp)])?;
            report.accepted_factor_ids.push(id);
        }
        report.accepted_count = report.accepted_factor_ids.len();
        report.elapsed_ms = started.elapsed().as_millis() as u64;
        if execution.should_stop(&tx)? {
            return Ok(Interrupted);
        }
        tx.execute(
            "UPDATE study_seed_runs SET status='completed',phase='completed',accepted_count=?1,
             flipped_count=?2,already_in_study_count=?3,report_json=?4,finished_at=?5,
             updated_at=?5,error_message=NULL,consecutive_failures=0 WHERE id=?6",
            params![
                report.accepted_count,
                flipped,
                already,
                serde_json::to_string(&report)?,
                now(),
                run_id
            ],
        )?;
        let saved = seed_run_by_id(&tx, run_id)?;
        tx.commit()?;
        Ok(Completed(saved))
    }
}
