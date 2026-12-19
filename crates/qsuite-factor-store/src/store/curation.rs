use super::*;
mod seed_runs;
use CurationVerdict::*;
use qsuite_core::TradeDate;
use qsuite_factor::{CheckedFactor, measure_complexity};
use qsuite_factor_types::eval::FactorFingerprint;
pub(super) use seed_runs::cancel_study_seeds;
use seed_runs::seed_run_by_id;
use std::{
    collections::{BTreeMap, HashMap},
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};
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
        let reader = self.initialized_reader()?;
        run_by_id(&reader, id)
    }
    pub fn list_curation_runs(&self, limit: usize) -> Result<Vec<CurationRunRecord>> {
        let db = self.initialized_reader()?;
        let mut stmt = db.prepare("SELECT * FROM factor_curation_runs ORDER BY id DESC LIMIT ?")?;
        let mut rows = stmt.query([limit])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(read_run(row)?)
        }
        Ok(out)
    }
    pub fn get_factor_curation(&self, target: &str) -> Result<Option<FactorCurationRecord>> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        lookup(&tx, expression_id(&tx, target)?)
    }
    pub fn get_factor_curation_detail(&self, target: &str) -> Result<FactorCurationDetail> {
        let mut db = self.initialized_reader()?;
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
        self.write_tx(|tx| {
            require_idle(tx)?;
            let id = expression_id(tx, target)?;
            let Some(previous) = lookup(tx, id)? else {
                let (hash, raw): (String, String) = tx.query_row(
                    "SELECT expr_hash, expr_toml FROM factors WHERE id=?",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let (mut record, _) = static_record(id, hash, &raw, value)?;
                record.curation_version = 0;
                record.verdict = Keep;
                record.canonical_factor_id = Some(id);
                save(tx, &record)?;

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
            lookup(tx, id)?.ok_or_else(|| FactorStoreError::NotFound(id.to_string()))
        })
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
    pub fn start_owned_curation(
        &self,
        mode: CurationRunMode,
        seed: Option<&SeedExecution<'_>>,
    ) -> Result<CurationRunRecord> {
        self.write_tx(|tx| {
            if let Some(seed) = seed
                && seed.should_stop(tx)?
            {
                return Err(invalid("inactive study seed run"));
            }
            require_idle(tx)?;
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
            run_by_id(tx, tx.last_insert_rowid())
        })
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
        self.write_tx(Self::reset_curation_in)
    }

    pub fn reset_curation_in(tx: &rusqlite::Transaction<'_>) -> Result<()> {
        require_idle(tx)?;
        reset_curations(tx)
    }

    pub fn fail_curation_run(&self, run_id: i64, err: &str) -> Result<()> {
        self.write_tx(|conn| {
            conn.execute("UPDATE factor_curation_runs SET status='failed',error_message=?,finished_at=? WHERE id=? AND status='running'",params![err,now(),run_id])?;
            Ok(())
        })
    }
    pub fn recover_stale_curation_runs(&self) -> Result<usize> {
        if matches!(&self.backend, Backend::Lazy {path,..} if !path.exists()) {
            return Ok(0);
        }
        self.write_tx(|conn| {
            Ok(conn.execute("UPDATE factor_curation_runs SET status='failed',error_message='interrupted by restart',finished_at=? WHERE status='running'",[now()])?)
        })
    }
}

pub fn compile(raw: &str) -> std::result::Result<CheckedFactor, qsuite_factor::FactorError> {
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

pub fn check_stop(stop: Option<&AtomicBool>) -> Result<()> {
    if stop.is_some_and(|flag| flag.load(Ordering::Acquire)) {
        return Err(FactorStoreError::Interrupted("paused".into()));
    }
    Ok(())
}

fn require_running(db: &Connection, id: i64) -> Result<()> {
    if run_by_id(db, id)?.status != CurationRunStatus::Running {
        return Err(invalid("inactive curation run"));
    }
    Ok(())
}

pub struct ResearchSession(SessionBackend);

enum SessionBackend {
    Local(Connection),
    Shared { pool: SqlitePool, read_only: bool },
}

impl ResearchSession {
    fn read<T>(&self, work: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        match &self.0 {
            SessionBackend::Local(conn) => work(conn),
            SessionBackend::Shared { pool, .. } => work(&pool.read()),
        }
    }

    fn write<T>(&self, work: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        match &self.0 {
            SessionBackend::Local(conn) => work(conn),
            SessionBackend::Shared {
                read_only: true, ..
            } => Err(invalid("read-only research session")),
            SessionBackend::Shared { pool, .. } => pool.write_tx(|tx| work(tx)),
        }
    }

    fn write_tx<T>(
        &mut self,
        work: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        match &mut self.0 {
            SessionBackend::Local(conn) => {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let out = work(&tx)?;
                tx.commit()?;
                Ok(out)
            }
            SessionBackend::Shared {
                read_only: true, ..
            } => Err(invalid("read-only research session")),
            SessionBackend::Shared { pool, .. } => pool.write_tx(work),
        }
    }
}
pub struct CurationBatch<'a> {
    pub records: &'a [FactorCurationRecord],
    pub demoted: &'a [FactorCurationRecord],
    pub redirects: &'a [(i64, i64)],
    pub pending: &'a BTreeMap<i64, FactorFingerprint>,
}
impl FactorStore {
    pub fn timestamp() -> String {
        now()
    }
    pub fn research_session(&self, read_only: bool) -> Result<ResearchSession> {
        let backend = match &self.backend {
            Backend::Shared(pool) => SessionBackend::Shared {
                pool: pool.clone(),
                read_only,
            },
            Backend::Lazy { path, config } => SessionBackend::Local(if read_only {
                Self::open_reader(path, config, false)?
                    .ok_or_else(|| invalid("missing factor database"))?
            } else {
                Self::open_rw(path, config)?
            }),
        };
        Ok(ResearchSession(backend))
    }
    pub fn prepare_curation_run(
        &self,
        opts: &CurateOptions,
        seed: Option<&SeedExecution<'_>>,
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

        Ok(run)
    }
}
impl ResearchSession {
    pub fn reset_curation(&mut self, id: i64) -> Result<()> {
        self.write_tx(|tx| {
            require_running(tx, id)?;
            reset_curations(tx)?;

            Ok(())
        })
    }
    pub fn visit_targets(
        &self,
        full: bool,
        opts: &CurateOptions,
        mut visit: impl FnMut(FactorCurationRecord, Option<(String, FactorSource)>),
    ) -> Result<()> {
        self.read(|db| {
            let mut stmt=db.prepare("SELECT f.id,f.expr_hash,f.expr_toml,f.source,c.manual_override FROM factors f LEFT JOIN factor_curations c ON f.id=c.factor_id WHERE f.kind='expr' AND (?1 OR c.factor_id IS NULL OR c.curation_version<?2) ORDER BY f.id")?;
            let mut rows = stmt.query(params![full, CURATION_VERSION])?;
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

                let target = match checked {
                    Some(_) => Some((raw, parse_stored(row.get(3)?)?)),
                    None => None,
                };
                visit(c, target);
            }
            Ok(())
        })
    }
    pub fn visit_representatives(
        &self,
        opts: &CurateOptions,
        mut visit: impl FnMut(FactorCurationRecord, FactorSource, Option<FactorFingerprint>),
    ) -> Result<()> {
        self.read(|db| {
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

                visit(c, parse_stored(row.get("source")?)?, fp);
            }
            Ok(())
        })
    }

    pub fn has_curation_evidence(&self, c: &FactorCurationRecord, universe: &str) -> Result<bool> {
        self.read(|db| {
            let mut shortcut = db.prepare_cached("SELECT 1 FROM factor_evals WHERE factor_id=? AND end_date<=? AND universe=? AND trading_days>=120 AND abs(rank_ic_mean)>=0.010")?;

            Ok(shortcut.exists(params![c.factor_id, c.evidence_end_date, universe])?)
        })
    }
    pub fn commit_curation_batch(
        &mut self,
        run: &mut CurationRunRecord,
        batch: CurationBatch<'_>,
        opts: &CurateOptions,
        seed: Option<&SeedExecution<'_>>,
        start: Instant,
    ) -> Result<()> {
        self.write_tx(|tx| {
            check_stop(opts.stop.as_deref())?;
            if let Some(seed) = seed
                && seed.should_stop(tx)?
            {
                return Err(invalid("study seed interrupted"));
            }
            require_running(tx, run.id)?;
            for c in batch.records.iter().chain(batch.demoted) {
                tx.prepare_cached("DELETE FROM factor_fingerprints WHERE factor_id=?1 AND fp_config_hash=(SELECT fp_config_hash FROM factor_curations WHERE factor_id=?1)")?.execute([c.factor_id])?;
                save(tx, c)?;
            }
            for &(old, new) in batch.redirects {
                tx.execute(
                    "UPDATE factor_curations SET canonical_factor_id=?1 WHERE canonical_factor_id=?2",
                    [new, old],
                )?;
            }
            FactorStore::write_fingerprints(
                tx,
                &batch
                    .pending
                    .iter()
                    .map(|(&id, fp)| (id, fp))
                    .collect::<Vec<_>>(),
            )?;
            run.elapsed_ms = start.elapsed().as_millis() as u64;
            tx.execute("UPDATE factor_curation_runs SET stock_anchor_range=?, etf_anchor_range=?, stock_fp_hash=?, etf_fp_hash=?,
                    scanned_from_id=?, scanned_to_id=?, scanned_count=?, kept_count=?, dup_count=?, low_quality_count=?, elapsed_ms=?, detail_json=? WHERE id=?",
                    params![run.stock_anchor_range, run.etf_anchor_range, run.stock_fp_hash, run.etf_fp_hash,
                        run.scanned_from_id, run.scanned_to_id, run.scanned_count, run.kept_count, run.dup_count,
                        run.low_quality_count, run.elapsed_ms, serde_json::to_string(&run.detail)?, run.id])?;


            Ok(())
        })
    }
    pub fn complete_curation(&mut self, run: &CurationRunRecord) -> Result<()> {
        self.write_tx(|tx| {
            require_running(tx, run.id)?;
            tx.execute("UPDATE factor_curation_runs SET status='completed', stock_anchor_range=?, etf_anchor_range=?,
                    stock_fp_hash=?, etf_fp_hash=?, elapsed_ms=?, finished_at=? WHERE id=?",
                    params![run.stock_anchor_range, run.etf_anchor_range, run.stock_fp_hash, run.etf_fp_hash, run.elapsed_ms, run.finished_at, run.id])?;


            Ok(())
        })
    }
}
pub struct SeedCandidate {
    pub id: i64,
    pub raw: String,
    pub source: String,
    pub checked: CheckedFactor,
}
impl SeedCandidate {
    pub fn flip(&mut self) -> Result<()> {
        self.raw = negate(&self.raw)?;
        self.checked = compile(&self.raw).map_err(FactorStoreError::Factor)?;
        Ok(())
    }
}
fn negate(raw: &str) -> Result<String> {
    let mut table: toml::Table = toml::from_str(raw).map_err(invalid)?;
    let output = table
        .get_mut("steps")
        .and_then(|steps| steps.get_mut("output"))
        .ok_or_else(|| invalid("missing output"))?;
    *output = toml::Value::String(format!(
        "-({})",
        output.as_str().ok_or_else(|| invalid("invalid output"))?
    ));
    toml::to_string(&table).map_err(invalid)
}
pub struct SeedExecution<'a> {
    pub id: i64,
    pub resume_count: usize,
    pub opts: &'a StudySeedOptions,
    pub stop: Option<&'a AtomicBool>,
}

pub struct SeedRunItem {
    pub signal_passed: bool,
    pub cache_hit: bool,
    pub flipped: bool,
    pub score: Option<(f64, f64)>,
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

pub struct SeedCheckpoint {
    pub factor_id: i64,
    pub item: SeedRunItem,
    pub cached_eval_id: Option<i64>,
    pub eval_report_json: Option<String>,
}
pub struct CachedSeedEval {
    pub id: i64,
    pub mean: Option<f64>,
    pub fitness: Option<f64>,
    pub ir: Option<f64>,
    pub two_sided_turnover: Option<f64>,

    pub detail: Option<StoredEvalDetail>,
}
pub struct SelectedSeed {
    pub seed: SeedCandidate,
    pub flipped: bool,
    pub fingerprint: FactorFingerprint,
}
impl ResearchSession {
    pub fn mining_study(&self, id: i64) -> Result<StudyRecord> {
        let study = self.read(|db| load_study(db, Some(id)))?;
        require_phase(&study, PhaseKind::FactorMining)?;
        Ok(study)
    }
    pub fn seed_items(&self, id: i64) -> Result<HashMap<i64, SeedRunItem>> {
        self.read(|db| load_seed_items(db, id))
    }
    pub fn seed_candidates(
        &self,
        study: &StudyRecord,
        end: TradeDate,
        execution: &SeedExecution<'_>,
    ) -> Result<Vec<SeedCandidate>> {
        let snapshot = self.read(|db| {
            Ok(db
                .query_row(
                    "SELECT candidate_ids_json,end_date FROM study_seed_inputs WHERE task_id=?",
                    [execution.id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()?)
        })?;
        if let Some((ids, stamp)) = snapshot {
            if stamp != end.to_string() {
                return Err(invalid("seed market window changed"));
            }
            return self.read(|db|{
                let mut stmt=db.prepare("SELECT f.id,f.expr_toml,f.source FROM json_each(?) i LEFT JOIN factors f ON f.id=i.value ORDER BY i.key")?;
                let mut rows=stmt.query([ids])?;
                let mut seeds=Vec::new();
                while let Some(row)=rows.next()? {
                    check_stop(execution.stop)?;
                    let raw:String=row.get(1)?;
                    seeds.push(SeedCandidate{id:row.get(0)?,checked:compile(&raw).map_err(FactorStoreError::Factor)?,raw,source:row.get(2)?});
                }
                Ok(seeds)
            });
        }
        let seeds=self.read(|db| {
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
                if execution.stop.is_some_and(|s| s.load(Ordering::Acquire)) {
                    break;
                }
                let raw: String = r.get(1)?;
                if let Ok(checked) = compile(&raw)
                    && ["universal", scope].contains(&checked.asset_scope.as_str())
                {
                    seeds.push(SeedCandidate {
                        id: r.get(0)?,
                        raw,
                        source: r.get(2)?,
                        checked,
                    });
                }
            }
            Ok(seeds)
        })?;
        check_stop(execution.stop)?;
        let ids = serde_json::to_string(&seeds.iter().map(|s| s.id).collect::<Vec<_>>())?;
        self.write(|db| {
            if !execution.is_current(db)? {
                return Err(invalid("inactive seed run"));
            }
            db.execute(
                "INSERT INTO study_seed_inputs(task_id,candidate_ids_json,end_date) VALUES(?,?,?)",
                params![execution.id, ids, end.to_string()],
            )?;
            Ok(())
        })?;
        Ok(seeds)
    }

    pub fn cached_seed_eval(
        &self,
        id: i64,
        hash: &str,
        with_detail: bool,
    ) -> Result<Option<CachedSeedEval>> {
        self.read(|db| {
            let mut cache = db.prepare_cached(
                "SELECT id,rank_ic_mean,fitness,ir,two_sided_turnover,detail_json
                 FROM factor_evals WHERE factor_id=? AND eval_config_hash=?",
            )?;

            Ok(cache
                .query_row(params![id, hash], |r| {
                    Ok(CachedSeedEval {
                        id: r.get(0)?,
                        mean: r.get(1)?,
                        fitness: r.get(2)?,
                        ir: r.get(3)?,
                        two_sided_turnover: r.get(4)?,

                        detail: if with_detail {
                            serde_json::from_str(&r.get::<_, String>(5)?).ok()
                        } else {
                            None
                        },
                    })
                })
                .optional()?)
        })
    }
}
impl SeedExecution<'_> {
    fn should_stop(&self, db: &Connection) -> Result<bool> {
        Ok(self.stop.is_some_and(|s| s.load(Ordering::Acquire)) || !self.is_current(db)?)
    }

    fn is_current(&self, db: &Connection) -> Result<bool> {
        Ok(db
            .prepare_cached(
                "SELECT 1 FROM study_seed_runs WHERE task_id=? AND status='running' AND resume_count=?",
            )?
            .exists(params![self.id, self.resume_count])?)
    }

    pub fn phase(&self, db: &ResearchSession, phase: StudySeedRunPhase) -> Result<bool> {
        db.write(|conn| {
            Ok(!self.stop.is_some_and(|s| s.load(Ordering::Acquire))
                && conn.execute(
                    "UPDATE study_seed_runs SET phase=?,updated_at=?
            WHERE task_id=? AND status='running' AND resume_count=?",
                    params![phase.to_string(), now(), self.id, self.resume_count],
                )? == 1)
        })
    }

    fn progress(&self, db: &Connection, report: &StudySeedReport, count: usize) -> Result<bool> {
        Ok(db.execute(
            "UPDATE study_seed_runs SET phase='evaluating',candidates_total=?,evaluated_count=?,
             eval_cache_hits=?,signal_passed_count=?,quality_passed_count=?,deduped_count=0,
             corr_rejected_count=0,updated_at=? WHERE task_id=? AND status='running' AND resume_count=?",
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

    pub fn interrupted(&self, db: &ResearchSession) -> Result<bool> {
        db.read(|conn| self.should_stop(conn))
    }
    pub fn start_evaluating(
        &self,
        db: &ResearchSession,
        report: &StudySeedReport,
        count: usize,
    ) -> Result<bool> {
        db.write(|conn| self.progress(conn, report, count))
    }
    pub fn commit_chunk(
        &self,
        db: &mut ResearchSession,
        results: impl Iterator<Item = Result<SeedCheckpoint>>,
        report: &mut StudySeedReport,
        count: &mut usize,
    ) -> Result<bool> {
        db.write_tx(|tx| {
            if !self.is_current(tx)? {
                return Ok(false);
            }
            let mut insert = tx.prepare_cached("INSERT INTO study_seed_run_items(run_id,factor_id,signal_passed,
                    quality_passed,flipped,eval_cache_hit,score_fitness,score_ir,cached_eval_id,eval_report_json,updated_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?)")?;
            let stamp = now();
            for result in results {
                let SeedCheckpoint {
                    factor_id,
                    item,
                    cached_eval_id,
                    eval_report_json,
                } = result?;
                insert.execute(params![
                    self.id,
                    factor_id,
                    item.signal_passed,
                    item.score.is_some(),
                    item.flipped,
                    item.cache_hit,
                    item.score.map(|s| s.0),
                    item.score.map(|s| s.1),
                    cached_eval_id,
                    eval_report_json,
                    stamp
                ])?;
                *count += 1;
                report.eval_cache_hits += usize::from(item.cache_hit);
                report.signal_passed += usize::from(item.signal_passed);
                report.quality_passed += usize::from(item.score.is_some());
            }
            drop(insert);
            self.progress(tx, report, *count)
        })
    }
    pub fn record_dedup_progress(
        &self,
        db: &ResearchSession,
        done: usize,
        report: &StudySeedReport,
    ) -> Result<bool> {
        db.write(|conn| {
            let changed = conn.execute(
                "UPDATE study_seed_runs SET deduped_count=?,corr_rejected_count=?,updated_at=?
                WHERE task_id=? AND status='running' AND resume_count=?",
                params![
                    done,
                    report.corr_rejected,
                    now(),
                    self.id,
                    self.resume_count
                ],
            )?;

            Ok(changed == 1)
        })
    }
    pub fn complete(
        &self,
        db: &mut ResearchSession,
        study: &StudyRecord,
        selected: impl Iterator<Item = SelectedSeed>,
        mut report: StudySeedReport,
        started: Instant,
    ) -> Result<StudySeedExecutionOutcome> {
        use StudySeedExecutionOutcome::*;
        let run_id = self.id;
        let seq = report.segment_seq;
        db.write_tx(|tx| {
            if self.should_stop(tx)? {
                return Ok(Interrupted);
            }
            let current = load_study(tx, Some(study.id))?;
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
            for SelectedSeed {
                seed,
                flipped: was_flipped,
                fingerprint: fp,
            } in selected
            {
                let id = if was_flipped {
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
                flipped += usize::from(was_flipped);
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
                    eval::archive_eval(tx, study, seq, &record(tx, study.id, id)?, &r)?;
                }
                FactorStore::write_fingerprints(tx, &[(id, &fp)])?;
                report.accepted_factor_ids.push(id);
            }
            report.accepted_count = report.accepted_factor_ids.len();
            report.elapsed_ms = started.elapsed().as_millis() as u64;
            if self.should_stop(tx)? {
                return Ok(Interrupted);
            }
            tx.execute(
                "UPDATE study_seed_runs SET status='completed',phase='completed',accepted_count=?1,
                 flipped_count=?2,already_in_study_count=?3,report_json=?4,finished_at=?5,
                 updated_at=?5,error_message=NULL,consecutive_failures=0 WHERE task_id=?6",
                params![
                    report.accepted_count,
                    flipped,
                    already,
                    serde_json::to_string(&report)?,
                    now(),
                    run_id
                ],
            )?;
            let saved = seed_run_by_id(tx, run_id)?;
            if !report.accepted_factor_ids.is_empty() {
                let summary = format!(
                    "秩相关≤{:.2}，Fitness≥{:.2}，|RankIC|≥{:.3}",
                    saved.options.max_abs_rank_corr,
                    saved.options.min_fitness,
                    saved.options.min_rank_ic_mean,
                );
                factor_sets::create_seed_import_set(
                    tx,
                    study.id,
                    run_id,
                    &summary,
                    &report.accepted_factor_ids,
                )?;
            }

            Ok(Completed(saved))
        })
    }
}
