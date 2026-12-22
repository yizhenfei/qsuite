use super::*;
mod seed_runs;
use CurationVerdict::*;
use qsuite_core::TradeDate;
use qsuite_factor::{CheckedFactor, measure_complexity};
use qsuite_factor_types::eval::{CompressedFingerprint, FactorFingerprint};
pub(super) use seed_runs::cancel_study_seeds;
use seed_runs::seed_run_by_id;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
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
            .ok_or_else(|| FactorStoreError::NotFound(format!("curation run #{id}")))?,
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

    pub fn start_curation_run_for_task_in(
        tx: &rusqlite::Transaction<'_>,
        curation_task_id: i64,
        mode: CurationRunMode,
    ) -> Result<CurationRunRecord> {
        require_idle(tx)?;
        tx.execute(
            "INSERT INTO factor_curation_runs(curation_task_id,mode,status,curation_version,
             stock_anchor_range,stock_fp_hash,scanned_from_id,scanned_to_id,scanned_count,
             kept_count,dup_count,low_quality_count,elapsed_ms,detail_json,started_at)
             VALUES (?,?,'running',?,'','',0,0,0,0,0,0,0,'{}',?)",
            params![curation_task_id, mode.to_string(), CURATION_VERSION, now()],
        )?;
        run_by_id(tx, tx.last_insert_rowid())
    }

    pub fn fail_curation_run_for_task_in(
        tx: &rusqlite::Transaction<'_>,
        curation_task_id: i64,
        err: &str,
    ) -> Result<usize> {
        Ok(tx.execute(
            "UPDATE factor_curation_runs SET status='failed', error_message=?1, finished_at=?2
             WHERE curation_task_id=?3 AND status='running'",
            params![err, now(), curation_task_id],
        )?)
    }

    pub fn reset_curation_for_full_rebuild(&self) -> Result<()> {
        self.write_tx(Self::reset_curation_in)
    }

    pub fn reset_curation_in(tx: &rusqlite::Transaction<'_>) -> Result<()> {
        require_idle(tx)?;
        reset_curations(tx)
    }

    pub fn fail_curation_run(&self, run_id: i64, err: &str) -> Result<()> {
        self.write_tx(|conn| Self::fail_curation_run_in(conn, run_id, err))
    }

    pub fn fail_curation_run_in(conn: &Connection, run_id: i64, err: &str) -> Result<()> {
        conn.execute(
            "UPDATE factor_curation_runs SET status='failed',error_message=?,finished_at=? WHERE id=? AND status='running'",
            params![err, now(), run_id],
        )?;
        Ok(())
    }
    pub fn recover_stale_curation_runs(&self) -> Result<usize> {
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

pub struct ResearchSession {
    pool: SqlitePool,
    blobs_dir: PathBuf,
    read_only: bool,
}

impl ResearchSession {
    fn ensure_writable(&self) -> Result<()> {
        if self.read_only {
            return Err(invalid("read-only research session"));
        }
        Ok(())
    }

    fn read<T>(&self, work: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        work(&self.pool.read())
    }

    fn write<T>(&self, work: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        self.ensure_writable()?;
        self.pool.write_tx(|tx| work(tx))
    }

    fn write_tx<T>(
        &mut self,
        work: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.ensure_writable()?;
        self.pool.write_tx(work)
    }
}
pub struct CurationBatch<'a> {
    pub records: &'a [FactorCurationRecord],
    pub demoted: &'a [FactorCurationRecord],
    pub redirects: &'a [(i64, i64)],
    pub pending: &'a BTreeMap<i64, CompressedFingerprint>,
}
impl FactorStore {
    pub fn timestamp() -> String {
        now()
    }
    pub fn research_session(&self, read_only: bool) -> Result<ResearchSession> {
        Ok(ResearchSession {
            pool: self.pool.clone(),
            blobs_dir: self.blobs_dir(),
            read_only,
        })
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
        let representatives = self.read(|db| {
            let mut metadata = Vec::new();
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
                    .map(fingerprint::FingerprintMetadata::read)
                    .transpose()?;
                metadata.push((c, parse_stored(row.get("source")?)?, fp));
            }
            Ok(metadata)
        })?;
        for (record, source, metadata) in representatives {
            check_stop(opts.stop.as_deref())?;
            let fp = metadata
                .map(|meta| meta.load(&self.blobs_dir)?.decode())
                .transpose()?
                .map(|(_, fp)| fp);
            visit(record, source, fp);
        }
        Ok(())
    }

    pub fn visit_representative_metadata(
        &self,
        opts: &CurateOptions,
        mut visit: impl FnMut(FactorCurationRecord, FactorSource, bool),
    ) -> Result<()> {
        self.read(|db| {
            let mut stmt = db.prepare(
                "SELECT c.*, 0 folded_dup_count, f.source,
                    CASE WHEN c.fp_config_hash IS NOT NULL AND EXISTS(
                        SELECT 1 FROM factor_fingerprints fp
                        WHERE fp.factor_id=c.factor_id AND fp.fp_config_hash=c.fp_config_hash
                    ) THEN 1 ELSE 0 END AS has_fp
                 FROM factor_curations c JOIN factors f ON f.id=c.factor_id
                 WHERE c.verdict='keep' AND c.curation_version>=? ORDER BY c.factor_id",
            )?;
            let mut rows = stmt.query([CURATION_VERSION])?;
            while let Some(row) = rows.next()? {
                check_stop(opts.stop.as_deref())?;
                visit(
                    read_record(row)?,
                    parse_stored(row.get("source")?)?,
                    row.get("has_fp")?,
                );
            }
            Ok(())
        })
    }

    pub fn curation_evidence_ids(
        &self,
        factor_ids: &[i64],
        end_date: &str,
        universe: &str,
    ) -> Result<HashSet<i64>> {
        if factor_ids.is_empty() {
            return Ok(HashSet::new());
        }
        self.read(|db| {
            let mut output = HashSet::new();
            for ids in factor_ids.chunks(900) {
                let params = vec!["?"; ids.len()].join(",");
                let mut stmt = db.prepare_cached(&format!(
                    "SELECT DISTINCT factor_id FROM factor_evals
                     WHERE end_date<=?1 AND universe=?2 AND trading_days>=120
                     AND abs(rank_ic_mean)>=0.010 AND factor_id IN ({params})"
                ))?;
                stmt.raw_bind_parameter(1, end_date)?;
                stmt.raw_bind_parameter(2, universe)?;
                for (index, id) in ids.iter().enumerate() {
                    stmt.raw_bind_parameter(index + 3, id)?;
                }
                let mut rows = stmt.raw_query();
                while let Some(row) = rows.next()? {
                    output.insert(row.get(0)?);
                }
            }
            Ok(output)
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
        self.ensure_writable()?;
        let mut prepared = Vec::with_capacity(batch.pending.len());
        for (&id, fp) in batch.pending {
            check_stop(opts.stop.as_deref())?;
            let sha = FactorStore::prepare_verified_zlib_blob_in(
                &self.blobs_dir,
                &fp.blob_bytes,
                &fp.blob_sha256,
            )?;
            prepared.push((id, fp, sha));
        }
        let refs: Vec<_> = prepared
            .iter()
            .map(|(id, fp, sha)| (*id, *fp, sha.as_str()))
            .collect();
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
            FactorStore::write_compressed_fingerprints_in(tx, &refs)?;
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
    pub expr_hash: String,
    pub id: i64,
    pub raw: String,
    pub source: String,
    pub checked: CheckedFactor,
}
fn require_sync_phase(study: &StudyRecord) -> Result<()> {
    if !study.can_sync_factors() {
        return Err(FactorStoreError::StudyBoundaryViolation(
            "factor sync phase is locked or inactive".into(),
        ));
    }
    Ok(())
}
fn sync_scope(study: &StudyRecord) -> &'static str {
    if study.universe == "all-etf" {
        "etf_only"
    } else {
        "stock_only"
    }
}
const SYNC_BASE_FILTER: &str = "FROM factors f LEFT JOIN factor_curations c ON c.factor_id=f.id
                LEFT JOIN study_factors sf ON sf.study_id=?1 AND sf.factor_id=f.id
                WHERE f.market=(SELECT market FROM studies WHERE id=?1)
                AND f.kind='expr' AND COALESCE(sf.status, '')!='rejected'  AND
                (c.factor_id IS NULL OR c.asset_scope IN ('universal', ?2))  AND
                COALESCE(c.manual_override, '')!='force_skip'  AND (c.factor_id IS
                NULL OR c.manual_override='force_keep' OR c.verdict='keep'  OR
                (c.verdict='empirical_deadwood' AND c.evidence_end_date>?3))  AND
                (sf.factor_id IS NULL OR NOT EXISTS(SELECT 1 FROM
                study_segment_evals e WHERE e.study_id=?1 AND e.factor_id=f.id AND
                e.segment_seq=?4)  OR (?5 IS NOT NULL AND NOT EXISTS(SELECT 1 FROM
                factor_fingerprints p WHERE p.factor_id=f.id AND
                p.fp_config_hash=?5)))";
const SYNC_FILTER: &str = "FROM factors f LEFT JOIN factor_curations c ON c.factor_id=f.id
                LEFT JOIN study_factors sf ON sf.study_id=?1 AND sf.factor_id=f.id
                WHERE f.market=(SELECT market FROM studies WHERE id=?1)
                AND f.kind='expr' AND COALESCE(sf.status, '')!='rejected'  AND
                (c.factor_id IS NULL OR c.asset_scope IN ('universal', ?2))  AND
                COALESCE(c.manual_override, '')!='force_skip'  AND (c.factor_id IS
                NULL OR c.manual_override='force_keep' OR c.verdict='keep'  OR
                (c.verdict='empirical_deadwood' AND c.evidence_end_date>?3))  AND
                (f.discovery_end_date IS NULL OR ?3 IS NULL OR f.discovery_end_date<=?3) AND
                (sf.factor_id IS NULL OR NOT EXISTS(SELECT 1 FROM
                study_segment_evals e WHERE e.study_id=?1 AND e.factor_id=f.id AND
                e.segment_seq=?4)  OR (?5 IS NOT NULL AND NOT EXISTS(SELECT 1 FROM
                factor_fingerprints p WHERE p.factor_id=f.id AND
                p.fp_config_hash=?5)))";
pub(super) fn pending_sync_count(db: &Connection, study: &StudyRecord) -> Result<usize> {
    if !study.can_sync_factors() {
        return Ok(0);
    }
    let filter = if study.ignore_discovery_watermark {
        SYNC_BASE_FILTER
    } else {
        SYNC_FILTER
    };
    Ok(db.query_row(
        &format!("SELECT count(*) {filter}"),
        params![
            study.id,
            sync_scope(study),
            study.current_segment().and_then(|s| s.end_date.as_deref()),
            study.current_segment_seq,
            None::<String>
        ],
        |r| r.get(0),
    )?)
}
pub(super) fn firewall_blocked_count(db: &Connection, study: &StudyRecord) -> Result<usize> {
    if !study.can_sync_factors() || study.ignore_discovery_watermark {
        return Ok(0);
    }
    let Some(end) = study.current_segment().and_then(|s| s.end_date.as_deref()) else {
        return Ok(0);
    };
    Ok(db.query_row(
        &format!("SELECT count(*) {SYNC_BASE_FILTER} AND f.discovery_end_date IS NOT NULL AND f.discovery_end_date > ?3"),
        params![
            study.id,
            sync_scope(study),
            end,
            study.current_segment_seq,
            None::<String>
        ],
        |r| r.get(0),
    )?)
}
pub struct SeedExecution<'a> {
    pub id: i64,
    pub resume_count: usize,
    pub stop: Option<&'a AtomicBool>,
}

pub struct SeedCheckpoint {
    pub expr_hash: String,
    pub factor_id: i64,
    pub cached_eval_id: Option<i64>,
    pub report: Option<qsuite_factor_types::eval::FactorEvalReport>,
    pub fingerprint: Option<qsuite_factor_types::eval::CompressedFingerprint>,
}
impl ResearchSession {
    pub fn sync_study(&self, id: i64) -> Result<StudyRecord> {
        let study = self.read(|db| load_study(db, Some(id)))?;
        require_sync_phase(&study)?;
        Ok(study)
    }
    pub fn seed_items(&self, id: i64) -> Result<HashSet<i64>> {
        self.read(|db| {
            Ok(db
                .prepare("SELECT factor_id FROM study_seed_run_items WHERE run_id=?")?
                .query_map([id], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
    }
    pub fn seed_candidates(
        &self,
        study: &StudyRecord,
        end: TradeDate,
        fp_config_hash: &str,
        execution: &SeedExecution<'_>,
    ) -> Result<Vec<SeedCandidate>> {
        let snapshot = self.read(|db| {
            Ok(db
                .query_row(
                    "SELECT candidate_ids_json, end_date FROM study_seed_inputs WHERE
                task_id=?",
                    [execution.id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()?)
        })?;
        if let Some((ids, stamp)) = snapshot {
            if stamp != end.to_string() {
                return Err(invalid("seed market window changed"));
            }
            return self.read(|db| {
                let mut stmt = db.prepare(
                    "SELECT f.id, f.expr_toml, f.source, f.expr_hash FROM json_each(?) i LEFT JOIN
                factors f ON f.id=i.value ORDER BY i.key",
                )?;
                let mut rows = stmt.query([ids])?;
                let mut seeds = Vec::new();
                while let Some(row) = rows.next()? {
                    check_stop(execution.stop)?;
                    let raw: String = row.get(1)?;
                    seeds.push(SeedCandidate {
                        expr_hash: row.get(3)?,
                        id: row.get(0)?,
                        checked: compile(&raw).map_err(FactorStoreError::Factor)?,
                        raw,
                        source: row.get(2)?,
                    });
                }
                Ok(seeds)
            });
        }
        let (seeds, blocked) = self.read(|db| {
            let scope = sync_scope(study);
            let end_s = end.to_string();
            let blocked: usize = if study.ignore_discovery_watermark {
                0
            } else {
                db.query_row(
                    &format!(
                        "SELECT count(*) {SYNC_BASE_FILTER} AND f.discovery_end_date IS NOT NULL AND f.discovery_end_date > ?3"
                    ),
                    params![
                        study.id,
                        scope,
                        &end_s,
                        study.current_segment_seq,
                        fp_config_hash
                    ],
                    |r| r.get(0),
                )?
            };
            let filter = if study.ignore_discovery_watermark {
                SYNC_BASE_FILTER
            } else {
                SYNC_FILTER
            };
            let mut stmt = db.prepare(&format!(
                "SELECT f.id, f.expr_toml, f.source, f.expr_hash {filter} ORDER BY f.id"
            ))?;
            let mut rows = stmt.query(params![
                study.id,
                scope,
                &end_s,
                study.current_segment_seq,
                fp_config_hash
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
                        expr_hash: r.get(3)?,
                        id: r.get(0)?,
                        raw,
                        source: r.get(2)?,
                        checked,
                    });
                }
            }
            Ok((seeds, blocked))
        })?;
        check_stop(execution.stop)?;
        let ids = serde_json::to_string(&seeds.iter().map(|s| s.id).collect::<Vec<_>>())?;
        self.write(|db| {
            if !execution.is_current(db)? {
                return Err(invalid("inactive seed run"));
            }
            db.execute(
                "UPDATE study_seed_runs SET firewall_blocked_count=?1 WHERE task_id=?2",
                params![blocked, execution.id],
            )?;
            db.execute(
                "INSERT INTO study_seed_inputs(task_id, candidate_ids_json,
                end_date) VALUES(?, ?, ?)",
                params![execution.id, ids, end.to_string()],
            )?;
            Ok(())
        })?;
        Ok(seeds)
    }

    pub fn seed_cache_snapshot(
        &self,
        ids: &[i64],
        eval_hash: &str,
        fp_hash: &str,
    ) -> Result<HashMap<i64, (Option<i64>, bool)>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        self.read(|db| {
            let ids_json = serde_json::to_string(ids)?;
            let mut cache: HashMap<i64, (Option<i64>, bool)> = HashMap::with_capacity(ids.len());
            let tx = db.unchecked_transaction()?;
            {
                let mut evals = tx.prepare(
                    "SELECT e.factor_id, e.id FROM json_each(?1) i JOIN factor_evals e
                     ON e.factor_id = i.value AND e.eval_config_hash = ?2",
                )?;
                let mut rows = evals.query(params![ids_json, eval_hash])?;
                while let Some(row) = rows.next()? {
                    cache.entry(row.get(0)?).or_default().0 = Some(row.get(1)?);
                }
                let mut fps = tx.prepare(
                    "SELECT p.factor_id FROM json_each(?1) i JOIN factor_fingerprints p
                     ON p.factor_id = i.value AND p.fp_config_hash = ?2",
                )?;
                let mut rows = fps.query(params![ids_json, fp_hash])?;
                while let Some(row) = rows.next()? {
                    cache.entry(row.get(0)?).or_default().1 = true;
                }
            }
            tx.commit()?;
            Ok(cache)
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
                "SELECT 1 FROM study_seed_runs r
                 INNER JOIN tasks t ON t.task_id = r.task_id
                 WHERE r.task_id=? AND t.status='running' AND r.resume_count=?",
            )?
            .exists(params![self.id, self.resume_count])?)
    }

    pub fn phase(&self, db: &ResearchSession, phase: StudySeedRunPhase) -> Result<bool> {
        db.write(|conn| {
            Ok(!self.stop.is_some_and(|s| s.load(Ordering::Acquire))
                && conn.execute(
                    "UPDATE tasks SET stage=?1, updated_at=?2
                     WHERE task_id=?3 AND status='running'
                       AND EXISTS(SELECT 1 FROM study_seed_runs r WHERE r.task_id=?3 AND r.resume_count=?4)",
                    params![phase.to_string(), now(), self.id, self.resume_count],
                )? == 1)
        })
    }

    fn verify(tx: &Connection, study: &StudyRecord) -> Result<()> {
        let current = load_study(tx, Some(study.id))?;
        require_sync_phase(&current)?;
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

        Ok(())
    }
    pub fn interrupted(&self, db: &ResearchSession) -> Result<bool> {
        db.read(|conn| self.should_stop(conn))
    }
    pub fn start_evaluating(&self, db: &ResearchSession, total: usize) -> Result<bool> {
        db.write(|conn| {
            Ok(conn.execute(
                "UPDATE tasks SET stage='evaluating', progress_total=?1, progress_unit='因子', updated_at=?2
                 WHERE task_id=?3 AND status='running'
                   AND EXISTS(SELECT 1 FROM study_seed_runs r WHERE r.task_id=?3 AND r.resume_count=?4)",
                params![total as i64, now(), self.id, self.resume_count],
            )? == 1)
        })
    }
    pub fn commit_chunk(
        &self,
        db: &mut ResearchSession,
        study: &StudyRecord,
        results: Vec<SeedCheckpoint>,
        report: &mut StudySeedReport,
    ) -> Result<bool> {
        db.ensure_writable()?;
        if self.interrupted(db)? {
            return Ok(false);
        }
        let mut prepared = Vec::with_capacity(results.len());
        for result in &results {
            check_stop(self.stop)?;
            let sha = result
                .fingerprint
                .as_ref()
                .map(|fp| {
                    FactorStore::prepare_verified_zlib_blob_in(
                        &db.blobs_dir,
                        &fp.blob_bytes,
                        &fp.blob_sha256,
                    )
                })
                .transpose()?;
            prepared.push(sha);
        }
        let mut next_report = report.clone();
        let committed = db.write_tx(|tx| {
            if self.should_stop(tx)? {
                return Ok(false);
            }
            Self::verify(tx, study)?;
            let stamp = now();
            let mut insert = tx.prepare_cached(
                "INSERT OR IGNORE INTO study_seed_run_items(
                    run_id, factor_id, eval_cache_hit, cached_eval_id, updated_at
                 ) VALUES(?, ?, ?, ?, ?)",
            )?;
            let mut pending_fps = Vec::new();
            for (result, sha) in results.iter().zip(&prepared) {
                check_stop(self.stop)?;
                let id = result.factor_id;
                let cached_eval_id = result.cached_eval_id;
                let status: Option<String> = tx
                    .prepare_cached(
                        "SELECT status FROM study_factors WHERE study_id=? AND factor_id=?",
                    )?
                    .query_row([study.id, id], |r| r.get(0))
                    .optional()?;
                if status.as_deref() == Some("rejected") {
                    continue;
                }
                let inserted = insert.execute(params![
                    self.id,
                    id,
                    cached_eval_id.is_some(),
                    cached_eval_id,
                    stamp
                ])?;
                if inserted == 0 {
                    // Duplicate or replayed (run_id, factor_id) batch must never double-count.
                    continue;
                }
                match status.as_deref() {
                    Some("accepted" | "evaluated") => {
                        next_report.already_in_study_count += 1;
                    }
                    None | Some("draft") => {
                        tx.execute(
                            "INSERT INTO study_factors(study_id, factor_id, status, origin,
                                added_at, updated_at) VALUES(?1, ?2, 'evaluated', 'seeded', ?3, ?3)
                             ON CONFLICT(study_id, factor_id) DO UPDATE SET status='evaluated',
                                updated_at=?3",
                            params![study.id, id, stamp],
                        )?;
                        next_report.synced_factor_ids.push(id);
                        next_report.synced_count += 1;
                    }
                    _ => return Err(invalid("unknown study factor status")),
                }
                let seq = study.current_segment_seq;
                if let Some(eid) = cached_eval_id {
                    tx.execute(
                        "INSERT OR REPLACE INTO study_segment_evals(study_id, factor_id,
                            segment_seq, eval_id) VALUES(?, ?, ?, ?)",
                        params![study.id, id, seq, eid],
                    )?;
                    next_report.eval_cache_hits += 1;
                } else {
                    eval::archive_seed_eval(
                        tx,
                        study,
                        seq,
                        id,
                        &result.expr_hash,
                        result
                            .report
                            .as_ref()
                            .ok_or_else(|| invalid("missing sync evaluation"))?,
                    )?;
                }
                if let Some((fp, sha)) = result.fingerprint.as_ref().zip(sha.as_deref()) {
                    pending_fps.push((id, fp, sha));
                }
                next_report.evaluated_count += 1;
            }
            if !pending_fps.is_empty() {
                FactorStore::write_compressed_fingerprints_in(tx, &pending_fps)?;
            }
            check_stop(self.stop)?;
            let stamp = now();
            let updated = tx.execute(
                "UPDATE study_seed_runs SET
                 eval_cache_hits=?1, synced_count=?2,
                 already_in_study_count=?3, report_json=?4
                 WHERE task_id=?5 AND resume_count=?6
                   AND EXISTS(SELECT 1 FROM tasks t WHERE t.task_id=?5 AND t.status='running')",
                params![
                    next_report.eval_cache_hits,
                    next_report.synced_count,
                    next_report.already_in_study_count,
                    serde_json::to_string(&next_report)?,
                    self.id,
                    self.resume_count
                ],
            )?;
            if updated == 1 {
                tx.execute(
                    "UPDATE tasks SET progress_done=?1, progress_unit='因子', updated_at=?2
                     WHERE task_id=?3 AND status='running'",
                    params![next_report.evaluated_count as i64, &stamp, self.id],
                )?;
            }
            Ok(updated == 1)
        })?;
        if committed {
            *report = next_report;
        }
        Ok(committed)
    }
    pub fn complete(
        &self,
        db: &mut ResearchSession,
        study: &StudyRecord,
        mut report: StudySeedReport,
        started: Instant,
    ) -> Result<StudySeedExecutionOutcome> {
        use StudySeedExecutionOutcome::*;
        use qsuite_storage::tasks::{TaskStatus, TaskStore};
        db.write_tx(|tx| {
            if self.should_stop(tx)? {
                return Ok(Interrupted);
            }
            Self::verify(tx, study)?;
            report.elapsed_ms = started.elapsed().as_millis() as u64;
            let stamp = now();
            let task = TaskStore::get_task_in(tx, self.id)?
                .ok_or_else(|| FactorStoreError::NotFound(format!("study seed run {}", self.id)))?;
            tx.execute(
                "UPDATE study_seed_runs SET
                 report_json=?1, consecutive_failures=0 WHERE task_id=?2",
                params![serde_json::to_string(&report)?, self.id],
            )?;
            TaskStore::transition_task_state_in(
                tx,
                self.id,
                task.state_version,
                TaskStatus::Completed,
                &stamp,
            )?;
            tx.execute(
                "UPDATE tasks SET stage='completed', error_message=NULL, updated_at=?1 WHERE task_id=?2",
                params![stamp, self.id],
            )?;
            Ok(Completed(seed_run_by_id(tx, self.id)?))
        })
    }
}
