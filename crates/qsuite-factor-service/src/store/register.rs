use super::*;
use FactorServiceError::{DuplicateFactor, InvalidInput, NotFound};
use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor::{CheckedFactor, ExprEquivalence};
use std::collections::{BTreeMap, BTreeSet};

const ID_BATCH_SIZE: usize = 500;
const MAX_CANDIDATE_PAGE_LIMIT: usize = 500;

/// Sole raw-column insert payload allowed to write into `factors`.
pub(crate) struct RawFactorInsert<'a> {
    pub market: &'a str,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub kind: FactorKind,
    pub source: FactorSource,
    pub source_model: Option<&'a str>,
    pub expr_toml: Option<&'a str>,
    pub expr_hash: &'a str,
    pub canonical_hash: Option<&'a str>,
    pub oriented_canonical_hash: Option<&'a str>,
    pub field_groups_json: Option<&'a str>,
    pub discovery_end_date: Option<&'a str>,
}

/// Sole production `INSERT INTO factors` statement in the entire workspace.
pub(crate) fn insert_factor_row_in(tx: &Transaction<'_>, row: RawFactorInsert<'_>) -> Result<i64> {
    let stamp = now();
    tx.execute(
        "INSERT INTO factors (
             market, name, description, kind, source, source_model,
             expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
             field_groups_json, discovery_end_date, created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?13)",
        params![
            row.market,
            row.name,
            row.description,
            row.kind.to_string(),
            row.source.to_string(),
            row.source_model,
            row.expr_toml,
            row.expr_hash,
            row.canonical_hash,
            row.oriented_canonical_hash,
            row.field_groups_json,
            row.discovery_end_date,
            stamp,
        ],
    )?;
    Ok(tx.last_insert_rowid())
}

fn upsert_expr_analysis_in(tx: &Transaction<'_>, checked: &CheckedFactor) -> Result<()> {
    tx.execute(
        "INSERT INTO factor_expr_analysis(expr_hash, analysis_version, warmup_days)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(expr_hash, analysis_version)
         DO UPDATE SET warmup_days = excluded.warmup_days",
        params![
            checked.expr_hash,
            EXPR_ANALYSIS_VERSION,
            checked.warmup_days as i64
        ],
    )?;
    Ok(())
}

fn backfill_promoted_candidate_in(
    tx: &Transaction<'_>,
    market: &str,
    oriented_canonical_hash: &str,
    factor_id: i64,
) -> Result<()> {
    tx.execute(
        "UPDATE expr_candidates
            SET promoted_factor_id = ?3
          WHERE market = ?1
            AND oriented_canonical_hash = ?2
            AND promoted_factor_id IS NULL",
        params![market, oriented_canonical_hash, factor_id],
    )?;
    Ok(())
}

/// Directed-only index lookup: `Exact` (`expr_hash`) then `OrientedAlgebraic`
/// (`oriented_canonical_hash`). Never folds `SignFlipped` (`F` vs `-F`).
pub(crate) fn check_expr_presence_in(
    db: &Connection,
    market: MarketDomain,
    checked: &CheckedFactor,
) -> Result<Option<ExprMatch>> {
    if checked.market != market {
        return Err(InvalidInput(format!(
            "checked factor market ({}) does not match requested market ({})",
            checked.market.as_str(),
            market.as_str()
        )));
    }
    let market_str = market.as_str();
    if let Some(factor_id) = db
        .query_row(
            "SELECT id FROM factors WHERE market = ?1 AND kind = 'expr' AND expr_hash = ?2",
            params![market_str, checked.expr_hash],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
    {
        return Ok(Some(ExprMatch {
            factor_id,
            equivalence: ExprEquivalence::Exact,
        }));
    }
    if let Some(factor_id) = db
        .query_row(
            "SELECT id FROM factors
              WHERE market = ?1 AND kind = 'expr' AND oriented_canonical_hash = ?2
              ORDER BY (source = 'manual') DESC, id ASC
              LIMIT 1",
            params![market_str, checked.oriented_canonical_hash],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
    {
        return Ok(Some(ExprMatch {
            factor_id,
            equivalence: ExprEquivalence::OrientedAlgebraic,
        }));
    }
    Ok(None)
}

/// Computes `max(parent.discovery_end_date)` over deduplicated same-market parents.
fn validate_parents_in(
    tx: &Transaction<'_>,
    market: &str,
    parents: &[i64],
) -> Result<(BTreeSet<i64>, Option<TradeDate>)> {
    let unique: BTreeSet<i64> = parents.iter().copied().collect();
    if unique.is_empty() {
        return Ok((unique, None));
    }
    let mut max_watermark: Option<TradeDate> = None;
    for &parent_id in &unique {
        let row: Option<(String, Option<String>)> = tx
            .query_row(
                "SELECT market, discovery_end_date FROM factors WHERE id = ?1",
                [parent_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((parent_market, parent_end)) = row else {
            return Err(NotFound(format!("parent factor #{parent_id}")));
        };
        if parent_market != market {
            return Err(InvalidInput(format!(
                "parent factor #{parent_id} belongs to market '{parent_market}', expected '{market}'"
            )));
        }
        if let Some(raw_end) = parent_end {
            let parsed = raw_end.parse::<TradeDate>().map_err(|_| {
                FactorServiceError::Storage(format!(
                    "invalid discovery_end_date '{raw_end}' on factor #{parent_id}"
                ))
            })?;
            max_watermark = Some(max_watermark.map_or(parsed, |cur| cur.max(parsed)));
        }
    }
    Ok((unique, max_watermark))
}

pub(crate) fn tighten_non_null_watermark_in(
    tx: &Transaction<'_>,
    factor_id: i64,
    arena_end: TradeDate,
) -> Result<()> {
    let end_str = arena_end.to_string();
    tx.execute(
        "UPDATE factors
            SET discovery_end_date = ?2
          WHERE id = ?1
            AND discovery_end_date IS NOT NULL
            AND ?2 < discovery_end_date",
        params![factor_id, end_str],
    )?;
    Ok(())
}

/// Sole public global factor write entry point (`expr` or standalone `gru`).
/// Enforces market alignment, directed-only deduplication, parent lineage firewall,
/// and Scheme B watermark tightening on `Mined` reuse.
pub(crate) fn create_factor_in(
    tx: &Transaction<'_>,
    cmd: CreateFactorCmd<'_>,
) -> Result<CreateFactorOutcome> {
    let market_str = cmd.market.as_str();

    // Validate origin + definition compatibility before checking duplicates.
    let (source, source_model, arena_end, manual_watermark) = match (&cmd.definition, &cmd.origin) {
        (FactorDefinition::Expr { checked, .. }, FactorCreateOrigin::Manual { watermark }) => {
            if checked.market != cmd.market {
                return Err(InvalidInput(format!(
                    "checked factor market ({}) does not match cmd market ({market_str})",
                    checked.market.as_str()
                )));
            }
            (FactorSource::Manual, None, None, *watermark)
        }
        (
            FactorDefinition::Expr { checked, .. },
            FactorCreateOrigin::Mined {
                source,
                source_model,
                arena_id,
            },
        ) => {
            if *source == MinedFactorSource::Gru {
                return Err(InvalidInput(
                    "expression factors cannot use mined source 'gru'".into(),
                ));
            }
            if checked.market != cmd.market {
                return Err(InvalidInput(format!(
                    "checked factor market ({}) does not match cmd market ({market_str})",
                    checked.market.as_str()
                )));
            }
            let arena = mining_arenas::load_mining_arena(tx, *arena_id)?;
            mining_arenas::require_active_arena(&arena)?;
            if arena.market != market_str {
                return Err(InvalidInput(format!(
                    "mining arena market ({}) does not match factor market ({market_str})",
                    arena.market
                )));
            }
            let end = arena.end_date.parse::<TradeDate>().map_err(|_| {
                FactorServiceError::Storage(format!(
                    "invalid mining arena end_date '{}' on arena #{}",
                    arena.end_date, arena.id
                ))
            })?;
            let mapped_source = match source {
                MinedFactorSource::Llm => FactorSource::Llm,
                MinedFactorSource::Gp => FactorSource::Gp,
                MinedFactorSource::Gru => unreachable!(),
            };
            (
                mapped_source,
                source_model.map(str::trim).filter(|s| !s.is_empty()),
                Some(end),
                None,
            )
        }
        (
            FactorDefinition::StandaloneGru { .. },
            FactorCreateOrigin::Mined {
                source: MinedFactorSource::Gru,
                source_model,
                arena_id,
            },
        ) => {
            let arena = mining_arenas::load_mining_arena(tx, *arena_id)?;
            mining_arenas::require_active_arena(&arena)?;
            if arena.market != market_str {
                return Err(InvalidInput(format!(
                    "mining arena market ({}) does not match factor market ({market_str})",
                    arena.market
                )));
            }
            let end = arena.end_date.parse::<TradeDate>().map_err(|_| {
                FactorServiceError::Storage(format!(
                    "invalid mining arena end_date '{}' on arena #{}",
                    arena.end_date, arena.id
                ))
            })?;
            (
                FactorSource::Gru,
                source_model.map(str::trim).filter(|s| !s.is_empty()),
                Some(end),
                None,
            )
        }
        (FactorDefinition::StandaloneGru { .. }, _) => {
            return Err(InvalidInput(
                "standalone GRU factors require Mined { source: Gru, arena_id } origin".into(),
            ));
        }
    };

    if let FactorDefinition::Expr { checked, .. } = &cmd.definition
        && let Err(error) = checked.spec.reject_builtin_shadowing(cmd.market)
    {
        // A local name in a stored program may predate a newly introduced field.
        // Only allow replay of that exact immutable source during mined reuse.
        let replay = arena_end.is_some()
            && matches!(
                cmd.on_duplicate,
                DuplicatePolicy::ReuseOriented | DuplicatePolicy::ReuseOrientedKeepWatermark
            )
            && tx.prepare_cached(
                "SELECT 1 FROM factors WHERE market=?1 AND kind='expr' AND expr_hash=?2 AND expr_toml=?3",
            )?.exists(params![market_str, checked.expr_hash, checked.expr_toml])?;
        if !replay {
            return Err(FactorServiceError::Factor(error));
        }
    }

    // Validate parents & parent watermark bound.
    let (dedup_parents, w_parent) = match &cmd.definition {
        FactorDefinition::Expr { parents, .. } => validate_parents_in(tx, market_str, parents)?,
        FactorDefinition::StandaloneGru { .. } => (BTreeSet::new(), None),
    };
    if let (Some(end), Some(wp)) = (arena_end, w_parent)
        && wp > end
    {
        return Err(InvalidInput(format!(
            "parent discovery_end_date ({wp}) exceeds arena end_date ({end})"
        )));
    }

    // Directed-only duplicate detection.
    let existing = match &cmd.definition {
        FactorDefinition::Expr { checked, .. } => check_expr_presence_in(tx, cmd.market, checked)?,
        FactorDefinition::StandaloneGru { spec_hash, .. } => {
            let row: Option<(i64, String)> = tx
                .query_row(
                    "SELECT id, kind FROM factors WHERE market = ?1 AND expr_hash = ?2",
                    params![market_str, spec_hash],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            match row {
                Some((existing_id, kind)) if kind != "gru" => {
                    return Err(DuplicateFactor {
                        existing_id,
                        equivalence: ExprEquivalence::Exact,
                    });
                }
                Some((factor_id, _)) => Some(ExprMatch {
                    factor_id,
                    equivalence: ExprEquivalence::Exact,
                }),
                None => None,
            }
        }
    };

    if let Some(hit) = existing {
        if cmd.on_duplicate == DuplicatePolicy::RejectExisting {
            return Err(DuplicateFactor {
                existing_id: hit.factor_id,
                equivalence: hit.equivalence,
            });
        }
        if let FactorDefinition::Expr { checked, .. } = &cmd.definition {
            upsert_expr_analysis_in(tx, checked)?;
            backfill_promoted_candidate_in(
                tx,
                market_str,
                &checked.oriented_canonical_hash,
                hit.factor_id,
            )?;
        }
        // Watermark Scheme B: ONLY Accepted Mined reuse (`ReuseOriented`) lowers an existing
        // non-null watermark; `ReuseOrientedKeepWatermark` preserves the existing watermark.
        if cmd.on_duplicate == DuplicatePolicy::ReuseOriented
            && let Some(end) = arena_end
        {
            tighten_non_null_watermark_in(tx, hit.factor_id, end)?;
        }
        return Ok(CreateFactorOutcome::ReusedExisting {
            factor: global_record(tx, hit.factor_id)?,
            matched_by: hit.equivalence,
        });
    }

    if let Some(name) = cmd.name {
        validate_factor_name(name)?;
    }
    check_name(tx, market_str, cmd.name, 0)?;

    let initial_watermark: Option<TradeDate> = match arena_end {
        Some(end) => Some(w_parent.map_or(end, |wp| wp.max(end))),
        None => match (manual_watermark, w_parent) {
            (Some(w), Some(wp)) => Some(w.max(wp)),
            (Some(w), None) => Some(w),
            (None, Some(wp)) => Some(wp),
            (None, None) => None,
        },
    };
    let initial_watermark_str = initial_watermark.map(|d| d.to_string());

    let factor_id = match cmd.definition {
        FactorDefinition::Expr { checked, .. } => {
            let fg_json = serde_json::to_string(&checked.field_groups)?;
            let id = insert_factor_row_in(
                tx,
                RawFactorInsert {
                    market: market_str,
                    name: cmd.name,
                    description: cmd.description,
                    kind: FactorKind::Expr,
                    source,
                    source_model,
                    expr_toml: Some(&checked.expr_toml),
                    expr_hash: &checked.expr_hash,
                    canonical_hash: Some(&checked.canonical_hash),
                    oriented_canonical_hash: Some(&checked.oriented_canonical_hash),
                    field_groups_json: Some(fg_json.as_str()),
                    discovery_end_date: initial_watermark_str.as_deref(),
                },
            )?;
            for parent_id in dedup_parents {
                tx.execute(
                    "INSERT INTO factor_parents(child_id, parent_id) VALUES (?1, ?2)",
                    params![id, parent_id],
                )?;
            }
            upsert_expr_analysis_in(tx, checked)?;
            backfill_promoted_candidate_in(tx, market_str, &checked.oriented_canonical_hash, id)?;
            id
        }
        FactorDefinition::StandaloneGru {
            spec_hash,
            spec,
            model_blob_sha256,
        } => {
            let id = insert_factor_row_in(
                tx,
                RawFactorInsert {
                    market: market_str,
                    name: cmd.name,
                    description: cmd.description,
                    kind: FactorKind::Gru,
                    source,
                    source_model,
                    expr_toml: None,
                    expr_hash: spec_hash,
                    canonical_hash: None,
                    oriented_canonical_hash: None,
                    field_groups_json: None,
                    discovery_end_date: initial_watermark_str.as_deref(),
                },
            )?;
            tx.execute(
                "INSERT INTO factor_gru_specs(
                     factor_id, train_universe, train_benchmark,
                     train_min_list_days, train_start_date, train_end_date, gru_config_json,
                     extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells,
                     factor_set_id
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, NULL)",
                params![
                    id,
                    spec.train_universe,
                    spec.train_benchmark,
                    spec.train_min_list_days,
                    spec.train_start_date,
                    spec.train_end_date,
                    serde_json::to_string(spec.gru_config)?,
                    serde_json::to_string(spec.extra_factors)?,
                    model_blob_sha256.as_str(),
                    serde_json::to_string(spec.folds)?,
                    spec.oos_predicted_cells,
                ],
            )?;
            id
        }
    };

    Ok(CreateFactorOutcome::Created {
        factor: global_record(tx, factor_id)?,
    })
}

/// Chunked batch lookup enforcing market isolation and optional `discovery_end_date <= cutoff` firewall.
pub(crate) fn list_factors_by_ids_in(
    db: &Connection,
    market: MarketDomain,
    ids: &[i64],
    max_discovery_end: Option<TradeDate>,
) -> Result<Vec<FactorRecord>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let market_str = market.as_str();
    let unique: BTreeSet<i64> = ids.iter().copied().collect();
    let unique_vec: Vec<i64> = unique.into_iter().collect();
    let mut records_by_id: BTreeMap<i64, FactorRecord> = BTreeMap::new();
    let mut parent_stmt = db.prepare_cached(
        "SELECT parent_id FROM factor_parents WHERE child_id = ?1 ORDER BY parent_id",
    )?;
    for chunk in unique_vec.chunks(ID_BATCH_SIZE) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let sql = format!(
            "SELECT f.*, 'draft' AS status, NULL AS status_note
               FROM factors f
              WHERE f.id IN ({placeholders})"
        );
        let mut stmt = db.prepare(&sql)?;
        let params_vec: Vec<&dyn rusqlite::ToSql> =
            chunk.iter().map(|id| id as &dyn rusqlite::ToSql).collect();
        let mut rows = stmt.query(params_vec.as_slice())?;
        while let Some(r) = rows.next()? {
            let row_market: String = r.get("market")?;
            let id: i64 = r.get("id")?;
            if row_market != market_str {
                return Err(InvalidInput(format!(
                    "factor #{id} belongs to market '{row_market}', expected '{market_str}'"
                )));
            }
            let parent_ids = parent_stmt
                .query_map([id], |pr| pr.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let rec = record_from_row(r, parent_ids)?;
            if let (Some(cutoff), Some(end_raw)) = (max_discovery_end, &rec.discovery_end_date) {
                let end = end_raw.parse::<TradeDate>().map_err(|_| {
                    FactorServiceError::Storage(format!(
                        "invalid discovery_end_date '{end_raw}' on factor #{id}"
                    ))
                })?;
                if end > cutoff {
                    return Err(InvalidInput(format!(
                        "factor #{id} discovery_end_date ({end}) exceeds cutoff ({cutoff})"
                    )));
                }
            }
            records_by_id.insert(id, rec);
        }
    }
    let mut out = Vec::with_capacity(unique_vec.len());
    for id in unique_vec {
        let Some(rec) = records_by_id.remove(&id) else {
            return Err(NotFound(format!("factor #{id}")));
        };
        out.push(rec);
    }
    Ok(out)
}

/// Sole production `INSERT INTO expr_candidates` statement in the entire workspace.
pub(crate) fn save_expr_candidate_in(
    tx: &Transaction<'_>,
    cmd: SaveExprCandidateCmd<'_>,
) -> Result<i64> {
    if cmd.checked.market != cmd.market {
        return Err(InvalidInput(format!(
            "checked factor market ({}) does not match candidate market ({})",
            cmd.checked.market.as_str(),
            cmd.market.as_str()
        )));
    }
    if !matches!(cmd.source, "llm" | "gp" | "manual") {
        return Err(InvalidInput(format!(
            "invalid expr_candidate source '{}'",
            cmd.source
        )));
    }
    let market_str = cmd.market.as_str();
    let gen_end = cmd.generated_end_date.map(|d| d.to_string());

    if let Some((existing_id, existing_end)) = tx
        .query_row(
            "SELECT id, generated_end_date FROM expr_candidates
              WHERE market = ?1 AND (expr_hash = ?2 OR oriented_canonical_hash = ?3)
              ORDER BY (expr_hash = ?2) DESC, id ASC
              LIMIT 1",
            params![
                market_str,
                cmd.checked.expr_hash,
                cmd.checked.oriented_canonical_hash
            ],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()?
    {
        if let (Some(new_end), Some(cur_end)) = (gen_end.as_deref(), existing_end.as_deref())
            && new_end < cur_end
        {
            tx.execute(
                "UPDATE expr_candidates SET generated_end_date = ?2 WHERE id = ?1",
                params![existing_id, new_end],
            )?;
        }
        return Ok(existing_id);
    }

    let promoted = check_expr_presence_in(tx, cmd.market, cmd.checked)?.map(|m| m.factor_id);
    let source_model = cmd.source_model.map(str::trim).filter(|s| !s.is_empty());
    let stamp = now();
    tx.execute(
        "INSERT INTO expr_candidates (
             market, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
             source, source_model, hypothesis, generated_end_date, promoted_factor_id, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            market_str,
            cmd.checked.expr_toml,
            cmd.checked.expr_hash,
            cmd.checked.canonical_hash,
            cmd.checked.oriented_canonical_hash,
            cmd.source,
            source_model,
            cmd.hypothesis,
            gen_end,
            promoted,
            stamp,
        ],
    )?;
    Ok(tx.last_insert_rowid())
}

pub(crate) fn list_unpromoted_candidates_in(
    db: &Connection,
    market: MarketDomain,
    max_generated_end: Option<TradeDate>,
    cursor: Option<i64>,
    limit: usize,
) -> Result<Vec<ExprCandidateRecord>> {
    if limit == 0 || limit > MAX_CANDIDATE_PAGE_LIMIT {
        return Err(InvalidInput(format!(
            "candidate page limit must be within 1..={MAX_CANDIDATE_PAGE_LIMIT}"
        )));
    }
    let market_str = market.as_str();
    let max_end_str = max_generated_end.map(|d| d.to_string());
    let after_id = cursor.unwrap_or(0);
    let mut stmt = db.prepare(
        "SELECT id, market, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
                source, source_model, hypothesis, generated_end_date, promoted_factor_id, created_at
           FROM expr_candidates
          WHERE market = ?1
            AND promoted_factor_id IS NULL
            AND id > ?2
            AND (?3 IS NULL OR generated_end_date IS NULL OR generated_end_date <= ?3)
          ORDER BY id ASC
          LIMIT ?4",
    )?;
    let rows = stmt
        .query_map(
            params![market_str, after_id, max_end_str, limit as i64],
            |r| {
                Ok(ExprCandidateRecord {
                    id: r.get("id")?,
                    market: r.get("market")?,
                    expr_toml: r.get("expr_toml")?,
                    expr_hash: r.get("expr_hash")?,
                    canonical_hash: r.get("canonical_hash")?,
                    oriented_canonical_hash: r.get("oriented_canonical_hash")?,
                    source: r.get("source")?,
                    source_model: r.get("source_model")?,
                    hypothesis: r.get("hypothesis")?,
                    generated_end_date: r.get("generated_end_date")?,
                    promoted_factor_id: r.get("promoted_factor_id")?,
                    created_at: r.get("created_at")?,
                })
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

pub(crate) fn update_factor_meta_in(
    tx: &Transaction<'_>,
    id: i64,
    patch: FactorMetaPatch<'_>,
) -> Result<FactorRecord> {
    let market: String = tx
        .query_row("SELECT market FROM factors WHERE id = ?1", [id], |r| {
            r.get(0)
        })
        .optional()?
        .ok_or_else(|| NotFound(id.to_string()))?;
    super::lgbm::require_editable(tx, id)?;
    if let Some(Some(name)) = patch.name {
        validate_factor_name(name)?;
        check_name(tx, &market, Some(name), id)?;
    }
    let stamp = now();
    if let Some(name_patch) = patch.name {
        tx.execute(
            "UPDATE factors SET name = ?2, updated_at = ?3 WHERE id = ?1",
            params![id, name_patch, stamp],
        )?;
    }
    if let Some(desc_patch) = patch.description {
        tx.execute(
            "UPDATE factors SET description = ?2, updated_at = ?3 WHERE id = ?1",
            params![id, desc_patch, stamp],
        )?;
    }
    global_record(tx, id)
}

pub(crate) fn attach_factor_to_study_in(
    tx: &Transaction<'_>,
    study_id: i64,
    factor_id: i64,
    origin: StudyFactorOrigin,
) -> Result<FactorRecord> {
    let study = load_study(tx, Some(study_id))?;
    if study.status != StudyStatus::Active {
        return Err(FactorServiceError::StudyBoundaryViolation(format!(
            "study {} is {} and read-only",
            study.name, study.status
        )));
    }
    study::require_phase(&study, PhaseKind::FactorScreening)?;
    let (factor_market, factor_discovery_end): (String, Option<String>) = tx
        .query_row(
            "SELECT market, discovery_end_date FROM factors WHERE id = ?1",
            [factor_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| NotFound(factor_id.to_string()))?;
    if factor_market != study.market {
        return Err(InvalidInput(format!(
            "factor #{factor_id} market ({factor_market}) does not match study market ({})",
            study.market
        )));
    }
    if !study.ignore_discovery_watermark
        && let (Some(cutoff), Some(wm)) = (
            study.current_segment().and_then(|s| s.end_date.as_deref()),
            factor_discovery_end.as_deref(),
        )
        && wm > cutoff
    {
        return Err(FactorServiceError::StudyBoundaryViolation(format!(
            "factor #{factor_id} discovery_end_date ({wm}) exceeds study segment cutoff ({cutoff})"
        )));
    }
    let already_attached: bool = tx
        .prepare_cached("SELECT 1 FROM study_factors WHERE study_id = ?1 AND factor_id = ?2")?
        .exists(params![study_id, factor_id])?;
    if already_attached {
        return Err(FactorServiceError::Conflict(format!(
            "factor #{factor_id} is already attached to study {}",
            study.name
        )));
    }
    attach(tx, study_id, factor_id, origin)?;
    record(tx, study_id, factor_id)
}

impl FactorService {
    pub fn resolve_factor_id(&self, market: MarketDomain, target: &str) -> Result<i64> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Err(NotFound(target.into()));
        };
        resolve_in_market(&conn, market.as_str(), target)
    }

    pub fn resolve_factor_id_in(
        db: &Connection,
        market: MarketDomain,
        target: &str,
    ) -> Result<i64> {
        resolve_in_market(db, market.as_str(), target)
    }

    pub fn check_expr_presence(
        &self,
        market: MarketDomain,
        checked: &CheckedFactor,
    ) -> Result<Option<ExprMatch>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        check_expr_presence_in(&conn, market, checked)
    }

    /// Recompile the stored representative only for a non-exact, same-direction match.
    pub fn stored_equivalent_expr(&self, checked: &CheckedFactor) -> Result<Option<CheckedFactor>> {
        let (factor_id, expr_toml, expr_hash) = {
            let Some(conn) = self.open_ro_if_exists()? else {
                return Ok(None);
            };
            let Some(ExprMatch {
                factor_id,
                equivalence: ExprEquivalence::OrientedAlgebraic,
            }) = check_expr_presence_in(&conn, checked.market, checked)?
            else {
                return Ok(None);
            };
            conn.query_row(
                "SELECT expr_toml, expr_hash FROM factors WHERE id = ?1",
                [factor_id],
                |r| Ok((factor_id, r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )?
        };
        let stored = qsuite_factor::compile_expr(checked.market, &expr_toml)
            .map_err(FactorServiceError::Factor)?;
        if stored.expr_hash != expr_hash
            || stored.oriented_canonical_hash != checked.oriented_canonical_hash
        {
            return Err(FactorServiceError::Storage(format!(
                "stored expression hash mismatch for factor {factor_id}"
            )));
        }
        Ok(Some(stored))
    }

    pub fn check_expr_presence_in(
        db: &Connection,
        market: MarketDomain,
        checked: &CheckedFactor,
    ) -> Result<Option<ExprMatch>> {
        check_expr_presence_in(db, market, checked)
    }

    pub fn create_factor(&self, cmd: CreateFactorCmd<'_>) -> Result<CreateFactorOutcome> {
        self.write_tx(|tx| create_factor_in(tx, cmd))
    }

    pub fn create_factor_in(
        tx: &Transaction<'_>,
        cmd: CreateFactorCmd<'_>,
    ) -> Result<CreateFactorOutcome> {
        create_factor_in(tx, cmd)
    }

    pub fn list_factors_by_ids(
        &self,
        market: MarketDomain,
        ids: &[i64],
        max_discovery_end: Option<TradeDate>,
    ) -> Result<Vec<FactorRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            return Err(NotFound(format!("factor #{}", ids[0])));
        };
        list_factors_by_ids_in(&conn, market, ids, max_discovery_end)
    }

    pub fn list_factors_by_ids_in(
        db: &Connection,
        market: MarketDomain,
        ids: &[i64],
        max_discovery_end: Option<TradeDate>,
    ) -> Result<Vec<FactorRecord>> {
        list_factors_by_ids_in(db, market, ids, max_discovery_end)
    }

    pub fn save_expr_candidate(&self, cmd: SaveExprCandidateCmd<'_>) -> Result<i64> {
        self.write_tx(|tx| save_expr_candidate_in(tx, cmd))
    }

    pub fn save_expr_candidate_in(
        tx: &Transaction<'_>,
        cmd: SaveExprCandidateCmd<'_>,
    ) -> Result<i64> {
        save_expr_candidate_in(tx, cmd)
    }

    pub fn list_unpromoted_candidates(
        &self,
        market: MarketDomain,
        max_generated_end: Option<TradeDate>,
        cursor: Option<i64>,
        limit: usize,
    ) -> Result<Vec<ExprCandidateRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        list_unpromoted_candidates_in(&conn, market, max_generated_end, cursor, limit)
    }

    pub fn update_factor_meta(&self, id: i64, patch: FactorMetaPatch<'_>) -> Result<FactorRecord> {
        self.write_tx(|tx| update_factor_meta_in(tx, id, patch))
    }

    pub fn update_factor_meta_in(
        tx: &Transaction<'_>,
        id: i64,
        patch: FactorMetaPatch<'_>,
    ) -> Result<FactorRecord> {
        update_factor_meta_in(tx, id, patch)
    }

    pub fn attach_factor_to_study(
        &self,
        study_id: i64,
        factor_id: i64,
        origin: StudyFactorOrigin,
    ) -> Result<FactorRecord> {
        self.write_tx(|tx| attach_factor_to_study_in(tx, study_id, factor_id, origin))
    }

    pub fn attach_factor_to_study_in(
        tx: &Transaction<'_>,
        study_id: i64,
        factor_id: i64,
        origin: StudyFactorOrigin,
    ) -> Result<FactorRecord> {
        attach_factor_to_study_in(tx, study_id, factor_id, origin)
    }
}
