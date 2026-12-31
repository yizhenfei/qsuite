use super::*;
use FactorServiceError::{
    InvalidInput, InvalidStatusTransition, StudyBoundaryViolation, StudyNotFound,
};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_factor_types::eval::{ExecPriceMode, NeutralizeMode, UniverseSpec};

const DEFAULT_MISSING: &str =
    "default (no default study configured; create one with 'qsuite study create')";

pub(super) fn resolve_id(db: &Connection, target: Option<&str>) -> Result<i64> {
    let Some(raw) = target.map(str::trim) else {
        return db
            .query_row(
                "SELECT id FROM studies WHERE is_default=1 ORDER BY (market='cn_a') DESC, id ASC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| StudyNotFound(DEFAULT_MISSING.into()));
    };
    let numeric = raw
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0 && raw.bytes().all(|b| b.is_ascii_digit()));
    db.query_row(
        "SELECT id
             FROM studies
             WHERE id=?1 OR name=?2
             ORDER BY (id=?1) DESC
             LIMIT 1",
        params![numeric, raw],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| StudyNotFound(raw.into()))
}

fn phases(db: &Connection, sql: &str, id: i64) -> Result<Vec<StudyPhaseBinding>> {
    let mut stmt = db.prepare_cached(sql)?;
    let mut rows = stmt.query([id])?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        result.push(StudyPhaseBinding {
            phase_kind: parse_stored(row.get(0)?)?,
            segment_seq: row.get(1)?,
        });
    }
    result.sort_by_key(|p| p.phase_kind.order());
    Ok(result)
}

pub(super) fn load_study(db: &Connection, id: Option<i64>) -> Result<StudyRecord> {
    let id = match id {
        Some(id) => id,
        None => resolve_id(db, None)?,
    };
    let mut stmt = db.prepare_cached("SELECT * FROM studies WHERE id=?1")?;
    let mut rows = stmt.query([id])?;
    let r = rows.next()?.ok_or_else(|| StudyNotFound(id.to_string()))?;
    let segments = db
        .prepare_cached(
            "SELECT seq,name,start_date,end_date,unlocked_at
             FROM study_segments
             WHERE study_id=?1
             ORDER BY seq",
        )?
        .query_map([id], |r| {
            Ok(StudySegmentRecord {
                seq: r.get(0)?,
                name: r.get(1)?,
                start_date: r.get(2)?,
                end_date: r.get(3)?,
                unlocked_at: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let study = StudyRecord {
        id,
        market: r.get("market")?,
        bar_interval: r.get("bar_interval")?,
        fee_bps: r.get("fee_bps")?,
        name: r.get("name")?,
        description: r.get("description")?,
        universe: r.get("universe")?,
        benchmark: r.get("benchmark")?,
        min_list_days: r.get("min_list_days")?,
        neutralize: r.get("neutralize")?,
        exec_price: r.get("exec_price")?,
        ignore_discovery_watermark: r.get::<_, i64>("ignore_discovery_watermark")? != 0,
        holdout_policy: parse_stored(r.get("holdout_policy")?)?,
        current_segment_seq: r.get("current_segment_seq")?,
        status: parse_stored(r.get("status")?)?,
        is_default: r.get("is_default")?,
        created_at: r.get("created_at")?,
        updated_at: r.get("updated_at")?,
        segments,
        phases: phases(
            db,
            "SELECT phase_kind,segment_seq FROM study_phases WHERE study_id=?1",
            id,
        )?,
    };
    if study.current_segment().is_none() {
        return Err(FactorServiceError::Storage(format!(
            "missing current segment for study {id}"
        )));
    }
    Ok(study)
}

pub(super) fn require_active_study(study: &StudyRecord) -> Result<()> {
    if study.status != StudyStatus::Active {
        return Err(StudyBoundaryViolation(format!(
            "study {} is {} and read-only",
            study.name, study.status
        )));
    }
    Ok(())
}

pub(super) fn require_writable_segment(study: &StudyRecord, segment_seq: i32) -> Result<()> {
    require_active_study(study)?;
    if study.current_segment_seq != segment_seq {
        return Err(StudyBoundaryViolation(format!(
            "segment {segment_seq} is frozen or locked; current segment is {}",
            study.current_segment_seq
        )));
    }
    Ok(())
}

pub(super) fn require_phase(study: &StudyRecord, kind: PhaseKind) -> Result<()> {
    if !study.is_phase_active(kind) {
        return Err(StudyBoundaryViolation(format!(
            "{kind} is not active in study {}",
            study.name
        )));
    }
    Ok(())
}

fn validate_name(db: &Connection, name: &str, skip: i64) -> Result<()> {
    if name.is_empty() {
        return Err(InvalidInput("study name is required".into()));
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM studies WHERE name=?1 AND id<>?2)",
        params![name, skip],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(InvalidInput(format!("duplicate study name {name:?}")));
    }
    Ok(())
}

fn date(raw: &str) -> Result<TradeDate> {
    raw.parse::<TradeDate>()
        .ok()
        .filter(|d| d.to_string() == raw && raw.len() == 10)
        .ok_or_else(|| InvalidInput(format!("invalid segment date {raw:?}")))
}

fn crypto_segment_date(raw: &str) -> Result<String> {
    if raw.len() == 10 {
        return Ok(date(raw)?.to_string());
    }
    chrono::DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.to_utc().format("%Y-%m-%d").to_string())
        .map_err(|_| InvalidInput(format!("invalid crypto segment date {raw:?}")))
}

pub(super) fn segment_end_trade_date(market: &str, raw: &str) -> Result<TradeDate> {
    if market == "crypto" {
        date(&crypto_segment_date(raw)?)
    } else {
        date(raw)
    }
}

fn validate_contract(input: &CreateStudyInput<'_>) -> Result<()> {
    if !input.fee_bps.is_finite() || !(0.0..=500.0).contains(&input.fee_bps) {
        return Err(InvalidInput(
            "fee_bps must be finite and within 0..=500".into(),
        ));
    }
    match input.market {
        "cn_a" => {
            if input.bar_interval != "1d" {
                return Err(InvalidInput(
                    "cn_a studies must use bar_interval '1d'".into(),
                ));
            }
            let Ok(universe) = input.universe.trim().parse::<UniverseSpec>() else {
                return Err(InvalidInput("invalid universe".into()));
            };
            if input.benchmark.parse::<SecurityId>().is_err() {
                return Err(InvalidInput("invalid benchmark".into()));
            }
            if input.min_list_days < 0 {
                return Err(InvalidInput("negative min_list_days".into()));
            }
            let Ok(mode) = input.neutralize.parse::<NeutralizeMode>() else {
                return Err(InvalidInput("invalid neutralize".into()));
            };
            if matches!(universe, UniverseSpec::AllEtf) && mode.requires_stock_universe() {
                return Err(InvalidInput("invalid neutralize for all-etf".into()));
            }
            if !matches!(input.exec_price, "open" | "vwap")
                || input.exec_price.parse::<ExecPriceMode>().is_err()
            {
                return Err(InvalidInput("invalid exec_price".into()));
            }
        }
        "crypto" => {
            if !matches!(input.bar_interval, "15m" | "1h" | "4h" | "1d") {
                return Err(InvalidInput(
                    "crypto studies must use bar_interval in 15m/1h/4h/1d".into(),
                ));
            }
            if input
                .universe
                .trim()
                .parse::<qsuite_core::CryptoInstrumentId>()
                .is_err()
            {
                return Err(InvalidInput(format!(
                    "invalid crypto universe instrument {:?}",
                    input.universe
                )));
            }
            if input
                .benchmark
                .trim()
                .parse::<qsuite_core::CryptoInstrumentId>()
                .is_err()
            {
                return Err(InvalidInput(format!(
                    "invalid crypto benchmark instrument {:?}",
                    input.benchmark
                )));
            }
            if input.neutralize != "none" {
                return Err(InvalidInput(
                    "crypto studies must use neutralize 'none'".into(),
                ));
            }
            if input.min_list_days != 0 {
                return Err(InvalidInput(
                    "crypto studies must use min_list_days 0".into(),
                ));
            }
            if !matches!(input.exec_price, "open" | "vwap")
                || input.exec_price.parse::<ExecPriceMode>().is_err()
            {
                return Err(InvalidInput("invalid exec_price".into()));
            }
        }
        other => {
            return Err(InvalidInput(format!("invalid market {other:?}")));
        }
    }
    let n = input.segments.len();
    if !(1..=8).contains(&n) {
        return Err(InvalidInput("expected 1 to 8 segments".into()));
    }
    let mut previous = None;
    for (i, s) in input.segments.iter().enumerate() {
        if s.name.trim().is_empty() {
            return Err(InvalidInput("segment name is required".into()));
        }
        let start = if input.market == "crypto" {
            date(&crypto_segment_date(&s.start_date)?)?
        } else {
            date(&s.start_date)?
        };
        let end = s
            .end_date
            .as_deref()
            .map(|raw| {
                if input.market == "crypto" {
                    date(&crypto_segment_date(raw)?)
                } else {
                    date(raw)
                }
            })
            .transpose()?;
        if end.is_none() && i + 1 < n {
            return Err(InvalidInput("non-final segment needs end_date".into()));
        }
        if previous.is_some_and(|prev| prev >= start) || end.is_some_and(|end| start > end) {
            return Err(InvalidInput("overlapping or reversed segment dates".into()));
        }
        previous = end;
    }
    let mut bindings = input.phases.to_vec();
    bindings.sort_by_key(|b| b.phase_kind.order());
    if !bindings
        .iter()
        .any(|b| b.phase_kind != PhaseKind::HoldoutAudit)
    {
        return Err(InvalidInput("missing research phase".into()));
    }
    let mut last = 0;
    let mut kind = None;
    for b in bindings {
        let seq = b.segment_seq;
        if Some(b.phase_kind) == kind {
            return Err(InvalidInput("duplicate phase".into()));
        }
        if !(1..=n as i32).contains(&seq) || seq < last || seq > last + 1 {
            return Err(InvalidInput("phases must cover segments in order".into()));
        }
        if b.phase_kind == PhaseKind::HoldoutAudit && (seq != n as i32 || last == seq) {
            return Err(InvalidInput("holdout must own the final segment".into()));
        }
        last = seq;
        kind = Some(b.phase_kind);
    }
    if last != n as i32 {
        return Err(InvalidInput("unbound segment".into()));
    }
    Ok(())
}

fn write_segments(
    db: &Connection,
    id: i64,
    input: &CreateStudyInput<'_>,
    created: &str,
) -> Result<()> {
    for (i, s) in input.segments.iter().enumerate() {
        db.execute(
            "INSERT INTO study_segments(study_id,seq,name,start_date,end_date,unlocked_at)
             VALUES(?,?,?,?,?,?)",
            params![
                id,
                i + 1,
                s.name.trim(),
                s.start_date,
                s.end_date,
                (i == 0).then_some(created)
            ],
        )?;
    }
    for p in input.phases {
        db.execute(
            "INSERT INTO study_phases(study_id,phase_kind,segment_seq)
             VALUES(?,?,?)",
            params![id, p.phase_kind.to_string(), p.segment_seq],
        )?;
    }
    Ok(())
}

fn has_table(db: &Connection, name: &str) -> Result<bool> {
    Ok(db
        .prepare_cached("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1")?
        .exists([name])?)
}

const COMBO_COUNT_SQL: &str =
    "SELECT count(*) FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
     WHERE sf.study_id=?1 AND sf.status='accepted' AND f.kind IN ('lgbm','linear','gru')";
const BACKTEST_RUN_COUNT_SQL: &str = "SELECT count(*) FROM backtest_runs WHERE study_id=?1";
const ACTIVE_TASK_COUNT_SQL: &str = "SELECT count(*) FROM tasks
     WHERE study_id=?1 AND status IN ('queued','running','pausing','paused','cancelling')";
const EXTRA_BACKTEST_TASK_SQL: &str = "SELECT count(*) FROM backtest_tasks bt
     INNER JOIN tasks t ON t.task_id=bt.task_id
     WHERE bt.study_id=?1 AND (t.study_id IS NULL OR t.study_id<>?1)
       AND t.status IN ('queued','running','pausing','paused','cancelling')";

fn count_for_study(db: &Connection, sql: &str, id: i64) -> Result<usize> {
    Ok(db.query_row(sql, [id], |r| r.get(0))?)
}

fn count_if_table(db: &Connection, table: &str, sql: &str, id: i64) -> Result<usize> {
    if has_table(db, table)? {
        count_for_study(db, sql, id)
    } else {
        Ok(0)
    }
}

fn is_draft(db: &Connection, s: &StudyRecord) -> Result<bool> {
    if s.current_segment_seq != 1 || s.status != StudyStatus::Active {
        return Ok(false);
    }
    let factor_draft: bool = db.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM study_factors WHERE study_id=?1)
      AND NOT EXISTS(SELECT 1 FROM study_factor_sets WHERE study_id=?1)
      AND NOT EXISTS(SELECT 1 FROM gru_mining_runs r INNER JOIN tasks t ON t.task_id=r.task_id WHERE r.study_id=?1 AND (t.status IN ('queued','running','pausing','paused','cancelling') OR t.progress_done>0))
      AND NOT EXISTS(SELECT 1 FROM study_seed_runs r INNER JOIN tasks t ON t.task_id=r.task_id WHERE r.study_id=?1 AND (t.status IN ('queued','running','pausing','paused','cancelling') OR (t.status='failed' AND t.progress_done>0)))
      AND NOT EXISTS(SELECT 1 FROM study_combine_runs r INNER JOIN tasks t ON t.task_id=r.task_id WHERE r.study_id=?1 AND (t.status IN ('queued','running','pausing','paused','cancelling') OR (t.status='failed' AND t.progress_done>0)))",
        [s.id],
        |r| r.get(0),
    )?;
    if !factor_draft {
        return Ok(false);
    }
    if has_table(db, "backtest_runs")?
        && db
            .prepare_cached("SELECT 1 FROM backtest_runs WHERE study_id=?1 LIMIT 1")?
            .exists([s.id])?
    {
        return Ok(false);
    }
    if has_table(db, "backtest_tasks")?
        && db
            .prepare_cached(
                "SELECT 1 FROM backtest_tasks bt INNER JOIN tasks t ON t.task_id=bt.task_id
                 WHERE bt.study_id=?1 AND t.status IN ('queued','running','pausing','paused','cancelling') LIMIT 1",
            )?
            .exists([s.id])?
    {
        return Ok(false);
    }
    Ok(true)
}
fn item(db: &Connection, id: i64) -> Result<StudyListItem> {
    let study = load_study(db, Some(id))?;
    let (accepted_expr_count, total_factor_count, evaluated_expr_count) = db.query_row(
        &format!(
            "SELECT count(*) FILTER(WHERE sf.status='accepted'
             AND f.kind='expr'),count(*),count(*) FILTER(WHERE {})
             FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
             LEFT JOIN factor_curations c ON c.factor_id=f.id
             WHERE sf.study_id=?1",
            factor_sets::ELIGIBLE
        ),
        params![
            id,
            study.current_segment().and_then(|v| v.end_date.as_deref()),
            factor_sets::scope(&study)
        ],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let accepted_combo_count = count_for_study(db, COMBO_COUNT_SQL, id)?;
    let backtest_run_count = count_if_table(db, "backtest_runs", BACKTEST_RUN_COUNT_SQL, id)?;
    let mut active_task_count = count_if_table(db, "tasks", ACTIVE_TASK_COUNT_SQL, id)?;
    if has_table(db, "backtest_tasks")? && has_table(db, "tasks")? {
        active_task_count += count_for_study(db, EXTRA_BACKTEST_TASK_SQL, id)?;
    }
    Ok(StudyListItem {
        study,
        accepted_expr_count,
        evaluated_expr_count,
        total_factor_count,
        accepted_combo_count,
        backtest_run_count,
        active_task_count,
    })
}

impl FactorService {
    pub fn resolve_study(&self, target: Option<&str>) -> Result<StudyRecord> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| StudyNotFound(target.unwrap_or(DEFAULT_MISSING).trim().into()))?;
        let tx = conn.transaction()?;
        Self::resolve_study_in(&tx, target)
    }
    pub fn resolve_study_in(tx: &Connection, target: Option<&str>) -> Result<StudyRecord> {
        load_study(tx, Some(resolve_id(tx, target)?))
    }
    pub fn get_study_in(tx: &Connection, id: i64) -> Result<StudyRecord> {
        load_study(tx, Some(id))
    }

    pub fn resolve_study_for_market(
        &self,
        target: Option<&str>,
        market: Option<&str>,
    ) -> Result<StudyRecord> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Err(StudyNotFound(target.unwrap_or(DEFAULT_MISSING).into()));
        };
        let tx = conn.transaction()?;
        if target.is_none()
            && let Some(m) = market
        {
            let id = tx
                .query_row(
                    "SELECT id FROM studies WHERE market=?1 AND is_default=1",
                    [m],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or_else(|| StudyNotFound(format!("default study for market {m}")))?;
            return load_study(&tx, Some(id));
        }
        let id = resolve_id(&tx, target)?;
        load_study(&tx, Some(id))
    }

    pub fn list_study_templates(&self) -> Result<Vec<StudyTemplateRecord>> {
        let mut conn = self.initialized_reader()?;
        let tx = conn.transaction()?;
        let mut stmt = tx.prepare(
            "SELECT id,key,name,description,is_default
             FROM study_templates
             ORDER BY id",
        )?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            let id = r.get(0)?;
            let segments = tx
                .prepare_cached(
                    "SELECT seq,name
             FROM study_template_segments
             WHERE template_id=?1
             ORDER BY seq",
                )?
                .query_map([id], |s| {
                    Ok(StudyTemplateSegment {
                        seq: s.get(0)?,
                        name: s.get(1)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?;
            out.push(StudyTemplateRecord {
                id,
                key: r.get(1)?,
                name: r.get(2)?,
                description: r.get(3)?,
                is_default: r.get(4)?,
                segments,
                phases: phases(
                    &tx,
                    "SELECT phase_kind,segment_seq
             FROM study_template_phases
             WHERE template_id=?1",
                    id,
                )?,
            });
        }
        Ok(out)
    }

    pub fn list_studies(&self, q: &ListStudiesQuery) -> Result<StudyPage> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(StudyPage::default());
        };
        let tx = conn.transaction()?;
        let market = q.market.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let status_counts = tx.query_row(
            "SELECT count(*),count(*) FILTER(WHERE status='active'),count(*)
             FILTER(WHERE status='completed'),count(*) FILTER(WHERE status='voided')
             FROM studies WHERE (?1 IS NULL OR market=?1)",
            [market],
            |r| {
                Ok(StudyStatusCounts {
                    total: r.get(0)?,
                    active: r.get(1)?,
                    completed: r.get(2)?,
                    voided: r.get(3)?,
                })
            },
        )?;
        let universes = tx
            .prepare(
                "SELECT DISTINCT universe FROM studies WHERE (?1 IS NULL OR market=?1) ORDER BY universe",
            )?
            .query_map([market], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let status = q.status.map(|s| s.to_string());
        let pattern = q.query.as_deref().and_then(eval::like_pattern);
        let dir = match q.order.unwrap_or(FactorSortOrder::Desc) {
            FactorSortOrder::Asc => "ASC",
            FactorSortOrder::Desc => "DESC",
        };
        const FILTER: &str = r"WHERE (?1 IS NULL OR s.status=?1) AND (?2 IS NULL OR s.universe=?2)
 AND (?3 IS NULL OR s.name LIKE ?3 ESCAPE '\' OR s.description LIKE ?3 ESCAPE '\' OR CAST(s.id AS TEXT) LIKE ?3 ESCAPE '\')
 AND (?4 IS NULL OR s.market=?4)";
        let total = tx.query_row(
            &format!("SELECT count(*) FROM studies s {FILTER}"),
            params![status, q.universe, pattern, market],
            |r| r.get(0),
        )?;
        let (join_sql, order_sql) = match q.sort.unwrap_or(StudySortField::UpdatedAt) {
            StudySortField::UpdatedAt => (String::new(), format!("s.updated_at {dir}, s.id {dir}")),
            StudySortField::Id => (String::new(), format!("s.id {dir}")),
            StudySortField::Factors => {
                let eligible_sql = factor_sets::ELIGIBLE.replace("?2", "cs.end_date").replace(
                    "?3",
                    "CASE WHEN s.universe='all-etf' THEN 'etf_only' ELSE 'stock_only' END",
                );
                (
                    "LEFT JOIN study_segments cs ON cs.study_id = s.id AND cs.seq = s.current_segment_seq".to_owned(),
                    format!(
                        "(SELECT count(*) FROM study_factors sf JOIN factors f ON f.id=sf.factor_id WHERE sf.study_id=s.id AND sf.status='accepted' AND f.kind='expr') {dir}, \
                         (SELECT count(*) FROM study_factors sf JOIN factors f ON f.id=sf.factor_id LEFT JOIN factor_curations c ON c.factor_id=f.id WHERE sf.study_id=s.id AND {eligible_sql}) {dir}, \
                         s.id {dir}"
                    ),
                )
            }
        };
        let items = tx
            .prepare(&format!(
                "SELECT s.id FROM studies s {join_sql} {FILTER} ORDER BY {order_sql} LIMIT ?5 OFFSET ?6"
            ))?
            .query_map(
                params![
                    status,
                    q.universe,
                    pattern,
                    market,
                    q.limit.min(i64::MAX as usize),
                    q.offset.min(i64::MAX as usize)
                ],
                |r| r.get(0),
            )?
            .map(|id| item(&tx, id?))
            .collect::<Result<_>>()?;
        Ok(StudyPage {
            items,
            total,
            universes,
            status_counts,
        })
    }
    pub fn list_studies_page(&self, q: &ListStudiesQuery) -> Result<StudyPage> {
        self.list_studies(q)
    }

    pub fn get_study_detail(&self, target: &str) -> Result<StudyDetail> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| StudyNotFound(target.into()))?;
        let tx = conn.transaction()?;
        Self::get_study_detail_in(&tx, target)
    }

    pub fn get_study_detail_in(tx: &Connection, target: &str) -> Result<StudyDetail> {
        let StudyListItem {
            study,
            accepted_expr_count,
            evaluated_expr_count,
            total_factor_count,
            ..
        } = item(tx, resolve_id(tx, Some(target))?)?;
        let accepted_lgbm_count: usize = tx.query_row(
            "SELECT count(*) FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
             WHERE sf.study_id=? AND sf.status='accepted' AND f.kind IN ('lgbm','linear')",
            [study.id],
            |r| r.get(0),
        )?;
        let accepted_gru_count: usize = tx.query_row(
            "SELECT count(*) FROM study_factors sf
             JOIN factors f ON f.id=sf.factor_id
             WHERE sf.study_id=? AND sf.status='accepted' AND f.kind='gru'",
            [study.id],
            |r| r.get(0),
        )?;
        let accepted_combo_count = accepted_lgbm_count + accepted_gru_count;
        let is_draft = is_draft(tx, &study)?;
        let mut advance_warnings = Vec::new();
        let next = study.current_segment_seq + 1;
        if study.status == StudyStatus::Active
            && study.segment(next).is_some()
            && study.phase_segment_seq(PhaseKind::FactorCombine) == Some(next)
            && evaluated_expr_count < 2
        {
            advance_warnings.push(AdvanceWarning {
                code: "insufficient_accepted_factors".into(),
                message: format!("当前可用（已评测/已采纳）公式因子仅 {evaluated_expr_count} 个（不足 2 个），推进后无法运行 LightGBM 因子合成。"),
            });
        }
        if study.status == StudyStatus::Active && study.segment(next).is_some() {
            let n: usize = tx.query_row(
                "SELECT count(*) FROM study_factor_set_tasks fst JOIN tasks t USING(task_id)
                WHERE fst.study_id=? AND t.status IN ('queued','running','pausing','paused')",
                [study.id],
                |r| r.get(0),
            )?;
            if n > 0 {
                advance_warnings.push(AdvanceWarning {
                    code: "active_factor_set_builds".into(),
                    message: format!(
                        "当前课题仍有 {n} 个运行或排队中的因子集构建任务，确认推进后将自动取消。"
                    ),
                });
            }
            let n: usize = tx.query_row(
                "SELECT count(*) FROM study_combine_runs r INNER JOIN tasks t USING(task_id)
                 WHERE r.study_id=? AND t.status IN ('queued','running','pausing','paused')",
                [study.id],
                |r| r.get(0),
            )?;
            if n > 0 {
                advance_warnings.push(AdvanceWarning {
                    code: "active_combine_runs".into(),
                    message: format!(
                        "当前课题仍有 {n} 个运行或排队中的合成任务，确认推进后将自动取消。"
                    ),
                });
            }
            let n: usize = tx.query_row(
                "SELECT count(*) FROM gru_mining_runs r INNER JOIN tasks t USING(task_id)
                 WHERE r.study_id=? AND t.status IN ('queued','running','pausing','paused')",
                [study.id],
                |r| r.get(0),
            )?;
            if n > 0 {
                advance_warnings.push(AdvanceWarning {
                    code: "active_gru_runs".into(),
                    message: format!(
                        "当前课题仍有 {n} 个运行或排队中的 GRU 训练任务，确认推进后将自动取消。"
                    ),
                });
            }
            let n: usize = tx.query_row(
                "SELECT count(*) FROM study_seed_runs r INNER JOIN tasks t USING(task_id)
                 WHERE r.study_id=? AND t.status IN ('queued','running','pausing','paused')",
                [study.id],
                |r| r.get(0),
            )?;
            if n > 0 {
                advance_warnings.push(AdvanceWarning {
                    code: "active_seed_runs".into(),
                    message: format!(
                        "当前课题仍有 {n} 个运行或排队中的因子同步任务，确认推进后将自动取消。"
                    ),
                });
            }
            if has_table(tx, "factor_eval_tasks")? && has_table(tx, "tasks")? {
                let n: usize = tx.query_row(
                    "SELECT count(*) FROM factor_eval_tasks fe JOIN tasks t USING(task_id)
                     WHERE fe.study_id=? AND t.status IN ('queued','running','pausing','paused')
                       AND COALESCE(json_extract(fe.request_json, '$.kind'), '') NOT IN ('score_export','factor_corr','market_stats')",
                    [study.id],
                    |r| r.get(0),
                )?;
                if n > 0 {
                    advance_warnings.push(AdvanceWarning {
                        code: "active_factor_evals".into(),
                        message: format!(
                            "当前课题仍有 {n} 个运行或排队中的单因子评测任务，确认推进后将自动取消。"
                        ),
                    });
                }
            }
            if study.phase_segment_seq(PhaseKind::FactorCombine) == Some(study.current_segment_seq)
            {
                if accepted_combo_count == 0 {
                    advance_warnings.push(AdvanceWarning {
                        code: "no_accepted_combo_models".into(),
                        message: "当前尚未采纳任何组合模型，推进后组合准入名单将转为只读，且不会自动触发后置样本段的组合推理评测。".into(),
                    });
                } else if accepted_combo_count > 1
                    && study.phase_segment_seq(PhaseKind::HoldoutAudit) == Some(next)
                {
                    advance_warnings.push(AdvanceWarning {
                        code: "multiple_accepted_combo_models".into(),
                        message: format!("当前共采纳了 {accepted_combo_count} 个组合模型，推进至样本外留出段后将同步对其执行样本外推理评测，请注意控制多重检验自由度。"),
                    });
                }
            }
        }
        let mut complete_warnings = Vec::new();
        let holdout_eval_status = if study.phase_segment_seq(PhaseKind::HoldoutAudit)
            == Some(study.current_segment_seq)
        {
            let seq = study.current_segment_seq;
            let fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
            let evaluated_model_count: usize = tx.query_row(
                "SELECT count(*)
                 FROM study_factors sf
                 JOIN factors f ON f.id = sf.factor_id
                 JOIN study_segment_evals sse
                   ON sse.study_id = sf.study_id AND sse.factor_id = f.id AND sse.segment_seq = ?2
                 JOIN factor_evals fe ON fe.id = sse.eval_id
                 WHERE sf.study_id = ?1 AND sf.status = 'accepted'
                   AND COALESCE(fe.fee_bps, 0.0) = ?3
                   AND f.kind IN ('lgbm', 'linear', 'gru')",
                params![study.id, seq, fee_bps],
                |r| r.get(0),
            )?;
            let accepted_factor_count: usize = tx.query_row(
                "SELECT count(*)
                 FROM study_factors sf
                 JOIN factors f ON f.id = sf.factor_id
                 WHERE sf.study_id = ?1 AND sf.status = 'accepted'
                   AND f.kind = 'expr'",
                [study.id],
                |r| r.get(0),
            )?;
            let evaluated_factor_count: usize = tx.query_row(
                "SELECT count(*)
                 FROM study_factors sf
                 JOIN factors f ON f.id = sf.factor_id
                 JOIN study_segment_evals sse
                   ON sse.study_id = sf.study_id AND sse.factor_id = f.id AND sse.segment_seq = ?2
                 JOIN factor_evals fe ON fe.id = sse.eval_id
                 WHERE sf.study_id = ?1 AND sf.status = 'accepted'
                   AND COALESCE(fe.fee_bps, 0.0) = ?3
                   AND f.kind = 'expr'",
                params![study.id, seq, fee_bps],
                |r| r.get(0),
            )?;
            let mut active_eval_task_count = 0usize;
            if has_table(tx, "study_segment_eval_tasks")? && has_table(tx, "tasks")? {
                let n: usize = tx.query_row(
                    "SELECT count(*) FROM study_segment_eval_tasks se JOIN tasks t USING(task_id)
                     WHERE se.study_id=?1 AND se.segment_seq=?2
                       AND t.status IN ('queued','running','pausing','paused','cancelling')",
                    params![study.id, seq],
                    |r| r.get(0),
                )?;
                active_eval_task_count += n;
            }
            if has_table(tx, "factor_eval_tasks")? && has_table(tx, "tasks")? {
                let n: usize = tx.query_row(
                    "SELECT count(*) FROM factor_eval_tasks fe JOIN tasks t USING(task_id)
                     WHERE fe.study_id=?1 AND fe.segment_seq=?2
                       AND t.status IN ('queued','running','pausing','paused','cancelling')
                       AND COALESCE(json_extract(fe.request_json, '$.kind'), '') NOT IN ('score_export','factor_corr','market_stats')",
                    params![study.id, seq],
                    |r| r.get(0),
                )?;
                active_eval_task_count += n;
            }
            if study.status == StudyStatus::Active && study.segment(next).is_none() {
                if active_eval_task_count > 0 {
                    complete_warnings.push(AdvanceWarning {
                        code: "active_holdout_eval_tasks".into(),
                        message: format!(
                            "当前仍有 {active_eval_task_count} 个运行或排队中的样本外信号评测任务，确认完成课题后将自动取消。"
                        ),
                    });
                }
                let missing_models = accepted_combo_count.saturating_sub(evaluated_model_count);
                let missing_factors = accepted_factor_count.saturating_sub(evaluated_factor_count);
                let has_combine = study.phase_segment_seq(PhaseKind::FactorCombine).is_some();
                if missing_models > 0 {
                    complete_warnings.push(AdvanceWarning {
                        code: "missing_holdout_model_evals".into(),
                        message: format!(
                            "仍有 {missing_models} 个已采纳组合模型尚未完成样本外留出段评测。"
                        ),
                    });
                } else if !has_combine && missing_factors > 0 {
                    complete_warnings.push(AdvanceWarning {
                        code: "missing_holdout_factor_evals".into(),
                        message: format!(
                            "仍有 {missing_factors} 个已采纳信号尚未完成样本外留出段评测。"
                        ),
                    });
                }
            }
            Some(HoldoutEvalStatus {
                accepted_model_count: accepted_combo_count,
                evaluated_model_count,
                accepted_factor_count,
                evaluated_factor_count,
                active_eval_task_count,
            })
        } else {
            None
        };
        Ok(StudyDetail {
            pending_sync_count: curation::pending_sync_count(tx, &study)?,
            firewall_blocked_count: curation::firewall_blocked_count(tx, &study)?,
            study,
            accepted_expr_count,
            evaluated_expr_count,
            total_factor_count,
            accepted_lgbm_count,
            accepted_gru_count,
            is_draft,
            advance_warnings,
            complete_warnings,
            holdout_eval_status,
        })
    }

    fn saved_study(tx: &Transaction<'_>, id: i64) -> Result<StudyRecord> {
        use qsuite_storage::tasks::TaskStore;
        let saved = load_study(tx, Some(id))?;
        let stamp = now();
        if !saved.can_sync_factors() {
            curation::cancel_study_seeds(tx, id, Some("课题阶段推进或状态变更，自动取消在途同步"))?;
        }
        if !saved.is_phase_active(PhaseKind::FactorCombine) {
            let ids: Vec<i64> = tx
                .prepare(
                    "SELECT r.task_id FROM gru_mining_runs r INNER JOIN tasks t USING(task_id)
                     WHERE r.study_id=?1 AND t.status IN ('queued','running','pausing','paused')",
                )?
                .query_map([id], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            for tid in ids {
                TaskStore::cancel_task_in(
                    tx,
                    tid,
                    None,
                    Some("课题阶段推进或状态变更，自动取消在途 GRU 训练"),
                    Some("cancelled"),
                    &stamp,
                )?;
            }
            lgbm::cancel_runs(
                tx,
                id,
                None,
                Some("课题阶段推进或状态变更，自动取消在途合成"),
            )?;
        }
        if has_table(tx, "study_factor_set_tasks")? {
            let mut stmt = tx.prepare(
                "SELECT t.task_id
                 FROM study_factor_set_tasks fst JOIN tasks t USING(task_id)
                 WHERE fst.study_id=? AND t.status IN ('queued','running','pausing','paused')
                   AND (? OR fst.segment_seq<>?)",
            )?;
            let task_ids: Vec<i64> = stmt
                .query_map(
                    params![
                        id,
                        !factor_sets::is_editable_study(&saved),
                        saved.current_segment_seq
                    ],
                    |r| r.get(0),
                )?
                .collect::<rusqlite::Result<_>>()?;
            for tid in task_ids {
                TaskStore::cancel_task_in(
                    tx,
                    tid,
                    None,
                    Some("课题阶段推进或状态变更，自动取消在途建集"),
                    Some("cancelled"),
                    &stamp,
                )?;
            }
        }
        if has_table(tx, "factor_eval_tasks")? && has_table(tx, "tasks")? {
            let mut stmt = tx.prepare(
                "SELECT t.task_id
                 FROM factor_eval_tasks fe JOIN tasks t USING(task_id)
                 WHERE fe.study_id=? AND t.status IN ('queued','running','pausing','paused')
                   AND COALESCE(json_extract(fe.request_json, '$.kind'), '') NOT IN ('score_export','factor_corr','market_stats')
                   AND (? OR fe.segment_seq<>?)",
            )?;
            let task_ids: Vec<i64> = stmt
                .query_map(
                    params![
                        id,
                        saved.status != StudyStatus::Active,
                        saved.current_segment_seq
                    ],
                    |r| r.get(0),
                )?
                .collect::<rusqlite::Result<_>>()?;
            for tid in task_ids {
                TaskStore::cancel_task_in(
                    tx,
                    tid,
                    None,
                    Some("课题阶段推进或状态变更，自动取消在途评测"),
                    Some("cancelled"),
                    &stamp,
                )?;
            }
        }
        if has_table(tx, "study_segment_eval_tasks")? && has_table(tx, "tasks")? {
            let mut stmt = tx.prepare(
                "SELECT t.task_id
                 FROM study_segment_eval_tasks se JOIN tasks t USING(task_id)
                 WHERE se.study_id=? AND t.status IN ('queued','running','pausing','paused')
                   AND (? OR se.segment_seq<>?)",
            )?;
            let task_ids: Vec<i64> = stmt
                .query_map(
                    params![
                        id,
                        saved.status != StudyStatus::Active,
                        saved.current_segment_seq
                    ],
                    |r| r.get(0),
                )?
                .collect::<rusqlite::Result<_>>()?;
            for tid in task_ids {
                TaskStore::cancel_task_in(
                    tx,
                    tid,
                    None,
                    Some("课题阶段推进或状态变更，自动取消在途样本段补评"),
                    Some("cancelled"),
                    &stamp,
                )?;
            }
        }
        if has_table(tx, "backtest_tasks")? && has_table(tx, "tasks")? {
            let mut stmt = tx.prepare(
                "SELECT t.task_id
                 FROM backtest_tasks bt JOIN tasks t USING(task_id)
                 WHERE bt.study_id=? AND t.status IN ('queued','running','pausing','paused')
                   AND (? OR bt.segment_seq<>?)",
            )?;
            let task_ids: Vec<i64> = stmt
                .query_map(
                    params![
                        id,
                        saved.status != StudyStatus::Active,
                        saved.current_segment_seq
                    ],
                    |r| r.get(0),
                )?
                .collect::<rusqlite::Result<_>>()?;
            for tid in task_ids {
                TaskStore::cancel_task_in(
                    tx,
                    tid,
                    None,
                    Some("课题阶段推进或状态变更，自动取消在途回测"),
                    Some("cancelled"),
                    &stamp,
                )?;
            }
        }
        Ok(saved)
    }

    pub fn create_study(&self, input: CreateStudyInput<'_>) -> Result<StudyRecord> {
        self.write_tx(|db| {
            validate_name(db, input.name.trim(), 0)?;
            validate_contract(&input)?;
            if input.set_default {
                db.execute(
                    "UPDATE studies SET is_default=0 WHERE market=?1 AND is_default=1",
                    [input.market],
                )?;
            }
            let stamp = now();
            db.execute(
                "INSERT INTO studies(market,bar_interval,fee_bps,name,description,universe,benchmark,min_list_days,neutralize,exec_price,ignore_discovery_watermark,holdout_policy,is_default,created_at,updated_at)
 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,NOT EXISTS(SELECT 1 FROM studies WHERE market=?1 AND is_default=1),?13,?13)",
                params![
                    input.market,
                    input.bar_interval,
                    input.fee_bps,
                    input.name.trim(),
                    input.description.trim(),
                    input.universe.trim(),
                    input.benchmark,
                    input.min_list_days,
                    input.neutralize,
                    input.exec_price,
                    i64::from(input.ignore_discovery_watermark),
                    input.holdout_policy.to_string(),
                    stamp
                ],
            )?;
            let id = db.last_insert_rowid();
            write_segments(db, id, &input, &stamp)?;
            Self::saved_study(db, id)
        })
    }

    pub fn update_study(&self, target: &str, input: UpdateStudyInput<'_>) -> Result<StudyRecord> {
        self.write_tx(|tx| Self::update_study_in(tx, target, input))
    }

    pub fn update_study_in(
        tx: &Transaction<'_>,
        target: &str,
        input: UpdateStudyInput<'_>,
    ) -> Result<StudyRecord> {
        let id = resolve_id(tx, Some(target))?;
        let s = load_study(tx, Some(id))?;
        require_active_study(&s)?;
        let change = input.segments.is_some()
            || input.phases.is_some()
            || input.bar_interval.is_some()
            || input.fee_bps.is_some()
            || input.universe.is_some()
            || input.benchmark.is_some()
            || input.min_list_days.is_some()
            || input.neutralize.is_some()
            || input.exec_price.is_some();
        if change && !is_draft(tx, &s)? {
            return Err(StudyBoundaryViolation(
                "study contract is locked after research activity begins".into(),
            ));
        }
        let policy_change = input
            .ignore_discovery_watermark
            .is_some_and(|v| v != s.ignore_discovery_watermark)
            || input.holdout_policy.is_some_and(|v| v != s.holdout_policy);
        if policy_change && s.is_phase_active(PhaseKind::HoldoutAudit) {
            return Err(StudyBoundaryViolation(
                "watermark and holdout policy are locked in holdout_audit or closed studies".into(),
            ));
        }
        if input.holdout_policy.is_some_and(|v| v != s.holdout_policy) {
            let has_seg_models: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM factor_combine_segment_models WHERE study_id=?1)
                     OR EXISTS(SELECT 1 FROM factor_gru_segment_models WHERE study_id=?1)",
                [id],
                |r| r.get(0),
            )?;
            if has_seg_models {
                return Err(StudyBoundaryViolation(
                    "holdout_policy cannot be changed after segment continuation models exist"
                        .into(),
                ));
            }
        }
        let name = input.name.unwrap_or(&s.name).trim();
        validate_name(tx, name, id)?;
        let segments: Vec<_> = s
            .segments
            .iter()
            .map(|x| StudySegmentInput {
                name: x.name.clone(),
                start_date: x.start_date.clone(),
                end_date: x.end_date.clone(),
            })
            .collect();
        let merged = CreateStudyInput {
            market: &s.market,
            bar_interval: input.bar_interval.unwrap_or(&s.bar_interval),
            fee_bps: input.fee_bps.unwrap_or(s.fee_bps),
            name,
            description: input.description.unwrap_or(&s.description),
            universe: input.universe.unwrap_or(&s.universe).trim(),
            benchmark: input.benchmark.unwrap_or(&s.benchmark),
            min_list_days: input.min_list_days.unwrap_or(s.min_list_days),
            neutralize: input.neutralize.unwrap_or(&s.neutralize),
            exec_price: input.exec_price.unwrap_or(&s.exec_price),
            segments: input.segments.unwrap_or(&segments),
            phases: input.phases.unwrap_or(&s.phases),
            set_default: false,
            ignore_discovery_watermark: input
                .ignore_discovery_watermark
                .unwrap_or(s.ignore_discovery_watermark),
            holdout_policy: input.holdout_policy.unwrap_or(s.holdout_policy),
        };
        if change {
            validate_contract(&merged)?;
        }
        let status = input.status.unwrap_or(s.status);
        if status == StudyStatus::Completed && s.current_segment_seq != merged.segments.len() as i32
        {
            return Err(InvalidStatusTransition(
                "cannot mark study completed before reaching final segment".into(),
            ));
        }
        if status == StudyStatus::Voided && s.is_default {
            tx.execute("UPDATE studies SET is_default=0 WHERE id=?1", [id])?;
            tx.execute(
                "UPDATE studies SET is_default=1 WHERE id=(
                        SELECT id FROM studies WHERE status='active' AND market=?2 AND id<>?1
                        ORDER BY updated_at DESC, id DESC LIMIT 1
                    )",
                params![id, s.market],
            )?;
        }
        if input.segments.is_some() || input.phases.is_some() {
            tx.execute("DELETE FROM study_segments WHERE study_id=?1", [id])?;
            write_segments(tx, id, &merged, &s.created_at)?;
        }
        tx.execute(
                "UPDATE studies
             SET bar_interval=?,fee_bps=?,name=?,description=?,universe=?,benchmark=?,min_list_days=?,neutralize=?,exec_price=?,ignore_discovery_watermark=?,holdout_policy=?,status=?,updated_at=?
             WHERE id=?",
                params![
                    merged.bar_interval,
                    merged.fee_bps,
                    name,
                    merged.description,
                    merged.universe,
                    merged.benchmark,
                    merged.min_list_days,
                    merged.neutralize,
                    merged.exec_price,
                    i64::from(merged.ignore_discovery_watermark),
                    merged.holdout_policy.to_string(),
                    status.to_string(),
                    now(),
                    id
                ],
            )?;
        Self::saved_study(tx, id)
    }
    pub fn advance_study(&self, target: &str) -> Result<StudyRecord> {
        self.write_tx(|tx| Self::advance_study_in(tx, target))
    }

    pub fn advance_study_in(tx: &Transaction<'_>, target: &str) -> Result<StudyRecord> {
        let id = resolve_id(tx, Some(target))?;
        let s = load_study(tx, Some(id))?;
        require_active_study(&s)?;
        let next = s.current_segment_seq + 1;
        if s.segment(next).is_none() {
            return Err(InvalidStatusTransition(
                "already at final segment; mark study completed instead".into(),
            ));
        }
        lgbm::check_continuation(tx, &s, next)?;
        let stamp = now();
        tx.execute(
            "UPDATE study_segments SET unlocked_at=?
             WHERE study_id=? AND seq=?",
            params![stamp, id, next],
        )?;
        tx.execute(
            "UPDATE studies SET updated_at=?,current_segment_seq=? WHERE id=?",
            params![stamp, next, id],
        )?;
        let saved = Self::saved_study(tx, id)?;
        lgbm::enqueue_segment_eval_in(tx, id, next)?;
        Ok(saved)
    }
    pub fn set_default_study(&self, target: &str) -> Result<StudyRecord> {
        self.write_tx(|db| {
            let id = resolve_id(db, Some(target))?;
            let study = load_study(db, Some(id))?;
            require_active_study(&study)?;
            db.execute(
                "UPDATE studies SET is_default=0 WHERE market=?1 AND is_default=1",
                [study.market],
            )?;
            db.execute(
                "UPDATE studies SET is_default=1,updated_at=? WHERE id=?",
                params![now(), id],
            )?;
            Self::saved_study(db, id)
        })
    }
}
