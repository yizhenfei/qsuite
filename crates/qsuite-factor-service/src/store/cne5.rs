use super::*;
use FactorServiceError::{InvalidInput, StudyBoundaryViolation};
use qsuite_core::{
    TradeDate,
    cne5::{Cne5ReturnKind, SPEC_VERSION, STYLE_NAMES},
};
use qsuite_factor_types::{cne5::Cne5SignalSummary, eval::UniverseSpec};
use qsuite_storage::blobs::validate_sha256;
use rusqlite::{Row, ToSql, params_from_iter};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::sync::LazyLock;

pub(super) mod screening;
#[cfg(test)]
mod tests;

#[derive(Clone, Debug, Serialize)]
pub struct Cne5Archive {
    pub study_id: i64,
    pub segment_seq: i32,
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub data_latest_date: TradeDate,
    pub universe: String,
    pub ret_kind: Cne5ReturnKind,
    pub eval_config_hash: String,
    pub cne5_spec_hash: String,
    pub summary: Cne5SignalSummary,
    pub daily_blob_sha256: String,
}

fn check_hash(field: &str, value: &str) -> Result<()> {
    if validate_sha256(value).is_err() || value.bytes().all(|b| b == b'0') {
        return Err(InvalidInput(format!("invalid CNE5 {field} SHA-256")));
    }
    Ok(())
}

pub struct Cne5Inputs {
    pub window_hash: String,
    pub source: qsuite_factor_types::FactorSourceSpec,
    pub locked: Option<HoldoutLockedEvalSettings>,
}

// Resolve the source (including rolling models and nested legs) and the study
// contract in the same snapshot as the archive row. The other half of the key,
// cne5_spec_hash, binds the return kind, actual dates and visible data digests.
fn load_inputs(
    db: &Connection,
    study: &StudyRecord,
    seq: i32,
    factor_id: i64,
    through: Option<TradeDate>,
) -> Result<Cne5Inputs> {
    if study.market != "cn_a"
        || !matches!(
            study.universe.parse::<UniverseSpec>(),
            Ok(UniverseSpec::AllStock | UniverseSpec::Index(_))
        )
    {
        return Err(InvalidInput("CNE5 requires a cn_a stock study".into()));
    }
    eval::check_seq(study, seq)?;
    let prefix = window_prefix(study, seq)?;
    let expr_hash: String = db
        .prepare_cached(
            "SELECT f.expr_hash FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
             WHERE sf.study_id=?1 AND sf.factor_id=?2 AND f.market='cn_a'",
        )?
        .query_row(params![study.id, factor_id], |row| row.get(0))
        .optional()?
        .ok_or_else(|| FactorServiceError::NotFound(factor_id.to_string()))?;
    let source = eval::load_projection_source_in(db, factor_id, Some((study.id, seq)), through)?;
    let locked = (study.phase_segment_seq(PhaseKind::HoldoutAudit) == Some(seq))
        .then(|| eval::load_holdout_locked_settings(db, study.id, factor_id, seq))
        .transpose()?;
    Ok(Cne5Inputs {
        window_hash: hash_source(&prefix, locked.as_ref(), &expr_hash, &source)?,
        source,
        locked,
    })
}

// All candidates share this prefix of the original JSON tuple. Clone the
// hash state, retaining the byte representation of Phase 1 archives.
fn window_prefix(study: &StudyRecord, seq: i32) -> Result<Sha256> {
    let segment = study
        .segment(seq)
        .filter(|s| s.unlocked_at.is_some())
        .ok_or_else(|| {
            StudyBoundaryViolation(format!("CNE5 segment {seq} is missing or locked"))
        })?;
    let mut bytes = Vec::new();
    serde_json::to_writer(
        &mut bytes,
        &(
            "factor_cne5_window_v1",
            SPEC_VERSION,
            study.id,
            seq,
            &segment.start_date,
            &segment.end_date,
            (
                &study.universe,
                study.min_list_days,
                &study.benchmark,
                study.fee_bps.to_bits(),
                &study.neutralize,
                &study.exec_price,
                study.holdout_policy,
            ),
        ),
    )?;
    bytes.pop();
    bytes.push(b',');
    let mut digest = Sha256::new();
    digest.update(bytes);
    Ok(digest)
}

fn hash_source(
    prefix: &Sha256,
    locked: Option<&HoldoutLockedEvalSettings>,
    expr_hash: &str,
    source: &qsuite_factor_types::FactorSourceSpec,
) -> Result<String> {
    let mut digest = prefix.clone();
    let settings = locked.map(|s| {
        (
            &s.param_overrides_json,
            s.decay,
            s.truncation.to_bits(),
            s.booksize.to_bits(),
            s.ic_horizon,
        )
    });
    serde_json::to_writer(&mut digest, &settings)?;
    digest.update(b",");
    serde_json::to_writer(&mut digest, expr_hash)?;
    digest.update(b",");
    serde_json::to_writer(&mut digest, source)?;
    digest.update(b"]");
    Ok(format!("{:x}", digest.finalize()))
}

impl Cne5Archive {
    fn validate(&self, study: &StudyRecord) -> Result<()> {
        if self.universe != study.universe {
            return Err(StudyBoundaryViolation(
                "CNE5 universe differs from study".into(),
            ));
        }
        let end = self.end_date.to_string();
        eval::check_range(study, self.segment_seq, &self.start_date.to_string(), &end)?;
        eval::check_end(study, study.current_segment_seq, &end)?;
        if self.end_date > self.data_latest_date {
            return Err(InvalidInput("CNE5 end exceeds data_latest_date".into()));
        }
        check_hash("eval_config_hash", &self.eval_config_hash)?;
        check_hash("cne5_spec_hash", &self.cne5_spec_hash)?;
        check_hash("daily_blob_sha256", &self.daily_blob_sha256)?;
        let s = &self.summary;
        let days = self.end_date.days_since_epoch() - self.start_date.days_since_epoch() + 1;
        if s.valid_days > days as usize
            || s.extra.ridge_days > s.valid_days
            || !(0.0..=1.0).contains(&s.avg_coverage)
            || s.extra.top_industries.len() > 3
        {
            return Err(InvalidInput(
                "invalid CNE5 days, coverage or industry count".into(),
            ));
        }
        // SQLite and JSON both silently turn NaN into NULL.
        if scalar_metrics(s).any(|v| v.is_some_and(|x| !x.is_finite()))
            || s.exp_mean
                .iter()
                .chain(&s.exp_tstat)
                .chain(&s.extra.exp_std)
                .chain(&s.extra.head_exposures)
                .chain(&s.extra.raw_rank_ic_ann_ir)
                .flatten()
                .any(|x| !x.is_finite())
            || s.extra.top_industries.iter().any(|(_, x)| !x.is_finite())
        {
            return Err(InvalidInput("non-finite CNE5 metric".into()));
        }
        Ok(())
    }
}

// Keep the nullable scalar column names identical for validation, UPSERT and readback.
macro_rules! metrics {
    ($($field:ident),+ $(,)?) => {
        const SCALAR_COLUMNS: &[&str] = &[$(stringify!($field)),+];

        fn scalar_metrics(s: &Cne5SignalSummary) -> impl Iterator<Item = &Option<f64>> {
            [$(&s.$field),+].into_iter()
        }

        fn read_summary(row: &Row<'_>) -> Result<Cne5SignalSummary> {
            let mut summary = Cne5SignalSummary {
                valid_days: row.get("valid_days")?,
                avg_coverage: row.get("avg_coverage")?,
                $($field: row.get(stringify!($field))?,)+
                extra: serde_json::from_str(&row.get::<_, String>("extra_json")?)?,
                ..Default::default()
            };
            for (i, style) in STYLE_NAMES.iter().enumerate() {
                summary.exp_mean[i] = row.get(format!("exp_{style}_mean").as_str())?;
                summary.exp_tstat[i] = row.get(format!("exp_{style}_tstat").as_str())?;
            }
            Ok(summary)
        }
    };
}

metrics!(
    r2_total_mean,
    r2_style_mean,
    raw_rank_ic_1d,
    pure_rank_ic_1d,
    pure_rank_ic_ann_ir_1d,
    raw_rank_ic_5d,
    pure_rank_ic_5d,
    pure_rank_ic_ann_ir_5d,
    raw_rank_ic_10d,
    pure_rank_ic_10d,
    pure_rank_ic_ann_ir_10d,
    ic_retention_5d,
    fm_ann_return,
    fm_ir,
    fm_nw_tstat,
    pure_top5_ann_excess_5d,
    pure_top5_ir_5d,
);

static UPSERT: LazyLock<String> = LazyLock::new(|| {
    let mut columns = [
        "eval_config_hash",
        "cne5_spec_version",
        "data_latest_date",
        "start_date",
        "end_date",
        "universe",
        "ret_kind",
        "valid_days",
        "avg_coverage",
        "extra_json",
        "daily_blob_sha256",
        "evaluated_at",
    ]
    .into_iter()
    .chain(SCALAR_COLUMNS.iter().copied())
    .map(String::from)
    .collect::<Vec<_>>();
    for style in STYLE_NAMES {
        columns.push(format!("exp_{style}_mean"));
        columns.push(format!("exp_{style}_tstat"));
    }
    format!(
        "INSERT INTO factor_cne5_evals (factor_id,window_hash,cne5_spec_hash,{cols})
         VALUES (?,?,?,{params})
         ON CONFLICT(factor_id,window_hash,cne5_spec_hash) DO UPDATE SET ({cols})=({excluded})
         WHERE ret_kind=excluded.ret_kind AND start_date=excluded.start_date AND end_date=excluded.end_date",
        cols = columns.join(","),
        params = vec!["?"; columns.len()].join(","),
        excluded = columns.iter().map(|c| format!("excluded.{c}")).collect::<Vec<_>>().join(","),
    )
});

impl FactorService {
    /// Return the model and locked settings from the very same snapshot as their identity.
    pub fn factor_cne5_inputs_in(
        tx: &Transaction<'_>,
        study: &StudyRecord,
        seq: i32,
        factor_id: i64,
        through: TradeDate,
    ) -> Result<Cne5Inputs> {
        load_inputs(tx, study, seq, factor_id, Some(through))
    }

    pub fn factor_cne5_inputs(
        &self,
        study: &StudyRecord,
        seq: i32,
        factor_id: i64,
        through: TradeDate,
    ) -> Result<Cne5Inputs> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        Self::factor_cne5_inputs_in(&tx, study, seq, factor_id, through)
    }

    /// The caller must put the compressed curve in CAS before opening this transaction.
    pub fn archive_factor_cne5_in(
        tx: &Transaction<'_>,
        factor_id: i64,
        input: &Cne5Archive,
    ) -> Result<()> {
        Self::archive_factor_cne5_if_current_in(tx, factor_id, input, None)
    }

    /// A queued task must not publish results against a replacement model or changed settings.
    pub fn archive_factor_cne5_if_current_in(
        tx: &Transaction<'_>,
        factor_id: i64,
        input: &Cne5Archive,
        expected_window: Option<&str>,
    ) -> Result<()> {
        let study = load_study(tx, Some(input.study_id))?;
        study::require_active_study(&study)?;
        let window = load_inputs(
            tx,
            &study,
            input.segment_seq,
            factor_id,
            expected_window.map(|_| input.end_date),
        )?
        .window_hash;
        if expected_window.is_some_and(|key| key != window) {
            return Err(StudyBoundaryViolation(
                "CNE5 input changed during evaluation".into(),
            ));
        }
        input.validate(&study)?;
        let s = &input.summary;
        let base = params![
            factor_id,
            window,
            input.cne5_spec_hash,
            input.eval_config_hash,
            SPEC_VERSION,
            input.data_latest_date.to_string(),
            input.start_date.to_string(),
            input.end_date.to_string(),
            input.universe,
            input.ret_kind.as_str(),
            s.valid_days,
            s.avg_coverage,
            serde_json::to_string(&s.extra)?,
            input.daily_blob_sha256,
            now(),
        ];
        let styles = s
            .exp_mean
            .iter()
            .zip(&s.exp_tstat)
            .flat_map(|(mean, t)| [mean, t]);
        let metrics = scalar_metrics(s).chain(styles).map(|v| v as &dyn ToSql);
        let values = base.iter().copied().chain(metrics);
        if tx
            .prepare_cached(&UPSERT)?
            .execute(params_from_iter(values))?
            != 1
        {
            return Err(InvalidInput(
                "CNE5 dates or return kind disagree with spec hash".into(),
            ));
        }
        Ok(())
    }

    pub fn get_factor_cne5(
        &self,
        study_id: i64,
        segment_seq: i32,
        factor_id: i64,
        spec_hash: &str,
    ) -> Result<Option<Cne5Archive>> {
        check_hash("cne5_spec_hash", spec_hash)?;
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = load_study(&tx, Some(study_id))?;
        let window = load_inputs(&tx, &study, segment_seq, factor_id, None)?.window_hash;
        let mut stmt = tx.prepare_cached(
            "SELECT * FROM factor_cne5_evals
             WHERE factor_id=?1 AND window_hash=?2 AND cne5_spec_hash=?3 AND cne5_spec_version=?4",
        )?;
        let mut rows = stmt.query(params![factor_id, window, spec_hash, SPEC_VERSION])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let archive = Cne5Archive {
            study_id,
            segment_seq,
            start_date: parse_stored(row.get("start_date")?)?,
            end_date: parse_stored(row.get("end_date")?)?,
            data_latest_date: parse_stored(row.get("data_latest_date")?)?,
            universe: row.get("universe")?,
            ret_kind: parse_stored(row.get("ret_kind")?)?,
            eval_config_hash: row.get("eval_config_hash")?,
            cne5_spec_hash: row.get("cne5_spec_hash")?,
            summary: read_summary(row)?,
            daily_blob_sha256: row.get("daily_blob_sha256")?,
        };
        archive.validate(&study)?;
        Ok(Some(archive))
    }
}
