use super::*;
use qsuite_core::TradeDate;
use qsuite_factor_types::{
    combine::{FeatureNeutralizeConfig, schedule},
    eval::{EvalConfig, observation_range},
    gru::GruMineCandidate,
};

pub(super) fn validate_stored_feature(
    db: &Connection,
    study_id: Option<i64>,
    cfg: &toml::Table,
) -> Result<()> {
    let train = cfg.get("train");
    let mine = cfg.get("mine").and_then(|m| m.get("walk_forward"));
    for config in [train, mine].into_iter().flatten() {
        let Some(value) = config.get("feature_neutralize") else {
            continue;
        };
        let Some(study_id) = study_id else {
            return Err(InvalidInput(
                "feature_neutralize requires a study GRU combine".into(),
            ));
        };
        let study = load_study(db, Some(study_id))?;
        if study.market != "cn_a" {
            return Err(InvalidInput(format!(
                "feature_neutralize is not supported on market {}",
                study.market
            )));
        }
        let feature: FeatureNeutralizeConfig = value
            .clone()
            .try_into()
            .map_err(|e: toml::de::Error| InvalidInput(e.to_string()))?;
        feature
            .validate_universe(&study.universe)
            .map_err(|e| InvalidInput(e.to_string()))?;
        if config.get("preprocess").and_then(toml::Value::as_str) == Some("ts_zscore")
            || config.get("label_mode").and_then(toml::Value::as_str) == Some("vol_scaled_return")
        {
            return Err(InvalidInput("feature_neutralize conflicts with preprocess=ts_zscore or label_mode=vol_scaled_return".into()));
        }
    }
    Ok(())
}

impl FactorService {
    pub fn gru_feature_slices_in(
        tx: &Transaction<'_>,
        set_id: i64,
    ) -> Result<Vec<FactorSetSliceRecord>> {
        factor_sets::load_factor_set_slices_in(tx, set_id)
    }

    /// All search candidates share the walk-forward settings. Sequence length
    /// and label horizon can change the days consumed by each candidate.
    pub fn gru_feature_dates(
        eval: &EvalConfig,
        candidates: &[GruMineCandidate],
        slices: &[FactorSetSliceRecord],
        dates: &[TradeDate],
    ) -> Result<Vec<TradeDate>> {
        let first = dates.partition_point(|&d| d < eval.start);
        let end = dates.partition_point(|&d| eval.end.is_none_or(|limit| d <= limit));
        let obs = observation_range(first..end, eval.decay);
        let effective: Option<TradeDate> = slices
            .first()
            .map(|s| parse_stored(s.effective_date.clone()))
            .transpose()?;
        let mut required = vec![false; dates.len()];
        let mut seen = BTreeSet::new();
        for candidate in candidates {
            let cfg = &candidate.train_config;
            if !seen.insert((cfg.seq_len, cfg.label_horizon)) {
                continue;
            }
            let common = cfg.walk_forward();
            common.validate().map_err(|e| InvalidInput(e.to_string()))?;
            let history = cfg.required_history_days();
            if obs.start < history || obs.is_empty() {
                continue;
            }
            let offset = obs.start - history;
            for fold in schedule(history..history + obs.len(), &common) {
                let lookup = fold.valid.as_ref().unwrap_or(&fold.pred).start;
                if effective.is_some_and(|start| dates[offset + lookup] < start) {
                    continue;
                }
                for range in [Some(fold.train), fold.valid, Some(fold.pred)]
                    .into_iter()
                    .flatten()
                {
                    let start =
                        (offset + range.start).saturating_sub(cfg.seq_len.saturating_sub(1));
                    required[start..offset + range.end].fill(true);
                }
            }
        }
        Ok(dates
            .iter()
            .zip(required)
            .filter_map(|(&date, used)| used.then_some(date))
            .collect())
    }

    pub fn bind_gru_observations(
        &self,
        run_id: i64,
        snapshot: &str,
        eval: &EvalConfig,
        candidates: &[GruMineCandidate],
        slices: &[FactorSetSliceRecord],
    ) -> Result<()> {
        let dates = self
            .combine_calendar
            .as_ref()
            .and_then(|s| s.trading_dates(Some(snapshot)))
            .unwrap_or_default();
        let required = Self::gru_feature_dates(eval, candidates, slices, &dates)?;
        let digest = self.check_cne5_observations(Some(snapshot), &required)?;
        self.write_tx(|tx| {
            if tx.execute("UPDATE gru_mining_runs SET training_plan_json=json_set(training_plan_json,'$.cne5_observation_digest',?1)
                WHERE task_id=?2 AND training_plan_json IS NOT NULL
                AND (json_type(training_plan_json,'$.cne5_observation_digest') IS NULL OR json_extract(training_plan_json,'$.cne5_observation_digest')=?1)
                AND EXISTS(SELECT 1 FROM tasks t WHERE t.task_id=?2 AND t.status='running')",params![digest,run_id])? != 1 {
                return Err(FactorServiceError::Conflict(format!("feature_neutralize: GRU training plan or CNE5 observations changed for snapshot {snapshot}")));
            }
            Ok(())
        })
    }
}
