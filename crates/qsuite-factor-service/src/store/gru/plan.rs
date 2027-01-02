//! All scoped or feature-neutralized GRU candidates in a run share one immutable selection.
//! The optional live-set foreign key can disappear after the run starts.
use super::*;
use lgbm::plan::{Source, check_snapshot, effective_rule, selection};
use qsuite_factor_types::{
    combine::{FEATURE_NEUTRALIZE_VERSION, FeatureNeutralizeConfig, Sampling},
    gru::GruTrainConfig,
};
use sha2::{Digest, Sha256};

#[derive(serde::Serialize, serde::Deserialize)]
struct Plan {
    key: String,
    study_id: i64,
    set_id: i64,
    selection_scope: Option<String>,
    universe: String,
    benchmark: String,
    min_list_days: i32,
    sampling: Option<Sampling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    feature_neutralize: Option<FeatureNeutralizeConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    feature_neutralize_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cne5_observation_digest: Option<String>,
    source: Source,
}

fn conflict() -> FactorServiceError {
    FactorServiceError::Conflict(
        "GRU scope_universe or feature_neutralize conflicts with or lacks frozen training plan"
            .into(),
    )
}

impl Plan {
    fn identity(&self, inputs: &[GruExtraFactorSnapshot]) -> Result<String> {
        let mut h = Sha256::new();
        let columns: Vec<_> = inputs.iter().map(|f| (f.id, &f.expr_hash)).collect();
        h.update(serde_json::to_vec(&(
            "gru_scope_v1",
            &self.universe,
            &self.benchmark,
            self.min_list_days,
            &self.sampling,
            &self.selection_scope,
            columns,
        ))?);
        if let Some(feature) = &self.feature_neutralize {
            h.update(serde_json::to_vec(&(FEATURE_NEUTRALIZE_VERSION, feature))?);
        }
        if let Source::Rolling(p) = &self.source {
            check_snapshot(p)?;
            if p.slices.is_empty()
                || p.spec.scope_universe != self.selection_scope
                || p.slices.iter().any(|s| s.set_id != self.set_id)
                || p.slices
                    .windows(2)
                    .any(|w| w[0].effective_date >= w[1].effective_date)
            {
                return Err(conflict());
            }
            // Study-local candidate membership and the frozen rule determine future columns.
            h.update(serde_json::to_vec(&(
                self.study_id,
                effective_rule(&p.spec)?,
                &p.parent_ids,
                &p.parent_snapshot,
            ))?);
            for s in &p.slices {
                h.update(serde_json::to_vec(&(
                    s.segment_seq,
                    s.slice_seq,
                    &s.window_start,
                    &s.window_end,
                    &s.effective_date,
                    &s.eval_config_hash,
                    &s.factor_ids,
                ))?);
            }
        }
        Ok(format!("{:x}", h.finalize()))
    }

    fn restore(
        raw: Option<&str>,
        config: &GruTrainConfig,
        inputs: &[GruExtraFactorSnapshot],
    ) -> Result<Option<Self>> {
        if raw.is_none() && config.scope_universe.is_none() && config.feature_neutralize.is_none() {
            return Ok(None);
        }
        let plan: Self = serde_json::from_str(raw.ok_or_else(conflict)?).map_err(|_| conflict())?;
        if (config.scope_universe.is_none() && config.feature_neutralize.is_none())
            || (config.scope_universe.is_some() && plan.universe != "all-stock")
            || plan.feature_neutralize != config.feature_neutralize
            || plan.feature_neutralize_version.as_deref()
                != config
                    .feature_neutralize
                    .as_ref()
                    .map(|_| FEATURE_NEUTRALIZE_VERSION)
            || config.walk_forward().sampling() != plan.sampling
            || plan.key != plan.identity(inputs)?
        {
            return Err(conflict());
        }
        Ok(Some(plan))
    }

    fn check_binding(&self, study: &StudyRecord, set_id: Option<i64>) -> Result<()> {
        if self.study_id != study.id
            || set_id != Some(self.set_id)
            || self.universe != study.universe
            || self.min_list_days != study.min_list_days
            || self.benchmark != study.benchmark
        {
            return Err(conflict());
        }
        Ok(())
    }
}

impl FactorService {
    pub fn freeze_gru_plan_in(
        tx: &Transaction<'_>,
        study: &StudyRecord,
        run_id: i64,
        set_id: i64,
        sampling: Sampling,
        inputs: &[GruExtraFactorSnapshot],
    ) -> Result<()> {
        Self::freeze_gru_training_plan_in(tx, study, run_id, set_id, Some(sampling), None, inputs)
    }

    pub fn freeze_gru_training_plan_in(
        tx: &Transaction<'_>,
        study: &StudyRecord,
        run_id: i64,
        set_id: i64,
        sampling: Option<Sampling>,
        feature: Option<&FeatureNeutralizeConfig>,
        inputs: &[GruExtraFactorSnapshot],
    ) -> Result<()> {
        let scope = sampling.as_ref().and_then(|s| s.scope_universe.as_deref());
        if scope.is_none() && feature.is_none() {
            return Err(conflict());
        }
        Self::resolve_model_scope_in(tx, study, Some(set_id), scope)?;
        let mut plan = Plan {
            key: String::new(),
            study_id: study.id,
            set_id,
            selection_scope: Self::resolve_model_scope_in(tx, study, Some(set_id), None)?,
            universe: study.universe.clone(),
            benchmark: study.benchmark.clone(),
            min_list_days: study.min_list_days,
            sampling,
            feature_neutralize: feature.cloned(),
            feature_neutralize_version: feature.map(|_| FEATURE_NEUTRALIZE_VERSION.into()),
            cne5_observation_digest: None,
            source: selection(tx, study, set_id)?,
        };
        plan.key = plan.identity(inputs)?;
        if tx.execute(
            "UPDATE gru_mining_runs SET training_plan_json=? WHERE task_id=? AND study_id=? AND training_plan_json IS NULL",
            params![serde_json::to_string(&plan)?, run_id, study.id],
        )? != 1 {
            return Err(conflict());
        }
        Ok(())
    }

    pub fn gru_run_publication(
        &self,
        run_id: i64,
        study_id: i64,
        set_id: i64,
        config: &GruTrainConfig,
        inputs: &[GruExtraFactorSnapshot],
    ) -> Result<(Vec<FactorSetSliceRecord>, Option<String>)> {
        let plan = {
            let db = self.initialized_reader()?;
            let raw: Option<String> = db.query_row(
                "SELECT training_plan_json FROM gru_mining_runs WHERE task_id=? AND study_id=?",
                params![run_id, study_id],
                |r| r.get(0),
            )?;
            let plan = Plan::restore(raw.as_deref(), config, inputs)?;
            if let Some(p) = &plan {
                p.check_binding(&load_study(&db, Some(study_id))?, Some(set_id))?;
            }
            plan
        };
        let Some(plan) = plan else {
            return self.gru_training_publication(study_id, set_id);
        };
        let slices = match plan.source {
            Source::Fixed | Source::ScopedFixed(_) => Vec::new(),
            Source::Rolling(p) => p.slices,
        };
        Ok((slices, Some(plan.key)))
    }

    pub fn gru_continuation_plan(
        &self,
        study: &StudyRecord,
        factor_id: i64,
        segment: i32,
        spec: &FactorGruSpec,
    ) -> Result<Option<CombineRollingPlan>> {
        let db = self.initialized_reader()?;
        let raw: Option<String> = db.query_row(
            "SELECT training_plan_json FROM factor_gru_specs WHERE factor_id=?",
            [factor_id],
            |row| row.get(0),
        )?;
        let Some(plan) = model_plan(raw.as_deref(), spec)? else {
            return Ok(None);
        };
        let Source::Rolling(mut p) = plan.source else {
            return Ok(None);
        };
        if plan.study_id != study.id {
            return Err(conflict());
        }
        let prior: Option<Option<String>> = db
            .query_row(
                "SELECT continuation_slices_json FROM factor_gru_segment_models
             WHERE factor_id=? AND study_id=? AND segment_seq<? ORDER BY segment_seq DESC LIMIT 1",
                params![factor_id, study.id, segment],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(prior) = prior {
            let saved: Vec<FactorSetSliceRecord> =
                serde_json::from_str(&prior.ok_or_else(conflict)?)?;
            if !saved.starts_with(&p.slices)
                || saved.iter().any(|s| s.set_id != plan.set_id)
                || saved
                    .windows(2)
                    .any(|pair| pair[0].effective_date >= pair[1].effective_date)
            {
                return Err(conflict());
            }
            p.slices = saved;
            check_snapshot(&p)?;
        }
        Ok(Some(*p))
    }
}

fn model_plan(raw: Option<&str>, spec: &FactorGruSpec) -> Result<Option<Plan>> {
    let plan = Plan::restore(raw, &spec.gru_config, &spec.extra_factors)?;
    if let Some(p) = &plan
        && (p
            .sampling
            .as_ref()
            .and_then(|s| s.scope_universe.as_ref())
            .unwrap_or(&p.universe)
            != &spec.train_universe
            || p.benchmark != spec.train_benchmark
            || p.min_list_days != spec.train_min_list_days)
    {
        return Err(conflict());
    }
    Ok(plan)
}

pub(super) fn model_selection(raw: Option<&str>, spec: &FactorGruSpec) -> Result<Option<String>> {
    Ok(model_plan(raw, spec)?.map(|p| p.selection_scope.unwrap_or(p.universe)))
}

pub(super) fn verify_submission(
    db: &Connection,
    study: &StudyRecord,
    input: &CreateGruFactorInput<'_>,
    raw: Option<&str>,
) -> Result<Option<i64>> {
    let Some(plan) = Plan::restore(raw, input.gru_config, input.extra_factors)? else {
        factor_sets::validate_link(db, study.id, input.factor_set_id)?;
        return Ok(input.factor_set_id);
    };
    plan.check_binding(study, input.factor_set_id)?;
    let eval = &input.report.config;
    if eval.universe != plan.universe
        || eval.benchmark != plan.benchmark
        || eval.min_list_days != plan.min_list_days
    {
        return Err(conflict());
    }
    // Deletion after submission must not invalidate frozen columns or roll back the archive.
    Ok(db
        .query_row(
            "SELECT id FROM study_factor_sets WHERE id=? AND study_id=?",
            params![plan.set_id, study.id],
            |r| r.get(0),
        )
        .optional()?)
}
