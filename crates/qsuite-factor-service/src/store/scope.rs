use super::*;
use FactorServiceError::InvalidInput;
use qsuite_core::SecurityId;

impl FactorService {
    /// Validate the study boundary before any phase/holdout checks. The jobs
    /// layer checks the published market directory outside the transaction.
    pub fn validate_scope_universe(
        study: &StudyRecord,
        scope: Option<&str>,
    ) -> Result<Option<SecurityId>> {
        let Some(scope) = scope else { return Ok(None) };
        if study.market != "cn_a" || study.universe != "all-stock" {
            return Err(InvalidInput(
                "scope_universe requires an all-stock cn_a study".into(),
            ));
        }
        let id = qsuite_factor_types::combine::parse_scope_universe(scope).map_err(InvalidInput)?;
        Ok(Some(id))
    }

    pub fn resolve_model_scope_in(
        db: &Connection,
        study: &StudyRecord,
        set_id: Option<i64>,
        requested: Option<&str>,
    ) -> Result<Option<String>> {
        Self::validate_scope_universe(study, requested)?;
        let inherited: Option<String> = if let Some(id) = set_id {
            db.query_row(
                "SELECT json_extract(spec_json,'$.scope_universe') FROM study_factor_sets WHERE study_id=? AND id=?",
                [study.id, id],
                |r| r.get(0),
            ).optional()?.flatten()
        } else {
            None
        };
        if let Some(scope) = inherited {
            Self::validate_scope_universe(study, Some(&scope))?;
            if let Some(other) = requested
                && other != scope
            {
                return Err(InvalidInput(format!(
                    "scope_universe {other} conflicts with factor set scope_universe {scope}"
                )));
            }
            return Ok(Some(scope));
        }
        Ok(requested.map(str::to_owned))
    }
}
