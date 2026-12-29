use super::*;

impl JobManager {
    /// The selection spec is immutable. Admission rechecks its study and
    /// inherited scope in the submission transaction after this short read.
    pub(super) fn validate_model_scope(
        &self,
        target: &str,
        set_id: Option<i64>,
        scope: Option<&str>,
    ) -> Result<()> {
        if scope.is_none() && set_id.is_none() {
            return Ok(());
        }
        let effective = {
            let conn = self.db_pool().read();
            let study = FactorService::resolve_study_in(&conn, Some(target))?;
            FactorService::resolve_model_scope_in(&conn, &study, set_id, scope)?
        };
        self.validate_scope_index(effective.as_deref())
    }

    pub(super) fn validate_scope_index(&self, scope: Option<&str>) -> Result<()> {
        let Some(scope) = scope else { return Ok(()) };
        let market = DataStore::new(self.layout().market_dir());
        let error = |e: qsuite_store::StoreError| {
            JobsError::Invalid(format!("cannot verify scope_universe {scope}: {e}"))
        };
        let manifest = market.read_manifest().map_err(error)?;
        if manifest.tables.index_constituent.is_none()
            || !market
                .published_index_info(&manifest)
                .map_err(error)?
                .iter()
                .any(|i| i.index_id.to_string() == scope && i.universe_start().is_some())
        {
            return Err(JobsError::Invalid(format!(
                "scope_universe {scope} has no published constituent history"
            )));
        }
        Ok(())
    }
}
