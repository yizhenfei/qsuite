//! Verify the snapshots that will actually feed inference. A legacy archive
//! may have zipped column-ordered metadata with request-ordered formulas.
//! Never use today's factor registry to reconstruct the historical expressions.
use super::*;
use FactorServiceError::Conflict;
use qsuite_factor_types::combine::FeatureImportanceRow;

impl CombineInputIssue {
    fn unverified() -> Self {
        Self {
            kind: CombineInputIssueKind::Unverified,
            message: "组合模型缺少可核实的历史列或公式，无法排除错配，已停止新计算。请按原意换名新建并重新训练。".into(),
        }
    }

    fn mismatch(id: i64) -> Self {
        Self {
            kind: CombineInputIssueKind::Mismatch,
            message: format!(
                "组合模型的因子 #{id} 与训练时的公式或特征列错配，原档只读。请按原意换名新建，重新训练正确模型后再采纳。"
            ),
        }
    }
}

fn proof(
    primary: &[LgbmInputFactorSnapshot],
    extras: &[LgbmInputFactorSnapshot],
    config: &CombineConfig,
    features: &[FeatureImportanceRow],
) -> std::result::Result<(), CombineInputIssue> {
    if extras.is_empty()
        && config
            .extra_factor_ids
            .as_deref()
            .is_none_or(<[_]>::is_empty)
    {
        return Ok(());
    }
    let unknown = CombineInputIssue::unverified;
    let ids = primary
        .iter()
        .map(|f| f.id)
        .collect::<Option<Vec<_>>>()
        .ok_or_else(unknown)?;
    // Some early single-context archives predate extra_factor_ids. A single
    // overlap has one possible position and its primary snapshot is evidence.
    let expected = match (config.extra_factor_ids.as_deref(), extras) {
        (None, [one]) if one.id.is_some_and(|id| ids.contains(&id)) => {
            vec![one.id.ok_or_else(unknown)?]
        }
        _ => plan::extra_ids_in_feature_order(&ids, config).map_err(|_| unknown())?,
    };
    let original: BTreeMap<_, _> = primary.iter().map(|f| (f.id, &f.expr_hash)).collect();
    if original.len() != ids.len()
        || expected.len() != extras.len()
        || extras.iter().map(|f| f.id).collect::<BTreeSet<_>>().len() != extras.len()
    {
        return Err(unknown());
    }
    let mut hashes = BTreeMap::new();
    for f in features {
        if hashes
            .insert(f.factor_id.ok_or_else(unknown)?, &f.expr_hash)
            .is_some()
        {
            return Err(unknown());
        }
    }
    for f in primary.iter().chain(extras) {
        let id = f.id.ok_or_else(unknown)?;
        if f.expr_hash.is_empty() || f.expr_toml.is_empty() {
            return Err(unknown());
        }
        let checked = FactorSpec::parse_toml(&f.expr_toml)
            .and_then(|spec| check_factor(&spec))
            .map_err(|_| unknown())?;
        if checked.expr_hash != f.expr_hash
            || hashes.get(&id).is_some_and(|&hash| hash != &f.expr_hash)
            || original
                .get(&f.id)
                .is_some_and(|&hash| hash != &f.expr_hash)
        {
            return Err(CombineInputIssue::mismatch(id));
        }
    }
    if extras.len() > 1
        && primary
            .iter()
            .chain(extras)
            .any(|f| f.id.is_none_or(|id| !hashes.contains_key(&id)))
    {
        return Err(unknown());
    }
    for (extra, id) in extras.iter().zip(expected) {
        if extra.id != Some(id) {
            return Err(CombineInputIssue::mismatch(id));
        }
    }
    Ok(())
}

impl LgbmFactorSpec {
    pub(in crate::store) fn input_issue(&self) -> Option<CombineInputIssue> {
        proof(
            &self.input_factors,
            &self.extra_factors,
            &self.combine_config,
            &self.feature_importance,
        )
        .err()
    }

    pub fn require_verified_inputs(&self) -> Result<()> {
        if let Some(issue) = self.input_issue() {
            return Err(Conflict(issue.message));
        }
        Ok(())
    }

    // Continuation appends primary columns and may thereby absorb an extra.
    // The original prefix and each archived extra still identify the same
    // formulas, even if the unified column indices have moved.
    pub fn check_segment_inputs(
        &self,
        inputs: &[LgbmInputFactorSnapshot],
        extra: &[LgbmInputFactorSnapshot],
    ) -> Result<()> {
        self.require_verified_inputs()?;
        let same = |a: &LgbmInputFactorSnapshot, b: &LgbmInputFactorSnapshot| {
            a.id == b.id && a.expr_hash == b.expr_hash && a.expr_toml == b.expr_toml
        };
        if !self.extra_factors.is_empty()
            && (inputs.len() < self.input_factors.len()
                || !inputs
                    .iter()
                    .zip(&self.input_factors)
                    .all(|(a, b)| same(a, b))
                || inputs[self.input_factors.len()..].iter().any(|new| {
                    self.extra_factors
                        .iter()
                        .any(|old| old.id == new.id && !same(old, new))
                })
                || extra.len() != self.extra_factors.len()
                || !extra
                    .iter()
                    .zip(&self.extra_factors)
                    .all(|(a, b)| same(a, b)))
        {
            return Err(Conflict(CombineInputIssue::unverified().message));
        }
        Ok(())
    }
}

pub(super) fn validate_registration(input: &CreateLgbmFactorInput<'_>) -> Result<()> {
    if !input.extra_factors.is_empty() || !input.report.extra_factors.is_empty() {
        for (snapshots, metadata) in [
            (input.input_factors, input.report.factors.as_slice()),
            (input.extra_factors, input.report.extra_factors.as_slice()),
        ] {
            if !snapshots
                .iter()
                .map(|s| (s.id, &s.expr_hash))
                .eq(metadata.iter().map(|m| (m.id, &m.expr_hash)))
            {
                return Err(Conflict(
                    "训练报告的特征编号、顺序或表达式与归档输入不一致".into(),
                ));
            }
        }
    }
    proof(
        input.input_factors,
        input.extra_factors,
        &input.report.combine_config,
        &input.report.feature_importance,
    )
    .map_err(|issue| Conflict(issue.message))
}

impl FactorService {
    /// Shared gate for computing from an archive, including mixed-type batches.
    pub fn require_combine_inputs_in(db: &Connection, id: i64) -> Result<()> {
        if let Some(issue) = archived_issue(db, id)? {
            return Err(Conflict(format!("模型 #{id}。{}", issue.message)));
        }
        Ok(())
    }
}

pub(in crate::store) fn archived_issue(
    db: &Connection,
    id: i64,
) -> Result<Option<CombineInputIssue>> {
    if db
        .prepare_cached("SELECT 1 FROM factor_combine_specs WHERE factor_id=?")?
        .exists([id])?
    {
        return Ok(load_spec(db, 0, id)?.input_issue());
    }
    Ok(None)
}

pub(in crate::store) fn require_editable(db: &Connection, id: i64) -> Result<()> {
    if let Some(issue) = archived_issue(db, id)?
        && matches!(issue.kind, CombineInputIssueKind::Mismatch)
    {
        return Err(Conflict(format!("模型 #{id}。{}", issue.message)));
    }
    Ok(())
}
