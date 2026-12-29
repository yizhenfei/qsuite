use super::{DataEngineError, DataView, ManifestSnapshot, SecurityId, UniverseSpec};
use qsuite_core::SecurityType;
use std::collections::HashMap;

impl DataView {
    /// Retain the parent axis and its listing/trading eligibility. Coverage is
    /// checked before eligibility so a day of suspended names is not a data gap.
    pub(super) fn index_members(
        &self,
        snapshot: &ManifestSnapshot,
        index: SecurityId,
        required: std::ops::Range<usize>,
    ) -> Result<Vec<bool>, DataEngineError> {
        if self.universe != UniverseSpec::AllStock {
            return Err(DataEngineError::InvalidConfig(
                "scope_universe requires an all-stock parent".into(),
            ));
        }
        let security = snapshot
            .all_securities
            .iter()
            .find(|s| s.security_id == index && s.security_type == SecurityType::Index)
            .ok_or_else(|| {
                DataEngineError::InvalidConfig(format!("unknown scope_universe {index}"))
            })?;
        let dates = self.panel.cn_a_dates();
        let columns: HashMap<_, _> = self
            .securities()
            .iter()
            .enumerate()
            .map(|(col, s)| (s.security_id, col))
            .collect();
        let width = self.mask.cols();
        let mut members = vec![false; dates.len() * width];
        let mut covered = vec![false; dates.len()];
        for interval in snapshot.constituents.iter().filter(|m| m.index_id == index) {
            let start = dates.partition_point(|&d| d < interval.in_date);
            let end = interval
                .out_date
                .map_or(dates.len(), |out| dates.partition_point(|&d| d < out));
            if start >= end {
                continue;
            }
            let col = *columns.get(&interval.security_id).ok_or_else(|| {
                DataEngineError::DataError(format!(
                    "scope_universe {index} contains non-stock or unknown member {}",
                    interval.security_id
                ))
            })?;
            covered[start..end].fill(true);
            for row in start..end {
                members[row * width + col] = self.mask.get(row, col);
            }
        }
        if let Some((&date, _)) = dates[required.clone()]
            .iter()
            .zip(covered[required].iter().copied())
            .find(|&(&date, covered)| {
                !covered
                    || date < security.list_date
                    || security.delist_date.is_some_and(|end| date >= end)
            })
        {
            return Err(DataEngineError::DataError(format!(
                "scope_universe {index} has no active constituents on {date}"
            )));
        }
        Ok(members)
    }
}
