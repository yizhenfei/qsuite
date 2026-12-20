use super::{MarketPatchSet, Result, invalid};
use crate::security::*;
use qsuite_core::*;
use std::{ops::RangeInclusive, path::Path};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecuritySeed {
    pub security_id: SecurityId,
    pub security_type: SecurityType,
    pub board: Board,
    pub list_date: TradeDate,
    pub delist_date: Option<TradeDate>,
    pub is_limit_20_etf: bool,
    pub is_recode_continuation: bool,
}
impl SecuritySeed {
    pub fn effective_year_range(&self, cutoff_date: TradeDate) -> Option<RangeInclusive<i32>> {
        self.effective_bounds(cutoff_date)
            .map(|(start, end)| start.year()..=end.year())
    }
    pub(super) fn effective_bounds(
        &self,
        cutoff_date: TradeDate,
    ) -> Option<(TradeDate, TradeDate)> {
        let start = self.list_date.max(CALENDAR_START_DATE);
        let end = self
            .delist_date
            .map(TradeDate::prev_day)
            .transpose()
            .ok()?
            .unwrap_or(cutoff_date)
            .min(cutoff_date);
        (start <= end).then_some((start, end))
    }
    pub(super) fn is_safe_haven(&self) -> bool {
        self.security_type == SecurityType::Etf
            && qsuite_store::safe_haven::SYMBOLS.contains(&self.security_id.to_string().as_str())
    }
    pub(super) fn is_delisted_etf(&self) -> bool {
        self.security_type == SecurityType::Etf && self.delist_date.is_some()
    }
    pub fn is_delisted_complete_by(&self, cutoff_date: TradeDate) -> bool {
        self.delist_date.is_some_and(|d| d <= cutoff_date)
    }
}
pub fn build_security_seeds_from_raw(
    raw_dir: &Path,
    cutoff_date: TradeDate,
) -> Result<Vec<SecuritySeed>> {
    build_security_seeds_with_patches(raw_dir, cutoff_date, &MarketPatchSet::embedded()?)
}

pub fn build_security_seeds_with_patches(
    raw_dir: &Path,
    cutoff_date: TradeDate,
    patches: &MarketPatchSet,
) -> Result<Vec<SecuritySeed>> {
    for rel in [
        SSE_STOCK_MAIN_REL,
        SSE_STOCK_STAR_REL,
        SSE_ETF_ACTIVE_REL,
        EM_STOCK_ORGINFO_REL,
        EM_FUND_SEARCH_REL,
    ]
    .into_iter()
    .chain(SZSE_DATASETS.map(|d| d.3))
    {
        if !raw_dir.join(rel).is_file() {
            return Err(invalid(format!(
                "missing {rel}; run qdata fetch --only security"
            )));
        }
    }
    let limits = prepare_limit_20_etf_ids_from_raw(raw_dir)?;
    let securities = prepare_security_info_with_patches(raw_dir, cutoff_date, patches, None)?;
    Ok(securities
        .into_iter()
        .filter(|s| s.security_type != SecurityType::Index)
        .map(|s| SecuritySeed {
            security_id: s.security_id,
            security_type: s.security_type,
            board: s.board,
            list_date: s.list_date,
            delist_date: s.delist_date,
            is_limit_20_etf: limits.contains(&s.security_id),
            is_recode_continuation: patches
                .lifecycle(s.security_id)
                .is_some_and(|p| p.recode_continuation),
        })
        .collect())
}

impl SecuritySeed {
    pub fn tick_size(&self) -> Decimal {
        if self.security_type == SecurityType::Etf {
            etf_tick_size()
        } else {
            stock_tick_size()
        }
    }
}
