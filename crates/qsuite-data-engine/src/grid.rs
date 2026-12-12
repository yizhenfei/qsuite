use super::{ContextLoadTiming, DataEngineError, DataRequest, UniverseSpec, dur_us, panel};
use panel::PanelFilter;
use qsuite_core::{SecurityId, SecurityType, TradeStatus};
use qsuite_factor::UniverseMask;
use qsuite_store::DataStore;
use std::{collections::HashMap, time::Instant};

pub(super) fn base_member(
    u: &UniverseSpec,
    ty: SecurityType,
    listed: bool,
    old_enough: bool,
    active: bool,
) -> bool {
    listed
        && match u {
            UniverseSpec::Index(_) => active,
            UniverseSpec::AllStock => ty == SecurityType::Stock && old_enough,
            UniverseSpec::AllEtf => ty == SecurityType::Etf && old_enough,
        }
}
pub(super) struct Base {
    pub panel: qsuite_factor::MarketPanel,
    pub mask: UniverseMask,
    pub has_industry: bool,
    pub has_active_constituents: bool,
}
pub(super) fn load_panel_and_mask(
    store: &DataStore,
    c: &DataRequest,
    manifest: Option<qsuite_store::Manifest>,
    timing: &mut ContextLoadTiming,
) -> Result<Base, DataEngineError> {
    let for_signals = c.sim_context.is_none();
    let max_warmup_days = c.warmup_days;
    let stage = Instant::now();
    let manifest = match manifest {
        Some(m) => m,
        None => store.read_manifest()?,
    };
    let latest = manifest.latest_trade_date()?;
    let end = c.eval_end.unwrap_or(latest);
    if c.eval_start > end {
        return Err(DataEngineError::InvalidConfig("start exceeds end".into()));
    }
    if end > latest {
        return Err(DataEngineError::DataError(
            "end exceeds data watermark".into(),
        ));
    }
    let calendar = store.read_trading_calendar()?;
    let dates = calendar.dates();
    let start = dates.partition_point(|d| *d < c.eval_start);
    let stop = dates.partition_point(|d| *d <= end);
    let obs_start = start.saturating_sub(c.lookback());
    let benchmark = c.resolved_benchmark();
    let securities = store.read_security_info()?;
    let find_index = |id| {
        securities
            .iter()
            .find(|s| s.security_id == id && s.security_type == SecurityType::Index)
    };
    if find_index(benchmark).is_none() {
        return Err(DataEngineError::InvalidConfig(format!(
            "unknown benchmark index {benchmark}"
        )));
    }
    let mut membership = HashMap::<SecurityId, Vec<_>>::new();
    let mut has_active_constituents = true;
    if let UniverseSpec::Index(id) = c.universe {
        let index = find_index(id)
            .ok_or_else(|| DataEngineError::InvalidConfig(format!("unknown index {id}")))?;
        let no_active_constituents = || {
            DataEngineError::DataError(format!(
                "no active constituents for {id} in {}..={end}",
                c.eval_start
            ))
        };
        let eval_dates = &dates[start..stop];
        let listed_start = eval_dates.partition_point(|&d| d < index.list_date);
        let listed_stop = index.delist_date.map_or(eval_dates.len(), |delist| {
            eval_dates.partition_point(|&d| d < delist)
        });
        let listed_dates = eval_dates
            .get(listed_start..listed_stop)
            .unwrap_or_default();
        if !for_signals && (listed_dates.is_empty() || manifest.tables.index_constituent.is_none())
        {
            return Err(no_active_constituents());
        }
        has_active_constituents = false;
        let constituents = if manifest.tables.index_constituent.is_some() {
            store.read_index_constituent()?
        } else {
            Vec::new()
        };
        for m in constituents.into_iter().filter(|m| m.index_id == id) {
            if !has_active_constituents {
                let day = listed_dates.partition_point(|&d| d < m.in_date);
                has_active_constituents = listed_dates.get(day).is_some_and(|&d| m.is_active_on(d));
            }
            membership.entry(m.security_id).or_default().push(m);
        }
        if !for_signals && !has_active_constituents {
            return Err(no_active_constituents());
        }
    }
    if for_signals && obs_start >= stop {
        return Err(DataEngineError::DataError(
            "no observation dates in range".into(),
        ));
    }
    if !for_signals && (stop - start < 2 || start == 0) {
        return Err(DataEngineError::DataError(
            "evaluation requires two trading dates and a prior observation".into(),
        ));
    }
    let (security_type, allowed_securities) = match &c.universe {
        UniverseSpec::Index(_) => {
            let first = dates[obs_start.saturating_sub(max_warmup_days)];
            let last = dates[stop - 1];
            let ids = membership
                .iter()
                .filter_map(|(&id, windows)| {
                    windows
                        .iter()
                        .any(|m| m.in_date <= last && m.out_date.is_none_or(|out| out > first))
                        .then_some(id)
                })
                .collect();
            (None, Some(ids))
        }
        UniverseSpec::AllStock => (Some(SecurityType::Stock), None),
        UniverseSpec::AllEtf => (Some(SecurityType::Etf), None),
    };
    let filter = PanelFilter {
        security_type,
        allowed_securities: allowed_securities.as_ref(),
    };
    timing.load_metadata_us = dur_us(stage.elapsed());
    let load = obs_start.saturating_sub(max_warmup_days);
    let (panel, panel_timing) = panel::build(
        store,
        dates[load..stop].to_vec(),
        obs_start - load,
        latest,
        securities,
        benchmark,
        &filter,
    )?;
    timing.panel_load = panel_timing.into();
    let stage = Instant::now();
    let n = panel.securities.len();
    let mut mask = Vec::with_capacity(n * panel.dates.len());
    for (r, &date) in panel.dates.iter().enumerate() {
        for (i, s) in panel.securities.iter().enumerate() {
            let listed = date >= s.list_date && s.delist_date.is_none_or(|d| date < d);
            let old_enough =
                date.days_since_epoch() - s.list_date.days_since_epoch() >= c.min_list_days;
            let active = membership
                .get(&s.security_id)
                .is_some_and(|ms| ms.iter().any(|m| m.is_active_on(date)));
            let member = base_member(&c.universe, s.security_type, listed, old_enough, active);
            mask.push(member && panel.trade_status[r * n + i] == Some(TradeStatus::Trading));
        }
    }
    let mask = UniverseMask::new(panel.dates.len(), n, mask)?;
    timing.build_universe_mask_us = dur_us(stage.elapsed());
    Ok(Base {
        panel,
        mask,
        has_industry: manifest.tables.security_industry.is_some(),
        has_active_constituents,
    })
}
