use qsuite_core::{EtfNav, SecurityInfo, SecurityType, TradeDate, TradingCalendar};
use qsuite_store::{DataStore, validate_etf_nav_against_refs};

use super::sources::read_cached_nav;
use crate::{IngestError, RawCache};

pub fn prepare_etf_nav(
    cache: &RawCache,
    securities: &[SecurityInfo],
    cutoff: TradeDate,
    calendar: &TradingCalendar,
) -> Result<Vec<EtfNav>, IngestError> {
    let mut rows = Vec::new();
    for etf in securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Etf && s.list_date <= cutoff)
    {
        rows.extend(
            read_cached_nav(cache, etf.security_id)?
                .into_iter()
                .filter(|row| {
                    let date = row.trade_date;
                    etf.list_date <= date
                        && etf.delist_date.is_none_or(|end| date < end)
                        && date <= cutoff
                        && calendar.contains(date)
                }),
        );
    }
    rows.sort_by_key(|row| (row.security_id, row.trade_date));
    validate_etf_nav_against_refs(&rows, calendar, securities)?;
    Ok(rows)
}

pub fn build_etf_nav(store: &DataStore, cutoff: TradeDate) -> Result<Vec<EtfNav>, IngestError> {
    let rows = prepare_etf_nav(
        &RawCache::new(store.raw_dir()),
        &store.read_security_info()?,
        cutoff,
        &store.read_trading_calendar()?,
    )?;
    store.publish_etf_nav(&rows)?;
    Ok(rows)
}
