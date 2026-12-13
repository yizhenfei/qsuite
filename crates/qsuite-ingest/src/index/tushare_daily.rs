use super::*;
use crate::tushare::{
    FetchOptions, FetchProgress, FetchSlice, TushareClient, date_range_params, fetch_slices,
    read_pages,
};
use crate::tushare_build::{Row, Warnings};
use qsuite_core::{IndexDailyBar, PRICE_SCALE, SecurityInfo, TradingCalendar};
use serde_json::json;
use std::collections::BTreeMap;

const API: &str = "index_daily";
const FIELDS: &str = "ts_code,trade_date,pre_close,open,high,low,close,vol,amount";

fn key(id: SecurityId, year: i32) -> String {
    format!("{API}/{}/{year}", id.to_string().replace('.', "_"))
}

pub fn fetch_tushare_index_daily(
    client: &mut TushareClient,
    cache: &RawCache,
    options: FetchOptions,
    progress: impl FnMut(FetchProgress),
) -> Result<(), IngestError> {
    let mut slices = Vec::new();
    for spec in BROAD_INDICES.iter().filter(|s| {
        s.daily_source == IndexDailySource::Tushare && s.list_trade_date() <= options.cutoff
    }) {
        let list = spec.list_trade_date();
        for year in list.year()..=options.cutoff.year() {
            let start = TradeDate::from_ymd(year, 1, 1)?.max(list);
            let end = TradeDate::from_ymd(year, 12, 31)?.min(options.cutoff);
            let mut params = date_range_params(start, end);
            params.insert("ts_code".into(), json!(spec.id));
            slices.push(FetchSlice {
                key: key(spec.security_id(), year),
                api: API,
                fields: FIELDS,
                params,
                date: end,
                frozen: year < options.cutoff.year(),
            });
        }
    }
    fetch_slices(client, cache, options, slices, progress)
}

pub(super) fn read_daily(
    cache: &RawCache,
    sec: &SecurityInfo,
    cutoff: TradeDate,
    calendar: &TradingCalendar,
    existing: Vec<IndexDailyBar>,
) -> Result<Vec<IndexDailyBar>, IngestError> {
    let id = sec.security_id;
    let mut bars = BTreeMap::new();
    for year in sec.list_date.year()..=cutoff.year() {
        read_pages(cache, &key(id, year), |page| {
            for values in &page.items {
                let row = Row {
                    fields: &page.fields,
                    values,
                };
                let date = row
                    .date("trade_date")
                    .ok_or_else(|| invalid(format!("{id}: invalid trade_date")))?;
                if row.security_id() != Some(id) || date.year() != year {
                    return Err(invalid(format!(
                        "unexpected index_daily row for {id}/{year}"
                    )));
                }
                if date < sec.list_date
                    || date > cutoff
                    || !calendar.contains(date)
                    || sec.delist_date.is_some_and(|end| date >= end)
                {
                    continue;
                }
                let bad = |field: &str| invalid(format!("{id}/{date}: invalid {field}"));
                let mut warnings = Warnings::default();
                let mut price = |field| {
                    warnings
                        .decimal(row, field, PRICE_SCALE, 1.into(), true, true)
                        .ok_or_else(|| bad(field))
                };
                let bar = IndexDailyBar::new(
                    id,
                    date,
                    price("pre_close")?,
                    price("open")?,
                    price("high")?,
                    price("low")?,
                    price("close")?,
                    warnings
                        .shares(row, "vol", 100, true, true)
                        .ok_or_else(|| bad("vol"))?,
                    warnings
                        .decimal(row, "amount", PRICE_SCALE, 1000.into(), true, true)
                        .ok_or_else(|| bad("amount"))?,
                )?;
                if bars.insert(date, bar).is_some_and(|old| old != bar) {
                    return Err(bad("duplicate index_daily row"));
                }
            }
            Ok(())
        })?;
    }
    for bar in existing {
        if bar.trade_date > cutoff || !calendar.contains(bar.trade_date) {
            return Err(invalid(format!("would discard {id}/{}", bar.trade_date)));
        }
        bars.entry(bar.trade_date).or_insert(bar);
    }
    Ok(bars.into_values().collect())
}
