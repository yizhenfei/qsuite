use std::collections::{BTreeMap, HashSet};

use chrono::Utc;
use qsuite_core::{Decimal, Express, Forecast, PRICE_SCALE, RATIO_SCALE, SecurityId, TradeDate};
use qsuite_store::{DataStore, Manifest};
use serde_json::{Map, json};

use crate::tushare::{
    FetchOptions, FetchProgress, FetchSlice, TushareClient, compact_date, fetch_slices,
};
use crate::tushare_build::{Row, Warnings, announcement_date, read_stock_rows, securities};
use crate::{AuditLog, IngestError, RawCache};

const QUARTERS: [(u8, u8); 4] = [(3, 31), (6, 30), (9, 30), (12, 31)];
const FORECAST: (&str, &str) = (
    "forecast_vip",
    "ts_code,ann_date,end_date,type,p_change_min,p_change_max,net_profit_min,net_profit_max,last_parent_net,first_ann_date,update_flag",
);
const EXPRESS: (&str, &str) = (
    "express_vip",
    "ts_code,ann_date,end_date,revenue,operate_profit,total_profit,n_income,total_assets,total_hldr_eqy_exc_min_int,diluted_eps,diluted_roe,bps,update_flag",
);

fn periods(cutoff: TradeDate) -> impl Iterator<Item = TradeDate> {
    (2005..=cutoff.year())
        .flat_map(|year| {
            QUARTERS.map(|(month, day)| TradeDate::from_ymd(year, month, day).unwrap())
        })
        .take_while(move |&date| date <= cutoff)
}

fn key(api: &str, period: TradeDate) -> String {
    format!("{api}/{}", compact_date(period))
}

pub fn fetch(
    client: &mut TushareClient,
    cache: &RawCache,
    options: FetchOptions,
    progress: impl FnMut(FetchProgress),
) -> Result<(), IngestError> {
    let periods: Vec<_> = periods(options.cutoff).collect();
    let slices = periods.iter().enumerate().flat_map(|(idx, &period)| {
        let frozen = idx + 6 < periods.len()
            && options.cutoff.days_since_epoch() - period.days_since_epoch() > 540;
        [FORECAST, EXPRESS].map(|(api, fields)| FetchSlice {
            key: key(api, period),
            api,
            fields,
            params: Map::from_iter([("period".into(), json!(compact_date(period)))]),
            date: period,
            frozen,
        })
    });
    fetch_slices(client, cache, options, slices.collect(), progress)
}

pub fn stage(
    store: &DataStore,
    session: &mut qsuite_store::PublishSession<'_>,
    manifest: &mut Manifest,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<(), IngestError> {
    let (calendar, refs) = session.table_references(manifest)?;
    let stocks = securities(&refs, false);
    let cutoff = cutoff.min(manifest.latest_trade_date()?);
    let cache = RawCache::new(store.raw_dir());
    let forecasts = prepare(&cache, &stocks, cutoff, audit, FORECAST.0, forecast);
    DataStore::stage_forecast(session, manifest, &calendar, &refs, &forecasts?)?;
    let expresses = prepare(&cache, &stocks, cutoff, audit, EXPRESS.0, express);
    DataStore::stage_express(session, manifest, &calendar, &refs, &expresses?)?;
    Ok(())
}

pub fn build(
    store: &DataStore,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<Manifest, IngestError> {
    let mut session = store.begin_publish()?;
    let mut manifest = store.read_manifest()?;
    stage(store, &mut session, &mut manifest, cutoff, audit)?;
    manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    Ok(session.commit(manifest)?)
}

fn prepare<T>(
    cache: &RawCache,
    stocks: &HashSet<SecurityId>,
    cutoff: TradeDate,
    audit: &mut AuditLog,
    api: &str,
    convert: fn(SecurityId, TradeDate, TradeDate, i32, Row<'_>, &mut Warnings) -> T,
) -> Result<Vec<T>, IngestError> {
    let mut rows = BTreeMap::<_, (i32, T)>::new();
    for period in periods(cutoff) {
        read_stock_rows(cache, &key(api, period), stocks, |id, row| {
            if row.date("end_date") != Some(period) {
                return Ok(());
            }
            let audit_key = format!("{id}/{period}");
            let Some(ann_date) = announcement_date(row, cutoff, None, audit, api, &audit_key)?
            else {
                return Ok(());
            };
            let flag = i32::from(row.int("update_flag") == Some(1));
            let mut warnings = Warnings::default();
            let converted = convert(id, period, ann_date, flag, row, &mut warnings);
            warnings.record(audit, api, format!("{audit_key}/{ann_date}"))?;
            let pk = (id, period, ann_date);
            if rows.get(&pk).is_none_or(|(current, _)| flag >= *current) {
                rows.insert(pk, (flag, converted));
            }
            Ok(())
        })?;
    }
    Ok(rows.into_values().map(|(_, row)| row).collect())
}

fn forecast(
    security_id: SecurityId,
    end_date: TradeDate,
    ann_date: TradeDate,
    update_flag: i32,
    row: Row<'_>,
    warnings: &mut Warnings,
) -> Forecast {
    let p_change_min = percent(warnings, row, "p_change_min");
    let p_change_max = percent(warnings, row, "p_change_max");
    let mut amount =
        |field| warnings.decimal(row, field, PRICE_SCALE, Decimal::from(10_000), false, false);
    Forecast {
        security_id,
        end_date,
        ann_date,
        first_ann_date: row.date("first_ann_date"),
        forecast_type: row.text("type").unwrap_or_default().to_owned(),
        p_change_min,
        p_change_max,
        net_profit_min: amount("net_profit_min"),
        net_profit_max: amount("net_profit_max"),
        last_parent_net: amount("last_parent_net"),
        update_flag,
    }
}

fn express(
    security_id: SecurityId,
    end_date: TradeDate,
    ann_date: TradeDate,
    update_flag: i32,
    row: Row<'_>,
    warnings: &mut Warnings,
) -> Express {
    let diluted_roe = percent(warnings, row, "diluted_roe");
    let mut amount = |field| warnings.decimal(row, field, PRICE_SCALE, Decimal::ONE, false, false);
    Express {
        security_id,
        end_date,
        ann_date,
        revenue: amount("revenue"),
        operate_profit: amount("operate_profit"),
        total_profit: amount("total_profit"),
        n_income: amount("n_income"),
        total_assets: amount("total_assets"),
        equity_attr_p: amount("total_hldr_eqy_exc_min_int"),
        diluted_eps: amount("diluted_eps"),
        bps: amount("bps"),
        diluted_roe,
        update_flag,
    }
}

fn percent(warnings: &mut Warnings, row: Row<'_>, field: &'static str) -> Option<Decimal> {
    warnings.decimal(row, field, RATIO_SCALE, Decimal::new(1, 2), false, false)
}
