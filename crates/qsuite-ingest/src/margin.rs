use qsuite_core::{
    Decimal, MarginTrading, PRICE_SCALE, SecurityId, SecurityType, TradeDate, TradingCalendar,
};
use qsuite_store::{DataStore, Manifest};

use crate::tushare::{DailyEndpoint, FetchOptions, FetchProgress, TushareClient};
use crate::tushare_build::{DailyBuild, Row, Warnings};
use crate::{AuditLog, IngestError, RawCache};

const ENDPOINT: DailyEndpoint = DailyEndpoint {
    name: "margin_detail",
    fields: "ts_code,trade_date,rzye,rzmre,rzche,rqye,rqyl,rqmcl,rqchl",
    start: (2010, 3, 31),
    delayed: true,
};

pub fn fetch(
    client: &mut TushareClient,
    cache: &RawCache,
    calendar: &TradingCalendar,
    options: FetchOptions,
    audit: &mut AuditLog,
    progress: impl FnMut(FetchProgress),
) -> Result<(), IngestError> {
    ENDPOINT.fetch(client, cache, calendar, options, audit, progress)
}

pub fn stage(
    store: &DataStore,
    session: &mut qsuite_store::PublishSession<'_>,
    manifest: &mut Manifest,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<(), IngestError> {
    daily_build().stage(store, session, manifest, cutoff, audit)
}

pub fn build(
    store: &DataStore,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<Manifest, IngestError> {
    daily_build().build(store, cutoff, audit)
}

fn daily_build() -> DailyBuild<MarginTrading> {
    DailyBuild {
        endpoint: ENDPOINT,
        security_types: &[SecurityType::Stock, SecurityType::Etf],
        entry: |manifest| &mut manifest.tables.margin_trading,
        read_year: DataStore::read_margin_trading_year,
        trade_date: |row| row.trade_date,
        stage: DataStore::stage_margin_trading,
        convert: |id, date, row, warnings| Some(convert(id, date, row, warnings)),
    }
}

fn convert(
    security_id: SecurityId,
    trade_date: TradeDate,
    row: Row<'_>,
    warnings: &mut Warnings,
) -> MarginTrading {
    let mut amount =
        |field, required| warnings.decimal(row, field, PRICE_SCALE, Decimal::ONE, true, required);
    MarginTrading {
        security_id,
        trade_date,
        margin_balance: amount("rzye", true).unwrap_or_default(),
        margin_buy: amount("rzmre", true).unwrap_or_default(),
        margin_repay: amount("rzche", false),
        short_balance: amount("rqye", false),
        short_volume: warnings
            .shares(row, "rqyl", 1, true, true)
            .unwrap_or_default(),
        short_sell_volume: warnings
            .shares(row, "rqmcl", 1, true, true)
            .unwrap_or_default(),
        short_repay_volume: warnings.shares(row, "rqchl", 1, true, false),
    }
}
