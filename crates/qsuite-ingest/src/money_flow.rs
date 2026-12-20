use qsuite_core::{
    Decimal, MoneyFlow, PRICE_SCALE, SecurityId, SecurityType, TradeDate, TradingCalendar,
};
use qsuite_store::{DataStore, Manifest};

use crate::tushare::{DailyEndpoint, FetchOptions, FetchProgress, TushareClient};
use crate::tushare_build::{DailyBuild, Row, Warnings};
use crate::{AuditLog, IngestError, RawCache};

const ENDPOINT: DailyEndpoint = DailyEndpoint {
    name: "moneyflow",
    fields: "ts_code,trade_date,buy_sm_vol,buy_sm_amount,sell_sm_vol,sell_sm_amount,buy_md_vol,buy_md_amount,sell_md_vol,sell_md_amount,buy_lg_vol,buy_lg_amount,sell_lg_vol,sell_lg_amount,buy_elg_vol,buy_elg_amount,sell_elg_vol,sell_elg_amount,net_mf_vol,net_mf_amount",
    start: (2010, 1, 4),
    delayed: false,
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

fn daily_build() -> DailyBuild<MoneyFlow> {
    DailyBuild {
        endpoint: ENDPOINT,
        security_types: &[SecurityType::Stock],
        entry: |manifest| &mut manifest.tables.money_flow,
        read_year: DataStore::read_money_flow_year,
        trade_date: |row| row.trade_date,
        stage: DataStore::stage_money_flow,
        convert: |id, date, row, warnings| Some(convert(id, date, row, warnings)),
    }
}

fn convert(
    security_id: SecurityId,
    trade_date: TradeDate,
    row: Row<'_>,
    warnings: &mut Warnings,
) -> MoneyFlow {
    let volume = |warnings: &mut Warnings, field, nonnegative| {
        warnings
            .shares(row, field, 100, nonnegative, true)
            .unwrap_or_default()
    };
    let amount = |warnings: &mut Warnings, field, nonnegative| {
        warnings
            .decimal(
                row,
                field,
                PRICE_SCALE,
                Decimal::from(10_000),
                nonnegative,
                true,
            )
            .unwrap_or_default()
    };
    MoneyFlow {
        security_id,
        trade_date,
        buy_sm_vol: volume(warnings, "buy_sm_vol", true),
        buy_sm_amount: amount(warnings, "buy_sm_amount", true),
        sell_sm_vol: volume(warnings, "sell_sm_vol", true),
        sell_sm_amount: amount(warnings, "sell_sm_amount", true),
        buy_md_vol: volume(warnings, "buy_md_vol", true),
        buy_md_amount: amount(warnings, "buy_md_amount", true),
        sell_md_vol: volume(warnings, "sell_md_vol", true),
        sell_md_amount: amount(warnings, "sell_md_amount", true),
        buy_lg_vol: volume(warnings, "buy_lg_vol", true),
        buy_lg_amount: amount(warnings, "buy_lg_amount", true),
        sell_lg_vol: volume(warnings, "sell_lg_vol", true),
        sell_lg_amount: amount(warnings, "sell_lg_amount", true),
        buy_elg_vol: volume(warnings, "buy_elg_vol", true),
        buy_elg_amount: amount(warnings, "buy_elg_amount", true),
        sell_elg_vol: volume(warnings, "sell_elg_vol", true),
        sell_elg_amount: amount(warnings, "sell_elg_amount", true),
        net_mf_vol: volume(warnings, "net_mf_vol", false),
        net_mf_amount: amount(warnings, "net_mf_amount", false),
    }
}
