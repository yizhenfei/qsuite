use qsuite_core::{
    DailyBasic, Decimal, PRICE_SCALE, RATIO_SCALE, SecurityId, SecurityType, TradeDate,
    TradingCalendar,
};
use qsuite_store::{DataStore, Manifest};

use crate::tushare::{DailyEndpoint, FetchOptions, FetchProgress, TushareClient};
use crate::tushare_build::{DailyBuild, Row, Warnings};
use crate::{AuditLog, IngestError, RawCache};

const ENDPOINT: DailyEndpoint = DailyEndpoint {
    name: "daily_basic",
    fields: "ts_code,trade_date,turnover_rate,turnover_rate_f,pe,pe_ttm,pb,ps,ps_ttm,dv_ratio,dv_ttm,free_share",
    start: (2005, 1, 4),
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

fn daily_build() -> DailyBuild<DailyBasic> {
    DailyBuild {
        endpoint: ENDPOINT,
        security_types: &[SecurityType::Stock],
        entry: |manifest| &mut manifest.tables.daily_basic,
        read_year: DataStore::read_daily_basic_year,
        trade_date: |row| row.trade_date,
        stage: DataStore::stage_daily_basic,
        convert: |id, date, row, warnings| Some(convert(id, date, row, warnings)),
    }
}

fn convert(
    security_id: SecurityId,
    trade_date: TradeDate,
    row: Row<'_>,
    warnings: &mut Warnings,
) -> DailyBasic {
    let mut ratio =
        |field| warnings.decimal(row, field, RATIO_SCALE, Decimal::new(1, 2), true, false);
    let (turnover_rate, turnover_rate_f, dv_ratio, dv_ttm) = (
        ratio("turnover_rate"),
        ratio("turnover_rate_f"),
        ratio("dv_ratio"),
        ratio("dv_ttm"),
    );
    let mut multiple = |field, nonnegative| {
        warnings.decimal(row, field, PRICE_SCALE, Decimal::ONE, nonnegative, false)
    };
    DailyBasic {
        security_id,
        trade_date,
        turnover_rate,
        turnover_rate_f,
        pe: multiple("pe", true),
        pe_ttm: multiple("pe_ttm", true),
        pb: multiple("pb", true),
        ps: multiple("ps", false),
        ps_ttm: multiple("ps_ttm", false),
        dv_ratio,
        dv_ttm,
        free_share: warnings.shares(row, "free_share", 10_000, true, false),
    }
}
