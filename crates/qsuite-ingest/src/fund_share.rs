use qsuite_core::{FundShare, SecurityType, TradeDate, TradingCalendar};
use qsuite_store::{DataStore, Manifest};

use crate::tushare::{DailyEndpoint, FetchOptions, FetchProgress, TushareClient};
use crate::tushare_build::DailyBuild;
use crate::{AuditLog, IngestError, RawCache};

const ENDPOINT: DailyEndpoint = DailyEndpoint {
    name: "fund_share",
    fields: "ts_code,trade_date,fd_share,fund_type,market",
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

fn daily_build() -> DailyBuild<FundShare> {
    DailyBuild {
        endpoint: ENDPOINT,
        security_types: &[SecurityType::Etf],
        entry: |manifest| &mut manifest.tables.fund_share,
        read_year: DataStore::read_fund_share_year,
        trade_date: |row| row.trade_date,
        stage: DataStore::stage_fund_share,
        convert: |security_id, trade_date, row, warnings| {
            Some(FundShare {
                security_id,
                trade_date,
                fund_share: warnings.shares(row, "fd_share", 10_000, true, true)?,
            })
        },
    }
}
