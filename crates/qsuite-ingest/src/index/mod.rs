mod baostock;
mod constituent;
mod constituent_sources;
pub use baostock::*;
pub use constituent::*;
pub use constituent_sources::*;
mod daily_bar;
mod tushare_daily;
pub use tushare_daily::fetch_tushare_index_daily;
pub(crate) mod parsers;
pub mod registry;
pub use daily_bar::*;
pub use parsers::*;
pub use registry::*;

use crate::{HttpClient, IngestError, RawCache, SOHU_HOST, TENCENT_HOST};
use qsuite_core::{Exchange, SecurityId, TradeDate};

pub const CSINDEX_HOST: &str = "www.csindex.com.cn";
pub const CSINDEX_REFERER: &str = "https://www.csindex.com.cn/";
pub const CSINDEX_MIN_INTERVAL_MS: u64 = 500;
pub const CSINDEX_PRE_LAUNCH_DAYS: i64 = 10;
pub const CSINDEX_CHUNK_YEARS: i32 = 5;
pub const EASTMONEY_KLINE_HOST: &str = "push2his.eastmoney.com";
pub const EASTMONEY_REFERER: &str = "https://quote.eastmoney.com/";
const ENTITY: &str = "IndexDailyBar";

fn invalid(detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: ENTITY.into(),
        detail: detail.into(),
    }
}

pub fn index_csindex_rel(index_id: SecurityId) -> String {
    format!("index/{index_id}/daily_bar/csindex.json")
}
pub fn index_csindex_chunk_rel(index_id: SecurityId, start_year: i32, end_year: i32) -> String {
    format!("index/{index_id}/daily_bar/csindex/{start_year:04}_{end_year:04}.json")
}
pub fn csindex_chunk_ranges(list_date: TradeDate, cutoff_date: TradeDate) -> Vec<(i32, i32)> {
    if cutoff_date < list_date {
        return Vec::new();
    }
    let last_year = cutoff_date.year();
    (list_date.year()..=last_year)
        .step_by(CSINDEX_CHUNK_YEARS as usize)
        .map(|start| (start, (start + CSINDEX_CHUNK_YEARS - 1).min(last_year)))
        .collect()
}
pub fn index_eastmoney_rel(index_id: SecurityId) -> String {
    format!("index/{index_id}/daily_bar/eastmoney.json")
}
pub fn index_sohu_year_rel(index_id: SecurityId, year: i32) -> String {
    format!("index/{index_id}/daily_bar/sohu/{year:04}.json")
}
pub fn index_tencent_year_rel(index_id: SecurityId, year: i32) -> String {
    format!("index/{index_id}/daily_bar/tencent/{year:04}.json")
}
pub fn csindex_daily_url(code: &str, start_yyyymmdd: &str, end_yyyymmdd: &str) -> String {
    format!(
        "https://{CSINDEX_HOST}/csindex-home/perf/index-perf?indexCode={code}&startDate={start_yyyymmdd}&endDate={end_yyyymmdd}"
    )
}
pub fn eastmoney_index_daily_url(
    index_id: SecurityId,
    start_yyyymmdd: &str,
    end_yyyymmdd: &str,
) -> String {
    let market = i32::from(index_id.exchange() == Exchange::Sse);
    let code = index_id.code();
    format!(
        "https://{EASTMONEY_KLINE_HOST}/api/qt/stock/kline/get?secid={market}.{code}&fields1=f1,f2,f3,f4,f5,f6&fields2=f51,f52,f53,f54,f55,f56,f57&klt=101&fqt=0&beg={start_yyyymmdd}&end={end_yyyymmdd}"
    )
}

fn primary_daily_source(id: SecurityId) -> IndexDailySource {
    broad_index_spec(id).map_or(IndexDailySource::CsIndex, |spec| spec.daily_source)
}
pub fn sohu_index_year_url(code: &str, year: i32, end_yyyymmdd: &str) -> String {
    format!("https://{SOHU_HOST}/hisHq?code=zs_{code}&start={year:04}0101&end={end_yyyymmdd}")
}
pub(crate) fn tencent_symbol(id: SecurityId) -> String {
    let prefix = if id.exchange() == Exchange::Sse {
        "sh"
    } else {
        "sz"
    };
    format!("{prefix}{}", id.code())
}
pub fn tencent_index_year_url(index_id: SecurityId, year: i32, end_date: TradeDate) -> String {
    let symbol = tencent_symbol(index_id);
    format!(
        "https://{TENCENT_HOST}/ifzqgtimg/appstock/app/fqkline/get?param={symbol},day,{year:04}-01-01,{end_date},320,"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexDailyBarFetchProgress<'a> {
    pub stage: &'static str,
    pub index: usize,
    pub total: usize,
    pub rel_path: &'a str,
    pub skipped: bool,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexDailyBarFetchReport {
    pub fetched: usize,
    pub skipped_cached: usize,
}

pub fn fetch_index_daily_bar_raw(
    client: &HttpClient,
    cache: &RawCache,
    index_id: SecurityId,
    list_date: TradeDate,
    cutoff_date: TradeDate,
    force: bool,
) -> Result<IndexDailyBarFetchReport, IngestError> {
    fetch_index_daily_bar_raw_with_progress(
        client,
        cache,
        index_id,
        list_date,
        cutoff_date,
        force,
        |_| {},
    )
}

pub fn fetch_index_daily_bar_raw_with_progress(
    client: &HttpClient,
    cache: &RawCache,
    index_id: SecurityId,
    list_date: TradeDate,
    cutoff_date: TradeDate,
    force: bool,
    mut on_progress: impl FnMut(IndexDailyBarFetchProgress<'_>),
) -> Result<IndexDailyBarFetchReport, IngestError> {
    if cutoff_date < list_date {
        return Err(invalid("cutoff before list date"));
    }
    let primary = primary_daily_source(index_id);
    let chunks = match primary {
        IndexDailySource::CsIndex | IndexDailySource::CsIndexOnly => {
            csindex_chunk_ranges(list_date, cutoff_date)
        }
        IndexDailySource::EastMoney => Vec::new(),
        IndexDailySource::Tushare => return Err(invalid("index_daily requires TushareClient")),
    };
    let years = list_date.year()..=cutoff_date.year();
    let total = match primary {
        IndexDailySource::CsIndexOnly => chunks.len().max(1),
        _ => chunks.len().max(1) + 2 * years.clone().count(),
    };
    let mut report = IndexDailyBarFetchReport::default();
    let mut fetch = |stage,
                     rel: String,
                     url: String,
                     end: Option<TradeDate>,
                     referer: Option<&str>|
     -> Result<(), IngestError> {
        let cached = match end {
            None => cache.is_fresh_on(&rel, cutoff_date, force),
            Some(end) => cache.should_skip_frozen(&rel, end, cutoff_date, force),
        };
        let skipped = cached && cache.read_meta(&rel)?.url == url;
        on_progress(IndexDailyBarFetchProgress {
            stage,
            index: report.fetched + report.skipped_cached + 1,
            total,
            rel_path: &rel,
            skipped,
        });
        if skipped {
            report.skipped_cached += 1;
        } else {
            let header = referer.map(|value| ("Referer", value));
            let resp = client.get_bytes(&url, header.as_slice())?;
            cache.write(&rel, &url, resp.status, &resp.body)?;
            report.fetched += 1;
        }
        Ok(())
    };
    let compact = |d: TradeDate| d.as_naive_date().format("%Y%m%d").to_string();
    let code = index_id.code();
    match primary {
        IndexDailySource::Tushare => unreachable!(),
        IndexDailySource::CsIndex | IndexDailySource::CsIndexOnly => {
            let mut pre_launch = list_date;
            for _ in 0..CSINDEX_PRE_LAUNCH_DAYS {
                pre_launch = pre_launch.prev_day()?;
            }
            for (start_year, end_year) in chunks {
                let start = if start_year == list_date.year() {
                    pre_launch
                } else {
                    TradeDate::from_ymd(start_year, 1, 1)?
                };
                let end = TradeDate::from_ymd(end_year, 12, 31)?;
                fetch(
                    "csindex",
                    index_csindex_chunk_rel(index_id, start_year, end_year),
                    csindex_daily_url(code, &compact(start), &compact(end.min(cutoff_date))),
                    (end_year < cutoff_date.year()).then_some(end),
                    Some(CSINDEX_REFERER),
                )?;
            }
        }
        IndexDailySource::EastMoney => fetch(
            "eastmoney",
            index_eastmoney_rel(index_id),
            eastmoney_index_daily_url(index_id, &compact(list_date), &compact(cutoff_date)),
            None,
            Some(EASTMONEY_REFERER),
        )?,
    }
    if primary == IndexDailySource::CsIndexOnly {
        return Ok(report);
    }
    for year in years {
        let end = TradeDate::from_ymd(year, 12, 31)?;
        let until = end.min(cutoff_date);
        fetch(
            "sohu",
            index_sohu_year_rel(index_id, year),
            sohu_index_year_url(code, year, &compact(until)),
            Some(end),
            None,
        )?;
        fetch(
            "tencent",
            index_tencent_year_rel(index_id, year),
            tencent_index_year_url(index_id, year, until),
            Some(end),
            None,
        )?;
    }
    Ok(report)
}
