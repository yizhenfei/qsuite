mod parsers;
mod sina;

use std::collections::{BTreeMap, BTreeSet};

use qsuite_core::{CALENDAR_START_DATE, TradeDate, TradingCalendar};
use qsuite_store::{DataStore, Manifest, validate_trading_calendar};

use crate::audit::{AuditEvent, AuditLog};
use crate::error::IngestError;
use crate::http::HttpClient;
use crate::quorum::{QuorumPolicy, SourceVote, resolve_quorum};
use crate::raw_cache::RawCache;

pub use parsers::{parse_sohu_dates, parse_szse_month, parse_tencent_dates};
pub use sina::decode_sina_calendar;

pub const SINA_CALENDAR_URL: &str = "https://finance.sina.com.cn/realstock/company/klc_td_sh.txt";
pub const SINA_CALENDAR_REL: &str = "calendar/sina_klc_td_sh.txt";
pub const SZSE_CALENDAR_START_YEAR: i32 = 2005;
pub const SOHU_HOST: &str = "q.stock.sohu.com";
pub const SOHU_MIN_INTERVAL_MS: u64 = 600;
pub const TENCENT_HOST: &str = "proxy.finance.qq.com";
pub const TENCENT_MIN_INTERVAL_MS: u64 = 2000;
const SINA_SEGMENT_COUNT: usize = 1;
const YEARLY_SOURCE_COUNT: usize = 2;
const TENCENT_MAX_BARS_PER_YEAR: u32 = 320;
const MONTHS_PER_YEAR: u8 = 12;
const DEC_LAST_DAY: u8 = 31;
const SRC_SINA: &str = "sina";
const SRC_SOHU: &str = "sohu";
const SRC_TENCENT: &str = "tencent";
const ENTITY_CALENDAR: &str = "TradingCalendar";

/// Progress update emitted for each segment processed during calendar fetching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CalendarFetchProgress<'a> {
    pub index: usize,
    pub total: usize,
    pub rel_path: &'a str,
    pub skipped_frozen: bool,
}

/// Summary of `TradingCalendar` raw source fetches and skipped frozen segments.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CalendarFetchReport {
    pub fetched: usize,
    pub skipped_frozen: usize,
}

fn ensure_valid_cutoff(cutoff_date: TradeDate) -> Result<(), IngestError> {
    if cutoff_date < CALENDAR_START_DATE {
        return Err(IngestError::Parse {
            source: ENTITY_CALENDAR.into(),
            detail: format!("cutoff_date {cutoff_date} precedes {CALENDAR_START_DATE}"),
        });
    }
    Ok(())
}

fn sohu_year_rel(year: i32) -> String {
    format!("calendar/sohu_000001_sh/{year:04}.json")
}

fn tencent_year_rel(year: i32) -> String {
    format!("calendar/tencent_000001_sh/{year:04}.json")
}

fn szse_month_rel(year: i32, month: u8) -> String {
    format!("calendar/szse_month/{year:04}-{month:02}.json")
}

fn szse_months(cutoff_date: TradeDate) -> impl Iterator<Item = (i32, u8)> {
    (SZSE_CALENDAR_START_YEAR..=cutoff_date.year()).flat_map(move |year| {
        let max_month = if year == cutoff_date.year() {
            cutoff_date.month()
        } else {
            MONTHS_PER_YEAR
        };
        (1..=max_month).map(move |m| (year, m))
    })
}

fn month_end_date(year: i32, month: u8) -> Result<TradeDate, IngestError> {
    let next_start = if month == MONTHS_PER_YEAR {
        TradeDate::from_ymd(year + 1, 1, 1)?
    } else {
        TradeDate::from_ymd(year, month + 1, 1)?
    };
    Ok(next_start.prev_day()?)
}

struct FetchContext<'a, F> {
    client: &'a HttpClient,
    cache: &'a RawCache,
    force: bool,
    index: usize,
    total: usize,
    report: CalendarFetchReport,
    on_progress: F,
}

impl<F: FnMut(CalendarFetchProgress<'_>)> FetchContext<'_, F> {
    fn fetch_segment(
        &mut self,
        rel: &str,
        url: &str,
        segment_end: TradeDate,
        cutoff_date: TradeDate,
        reuse_same_day: bool,
    ) -> Result<(), IngestError> {
        self.index += 1;
        let skipped_frozen =
            self.cache
                .should_skip_frozen(rel, segment_end, cutoff_date, self.force)
                || (reuse_same_day && self.cache.is_fresh_on(rel, cutoff_date, self.force));
        (self.on_progress)(CalendarFetchProgress {
            index: self.index,
            total: self.total,
            rel_path: rel,
            skipped_frozen,
        });
        if skipped_frozen {
            self.report.skipped_frozen += 1;
            return Ok(());
        }
        let resp = self.client.get_bytes(url, &[])?;
        self.cache.write(rel, url, resp.status, &resp.body)?;
        self.report.fetched += 1;
        Ok(())
    }
}

/// Fetches raw `TradingCalendar` payloads into `<data_root>/raw/calendar/`.
pub fn fetch_calendar_raw(
    client: &HttpClient,
    cache: &RawCache,
    cutoff_date: TradeDate,
    force: bool,
) -> Result<CalendarFetchReport, IngestError> {
    fetch_calendar_raw_with_progress(client, cache, cutoff_date, force, |_| {})
}

/// Fetches raw `TradingCalendar` payloads while reporting per-segment progress.
pub fn fetch_calendar_raw_with_progress<F>(
    client: &HttpClient,
    cache: &RawCache,
    cutoff_date: TradeDate,
    force: bool,
    on_progress: F,
) -> Result<CalendarFetchReport, IngestError>
where
    F: FnMut(CalendarFetchProgress<'_>),
{
    ensure_valid_cutoff(cutoff_date)?;
    let years = (cutoff_date.year() - CALENDAR_START_DATE.year() + 1) as usize;
    let total = SINA_SEGMENT_COUNT + YEARLY_SOURCE_COUNT * years + szse_months(cutoff_date).count();
    let mut ctx = FetchContext {
        client,
        cache,
        force,
        index: 0,
        total,
        report: CalendarFetchReport::default(),
        on_progress,
    };
    ctx.fetch_segment(
        SINA_CALENDAR_REL,
        SINA_CALENDAR_URL,
        cutoff_date,
        cutoff_date.next_day()?,
        false,
    )?;

    for year in CALENDAR_START_DATE.year()..=cutoff_date.year() {
        let year_end = TradeDate::from_ymd(year, MONTHS_PER_YEAR, DEC_LAST_DAY)?;
        let sohu_url = format!(
            "https://q.stock.sohu.com/hisHq?code=zs_000001&start={year:04}0101&end={year:04}1231"
        );
        ctx.fetch_segment(
            &sohu_year_rel(year),
            &sohu_url,
            year_end,
            cutoff_date,
            false,
        )?;
        let tx_url = format!(
            "https://{TENCENT_HOST}/ifzqgtimg/appstock/app/fqkline/get?param=sh000001,day,{year:04}-01-01,{year:04}-12-31,{TENCENT_MAX_BARS_PER_YEAR},"
        );
        ctx.fetch_segment(
            &tencent_year_rel(year),
            &tx_url,
            year_end,
            cutoff_date,
            false,
        )?;
    }

    for (year, month) in szse_months(cutoff_date) {
        let url = format!(
            "http://www.szse.cn/api/report/exchange/onepersistenthour/monthList?month={year:04}-{month:02}"
        );
        ctx.fetch_segment(
            &szse_month_rel(year, month),
            &url,
            month_end_date(year, month)?,
            cutoff_date,
            true,
        )?;
    }
    Ok(ctx.report)
}

/// Reconciles 3 primary date sets over `[1990-12-19, cutoff_date]` and cross-checks SZSE (`2005+`).
pub fn reconcile_calendar(
    sina: &BTreeSet<TradeDate>,
    sohu: &BTreeSet<TradeDate>,
    tencent: &BTreeSet<TradeDate>,
    szse: Option<&BTreeMap<TradeDate, bool>>,
    cutoff_date: TradeDate,
    mut audit: Option<&mut AuditLog>,
) -> Result<TradingCalendar, IngestError> {
    ensure_valid_cutoff(cutoff_date)?;
    let mut candidates = BTreeSet::new();
    for &d in sina.iter().chain(sohu.iter()).chain(tencent.iter()) {
        if d >= CALENDAR_START_DATE && d <= cutoff_date {
            candidates.insert(d);
        }
    }
    if let Some(szse_map) = szse {
        for (&d, &is_open) in szse_map {
            if is_open && d >= CALENDAR_START_DATE && d <= cutoff_date {
                candidates.insert(d);
            }
        }
    }

    let mut open_dates = Vec::with_capacity(candidates.len());
    for date in candidates {
        let key = date.to_string();
        let votes = [(SRC_SINA, sina), (SRC_SOHU, sohu), (SRC_TENCENT, tencent)]
            .into_iter()
            .map(|(s, set)| SourceVote {
                source: s.into(),
                value: set.contains(&date),
            })
            .collect();
        let is_open = resolve_quorum(
            ENTITY_CALENDAR,
            &key,
            votes,
            QuorumPolicy::StrictQuorum2Of3,
            None,
            audit.as_deref_mut(),
        )?
        .into_value();

        if let Some(szse_map) = szse
            && date.year() >= SZSE_CALENDAR_START_YEAR
        {
            let mismatch = match szse_map.get(&date) {
                Some(&szse_open) if szse_open != is_open => Some(format!(
                    "szse official ({szse_open}) disagrees with 3-source quorum ({is_open})"
                )),
                None => Some("missing date in szse official monthly calendar".to_owned()),
                Some(_) => None,
            };
            if let Some(detail) = mismatch {
                if let Some(log) = audit.as_deref_mut() {
                    let _ = log.record(AuditEvent::QuorumError {
                        entity: ENTITY_CALENDAR.into(),
                        key: key.clone(),
                        detail: detail.clone(),
                    });
                }
                return Err(IngestError::QuorumFailed {
                    entity: ENTITY_CALENDAR.into(),
                    key,
                    detail,
                });
            }
        }

        if is_open {
            open_dates.push(date);
        }
    }

    let calendar = TradingCalendar::new(open_dates)?;
    validate_trading_calendar(&calendar)?;
    Ok(calendar)
}

/// Offline builds and atomically publishes `TradingCalendar` from verified `raw/calendar/` caches.
pub fn build_calendar(
    store: &DataStore,
    cutoff_date: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<(TradingCalendar, Manifest), IngestError> {
    let calendar = prepare_calendar(store, cutoff_date, audit)?;
    let manifest = store.publish_trading_calendar(&calendar)?;
    Ok((calendar, manifest))
}

pub fn prepare_calendar(
    store: &DataStore,
    cutoff_date: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<TradingCalendar, IngestError> {
    ensure_valid_cutoff(cutoff_date)?;
    let cache = RawCache::new(store.raw_dir());
    let (sina_bytes, _) = cache.read_verified(SINA_CALENDAR_REL)?;
    let sina_dates = decode_sina_calendar(&sina_bytes)?;

    let mut sohu_dates = BTreeSet::new();
    let mut tencent_dates = BTreeSet::new();
    for year in CALENDAR_START_DATE.year()..=cutoff_date.year() {
        let (sb, _) = cache.read_verified(&sohu_year_rel(year))?;
        sohu_dates.extend(parse_sohu_dates(&sb)?);
        let (tb, _) = cache.read_verified(&tencent_year_rel(year))?;
        tencent_dates.extend(parse_tencent_dates(&tb)?);
    }

    let mut szse_map = BTreeMap::new();
    for (year, month) in szse_months(cutoff_date) {
        let (mb, _) = cache.read_verified(&szse_month_rel(year, month))?;
        szse_map.extend(parse_szse_month(&mb)?);
    }
    let szse_opt = (!szse_map.is_empty()).then_some(&szse_map);

    reconcile_calendar(
        &sina_dates,
        &sohu_dates,
        &tencent_dates,
        szse_opt,
        cutoff_date,
        audit,
    )
}
