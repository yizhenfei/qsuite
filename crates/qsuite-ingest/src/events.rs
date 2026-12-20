use std::collections::{BTreeMap, HashSet};

use chrono::{Datelike, Utc};
use qsuite_core::{
    Decimal, HolderNumber, HolderTrade, PRICE_SCALE, PledgeStat, RATIO_SCALE, Repurchase,
    SecurityId, ShareFloat, TradeDate, TradingCalendar, from_scaled_i64, round_half_up,
    to_scaled_i64,
};
use qsuite_store::{DataStore, Manifest};
use serde_json::{Map, json};

use crate::tushare::{
    FetchOptions, FetchProgress, FetchSlice, TushareClient, compact_date, date_range_params,
    fetch_slices,
};
use crate::tushare_build::{
    Row, Warnings, announcement_date, audit_rule, read_stock_rows, securities,
};
use crate::{AuditLog, IngestError, RawCache};

const SHARE_FLOAT: (&str, &str) = (
    "share_float",
    "ts_code,ann_date,float_date,float_share,float_ratio,holder_name,share_type",
);
const HOLDER_TRADE: (&str, &str) = (
    "stk_holdertrade",
    "ts_code,ann_date,in_de,holder_type,change_vol,change_ratio,avg_price",
);
const REPURCHASE: (&str, &str) = (
    "repurchase",
    "ts_code,ann_date,end_date,proc,vol,amount,high_limit,low_limit",
);
const PLEDGE_STAT: (&str, &str) = (
    "pledge_stat",
    "ts_code,end_date,pledge_count,unrest_pledge,rest_pledge,total_share,pledge_ratio",
);
const HOLDER_NUMBER: (&str, &str) = ("stk_holdernumber", "ts_code,ann_date,end_date,holder_num");

fn monthly(
    (api, fields): (&'static str, &'static str),
    first_year: i32,
    cutoff: TradeDate,
) -> impl Iterator<Item = FetchSlice> {
    (first_year..=cutoff.year())
        .flat_map(|year| (1..=12).map(move |month| (year, month)))
        .take_while(move |&(year, month)| (year, month) <= (cutoff.year(), cutoff.month()))
        .map(move |(year, month)| {
            let start = TradeDate::from_ymd(year, month, 1).unwrap();
            let end = (28..=31)
                .rev()
                .find_map(|day| TradeDate::from_ymd(year, month, day).ok())
                .unwrap();
            FetchSlice {
                key: format!("{api}/{year:04}-{month:02}"),
                api,
                fields,
                params: date_range_params(start, end),
                date: end.min(cutoff),
                frozen: (year, month) < (cutoff.year(), cutoff.month()),
            }
        })
}

fn yearly(cutoff: TradeDate) -> impl Iterator<Item = FetchSlice> {
    let (api, fields) = REPURCHASE;
    (2011..=cutoff.year()).map(move |year| {
        let start = TradeDate::from_ymd(year, 1, 1).unwrap();
        let end = TradeDate::from_ymd(year, 12, 31).unwrap();
        FetchSlice {
            key: format!("{api}/{year}"),
            api,
            fields,
            params: date_range_params(start, end),
            date: end.min(cutoff),
            frozen: year < cutoff.year(),
        }
    })
}

fn weekly(calendar: &TradingCalendar, cutoff: TradeDate) -> impl Iterator<Item = FetchSlice> + '_ {
    let (api, fields) = PLEDGE_STAT;
    let start = TradeDate::from_ymd(2014, 1, 1).unwrap();
    let dates = calendar.dates();
    let first = dates.partition_point(|&date| date < start);
    let end = dates.partition_point(|&date| date <= cutoff);
    let dates = &dates[first.min(end)..end];
    dates
        .iter()
        .copied()
        .enumerate()
        .filter_map(move |(idx, date)| {
            if dates.get(idx + 1).is_some_and(|next| {
                next.as_naive_date().iso_week() == date.as_naive_date().iso_week()
            }) {
                return None;
            }
            Some(FetchSlice {
                key: format!("{api}/{}/{date}", date.year()),
                api,
                fields,
                params: Map::from_iter([("end_date".into(), json!(compact_date(date)))]),
                date,
                frozen: date < cutoff,
            })
        })
}

fn share_float_slices(cutoff: TradeDate) -> Vec<FetchSlice> {
    let (api, fields) = SHARE_FLOAT;
    let mut slices = Vec::new();
    for year in 2006..=cutoff.year() {
        for month in 1..=12 {
            if (year, month) > (cutoff.year(), cutoff.month()) {
                break;
            }
            let last_day = (28..=31)
                .rev()
                .find(|&day| TradeDate::from_ymd(year, month, day).is_ok())
                .unwrap();
            if year < 2020 {
                let start = TradeDate::from_ymd(year, month, 1).unwrap();
                let end = TradeDate::from_ymd(year, month, last_day).unwrap();
                slices.push(FetchSlice {
                    key: format!("{api}/{year:04}-{month:02}"),
                    api,
                    fields,
                    params: date_range_params(start, end),
                    date: end.min(cutoff),
                    frozen: (year, month) < (cutoff.year(), cutoff.month()),
                });
            } else {
                let step = if year < 2024 { 3 } else { 1 };
                let mut day = 1;
                while day <= last_day {
                    let end_day = (day + step - 1).min(last_day);
                    let start = TradeDate::from_ymd(year, month, day).unwrap();
                    if start > cutoff {
                        break;
                    }
                    let end = TradeDate::from_ymd(year, month, end_day).unwrap();
                    slices.push(FetchSlice {
                        key: format!("{api}/{year:04}-{month:02}-d{day:02}"),
                        api,
                        fields,
                        params: date_range_params(start, end),
                        date: end.min(cutoff),
                        frozen: end < cutoff,
                    });
                    day += step;
                }
            }
        }
    }
    slices
}

pub fn fetch(
    client: &mut TushareClient,
    cache: &RawCache,
    calendar: &TradingCalendar,
    options: FetchOptions,
    progress: impl FnMut(FetchProgress),
) -> Result<(), IngestError> {
    let cutoff = options.cutoff;
    let slices = share_float_slices(cutoff)
        .into_iter()
        .chain(monthly(HOLDER_TRADE, 2008, cutoff))
        .chain(yearly(cutoff))
        .chain(weekly(calendar, cutoff))
        .chain(monthly(HOLDER_NUMBER, 2005, cutoff));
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
    let cutoff = cutoff.min(manifest.latest_trade_date()?);
    let source = EventRows {
        cache: &RawCache::new(store.raw_dir()),
        stocks: &securities(&refs, false),
        cutoff,
    };
    let rows = source.share_float(audit)?;
    DataStore::stage_share_float(session, manifest, &calendar, &refs, &rows)?;
    let rows = source.holder_trade(audit)?;
    DataStore::stage_holder_trade(session, manifest, &calendar, &refs, &rows)?;
    let rows = source.repurchase(audit)?;
    DataStore::stage_repurchase(session, manifest, &calendar, &refs, &rows)?;
    let rows = source.pledge_stat(&calendar, audit)?;
    DataStore::stage_pledge_stat(session, manifest, &calendar, &refs, &rows)?;
    let rows = source.holder_number(audit)?;
    DataStore::stage_holder_number(session, manifest, &calendar, &refs, &rows)?;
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

struct EventRows<'a> {
    cache: &'a RawCache,
    stocks: &'a HashSet<SecurityId>,
    cutoff: TradeDate,
}

impl EventRows<'_> {
    fn read(
        &self,
        slices: impl Iterator<Item = FetchSlice>,
        mut consume: impl FnMut(SecurityId, Row<'_>) -> Result<(), IngestError>,
    ) -> Result<(), IngestError> {
        for slice in slices {
            read_stock_rows(self.cache, &slice.key, self.stocks, &mut consume)?;
        }
        Ok(())
    }

    fn share_float(&self, audit: &mut AuditLog) -> Result<Vec<ShareFloat>, IngestError> {
        let api = SHARE_FLOAT.0;
        let mut details = BTreeMap::new();
        self.read(share_float_slices(self.cutoff).into_iter(), |id, row| {
            let Some(float_date) = row.date("float_date") else {
                return Ok(());
            };
            let key = format!("{id}/{float_date}");
            let Some(ann_date) =
                announcement_date(row, self.cutoff, Some(float_date), audit, api, &key)?
            else {
                return Ok(());
            };
            let mut warnings = Warnings::default();
            let shares = warnings.shares(row, "float_share", 1, true, true);
            let ratio = percent(&mut warnings, row, "float_ratio", false);
            warnings.record(audit, api, format!("{key}/{ann_date}"))?;
            if let Some(shares) = shares {
                details.insert(
                    (
                        id,
                        float_date,
                        ann_date,
                        row.text("holder_name").unwrap_or_default().to_owned(),
                        row.text("share_type").unwrap_or_default().to_owned(),
                    ),
                    (shares, ratio),
                );
            }
            Ok(())
        })?;
        let mut totals = BTreeMap::<_, Totals>::new();
        for ((id, float_date, ann_date, _, _), (shares, ratio)) in details {
            totals
                .entry((id, float_date, ann_date))
                .or_default()
                .add(shares, ratio);
        }
        let mut rows = Vec::new();
        for ((security_id, float_date, ann_date), total) in totals {
            let key = format!("{security_id}/{float_date}/{ann_date}");
            if let Some((float_share, float_ratio)) = total.finish(audit, api, &key)? {
                rows.push(ShareFloat {
                    security_id,
                    float_date,
                    ann_date,
                    float_share,
                    float_ratio,
                });
            }
        }
        Ok(rows)
    }

    fn holder_trade(&self, audit: &mut AuditLog) -> Result<Vec<HolderTrade>, IngestError> {
        let api = HOLDER_TRADE.0;
        let mut totals = BTreeMap::<_, HolderTradeTotals>::new();
        self.read(monthly(HOLDER_TRADE, 2008, self.cutoff), |id, row| {
            let Some(ann_date) =
                announcement_date(row, self.cutoff, None, audit, api, &id.to_string())?
            else {
                return Ok(());
            };
            let key = format!("{id}/{ann_date}");
            let in_de = row.text("in_de").unwrap_or_default();
            let holder_type = row.text("holder_type").unwrap_or_default();
            if !matches!(in_de, "IN" | "DE") || !matches!(holder_type, "G" | "P" | "C") {
                return audit_rule(
                    audit,
                    api,
                    &key,
                    "invalid_holder_trade_kind",
                    format!("in_de={in_de:?}, holder_type={holder_type:?}"),
                );
            }
            let mut warnings = Warnings::default();
            let shares = warnings.shares(row, "change_vol", 1, true, true);
            let ratio = percent(&mut warnings, row, "change_ratio", false);
            let price = warnings.convert(row, "avg_price", Decimal::ONE, true, false, |price| {
                to_scaled_i64(round_half_up(price, PRICE_SCALE).ok()?, PRICE_SCALE).ok()?;
                Some(price)
            });
            warnings.record(audit, api, key)?;
            if let Some(shares) = shares {
                let total = totals
                    .entry((id, ann_date, in_de.to_owned(), holder_type.to_owned()))
                    .or_default();
                total.amounts.add(shares, ratio);
                if let Some(price) = price.filter(|_| shares > 0) {
                    total.priced_volume += i128::from(shares);
                    total.weighted_price = total.weighted_price.and_then(|weighted| {
                        price
                            .checked_mul(Decimal::from(shares))
                            .and_then(|value| weighted.checked_add(value))
                    });
                }
            }
            Ok(())
        })?;
        let mut rows = Vec::new();
        for ((security_id, ann_date, in_de, holder_type), total) in totals {
            let key = format!("{security_id}/{ann_date}/{in_de}/{holder_type}");
            if let Some((change_vol, change_ratio)) = total.amounts.finish(audit, api, &key)? {
                let avg_price = total.average_price(audit, api, &key)?;
                rows.push(HolderTrade {
                    security_id,
                    ann_date,
                    in_de,
                    holder_type,
                    change_vol,
                    change_ratio,
                    avg_price,
                });
            }
        }
        Ok(rows)
    }

    fn repurchase(&self, audit: &mut AuditLog) -> Result<Vec<Repurchase>, IngestError> {
        let api = REPURCHASE.0;
        let mut rows = BTreeMap::new();
        self.read(yearly(self.cutoff), |id, row| {
            let Some(ann_date) =
                announcement_date(row, self.cutoff, None, audit, api, &id.to_string())?
            else {
                return Ok(());
            };
            let Some(proc) = row
                .text("proc")
                .map(str::trim)
                .filter(|proc| !proc.is_empty())
            else {
                return Ok(());
            };
            let mut warnings = Warnings::default();
            let vol = warnings.shares(row, "vol", 1, true, false);
            let mut price =
                |field| warnings.decimal(row, field, PRICE_SCALE, Decimal::ONE, true, false);
            let repurchase = Repurchase {
                security_id: id,
                ann_date,
                end_date: row.date("end_date"),
                proc: proc.to_owned(),
                vol,
                amount: price("amount"),
                high_limit: price("high_limit"),
                low_limit: price("low_limit"),
            };
            warnings.record(audit, api, format!("{id}/{ann_date}/{proc}"))?;
            rows.insert((id, ann_date, proc.to_owned()), repurchase);
            Ok(())
        })?;
        Ok(rows.into_values().collect())
    }

    fn pledge_stat(
        &self,
        calendar: &TradingCalendar,
        audit: &mut AuditLog,
    ) -> Result<BTreeMap<i32, Vec<PledgeStat>>, IngestError> {
        let api = PLEDGE_STAT.0;
        let mut rows = BTreeMap::new();
        self.read(weekly(calendar, self.cutoff), |id, row| {
            let Some(end_date) = row.date("end_date").filter(|&date| date <= self.cutoff) else {
                return Ok(());
            };
            let mut warnings = Warnings::default();
            let count = row.int("pledge_count").filter(|&count| count >= 0);
            let key = format!("{id}/{end_date}");
            if count.is_none() {
                audit_rule(
                    audit,
                    api,
                    &key,
                    "invalid_pledge_count",
                    "expected a non-negative i32",
                )?;
            }
            let unrest = warnings.shares(row, "unrest_pledge", 10_000, true, true);
            let rest = warnings.shares(row, "rest_pledge", 10_000, true, true);
            let total = warnings.shares(row, "total_share", 10_000, true, true);
            let ratio = percent(&mut warnings, row, "pledge_ratio", true);
            warnings.record(audit, api, key)?;
            if let (
                Some(pledge_count),
                Some(unrest_pledge),
                Some(rest_pledge),
                Some(total_share),
                Some(pledge_ratio),
            ) = (count, unrest, rest, total, ratio)
            {
                rows.insert(
                    (id, end_date),
                    PledgeStat {
                        security_id: id,
                        end_date,
                        pledge_count,
                        unrest_pledge,
                        rest_pledge,
                        total_share,
                        pledge_ratio,
                    },
                );
            }
            Ok(())
        })?;
        let mut years = BTreeMap::<_, Vec<_>>::new();
        for row in rows.into_values() {
            years.entry(row.end_date.year()).or_default().push(row);
        }
        Ok(years)
    }

    fn holder_number(&self, audit: &mut AuditLog) -> Result<Vec<HolderNumber>, IngestError> {
        let api = HOLDER_NUMBER.0;
        let mut rows = BTreeMap::new();
        self.read(monthly(HOLDER_NUMBER, 2005, self.cutoff), |id, row| {
            let Some(end_date) = row.date("end_date") else {
                return Ok(());
            };
            let key = format!("{id}/{end_date}");
            let Some(ann_date) =
                announcement_date(row, self.cutoff, Some(end_date), audit, api, &key)?
            else {
                return Ok(());
            };
            let mut warnings = Warnings::default();
            let count = warnings.shares(row, "holder_num", 1, true, true);
            warnings.record(audit, api, format!("{key}/{ann_date}"))?;
            if let Some(holder_num) = count.filter(|&count| count > 0) {
                rows.insert(
                    (id, end_date, ann_date),
                    HolderNumber {
                        security_id: id,
                        end_date,
                        ann_date,
                        holder_num,
                    },
                );
            }
            Ok(())
        })?;
        Ok(rows.into_values().collect())
    }
}

fn percent(
    warnings: &mut Warnings,
    row: Row<'_>,
    field: &'static str,
    required: bool,
) -> Option<Decimal> {
    warnings.decimal(row, field, RATIO_SCALE, Decimal::new(1, 2), true, required)
}

#[derive(Default)]
struct Totals {
    shares: i128,
    ratio: Option<i128>,
}

impl Totals {
    fn add(&mut self, shares: i64, ratio: Option<Decimal>) {
        self.shares += i128::from(shares);
        if let Some(ratio) = ratio {
            let raw =
                to_scaled_i64(ratio, RATIO_SCALE).expect("converted ratio fits in DECIMAL(18, 6)");
            *self.ratio.get_or_insert(0) += i128::from(raw);
        }
    }

    fn finish(
        &self,
        audit: &mut AuditLog,
        api: &str,
        key: &str,
    ) -> Result<Option<(i64, Option<Decimal>)>, IngestError> {
        let Ok(shares) = i64::try_from(self.shares) else {
            audit_rule(
                audit,
                api,
                key,
                "aggregate_overflow",
                "total shares exceed INT64",
            )?;
            return Ok(None);
        };
        let ratio = self
            .ratio
            .and_then(|ratio| from_scaled_i64(i64::try_from(ratio).ok()?, RATIO_SCALE).ok());
        if self.ratio.is_some() && ratio.is_none() {
            audit_rule(
                audit,
                api,
                key,
                "aggregate_overflow",
                "total ratio exceeds DECIMAL(18, 6)",
            )?;
        }
        Ok(Some((shares, ratio)))
    }
}

struct HolderTradeTotals {
    amounts: Totals,
    priced_volume: i128,
    weighted_price: Option<Decimal>,
}

impl Default for HolderTradeTotals {
    fn default() -> Self {
        Self {
            amounts: Totals::default(),
            priced_volume: 0,
            weighted_price: Some(Decimal::ZERO),
        }
    }
}

impl HolderTradeTotals {
    fn average_price(
        &self,
        audit: &mut AuditLog,
        api: &str,
        key: &str,
    ) -> Result<Option<Decimal>, IngestError> {
        if self.priced_volume == 0 {
            return Ok(None);
        }
        let average = self
            .weighted_price
            .and_then(|sum| sum.checked_div(Decimal::from(self.priced_volume)))
            .and_then(|average| round_half_up(average, PRICE_SCALE).ok());
        if average.is_none() {
            audit_rule(
                audit,
                api,
                key,
                "aggregate_overflow",
                "weighted average price overflow",
            )?;
        }
        Ok(average)
    }
}
