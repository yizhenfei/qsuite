//! Tushare Pro ingestion for CFFEX financial futures (`IF`, `IH`, `IC`, `IM`, `TS`, `TF`, `T`, `TL`).

use std::collections::{BTreeMap, BTreeSet};

use chrono::Utc;
use qsuite_core::{
    Decimal, FutureContract, FutureContractId, FutureDailyBar, FutureDominant, FutureProduct,
    PRICE_SCALE, TradeDate, cffex_future_limits, parse_decimal_flexible, round_half_up,
};
use qsuite_store::{DataStore, Manifest};
use serde_json::{Map, json};

use crate::tushare::{
    FetchOptions, FetchProgress, FetchSlice, TushareClient, date_range_params, fetch_slices,
    read_pages,
};
use crate::tushare_build::{Row, Warnings};
use crate::{AuditEvent, AuditLog, IngestError, RawCache};

const FUT_BASIC_API: &str = "fut_basic";
const FUT_DAILY_API: &str = "fut_daily";
const FUT_MAPPING_API: &str = "fut_mapping";

const FUT_BASIC_KEY: &str = "futures/fut_basic";
const FUT_BASIC_FIELDS: &str = "ts_code,symbol,exchange,name,fut_code,multiplier,trade_unit,per_unit,quote_unit,list_date,delist_date,last_ddate";
const FUT_DAILY_FIELDS: &str =
    "ts_code,trade_date,pre_close,pre_settle,open,high,low,close,settle,vol,amount,oi";
const FUT_MAPPING_FIELDS: &str = "ts_code,trade_date,mapping_ts_code";

struct DailySliceSpec {
    year: i32,
    start: TradeDate,
    end: TradeDate,
    key: String,
    frozen: bool,
}

fn earliest_cffex_launch() -> TradeDate {
    FutureProduct::ALL
        .into_iter()
        .map(FutureProduct::launch_date)
        .min()
        .expect("non-empty FutureProduct::ALL")
}

fn fut_daily_slices(cutoff: TradeDate) -> Vec<DailySliceSpec> {
    let launch = earliest_cffex_launch();
    if cutoff < launch {
        return Vec::new();
    }
    let mut slices = Vec::new();
    for year in launch.year()..=cutoff.year() {
        for month in 1..=12 {
            let last_day = (28..=31)
                .rev()
                .find(|&day| TradeDate::from_ymd(year, month, day).is_ok())
                .expect("valid month end");
            for (half, start_day, end_day) in [(1u8, 1u8, 15u8), (2u8, 16u8, last_day)] {
                let raw_start = TradeDate::from_ymd(year, month, start_day).expect("valid start");
                let raw_end = TradeDate::from_ymd(year, month, end_day).expect("valid end");
                if raw_end < launch || raw_start > cutoff {
                    continue;
                }
                slices.push(DailySliceSpec {
                    year,
                    start: raw_start.max(launch),
                    end: raw_end.min(cutoff),
                    key: format!("futures/{FUT_DAILY_API}/{year:04}-{month:02}-h{half}"),
                    frozen: raw_end < cutoff,
                });
            }
        }
    }
    slices
}

fn mapping_key(product: FutureProduct, year: i32) -> String {
    let stem = product
        .tushare_continuous_code()
        .strip_suffix(".CFX")
        .unwrap_or(product.as_str());
    format!("futures/{FUT_MAPPING_API}/{stem}/{year}")
}

fn row_decimal(row: Row<'_>, field: &str) -> Option<Decimal> {
    let val = row.value(field)?;
    let text = match val {
        serde_json::Value::String(s) if !s.trim().is_empty() => s.as_str(),
        serde_json::Value::Number(n) => n.as_str(),
        _ => return None,
    };
    parse_decimal_flexible(text).ok()
}

fn parse_positive_decimal(row: Row<'_>, field: &str, scale: u32) -> Option<Decimal> {
    row_decimal(row, field)
        .filter(|v| *v > Decimal::ZERO)
        .and_then(|v| {
            let mut r = round_half_up(v, scale).ok()?;
            r.rescale(scale);
            (r > Decimal::ZERO).then_some(r)
        })
}

fn parse_nonneg_i64(row: Row<'_>, field: &str) -> i64 {
    row_decimal(row, field)
        .and_then(|v| {
            if v < Decimal::ZERO {
                return None;
            }
            let r = round_half_up(v, 0).ok()?;
            r.mantissa()
                .checked_div(10_i128.pow(r.scale()))
                .and_then(|n| i64::try_from(n).ok())
        })
        .unwrap_or(0)
}

pub fn fetch(
    client: &mut TushareClient,
    cache: &RawCache,
    options: FetchOptions,
    progress: impl FnMut(FetchProgress),
) -> Result<(), IngestError> {
    let cutoff = options.cutoff;
    let first_year = earliest_cffex_launch().year();
    let mut slices = vec![FetchSlice {
        key: FUT_BASIC_KEY.into(),
        api: FUT_BASIC_API,
        fields: FUT_BASIC_FIELDS,
        params: Map::from_iter([
            ("exchange".into(), json!("CFFEX")),
            ("fut_type".into(), json!("1")),
        ]),
        date: cutoff,
        frozen: false,
    }];
    if cutoff.year() >= first_year {
        for spec in fut_daily_slices(cutoff) {
            let mut params = date_range_params(spec.start, spec.end);
            params.insert("exchange".into(), json!("CFFEX"));
            slices.push(FetchSlice {
                key: spec.key,
                api: FUT_DAILY_API,
                fields: FUT_DAILY_FIELDS,
                params,
                date: spec.end,
                frozen: spec.frozen,
            });
        }
        for product in FutureProduct::ALL {
            if product.launch_date() > cutoff {
                continue;
            }
            for year in product.launch_date().year()..=cutoff.year() {
                let start = TradeDate::from_ymd(year, 1, 1)
                    .expect("valid start")
                    .max(product.launch_date());
                let end = TradeDate::from_ymd(year, 12, 31)
                    .expect("valid end")
                    .min(cutoff);
                let mut params = date_range_params(start, end);
                params.insert("ts_code".into(), json!(product.tushare_continuous_code()));
                slices.push(FetchSlice {
                    key: mapping_key(product, year),
                    api: FUT_MAPPING_API,
                    fields: FUT_MAPPING_FIELDS,
                    params,
                    date: end,
                    frozen: year < cutoff.year(),
                });
            }
        }
    }
    fetch_slices(client, cache, options, slices, progress)
}

pub fn stage(
    store: &DataStore,
    session: &mut qsuite_store::PublishSession<'_>,
    manifest: &mut Manifest,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<(), IngestError> {
    let cutoff = cutoff.min(manifest.latest_trade_date()?);
    let calendar = store.read_trading_calendar()?;
    let cache = RawCache::new(store.raw_dir());

    // 1. Parse fut_basic contracts (filtered strictly to IF/IH/IC/IM/TS/TF/T/TL).
    let mut contract_map: BTreeMap<FutureContractId, FutureContract> = BTreeMap::new();
    read_pages(&cache, FUT_BASIC_KEY, |page| {
        for values in &page.items {
            let row = Row {
                fields: &page.fields,
                values,
            };
            let Some(ts_code) = row.text("ts_code") else {
                continue;
            };
            let Ok(contract_id) = FutureContractId::from_tushare(ts_code) else {
                continue;
            };
            let product = contract_id.product();
            if row
                .text("fut_code")
                .is_some_and(|fc| fc != product.as_str())
            {
                continue;
            }
            let Some(list_date) = row.date("list_date") else {
                continue;
            };
            let Some(delist_date) = row.date("delist_date") else {
                continue;
            };
            let last_delivery_date = row
                .date("last_ddate")
                .unwrap_or(delist_date)
                .max(delist_date);
            if list_date > delist_date {
                continue;
            }
            // Tushare fut_basic reports face value (2,000,000 / 1,000,000) in `multiplier` for
            // treasury bond futures whereas `fut_daily` quotes prices per 100 CNY face value.
            // Normalize treasury products to per-quoted-point CNY multiplier (20,000 / 10,000).
            let default_mult = product.default_multiplier();
            let multiplier = if product.is_treasury() {
                default_mult
            } else {
                row_decimal(row, "multiplier")
                    .and_then(|v| {
                        let r = round_half_up(v, 0).ok()?;
                        let n = r.mantissa().checked_div(10_i128.pow(r.scale()))?;
                        i32::try_from(n).ok()
                    })
                    .filter(|&m| m > 0)
                    .unwrap_or(default_mult)
            };
            let name = row
                .text("name")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| contract_id.to_string());
            contract_map.insert(
                contract_id,
                FutureContract {
                    contract_id,
                    product,
                    underlying_index: product.underlying_index(),
                    name,
                    multiplier,
                    tick_size: product.default_tick_size(),
                    list_date,
                    delist_date,
                    last_delivery_date,
                },
            );
        }
        Ok(())
    })?;
    let contracts: Vec<FutureContract> = contract_map.values().cloned().collect();

    // 2. Parse fut_daily by half-monthly slice (avoids Tushare offset pagination drops).
    let mut year_maps: BTreeMap<i32, BTreeMap<(TradeDate, FutureContractId), FutureDailyBar>> =
        BTreeMap::new();
    let mut bar_keys: BTreeSet<(FutureContractId, TradeDate)> = BTreeSet::new();
    let mut active_cffex_dates: BTreeSet<TradeDate> = BTreeSet::new();
    for spec in fut_daily_slices(cutoff) {
        read_pages(&cache, &spec.key, |page| {
            for values in &page.items {
                let row = Row {
                    fields: &page.fields,
                    values,
                };
                let Some(ts_code) = row.text("ts_code") else {
                    continue;
                };
                let Ok(contract_id) = FutureContractId::from_tushare(ts_code) else {
                    continue;
                };
                let Some(contract) = contract_map.get(&contract_id) else {
                    continue;
                };
                let Some(trade_date) = row.date("trade_date").filter(|&d| {
                    d >= spec.start
                        && d <= spec.end
                        && d <= cutoff
                        && calendar.contains(d)
                        && d >= contract.list_date
                        && d <= contract.delist_date
                }) else {
                    continue;
                };
                let pre_settle_opt = parse_positive_decimal(row, "pre_settle", PRICE_SCALE);
                let pre_close_opt = parse_positive_decimal(row, "pre_close", PRICE_SCALE);
                let open_opt = parse_positive_decimal(row, "open", PRICE_SCALE);
                let high_opt = parse_positive_decimal(row, "high", PRICE_SCALE);
                let low_opt = parse_positive_decimal(row, "low", PRICE_SCALE);
                let close_opt = parse_positive_decimal(row, "close", PRICE_SCALE);
                let settle_opt = parse_positive_decimal(row, "settle", PRICE_SCALE);

                let pre_settle = match pre_settle_opt {
                    Some(ps) => ps,
                    None => {
                        let Some(fallback) =
                            pre_close_opt.or(open_opt).or(close_opt).or(settle_opt)
                        else {
                            continue;
                        };
                        audit.record(AuditEvent::SpecialRuleApplied {
                            entity: FUT_DAILY_API.into(),
                            key: format!("{contract_id}/{trade_date}"),
                            rule: "fut_daily_pre_settle_fallback".into(),
                            detail: format!(
                                "missing pre_settle in fut_daily; fell back to {fallback}"
                            ),
                        })?;
                        fallback
                    }
                };
                let pre_close = pre_close_opt.unwrap_or(pre_settle);
                let (open, high, low, close, settle) =
                    if let (Some(open), Some(high), Some(low), Some(close)) =
                        (open_opt, high_opt, low_opt, close_opt)
                    {
                        let settle = match settle_opt {
                            Some(settle) => settle,
                            None => {
                                audit.record(AuditEvent::SpecialRuleApplied {
                                    entity: FUT_DAILY_API.into(),
                                    key: format!("{contract_id}/{trade_date}"),
                                    rule: "fut_daily_settle_fallback_close".into(),
                                    detail: format!(
                                        "missing settle in fut_daily; fell back to close={close}"
                                    ),
                                })?;
                                close
                            }
                        };
                        (open, high, low, close, settle)
                    } else {
                        // Illiquid / zero-volume contract day (common on back-month or delivery-month
                        // treasury bond futures): CFFEX publishes settlement price while OHLC is null.
                        let ref_px = close_opt.or(settle_opt).unwrap_or(pre_settle);
                        let close = close_opt.unwrap_or(ref_px);
                        let open = open_opt.unwrap_or(close);
                        let high = high_opt.unwrap_or(close).max(open).max(close);
                        let low = low_opt.unwrap_or(close).min(open).min(close);
                        let settle = settle_opt.unwrap_or(close);
                        audit.record(AuditEvent::SpecialRuleApplied {
                            entity: FUT_DAILY_API.into(),
                            key: format!("{contract_id}/{trade_date}"),
                            rule: "fut_daily_null_ohlc_fallback".into(),
                            detail: format!(
                                "null OHLC on illiquid fut_daily row; filled from settle={settle}"
                            ),
                        })?;
                        (open, high, low, close, settle)
                    };
                let volume = parse_nonneg_i64(row, "vol");
                let open_interest = parse_nonneg_i64(row, "oi");
                // Tushare fut_daily reports `amount` in 10,000 CNY (万元).
                let mut warnings = Warnings::default();
                let amount = warnings
                    .convert(row, "amount", Decimal::from(10_000), false, true, |v| {
                        let mut r = round_half_up(v, PRICE_SCALE).ok()?;
                        r.rescale(PRICE_SCALE);
                        Some(r)
                    })
                    .unwrap_or(Decimal::ZERO);
                warnings.record(audit, FUT_DAILY_API, format!("{contract_id}/{trade_date}"))?;
                let (up, down) = cffex_future_limits(
                    pre_settle,
                    contract.product.default_price_limit_ratio(),
                    contract.tick_size,
                )?;
                // Widen synthetic limit band on listing double-limit days or historical rule changes so real OHLC stays valid.
                let mut limit_up = up.max(high);
                let mut limit_down = down.min(low);
                limit_up.rescale(PRICE_SCALE);
                limit_down.rescale(PRICE_SCALE);
                let high = high.max(open).max(close);
                let low = low.min(open).min(close);
                active_cffex_dates.insert(trade_date);
                bar_keys.insert((contract_id, trade_date));
                year_maps.entry(spec.year).or_default().insert(
                    (trade_date, contract_id),
                    FutureDailyBar {
                        contract_id,
                        trade_date,
                        pre_close,
                        pre_settle,
                        open,
                        high,
                        low,
                        close,
                        settle,
                        volume,
                        amount,
                        open_interest,
                        limit_up,
                        limit_down,
                    },
                );
            }
            Ok(())
        })?;
    }

    // Forward-fill zero-volume contract days omitted by Tushare when CFFEX traded normally on `d`.
    // Never synthesizes on dates without any CFFEX `fut_daily` rows, preserving missing-slice checks.
    let cal_dates = calendar.dates();
    for contract in &contracts {
        let start = contract.list_date;
        let end = cutoff.min(contract.delist_date);
        if start > end {
            continue;
        }
        let lo = cal_dates.partition_point(|&d| d < start);
        let hi = cal_dates.partition_point(|&d| d <= end);
        let mut last_state: Option<(Decimal, i64)> = None;
        for &d in &cal_dates[lo..hi] {
            if let Some(existing) = year_maps
                .get(&d.year())
                .and_then(|m| m.get(&(d, contract.contract_id)))
            {
                last_state = Some((existing.settle, existing.open_interest));
                continue;
            }
            if active_cffex_dates.contains(&d)
                && let Some((prev_settle, prev_oi)) = last_state
            {
                let (limit_up, limit_down) = cffex_future_limits(
                    prev_settle,
                    contract.product.default_price_limit_ratio(),
                    contract.tick_size,
                )?;
                audit.record(AuditEvent::SpecialRuleApplied {
                    entity: FUT_DAILY_API.into(),
                    key: format!("{}/{d}", contract.contract_id),
                    rule: "fut_daily_missing_contract_day_ffill".into(),
                    detail: format!(
                        "omitted zero-trade contract row on active CFFEX date; forward-filled settle={prev_settle}"
                    ),
                })?;
                bar_keys.insert((contract.contract_id, d));
                year_maps.entry(d.year()).or_default().insert(
                    (d, contract.contract_id),
                    FutureDailyBar {
                        contract_id: contract.contract_id,
                        trade_date: d,
                        pre_close: prev_settle,
                        pre_settle: prev_settle,
                        open: prev_settle,
                        high: prev_settle,
                        low: prev_settle,
                        close: prev_settle,
                        settle: prev_settle,
                        volume: 0,
                        amount: Decimal::ZERO,
                        open_interest: prev_oi,
                        limit_up,
                        limit_down,
                    },
                );
            }
        }
    }

    let bars_by_year: BTreeMap<i32, Vec<FutureDailyBar>> = year_maps
        .into_iter()
        .filter(|(_, m)| !m.is_empty())
        .map(|(year, m)| (year, m.into_values().collect()))
        .collect();

    // 3. Parse fut_mapping dominant contract series per product.
    let mut dominant_map: BTreeMap<(FutureProduct, TradeDate), FutureDominant> = BTreeMap::new();
    for product in FutureProduct::ALL {
        if product.launch_date() > cutoff {
            continue;
        }
        for year in product.launch_date().year()..=cutoff.year() {
            let key = mapping_key(product, year);
            read_pages(&cache, &key, |page| {
                for values in &page.items {
                    let row = Row {
                        fields: &page.fields,
                        values,
                    };
                    let Some(mapping_code) = row.text("mapping_ts_code") else {
                        continue;
                    };
                    let Ok(contract_id) = FutureContractId::from_tushare(mapping_code) else {
                        continue;
                    };
                    if contract_id.product() != product {
                        continue;
                    }
                    let Some(trade_date) = row
                        .date("trade_date")
                        .filter(|&d| d.year() == year && d <= cutoff && calendar.contains(d))
                    else {
                        continue;
                    };
                    if !contract_map.contains_key(&contract_id)
                        || !bar_keys.contains(&(contract_id, trade_date))
                    {
                        continue;
                    }
                    dominant_map.insert(
                        (product, trade_date),
                        FutureDominant {
                            product,
                            trade_date,
                            dominant_contract_id: contract_id,
                        },
                    );
                }
                Ok(())
            })?;
        }
    }
    let dominant: Vec<FutureDominant> = dominant_map.into_values().collect();

    DataStore::stage_future_contract(session, manifest, &contracts)?;
    DataStore::stage_future_daily_bar(session, manifest, &bars_by_year)?;
    DataStore::stage_future_dominant(session, manifest, &dominant)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tushare::{TransportError, TushareResponse, TushareTransport};
    use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
    use qsuite_store::VerifyOptions;
    use serde_json::Value;

    struct MockFuturesSource {
        calls: Vec<String>,
    }

    impl TushareTransport for MockFuturesSource {
        fn post(&mut self, req: &Value) -> Result<TushareResponse, TransportError> {
            let api = req["api_name"].as_str().unwrap_or_default();
            let params = &req["params"];
            self.calls.push(format!("{api}:{params}"));
            let body = match api {
                "fut_basic" => json!({
                    "code": 0,
                    "data": {
                        "fields": FUT_BASIC_FIELDS.split(',').collect::<Vec<_>>(),
                        "items": [
                            ["IF2406.CFX", "IF2406", "CFFEX", "沪深300股指2406", "IF", 300, "指数点", 300, "指数点", "20231023", "20240621", "20240621"],
                            ["IFL.CFX", "IFL", "CFFEX", "沪深300主力", "IF", 300, "指数点", 300, "指数点", "20100416", "20991231", "20991231"],
                            ["TS2406.CFX", "TS2406", "CFFEX", "2年国债2406", "TS", 2000000, "手", 1, "元", "20230911", "20240614", "20240619"],
                            ["T2406.CFX", "T2406", "CFFEX", "10年国债2406", "T", 1000000, "手", 1, "元", "20230911", "20240614", "20240619"],
                            ["TL2406.CFX", "TL2406", "CFFEX", "30年国债2406", "TL", 1000000, "手", 1, "元", "20230911", "20240614", "20240619"],
                            ["TL.CFX", "TL", "CFFEX", "10年国债当季连续", "T", 1000000, "手", 1, "元", "20150320", "20991231", "20991231"],
                            ["TL0.CFX", "TL0", "CFFEX", "30年国债主力", "TL", 1000000, "手", 1, "元", "20230421", "20991231", "20991231"],
                            ["CU2406.SHF", "CU2406", "SHFE", "沪铜2406", "CU", 5, "吨", 5, "元/吨", "20230616", "20240617", "20240621"],
                        ],
                        "has_more": false,
                    }
                }),
                "fut_daily" => {
                    let start = params["start_date"].as_str().unwrap_or_default();
                    let items = if start == "20240501" {
                        json!([
                            [
                                "IF2406.CFX",
                                "20240506",
                                null,
                                3500.0,
                                3510.0,
                                3550.0,
                                3490.0,
                                3540.0,
                                3538.4,
                                12345.0,
                                1309876.5,
                                45678.0
                            ],
                            [
                                "T2406.CFX",
                                "20240506",
                                104.0,
                                104.0,
                                104.1,
                                104.2,
                                103.9,
                                104.1,
                                104.055,
                                50000,
                                5202750.0,
                                90000
                            ],
                            [
                                // Zero-volume day with null OHLC and null pre_settle on TS2406.
                                "TS2406.CFX",
                                "20240506",
                                101.8,
                                null,
                                null,
                                null,
                                null,
                                null,
                                101.812,
                                0,
                                0.0,
                                12000
                            ],
                            [
                                "IF2406.CFX",
                                "20240507",
                                3540.0,
                                3538.4,
                                3540.0,
                                3950.0,
                                3100.0,
                                3600.0,
                                3590.0,
                                20000,
                                2100000.0,
                                46000
                            ],
                            [
                                "T2406.CFX",
                                "20240507",
                                104.1,
                                104.055,
                                104.06,
                                104.15,
                                104.01,
                                104.12,
                                104.115,
                                48000,
                                4997520.0,
                                91000
                            ],
                            [
                                "TL2406.CFX",
                                "20240506",
                                106.5,
                                106.5,
                                106.6,
                                106.9,
                                106.4,
                                106.8,
                                106.78,
                                25000,
                                2669500.0,
                                55000
                            ],
                            [
                                "TL2406.CFX",
                                "20240507",
                                106.8,
                                106.78,
                                106.8,
                                107.1,
                                106.7,
                                107.02,
                                107.01,
                                26000,
                                2782260.0,
                                56000
                            ] // Note: TS2406.CFX is omitted on 20240507 to exercise zero-trade ffill!
                        ])
                    } else {
                        json!([])
                    };
                    json!({
                        "code": 0,
                        "data": {
                            "fields": FUT_DAILY_FIELDS.split(',').collect::<Vec<_>>(),
                            "items": items,
                            "has_more": false,
                        }
                    })
                }
                "fut_mapping" => {
                    let ts_code = params["ts_code"].as_str().unwrap_or_default();
                    let start = params["start_date"].as_str().unwrap_or_default();
                    let items = if ts_code == "IF.CFX" && start.starts_with("2024") {
                        json!([
                            ["IF.CFX", "20240506", "IF2406.CFX"],
                            ["IF.CFX", "20240507", "IF2406.CFX"],
                        ])
                    } else if ts_code == "TS.CFX" && start.starts_with("2024") {
                        json!([
                            ["TS.CFX", "20240506", "TS2406.CFX"],
                            ["TS.CFX", "20240507", "TS2406.CFX"],
                        ])
                    } else if ts_code == "T.CFX" && start.starts_with("2024") {
                        json!([
                            ["T.CFX", "20240506", "T2406.CFX"],
                            ["T.CFX", "20240507", "T2406.CFX"],
                        ])
                    } else if ts_code == "TL0.CFX" && start.starts_with("2024") {
                        json!([
                            ["TL0.CFX", "20240506", "TL2406.CFX"],
                            ["TL0.CFX", "20240507", "TL2406.CFX"],
                        ])
                    } else if ts_code == "TL.CFX" {
                        panic!("must not query TL.CFX (10Y front-quarter continuous) for 30Y TL");
                    } else {
                        json!([])
                    };
                    json!({
                        "code": 0,
                        "data": {
                            "fields": FUT_MAPPING_FIELDS.split(',').collect::<Vec<_>>(),
                            "items": items,
                            "has_more": false,
                        }
                    })
                }
                other => panic!("unexpected api_name {other}"),
            };
            Ok(TushareResponse {
                status: 200,
                body: serde_json::to_vec(&body).unwrap(),
            })
        }
    }

    #[test]
    fn fetch_build_and_verify_handles_index_and_treasury_futures_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let d1: TradeDate = "2024-05-06".parse().unwrap();
        let d2: TradeDate = "2024-05-07".parse().unwrap();
        store
            .publish_trading_calendar(
                &TradingCalendar::new(vec![CALENDAR_START_DATE, d1, d2]).unwrap(),
            )
            .unwrap();
        let cache = RawCache::new(store.raw_dir());
        let mut client = TushareClient::with_transport(
            "offline-test-token".into(),
            0,
            5000,
            MockFuturesSource { calls: Vec::new() },
        )
        .unwrap();
        let options = FetchOptions {
            cutoff: d2,
            force: false,
            allow_coverage_lag: false,
        };
        fetch(&mut client, &cache, options, |_| {}).unwrap();

        let mut audit = AuditLog::create(&store.logs_dir(), "futures-test").unwrap();
        let audit_path = audit.path().to_path_buf();
        let manifest = build(&store, d2, &mut audit).unwrap();
        drop(audit);
        assert!(manifest.tables.future_contract.is_some());
        assert!(manifest.tables.future_daily_bar.is_some());
        assert!(manifest.tables.future_dominant.is_some());

        let contracts = store.read_future_contract().unwrap();
        assert_eq!(contracts.len(), 4);
        assert_eq!(contracts[0].contract_id.to_string(), "IF2406.CCFX");
        assert_eq!(contracts[0].multiplier, 300);
        assert_eq!(
            contracts[0].underlying_index,
            Some("000300.SH".parse().unwrap())
        );

        assert_eq!(contracts[1].contract_id.to_string(), "TS2406.CCFX");
        assert_eq!(contracts[1].multiplier, 20_000);
        assert_eq!(contracts[1].tick_size, "0.0020".parse::<Decimal>().unwrap());
        assert_eq!(contracts[1].underlying_index, None);

        assert_eq!(contracts[2].contract_id.to_string(), "T2406.CCFX");
        assert_eq!(contracts[2].multiplier, 10_000);
        assert_eq!(contracts[2].tick_size, "0.0050".parse::<Decimal>().unwrap());
        assert_eq!(contracts[2].underlying_index, None);

        assert_eq!(contracts[3].contract_id.to_string(), "TL2406.CCFX");
        assert_eq!(contracts[3].multiplier, 10_000);
        assert_eq!(contracts[3].tick_size, "0.0100".parse::<Decimal>().unwrap());
        assert_eq!(contracts[3].underlying_index, None);

        let bars = store.read_future_daily_bar_year(2024).unwrap();
        assert_eq!(bars.len(), 8);
        let if_d1 = bars
            .iter()
            .find(|b| b.contract_id.to_string() == "IF2406.CCFX" && b.trade_date == d1)
            .unwrap();
        // pre_close fell back to pre_settle on day 1; amount converted from 万元 to 元.
        assert_eq!(if_d1.pre_close, "3500.0000".parse::<Decimal>().unwrap());
        assert_eq!(if_d1.amount, "13098765000.0000".parse::<Decimal>().unwrap());
        assert_eq!(if_d1.volume, 12345);
        assert_eq!(if_d1.open_interest, 45678);

        let if_d2 = bars
            .iter()
            .find(|b| b.contract_id.to_string() == "IF2406.CCFX" && b.trade_date == d2)
            .unwrap();
        // Extreme day 2 widened limits to include actual high/low.
        assert_eq!(if_d2.limit_up, "3950.0000".parse::<Decimal>().unwrap());
        assert_eq!(if_d2.limit_down, "3100.0000".parse::<Decimal>().unwrap());

        // 10Y Treasury (T2406) uses ±2% statutory limit rounded inward to 0.005 tick.
        let t_d1 = bars
            .iter()
            .find(|b| b.contract_id.to_string() == "T2406.CCFX" && b.trade_date == d1)
            .unwrap();
        assert_eq!(t_d1.settle, "104.0550".parse::<Decimal>().unwrap());
        assert_eq!(t_d1.limit_up, "106.0800".parse::<Decimal>().unwrap());
        assert_eq!(t_d1.limit_down, "101.9200".parse::<Decimal>().unwrap());

        // 2Y Treasury (TS2406) day 1 filled null OHLC from settle; day 2 forward-filled omitted row.
        let ts_d1 = bars
            .iter()
            .find(|b| b.contract_id.to_string() == "TS2406.CCFX" && b.trade_date == d1)
            .unwrap();
        assert_eq!(ts_d1.pre_settle, "101.8000".parse::<Decimal>().unwrap());
        assert_eq!(ts_d1.open, "101.8120".parse::<Decimal>().unwrap());
        assert_eq!(ts_d1.settle, "101.8120".parse::<Decimal>().unwrap());

        let ts_d2 = bars
            .iter()
            .find(|b| b.contract_id.to_string() == "TS2406.CCFX" && b.trade_date == d2)
            .unwrap();
        assert_eq!(ts_d2.settle, "101.8120".parse::<Decimal>().unwrap());
        assert_eq!(ts_d2.volume, 0);
        assert_eq!(ts_d2.open_interest, 12000);

        let dom = store.read_future_dominant().unwrap();
        assert_eq!(dom.len(), 8);
        assert_eq!(dom[0].dominant_contract_id.to_string(), "IF2406.CCFX");
        assert_eq!(dom[2].dominant_contract_id.to_string(), "TS2406.CCFX");
        assert_eq!(dom[4].dominant_contract_id.to_string(), "T2406.CCFX");
        assert_eq!(dom[6].dominant_contract_id.to_string(), "TL2406.CCFX");
        assert!(
            cache
                .data_path("tushare/futures/fut_mapping/TL0/2024.done.json")
                .is_file()
        );

        let report = store
            .verify_all_report_with_options(VerifyOptions::default())
            .unwrap();
        let future_issues: Vec<_> = report
            .issues
            .iter()
            .filter(|i| i.table.starts_with("future_"))
            .collect();
        assert!(
            future_issues.is_empty(),
            "unexpected verify issues: {future_issues:?}"
        );
        assert!(
            cache
                .data_path("tushare/futures/fut_daily/2024-05-h1.done.json")
                .is_file()
        );
        let audit_text = std::fs::read_to_string(audit_path).unwrap();
        assert!(audit_text.contains("fut_daily_pre_settle_fallback"));
        assert!(audit_text.contains("fut_daily_null_ohlc_fallback"));
        assert!(audit_text.contains("fut_daily_missing_contract_day_ffill"));
    }

    #[test]
    fn stage_falls_back_missing_settle_on_delist_date_to_close_and_audits() {
        struct NullSettleSource;

        impl TushareTransport for NullSettleSource {
            fn post(&mut self, req: &Value) -> Result<TushareResponse, TransportError> {
                let api = req["api_name"].as_str().unwrap_or_default();
                let params = &req["params"];
                let body = match api {
                    "fut_basic" => json!({
                        "code": 0,
                        "data": {
                            "fields": FUT_BASIC_FIELDS.split(',').collect::<Vec<_>>(),
                            "items": [
                                ["IC1901.CFX", "IC1901", "CFFEX", "中证500股指1901", "IC", 200, "指数点", 200, "指数点", "20190117", "20190118", "20190118"],
                            ],
                            "has_more": false,
                        }
                    }),
                    "fut_daily" => {
                        let start = params["start_date"].as_str().unwrap_or_default();
                        let items = if start == "20190116" {
                            json!([
                                [
                                    "IC1901.CFX",
                                    "20190117",
                                    4300.0,
                                    4300.0,
                                    4305.0,
                                    4320.0,
                                    4295.0,
                                    4307.4,
                                    4314.4,
                                    12000,
                                    1035456.0,
                                    10593
                                ],
                                [
                                    "IC1901.CFX",
                                    "20190118",
                                    4307.4,
                                    4314.4,
                                    4337.0,
                                    4349.8,
                                    4295.0,
                                    4330.0,
                                    null,
                                    9415,
                                    813600.648,
                                    0
                                ],
                            ])
                        } else {
                            json!([])
                        };
                        json!({
                            "code": 0,
                            "data": {
                                "fields": FUT_DAILY_FIELDS.split(',').collect::<Vec<_>>(),
                                "items": items,
                                "has_more": false,
                            }
                        })
                    }
                    "fut_mapping" => {
                        let ts_code = params["ts_code"].as_str().unwrap_or_default();
                        let start = params["start_date"].as_str().unwrap_or_default();
                        let items = if ts_code == "IC.CFX" && start.starts_with("2019") {
                            json!([
                                ["IC.CFX", "20190117", "IC1901.CFX"],
                                ["IC.CFX", "20190118", "IC1901.CFX"],
                            ])
                        } else {
                            json!([])
                        };
                        json!({
                            "code": 0,
                            "data": {
                                "fields": FUT_MAPPING_FIELDS.split(',').collect::<Vec<_>>(),
                                "items": items,
                                "has_more": false,
                            }
                        })
                    }
                    other => panic!("unexpected api_name {other}"),
                };
                Ok(TushareResponse {
                    status: 200,
                    body: serde_json::to_vec(&body).unwrap(),
                })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let d1: TradeDate = "2019-01-17".parse().unwrap();
        let d2: TradeDate = "2019-01-18".parse().unwrap();
        store
            .publish_trading_calendar(
                &TradingCalendar::new(vec![CALENDAR_START_DATE, d1, d2]).unwrap(),
            )
            .unwrap();
        let cache = RawCache::new(store.raw_dir());
        let mut client =
            TushareClient::with_transport("offline-test-token".into(), 0, 5000, NullSettleSource)
                .unwrap();
        fetch(
            &mut client,
            &cache,
            FetchOptions {
                cutoff: d2,
                force: false,
                allow_coverage_lag: false,
            },
            |_| {},
        )
        .unwrap();

        let mut audit = AuditLog::create(&store.logs_dir(), "futures-null-settle").unwrap();
        let audit_path = audit.path().to_path_buf();
        build(&store, d2, &mut audit).unwrap();
        drop(audit);

        let bars = store.read_future_daily_bar_year(2019).unwrap();
        assert_eq!(bars.len(), 2);
        let delist_bar = bars.iter().find(|b| b.trade_date == d2).unwrap();
        assert_eq!(delist_bar.settle, delist_bar.close);
        assert_eq!(delist_bar.settle, "4330.0000".parse::<Decimal>().unwrap());

        let report = store
            .verify_all_report_with_options(VerifyOptions::default())
            .unwrap();
        let future_issues: Vec<_> = report
            .issues
            .iter()
            .filter(|i| i.table.starts_with("future_"))
            .collect();
        assert!(
            future_issues.is_empty(),
            "unexpected verify issues: {future_issues:?}"
        );

        let audit_text = std::fs::read_to_string(audit_path).unwrap();
        assert!(
            audit_text.contains("fut_daily_settle_fallback_close"),
            "{audit_text}"
        );
    }
}
