use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use qsuite_core::{
    Decimal, EtfNav, PRICE_SCALE, SecurityId, SecurityInfo, SecurityType, TradeDate,
    parse_decimal_exact, round_half_up,
};
use qsuite_store::{DataStore, StoreError};
use serde_json::{Value, json};

use crate::{HttpClient, HttpResponse, IngestError, RawCache, build_security_seeds_from_raw};

type Result<T> = std::result::Result<T, IngestError>;
const PAGE_SIZE: usize = 20;
const REFERER: &str = "https://fundf10.eastmoney.com/";
const FETCH_WORKERS: usize = 8;
const MILLIS_PER_DAY: i64 = 24 * 60 * 60 * 1_000;
const BEIJING_OFFSET_MILLIS: i64 = 8 * 60 * 60 * 1_000;

pub(super) fn page_path(id: SecurityId, page: usize) -> String {
    format!("etf_nav/eastmoney/{id}/page_{page}.json")
}

fn history_path(id: SecurityId) -> String {
    format!("etf_nav/eastmoney/{id}/history.json")
}

fn invalid(source: &str, detail: &str) -> IngestError {
    IngestError::Parse {
        source: source.into(),
        detail: detail.into(),
    }
}

fn nav_value(value: &Value, source: &str) -> Result<Option<Decimal>> {
    let value = match value {
        Value::Null => return Ok(None),
        Value::String(s) if s.trim().is_empty() => return Ok(None),
        Value::String(s) => parse_decimal_exact(s.trim())?,
        Value::Number(n) => parse_decimal_exact(&n.to_string())?,
        _ => return Err(invalid(source, "invalid NAV value")),
    };
    Ok(Some(round_half_up(value, PRICE_SCALE)?))
}

pub(super) struct NavPage {
    pub(super) rows: Vec<EtfNav>,
    has_next: bool,
    total: Option<usize>,
}

pub(super) fn parse_page(
    id: SecurityId,
    page: usize,
    bytes: &[u8],
    source: &str,
) -> Result<NavPage> {
    let payload: Value = serde_json::from_slice(bytes)?;
    if payload
        .get("ErrCode")
        .is_some_and(|code| code.as_i64() != Some(0))
    {
        return Err(invalid(source, "Eastmoney returned an error"));
    }
    let total = payload
        .get("TotalCount")
        .map(|total| {
            total
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| invalid(source, "invalid TotalCount"))
        })
        .transpose()?;
    let list = &payload["Data"]["LSJZList"];
    let records = match list.as_array() {
        Some(records) => records.as_slice(),
        None if list.is_null() && total == Some(0) => &[],
        None => return Err(invalid(source, "missing Data.LSJZList array")),
    };
    let has_next = total.map_or(records.len() == PAGE_SIZE, |total| {
        page < total.div_ceil(PAGE_SIZE)
    });
    if has_next && records.is_empty() {
        return Err(invalid(source, "empty NAV page before end of pagination"));
    }

    let mut rows = Vec::with_capacity(records.len());
    for record in records {
        let Some(unit_nav) = nav_value(&record["DWJZ"], source)?.filter(|v| *v > Decimal::ZERO)
        else {
            continue;
        };
        let trade_date = record["FSRQ"]
            .as_str()
            .ok_or_else(|| invalid(source, "missing FSRQ"))?
            .trim()
            .parse()?;
        rows.push(EtfNav {
            security_id: id,
            trade_date,
            unit_nav,
            acc_nav: nav_value(&record["LJJZ"], source)?.unwrap_or(unit_nav),
        });
    }
    Ok(NavPage {
        rows,
        has_next,
        total,
    })
}

fn chart_series(text: &str, name: &str, source: &str) -> Result<Vec<Value>> {
    let (_, assignment) = text
        .split_once(name)
        .ok_or_else(|| invalid(source, "missing NAV chart series"))?;
    let array = assignment
        .trim_start()
        .strip_prefix('=')
        .and_then(|value| value.split_once(';'))
        .ok_or_else(|| invalid(source, "invalid NAV chart series"))?;
    Ok(serde_json::from_str(array.0.trim())?)
}

fn fetch_chart(
    client: &HttpClient,
    id: SecurityId,
    page: &NavPage,
) -> Result<Option<(HttpResponse, BTreeMap<TradeDate, EtfNav>)>> {
    let url = format!("https://fund.eastmoney.com/pingzhongdata/{}.js", id.code());
    let response = client.get_bytes(&url, &[("Referer", "https://fund.eastmoney.com/")])?;
    let text = std::str::from_utf8(&response.body)
        .map_err(|_| invalid(&url, "invalid NAV chart encoding"))?;
    let is_income_chart = text.contains("var Data_millionCopiesIncome");
    let (unit_series, acc_series) = if is_income_chart {
        (
            "var Data_millionCopiesIncome",
            "var Data_sevenDaysYearIncome",
        )
    } else {
        ("var Data_netWorthTrend", "var Data_ACWorthTrend")
    };
    let unit = chart_series(text, unit_series, &url)?;
    let acc: BTreeMap<_, _> = chart_series(text, acc_series, &url)?
        .into_iter()
        .filter_map(|record| Some((record[0].as_i64()?, record[1].clone())))
        .collect();
    let mut history = BTreeMap::new();
    for record in &unit {
        let (timestamp, value) = if is_income_chart {
            (&record[0], &record[1])
        } else {
            (&record["x"], &record["y"])
        };
        let timestamp = timestamp
            .as_i64()
            .ok_or_else(|| invalid(&url, "invalid NAV chart timestamp"))?;
        let Some(unit_nav) = nav_value(value, &url)?.filter(|v| *v > Decimal::ZERO) else {
            continue;
        };
        let local_ms = timestamp
            .checked_add(BEIJING_OFFSET_MILLIS)
            .ok_or_else(|| invalid(&url, "invalid NAV chart timestamp"))?;
        let days = i32::try_from(local_ms.div_euclid(MILLIS_PER_DAY))
            .map_err(|_| invalid(&url, "invalid NAV chart date"))?;
        let trade_date = TradeDate::from_days_since_epoch(days)?;
        let acc_nav =
            nav_value(acc.get(&timestamp).unwrap_or(&Value::Null), &url)?.unwrap_or(unit_nav);
        history.insert(
            trade_date,
            EtfNav {
                security_id: id,
                trade_date,
                unit_nav,
                acc_nav,
            },
        );
    }
    if page.total.is_some_and(|total| unit.len() >= total)
        && !page.rows.is_empty()
        && page
            .rows
            .iter()
            .all(|row| history.get(&row.trade_date) == Some(row))
    {
        Ok(Some((response, history)))
    } else {
        Ok(None)
    }
}

fn read_cached_page(cache: &RawCache, id: SecurityId, page: usize) -> Result<NavPage> {
    let path = page_path(id, page);
    let (body, _) = cache.read_verified(&path)?;
    parse_page(id, page, &body, &path)
}

fn read_history(cache: &RawCache, id: SecurityId) -> Result<Option<Vec<EtfNav>>> {
    let path = history_path(id);
    if !cache.data_path(&path).try_exists()? && !cache.meta_path(&path).try_exists()? {
        return Ok(None);
    }
    let (body, _) = cache.read_verified(&path)?;
    Ok(Some(parse_page(id, 1, &body, &path)?.rows))
}

pub(super) fn read_cached_nav(cache: &RawCache, id: SecurityId) -> Result<Vec<EtfNav>> {
    if let Some(rows) = read_history(cache, id)? {
        return Ok(rows);
    }
    let first = page_path(id, 1);
    if !cache.data_path(&first).try_exists()? && !cache.meta_path(&first).try_exists()? {
        return Ok(Vec::new());
    }
    let mut rows = BTreeMap::new();
    for page in 1.. {
        let parsed = read_cached_page(cache, id, page)?;
        for row in parsed.rows {
            rows.entry(row.trade_date).or_insert(row);
        }
        if !parsed.has_next {
            break;
        }
    }
    Ok(rows.into_values().collect())
}

fn fetch_etf(
    cache: &RawCache,
    client: &HttpClient,
    id: SecurityId,
    cutoff: TradeDate,
    delisted: Option<TradeDate>,
    force: bool,
    mut fetch: impl FnMut(usize) -> Result<HttpResponse>,
) -> Result<()> {
    let history = history_path(id);
    let previous = if force {
        None
    } else {
        read_history(cache, id).ok().flatten()
    };
    if let Some(rows) = &previous
        && (delisted.is_some() || rows.iter().any(|row| row.trade_date > cutoff))
        && cache.is_fresh_on(&history, delisted.unwrap_or(cutoff), false)
    {
        return Ok(());
    }
    let mut cached: BTreeMap<_, _> = previous
        .into_iter()
        .flatten()
        .map(|row| (row.trade_date, row))
        .collect();
    let mut refreshed = BTreeMap::new();
    let mut responses = Vec::new();
    let mut chart_response = None;
    for page in 1.. {
        let response = fetch(page)?;
        let parsed = parse_page(id, page, &response.body, &response.url)?;
        if page == 1
            && cached.is_empty()
            && parsed.total.is_some_and(|total| total > 2 * PAGE_SIZE)
            && let Ok(Some((chart, history))) = fetch_chart(client, id, &parsed)
        {
            cached = history;
            chart_response = Some(chart);
        }
        let overlaps = parsed
            .rows
            .iter()
            .any(|row| cached.contains_key(&row.trade_date));
        for row in parsed.rows {
            refreshed.entry(row.trade_date).or_insert(row);
        }
        responses.push((page, response));
        if !parsed.has_next || overlaps {
            break;
        }
    }
    cached.extend(refreshed);
    if let Some(chart) = chart_response {
        cache.write(
            &format!("etf_nav/eastmoney/{id}/chart.js"),
            &chart.url,
            chart.status,
            &chart.body,
        )?;
    }
    for (page, response) in &responses {
        cache.write(
            &page_path(id, *page),
            &response.url,
            response.status,
            &response.body,
        )?;
    }
    let records: Vec<_> = cached
        .values()
        .map(|row| {
            json!({
                "FSRQ": row.trade_date.to_string(),
                "DWJZ": row.unit_nav.to_string(),
                "LJJZ": row.acc_nav.to_string(),
            })
        })
        .collect();
    let body =
        serde_json::to_vec(&json!({"TotalCount": records.len(), "Data": {"LSJZList": records}}))?;
    cache.write(&history, &responses[0].1.url, 200, &body)?;
    Ok(())
}

pub fn fetch_etf_nav_raw(
    client: &HttpClient,
    store: &DataStore,
    cutoff: TradeDate,
    force: bool,
    securities: Option<&[SecurityInfo]>,
) -> Result<()> {
    let cache = RawCache::new(store.raw_dir());
    let published;
    let securities = match securities {
        Some(rows) => Some(rows),
        None => match store.read_manifest() {
            Ok(manifest) if manifest.tables.security_info.is_some() => {
                published = store.read_security_info()?;
                Some(published.as_slice())
            }
            Ok(_) | Err(StoreError::ManifestNotFound(_)) => None,
            Err(err) => return Err(err.into()),
        },
    };
    let etfs: Vec<_> = if let Some(securities) = securities {
        securities
            .iter()
            .filter(|s| s.security_type == SecurityType::Etf && s.list_date <= cutoff)
            .map(|s| (s.security_id, s.delist_date))
            .collect()
    } else {
        build_security_seeds_from_raw(cache.root(), cutoff)?
            .into_iter()
            .filter(|s| s.security_type == SecurityType::Etf && s.list_date <= cutoff)
            .map(|s| (s.security_id, s.delist_date))
            .collect()
    };
    let next = AtomicUsize::new(0);
    thread::scope(|scope| {
        let workers: Vec<_> = (0..FETCH_WORKERS.min(etfs.len()))
            .map(|_| {
                scope.spawn(|| {
                    while let Some(&(id, delist_date)) =
                        etfs.get(next.fetch_add(1, Ordering::Relaxed))
                    {
                        let delisted = delist_date.filter(|end| *end <= cutoff);
                        fetch_etf(&cache, client, id, cutoff, delisted, force, |page| {
                            let url = format!(
                                "https://api.fund.eastmoney.com/f10/lsjz?fundCode={}&pageIndex={page}&pageSize={PAGE_SIZE}",
                                id.code()
                            );
                            client.get_bytes(&url, &[("Referer", REFERER)])
                        })?;
                    }
                    Ok(())
                })
            })
            .collect();
        workers
            .into_iter()
            .try_for_each(|worker| worker.join().expect("ETF NAV fetch worker panicked"))
    })
}
