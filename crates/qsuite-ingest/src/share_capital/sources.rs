use std::{collections::HashSet, fs};

use qsuite_core::{
    CoreError, Decimal, SecurityId, SecurityInfo, SecurityType, ShareCapital, TradeDate,
    parse_decimal_exact, round_half_up,
};
use qsuite_store::{DataStore, StoreError};
use serde_json::Value;

use crate::{
    HttpClient, IngestError, RawCache, build_security_seeds_from_raw, index::parsers::decimal,
    parse_date_opt, strip_html_tags,
};

type Result<T> = std::result::Result<T, IngestError>;

pub(super) fn eastmoney_path(year: i32, page: usize) -> String {
    format!("share_capital/eastmoney/{year}/page_{page:03}.json")
}

pub(super) fn sina_path(id: SecurityId) -> String {
    format!("share_capital/sina/{id}.html")
}

fn eastmoney_url(year: i32, page: usize) -> String {
    format!(
        "https://datacenter.eastmoney.com/securities/api/data/v1/get?reportName=RPT_F10_EH_EQUITY&columns=SECUCODE%2CEND_DATE%2CTOTAL_SHARES%2CLISTED_A_SHARES&filter=(END_DATE%3E%3D%27{year}-01-01%27)(END_DATE%3C%3D%27{year}-12-31%27)&pageNumber={page}&pageSize=500&sortColumns=END_DATE%2CSECUCODE&sortTypes=1%2C1"
    )
}

fn invalid(source: &str, detail: &str) -> IngestError {
    IngestError::Parse {
        source: source.into(),
        detail: detail.into(),
    }
}

fn rounded_shares(value: Decimal) -> Result<i64> {
    i64::try_from(round_half_up(value, 0)?.mantissa())
        .map_err(|_| CoreError::DecimalOverflow.into())
}

pub(super) fn parse_eastmoney(bytes: &[u8], source: &str) -> Result<(usize, Vec<ShareCapital>)> {
    let response: Value = serde_json::from_slice(bytes)?;
    let result = response
        .get("result")
        .ok_or_else(|| invalid(source, "missing result"))?;
    if result.is_null() {
        return Ok((1, vec![]));
    }
    let pages = match result.get("pages") {
        Some(value) => value
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| invalid(source, "invalid page count"))?
            .max(1),
        None => 1,
    };
    let data = result["data"]
        .as_array()
        .ok_or_else(|| invalid(source, "missing data array"))?;
    let mut rows = Vec::with_capacity(data.len());
    for row in data {
        let total_shares = &row["TOTAL_SHARES"];
        if total_shares.is_null() {
            continue;
        }
        let code = row["SECUCODE"]
            .as_str()
            .ok_or_else(|| invalid(source, "missing SECUCODE"))?;
        let Ok(security_id) = code.parse::<SecurityId>() else {
            continue;
        };
        let date = row["END_DATE"]
            .as_str()
            .and_then(|s| s.get(..10))
            .ok_or_else(|| invalid(source, "missing or short END_DATE"))?;
        rows.push(ShareCapital {
            security_id,
            change_date: date.parse()?,
            total_shares: rounded_shares(decimal(total_shares)?)?,
            circulating_shares: match row.get("LISTED_A_SHARES") {
                Some(Value::Null) => 0,
                Some(value) => rounded_shares(decimal(value)?)?,
                None => return Err(invalid(source, "missing LISTED_A_SHARES")),
            },
        });
    }
    Ok((pages, rows))
}

fn sina_cells(row: &str) -> Vec<String> {
    row.split("<td")
        .skip(1)
        .filter_map(|cell| {
            let (_, value) = cell.split_once('>')?;
            let (value, _) = value.split_once("</td>")?;
            Some(
                strip_html_tags(value)
                    .replace("&nbsp;", " ")
                    .trim()
                    .to_owned(),
            )
        })
        .collect()
}

fn sina_shares(cell: &str) -> Result<i64> {
    let value = cell.trim_end_matches("万股").trim().replace(',', "");
    if matches!(value.as_str(), "" | "-" | "--") {
        return Ok(0);
    }
    rounded_shares(
        parse_decimal_exact(&value)?
            .checked_mul(Decimal::from(10_000))
            .ok_or(CoreError::DecimalOverflow)?,
    )
}

pub(super) fn parse_sina(id: SecurityId, bytes: &[u8]) -> Result<Vec<ShareCapital>> {
    let html = std::str::from_utf8(bytes)
        .map(std::borrow::Cow::Borrowed)
        .unwrap_or_else(|_| encoding_rs::GB18030.decode(bytes).0);
    let mut rows = Vec::new();
    for table in html
        .split("<table")
        .skip(1)
        .filter_map(|s| s.split_once("</table>").map(|(t, _)| t))
    {
        let cells: Vec<_> = table.split("<tr").skip(1).map(sina_cells).collect();
        let values = |label| {
            cells
                .iter()
                .find(|cells| {
                    cells
                        .first()
                        .is_some_and(|cell| cell.trim_start_matches('·').starts_with(label))
                })
                .map(|cells| &cells[1..])
        };
        let (Some(dates), Some(totals), Some(circulating)) =
            (values("变动日期"), values("总股本"), values("流通A股"))
        else {
            continue;
        };
        if dates.len() != totals.len() || dates.len() != circulating.len() {
            return Err(invalid(&sina_path(id), "unaligned stock structure columns"));
        }
        for ((date, total), circulating) in dates.iter().zip(totals).zip(circulating) {
            if let Some(change_date) = parse_date_opt(date)? {
                rows.push(ShareCapital {
                    security_id: id,
                    change_date,
                    total_shares: sina_shares(total)?,
                    circulating_shares: sina_shares(circulating)?,
                });
            }
        }
    }
    Ok(rows)
}

pub(super) fn read_eastmoney_year(cache: &RawCache, year: i32) -> Result<Vec<ShareCapital>> {
    let read_page = |page| {
        let path = eastmoney_path(year, page);
        let (body, _) = cache
            .read_verified(&path)
            .map_err(|err| invalid(&path, &err.to_string()))?;
        parse_eastmoney(&body, &path)
    };
    let (pages, mut rows) = read_page(1)?;
    for page in 2..=pages {
        rows.extend(read_page(page)?.1);
    }
    Ok(rows)
}

fn fetch_eastmoney_year(
    client: &HttpClient,
    cache: &RawCache,
    year: i32,
) -> Result<Vec<ShareCapital>> {
    let fetch = |page| {
        let url = eastmoney_url(year, page);
        let response = client.get_bytes(&url, &[])?;
        let parsed = parse_eastmoney(&response.body, &url)?;
        Ok::<_, IngestError>((response, parsed))
    };
    let (first, (pages, mut rows)) = fetch(1)?;
    let mut remaining = Vec::new();
    for page in 2..=pages {
        let (response, (_, page_rows)) = fetch(page)?;
        rows.extend(page_rows);
        remaining.push((page, response));
    }
    let first_path = eastmoney_path(year, 1);
    match fs::remove_file(cache.meta_path(&first_path)) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
        _ => {}
    }
    for (page, response) in remaining.into_iter().chain([(1, first)]) {
        cache.write(
            &eastmoney_path(year, page),
            &response.url,
            response.status,
            &response.body,
        )?;
    }
    Ok(rows)
}

pub fn fetch_share_capital_raw(
    client: &HttpClient,
    store: &DataStore,
    cutoff: TradeDate,
    force: bool,
    securities: Option<&[SecurityInfo]>,
) -> Result<()> {
    let cache = RawCache::new(store.raw_dir());
    let mut covered = HashSet::new();
    for year in 1990..=cutoff.year() {
        let reuse = !force
            && (year < cutoff.year() || cache.is_fresh_on(&eastmoney_path(year, 1), cutoff, force));
        let rows = match reuse.then(|| read_eastmoney_year(&cache, year)) {
            Some(Ok(rows)) => rows,
            _ => fetch_eastmoney_year(client, &cache, year)?,
        };
        covered.extend(rows.into_iter().map(|row| row.security_id));
    }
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
    let stocks: Vec<_> = if let Some(securities) = securities {
        securities
            .iter()
            .filter(|s| s.security_type == SecurityType::Stock)
            .map(|s| (s.security_id, s.delist_date))
            .collect()
    } else {
        build_security_seeds_from_raw(cache.root(), cutoff)?
            .into_iter()
            .filter(|s| s.security_type == SecurityType::Stock)
            .map(|s| (s.security_id, s.delist_date))
            .collect()
    };
    for (id, delist_date) in stocks {
        let path = sina_path(id);
        let delisted = delist_date.is_some_and(|end| end <= cutoff);
        if covered.contains(&id)
            || (!force
                && if delisted {
                    cache.is_valid(&path)
                } else {
                    cache.is_fresh_on(&path, cutoff, force)
                })
        {
            continue;
        }
        let url = format!(
            "https://vip.stock.finance.sina.com.cn/corp/go.php/vCI_StockStructure/stockid/{}.phtml",
            id.code()
        );
        if let Some(response) = client.get_optional(&url, true)? {
            cache.write(&path, &url, response.status, &response.body)?;
        }
    }
    Ok(())
}
