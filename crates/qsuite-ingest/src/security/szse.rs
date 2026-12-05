use super::*;
use calamine::{Data, DataType, Reader, Xlsx, open_workbook_from_rs};
use qsuite_core::infer_stock_board;
use std::{collections::BTreeSet, io::Cursor};

pub const SZSE_HOST: &str = "www.szse.cn";
pub const SZSE_REFERER: &str = "https://www.szse.cn/";
pub const SZSE_MIN_INTERVAL_MS: u64 = 1000;
pub const SZSE_STOCK_ACTIVE_REL: &str = "security_info/szse/stock_active.xlsx";
pub const SZSE_STOCK_DELISTED_REL: &str = "security_info/szse/stock_delisted.xlsx";
pub const SZSE_ETF_ACTIVE_REL: &str = "security_info/szse/etf_active.xlsx";
pub const SZSE_ETF_LIMIT20_REL: &str = "security_info/szse/etf_limit20.xlsx";
pub(crate) const SZSE_DATASETS: [(&str, &str, &str, &str); 4] = [
    ("1110", "tab1", "", SZSE_STOCK_ACTIVE_REL),
    ("1793_ssgs", "tab2", "", SZSE_STOCK_DELISTED_REL),
    ("1105", "tab1", "&selectJjlb=ETF", SZSE_ETF_ACTIVE_REL),
    ("1105", "tab2", "", SZSE_ETF_LIMIT20_REL),
];

pub fn szse_xlsx_url(catalog_id: &str, tab_key: &str, extra_query: &str) -> String {
    format!(
        "https://www.szse.cn/api/report/ShowReport?SHOWTYPE=xlsx&CATALOGID={catalog_id}&TABKEY={tab_key}{extra_query}"
    )
}

pub fn fetch_szse_security_raw(
    client: &HttpClient,
    cache: &RawCache,
) -> Result<ExchangeSecurityFetchReport, IngestError> {
    for (catalog, key, query, rel) in SZSE_DATASETS {
        fetch_list(
            client,
            cache,
            rel,
            &szse_xlsx_url(catalog, key, query),
            SZSE_REFERER,
        )?;
    }
    Ok(ExchangeSecurityFetchReport {
        datasets_fetched: SZSE_DATASETS.len(),
        pages_fetched: SZSE_DATASETS.len(),
    })
}

fn cell_text(cell: &Data) -> String {
    match cell {
        Data::String(s) | Data::DateTimeIso(s) => s.trim().to_owned(),
        Data::Int(i) => i.to_string(),
        Data::Float(f) => f.to_string(),
        Data::DateTime(_) => cell.as_date().map(|d| d.to_string()).unwrap_or_default(),
        _ => String::new(),
    }
}

fn read_rows<const N: usize>(
    bytes: &[u8],
    columns: [&str; N],
) -> Result<Vec<[String; N]>, IngestError> {
    let error = |e: calamine::XlsxError| parse_error(SZSE_HOST, e.to_string());
    let mut book: Xlsx<_> = open_workbook_from_rs(Cursor::new(bytes)).map_err(error)?;
    let names = book.sheet_names();
    let first = names
        .first()
        .ok_or_else(|| parse_error(SZSE_HOST, "empty workbook"))?;
    let range = book.worksheet_range(first).map_err(error)?;
    let mut rows = range.rows();
    let headers: Vec<String> = rows
        .next()
        .unwrap_or_default()
        .iter()
        .map(|cell| {
            strip_html_tags(&cell_text(cell))
                .split_whitespace()
                .collect()
        })
        .collect();
    let mut indices = [0; N];
    for (index, column) in indices.iter_mut().zip(columns) {
        *index = headers
            .iter()
            .position(|header| header == column)
            .ok_or_else(|| parse_error(SZSE_HOST, format!("missing column {column}")))?;
    }
    Ok(rows
        .map(|row| indices.map(|i| cell_text(&row[i])))
        .collect())
}

fn stock(code: &str, name: &str, listed: &str) -> Result<Option<RawSecurityRecord>, IngestError> {
    let Ok(id) = SecurityId::new(&strip_html_tags(code), Exchange::Szse) else {
        return Ok(None);
    };
    let Ok(board) = infer_stock_board(id) else {
        return Ok(None);
    };
    RawSecurityRecord::new(id, board, strip_html_tags(name), listed).map(Some)
}

pub fn parse_szse_active_stocks(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let mut records = Vec::new();
    for [code, name, listed, board] in
        read_rows(bytes, ["A股代码", "A股简称", "A股上市日期", "板块"])?
    {
        let Some(record) = stock(&code, &name, &listed)? else {
            continue;
        };
        let declared = match board.as_str() {
            "主板" => Board::Main,
            "创业板" => Board::ChiNext,
            _ => record.board,
        };
        if declared != record.board {
            return Err(parse_error(
                SZSE_HOST,
                format!("inconsistent board for {}: {declared}", record.security_id),
            ));
        }
        records.push(record);
    }
    Ok(records)
}

pub fn parse_szse_delisted_stocks(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let mut records = Vec::new();
    for [code, name, listed, end] in
        read_rows(bytes, ["证券代码", "证券简称", "上市日期", "终止上市日期"])?
    {
        if let Some(mut record) = stock(&code, &name, &listed)? {
            record.delist_date = parse_date_opt(&end)?;
            records.push(record);
        }
    }
    Ok(records)
}

fn etf_id(code: &str, kind: &str) -> Option<SecurityId> {
    if kind != "ETF" {
        return None;
    }
    SecurityId::new(&strip_html_tags(code), Exchange::Szse).ok()
}

pub fn parse_szse_etfs(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let mut records = Vec::new();
    for [code, name, kind, listed, category] in read_rows(
        bytes,
        ["基金代码", "基金简称", "基金类别", "上市日期", "投资类别"],
    )? {
        let Some(id) = etf_id(&code, &kind) else {
            continue;
        };
        let mut record = RawSecurityRecord::new(id, Board::Etf, strip_html_tags(&name), &listed)?;
        record.category_hint = optional(&category);
        records.push(record);
    }
    Ok(records)
}

pub fn parse_szse_limit20_etf_ids(bytes: &[u8]) -> Result<BTreeSet<SecurityId>, IngestError> {
    Ok(read_rows(bytes, ["基金代码", "基金类别"])?
        .into_iter()
        .filter_map(|[code, kind]| etf_id(&code, &kind))
        .collect())
}
