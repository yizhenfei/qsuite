use super::{date, index, industry, market, security, xlsx};
use qsuite_core::*;
use qsuite_ingest::*;
use serde_json::json;

pub const DAYS: &[&str] = &[
    "1990-12-19",
    "1990-12-20",
    "1990-12-21",
    "2005-04-08",
    "2005-07-01",
    "2006-01-04",
    "2007-01-15",
    "2014-10-17",
    "2025-08-25",
    "2025-09-01",
    "2025-09-03",
    "2025-09-08",
    "2026-06-26",
    "2026-06-29",
    "2026-06-30",
    "2026-07-01",
    "2026-07-02",
    "2026-07-03",
    "2026-07-06",
    "2026-12-31",
    "2027-01-04",
];
const STOCKS: &[(&str, &str, &str)] = &[
    ("600000", "2005-04-08", ""),
    ("600001", "2005-04-08", "2025-09-03"),
    ("600002", "2025-08-25", ""),
    ("600003", "1990-12-19", "1990-12-21"),
    ("688001", "2026-06-26", ""),
    ("300001", "2026-06-26", ""),
];

fn price(code: &str, day: &str) -> &'static str {
    match code {
        "510300" if day >= "2027-01-04" => "4.938",
        "510300" if day >= "2026-07-02" => "9.876",
        "510300" if day >= "2026-07-01" => "4.938",
        "600000" if day >= "2026-07-03" => "4.50",
        "600000" if day >= "2026-07-02" => "4.84",
        "600000" if day >= "2026-07-01" => "4.55",
        "600000" if day >= "2026-06-30" => "9.10",
        "300001" | "688001" => "10.03",
        _ => "10",
    }
}
pub struct Bao;
impl BaoStockTransport for Bao {
    fn query_hs300(&mut self, query_date: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
        if query_date < date("2025-08-25") {
            return index::FixedBaoStock.query_hs300(query_date);
        }
        let (day, codes) = if query_date >= date("2025-09-08") {
            ("2025-09-08", vec!["600000.SH", "600002.SH"])
        } else {
            ("2025-08-25", vec!["600000.SH", "600001.SH"])
        };
        Ok(BaoStockSnapshot {
            query_date,
            update_date: Some(date(day)),
            codes: codes.into_iter().map(|id| id.parse().unwrap()).collect(),
        })
    }
    fn query_index_stocks(
        &mut self,
        kind: BaoStockIndexKind,
        date: TradeDate,
    ) -> Result<BaoStockSnapshot, IngestError> {
        if kind == BaoStockIndexKind::Hs300 {
            self.query_hs300(date)
        } else {
            index::FixedBaoStock.query_index_stocks(kind, date)
        }
    }
    fn query_stock_industry(
        &mut self,
        _: Option<SecurityId>,
    ) -> Result<Vec<BaoStockIndustryRow>, IngestError> {
        market::MarketBao.query_stock_industry(None)
    }
    fn query_dividend(
        &mut self,
        _: SecurityId,
        _: i32,
    ) -> Result<Vec<BaoStockDividendRow>, IngestError> {
        Ok(vec![])
    }
    fn query_daily_k(
        &mut self,
        id: SecurityId,
        start: TradeDate,
        end: TradeDate,
    ) -> Result<Vec<BaoStockDailyBar>, IngestError> {
        Ok(DAYS
            .iter()
            .filter(|s| (start..=end).contains(&date(s)))
            .map(|s| {
                let suspended = matches!(
                    (id.code(), *s),
                    ("600000", "2026-06-29") | ("600001", "2006-01-04")
                );
                let volume = if suspended { 0 } else { 100 };
                let p: Decimal = price(id.code(), s).parse().unwrap();
                BaoStockDailyBar {
                    trade_date: date(s),
                    pre_close: p,
                    open: p,
                    high: p,
                    low: p,
                    close: p,
                    volume,
                    // The next fetch includes a vendor correction to a closed year.
                    amount: p * Decimal::from(volume)
                        + Decimal::from(i32::from(end.year() == 2027 && *s == "2026-12-31")),
                    trade_status: if suspended {
                        TradeStatus::Suspended
                    } else {
                        TradeStatus::Trading
                    },
                    is_st: id.code() == "600002",
                }
            })
            .collect())
    }
}

pub struct Sources;
impl HttpTransport for Sources {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let year_days = || DAYS.iter().copied().filter(|d| url.contains(&d[..4]));
        let body = if url == SINA_CALENDAR_URL {
            r#"var datelist="LC/AAACAAb";"#.into()
        } else if url.contains("code=zs_000001") || url.contains("param=sh000001") {
            let rows: Vec<_> = year_days().map(|d| json!([d, "1"])).collect();
            if url.contains("sohu") {
                json!([{"status":0,"hq":rows}])
            } else {
                json!({"code":0,"data":{"sh000001":{"day":rows}}})
            }
            .to_string()
        } else if url.contains("monthList?month=") {
            json!({"data":DAYS.iter().filter(|d|url.ends_with(&d[..7])).map(|d|json!({"jyrq":d,"jybz":"1"})).collect::<Vec<_>>()}).to_string()
        } else if url == SSE_STOCK_MAIN_URL || url == SSE_STOCK_STAR_URL {
            let prefix = if url == SSE_STOCK_STAR_URL {
                "688"
            } else {
                "600"
            };
            let rows: Vec<_> = STOCKS
                .iter()
                .filter(|(code, _, _)| code.starts_with(prefix))
                .map(|(code, list, end)| {
                    json!({
                        "A_STOCK_CODE":code,"SEC_NAME_CN":code,"LIST_DATE":list,"DELIST_DATE":end
                    })
                })
                .collect();
            json!({"result":rows}).to_string()
        } else if url == szse_xlsx_url("1110", "tab1", "") {
            return Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: xlsx::build_xlsx(&[
                    &["A股代码", "A股简称", "A股上市日期", "板块"],
                    &["300001", "创业股", "2026-06-26", "创业板"],
                ]),
            });
        } else if url.contains("RPT_F10_EH_EQUITY") {
            let rows: Vec<_> = STOCKS
                .iter()
                .filter(|(_, list, _)| url.contains(&list[..4]))
                .map(|(code, list, _)| {
                    let exchange = if code.starts_with('3') { "SZ" } else { "SH" };
                    json!({"SECUCODE":format!("{code}.{exchange}"),"END_DATE":list,
                        "TOTAL_SHARES":1000,"LISTED_A_SHARES":500})
                })
                .collect();
            if rows.is_empty() {
                json!({"result":null}).to_string()
            } else {
                json!({"result":{"pages":1,"data":rows}}).to_string()
            }
        } else if url == em_orginfo_page_url(1) {
            let rows: Vec<_> = STOCKS
                .iter()
                .filter(|(code, _, _)| *code != "600003")
                .map(|(code, list, _)| {
                    let exchange = if code.starts_with('3') { "SZ" } else { "SH" };
                    json!({"SECUCODE":format!("{code}.{exchange}"),"LISTING_DATE":list})
                })
                .collect();
            json!({"result":{"pages":1,"data":rows}}).to_string()
        } else if url == sse_etf_page_url(1) {
            let rows=[("510300","沪深300ETF"),("588000","科创ETF"),("513100","跨境ETF"),("511010","国债ETF")]
                .map(|(code,name)| json!({"fundCode":code,"secNameFull":name,"fundType":"00","listingDate":"20260626"}));
            json!({"pageHelp":{"pageCount":1,"data":rows}}).to_string()
        } else if url == EM_FUND_SEARCH_URL {
            "var r=[];".into()
        } else if url == csindex_cons_xls_url("000300") || url == csindex_cons_xls_url("000905") {
            let mut rows: Vec<&[&str]> = vec![&["交易所", "成份券代码", "日期"]];
            if url == csindex_cons_xls_url("000300") {
                rows.push(&["SHH", "600000", "20250908"]);
            }
            rows.push(&["SHH", "600002", "20250908"]);
            return Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: xlsx::build_xlsx(&rows),
            });
        } else if let Some(response) = index::daily_response(url, headers, DAYS) {
            return Ok(response);
        } else if let Some(response) = index::IndexSources::constituent_response(url, headers) {
            return Ok(response);
        } else if url.starts_with("https://api.fund.eastmoney.com/f10/lsjz?") {
            assert!(headers.contains(&("Referer", "https://fundf10.eastmoney.com/")));
            json!({"ErrCode":0,"TotalCount":2,"Data":{"LSJZList":[
                {"FSRQ":"2026-06-29","DWJZ":"1.2356","LJJZ":"2.3456"},
                {"FSRQ":"2026-06-26","DWJZ":"1.2345","LJJZ":""}
            ]}})
            .to_string()
        } else if let Some(rest) =
            url.strip_prefix("https://finance.sina.com.cn/realstock/company/")
        {
            let sym = rest.split('/').next().unwrap();
            format!(r#"var KLC_KL_{sym}="";"#)
        } else if url.contains("code=cn_") {
            let code = url
                .split("code=cn_")
                .nth(1)
                .unwrap()
                .split('&')
                .next()
                .unwrap();
            let end_ymd = url.rsplit_once("&end=").map(|p| p.1).unwrap_or("99999999");
            let end_iso = format!("{}-{}-{}", &end_ymd[..4], &end_ymd[4..6], &end_ymd[6..8]);
            let rows: Vec<_> = DAYS
                .iter()
                .copied()
                .filter(|d| *d <= end_iso.as_str() && (code != "600000" || *d != "2026-06-29"))
                .map(|d| {
                    let p = price(code, d);
                    json!([d, p, p, "0", "0%", p, p, "1", "0.1"])
                })
                .collect();
            json!([{"status": 0, "hq": rows}]).to_string()
        } else if url.contains("RPT_SHAREBONUS_DET") {
            json!({
                "result": {
                    "pages": 1,
                    "data": [
                        {"SECUCODE": "600000.SH", "EX_DIVIDEND_DATE": "2026-06-30", "BONUS_IT_RATIO": 0, "BONUS_RATIO": 0, "IT_RATIO": 0, "PRETAX_BONUS_RMB": 10},
                        {"SECUCODE": "600000.SH", "EX_DIVIDEND_DATE": "2026-07-01", "BONUS_IT_RATIO": 10, "BONUS_RATIO": 10, "IT_RATIO": 0, "PRETAX_BONUS_RMB": 0},
                        {"SECUCODE": "600000.SH", "EX_DIVIDEND_DATE": "2026-07-03", "BONUS_IT_RATIO": 0, "BONUS_RATIO": 0, "IT_RATIO": 0, "PRETAX_BONUS_RMB": 3.4}
                    ]
                }
            })
            .to_string()
        } else if url.contains("RPT_IPO_ALLOTMENT") {
            json!({
                "result": {
                    "pages": 1,
                    "data": [
                        {"SECUCODE": "600000.SH", "EX_DIVIDEND_DATE": "2026-07-02", "ISSUE_PRICE": 6, "PLACING_RATIO": 2.5}
                    ]
                }
            })
            .to_string()
        } else if url.contains("vISSUE_ShareBonus") {
            if url.contains("600000") {
                r#"<table id="sharebonus_1">
                    <tr><td>A</td><td>0</td><td>0</td><td>10</td><td>实施</td><td>2026-06-30</td></tr>
                    <tr><td>A</td><td>10</td><td>0</td><td>0</td><td>实施</td><td>2026-07-01</td></tr>
                    <tr><td>A</td><td>0</td><td>0</td><td>3.4</td><td>实施</td><td>2026-07-03</td></tr>
                </table>
                <table id="sharebonus_2">
                    <tr><td>A</td><td>2.5</td><td>6</td><td>100</td><td>2026-07-02</td></tr>
                </table>"#
            } else { r#"<table id="sharebonus_1"></table><table id="sharebonus_2"></table>"# }.into()
        } else if url.contains("fhsp_") {
            if url.contains("510300") {
                "<table><tr><th>除息日</th></tr>
                    <tr><td>A</td><td>A</td><td>2026-07-01</td><td>每10份派现金1.2345678元</td></tr>
                 </table><table><tr><th>拆分折算日</th></tr>
                    <tr><td>A</td><td>2026-07-01</td><td>A</td><td>1:2</td></tr>
                    <tr><td>A</td><td>2026-07-02</td><td>A</td><td>1:0.5</td></tr>
                    <tr><td>A</td><td>2027-01-04</td><td>A</td><td>1:2</td></tr>
                 </table>"
            } else {
                "<table>除息日</table>"
            }
            .into()
        } else if url.contains("vCI_CorpInfo") {
            String::new()
        } else if url == sw_list_url(IndustryLevel::Industry, 1) {
            json!({"data":{"count":2,"results":[{"swindexcode":"801784","swindexname":"股份制银行Ⅱ"},{"swindexcode":"801785","swindexname":"城商行Ⅱ"}]}}).to_string()
        } else if url == sw_components_url("801785", 1) {
            json!({"data":{"count":1,"results":[{"stockcode":"600000","stockname":"A","beginningdate":"2026-07-01T08:00:00+08:00"}]}}).to_string()
        } else if let Ok(res) = industry::IndustrySources.get(url, headers) {
            return Ok(res);
        } else if url.contains("RPT_F10_BASIC_ORGINFO") {
            json!({"result":{"data":[]}}).to_string()
        } else if let Ok(res) = market::MarketSources.get(url, headers) {
            return Ok(res);
        } else {
            return security::SecuritySources.get(url, headers);
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.into_bytes(),
        })
    }
}
