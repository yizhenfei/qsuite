use crate::xlsx;
use qsuite_ingest::*;

pub struct IndexSources;
pub const BAR_DATES: [&str; 4] = ["2005-04-08", "2005-07-01", "2006-01-04", "2025-09-08"];
pub fn notice(date: &str, left: &str, right: &str, a: &str, b: &str) -> Vec<u8> {
    format!(r#"{{"data":{{"content":"<p>将于{date}调整样本股</p><table><tr><td>{left}</td><td>{right}</td></tr><tr><td>{a}</td><td>A</td><td>{b}</td><td>B</td></tr></table>"}}}}"#).into_bytes()
}
impl HttpTransport for IndexSources {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let body = if url == csindex_cons_xls_url("000300") {
            assert!(headers.contains(&("Referer", CSINDEX_REFERER)));
            xlsx::build_xlsx(&[
                &["交易所", "成份券代码", "日期"],
                &["SHH", "600000", "20250908"],
            ])
        } else if url == csindex_notice_url(87) {
            notice("2005年7月1日", "调出", "调入", "600000", "600001")
        } else if url == csindex_notice_url(1593) {
            notice("2006年1月1日", "调入", "调出", "600000", "600001")
        } else if url == sina_history_component_url("000300", 1) {
            assert!(headers.contains(&("Referer", "https://vip.stock.finance.sina.com.cn/")));
            b"<tr><td>600000</td><td>2005-04-08</td><td>2005-06-30</td></tr>".to_vec()
        } else if url == sina_history_component_url("000300", 2) {
            b"<table></table>".to_vec()
        } else if let Some(body) = index_daily_response(url, &BAR_DATES) {
            body
        } else {
            panic!("unexpected index URL {url}")
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body,
        })
    }
}
pub fn index_daily_response(url: &str, dates: &[&str]) -> Option<Vec<u8>> {
    for code in ["000300", "000852", "000906"] {
        if url.contains(&format!("index-perf?indexCode={code}")) {
            let rows = dates.iter().map(|d| format!(
                r#"{{"tradeDate":"{}","open":100,"high":100,"low":100,"close":100,"change":0,"tradingVol":100,"tradingValue":"0.0001"}}"#,
                d.replace('-', ""),
            )).collect::<Vec<_>>();
            return Some(format!(r#"{{"code":"200","data":[{}]}}"#, rows.join(",")).into_bytes());
        }
        if url.contains(&format!("code=zs_{code}")) {
            let rows = dates
                .iter()
                .filter(|d| url.contains(&format!("start={}0101", &d[..4])))
                .map(|d| format!(r#"["{d}","100","100","0","0","100","100","1","1"]"#))
                .collect::<Vec<_>>();
            return Some(format!(r#"[{{"status":0,"hq":[{}]}}]"#, rows.join(",")).into_bytes());
        }
        if url.contains(&format!("param=sh{code}")) {
            let rows = dates
                .iter()
                .filter(|d| url.contains(&format!("day,{}-01-01", &d[..4])))
                .map(|d| format!(r#"["{d}","100","100","100","100","1"]"#))
                .collect::<Vec<_>>();
            return Some(
                format!(
                    r#"{{"code":0,"data":{{"sh{code}":{{"day":[{}]}}}}}}"#,
                    rows.join(","),
                )
                .into_bytes(),
            );
        }
    }
    None
}
pub struct FixedBaoStock;
impl BaoStockTransport for FixedBaoStock {
    fn query_hs300(
        &mut self,
        date: qsuite_core::TradeDate,
    ) -> Result<BaoStockSnapshot, IngestError> {
        Ok(BaoStockSnapshot {
            query_date: date,
            update_date: Some(date),
            codes: ["600000.SH".parse().unwrap()].into(),
        })
    }
}
