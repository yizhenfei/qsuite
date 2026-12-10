use crate::xlsx;
use qsuite_ingest::*;
use serde_json::json;

pub struct IndexSources;
pub const BAR_DATES: [&str; 6] = [
    "2005-04-08",
    "2005-07-01",
    "2006-01-04",
    "2007-01-15",
    "2014-10-17",
    "2025-09-08",
];

pub fn daily_response(url: &str, headers: &[(&str, &str)], days: &[&str]) -> Option<HttpResponse> {
    let (endpoint, query) = url.split_once('?')?;
    let param = |name| {
        query
            .split('&')
            .filter_map(|p| p.split_once('='))
            .find_map(|(k, v)| (k == name).then_some(v))
    };
    let in_range = |start: &str, end: &str| {
        days.iter()
            .copied()
            .filter(move |day| {
                let date = day.replace('-', "");
                date.as_str() >= start && date.as_str() <= end
            })
            .collect::<Vec<_>>()
    };
    let listed = |code, date| {
        BROAD_INDICES
            .iter()
            .any(|s| s.security_id().code() == code && date >= s.list_date)
    };
    let body = if endpoint.ends_with("/index-perf") {
        assert!(headers.contains(&("Referer", CSINDEX_REFERER)));
        let code = param("indexCode").unwrap();
        let rows: Vec<_> = in_range(param("startDate").unwrap(), param("endDate").unwrap())
            .into_iter()
            .filter(|d| listed(code, *d))
            .map(|d| {
                json!({"tradeDate":d.replace('-', ""),"open":100,"high":100,"low":100,
                "close":100,"change":0,"tradingVol":100,"tradingValue":"0.0001"})
            })
            .collect();
        json!({"code":"200","data":rows})
    } else if endpoint.ends_with("/kline/get") && param("secid") == Some("0.399006") {
        assert!(headers.contains(&("Referer", EASTMONEY_REFERER)));
        let rows: Vec<_> = in_range(param("beg").unwrap(), param("end").unwrap())
            .into_iter()
            .map(|d| format!("{d},100,100,100,100,1,10000"))
            .collect();
        json!({"data":{"klines":rows}})
    } else if endpoint.ends_with("/hisHq") {
        let code = param("code")?.strip_prefix("zs_")?;
        BROAD_INDICES
            .iter()
            .find(|s| s.security_id().code() == code)?;
        let rows: Vec<_> = in_range(param("start").unwrap(), param("end").unwrap())
            .into_iter()
            .filter(|d| listed(code, *d))
            .map(|d| json!([d, "100", "100", "0", "0", "100", "100", "1", "1"]))
            .collect();
        json!([{"status":0,"hq":rows}])
    } else if endpoint.ends_with("/fqkline/get") {
        let mut fields = param("param")?.split(',');
        let symbol = fields.next()?;
        let code = symbol.get(2..)?;
        BROAD_INDICES
            .iter()
            .find(|s| s.security_id().code() == code)?;
        fields.next()?;
        let rows: Vec<_> = in_range(
            &fields.next()?.replace('-', ""),
            &fields.next()?.replace('-', ""),
        )
        .into_iter()
        .filter(|d| listed(code, *d))
        .map(|d| json!([d, "100", "100", "100", "100", "1"]))
        .collect();
        json!({"code":0,"data":{symbol:{"day":rows}}})
    } else {
        return None;
    };
    Some(HttpResponse {
        url: url.into(),
        status: 200,
        body: body.to_string().into_bytes(),
    })
}

pub fn notice(date: &str, left: &str, right: &str, a: &str, b: &str) -> Vec<u8> {
    format!(r#"{{"data":{{"content":"<p>将于{date}调整样本股</p><table><tr><td>{left}</td><td>{right}</td></tr><tr><td>{a}</td><td>A</td><td>{b}</td><td>B</td></tr></table>"}}}}"#).into_bytes()
}
impl IndexSources {
    pub fn constituent_response(url: &str, headers: &[(&str, &str)]) -> Option<HttpResponse> {
        let index_code = ["000300", "000016", "000905"];
        let body = if let Some(code) = index_code
            .into_iter()
            .find(|c| url == csindex_cons_xls_url(c))
        {
            assert!(headers.contains(&("Referer", CSINDEX_REFERER)));
            let stock = if code == "000905" { "600001" } else { "600000" };
            xlsx::build_xlsx(&[
                &["交易所", "成份券代码", "日期"],
                &["SHH", stock, "20250908"],
            ])
        } else if url == csindex_notice_url(87) {
            notice("2005年7月1日", "调出", "调入", "600000", "600001")
        } else if url == csindex_notice_url(1593) {
            notice("2006年1月1日", "调入", "调出", "600000", "600001")
        } else if url == sina_history_component_url("000300", 1) {
            assert!(headers.contains(&("Referer", "https://vip.stock.finance.sina.com.cn/")));
            b"<tr><td>600000</td><td>2005-04-08</td><td>2005-06-30</td></tr>".to_vec()
        } else if url == sina_history_component_url("000016", 1) {
            b"<tr><td>600000</td><td>2005-04-08</td><td>2006-01-04</td></tr>".to_vec()
        } else if index_code
            .into_iter()
            .any(|c| url == sina_history_component_url(c, 2))
            || url == sina_history_component_url("000905", 1)
        {
            b"<table></table>".to_vec()
        } else {
            return None;
        };
        Some(HttpResponse {
            url: url.into(),
            status: 200,
            body,
        })
    }
}

impl HttpTransport for IndexSources {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        Ok(Self::constituent_response(url, headers)
            .or_else(|| daily_response(url, headers, &BAR_DATES))
            .unwrap_or_else(|| panic!("unexpected index URL {url}")))
    }
}
pub struct FixedBaoStock;
impl BaoStockTransport for FixedBaoStock {
    fn query_hs300(
        &mut self,
        date: qsuite_core::TradeDate,
    ) -> Result<BaoStockSnapshot, IngestError> {
        self.query_index_stocks(BaoStockIndexKind::Hs300, date)
    }
    fn query_index_stocks(
        &mut self,
        kind: BaoStockIndexKind,
        date: qsuite_core::TradeDate,
    ) -> Result<BaoStockSnapshot, IngestError> {
        let stock = match kind {
            BaoStockIndexKind::Hs300 | BaoStockIndexKind::Sz50 => "600000.SH",
            BaoStockIndexKind::Zz500 => "600001.SH",
        };
        Ok(BaoStockSnapshot {
            query_date: date,
            update_date: Some(date),
            codes: [stock.parse().unwrap()].into(),
        })
    }
}
