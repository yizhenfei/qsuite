#[path = "xlsx.rs"]
pub(super) mod xlsx;
use qsuite_ingest::*;

pub struct SecuritySources;

impl HttpTransport for SecuritySources {
    fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        for (url_expected, headers) in [
            (
                szse_xlsx_url("1110", "tab1", ""),
                &["A股代码", "A股简称", "A股上市日期", "板块"][..],
            ),
            (
                szse_xlsx_url("1793_ssgs", "tab2", ""),
                &["证券代码", "证券简称", "上市日期", "终止上市日期"],
            ),
            (
                szse_xlsx_url("1105", "tab1", "&selectJjlb=ETF"),
                &["基金代码", "基金简称", "基金类别", "上市日期", "投资类别"],
            ),
            (szse_xlsx_url("1105", "tab2", ""), &["基金代码", "基金类别"]),
        ] {
            if url == url_expected {
                return Ok(HttpResponse {
                    url: url.into(),
                    status: 200,
                    body: xlsx::build_xlsx(&[headers]),
                });
            }
        }
        let body = if url == SSE_STOCK_MAIN_URL {
            r#"{"result":[{"A_STOCK_CODE":"600000","SEC_NAME_CN":"Stock","LIST_DATE":"19901219"}]}"#
        } else if url == SSE_STOCK_STAR_URL {
            r#"{"result":[]}"#
        } else if url == sse_etf_page_url(1) {
            r#"{"pageHelp":{"pageCount":1,"data":[{"fundCode":"510010","secNameFull":"ETF","fundType":"00","listingDate":"20170101"}]}}"#
        } else if url == em_orginfo_page_url(1) {
            r#"{"result":{"pages":1,"data":[{"SECUCODE":"600000.SH","LISTING_DATE":"1990-12-19"}]}}"#
        } else if url == EM_FUND_SEARCH_URL {
            r#"var r=[["510110","","沪深300ETF","ETF"]];"#
        } else if url == sina_fund_profile_url("510010") {
            r#"{"result":{"data":{"tzmb":"黄金"}}}"#
        } else if url.starts_with("https://q.stock.sohu.com/hisHq?code=cn_510110&") {
            r#"[{"status":0,"hq":[["2019-01-03","1","1","0","0","1","1","1","0.01"],["2019-01-02","1","1","0","0","1","1","1","0.01"]]}]"#
        } else {
            if url.contains(YUNHQ_HOST)
                || url.contains("/hisHq?code=cn_15")
                || url.ends_with("/klc_kl.js")
                || url.contains("/hisHq?code=cn_5")
                || url.contains("fundInfo")
            {
                return Err(IngestError::HttpStatus {
                    status: 404,
                    url: url.into(),
                });
            }
            panic!("unexpected security URL {url}")
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.as_bytes().into(),
        })
    }
}
