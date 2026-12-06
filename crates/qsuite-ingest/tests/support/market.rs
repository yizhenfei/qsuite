use qsuite_core::*;
use qsuite_ingest::*;

#[path = "industry_stream.rs"]
mod industry_stream;
pub struct MarketBao;
impl BaoStockTransport for MarketBao {
    fn query_stock_industry(
        &mut self,
        code: Option<SecurityId>,
    ) -> Result<Vec<BaoStockIndustryRow>, IngestError> {
        industry_stream::industry_stream().query_stock_industry(code)
    }
    fn query_hs300(&mut self, _: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
        unreachable!()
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
        _: SecurityId,
        start: TradeDate,
        end: TradeDate,
    ) -> Result<Vec<BaoStockDailyBar>, IngestError> {
        Ok(["1990-12-19", "1990-12-20", "1991-01-02"]
            .into_iter()
            .map(|s| s.parse::<TradeDate>().unwrap())
            .filter(|d| start <= *d && *d <= end)
            .map(|trade_date| {
                let p = if trade_date == CALENDAR_START_DATE {
                    10.into()
                } else {
                    9.into()
                };
                BaoStockDailyBar {
                    trade_date,
                    pre_close: p,
                    open: p,
                    high: p,
                    low: p,
                    close: p,
                    volume: 100,
                    amount: p * Decimal::from(100),
                    trade_status: TradeStatus::Trading,
                    is_st: false,
                }
            })
            .collect())
    }
}

pub struct MarketSources;
impl HttpTransport for MarketSources {
    fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let body = if url.contains("/hisdata/klc_kl.js") {
            r#"var KLC_KL_sh600000="";"#.to_owned()
        } else if url.contains("code=cn_600000") {
            let mut rows = vec![
                r#"["1990-12-19","10","10","0","0%","10","10","1","0.1"]"#,
                r#"["1990-12-20","9","9","0","0%","9","9","1","0.09"]"#,
            ];
            if url.ends_with("19910102") {
                rows.push(r#"["1991-01-02","9","9","0","0%","9","9","1","0.09"]"#);
            }
            format!(r#"[{{"status":0,"hq":[{}]}}]"#, rows.join(","))
        } else if url.contains("/fhsp.shtml") {
            r#"<table class="tableO"><tr><th>分红记录</th></tr></table>"#.into()
        } else if url.contains("vISSUE_ShareBonus") {
            r#"<table id="sharebonus_1"><tr><td>A</td><td>0</td><td>0</td><td>10</td><td>实施</td><td>1990-12-20</td></tr></table><table id="sharebonus_2"></table>"#.into()
        } else if url.contains("bonus.html") {
            r#"<table id="bonus_table"></table>"#.into()
        } else if url.contains("RPT_SHAREBONUS") {
            r#"{"result":{"pages":1,"data":[{"SECUCODE":"600000.SH","EX_DIVIDEND_DATE":"1990-12-20","BONUS_IT_RATIO":0,"BONUS_RATIO":0,"IT_RATIO":0,"PRETAX_BONUS_RMB":10}]}}"#.into()
        } else if url.contains("RPT_IPO_ALLOTMENT") {
            r#"{"result":{"pages":1,"data":[]}}"#.into()
        } else if url.contains("BonusFinancing") {
            r#"{"fhyx":[],"pgmx":[]}"#.into()
        } else if url.contains("RPT_F10_BASIC_ORGINFO") {
            r#"{"result":{"pages":1,"data":[{"SECUCODE":"600000.SH","FORMERNAME":""}]}}"#.into()
        } else if url.contains("CompanySurvey") {
            r#"{"jbzl":[{}]}"#.into()
        } else if url == sina_corp_info_url("600000") {
            String::new()
        } else {
            return Err(IngestError::InvalidUrl(url.into()));
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.into_bytes(),
        })
    }
}
