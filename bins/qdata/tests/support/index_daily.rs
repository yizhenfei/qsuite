use qsuite_core::TradeDate;
use qsuite_ingest::tushare::{
    FetchOptions, TransportError, TushareClient, TushareResponse, TushareTransport,
};
use qsuite_ingest::{RawCache, fetch_tushare_index_daily};
use serde_json::{Value, json};

struct Source {
    days: &'static [&'static str],
    cutoff: String,
}

impl TushareTransport for Source {
    fn post(&mut self, request: &Value) -> Result<TushareResponse, TransportError> {
        assert_eq!(request["api_name"], "index_daily");
        let params = &request["params"];
        let id = params["ts_code"].as_str().unwrap();
        let listed = match id {
            "399006.SZ" => "20100601",
            "000688.SH" => "20200723",
            _ => panic!("unexpected index {id}"),
        };
        let start = params["start_date"].as_str().unwrap();
        let end = params["end_date"].as_str().unwrap();
        assert!(start >= listed && end <= self.cutoff.as_str());
        assert_eq!(params["limit"], 1);
        let offset = params["offset"].as_u64().unwrap() as usize;
        let mut days = self
            .days
            .iter()
            .map(|d| d.replace('-', ""))
            .filter(|d| (start..=end).contains(&d.as_str()))
            .skip(offset);
        let items: Vec<_> = days
            .by_ref()
            .take(1)
            .map(|d| {
                json!([
                    id,
                    d,
                    "99.99995",
                    "100",
                    "101",
                    "99",
                    "100.1234",
                    "123.45",
                    "98765432.1234567"
                ])
            })
            .collect();
        let fields = [
            "ts_code",
            "trade_date",
            "pre_close",
            "open",
            "high",
            "low",
            "close",
            "vol",
            "amount",
        ];
        assert_eq!(request["fields"], fields.join(","));
        Ok(TushareResponse {
            status: 200,
            body: json!({"code":0,"data":{"fields":fields,"items":items,"has_more":days.next().is_some()}}).to_string().into_bytes(),
        })
    }
}

pub fn seed(cache: &RawCache, cutoff: TradeDate, days: &'static [&'static str]) {
    let source = Source {
        days,
        cutoff: cutoff.to_string().replace('-', ""),
    };
    let mut client = TushareClient::with_transport("test-token".into(), 0, 1, source).unwrap();
    let options = FetchOptions {
        cutoff,
        force: false,
        allow_coverage_lag: false,
    };
    fetch_tushare_index_daily(&mut client, cache, options, |_| {}).unwrap();
}
