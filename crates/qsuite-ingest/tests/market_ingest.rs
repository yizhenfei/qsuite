use qsuite_core::*;
use qsuite_ingest::*;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::{self, Read, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

type StreamResponder = Box<dyn FnOnce(&str) -> Vec<u8> + Send>;

struct ScriptedStream {
    incoming: VecDeque<u8>,
    responses: VecDeque<StreamResponder>,
}
impl ScriptedStream {
    fn new(responses: Vec<StreamResponder>) -> Self {
        Self {
            incoming: VecDeque::new(),
            responses: responses.into(),
        }
    }
}
impl Write for ScriptedStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let req = std::str::from_utf8(buf).unwrap_or_default();
        if !req.contains("logout")
            && let Some(reply) = self.responses.pop_front()
        {
            self.incoming.extend(reply(req));
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Read for ScriptedStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.incoming.read(buf)
    }
}

#[test]
fn index_queries_use_their_authenticated_wire_frames() {
    for (kind, req, resp, method, symbol, stock) in [
        (
            BaoStockIndexKind::Hs300,
            "61",
            "62",
            "query_hs300_stocks",
            "sh.600000",
            "600000.SH",
        ),
        (
            BaoStockIndexKind::Sz50,
            "63",
            "64",
            "query_sz50_stocks",
            "sh.600001",
            "600001.SH",
        ),
        (
            BaoStockIndexKind::Zz500,
            "65",
            "66",
            "query_zz500_stocks",
            "sz.000001",
            "000001.SZ",
        ),
    ] {
        let date = d("2007-01-16");
        let replies: Vec<StreamResponder> = vec![Box::new(move |request| {
            let body = format!("{method}\x01anonymous\x011\x012000\x01{date}");
            assert_eq!(request, baostock_request(req, &body));
            let body = format!(
                "0\x01success\x01{method}\x01anonymous\x011\x012000\x01{{\"record\":[[\"2007-01-15\",\"{symbol}\",\"样本\"]]}}"
            );
            let frame = baostock_request(resp, &body);
            format!("{}<![CDATA[]]>\n", frame.trim_end()).into_bytes()
        })];
        let mut client = TcpBaoStockClient::from_authenticated_stream(ScriptedStream::new(replies));
        assert_eq!(
            client.query_index_stocks(kind, date).unwrap(),
            BaoStockSnapshot {
                query_date: date,
                update_date: Some(d("2007-01-15")),
                codes: [stock.parse().unwrap()].into(),
            }
        );
    }
}

#[path = "support/security.rs"]
mod support;
fn d(v: &str) -> TradeDate {
    v.parse().unwrap()
}
fn n(v: &str) -> Decimal {
    parse_decimal_exact(v).unwrap()
}
fn stock() -> SecuritySeed {
    SecuritySeed {
        security_id: "600000.SH".parse().unwrap(),
        security_type: SecurityType::Stock,
        board: infer_stock_board("600000.SH".parse().unwrap()).unwrap(),
        list_date: d("2024-01-01"),
        delist_date: None,
        is_limit_20_etf: false,
        is_recode_continuation: false,
    }
}
fn config() -> BatchConfig {
    BatchConfig {
        source_limits: BatchConfig::default().source_limits,
        workers: 2,
        source_intervals: BTreeMap::new(),
        max_retries: 1,
    }
}
#[test]
fn limiter_and_retry() {
    let limit = SourceLimiter::new(2, Duration::from_millis(3));
    let first = Instant::now();
    let a = limit.acquire();
    let b = limit.acquire();
    assert!(first.elapsed() >= Duration::from_millis(3));
    drop((a, b));
    let active = AtomicUsize::new(0);
    thread::scope(|s| {
        for _ in 0..6 {
            s.spawn(|| {
                let _permit = limit.acquire();
                assert!(active.fetch_add(1, Ordering::SeqCst) < 2);
                thread::sleep(Duration::from_millis(12));
                active.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    let calls = AtomicUsize::new(0);
    let tasks = (0..3)
        .map(|i| BatchTask {
            source: "mock".into(),
            key: i.to_string(),
            payload: i,
        })
        .collect();
    let r = run_batch(&config(), tasks, Arc::default(), |t| match t.payload {
        0 if calls.fetch_add(1, Ordering::SeqCst) > 0 => Ok(TaskResult::Fetched),
        1 => Ok(TaskResult::Skipped),
        _ => Err(IngestError::InvalidUrl(t.key.clone())),
    });
    assert_eq!((r.succeeded, r.skipped, r.failed.len()), (1, 1, 1));
    assert_eq!(r.failed[0].key, "2")
}
struct Temp(std::path::PathBuf);
impl Temp {
    fn new() -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        Self(std::env::temp_dir().join(format!(
            "n4-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        )))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn http(t: impl HttpTransport + 'static) -> HttpClient {
    HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            max_retries: 0,
            ..Default::default()
        },
        Arc::new(t),
    )
}
#[test]
fn raw_seeds() {
    let tmp = Temp::new();
    let cutoff = d("2020-01-01");
    assert!(
        build_security_seeds_from_raw(&tmp.0, cutoff)
            .unwrap_err()
            .to_string()
            .contains("--only security")
    );
    fetch_security_raw(
        &http(support::SecuritySources),
        &RawCache::new(&tmp.0),
        cutoff,
        false,
    )
    .unwrap();
    let seeds = build_security_seeds_from_raw(&tmp.0, cutoff).unwrap();
    assert_eq!(seeds.len(), 3);
    let old = seeds
        .iter()
        .find(|s| s.security_id.code() == "510110")
        .unwrap();
    assert_eq!(old.effective_year_range(cutoff), Some(2019..=2019));
    assert!(old.is_delisted_complete_by(cutoff));
    assert_eq!(old.effective_year_range(d("2018-12-31")), None)
}
const KLC: &[u8] = br#"var KLC_KL_sh510300="HX/DX6BY4/s3nAH4AoGAwxKhJY+/fHAAQFAAvvz7";"#;
#[test]
fn baostock_daily_cache_covers_narrowed_security_bounds() {
    let tmp = Temp::new();
    let cache = RawCache::new(&tmp.0);
    let mut seed = stock();
    seed.delist_date = Some(d("2024-07-01"));
    let cutoff = d("2024-12-31");
    let key = format!("market/daily_bar/baostock/{}.json", seed.security_id);
    for (host, id, start, end, needs_fetch) in [
        (
            BAOSTOCK_HOST,
            "600000.SH",
            "2023-01-01",
            "2024-12-31",
            false,
        ),
        (BAOSTOCK_HOST, "600000.SH", "2023-01-01", "2024-06-29", true),
        (BAOSTOCK_HOST, "600000.SH", "2024-01-02", "2024-12-31", true),
        (BAOSTOCK_HOST, "600001.SH", "2023-01-01", "2024-12-31", true),
        ("other", "600000.SH", "2023-01-01", "2024-12-31", true),
        (BAOSTOCK_HOST, "600000.SH", "2023-02-29", "2024-12-31", true),
    ] {
        let url = format!("baostock://{host}/daily/{id}/{start}/{end}");
        cache.write(&key, &url, 200, b"[]").unwrap();
        assert_eq!(
            market_needs_baostock(&cache, std::slice::from_ref(&seed), cutoff, false),
            needs_fetch,
            "{url}"
        );
    }
}

#[test]
fn market_prices_units_and_hints() {
    let v = decode_sina_klc_bars(KLC).unwrap();
    assert_eq!(v.len(), 2);
    assert_eq!(
        (v[0].trade_date, v[0].open, v[0].close, v[0].volume),
        (d("2012-05-28"), n("2.551"), n("2.604"), 1277518720)
    );
    assert_eq!(v[1].volume, 714948992);
    let tx=br#"{"code":0,"data":{"sh688001":{"qfqday":[["2024-01-02","1.234","1.235","1.236","1.233","1.235",{"fh":"hint"}]]}}}"#;
    let id = "688001.SH".parse().unwrap();
    assert_eq!(parse_tencent_market_bars(id, tx).unwrap()[0].volume, 124);
    assert_eq!(parse_tencent_qfq_hints(id, tx).unwrap().len(), 1);
    let sohu=br#"[{"status":0,"hq":[["2024-01-02","1.234","1.235","0.001","","1.233","1.236","1.23","2.3456"]]}]"#;
    let r = &parse_sohu_market_bars(sohu).unwrap()[0];
    assert_eq!((r.volume, r.amount), (123, Some(n("23456"))));
    let r = &parse_sse_yunhq_bars(br#"{"kline":[[20240102,1.234,1.236,1.233,1.235,123,456.1]]}"#)
        .unwrap()[0];
    assert_eq!((r.open, r.volume), (n("1.234"), 123))
}

#[test]
fn delisted_etf_fetch_skips_pingzhongdata_not_found_page() {
    struct CorporateActions;
    impl HttpTransport for CorporateActions {
        fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
            let (status, body) = if url.contains("/pingzhongdata/") {
                (200, "<title>页面未找到 - 东方财富网</title>".as_bytes())
            } else {
                (404, &[][..])
            };
            Ok(HttpResponse {
                url: url.into(),
                status,
                body: body.into(),
            })
        }
    }

    let tmp = Temp::new();
    let cache = RawCache::new(&tmp.0);
    let mut bao = MockBao {
        cancel: Arc::default(),
        calls: 0,
    };
    let ctx = MarketFetchContext {
        http: &http(CorporateActions),
        baostock: BaoStockPool::single(&mut bao),
        cache: &cache,
        cutoff_date: d("2024-12-31"),
        force: false,
        config: &config(),
        cancel_flag: Arc::default(),
    };
    let mut seed = stock();
    seed.security_id = "159917.SZ".parse().unwrap();
    seed.security_type = SecurityType::Etf;
    seed.delist_date = Some(d("2024-07-01"));
    let outcome = fetch_market_corporate_action_raw(&ctx, &[seed]);
    assert!(outcome.failed.is_empty());
    assert_eq!(outcome.skipped, 2);
    assert!(
        !cache
            .data_path("market/corporate_action/pingzhongdata/159917.SZ.js")
            .exists()
    );
}

fn zipped(body: &str) -> Vec<u8> {
    let mut enc = flate2::write::ZlibEncoder::new(vec![], Default::default());
    enc.write_all(body.as_bytes()).unwrap();
    let payload = enc.finish().unwrap();
    let mut frame = format!("00.9.10\x0196\x01{:010}", payload.len()).into_bytes();
    frame.extend(payload);
    frame.extend(b"\x0199<![CDATA[]]>\n");
    frame
}
#[test]
fn compressed_pagination() {
    let row = r#"["2024-01-02","sh.600000","1","2","1","2","1","100","200","3","0","1"]"#;
    let replies: Vec<StreamResponder> = (1..=2usize)
        .map(|page| -> StreamResponder {
            Box::new(move |req| {
                assert!(req.contains(&format!("anonymous\x01{page}\x012000")));
                let rows = vec![row; if page == 1 { 2000 } else { 1 }].join(",");
                let body = format!(
                    "0\x01success\x01query_history_k_data_plus\x01anonymous\x01{page}\x012000\x01{{\"record\":[{rows}]}}"
                );
                zipped(&body)
            })
        })
        .collect();
    let mut client = TcpBaoStockClient::from_authenticated_stream(ScriptedStream::new(replies));
    let rows = client
        .query_daily_k(stock().security_id, d("2010-01-01"), d("2024-01-02"))
        .unwrap();
    assert_eq!(rows.len(), 2001);
    let bars = parse_baostock_market_bars(&serde_json::to_vec(&rows).unwrap()).unwrap();
    assert_eq!(bars[0].trade_status, Some(TradeStatus::Suspended));
    assert_eq!(
        extract_st_dates_from_baostock(&bars),
        [d("2024-01-02")].into()
    );
    assert!(decode_baostock_frame(&zipped("1\x01error"), "96").is_err());
}
#[test]
fn risk_precedence_and_date_cutover() {
    for (end, count) in [("2021-12-31", 30), ("2022-01-01", 15)] {
        let mut s = stock();
        let end = d(end);
        s.delist_date = Some(end);
        s.list_date = d("2020-01-01");
        let dates: Vec<_> = (1..=45)
            .rev()
            .map(|n| TradeDate::from_days_since_epoch(end.days_since_epoch() - n).unwrap())
            .collect();
        let cal = TradingCalendar::new(dates.clone()).unwrap();
        let del = compute_delisting_arrangement_dates(&s, &cal, None);
        assert_eq!(del.len(), count);
        let st = BTreeSet::from([dates[0], dates[2], dates[44]]);
        let risk = resolve_daily_risk_status_map(&s, &cal, &st, &del);
        assert_eq!(risk[&dates[43]], RiskStatus::Delisting);
        assert_eq!(risk[&dates[44]], RiskStatus::Delisting);
        assert_eq!(risk[&dates[1]], RiskStatus::Normal);
        assert_eq!(risk[&dates[2]], RiskStatus::St);
        assert_eq!(
            compute_delisting_arrangement_dates(&s, &cal, Some(dates[43])).len(),
            2
        );
        s.security_type = SecurityType::Etf;
        assert!(
            resolve_daily_risk_status_map(&s, &cal, &st, &del)
                .values()
                .all(|s| *s == RiskStatus::Normal)
        )
    }
    for text in [
        "进入退市整理期交易起始日为2024年5月2日",
        "自2024年5月2日起进入退市整理期",
    ] {
        assert_eq!(
            parse_delisting_notice_start(text.as_bytes()).unwrap(),
            Some(d("2024-05-02"))
        )
    }
}

const SINA: &str = r#"<table id="sharebonus_1"><tr><td>2024-01-01</td><td>5</td><td>10</td><td>1.2345678</td><td>实施</td><td>2024-02-02</td></tr><tr><td>2024-01-01</td><td>0</td><td>1</td><td>1</td><td>预案</td><td>2024-03-02</td></tr></table><table id="sharebonus_2"><tr><td>2024-01-01</td><td>3</td><td>4.2</td><td>100</td><td>2024-03-05</td></tr></table>"#;
const F10: &str = r#"<table class="ranking"><tr><th>除息日</th></tr><tr><td>x</td><td>x</td><td>invalid</td><td>x</td></tr></table><table class="w782 comm cfxq"><tr><th>除息日</th></tr><tr><td>2024年</td><td>2024-01-15</td><td>2024-01-16</td><td>每10份派现金1.2345678元</td></tr></table><table class="w782 comm fhxq"><tr><th>拆分折算日</th></tr><tr><td>2023年</td><td>2023-01-05</td><td>折算</td><td>1:0.3709</td></tr><tr><td>2024年</td><td>2024-02-02</td><td>拆分</td><td>1:2</td></tr></table>"#;
#[test]
fn actions_precision_and_effective_date() {
    let id = stock().security_id;
    let gb = encoding_rs::GB18030.encode(SINA).0;
    let r = parse_sina_corporate_actions(id, &gb).unwrap();
    assert_eq!(r.len(), 2);
    assert_eq!(
        (r[0].cash_dividend_per_unit, r[0].bonus_ratio),
        (n("0.12345678"), n("1.5"))
    );
    assert_eq!(
        (r[1].rights_price, r[1].rights_ratio),
        (Some(n("4.2")), n("0.3"))
    );
    let q = r#"<table id="bonus_table"><tr><th>方案</th><th>A股除权除息日</th></tr><tr><td>10送5股转增10股派1.2345678元</td><td>2024-02-02</td></tr><tr><td>每股派0.12345678元</td><td>2024-03-02</td></tr></table>"#;
    let r = parse_jqka_corporate_actions(id, &encoding_rs::GBK.encode(q).0).unwrap();
    assert_eq!(r[0].bonus_ratio, n("1.5"));
    assert_eq!(r[1].cash_dividend_per_unit, n("0.12345678"));
    let r = parse_fundf10_corporate_actions(id, F10.as_bytes()).unwrap();
    assert_eq!(r[0].ex_date, d("2024-01-16"));
    assert_eq!(r[0].cash_dividend_per_unit, n("0.12345678"));
    assert_eq!(r[1].split_multiplier, Some(n("0.3709")));
    assert_eq!(r[2].split_multiplier, Some(n("2")));
    let r=parse_eastmoney_corporate_actions(id,"eastmoney_allot",br#"{"result":{"data":[{"EX_DIVIDEND_DATE":"2024-02-02","ISSUE_PRICE":2.5,"PLACING_RATIO":3}]}}"#).unwrap();
    assert_eq!(r[0].rights_ratio, n("0.3"));
    let r=parse_eastmoney_corporate_actions(id,"eastmoney_det",br#"{"result":{"data":[{"EX_DIVIDEND_DATE":"2024-02-02","BONUS_IT_RATIO":15,"BONUS_RATIO":5,"IT_RATIO":10,"PRETAX_BONUS_RMB":1.2345678}]}}"#).unwrap();
    assert_eq!(r[0].bonus_ratio, n("1.5"));
    assert_eq!(r[0].cash_dividend_per_unit, n("0.12345678"));
    let r=parse_pingzhongdata_corporate_actions(id,r#"var Data_netWorthTrend=[{"x":1704038400000,"unitMoney":"分红：每10份派现金1.2345678元"},{"x":1704038400000,"unitMoney":"拆分 1:2"}];"#.as_bytes()).unwrap();
    assert_eq!(r[0].ex_date, d("2024-01-01"));
    assert_eq!(r[1].split_multiplier, Some(n("2")));
}
struct MockBao {
    cancel: Arc<AtomicBool>,
    calls: usize,
}
impl BaoStockTransport for MockBao {
    fn query_hs300(&mut self, _: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
        unreachable!()
    }
    fn query_daily_k(
        &mut self,
        _: SecurityId,
        _: TradeDate,
        _: TradeDate,
    ) -> Result<Vec<BaoStockDailyBar>, IngestError> {
        self.calls += 1;
        self.cancel.store(true, Ordering::SeqCst);
        Ok(vec![])
    }
}
struct MockMarket;
impl HttpTransport for MockMarket {
    fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let body = if url.contains("/hisdata/klc_kl.js") {
            r#"var KLC_KL_sh600000="";"#
        } else if url.contains("/fhsp.shtml") {
            r#"<table class="tableO"><tr><th>分红记录</th></tr></table>"#
        } else if url.contains(SOHU_HOST) {
            r#"[{"status":0,"hq":[]}]"#
        } else if url.contains(EM_FUND_F10_HOST) {
            F10
        } else if url.contains("RPT_F10_BASIC_ORGINFO") {
            r#"{"result":{"pages":1,"data":[{"SECUCODE":"600000.SH","FORMERNAME":"ST历史→正常"}]}}"#
        } else if url.contains("CompanySurvey") {
            r#"{"jbzl":[{"FORMERNAME":"ST历史→正常"}]}"#
        } else if url.contains("CorpInfo") {
            "<tr><td>证券简称更名历史</td><td>ST历史</td></tr>"
        } else {
            "自2024年1月1日起进入退市整理期"
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.as_bytes().into(),
        })
    }
}
#[test]
fn interrupted_cache_resume_and_risk_archives() {
    let tmp = Temp::new();
    let cache = RawCache::new(&tmp.0);
    let cancel = Arc::new(AtomicBool::new(false));
    let mut bao = MockBao {
        cancel: cancel.clone(),
        calls: 0,
    };
    let http = http(MockMarket);
    let mut config = config();
    config.workers = 1;
    let ctx = MarketFetchContext {
        http: &http,
        cache: &cache,
        baostock: qsuite_ingest::BaoStockPool::single(&mut bao),
        cutoff_date: d("2024-12-31"),
        force: false,
        config: &config,
        cancel_flag: cancel.clone(),
    };
    let s = stock();
    let s2 = SecuritySeed {
        security_id: "600001.SH".parse().unwrap(),
        ..s
    };
    let first = fetch_market_daily_bar_raw(&ctx, &[s, s2]);
    assert!(first.cancelled);
    assert_eq!(first.succeeded, 1);
    cancel.store(false, Ordering::SeqCst);
    let second = fetch_market_daily_bar_raw(&ctx, &[s, s2]);
    assert_eq!((second.skipped, second.succeeded), (1, 1));
    cancel.store(false, Ordering::SeqCst);
    assert_eq!(fetch_market_daily_bar_raw(&ctx, &[s, s2]).skipped, 2);
    let etf = SecuritySeed {
        security_id: "510300.SH".parse().unwrap(),
        security_type: SecurityType::Etf,
        ..s
    };
    assert_eq!(fetch_market_corporate_action_raw(&ctx, &[etf]).succeeded, 1);
    assert_eq!(fetch_market_corporate_action_raw(&ctx, &[etf]).skipped, 1);
    let urls = BTreeMap::from([(s.security_id, "https://www.cninfo.com.cn/notice".into())]);
    assert_eq!(
        fetch_market_risk_history_raw(&ctx, &[s], &urls).succeeded,
        1
    );
    assert_eq!(fetch_market_risk_history_raw(&ctx, &[s], &urls).skipped, 1);
    assert!(cache.is_valid("market/risk_history/notice/600000.SH.html"))
}
#[test]
#[ignore = "uses public BaoStock, Sohu and Sina services"]
fn live_market_2024() -> Result<(), IngestError> {
    let start = d("2024-01-01");
    let end = d("2024-12-31");
    let mut bao = TcpBaoStockClient::connect_default()?;
    let client = HttpClient::new(Default::default());
    for symbol in ["600000.SH", "510300.SH"] {
        let id: SecurityId = symbol.parse()?;
        let bars = bao.query_daily_k(id, start, end)?;
        assert!(bars.len() > 200);
        let prefix = if id.exchange() == Exchange::Sse {
            "sh"
        } else {
            "sz"
        };
        let sym = format!("{prefix}{}", id.code());
        let klc_url = format!("https://{SINA_KLC_HOST}/realstock/company/{sym}/hisdata/klc_kl.js");
        let klc = client.get_bytes(&klc_url, &[])?;
        assert!(decode_sina_klc_bars(&klc.body)?.len() > 200);
        let sohu = format!(
            "https://{SOHU_HOST}/hisHq?code=cn_{}&start=20240101&end=20241231",
            id.code()
        );
        assert!(parse_sohu_market_bars(&client.get_bytes(&sohu, &[])?.body)?.len() > 200);
        if symbol == "600000.SH" {
            let rows = bao.query_dividend(id, 2024)?;
            assert!(!parse_baostock_corporate_actions(&serde_json::to_vec(&rows)?)?.is_empty())
        } else {
            let url = format!("https://{EM_FUND_F10_HOST}/fhsp_{}.html", id.code());
            let response = client.get_bytes(&url, &[])?;
            let r = parse_fundf10_corporate_actions(id, &response.body)?;
            assert!(r.iter().any(|e| e.ex_date.year() == 2024));
            assert!(r.iter().any(|e| e.split_multiplier.is_some()))
        }
    }
    let st_suspended = bao.query_daily_k("000010.SZ".parse()?, d("2026-04-28"), d("2026-04-30"))?;
    assert!(!st_suspended.is_empty());
    Ok(())
}
#[test]
fn baostock_suspended_empty_volume_and_amount() {
    let row = r#"["2026-04-29","sz.000010","3.0400","3.0400","3.0400","3.0400","3.0400","","","3","0","0"]"#;
    let body = format!(
        "0\x01success\x01query_history_k_data_plus\x01anonymous\x011\x012000\x01{{\"record\":[{row}]}}"
    );
    let replies: Vec<StreamResponder> = vec![Box::new(move |_| zipped(&body))];
    let mut client = TcpBaoStockClient::from_authenticated_stream(ScriptedStream::new(replies));
    let bars = client
        .query_daily_k(
            "000010.SZ".parse().unwrap(),
            d("2026-04-29"),
            d("2026-04-29"),
        )
        .unwrap();
    assert_eq!(bars.len(), 1);
    assert_eq!(bars[0].trade_status, TradeStatus::Suspended);
    assert_eq!(bars[0].volume, 0);
    assert_eq!(bars[0].amount, Decimal::ZERO);
    assert_eq!(bars[0].close, n("3.0400"));
}
#[test]
fn dividend_and_industry_protocol_columns() {
    let replies = [
        (
            "query_dividend_data",
            "14",
            r#"["sh.600000","","","2024-01-01","","2024-01-18","2024-01-19","","","0.12345678","说明","0.5","10送5转10","1"]"#,
            "code, dividPreNoticeDate, dividAgmPumDate, dividPlanAnnounceDate, dividPlanDate, dividRegistDate, dividOperateDate, dividPayDate, dividStockMarketDate, dividCashPsBeforeTax, dividCashPsAfterTax, dividStocksPs, dividCashStock, dividReserveToStockPs",
        ),
        (
            "query_stock_industry",
            "60",
            r#"["2024-01-01","sh.600000","浦发银行","银行","证监会"]"#,
            "updateDate,code,code_name,industry,industryClassification",
        ),
    ]
    .into_iter()
    .map(|(method, kind, record, cols)| -> StreamResponder {
        Box::new(move |req| {
            assert!(req.contains(method));
            let body = format!(
                "0\x01ok\x01{method}\x01anonymous\x011\x01200\x01{{\"record\":[{record}]}}\x01{cols}"
            );
            format!("{}<![CDATA[]]>\n", baostock_request(kind, &body).trim_end()).into_bytes()
        })
    })
    .collect();
    let mut client = TcpBaoStockClient::from_authenticated_stream(ScriptedStream::new(replies));
    let rows = client.query_dividend(stock().security_id, 2024).unwrap();
    assert_eq!(rows[0].pre_notice_date, None);
    let ev = parse_baostock_corporate_actions(&serde_json::to_vec(&rows).unwrap()).unwrap();
    assert_eq!(
        (ev[0].bonus_ratio, ev[0].cash_dividend_per_unit),
        (n("1.5"), n("0.12345678"))
    );
    assert_eq!(
        client.query_stock_industry(None).unwrap()[0].industry,
        "银行"
    );
}
#[test]
fn former_names_and_net_worth_events() {
    let v = parse_former_names_sina(
        "<tr><td>证券简称更名历史：</td><td>原名<br>*ST新名<br>退市股票</td></tr>".as_bytes(),
    )
    .unwrap();
    assert_eq!(v, ["原名", "*ST新名", "退市股票"]);
    assert!(has_historical_risk_name(&v));
    assert!(has_historical_risk_name(
        &parse_former_names_eastmoney(r#"{"jbzl":[{"FORMERNAME":"PT老股→新名"}]}"#.as_bytes())
            .unwrap()
    ));
    let r=parse_pingzhongdata_corporate_actions(stock().security_id,r#"var Data_netWorthTrend=[{"x":1704038400000,"unitMoney":"拆分：每份基金份额折算0.3709份"},{"x":1704038400000,"unitMoney":"拆分：每份基金份额折算份"}];"#.as_bytes()).unwrap();
    assert_eq!(r.len(), 1);
    assert_eq!(r[0].split_multiplier, Some(n("0.3709")))
}

struct ArchiveSources;
impl HttpTransport for ArchiveSources {
    fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let body: &[u8] = if url.contains("/klc_kl.js") {
            KLC
        } else if url.contains(YUNHQ_HOST) {
            br#"{"kline":[[20120103,1.101,1.201,1.001,1.111,1001,1112.111]]}"#
        } else if url.contains(SOHU_HOST) {
            br#"[{"status":1}]"#
        } else {
            panic!("unexpected URL {url}")
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.into(),
        })
    }
}
#[test]
fn delisted_etf_backup_integrity_and_force() {
    let tmp = Temp::new();
    let cache = RawCache::new(&tmp.0);
    let mut bao = MockBao {
        cancel: Arc::default(),
        calls: 0,
    };
    let http = http(ArchiveSources);
    let config = config();
    let mut ctx = MarketFetchContext {
        http: &http,
        cache: &cache,
        baostock: qsuite_ingest::BaoStockPool::single(&mut bao),
        cutoff_date: d("2024-01-01"),
        force: false,
        config: &config,
        cancel_flag: Arc::default(),
    };
    let etf = SecuritySeed {
        security_id: "510110.SH".parse().unwrap(),
        list_date: d("2012-01-01"),
        delist_date: Some(d("2013-01-01")),
        security_type: SecurityType::Etf,
        board: Board::Etf,
        is_limit_20_etf: false,
        is_recode_continuation: false,
    };
    let r = fetch_market_daily_bar_raw(&ctx, &[etf]);
    assert_eq!(r.succeeded, 1, "{:?}", r.failed);
    ctx.cutoff_date = d("2025-01-01");
    assert_eq!(fetch_market_daily_bar_raw(&ctx, &[etf]).skipped, 1);
    std::fs::write(
        cache.data_path("market/daily_bar/sse_yunhq/510110.SH.json"),
        "corrupt",
    )
    .unwrap();
    let r = fetch_market_daily_bar_raw(&ctx, &[etf]);
    assert_eq!((r.succeeded, r.skipped), (1, 0));
    ctx.force = true;
    assert_eq!(fetch_market_daily_bar_raw(&ctx, &[etf]).succeeded, 1);
}

#[test]
fn scheduler_prevents_head_of_line_blocking_and_reports_progress() {
    let mut tasks = Vec::new();
    for i in 0..3 {
        tasks.push(BatchTask {
            source: "slow".into(),
            key: format!("slow/{i}"),
            payload: i,
        });
    }
    for i in 0..4 {
        tasks.push(BatchTask {
            source: "fast".into(),
            key: format!("fast/{i}"),
            payload: i,
        });
    }
    let order = Mutex::new(Vec::new());
    let events = Mutex::new(Vec::new());
    let cfg = BatchConfig {
        source_limits: BatchConfig::default().source_limits,
        workers: 2,
        source_intervals: BTreeMap::new(),
        max_retries: 0,
    };
    let outcome = run_batch_with_progress(
        &cfg,
        tasks,
        Arc::default(),
        |t| {
            if t.source == "slow" {
                thread::sleep(Duration::from_millis(60));
                order.lock().unwrap().push(t.key.clone());
                Ok(TaskResult::Fetched)
            } else {
                order.lock().unwrap().push(t.key.clone());
                if t.payload == 3 {
                    Ok(TaskResult::Skipped)
                } else {
                    Ok(TaskResult::Fetched)
                }
            }
        },
        |p| {
            events
                .lock()
                .unwrap()
                .push((p.done, p.total, p.succeeded, p.skipped, p.failed));
        },
    );
    assert_eq!(
        (outcome.succeeded, outcome.skipped, outcome.failed.len()),
        (6, 1, 0)
    );
    let order = order.into_inner().unwrap();
    let fast_positions: Vec<_> = order
        .iter()
        .enumerate()
        .filter(|(_, k)| k.starts_with("fast/"))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(fast_positions.len(), 4);
    assert!(
        fast_positions.iter().all(|&pos| pos < 5),
        "fast source should not wait behind slow source queue: {order:?}"
    );
    let mut events = events.into_inner().unwrap();
    events.sort();
    assert_eq!(events.len(), 7);
    assert_eq!(events.last().copied(), Some((7, 7, 6, 1, 0)));
}

#[test]
fn baostock_session_expired_04_frame_reconnects() {
    let expired = "00.9.10\x0104\x01000000001410001001\x01用户未登录\x014162113325<![CDATA[]]>\n"
        .as_bytes()
        .to_vec();
    let initial = ScriptedStream::new(vec![Box::new(move |_| expired)]);
    let reconnects = Arc::new(AtomicUsize::new(0));
    let reconnects_cb = Arc::clone(&reconnects);
    let mut client = TcpBaoStockClient::with_reconnector(initial, move || {
        reconnects_cb.fetch_add(1, Ordering::SeqCst);
        let row = r#"["2024-01-02","sh.600000","1","2","1","2","1","100","200","3","1","0"]"#;
        let body = format!(
            "0\x01success\x01query_history_k_data_plus\x01anonymous\x011\x012000\x01{{\"record\":[{row}]}}"
        );
        Ok(ScriptedStream::new(vec![Box::new(move |_| zipped(&body))]))
    });
    let bars = client
        .query_daily_k(stock().security_id, d("2024-01-02"), d("2024-01-02"))
        .unwrap();
    assert_eq!(bars.len(), 1);
    assert_eq!(reconnects.load(Ordering::SeqCst), 1);
}

#[test]
fn baostock_corrupt_header_invalidates_stream_across_calls() {
    let stale_initial = ScriptedStream::new(vec![
        Box::new(|_| b"GARBAGE_DESYNC_STREAM".to_vec()),
        Box::new(|_| panic!("broken stream must not be reused")),
    ]);
    let allow_reconnect = Arc::new(AtomicBool::new(false));
    let allow_cb = Arc::clone(&allow_reconnect);
    let mut client = TcpBaoStockClient::with_reconnector(stale_initial, move || {
        if !allow_cb.load(Ordering::SeqCst) {
            return Err(io::Error::new(io::ErrorKind::ConnectionRefused, "busy").into());
        }
        let row = r#"["2024-01-02","sh.600000","1","2","1","2","1","100","200","3","1","0"]"#;
        let body = format!(
            "0\x01success\x01query_history_k_data_plus\x01anonymous\x011\x012000\x01{{\"record\":[{row}]}}"
        );
        Ok(ScriptedStream::new(vec![Box::new(move |_| zipped(&body))]))
    });
    assert!(matches!(
        client.query_daily_k(stock().security_id, d("2024-01-02"), d("2024-01-02")),
        Err(IngestError::Io(_))
    ));
    allow_reconnect.store(true, Ordering::SeqCst);
    let bars = client
        .query_daily_k(stock().security_id, d("2024-01-02"), d("2024-01-02"))
        .unwrap();
    assert_eq!(bars.len(), 1);
}

#[test]
fn baostock_app_error_is_non_retryable_parse_error() {
    let initial = ScriptedStream::new(vec![Box::new(|_| zipped("1\x01bad query"))]);
    let reconnects = Arc::new(AtomicUsize::new(0));
    let reconnects_cb = Arc::clone(&reconnects);
    let mut client = TcpBaoStockClient::with_reconnector(initial, move || {
        reconnects_cb.fetch_add(1, Ordering::SeqCst);
        Ok(ScriptedStream::new(vec![]))
    });
    let err = client
        .query_daily_k(stock().security_id, d("2024-01-02"), d("2024-01-02"))
        .unwrap_err();
    assert!(matches!(err, IngestError::Parse { ref source, .. } if source == "baostock"));
    assert_eq!(reconnects.load(Ordering::SeqCst), 0);
}

#[test]
fn scheduler_cancels_immediately_on_baostock_blacklist() {
    let cfg = BatchConfig {
        workers: 1,
        source_limits: BTreeMap::from([(BAOSTOCK_HOST.into(), 1)]),
        source_intervals: BTreeMap::new(),
        max_retries: 2,
    };
    let tasks = vec![
        BatchTask {
            source: BAOSTOCK_HOST.into(),
            key: "s0".into(),
            payload: (),
        },
        BatchTask {
            source: BAOSTOCK_HOST.into(),
            key: "s1".into(),
            payload: (),
        },
    ];
    let attempts = Arc::new(AtomicUsize::new(0));
    let cancel = Arc::new(AtomicBool::new(false));
    let out = run_batch(&cfg, tasks, Arc::clone(&cancel), |_| {
        attempts.fetch_add(1, Ordering::SeqCst);
        Err(IngestError::Parse {
            source: "baostock".into(),
            detail: "BaoStock 10001011: 用户被列入黑名单".into(),
        })
    });
    assert!(out.cancelled);
    assert!(cancel.load(Ordering::Acquire));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(out.failed.len(), 1);
    assert!(out.failed[0].detail.contains("10001011"));
}

#[test]
fn baostock_concurrency_and_scheduler_waits_for_saturated_source() {
    assert_eq!(BAOSTOCK_MAX_CONCURRENCY, 2);
    assert_eq!(BatchConfig::default().source_limits[BAOSTOCK_HOST], 2);
    assert_eq!(
        BatchConfig::default().source_intervals[BAOSTOCK_HOST],
        Duration::from_millis(resolved_baostock_min_interval_ms())
    );

    let mut cfg = BatchConfig {
        workers: 4,
        source_limits: BTreeMap::from([("fast".into(), 3), ("limited".into(), 2)]),
        source_intervals: BTreeMap::new(),
        max_retries: 0,
    };
    cfg.source_intervals.clear();
    let tasks = vec![
        BatchTask {
            source: "fast".into(),
            key: "f0".into(),
            payload: (),
        },
        BatchTask {
            source: "limited".into(),
            key: "l0".into(),
            payload: (),
        },
        BatchTask {
            source: "limited".into(),
            key: "l1".into(),
            payload: (),
        },
        BatchTask {
            source: "limited".into(),
            key: "l2".into(),
            payload: (),
        },
        BatchTask {
            source: "limited".into(),
            key: "l3".into(),
            payload: (),
        },
        BatchTask {
            source: "limited".into(),
            key: "l4".into(),
            payload: (),
        },
    ];
    let active = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let outcome = run_batch(&cfg, tasks, Arc::default(), |t| {
        if t.source == "limited" {
            let now = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(25));
            active.fetch_sub(1, Ordering::SeqCst);
        } else {
            thread::sleep(Duration::from_millis(5));
        }
        Ok(TaskResult::Fetched)
    });
    assert_eq!((outcome.succeeded, outcome.failed.len()), (6, 0));
    assert_eq!(peak.load(Ordering::SeqCst), 2);
}

#[test]
fn sohu_corporate_action_parser() {
    let id: SecurityId = "600000.SH".parse().unwrap();
    let html = r#"
        <table class="tableO">
            <tr><th class="bgGray1" colspan="3">分配预案</th></tr>
            <tr><td class="bgGray3">预案公告日</td><td class="bgGray3">2026-08-18</td><td>不分配不转增</td></tr>
        </table>
        <table class="tableO">
            <tr><th class="bgGray1" colspan="3">分红记录</th></tr>
            <tr><td class="bgGray3">除权除息日</td><td class="bgGray3">2000-07-06</td><td rowspan="2">每10股派息1.5元</td></tr>
            <tr><td>分红年度</td><td></td></tr>
            <tr><td class="bgGray3">除权除息日</td><td class="bgGray3">2026-05-08</td><td rowspan="2">转增5股；每10股派息15.0元(税后15.0元)</td></tr>
        </table>
        <table class="tableO">
            <tr><th class="bgGray1" colspan="3">配股记录</th></tr>
            <tr><td class="bgGray3">除权日</td><td class="bgGray3"></td><td rowspan="2">每--股配1股；配股价3.56元</td></tr>
            <tr><td class="bgGray3">除权日</td><td class="bgGray3">2024-02-02</td><td rowspan="2">每10股配3股；配股价4.2元</td></tr>
        </table>
    "#;
    let events = parse_sohu_corporate_actions(id, html.as_bytes()).unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].source, "sohu_div");
    assert_eq!(
        (events[0].ex_date, events[0].cash_dividend_per_unit),
        (d("2000-07-06"), n("0.15"))
    );
    assert_eq!(
        (
            events[1].ex_date,
            events[1].bonus_ratio,
            events[1].cash_dividend_per_unit
        ),
        (d("2026-05-08"), n("0.5"), n("1.5"))
    );
    assert_eq!(
        (
            events[2].ex_date,
            events[2].rights_ratio,
            events[2].rights_price
        ),
        (d("2024-02-02"), n("0.3"), Some(n("4.2")))
    );
}

#[test]
fn eastmoney_bulk_pagination_and_delisted_only_bf_tasks() {
    struct BulkMock(Arc<Mutex<Vec<String>>>);
    impl HttpTransport for BulkMock {
        fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
            self.0.lock().unwrap().push(url.to_owned());
            let body = if url.contains("RPT_SHAREBONUS_DET") {
                if url.ends_with("pageNumber=1") {
                    r#"{"result":{"pages":2,"data":[{"SECUCODE":"600000.SH","EX_DIVIDEND_DATE":"2024-06-01","BONUS_IT_RATIO":0,"BONUS_RATIO":0,"IT_RATIO":0,"PRETAX_BONUS_RMB":2.0}]}}"#
                } else {
                    r#"{"result":{"pages":2,"data":[{"SECUCODE":"600001.SH","EX_DIVIDEND_DATE":"2024-06-02","BONUS_IT_RATIO":5,"BONUS_RATIO":5,"IT_RATIO":0,"PRETAX_BONUS_RMB":1.0}]}}"#
                }
            } else if url.contains("RPT_IPO_ALLOTMENT") {
                r#"{"result":{"pages":1,"data":[{"SECUCODE":"600000.SH","EX_DIVIDEND_DATE":"2024-07-01","ISSUE_PRICE":8.5,"PLACING_RATIO":2.0}]}}"#
            } else if url.contains("RPT_F10_BASIC_ORGINFO") {
                if url.ends_with("pageNumber=1") {
                    r#"{"result":{"pages":2,"data":[{"SECUCODE":"600000.SH","FORMERNAME":"*ST浦发"}]}}"#
                } else {
                    r#"{"result":{"pages":2,"data":[{"SECUCODE":"600001.SH","FORMERNAME":"正常名称"}]}}"#
                }
            } else if url.contains("vISSUE_ShareBonus") && url.contains("600000") {
                r#"<table id="sharebonus_1"><tr><td>A</td><td>0</td><td>0</td><td>2.0</td><td>实施</td><td>2024-06-01</td></tr></table><table id="sharebonus_2"><tr><td>A</td><td>2.0</td><td>8.5</td><td>0</td><td>2024-07-01</td></tr></table>"#
            } else if url.contains("vISSUE_ShareBonus") {
                r#"<table id="sharebonus_1"></table><table id="sharebonus_2"></table>"#
            } else if url.contains("/fhsp.shtml") {
                r#"<table class="tableO"><tr><th>分红记录</th></tr></table>"#
            } else if url.contains("BonusFinancing") {
                r#"{"fhyx":[],"pgmx":[]}"#
            } else if url.contains("CorpInfo") {
                ""
            } else {
                return Err(IngestError::InvalidUrl(url.into()));
            };
            Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: body.as_bytes().into(),
            })
        }
    }

    let tmp = Temp::new();
    let cache = RawCache::new(&tmp.0);
    let bao_bar = serde_json::to_vec(&vec![BaoStockDailyBar {
        trade_date: d("2024-01-02"),
        pre_close: n("10"),
        open: n("10"),
        high: n("10"),
        low: n("10"),
        close: n("10"),
        volume: 100,
        amount: n("1000"),
        trade_status: TradeStatus::Trading,
        is_st: false,
    }])
    .unwrap();
    for sym in ["600000.SH", "600001.SH"] {
        cache
            .write(
                &format!("market/daily_bar/baostock/{sym}.json"),
                "fixture",
                200,
                &bao_bar,
            )
            .unwrap();
    }
    let urls = Arc::new(Mutex::new(Vec::new()));
    let http = http(BulkMock(Arc::clone(&urls)));
    let mut bao = MockBao {
        cancel: Arc::default(),
        calls: 0,
    };
    let mut cfg = config();
    cfg.workers = 2;
    let ctx = MarketFetchContext {
        http: &http,
        cache: &cache,
        baostock: qsuite_ingest::BaoStockPool::single(&mut bao),
        cutoff_date: d("2024-12-31"),
        force: false,
        config: &cfg,
        cancel_flag: Arc::default(),
    };
    let active = stock();
    let delisted = SecuritySeed {
        security_id: "600001.SH".parse().unwrap(),
        delist_date: Some(d("2024-10-01")),
        ..stock()
    };
    let missing = SecuritySeed {
        security_id: "600002.SH".parse().unwrap(),
        ..active
    };
    let seeds = [active, delisted, missing];
    let ca = fetch_market_corporate_action_raw(&ctx, &seeds);
    assert_eq!((ca.succeeded, ca.failed.len()), (5, 0));
    let rh = fetch_market_risk_history_raw(&ctx, &seeds, &BTreeMap::new());
    assert_eq!((rh.succeeded, rh.failed.len()), (0, 0));

    let det_map = parse_eastmoney_bulk_corporate_actions(
        "eastmoney_det",
        &cache
            .read_verified("market/corporate_action/eastmoney_det_bulk/all.json")
            .unwrap()
            .0,
    )
    .unwrap();
    assert_eq!(det_map[&seeds[0].security_id].len(), 1);
    assert_eq!(det_map[&seeds[1].security_id].len(), 1);

    let allot_map = parse_eastmoney_bulk_corporate_actions(
        "eastmoney_allot",
        &cache
            .read_verified("market/corporate_action/eastmoney_allot_bulk/all.json")
            .unwrap()
            .0,
    )
    .unwrap();
    assert_eq!(allot_map[&seeds[0].security_id][0].rights_ratio, n("0.2"));

    let seen = urls.lock().unwrap();
    assert_eq!(
        seen.iter().filter(|u| u.contains("BonusFinancing")).count(),
        1
    );
    assert!(
        seen.iter()
            .any(|u| u.contains("BonusFinancing") && u.contains("SH600001"))
    );
    let sina: Vec<_> = seen
        .iter()
        .filter(|u| u.contains("vISSUE_ShareBonus"))
        .collect();
    assert_eq!(sina.len(), 2);
    assert!(sina.iter().any(|u| u.contains("600001")));
    assert!(sina.iter().any(|u| u.contains("600002")));
    assert!(
        seen.iter()
            .filter(|u| u.contains("RPT_SHAREBONUS_DET") || u.contains("RPT_IPO_ALLOTMENT"))
            .all(|u| u.contains("&sortColumns=SECURITY_CODE,EX_DIVIDEND_DATE&sortTypes=1,1"))
    );
    assert!(!seen.iter().any(|u| u.contains("/fhsp.shtml")));
    assert!(!seen.iter().any(|u| u.contains("vCI_CorpInfo")));
    assert!(!seen.iter().any(|u| u.contains("RPT_F10_BASIC_ORGINFO")));
    assert!(!seen.iter().any(|u| u.contains("bonus.html")));
    assert!(!seen.iter().any(|u| u.contains("CompanySurvey")));
}
