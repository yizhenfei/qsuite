use qsuite_core::*;
use qsuite_store::DataStore;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

fn calendar_start() -> TradeDate {
    "1990-12-19".parse().unwrap()
}

fn fixture(path: &Path, stocks: usize) -> DataStore {
    let store = DataStore::new(path);
    let dates = (1..=24)
        .map(|day| format!("2024-01-{day:02}").parse::<TradeDate>().unwrap())
        .collect::<Vec<_>>();
    let mut calendar = vec![calendar_start()];
    calendar.extend_from_slice(&dates);
    store
        .publish_trading_calendar(&TradingCalendar::new(calendar).unwrap())
        .unwrap();
    let index_id = "000300.SH".parse().unwrap();
    let mut info = vec![SecurityInfo::index(index_id, "CSI 300", calendar_start(), None).unwrap()];
    let mut bars = Vec::new();
    for stock in 0..stocks {
        let code = format!("6000{stock:02}.SH");
        let security_id = code.parse().unwrap();
        info.push(
            SecurityInfo::stock(
                security_id,
                infer_stock_board(security_id).unwrap(),
                &code,
                "2010-01-04".parse().unwrap(),
                None,
            )
            .unwrap(),
        );
        let price = |day: usize| {
            let base = 10_000 + 100 * stock + day * (3 + 6 * stock);
            let noise = (day * (stock + 1) + stock) % 13;
            format!("{}.{:02}", (base + noise) / 100, (base + noise) % 100)
                .parse::<Decimal>()
                .unwrap()
        };
        for (day, &trade_date) in dates.iter().enumerate() {
            let close = price(day + 1);
            bars.push(DailyBar {
                security_id,
                trade_date,
                open: close,
                high: close,
                low: close,
                close,
                pre_close: price(day),
                volume: (10000 + 100 * stock + (day * (stock + 2)) % 19) as i64,
                amount: "1000000".parse().unwrap(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    info.sort_by_key(|security| security.security_id);
    store.publish_security_info(&info).unwrap();
    let index_price = "3000".parse().unwrap();
    let index_bars: Vec<_> = dates
        .iter()
        .map(|&trade_date| IndexDailyBar {
            index_id,
            trade_date,
            open: index_price,
            high: index_price,
            low: index_price,
            close: index_price,
            pre_close: index_price,
            volume: 1000,
            amount: "3000000".parse().unwrap(),
        })
        .collect();
    let members: Vec<_> = info
        .iter()
        .filter(|s| s.security_id != index_id)
        .map(|s| IndexConstituent {
            index_id,
            security_id: s.security_id,
            in_date: dates[0],
            out_date: None,
        })
        .collect();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store
        .publish_market_tables(&[], &BTreeMap::from([(2024, bars)]), true)
        .unwrap();
    store
}

pub const CONFIG: &str = r#"
[llm]
model = "mock"
api_key = "mock-toml-key"
reasoning_effort = "medium"
endpoint = "http://localhost"
feedback_window_rounds = 1
max_repairs = 1

[eval]
start_date = "2024-01-05"
universe = "all-stock"
neutralize = "none"
truncation = 0.25

[complexity_gate]
max_ast_depth = 4

[quality_gate]
auto_flip_sign = false
min_ic_periods = 3
min_rank_ic_mean = 0.1
min_rank_ic_ann_ir = -100.0
min_rank_ic_t_stat = -100.0
min_monotonicity_corr = -1.0
min_ir = -100.0
min_fitness = -100.0
min_margin_bps = -1000000.0
min_positive_year_ratio = 0.0
max_single_year_pnl_share = 1.0

[dedup_gate]
max_abs_rank_corr = 0.8

[budget]
max_rounds = 2
"#;

pub struct Server {
    pub dir: tempfile::TempDir,
    pub path: PathBuf,
    pub endpoint: String,
    pub listener: TcpListener,
}

impl Server {
    pub async fn new(idle: u64) -> Self {
        Self::with_stocks(idle, 10).await
    }
    pub async fn with_stocks(idle: u64, stocks: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        qsuite_storage::fs::atomic_write_str(&path,&format!("[paths]\nhome_dir='home'\nmarket_dir='market'\n[worker]\ncompute_threads=2\nidle_timeout_secs={idle}\n[llm.api_keys]\ndeepseek='mock-cli-key'\n")).unwrap();
        fixture(&dir.path().join("market"), stocks);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        Self {
            dir,
            path,
            endpoint,
            listener,
        }
    }
    pub async fn request(&self) -> (TcpStream, Value) {
        let (stream, _) = timeout(Duration::from_secs(10), self.listener.accept())
            .await
            .expect("missing HTTP request")
            .unwrap();
        let mut reader = BufReader::new(stream);
        let mut len = 0;
        let mut auth = false;
        loop {
            let mut line = String::new();
            assert!(reader.read_line(&mut line).await.unwrap() > 0);
            if line.trim().is_empty() {
                break;
            }
            let lower = line.trim().to_ascii_lowercase();
            if let Some(value) = lower.strip_prefix("content-length:") {
                len = value.trim().parse().unwrap();
            }
            if lower == "authorization: bearer mock-cli-key" {
                auth = true
            }
        }
        assert!(auth);
        let mut body = vec![0; len];
        reader.read_exact(&mut body).await.unwrap();
        (reader.into_inner(), serde_json::from_slice(&body).unwrap())
    }
}

pub async fn respond(mut socket: TcpStream, expressions: &[&str]) {
    let candidates=expressions.iter().map(|expr|json!({"hypothesis":"offline","expr_toml":if expr.starts_with("[params]"){expr.to_string()}else{format!("[steps]\noutput = '{expr}'")}})).collect::<Vec<_>>();
    let content = json!({"candidates":candidates}).to_string();
    let response=json!({"choices":[{"message":{"content":content}}],"usage":{"prompt_tokens":80,"prompt_cache_hit_tokens":30,"prompt_cache_miss_tokens":25,"completion_tokens":10,"cost":"1.25"}}).to_string();
    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",response.len()).as_bytes()).await.unwrap();
}

pub fn seed_study(
    store: &qsuite_factor_store::FactorStore,
    name: &str,
) -> qsuite_factor_store::StudyRecord {
    use qsuite_factor_store::*;
    store
        .create_study(CreateStudyInput {
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            set_default: false,
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-05".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorMining,
                segment_seq: 1,
            }],
        })
        .unwrap()
}
