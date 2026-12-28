pub mod market;
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

pub const CONFIG: &str = r#"
[llm]
model = "mock"
api_key = "mock-toml-key"
reasoning_effort = "medium"
endpoint = "http://localhost"
feedback_window_rounds = 1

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
        market::fixture(&dir.path().join("market"), stocks);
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

#[allow(dead_code)]
pub fn seed_range(
    store: &qsuite_factor_service::FactorService,
    name: &str,
    start_date: &str,
    end_date: &str,
) -> qsuite_factor_service::MiningArenaRecord {
    use qsuite_factor_service::*;
    store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            start_date,
            end_date,
            ..Default::default()
        })
        .unwrap()
}

pub fn seed_study(
    store: &qsuite_factor_service::FactorService,
    name: &str,
) -> qsuite_factor_service::StudyRecord {
    use qsuite_factor_service::*;
    store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[StudySegmentInput {
                name: "Screening".into(),
                start_date: "2024-01-05".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
        })
        .unwrap()
}
