use super::market::tests::{dates, fixture};
use super::*;
use crate::{BlobAttachmentBuilder, ComputeRequest, MasterToWorker, WorkerToMaster, sha256_hex};
use flate2::{Compression, write::GzEncoder};
use qsuite_backtest_types::DailyEquityRow;
use std::io::Write;

fn row(date: TradeDate, equity: i32, n: usize, value: i32) -> DailyEquityRow {
    DailyEquityRow {
        trade_date: date,
        cash: (equity - value).into(),
        market_value: value.into(),
        total_equity: equity.into(),
        daily_return: None,
        benchmark_close: None,
        benchmark_nav: None,
        drawdown: 0.,
        position_count: n,
        turnover_amount: Decimal::ZERO,
        unrealized_pnl: Decimal::ZERO,
        margin_used: Decimal::ZERO,
        cumulative_funding: Decimal::ZERO,
    }
}

fn request(chunks: &[&str], pending: Vec<u8>) -> PortfolioCne5Request {
    let [_, t, end, last] = dates();
    let prefix_size = pending.len();
    let mut attachments = BlobAttachmentBuilder::from_prefix(pending).unwrap();
    let chunks = chunks
        .iter()
        .map(|text| {
            let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
            writer.write_all(text.as_bytes()).unwrap();
            let bytes = writer.finish().unwrap();
            let hash = sha256_hex(&bytes);
            let part = attachments.attach_bytes(&hash, &bytes).unwrap();
            (hash, part)
        })
        .collect();
    PortfolioCne5Request {
        market_manifest: "fixture".into(),
        run_id: 17,
        unlocked_end: last,
        benchmark: None,
        initial_cash: 100.into(),
        curve: vec![
            row(t, 100, 2, 100),
            row(end, 106, 0, 0),
            row(last, 106, 0, 0),
        ],
        first_part: 0,
        last_batch: true,
        next_row: 0,
        columns: 0,
        prefix_size,
        chunks,
        blobs: attachments.into_bytes(),
    }
}

#[test]
fn archive_continues_across_gzip_and_worker_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path());
    let [_, _, end, last] = dates();
    let calendar = store.read_trading_calendar().unwrap();
    let mut market = market::Snapshot::new(&store, last).unwrap();
    let stop = AtomicBool::new(false);
    let mut req = request(
        &[
            &format!("{HEADER},sector_code,sector_name\r\n2023-12-29,60000"),
            "0.SH,4,4,20,20,80,0.8,801780,\"跨\n块,记录\"\n2023-12-29,510300.SH,2,",
        ],
        Vec::new(),
    );
    req.last_batch = false;
    let bytes = MasterToWorker::Request {
        req_id: 7,
        manifest_id: Some("fixture".into()),
        estimated_core_secs: None,
        payload: ComputeRequest::PortfolioCne5(Box::new(req)),
    }
    .encode()
    .unwrap();
    let MasterToWorker::Request {
        payload: ComputeRequest::PortfolioCne5(decoded),
        ..
    } = MasterToWorker::decode(&bytes).unwrap()
    else {
        panic!("request")
    };
    let result = run(&decoded, &calendar, &mut market, &stop).unwrap();
    assert_eq!(result.days.len(), 1);
    assert_eq!(result.next_row, 0);
    assert!(!result.pending.is_empty());
    let wire = WorkerToMaster::Response {
        req_id: 7,
        result: Ok(ComputeResponse::PortfolioAttributed(Box::new(result))),
        telemetry: Default::default(),
        stats: Default::default(),
    }
    .encode()
    .unwrap();
    let WorkerToMaster::Response {
        result: Ok(ComputeResponse::PortfolioAttributed(output)),
        ..
    } = WorkerToMaster::decode(&wire).unwrap()
    else {
        panic!("response")
    };
    let mut req = request(&["2,10,10,20,0.2,,"], output.pending);
    req.first_part = 2;
    req.columns = output.columns;
    req.next_row = output.next_row;
    let mut result = run(&req, &calendar, &mut market, &stop).unwrap();
    assert_eq!(result.next_row, 3);
    assert_eq!(result.days.len(), 2);
    assert_eq!(result.days[0].0, end);
    assert_eq!(result.days[1].0, last);
    let x = &result.days[0].1;
    assert!(x.execution.abs() < 1e-12);
    assert_eq!(x.country.to_bits(), 0.008f64.to_bits());
    assert!(x.non_equity_and_cash < 0.);
    result.days[0].0 = last;
    assert!(!result.matches_request(&req));
}

#[test]
fn legacy_ledger_requires_matching_dates_market_values_and_integrity() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path());
    let [_, t, _, last] = dates();
    let calendar = store.read_trading_calendar().unwrap();
    let mut market = market::Snapshot::new(&store, last).unwrap();
    let stop = AtomicBool::new(false);
    let full = format!(
        "{HEADER}\n2023-12-29,600000.SH,2,2,20,20,40,0.4\n2023-12-29,600000.SH,3,3,20,20,60,0.6\n"
    );
    let mut req = request(&[&full], Vec::new());
    let result = run(&req, &calendar, &mut market, &stop).unwrap();
    assert_eq!(result.columns, 8);
    assert_eq!(result.days.len(), 3);
    assert!(result.days[1].1.execution < 0.);
    for text in [
        "bad header\n",
        &format!("{HEADER}\n"),
        &full.replace(",40,", ",41,"),
        &full.replace("2023-12-29", "2024-01-02"),
        &full.replace(",600000.SH,", ",invalid,"),
    ] {
        let req = request(&[text], Vec::new());
        assert!(run(&req, &calendar, &mut market, &stop).is_err(), "{text}");
    }
    assert!(
        matches!(parse_record("2023-12-29,IF2401.CCFX,-3,3,3000,3001,120,0.12",8,t).unwrap(),Holding::Future(_,-3,px) if px==Decimal::from(3001))
    );
    for tail in ["801780", "801780,银行,extra", "801780,\"银行"] {
        let row = format!("2023-12-29,600000.SH,2,2,20,20,40,0.4,{tail}");
        assert!(parse_record(&row, 10, t).is_err());
    }
    req.blobs[2] ^= 1;
    assert!(
        run(&req, &calendar, &mut market, &stop)
            .unwrap_err()
            .to_string()
            .contains("sha256")
    );
    req.unlocked_end = t;
    assert!(
        run(&req, &calendar, &mut market, &stop)
            .unwrap_err()
            .to_string()
            .contains("range")
    );
    let oversized = request(&[&"x".repeat(BACKTEST_CHUNK_SIZE + 1)], Vec::new());
    assert!(
        run(&oversized, &calendar, &mut market, &stop)
            .unwrap_err()
            .to_string()
            .contains("长度")
    );
}
