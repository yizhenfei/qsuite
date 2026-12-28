#[path = "../../../../crates/qsuite-strategy-compiler/tests/support/qworker.rs"]
mod qworker;
use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus,
    SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_storage::StorageLayout;
use qsuite_store::DataStore;
use serde_json::Value;
use std::{collections::BTreeMap, path::PathBuf, process::Command};
pub fn market_fixture(layout: &StorageLayout, stock_count: i32, with_etfs: bool) -> Vec<TradeDate> {
    let first = if with_etfs {
        TradeDate::from_ymd(2024, 1, 3).unwrap()
    } else {
        CALENDAR_START_DATE
    };
    market_fixture_from(layout, stock_count, with_etfs, first)
}

pub fn market_fixture_from(
    layout: &StorageLayout,
    stock_count: i32,
    with_etfs: bool,
    first: TradeDate,
) -> Vec<TradeDate> {
    let store = DataStore::new(layout.market_dir());
    let first = first.days_since_epoch();
    let dates: Vec<_> = (0..120)
        .map(|row| {
            if row == 0 {
                CALENDAR_START_DATE
            } else {
                TradeDate::from_days_since_epoch(first + row + (row + 2) / 5 * 2).unwrap()
            }
        })
        .collect();
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();

    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut constituents = Vec::new();
    let mut capital = Vec::new();
    for col in 0..stock_count {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        let list_row = if col == 9 { 61 } else { 0 };
        capital.push(qsuite_core::ShareCapital {
            security_id: id,
            change_date: dates[list_row],
            total_shares: 1000,
            circulating_shares: 800,
        });
        constituents.push(IndexConstituent::new(index, id, dates[list_row], None).unwrap());
        securities
            .push(SecurityInfo::stock(id, Board::Main, "Stock", dates[list_row], None).unwrap());
        let price = |row| Decimal::from(100 + col * 6 + row as i32 * (col + 1));
        for (row, &date) in dates.iter().enumerate().skip(list_row) {
            let close = price(row);
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                pre_close: price(row.saturating_sub(1)),
                open: close,
                high: close,
                low: close,
                close,
                volume: 10_000,
                amount: close * Decimal::from(10_000),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
        }
    }
    if with_etfs {
        use qsuite_core::{FeeType, SettlementCycle};
        for code in [
            "511010.SH",
            "511260.SH",
            "511880.SH",
            "511990.SH",
            "518880.SH",
        ] {
            let id = code.parse().unwrap();
            let fee = if matches!(code, "511880.SH" | "511990.SH") {
                FeeType::MoneyMarketEtf
            } else {
                FeeType::Etf
            };
            securities.push(
                SecurityInfo::etf_with_fee_type(
                    id,
                    code,
                    dates[1],
                    None,
                    SettlementCycle::TPlus0,
                    fee,
                )
                .unwrap(),
            );
            for &date in &dates[1..] {
                let price = Decimal::new(100007, 3);
                bars.entry(date.year()).or_default().push(DailyBar {
                    security_id: id,
                    trade_date: date,
                    pre_close: price,
                    open: price,
                    high: price,
                    low: price,
                    close: price,
                    volume: 10000,
                    amount: price * Decimal::from(10000),
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                });
            }
        }
        securities.sort_by_key(|s| s.security_id);
        for rows in bars.values_mut() {
            rows.sort_by_key(|r| (r.security_id, r.trade_date));
        }
    }
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let price = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, price, price, price, price, price, 100, price).unwrap()
        })
        .collect();
    store.publish_security_info(&securities).unwrap();
    store
        .publish_index_tables(&index_bars, &constituents)
        .unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();
    store.publish_share_capital(&capital).unwrap();
    dates
}

pub fn build_bin(name: &str) -> PathBuf {
    if name == "qworker" {
        return qworker::build_qworker();
    }
    let mut cmd = Command::new(env!("CARGO"));
    cmd.args(["build", "--offline", "-p", name, "--message-format=json"]);
    if !cfg!(debug_assertions) {
        cmd.arg("--release");
    }
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| {
            let msg: Value = serde_json::from_str(line).ok()?;
            if msg["target"]["name"] == name {
                return msg["executable"].as_str().map(PathBuf::from);
            }
            None
        })
        .expect("compiled executable")
}
