use qsuite_core::*;
use qsuite_store::DataStore;
use std::{collections::BTreeMap, path::Path};
fn calendar_start() -> TradeDate {
    "1990-12-19".parse().unwrap()
}

pub fn fixture(path: &Path, stocks: usize) -> DataStore {
    fixture_days(path, stocks, 24)
}

pub fn fixture_days(path: &Path, stocks: usize, days: i32) -> DataStore {
    let store = DataStore::new(path);
    let first = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    let dates = (0..days)
        .map(|day| TradeDate::from_days_since_epoch(first + day).unwrap())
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
