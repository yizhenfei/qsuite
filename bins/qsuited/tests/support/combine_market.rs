use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus,
    SecurityInfo, ShareCapital, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_store::DataStore;
use std::{collections::BTreeMap, path::Path};

/// Synthetic CSI 800 calendar with eight screening windows and three extensions.
pub fn publish(root: &Path) {
    let store = DataStore::new(root);
    let anchor = TradeDate::from_ymd(2024, 12, 31)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = std::iter::once(CALENDAR_START_DATE)
        .chain(
            (-350..=45)
                .filter(|i| (i + 351) % 7 < 5)
                .map(|i| TradeDate::from_days_since_epoch(anchor + i).unwrap()),
        )
        .collect();
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    let indices = ["000300.SH", "000905.SH", "000906.SH"].map(|s| s.parse().unwrap());
    let mut securities: Vec<_> = indices
        .iter()
        .map(|&id| SecurityInfo::index(id, "Index", dates[0], None).unwrap())
        .collect();
    let mut capital = Vec::new();
    let mut daily = BTreeMap::<_, Vec<_>>::new();
    let mut constituents = Vec::new();
    for j in 0..48 {
        let id = format!("6010{j:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        capital.push(ShareCapital {
            security_id: id,
            change_date: dates[0],
            total_shares: 100_000_000,
            circulating_shares: 90_000_000,
        });
        constituents.push(
            IndexConstituent::new(indices[usize::from(j >= 20)], id, dates[0], None).unwrap(),
        );
        let price =
            |n: i64| 13000 + 135 * j + n * (j % 9) + (n * (j % 13 + 1) * 5 + 27 * j) % 181 - 90;
        for (row, &trade_date) in dates.iter().enumerate().skip(1) {
            let n = row as i64;
            let close = price(n);
            let open = close + (n * (j + 1) * 3 + 17 * j) % 79 - 39;
            let high = close.max(open) + (7 * n + 23 * j) % 94 + 20;
            let low = close.min(open) - (3 * n + 9 * j) % 108 - 30;
            let volume = 100000 + (132 * j + 71 * n * (j % 17 + 1)) % 50000;
            daily.entry(trade_date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date,
                pre_close: Decimal::new(price(n - 1), 2),
                open: Decimal::new(open, 2),
                high: Decimal::new(high, 2),
                low: Decimal::new(low, 2),
                close: Decimal::new(close, 2),
                volume,
                amount: Decimal::new(close * volume, 2),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
        }
    }
    securities.sort_by_key(|s| s.security_id);
    for rows in daily.values_mut() {
        rows.sort_by_key(|r| (r.security_id, r.trade_date));
    }
    let mut bars = Vec::new();
    for id in indices {
        for (n, &date) in dates.iter().enumerate().skip(1) {
            let p = Decimal::from(8000 + n as i32);
            bars.push(IndexDailyBar::new(id, date, p, p, p, p, p, 100, p).unwrap());
        }
    }
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&bars, &constituents).unwrap();
    store.publish_market_tables(&[], &daily, true).unwrap();
    store.publish_share_capital(&capital).unwrap();
}
