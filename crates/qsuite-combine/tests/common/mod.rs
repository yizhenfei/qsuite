use qsuite_core::{
    Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityInfo, TradeDate,
    TradeStatus, TradingCalendar,
};
use qsuite_eval::{EvalConfig, NeutralizeMode, UniverseSpec};
use qsuite_factor::FactorSpec;
use qsuite_factor_types::combine::{CombineConfig, CombineInputFactor, TrainParams};
use qsuite_store::DataStore;
use std::collections::BTreeMap;
use tempfile::TempDir;

pub fn fixture(change_future: bool) -> (TempDir, DataStore, Vec<TradeDate>) {
    market(change_future, 10, 120)
}

pub fn market(change_future: bool, width: u32, days: i32) -> (TempDir, DataStore, Vec<TradeDate>) {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(1990, 12, 19)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = (0..days)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let price = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, price, price, price, price, price, 100, price).unwrap()
        })
        .collect();

    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    for col in 0..width {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            let suspended = if width == 10 {
                col == 0 && row == 80
            } else {
                change_future && row == 578 && col == 1
            };
            let locked =
                width == 100 && col == 0 && ((row == 100) || (change_future && row == 578));
            let price = 100 + col * 6 + row as u32 * (col + 1);
            let open = if width == 100 && col == 0 {
                2
            } else if width == 10 && change_future && row >= 77 {
                price + (row as u32 * (10 - col) % 71) * 4
            } else {
                price
            };
            let close = if suspended { open } else { open + col % 3 };
            let volume = if suspended { 0 } else { 100 };
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: open.into(),
                high: close.into(),
                low: open.into(),
                close: close.into(),
                pre_close: open.into(),
                volume,
                amount: if width == 100 && !suspended {
                    30_000_000.into()
                } else {
                    ((open + close) * volume as u32 / 2).into()
                },
                has_price_limit: locked,
                limit_up: if locked { close.into() } else { Decimal::ZERO },
                limit_down: if locked { Decimal::ONE } else { Decimal::ZERO },
                trade_status: if suspended {
                    TradeStatus::Suspended
                } else {
                    TradeStatus::Trading
                },
                risk_status: if width == 10 && col == 1 && row == 81 {
                    RiskStatus::St
                } else {
                    RiskStatus::Normal
                },
            });
        }
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();
    if width == 100 {
        store
            .publish_share_capital(
                &(0..width)
                    .map(|i| qsuite_core::ShareCapital {
                        security_id: format!("6000{i:02}.SH").parse().unwrap(),
                        change_date: dates[0],
                        total_shares: 1_000_000_000,
                        circulating_shares: if i < 50 { 1_000_000_000 } else { 1 },
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap();
    }
    (dir, store, dates)
}

pub fn inputs() -> [CombineInputFactor; 2] {
    [
        CombineInputFactor {
            id: Some(1),
            name: "Price".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap(),
        },
        CombineInputFactor {
            id: Some(2),
            name: "Momentum".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'ts_ret(close, 3)'").unwrap(),
        },
    ]
}

pub fn configs(dates: &[TradeDate]) -> (EvalConfig, CombineConfig) {
    let mut eval = EvalConfig::new(dates[70]);
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::Market);
    eval.min_list_days = 0;
    eval.decay = 3;
    let combine = CombineConfig {
        train_window: 30,
        valid_window: 10,
        label_horizon: 3,
        retrain_every: 7,
        lgbm: TrainParams {
            num_boost_round: 16,
            early_stopping_rounds: 4,
            min_data_in_leaf: 5,
            num_threads: 1,
            ..TrainParams::default()
        },
        ..CombineConfig::default()
    };
    (eval, combine)
}
