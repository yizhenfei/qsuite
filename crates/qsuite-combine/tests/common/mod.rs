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
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(1990, 12, 19)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = (0..120)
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
    for col in 0..10_u32 {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            let suspended = col == 0 && row == 80;
            let price = 100 + col * 6 + row as u32 * (col + 1);
            let open = if change_future && row >= 77 {
                price + (row as u32 * (10 - col) % 71) * 4
            } else {
                price
            };
            let close = open + col % 3;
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
                amount: ((open + close) * volume as u32 / 2).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: if suspended {
                    TradeStatus::Suspended
                } else {
                    TradeStatus::Trading
                },
                risk_status: if col == 1 && row == 81 {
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
