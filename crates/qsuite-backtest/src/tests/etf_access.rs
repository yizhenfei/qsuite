use std::collections::BTreeMap;

use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, FeeType, RiskStatus, SecurityId, SecurityInfo,
    SettlementCycle, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{
    BarOpenContext, BaseContext, NoParams, OrderType, Qty, SecurityFilter, Strategy, StrategyMeta,
    StrategyResult, Symbol, TradingContext,
};
use rust_decimal::Decimal;
use tempfile::TempDir;

use crate::{BacktestConfig, BacktestEngine, MarketView, symbol};

const TEST_ETFS: [(&str, FeeType, SettlementCycle); 4] = [
    ("511260.SH", FeeType::Etf, SettlementCycle::TPlus0),
    ("518880.SH", FeeType::Etf, SettlementCycle::TPlus0),
    (
        "511880.SH",
        FeeType::MoneyMarketEtf,
        SettlementCycle::TPlus0,
    ),
    ("510300.SH", FeeType::Etf, SettlementCycle::TPlus1),
];

fn fixture(etf_list_offset: usize) -> (TempDir, DataStore, Vec<TradeDate>) {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let mut dates = vec![CALENDAR_START_DATE];
    for i in 0..10i32 {
        dates.push(TradeDate::from_days_since_epoch(dates[0].days_since_epoch() + i + 1).unwrap());
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();

    let stock_id: SecurityId = "600000.SH".parse().unwrap();
    let mut securities =
        vec![SecurityInfo::stock(stock_id, Board::Main, "Bank", dates[1], None).unwrap()];
    for &(code, fee_type, cycle) in &TEST_ETFS {
        let id: SecurityId = code.parse().unwrap();
        securities.push(
            SecurityInfo::etf_with_fee_type(
                id,
                code,
                dates[etf_list_offset],
                None,
                cycle,
                fee_type,
            )
            .unwrap(),
        );
    }
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();

    let mut bars: BTreeMap<i32, Vec<DailyBar>> = BTreeMap::new();
    for &d in &dates[1..] {
        let p = Decimal::new(1000, 2);
        bars.entry(d.year()).or_default().push(DailyBar {
            security_id: stock_id,
            trade_date: d,
            pre_close: p,
            open: p,
            high: p,
            low: p,
            close: p,
            volume: 100_000,
            amount: p * Decimal::from(100_000),
            trade_status: TradeStatus::Trading,
            risk_status: RiskStatus::Normal,
            has_price_limit: false,
            limit_up: Decimal::ZERO,
            limit_down: Decimal::ZERO,
        });
    }
    for &(code, _, _) in &TEST_ETFS {
        let id: SecurityId = code.parse().unwrap();
        for &d in &dates[etf_list_offset..] {
            let p = Decimal::new(100007, 3);
            bars.entry(d.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: d,
                pre_close: p,
                open: p,
                high: p,
                low: p,
                close: p,
                volume: 100_000,
                amount: p * Decimal::from(100_000),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
        }
    }
    for rows in bars.values_mut() {
        rows.sort_by_key(|r| (r.security_id, r.trade_date));
    }
    store.publish_market_tables(&[], &bars, true).unwrap();
    (dir, store, dates)
}

struct EtfTradeStrategy {
    targets: Vec<Symbol>,
    buy_day: usize,
    sell_day: Option<usize>,
    saw_stock_only_excludes_etf: bool,
    saw_etfs_only_matches: bool,
}

impl Strategy for EtfTradeStrategy {
    type Params = NoParams;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "etf-first-class".into(),
            version: "1.0.0".into(),
            description: "first-class ETF access test".into(),
        }
    }

    fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        if ctx.trade_day_index() == self.buy_day {
            let stocks = ctx.all_securities(&SecurityFilter::stocks_only());
            let etfs = ctx.all_securities(&SecurityFilter::etfs_only());
            self.saw_stock_only_excludes_etf =
                stocks.len() == 1 && stocks[0] == symbol("600000.SH".parse().unwrap());
            self.saw_etfs_only_matches = etfs.len() == self.targets.len();
            for &sym in &self.targets {
                ctx.order_target_qty(sym, Qty::shares(100), OrderType::Market)?;
            }
        }
        if self.sell_day == Some(ctx.trade_day_index()) {
            for &sym in &self.targets {
                ctx.order_target_qty(sym, Qty::ZERO, OrderType::Market)?;
            }
        }
        Ok(())
    }
}

#[test]
fn all_listed_etfs_are_first_class_tradable_without_whitelist_params() {
    let (_dir, store, dates) = fixture(1);
    let targets: Vec<Symbol> = TEST_ETFS
        .iter()
        .map(|(code, _, _)| symbol(code.parse().unwrap()))
        .collect();
    let cfg = BacktestConfig {
        start_date: dates[2],
        end_date: dates[6],
        lookback_days: 1,
        benchmark: None,
        initial_cash: Decimal::from(500_000),
        ..BacktestConfig::default()
    };
    let mut strategy = EtfTradeStrategy {
        targets,
        buy_day: 0,
        sell_day: Some(2),
        saw_stock_only_excludes_etf: false,
        saw_etfs_only_matches: false,
    };
    let result = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut strategy,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    assert!(strategy.saw_stock_only_excludes_etf);
    assert!(strategy.saw_etfs_only_matches);
    assert!(result.metrics.notices.is_empty());
    // 4 ETFs bought on day 0 and sold on day 2 = 8 fills, all zero stamp duty and 3-decimal tick.
    assert_eq!(result.fills.len(), 8);
    for fill in &result.fills {
        assert_eq!(fill.stamp_duty, Decimal::ZERO);
        assert_eq!(fill.price.scale(), 3);
        assert_eq!(fill.qty, 100);
        if fill.symbol == symbol("511880.SH".parse().unwrap()) {
            assert_eq!(fill.commission, Decimal::ZERO);
        }
    }
}

#[test]
fn pre_listing_etf_returns_none_and_rejects_with_not_listed() {
    let (_dir, store, dates) = fixture(5);
    let market = MarketView::load(&store, dates[2], dates[7], 1).unwrap();
    let bond = symbol("511260.SH".parse().unwrap());
    let mut view = market;
    view.set_day_phase(dates[2], qsuite_strategy_sdk::TradingPhase::OnBarOpen)
        .unwrap();
    assert!(view.bar(bond).is_none());
    assert!(
        view.history(bond, 5, qsuite_strategy_sdk::AdjustMode::Raw)
            .is_empty()
    );

    view.set_day_phase(dates[5], qsuite_strategy_sdk::TradingPhase::OnBarOpen)
        .unwrap();
    assert!(view.bar(bond).is_some());

    let cfg = BacktestConfig {
        start_date: dates[2],
        end_date: dates[7],
        lookback_days: 1,
        benchmark: None,
        initial_cash: Decimal::from(500_000),
        ..BacktestConfig::default()
    };
    struct RawSubmit(Symbol, bool);
    impl Strategy for RawSubmit {
        type Params = NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "raw-pre-list".into(),
                version: "1.0.0".into(),
                description: "pre-listing order reject test".into(),
            }
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 0 {
                self.1 = ctx.security_info(self.0).is_none();
                ctx.submit_order(&qsuite_strategy_sdk::OrderRequest::new(
                    self.0,
                    qsuite_strategy_sdk::Side::Buy,
                    Qty::shares(100),
                    OrderType::Market,
                ))?;
            }
            Ok(())
        }
    }
    let mut strategy = RawSubmit(bond, false);
    let result = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut strategy,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    assert!(strategy.1);
    assert!(result.fills.is_empty());
    assert_eq!(result.metrics.reject_stats.not_listed_or_delisted, 1);
}
