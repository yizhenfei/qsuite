use qsuite_strategy_sdk::{
    FactorView, Strategy, StrategyContext, StrategyMeta, StrategyResult, Symbol, TradingPhase,
};

use super::*;
use crate::BacktestEngine;

#[test]
fn factor_visibility_tracks_market_phase() {
    let friday = day("2024-01-05");
    let monday = day("2024-01-08");
    let sec = stock();
    let (_tmp, store) = fixture(
        &[friday, monday],
        vec![sec.clone()],
        vec![bar(&sec, friday, "10", "10"), bar(&sec, monday, "10", "10")],
        vec![],
    );
    let symbol = Symbol::from_str(STOCK);
    let other = Symbol::from_str("600001.SH");
    let rows = |value| {
        vec![
            FactorView {
                symbol: other,
                value: -1.0,
            },
            FactorView { symbol, value },
        ]
    };
    let mut config = BacktestConfig::new(friday, monday);
    config.benchmark = None;
    config.lookback_days = 0;
    config.factors.insert(
        "alpha".into(),
        BTreeMap::from([(friday, rows(1.0)), (monday, rows(2.0))]),
    );

    let mut strategy = Observe::default();
    BacktestEngine::run(&store, config, &mut strategy, &BTreeMap::new()).unwrap();
    use TradingPhase::*;
    assert_eq!(
        strategy.seen,
        [
            (Init, None),
            (BeforeTrading, None),
            (OnBarOpen, None),
            (OnBarClose, Some(1.0)),
            (AfterTrading, Some(1.0)),
            (BeforeTrading, Some(1.0)),
            (OnBarOpen, Some(1.0)),
            (OnBarClose, Some(2.0)),
            (AfterTrading, Some(2.0)),
            (Finish, None),
        ]
    );
}

#[derive(Default)]
struct Observe {
    seen: Vec<(TradingPhase, Option<f64>)>,
}

impl Observe {
    fn record(&mut self, ctx: &dyn StrategyContext) {
        let factors = ctx.factors("alpha");
        assert!(
            factors
                .windows(2)
                .all(|pair| pair[0].symbol < pair[1].symbol)
        );
        let value = ctx.factor("alpha", Symbol::from_str(STOCK));
        assert_eq!(value, factors.first().map(|entry| entry.value));
        assert_eq!(ctx.factor("missing", Symbol::from_str(STOCK)), None);
        assert!(ctx.factors("missing").is_empty());
        self.seen.push((ctx.trading_phase(), value));
    }
}

impl Strategy for Observe {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "observe".into(),
            version: "1".into(),
            description: String::new(),
        }
    }

    fn init(
        &mut self,
        ctx: &mut dyn StrategyContext,
        _: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_before_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_bar_open(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_bar_close(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_after_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_finish(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }
}

#[test]
fn cancelled_backtest_does_not_read_market_or_initialize_strategy() {
    let tmp = tempfile::tempdir().unwrap();
    let date = day("2024-01-05");
    let mut strategy = Observe::default();
    let result = BacktestEngine::run_with_options::<_, Vec<u8>>(
        &DataStore::new(tmp.path()),
        BacktestConfig::new(date, date),
        &mut strategy,
        &BTreeMap::new(),
        None,
        Some(&std::sync::atomic::AtomicBool::new(true)),
    );
    assert!(matches!(result, Err(BacktestError::Cancelled)));
    assert!(strategy.seen.is_empty());
}
