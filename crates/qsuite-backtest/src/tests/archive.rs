use super::*;
use crate::{BacktestEngine, MarketView};
use qsuite_strategy_sdk::{
    BarOpenContext, BaseContext, NoParams, OrderType, Qty, Strategy, StrategyMeta, StrategyResult,
    Symbol, TradingContext,
};

struct Buy;
impl Strategy for Buy {
    type Params = NoParams;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "test".into(),
            version: "1".into(),
            description: String::new(),
        }
    }
    fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        if ctx.trade_day_index() == 0 {
            ctx.order_target_qty(Symbol::from_str(STOCK), Qty::shares(100), OrderType::Market)?;
        }
        Ok(())
    }
}

#[test]
fn csv_matches_ledger_through_split_suspension_and_delisting() {
    let days = [
        day("2024-01-02"),
        day("2024-01-03"),
        day("2024-01-04"),
        day("2024-01-08"),
    ];
    let mut sec = stock();
    sec.delist_date = Some(day("2024-01-06"));
    let mut bars = vec![
        bar(&sec, days[0], "10", "10"),
        bar(&sec, days[1], "7.14", "7.14"),
        bar(&sec, days[2], "7.14", "7.14"),
    ];
    bars[0].volume = 100_000;
    bars[0].amount = d("1000000");
    bars[2].trade_status = TradeStatus::Suspended;
    bars[2].volume = 0;
    bars[2].amount = Decimal::ZERO;
    let event = CorporateAction {
        share_multiplier: d("1.4"),
        cum_adj_factor: d("1.4"),
        ..action(&sec, days[1], ActionKind::Ordinary)
    };
    let (_tmp, store) = fixture(&days, vec![sec], bars, vec![event]);
    let mut config = BacktestConfig::new(days[0], days[3]);
    config.benchmark = None;
    let market = MarketView::load(&store, days[0], days[3], 0).unwrap();
    let mut csv = Vec::new();
    let result = BacktestEngine::run_with_outputs(
        market,
        config,
        &mut Buy,
        &BTreeMap::new(),
        (None::<&mut Vec<u8>>, Some(&mut csv)),
        None,
        None,
    )
    .unwrap();
    let mut lines = std::str::from_utf8(&csv).unwrap().lines();
    assert_eq!(
        lines.next(),
        Some(
            "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name"
        )
    );
    assert_eq!(result.fills.len(), 1);
    for (row, (qty, sellable)) in
        result
            .equity_curve
            .iter()
            .zip([("100", "0"), ("140", "140"), ("140", "140")])
    {
        let cols = lines.next().unwrap().split(',').collect::<Vec<_>>();
        assert_eq!(cols.len(), 10);
        assert_eq!(cols[0], row.trade_date.to_string());
        assert_eq!(&cols[1..4], &[STOCK, qty, sellable]);
        assert_eq!(d(cols[5]) * d(qty), d(cols[6]));
        assert_eq!(d(cols[6]), row.market_value);
        assert_eq!(
            d(cols[7]),
            (row.market_value / row.total_equity)
                .round_dp_with_strategy(12, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
        );
        assert_eq!(&cols[8..10], &["", ""]);
    }
    assert_eq!(lines.next(), None);
    assert_eq!(result.equity_curve[3].position_count, 0);
}
