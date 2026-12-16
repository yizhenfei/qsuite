use qsuite_strategy_sdk::{
    OrderRequest, OrderType, Side, Strategy, StrategyContext, StrategyMeta, StrategyResult, Symbol,
    export_strategy,
};

#[derive(Default)]
struct FactorTrader;

impl Strategy for FactorTrader {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "factor-trader".into(),
            version: "1".into(),
            description: String::new(),
        }
    }

    fn on_before_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let stock = Symbol::from_str("600000.SH");
        let momentum = ctx.factor("mom_20d", stock).ok_or("missing momentum")?;
        let previous_close = ctx
            .bar(stock)
            .ok_or("missing stock bar")?
            .pre_close
            .to_f64();
        let expected = previous_close / (previous_close - 20.0) - 1.0;
        if (momentum - expected).abs() >= 1e-12 {
            return Err(format!(
                "expected previous-session momentum {expected}, got {momentum}"
            ));
        }
        let symbol = ctx
            .factors(if ctx.factors("signal").is_empty() {
                "lgbm_v1"
            } else {
                "signal"
            })
            .iter()
            .max_by(|a, b| a.value.total_cmp(&b.value))
            .ok_or("missing LightGBM predictions")?
            .symbol;
        ctx.submit_order(&OrderRequest::new(
            symbol,
            Side::Buy,
            100,
            OrderType::Market,
        ))?;
        Ok(())
    }
}

export_strategy!(FactorTrader);
