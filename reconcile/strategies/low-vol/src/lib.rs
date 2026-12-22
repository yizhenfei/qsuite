use jq_strategy_common::{
    approximate_target, cash, commission, execution_price, history, metadata, open_bar,
    open_equity, value,
};
use qsuite_strategy_sdk::{
    OrderType, Strategy, StrategyContext, StrategyContextExt, StrategyMeta, StrategyResult, Symbol,
};

const POOL: [&str; 9] = [
    "159915.SZ",
    "512890.SH",
    "518880.SH",
    "513100.SH",
    "159985.SZ",
    "515220.SH",
    "512800.SH",
    "159995.SZ",
    "159870.SZ",
];

#[derive(Default)]
struct LowVolatility;

fn variance(ctx: &dyn StrategyContext, symbol: Symbol) -> Option<f64> {
    let returns: Vec<_> = history(ctx, symbol, 56)
        .windows(2)
        .filter_map(|pair| {
            let a = pair[0].close.raw();
            let b = pair[1].close.raw();
            (a > 0 && b > 0).then(|| (b as f64 / a as f64).ln())
        })
        .collect();
    if returns.len() < 2 {
        return None;
    }
    let n = returns.len() as f64;
    let mean = returns.iter().sum::<f64>() / n;
    Some(returns.iter().map(|ret| (ret - mean).powi(2)).sum::<f64>() / (n - 1.0))
}

impl Strategy for LowVolatility {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("下半年盈利的ETF策略-Clone", "17_5f4c998a")
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        if ctx.trade_day_index() != 0 && !ctx.is_week_start() {
            return Ok(());
        }
        let Some((target, _)) = POOL
            .into_iter()
            .filter_map(|code| {
                let symbol = Symbol::from_str(code);
                variance(ctx, symbol).map(|var| (symbol, var))
            })
            .min_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)))
        else {
            return Ok(());
        };
        let equity = open_equity(ctx);
        let mut available = cash(ctx);
        for pos in ctx.positions().to_vec() {
            if pos.symbol == target {
                continue;
            }
            ctx.order_target_qty(
                pos.symbol,
                qsuite_strategy_sdk::Qty::ZERO,
                OrderType::Market,
            )?;
            if let Some(bar) = open_bar(ctx, pos.symbol)
                && (!bar.has_price_limit || bar.open.raw() > bar.limit_down.raw())
                && pos.total_qty == pos.sellable_qty
            {
                let proceeds = value(
                    jq_strategy_common::whole(pos.sellable_qty),
                    execution_price(ctx, bar, false, 0),
                );
                available += proceeds - commission(proceeds, 2);
            }
        }

        if let Some(bar) = open_bar(ctx, target) {
            let current = ctx.position(target).map_or(0, |pos| {
                value(jq_strategy_common::whole(pos.sellable_qty), bar.open)
            });
            if current * 100 > equity * 105 || current * 100 < equity * 95 {
                let qty = approximate_target(ctx, bar, equity, available, 2, 0);
                ctx.order_target_qty(
                    target,
                    qsuite_strategy_sdk::Qty::shares(qty),
                    OrderType::Market,
                )?;
            }
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(LowVolatility);
