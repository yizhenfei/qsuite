use std::collections::BTreeMap;

use qsuite_strategy_sdk::{
    AdjustMode, OrderType, Qty, Strategy, StrategyContext, StrategyContextExt, StrategyMeta,
    StrategyResult, Symbol,
};

#[derive(Default)]
pub struct EtfMomentum {
    pool: Vec<Symbol>,
    lookback: usize,
}

impl Strategy for EtfMomentum {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "etf_momentum".into(),
            version: "0.1.0".into(),
            description: "月度动量最强 ETF 轮动策略".into(),
        }
    }

    fn init(
        &mut self,
        ctx: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        let pool = params
            .get("pool")
            .map_or("510300.SH,510500.SH,518880.SH", String::as_str);
        let pool = pool
            .split(',')
            .map(|entry| {
                let entry = entry.trim();
                Symbol::parse(entry).ok_or_else(|| format!("invalid pool symbol: {entry:?}"))
            })
            .collect::<Result<_, _>>()?;
        let lookback = params
            .get("lookback")
            .map_or("20", String::as_str)
            .parse::<usize>()
            .ok()
            .filter(|&days| days > 0 && days < usize::MAX)
            .ok_or("lookback must be a positive number of trading days")?;
        self.pool = pool;
        self.lookback = lookback;
        ctx.info(&format!("ETF momentum lookback: {lookback} trading days"));
        Ok(())
    }

    // 月初盘前的历史窗口截至上一个交易日收盘。
    fn on_before_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        if !ctx.is_month_start() {
            return Ok(());
        }

        let count = self.lookback + 1;
        let mut best: Option<(Symbol, i128, i128)> = None;
        for &symbol in &self.pool {
            let history = ctx.history(symbol, count, AdjustMode::Forward);
            if history.len() != count {
                continue;
            }
            let first = i128::from(history[0].close.raw());
            let last = i128::from(history[count - 1].close.raw());
            if first > 0
                && last > 0
                && best
                    .is_none_or(|(_, best_last, best_first)| last * best_first > best_last * first)
            {
                best = Some((symbol, last, first));
            }
        }

        let target = best.map(|(symbol, _, _)| symbol);
        let exits: Vec<_> = ctx
            .positions()
            .iter()
            .map(|position| position.symbol)
            .filter(|&symbol| Some(symbol) != target)
            .collect();
        for symbol in exits {
            ctx.order_target_qty(symbol, Qty::ZERO, OrderType::Market)?;
        }
        if let Some(symbol) = target {
            ctx.info(&format!("Monthly ETF allocation: {symbol}"));
            ctx.order_target_weight_bps(symbol, 9_500, OrderType::Market)?;
        } else {
            ctx.info("Monthly ETF allocation: cash");
        }
        Ok(())
    }
}

#[cfg(not(test))]
qsuite_strategy_sdk::export_strategy!(EtfMomentum);
