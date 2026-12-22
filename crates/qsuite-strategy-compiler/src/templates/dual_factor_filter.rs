use qsuite_strategy_sdk::*;
use std::collections::BTreeSet;

#[derive(StrategyParams)]
struct Params {
    #[param(default = 15, range = 1..=500, desc = "目标持仓标的数")]
    top_k: usize,
    #[param(default = 50, range = 1..=100, desc = "filter 槽位保留前百分比（1..=100）")]
    keep_top_pct: usize,
    #[param(default = 10, range = 1..=252, desc = "调仓间隔交易日数")]
    rebalance_days: usize,
    #[param(default = 9500, range = 0..=10000, desc = "总目标仓位上限（万分比）")]
    max_total_weight_bps: i32,
}

#[derive(Default)]
struct CustomStrategy {
    params: Params,
}

fn eligible(ctx: &BeforeTradingContext<'_>, symbol: Symbol) -> bool {
    let Some(info) = ctx.security_info(symbol) else {
        return false;
    };
    let Some(bar) = ctx.bar(symbol) else {
        return false;
    };
    (info.delist_date.is_none() || info.delist_date > ctx.current_date())
        && bar.trade_status() != TradeStatus::Suspended
        && bar.risk_status() == RiskStatus::Normal
}

fn ranked(rows: &[FactorView]) -> Vec<Symbol> {
    let mut scores: Vec<_> = rows.iter().filter(|f| f.value.is_finite()).collect();
    scores.sort_by(|a, b| b.value.total_cmp(&a.value).then(a.symbol.cmp(&b.symbol)));
    scores.into_iter().map(|f| f.symbol).collect()
}

impl Strategy for CustomStrategy {
    type Params = Params;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "双槽位过滤选股调仓".into(),
            version: "1.0.0".into(),
            description: "盘前按前一交易日的 filter 排名筛选，再按 alpha 排名等权调仓。".into(),
        }
    }

    fn init(&mut self, _ctx: &mut InitContext<'_>, params: Self::Params) -> StrategyResult<()> {
        self.params = params;
        Ok(())
    }

    fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
        // 沿用第 0、N、2N 日收盘信号，次日权益入账后再确定委托股数。
        let Some(signal_day) = ctx.trade_day_index().checked_sub(1) else {
            return Ok(());
        };
        if !signal_day.is_multiple_of(self.params.rebalance_days) {
            return Ok(());
        }
        let held: BTreeSet<_> = ctx
            .positions()
            .iter()
            .filter(|p| p.total_qty > Qty::ZERO)
            .map(|p| p.symbol)
            .collect();
        let filters = ranked(ctx.factors("filter"));
        let len = filters.len();
        let allowed: BTreeSet<_> = filters
            .into_iter()
            .enumerate()
            .take_while(|(rank, _)| rank * 100 < len * self.params.keep_top_pct)
            .map(|(_, s)| s)
            .collect();
        let selected: BTreeSet<_> = ranked(ctx.factors("alpha"))
            .into_iter()
            .filter(|s| allowed.contains(s) && eligible(ctx, *s))
            .take(self.params.top_k)
            .collect();
        for &sym in held.difference(&selected) {
            ctx.order_target_qty(sym, Qty::ZERO, OrderType::Market)?;
        }
        if !selected.is_empty() {
            let per_weight_bps = self.params.max_total_weight_bps / selected.len() as i32;
            for sym in selected {
                ctx.order_target_weight_bps(sym, per_weight_bps, OrderType::Market)?;
            }
        }
        Ok(())
    }
}
#[cfg(not(test))]
qsuite_strategy_sdk::export_strategy!(CustomStrategy);
