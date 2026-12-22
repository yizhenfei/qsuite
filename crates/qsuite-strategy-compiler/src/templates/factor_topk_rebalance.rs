use qsuite_strategy_sdk::*;
use std::collections::BTreeSet;

#[derive(StrategyParams)]
struct Params {
    #[param(default = 20, range = 1..=500, desc = "目标持仓标的数")]
    top_k: usize,
    #[param(default = 30, range = 1..=1000, desc = "存量持仓保留排名缓冲上限（不低于 top_k）")]
    hold_buffer_k: usize,
    #[param(default = 5, range = 1..=252, desc = "调仓间隔交易日数")]
    rebalance_days: usize,
    #[param(default = 9500, range = 0..=10000, desc = "总目标仓位上限（万分比，9500 表示 95%）")]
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
            name: "因子选股定期调仓".into(),
            version: "1.0.0".into(),
            description:
                "盘前按前一交易日的 signal 排名等权调仓，过滤停牌和风险标的，保留换手缓冲带。"
                    .into(),
        }
    }

    fn init(&mut self, _ctx: &mut InitContext<'_>, params: Self::Params) -> StrategyResult<()> {
        if params.hold_buffer_k < params.top_k {
            return Err("hold_buffer_k 不能小于 top_k".into());
        }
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
        let candidates: Vec<_> = ranked(ctx.factors("signal"))
            .into_iter()
            .filter(|s| eligible(ctx, *s))
            .collect();
        let mut selected: BTreeSet<_> = candidates
            .iter()
            .take(self.params.hold_buffer_k)
            .copied()
            .filter(|s| held.contains(s))
            .take(self.params.top_k)
            .collect();
        for symbol in candidates {
            if selected.len() == self.params.top_k {
                break;
            }
            selected.insert(symbol);
        }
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
