use qsuite_strategy_sdk::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
struct CustomStrategy {
    top_k: usize,
    keep_top_pct: usize,
    rebalance_days: usize,
    max_total_weight_bps: i32,
}

fn eligible(ctx: &dyn StrategyContext, symbol: Symbol) -> bool {
    let Some(info) = ctx.security_info(symbol) else {
        return false;
    };
    let Some(bar) = ctx.bar(symbol) else {
        return false;
    };
    (info.delist_date.is_none() || info.delist_date > ctx.current_date())
        && bar.trade_status != TradeStatus::Suspended
        && bar.risk_status == RiskStatus::Normal
}

fn ranked(rows: &[FactorView]) -> Vec<Symbol> {
    let mut scores: Vec<_> = rows.iter().filter(|f| f.value.is_finite()).collect();
    scores.sort_by(|a, b| b.value.total_cmp(&a.value).then(a.symbol.cmp(&b.symbol)));
    scores.into_iter().map(|f| f.symbol).collect()
}

impl Strategy for CustomStrategy {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
 name: "双槽位过滤选股调仓".into(),
 version: "1.0.0".into(),
 description: "盘前按前一交易日的 filter 排名筛选，再按 alpha 排名等权调仓。".into(),
}
    }

    fn init(
        &mut self,
        _ctx: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.top_k = params
            .get("top_k")
            .map(String::as_str)
            .unwrap_or("15")
            .parse()
            .map_err(|_| "无效参数 top_k")?;
        self.keep_top_pct = params
            .get("keep_top_pct")
            .map(String::as_str)
            .unwrap_or("50")
            .parse()
            .map_err(|_| "无效参数 keep_top_pct")?;
        self.rebalance_days = params
            .get("rebalance_days")
            .map(String::as_str)
            .unwrap_or("10")
            .parse()
            .map_err(|_| "无效参数 rebalance_days")?;
        self.max_total_weight_bps = params
            .get("max_total_weight_bps")
            .map(String::as_str)
            .unwrap_or("9500")
            .parse()
            .map_err(|_| "无效参数 max_total_weight_bps")?;
        if self.rebalance_days == 0
            || self.top_k == 0
            || !(0..=10000).contains(&self.max_total_weight_bps)
            || !(1..=100).contains(&self.keep_top_pct)
        {
            return Err("调仓参数超出范围".into());
        }
        Ok(())
    }

    fn on_before_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        // 沿用第 0、N、2N 日收盘信号，次日权益入账后再确定委托股数。
        let Some(signal_day) = ctx.trade_day_index().checked_sub(1) else {
            return Ok(());
        };
        if !signal_day.is_multiple_of(self.rebalance_days) {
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
            .take_while(|(rank, _)| rank * 100 < len * self.keep_top_pct)
            .map(|(_, s)| s)
            .collect();
        let selected: BTreeSet<_> = ranked(ctx.factors("alpha"))
            .into_iter()
            .filter(|s| allowed.contains(s) && eligible(ctx, *s))
            .take(self.top_k)
            .collect();
        for &sym in held.difference(&selected) {
            ctx.order_target_qty(sym, Qty::ZERO, OrderType::Market)?;
        }
        if !selected.is_empty() {
            let per_weight_bps = self.max_total_weight_bps / selected.len() as i32;
            for sym in selected {
                ctx.order_target_weight_bps(sym, per_weight_bps, OrderType::Market)?;
            }
        }
        Ok(())
    }
}
#[cfg(not(test))]
qsuite_strategy_sdk::export_strategy!(CustomStrategy);
