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
        && !(bar.has_price_limit && bar.low == bar.limit_up && bar.high == bar.limit_up)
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
 description: "先按 filter 辅助槽位剔除截面后半区标的，再在通过筛选的池中按 alpha 主槽位排序等权配置。".into(),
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

    fn on_bar_close(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        if !ctx.trade_day_index().is_multiple_of(self.rebalance_days) {
            return Ok(());
        }
        let held: BTreeSet<_> = ctx
            .positions()
            .iter()
            .filter(|p| p.total_qty > 0)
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
            ctx.order_target_qty(sym, 0, OrderType::Market)?;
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
qsuite_strategy_sdk::export_strategy!(CustomStrategy);
