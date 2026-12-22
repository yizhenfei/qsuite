use std::{cmp::Reverse, collections::BTreeMap};

use jq_strategy_common::{
    cross_section::{IndexSnapshots, OpenOrders, StockFlags, lot_qty, sector, sh_sz},
    history, metadata, open_bar, open_equity, value,
};
use qsuite_strategy_sdk::{
    AdjustMode, BarView, Board, DateInt, OrderType, PositionView, Price, RiskStatus,
    SecurityFilter, Strategy, StrategyContext, StrategyMeta, StrategyResult, Symbol,
};

#[derive(Default)]
struct IndustryReversal {
    flags: StockFlags,
    csi300: IndexSnapshots,
    csi500: IndexSnapshots,
    targets: BTreeMap<Symbol, (i128, i128)>,
}

impl Strategy for IndustryReversal {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("申万行业内20日反转", "15_285daf31")
    }

    fn init_raw(
        &mut self,
        _: &mut qsuite_strategy_sdk::InitContext<'_>,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.flags = StockFlags::load(params)?;
        self.csi300 = IndexSnapshots::load(params, "000300.SH")?;
        self.csi500 = IndexSnapshots::load(params, "000905.SH")?;
        Ok(())
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let mut orders = OpenOrders::new(ctx, 300, 1000, 5);
        if ctx.is_week_start() {
            let Some(signal_date) = ctx.prev_trade_date(1) else {
                return Ok(());
            };
            let members = self
                .csi300
                .on(signal_date)
                .iter()
                .chain(self.csi500.on(signal_date))
                .copied();
            let Some(targets) = build_targets(ctx, signal_date, members, &self.flags) else {
                return Ok(());
            };
            self.targets = targets;
            rebalance(ctx, &self.targets, &mut orders)?;
        } else if !self.targets.is_empty() {
            exit_unselected(ctx, &self.targets, &mut orders)?;
        }
        Ok(())
    }
}

fn build_targets(
    ctx: &dyn StrategyContext,
    signal_date: DateInt,
    members: impl Iterator<Item = Symbol>,
    flags: &StockFlags,
) -> Option<BTreeMap<Symbol, (i128, i128)>> {
    let first = ctx.prev_trade_date(21)?;
    let mut liquid = Vec::new();
    for &symbol in ctx.all_securities(&SecurityFilter::stocks_only()) {
        if !sh_sz(symbol) || flags.is_st(symbol, signal_date) {
            continue;
        }
        let bars = history(ctx, symbol, 21);
        if bars.len() != 21
            || bars[0].trade_date != first
            || bars[20].trade_date != signal_date
            || bars
                .iter()
                .any(|bar| bar.close.raw() <= 0 || bar.amount.raw() <= 0)
        {
            continue;
        }
        let money = bars[1..]
            .iter()
            .map(|bar| i128::from(bar.amount.raw()))
            .sum::<i128>();
        let ret = bars[20].close.raw() as f64 / bars[0].close.raw() as f64 - 1.0;
        liquid.push((symbol, money, ret));
    }
    liquid.sort_unstable_by_key(|&(symbol, money, _)| (Reverse(money), symbol));
    liquid.truncate(800);
    if liquid.is_empty() {
        return None;
    }

    let mut budgets = BTreeMap::new();
    let mut total = 0;
    let mut seen = std::collections::BTreeSet::new();
    for symbol in members.filter(|symbol| seen.insert(*symbol)) {
        let Some(close) = ctx
            .history(symbol, 1, AdjustMode::Raw)
            .last()
            .map(|bar| bar.close.raw())
        else {
            continue;
        };
        let Some(shares) = ctx
            .share_capital(symbol)
            .map(|capital| jq_strategy_common::whole(capital.circulating_shares))
        else {
            continue;
        };
        if close <= 0 || shares <= 0 {
            continue;
        }
        let cap = i128::from(shares) * i128::from(close);
        total += cap;
        if let Some(sector) = sector(ctx, symbol) {
            *budgets.entry(sector).or_insert(0) += cap;
        }
    }
    if total == 0 || budgets.is_empty() {
        return None;
    }
    let mut by_sector = BTreeMap::<_, Vec<_>>::new();
    for (symbol, _, ret) in liquid {
        if let Some(sector) = sector(ctx, symbol) {
            by_sector.entry(sector).or_default().push((symbol, ret));
        }
    }
    let mut targets = BTreeMap::new();
    for (sector, mut stocks) in by_sector {
        let count = stocks.len() / 5;
        if count == 0 {
            continue;
        }
        if let Some(&budget) = budgets.get(&sector) {
            stocks.sort_unstable_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
            targets.extend(
                stocks
                    .into_iter()
                    .take(count)
                    .map(|(symbol, _)| (symbol, (budget, total * count as i128))),
            );
        }
    }
    Some(targets)
}

fn protection(bar: BarView, buy: bool) -> Option<Price> {
    let price = if buy { bar.limit_up } else { bar.limit_down };
    (bar.has_price_limit && price.raw() > 0).then_some(price)
}

fn quantity(ctx: &dyn StrategyContext, symbol: Symbol, qty: i64, sellable: Option<i64>) -> i64 {
    let max = ctx.security_info(symbol).map_or(1_000_000, |info| {
        if info.board == Board::Star {
            50_000
        } else {
            1_000_000
        }
    });
    let qty = qty.min(max);
    if let Some(sellable) = sellable
        && qty >= sellable
    {
        return sellable;
    }
    lot_qty(ctx, symbol, qty)
}

fn sell(
    ctx: &mut dyn StrategyContext,
    orders: &mut OpenOrders,
    bar: BarView,
    pos: PositionView,
    desired: i64,
) -> StrategyResult<()> {
    if let Some(price) = protection(bar, false) {
        let qty = quantity(
            ctx,
            bar.symbol,
            desired,
            Some(jq_strategy_common::whole(pos.sellable_qty)),
        );
        orders.sell(ctx, bar, pos, qty, OrderType::Limit { price })?;
    }
    Ok(())
}

fn exit_unselected(
    ctx: &mut dyn StrategyContext,
    targets: &BTreeMap<Symbol, (i128, i128)>,
    orders: &mut OpenOrders,
) -> StrategyResult<()> {
    for pos in ctx.positions().to_vec() {
        if !targets.contains_key(&pos.symbol)
            && let Some(bar) = open_bar(ctx, pos.symbol)
        {
            sell(
                ctx,
                orders,
                bar,
                pos,
                jq_strategy_common::whole(pos.sellable_qty),
            )?;
        }
    }
    Ok(())
}

fn rebalance(
    ctx: &mut dyn StrategyContext,
    targets: &BTreeMap<Symbol, (i128, i128)>,
    orders: &mut OpenOrders,
) -> StrategyResult<()> {
    let equity = open_equity(ctx);
    let reserve = equity / 200;
    exit_unselected(ctx, targets, orders)?;
    let mut buys = Vec::new();
    let mut required = 0;
    for (&symbol, &(budget, denominator)) in targets {
        let Some(bar) = open_bar(ctx, symbol) else {
            continue;
        };
        let close = bar.pre_close;
        if close.raw() <= 0 {
            continue;
        }
        let desired = ((equity - reserve) * budget / denominator / i128::from(close.raw())) as i64;
        let pos = ctx.position(symbol);
        let delta = desired - pos.map_or(0, |p| jq_strategy_common::whole(p.total_qty));
        if delta < 0
            && let Some(pos) = pos
        {
            sell(ctx, orders, bar, pos, -delta)?;
        } else if delta > 0
            && bar.risk_status != RiskStatus::Delisting
            && let Some(price) = protection(bar, true)
        {
            let qty = quantity(ctx, symbol, delta, None);
            if qty > 0 {
                buys.push((bar, qty, price));
                required += value(qty, close);
            }
        }
    }

    if required == 0 {
        return Ok(());
    }
    let buying_cash = (orders.available - reserve).max(0).min(required);
    let mut available = orders.available - reserve;
    for (bar, wanted, price) in buys {
        let cap = available.max(0) / i128::from(price.raw());
        let scaled = i128::from(wanted) * buying_cash / required;
        let qty = quantity(ctx, bar.symbol, scaled.min(cap) as i64, None);
        let before = orders.available;
        orders.buy(ctx, bar, qty, OrderType::Limit { price })?;
        available -= before - orders.available;
    }
    Ok(())
}

qsuite_strategy_sdk::export_strategy!(IndustryReversal);
