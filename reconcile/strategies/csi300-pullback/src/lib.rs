use std::collections::BTreeMap;

use jq_strategy_common::{
    allocation::deviation,
    cross_section::{IndexSnapshots, OpenOrders, calendar_days_between, can_sell, sector},
    history, lots, metadata, open_bar, open_equity, tradable,
};
use qsuite_strategy_sdk::{
    BarView, DateInt, HistoryBar, OrderType, PositionView, Price, RiskStatus, Side, Strategy,
    StrategyContext, StrategyMeta, StrategyResult, Symbol, TradeStatus,
};
use rust_decimal::{Decimal, prelude::ToPrimitive};

const SLOTS: usize = 10;

#[derive(Default)]
struct Pullback {
    snapshots: IndexSnapshots,
    universe: BTreeMap<Symbol, Option<[u8; 16]>>,
    holdings: BTreeMap<Symbol, Holding>,
    retry_after: BTreeMap<Symbol, usize>,
    pending_entries: BTreeMap<Symbol, (f64, i64)>,
    pending_exits: BTreeMap<Symbol, f64>,
    results: Vec<f64>,
    shadow: ShadowNav,
}

#[derive(Default)]
struct Holding {
    age: usize,
    entry_date: Option<DateInt>,
    entry: f64,
    entry_atr: f64,
    max_close: f64,
    last_close: i64,
}

#[derive(Clone, Copy)]
struct Signal {
    open: i64,
    close: i64,
    prior_close: i64,
    atr: f64,
    ma20: f64,
    ret20: f64,
    score: Option<f64>,
    paused: bool,
}

fn mean(values: impl Iterator<Item = f64>, count: usize) -> f64 {
    values.sum::<f64>() / count as f64
}

fn signal(bars: &[HistoryBar]) -> Option<Signal> {
    if bars.len() != 80 || bars[8..].iter().any(|bar| bar.close.raw() <= 0) {
        return None;
    }
    let last = bars.last()?;
    let close = last.close.raw() as f64;
    let avg_close =
        |slice: &[HistoryBar]| mean(slice.iter().map(|bar| bar.close.raw() as f64), slice.len());
    let ma20 = avg_close(&bars[60..]);
    let ma60 = avg_close(&bars[20..]);
    let atr = mean(
        bars[59..].windows(2).map(|pair| {
            let high = pair[1].high.raw();
            let low = pair[1].low.raw();
            let previous = pair[0].close.raw();
            (high - low)
                .max((high - previous).abs())
                .max((low - previous).abs()) as f64
        }),
        20,
    );
    let ret20 = close / bars[59].close.raw() as f64 - 1.0;
    let score = score(bars, close, ma20, ma60, avg_close(&bars[10..70]), atr);
    Some(Signal {
        open: last.open.raw(),
        close: last.close.raw(),
        prior_close: bars[78].close.raw(),
        atr,
        ma20,
        ret20,
        score,
        paused: last.trade_status != TradeStatus::Trading,
    })
}

fn score(
    bars: &[HistoryBar],
    close: f64,
    ma20: f64,
    ma60: f64,
    ma60_lag: f64,
    atr: f64,
) -> Option<f64> {
    if atr <= 0.0
        || ma60 <= 0.0
        || close <= ma60
        || ma60 <= ma60_lag
        || ma20 < 0.99 * ma60
        || close / ma60 > 1.30
    {
        return None;
    }
    let ma10 = mean(bars[70..].iter().map(|bar| bar.close.raw() as f64), 10);
    let pullback = (ma10 - close) / atr;
    if !(0.30..=2.00).contains(&pullback) {
        return None;
    }
    let vol20 = mean(
        bars[60..]
            .iter()
            .map(|bar| jq_strategy_common::whole(bar.volume).max(0) as f64),
        20,
    );
    if vol20 <= 0.0 {
        return None;
    }
    let vol_ratio = mean(
        bars[75..]
            .iter()
            .map(|bar| jq_strategy_common::whole(bar.volume).max(0) as f64),
        5,
    ) / vol20;
    let pair_return =
        |pair: &[HistoryBar]| pair[1].close.raw() as f64 / pair[0].close.raw() as f64 - 1.0;
    if vol_ratio >= 0.92
        || bars[76..].windows(2).any(|pair| {
            pair_return(pair) < -0.05
                && jq_strategy_common::whole(pair[1].volume) as f64 > 2.0 * vol20
        })
    {
        return None;
    }
    let daily: Vec<_> = bars[19..].windows(2).map(pair_return).collect();
    let avg = mean(daily.iter().copied(), daily.len());
    let std = mean(daily.iter().map(|ret| (ret - avg).powi(2)), daily.len()).sqrt();
    let sharpe = if std > 1e-6 { avg / std } else { -999.0 };
    let last = &bars[79];
    let spread = (last.high.raw() - last.low.raw()) as f64;
    let clv = if spread > 0.0 {
        (2.0 * close - last.high.raw() as f64 - last.low.raw() as f64) / spread
    } else {
        let diff = last.close.raw() - bars[78].close.raw();
        diff.signum() as f64
    };
    Some(8.0 * sharpe + 0.60 * pullback + 1.50 * (1.0 - vol_ratio) + 0.30 * clv)
}

impl Holding {
    fn signal_exit(&mut self, signal: Signal) -> bool {
        self.age += 1;
        if self.last_close > 0 && signal.prior_close > 0 {
            let factor = signal.prior_close as f64 / self.last_close as f64;
            self.entry *= factor;
            self.entry_atr *= factor;
            self.max_close *= factor;
        }
        self.last_close = signal.close;
        let close = signal.close as f64;
        if self.entry == 0.0 {
            self.entry = signal.open as f64;
            self.max_close = self.entry.max(close);
        } else {
            self.max_close = self.max_close.max(close);
        }
        (self.entry_atr > 0.0 && close <= self.entry - 2.5 * self.entry_atr)
            || (self.age >= 8
                && (close <= self.entry
                    || close < signal.ma20
                    || close <= self.max_close - 2.5 * signal.atr))
    }
}

struct ShadowNav {
    live_nav: f64,
    nav_history: Vec<f64>,
    daily_returns: Vec<f64>,
}

impl Default for ShadowNav {
    fn default() -> Self {
        Self {
            live_nav: 1.0,
            nav_history: vec![1.0],
            daily_returns: Vec::new(),
        }
    }
}

impl ShadowNav {
    fn record_return(&mut self, day_return: f64) {
        self.live_nav *= 1.0 + day_return;
        self.nav_history.push(self.live_nav);
        self.daily_returns.push(day_return);
        if self.nav_history.len() > 120 {
            self.nav_history.remove(0);
        }
        if self.daily_returns.len() > 60 {
            self.daily_returns.remove(0);
        }
    }

    fn record_exit(&mut self) {
        self.live_nav *= 1.0 - 0.0017 / SLOTS as f64;
    }

    fn scale(&self, results: &[f64]) -> f64 {
        if results
            .last_chunk::<8>()
            .is_some_and(|recent| recent.iter().all(|&ret| ret <= 0.0))
        {
            return 0.35;
        }
        let mut scale: f64 = 1.0;
        if let Some(recent) = self.nav_history.last_chunk::<60>() {
            let current = recent[59];
            if current < mean(recent[40..].iter().copied(), 20)
                && current < mean(recent.iter().copied(), 60)
            {
                scale = 0.40;
            }
        }
        if let Some(recent) = self.daily_returns.last_chunk::<20>() {
            let annual_vol = deviation(recent, 1) * 250.0_f64.sqrt();
            if annual_vol > 0.28 {
                scale = scale.min((0.28 / annual_vol).max(0.40));
            }
        }
        scale
    }
}

impl Pullback {
    fn update_shadow_nav(
        &mut self,
        ctx: &dyn StrategyContext,
        day: DateInt,
        positions: &[PositionView],
    ) {
        let slot_weight = 1.0 / SLOTS as f64;
        let day_return = positions
            .iter()
            .filter_map(|pos| {
                let bars = history(ctx, pos.symbol, 2);
                let last = bars.last().filter(|bar| bar.trade_date == day)?;
                let first_day = self
                    .holdings
                    .get(&pos.symbol)
                    .is_some_and(|holding| holding.entry_date == Some(day));
                let (base, cost) = if first_day {
                    (last.open.raw(), 0.0012)
                } else {
                    let [previous, _] = bars else { return None };
                    (previous.close.raw(), 0.0)
                };
                (base > 0 && last.close.raw() > 0)
                    .then(|| slot_weight * (last.close.raw() as f64 / base as f64 - 1.0 - cost))
            })
            .sum::<f64>();
        self.shadow.record_return(day_return);
    }
}

fn protection(bar: BarView, side: Side) -> OrderType {
    if !bar.symbol.as_str().starts_with("688") {
        return OrderType::Market;
    }
    let open = bar.open.raw();
    let raw = match side {
        Side::Buy => ((open * 102 + 5000) / 10_000 * 100).min(bar.limit_up.raw()),
        Side::Sell => ((open * 98 + 5000) / 10_000 * 100).max(bar.limit_down.raw()),
    };
    OrderType::Limit {
        price: Price::cny_raw(raw),
    }
}

impl Strategy for Pullback {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("沪深300横截面短周期反弹_消融对照", "07_a59facc2")
    }

    fn init_raw(
        &mut self,
        _: &mut qsuite_strategy_sdk::InitContext<'_>,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.snapshots = IndexSnapshots::load(params, "000300.SH")?;
        Ok(())
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let Some(day) = ctx.prev_trade_date(1) else {
            return Ok(());
        };
        let index = ctx.trade_day_index();
        if index.is_multiple_of(10) || self.universe.is_empty() {
            self.universe = self
                .snapshots
                .on(day)
                .iter()
                .map(|&symbol| (symbol, sector(ctx, symbol)))
                .collect();
        }
        let positions = ctx.positions().to_vec();
        self.holdings
            .retain(|symbol, _| positions.iter().any(|pos| pos.symbol == *symbol));
        self.pending_entries.clear();
        self.pending_exits.clear();
        let mut stats = BTreeMap::new();
        for symbol in self
            .universe
            .keys()
            .chain(positions.iter().map(|pos| &pos.symbol))
            .copied()
        {
            let held = ctx.position(symbol).is_some();
            if stats.contains_key(&symbol)
                || (!held
                    && (self
                        .retry_after
                        .get(&symbol)
                        .is_some_and(|&retry| index < retry)
                        || ctx
                            .security_info(symbol)
                            .and_then(|info| calendar_days_between(info.list_date, day))
                            .is_none_or(|age| age < 170)))
            {
                continue;
            }
            let bars = history(ctx, symbol, 80);
            if bars.last().is_some_and(|bar| bar.trade_date == day)
                && let Some(signal) = signal(bars)
            {
                stats.insert(symbol, signal);
            } else if !held {
                self.retry_after.insert(symbol, index + 30);
            }
        }

        if index > 0 {
            self.update_shadow_nav(ctx, day, &positions);
        }
        let mut orders = OpenOrders::new(ctx, 200, 500, 10);
        let mut estimated_results = self.results.clone();
        for pos in &positions {
            let Some(stat) = stats.get(&pos.symbol).copied() else {
                continue;
            };
            let holding = self.holdings.entry(pos.symbol).or_default();
            if !holding.signal_exit(stat) {
                continue;
            }
            if let Some(bar) = open_bar(ctx, pos.symbol).filter(|&bar| can_sell(bar))
                && pos.sellable_qty == pos.total_qty
            {
                orders.sell(
                    ctx,
                    bar,
                    *pos,
                    jq_strategy_common::whole(pos.sellable_qty),
                    protection(bar, Side::Sell),
                )?;
                let gross_return = if pos.avg_cost.raw() > 0 {
                    bar.open.raw() as f64 / pos.avg_cost.raw() as f64 - 1.0
                } else {
                    0.0
                };
                let pnl = gross_return - 0.0029;
                self.pending_exits.insert(pos.symbol, pnl);
                estimated_results.push(pnl);
            }
        }
        let slots = SLOTS
            .saturating_sub(positions.len() - self.pending_exits.len())
            .min(3);
        if slots == 0 {
            return Ok(());
        }
        let scale = Decimal::try_from(self.shadow.scale(&estimated_results))
            .map_err(|err| err.to_string())?;
        let slot_weight = scale * Decimal::new(985, 3) / Decimal::from(SLOTS);
        let slot_value = (Decimal::from(open_equity(ctx)) * slot_weight)
            .to_i128()
            .ok_or("slot value out of range")?;
        let mut candidates = entries(ctx, &self.universe, &stats);
        candidates.retain(|(_, bar, _)| {
            let minimum = if bar.symbol.as_str().starts_with("688") {
                200
            } else {
                100
            };
            lots(slot_value, bar.open) >= minimum
        });
        candidates.truncate(slots);
        candidates.sort_by_key(|(_, bar, _)| !bar.symbol.as_str().starts_with("688"));

        for (_, bar, stat) in candidates {
            let kind = protection(bar, Side::Buy);
            let budget_price = match kind {
                OrderType::Market | OrderType::StopMarket { .. } => bar.open,
                OrderType::Limit { price } => {
                    if price.raw() >= bar.open.raw() {
                        price
                    } else {
                        bar.open
                    }
                }
            };
            let qty =
                lots(slot_value, bar.open).min(lots(orders.available * 985 / 1000, budget_price));
            if orders.buy(ctx, bar, qty, kind)? > 0 {
                self.pending_entries
                    .insert(bar.symbol, (stat.atr, stat.close));
            }
        }
        Ok(())
    }

    fn on_after_trading(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::AfterTradingContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        for fill in ctx.today_fills() {
            match fill.side {
                Side::Buy => {
                    if let Some(&(entry_atr, last_close)) = self.pending_entries.get(&fill.symbol) {
                        self.holdings.insert(
                            fill.symbol,
                            Holding {
                                entry_atr,
                                last_close,
                                entry_date: Some(fill.trade_date),
                                ..Holding::default()
                            },
                        );
                    }
                }
                Side::Sell => {
                    if ctx
                        .position(fill.symbol)
                        .is_none_or(|pos| pos.total_qty == qsuite_strategy_sdk::Qty::ZERO)
                        && let Some(ret) = self.pending_exits.remove(&fill.symbol)
                    {
                        self.results.push(ret);
                        self.holdings.remove(&fill.symbol);
                        self.shadow.record_exit();
                    }
                }
            }
        }
        if self.results.len() > 100 {
            self.results.drain(..self.results.len() - 100);
        }
        Ok(())
    }
}

fn entries(
    ctx: &dyn StrategyContext,
    universe: &BTreeMap<Symbol, Option<[u8; 16]>>,
    stats: &BTreeMap<Symbol, Signal>,
) -> Vec<(f64, BarView, Signal)> {
    let mut groups = BTreeMap::<_, (f64, u32)>::new();
    for (&symbol, &group) in universe {
        if let Some(group) = group
            && let Some(stat) = stats.get(&symbol).filter(|stat| !stat.paused)
        {
            let (sum, count) = groups.entry(group).or_default();
            *sum += stat.ret20;
            *count += 1;
        }
    }
    let industry_returns: BTreeMap<_, _> = groups
        .into_iter()
        .filter(|(_, (_, count))| *count >= 3)
        .map(|(group, (sum, count))| (group, sum / f64::from(count)))
        .collect();
    let mut returns: Vec<_> = industry_returns.values().copied().collect();
    if returns.is_empty() {
        return Vec::new();
    }
    returns.sort_unstable_by(f64::total_cmp);
    let rank = (returns.len() - 1) * 3;
    let lo = rank / 5;
    let hi = (lo + 1).min(returns.len() - 1);
    let cutoff = returns[lo] + (returns[hi] - returns[lo]) * (rank % 5) as f64 / 5.0;

    let mut ranked = Vec::new();
    for (&symbol, group) in universe {
        let Some(&industry_ret) = group.as_ref().and_then(|group| industry_returns.get(group))
        else {
            continue;
        };
        if industry_ret <= 0.0 || industry_ret < cutoff || ctx.position(symbol).is_some() {
            continue;
        }
        if let Some(&stat) = stats.get(&symbol).filter(|stat| !stat.paused)
            && let Some(score) = stat.score
            && let Some(bar) =
                tradable(ctx, symbol).filter(|bar| bar.risk_status == RiskStatus::Normal)
        {
            ranked.push((score + 3.0 * industry_ret, bar, stat));
        }
    }
    ranked.sort_unstable_by(|a, b| {
        b.0.total_cmp(&a.0)
            .then_with(|| a.1.symbol.cmp(&b.1.symbol))
    });
    ranked
}

qsuite_strategy_sdk::export_strategy!(Pullback);

#[cfg(test)]
mod tests {
    use super::ShadowNav;

    #[test]
    fn group_four_requires_both_nav_averages_or_eight_nonpositive_results() {
        let mut shadow = ShadowNav::default();
        for _ in 0..58 {
            shadow.record_return(0.0);
        }
        assert_eq!(shadow.scale(&[0.03; 15]), 1.0);
        assert_eq!(shadow.scale(&[0.0; 7]), 1.0);
        assert_eq!(shadow.scale(&[0.0; 8]), 0.35);

        shadow.record_return(-0.01);
        assert_eq!(shadow.scale(&[]), 0.40);

        shadow.nav_history[40..59].fill(1.20);
        shadow.nav_history[59] = 1.15;
        assert_eq!(shadow.scale(&[]), 1.0);
    }

    #[test]
    fn group_four_caps_scale_using_annualized_sample_volatility() {
        let mut shadow = ShadowNav::default();
        for _ in 0..10 {
            shadow.record_return(0.02);
            shadow.record_return(-0.02);
        }
        let expected = 0.28 / (0.02 * (250.0_f64 * 20.0 / 19.0).sqrt());
        assert!((shadow.scale(&[]) - expected).abs() < 1e-12);

        for _ in 0..10 {
            shadow.record_return(0.06);
            shadow.record_return(-0.06);
        }
        assert_eq!(shadow.scale(&[]), 0.40);
    }

    #[test]
    fn exit_cost_reduces_next_nav_without_rewriting_history() {
        let mut shadow = ShadowNav::default();
        shadow.record_return(0.02);
        shadow.record_exit();
        shadow.record_exit();
        assert_eq!(shadow.nav_history, [1.0, 1.02]);

        shadow.record_return(0.01);
        let next = 1.02 * 0.99983_f64.powi(2) * 1.01;
        assert!((shadow.nav_history[2] - next).abs() < 1e-12);
        assert_eq!(shadow.daily_returns, [0.02, 0.01]);
    }
}
