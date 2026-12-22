use std::collections::{BTreeMap, BTreeSet, HashMap};

use qsuite_strategy_sdk::{
    AdjustMode, BarView, DateInt, HistoryBar, OrderId, OrderRequest, OrderType, Price, Qty,
    RiskStatus, Side, Strategy, StrategyContext, StrategyMeta, StrategyResult, Symbol, TradeStatus,
};
use rust_decimal::prelude::ToPrimitive;

use crate::daily::{D, adjustment, atr, d, date, mean_close};
use crate::{cash, commission, execution_price, held, metadata, open_bar, open_equity, value};

pub type Vic123 = Vic<false>;
pub type Vic2b = Vic<true>;

#[derive(Default)]
struct Holding {
    entry: Option<D>,
    peak: D,
    atr: D,
    stop: D,
    days: usize,
    armed: bool,
}

#[derive(Default)]
pub struct Vic<const TWO_B: bool> {
    universe: BTreeSet<Symbol>,
    latest_universe: BTreeSet<Symbol>,
    latest_sectors: HashMap<Symbol, String>,
    sectors: HashMap<Symbol, String>,
    positions: HashMap<Symbol, Holding>,
    pending: HashMap<OrderId, Holding>,
    retries: HashMap<Symbol, usize>,
}

struct Sample {
    rows: Vec<HistoryBar>,
    ret20: f64,
    ret60: f64,
}

impl Sample {
    fn new(ctx: &dyn StrategyContext, symbol: Symbol, dates: &[DateInt]) -> Option<Self> {
        let adjusted = ctx.history(symbol, dates.len(), AdjustMode::Forward);
        if adjusted.len() < 130 {
            return None;
        }
        let mut i = adjusted.partition_point(|row| row.trade_date < dates[0]);
        let mut rows: Vec<HistoryBar> = Vec::with_capacity(dates.len());
        for &trade_date in dates {
            if let Some(row) = adjusted.get(i).filter(|row| row.trade_date == trade_date) {
                rows.push(*row);
                i += 1;
            } else if let Some(&prev) = rows.last() {
                rows.push(HistoryBar {
                    trade_date,
                    unit_nav: Price::NONE,
                    open: prev.close,
                    high: prev.close,
                    low: prev.close,
                    volume: Qty::ZERO,
                    trade_status: TradeStatus::Suspended,
                    ..prev
                });
            }
        }
        if rows.len() < 130
            || rows[rows.len() - 130..]
                .iter()
                .any(|bar| bar.close.raw() <= 0)
        {
            return None;
        }
        let close = rows.last()?.close.raw() as f64;
        Some(Self {
            ret20: close / rows[rows.len() - 21].close.raw() as f64 - 1.0,
            ret60: close / rows[rows.len() - 61].close.raw() as f64 - 1.0,
            rows,
        })
    }

    fn sharpe(&self) -> f64 {
        let history = &self.rows[self.rows.len() - 61..];
        let returns: Vec<_> = history
            .windows(2)
            .map(|pair| pair[1].close.raw() as f64 / pair[0].close.raw() as f64 - 1.0)
            .collect();
        let avg = returns.iter().sum::<f64>() / 60.0;
        let sigma = (returns.iter().map(|r| (r - avg).powi(2)).sum::<f64>() / 60.0).sqrt();
        avg / sigma.max(0.000001) * 250.0_f64.sqrt()
    }

    fn setup<const TWO_B: bool>(&self) -> Option<(D, D, D, D)> {
        let rows = &self.rows;
        let n = rows.len();
        let last = rows[n - 1];
        let prev = rows[n - 2];
        let price = d(last.close.raw());
        let atr = atr(rows, 20);
        let range = last.high.raw() - last.low.raw();
        let clv = if range > 0 {
            d(2 * last.close.raw() - last.high.raw() - last.low.raw()) / d(range)
        } else {
            d((last.close.raw() - prev.close.raw()).signum())
        };
        if atr <= D::ZERO
            || last.close.raw() <= last.open.raw()
            || clv < D::new(if TWO_B { 10 } else { 25 }, 2)
        {
            return None;
        }
        let ma120 = mean_close(&rows[n - 120..]);
        let ma60 = mean_close(&rows[n - 60..]);
        if price <= ma120 || ma60 < D::new(98, 2) * ma120 || price > D::new(145, 2) * ma120 {
            return None;
        }
        let (stop, upper) = if TWO_B {
            pattern_2b(rows, atr)?
        } else {
            let volumes: i128 = rows[n - 20..]
                .iter()
                .map(|row| i128::from(crate::whole(row.volume)))
                .sum();
            if last.close.raw() <= prev.close.raw()
                || ma120 < D::new(998, 3) * mean_close(&rows[n - 130..n - 10])
                || ma60 < D::new(995, 3) * mean_close(&rows[n - 70..n - 10])
                || i128::from(crate::whole(last.volume)) * 2000 < 115 * volumes
            {
                return None;
            }
            [30, 45]
                .into_iter()
                .find_map(|len| pattern_123(&rows[n - len..], atr))?
        };
        Some((stop, atr, clv, (upper - price) / atr))
    }
}

fn pattern_123(rows: &[HistoryBar], atr: D) -> Option<(D, D)> {
    let n = rows.len();
    let high = |i: usize| d(rows[i].high.raw());
    let low = |i: usize| d(rows[i].low.raw());
    let peak = (0..n - 7).max_by_key(|&i| (rows[i].high.raw(), std::cmp::Reverse(i)))?;
    let trough = (peak + 3..n - 4).min_by_key(|&i| rows[i].low.raw())?;
    let top = high(peak);
    let bottom = low(trough);
    if top - bottom < D::new(18, 1) * atr {
        return None;
    }
    let slope = (peak + 1..trough)
        .map(|i| (high(i) - top) / D::from(i - peak))
        .max()?;
    let close = d(rows[n - 1].close.raw());
    if slope >= D::ZERO || close <= top + slope * D::from(n - 1 - peak) {
        return None;
    }
    let neck = (trough + 1..n - 2).max_by_key(|&i| (rows[i].high.raw(), std::cmp::Reverse(i)))?;
    let neckline = high(neck);
    if neckline >= top
        || rows[trough + 1..n - 1]
            .iter()
            .any(|row| d(row.close.raw()) > neckline)
        || close <= neckline
        || close > neckline + D::new(12, 1) * atr
    {
        return None;
    }
    let prior_retest = (neck + 1..n - 1).map(low).min()?;
    let retest = prior_retest.min(low(n - 1));
    (neckline - bottom >= D::new(8, 1) * atr
        && retest > bottom
        && neckline - prior_retest >= D::new(4, 1) * atr)
        .then_some((retest, top))
}

fn pattern_2b(rows: &[HistoryBar], atr: D) -> Option<(D, D)> {
    let n = rows.len();
    let sweep = rows[n - 3..].iter().map(|bar| bar.low.raw()).min()?;
    let [third, second, last] = rows[n - 3..] else {
        unreachable!()
    };
    for k in (n - 48..n - 4).rev() {
        let l1 = rows[k].low.raw();
        if sweep >= l1 || d(l1 - sweep) > D::new(15, 1) * atr || last.close.raw() <= l1 {
            continue;
        }
        let reclaim = (last.low.raw() < l1 && !(second.low.raw() < l1 && second.close.raw() > l1))
            || (second.low.raw() < l1 && second.close.raw() <= l1)
            || (third.low.raw() < l1 && third.close.raw() <= l1 && second.close.raw() <= l1);
        if !reclaim
            || rows[k - 3..=k + 3].iter().any(|bar| bar.low.raw() < l1)
            || rows[k + 1..n - 3].iter().any(|bar| bar.low.raw() < l1)
        {
            continue;
        }
        let top = rows[k + 1..].iter().map(|bar| bar.high.raw()).max()?;
        if top > last.close.raw() && d(top - l1) >= D::new(12, 1) * atr {
            return Some((d(sweep), d(top)));
        }
    }
    None
}

impl Holding {
    fn exit<const TWO_B: bool>(
        &mut self,
        ctx: &dyn StrategyContext,
        symbol: Symbol,
        sample: &Sample,
    ) -> bool {
        let rows = &sample.rows;
        let last = rows.last().unwrap();
        let close = d(last.close.raw());
        let atr = atr(rows, 20);
        let fast = mean_close(&rows[rows.len() - 20..]);
        let ratio = adjustment(ctx, symbol, last);
        self.atr *= ratio;
        self.stop *= ratio;
        self.peak *= ratio;
        self.days += 1;
        let entry = *self.entry.get_or_insert_with(|| d(last.open.raw()) / ratio) * ratio;
        self.entry = Some(entry);
        self.peak = self.peak.max(close);
        if TWO_B && self.days == 1 {
            self.peak = self.peak.max(entry);
        }
        self.armed |= close >= fast + D::new(8, 1) * atr;

        let buffer = if TWO_B {
            D::ZERO
        } else {
            D::new(4, 1) * self.atr
        };
        let hard = (self.stop - buffer).max(entry - D::new(22, 1) * self.atr);
        let excursion = self.peak - entry;
        let aged =
            (self.days >= 25 && excursion >= d(4) * self.atr) || excursion >= d(6) * self.atr;
        close < hard
            || (TWO_B && excursion >= d(2) * self.atr && close <= entry * D::new(1006, 3))
            || (aged && close <= self.peak - D::new(15, 1) * atr)
            || (self.days >= 10
                && (close <= entry
                    || close <= self.peak - D::new(25, 1) * atr
                    || (self.armed && close < fast)))
    }
}

fn order(
    ctx: &mut dyn StrategyContext,
    bar: BarView,
    side: Side,
    qty: i64,
) -> StrategyResult<OrderId> {
    let style = if bar.symbol.as_str().starts_with("688") {
        let bps = 200;
        OrderType::Limit {
            price: execution_price(ctx, bar, side == Side::Buy, bps),
        }
    } else {
        OrderType::Market
    };
    ctx.submit_order(&OrderRequest::new(
        bar.symbol,
        side,
        Qty::shares(qty),
        style,
    ))
}

fn sectors(ctx: &dyn StrategyContext, members: &BTreeSet<Symbol>) -> HashMap<Symbol, String> {
    members
        .iter()
        .copied()
        .chain(ctx.positions().iter().map(|p| p.symbol))
        .map(|symbol| {
            let sector = ctx
                .industry(symbol)
                .map_or_else(String::new, |view| view.sector_str().to_owned());
            (symbol, sector)
        })
        .collect()
}

impl<const TWO_B: bool> Strategy for Vic<TWO_B> {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        if TWO_B {
            metadata("TraderVic_2B法则破底翻_实证", "05_df0dd798")
        } else {
            metadata("TraderVic_123法则趋势反转_实证", "03_64cba432")
        }
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let day = ctx.trade_day_index();
        let previous = ctx
            .prev_trade_date(1)
            .and_then(date)
            .ok_or("missing previous trade date")?;
        if day == 0 {
            self.latest_universe = ctx
                .index_constituents(Symbol::from_str("000300.SH"))
                .iter()
                .copied()
                .collect();
            self.latest_sectors = sectors(ctx, &self.latest_universe);
        }
        if !TWO_B || day.is_multiple_of(10) || self.universe.is_empty() {
            self.universe = self
                .latest_universe
                .iter()
                .copied()
                .filter(|&symbol| {
                    ctx.security_info(symbol)
                        .and_then(|info| date(info.list_date))
                        .is_some_and(|listed| (previous - listed).num_days() >= 220)
                })
                .collect();
        }
        if day.is_multiple_of(10) || (TWO_B && self.sectors.is_empty()) {
            self.sectors.clone_from(&self.latest_sectors);
        } else if !TWO_B {
            for &symbol in &self.universe {
                if let Some(sector) = self.latest_sectors.get(&symbol) {
                    self.sectors.entry(symbol).or_insert_with(|| sector.clone());
                }
            }
        }

        let need = if TWO_B { 260 } else { 160 };
        let dates: Vec<_> = (1..=need)
            .rev()
            .filter_map(|i| ctx.prev_trade_date(i))
            .collect();
        let positions = ctx.positions().to_vec();
        let candidates = self
            .universe
            .iter()
            .copied()
            .chain(positions.iter().map(|pos| pos.symbol))
            .collect::<BTreeSet<_>>();
        let mut samples = BTreeMap::new();
        for symbol in candidates {
            if self.retries.get(&symbol).is_some_and(|&retry| day < retry) {
                continue;
            }
            if let Some(sample) = Sample::new(ctx, symbol, &dates) {
                self.retries.remove(&symbol);
                samples.insert(symbol, sample);
            } else {
                self.retries.insert(symbol, day + 30);
            }
        }
        let mut available = cash(ctx);
        let mut occupied = positions.len();
        let slots: usize = if TWO_B { 10 } else { 8 };
        let mut industry_holdings: HashMap<&str, usize> = HashMap::new();
        for pos in positions {
            let mut remains = true;
            if let Some(state) = self.positions.get_mut(&pos.symbol)
                && let Some(sample) = samples.get(&pos.symbol)
                && state.exit::<TWO_B>(ctx, pos.symbol, sample)
                && let Some(bar) = open_bar(ctx, pos.symbol)
                && (!bar.has_price_limit || bar.open.raw() > bar.limit_down.raw())
                && crate::whole(pos.sellable_qty) > 0
            {
                let sq = crate::whole(pos.sellable_qty);
                order(ctx, bar, Side::Sell, sq)?;
                let gross = value(sq, execution_price(ctx, bar, false, 10));
                available += gross - commission(gross, 2) - (gross + 1000) / 2000;
                remains = crate::whole(pos.total_qty) > sq;
                if !remains {
                    occupied -= 1;
                }
            }
            if remains {
                *industry_holdings
                    .entry(sector::<TWO_B>(&self.sectors, pos.symbol))
                    .or_default() += 1;
            }
        }

        let add_limit = slots.saturating_sub(occupied).min(3);
        if add_limit == 0 {
            return Ok(());
        }
        let mut totals = BTreeMap::<&str, (usize, f64, f64)>::new();
        for (&symbol, sample) in &samples {
            if !self.universe.contains(&symbol)
                || sample.rows.last().unwrap().trade_status != TradeStatus::Trading
            {
                continue;
            }
            let sw = sector::<TWO_B>(&self.sectors, symbol);
            if sw.is_empty() {
                continue;
            }
            let total = totals.entry(sw).or_default();
            total.0 += 1;
            total.1 += sample.ret20;
            total.2 += sample.ret60;
        }
        let mut ranked: Vec<_> = totals
            .into_iter()
            .filter(|(_, (n, _, _))| *n >= 3)
            .map(|(sw, (n, r20, r60))| (sw, r20 / n as f64, r60 / n as f64))
            .collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(b.0)));
        let cutoff =
            (ranked.len() as f64 * if TWO_B { 0.50 } else { 0.45 }).round_ties_even() as usize;
        let strong: HashMap<_, _> = ranked
            .into_iter()
            .take(cutoff.max(1))
            .filter(|(_, r20, r60)| *r20 > 0.0 && (TWO_B || *r60 > 0.0))
            .map(|(sw, r20, _)| (sw, r20))
            .collect();
        let mut setups = Vec::new();
        for (&symbol, sample) in &samples {
            let sw = sector::<TWO_B>(&self.sectors, symbol);
            if self.universe.contains(&symbol)
                && held(ctx, symbol) == 0
                && sample.rows.last().unwrap().trade_status == TradeStatus::Trading
                && let Some(&industry) = strong.get(sw)
                && let Some((stop, atr, clv, headroom)) = sample.setup::<TWO_B>()
            {
                let score = 3.0 * sample.sharpe()
                    + 3.0 * industry
                    + 1.5 * clv.to_f64().unwrap()
                    + 0.8 * headroom.to_f64().unwrap();
                setups.push((score, symbol, sw, stop, atr));
            }
        }
        setups.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        let slot_value = open_equity(ctx) / slots as i128;
        let mut bought = 0;
        for (_, symbol, sw, stop, atr) in setups {
            let Some(bar) = open_bar(ctx, symbol) else {
                continue;
            };
            let n = industry_holdings.entry(sw).or_default();
            if *n >= 2
                || (bar.has_price_limit && bar.open.raw() >= bar.limit_up.raw())
                || (!TWO_B && bar.risk_status == RiskStatus::St)
            {
                continue;
            }
            let budget = slot_value.min((available - 50_000).max(0) * 1000 / 1003);
            let shares = (budget / i128::from(bar.open.raw())) as i64;
            let star = symbol.as_str().starts_with("688");
            let qty = if star && !TWO_B {
                shares
            } else {
                shares / 100 * 100
            };
            if qty < if star { 200 } else { 100 } {
                continue;
            }
            let id = order(ctx, bar, Side::Buy, qty)?;
            self.pending.insert(
                id,
                Holding {
                    stop,
                    atr,
                    ..Holding::default()
                },
            );
            let gross = value(qty, execution_price(ctx, bar, true, 10));
            available -= gross + commission(gross, 2);
            *n += 1;
            bought += 1;
            if bought >= add_limit {
                break;
            }
        }
        Ok(())
    }

    fn on_bar_close(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarCloseContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        for fill in ctx.today_fills() {
            if let Some(holding) = self.pending.remove(&fill.order_id) {
                self.positions.insert(fill.symbol, holding);
            }
        }
        self.pending.clear();
        self.positions.retain(|&symbol, _| held(ctx, symbol) > 0);
        self.latest_universe = ctx
            .index_constituents(Symbol::from_str("000300.SH"))
            .iter()
            .copied()
            .collect();
        self.latest_sectors = sectors(ctx, &self.latest_universe);
        Ok(())
    }
}

fn sector<const TWO_B: bool>(sectors: &HashMap<Symbol, String>, symbol: Symbol) -> &str {
    sectors
        .get(&symbol)
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(if TWO_B { "OTHER" } else { "" })
}
