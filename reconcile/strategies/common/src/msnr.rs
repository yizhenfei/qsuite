use std::collections::BTreeMap;

use chrono::Datelike;
use qsuite_strategy_sdk::{
    AdjustMode, DateInt, HistoryBar, OrderId, Side, Strategy, StrategyContext, StrategyMeta,
    StrategyResult, Symbol,
};

use crate::daily::{D, adjustment, buy, d, date, fund_target, mean_close, rows};
use crate::{
    cash, commission, execution_price, held, lots, metadata, open_bar, open_equity, submit_qty,
    value,
};

const ETF: &str = "518880.SH";
const MMF: &str = "511880.SH";

#[derive(Clone, Copy)]
struct Candle {
    open: D,
    high: D,
    low: D,
    close: D,
}

impl From<&HistoryBar> for Candle {
    fn from(row: &HistoryBar) -> Self {
        Self {
            open: d(row.open.raw()),
            high: d(row.high.raw()),
            low: d(row.low.raw()),
            close: d(row.close.raw()),
        }
    }
}

#[derive(Clone, Copy)]
struct Level {
    price: D,
    born: usize,
    touches: usize,
    active: bool,
    valley: bool,
}

impl Level {
    fn new(price: D, born: usize, valley: bool) -> Self {
        Self {
            price,
            born,
            touches: 0,
            active: true,
            valley,
        }
    }
}

#[derive(Default)]
struct Structure {
    support: Vec<Level>,
    resistance: Vec<Level>,
    rejects: Vec<D>,
    breaks: Vec<D>,
    last_up: Option<usize>,
    last_down: Option<usize>,
    atr: D,
}

fn structure(bars: &[Candle], k: usize, weekly: bool) -> Structure {
    let mut state = Structure::default();
    let max_age = if weekly { 104 } else { 140 };
    let prominence = if weekly { D::new(20, 2) } else { D::new(12, 2) };
    let mut totals = vec![D::ZERO];
    let mut atr = Vec::with_capacity(bars.len());
    for (i, bar) in bars.iter().enumerate() {
        let last = bars[i.saturating_sub(1)].close;
        let tr = (bar.high - bar.low)
            .max((bar.high - last).abs())
            .max((bar.low - last).abs());
        totals.push(totals[i] + tr);
        let end = i + 1;
        let start = end.saturating_sub(14);
        atr.push(((totals[end] - totals[start]) / D::from(end - start)).max(D::ONE));
    }
    state.atr = atr.last().copied().unwrap_or(D::ONE);

    for (t, bar) in bars.iter().enumerate().skip(2 * k + 14) {
        let p = t - k;
        let pivot = bars[p].close;
        let limits = |section: &[Candle]| {
            let low = section.iter().map(|b| b.close).min().unwrap();
            let high = section.iter().map(|b| b.close).max().unwrap();
            (low, high)
        };
        let (left_low, left_high) = limits(&bars[p - k..p]);
        let (right_low, right_high) = limits(&bars[p + 1..=t]);
        let prom = prominence * atr[p];
        if pivot > left_high && pivot >= right_high && pivot - left_low.min(right_low) >= prom {
            state.resistance.push(Level::new(pivot, t, false));
        }
        if pivot < left_low && pivot <= right_low && left_high.max(right_high) - pivot >= prom {
            state.support.push(Level::new(pivot, t, true));
        }
        state.support.retain(|s| s.active && t - s.born <= max_age);
        state
            .resistance
            .retain(|s| s.active && t - s.born <= max_age);
        state.rejects.clear();
        state.breaks.clear();
        let touch = atr[t] / d(5);
        let buffer = atr[t] / d(10);
        for level in state.support.iter_mut().filter(|s| s.born != t) {
            let price = level.price;
            if bar.close < price - buffer {
                level.active = false;
                state.last_down = Some(t);
            } else if bar.low <= price + touch
                && bar.close > price
                && (bar.low <= price
                    || bar.close >= bar.open
                    || d(2) * bar.close >= bar.high + bar.low)
            {
                if level.touches < 2 {
                    state.rejects.push(price);
                }
                level.touches += 1;
            }
        }
        for level in state.resistance.iter_mut().filter(|s| s.born != t) {
            let price = level.price;
            if bar.close > price + buffer {
                level.active = false;
                state.breaks.push(price);
                state.last_up = Some(t);
                if !weekly {
                    state.support.push(Level::new(price, t, false));
                }
            } else if bar.high >= price - touch && bar.close < price {
                level.touches += 1;
            }
        }
    }
    state.support.retain(|s| s.active);
    state.resistance.retain(|s| s.active);
    state
}

fn bullish(history: &[HistoryBar], bars: &[Candle], today: DateInt, k: usize) -> bool {
    let Some(now) = date(today) else { return false };
    let mut weeks: Vec<Candle> = Vec::new();
    let mut prior = None;
    for (row, &bar) in history.iter().zip(bars) {
        let Some(week) = date(row.trade_date).map(|dt| dt.iso_week()) else {
            continue;
        };
        if week >= now.iso_week() {
            break;
        }
        if prior == Some(week) {
            let last = weeks.last_mut().unwrap();
            last.high = last.high.max(bar.high);
            last.low = last.low.min(bar.low);
            last.close = bar.close;
        } else {
            prior = Some(week);
            weeks.push(bar);
        }
    }
    let Some(last) = weeks.last() else {
        return false;
    };
    let close = bars.last().unwrap().close;
    let state = structure(&weeks, k, true);
    let buffer = state.atr / d(10);
    if state
        .support
        .iter()
        .any(|s| s.price < last.close && close < s.price - buffer)
    {
        return false;
    }
    if state
        .resistance
        .iter()
        .any(|s| s.price > last.close && close > s.price + buffer)
    {
        return true;
    }
    if state.last_up.is_none() && state.last_down.is_none() {
        history.len() >= 120 && close > mean_close(&history[history.len() - 120..])
    } else {
        state.last_up > state.last_down
    }
}

#[derive(Clone, Copy)]
struct Position {
    entry: D,
    stop: D,
    tp: Option<D>,
    date: DateInt,
}

impl Position {
    fn adjust(&mut self, ratio: D) {
        self.entry *= ratio;
        self.stop *= ratio;
        self.tp = self.tp.map(|price| price * ratio);
    }
}

pub struct Msnr {
    group: u8,
    position: Option<Position>,
    pending_buy: Option<(OrderId, Position)>,
    pending_entry: Option<Position>,
    pending_exit: bool,
}

impl Default for Msnr {
    fn default() -> Self {
        Self {
            group: 3,
            position: None,
            pending_buy: None,
            pending_entry: None,
            pending_exit: false,
        }
    }
}

impl Msnr {
    fn park(
        &self,
        ctx: &mut dyn StrategyContext,
        mmf: Symbol,
        available: i128,
    ) -> StrategyResult<()> {
        if self.group == 5
            && held(ctx, mmf) == 0
            && let Some(bar) = open_bar(ctx, mmf)
        {
            let price = execution_price(ctx, bar, true, 0).raw() + 10;
            let qty = lots(available * 999 / 1000, bar.open)
                .min(lots(available, qsuite_strategy_sdk::Price::cny_raw(price)));
            buy(ctx, mmf, qty)?;
        }
        Ok(())
    }
}

impl Strategy for Msnr {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("MrT_马来西亚SnR_黄金ETF实证", "04_6cd118b3")
    }

    fn init_raw(
        &mut self,
        _: &mut qsuite_strategy_sdk::InitContext<'_>,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        if let Some(group) = params.get("group_id") {
            self.group = group
                .parse()
                .ok()
                .filter(|g| (1..=6).contains(g))
                .ok_or("group_id must be between 1 and 6")?;
        }
        Ok(())
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let symbol = Symbol::from_str(ETF);
        let mmf = Symbol::from_str(MMF);
        let amount = held(ctx, symbol);
        let today = ctx.current_date();
        let (commission_bps, slippage_bps) = if self.group == 6 { (2, 5) } else { (1, 2) };
        let available = cash(ctx);
        let target = open_equity(ctx) * 998 / 1000;
        if self.group == 1 {
            if amount == 0
                && let Some(bar) = open_bar(ctx, symbol)
            {
                let qty = fund_target(ctx, bar, target, commission_bps, slippage_bps);
                buy(ctx, symbol, qty)?;
            }
            return Ok(());
        }
        let hist = rows(ctx, symbol, 650, AdjustMode::Forward);
        if hist.len() < 80 {
            return self.park(ctx, mmf, available);
        }
        let bars: Vec<_> = hist.iter().map(Candle::from).collect();
        let close = bars.last().unwrap().close;
        let ratio = adjustment(ctx, symbol, hist.last().unwrap());
        let (wk, entry_k, trail_k, buffer) = if self.group == 4 {
            (4, 4, 6, D::new(30, 2))
        } else {
            (3, 2, 2, D::new(15, 2))
        };
        if amount > 0 {
            let pos = self.position.as_mut().ok_or("missing SnR position state")?;
            pos.adjust(ratio);
            if !self.pending_exit {
                let trail = structure(&bars, trail_k, false);
                if self.group != 2 || pos.tp.is_none() {
                    let prev_close = bars[bars.len() - 2].close;
                    pos.stop = trail
                        .support
                        .iter()
                        .filter(|s| {
                            s.valley
                                && pos.stop < s.price
                                && s.price < prev_close
                                && (hist[s.born].trade_date > pos.date || s.price < close)
                        })
                        .map(|s| s.price)
                        .max()
                        .unwrap_or(pos.stop);
                }
                self.pending_exit = close < pos.stop - buffer * trail.atr
                    || close < pos.entry - D::new(25, 1) * trail.atr
                    || pos.tp.is_some_and(|tp| bars.last().unwrap().high >= tp);
            }
            if self.pending_exit
                && let Some(bar) = open_bar(ctx, symbol)
            {
                let qty = crate::whole(ctx.position(symbol).unwrap().sellable_qty);
                submit_qty(ctx, symbol, Side::Sell, qty)?;
                let gross = value(qty, execution_price(ctx, bar, false, slippage_bps));
                self.park(
                    ctx,
                    mmf,
                    available + gross - commission(gross, commission_bps),
                )?;
            }
            return Ok(());
        }
        self.position = None;
        self.pending_exit = false;
        if !bullish(&hist, &bars, today, wk) {
            self.pending_entry = None;
            return self.park(ctx, mmf, available);
        }
        let entry = structure(&bars, entry_k, false);
        let stop = if let Some(stop) = entry.rejects.iter().copied().max() {
            stop
        } else if self.group != 2 && !entry.breaks.is_empty() {
            entry
                .support
                .iter()
                .filter(|s| s.valley && s.price < close)
                .map(|s| s.price)
                .max()
                .map_or(close - D::new(15, 1) * entry.atr, |valley| {
                    valley.max(close - D::new(18, 1) * entry.atr)
                })
        } else if let Some(mut prev) = self
            .pending_entry
            .filter(|p| Some(p.date) == ctx.prev_trade_date(1))
        {
            prev.adjust(ratio);
            if close < prev.stop - buffer * entry.atr
                || close < prev.entry - D::new(25, 1) * entry.atr
            {
                self.pending_entry = None;
                return self.park(ctx, mmf, available);
            }
            prev.stop
        } else {
            self.pending_entry = None;
            return self.park(ctx, mmf, available);
        };
        self.pending_entry = None;
        let tp = if self.group == 2 {
            let risk = (close - stop + buffer * entry.atr).max(entry.atr / d(2));
            entry
                .resistance
                .iter()
                .filter(|p| p.touches < 2 && p.price >= close + D::new(15, 1) * risk)
                .map(|p| p.price)
                .min()
        } else {
            None
        };
        let position = Position {
            entry: close,
            stop,
            tp,
            date: today,
        };
        if self.group == 5
            && let Some(pos) = ctx.position(mmf)
        {
            submit_qty(ctx, mmf, Side::Sell, crate::whole(pos.sellable_qty))?;
            self.pending_entry = Some(position);
            return Ok(());
        }
        if let Some(bar) = open_bar(ctx, symbol) {
            let qty = fund_target(ctx, bar, target, commission_bps, slippage_bps);
            self.pending_buy = buy(ctx, symbol, qty)?.map(|id| (id, position));
        }
        Ok(())
    }

    fn on_bar_close(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarCloseContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        if let Some((id, pos)) = self.pending_buy.take()
            && ctx.today_fills().iter().any(|fill| fill.order_id == id)
        {
            self.position = Some(pos);
        }
        if held(ctx, Symbol::from_str(ETF)) == 0 {
            self.position = None;
            self.pending_exit = false;
        }
        Ok(())
    }
}
