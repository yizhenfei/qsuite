use std::collections::{BTreeMap, HashMap};

use qsuite_strategy_sdk::{
    AdjustMode, BarView, HistoryBar, OrderId, Side, Strategy, StrategyContext, StrategyMeta,
    StrategyResult, Symbol, TradeStatus,
};
use rust_decimal::prelude::ToPrimitive;

use crate::daily::{D, atr, buy, d, fund_qty, mean_close, rows};
use crate::{
    MIN_TRADE, cash, commission, execution_price, held, lots, metadata, open_equity, submit_qty,
    tradable, value,
};

const BROAD_ETFS: [&str; 4] = ["510300.SH", "510500.SH", "512100.SH", "159915.SZ"];
pub type WaveTwo = Wave<true>;
pub type MainWave = Wave<false>;

struct Indicators {
    bars: Vec<HistoryBar>,
    ma20: Vec<D>,
    ma60: Vec<D>,
    ma120: Vec<D>,
    atr: Vec<D>,
}

impl Indicators {
    fn new(bars: Vec<HistoryBar>) -> Self {
        let rolling = |width| {
            (0..bars.len())
                .map(|i| {
                    if i + 1 >= width {
                        mean_close(&bars[i + 1 - width..=i])
                    } else {
                        D::ZERO
                    }
                })
                .collect()
        };
        Self {
            ma20: rolling(20),
            ma60: rolling(60),
            ma120: rolling(120),
            atr: (0..bars.len())
                .map(|i| {
                    if i >= 20 {
                        atr(&bars[..=i], 20)
                    } else {
                        D::ZERO
                    }
                })
                .collect(),
            bars,
        }
    }

    fn close(&self, i: usize) -> D {
        d(self.bars[i].close.raw())
    }

    fn low(&self, start: usize, end: usize) -> D {
        d(self.bars[start..end]
            .iter()
            .map(|bar| bar.low.raw())
            .min()
            .unwrap())
    }

    fn second_wave(&self) -> Option<(D, D)> {
        let t = self.bars.len() - 1;
        let (m, n, h120, a) = (&self.ma20, &self.ma60, &self.ma120, &self.atr);
        let close = self.close(t);
        let slow_ok = if t >= 124 {
            close >= h120[t] - D::new(6, 1) * a[t] && h120[t] - h120[t - 5] >= -D::new(40, 2) * a[t]
        } else {
            n[t] >= n[t - 5]
        };
        if !slow_ok
            || close <= d(self.bars[t].open.raw())
            || close <= m[t]
            || close <= n[t]
            || close > D::new(112, 2) * n[t]
            || close - m[t] > D::new(32, 1) * a[t]
            || !(n[t] >= n[t - 5] || (m[t] > n[t] && m[t] > m[t - 5]))
        {
            return None;
        }
        let mut best = None;
        for p in 60.max(t - 35)..t - 4 {
            let peak = self.close(p);
            let high = d(self.bars[p].high.raw());
            if close <= peak || peak <= n[p] || high - n[p] < a[p] || a[p] <= D::ZERO {
                continue;
            }
            let base = self.low(p.saturating_sub(40), p + 1);
            let advance = high - base;
            let pullback = self.low(p + 1, t);
            let volume: i128 = self.bars[p + 1..t]
                .iter()
                .map(|bar| i128::from(crate::whole(bar.volume)))
                .sum();
            let above = (p..=t).filter(|&i| self.close(i) >= n[i]).count();
            if advance >= d(2) * a[p]
                && high - pullback >= D::new(8, 1) * a[p]
                && pullback >= base + advance / d(4)
                && (p + 1..t)
                    .all(|i| self.close(i) <= peak && self.close(i) - n[i] >= -D::new(6, 1) * a[i])
                && above * 10 >= (t - p + 1) * 7
                && i128::from(crate::whole(self.bars[t].volume)) * (t - p - 1) as i128 * 10
                    >= volume * 9
            {
                best = best.max(Some((peak, p, pullback, advance / a[p])));
            }
        }
        best.map(|(_, _, low, score)| (low / close, score))
    }

    fn breakout(&self) -> bool {
        let t = self.bars.len() - 1;
        let previous = &self.bars[t - 20..t];
        let high = previous.iter().map(|bar| bar.high.raw()).max().unwrap();
        let volume: i128 = previous
            .iter()
            .map(|bar| i128::from(crate::whole(bar.volume)))
            .sum();
        self.bars[t].close.raw() > high
            && self.close(t) > self.ma60[t]
            && (self.ma60[t] >= self.ma60[t - 5]
                || volume <= 0
                || i128::from(crate::whole(self.bars[t].volume)) * 40 >= 3 * volume)
    }
}

struct Batch {
    held_bars: usize,
    fill_ratio: D,
    qty: i64,
    gross: D,
}

#[derive(Default)]
struct Campaign {
    bars: usize,
    batches: Vec<Batch>,
    pullback_ratio: D,
    cost: i128,
    proceeds: i128,
    exiting: bool,
}

impl Campaign {
    fn signals(&self, data: &Indicators, broad: bool) -> (bool, bool) {
        let t = data.bars.len() - 1;
        let first = &self.batches[0];
        let price = |batch: &Batch| {
            d(data.bars[data.bars.len() - batch.held_bars].open.raw()) * batch.fill_ratio
        };
        let first_cost = price(first);
        let mut sum = D::ZERO;
        let mut shares = D::ZERO;
        for batch in &self.batches {
            let cost = price(batch);
            let qty = if broad {
                batch.gross / cost
            } else {
                d(batch.qty)
            };
            sum += cost * qty;
            shares += qty;
        }
        let avg = sum / shares;
        let trail = (t + 1 - self.bars..=t)
            .map(|i| d(data.bars[i].high.raw()) - d(4) * data.atr[i])
            .max()
            .unwrap();
        let (c, a, slow) = (data.close(t), data.atr[t], data.ma60[t]);
        let mut floor = if broad {
            (first_cost - d(2) * a)
                .max(data.close(t - self.bars) * self.pullback_ratio - D::new(3, 1) * a)
        } else {
            avg - d(2) * a
        };
        if broad && self.batches.len() >= 2 {
            floor = floor.max(first_cost - a / d(2));
        }
        let trend_buffer = if broad { D::new(6, 1) } else { D::new(5, 1) };
        let exit =
            self.exiting || c <= floor.max(trail) || (trail < avg && c < slow - trend_buffer * a);
        let step = if broad { D::new(18, 1) } else { D::new(8, 1) };
        let scale = self.batches.len() == 1
            && c >= first_cost + step * a
            && c > slow
            && (!broad || (self.bars >= 5 && c > data.ma20[t]));
        (exit, scale)
    }
}

struct Entry {
    bar: BarView,
    fraction: D,
    score: D,
    pullback_ratio: D,
}

pub struct Wave<const BROAD: bool> {
    codes: Vec<Symbol>,
    slots: usize,
    campaigns: HashMap<Symbol, Campaign>,
    cooldown: HashMap<Symbol, usize>,
    buys: HashMap<OrderId, Entry>,
}

impl<const BROAD: bool> Default for Wave<BROAD> {
    fn default() -> Self {
        let codes = if BROAD {
            &BROAD_ETFS[..]
        } else {
            &BROAD_ETFS[..1]
        };
        Self {
            codes: codes.iter().map(|code| Symbol::from_str(code)).collect(),
            slots: if BROAD { 2 } else { 1 },
            campaigns: HashMap::new(),
            cooldown: HashMap::new(),
            buys: HashMap::new(),
        }
    }
}

impl<const BROAD: bool> Wave<BROAD> {
    fn submit_buy(
        &mut self,
        ctx: &mut dyn StrategyContext,
        entry: Entry,
        available: i128,
        initial: bool,
    ) -> StrategyResult<i128> {
        let bar = entry.bar;
        let mut target = (D::from(open_equity(ctx)) * entry.fraction)
            .to_i128()
            .unwrap_or(0);
        if initial {
            target /= 2;
        }
        let delta = target - value(held(ctx, bar.symbol), bar.open);
        let qty = if BROAD {
            fund_qty(ctx, bar, delta, available, 2, 5)
        } else {
            let budget = available - open_equity(ctx) * 5 / 1000;
            let limit = (budget - 50_000).min(budget * 5_000 / 5_001) * 1000 / 1001;
            let qty = lots(delta.min(limit), bar.open);
            if value(qty, bar.open) < MIN_TRADE {
                0
            } else {
                qty
            }
        };
        if let Some(id) = buy(ctx, bar.symbol, qty)? {
            self.buys.insert(id, entry);
            let gross = value(qty, execution_price(ctx, bar, true, 5));
            return Ok(available - gross - commission(gross, 2));
        }
        Ok(available)
    }
}

impl<const BROAD: bool> Strategy for Wave<BROAD> {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        if BROAD {
            metadata("A股宽基二波主升浪策略", "09_c6dc2065")
        } else {
            metadata("主升浪趋势跟踪_单标的验证", "10_2738dd75")
        }
    }

    fn init_raw(
        &mut self,
        _: &mut qsuite_strategy_sdk::InitContext<'_>,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        if BROAD {
            if let Some(mode) = params.get("mode_id") {
                let mode: usize = mode
                    .parse()
                    .map_err(|_| "mode_id must be between 0 and 4")?;
                if mode != 4 {
                    self.codes = vec![Symbol::from_str(
                        BROAD_ETFS
                            .get(mode)
                            .ok_or("mode_id must be between 0 and 4")?,
                    )];
                    self.slots = 1;
                }
            }
        } else if let Some(symbol) = params.get("symbol") {
            self.codes = vec![Symbol::parse(symbol).ok_or("invalid symbol")?];
        }
        Ok(())
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let mut entries = Vec::new();
        let mut scales = Vec::new();
        let mut available = cash(ctx);
        self.campaigns.retain(|&symbol, _| held(ctx, symbol) > 0);
        let mut occupied = self.campaigns.len();
        for &symbol in &self.codes {
            let mut campaign = self.campaigns.get_mut(&symbol);
            if campaign.is_none()
                && let Some(left) = self.cooldown.get_mut(&symbol)
                && *left > 0
            {
                *left -= 1;
                continue;
            }
            if !ctx
                .bar(symbol)
                .is_some_and(|bar| bar.trade_status == TradeStatus::Trading)
            {
                continue;
            }
            let bars_held = if let Some(state) = campaign.as_deref_mut() {
                state.bars += 1;
                for batch in &mut state.batches {
                    batch.held_bars += 1;
                }
                state.bars
            } else {
                0
            };
            let Some(bar) = tradable(ctx, symbol) else {
                continue;
            };
            let count = if BROAD {
                160.max(bars_held + 45)
            } else {
                95.max(bars_held + 25)
            };
            let required = (if BROAD { 85 } else { 66 }).max(bars_held + 20);
            let hist = rows(ctx, symbol, count, AdjustMode::Forward);
            let check_from = if BROAD {
                0
            } else {
                hist.len().saturating_sub(required)
            };
            if hist.len() < required
                || hist[check_from..].iter().any(|row| {
                    row.open.raw() <= 0
                        || row.close.raw() <= 0
                        || row.high.raw() <= 0
                        || row.low.raw() <= 0
                        || crate::whole(row.volume) < 0
                })
            {
                continue;
            }
            let data = Indicators::new(hist);
            let t = data.bars.len() - 1;
            let vol = if data.atr[t] > D::ZERO {
                (D::new(35, 3) * data.close(t) / (d(2) * data.atr[t])).min(D::ONE)
            } else {
                D::ONE
            };
            let fraction = D::new(995, 3) * vol / D::from(self.slots);
            if let Some(state) = campaign {
                let (exit, scale) = state.signals(&data, BROAD);
                if exit {
                    state.exiting = true;
                    let pos = ctx.position(symbol).unwrap();
                    let sq = crate::whole(pos.sellable_qty);
                    submit_qty(ctx, symbol, Side::Sell, sq)?;
                    if sq > 0 {
                        let gross = value(sq, execution_price(ctx, bar, false, 5));
                        available += gross - commission(gross, 2);
                        if sq == crate::whole(pos.total_qty) {
                            occupied -= 1;
                        }
                    }
                } else if scale {
                    scales.push(Entry {
                        bar,
                        fraction,
                        score: D::ZERO,
                        pullback_ratio: D::ZERO,
                    });
                }
            } else if let Some((pullback_ratio, score)) = if BROAD {
                data.second_wave()
            } else {
                data.breakout().then_some((D::ZERO, D::ZERO))
            } {
                entries.push(Entry {
                    bar,
                    fraction,
                    score,
                    pullback_ratio,
                });
            }
        }
        for entry in scales {
            available = self.submit_buy(ctx, entry, available, false)?;
        }
        entries.sort_by_key(|entry| std::cmp::Reverse(entry.score));
        for entry in entries {
            if occupied >= self.slots {
                break;
            }
            let remaining = self.submit_buy(ctx, entry, available, true)?;
            if remaining != available {
                occupied += 1;
                available = remaining;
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
            if let Some(entry) = self.buys.remove(&fill.order_id) {
                let state = self
                    .campaigns
                    .entry(fill.symbol)
                    .or_insert_with(|| Campaign {
                        pullback_ratio: entry.pullback_ratio,
                        ..Campaign::default()
                    });
                state.batches.push(Batch {
                    held_bars: 0,
                    fill_ratio: d(fill.price.raw()) / d(entry.bar.open.raw()),
                    qty: crate::whole(fill.qty),
                    gross: d(fill.amount.raw()),
                });
                state.cost += i128::from(fill.amount.raw()) + i128::from(fill.commission.raw());
            } else if fill.side == Side::Sell
                && let Some(state) = self.campaigns.get_mut(&fill.symbol)
            {
                state.proceeds += i128::from(fill.amount.raw()) - i128::from(fill.commission.raw());
            }
        }
        self.buys.clear();
        self.campaigns.retain(|&symbol, state| {
            let holding = held(ctx, symbol) != 0;
            if BROAD && !holding && state.proceeds * 5 >= state.cost * 6 {
                self.cooldown.insert(symbol, 15);
            }
            holding
        });
        Ok(())
    }
}
