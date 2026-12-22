use jq_strategy_common::{
    allocation::{OpeningCash, adjustment, allows_order, atr, deviation, mean, rows},
    metadata, open_bar, value,
};
use qsuite_strategy_sdk::{
    AdjustMode, BarView, HistoryBar, PositionView, Side, Strategy, StrategyContext, StrategyMeta,
    StrategyResult, Symbol,
};
use rust_decimal::{
    Decimal,
    prelude::{FromPrimitive, ToPrimitive},
};
use std::collections::BTreeMap;

const ASSETS: [(&str, usize); 17] = [
    ("512480.SH", 0),
    ("515880.SH", 0),
    ("512980.SH", 0),
    ("159939.SZ", 0),
    ("512660.SH", 1),
    ("515030.SH", 1),
    ("515790.SH", 1),
    ("512400.SH", 2),
    ("515220.SH", 2),
    ("516020.SH", 2),
    ("159928.SZ", 3),
    ("512690.SH", 3),
    ("512010.SH", 3),
    ("512170.SH", 3),
    ("512880.SH", 4),
    ("512800.SH", 4),
    ("512200.SH", 4),
];
const GROUPS: usize = 5;
const MIN_ORDER: i128 = 15_000_000;

#[derive(Default)]
struct SectorWave {
    positions: [Campaign; ASSETS.len()],
    risk: RiskLevel,
}

#[derive(Default)]
enum RiskLevel {
    Low,
    Medium,
    #[default]
    High,
}

impl RiskLevel {
    fn weight(&self, volatility: f64) -> Decimal {
        let (cap, target): (f64, f64) = match self {
            Self::Low => (0.25, 0.051),
            Self::Medium => (0.34, 0.068),
            Self::High => (0.42, 0.085),
        };
        Decimal::from_f64((target / volatility).min(cap)).unwrap_or_default()
    }
}

#[derive(Default)]
struct Campaign {
    stop: Option<Decimal>,
    high_close: Decimal,
    breakeven: bool,
    cooldown_until: usize,
    pending_buy: Option<Indicators>,
}

#[derive(Clone, Copy)]
struct Indicators {
    close: Decimal,
    ma10: f64,
    ma20: f64,
    ma60: f64,
    previous_high: f64,
    channel_low: Decimal,
    atr: Decimal,
    vol: f64,
    score: f64,
    extension: f64,
    volume_ratio: f64,
    liquid: bool,
}

#[derive(Default)]
struct Breadth {
    count: usize,
    above_ma60: usize,
    above_ma20: usize,
    previous_above_ma60: usize,
}

fn slope_score(closes: &[f64]) -> f64 {
    let logs: Vec<_> = closes.iter().map(|p| p.ln()).collect();
    let center = mean(&logs);
    let midpoint = (logs.len() - 1) as f64 / 2.0;
    let samples = logs
        .iter()
        .enumerate()
        .map(|(i, p)| (i as f64 - midpoint, p - center));
    let var_y = samples.clone().map(|(_, y)| y * y).sum::<f64>();
    if var_y <= 1e-12 {
        return 0.0;
    }
    let var_x = samples.clone().map(|(x, _)| x * x).sum::<f64>();
    let slope = samples.clone().map(|(x, y)| x * y).sum::<f64>() / var_x;
    let residual = samples.map(|(x, y)| (y - slope * x).powi(2)).sum::<f64>();
    (slope * 250.0).clamp(-2.0, 5.0).exp_m1() * (1.0 - residual / var_y).max(0.0)
}

fn indicators(history: &[HistoryBar], breadth: &mut Breadth) -> Option<Indicators> {
    breadth.count += 1;
    let n = history.len();
    let closes: Vec<_> = history
        .iter()
        .map(|bar| {
            let close = bar.close.raw();
            if close > 0 { close as f64 } else { f64::NAN }
        })
        .collect();
    let &close = closes.last()?;
    let ma20 = closes
        .last_chunk::<20>()
        .map_or(f64::NAN, |tail| mean(tail));
    let ma60 = closes
        .last_chunk::<60>()
        .map_or(f64::NAN, |tail| mean(tail));
    breadth.above_ma60 += usize::from(close > ma60);
    breadth.above_ma20 += usize::from(close > ma20);
    if n >= 70 {
        breadth.previous_above_ma60 += usize::from(closes[n - 11] > mean(&closes[n - 70..n - 10]));
    }

    let recent_closes = closes.last_chunk::<21>()?;
    if recent_closes.iter().any(|close| !close.is_finite()) {
        return None;
    }
    let atr = atr(history, 20);
    if atr <= Decimal::ZERO {
        return None;
    }
    let returns: Vec<_> = recent_closes
        .windows(2)
        .map(|pair| pair[1] / pair[0] - 1.0)
        .collect();
    let turnover = history[n - 20..]
        .iter()
        .map(|bar| i128::from(bar.amount.raw()))
        .sum::<i128>();
    let volume_ratio = if turnover > 0 {
        history[n - 1].amount.raw() as f64 * 20.0 / turnover as f64
    } else {
        0.0
    };
    Some(Indicators {
        close: Decimal::from(history[n - 1].close.raw()),
        ma10: mean(&closes[n - 10..]),
        ma20,
        ma60,
        previous_high: history[n - 21..n - 1]
            .iter()
            .map(|bar| bar.high.raw())
            .max()? as f64,
        channel_low: Decimal::from(history[n - 15..].iter().map(|bar| bar.low.raw()).min()?),
        atr,
        vol: (deviation(&returns, 1) * 250_f64.sqrt()).max(0.10),
        score: slope_score(&closes[n - 20..]),
        extension: (close - ma20) / atr.to_f64()?,
        volume_ratio,
        liquid: turnover >= 15_000_000 * 10_000 * 20,
    })
}

impl Indicators {
    fn buy_rank(self, thrust: bool) -> Option<f64> {
        let close = self.close.to_f64()?;
        if !self.liquid || close <= self.ma10 || close <= self.ma20 || close <= self.ma60 {
            return None;
        }

        let smooth = self.ma20 > self.ma60 && self.score >= 0.20 && self.extension <= 2.8;
        let breakout = thrust
            && close > self.previous_high
            && self.volume_ratio >= 1.25
            && self.extension <= 3.8;
        (smooth || breakout).then_some(if self.score > 0.0 {
            self.score
        } else {
            0.20 + 0.08 * self.extension
        })
    }

    fn slot_value(self, equity: i128, risk: &RiskLevel, full: bool) -> i128 {
        let weight = risk.weight(self.vol);
        let scale = if full {
            Decimal::ONE
        } else {
            Decimal::new(5, 1)
        };
        (Decimal::from(equity) * weight * scale)
            .to_i128()
            .unwrap_or_default()
    }
}

impl Campaign {
    fn hit_stop(&mut self, ind: Indicators, pos: PositionView) -> bool {
        let avg = Decimal::from(pos.avg_cost.raw());
        self.high_close = self.high_close.max(ind.close);
        let mut stop = self.stop.unwrap_or_else(|| initial_stop(avg, ind.atr));
        if !self.breakeven && ind.close >= avg + Decimal::TWO * ind.atr {
            stop = stop.max(avg + Decimal::new(25, 2) * ind.atr);
            self.breakeven = true;
        }
        self.stop = Some(stop);
        let trail = if avg > Decimal::ZERO && self.high_close >= avg * Decimal::new(13, 1) {
            Decimal::new(22, 1)
        } else {
            Decimal::new(32, 1)
        };
        ind.close
            < stop
                .max(ind.channel_low)
                .max(self.high_close - trail * ind.atr)
    }
}

fn initial_stop(entry: Decimal, atr: Decimal) -> Decimal {
    (entry - Decimal::TWO * atr).max(entry * Decimal::new(945, 3))
}

fn market_bull(ctx: &dyn StrategyContext) -> bool {
    let rows = ctx.index_history(Symbol::from_str("000300.SH"), 120);
    if rows.len() < 120 {
        return false;
    }
    let total = rows
        .iter()
        .map(|row| i128::from(row.close.raw()))
        .sum::<i128>();
    i128::from(rows[119].close.raw()) * 120 > total
}

#[derive(Clone, Copy)]
struct Asset {
    bar: Option<BarView>,
    pos: Option<PositionView>,
    ind: Option<Indicators>,
}

fn exposure_budget(funds: &OpeningCash, max_exposure: i128, target: i128) -> i128 {
    target
        .min(max_exposure - funds.exposure)
        .min(funds.available * 995 / 1_000)
}

impl Strategy for SectorWave {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("纯A股行业ETF主升浪轮动", "11_3a8bacc0")
    }

    fn init_raw(
        &mut self,
        _: &mut qsuite_strategy_sdk::InitContext<'_>,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.risk = match params.get("risk_level").map(String::as_str) {
            Some("1") => RiskLevel::Low,
            Some("2") => RiskLevel::Medium,
            None | Some("3") => RiskLevel::High,
            Some(_) => return Err("risk_level must be 1, 2, or 3".into()),
        };
        Ok(())
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let day = ctx.trade_day_index();
        let today = ctx.current_date();
        let mut breadth = Breadth::default();
        let mut assets = ASSETS.map(|(code, _)| {
            let symbol = Symbol::from_str(code);
            Asset {
                bar: open_bar(ctx, symbol),
                pos: ctx
                    .position(symbol)
                    .filter(|p| p.total_qty > qsuite_strategy_sdk::Qty::ZERO),
                ind: ctx
                    .security_info(symbol)
                    .filter(|info| info.list_date <= today)
                    .and_then(|_| {
                        indicators(&rows(ctx, symbol, 75, AdjustMode::Forward), &mut breadth)
                    }),
            }
        });

        let mut funds = OpeningCash::new_with_tenths_bps(ctx, 3, 123);
        let mut sold = [false; ASSETS.len()];
        for (index, (asset, state)) in assets.iter_mut().zip(&mut self.positions).enumerate() {
            let (Some(ind), Some(pos)) = (asset.ind, asset.pos) else {
                continue;
            };
            if let Some(stop) = state.stop
                && let Some(previous) = rows(ctx, pos.symbol, 1, AdjustMode::Forward).last()
            {
                let factor = adjustment(ctx, pos.symbol, previous);
                if (factor - Decimal::ONE).abs() > Decimal::new(1, 6) {
                    state.stop = Some(stop * factor);
                    state.high_close *= factor;
                }
            }
            if let Some(bar) = asset.bar
                && state.hit_stop(ind, pos)
                && allows_order(bar, Side::Sell, false)
                && funds.sell(ctx, bar, pos, 0)? == jq_strategy_common::whole(pos.total_qty)
            {
                sold[index] = true;
                asset.pos = None;
            }
        }

        let b60 = breadth.above_ma60 as f64 / breadth.count.max(1) as f64;
        let b20 = breadth.above_ma20 as f64 / breadth.count.max(1) as f64;
        let lag = breadth.previous_above_ma60 as f64 / breadth.count.max(1) as f64;
        let thrust = b60 - lag >= 0.25 || (b20 >= 0.70 && b60 >= 0.35 && b60 > lag);
        let stale = b60 > 0.82 && lag >= 0.75;
        let macro_ok =
            (b60 >= 0.55 && b20 >= 0.35) || (b60 >= 0.35 && b20 >= 0.30 && b60 >= lag - 1e-6);
        if stale || !macro_ok || (!day.is_multiple_of(5) && !thrust) {
            return Ok(());
        }

        let equity = funds.equity;
        let max_exposure = equity * 92 / 100;
        let bull = market_bull(ctx);
        if bull && b60 >= 0.55 {
            for (index, asset) in assets.iter().enumerate() {
                let (Some(pos), Some(ind), Some(bar)) = (asset.pos, asset.ind, asset.bar) else {
                    continue;
                };
                if !allows_order(bar, Side::Buy, true)
                    || ind.close <= Decimal::from(pos.avg_cost.raw()) * Decimal::new(102, 2)
                    || ind.close.to_f64().unwrap_or_default() <= ind.ma10
                    || ind.extension > 2.5
                {
                    continue;
                }
                let diff = ind.slot_value(equity, &self.risk, true)
                    - value(jq_strategy_common::whole(pos.total_qty), bar.open);
                let budget = exposure_budget(&funds, max_exposure, diff);
                if diff >= equity * 8 / 100
                    && budget >= MIN_ORDER
                    && funds.buy(ctx, bar, budget)? > 0
                {
                    self.positions[index].pending_buy = Some(ind);
                }
            }
        }

        let mut occupied = [false; GROUPS];
        let mut slots = 2usize;
        for (index, &(_, cluster)) in ASSETS.iter().enumerate() {
            if assets[index].pos.is_some() {
                occupied[cluster] = true;
                slots = slots.saturating_sub(1);
            }
        }
        if slots == 0 {
            return Ok(());
        }

        let mut best = [None::<(f64, usize, BarView, Indicators)>; GROUPS];
        let mut cluster_order = Vec::new();
        for (index, &(_, cluster)) in ASSETS.iter().enumerate() {
            if occupied[cluster] || sold[index] || self.positions[index].cooldown_until > day {
                continue;
            }
            let (Some(bar), Some(ind)) = (assets[index].bar, assets[index].ind) else {
                continue;
            };
            if let Some(rank) = ind.buy_rank(thrust)
                && allows_order(bar, Side::Buy, true)
                && best[cluster].is_none_or(|(previous, ..)| rank > previous)
            {
                if best[cluster].is_none() {
                    cluster_order.push(cluster);
                }
                best[cluster] = Some((rank, index, bar, ind));
            }
        }

        let mut ranked: Vec<_> = cluster_order
            .into_iter()
            .filter_map(|group| best[group])
            .collect();
        ranked.sort_by(|a, b| b.0.total_cmp(&a.0));
        for (_, index, bar, ind) in ranked.into_iter().take(slots) {
            let target = ind.slot_value(equity, &self.risk, thrust || (bull && b60 >= 0.50));
            let budget = exposure_budget(&funds, max_exposure, target);
            if budget < MIN_ORDER {
                break;
            }
            if funds.buy(ctx, bar, budget)? > 0 {
                self.positions[index].pending_buy = Some(ind);
            }
        }
        Ok(())
    }

    fn on_bar_close(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarCloseContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let day = ctx.trade_day_index();
        for ((code, _), state) in ASSETS.into_iter().zip(&mut self.positions) {
            let symbol = Symbol::from_str(code);
            let fills = ctx.today_fills();
            let ind = state.pending_buy.take();
            let pos = ctx
                .position(symbol)
                .filter(|p| p.total_qty > qsuite_strategy_sdk::Qty::ZERO);
            if let (Some(ind), Some(pos)) = (ind, pos)
                && let Some(fill) = fills
                    .iter()
                    .find(|f| f.symbol == symbol && f.side == Side::Buy)
            {
                let entry = Decimal::from(fill.price.raw());
                state.stop = Some(if let Some(stop) = state.stop {
                    stop.max(Decimal::from(pos.avg_cost.raw()) - Decimal::new(15, 1) * ind.atr)
                } else {
                    state.high_close = entry.max(ind.close);
                    initial_stop(entry, ind.atr)
                });
            } else if pos.is_none() {
                let closed = fills
                    .iter()
                    .any(|f| f.symbol == symbol && f.side == Side::Sell);
                *state = Campaign {
                    cooldown_until: if closed {
                        day + 4
                    } else {
                        state.cooldown_until
                    },
                    ..Campaign::default()
                };
            }
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(SectorWave);
