use std::{collections::VecDeque, sync::LazyLock};

use qsuite_core::Decimal;

use super::number;

const MONTH: usize = 21;
const YEAR: usize = 12 * MONTH;
const LAGGED: usize = 2 * YEAR;
const MIN_RETURNS: usize = 120;

struct Weights {
    beta: f64,
    dastd: f64,
    rstr: f64,
}

static WEIGHTS: LazyLock<[Weights; LAGGED]> = LazyLock::new(|| {
    std::array::from_fn(|lag| {
        let weight = |half_life: f64| (-(lag as f64) / half_life).exp2();
        Weights {
            beta: weight(63.0),
            dastd: weight(42.0),
            rstr: weight(126.0),
        }
    })
});

struct Day {
    stock: f64,
    market: f64,
    relative: f64,
    suspended: bool,
    turnover: f64,
}

// Each day contributes one new trailing 21-session block. Taking every 21st
// block gives disjoint intervals anchored at t, independent of the replay start.
// No floating-point sum is carried across the left edge of a window.
pub(super) struct Series {
    days: VecDeque<Day>,
    blocks: VecDeque<Block>,
    momentum: VecDeque<Momentum>,
}

impl Default for Series {
    fn default() -> Self {
        Self {
            days: VecDeque::with_capacity(MONTH),
            blocks: VecDeque::with_capacity(YEAR - MONTH + 1),
            momentum: VecDeque::with_capacity(LAGGED + 1),
        }
    }
}

fn push<T>(history: &mut VecDeque<T>, value: T, limit: usize) {
    if history.len() == limit {
        history.pop_back();
    }
    history.push_front(value);
}

#[derive(Default)]
struct Momentum {
    count: usize,
    weight: f64,
    sum: f64,
}

#[derive(Clone, Copy, Default)]
struct Liquidity {
    suspended: usize,
    covered: usize,
    sum: f64,
}

impl Liquidity {
    fn value(&self, months: usize) -> f64 {
        // Before a full window is available, unobserved sessions count as
        // missing. Only an explicit suspension removes a session from coverage.
        let trading = months * MONTH - self.suspended;
        if self.sum > 0.0 && self.covered * 5 >= trading * 3 {
            (self.sum / months as f64).ln()
        } else {
            f64::NAN
        }
    }
}

#[derive(Default)]
struct Block {
    returns: Moments,
    fit: Fit,
    residual_ss: f64,
    log_sum: f64,
    liquidity: Liquidity,
}

impl Series {
    pub(super) fn observe(
        &mut self,
        return_: Option<f64>,
        market: Option<f64>,
        suspended: bool,
        turnover: Option<Decimal>,
    ) {
        let stock = return_.filter(|_| !suspended).unwrap_or(f64::NAN);
        let market = market.unwrap_or(f64::NAN);
        let relative = stock.ln_1p() - market.ln_1p();
        let day = Day {
            stock,
            market,
            relative,
            suspended,
            turnover: number(turnover),
        };
        push(&mut self.days, day, MONTH);

        let mut block = Block::default();
        let mut momentum = Momentum::default();
        let weights = &*WEIGHTS;
        for (day, w) in self.days.iter().zip(weights) {
            if day.stock.is_finite() {
                block.returns.merge(&Moments::single(day.stock), w.dastd);
                if day.market.is_finite() {
                    block.fit.merge(&Fit::single(day.market, day.stock), w.beta);
                }
            }
            if day.relative.is_finite() {
                momentum.count += 1;
                momentum.weight += w.rstr;
                momentum.sum += w.rstr * day.relative;
                block.log_sum += day.relative;
            }
            if day.suspended {
                block.liquidity.suspended += 1;
            } else if day.turnover >= 0.0 {
                block.liquidity.covered += 1;
                block.liquidity.sum += day.turnover;
            }
        }
        // CMRA needs all twelve complete cumulative log returns. RSTR instead
        // normalizes over the valid observations within its lagged window.
        if momentum.count < MONTH {
            block.log_sum = f64::NAN;
        }
        let slope = block.fit.slope();
        for (day, w) in self.days.iter().zip(weights) {
            if day.stock.is_finite() && day.market.is_finite() {
                let error = block.fit.residual(slope, day.market, day.stock);
                block.residual_ss += w.beta * error * error;
            }
        }
        push(&mut self.blocks, block, YEAR - MONTH + 1);
        push(&mut self.momentum, momentum, LAGGED + 1);
    }

    fn rstr(&self) -> f64 {
        let mut total = Momentum::default();
        let weights = &*WEIGHTS;
        for (i, block) in self.momentum.iter().skip(MONTH).step_by(MONTH).enumerate() {
            let decay = weights[i * MONTH].rstr;
            total.count += block.count;
            total.weight += decay * block.weight;
            total.sum += decay * block.sum;
        }
        if total.count >= YEAR {
            total.sum / total.weight
        } else {
            f64::NAN
        }
    }

    pub(super) fn values(&self) -> [f64; 8] {
        let mut fit = Fit::default();
        let mut returns = Moments::default();
        let mut liquidity = Liquidity::default();
        let mut quarter = Liquidity::default();
        let (mut z, mut low, mut high) = (0.0, f64::INFINITY, f64::NEG_INFINITY);
        let weights = &*WEIGHTS;
        let blocks = self.blocks.iter().step_by(MONTH).enumerate();
        for (i, block) in blocks.clone() {
            let w = &weights[i * MONTH];
            fit.merge(&block.fit, w.beta);
            returns.merge(&block.returns, w.dastd);
            z += block.log_sum;
            low = low.min(z);
            high = high.max(z);
            liquidity.covered += block.liquidity.covered;
            liquidity.suspended += block.liquidity.suspended;
            liquidity.sum += block.liquidity.sum;
            if i < 3 {
                quarter = liquidity;
            }
        }
        let stom = self
            .blocks
            .front()
            .map_or(f64::NAN, |b| b.liquidity.value(1));
        let stoq = quarter.value(3);
        let stoa = liquidity.value(12);
        let cmra = if self.blocks.len() == YEAR - MONTH + 1 && z.is_finite() && low > -1.0 {
            high.ln_1p() - low.ln_1p()
        } else {
            f64::NAN
        };
        let dastd = if returns.count >= MIN_RETURNS {
            (returns.ss / returns.weight).sqrt()
        } else {
            f64::NAN
        };
        let (mut beta, mut hsigma) = (f64::NAN, f64::NAN);
        if fit.market.count >= MIN_RETURNS && fit.market.ss > 0.0 {
            beta = fit.slope();
            let mut rss = 0.0;
            for (i, block) in blocks {
                // The block residual is orthogonal to both its intercept and
                // market. Adding squared shifts avoids cancellation for tight fits.
                let local = &block.fit;
                let offset = fit.residual(beta, local.market.mean, local.stock_mean);
                let change = beta - local.slope();
                rss += weights[i * MONTH].beta
                    * (block.residual_ss
                        + local.market.weight * offset * offset
                        + local.market.ss * change * change);
            }
            hsigma = (rss / fit.market.weight).sqrt();
        }
        [beta, self.rstr(), dastd, cmra, hsigma, stom, stoq, stoa]
    }
}

/// Weighted centered sums for either one observation or a whole block.
#[derive(Default)]
struct Moments {
    count: usize,
    weight: f64,
    mean: f64,
    ss: f64,
}

impl Moments {
    fn single(value: f64) -> Self {
        Self {
            count: 1,
            weight: 1.0,
            mean: value,
            ss: 0.0,
        }
    }

    /// Return the incoming share and between-group weight for covariance.
    fn merge(&mut self, other: &Self, decay: f64) -> (f64, f64) {
        if other.count == 0 {
            return (0.0, 0.0);
        }
        let incoming = other.weight * decay;
        let share = incoming / (self.weight + incoming);
        let between = self.weight * share;
        let delta = other.mean - self.mean;
        self.ss += decay * other.ss + between * delta * delta;
        self.mean += share * delta;
        self.weight += incoming;
        self.count += other.count;
        (share, between)
    }
}

#[derive(Default)]
struct Fit {
    market: Moments,
    stock_mean: f64,
    cross: f64,
}

impl Fit {
    fn single(market: f64, stock: f64) -> Self {
        Self {
            market: Moments::single(market),
            stock_mean: stock,
            cross: 0.0,
        }
    }

    fn merge(&mut self, other: &Self, decay: f64) {
        let dx = other.market.mean - self.market.mean;
        let dy = other.stock_mean - self.stock_mean;
        let (share, between) = self.market.merge(&other.market, decay);
        self.cross += decay * other.cross + between * dx * dy;
        self.stock_mean += share * dy;
    }

    fn slope(&self) -> f64 {
        // A constant-market subwindow only contributes an intercept locally.
        if self.market.ss > 0.0 {
            self.cross / self.market.ss
        } else {
            0.0
        }
    }

    fn residual(&self, slope: f64, market: f64, stock: f64) -> f64 {
        (stock - self.stock_mean) - slope * (market - self.market.mean)
    }
}
