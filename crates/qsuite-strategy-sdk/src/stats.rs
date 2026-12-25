//! 历史窗口与风控统计。日期须非缺失且严格递增。窗口不足、无效参数、
//! 非有限输入或计算溢出返回 `None`。波动与协方差使用样本分母 n−1。
//! 返回的浮点值只用于策略分析，成交额均值保持 SDK 定点单位。
#![allow(
    clippy::float_arithmetic,
    reason = "Dimensionless returns and risk statistics only"
)]

use crate::{DateInt, HistoryBar, IndexBarView, Money, Price, TradeStatus};
use std::cmp::Ordering;

const TRADING_DAYS: f64 = 252.0;

fn dates_ok(bars: impl Iterator<Item = DateInt>) -> Option<()> {
    let mut last = None;
    for date in bars {
        if date.is_none() || last.is_some_and(|prev| prev >= date) {
            return None;
        }
        last = Some(date);
    }
    last.map(|_| ())
}

fn daily(close: Price, previous: Price) -> Option<f64> {
    let (price, base) = (close.raw(), previous.raw());
    (price > 0 && base > 0).then(|| (price - base) as f64 / base as f64)
}

fn stock_return(bar: &HistoryBar) -> Option<f64> {
    if bar.trade_status != TradeStatus::Trading {
        return None;
    }
    daily(bar.close, bar.pre_close)
}

/// 跳过停牌和无效价格，用各交易日自身的前收盘计算简单收益。min_obs 必须为正。
pub fn valid_returns(bars: &[HistoryBar], min_obs: usize) -> Option<Vec<f64>> {
    dates_ok(bars.iter().map(|bar| bar.trade_date))?;
    if min_obs == 0 || min_obs > bars.len() {
        return None;
    }
    let returns: Vec<_> = bars.iter().filter_map(stock_return).collect();
    (returns.len() >= min_obs).then_some(returns)
}

/// 按交易日内连接股票和指数，返回至少一对有效日收益。缺日不填补。
pub fn aligned_returns(
    bars: &[HistoryBar],
    index: &[IndexBarView],
) -> Option<(Vec<f64>, Vec<f64>)> {
    dates_ok(bars.iter().map(|bar| bar.trade_date))?;
    dates_ok(index.iter().map(|bar| bar.trade_date))?;
    let (mut stock, mut benchmark) = (Vec::new(), Vec::new());
    let (mut i, mut j) = (0, 0);
    while let (Some(a), Some(b)) = (bars.get(i), index.get(j)) {
        match a.trade_date.cmp(&b.trade_date) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => {
                if let (Some(x), Some(y)) = (stock_return(a), daily(b.close, b.pre_close)) {
                    stock.push(x);
                    benchmark.push(y);
                }
                i += 1;
                j += 1;
            }
        }
    }
    (!stock.is_empty()).then_some((stock, benchmark))
}

/// 最近 window 个非停牌、成交额非负的交易日均额，按 Money 最小单位四舍五入。
pub fn avg_amount(bars: &[HistoryBar], window: usize) -> Option<Money> {
    dates_ok(bars.iter().map(|bar| bar.trade_date))?;
    if window == 0 || window > bars.len() {
        return None;
    }
    let mut currency_scale = None;
    let mut sum = 0_i128;
    let mut amounts = bars.iter().rev().filter(|bar| {
        bar.trade_status == TradeStatus::Trading && !bar.amount.is_none() && bar.amount.raw() >= 0
    });
    for _ in 0..window {
        let bar = amounts.next()?;
        let cs = (bar.amount.currency, bar.amount.scale);
        match currency_scale {
            None => currency_scale = Some(cs),
            Some(prev) if prev != cs => return None,
            Some(_) => {}
        }
        sum = sum.checked_add(i128::from(bar.amount.raw()))?;
    }
    let (currency, scale) = currency_scale?;
    let count = window as i128;
    let rounded = sum.checked_add(count / 2)? / count;
    i64::try_from(rounded)
        .ok()
        .map(|raw| Money::from_raw(raw, currency, scale))
}

/// 有效收盘相对截至当日最高有效收盘的回撤，首项为零，下跌为负。
pub fn rolling_drawdown(bars: &[HistoryBar]) -> Option<Vec<f64>> {
    dates_ok(bars.iter().map(|bar| bar.trade_date))?;
    let mut peak = 0;
    let mut result = Vec::new();
    for bar in bars {
        let close = bar.close.raw();
        if bar.trade_status == TradeStatus::Trading && close > 0 {
            peak = peak.max(close);
            result.push((close - peak) as f64 / peak as f64);
        }
    }
    (!result.is_empty()).then_some(result)
}

fn finite(value: f64) -> Option<f64> {
    value.is_finite().then_some(value)
}

// Compensate cancellation when a large observation leaves a sliding window.
#[derive(Default)]
struct Sum {
    value: f64,
    correction: f64,
}
impl Sum {
    fn add(&mut self, x: f64) -> Option<()> {
        let next = finite(self.value + x)?;
        let residual = if self.value.abs() >= x.abs() {
            (self.value - next) + x
        } else {
            (x - next) + self.value
        };
        self.correction = finite(self.correction + residual)?;
        self.value = next;
        Some(())
    }

    fn total(&self) -> Option<f64> {
        finite(self.value + self.correction)
    }
}

/// 每个完整窗口的简单均值，输出长度为 n−window+1。
pub fn rolling_sma(values: &[f64], window: usize) -> Option<Vec<f64>> {
    if window == 0 || window > values.len() {
        return None;
    }
    let mut sum = Sum::default();
    let mut result = Vec::with_capacity(values.len() - window + 1);
    for (i, &value) in values.iter().enumerate() {
        if i >= window {
            sum.add(-values[i - window])?;
        }
        sum.add(value)?;
        if i + 1 >= window {
            result.push(sum.total()? / window as f64);
        }
    }
    Some(result)
}

// Retain the reference point separately so subtracting a large mean does not
// erase small differences between observations.
struct Center {
    first: f64,
    offset: f64,
}

impl Center {
    fn new(mut values: impl ExactSizeIterator<Item = f64>) -> Option<Self> {
        let count = values.len();
        if count < 2 {
            return None;
        }
        let first = finite(values.next()?)?;
        let mut sum = Sum::default();
        for value in values {
            sum.add(value - first)?;
        }
        Some(Self {
            first,
            offset: sum.total()? / count as f64,
        })
    }

    fn deviation(&self, x: f64) -> f64 {
        (x - self.first) - self.offset
    }
}

fn squared_norm(values: &[f64]) -> Option<f64> {
    let center = Center::new(values.iter().copied())?;
    let sum: f64 = values.iter().map(|&x| center.deviation(x).powi(2)).sum();
    finite(sum).filter(|&s| s > 0.0)
}

/// 样本标准差乘以 √252。至少两项且方差非零。
pub fn realized_vol_annualized(rets: &[f64]) -> Option<f64> {
    let sum = squared_norm(rets)?;
    finite((sum / (rets.len() - 1) as f64).sqrt() * TRADING_DAYS.sqrt())
}

/// 非年化样本日收益率标准差（ddof=1）。跳过停牌及无效价格；有效收益不足 `min_obs`（须 >= 2）时返回 `None`。
pub fn daily_return_vol(bars: &[HistoryBar], min_obs: usize) -> Option<f64> {
    if min_obs < 2 {
        return None;
    }
    let rets = valid_returns(bars, min_obs)?;
    let sum = squared_norm(&rets)?;
    finite((sum / (rets.len() - 1) as f64).sqrt())
}

/// 基于无量纲日波动率切片计算反波动率目标权重（单位：万分比 `bps`，总和保证 `<= total_bps`）。
///
/// - 缺失或非正/非有限波动率使用同组有效值中位数回退（全部缺失时回退 `0.025`）；
/// - 波动率下限钳制为 `floor_sigma`；
/// - 原始权重相对均值截断至 `[clip_min, clip_max]` 后按向下取整（floor）归一化至 `total_bps`。
pub fn inv_vol_weights_bps(
    daily_vols: &[Option<f64>],
    total_bps: i32,
    clip_min: f64,
    clip_max: f64,
    floor_sigma: f64,
) -> Option<Vec<i32>> {
    if total_bps < 0
        || !clip_min.is_finite()
        || !clip_max.is_finite()
        || clip_min <= 0.0
        || clip_min > clip_max
        || !floor_sigma.is_finite()
        || floor_sigma <= 0.0
    {
        return None;
    }
    if daily_vols.is_empty() {
        return Some(Vec::new());
    }
    if total_bps == 0 {
        return Some(vec![0; daily_vols.len()]);
    }
    let mut valid: Vec<f64> = daily_vols
        .iter()
        .filter_map(|v| v.filter(|x| x.is_finite() && *x > 0.0))
        .collect();
    let fallback = if valid.is_empty() {
        0.025
    } else {
        valid.sort_unstable_by(f64::total_cmp);
        valid[valid.len() / 2]
    };
    let mut raw = Vec::with_capacity(daily_vols.len());
    let mut sum_raw = 0.0_f64;
    for v in daily_vols {
        let sigma = v
            .filter(|x| x.is_finite() && *x > 0.0)
            .unwrap_or(fallback)
            .max(floor_sigma);
        let w = finite(1.0 / sigma)?;
        sum_raw = finite(sum_raw + w)?;
        raw.push(w);
    }
    let mean_raw = sum_raw / raw.len() as f64;
    if mean_raw <= 0.0 || !mean_raw.is_finite() {
        return None;
    }
    let mut clipped = Vec::with_capacity(raw.len());
    let mut sum_clipped = 0.0_f64;
    for w in raw {
        let c = (w / mean_raw).clamp(clip_min, clip_max);
        sum_clipped = finite(sum_clipped + c)?;
        clipped.push(c);
    }
    if sum_clipped <= 0.0 || !sum_clipped.is_finite() {
        return None;
    }
    let total_f = total_bps as f64;
    Some(
        clipped
            .into_iter()
            .map(|c| (total_f * (c / sum_clipped)).floor().max(0.0) as i32)
            .collect(),
    )
}

/// 以零为目标，负收益平方和除以 n−1 后开方并乘 √252。
/// 原序列为常数时返回 None，非常数且无负收益时返回零。
pub fn downside_vol_annualized(rets: &[f64]) -> Option<f64> {
    squared_norm(rets)?;
    let sum: f64 = rets.iter().map(|&x| x.min(0.0).powi(2)).sum();
    finite((sum / (rets.len() - 1) as f64).sqrt() * TRADING_DAYS.sqrt())
}

/// 对传入的等长窗口计算协方差与基准方差的比值。两列均须有波动。
pub fn rolling_beta(stock: &[f64], bench: &[f64], min_obs: usize) -> Option<f64> {
    if min_obs == 0 || stock.len() < min_obs || stock.len() != bench.len() {
        return None;
    }
    let a = Center::new(stock.iter().copied())?;
    let b = Center::new(bench.iter().copied())?;
    let (mut xx, mut xy, mut yy) = (0.0, 0.0, 0.0);
    for (&s, &r) in stock.iter().zip(bench) {
        let (x, y) = (a.deviation(s), b.deviation(r));
        xx += x * x;
        xy += x * y;
        yy += y * y;
    }
    if finite(xx)? <= 0.0 || finite(yy)? <= 0.0 {
        return None;
    }
    finite(xy / yy)
}

/// 在升序副本的 q(n−1) 位置线性插值，q 取闭区间 [0,1]。
pub fn quantile(values: &[f64], q: f64) -> Option<f64> {
    if values.is_empty() || !(0.0..=1.0).contains(&q) || !values.iter().all(|x| x.is_finite()) {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable_by(f64::total_cmp);
    let pos = q * (sorted.len() - 1) as f64;
    let low = *sorted.get(pos.floor() as usize)?;
    let high = *sorted.get(pos.ceil() as usize)?;
    finite(low * (1.0 - pos.fract()) + high * pos.fract())
}

/// 按日期行、资产列计算样本协方差，非对角项乘 (1−alpha)。
/// 至少两行，1 至 100 列，拒绝零方差列和 [0,1] 以外的收缩系数。
pub fn shrunk_cov(matrix: &[impl AsRef<[f64]>], alpha: f64) -> Option<Vec<Vec<f64>>> {
    let n = matrix.first()?.as_ref().len();
    if matrix.len() < 2
        || !(1..=100).contains(&n)
        || !(0.0..=1.0).contains(&alpha)
        || matrix.iter().any(|row| row.as_ref().len() != n)
    {
        return None;
    }
    let centers: Vec<_> = (0..n)
        .map(|i| Center::new(matrix.iter().map(|row| row.as_ref()[i])))
        .collect::<Option<_>>()?;
    let mut cov = vec![vec![0.0; n]; n];
    let mut delta = vec![0.0; n];
    for row in matrix {
        for ((d, c), &x) in delta.iter_mut().zip(&centers).zip(row.as_ref()) {
            *d = c.deviation(x);
        }
        for (i, &x) in delta.iter().enumerate() {
            for (slot, &y) in cov[i].iter_mut().zip(&delta[..=i]) {
                *slot += x * y;
            }
        }
    }
    let denominator = (matrix.len() - 1) as f64;
    for i in 0..n {
        cov[i][i] = finite(cov[i][i])? / denominator;
        if cov[i][i] <= 0.0 {
            return None;
        }
        for j in 0..i {
            let value = finite(cov[i][j])? / denominator * (1.0 - alpha);
            cov[i][j] = value;
            cov[j][i] = value;
        }
    }
    Some(cov)
}

/// 影子账本归因指标（全部无量纲浮点运算集中于 `stats.rs`）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookAttributionMetrics {
    pub bars: usize,
    pub total_return: f64,
    pub ann_return: f64,
    pub ann_volatility: f64,
    pub sharpe: f64,
    pub max_drawdown: f64,
}

/// 从定点 `1e-8` 收益率序列计算影子账本绩效指标。
pub fn compute_book_attribution_fixed(
    bar_returns_e8: &[i64],
    periods_per_year: f64,
) -> BookAttributionMetrics {
    let n = bar_returns_e8.len();
    if n == 0 || !periods_per_year.is_finite() || periods_per_year <= 0.0 {
        return BookAttributionMetrics {
            bars: n,
            total_return: 0.0,
            ann_return: 0.0,
            ann_volatility: 0.0,
            sharpe: 0.0,
            max_drawdown: 0.0,
        };
    }
    let scale = 100_000_000.0;
    let mut equity = 1.0;
    let mut peak = 1.0;
    let mut max_dd = 0.0;
    let mut sum = 0.0;
    let mut returns = Vec::with_capacity(n);
    for &raw in bar_returns_e8 {
        let r = raw as f64 / scale;
        returns.push(r);
        sum += r;
        equity *= 1.0 + r;
        if equity > peak {
            peak = equity;
        }
        if peak > 0.0 {
            let dd = (peak - equity) / peak;
            if dd > max_dd {
                max_dd = dd;
            }
        }
    }
    let total_return = equity - 1.0;
    let mean = sum / n as f64;
    let ann_return = mean * periods_per_year;
    let ann_volatility = if n >= 2 {
        let var = returns
            .iter()
            .map(|&r| {
                let d = r - mean;
                d * d
            })
            .sum::<f64>()
            / (n - 1) as f64;
        var.max(0.0).sqrt() * periods_per_year.sqrt()
    } else {
        0.0
    };
    let sharpe = if ann_volatility > 0.0 {
        ann_return / ann_volatility
    } else {
        0.0
    };
    BookAttributionMetrics {
        bars: n,
        total_return,
        ann_return,
        ann_volatility,
        sharpe,
        max_drawdown: max_dd,
    }
}

/// 计算多本影子账本定点 `1e-8` 收益率序列之间的两两 Pearson 相关系数矩阵。
pub fn return_correlation_matrix_fixed(series_e8: &[&[i64]]) -> Vec<Vec<f64>> {
    let m = series_e8.len();
    let mut matrix = vec![vec![0.0; m]; m];
    let scale = 100_000_000.0;
    for i in 0..m {
        matrix[i][i] = 1.0;
        for j in (i + 1)..m {
            let len = series_e8[i].len().min(series_e8[j].len());
            if len < 2 {
                continue;
            }
            let mut sum_x = 0.0;
            let mut sum_y = 0.0;
            for k in 0..len {
                sum_x += series_e8[i][k] as f64 / scale;
                sum_y += series_e8[j][k] as f64 / scale;
            }
            let mx = sum_x / len as f64;
            let my = sum_y / len as f64;
            let mut cov = 0.0;
            let mut vx = 0.0;
            let mut vy = 0.0;
            for k in 0..len {
                let dx = series_e8[i][k] as f64 / scale - mx;
                let dy = series_e8[j][k] as f64 / scale - my;
                cov += dx * dy;
                vx += dx * dx;
                vy += dy * dy;
            }
            let denom = (vx * vy).sqrt();
            let corr = if denom > 0.0 {
                (cov / denom).clamp(-1.0, 1.0)
            } else {
                0.0
            };
            matrix[i][j] = corr;
            matrix[j][i] = corr;
        }
    }
    matrix
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DATE_NONE, MONEY_NONE, PRICE_NONE, Qty, Symbol};

    fn bar(date: i32, close: i64) -> HistoryBar {
        HistoryBar {
            trade_date: DateInt(date),
            time_ms: 0,
            pre_close: Price::cny_raw(100),
            open: Price::cny_raw(100),
            high: Price::cny_raw(100.max(close)),
            low: Price::cny_raw(100.min(close)),
            close: Price::cny_raw(close),
            volume: Qty::shares(1),
            amount: Money::cny_raw(10 + i64::from(date)),
            trade_status: TradeStatus::Trading,
            unit_nav: Price::cny_raw(PRICE_NONE),
        }
    }

    fn index(date: i32, close: i64) -> IndexBarView {
        IndexBarView {
            symbol: Symbol::from_str("000300.SH"),
            trade_date: DateInt(date),
            pre_close: Price::cny_raw(200),
            open: Price::cny_raw(200),
            high: Price::cny_raw(200.max(close)),
            low: Price::cny_raw(200.min(close)),
            close: Price::cny_raw(close),
            volume: Qty::shares(1),
            amount: Money::cny_raw(100),
        }
    }

    fn near(actual: f64, expected: f64) {
        assert!((actual - expected).abs() <= 1e-12, "{actual} != {expected}");
    }

    #[test]
    fn inner_join_uses_each_bars_own_previous_close() {
        let suspended = HistoryBar {
            trade_status: TradeStatus::Suspended,
            ..bar(2, 500)
        };
        let bars = [
            bar(1, 110),
            suspended,
            bar(4, 90),
            bar(5, 0),
            bar(6, 120),
            bar(7, 90),
        ];
        let bench = [
            index(1, 220),
            index(2, 210),
            index(3, 200),
            index(4, 180),
            index(5, 100),
            index(7, PRICE_NONE),
        ];
        let (s, b) = aligned_returns(&bars, &bench).unwrap();
        assert_eq!(s.len(), 2);
        assert_eq!(s, b);
        near(s[0], 0.1);
        near(s[1], -0.1);
        near(rolling_beta(&s, &b, 2).unwrap(), 1.0);
        assert_eq!(valid_returns(&bars, 4).unwrap().len(), 4);
        assert!(valid_returns(&bars, 5).is_none());
        assert!(valid_returns(&bars, 0).is_none());
        assert!(aligned_returns(&bars, &[index(3, 100)]).is_none());
        assert!(aligned_returns(&bars, &[index(1, 200), index(1, 300)]).is_none());
        assert!(
            valid_returns(
                &[HistoryBar {
                    pre_close: Price::cny_raw(0),
                    ..bar(1, 10)
                }],
                1
            )
            .is_none()
        );
        assert!(valid_returns(&[bar(1, PRICE_NONE)], 1).is_none());
        assert!(valid_returns(&[bar(2, 100), bar(1, 100)], 1).is_none());
        assert!(rolling_drawdown(&[bar(DATE_NONE, 100)]).is_none());
    }

    #[test]
    fn amounts_stay_fixed_point_and_drawdowns_follow_the_peak() {
        let bars = [
            bar(1, 10),
            HistoryBar {
                trade_status: TradeStatus::Suspended,
                amount: Money::cny_raw(999),
                ..bar(2, 500)
            },
            HistoryBar {
                amount: Money::cny_raw(12),
                ..bar(3, 8)
            },
            HistoryBar {
                amount: Money::cny_raw(13),
                ..bar(4, 12)
            },
            HistoryBar {
                amount: Money::cny_raw(MONEY_NONE),
                ..bar(5, 0)
            },
        ];
        assert_eq!(avg_amount(&bars, 2), Some(Money::cny_raw(13)));
        assert_eq!(avg_amount(&bars, 4), None);
        assert_eq!(avg_amount(&bars, 0), None);
        let large = |d| HistoryBar {
            amount: Money::cny_raw(i64::MAX),
            ..bar(d, 100)
        };
        assert_eq!(
            avg_amount(&[large(1), large(2)], 2),
            Some(Money::cny_raw(i64::MAX))
        );
        let drawdown = rolling_drawdown(&bars).unwrap();
        assert_eq!(drawdown.len(), 3);
        near(drawdown[0], 0.0);
        near(drawdown[1], -0.2);
        near(drawdown[2], 0.0);
    }

    #[test]
    fn rolling_mean_and_quantile_cover_endpoints_and_cancellation() {
        assert_eq!(
            rolling_sma(&[1., 2., 3., 4.], 2).unwrap(),
            vec![1.5, 2.5, 3.5]
        );
        near(rolling_sma(&[1e20, 1., 3.], 2).unwrap()[1], 2.);
        assert!(rolling_sma(&[1.], usize::MAX).is_none());
        assert!(rolling_sma(&[1.], 0).is_none());
        let values = [3., 1.];
        for (q, y) in [(0., 1.), (0.25, 1.5), (0.5, 2.), (1., 3.)] {
            near(quantile(&values, q).unwrap(), y);
        }
        near(values[0], 3.);
        near(quantile(&[2.], 0.5).unwrap(), 2.);
        assert!(quantile(&[], 0.5).is_none());
        assert!(quantile(&values, 1.1).is_none());
        assert!(quantile(&values, -0.1).is_none());
    }

    #[test]
    fn sample_risk_uses_252_days_and_centered_moments() {
        let r = [0.1, -0.1];
        near(realized_vol_annualized(&r).unwrap(), 2.244994432064365);
        near(downside_vol_annualized(&r).unwrap(), 1.5874507866387546);
        near(downside_vol_annualized(&[0.1, 0.2]).unwrap(), 0.);
        near(rolling_beta(&[1., 3., 5.], &[1., 2., 3.], 2).unwrap(), 2.);
        let large = [1., 2., 3., 4.].map(|v| 1e12 + v);
        near(realized_vol_annualized(&large).unwrap(), 420_f64.sqrt());
        for invalid in [&[][..], &[1.], &[2., 2.]] {
            assert!(realized_vol_annualized(invalid).is_none());
            assert!(downside_vol_annualized(invalid).is_none());
            assert!(rolling_beta(invalid, &r, 1).is_none());
            assert!(rolling_beta(&r, invalid, 1).is_none());
        }
        assert!(rolling_beta(&r, &r, 0).is_none());
        assert!(rolling_beta(&r, &r, 3).is_none());
    }

    #[test]
    fn diagonal_shrinkage_bounds_and_shape() {
        let matrix = [[1., 2.], [2., 4.], [3., 6.]];
        for (alpha, expected) in [(0., 2.), (0.25, 1.5), (1., 0.)] {
            let cov = shrunk_cov(&matrix, alpha).unwrap();
            near(cov[0][0], 1.);
            near(cov[1][1], 4.);
            near(cov[0][1], expected);
            near(cov[1][0], expected);
        }
        assert!(shrunk_cov(&[vec![1.; 100], vec![2.; 100]], 1.).is_some());
        assert!(shrunk_cov(&[vec![1.; 101], vec![2.; 101]], 0.).is_none());
        assert!(shrunk_cov(&[vec![1.], vec![2., 3.]], 0.).is_none());
        assert!(shrunk_cov(&[[1., 2.], [1., 3.]], 0.).is_none());
        assert!(shrunk_cov(&matrix[..1], 0.).is_none());
        assert!(shrunk_cov(&matrix, 1.1).is_none());
        assert!(shrunk_cov(&matrix, -0.1).is_none());
    }

    #[test]
    fn rejects_nonfinite_inputs_and_overflow() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let values = [bad, 2., 3.];
            assert!(rolling_sma(&values, 1).is_none());
            assert!(realized_vol_annualized(&values).is_none());
            assert!(downside_vol_annualized(&values).is_none());
            assert!(rolling_beta(&values, &[1., 2., 3.], 2).is_none());
            assert!(quantile(&values, 0.5).is_none());
            assert!(quantile(&[1., 2.], bad).is_none());
            assert!(shrunk_cov(&[[bad], [1.]], 0.).is_none());
            assert!(shrunk_cov(&[[0.], [1.]], bad).is_none());
        }
        assert!(rolling_sma(&[f64::MAX; 2], 2).is_none());
        assert!(realized_vol_annualized(&[f64::MAX, -f64::MAX]).is_none());
    }

    #[test]
    fn inv_vol_weights_and_daily_return_vol_cover_fallbacks_and_bounds() {
        let vols = [Some(0.01), Some(0.02), Some(0.04), None];
        let w = inv_vol_weights_bps(&vols, 9_000, 0.5, 1.5, 0.005).unwrap();
        assert_eq!(w.len(), 4);
        assert!(w[0] > w[1]);
        assert!(w[1] > w[2]);
        assert_eq!(w[1], w[3]); // Median fallback matches 0.02.
        assert!(w.iter().sum::<i32>() <= 9_000);
        assert!(w.iter().sum::<i32>() >= 8_996);

        // Clip bounds clamp extreme low vol / high vol.
        let extreme = [Some(0.0001), Some(0.50), Some(0.50), Some(0.50)];
        let wc = inv_vol_weights_bps(&extreme, 10_000, 0.5, 1.5, 0.005).unwrap();
        assert!(wc[0] > wc[1]);
        assert!(wc[0] <= 5_000);
        assert!(wc.iter().sum::<i32>() <= 10_000);

        // All missing -> equal weights via 0.025 fallback.
        let missing = [None, None, None];
        let wm = inv_vol_weights_bps(&missing, 9_000, 0.5, 1.5, 0.005).unwrap();
        assert_eq!(wm, vec![3_000, 3_000, 3_000]);

        assert_eq!(
            inv_vol_weights_bps(&[], 9_000, 0.5, 1.5, 0.005),
            Some(vec![])
        );
        assert_eq!(
            inv_vol_weights_bps(&missing, 0, 0.5, 1.5, 0.005),
            Some(vec![0, 0, 0])
        );
        assert!(inv_vol_weights_bps(&missing, -1, 0.5, 1.5, 0.005).is_none());
        assert!(inv_vol_weights_bps(&missing, 100, 1.5, 0.5, 0.005).is_none());
        assert!(inv_vol_weights_bps(&missing, 100, 0.5, 1.5, 0.0).is_none());
        assert!(inv_vol_weights_bps(&missing, 100, f64::NAN, 1.5, 0.005).is_none());

        let bars = [bar(1, 102), bar(2, 98), bar(3, 103), bar(4, 99)];
        let dv = daily_return_vol(&bars, 3).unwrap();
        let ann = realized_vol_annualized(&valid_returns(&bars, 3).unwrap()).unwrap();
        near(dv * TRADING_DAYS.sqrt(), ann);
        assert!(daily_return_vol(&bars, 1).is_none());
        assert!(daily_return_vol(&bars, 10).is_none());
    }
}
