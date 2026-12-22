use super::{MAX_WEIGHT_BPS, PortfolioReadContext};
use crate::context::StrategyResult;
use crate::stats;
use crate::types::{AdjustMode, Symbol};
use std::collections::{BTreeMap, BTreeSet};

const DEFAULT_INV_VOL_LOOKBACK: usize = 21;
const DEFAULT_INV_VOL_MIN_OBS: usize = 10;
const DEFAULT_CLIP_MIN: f64 = 0.5;
const DEFAULT_CLIP_MAX: f64 = 1.5;
const DEFAULT_FLOOR_SIGMA: f64 = 0.005;

/// 反波动率权重分配配置。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct InvVolConfig {
    pub lookback: usize,
    pub min_obs: usize,
    pub clip_min: f64,
    pub clip_max: f64,
    pub floor_sigma: f64,
}

impl Default for InvVolConfig {
    fn default() -> Self {
        Self {
            lookback: DEFAULT_INV_VOL_LOOKBACK,
            min_obs: DEFAULT_INV_VOL_MIN_OBS,
            clip_min: DEFAULT_CLIP_MIN,
            clip_max: DEFAULT_CLIP_MAX,
            floor_sigma: DEFAULT_FLOOR_SIGMA,
        }
    }
}

/// 组合权重分配器。
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WeightAllocator {
    /// 等权整数向下取整分配。
    Equal,
    /// 反波动率配权（缺失回退同袖中位数，相对均值截断 `[clip_min, clip_max]`）。
    InvVol(InvVolConfig),
}

impl WeightAllocator {
    pub const fn equal() -> Self {
        Self::Equal
    }

    pub fn inv_vol(lookback: usize) -> Self {
        Self::InvVol(InvVolConfig {
            lookback,
            ..InvVolConfig::default()
        })
    }

    /// 为指定标的集合分配目标权重（单位：bps），总权重保证 `<= avail_bps`。
    pub fn allocate_bps(
        &self,
        ctx: &(impl PortfolioReadContext + ?Sized),
        symbols: &[Symbol],
        avail_bps: i32,
    ) -> StrategyResult<BTreeMap<Symbol, i32>> {
        if !(0..=MAX_WEIGHT_BPS).contains(&avail_bps) {
            return Err(format!(
                "avail_bps {avail_bps} outside 0..={MAX_WEIGHT_BPS}"
            ));
        }
        let mut seen = BTreeSet::new();
        let unique: Vec<Symbol> = symbols
            .iter()
            .copied()
            .filter(|s| seen.insert(*s))
            .collect();
        let mut weights = BTreeMap::new();
        if unique.is_empty() || avail_bps == 0 {
            return Ok(weights);
        }
        match *self {
            Self::Equal => {
                let per_bps = avail_bps / unique.len() as i32;
                if per_bps > 0 {
                    for sym in unique {
                        weights.insert(sym, per_bps);
                    }
                }
            }
            Self::InvVol(cfg) => {
                if cfg.lookback < 2 || cfg.min_obs < 2 || cfg.min_obs > cfg.lookback {
                    return Err(format!(
                        "invalid InvVolConfig: lookback={}, min_obs={}",
                        cfg.lookback, cfg.min_obs
                    ));
                }
                let c = ctx.as_portfolio_reader();
                let vols: Vec<Option<f64>> = unique
                    .iter()
                    .map(|&sym| {
                        let bars = c.history(sym, cfg.lookback, AdjustMode::Forward);
                        stats::daily_return_vol(bars, cfg.min_obs)
                    })
                    .collect();
                let allocated = stats::inv_vol_weights_bps(
                    &vols,
                    avail_bps,
                    cfg.clip_min,
                    cfg.clip_max,
                    cfg.floor_sigma,
                )
                .ok_or_else(|| "invalid inverse-volatility allocator configuration".to_owned())?;
                for (sym, bps) in unique.into_iter().zip(allocated) {
                    if bps > 0 {
                        weights.insert(sym, bps);
                    }
                }
            }
        }
        Ok(weights)
    }
}

/// 多袖权重合并结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergedWeights {
    pub weights_bps: BTreeMap<Symbol, i32>,
    pub total_bps: i32,
    pub overlap_count: usize,
    pub scaled_down: bool,
}

/// 合并多个子袖权重表，精确统计跨袖重叠标的数量并在超限时按比例整数向下缩放。
pub fn merge_sleeves(
    sleeves: &[&BTreeMap<Symbol, i32>],
    max_total_bps: i32,
) -> StrategyResult<MergedWeights> {
    if !(0..=MAX_WEIGHT_BPS).contains(&max_total_bps) {
        return Err(format!(
            "max_total_bps {max_total_bps} outside 0..={MAX_WEIGHT_BPS}"
        ));
    }
    let mut sums: BTreeMap<Symbol, i64> = BTreeMap::new();
    let mut hits: BTreeMap<Symbol, usize> = BTreeMap::new();
    let mut raw_total: i64 = 0;

    for sleeve in sleeves {
        let mut seen_in_sleeve = BTreeSet::new();
        for (&sym, &w) in *sleeve {
            if w < 0 {
                return Err(format!("negative sleeve weight for {sym}: {w} bps"));
            }
            if w == 0 {
                continue;
            }
            let entry = sums.entry(sym).or_insert(0);
            *entry = entry
                .checked_add(i64::from(w))
                .ok_or_else(|| "sleeve weight overflow".to_owned())?;
            raw_total = raw_total
                .checked_add(i64::from(w))
                .ok_or_else(|| "sleeve total weight overflow".to_owned())?;
            if seen_in_sleeve.insert(sym) {
                *hits.entry(sym).or_insert(0) += 1;
            }
        }
    }

    let overlap_count = hits.values().filter(|&&c| c >= 2).count();
    let cap = i64::from(max_total_bps);
    let scaled_down = raw_total > cap && raw_total > 0;
    let mut weights_bps = BTreeMap::new();
    let mut total_bps: i32 = 0;
    for (sym, sum) in sums {
        let eff = if scaled_down {
            ((i128::from(sum) * i128::from(cap)) / i128::from(raw_total)) as i32
        } else {
            sum as i32
        };
        if eff > 0 {
            weights_bps.insert(sym, eff);
            total_bps += eff;
        }
    }

    Ok(MergedWeights {
        weights_bps,
        total_bps,
        overlap_count,
        scaled_down,
    })
}

/// 合并「错峰股票权重」与「非错峰避险 ETF 权重」，强校验无标的交集且总预算不越界。
pub fn merge_equity_and_etf(
    stock_weights: &BTreeMap<Symbol, i32>,
    etf_weights: &BTreeMap<Symbol, i32>,
    locked_bps: i32,
    max_total_weight_bps: i32,
) -> StrategyResult<BTreeMap<Symbol, i32>> {
    if locked_bps < 0 {
        return Err(format!("negative locked_bps: {locked_bps}"));
    }
    if !(1..=MAX_WEIGHT_BPS).contains(&max_total_weight_bps) {
        return Err(format!(
            "max_total_weight_bps {max_total_weight_bps} outside 1..={MAX_WEIGHT_BPS}"
        ));
    }
    let mut combined = BTreeMap::new();
    let mut stock_sum: i64 = 0;
    for (&sym, &w) in stock_weights {
        if w < 0 {
            return Err(format!("negative stock weight for {sym}: {w} bps"));
        }
        if w > 0 {
            stock_sum = stock_sum
                .checked_add(i64::from(w))
                .ok_or_else(|| "stock weight sum overflow".to_owned())?;
            combined.insert(sym, w);
        }
    }
    let mut etf_sum: i64 = 0;
    for (&sym, &w) in etf_weights {
        if w < 0 {
            return Err(format!("negative etf weight for {sym}: {w} bps"));
        }
        if w > 0 {
            if combined.contains_key(&sym) {
                return Err(format!(
                    "symbol {sym} appears in both stock_weights and etf_weights"
                ));
            }
            etf_sum = etf_sum
                .checked_add(i64::from(w))
                .ok_or_else(|| "etf weight sum overflow".to_owned())?;
            combined.insert(sym, w);
        }
    }
    let total = stock_sum
        .checked_add(etf_sum)
        .and_then(|s| s.checked_add(i64::from(locked_bps)))
        .ok_or_else(|| "combined weight budget overflow".to_owned())?;
    if total > i64::from(max_total_weight_bps) {
        return Err(format!(
            "stock ({stock_sum}) + etf ({etf_sum}) + locked ({locked_bps}) = {total} bps exceeds max_total_weight_bps ({max_total_weight_bps})"
        ));
    }
    Ok(combined)
}

/// 有符号多袖权重净额轧差合并（支持多空双向净额抵消与总敞口比例封顶）。
///
/// `books` 每项为 `(book_weights_bps, sleeve_weight_bps)`，先按
/// `sum_k (w_ik * sleeve_bps_k) / 10_000` 在 `i128` 精确轧差并剔除 `0`，
/// 若提供 `max_gross_bps` 且 `sum(|w_i|) > max_gross_bps`，按比例整数向零缩减。
pub fn merge_weight_books_bps(
    books: &[(&BTreeMap<Symbol, i32>, i32)],
    max_gross_bps: Option<i32>,
) -> StrategyResult<BTreeMap<Symbol, i32>> {
    if let Some(cap) = max_gross_bps
        && cap < 0
    {
        return Err(format!("negative max_gross_bps: {cap}"));
    }
    let mut sums: BTreeMap<Symbol, i128> = BTreeMap::new();
    for &(weights, sleeve_bps) in books {
        if sleeve_bps < 0 {
            return Err(format!("negative sleeve weight: {sleeve_bps} bps"));
        }
        if sleeve_bps == 0 {
            continue;
        }
        for (&sym, &w) in weights {
            if w == 0 {
                continue;
            }
            let contrib = i128::from(w)
                .checked_mul(i128::from(sleeve_bps))
                .ok_or_else(|| "signed sleeve weight overflow".to_owned())?;
            let entry = sums.entry(sym).or_insert(0);
            *entry = entry
                .checked_add(contrib)
                .ok_or_else(|| "signed sleeve sum overflow".to_owned())?;
        }
    }
    let mut netted: BTreeMap<Symbol, i32> = BTreeMap::new();
    let mut gross: i128 = 0;
    for (sym, scaled_sum) in sums {
        let w = (scaled_sum / 10_000) as i32;
        if w != 0 {
            gross = gross
                .checked_add(i128::from(w).abs())
                .ok_or_else(|| "gross weight overflow".to_owned())?;
            netted.insert(sym, w);
        }
    }
    if let Some(cap) = max_gross_bps {
        let cap_i = i128::from(cap);
        if gross > cap_i && gross > 0 {
            if cap_i == 0 {
                return Ok(BTreeMap::new());
            }
            for w in netted.values_mut() {
                *w = ((i128::from(*w) * cap_i) / gross) as i32;
            }
            netted.retain(|_, w| *w != 0);
        }
    }
    Ok(netted)
}
