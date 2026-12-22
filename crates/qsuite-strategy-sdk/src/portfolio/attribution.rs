//! 零浮点影子账本归因跟踪器（内部以 `1e-8` 定点整数记录收益率，统计分析委托 `stats.rs`）。

use crate::stats::{
    BookAttributionMetrics, compute_book_attribution_fixed, return_correlation_matrix_fixed,
};
use crate::types::{Price, Symbol};
use std::collections::BTreeMap;

const RETURN_SCALE_E8: i128 = 100_000_000;
const BPS_SCALE: i128 = 10_000;

#[derive(Debug, Default)]
struct ShadowBookState {
    last_weights_bps: BTreeMap<Symbol, i32>,
    last_prices: BTreeMap<Symbol, Price>,
    returns_e8: Vec<i64>,
}

/// 影子账本归因汇总结果。
#[derive(Debug, Clone)]
pub struct AttributionSummary {
    pub names: Vec<String>,
    pub metrics: BTreeMap<String, BookAttributionMetrics>,
    pub correlation_matrix: Vec<Vec<f64>>,
}

/// 内存态零浮点多子账本影子归因跟踪器。
///
/// 每次调用 [`Self::record_bar`] 时，使用**上一 bar 末记录的权重**与 `(prev_px -> cur_px)`
/// 的价格变化严格因果地累计当期影子收益，杜绝前视偏差。
#[derive(Debug)]
pub struct BookAttributionTracker {
    periods_per_year: u32,
    books: BTreeMap<String, ShadowBookState>,
}

impl BookAttributionTracker {
    pub fn new(periods_per_year: u32) -> Self {
        Self {
            periods_per_year: periods_per_year.max(1),
            books: BTreeMap::new(),
        }
    }

    pub fn periods_per_year(&self) -> u32 {
        self.periods_per_year
    }

    pub fn record_bar(
        &mut self,
        book: &str,
        target_weights_bps: &BTreeMap<Symbol, i32>,
        prices: &BTreeMap<Symbol, Price>,
    ) {
        let state = self.books.entry(book.to_owned()).or_default();
        if !state.last_weights_bps.is_empty() {
            let mut bar_ret_e8: i128 = 0;
            for (&sym, &w_bps) in &state.last_weights_bps {
                if w_bps == 0 {
                    continue;
                }
                let (Some(&prev_px), Some(&cur_px)) =
                    (state.last_prices.get(&sym), prices.get(&sym))
                else {
                    continue;
                };
                if prev_px.is_none() || cur_px.is_none() || prev_px.currency != cur_px.currency {
                    continue;
                }
                let prev_raw = i128::from(prev_px.raw());
                if prev_raw <= 0 {
                    continue;
                }
                let scale = prev_px.scale.max(cur_px.scale);
                let (Ok(p0), Ok(p1)) = (prev_px.rescale(scale), cur_px.rescale(scale)) else {
                    continue;
                };
                let p0_raw = i128::from(p0.raw());
                if p0_raw <= 0 {
                    continue;
                }
                let delta = i128::from(p1.raw()).saturating_sub(p0_raw);
                // w_bps / 10_000 * delta / p0 * 1e8 = w_bps * delta * 10_000 / p0
                let contrib = i128::from(w_bps)
                    .saturating_mul(delta)
                    .saturating_mul(RETURN_SCALE_E8 / BPS_SCALE)
                    / p0_raw;
                bar_ret_e8 = bar_ret_e8.saturating_add(contrib);
            }
            let clamped = bar_ret_e8.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
            state.returns_e8.push(clamped);
        }
        state.last_weights_bps = target_weights_bps
            .iter()
            .filter(|&(_, &w)| w != 0)
            .map(|(&sym, &w)| (sym, w))
            .collect();
        for (&sym, &px) in prices {
            if !px.is_none() && px.raw() > 0 {
                state.last_prices.insert(sym, px);
            }
        }
    }

    pub fn book_returns_e8(&self, book: &str) -> Option<&[i64]> {
        self.books.get(book).map(|s| s.returns_e8.as_slice())
    }

    pub fn summary(&self) -> AttributionSummary {
        let names: Vec<String> = self.books.keys().cloned().collect();
        let series: Vec<&[i64]> = self
            .books
            .values()
            .map(|s| s.returns_e8.as_slice())
            .collect();
        let ppy = self.periods_per_year as f64;
        let mut metrics = BTreeMap::new();
        for (name, state) in &self.books {
            metrics.insert(
                name.clone(),
                compute_book_attribution_fixed(&state.returns_e8, ppy),
            );
        }
        let correlation_matrix = return_correlation_matrix_fixed(&series);
        AttributionSummary {
            names,
            metrics,
            correlation_matrix,
        }
    }
}
