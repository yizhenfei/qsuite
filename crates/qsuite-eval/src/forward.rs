use crate::{sim::period_return, universe::Sample};
use qsuite_factor::RankSorter;
use std::sync::OnceLock;

const LIMIT_BYTES: usize = 80 * 1024 * 1024;

struct Day {
    returns: Box<[f64]>,
    order: Box<[u16]>,
}

pub(crate) struct ForwardReturns {
    days: Vec<OnceLock<Day>>,
    history: Box<[(usize, usize, usize)]>,
    pub(crate) horizon: usize,
    pub(crate) bytes: usize,
}

impl ForwardReturns {
    pub(crate) fn new(
        price_days: usize,
        cols: usize,
        horizon: usize,
        initial: &[Option<(usize, usize)>],
    ) -> Option<Self> {
        if cols == 0 || cols > usize::from(u16::MAX) || horizon == 0 || horizon >= price_days {
            return None;
        }
        let count = (price_days - 1) / horizon;
        let bytes = cols
            .checked_mul(size_of::<f64>() + size_of::<u16>())?
            .checked_add(size_of::<OnceLock<Day>>())?
            .checked_mul(count)?
            .checked_add(
                initial
                    .len()
                    .checked_mul(size_of::<(usize, usize, usize)>())?,
            )?;
        if bytes > LIMIT_BYTES {
            return None;
        }
        let mut history: Vec<_> = initial
            .iter()
            .enumerate()
            .filter_map(|(col, &entry)| entry.map(|(source, first)| (col, source, first)))
            .collect();
        history.sort_unstable_by_key(|&(_, _, first)| std::cmp::Reverse(first));
        Some(Self {
            days: (0..count).map(|_| OnceLock::new()).collect(),
            history: history.into_boxed_slice(),
            horizon,
            bytes,
        })
    }

    pub(crate) fn row(
        &self,
        sample: &Sample<'_>,
        t: usize,
        returns: &mut [f64],
        sorter: &mut RankSorter,
    ) -> (&[u16], bool) {
        debug_assert!(t.is_multiple_of(self.horizon));
        let mut built = false;
        let day = self.days[t / self.horizon].get_or_init(|| {
            built = true;
            let values: Box<[_]> = sample.prices[t]
                .iter()
                .zip(&sample.prices[t + self.horizon])
                .map(|(&a, &b)| period_return(a, b).unwrap_or(f64::NAN))
                .collect();
            let mut order: Vec<_> = (0..values.len())
                .filter(|&col| {
                    let f = sample.limits[t][col];
                    !f.up() && !f.suspended() && !f.delisted() && values[col].is_finite()
                })
                .collect();
            sorter.sort(&values, &mut order);
            Day {
                returns: values,
                order: order.into_iter().map(|i| i as u16).collect(),
            }
        });
        self.copy_returns(day, sample, t, returns);
        (&day.order, built)
    }

    pub(crate) fn copy_prepared_returns(&self, sample: &Sample<'_>, t: usize, returns: &mut [f64]) {
        let day = self.days[t / self.horizon]
            .get()
            .expect("IC day already evaluated");
        self.copy_returns(day, sample, t, returns);
    }

    fn copy_returns(&self, day: &Day, sample: &Sample<'_>, t: usize, returns: &mut [f64]) {
        returns.copy_from_slice(&day.returns);
        // Since horizon >= 1, masking t < first covers both price(t) and price(t + h).
        // day.order stays a superset.
        for &(col, source, first) in &self.history {
            if t >= first {
                break;
            }
            if source < sample.load_row {
                returns[col] = f64::NAN;
            }
        }
    }
}
