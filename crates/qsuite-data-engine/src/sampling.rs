use super::{
    DataEngineError, DataView,
    panel::{Bars, visit},
};
use arrow_array::StringArray;
use qsuite_core::{Board, Decimal, RiskStatus, TradeStatus};
use qsuite_factor::{BuiltinField, fill_base_investable_row};
use qsuite_factor_types::combine::{PoolSummary, PredictScope, Sampling, Threshold};
use std::{collections::VecDeque, ops::Range};

#[derive(Default, Clone)]
struct AmountWindow(VecDeque<i64>);
impl AmountWindow {
    fn add(&mut self, value: i64) {
        if self.0.len() == 20 {
            self.0.pop_front();
        }
        self.0.push_back(value);
    }
    fn mean(&self) -> Option<Ratio> {
        (self.0.len() >= 10).then(|| {
            Ratio(
                self.0.iter().map(|&x| i128::from(x)).sum(),
                self.0.len() as i128,
            )
        })
    }
}

// 市值分母为 1，均额分母最多为 20，两个同类值的比较均在 i128 范围内。
#[derive(Clone, Copy)]
struct Ratio(i128, i128);
impl Ratio {
    fn cmp(&self, b: &Self) -> std::cmp::Ordering {
        (self.0 * b.1).cmp(&(b.0 * self.1))
    }
}
fn threshold(v: Option<Threshold>, unit: i64) -> Option<Ratio> {
    v.map(|t| Ratio((t.0 * Decimal::from(unit)).normalize().mantissa(), 1))
}
fn quantile(values: impl Iterator<Item = Ratio>, p: Option<Threshold>) -> Option<Ratio> {
    let p = p?.0;
    let mut values: Vec<_> = values.collect();
    if values.is_empty() {
        return None;
    }
    let k = (p.mantissa() * values.len() as i128 / 10_i128.pow(p.scale())) as usize;
    Some(*values.select_nth_unstable_by(k, Ratio::cmp).1)
}
fn meets(x: Option<Ratio>, limit: Option<Ratio>) -> bool {
    limit.is_none_or(|min| x.is_some_and(|v| v.cmp(&min).is_ge()))
}

pub struct SamplePool {
    pub policy: Sampling,
    pub members: Vec<bool>,
    scope_members: Option<Vec<bool>>,
    // 只有训练调用构造入场状态。预测没有可读的次日标签。
    entry: Option<Vec<bool>>,
    counts: Vec<(usize, usize)>,
    width: usize,
}
impl SamplePool {
    /// Relaxing scalar filters never relaxes the index constraint.
    pub fn reference(&self) -> Option<&[bool]> {
        if self.policy.rank_within_filtered {
            Some(&self.members)
        } else {
            self.scope_members.as_deref()
        }
    }

    pub fn predicts(&self, k: usize) -> bool {
        self.policy.predict_scope == PredictScope::All || self.members[k]
    }
    pub fn label(&self, k: usize) -> bool {
        self.members[k]
            && self
                .entry
                .as_ref()
                .is_none_or(|x| x.get(k + self.width) == Some(&true))
    }
    pub fn summary(
        &self,
        origin: usize,
        train: Range<usize>,
        valid: Option<Range<usize>>,
        usable: &[usize],
    ) -> PoolSummary {
        let mut stats = PoolSummary {
            days: 0,
            before: 0,
            after: 0,
            skipped_days: 0,
        };
        for day in train.chain(valid.into_iter().flatten()) {
            let (before, after) = self.counts[origin + day];
            stats.days += 1;
            stats.before += before;
            stats.after += after;
            stats.skipped_days += usize::from(usable[day] < 50);
        }
        stats
    }
}

impl DataView {
    pub fn sample_pool(
        &self,
        policy: Option<Sampling>,
        training: bool,
    ) -> Result<Option<SamplePool>, DataEngineError> {
        let start = if training {
            0
        } else {
            self.panel.eval_start_idx
        };
        self.sample_pool_from(policy, training, start)
    }

    /// Only model inputs need index history. Raw expression warmup may predate
    /// the index, and settlement bars after the last observation do not use it.
    pub fn sample_pool_from(
        &self,
        policy: Option<Sampling>,
        training: bool,
        first_model_row: usize,
    ) -> Result<Option<SamplePool>, DataEngineError> {
        let Some(policy) = policy else {
            return Ok(None);
        };
        policy
            .validate()
            .map_err(|e| DataEngineError::InvalidConfig(e.to_string()))?;
        let f = &policy.filter;
        let source = self.sample_source.as_ref().ok_or_else(|| {
            DataEngineError::DataError("sample_filter needs a market snapshot".into())
        })?;
        let snap = source.snapshot_for(Some(self.manifest_id.as_str()))?;
        let scope_members = policy
            .scope_universe
            .as_deref()
            .map(|scope| {
                let id = scope.parse().map_err(|_| {
                    DataEngineError::InvalidConfig(format!("invalid scope_universe {scope}"))
                })?;
                let end = if self.sim_context.is_some() {
                    self.panel.eval_start_idx + self.obs_dates().len()
                } else {
                    self.panel.rows()
                };
                if first_model_row > end || end > self.panel.rows() {
                    return Err(DataEngineError::InvalidConfig(
                        "invalid scope_universe observation range".into(),
                    ));
                }
                self.index_members(&snap, id, first_model_row..end)
            })
            .transpose()?;
        let ownership_mask = f.ownership_types.as_deref().map_or(0u8, |kinds| {
            kinds
                .iter()
                .fold(0u8, |acc, &k| acc | (1u8 << (k as u8 - 1)))
        });
        if ownership_mask != 0 && !snap.metadata.has_security_ownership {
            return Err(DataEngineError::DataError(
                "sample_filter.ownership_types requires security_ownership table in market snapshot".into(),
            ));
        }
        let panel = &self.panel;
        let dates = panel.cn_a_dates();
        let n = panel.securities.len();
        if !panel
            .loaded
            .numeric
            .get(&BuiltinField::AdjVolume)
            .is_some_and(|v| v.rows() == dates.len() && v.cols() == n)
        {
            return Err(DataEngineError::DataError(
                "sample_pool requires adj_volume column in market panel".into(),
            ));
        }
        let cells = n * dates.len();
        let amount = f.min_avg_amount_20d_wan.is_some() || f.min_avg_amount_pct.is_some();
        let capital = f.min_circ_cap_yi.is_some() || f.min_circ_cap_pct.is_some();
        let price = capital || f.min_price.is_some();
        let mut entry = (training && f.exclude_entry_limit_up).then(|| vec![false; cells]);
        let mut fields = Vec::new();
        if amount {
            fields.push("amount");
        }
        if price {
            fields.push("close");
        }
        if entry.is_some() {
            fields.extend(["high", "low", "has_price_limit", "limit_up"]);
        }
        let mut windows = vec![AmountWindow::default(); n];
        if amount && let Some(&first) = dates.first() {
            // 向前逐年读取，每个证券只保留最近 20 个非停牌日。首年也截断到面板起点之前。
            let calendar = snap.calendar.dates();
            let mut end = calendar.partition_point(|&d| d < first);
            while end > 0
                && panel.securities.iter().enumerate().any(|(i, s)| {
                    s.list_date <= calendar[end - 1]
                        && s.delist_date.is_none_or(|d| d > first)
                        && windows[i].0.len() < 20
                })
            {
                let start = calendar.partition_point(|d| d.year() < calendar[end - 1].year());
                let mut previous = vec![AmountWindow::default(); n];
                visit(
                    &snap.store,
                    &calendar[start..end],
                    &panel.securities,
                    &["amount", "trade_status"],
                    |batch, rows| {
                        let bars = Bars::new(batch)?;
                        let status = batch
                            .column_by_name("trade_status")
                            .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                            .ok_or_else(|| {
                                qsuite_store::StoreError::InvariantViolation(
                                    "missing trade status".into(),
                                )
                            })?;
                        for &(i, k) in rows {
                            if status.value(i).parse::<TradeStatus>()? == TradeStatus::Trading {
                                previous[k % n].add(bars.raw_amount(i));
                            }
                        }
                        Ok(())
                    },
                )?;
                for (dest, earlier) in windows.iter_mut().zip(previous) {
                    for x in earlier.0.into_iter().rev().take(20 - dest.0.len()) {
                        dest.0.push_front(x);
                    }
                }
                end = start;
            }
        }
        let cap_min = threshold(f.min_circ_cap_yi, 1_000_000_000_000);
        let amount_min = threshold(f.min_avg_amount_20d_wan, 100_000_000);
        let price_min = threshold(f.min_price, 10_000);
        let allowed_board: Vec<_> = panel
            .securities
            .iter()
            .map(|s| {
                !(f.exclude_star && s.board == Board::Star
                    || f.exclude_bj && s.security_id.to_string().ends_with(".BJ"))
            })
            .collect();
        let mut members = vec![false; cells];
        let mut counts = Vec::new();
        let mut start = 0;
        while start < dates.len() {
            let end = dates.partition_point(|d| d.year() <= dates[start].year());
            let mut quotes = vec![(0i64, 0i64); (end - start) * n];
            if !fields.is_empty() {
                visit(
                    &snap.store,
                    &dates[start..end],
                    &panel.securities,
                    &fields,
                    |batch, rows| {
                        let bars = Bars::new(batch)?;
                        for &(i, local) in rows {
                            let k = start * n + local;
                            if panel.trade_status[k] != Some(TradeStatus::Trading) {
                                continue;
                            }
                            if price {
                                quotes[local].0 = bars.raw_close(i);
                            }
                            if amount {
                                quotes[local].1 = bars.raw_amount(i);
                            }
                            if let Some(flags) = &mut entry {
                                flags[k] = !bars.locked_up(i);
                            }
                        }
                        Ok(())
                    },
                )?;
            }
            let mut candidates = Vec::with_capacity(n);
            let mut base_row = vec![false; n];
            for (row, &date) in dates.iter().enumerate().take(end).skip(start) {
                fill_base_investable_row(panel, &self.mask, row, &mut base_row);
                candidates.clear();
                let mut before = 0;
                for (col, s) in panel.securities.iter().enumerate() {
                    let k = row * n + col;
                    let (close, turnover) = quotes[k - start * n];
                    let trading = panel.trade_status[k] == Some(TradeStatus::Trading);
                    if amount && trading {
                        windows[col].add(turnover);
                    }
                    if !base_row[col] || scope_members.as_ref().is_some_and(|m| !m[k]) {
                        continue;
                    }
                    before += 1;
                    if (f.exclude_suspended && !trading)
                        || (f.exclude_st && panel.risk_status[k] != Some(RiskStatus::Normal))
                        || !allowed_board[col]
                        || date
                            .days_since_epoch()
                            .abs_diff(s.list_date.days_since_epoch())
                            < f.min_list_days.unwrap_or_default()
                        || (ownership_mask != 0
                            && !snap
                                .metadata
                                .ownership
                                .get(&s.security_id)
                                .is_some_and(|list| {
                                    let end = list.partition_point(|x| x.0 <= date);
                                    end.checked_sub(1).is_some_and(|idx| {
                                        let row = list[idx];
                                        row.1.is_none_or(|out| date < out)
                                            && (ownership_mask & (1u8 << (row.2 as u8 - 1))) != 0
                                    })
                                }))
                    {
                        continue;
                    }
                    let cap = if capital && close > 0 {
                        snap.metadata.shares.get(&s.security_id).and_then(|list| {
                            let end = list.partition_point(|x| x.change_date <= date);
                            let shares = list.get(end.checked_sub(1)?)?.circulating_shares;
                            (shares > 0).then_some(Ratio(i128::from(close) * i128::from(shares), 1))
                        })
                    } else {
                        None
                    };
                    candidates.push((
                        k,
                        close,
                        cap,
                        if amount { windows[col].mean() } else { None },
                    ));
                }
                let cap_pct = quantile(candidates.iter().filter_map(|x| x.2), f.min_circ_cap_pct);
                let amount_pct =
                    quantile(candidates.iter().filter_map(|x| x.3), f.min_avg_amount_pct);
                let mut after = 0;
                for &(k, close, cap, avg) in &candidates {
                    members[k] = (!capital || cap.is_some())
                        && (!amount || avg.is_some())
                        && meets(cap, cap_min)
                        && meets(cap, cap_pct)
                        && meets(avg, amount_min)
                        && meets(avg, amount_pct)
                        && meets(
                            (close > 0).then_some(Ratio(i128::from(close), 1)),
                            price_min,
                        );
                    after += usize::from(members[k]);
                }
                counts.push((before, after));
            }
            start = end;
        }
        Ok(Some(SamplePool {
            scope_members: if policy.rank_within_filtered {
                None
            } else {
                scope_members
            },
            policy,
            members,
            entry,
            counts,
            width: n,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_mean_and_tied_percentile_boundaries() {
        let mut window = AmountWindow::default();
        let amount = 300_000_000_000;
        let min = threshold(Some(Threshold(3000.into())), 100_000_000);
        for _ in 0..9 {
            window.add(amount);
        }
        assert!(!meets(window.mean(), min));
        window.add(amount);
        assert!(meets(window.mean(), min));
        window.add(amount - 1);
        assert!(!meets(window.mean(), min));
        for _ in 0..20 {
            window.add(amount);
        }
        assert!(meets(window.mean(), min));
        let rows = (0..100).map(|i| match i {
            0..29 => Ratio(1, 1),
            29..49 => Ratio(4, 2),
            _ => Ratio(3, 1),
        });
        let cut = quantile(rows.clone(), Some(Threshold(Decimal::new(3, 1))));
        assert_eq!(rows.filter(|&v| meets(Some(v), cut)).count(), 71);
        assert!(!meets(None, cut));
    }
}
