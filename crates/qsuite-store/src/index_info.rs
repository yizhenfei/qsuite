use crate::{
    StoreError,
    dataset_codec::{dataset_codec, validate_rows},
};
use qsuite_core::{
    IndexConstituent, IndexDailyBar, IndexWeight, SecurityId, SecurityInfo, SecurityType,
    TradeDate, TradingCalendar,
    index_registry::{IndexConstituentSource, IndexDailySource, broad_index_spec},
};
use std::collections::{BTreeMap, HashMap};

pub const INDEX_INFO_TABLE_STEM: &str = "index_info";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexInfo {
    pub index_id: SecurityId,
    pub daily_source: String,
    pub constituent_source: String,
    pub daily_start: Option<TradeDate>,
    pub daily_end: Option<TradeDate>,
    pub constituent_start: Option<TradeDate>,
}

impl IndexInfo {
    pub fn universe_start(&self) -> Option<TradeDate> {
        let start = self.daily_start?.max(self.constituent_start?);
        (start <= self.daily_end?).then_some(start)
    }
}

dataset_codec!(IndexInfo, read_index_info_parquet, write_index_info_parquet, validate_index_info_table, {
    index_id: id,
    daily_source: string,
    constituent_source: string,
    daily_start: opt_date,
    daily_end: opt_date,
    constituent_start: opt_date,
});

fn sources(id: SecurityId) -> Option<(&'static str, &'static str)> {
    let spec = broad_index_spec(id)?;
    Some((
        match spec.daily_source {
            IndexDailySource::CsIndex => "cs_index",
            IndexDailySource::CsIndexOnly => "cs_index_only",
            IndexDailySource::EastMoney => "east_money",
            IndexDailySource::Tushare => "tushare",
        },
        match spec.constituent_source {
            IndexConstituentSource::BaoStockCsIndexSina => "bao_stock_cs_index_sina",
            IndexConstituentSource::Union => "union",
            IndexConstituentSource::MonthlyWeight => "monthly_weight",
            IndexConstituentSource::None => "none",
        },
    ))
}

pub fn validate_index_info_table(rows: &[IndexInfo]) -> Result<(), StoreError> {
    validate_rows(
        INDEX_INFO_TABLE_STEM,
        rows,
        |r| r.index_id,
        |r| {
            if sources(r.index_id) != Some((&r.daily_source, &r.constituent_source))
                || r.daily_start.is_some() != r.daily_end.is_some()
                || r.daily_start > r.daily_end
            {
                return Err(StoreError::InvariantViolation(format!(
                    "invalid index_info for {}",
                    r.index_id
                )));
            }
            Ok(())
        },
    )
}

pub(crate) fn index_metadata(
    securities: &[SecurityInfo],
    bars: &[IndexDailyBar],
    members: &[IndexConstituent],
) -> Vec<IndexInfo> {
    securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Index)
        .filter_map(|s| {
            let index_id = s.security_id;
            let (daily, constituent) = sources(index_id)?;
            let mut dates = bars
                .iter()
                .filter(|r| r.index_id == index_id)
                .map(|r| r.trade_date);
            let daily_start = dates.next();
            Some(IndexInfo {
                index_id,
                daily_source: daily.into(),
                constituent_source: constituent.into(),
                daily_start,
                daily_end: dates.next_back().or(daily_start),
                constituent_start: members
                    .iter()
                    .filter(|r| r.index_id == index_id)
                    .map(|r| r.in_date)
                    .min(),
            })
        })
        .collect()
}

fn complete_chinext_ramp(
    snapshot: &[IndexWeight],
    stocks: &HashMap<SecurityId, &SecurityInfo>,
    calendar: &[TradeDate],
    day: usize,
) -> bool {
    let Some(listed_by) = day.checked_sub(10).map(|i| calendar[i]) else {
        return false;
    };
    let eligible = |s: &SecurityInfo| {
        s.board == qsuite_core::Board::ChiNext
            && s.list_date <= listed_by
            && s.delist_date.is_none_or(|end| end > calendar[day])
    };
    snapshot
        .iter()
        .all(|r| stocks.get(&r.security_id).is_some_and(|s| eligible(s)))
        && snapshot.len() == stocks.values().filter(|s| eligible(s)).count()
}

pub(crate) fn derive_members(
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
    members: &[IndexConstituent],
    weights: &[IndexWeight],
) -> Vec<IndexConstituent> {
    let mut result: Vec<_> = members
        .iter()
        .copied()
        .filter(|r| {
            broad_index_spec(r.index_id)
                .is_none_or(|s| s.constituent_source == IndexConstituentSource::BaoStockCsIndexSina)
        })
        .collect();
    let stocks: HashMap<_, _> = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .map(|s| (s.security_id, s))
        .collect();
    let dates = calendar.dates();
    for index in securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Index)
    {
        let index_id = index.security_id;
        let Some(spec) = broad_index_spec(index_id) else {
            continue;
        };
        let mut spans = BTreeMap::<SecurityId, Vec<(usize, usize)>>::new();
        let position = |date| dates.partition_point(|d| *d < date);
        let end = |date: Option<TradeDate>| date.map_or(dates.len(), position);
        let bounds = |stock: &SecurityInfo, start: usize, stop: usize| {
            (
                start.max(position(stock.list_date.max(index.list_date))),
                stop.min(end(stock.delist_date)).min(end(index.delist_date)),
            )
        };
        match spec.constituent_source {
            IndexConstituentSource::BaoStockCsIndexSina | IndexConstituentSource::None => continue,
            IndexConstituentSource::Union => {
                let sources: [SecurityId; 2] =
                    ["000300.SH", "000905.SH"].map(|s| s.parse().unwrap());
                let mut changes = vec![[0i32; 2]; dates.len() + 1];
                for r in members {
                    let Some(side) = sources.iter().position(|id| *id == r.index_id) else {
                        continue;
                    };
                    let Some(stock) = stocks.get(&r.security_id) else {
                        continue;
                    };
                    let (a, b) = bounds(stock, position(r.in_date), end(r.out_date));
                    if a < b {
                        changes[a][side] += 1;
                        changes[b][side] -= 1;
                        spans.entry(r.security_id).or_default().push((a, b));
                    }
                }
                let mut active = [0; 2];
                let mut windows = Vec::new();
                let mut start = None;
                for (i, delta) in changes.iter().enumerate() {
                    active[0] += delta[0];
                    active[1] += delta[1];
                    if active[0] > 0 && active[1] > 0 {
                        start.get_or_insert(i);
                    } else if let Some(a) = start.take() {
                        windows.push((a, i));
                    }
                }
                for ranges in spans.values_mut() {
                    *ranges = ranges
                        .iter()
                        .flat_map(|&(a, b)| {
                            windows.iter().filter_map(move |&(l, r)| {
                                (a < r && l < b).then_some((a.max(l), b.min(r)))
                            })
                        })
                        .collect();
                }
            }
            IndexConstituentSource::MonthlyWeight => {
                let mut minimum = 0;
                let mut snapshots = Vec::new();
                let rows = &weights[weights.partition_point(|w| w.index_id < index_id)
                    ..weights.partition_point(|w| w.index_id <= index_id)];
                for snapshot in rows.chunk_by(|a, b| a.trade_date == b.trade_date) {
                    let date = snapshot[0].trade_date;
                    let Ok(i) = dates.binary_search(&date) else {
                        continue;
                    };
                    let Some(next) = dates.get(i + 1) else {
                        continue;
                    };
                    if (date.year(), date.month()) == (next.year(), next.month()) {
                        continue;
                    }
                    if snapshot.len() < minimum
                        || (snapshot.len() < spec.sample_size
                            && snapshot
                                .iter()
                                .map(|r| r.weight)
                                .sum::<qsuite_core::Decimal>()
                                != qsuite_core::Decimal::ONE
                            && !(spec.id == "399006.SZ"
                                && complete_chinext_ramp(snapshot, &stocks, dates, i)))
                    {
                        continue;
                    }
                    minimum = snapshot.len().min(spec.sample_size);
                    snapshots.push((i + 1, snapshot));
                }
                for (i, &(start, rows)) in snapshots.iter().enumerate() {
                    let stop = snapshots.get(i + 1).map_or(dates.len(), |s| s.0);
                    for row in rows {
                        let Some(stock) = stocks.get(&row.security_id) else {
                            continue;
                        };
                        let (a, b) = bounds(stock, start, stop);
                        if a < b {
                            spans.entry(row.security_id).or_default().push((a, b));
                        }
                    }
                }
            }
        }
        for (security_id, mut ranges) in spans {
            ranges.sort_unstable();
            let mut iter = ranges.into_iter().peekable();
            while let Some((start, mut stop)) = iter.next() {
                while let Some((_, b)) = iter.next_if(|&(a, _)| a <= stop) {
                    stop = stop.max(b);
                }
                let stock_end = stocks[&security_id].delist_date;
                let out_date = match (dates.get(stop).copied(), stock_end) {
                    (Some(d), Some(end)) => Some(d.min(end)),
                    (date, _) => date,
                };
                result.push(IndexConstituent {
                    index_id,
                    security_id,
                    in_date: dates[start],
                    out_date,
                });
            }
        }
    }
    result.sort_unstable_by_key(|r| (r.index_id, r.security_id, r.in_date));
    result
}
