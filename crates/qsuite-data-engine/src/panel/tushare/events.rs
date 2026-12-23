#![allow(clippy::float_arithmetic)]

use super::{DatasetColumns, decimal, listed};
use qsuite_core::{
    Decimal, Express, Forecast, HolderNumber, HolderTrade, OwnershipType, PledgeStat, Repurchase,
    SecurityId, SecurityOwnership, SecurityType, ShareFloat, TradeDate,
};
use qsuite_factor::{BoolVal, BuiltinField, MarketPanel};
use std::collections::BTreeMap;

fn stock_histories<T, K: Ord>(
    panel: &MarketPanel,
    mut rows: Vec<T>,
    key: impl Fn(&T) -> (SecurityId, K),
    mut project: impl FnMut(usize, &[T]),
) {
    rows.sort_by_key(&key);
    let mut remaining = rows.as_slice();
    for (col, security) in panel.securities.iter().enumerate() {
        if security.security_type != SecurityType::Stock {
            continue;
        }
        let id = security.security_id;
        let start = remaining.partition_point(|row| key(row).0 < id);
        let end = remaining.partition_point(|row| key(row).0 <= id);
        project(col, &remaining[start..end]);
        remaining = &remaining[end..];
    }
}

fn stock_cells(panel: &MarketPanel, col: usize) -> impl Iterator<Item = (usize, TradeDate)> + '_ {
    panel
        .bar_times
        .iter()
        .copied()
        .enumerate()
        .filter_map(move |(t, bt)| {
            let date = bt.to_cn_a_trade_date().expect("cn_a bar_time");
            listed(&panel.securities[col], date).then_some((t * panel.securities.len() + col, date))
        })
}

fn populate_stock<T, K: Ord>(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    rows: Vec<T>,
    key: impl Fn(&T) -> (SecurityId, K),
    value: impl Fn(BuiltinField, &[T], TradeDate) -> f64,
) {
    stock_histories(panel, rows, key, |col, history| {
        for (cell, date) in stock_cells(panel, col) {
            for (field, values) in &mut *fields {
                values[cell] = value(**field, history, date);
            }
        }
    });
}

fn visible<T>(history: &[T], date: TradeDate, announced: impl Fn(&T) -> TradeDate) -> &[T] {
    &history[..history.partition_point(|row| announced(row) <= date)]
}

fn age(date: TradeDate, earlier: TradeDate) -> i32 {
    date.days_since_epoch() - earlier.days_since_epoch()
}

fn midpoint(min: Option<Decimal>, max: Option<Decimal>) -> f64 {
    decimal(match (min, max) {
        (Some(min), Some(max)) => Some((min + max) / Decimal::from(2)),
        _ => min.or(max),
    })
}

pub(super) fn forecast(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    mut loss: Option<&mut [BoolVal]>,
    rows: Vec<Forecast>,
) {
    stock_histories(
        panel,
        rows,
        |row| {
            (
                row.security_id,
                (row.ann_date, row.end_date, row.update_flag),
            )
        },
        |col, history| {
            for (cell, date) in stock_cells(panel, col) {
                let Some(row) = visible(history, date, |row| row.ann_date)
                    .last()
                    .filter(|row| age(date, row.ann_date) <= 180)
                else {
                    continue;
                };
                for (field, values) in &mut *fields {
                    values[cell] = match field {
                        BuiltinField::EvtForecastPchg => {
                            midpoint(row.p_change_min, row.p_change_max)
                        }
                        BuiltinField::EvtForecastNetProfit => {
                            midpoint(row.net_profit_min, row.net_profit_max)
                        }
                        _ => unreachable!(),
                    };
                }
                if let Some(values) = loss.as_deref_mut() {
                    values[cell] = matches!(row.forecast_type.as_str(), "首亏" | "续亏").into();
                }
            }
        },
    );
}

pub(super) fn express(panel: &MarketPanel, fields: &mut DatasetColumns<'_>, rows: Vec<Express>) {
    populate_stock(
        panel,
        fields,
        rows,
        |row| {
            (
                row.security_id,
                (row.ann_date, row.end_date, row.update_flag),
            )
        },
        |field, history, date| {
            let row = visible(history, date, |row| row.ann_date)
                .last()
                .filter(|row| age(date, row.ann_date) <= 180);
            decimal(row.and_then(|row| match field {
                BuiltinField::EvtExpressRevenue => row.revenue,
                BuiltinField::EvtExpressNetProfit => row.n_income,
                BuiltinField::EvtExpressRoe => row.diluted_roe,
                _ => unreachable!(),
            }))
        },
    );
}

pub(super) fn share_float(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    rows: Vec<ShareFloat>,
) {
    populate_stock(
        panel,
        fields,
        rows,
        |row| (row.security_id, row.float_date),
        |field, history, date| {
            let window = match field {
                BuiltinField::EvtFloatRatio30d => 30,
                BuiltinField::EvtFloatRatio90d => 90,
                _ => unreachable!(),
            };
            let start = history.partition_point(|row| row.float_date <= date);
            let end = history.partition_point(|row| age(row.float_date, date) <= window);
            let ratio = history[start..end]
                .iter()
                .filter(|row| row.ann_date <= date)
                .filter_map(|row| row.float_ratio)
                .sum();
            decimal(Some(ratio))
        },
    );
}

pub(super) fn holder_trade(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    rows: Vec<HolderTrade>,
) {
    populate_stock(
        panel,
        fields,
        rows,
        |row| (row.security_id, row.ann_date),
        |_, history, date| {
            let history = visible(history, date, |row| row.ann_date);
            let ratio = history
                .iter()
                .rev()
                .take_while(|row| age(date, row.ann_date) < 60)
                .filter_map(|row| match row.in_de.as_str() {
                    "IN" => row.change_ratio,
                    "DE" => row.change_ratio.map(|ratio| -ratio),
                    _ => None,
                })
                .sum();
            decimal(Some(ratio))
        },
    );
}

pub(super) fn repurchase(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    rows: Vec<Repurchase>,
) {
    populate_stock(
        panel,
        fields,
        rows,
        |row| (row.security_id, row.ann_date),
        |_, history, date| {
            let history = visible(history, date, |row| row.ann_date);
            let amount = history
                .iter()
                .rev()
                .take_while(|row| age(date, row.ann_date) < 90)
                .find_map(|row| row.amount)
                .unwrap_or_default();
            decimal(Some(amount))
        },
    );
}

pub(super) fn pledge_stat(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    rows: Vec<PledgeStat>,
) {
    populate_stock(
        panel,
        fields,
        rows,
        |row| (row.security_id, row.end_date),
        |_, history, date| {
            let ratio = visible(history, date, |row| row.end_date)
                .last()
                .map_or(Decimal::ZERO, |row| row.pledge_ratio);
            decimal(Some(ratio))
        },
    );
}

pub(super) fn holder_number(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    rows: Vec<HolderNumber>,
) {
    stock_histories(
        panel,
        rows,
        |row| (row.security_id, row.ann_date),
        |col, mut history| {
            let mut filings = BTreeMap::new();
            for (cell, date) in stock_cells(panel, col) {
                let incoming = visible(history, date, |row| row.ann_date);
                for row in incoming {
                    filings.insert(row.end_date, row.holder_num);
                }
                history = &history[incoming.len()..];
                let mut latest = filings.values().rev();
                let Some(&current) = latest.next() else {
                    continue;
                };
                let previous = latest.next().copied().filter(|&previous| previous > 0);
                for (field, values) in &mut *fields {
                    values[cell] = match field {
                        BuiltinField::EvtHolderNum => current as f64,
                        BuiltinField::EvtHolderNumChg => previous
                            .map_or(f64::NAN, |previous| current as f64 / previous as f64 - 1.0),
                        _ => unreachable!(),
                    };
                }
            }
        },
    );
}

pub(super) fn ownership(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    bool_fields: &mut [(&BuiltinField, &mut Vec<BoolVal>)],
    rows: Vec<SecurityOwnership>,
) {
    stock_histories(
        panel,
        rows,
        |row| (row.security_id, row.in_date),
        |col, history| {
            let mut idx = 0usize;
            let mut prev_type: Option<OwnershipType> = None;
            let mut last_type_change: Option<TradeDate> = None;
            for (cell, date) in stock_cells(panel, col) {
                while idx < history.len() && history[idx].out_date.is_some_and(|out| out <= date) {
                    let ended = history[idx].ownership_type;
                    if prev_type.is_some_and(|p| p != ended) {
                        last_type_change = Some(history[idx].in_date);
                    }
                    prev_type = Some(ended);
                    idx += 1;
                }
                let Some(row) = history
                    .get(idx)
                    .filter(|r| r.in_date <= date && r.out_date.is_none_or(|out| date < out))
                else {
                    continue;
                };
                let effective_change = match prev_type {
                    Some(prev) if prev != row.ownership_type => Some(row.in_date),
                    _ => last_type_change,
                };
                for (field, values) in &mut *bool_fields {
                    values[cell] = match field {
                        BuiltinField::IsSoe => row.ownership_type.is_soe().into(),
                        BuiltinField::IsCentralSoe => {
                            (row.ownership_type == OwnershipType::CentralSoe).into()
                        }
                        BuiltinField::IsLocalSoe => {
                            (row.ownership_type == OwnershipType::LocalSoe).into()
                        }
                        BuiltinField::IsPrivate => {
                            (row.ownership_type == OwnershipType::Private).into()
                        }
                        _ => unreachable!(),
                    };
                }
                for (field, values) in &mut *fields {
                    values[cell] = match field {
                        BuiltinField::OwnChangeDays => {
                            effective_change.map_or(f64::NAN, |chg| age(date, chg) as f64)
                        }
                        _ => unreachable!(),
                    };
                }
            }
        },
    );
}
