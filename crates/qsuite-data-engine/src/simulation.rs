use super::{
    ContextLoadTiming, DataEngineError, DataView, NeutralizeMode, Restrictions, SimContextRequest,
    dur_us, quotes,
};
use crate::{
    ExecPriceMode,
    panel::{Bars, visit},
};
use qsuite_core::TradeStatus;
use qsuite_factor::{BuiltinField::*, MISSING_GROUP};
use std::time::Instant;

pub(super) fn build_sim(
    view: &mut DataView,
    store: &qsuite_store::DataStore,
    sim: SimContextRequest,
    projection: bool,
    timing: &mut ContextLoadTiming,
) -> Result<(), DataEngineError> {
    let mode = sim.neutralize;
    let history_days = sim.history_days;
    let panel = &view.panel;
    let n = panel.securities.len();
    let eval_start = panel.dates.len() - view.eval_dates.len();
    if view.eval_dates.len() < 2 || eval_start <= panel.eval_start_idx {
        return Err(DataEngineError::DataError(
            "evaluation requires two trading dates and a prior observation".into(),
        ));
    }
    let stage = Instant::now();
    let obs_dates = panel.dates[panel.eval_start_idx..panel.dates.len() - 2].to_vec();
    let obs_groups = (panel.eval_start_idx..panel.dates.len() - 2)
        .map(|row| match mode {
            NeutralizeMode::Sector => panel.sector_group.row(row).to_vec(),
            NeutralizeMode::Industry => panel.industry_group.row(row).to_vec(),
            _ => vec![MISSING_GROUP; n],
        })
        .collect();
    let read_industry_us = if mode.grouped() {
        dur_us(stage.elapsed())
    } else {
        0
    };
    timing.read_industry_us = read_industry_us;
    view.obs_dates = obs_dates;
    view.obs_groups = obs_groups;
    view.first = eval_start - panel.eval_start_idx - 1;
    if projection {
        view.sim_context = Some(sim);
        return Ok(());
    }
    let stage = Instant::now();
    let exec_start = eval_start;
    let end = panel.dates.len();
    let quote_start =
        history_days.map_or(exec_start, |days| panel.eval_start_idx.saturating_sub(days));
    let mut prices = vec![vec![f64::NAN; n]; end - exec_start];
    let mut limits = vec![vec![Restrictions::default(); n]; end - exec_start - 1];
    let mut price_history = vec![f64::NAN; history_days.map_or(0, |_| (end - quote_start) * n)];
    let mut initial_price_history = vec![None; n];
    let mut last = vec![f64::NAN; n];
    let mut cursor = vec![quote_start; n];
    let mut prior = vec![None; n];
    let mut first_trade = vec![end; n];
    let mut write = |row: usize, col: usize, price, flags: Option<(bool, bool)>| {
        if history_days.is_some() {
            price_history[(row - quote_start) * n + col] = price;
        }
        if row >= exec_start {
            prices[row - exec_start][col] = price;
            if row + 1 < end {
                let delisted = panel.securities[col]
                    .delist_date
                    .is_some_and(|d| panel.dates[row] >= d);
                let (up, down) = flags.unwrap_or_default();
                limits[row - exec_start][col] =
                    Restrictions::from_flags(delisted, !delisted && flags.is_none(), up, down);
            }
        }
    };
    let mut names = vec![
        "close",
        "volume",
        "has_price_limit",
        "limit_up",
        "limit_down",
    ];
    match sim.exec_price {
        ExecPriceMode::Open => names.push("open"),
        ExecPriceMode::Vwap => names.extend(["amount", "low", "high"]),
    }
    visit(
        store,
        &panel.dates,
        &panel.securities,
        &names,
        |batch, rows| {
            let bars = Bars::new(batch)?;
            for &(i, k) in rows {
                let (row, col) = (k / n, k % n);
                if panel.trade_status.row(row)[col] != Some(TradeStatus::Trading)
                    || bars.volume(i) <= 0
                {
                    continue;
                }
                if row < exec_start {
                    prior[col] = Some(row);
                } else {
                    first_trade[col] = first_trade[col].min(row);
                }
                for gap in cursor[col]..row {
                    write(gap, col, last[col], None);
                }
                let factor = panel.adj_factor.row(row)[col];
                last[col] = bars.value(AdjClose, i, factor);
                if row < quote_start {
                    continue;
                }
                let (price, low, high) = match sim.exec_price {
                    ExecPriceMode::Open => {
                        let open = bars.value(AdjOpen, i, 1.0);
                        (bars.value(AdjOpen, i, factor), open, open)
                    }
                    ExecPriceMode::Vwap => (
                        bars.value(AdjVwap, i, factor),
                        bars.value(AdjLow, i, 1.0),
                        bars.value(AdjHigh, i, 1.0),
                    ),
                };
                let flags = (
                    bars.limited(i) && quotes::at_upper(low, bars.value(LimitUp, i, 1.0)),
                    bars.limited(i) && quotes::at_lower(high, bars.value(LimitDown, i, 1.0)),
                );
                write(row, col, price, Some(flags));
                cursor[col] = row + 1;
            }
            Ok(())
        },
    )?;
    for col in 0..n {
        for gap in cursor[col]..end {
            write(gap, col, last[col], None);
        }
        if first_trade[col] > exec_start {
            initial_price_history[col] = prior[col].map(|row| (row, first_trade[col] - exec_start));
        }
    }
    timing.build_prices_limits_us = dur_us(stage.elapsed());

    view.prices = prices;
    view.limits = limits;
    view.initial_price_history = initial_price_history;
    view.price_history = price_history;
    view.sim_context = Some(sim);
    Ok(())
}
