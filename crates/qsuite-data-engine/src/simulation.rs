use super::{
    BlockKey, ContextLoadTiming, DataEngineError, DataView, ExecPriceMode, FieldBlock, Layout,
    RawSimCol, RawSimKey, Restrictions, SimContextRequest, dur_us, quotes,
};
use qsuite_core::{SecurityId, TradeStatus};
use qsuite_factor::{BoolVal, BuiltinField::*, MISSING_GROUP};
use qsuite_factor_types::eval::NeutralizeGroupLevel;
use std::{collections::HashMap, sync::Arc, time::Instant};

#[allow(clippy::too_many_arguments)]
pub(super) fn build_sim(
    view: &mut DataView,
    layout: &Layout,
    blocks: &HashMap<BlockKey, Arc<FieldBlock>>,
    raw_sim: &HashMap<RawSimKey, Arc<[f64]>>,
    benchmark: SecurityId,
    sim: SimContextRequest,
    projection: bool,
    timing: &mut ContextLoadTiming,
) -> Result<(), DataEngineError> {
    let mode = sim.neutralize;
    let history_days = sim.history_days;
    let panel = &view.panel;
    let n = panel.securities.len();
    let dates = &view.dates;
    let eval_start = dates.len() - view.eval_dates.len();
    if view.eval_dates.len() < 2 || eval_start <= panel.eval_start_idx {
        return Err(DataEngineError::DataError(
            "evaluation requires two trading dates and a prior observation".into(),
        ));
    }
    let stage = Instant::now();
    let observations =
        qsuite_factor_types::eval::observation_range(eval_start..dates.len(), sim.decay);
    debug_assert_eq!(observations.start, panel.eval_start_idx);
    let obs_dates = dates[observations.clone()].to_vec();
    let obs_groups = observations
        .map(|row| match mode.group_level() {
            NeutralizeGroupLevel::Sector => panel.sector_group.row(row).to_vec(),
            NeutralizeGroupLevel::Industry => panel.industry_group.row(row).to_vec(),
            NeutralizeGroupLevel::None => vec![MISSING_GROUP; n],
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
    let end = dates.len();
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
                    .is_some_and(|d| dates[row] >= d);
                let (up, down) = flags.unwrap_or_default();
                limits[row - exec_start][col] =
                    Restrictions::from_flags(delisted, !delisted && flags.is_none(), up, down);
            }
        }
    };
    let adj_close = layout.field_column(blocks, AdjClose, benchmark);
    let adj_volume = layout.field_column(blocks, AdjVolume, benchmark);
    let has_limit = layout.bool_column(blocks, HasPriceLimit, benchmark);
    let limit_up = layout.field_column(blocks, LimitUp, benchmark);
    let limit_down = layout.field_column(blocks, LimitDown, benchmark);
    let (exec_col, raw_low, raw_high) = match sim.exec_price {
        ExecPriceMode::Open => {
            let open = layout.raw_sim_column(raw_sim, RawSimCol::Open);
            (
                layout.field_column(blocks, AdjOpen, benchmark),
                open.clone(),
                open,
            )
        }
        ExecPriceMode::Vwap => (
            layout.field_column(blocks, AdjVwap, benchmark),
            layout.raw_sim_column(raw_sim, RawSimCol::Low),
            layout.raw_sim_column(raw_sim, RawSimCol::High),
        ),
    };
    for (row, &date) in dates.iter().enumerate().take(end) {
        let trade_row = panel.trade_status.row(row);
        let close_row = adj_close.row(row);
        let vol_row = adj_volume.row(row);
        let has_limit_row = has_limit.row(row);
        let limit_up_row = limit_up.row(row);
        let limit_down_row = limit_down.row(row);
        let exec_row = exec_col.row(row);
        let low_row = raw_low.row(row);
        let high_row = raw_high.row(row);
        for col in 0..n {
            let s = &panel.securities[col];
            if date < s.list_date
                || s.delist_date.is_some_and(|d| date >= d)
                || trade_row[col] != Some(TradeStatus::Trading)
            {
                continue;
            }
            let vol = vol_row[col];
            if !vol.is_finite() || vol <= 0.0 {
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
            last[col] = close_row[col];
            if row < quote_start {
                continue;
            }
            let limited = has_limit_row[col] == BoolVal::True;
            let flags = (
                limited && quotes::at_upper(low_row[col], limit_up_row[col]),
                limited && quotes::at_lower(high_row[col], limit_down_row[col]),
            );
            write(row, col, exec_row[col], Some(flags));
            cursor[col] = row + 1;
        }
    }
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
