use super::{
    ContextLoadTiming, DataEngineError, DataView, NeutralizeMode, Restrictions, SimContextRequest,
    dur_us, quotes,
};
use qsuite_core::TradeStatus;
use qsuite_factor::{BoolVal, MISSING_GROUP, MarketPanel};
use std::time::Instant;

pub(super) struct QuoteInputs {
    traded: bool,
    open: (bool, bool),
    vwap: (bool, bool),
}

impl QuoteInputs {
    pub(super) fn take(panel: &mut MarketPanel) -> Vec<Self> {
        let inputs = (0..panel.volume.len())
            .map(|k| {
                let traded =
                    panel.trade_status[k] == Some(TradeStatus::Trading) && panel.volume[k] > 0;
                let limited = traded && panel.has_price_limit[k] == BoolVal::True;
                let flags = |low, high| {
                    (
                        limited && quotes::at_upper(low, panel.limit_up[k]),
                        limited && quotes::at_lower(high, panel.limit_down[k]),
                    )
                };
                Self {
                    traded,
                    open: flags(panel.raw_open[k], panel.raw_open[k]),
                    vwap: flags(panel.raw_low[k], panel.raw_high[k]),
                }
            })
            .collect();
        panel.raw_open = vec![];
        panel.raw_low = vec![];
        panel.raw_high = vec![];
        panel.volume = vec![];
        panel.last_adj_close = vec![];
        inputs
    }
}
pub(super) fn build_sim(
    view: &mut DataView,
    raw: &[QuoteInputs],
    sim: SimContextRequest,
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
        .map(|row| {
            let cells = row * n..(row + 1) * n;
            match mode {
                NeutralizeMode::Sector => panel.sector_group[cells].to_vec(),
                NeutralizeMode::Industry => panel.industry_group[cells].to_vec(),
                _ => vec![MISSING_GROUP; n],
            }
        })
        .collect();
    let read_industry_us = if mode.grouped() {
        dur_us(stage.elapsed())
    } else {
        0
    };
    let stage = Instant::now();
    let first = eval_start - panel.eval_start_idx - 1;
    let exec_start = eval_start;
    let initial_price_history = (0..n)
        .map(|col| {
            let has_close = |row: usize| {
                let k = row * n + col;
                raw[k].traded
            };
            if has_close(exec_start) {
                return None;
            }
            let source_row = (0..exec_start).rfind(|&row| has_close(row))?;
            let first_new_day = (exec_start..panel.dates.len())
                .position(has_close)
                .unwrap_or(panel.dates.len() - exec_start);
            Some((source_row, first_new_day))
        })
        .collect();
    let mut prices = vec![];
    let mut limits = vec![];
    let quote_start =
        history_days.map_or(exec_start, |days| panel.eval_start_idx.saturating_sub(days));
    let mut price_history =
        Vec::with_capacity(history_days.map_or(0, |_| (panel.dates.len() - quote_start) * n));
    let mut last: Vec<_> = (0..n)
        .map(|i| {
            (0..quote_start)
                .rev()
                .find(|row| raw[row * n + i].traded)
                .map_or(f64::NAN, |row| panel.adj_close[row * n + i])
        })
        .collect();
    for row in quote_start..panel.dates.len() {
        let (p, l): (Vec<_>, Vec<_>) = panel
            .securities
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let k = row * n + i;
                let delisted = s.delist_date.is_some_and(|d| panel.dates[row] >= d);
                let trading = !delisted && raw[k].traded;
                if trading {
                    last[i] = panel.adj_close[k];
                }
                let (price, up, down) = quotes::execution_quote(
                    sim.exec_price,
                    trading,
                    last[i],
                    (panel.adj_open[k], raw[k].open),
                    (panel.adj_vwap[k], raw[k].vwap),
                );
                (
                    price,
                    Restrictions::from_flags(
                        delisted,
                        !delisted && !trading,
                        trading && up,
                        trading && down,
                    ),
                )
            })
            .unzip();
        if history_days.is_some() {
            price_history.extend_from_slice(&p);
        }
        if row < exec_start {
            continue;
        }
        prices.push(p);
        if row + 1 < panel.dates.len() {
            limits.push(l);
        }
    }

    timing.read_industry_us = read_industry_us;
    timing.build_prices_limits_us = dur_us(stage.elapsed());

    view.obs_dates = obs_dates;
    view.obs_groups = obs_groups;
    view.first = first;
    view.prices = prices;
    view.limits = limits;
    view.initial_price_history = initial_price_history;
    view.price_history = price_history;
    view.sim_context = Some(sim);
    Ok(())
}
