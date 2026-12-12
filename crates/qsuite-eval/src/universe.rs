use crate::{
    ContextLoadTiming, EvalConfig, EvalError, ExecPriceMode, ExprEvalTimingSummary, NeutralizeMode,
    UniverseSpec, timing::dur_us,
};
use qsuite_core::{RiskStatus, SecurityId, SecurityType, TradeDate, TradeStatus};
use qsuite_factor::{
    BoolVal, BuiltinField, CheckedFactor, LoadedColumns, MISSING_GROUP, MarketPanel, PanelFilter,
    PanelLoadTiming, UniverseMask, evaluate_on_panel_with_loaded_and_timing,
    evaluate_on_panel_with_timing, load_tushare_columns,
};
use qsuite_store::DataStore;
use std::time::Instant;
use std::{
    borrow::Cow,
    collections::{HashMap, hash_map::Entry},
};

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn restrictions_use_one_byte() {
        assert_eq!(std::mem::size_of::<Restrictions>(), 1);
    }

    #[test]
    fn membership_and_risk_are_point_in_time() {
        let id = "000300.SH".parse().unwrap();
        let m = qsuite_core::IndexConstituent {
            index_id: id,
            security_id: "600000.SH".parse().unwrap(),
            in_date: "2024-01-03".parse().unwrap(),
            out_date: Some("2024-02-01".parse().unwrap()),
        };
        for (date, expected) in [
            ("2024-01-02", false),
            ("2024-01-03", true),
            ("2024-02-01", false),
        ] {
            assert_eq!(
                base_member(
                    &UniverseSpec::Index(id),
                    SecurityType::Stock,
                    true,
                    false,
                    m.is_active_on(date.parse().unwrap())
                ),
                expected
            );
        }
        for (u, ty) in [
            (UniverseSpec::AllStock, SecurityType::Stock),
            (UniverseSpec::AllEtf, SecurityType::Etf),
        ] {
            assert!(!base_member(&u, ty, true, false, true));
            assert!(base_member(&u, ty, true, true, false));
            assert!(!base_member(&u, ty, false, true, true));
        }
        for risk in [RiskStatus::St, RiskStatus::Delisting] {
            assert!(!investable(
                true,
                Some(risk),
                1.0,
                NeutralizeMode::Market,
                MISSING_GROUP
            ));
        }
        let mut config = EvalConfig::new(m.in_date);
        config.universe = UniverseSpec::AllEtf;
        for mode in [
            NeutralizeMode::Sector,
            NeutralizeMode::Industry,
            NeutralizeMode::Market,
            NeutralizeMode::None,
        ] {
            config.neutralize = Some(mode);
            assert_eq!(
                matches!(config.mode(), Err(EvalError::InvalidConfig(_))),
                mode.grouped()
            );
            assert_eq!(
                investable(true, Some(RiskStatus::Normal), 1.0, mode, MISSING_GROUP),
                !mode.grouped()
            );
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Restrictions(u8);

impl Restrictions {
    pub(crate) fn from_flags(delisted: bool, suspended: bool, up: bool, down: bool) -> Self {
        Self(
            u8::from(delisted)
                | (u8::from(suspended) << 1)
                | (u8::from(up) << 2)
                | (u8::from(down) << 3),
        )
    }

    pub(crate) fn delisted(self) -> bool {
        self.0 & 1 != 0
    }

    pub(crate) fn suspended(self) -> bool {
        self.0 & (1 << 1) != 0
    }

    pub(crate) fn up(self) -> bool {
        self.0 & (1 << 2) != 0
    }

    pub(crate) fn down(self) -> bool {
        self.0 & (1 << 3) != 0
    }
}

pub(crate) struct Observation<'a> {
    pub date: TradeDate,
    pub members: Vec<usize>,
    pub signal: Vec<f64>,
    // Group identifiers refer to sector/industry names interned across the snapshot.
    pub groups: &'a [u16],
}
pub(crate) struct Sample<'a> {
    pub observations: Vec<Observation<'a>>,
    pub first: usize,
    pub dates: Cow<'a, [TradeDate]>,
    pub prices: Cow<'a, [Vec<f64>]>,
    pub limits: Cow<'a, [Vec<Restrictions>]>,
    pub(crate) initial_price_history: &'a [Option<(usize, usize)>],
    pub(crate) load_row: usize,
}

impl Sample<'_> {
    pub(crate) fn price(&self, day: usize, col: usize) -> f64 {
        if self
            .initial_price_history
            .get(col)
            .copied()
            .flatten()
            .is_some_and(|(source_row, first_new_day)| {
                source_row < self.load_row && day < first_new_day
            })
        {
            f64::NAN
        } else {
            self.prices[day][col]
        }
    }
}

pub struct EvalContext {
    pub(crate) latest: TradeDate,
    eval_dates: Vec<TradeDate>,
    obs_dates: Vec<TradeDate>,
    panel: MarketPanel,
    mask: UniverseMask,
    obs_groups: Vec<Vec<u16>>,
    first: usize,
    prices: Vec<Vec<f64>>,
    limits: Vec<Vec<Restrictions>>,
    initial_price_history: Vec<Option<(usize, usize)>>,
    pub(crate) mode: NeutralizeMode,
    max_warmup_days: usize,
    start: TradeDate,
    end: Option<TradeDate>,
    universe: UniverseSpec,
    pub(crate) benchmark: SecurityId,
    min_list_days: i32,
    exec_price: ExecPriceMode,
    decay: usize,
}

fn investable(
    member: bool,
    risk: Option<RiskStatus>,
    signal: f64,
    mode: NeutralizeMode,
    group: u16,
) -> bool {
    member
        && risk == Some(RiskStatus::Normal)
        && signal.is_finite()
        && (!mode.grouped() || group != MISSING_GROUP)
}
fn base_member(
    u: &UniverseSpec,
    ty: SecurityType,
    listed: bool,
    old_enough: bool,
    active: bool,
) -> bool {
    listed
        && match u {
            UniverseSpec::Index(_) => active,
            UniverseSpec::AllStock => ty == SecurityType::Stock && old_enough,
            UniverseSpec::AllEtf => ty == SecurityType::Etf && old_enough,
        }
}
impl EvalContext {
    pub fn panel(&self) -> &MarketPanel {
        &self.panel
    }

    pub fn mask(&self) -> &UniverseMask {
        &self.mask
    }

    pub fn obs_dates(&self) -> &[TradeDate] {
        &self.obs_dates
    }

    pub fn eval_dates(&self) -> &[TradeDate] {
        &self.eval_dates
    }

    pub fn load(
        store: &DataStore,
        config: &EvalConfig,
        max_warmup_days: usize,
    ) -> Result<Self, EvalError> {
        Self::load_with_timing(store, config, max_warmup_days).map(|(context, _)| context)
    }

    pub fn load_with_timing(
        store: &DataStore,
        c: &EvalConfig,
        max_warmup_days: usize,
    ) -> Result<(Self, ContextLoadTiming), EvalError> {
        let (context, timing, _) = load_snapshot(store, c, max_warmup_days, None)?;
        Ok((context, timing))
    }

    pub fn load_with_execution_price_history(
        store: &DataStore,
        config: &EvalConfig,
        max_warmup_days: usize,
        history_days: usize,
    ) -> Result<(Self, Vec<f64>), EvalError> {
        let (context, _, prices) =
            load_snapshot(store, config, max_warmup_days, Some(history_days))?;
        Ok((context, prices))
    }
}

pub fn load_signal_panel(
    store: &DataStore,
    start: TradeDate,
    end: TradeDate,
    universe: &UniverseSpec,
    benchmark: Option<SecurityId>,
    min_list_days: i32,
    max_warmup_days: usize,
) -> Result<(MarketPanel, UniverseMask), EvalError> {
    let mut config = EvalConfig::new(start);
    config.end = Some(end);
    config.universe = universe.clone();
    config.benchmark = benchmark;
    config.min_list_days = min_list_days;
    let (panel, mask, _, _, _) = load_panel_and_mask(store, &config, max_warmup_days, true)?;
    Ok((panel, mask))
}

fn load_panel_and_mask(
    store: &DataStore,
    c: &EvalConfig,
    max_warmup_days: usize,
    for_signals: bool,
) -> Result<(MarketPanel, UniverseMask, PanelLoadTiming, u64, u64), EvalError> {
    let stage = Instant::now();
    let manifest = store.read_manifest()?;
    let latest = manifest.latest_trade_date()?;
    let end = c.end.unwrap_or(latest);
    if c.start > end {
        return Err(EvalError::InvalidConfig("start exceeds end".into()));
    }
    if end > latest {
        return Err(EvalError::DataError("end exceeds data watermark".into()));
    }
    let calendar = store.read_trading_calendar()?;
    let dates = calendar.dates();
    let start = dates.partition_point(|d| *d < c.start);
    let stop = dates.partition_point(|d| *d <= end);
    let obs_start = if for_signals {
        start.saturating_sub(1)
    } else {
        start.saturating_sub(c.decay.max(1))
    };
    let benchmark = c.resolved_benchmark();
    let securities = store.read_security_info()?;
    let find_index = |id| {
        securities
            .iter()
            .find(|s| s.security_id == id && s.security_type == SecurityType::Index)
    };
    if find_index(benchmark).is_none() {
        return Err(EvalError::InvalidConfig(format!(
            "unknown benchmark index {benchmark}"
        )));
    }
    let mut membership = HashMap::<SecurityId, Vec<_>>::new();
    if let UniverseSpec::Index(id) = c.universe {
        let index = find_index(id)
            .ok_or_else(|| EvalError::InvalidConfig(format!("unknown index {id}")))?;
        let no_active_constituents = || {
            EvalError::DataError(format!(
                "no active constituents for {id} in {}..={end}",
                c.start
            ))
        };
        let eval_dates = &dates[start..stop];
        let listed_start = eval_dates.partition_point(|&d| d < index.list_date);
        let listed_stop = index.delist_date.map_or(eval_dates.len(), |delist| {
            eval_dates.partition_point(|&d| d < delist)
        });
        let listed_dates = eval_dates
            .get(listed_start..listed_stop)
            .unwrap_or_default();
        if !for_signals && (listed_dates.is_empty() || manifest.tables.index_constituent.is_none())
        {
            return Err(no_active_constituents());
        }
        let mut has_active_constituents = false;
        let constituents = if manifest.tables.index_constituent.is_some() {
            store.read_index_constituent()?
        } else {
            Vec::new()
        };
        for m in constituents.into_iter().filter(|m| m.index_id == id) {
            if !has_active_constituents {
                let day = listed_dates.partition_point(|&d| d < m.in_date);
                has_active_constituents = listed_dates.get(day).is_some_and(|&d| m.is_active_on(d));
            }
            membership.entry(m.security_id).or_default().push(m);
        }
        if !for_signals && !has_active_constituents {
            return Err(no_active_constituents());
        }
    }
    if for_signals && obs_start >= stop {
        return Err(EvalError::DataError("no observation dates in range".into()));
    }
    if !for_signals && (stop - start < 2 || start == 0) {
        return Err(EvalError::DataError(
            "evaluation requires two trading dates and a prior observation".into(),
        ));
    }
    let (security_type, allowed_securities) = match &c.universe {
        UniverseSpec::Index(_) => {
            let first = dates[obs_start.saturating_sub(max_warmup_days)];
            let last = dates[stop - 1];
            let ids = membership
                .iter()
                .filter_map(|(&id, windows)| {
                    windows
                        .iter()
                        .any(|m| m.in_date <= last && m.out_date.is_none_or(|out| out > first))
                        .then_some(id)
                })
                .collect();
            (None, Some(ids))
        }
        UniverseSpec::AllStock => (Some(SecurityType::Stock), None),
        UniverseSpec::AllEtf => (Some(SecurityType::Etf), None),
    };
    let filter = PanelFilter {
        security_type,
        allowed_securities: allowed_securities.as_ref(),
    };
    let load_metadata_us = dur_us(stage.elapsed());
    let (panel, panel_timing) = MarketPanel::load_filtered_with_timing(
        store,
        dates[obs_start],
        dates[stop - 1],
        max_warmup_days,
        Some(benchmark),
        &filter,
    )?;
    let stage = Instant::now();
    let n = panel.securities.len();
    let mut mask = Vec::with_capacity(n * panel.dates.len());
    for (r, &date) in panel.dates.iter().enumerate() {
        for (i, s) in panel.securities.iter().enumerate() {
            let listed = date >= s.list_date && s.delist_date.is_none_or(|d| date < d);
            let old_enough =
                date.days_since_epoch() - s.list_date.days_since_epoch() >= c.min_list_days;
            let active = membership
                .get(&s.security_id)
                .is_some_and(|ms| ms.iter().any(|m| m.is_active_on(date)));
            let member = base_member(&c.universe, s.security_type, listed, old_enough, active);
            mask.push(member && panel.trade_status[r * n + i] == Some(TradeStatus::Trading));
        }
    }
    let mask = UniverseMask::new(panel.dates.len(), n, mask)?;
    let build_universe_mask_us = dur_us(stage.elapsed());
    Ok((
        panel,
        mask,
        panel_timing,
        load_metadata_us,
        build_universe_mask_us,
    ))
}

fn load_snapshot(
    store: &DataStore,
    c: &EvalConfig,
    max_warmup_days: usize,
    history_days: Option<usize>,
) -> Result<(EvalContext, ContextLoadTiming, Vec<f64>), EvalError> {
    let started = Instant::now();
    let mode = c.mode()?;
    let (mut panel, mask, panel_timing, load_metadata_us, build_universe_mask_us) =
        load_panel_and_mask(store, c, max_warmup_days, false)?;
    let eval_start = panel.dates.partition_point(|date| *date < c.start);
    let latest = panel.latest_trade_date;
    let benchmark = c.resolved_benchmark();
    let n = panel.securities.len();
    let mut industries = HashMap::<SecurityId, Vec<_>>::new();
    let stage = Instant::now();
    if mode.grouped() {
        let mut names = HashMap::new();
        for s in store.read_security_industry()? {
            let name = if mode == NeutralizeMode::Sector {
                s.sector
            } else {
                s.industry
            };
            let next = names.len();
            let group = match names.entry(name) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) if next + 1 < usize::from(MISSING_GROUP) => {
                    *entry.insert(next as u16)
                }
                Entry::Vacant(_) => {
                    return Err(EvalError::DataError(
                        "too many distinct observation groups".into(),
                    ));
                }
            };
            industries
                .entry(s.security_id)
                .or_default()
                .push((s.in_date, s.out_date, group));
        }
    }
    let obs_dates = panel.dates[panel.eval_start_idx..panel.dates.len() - 2].to_vec();
    let obs_groups = obs_dates
        .iter()
        .map(|&date| {
            panel
                .securities
                .iter()
                .map(|s| {
                    industries
                        .get(&s.security_id)
                        .and_then(|windows| {
                            windows
                                .iter()
                                .find(|(from, to, _)| *from <= date && to.is_none_or(|d| date < d))
                        })
                        .map_or(MISSING_GROUP, |v| v.2)
                })
                .collect()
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
                panel.trade_status[k] == Some(TradeStatus::Trading) && panel.volume[k] > 0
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
    for row in quote_start..panel.dates.len() {
        let (p, l): (Vec<_>, Vec<_>) = panel
            .securities
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let k = row * n + i;
                let delisted = s.delist_date.is_some_and(|d| panel.dates[row] >= d);
                let trading = !delisted
                    && panel.trade_status[k] == Some(TradeStatus::Trading)
                    && panel.volume[k] > 0;
                let (price, buy, sell) = crate::sim::execution_quote(
                    c.exec_price,
                    trading,
                    panel.last_adj_close[k],
                    [panel.adj_open[k], panel.raw_open[k], panel.raw_open[k]],
                    [panel.adj_vwap[k], panel.raw_low[k], panel.raw_high[k]],
                );
                let limited = trading && panel.has_price_limit[k] == BoolVal::True;
                (
                    price,
                    Restrictions::from_flags(
                        delisted,
                        !delisted && !trading,
                        limited && crate::sim::at_upper(buy, panel.limit_up[k]),
                        limited && crate::sim::at_lower(sell, panel.limit_down[k]),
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
    panel.release_eval_only_fields();
    let build_prices_limits_us = dur_us(stage.elapsed());
    let eval_dates = panel.dates[eval_start..].to_vec();
    Ok((
        EvalContext {
            latest,
            eval_dates,
            obs_dates,
            panel,
            mask,
            obs_groups,
            first,
            prices,
            limits,
            initial_price_history,
            mode,
            max_warmup_days,
            start: c.start,
            end: c.end,
            universe: c.universe.clone(),
            benchmark,
            min_list_days: c.min_list_days,
            exec_price: c.exec_price,
            decay: c.decay,
        },
        ContextLoadTiming {
            total_us: dur_us(started.elapsed()),
            load_metadata_us,
            panel_load: panel_timing.into(),
            build_universe_mask_us,
            read_industry_us,
            build_prices_limits_us,
        },
        price_history,
    ))
}

impl EvalContext {
    #[cfg(test)]
    pub(crate) fn fingerprint_fixture(c: &EvalConfig) -> Self {
        let dates: Vec<TradeDate> = [
            "2024-01-01",
            "2024-01-02",
            "2024-01-03",
            "2024-01-04",
            "2024-01-05",
            "2024-01-06",
        ]
        .map(|date| date.parse().unwrap())
        .into();
        let start = dates.iter().position(|&date| date == c.start).unwrap();
        let eval_start_idx = start.saturating_sub(c.decay.max(1));
        let securities: Vec<_> = (600000..600005)
            .map(|code| {
                let security_id: SecurityId = format!("{code}.SH").parse().unwrap();
                qsuite_core::SecurityInfo {
                    security_id,
                    security_type: SecurityType::Stock,
                    list_date: dates[0],
                    delist_date: None,
                    exchange: security_id.exchange(),
                    board: qsuite_core::Board::Main,
                    display_name: code.to_string(),
                    tick_size: None,
                    min_order_qty: None,
                    order_qty_step: None,
                    settlement_cycle: None,
                    fee_type: None,
                }
            })
            .collect();
        let n = securities.len();
        let cells = dates.len() * n;
        let mut adj_close = vec![1.0; cells];
        adj_close[2 * n..3 * n].copy_from_slice(&[2.0, 6.0, 9.0, 12.0, 15.0]);
        let mut risk_status = vec![Some(RiskStatus::Normal); cells];
        risk_status[2 * n + 3] = Some(RiskStatus::St);
        risk_status[3 * n..4 * n].fill(Some(RiskStatus::St));
        let mut mask = vec![true; cells];
        mask[2 * n + 4..4 * n].fill(false);
        let latest = *dates.last().unwrap();
        let end = c.end.unwrap_or(latest);
        let stop = dates.partition_point(|&date| date <= end);
        let panel = MarketPanel {
            dataset_store: None,
            eval_start_idx,
            dates: dates.clone(),
            securities,
            latest_trade_date: latest,
            adj_close,
            adj_high: vec![1.0; cells],
            adj_low: vec![1.0; cells],
            adj_volume: vec![1.0; cells],
            adj_factor: vec![1.0; cells],
            adj_open: vec![1.0; cells],
            adj_vwap: vec![1.0; cells],
            amount: vec![1.0; cells],
            cap: vec![1.0; cells],
            circ_cap: vec![1.0; cells],
            raw_close: vec![1.0; cells],
            pre_close: vec![1.0; cells],
            raw_open: vec![1.0; cells],
            raw_low: vec![1.0; cells],
            raw_high: vec![1.0; cells],
            last_adj_close: vec![1.0; cells],
            list_days: vec![60.0; cells],
            sector_group: vec![MISSING_GROUP; cells],
            industry_group: vec![MISSING_GROUP; cells],
            subindustry_group: vec![MISSING_GROUP; cells],
            is_st: vec![BoolVal::False; cells],
            bench_open: vec![1.0; dates.len()],
            bench_close: vec![1.0; dates.len()],
            bench_amount: vec![1.0; dates.len()],
            risk_status,
            trade_status: vec![Some(TradeStatus::Trading); cells],
            volume: vec![1; cells],
            has_price_limit: vec![BoolVal::False; cells],
            limit_up: vec![1.0; cells],
            limit_down: vec![1.0; cells],
        };
        let mode = c.mode().unwrap();
        let groups = match mode {
            NeutralizeMode::Sector => vec![0, 0, 1, MISSING_GROUP, MISSING_GROUP],
            NeutralizeMode::Industry => vec![0, 1, 1, MISSING_GROUP, MISSING_GROUP],
            NeutralizeMode::Market | NeutralizeMode::None => vec![MISSING_GROUP; n],
        };
        let eval_dates = dates[start..stop].to_vec();
        let obs_dates = dates[eval_start_idx..stop - 2].to_vec();
        Self {
            latest,
            obs_groups: vec![groups; obs_dates.len()],
            first: start - eval_start_idx - 1,
            prices: vec![vec![1.0; n]; eval_dates.len()],
            limits: vec![vec![Restrictions::default(); n]; eval_dates.len() - 1],
            eval_dates,
            obs_dates,
            panel,
            mask: UniverseMask::new(dates.len(), n, mask).unwrap(),
            initial_price_history: vec![None; n],
            mode,
            max_warmup_days: eval_start_idx,
            start: c.start,
            end: c.end,
            universe: c.universe.clone(),
            benchmark: c.resolved_benchmark(),
            min_list_days: c.min_list_days,
            exec_price: c.exec_price,
            decay: c.decay,
        }
    }

    pub(crate) fn security_count(&self) -> usize {
        self.panel.securities.len()
    }

    pub(crate) fn sample_observation_range(&self) -> std::ops::Range<usize> {
        self.first..self.obs_dates.len().min(self.obs_groups.len())
    }
    pub(crate) fn observation_mask_count(&self, observation: usize) -> usize {
        let row = self.panel.eval_start_idx + observation;
        (0..self.security_count())
            .filter(|&i| self.mask.get(row, i))
            .count()
    }

    pub(crate) fn check_config(&self, c: &EvalConfig) -> Result<(), EvalError> {
        if c.start != self.start
            || c.end != self.end
            || c.universe != self.universe
            || c.resolved_benchmark() != self.benchmark
            || c.min_list_days != self.min_list_days
            || c.mode()? != self.mode
            || c.exec_price != self.exec_price
            || c.decay != self.decay
        {
            return Err(EvalError::InvalidConfig(
                "evaluation configuration does not match the loaded context".into(),
            ));
        }
        Ok(())
    }

    pub fn load_tushare_columns(
        &self,
        fields: impl IntoIterator<Item = BuiltinField>,
    ) -> Result<LoadedColumns, EvalError> {
        Ok(load_tushare_columns(&self.panel, fields)?)
    }

    pub(crate) fn evaluate_factor_signal(
        &self,
        checked: &CheckedFactor,
        loaded: Option<&LoadedColumns>,
    ) -> Result<(Vec<f64>, ExprEvalTimingSummary), EvalError> {
        self.check_warmup(checked.warmup_days)?;
        let (output, timing) = match loaded {
            Some(loaded) => {
                evaluate_on_panel_with_loaded_and_timing(checked, &self.panel, &self.mask, loaded)?
            }
            None => evaluate_on_panel_with_timing(checked, &self.panel, &self.mask)?,
        };
        Ok((output.values, timing.into()))
    }

    fn check_warmup(&self, warmup_days: usize) -> Result<(), EvalError> {
        if warmup_days > self.max_warmup_days {
            return Err(EvalError::InvalidConfig(format!(
                "factor warmup of {warmup_days} days exceeds context maximum of {} days",
                self.max_warmup_days
            )));
        }
        Ok(())
    }

    pub(crate) fn build_sample_from_factor_signal(
        &self,
        values: &[f64],
        warmup_days: usize,
    ) -> Result<Sample<'_>, EvalError> {
        self.check_warmup(warmup_days)?;
        let cols = self.security_count();
        let full_len = (self.panel.dates.len() - self.panel.eval_start_idx) * cols;
        let values = if values.len() == full_len {
            &values[..self.obs_dates.len() * cols]
        } else {
            values
        };
        self.build_sample_from_values(values, warmup_days)
    }

    pub(crate) fn build_sample_from_values(
        &self,
        signal_values: &[f64],
        warmup_days: usize,
    ) -> Result<Sample<'_>, EvalError> {
        let n = self.security_count();
        let expected = self.obs_dates.len() * n;
        if signal_values.len() != expected {
            return Err(EvalError::InvalidConfig(format!(
                "signal matrix has {} values, expected {expected}",
                signal_values.len()
            )));
        }
        let observations = self
            .obs_dates
            .iter()
            .zip(&self.obs_groups)
            .enumerate()
            .map(|(o, (&date, groups))| {
                let row = self.panel.eval_start_idx + o;
                let signal = signal_values[o * n..(o + 1) * n].to_vec();
                let members = (0..n)
                    .filter(|&i| {
                        investable(
                            self.mask.get(row, i),
                            self.panel.risk_status[row * n + i],
                            signal[i],
                            self.mode,
                            groups[i],
                        )
                    })
                    .collect();
                Observation {
                    date,
                    members,
                    signal,
                    groups,
                }
            })
            .collect();
        Ok(Sample {
            observations,
            first: self.first,
            dates: Cow::Borrowed(&self.eval_dates),
            prices: Cow::Borrowed(&self.prices),
            limits: Cow::Borrowed(&self.limits),
            initial_price_history: &self.initial_price_history,
            load_row: self.panel.eval_start_idx.saturating_sub(warmup_days),
        })
    }
}
