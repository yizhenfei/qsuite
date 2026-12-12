#[cfg(test)]
use crate::UniverseSpec;
use crate::{ContextLoadTiming, EvalConfig, EvalError, ExprEvalTimingSummary, NeutralizeMode};
use qsuite_core::{RiskStatus, TradeDate};
#[cfg(test)]
use qsuite_core::{SecurityId, SecurityType, TradeStatus};
pub(crate) use qsuite_data_engine::Restrictions;
use qsuite_data_engine::{DataEngine, DataView};
#[cfg(test)]
use qsuite_factor::{BoolVal, MarketPanel, UniverseMask};
use qsuite_factor::{CheckedFactor, FieldSet, MISSING_GROUP, evaluate_on_panel_with_timing};
use std::borrow::Cow;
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

pub struct EvalContext<'a>(pub &'a DataView);
impl std::ops::Deref for EvalContext<'_> {
    type Target = DataView;
    fn deref(&self) -> &DataView {
        self.0
    }
}
impl<'a> EvalContext<'a> {
    pub(crate) fn mode(&self) -> NeutralizeMode {
        self.sim_context
            .map_or(NeutralizeMode::None, |sim| sim.neutralize)
    }
    pub fn prepare(
        engine: &'a mut DataEngine,
        config: &EvalConfig,
        warmup: usize,
        fields: FieldSet,
    ) -> Result<Self, EvalError> {
        Ok(Self(engine.prepare(&config.data_request(warmup, fields)?)?))
    }
    pub fn load(
        engine: &'a mut DataEngine,
        config: &EvalConfig,
        warmup: usize,
    ) -> Result<Self, EvalError> {
        Self::prepare(engine, config, warmup, FieldSet::new())
    }
    pub fn load_with_timing(
        engine: &'a mut DataEngine,
        config: &EvalConfig,
        warmup: usize,
        fields: FieldSet,
    ) -> Result<(Self, ContextLoadTiming), EvalError> {
        let ctx = Self::prepare(engine, config, warmup, fields)?;
        let timing = ctx.load_timing.clone();
        Ok((ctx, timing))
    }
    #[cfg(test)]
    pub(crate) fn fingerprint_fixture(c: &EvalConfig) -> DataView {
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
            loaded: Default::default(),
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
        DataView {
            load_timing: Default::default(),
            price_history: vec![],
            sim_context: c.data_request(0, FieldSet::new()).unwrap().sim_context,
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
            max_warmup_days: eval_start_idx,
            start: c.start,
            end: c.end,
            universe: c.universe.clone(),
            benchmark: c.resolved_benchmark(),
            min_list_days: c.min_list_days,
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
        let mode = c.mode()?;
        if !self.sim_context.is_some_and(|sim| {
            sim.neutralize == mode && sim.exec_price == c.exec_price && sim.decay == c.decay
        }) || c.start != self.start
            || c.end != self.end
            || c.universe != self.universe
            || c.resolved_benchmark() != self.benchmark
            || c.min_list_days != self.min_list_days
        {
            return Err(EvalError::InvalidConfig(
                "evaluation configuration does not match the loaded context".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn evaluate_factor_signal(
        &self,
        checked: &CheckedFactor,
    ) -> Result<(Vec<f64>, ExprEvalTimingSummary), EvalError> {
        self.check_warmup(checked.warmup_days)?;
        let (output, timing) =
            evaluate_on_panel_with_timing(checked, self.panel_view(), self.mask())?;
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
                            self.mode(),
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
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn restrictions_use_one_byte() {
        assert_eq!(std::mem::size_of::<Restrictions>(), 1);
    }

    #[test]
    fn risk_and_neutralization_filter_investable_members() {
        for risk in [RiskStatus::St, RiskStatus::Delisting] {
            assert!(!investable(
                true,
                Some(risk),
                1.0,
                NeutralizeMode::Market,
                MISSING_GROUP
            ));
        }
        let mut config = EvalConfig::new("2024-01-03".parse().unwrap());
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
