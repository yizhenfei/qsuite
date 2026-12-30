#[cfg(test)]
use crate::UniverseSpec;
use crate::{
    ContextLoadTiming, EvalConfig, EvalConfigExt, EvalError, ExprEvalTimingSummary, NeutralizeMode,
};
use qsuite_core::{RiskStatus, TradeDate};
#[cfg(test)]
use qsuite_core::{SecurityId, SecurityType, TradeStatus};
pub(crate) use qsuite_data_engine::Restrictions;
use qsuite_data_engine::{DataEngine, DataView};
use qsuite_factor::{CheckedFactor, FieldSet, MISSING_GROUP, evaluate_on_panel_with_timing};
#[cfg(test)]
use qsuite_factor::{MarketPanel, UniverseMask};
use std::borrow::Cow;
pub(crate) struct Observation<'a> {
    pub date: TradeDate,
    pub members: Vec<usize>,
    pub signal: &'a [f64],
    // Group identifiers refer to sector/industry names interned across the snapshot.
    pub groups: &'a [u16],
    // Point-in-Time circulating market cap row when neutralize mode uses size.
    pub circ_cap: Option<&'a [f64]>,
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
    circ_cap: Option<f64>,
) -> bool {
    member
        && risk == Some(RiskStatus::Normal)
        && signal.is_finite()
        && (!mode.grouped() || group != MISSING_GROUP)
        && (!mode.uses_size() || circ_cap.is_some_and(|c| c.is_finite() && c > 0.0))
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
        use qsuite_factor::ColumnBuffer;
        let panel = MarketPanel {
            market: qsuite_core::MarketDomain::CnA,
            interval: qsuite_core::BarInterval::D1,
            asset_ids: securities
                .iter()
                .map(|s| s.security_id.to_string())
                .collect(),
            calendar_offset: 0,
            loaded: qsuite_factor::LoadedColumns {
                numeric: [(
                    qsuite_factor::BuiltinField::AdjClose,
                    ColumnBuffer::contiguous(adj_close, n),
                )]
                .into(),
                ..Default::default()
            },
            eval_start_idx,
            bar_times: dates
                .iter()
                .copied()
                .map(qsuite_core::BarTime::from_cn_a_trade_date)
                .collect(),
            securities,
            latest_bar_time: qsuite_core::BarTime::from_cn_a_trade_date(latest),
            adj_factor: ColumnBuffer::contiguous(vec![1.0; cells], n),
            sector_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; cells], n),
            industry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; cells], n),
            subindustry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; cells], n),
            risk_status: ColumnBuffer::contiguous(risk_status, n),
            trade_status: ColumnBuffer::contiguous(vec![Some(TradeStatus::Trading); cells], n),
        };
        let mode = c.validate_mode().unwrap();
        let groups = match mode.group_level() {
            qsuite_factor_types::eval::NeutralizeGroupLevel::Sector => {
                vec![0, 0, 1, MISSING_GROUP, MISSING_GROUP]
            }
            qsuite_factor_types::eval::NeutralizeGroupLevel::Industry => {
                vec![0, 1, 1, MISSING_GROUP, MISSING_GROUP]
            }
            qsuite_factor_types::eval::NeutralizeGroupLevel::None => vec![MISSING_GROUP; n],
        };
        let eval_dates = dates[start..stop].to_vec();
        let obs_dates = dates[eval_start_idx..stop - 2].to_vec();
        DataView {
            sample_source: None,
            manifest_id: qsuite_data_engine::ManifestId::digest(b"fixture"),
            prepare_stats: Default::default(),
            load_timing: Default::default(),
            price_history: vec![],
            sim_context: c.data_request(0, FieldSet::new()).unwrap().sim_context,
            latest,
            obs_groups: vec![groups; obs_dates.len()],
            first: start - eval_start_idx - 1,
            prices: vec![vec![1.0; n]; eval_dates.len()],
            limits: vec![vec![Restrictions::default(); n]; eval_dates.len() - 1],
            dates: dates.clone(),
            eval_dates,
            obs_dates,
            panel,
            fingerprint_columns: None,
            scope_mask: None,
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
    /// Expressions use the original panel mask. Membership in the observation
    /// sample is determined on T, without filtering any forward prices.
    pub(crate) fn sample_mask(&self) -> &qsuite_factor::UniverseMask {
        self.scope_mask.as_ref().unwrap_or_else(|| self.mask())
    }
    pub(crate) fn observation_mask_count(&self, observation: usize) -> usize {
        let row = self.panel.eval_start_idx + observation;
        self.sample_mask()
            .row(row)
            .iter()
            .filter(|&&member| member)
            .count()
    }

    pub(crate) fn check_config(&self, c: &EvalConfig) -> Result<(), EvalError> {
        if self.prices.is_empty() {
            return Err(EvalError::InvalidConfig("missing simulation prices".into()));
        }
        self.check_projection_config(c)
    }

    pub(crate) fn check_projection_config(&self, c: &EvalConfig) -> Result<(), EvalError> {
        let mode = c.validate_mode()?;
        if !self.sim_context.is_some_and(|sim| {
            sim.neutralize == mode
                && sim.exec_price == c.exec_price
                && sim.decay == c.decay
                && sim.scope_universe == c.scope_universe
        }) || c.scope_universe.is_some() != self.scope_mask.is_some()
            || c.start != self.start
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

    pub(crate) fn check_warmup(&self, warmup_days: usize) -> Result<(), EvalError> {
        if warmup_days > self.max_warmup_days {
            return Err(EvalError::InvalidConfig(format!(
                "factor warmup of {warmup_days} days exceeds context maximum of {} days",
                self.max_warmup_days
            )));
        }
        Ok(())
    }

    pub(crate) fn observation_values<'s>(
        &self,
        values: &'s [f64],
        warmup_days: usize,
    ) -> Result<&'s [f64], EvalError> {
        self.check_warmup(warmup_days)?;
        let cols = self.security_count();
        let full_len = (self.panel.rows() - self.panel.eval_start_idx) * cols;
        let values = if values.len() == full_len {
            &values[..self.obs_dates.len() * cols]
        } else {
            values
        };
        self.check_signal_length(values)?;
        Ok(values)
    }

    fn check_signal_length(&self, signal_values: &[f64]) -> Result<(), EvalError> {
        let n = self.security_count();
        let expected = self.obs_dates.len() * n;
        if signal_values.len() != expected {
            return Err(EvalError::InvalidConfig(format!(
                "signal matrix has {} values, expected {expected}",
                signal_values.len()
            )));
        }
        Ok(())
    }

    pub(crate) fn observation_at<'s>(
        &'s self,
        values: &'s [f64],
        o: usize,
        members: Vec<usize>,
    ) -> Observation<'s> {
        let n = self.security_count();
        self.observation_row(&values[o * n..(o + 1) * n], o, members)
    }

    pub(crate) fn observation_row<'s>(
        &'s self,
        signal: &'s [f64],
        o: usize,
        mut members: Vec<usize>,
    ) -> Observation<'s> {
        let n = self.security_count();
        let row = self.panel.eval_start_idx + o;
        let mask = self.sample_mask().row(row);
        let groups = &self.obs_groups[o];
        let risk = self.panel.risk_status.row(row);
        let mode = self.mode();
        let circ_cap = if mode.uses_size() {
            self.panel
                .loaded
                .numeric
                .get(&qsuite_factor::BuiltinField::CircCap)
                .map(|col| col.row(row))
        } else {
            None
        };
        members.clear();
        members.extend((0..n).filter(|&i| {
            investable(
                mask[i],
                risk[i],
                signal[i],
                mode,
                groups[i],
                circ_cap.map(|r| r[i]),
            )
        }));
        Observation {
            date: self.obs_dates[o],
            members,
            signal,
            groups,
            circ_cap,
        }
    }

    pub(crate) fn build_sample_from_factor_signal<'s>(
        &'s self,
        values: &'s [f64],
        warmup_days: usize,
    ) -> Result<Sample<'s>, EvalError> {
        let values = self.observation_values(values, warmup_days)?;
        Ok(self.sample_for_values(values, warmup_days))
    }

    pub(crate) fn build_sample_from_values<'s>(
        &'s self,
        signal_values: &'s [f64],
        warmup_days: usize,
    ) -> Result<Sample<'s>, EvalError> {
        self.check_signal_length(signal_values)?;
        Ok(self.sample_for_values(signal_values, warmup_days))
    }

    fn sample_for_values<'s>(&'s self, signal_values: &'s [f64], warmup_days: usize) -> Sample<'s> {
        let observations = (0..self.obs_dates.len().min(self.obs_groups.len()))
            .map(|o| self.observation_at(signal_values, o, Vec::new()))
            .collect();
        Sample {
            observations,
            ..self.sample_window(warmup_days)
        }
    }

    /// Borrow the trading window without materializing any signal observations.
    pub(crate) fn sample_window(&self, warmup_days: usize) -> Sample<'_> {
        Sample {
            observations: Vec::new(),
            first: self.first,
            dates: Cow::Borrowed(&self.eval_dates),
            prices: Cow::Borrowed(&self.prices),
            limits: Cow::Borrowed(&self.limits),
            initial_price_history: &self.initial_price_history,
            load_row: self.panel.eval_start_idx.saturating_sub(warmup_days),
        }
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
                MISSING_GROUP,
                None,
            ));
        }
        let mut config = EvalConfig::new("2024-01-03".parse().unwrap());
        config.universe = UniverseSpec::AllEtf;
        for mode in [
            NeutralizeMode::Sector,
            NeutralizeMode::Industry,
            NeutralizeMode::Market,
            NeutralizeMode::None,
            NeutralizeMode::MarketSize,
            NeutralizeMode::SectorSize,
            NeutralizeMode::IndustrySize,
        ] {
            config.neutralize = Some(mode);
            assert_eq!(
                matches!(
                    config.validate_mode(),
                    Err(crate::EvalTypeError::InvalidConfig(_))
                ),
                mode.requires_stock_universe()
            );
            assert_eq!(
                investable(
                    true,
                    Some(RiskStatus::Normal),
                    1.0,
                    mode,
                    MISSING_GROUP,
                    Some(1e9)
                ),
                !mode.grouped()
            );
            if mode.uses_size() {
                for bad in [None, Some(0.0), Some(-1.0), Some(f64::NAN)] {
                    assert!(!investable(
                        true,
                        Some(RiskStatus::Normal),
                        1.0,
                        mode,
                        0,
                        bad
                    ));
                }
            }
        }
    }
}
