use crate::{
    EvalConfig, EvalError, ExprEvalTimingSummary, NeutralizeMode, PanelLoadTimingSummary,
    SampleBuildTimingSummary, UniverseSpec, timing::dur_us,
};
use qsuite_core::{RiskStatus, SecurityId, SecurityType, TradeDate, TradeStatus};
use qsuite_factor::{
    BoolVal, CheckedFactor, MarketPanel, UniverseMask, evaluate_on_panel_with_timing,
};
use qsuite_store::DataStore;
use std::collections::HashMap;
use std::time::Instant;

#[cfg(test)]
mod tests {
    use super::*;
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
                None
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
                investable(true, Some(RiskStatus::Normal), 1.0, mode, None),
                !mode.grouped()
            );
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Restrictions {
    pub delisted: bool,
    pub suspended: bool,
    pub up: bool,
    pub down: bool,
}
pub(crate) struct Observation {
    pub date: TradeDate,
    pub members: Vec<usize>,
    pub signal: Vec<f64>,
    // Group identifiers refer to sector/industry names interned across the snapshot.
    pub groups: Vec<Option<usize>>,
}
pub(crate) struct Sample {
    pub observations: Vec<Observation>,
    pub first: usize,
    pub dates: Vec<TradeDate>,
    pub prices: Vec<Vec<f64>>,
    pub limits: Vec<Vec<Restrictions>>,
    pub latest: TradeDate,
}
fn investable(
    member: bool,
    risk: Option<RiskStatus>,
    signal: f64,
    mode: NeutralizeMode,
    group: Option<usize>,
) -> bool {
    member
        && risk == Some(RiskStatus::Normal)
        && signal.is_finite()
        && (!mode.grouped() || group.is_some())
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
pub(crate) struct UniverseLoadTiming {
    pub load_metadata_us: u64,
    pub panel_load: PanelLoadTimingSummary,
    pub build_universe_mask_us: u64,
    pub expr_eval: ExprEvalTimingSummary,
    pub sample_build: SampleBuildTimingSummary,
}

pub(crate) fn load(
    store: &DataStore,
    c: &EvalConfig,
    mode: NeutralizeMode,
    checked: &CheckedFactor,
) -> Result<(Sample, UniverseLoadTiming), EvalError> {
    let stage = Instant::now();
    let latest = store.read_manifest()?.latest_trade_date()?;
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
    if stop - start < 2 || start == 0 {
        return Err(EvalError::DataError(
            "evaluation requires two trading dates and a prior observation".into(),
        ));
    }
    let obs_start = start.saturating_sub(c.decay.max(1));
    let bench = if let UniverseSpec::Index(id) = &c.universe {
        if !store
            .read_security_info()?
            .iter()
            .any(|s| s.security_id == *id && s.security_type == SecurityType::Index)
        {
            return Err(EvalError::InvalidConfig(format!("unknown index {id}")));
        }
        Some(*id)
    } else {
        None
    };
    let mut membership = HashMap::<SecurityId, Vec<_>>::new();
    if let Some(id) = &bench {
        for m in store
            .read_index_constituent()?
            .into_iter()
            .filter(|m| m.index_id == *id)
        {
            membership.entry(m.security_id).or_default().push(m);
        }
        if membership.is_empty() {
            return Err(EvalError::DataError(format!(
                "missing constituents for {id}"
            )));
        }
    }
    let load_metadata_us = dur_us(stage.elapsed());
    let (panel, panel_timing) = MarketPanel::load_with_timing(
        store,
        dates[obs_start],
        dates[stop - 1],
        checked.warmup_days,
        bench,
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
    let (output, expr_timing) = evaluate_on_panel_with_timing(checked, &panel, &mask)?;
    let sample_started = Instant::now();
    let mut industries = HashMap::<SecurityId, Vec<_>>::new();
    let mut read_industry_us = 0;
    if mode.grouped() {
        let stage = Instant::now();
        let mut names = HashMap::new();
        for s in store.read_security_industry()? {
            let name = if mode == NeutralizeMode::Sector {
                s.sector
            } else {
                s.industry
            };
            let next = names.len();
            let group = *names.entry(name).or_insert(next);
            industries
                .entry(s.security_id)
                .or_default()
                .push((s.in_date, s.out_date, group));
        }
        read_industry_us = dur_us(stage.elapsed());
    }
    let stage = Instant::now();
    let first = start - obs_start - 1;
    let mut observations = vec![];
    for (o, &date) in output.dates.iter().take(output.dates.len() - 2).enumerate() {
        let row = panel.eval_start_idx + o;
        let signal = output.values[o * n..(o + 1) * n].to_vec();
        let mut members = vec![];
        let mut groups = vec![None; n];
        for (i, s) in panel.securities.iter().enumerate() {
            groups[i] = industries
                .get(&s.security_id)
                .and_then(|v| {
                    v.iter()
                        .find(|(from, to, _)| *from <= date && to.is_none_or(|d| date < d))
                })
                .map(|v| v.2);
            if investable(
                mask.get(row, i),
                panel.risk_status[row * n + i],
                signal[i],
                mode,
                groups[i],
            ) {
                members.push(i);
            }
        }
        observations.push(Observation {
            date,
            members,
            signal,
            groups,
        });
    }
    let build_observations_us = dur_us(stage.elapsed());
    let stage = Instant::now();
    let mut prices = vec![];
    let mut limits = vec![];
    for row in panel.eval_start_idx + first + 1..panel.dates.len() {
        let (p, l) = panel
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
                    Restrictions {
                        delisted,
                        suspended: !delisted && !trading,
                        up: limited && crate::sim::at_upper(buy, panel.limit_up[k]),
                        down: limited && crate::sim::at_lower(sell, panel.limit_down[k]),
                    },
                )
            })
            .unzip();
        prices.push(p);
        if row + 1 < panel.dates.len() {
            limits.push(l);
        }
    }
    let build_prices_limits_us = dur_us(stage.elapsed());
    let sample = Sample {
        observations,
        first,
        prices,
        limits,
        latest,
        dates: dates[start..stop].to_vec(),
    };
    let sample_build = SampleBuildTimingSummary {
        total_us: dur_us(sample_started.elapsed()),
        read_industry_us,
        build_observations_us,
        build_prices_limits_us,
    };
    Ok((
        sample,
        UniverseLoadTiming {
            load_metadata_us,
            panel_load: panel_timing.into(),
            build_universe_mask_us,
            expr_eval: expr_timing.into(),
            sample_build,
        },
    ))
}
