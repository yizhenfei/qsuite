use super::*;
use crate::{ExecPriceMode, metrics};
fn sample<'a>(signals: &[Vec<f64>], prices: Vec<Vec<f64>>, groups: &'a [u16]) -> Sample<'a> {
    let dates: Vec<TradeDate> = [
        "2023-12-28",
        "2023-12-29",
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
    ]
    .iter()
    .map(|s| s.parse().unwrap())
    .collect();
    let n = prices[0].len();
    Sample {
        observations: signals
            .iter()
            .enumerate()
            .map(|(t, s)| Observation {
                date: dates[t],
                members: (0..n).collect(),
                signal: s.clone(),
                groups,
            })
            .collect(),
        first: 0,
        dates: dates[1..=prices.len()].to_vec().into(),
        limits: vec![vec![Restrictions::default(); n]; signals.len()].into(),
        prices: prices.into(),
        initial_price_history: &[],
        load_row: 0,
    }
}
fn config(s: &Sample<'_>) -> EvalConfig {
    let mut c = EvalConfig::new(s.dates[0]);
    c.truncation = 0.0;
    c.booksize = 100.0;
    c
}
fn near(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-10, "{a} != {b}");
}
#[test]
fn one_holding_day_and_nonoverlapping_ic() {
    let signal: Vec<_> = (0..10).map(f64::from).collect();
    let two_dates = sample(
        std::slice::from_ref(&signal),
        vec![vec![10.; 10]; 2],
        &[MISSING_GROUP; 10],
    );
    let c = config(&two_dates);
    let s = simulate(&two_dates, &c, NeutralizeMode::Market);
    assert_eq!(s.daily.len(), 1);
    let p = metrics::portfolio(&s.daily, c.booksize, true);
    assert!(p.ann_excess_vol.is_none() && p.ir.is_none() && p.fitness.is_none());
    assert!(
        p.margin_bps.is_none() && p.two_sided_turnover.is_none() && p.one_sided_turnover.is_none()
    );
    assert_eq!(s.ic[0].obs_date, two_dates.observations[0].date);
    let mut three = sample(
        &[signal.clone(), signal.clone(), signal],
        vec![vec![10.; 10]; 4],
        &[MISSING_GROUP; 10],
    );
    let mut c = config(&three);
    c.ic_horizon = 2;
    let s = simulate(&three, &c, NeutralizeMode::Market);
    assert_eq!(s.ic.len(), 1);
    assert_eq!(s.ic[0].ic, 0.0);
    three.limits.to_mut()[0][0] = Restrictions::from_flags(false, false, true, false);
    let s = simulate(&three, &c, NeutralizeMode::Market);
    assert!(s.ic.is_empty());
}

#[test]
fn sector_beta_cancels_with_unequal_positive_legs() {
    let s = sample(
        &[vec![-3., 3., -1., 1.]],
        vec![vec![100.; 4], vec![110., 110., 100., 100.]],
        &[0, 0, 1, 1],
    );
    let sim = simulate(&s, &config(&s), NeutralizeMode::Sector);
    near(sim.daily[0].raw_pnl, 7.5);
    assert!(sim.daily[0].excess_pnl.abs() < 1e-12);
}
#[test]
fn suspended_prices_telescope_and_limits_depend_on_execution_mode() {
    for (mode, start, end, up, down) in [
        (ExecPriceMode::Open, 8., 32., true, true),
        (ExecPriceMode::Vwap, 4., 16., false, false),
    ] {
        let quote = |trading, open, vwap| {
            execution_quote(
                mode,
                trading,
                16.,
                (open, (at_upper(10., 10.), at_lower(10., 10.))),
                (vwap, (at_upper(9., 10.), at_lower(11., 10.))),
            )
        };
        let (first, buy, sell) = quote(true, 8., 4.);
        let prices = [
            first,
            quote(false, 0., 0.).0,
            quote(false, 0., 0.).0,
            quote(true, 32., 16.).0,
        ];
        assert_eq!(
            prices
                .windows(2)
                .map(|p| 1. + period_return(p[0], p[1]).unwrap())
                .product::<f64>(),
            end / start
        );
        assert_eq!(buy, up);
        assert_eq!(sell, down);
        let (_, buy, sell) =
            execution_quote(mode, true, 0., (10., (true, true)), (10., (true, true)));
        assert!(buy && sell);
    }
}
#[test]
fn freezes_block_only_the_constrained_direction() {
    let mut stats = ConstraintStats::default();
    let flag = Restrictions::from_flags(false, false, true, false);
    assert_eq!(execute(20., 10., flag, &mut stats), 10.);
    assert_eq!(execute(0., 10., flag, &mut stats), 0.);
    let flag = Restrictions::from_flags(false, false, false, true);
    assert_eq!(execute(0., 10., flag, &mut stats), 10.);
    let flag = Restrictions::from_flags(false, true, false, true);
    assert_eq!(execute(20., 10., flag, &mut stats), 10.);
    let flag = Restrictions::from_flags(true, true, false, true);
    assert_eq!(execute(20., 10., flag, &mut stats), 0.);
    assert_eq!(
        (
            stats.limit_up_blocked_count,
            stats.limit_down_blocked_count,
            stats.suspended_blocked_count
        ),
        (1, 1, 1)
    );
}
#[test]
fn iterative_cap_redistributes_and_decay_reduces_turnover() {
    let s = sample(
        &[vec![1., 0., 0.], vec![0., 1., 0.], vec![1., 0., 0.]],
        vec![vec![1.; 3]; 4],
        &[MISSING_GROUP; 3],
    );
    let obs = &s.observations[0];
    let mut weights = [0.8, 0.15, 0.05];
    truncate(&mut weights, obs, &groups(obs), NeutralizeMode::None, 0.4);
    for (a, b) in weights.into_iter().zip([0.4, 0.4, 0.2]) {
        near(a, b);
    }
    let mut c = config(&s);
    let turnover = |c: &EvalConfig| {
        simulate(&s, c, NeutralizeMode::None).daily[1..]
            .iter()
            .map(|r| r.two_sided_turnover)
            .sum::<f64>()
    };
    let original = turnover(&c);
    c.decay = 2;
    assert!(turnover(&c) < original);
}
#[test]
fn predictive_panel_matches_ic_pnl_and_year_boundaries() {
    // Buy only the highest-ranked stock. Signals run from -8 to +1.
    let x: Vec<_> = (0..10).map(|i| f64::from(i) - 8.).collect();
    let y: Vec<_> = x.iter().rev().copied().collect();
    let p1: Vec<_> = (0..10).map(|i| 100. + f64::from(i)).collect();
    let p2 = p1
        .iter()
        .enumerate()
        .map(|(i, p)| p * (1. + (9 - i) as f64 * 0.02))
        .collect();
    let s = sample(&[x, y], vec![vec![100.; 10], p1, p2], &[MISSING_GROUP; 10]);
    let c = config(&s);
    let sim = simulate(&s, &c, NeutralizeMode::None);
    assert_eq!(sim.ic.len(), 2);
    for row in &sim.ic {
        near(row.ic, 1.);
        near(row.rank_ic, 1.);
    }
    near(
        metrics::quantiles(sim.quantiles).monotonicity_corr.unwrap(),
        1.,
    );
    let p = metrics::portfolio(&sim.daily, 100., true);
    near(p.excess_pnl, 13.5);
    near(p.ann_excess_return, 0.0675 * 242.);
    let ir = 3.0 * (121.0_f64).sqrt();
    near(p.ir.unwrap(), ir);
    near(p.margin_bps.unwrap(), 450.);
    near(p.fitness.unwrap(), ir * (p.ann_excess_return / 2.).sqrt());
    near(p.max_drawdown, 0.);
    assert_eq!(p.max_dd_days, 0);
    let years = metrics::yearly(&sim.daily, 100.);
    assert_eq!(years[0].year, 2023);
    assert_eq!(years[1].year, 2024);
    assert!(
        years[0].one_sided_turnover.is_none()
            && years[0].ir.is_none()
            && years[0].fitness.is_none()
            && years[0].margin_bps.is_none()
    );
    near(years[1].one_sided_turnover.unwrap(), 1.);
    let mut loss = sim.daily;
    loss[0].excess_pnl = -2.;
    loss[1].excess_pnl = -3.;
    let p = metrics::portfolio(&loss, 100., true);
    near(p.max_drawdown, 0.05);
    assert_eq!(p.max_dd_days, 2);
}
