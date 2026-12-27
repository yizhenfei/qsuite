use super::*;
use crate::{ExecPriceMode, metrics};
use qsuite_core::TradeDate;
fn sample<'a>(signals: &'a [Vec<f64>], prices: Vec<Vec<f64>>, groups: &'a [u16]) -> Sample<'a> {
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
                signal: s,
                groups,
                circ_cap: None,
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
    let signals = [signal.clone(), signal.clone(), signal];
    let mut three = sample(&signals, vec![vec![10.; 10]; 4], &[MISSING_GROUP; 10]);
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
    let signals = [vec![-3., 3., -1., 1.]];
    let s = sample(
        &signals,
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
    let signals = [vec![1., 0., 0.], vec![0., 1., 0.], vec![1., 0., 0.]];
    let s = sample(&signals, vec![vec![1.; 3]; 4], &[MISSING_GROUP; 3]);
    let obs = &s.observations[0];
    let mut weights = [0.8, 0.15, 0.05];
    truncate(
        &mut weights,
        obs,
        &mut CrossSectionNeutralizer::default(),
        NeutralizeMode::None,
        0.4,
    );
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
    let signals = [x, y];
    let s = sample(&signals, vec![vec![100.; 10], p1, p2], &[MISSING_GROUP; 10]);
    let c = config(&s);
    let sim = simulate(&s, &c, NeutralizeMode::None);
    assert_eq!(sim.ic.len(), 2);
    for row in &sim.ic {
        near(row.ic, 1.);
        near(row.rank_ic, 1.);
    }
    near(metrics::quantiles(sim.quantiles).monotonicity.unwrap(), 1.);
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

#[test]
fn quintiles_match_sorted_buckets_and_restricted_positions_bitwise() {
    let width = 173;
    let date = "2024-04-08".parse().unwrap();
    let groups = vec![0; width];
    let mut state = Quintiles::new(width);
    let mut shared = Quintiles::new(width);
    let mut sorter = qsuite_factor::RankSorter::default();
    let mut shared_series = std::array::from_fn(|_| Vec::new());
    let mut series = std::array::from_fn(|_| Vec::new());
    let mut expected = vec![vec![0.0; width]; 5];
    let book = 1_000_003.0;
    for t in 0..=width * 2 {
        let count = (t * 37) % (width + 1);
        let signal: Vec<_> = (0..width)
            .map(|i| match (i * 31 + t) % 11 {
                0..=3 => -0.0,
                4..=6 => 0.0,
                value => (value % 3) as f64 - 1.0,
            })
            .collect();
        let excess: Vec<_> = (0..width)
            .map(|i| (i as f64 - 77.0) / (t + i + 1) as f64)
            .collect();
        let limits: Vec<_> = (0..width)
            .map(|i| {
                let k = (i * 17 + t) % 23;
                Restrictions::from_flags(k == 0, k == 1, k == 2, k == 3)
            })
            .collect();
        let obs = Observation {
            date,
            members: (0..width).filter(|i| (i * 7 + t) % width < count).collect(),
            signal: &signal,
            groups: &groups,
            circ_cap: None,
        };
        state.assign_buckets(&obs, &signal);
        state.update(&mut series, &obs, &limits, &excess, book, 0.0);
        shared.prepare_order(&obs.members, &signal, &mut sorter);
        shared.assign_buckets(&obs, &signal);
        shared.update(&mut shared_series, &obs, &limits, &excess, book, 0.0);
        for q in 0..5 {
            assert_eq!(shared_series[q][t].to_bits(), series[q][t].to_bits());
        }
        let mut order = obs.members.clone();
        order.sort_by(|&a, &b| signal[b].partial_cmp(&signal[a]).unwrap().then(a.cmp(&b)));
        for (q, positions) in expected.iter_mut().enumerate() {
            let mut target = positions.clone();
            if count >= 5 {
                target.fill(0.0);
                let bucket = &order[q * count / 5..(q + 1) * count / 5];
                for &i in bucket {
                    target[i] = book / bucket.len() as f64;
                }
            }
            let mut pnl = 0.0;
            for i in 0..width {
                positions[i] = execute(
                    target[i],
                    positions[i],
                    limits[i],
                    &mut ConstraintStats::default(),
                );
                pnl += positions[i] * excess[i];
            }
            assert_eq!(
                series[q][t].to_bits(),
                (pnl / book).to_bits(),
                "n={count} q={q}"
            );
        }
    }
}

#[test]
fn group_means_preserve_member_order_caps_and_empty_groups() {
    let groups = [0, 7, 0, MISSING_GROUP, 0, 65534, 7, 65534, MISSING_GROUP];
    let signal = [1e16, 3.0, -1e16, -0.0, 1.0, 8.0, -5.0, 6.0, -0.0];
    let caps = [false, true, false, false, true, true, false, true, false];
    let mut obs = Observation {
        date: "2024-04-08".parse().unwrap(),
        members: (0..signal.len()).collect(),
        signal: &signal,
        groups: &groups,
        circ_cap: None,
    };
    let mut means = GroupMeans::default();
    for capped in [None, Some(caps.as_slice())] {
        let mut actual = signal;
        means.demean(&obs, &mut actual, capped);
        for i in 0..signal.len() {
            let peers = obs
                .members
                .iter()
                .copied()
                .filter(|&j| groups[i] == groups[j]);
            let sum = peers.clone().map(|j| signal[j]).sum::<f64>();
            let free = peers.filter(|&j| capped.is_none_or(|v| !v[j])).count();
            let expected = if capped.is_some_and(|v| v[i]) {
                signal[i]
            } else {
                signal[i] - sum / free as f64
            };
            assert_eq!(actual[i].to_bits(), expected.to_bits());
        }
    }
    obs.members = vec![1, 6];
    means.compute(&obs, &signal, None);
    assert_eq!(means.get(0), None);
    assert_eq!(means.get(65534), None);
    assert_eq!(means.get(MISSING_GROUP), None);
    assert_eq!(means.get(7), Some(-1.0));
}

#[test]
fn shared_returns_match_recomputed_ic_and_portfolio_for_each_effective_sample() {
    use crate::forward::ForwardReturns;
    const N: usize = 721;
    let groups: Vec<_> = (0..N).map(|i| (i % 13) as u16).collect();
    let signals: Vec<Vec<_>> = (0..3)
        .map(|t| {
            (0..N)
                .map(|i| {
                    if i % 7 == t {
                        -0.0
                    } else {
                        ((i * 17 + t * 7) % 31) as f64 - 15.
                    }
                })
                .collect()
        })
        .collect();
    let prices: Vec<_> = (0..4)
        .map(|day| {
            (0..N)
                .map(|i| match (i + day) % 53 {
                    0 => f64::NAN,
                    1 => 0.,
                    2 => -2.,
                    3 => f64::INFINITY,
                    _ => 100.0 + ((i % 19) * day) as f64,
                })
                .collect()
        })
        .collect();
    let history: Vec<_> = (0..N)
        .map(|i| (i % 5 == 0).then_some((i % 10, 1 + i % 3)))
        .collect();
    let mut data = sample(&signals, prices, &groups);
    data.initial_price_history = &history;
    for (t, row) in data.limits.to_mut().iter_mut().enumerate() {
        for (i, r) in row.iter_mut().enumerate() {
            let code = (i + t) % 39;
            *r = Restrictions::from_flags(code == 1, code == 2, code == 3, code == 4);
        }
    }
    for horizon in [1, 2, 3] {
        let returns = ForwardReturns::new(4, N, horizon, &history).unwrap();
        let mut cfg = config(&data);
        cfg.ic_horizon = horizon;
        for (load, period) in [(20, 2), (0, 3), (4, 17), (2, 1), (0, 1000), (20, 7)] {
            data.load_row = load;
            for (t, obs) in data.observations.iter_mut().enumerate() {
                obs.members = (0..N).filter(|i| (i + t) % period != 0).collect();
            }
            for mode in [NeutralizeMode::Sector, NeutralizeMode::None] {
                let expected = simulate(&data, &cfg, mode);
                let actual = simulate_with_timing(&data, &cfg, mode, Some(&returns), None).0;
                assert_eq!(actual.ic.len(), expected.ic.len());
                for (a, e) in actual.ic.iter().zip(&expected.ic) {
                    assert_eq!(a.sample_count, e.sample_count);
                    assert_eq!(a.rank_ic.to_bits(), e.rank_ic.to_bits());
                    assert_eq!(a.ic.to_bits(), e.ic.to_bits());
                }
                for (a, e) in actual.daily.iter().zip(&expected.daily) {
                    assert_eq!(a.excess_pnl.to_bits(), e.excess_pnl.to_bits());
                    assert_eq!(a.raw_pnl.to_bits(), e.raw_pnl.to_bits());
                }
                for (a, e) in actual
                    .quantiles
                    .iter()
                    .flatten()
                    .zip(expected.quantiles.iter().flatten())
                {
                    assert_eq!(a.to_bits(), e.to_bits());
                }
            }
        }
    }
}

#[test]
fn prepared_ic_preserves_full_simulation_and_coverage_bitwise() {
    const N: usize = 281;
    let days = 13;
    let first = 3;
    let groups: Vec<_> = (0..N).map(|i| (i % 5) as u16).collect();
    let history: Vec<_> = (0..N)
        .map(|i| (i % 11 == 0).then_some((3, 1 + i % 7)))
        .collect();
    let dates: Vec<TradeDate> = (1..=days + first + 1)
        .map(|d| format!("2024-01-{d:02}").parse().unwrap())
        .collect();
    let mut signals: Vec<Vec<_>> = (0..days + first)
        .map(|t| {
            (0..N)
                .map(|i| match (i * 3 + t) % 13 {
                    0..=2 => -0.0,
                    3..=5 => 0.0,
                    6 => f64::MIN_POSITIVE,
                    _ => ((i * 5 + t) % 7) as f64 - 3.,
                })
                .collect()
        })
        .collect();
    let prices: Vec<Vec<_>> = (0..=days)
        .map(|t| {
            (0..N)
                .map(|i| match (i + t) % 41 {
                    0 => f64::NAN,
                    1 => -1.,
                    2 => 0.,
                    _ => 100. + ((i * 17 + t * 23) % 31) as f64,
                })
                .collect()
        })
        .collect();
    let limits: Vec<Vec<_>> = (0..days)
        .map(|t| {
            (0..N)
                .map(|i| {
                    let k = (i * 7 + t) % 29;
                    Restrictions::from_flags(k == 0, k == 1, k == 2, k == 3)
                })
                .collect()
        })
        .collect();
    for sign in [1., -1.] {
        for value in signals.iter_mut().flatten() {
            *value *= sign;
        }
        let observations = signals
            .iter()
            .enumerate()
            .map(|(t, row)| Observation {
                date: dates[t],
                signal: row,
                groups: &groups,
                circ_cap: None,
                members: (0..N)
                    .filter(|&i| match t {
                        4 => i < 3,
                        6 => i < 9,
                        8 => false,
                        _ => !(i + t).is_multiple_of(7),
                    })
                    .collect(),
            })
            .collect();
        let data = Sample {
            observations,
            first,
            dates: (&dates[first..]).into(),
            prices: prices.as_slice().into(),
            limits: limits.as_slice().into(),
            initial_price_history: &history,
            load_row: 4,
        };
        let mut cfg = config(&data);
        cfg.decay = 3;
        cfg.truncation = 0.08;
        for h in [1, 5] {
            cfg.ic_horizon = h;
            let returns = crate::ForwardReturns::new(days + 1, N, h, &history).unwrap();
            for mode in [
                NeutralizeMode::Sector,
                NeutralizeMode::Industry,
                NeutralizeMode::Market,
                NeutralizeMode::None,
            ] {
                for quantiles in [true, false] {
                    cfg.quantiles = quantiles;
                    let expected = simulate(&data, &cfg, mode);
                    let coverage =
                        metrics::portfolio(&expected.daily, cfg.booksize, true).avg_pool_count;
                    let summary =
                        metrics::ic_summary(expected.ic.iter().map(|x| x.rank_ic).collect(), h);
                    for (forward, discard) in [
                        (None, false),
                        (Some(&returns), false),
                        (Some(&returns), true),
                    ] {
                        let (mut prepared, _) = prepare_ic(&data, &cfg, mode, forward);
                        assert_eq!(prepared.avg_pool_count.to_bits(), coverage.to_bits());
                        assert_eq!(format!("{:?}", prepared.summary(h)), format!("{summary:?}"));
                        assert_eq!(prepared.buckets.is_some(), quantiles);
                        if discard {
                            prepared.buckets = None;
                        }
                        let actual =
                            simulate_with_timing(&data, &cfg, mode, forward, Some(prepared)).0;
                        assert_eq!(
                            format!("{:?}", actual.constraints),
                            format!("{:?}", expected.constraints)
                        );
                        assert_eq!(actual.ic.len(), expected.ic.len());
                        for (a, b) in actual.ic.iter().zip(&expected.ic) {
                            assert_eq!(a.obs_date, b.obs_date);
                            assert_eq!(a.sample_count, b.sample_count);
                            assert_eq!(a.ic.to_bits(), b.ic.to_bits());
                            assert_eq!(a.rank_ic.to_bits(), b.rank_ic.to_bits());
                        }
                        let daily = |r: &DailyEvalRow| {
                            (
                                r.date,
                                r.long_count,
                                r.pool_count,
                                [
                                    r.excess_pnl,
                                    r.cum_excess_pnl,
                                    r.raw_pnl,
                                    r.one_sided_turnover,
                                    r.two_sided_turnover,
                                ]
                                .map(f64::to_bits),
                            )
                        };
                        assert!(
                            actual
                                .daily
                                .iter()
                                .map(daily)
                                .eq(expected.daily.iter().map(daily))
                        );
                        for (a, b) in actual.quantiles.iter().zip(&expected.quantiles) {
                            assert!(
                                a.iter()
                                    .copied()
                                    .map(f64::to_bits)
                                    .eq(b.iter().copied().map(f64::to_bits))
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn shared_returns_reject_oversize_or_empty_tables() {
    use crate::forward::ForwardReturns;
    for (days, cols, horizon) in [
        (1, 25, 1),
        (20, 0, 1),
        (7, 400, 7),
        (2, 65536, 1),
        (usize::MAX, 256, 1),
        (10000, 6000, 1),
        (5, 200, 0),
    ] {
        assert!(ForwardReturns::new(days, cols, horizon, &[]).is_none());
    }
    assert!(ForwardReturns::new(1212, 5568, 1, &[]).is_some());
}

#[test]
fn fee_bps_zero_is_bit_exact_and_positive_fee_matches_analytical_portfolio_and_quintiles() {
    // 10 stocks, 2 holding days:
    // Day 0 signal x puts all positive weight on stock 9 (full build: traded = 100.0).
    // Day 1 signal y reverses completely to stock 0 (full swap: sell 100 of #9 + buy 100 of #0 => traded = 200.0).
    let x: Vec<_> = (0..10).map(|i| f64::from(i) - 8.).collect();
    let y: Vec<_> = x.iter().rev().copied().collect();
    let p1: Vec<_> = (0..10).map(|i| 100. + f64::from(i)).collect();
    let p2: Vec<_> = p1
        .iter()
        .enumerate()
        .map(|(i, p)| p * (1. + (9 - i) as f64 * 0.02))
        .collect();
    let signals = [x, y];
    let s = sample(&signals, vec![vec![100.; 10], p1, p2], &[MISSING_GROUP; 10]);

    let mut cfg_zero = config(&s);
    cfg_zero.fee_bps = 0.0;
    let sim_zero = simulate(&s, &cfg_zero, NeutralizeMode::None);

    let mut cfg_neg_zero = config(&s);
    cfg_neg_zero.fee_bps = -0.0;
    let sim_neg_zero = simulate(&s, &cfg_neg_zero, NeutralizeMode::None);

    // -0.0 must be 100% bit-exact with +0.0 across daily PnL and all 5 quintiles.
    for (a, b) in sim_zero.daily.iter().zip(&sim_neg_zero.daily) {
        assert_eq!(a.raw_pnl.to_bits(), b.raw_pnl.to_bits());
        assert_eq!(a.excess_pnl.to_bits(), b.excess_pnl.to_bits());
        assert_eq!(a.cum_excess_pnl.to_bits(), b.cum_excess_pnl.to_bits());
    }
    for (qa, qb) in sim_zero.quantiles.iter().zip(&sim_neg_zero.quantiles) {
        assert!(
            qa.iter()
                .map(|v| v.to_bits())
                .eq(qb.iter().map(|v| v.to_bits()))
        );
    }

    // 15 bps one-sided fee (r = 0.0015):
    // Day 0: traded = 100.0 -> fee = 0.15; Day 1: traded = 200.0 -> fee = 0.30.
    let mut cfg_15 = config(&s);
    cfg_15.fee_bps = 15.0;
    let sim_15 = simulate(&s, &cfg_15, NeutralizeMode::None);

    let r = 15.0 / 10_000.0;
    near(
        sim_15.daily[0].raw_pnl,
        sim_zero.daily[0].raw_pnl - 100.0 * r,
    );
    near(
        sim_15.daily[0].excess_pnl,
        sim_zero.daily[0].excess_pnl - 100.0 * r,
    );
    near(
        sim_15.daily[1].raw_pnl,
        sim_zero.daily[1].raw_pnl - 200.0 * r,
    );
    near(
        sim_15.daily[1].excess_pnl,
        sim_zero.daily[1].excess_pnl - 200.0 * r,
    );
    near(
        sim_15.daily[1].cum_excess_pnl,
        sim_zero.daily[1].cum_excess_pnl - 300.0 * r,
    );

    // Quintiles (2 stocks per bucket, booksize=100):
    // Day 0: initial build of 1.0 weight per bucket -> fee drag = 1.0 * r = 0.0015.
    // Day 1: signal fully reverses: Q0/Q1/Q3/Q4 completely swap (U=2.0 -> 2*r = 0.0030),
    // while middle bucket Q2 keeps the exact same 2 stocks {4,5} (U=0.0 -> 0.0 drag)!
    for q in 0..5 {
        near(sim_15.quantiles[q][0], sim_zero.quantiles[q][0] - r);
        let expected_day1_drag = if q == 2 { 0.0 } else { 2.0 * r };
        near(
            sim_15.quantiles[q][1],
            sim_zero.quantiles[q][1] - expected_day1_drag,
        );
    }

    // Fitness and IR reflect the net-of-fee PnL strictly below gross.
    let p0 = metrics::portfolio(&sim_zero.daily, cfg_zero.booksize, true);
    let p15 = metrics::portfolio(&sim_15.daily, cfg_15.booksize, true);
    assert!(p15.ann_excess_return < p0.ann_excess_return);
    assert!(p15.ann_raw_return < p0.ann_raw_return);
    assert!(p15.fitness.unwrap() < p0.fitness.unwrap());
}
