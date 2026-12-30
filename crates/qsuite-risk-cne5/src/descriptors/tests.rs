use super::*;

fn close(actual: f64, expected: f64) {
    assert!((actual - expected).abs() < 1e-12, "{actual} vs {expected}");
}

fn prices(i: i32) -> (f64, f64) {
    // Includes blocks of constant market returns, but nonzero annual variance.
    let market = if (i / 21) % 3 == 0 {
        0.002
    } else {
        f64::from(i % 11 - 5) * 0.001
    };
    let stock = 0.001 + 1.7 * market + f64::from(i * 7 % 13 - 6) * 0.0008;
    (stock, market)
}

fn observe(history: &mut History, i: i32) {
    let (stock, market) = prices(i);
    history.observe(Some(stock), Some(market), false, Some(Decimal::new(1, 2)));
}

#[test]
fn block_estimates_match_direct_daily_weights_and_cumulative_months() {
    let mut history = History::default();
    for i in 0..525 {
        observe(&mut history, i);
    }
    let v = history.values(Some(100.into()), Some(4.into()));
    close(v[0], 100_f64.ln());
    let daily = |lag: i32| prices(524 - lag);
    let mean = |half_life: f64, start: i32, len: i32, metric: &dyn Fn(f64, f64) -> f64| {
        let mut sum = 0.0;
        let mut weights = 0.0;
        for lag in start..start + len {
            let (stock, market) = daily(lag);
            let w = 2_f64.powf(-f64::from(lag) / half_life);
            sum += w * metric(stock, market);
            weights += w;
        }
        sum / weights
    };
    let x = mean(63.0, 0, 252, &|_, x| x);
    let y = mean(63.0, 0, 252, &|y, _| y);
    let beta =
        mean(63.0, 0, 252, &|s, m| (m - x) * (s - y)) / mean(63.0, 0, 252, &|_, m| (m - x).powi(2));
    close(v[1], beta);
    close(v[2], mean(126.0, 21, 504, &|s, m| s.ln_1p() - m.ln_1p()));
    let avg = mean(42.0, 0, 252, &|s, _| s);
    close(v[3], mean(42.0, 0, 252, &|s, _| (s - avg).powi(2)).sqrt());
    let z = (1..=12).map(|month| {
        (0..month * 21)
            .map(|lag| {
                let (s, m) = daily(lag);
                s.ln_1p() - m.ln_1p()
            })
            .sum::<f64>()
    });
    let high = z.clone().fold(f64::NEG_INFINITY, f64::max);
    let low = z.fold(f64::INFINITY, f64::min);
    close(v[4], high.ln_1p() - low.ln_1p());
    close(
        v[5],
        mean(63.0, 0, 252, &|s, m| (s - y - beta * (m - x)).powi(2)).sqrt(),
    );
    close(v[6], 0.25);
    for &value in &v[7..10] {
        close(value, 0.21_f64.ln());
    }
    assert!(v[10..].iter().all(|x| x.is_nan()));
}

#[test]
fn minimum_samples_are_independent_and_lags_count_missing_sessions() {
    let mut history = History::default();
    assert!(history.values(None, None).iter().all(|x| x.is_nan()));
    for i in 0..119 {
        observe(&mut history, i);
    }
    let before = history.values(None, None);
    assert!(before[1..6].iter().all(|x| x.is_nan()));
    history.observe(Some(0.02), None, false, None);
    let single = history.values(None, None);
    assert!(single[3].is_finite() && single[1].is_nan() && single[5].is_nan());
    observe(&mut history, 120);
    let paired = history.values(None, None);
    assert!(paired[1].is_finite() && paired[5].is_finite());
    for i in 121..253 {
        observe(&mut history, i);
    }
    for _ in 0..20 {
        history.observe(None, Some(0.0), true, None);
    }
    assert!(history.values(None, None)[2].is_nan());
    history.observe(None, Some(0.0), true, None);
    let after = history.values(None, None);
    assert!(after[2].is_finite() && after[4].is_nan());
    let mut weighted = 0.0;
    let mut weights = 0.0;
    for i in (0..253).filter(|&i| i != 119) {
        let (s, m) = prices(i);
        let w = 2_f64.powf(f64::from(i - 252) / 126.0);
        weighted += w * (s.ln_1p() - m.ln_1p());
        weights += w;
    }
    close(after[2], weighted / weights);
}

#[test]
fn singular_market_and_undefined_cmra_do_not_invalidate_independent_descriptors() {
    let mut history = History::default();
    for _ in 0..273 {
        history.observe(Some(-0.01), Some(0.01), false, Some(Decimal::ZERO));
    }
    let v = history.values(Some(Decimal::ZERO), Some((-1).into()));
    assert!(v[0].is_nan() && v[1].is_nan() && v[5].is_nan());
    close(v[2], (-0.01_f64).ln_1p() - 0.01_f64.ln_1p());
    close(v[3], 0.0);
    assert!(v[4].is_nan() && v[6..].iter().all(|x| x.is_nan()));

    for i in 0..252 {
        let (_, market) = prices(i);
        history.observe(Some(2.0 * market + 0.001), Some(market), false, None);
    }
    let linear = history.values(None, None);
    close(linear[1], 2.0);
    close(linear[5], 0.0);
    assert!(linear[4].is_finite());
    history.observe(Some(-1.0), Some(0.0), false, None);
    assert!(history.values(None, None)[4].is_nan());
}

#[test]
fn liquidity_excludes_suspensions_and_counts_valid_zero_turnover() {
    let mut history = History::default();
    for _ in 0..6 {
        history.observe(None, None, true, Some(Decimal::ONE));
    }
    for _ in 0..6 {
        history.observe(None, None, false, None);
    }
    for _ in 0..8 {
        history.observe(None, None, false, Some(Decimal::new(1, 2)));
    }
    history.observe(None, None, false, Some(Decimal::ZERO));
    let v = history.values(None, None);
    close(v[7], 0.08_f64.ln()); // 9 of 15
    assert!(v[8].is_nan() && v[9].is_nan());
    history.observe(None, None, false, None);
    assert!(history.values(None, None)[7].is_nan()); // 9 of 16
}

#[test]
fn liquidity_applies_coverage_to_each_window_independently() {
    let mut history = History::default();
    for i in 1..=152 {
        observe(&mut history, i);
        let v = history.values(None, None);
        for (index, minimum, months) in [(7, 13, 1), (8, 38, 3), (9, 152, 12)] {
            if i < minimum {
                assert!(v[index].is_nan());
            } else {
                let observed = i.min(months * 21);
                close(
                    v[index],
                    (0.01 * f64::from(observed) / f64::from(months)).ln(),
                );
            }
        }
    }
}

fn report(end_date: &str, ann_date: &str) -> FinancialReport {
    FinancialReport {
        security_id: "000001.SZ".parse().unwrap(),
        end_date: end_date.parse().unwrap(),
        ann_date: ann_date.parse().unwrap(),
        update_flag: 0,
        comp_type: 1,
        total_revenue: None,
        revenue: None,
        oper_cost: None,
        operate_profit: None,
        n_income: None,
        n_income_attr_p: None,
        profit_dedt: None,
        rd_exp: None,
        total_assets: None,
        total_liab: None,
        equity_attr_p: None,
        total_cur_assets: None,
        total_cur_liab: None,
        money_cap: None,
        inventories: None,
        accounts_receiv: None,
        n_cashflow_act: None,
        n_cashflow_inv_act: None,
        capex: None,
        roe: None,
        roe_dt: None,
        roa: None,
        grossprofit_margin: None,
    }
}

#[test]
fn sparse_restatements_of_all_three_ttm_legs_preserve_the_latest_balance_sheet() {
    let mut history = History::default();
    let values = |h: &History| h.values(Some(100.into()), Some(2.into()));
    history.disclose(&FinancialReport {
        n_income_attr_p: Some(5.into()),
        ..report("2022-06-30", "2022-08-31")
    });
    assert!(values(&history)[10].is_nan());
    history.disclose(&FinancialReport {
        n_income_attr_p: Some(20.into()),
        n_cashflow_act: Some(10.into()),
        ..report("2022-12-31", "2023-04-01")
    });
    let annual = values(&history);
    close(annual[10], 0.2);
    close(annual[11], 0.1);
    history.disclose(&FinancialReport {
        n_income_attr_p: Some(8.into()),
        n_cashflow_act: Some((-7).into()),
        total_liab: Some(40.into()),
        total_assets: Some(120.into()),
        equity_attr_p: Some(60.into()),
        ..report("2023-06-30", "2023-08-01")
    });
    let before = values(&history);
    close(before[6], 0.6);
    close(before[10], 0.23);
    close(before[15], 1.0 / 3.0);
    assert!(before[11].is_nan() && before[14].is_nan() && before[16].is_nan());

    history.disclose(&FinancialReport {
        n_cashflow_act: Some(9.into()),
        n_income_attr_p: Some(6.into()),
        equity_attr_p: Some(1.into()),
        ..report("2022-06-30", "2023-08-02")
    });
    let revised = values(&history);
    close(revised[10], 0.22);
    close(revised[11], -0.06);
    close(revised[6], 0.6);
    history.disclose(&FinancialReport {
        n_income_attr_p: Some(24.into()),
        ..report("2022-12-31", "2023-08-03")
    });
    history.disclose(&FinancialReport {
        total_cur_liab: Some(10.into()),
        n_income_attr_p: Some(7.into()),
        ..report("2023-06-30", "2023-08-04")
    });
    let current = values(&history);
    close(current[10], 0.25);
    close(current[11], -0.06);
    close(current[14], 1.3);
    close(current[15], 1.0 / 3.0);
    close(current[16], 1.5);
}

#[test]
fn nonpositive_equity_blocks_pb_fallback_and_debt_is_floored() {
    let mut history = History::default();
    history.disclose(&FinancialReport {
        total_assets: Some(Decimal::ZERO),
        total_liab: Some(10.into()),
        total_cur_liab: Some(20.into()),
        ..report("2023-12-31", "2024-03-31")
    });
    let values = |h: &History| h.values(Some(100.into()), Some(4.into()));
    let v = values(&history);
    close(v[6], 0.25);
    close(v[14], 1.0);
    assert!(v[15].is_nan() && v[16].is_nan());
    for equity in [0, -10] {
        history.disclose(&FinancialReport {
            equity_attr_p: Some(equity.into()),
            ..report("2023-12-31", "2024-04-01")
        });
        let v = values(&history);
        assert!(v[6].is_nan() && v[16].is_nan());
    }
}

fn annual(i: i32) -> FinancialReport {
    let year = 2018 + i;
    FinancialReport {
        n_income_attr_p: (i != 3).then(|| (i * 10 - 60).into()),
        total_revenue: Some((100 * i).into()),
        revenue: (i == 5).then(|| 500.into()),
        n_cashflow_act: Some(12.into()),
        equity_attr_p: Some(80.into()),
        total_liab: Some(20.into()),
        total_cur_liab: Some(5.into()),
        total_assets: Some(100.into()),
        ..report(&format!("{year}-12-31"), &format!("{}-03-31", year + 1))
    }
}

#[test]
fn annual_regressions_preserve_year_gaps_and_select_periods_before_fields() {
    let mut history = History::default();
    history.disclose(&FinancialReport {
        n_income_attr_p: Some(9000.into()),
        total_revenue: Some(9000.into()),
        ..annual(0)
    });
    history.disclose(&annual(1));
    assert!(
        history.values(None, None)[12..14]
            .iter()
            .all(|x| x.is_nan())
    );
    for i in 2..=5 {
        history.disclose(&annual(i));
    }
    let before = history.values(None, None);
    close(before[12], 10.0 / 30.0); // -50, -40, missing, -20, -10
    close(before[13], 100.0 / 300.0);
    history.disclose(&FinancialReport {
        n_income_attr_p: Some(Decimal::ZERO),
        ..report("2021-12-31", "2024-04-01")
    });
    history.disclose(&FinancialReport {
        total_revenue: Some(7000.into()), // the previously disclosed revenue wins
        ..report("2023-12-31", "2024-04-02")
    });
    let after = history.values(None, None);
    close(after[12], 10.0 / 24.0);
    close(after[13], 100.0 / 300.0);
    history.disclose(&FinancialReport {
        n_income_attr_p: Some(2000.into()),
        ..report("2018-12-31", "2024-04-03")
    });
    assert_eq!(
        after.map(f64::to_bits),
        history.values(None, None).map(f64::to_bits)
    );
}

#[test]
fn annual_mean_threshold_and_ttm_cancellation_use_exact_amounts() {
    let mut history = History::default();
    for i in 0..3 {
        history.disclose(&FinancialReport {
            n_income_attr_p: Some(Decimal::new(i64::from(i), 6)),
            ..annual(i)
        });
    }
    assert!(history.values(None, None)[12].is_nan());
    history.disclose(&FinancialReport {
        n_income_attr_p: Some(Decimal::new(3, 6)),
        ..report("2020-12-31", "2021-04-01")
    });
    close(history.values(None, None)[12], 1.125);
    let large = Decimal::new(900_000_000_000_000_000, 4);
    for (end, ann) in [("2020-09-30", "2021-04-02"), ("2021-09-30", "2021-10-30")] {
        history.disclose(&FinancialReport {
            n_income_attr_p: Some(large),
            ..report(end, ann)
        });
    }
    close(history.values(Some(Decimal::ONE), None)[10], 0.000003);
}

#[test]
fn replay_of_last_525_sessions_and_five_annuals_is_bit_exact() {
    let mut warm = History::default();
    let mut cold = History::default();
    warm.disclose(&annual(0));
    for i in 1..=5 {
        warm.disclose(&annual(i));
        cold.disclose(&annual(i));
    }
    for _ in 0..587 {
        warm.observe(Some(-0.8), Some(0.5), false, Some(Decimal::ONE));
    }
    for i in 0..600 {
        for history in [&mut warm, &mut cold] {
            if i == 170 {
                history.observe(None, Some(-0.03), true, None);
            } else {
                observe(history, i);
            }
        }
        if i >= 524 {
            let a = warm.values(Some(100.into()), None);
            let b = cold.values(Some(100.into()), None);
            assert!(a.iter().all(|x| x.is_finite()), "{a:?}");
            assert_eq!(a.map(f64::to_bits), b.map(f64::to_bits), "day {i}");
        }
    }
}
