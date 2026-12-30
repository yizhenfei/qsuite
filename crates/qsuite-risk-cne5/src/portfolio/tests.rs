use super::*;
use qsuite_core::{
    FutureProduct::{self, Ic, If, Im, T, Tl},
    cne5::Cne5ReturnKind,
};

fn date(s: &str) -> TradeDate {
    s.parse().unwrap()
}
fn id(s: &str) -> SecurityId {
    SecurityId::parse(s).unwrap()
}
fn a() -> SecurityId {
    id("600000.SH")
}
fn b() -> SecurityId {
    id("000001.SZ")
}
fn etf() -> SecurityId {
    id("510300.SH")
}
fn index() -> SecurityId {
    id("000300.SH")
}

fn near(actual: f64, expected: f64) {
    assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
}

struct MockMarket {
    factors: Option<Cne5FactorReturnRow>,
    rows: BTreeMap<SecurityId, Cne5ExposureRow>,
    returns: BTreeMap<SecurityId, f64>,
    baskets: BTreeMap<SecurityId, Vec<(SecurityId, f64)>>,
    contracts: BTreeMap<FutureContractId, (FutureContract, Decimal)>,
}

impl MockMarket {
    fn new() -> Self {
        let trade_date = date("2024-12-31");
        let mut f = Cne5FactorReturnRow {
            trade_date,
            ret_kind: Cne5ReturnKind::C2c,
            country: 0.01,
            styles: [0.; 10],
            industries: [0.; 31],
            r2: 0.8,
            adj_r2: 0.7,
            sample_count: 100,
        };
        f.styles[9] = 0.01;
        f.industries[0] = 0.005;
        f.industries[30] = -0.015;
        // A earns 4% and B loses 2%, including opposite 50 bp residuals.
        let rows = [(a(), 2., 0, 0.005), (b(), -1., 30, -0.005)].map(|(security_id, x, i, r)| {
            let mut styles = [0.; 10];
            styles[9] = x;
            (
                security_id,
                Cne5ExposureRow {
                    security_id,
                    trade_date,
                    styles,
                    sector_code: SECTOR_CODES[i],
                    in_est_universe: true,
                    est_weight: 0.5,
                    specific_ret_c2c: Some(r),
                    specific_ret_o2o: Some(0.5),
                },
            )
        });
        Self {
            factors: Some(f),
            rows: rows.into(),
            returns: [(a(), 0.04), (b(), -0.02), (etf(), 0.03)].into(),
            baskets: [
                (
                    index(),
                    vec![(a(), 0.25), (b(), 0.75), (id("600001.SH"), 0.)],
                ),
                (id("000905.SH"), vec![(a(), 1.)]),
                (id("000852.SH"), vec![(b(), 1.)]),
            ]
            .into(),
            contracts: BTreeMap::new(),
        }
    }

    fn future_position(
        &mut self,
        product: FutureProduct,
        qty: i64,
        start: i32,
        end: i32,
    ) -> Holding {
        let contract_id = FutureContractId::new(product, "2503").unwrap();
        let contract = FutureContract {
            contract_id,
            product,
            underlying_index: product.underlying_index(),
            name: product.as_str().into(),
            multiplier: product.default_multiplier(),
            tick_size: product.default_tick_size(),
            list_date: date("2024-09-23"),
            delist_date: date("2025-03-14"),
            last_delivery_date: date("2025-03-19"),
        };
        self.contracts.insert(contract_id, (contract, end.into()));
        Holding::Future(contract_id, qty, start.into())
    }
}

impl Market for MockMarket {
    fn prepare(&mut self, _: TradeDate, _: TradeDate) -> Result<(), String> {
        Ok(())
    }
    fn factors(&self) -> Option<&Cne5FactorReturnRow> {
        self.factors.as_ref()
    }
    fn exposure(&self, id: SecurityId) -> Option<&Cne5ExposureRow> {
        self.rows.get(&id)
    }
    fn is_stock(&self, id: SecurityId) -> Result<bool, String> {
        if id == etf() {
            Ok(false)
        } else if id == a() || id == b() {
            Ok(true)
        } else {
            Err(format!("unknown {id}"))
        }
    }
    fn close_return(&self, id: SecurityId) -> Result<f64, String> {
        self.returns
            .get(&id)
            .copied()
            .ok_or_else(|| format!("close {id}"))
    }
    fn index_return(&self, id: SecurityId) -> Result<f64, String> {
        (id == index())
            .then_some(-0.006)
            .ok_or_else(|| format!("index {id}"))
    }
    fn weights(&self, id: SecurityId) -> Result<&[(SecurityId, f64)], String> {
        self.baskets
            .get(&id)
            .map(Vec::as_slice)
            .ok_or_else(|| format!("weights {id}"))
    }
    fn future(&self, id: FutureContractId) -> Result<(&FutureContract, Decimal), String> {
        self.contracts
            .get(&id)
            .map(|(c, s)| (c, *s))
            .ok_or_else(|| format!("settle {id}"))
    }
}

#[test]
fn split_stock_positions_use_previous_equity_and_subtract_benchmark() {
    let m = MockMarket::new();
    let holdings =
        [(a(), 400), (b(), 250), (a(), 350)].map(|(s, v)| Holding::CashSecurity(s, v.into()));
    let day = attribute_day(&m, &holdings, 1000.into(), 1024.into(), Some(index())).unwrap();
    near(day.portfolio_return, 0.024);
    near(day.benchmark_return, -0.006);
    near(day.benchmark_gap, 0.001);
    near(day.country, 0.);
    near(day.style_exposure[9], 1.5);
    near(day.style_returns[9], 0.015);
    near(day.industry_exposure[0], 0.5);
    near(day.industry_exposure[30], -0.5);
    near(day.industry_returns[0], 0.0025);
    near(day.industry_returns[30], 0.0075);
    near(day.specific, 0.005);
    near(day.execution, 0.); // 10 bp trading cost offsets the benchmark gap.
    assert!(day.uncovered_weight.abs() < 1e-12);
}

#[test]
fn short_index_futures_use_signed_notional_and_constituent_returns() {
    let mut m = MockMarket::new();
    // NAV 2M. IF, IC and IM notionals are -60%, -100% and -50%.
    let mut days = Vec::new();
    for (product, qty, start, end, pnl, wa, wb, basis) in [
        (If, -1, 4000, 4040, -12000, 0.35, -0.45, -0.009),
        (Ic, -2, 5000, 5050, -20000, -0.5, 0., 0.03),
        (Im, -1, 5000, 4850, 30000, 0.5, -0.5, 0.005),
    ] {
        let holdings = [
            Holding::CashSecurity(a(), 1_000_000.into()),
            m.future_position(product, qty, start, end),
        ];
        let day = attribute_day(
            &m,
            &holdings,
            2_000_000.into(),
            Decimal::from(2_040_000 + pnl),
            None,
        )
        .unwrap();
        near(day.industry_exposure[0], wa);
        near(day.industry_exposure[30], wb);
        near(day.country, (wa + wb) * 0.01);
        near(day.style_exposure[9], 2. * wa - wb);
        near(day.specific, (wa - wb) * 0.005);
        near(day.basis, basis);
        assert!(day.benchmark_return.abs() < 1e-12);
        near(day.execution, 0.);
        near(day.explained() + day.execution, day.portfolio_return);
        days.push((date(&format!("2025-01-0{}", 6 + days.len())), day));
    }
    let p = summarize(&days, None, "hedges".into(), false).unwrap().full;
    near(
        p.country
            + p.style
            + p.industry
            + p.specific
            + p.basis
            + p.non_equity_and_cash
            + p.execution,
        1.014 * 1.010 * 1.035 - 1.,
    );
    let hedge = m.future_position(If, -1, 4000, 4040);
    let day = attribute_day(
        &m,
        &[hedge],
        2_000_000.into(),
        1_988_000.into(),
        Some(index()),
    )
    .unwrap();
    near(day.industry_exposure[0], -0.4);
    near(day.industry_exposure[30], -1.2);
    near(day.basis, -0.009);
    near(day.execution, 0.001);
}

#[test]
fn treasury_and_etf_pnl_stay_outside_equity_factors() {
    let mut m = MockMarket::new();
    let holdings = [
        m.future_position(T, 2, 100, 101),
        m.future_position(Tl, -1, 110, 113),
        Holding::CashSecurity(etf(), 500_000.into()),
    ];
    // +20k on T, -30k on TL, +15k on ETF.
    let day = attribute_day(&m, &holdings, 1_000_000.into(), 1_005_000.into(), None).unwrap();
    near(day.non_equity_and_cash, 0.005);
    near(day.basis, 0.);
    near(day.uncovered_weight, 0.);
    near(day.country, 0.);
    near(day.execution, 0.);
    let cash = attribute_day(&m, &[], 100.into(), 100.into(), None).unwrap();
    assert_eq!(cash, Attribution::default());
    let first = attribute_day(&m, &[], 100.into(), 99.into(), None).unwrap();
    near(first.execution, -0.01);
    near(first.non_equity_and_cash, 0.);
}

#[test]
fn missing_residual_preserves_factors_but_skipped_regression_uses_net_holdings() {
    let mut m = MockMarket::new();
    m.rows.get_mut(&b()).unwrap().specific_ret_c2c = None;
    let run = |m: &MockMarket| {
        attribute_day(
            m,
            &[Holding::CashSecurity(a(), 750.into())],
            1000.into(),
            1030.into(),
            Some(index()),
        )
        .unwrap()
    };
    let partial = run(&m);
    near(partial.country, -0.0025);
    near(partial.style_returns[9], 0.0175);
    near(partial.industry_returns[30], 0.01125);
    near(partial.specific, 0.0025);
    near(partial.uncovered_weight, 0.75);
    near(partial.uncovered, 0.00375);
    near(partial.non_equity_and_cash, 0.00375);
    near(partial.execution, 0.001);
    m.rows.remove(&b());
    let missing = run(&m);
    near(missing.uncovered, 0.015);
    near(missing.industry_exposure[30], 0.);
    m.factors = None;
    let skipped = run(&m);
    near(skipped.uncovered_weight, 1.25);
    near(skipped.uncovered, 0.035);
    near(skipped.non_equity_and_cash, 0.035);
    assert!(skipped.style_exposure.iter().all(|v| v.abs() < 1e-12));
    near(skipped.country, 0.);
    near(skipped.specific, 0.);
    near(skipped.execution, 0.001);
}

// Independent reference: compound gross returns directly and take the log of their ratio.
fn check_period(p: &Period, name: &str, days: &[(TradeDate, Attribution)]) {
    assert_eq!(p.period, name);
    assert_eq!(p.trading_days, days.len());
    let gross = days
        .iter()
        .map(|(_, d)| 1. + d.portfolio_return)
        .product::<f64>();
    let base = 0.994_f64.powi(days.len() as i32);
    near(p.portfolio_return, gross - 1.);
    near(p.benchmark_return, base - 1.);
    near(p.excess_return, gross - base);
    let slope = |x: f64, y: f64| {
        if (x - y).abs() < 1e-12 {
            1. / y
        } else {
            (x / y).ln() / (x - y)
        }
    };
    let linked = |field: fn(&Attribution) -> f64| {
        days.iter()
            .map(|(_, d)| field(d) * slope(1. + d.portfolio_return, 0.994))
            .sum::<f64>()
            / slope(gross, base)
    };
    let average = |field: fn(&Attribution) -> f64| {
        days.iter().map(|(_, d)| field(d)).sum::<f64>() / days.len() as f64
    };
    near(p.country, linked(|d| d.country));
    near(p.style, linked(|d| d.style_returns[9]));
    near(
        p.industry,
        linked(|d| d.industry_returns[0] + d.industry_returns[30]),
    );
    near(p.specific, linked(|d| d.specific));
    near(p.basis, linked(|d| d.basis));
    near(p.non_equity_and_cash, linked(|d| d.non_equity_and_cash));
    near(p.execution, linked(|d| d.execution));
    near(p.benchmark_gap, linked(|d| d.benchmark_gap));
    near(p.uncovered, linked(|d| d.uncovered));
    near(p.uncovered_weight, average(|d| d.uncovered_weight));
    assert_eq!(p.styles.len(), 10);
    assert_eq!(p.industries.len(), 31);
    assert_eq!(p.styles[9].name, STYLE_NAMES[9]);
    assert_eq!(p.industries[30].name, SECTOR_CODES[30].to_string());
    near(p.styles[9].exposure, average(|d| d.style_exposure[9]));
    near(
        p.industries[30].exposure,
        average(|d| d.industry_exposure[30]),
    );
    near(p.styles[9].contribution, p.style);
    near(
        p.industries[30].contribution,
        linked(|d| d.industry_returns[30]),
    );
    near(
        p.country
            + p.style
            + p.industry
            + p.specific
            + p.basis
            + p.non_equity_and_cash
            + p.execution,
        gross - base,
    );
}

#[test]
fn phases_average_before_carino_and_each_realization_period_closes() {
    let mut m = MockMarket::new();
    let benchmark = Some(index());
    let hedge = m.future_position(If, -1, 4000, 4040);
    let equal = attribute_day(&m, &[hedge], 2_000_000.into(), 1_988_000.into(), benchmark).unwrap();
    let stock = |market: &MockMarket, s, end: i32| {
        attribute_day(
            market,
            &[Holding::CashSecurity(s, 100.into())],
            100.into(),
            end.into(),
            benchmark,
        )
        .unwrap()
    };
    let mut group = Attribution::default();
    group.add_phase(&stock(&m, a(), 104), 2);
    group.add_phase(&stock(&m, b(), 98), 2);
    near(group.portfolio_return, 0.01);
    near(group.benchmark_return, -0.006);
    near(group.style_exposure[9], 0.75);
    near(group.specific, 0.0025);
    near(group.industry_exposure[30], -0.25);
    m.factors = None;
    let skipped = stock(&m, a(), 104);
    let large = attribute_day(&m, &[], 100.into(), 160.into(), benchmark).unwrap();
    let days = [
        (date("2024-12-31"), equal),
        (date("2025-01-02"), group),
        (date("2025-01-03"), skipped),
        (date("2025-02-05"), large),
    ];
    let report = summarize(&days, benchmark, "snapshot".into(), true).unwrap();
    assert_eq!(report.benchmark, benchmark);
    assert_eq!(report.manifest_id, "snapshot");
    assert_eq!(
        report.uncovered_days,
        vec![
            UncoveredDay {
                trade_date: days[2].0,
                weight: 1.5
            },
            UncoveredDay {
                trade_date: days[3].0,
                weight: 1.
            },
        ]
    );
    check_period(&report.full, "full", &days);
    near(report.full.portfolio_return, 0.994 * 1.01 * 1.04 * 1.6 - 1.);
    assert_eq!(report.yearly.len(), 2);
    check_period(&report.yearly[0], "2024", &days[..1]);
    check_period(&report.yearly[1], "2025", &days[1..]);
    let months = report.monthly.unwrap();
    assert_eq!(months.len(), 3);
    check_period(&months[0], "2024-12", &days[..1]);
    check_period(&months[1], "2025-01", &days[1..3]);
    check_period(&months[2], "2025-02", &days[3..]);
    let compact = summarize(&days, benchmark, "snapshot".into(), false).unwrap();
    assert!(compact.monthly.is_none());
    assert_eq!(compact.full, report.full);
}

#[test]
fn missing_quotes_and_invalid_notionals_are_errors() {
    let mut m = MockMarket::new();
    let failure = |market: &MockMarket, h: &[Holding], bench| {
        attribute_day(market, h, 100.into(), 100.into(), bench).unwrap_err()
    };
    let contract = FutureContractId::new(If, "2503").unwrap();
    let position = |price| Holding::Future(contract, -1, price);
    assert!(failure(&m, &[position(4000.into())], None).contains("settle"));
    m.future_position(If, -1, 4000, 4040);
    assert!(failure(&m, &[position(Decimal::MAX)], None).contains("名义市值"));
    assert!(failure(&m, &[position(Decimal::ZERO)], None).contains("比率"));
    assert!(failure(&m, &[], Some(a())).contains("index"));
    assert!(failure(&m, &[Holding::CashSecurity(index(), 100.into())], None).contains("unknown"));
    m.returns.remove(&a());
    assert!(failure(&m, &[], Some(index())).contains("close"));
    m.baskets.clear();
    assert!(failure(&m, &[], Some(index())).contains("weights"));
    m.factors = None;
    assert!(failure(&m, &[Holding::CashSecurity(a(), 100.into())], None).contains("close"));
    assert!(attribute_day(&m, &[], Decimal::ZERO, 100.into(), None).is_err());
    assert!(attribute_day(&m, &[], 100.into(), Decimal::ZERO, None).is_err());
}

#[test]
fn invalid_days_fail_with_realization_date() {
    assert!(summarize(&[], None, String::new(), false).is_err());
    let mut exposure = Attribution::default();
    exposure.industry_exposure[30] = f64::NAN;
    for bad in [
        Attribution {
            portfolio_return: -1.,
            ..Default::default()
        },
        Attribution {
            benchmark_return: -1.1,
            ..Default::default()
        },
        Attribution {
            specific: 0.001,
            ..Default::default()
        },
        Attribution {
            basis: f64::NAN,
            ..Default::default()
        },
        Attribution {
            benchmark_gap: f64::INFINITY,
            ..Default::default()
        },
        Attribution {
            uncovered: f64::NAN,
            ..Default::default()
        },
        Attribution {
            uncovered_weight: -0.1,
            ..Default::default()
        },
        Attribution {
            uncovered_weight: f64::NAN,
            ..Default::default()
        },
        exposure,
    ] {
        let day = date("2025-01-02");
        let err = summarize(&[(day, bad)], None, String::new(), true).unwrap_err();
        assert!(err.contains(&day.to_string()), "{err}");
    }
}

#[test]
fn fractional_values_net_against_index_before_counting_uncovered_weight() {
    let mut m = MockMarket::new();
    m.factors = None;
    // NAV 10.04, benchmark values 2.51 and 7.53. Only B is underweight by 0.01.
    let holdings = [
        Holding::CashSecurity(a(), Decimal::new(251, 2)),
        Holding::CashSecurity(b(), Decimal::new(752, 2)),
    ];
    let day = attribute_day(
        &m,
        &holdings,
        Decimal::new(1004, 2),
        Decimal::new(999, 2),
        Some(index()),
    )
    .unwrap();
    assert!((day.uncovered_weight - 1. / 1004.).abs() < 1e-12);
    near(day.uncovered, 0.02 / 1004.);
    near(day.portfolio_return, -5. / 1004.);
    near(day.execution, 0.001);
}
