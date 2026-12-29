use super::panel::{PanelFilter, load_filtered_with_timing};
use qsuite_core::*;
use qsuite_factor::*;
use qsuite_store::DataStore;
use std::sync::atomic::{AtomicUsize, Ordering};

fn load_test_columns(
    store: &DataStore,
    panel: &MarketPanel,
    fields: impl IntoIterator<Item = BuiltinField>,
) -> Result<LoadedColumns, super::DataEngineError> {
    super::panel::load_columns(
        store,
        &super::panel::Metadata::read(store)?,
        panel,
        DEFAULT_BENCHMARK_INDEX.parse()?,
        &fields.into_iter().collect(),
        &mut Default::default(),
    )
    .map(|b| b.contiguous(panel.securities.len()))
}

fn formula(expr: &str) -> FactorSpec {
    FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap()
}

struct FixtureDir(std::path::PathBuf);
impl Drop for FixtureDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

struct MarketFixture {
    _dir: FixtureDir,
    store: DataStore,
    dates: Vec<TradeDate>,
    ids: [SecurityId; 4],
    closes: [[i32; 6]; 3],
}

fn market_fixture() -> MarketFixture {
    market_fixture_with_first_stock_closes([18, 20, 12, 10, 9, 10])
}

pub(super) fn daily_dataset_panel() -> MarketPanel {
    let f = market_fixture();
    load(&f.store, f.dates[0], f.dates[5], 0, None).unwrap()
}

fn market_fixture_with_first_stock_closes(first_stock_closes: [i32; 6]) -> MarketFixture {
    market_fixture_for_year(1990, first_stock_closes)
}

fn market_fixture_for_year(year: i32, first_stock_closes: [i32; 6]) -> MarketFixture {
    static NEXT_FIXTURE_ID: AtomicUsize = AtomicUsize::new(0);
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "fixture-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT_FIXTURE_ID.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    let dir = FixtureDir(path);
    let store = DataStore::new(&dir.0);
    let dates: Vec<_> = [19, 20, 21, 24, 25, 26]
        .map(|d| TradeDate::from_ymd(year, 12, d).unwrap())
        .into();
    let ids: [SecurityId; 4] = [
        "600000.SH",
        "600001.SH",
        "510300.SH",
        DEFAULT_BENCHMARK_INDEX,
    ]
    .map(|s| s.parse().unwrap());
    let stock = SecurityInfo::stock(ids[0], Board::Main, "A", dates[0], None).unwrap();
    let cycle = stock.settlement_cycle.unwrap();
    let mut secs = [
        stock,
        SecurityInfo::stock(ids[1], Board::Main, "B", dates[0], Some(dates[5])).unwrap(),
        SecurityInfo::etf(ids[2], "E", dates[1], None, cycle).unwrap(),
        SecurityInfo::index(ids[3], "I", dates[0], None).unwrap(),
    ];
    let mut calendar_dates = dates.clone();
    if dates[0] > CALENDAR_START_DATE {
        calendar_dates.insert(0, CALENDAR_START_DATE);
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(calendar_dates).unwrap())
        .unwrap();
    secs.sort_by_key(|s| s.security_id);
    store.publish_security_info(&secs).unwrap();
    let actions = vec![
        CorporateAction {
            security_id: ids[0],
            ex_date: dates[2],
            action_kind: ActionKind::Ordinary,
            cash_dividend_per_unit: 0.into(),
            share_multiplier: 2.into(),
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: 2.into(),
        },
        CorporateAction {
            security_id: ids[0],
            ex_date: dates[4],
            action_kind: ActionKind::Ordinary,
            cash_dividend_per_unit: 2.into(),
            share_multiplier: 1.into(),
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: Decimal::new(25, 1),
        },
    ];
    let closes = [
        first_stock_closes,
        [20, 17, 20, 20, 20, 20],
        [10, 10, 10, 10, 10, 10],
    ];
    let mut bars = Vec::new();
    for (s, &id) in ids[..3].iter().enumerate() {
        for (t, &date) in dates.iter().enumerate() {
            if (s == 1 && t == 5) || (s == 2 && t == 0) {
                continue;
            }
            let suspended = s == 1 && t == 3;
            let close = closes[s][t];
            let pre = if s == 0 && t == 2 {
                10
            } else if s == 0 && t == 4 {
                8
            } else {
                closes[s][t.saturating_sub(1)]
            };
            let volume = if suspended { 0 } else { [100, 75, 125][s] };
            let vwap = close + if suspended { 0 } else { [2, 3, 0][s] };
            bars.push(DailyBar {
                security_id: id,
                trade_date: date,
                pre_close: pre.into(),
                open: close.into(),
                high: vwap.into(),
                low: close.into(),
                close: close.into(),
                amount: (volume * i64::from(vwap)).into(),
                volume,
                trade_status: if suspended {
                    TradeStatus::Suspended
                } else {
                    TradeStatus::Trading
                },
                risk_status: if suspended {
                    RiskStatus::St
                } else {
                    RiskStatus::Normal
                },
                has_price_limit: t != 0,
                limit_up: if t != 0 { 30 } else { 0 }.into(),
                limit_down: if t != 0 { 1 } else { 0 }.into(),
            });
        }
    }
    let idx: Vec<_> = dates
        .iter()
        .take(5)
        .map(|&date| {
            IndexDailyBar::new(
                ids[3],
                date,
                10.into(),
                8.into(),
                10.into(),
                8.into(),
                10.into(),
                100,
                1000.into(),
            )
            .unwrap()
        })
        .collect();
    bars.sort_by_key(|b| (b.security_id, b.trade_date));
    let member = IndexConstituent::new(ids[3], ids[0], dates[0], None).unwrap();
    store.publish_index_tables(&idx, &[member]).unwrap();
    store
        .publish_market_tables(&actions, &[(year, bars)].into(), true)
        .unwrap();
    MarketFixture {
        _dir: dir,
        store,
        dates,
        ids,
        closes,
    }
}

#[test]
fn market_panel_and_point_in_time_returns() {
    let fixture = market_fixture();
    let MarketFixture {
        store,
        dates,
        ids,
        closes,
        ..
    } = &fixture;
    let p = load(store, dates[1], dates[5], 20, None).unwrap();
    assert_eq!(p.calendar_offset, 0);
    assert_eq!(p.eval_start_idx, 1);
    assert_eq!(p.securities.len(), 3);
    assert_eq!(std::mem::size_of_val(&p.sector_group[0]), 2);
    assert_eq!(
        p.sector_group.iter().copied().collect::<Vec<_>>(),
        vec![MISSING_GROUP; dates.len() * 3]
    );
    assert_eq!(
        p.industry_group.iter().copied().collect::<Vec<_>>(),
        vec![MISSING_GROUP; dates.len() * 3]
    );
    assert_eq!(
        p.subindustry_group.iter().copied().collect::<Vec<_>>(),
        vec![MISSING_GROUP; dates.len() * 3]
    );
    assert!(
        p.loaded.numeric[&BuiltinField::Cap]
            .iter()
            .chain(p.loaded.numeric[&BuiltinField::CircCap].iter())
            .all(|value| value.is_nan())
    );
    assert!(p.loaded.numeric[&BuiltinField::BenchClose][5].is_nan());
    let col = |id| {
        p.securities
            .iter()
            .position(|s| s.security_id == id)
            .unwrap()
    };
    let a = col(ids[0]);
    let b = col(ids[1]);
    assert_eq!(
        p.loaded.numeric[&BuiltinField::AdjVolume][6 + a].to_bits(),
        50_f64.to_bits()
    );
    assert!(p.loaded.numeric[&BuiltinField::AdjClose][9 + b].is_nan());
    assert!(p.loaded.numeric[&BuiltinField::LimitUp][a].is_nan());
    assert_eq!(p.loaded.boolean[&BuiltinField::IsSt][9 + b], BoolVal::True);
    assert_eq!(p.trade_status[15 + b], None);
    let output = evaluate_on_panel_from(
        &check_factor(&formula("ts_ret(close,1)")).unwrap(),
        &p,
        &UniverseMask::all_trading(&p),
        0,
    )
    .unwrap();
    assert_eq!(&output.cn_a_dates(), dates);
    for (t, _) in dates.iter().enumerate() {
        for (s, &id) in ids[..3].iter().enumerate() {
            let v = output.values[t * 3 + col(id)];
            if t == 0 || (s == 1 && t >= 3) || (s == 2 && t <= 1) {
                assert!(v.is_nan());
                continue;
            }
            let factors = if s == 0 {
                [1., 1., 2., 2., 2.5, 2.5]
            } else {
                [1.; 6]
            };
            math::assert_forward_return(v, t, &closes[s], &factors);
        }
    }
    let sliced = evaluate_on_panel(
        &check_factor(&formula("list_days + bench_close/bench_close + 1")).unwrap(),
        &p,
        &UniverseMask::all_trading(&p),
    )
    .unwrap();
    assert_eq!(sliced.cn_a_dates(), dates[1..]);
    assert_eq!(sliced.values[a].to_bits(), 3_f64.to_bits());
}

#[test]
fn market_cap_uses_raw_close_and_point_in_time_share_capital() {
    let fixture = market_fixture_with_first_stock_closes([18, 20, 10, 10, 9, 10]);
    let dates = &fixture.dates;
    let [first, second, etf, _] = fixture.ids;
    let shares = |security_id, change_date, total_shares, circulating_shares| ShareCapital {
        security_id,
        change_date,
        total_shares,
        circulating_shares,
    };
    fixture
        .store
        .publish_share_capital(&[
            shares(first, dates[1], 100, 60),
            shares(first, dates[2], 200, 120),
            shares(second, dates[0], 50, 0),
            shares(second, dates[3], 50, 20),
        ])
        .unwrap();
    let panel = load(&fixture.store, dates[0], dates[4], 0, None).unwrap();
    let universe = UniverseMask::all_trading(&panel);

    for (expr, expected_first, expected_second) in [
        (
            "cap",
            [None, Some(2000.0), Some(2000.0), Some(2000.0), Some(1800.0)],
            [Some(1000.0), Some(850.0), Some(1000.0), None, Some(1000.0)],
        ),
        (
            "circ_cap",
            [None, Some(1200.0), Some(1200.0), Some(1200.0), Some(1080.0)],
            [None, None, None, None, Some(400.0)],
        ),
    ] {
        let checked = check_factor(&formula(expr)).unwrap();
        let output = evaluate_on_panel(&checked, &panel, &universe).unwrap();
        assert_eq!(output.cn_a_dates(), dates[..5]);
        let width = output.securities.len();
        for (id, expected) in [
            (first, expected_first),
            (second, expected_second),
            (etf, [None; 5]),
        ] {
            let col = output.securities.iter().position(|&s| s == id).unwrap();
            for (t, expected) in expected.into_iter().enumerate() {
                let actual = output.values[t * width + col];
                if let Some(expected) = expected {
                    assert_eq!(
                        actual.to_bits(),
                        f64::to_bits(expected),
                        "{expr}, {id}, day {t}"
                    );
                } else {
                    assert!(actual.is_nan(), "{expr}, {id}, day {t}: {actual}");
                }
            }
        }
    }
}

#[test]
fn filtered_market_panel_preserves_selected_columns() {
    let fixture = market_fixture();
    let MarketFixture {
        store, dates, ids, ..
    } = &fixture;
    let unfiltered = load(store, dates[1], dates[5], 1, None).unwrap();
    let unfiltered_cols = unfiltered.securities.len();
    let allowed = [ids[0], ids[1]].into_iter().collect();
    let filter = PanelFilter {
        allowed_securities: Some(&allowed),
        ..Default::default()
    };
    let (filtered, timing) =
        load_filtered_with_timing(store, dates[1], dates[5], 1, None, &filter).unwrap();
    let columns = [ids[0], ids[1]].map(|id| {
        unfiltered
            .securities
            .iter()
            .position(|s| s.security_id == id)
            .unwrap()
    });
    assert_eq!(unfiltered_cols, 3);
    assert_eq!(
        filtered.securities,
        columns.map(|i| unfiltered.securities[i].clone())
    );
    assert_eq!(filtered.cn_a_dates(), unfiltered.cn_a_dates());
    assert_eq!(filtered.calendar_offset, unfiltered.calendar_offset);
    assert_eq!(filtered.eval_start_idx, unfiltered.eval_start_idx);
    assert_eq!(filtered.latest_trade_date(), unfiltered.latest_trade_date());
    assert_eq!((timing.rows, timing.cols), (dates.len(), columns.len()));
    assert_eq!(timing.daily_bar_rows, 16);

    for (actual, expected) in [
        (
            &filtered.loaded.numeric[&BuiltinField::BenchOpen],
            &unfiltered.loaded.numeric[&BuiltinField::BenchOpen],
        ),
        (
            &filtered.loaded.numeric[&BuiltinField::BenchClose],
            &unfiltered.loaded.numeric[&BuiltinField::BenchClose],
        ),
        (
            &filtered.loaded.numeric[&BuiltinField::BenchAmount],
            &unfiltered.loaded.numeric[&BuiltinField::BenchAmount],
        ),
    ] {
        assert!(
            actual
                .iter()
                .map(|v| v.to_bits())
                .eq(expected.iter().map(|v| v.to_bits()))
        );
    }
    macro_rules! assert_cells {
        ($($field:ident $(.$convert:ident())?),+ $(,)?) => {
            $(
                assert_eq!(filtered.$field.len(), timing.rows * timing.cols);
                for row in 0..timing.rows {
                    for (col, &original) in columns.iter().enumerate() {
                        let k = row * timing.cols + col;
                        let old = row * unfiltered_cols + original;
                        assert_eq!(
                            filtered.$field[k] $(.$convert())?,
                            unfiltered.$field[old] $(.$convert())?,
                            "{} on row {row}, column {col}",
                            stringify!($field),
                        );
                    }
                }
            )+
        };
    }
    assert_cells!(adj_factor.to_bits(), trade_status, risk_status);
    for row in 0..timing.rows {
        for (col, &original) in columns.iter().enumerate() {
            let k = row * timing.cols + col;
            let old = row * unfiltered_cols + original;
            for (field, values) in &filtered.loaded.numeric {
                if values.len() != timing.rows {
                    assert_eq!(
                        values[k].to_bits(),
                        unfiltered.loaded.numeric[field][old].to_bits(),
                        "{field:?}"
                    );
                }
            }
            for (field, values) in &filtered.loaded.boolean {
                assert_eq!(values[k], unfiltered.loaded.boolean[field][old]);
            }
        }
    }
}

#[test]
#[allow(clippy::float_arithmetic)]
fn observation_day_forward_adjustment_at_expression_boundaries() {
    let fixture = market_fixture();
    let p = load(&fixture.store, fixture.dates[1], fixture.dates[5], 1, None).unwrap();
    let universe = UniverseMask::all_trading(&p);
    let evaluate = |expr| {
        evaluate_on_panel(&check_factor(&formula(expr)).unwrap(), &p, &universe)
            .unwrap()
            .values
    };
    let column = |id| {
        p.securities
            .iter()
            .position(|s| s.security_id == id)
            .unwrap()
    };
    let width = p.securities.len();
    let [a, b, etf] = [fixture.ids[0], fixture.ids[1], fixture.ids[2]].map(column);
    let assert_close = |actual: f64, expected: f64| {
        assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
    };

    let price_delta = evaluate("ts_delta(close, 1)");
    let volume_delta = evaluate("ts_delta(volume, 1)");
    let close = evaluate("close");
    let factors = [1., 1., 2., 2., 2.5, 2.5];
    let raw = fixture.closes[0].map(f64::from);
    for t in 1..factors.len() {
        let k = (t - 1) * width + a;
        assert_close(close[k], raw[t]);
        assert_close(
            price_delta[k],
            raw[t] - raw[t - 1] * factors[t - 1] / factors[t],
        );
        assert_close(volume_delta[k], 100.0 - 100.0 * factors[t] / factors[t - 1]);
    }

    for (adjusted, raw) in evaluate("cs_rank(close)")
        .into_iter()
        .zip(evaluate("cs_rank(raw_close)"))
    {
        if raw.is_nan() {
            assert!(adjusted.is_nan());
        } else {
            assert_close(adjusted, raw);
        }
    }

    let split = width;
    for expr in ["cs_rank(ts_delta(close, 1))", "cs_rank(vwap - close)"] {
        let ranks = evaluate(expr);
        assert_close(ranks[split + etf], 0.0);
        assert_close(ranks[split + a], 0.5);
        assert_close(ranks[split + b], 1.0);
    }
    let volume_ranks = evaluate("cs_rank(volume)");
    assert_close(volume_ranks[split + b], 0.0);
    assert_close(volume_ranks[split + a], 0.5);
    assert_close(volume_ranks[split + etf], 1.0);
    let spreads = evaluate("cs_scale(vwap - close)");
    assert_close(spreads[split + a], 0.4);
    assert_close(spreads[split + b], 0.6);
}

#[test]
#[allow(clippy::float_arithmetic)]
fn to_raw_number_rescales_adjusted_panels_before_arithmetic() {
    let fixture = market_fixture();
    let panel = load(&fixture.store, fixture.dates[1], fixture.dates[5], 3, None).unwrap();
    let universe = UniverseMask::all_trading(&panel);
    let evaluate = |expr: &str| {
        evaluate_on_panel(&check_factor(&formula(expr)).unwrap(), &panel, &universe)
            .unwrap()
            .values
    };
    let assert_close = |actual: f64, expected: f64| {
        assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
    };
    for (actual, expected) in evaluate("to_raw_number(close)")
        .into_iter()
        .zip(evaluate("raw_close"))
    {
        if expected.is_nan() {
            assert!(actual.is_nan());
        } else {
            assert_close(actual, expected);
        }
    }
    for input in ["raw_close", "amount", "ts_ret(close, 1)"] {
        let actual = evaluate(&format!("to_raw_number({input})"));
        let expected = evaluate(input);
        assert!(
            actual
                .iter()
                .map(|v| v.to_bits())
                .eq(expected.iter().map(|v| v.to_bits())),
            "{input}"
        );
    }

    let width = panel.securities.len();
    let col = panel
        .securities
        .iter()
        .position(|s| s.security_id == fixture.ids[0])
        .unwrap();
    let delta = evaluate("to_raw_number(ts_delta(close, 1))");
    let volume = evaluate("to_raw_number(volume)");
    let combined = evaluate("to_raw_number(close - open) + ts_corr(close, open, 3)");
    let factors = [1., 1., 2., 2., 2.5, 2.5];
    let raw = fixture.closes[0].map(f64::from);
    for t in panel.eval_start_idx..factors.len() {
        let k = (t - panel.eval_start_idx) * width + col;
        assert_close(delta[k], raw[t] - raw[t - 1] * factors[t - 1] / factors[t]);
        assert_close(volume[k], 100.0);
        if t >= 2 {
            assert_close(combined[k], 1.0);
        }
    }
}

#[test]
#[allow(clippy::float_arithmetic)]
fn ts_sma_matches_observation_day_forward_adjusted_prices_and_ranks() {
    let fixture = market_fixture();
    let expr = "ts_sma(close, 3, 1)";
    let checked = check_factor(&formula(expr)).unwrap();
    let panel = load(
        &fixture.store,
        fixture.dates[1],
        fixture.dates[5],
        checked.warmup_days,
        None,
    )
    .unwrap();
    let universe = UniverseMask::all_trading(&panel);
    let smooth = evaluate_on_panel(&checked, &panel, &universe).unwrap();
    let ranked = evaluate_on_panel(
        &check_factor(&formula(&format!("cs_rank({expr})"))).unwrap(),
        &panel,
        &universe,
    )
    .unwrap();
    assert_eq!(smooth.cn_a_dates(), fixture.dates[1..]);
    assert_eq!(ranked.cn_a_dates(), smooth.cn_a_dates());

    let factors = [[1., 1., 2., 2., 2.5, 2.5], [1.; 6], [1.; 6]];
    let width = panel.securities.len();
    for t in 1..fixture.dates.len() {
        let mut expected = vec![f64::NAN; width];
        for (col, security) in panel.securities.iter().enumerate() {
            let s = fixture
                .ids
                .iter()
                .position(|&id| id == security.security_id)
                .unwrap();
            let mut state = None;
            for day in 0..=t {
                if (s == 1 && matches!(day, 3 | 5)) || (s == 2 && day == 0) {
                    continue;
                }
                let price = f64::from(fixture.closes[s][day]) * factors[s][day] / factors[s][t];
                let next = state.map_or(price, |prev| prev + (price - prev) / 3.0);
                state = Some(next);
                if day == t {
                    expected[col] = next;
                }
            }
        }
        let mut expected_ranks = vec![f64::NAN; width];
        let valid: Vec<_> = expected
            .iter()
            .zip(universe.row(t))
            .filter_map(|(&x, &m)| (m && x.is_finite()).then_some(x))
            .collect();
        if valid.len() > 1 {
            for (i, &x) in expected.iter().enumerate() {
                if universe.get(t, i) && x.is_finite() {
                    let lo = valid.iter().filter(|&&v| v < x).count();
                    let hi = valid.iter().filter(|&&v| v <= x).count() - 1;
                    expected_ranks[i] = (lo as f64).midpoint(hi as f64) / (valid.len() - 1) as f64;
                }
            }
        }
        let range = (t - 1) * width..t * width;
        for (actual, expected) in smooth.values[range.clone()]
            .iter()
            .zip(expected)
            .chain(ranked.values[range].iter().zip(expected_ranks))
        {
            if expected.is_nan() {
                assert!(actual.is_nan(), "day {t}: {actual} should be NaN");
            } else {
                assert!(
                    (actual - expected).abs() < 1e-12,
                    "day {t}: {actual} != {expected}"
                );
            }
        }
    }
}

#[test]
fn ts_regbeta_if_broadcasts_benchmark_inputs() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let mut panel = load(&fixture.store, dates[0], dates[2], 0, None).unwrap();
    let width = panel.securities.len();
    panel.loaded.numeric.insert(
        BuiltinField::BenchClose,
        ColumnBuffer::contiguous(vec![1., 3., 9.], 1),
    );
    panel.loaded.numeric.insert(
        BuiltinField::BenchOpen,
        ColumnBuffer::contiguous(vec![4.; 3], 1),
    );
    panel.loaded.numeric.insert(
        BuiltinField::ListDays,
        ColumnBuffer::contiguous(
            [5., 9., 100.]
                .into_iter()
                .flat_map(|v| std::iter::repeat_n(v, width))
                .collect(),
            width,
        ),
    );
    let checked = check_factor(&formula(
        "ts_regbeta_if(list_days, to_raw_number(bench_close), bench_close < bench_open, 3)",
    ))
    .unwrap();
    let universe = UniverseMask::all_trading(&panel);
    let output = evaluate_on_panel(&checked, &panel, &universe).unwrap();
    assert!(output.values[..2 * width].iter().all(|v| v.is_nan()));
    assert!(
        output.values[2 * width..]
            .iter()
            .all(|v| v.to_bits() == 2.0_f64.to_bits())
    );
}

#[test]
#[allow(clippy::float_arithmetic)]
fn rolling_extrema_and_product_in_factor_expressions() {
    assert!(matches!(
        check_factor(&formula("ts_product(close, 2)")),
        Err(FactorError::TypeError { message, .. })
            if message == "ts_product requires dimensionless Number input"
    ));

    let fixture = market_fixture();
    let dates = &fixture.dates;
    let panel = load(&fixture.store, dates[2], dates[2], 2, None).unwrap();
    let universe = UniverseMask::all_trading(&panel);
    let a = panel
        .securities
        .iter()
        .position(|s| s.security_id == fixture.ids[0])
        .unwrap();
    for (expr, expected) in [
        ("ts_argmax(close, 2)", 2.),
        ("ts_wma(bench_open, 2) / close", 8. / 24.),
        ("ts_sumac_max(close, 2) / close", (20. + 24.) / 24.),
        ("ts_sumac_min(-close, 2) / close", (-20. - 24.) / 24.),
        ("ts_argmin(close, 2)", 1.),
        ("ts_argmax(list_days, 2)", 2.),
        ("ts_argmin(list_days, 2)", 1.),
        ("ts_product(ts_ret(close, 1) + 1.0, 2)", 24. / 18.),
    ] {
        let checked = check_factor(&formula(expr)).unwrap();
        assert_eq!(checked.output_type.value_type, ValueType::Number);
        let output = evaluate_on_panel(&checked, &panel, &universe).unwrap();
        assert!((output.values[a] - expected).abs() < 1e-12, "{expr}");
    }
}

#[test]
fn industry_neutralization_uses_point_in_time_groups_and_adjustment() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let [first, second, etf, _] = fixture.ids;
    let assignment =
        |security_id, in_date, out_date, industry: &str, subindustry: &str| SecurityIndustry {
            security_id,
            in_date,
            out_date,
            sector: "Shared".into(),
            industry: industry.into(),
            subindustry: subindustry.into(),
        };
    fixture
        .store
        .publish_security_industry(&[
            assignment(first, dates[0], Some(dates[1]), "Original", "First"),
            assignment(first, dates[1], Some(dates[2]), "Original", "Together"),
            assignment(first, dates[2], None, "New", "New"),
            assignment(second, dates[0], None, "Original", "Together"),
        ])
        .unwrap();
    let panel = load(&fixture.store, dates[0], dates[3], 0, None).unwrap();
    let universe = UniverseMask::all_trading(&panel);
    let evaluate = |expr| {
        let checked = check_factor(&formula(expr)).unwrap();
        assert_eq!(checked.output_type.value_type, ValueType::Number);
        evaluate_on_panel(&checked, &panel, &universe).unwrap()
    };
    let assert_row = |output: &FactorOutput, date, expected: [Option<f64>; 3]| {
        let row = output.cn_a_dates().iter().position(|&d| d == date).unwrap();
        let width = output.securities.len();
        for (id, expected) in [first, second, etf].into_iter().zip(expected) {
            let col = output.securities.iter().position(|&s| s == id).unwrap();
            let value = output.values[row * width + col];
            if let Some(expected) = expected {
                assert_eq!(value.to_bits(), expected.to_bits());
            } else {
                assert!(value.is_nan());
            }
        }
    };

    let sector = evaluate("cs_ind_neutralize_sector(close)");
    assert_row(&sector, dates[1], [Some(1.5), Some(-1.5), None]);
    assert_row(&sector, dates[2], [Some(-4.), Some(4.), None]);
    assert_row(&sector, dates[3], [Some(0.), None, None]);

    let industry = evaluate("cs_ind_neutralize_industry(close)");
    assert_row(&industry, dates[1], [Some(1.5), Some(-1.5), None]);
    assert_row(&industry, dates[2], [Some(0.), Some(0.), None]);

    let subindustry = evaluate("cs_ind_neutralize_subindustry(close)");
    assert_row(&subindustry, dates[0], [Some(0.), Some(0.), None]);
    assert_row(&subindustry, dates[1], [Some(1.5), Some(-1.5), None]);
    assert_row(&subindustry, dates[2], [Some(0.), Some(0.), None]);
    assert_row(&subindustry, dates[3], [Some(0.), None, None]);

    let delta = evaluate("cs_ind_neutralize_sector(ts_delta(close, 1))");
    assert_row(&delta, dates[2], [Some(-0.5), Some(0.5), None]);
}

#[test]
fn benchmark_open_loads_index_open_and_preserves_missing_dates() {
    assert_eq!(
        BuiltinField::BenchOpen.expr_type(),
        ExprType {
            shape: Shape::Series,
            value_type: ValueType::AdjPrice,
        }
    );
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let panel = load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    for (&open, &close) in panel.loaded.numeric[&BuiltinField::BenchOpen]
        .iter()
        .take(5)
        .zip(panel.loaded.numeric[&BuiltinField::BenchClose].iter())
    {
        assert_eq!(open.to_bits(), 8_f64.to_bits());
        assert_eq!(close.to_bits(), 10_f64.to_bits());
    }
    assert!(panel.loaded.numeric[&BuiltinField::BenchOpen][5].is_nan());
}

fn tushare_values(
    store: &DataStore,
    panel: &MarketPanel,
    expr: &str,
    security: SecurityId,
) -> Vec<f64> {
    let output = evaluate_on_panel_with_loaded(
        &check_factor(&formula(expr)).unwrap(),
        panel,
        &UniverseMask::all_trading(panel),
        &load_test_columns(
            store,
            panel,
            FieldSet::from_factor(&formula(expr))
                .unwrap()
                .iter()
                .copied(),
        )
        .unwrap(),
    )
    .unwrap();
    let col = output
        .securities
        .iter()
        .position(|&id| id == security)
        .unwrap();
    output
        .values
        .chunks_exact(output.securities.len())
        .map(|row| row[col])
        .collect()
}

#[test]
fn pruned_dataset_reports_unloaded_numeric_and_boolean_fields() {
    let fixture = market_fixture();
    let panel = load(&fixture.store, fixture.dates[0], fixture.dates[5], 0, None).unwrap();
    let mask = UniverseMask::all_trading(&panel);
    let loaded = load_test_columns(&fixture.store, &panel, [BuiltinField::MarginBalance]).unwrap();
    for (field, expression) in [
        (BuiltinField::FreeCap, "free_cap"),
        (
            BuiltinField::EvtForecastIsLoss,
            "where(evt_forecast_is_loss, 1.0, 0.0)",
        ),
    ] {
        let spec = formula(expression);
        assert_eq!(required_tushare_fields(&spec).unwrap(), [field]);
        let checked = check_factor(&spec).unwrap();
        assert!(matches!(
            evaluate_on_panel_with_loaded(&checked, &panel, &mask, &loaded),
            Err(FactorError::DataError(message))
                if message == format!("field '{}' is not loaded in pruned dataset", field.as_str())
        ));
    }
    let unused = FactorSpec::parse_toml("[steps]\nunused = 'free_cap'\noutput = 'close'").unwrap();
    assert!(required_tushare_fields(&unused).unwrap().is_empty());
}

#[test]
fn tushare_fields_are_nan_when_optional_tables_are_absent() {
    let fixture = market_fixture();
    let panel = load(&fixture.store, fixture.dates[0], fixture.dates[5], 0, None).unwrap();
    let mask = UniverseMask::all_trading(&panel);
    for field in BuiltinField::ALL
        .iter()
        .filter(|field| field.dataset().is_some())
    {
        let checked = if field.expr_type().value_type == ValueType::Bool {
            check_factor(&formula(&format!("where(!{}, 1.0, 0.0)", field.as_str()))).unwrap()
        } else {
            check_factor(&formula(field.as_str())).unwrap()
        };
        let output = evaluate_on_panel_with_loaded(
            &checked,
            &panel,
            &mask,
            &load_test_columns(&fixture.store, &panel, [*field]).unwrap(),
        )
        .unwrap();
        assert_eq!(output.values.len(), panel.rows() * panel.securities.len());
        assert!(
            output.values.iter().all(|value| value.is_nan()),
            "{field:?}"
        );
    }
}

fn financial_report(
    security_id: SecurityId,
    end_date: &str,
    ann_date: TradeDate,
    revenue: i64,
    net_profit: i64,
) -> FinancialReport {
    FinancialReport {
        security_id,
        end_date: end_date.parse().unwrap(),
        ann_date,
        update_flag: 0,
        comp_type: 1,
        total_revenue: Some((revenue + 100).into()),
        revenue: Some(revenue.into()),
        oper_cost: None,
        operate_profit: None,
        n_income: None,
        n_income_attr_p: Some(net_profit.into()),
        profit_dedt: None,
        rd_exp: None,
        total_assets: None,
        total_liab: None,
        equity_attr_p: Some(revenue.into()),
        total_cur_assets: None,
        total_cur_liab: None,
        money_cap: None,
        inventories: None,
        accounts_receiv: None,
        n_cashflow_act: Some((revenue * 2).into()),
        n_cashflow_inv_act: None,
        capex: None,
        roe: None,
        roe_dt: None,
        roa: None,
        grossprofit_margin: None,
    }
}

#[test]
#[allow(clippy::float_cmp)]
fn financial_projection_activates_reports_and_restatements_on_ann_date() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let [id, other, ..] = fixture.ids;
    let prior = financial_report(id, "1990-03-31", dates[1], 10, 0);
    let latest = financial_report(id, "1990-06-30", dates[2], 30, 0);
    let prior_restatement = FinancialReport {
        ann_date: dates[4],
        update_flag: 1,
        revenue: Some(12.into()),
        ..prior.clone()
    };
    let latest_restatement = FinancialReport {
        ann_date: dates[5],
        update_flag: 1,
        revenue: Some(35.into()),
        equity_attr_p: Some(35.into()),
        ..latest.clone()
    };
    let other_report = financial_report(other, "1990-06-30", dates[1], 90, 0);
    fixture
        .store
        .publish_financial_report(&[
            prior,
            prior_restatement,
            latest,
            latest_restatement,
            other_report,
        ])
        .unwrap();
    let panel = load(&fixture.store, dates[0], dates[5], 0, None).unwrap();

    let equity = tushare_values(&fixture.store, &panel, "fin_equity", id);
    assert!(equity[0].is_nan());
    assert_eq!(equity[1..], [10.0, 30.0, 30.0, 30.0, 35.0]);

    let sq = tushare_values(&fixture.store, &panel, "fin_revenue_sq", id);
    assert!(sq[0].is_nan());
    assert_eq!(sq[1..], [10.0, 20.0, 20.0, 18.0, 23.0]);
    assert!(
        tushare_values(&fixture.store, &panel, "fin_revenue_ttm", id)
            .iter()
            .all(|v| v.is_nan())
    );

    let other_equity = tushare_values(&fixture.store, &panel, "fin_equity", other);
    assert_eq!(other_equity[3], 90.0);
    assert!(other_equity[5].is_nan());
    assert!(
        tushare_values(&fixture.store, &panel, "fin_revenue_sq", other)
            .iter()
            .all(|v| v.is_nan())
    );
}

#[test]
#[allow(clippy::float_arithmetic, clippy::float_cmp)]
fn financial_projection_computes_sq_ttm_and_yoy_across_quarters() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let id = fixture.ids[0];
    let prior_dates = ["1988-03-31", "1988-06-30", "1988-09-30", "1988-12-31"];
    let current_dates = ["1989-03-31", "1989-06-30", "1989-09-30", "1989-12-31"];
    let prior_revenue = [10, 30, 30, 70];
    let prior_profit = [-10, -25, -5, 10];
    let current_revenue = [15, 42, 75, 131];
    let current_profit = [-5, -15, 5, 35];
    let mut reports = Vec::new();
    for q in 0..4 {
        reports.push(financial_report(
            id,
            prior_dates[q],
            dates[0],
            prior_revenue[q],
            prior_profit[q],
        ));
    }
    for q in 0..4 {
        reports.push(financial_report(
            id,
            current_dates[q],
            dates[q + 1],
            current_revenue[q],
            current_profit[q],
        ));
    }
    fixture.store.publish_financial_report(&reports).unwrap();

    let panel = load(&fixture.store, dates[1], dates[4], 0, None).unwrap();
    for (expr, expected) in [
        ("fin_revenue_sq", [15.0, 27.0, 33.0, 56.0]),
        ("fin_revenue_ttm", [75.0, 82.0, 115.0, 131.0]),
        ("fin_ocf_sq", [30.0, 54.0, 66.0, 112.0]),
        ("fin_ocf_ttm", [150.0, 164.0, 230.0, 262.0]),
        ("fin_net_profit_sq", [-5.0, -10.0, 20.0, 30.0]),
        ("fin_net_profit_ttm", [15.0, 20.0, 20.0, 35.0]),
        ("fin_revenue_yoy", [0.5, 0.35, f64::NAN, 0.4]),
        ("fin_net_profit_yoy", [0.5, 1.0 / 3.0, 0.0, 1.0]),
    ] {
        for (actual, expected) in tushare_values(&fixture.store, &panel, expr, id)
            .into_iter()
            .zip(expected)
        {
            assert!(
                if expected.is_nan() {
                    actual.is_nan()
                } else {
                    (actual - expected).abs() < 1e-12
                },
                "{expr}: {actual} != {expected}"
            );
        }
    }
}

#[test]
#[allow(clippy::float_cmp)]
fn tushare_daily_fields_load_on_demand_and_use_existing_volume_adjustment() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let [id, other, ..] = fixture.ids;
    let daily_basic = DailyBasic {
        security_id: id,
        trade_date: dates[2],
        turnover_rate: Some(Decimal::new(5807, 6)),
        turnover_rate_f: None,
        pe: None,
        pe_ttm: None,
        pb: None,
        ps: None,
        ps_ttm: None,
        dv_ratio: None,
        dv_ttm: None,
        free_share: Some(1000),
    };
    let manifest = fixture
        .store
        .publish_daily_basic(
            &[(
                1990,
                vec![
                    daily_basic.clone(),
                    DailyBasic {
                        security_id: other,
                        trade_date: dates[3],
                        ..daily_basic
                    },
                ],
            )]
            .into(),
        )
        .unwrap();
    let mut engine = super::DataEngine::new(fixture.store.clone());
    let view = engine
        .prepare(&request(&fixture, [BuiltinField::FreeCap]))
        .unwrap();
    assert_eq!(view.panel.loaded.numeric.len(), 1);
    let k = view.dates().binary_search(&dates[2]).unwrap() * view.securities().len()
        + view
            .securities()
            .iter()
            .position(|s| s.security_id == id)
            .unwrap();
    assert_eq!(
        view.panel.loaded.numeric[&BuiltinField::FreeCap][k].to_bits(),
        12000_f64.to_bits()
    );
    let daily_path = &manifest.tables.daily_basic.unwrap().partitions[0].path;
    let margin = MarginTrading {
        security_id: id,
        trade_date: dates[1],
        margin_balance: 900.into(),
        margin_buy: 100.into(),
        margin_repay: None,
        short_balance: None,
        short_volume: 10,
        short_sell_volume: 2,
        short_repay_volume: None,
    };
    fixture
        .store
        .publish_margin_trading(
            &[(
                1990,
                vec![
                    margin.clone(),
                    MarginTrading {
                        trade_date: dates[2],
                        short_volume: 24,
                        ..margin
                    },
                ],
            )]
            .into(),
        )
        .unwrap();
    let flow = MoneyFlow {
        security_id: id,
        trade_date: dates[2],
        buy_sm_vol: 0,
        sell_sm_vol: 0,
        buy_md_vol: 0,
        sell_md_vol: 0,
        buy_elg_vol: 20,
        buy_lg_vol: 10,
        sell_elg_vol: 15,
        sell_lg_vol: 3,
        buy_sm_amount: Decimal::ZERO,
        sell_sm_amount: Decimal::ZERO,
        buy_md_amount: Decimal::ZERO,
        sell_md_amount: Decimal::ZERO,
        buy_elg_amount: 500.into(),
        buy_lg_amount: 250.into(),
        sell_elg_amount: 150.into(),
        sell_lg_amount: 200.into(),
        net_mf_vol: -5,
        net_mf_amount: Decimal::new(-40, 0),
    };
    fixture
        .store
        .publish_money_flow(&[(1990, vec![flow])].into())
        .unwrap();

    let intraday = qsuite_core::IntradayAggDaily {
        security_id: id,
        trade_date: dates[2],
        source_bar_mins: 1,
        valid_bars: 240,
        id_ret_first30m: Some(0.012),
        id_ret_last30m: Some(-0.004),
        id_vol_share_first30m: Some(0.25),
        id_vol_share_last30m: Some(0.15),
        id_vol: None, // e.g. one-line limit day -> NaN in panel
        id_skew: Some(0.3),
        id_kurt: Some(1.1),
        id_down_vol_share: Some(0.4),
        id_corr_close_vol: Some(0.2),
        id_corr_ret_vol: Some(-0.1),
        id_corr_ret_vol_lag1: Some(0.05),
        id_smart_vwap_ratio: Some(0.002),
        id_smart_q_vwap_ratio: Some(0.006),
        id_up_vol_share: Some(0.55),
        id_amihud: Some(0.0005),
        id_path_efficiency: Some(0.6),
    };
    fixture
        .store
        .publish_intraday_agg_daily(&[(1990, vec![intraday])].into())
        .unwrap();

    let panel = load(&fixture.store, dates[1], dates[3], 0, None).unwrap();
    assert_eq!(
        tushare_values(&fixture.store, &panel, "free_cap", id)[1],
        12_000.0
    );
    assert!(tushare_values(&fixture.store, &panel, "free_cap", other)[2].is_nan());
    assert_eq!(
        tushare_values(&fixture.store, &panel, "turnover_rate", id)[1],
        0.005807
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "margin_balance", id)[1],
        900.0
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "short_volume", id)[1],
        24.0
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "short_volume / volume", id)[1],
        0.24
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "ts_delay(short_volume, 1)", id)[1],
        20.0
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "mf_main_net_amount", id)[1],
        400.0
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "mf_main_net_vol / volume", id)[1],
        0.12
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "mf_net_vol", id)[1],
        -5.0
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "id_ret_first30m", id)[1],
        0.012
    );
    assert!(tushare_values(&fixture.store, &panel, "id_vol", id)[1].is_nan());
    assert!(tushare_values(&fixture.store, &panel, "id_ret_first30m", other)[1].is_nan());

    let fields = [
        BuiltinField::FreeCap,
        BuiltinField::TurnoverRate,
        BuiltinField::MarginBalance,
        BuiltinField::ShortVolume,
        BuiltinField::MfMainNetAmount,
        BuiltinField::MfMainNetVol,
        BuiltinField::MfNetVol,
    ];
    let loaded = load_test_columns(&fixture.store, &panel, fields).unwrap();
    let col = panel
        .securities
        .iter()
        .position(|s| s.security_id == id)
        .unwrap();
    let other_col = panel
        .securities
        .iter()
        .position(|s| s.security_id == other)
        .unwrap();
    let cell = panel.securities.len() + col;
    for (field, expected) in
        fields
            .into_iter()
            .zip([12_000.0_f64, 0.005807, 900.0, 12.0, 400.0, 6.0, -2.5])
    {
        assert_eq!(
            loaded.numeric[&field][cell].to_bits(),
            expected.to_bits(),
            "{field:?}"
        );
    }
    let suspended_cell = 2 * panel.securities.len() + other_col;
    assert!(loaded.numeric[&BuiltinField::FreeCap][suspended_cell].is_nan());

    let path = fixture.store.root().join(daily_path);
    let mut reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(&path).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap();
    let batch = reader.next().unwrap().unwrap();
    drop(reader);
    let schema = batch.schema();
    let projected = batch
        .project(&[
            schema.index_of("security_id").unwrap(),
            schema.index_of("trade_date").unwrap(),
        ])
        .unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        projected.schema(),
        None,
    )
    .unwrap();
    writer.write(&projected).unwrap();
    writer.close().unwrap();
    let mut rewritten_manifest = fixture.store.read_manifest().unwrap();
    let part = &mut rewritten_manifest
        .tables
        .daily_basic
        .as_mut()
        .unwrap()
        .partitions[0];
    (part.byte_size, part.sha256) = qsuite_store::hash_and_size_file(&path).unwrap();
    std::fs::write(
        fixture.store.manifest_path(),
        serde_json::to_vec(&rewritten_manifest).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        super::DataEngine::new(fixture.store.clone()).prepare(&request(&fixture,[BuiltinField::FreeCap])),
        Err(super::DataEngineError::Factor(FactorError::DataError(message)))
            if message.contains(&format!("missing column 'free_share' in table 'daily_basic' ({daily_path})"))
    ));

    std::fs::remove_file(fixture.store.root().join(daily_path)).unwrap();
    let checked = check_factor(&formula("free_cap")).unwrap();
    let mask = UniverseMask::all_trading(&panel);
    let output = evaluate_on_panel_with_loaded(&checked, &panel, &mask, &loaded).unwrap();
    assert_eq!(output.values[cell].to_bits(), 12_000.0_f64.to_bits());
    assert_eq!(tushare_values(&fixture.store, &panel, "close", id)[1], 12.0);
    assert_eq!(
        tushare_values(&fixture.store, &panel, "margin_balance", id)[1],
        900.0
    );
    let unused = FactorSpec::parse_toml("[steps]\nunused = 'free_cap'\noutput = 'close'").unwrap();
    assert!(evaluate_on_panel(&check_factor(&unused).unwrap(), &panel, &mask).is_ok());
    assert!(
        evaluate_on_panel(&check_factor(&formula("free_cap")).unwrap(), &panel, &mask).is_err()
    );
}

fn offset_date(date: TradeDate, days: i32) -> TradeDate {
    TradeDate::from_days_since_epoch(date.days_since_epoch() + days).unwrap()
}

#[test]
#[allow(clippy::float_cmp)]
fn forecasts_and_express_use_visible_announcements_and_expire_after_180_days() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let id = fixture.ids[0];
    let ann_date = offset_date(dates[1], -180);
    let forecast = Forecast {
        security_id: id,
        end_date: "1990-06-30".parse().unwrap(),
        ann_date,
        first_ann_date: None,
        forecast_type: "预增".into(),
        p_change_min: Some(Decimal::new(1, 1)),
        p_change_max: Some(Decimal::new(3, 1)),
        net_profit_min: Some(1_000.into()),
        net_profit_max: None,
        last_parent_net: None,
        update_flag: 0,
    };
    let express = Express {
        security_id: id,
        end_date: forecast.end_date,
        ann_date,
        revenue: Some(50_000.into()),
        operate_profit: None,
        total_profit: None,
        n_income: Some(4_000.into()),
        total_assets: None,
        equity_attr_p: None,
        diluted_eps: None,
        bps: None,
        diluted_roe: Some(Decimal::new(8, 2)),
        update_flag: 0,
    };
    let manifest = fixture.store.publish_express(&[express]).unwrap();
    fixture
        .store
        .publish_forecast(&[
            forecast.clone(),
            Forecast {
                ann_date: dates[4],
                forecast_type: "首亏".into(),
                ..forecast.clone()
            },
            Forecast {
                end_date: "1990-09-30".parse().unwrap(),
                ann_date,
                p_change_min: Some(Decimal::new(2, 1)),
                p_change_max: Some(Decimal::new(4, 1)),
                ..forecast
            },
        ])
        .unwrap();
    let panel = load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    for (field, expected) in [
        ("evt_forecast_pchg", 0.3),
        ("evt_forecast_net_profit", 1_000.0),
        ("evt_express_revenue", 50_000.0),
        ("evt_express_net_profit", 4_000.0),
        ("evt_express_roe", 0.08),
    ] {
        let values = tushare_values(&fixture.store, &panel, field, id);
        assert_eq!(values[..2], [expected; 2], "{field}");
        assert!(values[2..4].iter().all(|value| value.is_nan()), "{field}");
    }
    std::fs::remove_file(
        fixture
            .store
            .root()
            .join(manifest.tables.express.unwrap().path),
    )
    .unwrap();
    let expr = "where(!evt_forecast_is_loss, 1.0, 0.0)";
    let loss = tushare_values(&fixture.store, &panel, expr, id);
    assert_eq!(loss[..2], [1.0, 1.0]);
    assert!(loss[2..4].iter().all(|value| value.is_nan()));
    assert_eq!(loss[4..], [0.0, 0.0]);
    let filtered = tushare_values(
        &fixture.store,
        &panel,
        "where(!evt_forecast_is_loss, evt_forecast_pchg, 0.0)",
        id,
    );
    assert_eq!(filtered[..2], [0.3, 0.3]);
    assert!(filtered[2..4].iter().all(|value| value.is_nan()));
    assert_eq!(filtered[4..], [0.0, 0.0]);
    assert!(
        tushare_values(&fixture.store, &panel, expr, fixture.ids[2])
            .iter()
            .all(|value| value.is_nan())
    );
}

#[test]
#[allow(clippy::float_cmp)]
fn share_float_requires_visible_announcements_and_future_unlock_dates() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let id = fixture.ids[0];
    let rows = [
        (dates[4], 2),
        (offset_date(dates[2], 30), 3),
        (offset_date(dates[2], 90), 4),
    ]
    .map(|(float_date, ratio)| ShareFloat {
        security_id: id,
        float_date,
        ann_date: dates[2],
        float_share: 100,
        float_ratio: Some(Decimal::new(ratio, 1)),
    });
    fixture.store.publish_share_float(&rows).unwrap();
    let panel = load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    assert_eq!(
        tushare_values(&fixture.store, &panel, "evt_float_ratio_30d", id),
        [0.0, 0.0, 0.5, 0.5, 0.3, 0.3]
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "evt_float_ratio_90d", id),
        [0.0, 0.0, 0.9, 0.9, 0.7, 0.7]
    );
    let delisted = tushare_values(
        &fixture.store,
        &panel,
        "evt_float_ratio_30d",
        fixture.ids[1],
    );
    assert_eq!(delisted[..5], [0.0; 5]);
    assert!(delisted[5].is_nan());
}

#[test]
#[allow(clippy::float_cmp)]
fn holder_numbers_use_the_two_latest_visible_distinct_periods() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let id = fixture.ids[0];
    let rows = [
        ("1990-03-31", 3, 50),
        ("1990-06-30", 2, 100),
        ("1990-09-30", 1, 200),
        ("1990-09-30", 5, 100),
        ("1990-11-30", 4, 300),
    ]
    .map(|(end_date, announcement, holder_num)| HolderNumber {
        security_id: id,
        end_date: end_date.parse().unwrap(),
        ann_date: dates[announcement],
        holder_num,
    });
    fixture.store.publish_holder_number(&rows).unwrap();
    let panel = load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    let counts = tushare_values(&fixture.store, &panel, "evt_holder_num", id);
    assert!(counts[0].is_nan());
    assert_eq!(counts[1..], [200.0, 200.0, 200.0, 300.0, 300.0]);
    let change = tushare_values(&fixture.store, &panel, "evt_holder_num_chg", id);
    assert!(change[..2].iter().all(|value| value.is_nan()));
    assert_eq!(change[2..], [1.0, 1.0, 0.5, 2.0]);
}

#[test]
#[allow(clippy::float_cmp)]
fn holder_trades_repurchases_and_pledges_use_their_own_pit_windows() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let id = fixture.ids[0];
    let trades = [(offset_date(dates[1], -60), "IN", 3), (dates[0], "DE", 1)].map(
        |(ann_date, direction, ratio)| HolderTrade {
            security_id: id,
            ann_date,
            in_de: direction.into(),
            holder_type: "G".into(),
            change_vol: 1,
            change_ratio: Some(Decimal::new(ratio, 1)),
            avg_price: None,
        },
    );
    fixture.store.publish_holder_trade(&trades).unwrap();
    let repurchases = [
        (offset_date(dates[1], -90), Some(25.into())),
        (dates[0], None),
        (dates[2], Some(75.into())),
    ]
    .map(|(ann_date, amount)| Repurchase {
        security_id: id,
        ann_date,
        end_date: None,
        proc: "实施".into(),
        vol: None,
        amount,
        high_limit: None,
        low_limit: None,
    });
    fixture.store.publish_repurchase(&repurchases).unwrap();
    let pledge = PledgeStat {
        security_id: id,
        end_date: "1989-12-29".parse().unwrap(),
        pledge_count: 1,
        unrest_pledge: 50,
        rest_pledge: 0,
        total_share: 100,
        pledge_ratio: Decimal::new(5, 1),
    };
    fixture
        .store
        .publish_pledge_stat(
            &[
                (1989, vec![pledge.clone()]),
                (
                    1990,
                    vec![PledgeStat {
                        end_date: dates[2],
                        pledge_ratio: Decimal::new(2, 1),
                        ..pledge
                    }],
                ),
            ]
            .into(),
        )
        .unwrap();
    let panel = load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    for (field, expected) in [
        (
            "evt_holder_net_ratio_60d",
            [0.2, -0.1, -0.1, -0.1, -0.1, -0.1],
        ),
        (
            "evt_repurchase_amount_90d",
            [25.0, 0.0, 75.0, 75.0, 75.0, 75.0],
        ),
        ("evt_pledge_ratio", [0.5, 0.5, 0.2, 0.2, 0.2, 0.2]),
    ] {
        assert_eq!(
            tushare_values(&fixture.store, &panel, field, id),
            expected,
            "{field}"
        );
    }
}

#[test]
#[allow(clippy::float_cmp)]
fn etf_share_matches_exact_dates_and_uses_volume_adjustment() {
    let fixture = market_fixture_for_year(2022, [18, 20, 12, 10, 9, 10]);
    let dates = &fixture.dates;
    let [stock, _, etf, _] = fixture.ids;
    let mut actions = fixture.store.read_corporate_action().unwrap();
    actions.push(CorporateAction {
        security_id: etf,
        ex_date: dates[2],
        action_kind: ActionKind::EtfSplit,
        cash_dividend_per_unit: Decimal::ZERO,
        share_multiplier: 2.into(),
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: 2.into(),
    });
    actions.sort_by_key(|row| (row.security_id, row.ex_date));
    let mut bars = fixture.store.read_daily_bar_year(2022).unwrap();
    for row in bars
        .iter_mut()
        .filter(|row| row.security_id == etf && row.trade_date >= dates[2])
    {
        row.pre_close = 5.into();
        row.open = 5.into();
        row.high = 5.into();
        row.low = 5.into();
        row.close = 5.into();
        row.amount = 625.into();
    }
    fixture
        .store
        .publish_market_tables(&actions, &[(2022, bars)].into(), true)
        .unwrap();
    let shares =
        [(dates[0], 100), (dates[1], 125), (dates[2], 250)].map(|(trade_date, fund_share)| {
            FundShare {
                security_id: etf,
                trade_date,
                fund_share,
            }
        });
    fixture
        .store
        .publish_fund_share(&[(2022, shares.into())].into())
        .unwrap();
    let panel = load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    let loaded = load_test_columns(&fixture.store, &panel, [BuiltinField::EtfShare]).unwrap();
    let col = panel
        .securities
        .iter()
        .position(|s| s.security_id == etf)
        .unwrap();
    let shares = &loaded.numeric[&BuiltinField::EtfShare];
    assert!(shares[col].is_nan());
    for (day, expected) in [(1, 125.0_f64), (2, 125.0)] {
        assert_eq!(
            shares[day * panel.securities.len() + col].to_bits(),
            expected.to_bits()
        );
    }
    let values = tushare_values(&fixture.store, &panel, "etf_share", etf);
    assert!(values[0].is_nan());
    assert_eq!(values[1..3], [125.0, 250.0]);
    assert!(values[3..].iter().all(|value| value.is_nan()));
    assert_eq!(
        tushare_values(&fixture.store, &panel, "ts_delay(etf_share, 1)", etf)[2],
        250.0
    );
    assert_eq!(
        tushare_values(&fixture.store, &panel, "etf_share / volume", etf)[1..3],
        [1.0, 2.0]
    );
    assert!(
        tushare_values(&fixture.store, &panel, "etf_share", stock)
            .iter()
            .all(|value| value.is_nan())
    );
}
fn load(
    store: &DataStore,
    start: TradeDate,
    end: TradeDate,
    warmup: usize,
    benchmark: Option<SecurityId>,
) -> Result<MarketPanel, super::DataEngineError> {
    load_filtered_with_timing(
        store,
        start,
        end,
        warmup,
        benchmark,
        &PanelFilter::default(),
    )
    .map(|v| v.0)
}
mod math {
    #![allow(clippy::float_arithmetic)]
    pub(crate) fn assert_forward_return(actual: f64, t: usize, raw: &[i32], factor: &[f64]) {
        let forward: Vec<_> = (0..=t)
            .map(|k| f64::from(raw[k]) * factor[k] / factor[t])
            .collect();
        assert!((actual - (forward[t] / forward[t - 1] - 1.0)).abs() <= 1e-12);
    }
}
#[test]
fn membership_is_point_in_time() {
    use super::{UniverseSpec, grid::base_member};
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
}
fn request(
    f: &MarketFixture,
    fields: impl IntoIterator<Item = BuiltinField>,
) -> super::DataRequest {
    super::DataRequest {
        eval_start: f.dates[1],
        eval_end: Some(f.dates[5]),
        warmup_days: 0,
        universe: super::UniverseSpec::AllStock,
        benchmark: None,
        min_list_days: 0,
        fields: fields.into_iter().collect(),
        sim_context: None,
    }
}
#[test]
fn prepare_drops_before_loading_and_reuses_surviving_columns() {
    use BuiltinField::{EvtForecastIsLoss, FreeCap, MarginBalance};
    let f = market_fixture();
    let row = MarginTrading {
        security_id: f.ids[0],
        trade_date: f.dates[1],
        margin_balance: 900.into(),
        margin_buy: 100.into(),
        margin_repay: None,
        short_balance: None,
        short_volume: 10,
        short_sell_volume: 2,
        short_repay_volume: None,
    };
    let manifest = f
        .store
        .publish_margin_trading(&[(1990, vec![row])].into())
        .unwrap();
    let path = f
        .store
        .root()
        .join(&manifest.tables.margin_trading.unwrap().partitions[0].path);
    let mut engine = super::DataEngine::new(f.store.clone());
    let mut req = request(
        &f,
        [
            BuiltinField::AdjClose,
            BuiltinField::AdjHigh,
            FreeCap,
            EvtForecastIsLoss,
        ],
    );
    let view = engine.prepare(&req).unwrap();
    let base = view.panel.loaded.numeric[&BuiltinField::AdjClose]
        .row(0)
        .as_ptr();
    let keep = view.panel.loaded.numeric[&FreeCap].row(0).as_ptr();
    let bytes = std::fs::read(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    req.fields = [BuiltinField::AdjClose, FreeCap, MarginBalance]
        .into_iter()
        .collect();
    assert!(engine.prepare(&req).is_err());
    let resident = &engine.session.resident.as_ref().unwrap().view.panel.loaded;
    assert!(resident.boolean.is_empty());
    assert!(!resident.numeric.contains_key(&BuiltinField::AdjHigh));
    assert_eq!(resident.numeric[&FreeCap].row(0).as_ptr(), keep);
    std::fs::write(&path, bytes).unwrap();
    let view = engine.prepare(&req).unwrap();
    let margin = &view.panel.loaded.numeric[&MarginBalance];
    assert_eq!(margin[2].to_bits(), 900_f64.to_bits());
    let address = margin.row(0).as_ptr();
    std::fs::remove_file(path).unwrap();
    std::fs::remove_file(
        f.store.root().join(
            &f.store
                .read_manifest()
                .unwrap()
                .tables
                .daily_bar
                .unwrap()
                .partitions[0]
                .path,
        ),
    )
    .unwrap();
    req.fields = [BuiltinField::AdjClose, MarginBalance, EvtForecastIsLoss]
        .into_iter()
        .collect();
    let view = engine.prepare(&req).unwrap();
    assert_eq!(
        base,
        view.panel.loaded.numeric[&BuiltinField::AdjClose]
            .row(0)
            .as_ptr()
    );
    assert_eq!(
        address,
        view.panel.loaded.numeric[&MarginBalance].row(0).as_ptr()
    );
    assert!(!view.panel.loaded.numeric.contains_key(&FreeCap));
    assert!(view.panel.loaded.boolean.contains_key(&EvtForecastIsLoss));
    let checked = check_factor(&formula("free_cap")).unwrap();
    assert_eq!(
        evaluate_on_panel(&checked, view.panel_view(), view.mask()).unwrap_err(),
        FactorError::DataError("field 'free_cap' is not loaded in pruned dataset".into())
    );
    let checked = check_factor(&formula("margin_balance")).unwrap();
    assert_eq!(
        evaluate_on_panel(&checked, view.panel_view(), view.mask())
            .unwrap()
            .values[2]
            .to_bits(),
        900_f64.to_bits()
    );
}
#[test]
fn projection_skips_quotes_reuses_partition_bases_and_upgrades_to_full_simulation() {
    let f = market_fixture();
    let shared = Arc::new(SharedDataEngine::with_field_cache_bytes(
        f.store.clone(),
        1 << 20,
    ));
    let mut req = request(&f, [BuiltinField::AdjClose]);
    req.sim_context = Some(super::SimContextRequest {
        scope_universe: None,
        neutralize: super::NeutralizeMode::Market,
        exec_price: super::ExecPriceMode::Open,
        decay: 0,
        history_days: None,
    });
    let mut engine = super::DataEngine::from(shared.new_session());
    let view = engine.prepare_projection_shared(&req).unwrap();
    assert!(view.prices.is_empty() && view.limits.is_empty());
    let obs = (view.obs_dates.clone(), view.obs_groups.clone(), view.first);
    let base = Arc::downgrade(engine.session.active_bases.values().next().unwrap());
    drop(view);
    drop(engine);
    assert!(base.upgrade().is_some());
    let mut second = super::DataEngine::from(shared.new_session());
    let view = second.prepare_projection_shared(&req).unwrap();
    assert!(view.prepare_stats.fields_loaded.is_empty());
    assert!(
        second
            .session
            .active_bases
            .values()
            .any(|b| Arc::ptr_eq(b, &base.upgrade().unwrap()))
    );
    drop(view);
    let full = second.prepare(&req).unwrap();
    assert!(!full.prices.is_empty() && !full.limits.is_empty());
    assert_eq!(
        (full.obs_dates.clone(), full.obs_groups.clone(), full.first),
        obs
    );
    assert!(shared.field_cache_used_bytes() <= shared.field_cache_max_bytes());
    drop(second);
    shared.set_field_cache_target(0);
    assert_eq!(shared.field_cache_used_bytes(), 0);
    assert!(base.upgrade().is_none());
}

#[test]
fn simulation_can_be_added_reused_and_removed_on_a_resident_grid() {
    fn assert_sync<T: Sync>() {}
    assert_sync::<super::DataView>();
    let f = market_fixture();
    let mut engine = super::DataEngine::new(f.store.clone());
    let mut req = request(&f, []);
    let base = engine
        .prepare(&req)
        .unwrap()
        .panel
        .adj_factor
        .row(0)
        .as_ptr();
    req.sim_context = Some(super::SimContextRequest {
        scope_universe: None,
        neutralize: super::NeutralizeMode::Market,
        exec_price: super::ExecPriceMode::Open,
        decay: 0,
        history_days: Some(0),
    });
    let v = engine.prepare(&req).unwrap();
    assert_eq!(v.panel.adj_factor.row(0).as_ptr(), base);
    assert_eq!(v.prices.len(), 5);
    assert_eq!(v.price_history.len(), 12);
    let buffers = (v.prices.as_ptr(), v.limits.as_ptr(), v.obs_groups.as_ptr());
    req.fields.insert(BuiltinField::FreeCap);
    let v = engine.prepare(&req).unwrap();
    assert_eq!(
        buffers,
        (v.prices.as_ptr(), v.limits.as_ptr(), v.obs_groups.as_ptr())
    );
    req.sim_context = None;
    let v = engine.prepare(&req).unwrap();
    assert!(
        v.prices.is_empty()
            && v.limits.is_empty()
            && v.obs_groups.is_empty()
            && v.price_history.is_empty()
    );
    req.eval_start = f.dates[3];
    let v = engine.prepare(&req).unwrap();
    assert_eq!(v.dates(), &f.dates[2..]);
    assert_eq!(v.panel.loaded.numeric[&BuiltinField::FreeCap].len(), 8);
}

#[test]
fn execution_history_matches_raw_panel_quotes_bit_for_bit() {
    use super::{DataEngine, ExecPriceMode, NeutralizeMode, SimContextRequest};
    let f = market_fixture();
    let mut req = request(&f, []);
    req.eval_start = f.dates[3];
    req.warmup_days = 2;
    let (reference, _) = load_filtered_with_timing(
        &f.store,
        f.dates[2],
        f.dates[5],
        2,
        None,
        &PanelFilter {
            security_type: Some(SecurityType::Stock),
            allowed_securities: None,
        },
    )
    .unwrap();
    let mut engine = DataEngine::new(f.store.clone());
    for mode in [ExecPriceMode::Open, ExecPriceMode::Vwap] {
        req.sim_context = Some(SimContextRequest {
            scope_universe: None,
            neutralize: NeutralizeMode::Market,
            exec_price: mode,
            decay: 1,
            history_days: Some(2),
        });
        let v = engine.prepare(&req).unwrap();
        let n = v.securities().len();
        assert!(v.panel.loaded.numeric.is_empty() && v.panel.loaded.boolean.is_empty());
        let mut last = vec![f64::NAN; n];
        let expected: Vec<_> = (0..reference.adj_factor.len())
            .map(|k| {
                if reference.trade_status[k] != Some(TradeStatus::Trading)
                    || reference.loaded.numeric[&BuiltinField::AdjVolume][k] <= 0.0
                {
                    last[k % n]
                } else {
                    last[k % n] = reference.loaded.numeric[&BuiltinField::AdjClose][k];
                    match mode {
                        ExecPriceMode::Open => reference.loaded.numeric[&BuiltinField::AdjOpen][k],
                        ExecPriceMode::Vwap => reference.loaded.numeric[&BuiltinField::AdjVwap][k],
                    }
                }
            })
            .map(f64::to_bits)
            .collect();
        let second = v
            .securities()
            .iter()
            .position(|s| s.security_id == f.ids[1])
            .unwrap();
        assert_eq!(v.initial_price_history[second], Some((2, 1)));
        assert!(v.limits[0][second].suspended());
        assert!(!v.limits[1][second].suspended());
        for limit in v.limits.iter().flatten() {
            assert!(!limit.up() && !limit.down() && !limit.delisted());
        }
        assert_eq!(v.prices[0][second].to_bits(), 20_f64.to_bits());
        assert_eq!(v.prices[2][second].to_bits(), 20_f64.to_bits());
        assert_eq!(
            v.price_history
                .iter()
                .map(|p| p.to_bits())
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            v.prices
                .iter()
                .flatten()
                .map(|p| p.to_bits())
                .collect::<Vec<_>>(),
            expected[3 * n..]
        );
    }
}

#[test]
fn undeclared_base_fields_are_errors() {
    let f = market_fixture();
    let mut engine = super::DataEngine::new(f.store.clone());
    let view = engine
        .prepare(&request(&f, [BuiltinField::AdjClose]))
        .unwrap();
    for (name, expr) in [
        ("high", "high"),
        ("vwap", "vwap"),
        ("cap", "cap"),
        ("is_st", "where(is_st,1.0,0.0)"),
    ] {
        let checked = check_factor(&formula(expr)).unwrap();
        assert_eq!(
            evaluate_on_panel(&checked, view.panel_view(), view.mask()).unwrap_err(),
            FactorError::DataError(format!("field '{name}' is not loaded in pruned dataset"))
        );
    }
}

#[test]
fn open_context_and_close_feature_do_not_read_vwap_inputs() {
    use super::{DataEngine, ExecPriceMode, NeutralizeMode, SimContextRequest};
    let f = market_fixture();
    let mut manifest = f.store.read_manifest().unwrap();
    let part = &mut manifest.tables.daily_bar.as_mut().unwrap().partitions[0];
    let path = f.store.root().join(&part.path);
    let batch = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(&path).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .next()
    .unwrap()
    .unwrap();
    let keep: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, field)| {
            (!matches!(
                field.name().as_str(),
                "high" | "low" | "amount" | "pre_close"
            ))
            .then_some(i)
        })
        .collect();
    let projected = batch.project(&keep).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        projected.schema(),
        None,
    )
    .unwrap();
    writer.write(&projected).unwrap();
    writer.close().unwrap();
    (part.byte_size, part.sha256) = qsuite_store::hash_and_size_file(&path).unwrap();
    std::fs::write(
        f.store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let mut engine = DataEngine::new(f.store.clone());
    let mut req = request(&f, [BuiltinField::AdjClose]);
    req.sim_context = Some(SimContextRequest {
        scope_universe: None,
        neutralize: NeutralizeMode::Market,
        exec_price: ExecPriceMode::Open,
        decay: 1,
        history_days: None,
    });
    let view = engine.prepare(&req).unwrap();
    assert_eq!(view.panel.loaded.numeric.len(), 1);
    req.fields.insert(BuiltinField::AdjHigh);
    assert!(
        matches!(engine.prepare(&req),Err(super::DataEngineError::DataError(msg)) if msg.contains("missing column 'high'"))
    );
}

#[test]
fn prepare_stats_track_cold_and_incremental_loads() {
    use BuiltinField::{AdjClose, AdjHigh, AdjOpen};
    let f = market_fixture();
    let mut engine = super::DataEngine::new(f.store.clone());
    let mut req = request(&f, [AdjClose, AdjHigh]);
    req.sim_context = Some(super::SimContextRequest {
        scope_universe: None,
        neutralize: super::NeutralizeMode::Market,
        exec_price: super::ExecPriceMode::Open,
        decay: 0,
        history_days: Some(0),
    });
    let cold = engine.prepare(&req).unwrap().last_prepare_stats();
    assert!(cold.grid_rebuilt && cold.sim_rebuilt);
    assert_eq!(cold.fields_loaded, ["close", "high"]);
    assert_eq!((cold.fields_reused, cold.fields_dropped), (0, 0));
    req.fields = [AdjClose, AdjOpen].into_iter().collect();
    let diff = engine.prepare(&req).unwrap().last_prepare_stats();
    assert!(!diff.grid_rebuilt && !diff.sim_rebuilt);
    assert_eq!(diff.fields_loaded, ["open"]);
    assert_eq!((diff.fields_reused, diff.fields_dropped), (1, 1));
}

use super::{FieldBlock, SharedDataEngine, TimePartition, UniverseSpec};
use std::sync::{Arc, Barrier};

fn shared_fixture() -> MarketFixture {
    let f = market_fixture();
    f.store
        .publish_daily_basic(
            &[(
                1990,
                vec![DailyBasic {
                    security_id: f.ids[0],
                    trade_date: f.dates[2],
                    turnover_rate: Some(Decimal::new(5807, 6)),
                    pe_ttm: Some(15.into()),
                    free_share: Some(1000),
                    turnover_rate_f: None,
                    pe: None,
                    pb: None,
                    ps: None,
                    ps_ttm: None,
                    dv_ratio: None,
                    dv_ttm: None,
                }],
            )]
            .into(),
        )
        .unwrap();
    f
}

fn blocks<T>(column: &ColumnBuffer<T>) -> &[Arc<[T]>] {
    let ColumnBuffer::Partitioned { blocks, .. } = column else {
        panic!("expected partitioned column")
    };
    blocks
}

#[test]
fn field_cache_survives_column_and_session_release() {
    use BuiltinField::{PeTtm, TurnoverRate};
    let f = shared_fixture();
    let engine = Arc::new(SharedDataEngine::with_field_cache_bytes(
        f.store.clone(),
        1024 * 1024,
    ));
    let mut first = engine.new_session();
    first.prepare(&request(&f, [TurnoverRate, PeTtm])).unwrap();
    first.prepare(&request(&f, [TurnoverRate])).unwrap();
    let daily = f.store.read_manifest().unwrap().tables.daily_basic.unwrap();
    for part in daily.partitions {
        std::fs::remove_file(f.store.root().join(part.path)).unwrap();
    }
    drop(first);
    let mut next = engine.new_session();
    let view = next.prepare(&request(&f, [PeTtm])).unwrap();
    assert!(view.prepare_stats.fields_loaded.is_empty());
    assert_eq!(view.prepare_stats.fields_reused, 1);
    assert_eq!(*view.panel.loaded.numeric[&PeTtm].get(2, 0), 15.0);
}

#[test]
fn field_cache_evicts_least_recently_used_block() {
    use BuiltinField::{AdjHigh, AdjLow, AdjOpen};
    let f = market_fixture();
    let req = request(&f, [AdjOpen, AdjHigh]);
    let mut sizing = Arc::new(SharedDataEngine::new(f.store.clone())).new_session();
    sizing.prepare(&req).unwrap();
    let max_bytes = 2 * sizing.active_blocks.values().next().unwrap().heap_bytes();
    drop(sizing);
    let engine = Arc::new(SharedDataEngine::with_field_cache_bytes(
        f.store.clone(),
        max_bytes,
    ));
    let mut session = engine.new_session();
    session.prepare(&req).unwrap();
    session.prepare(&request(&f, [AdjOpen])).unwrap();
    session.prepare(&request(&f, [AdjLow])).unwrap();
    drop(session);
    assert_eq!(engine.field_cache_len(), 2);
    assert_eq!(engine.field_cache_used_bytes(), max_bytes);
    let mut next = engine.new_session();
    let view = next.prepare(&request(&f, [AdjOpen, AdjLow])).unwrap();
    assert_eq!(view.prepare_stats.fields_reused, 2);
    let view = next.prepare(&request(&f, [AdjHigh])).unwrap();
    assert_eq!(view.prepare_stats.fields_loaded, ["high"]);
}

#[test]
fn field_cache_clears_on_manifest_publish_even_without_requested_fields() {
    use BuiltinField::AdjOpen;
    let f = shared_fixture();
    let engine = Arc::new(SharedDataEngine::with_field_cache_bytes(
        f.store.clone(),
        1024 * 1024,
    ));
    let mut session = engine.new_session();
    session.prepare(&request(&f, [AdjOpen])).unwrap();
    assert_eq!(engine.field_cache_len(), 1);
    let mut bars = f.store.read_daily_bar_year(1990).unwrap();
    bars[0].volume += 1;
    f.store
        .publish_market_tables(
            &f.store.read_corporate_action().unwrap(),
            &[(1990, bars.clone())].into(),
            true,
        )
        .unwrap();
    session.prepare(&request(&f, [])).unwrap();
    assert_eq!(engine.field_cache_len(), 1);
    bars[0].volume += 1;
    f.store
        .publish_market_tables(
            &f.store.read_corporate_action().unwrap(),
            &[(1990, bars.clone())].into(),
            true,
        )
        .unwrap();
    session.prepare(&request(&f, [])).unwrap();
    assert_eq!(engine.field_cache_len(), 0);
    assert_eq!(engine.field_cache_used_bytes(), 0);
}

#[test]
fn concurrent_sessions_share_one_load_and_the_same_slices() {
    use BuiltinField::{AdjClose, TurnoverRate};
    let f = shared_fixture();
    let engine = Arc::new(SharedDataEngine::new(f.store.clone()));
    let req = request(&f, [AdjClose, TurnoverRate]);
    let barrier = Barrier::new(8);
    let sessions = std::thread::scope(|scope| {
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    let mut session = engine.new_session();
                    barrier.wait();
                    session.prepare(&req).unwrap();
                    session
                })
            })
            .collect();
        tasks
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut loads = Vec::new();
    for session in &sessions {
        let v = &session.resident.as_ref().unwrap().view;
        loads.extend(v.prepare_stats.fields_loaded.clone());
        assert_eq!(
            v.prepare_stats.fields_loaded.len() + v.prepare_stats.fields_reused,
            2
        );
        for (key, block) in &session.active_blocks {
            assert!(Arc::ptr_eq(block, &sessions[0].active_blocks[key]));
            let FieldBlock::Numeric(data) = block.as_ref() else {
                panic!()
            };
            assert!(Arc::ptr_eq(
                data,
                &blocks(&v.panel.loaded.numeric[&key.field])[0]
            ));
        }
        for (key, base) in &session.active_bases {
            assert!(Arc::ptr_eq(base, &sessions[0].active_bases[key]));
            assert!(Arc::ptr_eq(
                &base.adj_factor,
                &blocks(&v.panel.adj_factor)[0]
            ));
        }
    }
    loads.sort();
    assert_eq!(loads, ["close", "turnover_rate"]);
    let mut last = engine.new_session();
    let stats = last.prepare(&req).unwrap().last_prepare_stats();
    assert!(stats.fields_loaded.is_empty());
    assert_eq!(stats.fields_reused, 2);
}

#[test]
fn index_shares_canonical_blocks_and_drops_exclusive_fields() {
    use BuiltinField::{PeTtm, TurnoverRate};
    let f = shared_fixture();
    let engine = Arc::new(SharedDataEngine::new(f.store.clone()));
    let mut index = engine.new_session();
    let mut all = engine.new_session();
    let mut req = request(&f, [TurnoverRate, PeTtm]);
    req.universe = UniverseSpec::Index(f.ids[3]);
    let narrow = index.prepare(&req).unwrap();
    assert_eq!(narrow.securities().len(), 1);
    let value = narrow.panel.loaded.numeric[&TurnoverRate]
        .get(2, 0)
        .to_bits();
    let manifest = f.store.read_manifest().unwrap();
    for path in [
        &manifest.tables.daily_basic.unwrap().partitions[0].path,
        &manifest.tables.daily_bar.unwrap().partitions[0].path,
    ] {
        std::fs::remove_file(f.store.root().join(path)).unwrap();
    }
    let v = all.prepare(&request(&f, [TurnoverRate])).unwrap();
    assert_eq!(v.securities().len(), 2);
    assert_eq!(
        v.panel.loaded.numeric[&TurnoverRate].get(2, 0).to_bits(),
        value
    );
    assert!(v.prepare_stats.fields_loaded.is_empty());
    let (k, b) = all.active_blocks.iter().next().unwrap();
    assert!(Arc::ptr_eq(b, &index.active_blocks[k]));
    let weak = engine
        .blocks
        .read()
        .unwrap()
        .iter()
        .find(|(k, _)| k.field == PeTtm)
        .unwrap()
        .1
        .clone();
    assert_eq!(weak.strong_count(), 1);
    req.fields = [TurnoverRate].into_iter().collect();
    assert_eq!(index.prepare(&req).unwrap().prepare_stats.fields_dropped, 1);
    assert!(weak.upgrade().is_none());
    let weak = Arc::downgrade(b);
    drop(index);
    assert_eq!(weak.strong_count(), 1);
    drop(all);
    assert!(weak.upgrade().is_none());
}

#[test]
fn expanding_window_reads_only_missing_year() {
    use BuiltinField::{AdjClose, BenchClose, IsSt};
    let f = market_fixture_for_year(2024, [18, 20, 12, 10, 9, 10]);
    let mut calendar = f.store.read_trading_calendar().unwrap().dates().to_vec();
    let mut bars = std::collections::BTreeMap::new();
    let template = f
        .store
        .read_daily_bar_year(2024)
        .unwrap()
        .into_iter()
        .find(|bar| bar.security_id == f.ids[0])
        .unwrap();
    for year in [2022, 2023] {
        let mut rows = vec![];
        for day in [19, 20] {
            let date = TradeDate::from_ymd(year, 12, day).unwrap();
            calendar.push(date);
            rows.push(DailyBar {
                security_id: f.ids[0],
                trade_date: date,
                ..template.clone()
            });
        }
        bars.insert(year, rows);
    }
    calendar.sort();
    f.store
        .publish_trading_calendar(&TradingCalendar::new(calendar.clone()).unwrap())
        .unwrap();
    let mut securities = f.store.read_security_info().unwrap();
    securities
        .iter_mut()
        .find(|s| s.security_id == f.ids[0])
        .unwrap()
        .list_date = calendar[1];
    f.store.publish_security_info(&securities).unwrap();
    let manifest = f
        .store
        .publish_market_tables(&f.store.read_corporate_action().unwrap(), &bars, false)
        .unwrap();
    f.store
        .publish_forecast(&[Forecast {
            security_id: f.ids[0],
            end_date: "2023-12-31".parse().unwrap(),
            ann_date: calendar[3],
            first_ann_date: None,
            forecast_type: "预增".into(),
            p_change_min: Some(Decimal::new(1, 1)),
            p_change_max: Some(Decimal::new(3, 1)),
            net_profit_min: Some(1000.into()),
            net_profit_max: None,
            last_parent_net: None,
            update_flag: 0,
        }])
        .unwrap();
    let engine = Arc::new(SharedDataEngine::new(f.store.clone()));
    let mut a = engine.new_session();
    let mut b = engine.new_session();
    let mut req = request(&f, [AdjClose, BenchClose, IsSt]);
    req.eval_start = calendar[4];
    a.prepare(&req).unwrap();
    for part in manifest
        .tables
        .daily_bar
        .unwrap()
        .partitions
        .iter()
        .filter(|p| p.year >= 2023)
    {
        std::fs::remove_file(f.store.root().join(&part.path)).unwrap();
    }
    req.eval_start = calendar[2];
    let view = b.prepare(&req).unwrap();
    assert_eq!(view.load_timing.panel_load.daily_bar_rows, 2);
    assert_eq!(view.dates(), &calendar[1..]);
    assert_eq!(view.panel.loaded.numeric[&BenchClose].cols(), 1);
    assert_eq!(
        view.panel.loaded.numeric[&BenchClose].get(4, 0).to_bits(),
        10f64.to_bits()
    );
    for (key, block) in &a.active_blocks {
        assert!(matches!(key.partition, TimePartition::Year(2023 | 2024)));
        assert!(Arc::ptr_eq(block, &b.active_blocks[key]));
    }
    assert_eq!(a.active_blocks.len(), 6);
    assert_eq!(b.active_blocks.len(), 9);
    req.fields.insert(BuiltinField::EvtForecastPchg);
    req.fields.insert(BuiltinField::EvtForecastIsLoss);
    let view = b.prepare(&req).unwrap();
    let pct = &view.panel.loaded.numeric[&BuiltinField::EvtForecastPchg];
    assert!(pct.get(0, 0).is_nan());
    assert_eq!(pct.get(2, 0).to_bits(), 0.2f64.to_bits());
    assert!(pct.get(4, 0).is_nan());
    assert_eq!(
        *view.panel.loaded.boolean[&BuiltinField::EvtForecastIsLoss].get(2, 0),
        BoolVal::False
    );
    let checked = check_factor(&formula("cs_rank(ts_sma(close,2,1))")).unwrap();
    let output = evaluate_on_panel_from(&checked, view.panel_view(), view.mask(), 1).unwrap();
    assert_eq!(output.cn_a_dates(), &calendar[2..]);
}

#[test]
fn publish_rebinds_explicit_end_and_preserves_previous_view() {
    use BuiltinField::AdjClose;
    let f = market_fixture();
    let engine = Arc::new(SharedDataEngine::new(f.store.clone()));
    let mut a = engine.new_session();
    let mut b = engine.new_session();
    let req = request(&f, [AdjClose]);
    let old = a.prepare(&req).unwrap();
    let before = old.panel.loaded.numeric[&AdjClose][0].to_bits();
    b.prepare(&req).unwrap();
    let id = b.manifest_id().unwrap().clone();
    let mut bars = f.store.read_daily_bar_year(1990).unwrap();
    let first = bars
        .iter_mut()
        .find(|r| r.security_id == f.ids[0] && r.trade_date == f.dates[0])
        .unwrap();
    first.close = 19.into();
    f.store
        .publish_market_tables(
            &f.store.read_corporate_action().unwrap(),
            &[(1990, bars.clone())].into(),
            true,
        )
        .unwrap();
    let new = b.prepare(&req).unwrap();
    assert_eq!(
        new.panel.loaded.numeric[&AdjClose][0].to_bits(),
        19f64.to_bits()
    );
    assert_eq!(old.panel.loaded.numeric[&AdjClose][0].to_bits(), before);
    assert_ne!(id, b.manifest_id().unwrap().clone());
    assert_eq!(a.manifest_id(), Some(&id));
}

#[test]
fn implicit_raw_close_is_shared_but_not_declared() {
    use BuiltinField::{Cap, CircCap, FreeCap, RawClose};
    let f = shared_fixture();
    let engine = Arc::new(SharedDataEngine::new(f.store.clone()));
    let mut session = engine.new_session();
    let view = session
        .prepare(&request(&f, [Cap, CircCap, FreeCap]))
        .unwrap();
    assert_eq!(view.panel.loaded.numeric.len(), 3);
    for expr in ["raw_close", "turnover_rate", "high", "where(is_st,1.0,0.0)"] {
        let checked = check_factor(&formula(expr)).unwrap();
        assert!(matches!(
            evaluate_on_panel(&checked, view.panel_view(), view.mask()),
            Err(FactorError::DataError(_))
        ));
    }
    let mut other = engine.new_session();
    let raw = other.prepare(&request(&f, [RawClose])).unwrap();
    assert!(raw.prepare_stats.fields_loaded.is_empty());
    assert_eq!(
        raw.panel.loaded.numeric[&RawClose][4].to_bits(),
        12f64.to_bits()
    );
}

#[test]
fn benchmark_changes_only_replace_series_blocks() {
    use BuiltinField::{AdjClose, BenchClose};
    let f = market_fixture();
    let other = "000905.SH".parse().unwrap();
    let mut securities = f.store.read_security_info().unwrap();
    securities.push(SecurityInfo::index(other, "other", f.dates[0], None).unwrap());
    securities.sort_by_key(|s| s.security_id);
    f.store.publish_security_info(&securities).unwrap();
    let mut bars = f.store.read_index_daily_bar().unwrap();
    bars.push(
        IndexDailyBar::new(
            other,
            f.dates[0],
            20.into(),
            20.into(),
            20.into(),
            20.into(),
            20.into(),
            100,
            2000.into(),
        )
        .unwrap(),
    );
    bars.sort_by_key(|b| (b.index_id, b.trade_date));
    f.store
        .publish_index_tables(&bars, &f.store.read_index_constituent().unwrap())
        .unwrap();
    let engine = Arc::new(SharedDataEngine::new(f.store.clone()));
    let mut a = engine.new_session();
    let mut b = engine.new_session();
    let mut req = request(&f, [BenchClose, AdjClose]);
    let old = a.prepare(&req).unwrap();
    req.benchmark = Some(other);
    let new = b.prepare(&req).unwrap();
    assert_eq!(new.prepare_stats.fields_loaded, ["bench_close"]);
    assert_eq!(new.prepare_stats.fields_reused, 1);
    assert_eq!(
        old.panel.loaded.numeric[&BenchClose][0].to_bits(),
        10f64.to_bits()
    );
    assert_eq!(
        new.panel.loaded.numeric[&BenchClose][0].to_bits(),
        20f64.to_bits()
    );
    for key in b.active_blocks.keys() {
        assert_eq!(key.benchmark, (key.field == BenchClose).then_some(other));
    }
}

#[test]
fn queued_daily_fields_merge_without_leaking_into_other_sessions() {
    use BuiltinField::{PeTtm, TurnoverRate};
    let f = shared_fixture();
    let engine = Arc::new(SharedDataEngine::new(f.store.clone()));
    let mut a = engine.new_session();
    let mut b = engine.new_session();
    let req = request(&f, []);
    a.prepare(&req).unwrap();
    b.prepare(&req).unwrap();
    let snap = engine.snapshot_for(None).unwrap();
    let key = a.active_bases.keys().next().unwrap();
    let schedule = |f| [super::BlockKey::new(key, f, req.resolved_benchmark())].into();
    let first = schedule(TurnoverRate);
    let second = schedule(PeTtm);
    let jobs_a = a.schedule(first);
    let jobs_b = b.schedule(second);
    let benchmark = req.resolved_benchmark();
    a.load_fields(&snap, jobs_a, benchmark, &mut Default::default())
        .unwrap();
    let path = snap
        .manifest
        .tables
        .daily_basic
        .as_ref()
        .unwrap()
        .partitions[0]
        .path
        .clone();
    std::fs::remove_file(f.store.root().join(path)).unwrap();
    assert!(
        b.load_fields(&snap, jobs_b, benchmark, &mut Default::default())
            .unwrap()
            .is_empty()
    );
    assert_eq!(a.active_blocks.len(), 1);
    assert_eq!(b.active_blocks.len(), 1);
    assert_eq!(a.active_blocks.keys().next().unwrap().field, TurnoverRate);
    assert_eq!(b.active_blocks.keys().next().unwrap().field, PeTtm);
}

#[test]
fn retained_view_remains_immutable_when_session_changes_fields() {
    use BuiltinField::{Cap, RawClose};
    let f = shared_fixture();
    let mut engine = super::DataEngine::new(f.store.clone());
    let old = engine.prepare_shared(&request(&f, [RawClose])).unwrap();
    let bits = old.panel.loaded.numeric[&RawClose]
        .iter()
        .map(|v| v.to_bits())
        .collect::<Vec<_>>();
    let next = engine.prepare_shared(&request(&f, [Cap])).unwrap();
    assert!(!next.panel.loaded.numeric.contains_key(&RawClose));
    assert!(!old.panel.loaded.numeric.contains_key(&Cap));
    assert!(
        bits.into_iter().eq(old.panel.loaded.numeric[&RawClose]
            .iter()
            .map(|v| v.to_bits()))
    );
    let weak = Arc::downgrade(&next);
    drop(next);
    engine.prepare(&request(&f, [RawClose])).unwrap();
    assert!(weak.upgrade().is_none());
}

#[test]
#[allow(clippy::float_cmp)]
fn partial_restatement_preserves_disclosed_assets() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let id = fixture.ids[0];
    let original = FinancialReport {
        total_assets: Some(1000.into()),
        ..financial_report(id, "1990-03-31", dates[1], 10, 0)
    };
    let revised = FinancialReport {
        ann_date: dates[2],
        update_flag: 1,
        revenue: Some(15.into()),
        total_assets: None,
        ..original.clone()
    };
    fixture
        .store
        .publish_financial_report(&[original, revised])
        .unwrap();
    let panel = load(&fixture.store, dates[0], dates[2], 0, None).unwrap();
    let assets = tushare_values(&fixture.store, &panel, "fin_total_assets", id);
    assert!(assets[0].is_nan());
    assert_eq!(assets[1..], [1000.0, 1000.0]);
    assert_eq!(
        tushare_values(&fixture.store, &panel, "fin_revenue_sq", id)[1..],
        [10.0, 15.0]
    );
}

#[test]
fn idle_release_and_budget_changes_rebuild_identical_columns() {
    use BuiltinField::{AdjLow, AdjOpen};
    let f = market_fixture();
    let shared = Arc::new(SharedDataEngine::with_field_cache_bytes(
        f.store.clone(),
        1024 * 1024,
    ));
    let mut engine = super::DataEngine::from(shared.new_session());
    let req = request(&f, [AdjOpen, AdjLow]);
    let bits = |view: &super::DataView| {
        [AdjOpen, AdjLow].map(|field| {
            let col = &view.panel.loaded.numeric[&field];
            (0..col.len() / col.cols())
                .flat_map(|i| col.row(i))
                .map(|v| v.to_bits())
                .collect::<Vec<_>>()
        })
    };
    let expected = bits(engine.prepare(&req).unwrap());
    assert!(shared.field_cache_used_bytes() > 0);
    engine.release_idle_data(false);
    assert!(engine.session.active_blocks.is_empty());
    let next = engine.prepare(&req).unwrap();
    assert!(!next.prepare_stats.grid_rebuilt);
    assert_eq!(bits(next), expected);
    let external = engine.prepare_shared(&req).unwrap();
    engine.release_idle_data(false);
    assert!(engine.session.resident.is_none());
    assert_eq!(bits(&external), expected);
    drop(external);
    assert_eq!(bits(engine.prepare(&req).unwrap()), expected);
    shared.set_field_cache_target(0);
    assert_eq!(shared.field_cache_used_bytes(), 0);
    assert_eq!(bits(engine.prepare(&req).unwrap()), expected);
    engine.release_idle_data(true);
    assert!(engine.session.resident.is_none());
    assert!(engine.session.active_bases.is_empty());
    assert_eq!(bits(engine.prepare(&req).unwrap()), expected);
    assert_eq!(shared.field_cache_used_bytes(), 0);
    shared.set_field_cache_target(usize::MAX);
    assert_eq!(bits(engine.prepare(&req).unwrap()), expected);
    assert!(shared.field_cache_used_bytes() > 0);
}

#[test]
fn calendar_lookup_matches_available_dates_without_loading_a_panel() {
    let fixture = market_fixture();
    let mut engine = super::DataEngine::new(fixture.store.clone());
    let dates = engine.trading_dates_from(fixture.dates[1]).unwrap();
    assert!(engine.resident_view().is_none());
    let mut req = request(&fixture, []);
    req.eval_end = None;
    assert_eq!(dates, engine.prepare(&req).unwrap().eval_dates);
    assert_eq!(dates.first(), Some(&fixture.dates[1]));
    assert!(
        engine
            .trading_dates_from("2100-01-01".parse().unwrap())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn concurrent_dual_snapshot_barrier_and_tampered_pin_failure() {
    use crate::{DataEngineError, LoadAdmission, LoadPlan, ManifestId};
    use BuiltinField::AdjClose;
    struct PinAdmission(String);
    impl LoadAdmission for PinAdmission {
        fn reserve(
            &self,
            _plan: &mut dyn FnMut() -> LoadPlan,
        ) -> Result<Box<dyn Send>, DataEngineError> {
            Ok(Box::new(()))
        }
        fn prepared(&self, _elapsed: std::time::Duration) {}
        fn check_manifest(&self, id: &ManifestId) -> Result<(), DataEngineError> {
            if id.as_str() != self.0 {
                return Err(DataEngineError::DataError("manifest changed".into()));
            }
            Ok(())
        }
        fn expected_manifest_id(&self) -> Option<&str> {
            Some(&self.0)
        }
    }

    let f = shared_fixture();
    let v1_id = f.store.current_manifest_id().unwrap().unwrap();
    let shared = Arc::new(SharedDataEngine::with_field_cache_bytes(
        f.store.clone(),
        1024 * 1024,
    ));
    let req = request(&f, [AdjClose]);
    let gate = Arc::new(Barrier::new(2));

    let v1_shared = Arc::clone(&shared);
    let v1_req = req.clone();
    let v1_gate = Arc::clone(&gate);
    let v1_pin = v1_id.clone();
    let v1_thread = std::thread::spawn(move || {
        let mut s = v1_shared
            .new_session()
            .with_admission(Arc::new(PinAdmission(v1_pin)));
        // Hold before preparing v1 until v2 is published and read on the same SharedDataEngine.
        v1_gate.wait();
        let view = s.prepare(&v1_req).unwrap();
        let col = &view.panel.loaded.numeric[&AdjClose];
        (
            view.manifest_id.as_str().to_owned(),
            col.row(0)[0].to_bits(),
        )
    });

    // Publish same-day revised v2 while v1 waits at the barrier.
    let mut bars = f.store.read_daily_bar_year(1990).unwrap();
    let orig_close = bars[0].close;
    for b in &mut bars {
        if b.trade_status == qsuite_core::TradeStatus::Trading {
            let one = qsuite_core::Decimal::from(1);
            b.open += one;
            b.high += one;
            b.low += one;
            b.close += one;
        }
    }
    assert_ne!(bars[0].close, orig_close);
    f.store
        .publish_market_tables(
            &f.store.read_corporate_action().unwrap(),
            &[(1990, bars.clone())].into(),
            true,
        )
        .unwrap();
    let v2_id = f.store.current_manifest_id().unwrap().unwrap();
    assert_ne!(v1_id, v2_id);

    let mut s_v2 = shared
        .new_session()
        .with_admission(Arc::new(PinAdmission(v2_id.clone())));
    let view_v2 = s_v2.prepare(&req).unwrap();
    let v2_val = view_v2.panel.loaded.numeric[&AdjClose].row(0)[0].to_bits();

    // Release v1 after v2 completed; both generations coexist and see distinct values.
    gate.wait();
    let (seen_v1_id, v1_val) = v1_thread.join().unwrap();
    assert_eq!(seen_v1_id, v1_id);
    assert_ne!(v1_val, v2_val);
    assert_eq!(shared.field_cache_len(), 2);

    // Tampering with archived v1 fails closed on a fresh v1-pinned session (never falls back to v2).
    let fresh_shared = Arc::new(SharedDataEngine::new(f.store.clone()));
    let hist_v1 = f
        .store
        .root()
        .join(format!("manifest.history/{v1_id}.json"));
    std::fs::write(&hist_v1, b"tampered").unwrap();
    let mut s_tampered = fresh_shared
        .new_session()
        .with_admission(Arc::new(PinAdmission(v1_id)));
    assert!(s_tampered.prepare(&req).is_err());
    let engine: super::DataEngine = s_tampered.into();
    assert!(engine.trading_dates_from(req.eval_start).is_err());
}

#[test]
fn build_sim_uses_shared_cache_accounts_raw_sim_admission_and_hides_sim_fields() {
    use super::{
        ExecPriceMode, LoadAdmission, LoadKey, LoadPlan, ManifestId, NeutralizeMode,
        SimContextRequest,
    };
    use BuiltinField::{AdjClose, AdjOpen, AdjVwap};
    use std::sync::Mutex;

    struct RecordingAdmission(Arc<Mutex<Vec<LoadPlan>>>);
    impl LoadAdmission for RecordingAdmission {
        fn reserve(
            &self,
            plan: &mut dyn FnMut() -> LoadPlan,
        ) -> Result<Box<dyn Send>, super::DataEngineError> {
            let p = plan();
            self.0.lock().unwrap().push(p);
            Ok(Box::new(()))
        }
        fn prepared(&self, _elapsed: std::time::Duration) {}
        fn check_manifest(&self, _id: &ManifestId) -> Result<(), super::DataEngineError> {
            Ok(())
        }
    }

    for exec_price in [ExecPriceMode::Open, ExecPriceMode::Vwap] {
        let f = market_fixture();
        let plans = Arc::new(Mutex::new(Vec::new()));
        let shared = Arc::new(SharedDataEngine::with_field_cache_bytes(
            f.store.clone(),
            16 * 1024 * 1024,
        ));
        let mut req = request(&f, [AdjClose]);
        req.sim_context = Some(SimContextRequest {
            scope_universe: None,
            neutralize: NeutralizeMode::Market,
            exec_price,
            decay: 0,
            history_days: Some(0),
        });

        let mut cold = shared
            .new_session()
            .with_admission(Arc::new(RecordingAdmission(Arc::clone(&plans))));
        let view1 = cold.prepare(&req).unwrap();
        let prices1: Vec<Vec<u64>> = view1
            .prices
            .iter()
            .map(|r| r.iter().map(|v| v.to_bits()).collect())
            .collect();
        let limits1 = view1.limits.clone();
        let hist1: Vec<u64> = view1.price_history.iter().map(|v| v.to_bits()).collect();
        assert_eq!(view1.prepare_stats.fields_loaded, ["close"]);
        assert!(view1.panel.loaded.numeric.contains_key(&AdjClose));
        assert!(!view1.panel.loaded.numeric.contains_key(&AdjOpen));
        assert!(!view1.panel.loaded.numeric.contains_key(&AdjVwap));
        assert_eq!(plans.lock().unwrap().len(), 1);
        assert!(
            plans.lock().unwrap()[0]
                .missing
                .iter()
                .any(|k| matches!(k, LoadKey::RawSim(_))),
            "cold sim build must reserve RawSimKey in LoadAdmission"
        );
        assert!(plans.lock().unwrap()[0].peak_bytes > 0);
        // Keep `cold` alive so the shared PartitionBase remains resident while verifying
        // FieldBlock + RawSimBlock are served purely from FieldCacheState after Parquet removal.
        let manifest = f.store.read_manifest().unwrap();
        for part in manifest.tables.daily_bar.unwrap().partitions {
            std::fs::remove_file(f.store.root().join(part.path)).unwrap();
        }
        let mut warm = shared
            .new_session()
            .with_admission(Arc::new(RecordingAdmission(Arc::clone(&plans))));
        let view2 = warm.prepare(&req).unwrap();
        drop(cold);
        let prices2: Vec<Vec<u64>> = view2
            .prices
            .iter()
            .map(|r| r.iter().map(|v| v.to_bits()).collect())
            .collect();
        let hist2: Vec<u64> = view2.price_history.iter().map(|v| v.to_bits()).collect();
        assert_eq!(prices1, prices2);
        assert_eq!(limits1, view2.limits);
        assert_eq!(hist1, hist2);
        assert!(view2.prepare_stats.fields_loaded.is_empty());
        assert_eq!(view2.prepare_stats.fields_reused, 1);
        let warm_plan = &plans.lock().unwrap()[1];
        assert!(
            warm_plan.missing.is_empty(),
            "warm sim build should have zero missing keys, got {:?}",
            warm_plan.missing
        );
    }
}

#[test]
fn security_ownership_pit_transitions_rename_and_absent_table() {
    use qsuite_core::{OwnershipType, SecurityOwnership};
    let fixture = market_fixture();
    let id = fixture.ids[0];
    let other = fixture.ids[1];
    let dates = &fixture.dates;
    let panel = load(&fixture.store, dates[0], dates[3], 0, None).unwrap();

    // Absent security_ownership table evaluates to Missing / NaN cleanly.
    let missing_loaded = load_test_columns(
        &fixture.store,
        &panel,
        [BuiltinField::IsSoe, BuiltinField::OwnChangeDays],
    )
    .unwrap();
    assert_eq!(
        *missing_loaded.boolean[&BuiltinField::IsSoe].get(0, 0),
        BoolVal::Missing
    );
    assert!(
        missing_loaded.numeric[&BuiltinField::OwnChangeDays]
            .get(0, 0)
            .is_nan()
    );

    // Publish 4 intervals on `id`:
    //   d0 LocalSoe "A" -> d1 LocalSoe "B" (rename only, must NOT reset own_change_days)
    //   -> d2 NoController -> d3 Private
    // And 1 interval on `other`: d0 CentralSoe -> open.
    fixture
        .store
        .publish_security_ownership(&[
            SecurityOwnership {
                security_id: id,
                in_date: dates[0],
                out_date: Some(dates[1]),
                ownership_type: OwnershipType::LocalSoe,
                controller_name: "市国资委".into(),
            },
            SecurityOwnership {
                security_id: id,
                in_date: dates[1],
                out_date: Some(dates[2]),
                ownership_type: OwnershipType::LocalSoe,
                controller_name: "省国资委".into(),
            },
            SecurityOwnership {
                security_id: id,
                in_date: dates[2],
                out_date: Some(dates[3]),
                ownership_type: OwnershipType::NoController,
                controller_name: String::new(),
            },
            SecurityOwnership {
                security_id: id,
                in_date: dates[3],
                out_date: None,
                ownership_type: OwnershipType::Private,
                controller_name: "张三".into(),
            },
            SecurityOwnership {
                security_id: other,
                in_date: dates[0],
                out_date: None,
                ownership_type: OwnershipType::CentralSoe,
                controller_name: "国务院国资委".into(),
            },
        ])
        .unwrap();

    let col = panel
        .securities
        .iter()
        .position(|s| s.security_id == id)
        .unwrap();
    let other_col = panel
        .securities
        .iter()
        .position(|s| s.security_id == other)
        .unwrap();
    let loaded = load_test_columns(
        &fixture.store,
        &panel,
        [
            BuiltinField::IsSoe,
            BuiltinField::IsCentralSoe,
            BuiltinField::IsLocalSoe,
            BuiltinField::IsPrivate,
            BuiltinField::OwnChangeDays,
        ],
    )
    .unwrap();
    assert_eq!(
        *loaded.boolean[&BuiltinField::IsSoe].get(0, col),
        BoolVal::True
    );
    assert_eq!(
        *loaded.boolean[&BuiltinField::IsLocalSoe].get(1, col),
        BoolVal::True
    );
    assert_eq!(
        *loaded.boolean[&BuiltinField::IsCentralSoe].get(0, other_col),
        BoolVal::True
    );
    assert_eq!(
        *loaded.boolean[&BuiltinField::IsSoe].get(2, col),
        BoolVal::False
    );
    assert_eq!(
        *loaded.boolean[&BuiltinField::IsPrivate].get(3, col),
        BoolVal::True
    );
    // Same-type rename on d1 must NOT reset own_change_days.
    assert!(
        loaded.numeric[&BuiltinField::OwnChangeDays]
            .get(0, col)
            .is_nan()
    );
    assert!(
        loaded.numeric[&BuiltinField::OwnChangeDays]
            .get(1, col)
            .is_nan()
    );
    // Type changes on d2 and d3 reset own_change_days to 0.0.
    assert_eq!(
        *loaded.numeric[&BuiltinField::OwnChangeDays].get(2, col),
        0.0
    );
    assert_eq!(
        *loaded.numeric[&BuiltinField::OwnChangeDays].get(3, col),
        0.0
    );

    // Verify factor evaluation over the ownership fields.
    assert_eq!(
        tushare_values(&fixture.store, &panel, "where(is_soe, 1.0, 0.0)", id),
        vec![1.0, 1.0, 0.0, 0.0]
    );
    let chg = tushare_values(
        &fixture.store,
        &panel,
        "where(lt(own_change_days, 10), 1.0, 0.0)",
        id,
    );
    assert!(chg[0].is_nan());
    assert!(chg[1].is_nan());
    assert_eq!(chg[2], 1.0);
    assert_eq!(chg[3], 1.0);
}

#[test]
fn sample_pool_ownership_types_pit_missing_and_absent_table() {
    use qsuite_core::{OwnershipType, SecurityOwnership, ShareCapital};
    use qsuite_factor_types::combine::{PredictScope, SampleFilter, Sampling, Threshold};

    let fixture = market_fixture();
    let id_a = fixture.ids[0];
    let id_b = fixture.ids[1];
    let dates = &fixture.dates;

    let req = request(&fixture, [BuiltinField::AdjVolume]);
    let mk_sampling = |types: Option<Vec<OwnershipType>>, pct: Option<&str>| Sampling {
        scope_universe: None,
        filter: Box::new(SampleFilter {
            exclude_suspended: false,
            exclude_st: false,
            ownership_types: types,
            min_circ_cap_pct: pct.map(|s| Threshold(s.parse().unwrap())),
            ..Default::default()
        }),
        rank_within_filtered: true,
        predict_scope: PredictScope::Filtered,
    };

    // Absent security_ownership table succeeds when ownership_types is None,
    // and fails cleanly with DataError when ownership_types is Some(...).
    let mut engine_absent = super::DataEngine::new(fixture.store.clone());
    let view_absent = engine_absent.prepare(&req).unwrap();
    assert!(
        view_absent
            .sample_pool(Some(mk_sampling(None, None)), false)
            .unwrap()
            .is_some()
    );
    let err = view_absent
        .sample_pool(
            Some(mk_sampling(Some(vec![OwnershipType::CentralSoe]), None)),
            false,
        )
        .err()
        .expect("expected DataError when security_ownership table is absent");
    assert!(err.to_string().contains("security_ownership"));

    // Publish share capital (id_a has larger cap than id_b) and PIT ownership:
    //   id_a: [d0, d2) CentralSoe -> [d2, open) Private
    //   id_b: [d1, open) CentralSoe (missing on d0)
    fixture
        .store
        .publish_share_capital(&[
            ShareCapital {
                security_id: id_a,
                change_date: dates[0],
                total_shares: 1000,
                circulating_shares: 1000,
            },
            ShareCapital {
                security_id: id_b,
                change_date: dates[0],
                total_shares: 100,
                circulating_shares: 100,
            },
        ])
        .unwrap();
    fixture
        .store
        .publish_security_ownership(&[
            SecurityOwnership {
                security_id: id_a,
                in_date: dates[0],
                out_date: Some(dates[2]),
                ownership_type: OwnershipType::CentralSoe,
                controller_name: "国务院国资委".into(),
            },
            SecurityOwnership {
                security_id: id_a,
                in_date: dates[2],
                out_date: None,
                ownership_type: OwnershipType::Private,
                controller_name: "张三".into(),
            },
            SecurityOwnership {
                security_id: id_b,
                in_date: dates[1],
                out_date: None,
                ownership_type: OwnershipType::CentralSoe,
                controller_name: "国务院国资委".into(),
            },
        ])
        .unwrap();

    let mut engine = super::DataEngine::new(fixture.store.clone());
    let view = engine.prepare(&req).unwrap();
    let n = view.securities().len();
    let col_a = view
        .securities()
        .iter()
        .position(|s| s.security_id == id_a)
        .unwrap();
    let col_b = view
        .securities()
        .iter()
        .position(|s| s.security_id == id_b)
        .unwrap();
    let pool = view
        .sample_pool(
            Some(mk_sampling(Some(vec![OwnershipType::CentralSoe]), None)),
            false,
        )
        .unwrap()
        .unwrap();
    // d0: id_a=CentralSoe (in), id_b=missing (out).
    assert!(pool.members[col_a]);
    assert!(!pool.members[col_b]);
    // d1: both CentralSoe (in).
    assert!(pool.members[n + col_a]);
    assert!(pool.members[n + col_b]);
    // d2: id_a transitioned to Private (out), id_b=CentralSoe (in).
    assert!(!pool.members[2 * n + col_a]);
    assert!(pool.members[2 * n + col_b]);

    // Cross-sectional percentile (0.5) runs over ownership-filtered candidates:
    // On d2, only id_b is CentralSoe, so it survives 50th percentile despite smaller cap than id_a.
    let pct_pool = view
        .sample_pool(
            Some(mk_sampling(
                Some(vec![OwnershipType::CentralSoe]),
                Some("0.5"),
            )),
            false,
        )
        .unwrap()
        .unwrap();
    assert!(!pct_pool.members[2 * n + col_a]);
    assert!(pct_pool.members[2 * n + col_b]);
}
