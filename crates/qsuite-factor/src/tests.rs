use super::*;
use qsuite_core::*;
use qsuite_store::DataStore;
use std::sync::atomic::{AtomicUsize, Ordering};

fn formula(expr: &str) -> FactorSpec {
    FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap()
}

#[test]
fn builtin_typing_metadata_matches_the_typechecker() {
    for &field in BuiltinField::ALL {
        let spec = FactorSpec::parse_toml(&format!(
            "[steps]\nvalue = '{}'\noutput = 'close'",
            field.as_str()
        ))
        .unwrap();
        let checked = check_factor(&spec).unwrap();
        assert_eq!(field.expr_type(), checked.step_types[0].1, "{field:?}");
    }
    for &op in Op::ALL {
        assert!(!op.type_rule().trim().is_empty(), "{op:?}");
    }
}

#[test]
fn syntax_operator_metadata_matches_the_parser() {
    assert_eq!(SYNTAX_OPERATORS.len(), 13);
    for spec in SYNTAX_OPERATORS {
        let symbol = spec.symbol;
        let source = match (spec.kind, spec.op) {
            ("infix", Op::And | Op::Or) => format!("is_st {symbol} is_st"),
            ("infix", _) => format!("close {symbol} close"),
            ("prefix", Op::Not) => format!("{symbol}is_st"),
            ("prefix", _) => format!("{symbol}close"),
            _ => panic!("unknown syntax operator kind: {}", spec.kind),
        };
        let expr = parse_expr("output", &source).unwrap();
        assert!(
            matches!(expr.kind, ExprKind::Call { op, .. } if op == spec.op),
            "{source} parsed as {expr:?}, expected {:?}",
            spec.op
        );
    }
    assert_eq!(Shape::ALL, &[Shape::Scalar, Shape::Series, Shape::Panel]);
    assert_eq!(
        ValueType::ALL,
        &[
            ValueType::Bool,
            ValueType::AdjPrice,
            ValueType::RawPrice,
            ValueType::AdjVolume,
            ValueType::Amount,
            ValueType::Number,
        ]
    );
}

#[test]
fn reject_incompatible_units_shapes_and_windows() {
    // A valid, independent output prevents final-output validation from hiding
    // a missed error in the expression under test.
    for expr in [
        "close + volume",
        "(limit_up - close) / pre_close",
        "close + 1.0",
        "close+0",
        "log1p(amount)",
        "1 / close",
        "ts_mean(close,0)",
        "ts_mean(close,253)",
        "ts_mean(close,2.0)",
        "ts_mean(1,2)",
        "ts_wma(close,0)",
        "ts_sumac_max(close,253)",
        "ts_sumac_min(is_st,2)",
        "cs_ind_neutralize_subindustry(bench_open)",
        "cs_rank(bench_amount)",
        "cs_rank(is_st)",
        "where(is_st,is_st,is_st)",
        "ts_corr(close,1,3)",
        "clip(list_days,2,-1)",
    ] {
        let spec =
            FactorSpec::parse_toml(&format!("[steps]\nbad='{expr}'\noutput='list_days'")).unwrap();
        assert!(
            matches!(check_factor(&spec),Err(FactorError::TypeError{step,..}) if step=="bad"),
            "{expr}"
        );
    }
    for expr in ["1", "ts_ret(bench_close, 1)", "is_st"] {
        assert!(check_factor(&formula(expr)).is_err(), "{expr}");
    }
    for (expr, value_type) in [
        ("cs_rank(close)", ValueType::Number),
        ("cs_rank(volume)", ValueType::Number),
        ("cs_scale(vwap - close)", ValueType::Number),
        ("where(close > -0.0,close,0)/close", ValueType::Number),
        ("close", ValueType::AdjPrice),
    ] {
        assert_eq!(
            check_factor(&formula(expr)).unwrap().output_type.value_type,
            value_type
        );
    }
}

#[test]
fn market_cap_fields_typecheck_as_panel_amounts() {
    for (expr, value_type) in [
        ("cap", ValueType::Amount),
        ("circ_cap", ValueType::Amount),
        ("cs_rank(cap)", ValueType::Number),
        ("cs_rank(circ_cap)", ValueType::Number),
        ("ts_ret(close, 1) * cap", ValueType::Amount),
        ("cap / amount", ValueType::Number),
    ] {
        assert_eq!(
            check_factor(&formula(expr)).unwrap().output_type,
            ExprType {
                shape: Shape::Panel,
                value_type,
            },
            "{expr}"
        );
    }
    assert!(matches!(
        check_factor(&formula("cap + close")),
        Err(FactorError::TypeError { .. })
    ));
}

#[test]
fn to_raw_number_requires_a_numeric_series_or_panel() {
    for input in ["is_st", "1.0"] {
        let spec = FactorSpec::parse_toml(&format!(
            "[steps]\nbad = 'to_raw_number({input})'\noutput = 'list_days'"
        ))
        .unwrap();
        assert!(
            matches!(check_factor(&spec), Err(FactorError::TypeError { step, .. }) if step == "bad"),
            "{input}"
        );
    }
    for input in ["bench_close", "bench_open", "bench_amount"] {
        let spec = FactorSpec::parse_toml(&format!(
            "[steps]\ns = 'to_raw_number({input})'\noutput = 'list_days + s'"
        ))
        .unwrap();
        let checked = check_factor(&spec).unwrap();
        assert_eq!(
            checked.output_type,
            ExprType {
                shape: Shape::Panel,
                value_type: ValueType::Number,
            },
            "{input}"
        );
    }
    for input in ["close", "volume", "raw_close", "amount", "ts_ret(close, 1)"] {
        let checked = check_factor(&formula(&format!("to_raw_number({input})"))).unwrap();
        assert_eq!(
            checked.output_type,
            ExprType {
                shape: Shape::Panel,
                value_type: ValueType::Number,
            },
            "{input}"
        );
    }
}

#[test]
fn canonical_hash_and_parameter_warmup() {
    let spec=FactorSpec::parse_toml("[params]\nw=20\n[steps]\nunused='ts_mean(volume,252)'\na='ts_mean(volume,w)'\noutput='ts_decay_linear(volume/a,w) + -0.0'").unwrap();
    let renamed = FactorSpec::parse_toml(
        "[steps] # comment\nb='ts_mean(volume, 20)'\noutput='ts_decay_linear(volume / b,20)+0.0'",
    )
    .unwrap();
    let original = check_factor(&spec).unwrap();
    let with = |value: &str| {
        spec.with_param_overrides(&[("w".into(), value.into())])
            .unwrap()
    };
    let overridden = check_factor(&with("3")).unwrap();
    assert_eq!(original.warmup_days, 40);
    assert_eq!(overridden.warmup_days, 6);
    assert_eq!(original.expr_hash, overridden.expr_hash);
    assert_eq!(
        original.expr_hash,
        check_factor(&renamed).unwrap().expr_hash
    );
    assert!(check_factor(&with("253")).is_err());
    let mut invalid = with("3");
    invalid.default_params[0].1 = ParamValue::Int(0);
    assert!(check_factor(&invalid).is_err());
}

#[test]
fn ts_sma_preserves_input_type_and_calculates_warmup() {
    for (expr, value_type, warmup) in [
        ("ts_sma(close, 20, 1)", ValueType::AdjPrice, 100),
        ("ts_sma(close, 13, 2)", ValueType::AdjPrice, 33),
        ("ts_sma(close, 5, 5)", ValueType::AdjPrice, 0),
        ("ts_sma(raw_close, 252, 1)", ValueType::RawPrice, 252),
        ("ts_sma(volume, 5, 1)", ValueType::AdjVolume, 25),
        ("ts_sma(amount, 5, 1)", ValueType::Amount, 25),
        ("ts_sma(list_days, 5, 1)", ValueType::Number, 25),
    ] {
        let checked = check_factor(&formula(expr)).unwrap();
        assert_eq!(checked.output_type.shape, Shape::Panel, "{expr}");
        assert_eq!(checked.output_type.value_type, value_type, "{expr}");
        assert_eq!(checked.warmup_days, warmup, "{expr}");
    }

    let spec = FactorSpec::parse_toml(
        "[steps]\nsmooth = 'ts_sma(bench_close, 6, 1)'\noutput = 'close + smooth'",
    )
    .unwrap();
    let checked = check_factor(&spec).unwrap();
    assert_eq!(
        checked.step_types[0].1,
        ExprType {
            shape: Shape::Series,
            value_type: ValueType::AdjPrice,
        }
    );
    assert_eq!(checked.warmup_days, 30);

    let spec =
        FactorSpec::parse_toml("[params]\nn = 13\nm = 2\n[steps]\noutput = 'ts_sma(close, n, m)'")
            .unwrap();
    assert_eq!(check_factor(&spec).unwrap().warmup_days, 33);
}

#[test]
fn ts_sma_rejects_invalid_data_and_parameters() {
    let input = "ts_sma input requires a numeric series or panel";
    let window = "ts_sma window n requires an integer literal or parameter in 1..=252";
    let weight = "ts_sma weight m requires an integer literal or parameter in 1..=n";
    for (expr, expected) in [
        ("ts_sma(close, 5, 6)", weight),
        ("ts_sma(close, 5, 0)", weight),
        ("ts_sma(close, 0, 1)", window),
        ("ts_sma(close, 253, 1)", window),
        ("ts_sma(close, 5.0, 1)", window),
        ("ts_sma(close, 5, 1.0)", weight),
        ("ts_sma(close, 5, fractional)", weight),
        ("ts_sma(close, alias, 1)", window),
        ("ts_sma(1.0, 5, 1)", input),
        ("ts_sma(is_st, 5, 1)", input),
    ] {
        let spec = FactorSpec::parse_toml(&format!(
            "[params]\nfractional = 1.0\n[steps]\nalias = '5'\nbad = '{expr}'\noutput = 'close'"
        ))
        .unwrap();
        assert!(
            matches!(check_factor(&spec), Err(FactorError::TypeError { step, message, .. })
                if step == "bad" && message == expected),
            "{expr}"
        );
    }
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
    let p = MarketPanel::load(store, dates[1], dates[5], 20, None).unwrap();
    assert_eq!(p.eval_start_idx, 1);
    assert_eq!(p.securities.len(), 3);
    assert_eq!(std::mem::size_of_val(&p.sector_group[0]), 2);
    assert_eq!(p.sector_group, vec![MISSING_GROUP; dates.len() * 3]);
    assert_eq!(p.industry_group, vec![MISSING_GROUP; dates.len() * 3]);
    assert_eq!(p.subindustry_group, vec![MISSING_GROUP; dates.len() * 3]);
    assert!(p.cap.iter().chain(&p.circ_cap).all(|value| value.is_nan()));
    assert!(p.bench_close[5].is_nan());
    let col = |id| {
        p.securities
            .iter()
            .position(|s| s.security_id == id)
            .unwrap()
    };
    let a = col(ids[0]);
    let b = col(ids[1]);
    assert_eq!(p.adj_volume[6 + a].to_bits(), 50_f64.to_bits());
    assert!(p.adj_close[9 + b].is_nan());
    assert!(p.limit_up[a].is_nan());
    assert_eq!(p.is_st[9 + b], BoolVal::True);
    assert_eq!(p.last_adj_close[9 + b].to_bits(), 20_f64.to_bits());
    assert_eq!(p.last_adj_close[15 + b].to_bits(), 20_f64.to_bits());
    assert_eq!(p.trade_status[15 + b], None);
    let output =
        evaluate_factor(store, &formula("ts_ret(close,1)"), dates[0], dates[5], None).unwrap();
    assert_eq!(&output.dates, dates);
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
            ops::tests::assert_forward_return(v, t, &closes[s], &factors);
        }
    }
    let sliced = evaluate_on_panel(
        &check_factor(&formula("list_days + bench_close/bench_close + 1")).unwrap(),
        &p,
        &UniverseMask::all_trading(&p),
    )
    .unwrap();
    assert_eq!(sliced.dates, dates[1..]);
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
    let panel = MarketPanel::load(&fixture.store, dates[0], dates[4], 0, None).unwrap();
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
        assert_eq!(output.dates, dates[..5]);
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
    let unfiltered = MarketPanel::load(store, dates[1], dates[5], 1, None).unwrap();
    let unfiltered_cols = unfiltered.securities.len();
    let allowed = [ids[0], ids[1]].into_iter().collect();
    let filter = PanelFilter {
        allowed_securities: Some(&allowed),
        ..Default::default()
    };
    let (filtered, timing) =
        MarketPanel::load_filtered_with_timing(store, dates[1], dates[5], 1, None, &filter)
            .unwrap();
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
    assert_eq!(filtered.dates, unfiltered.dates);
    assert_eq!(filtered.eval_start_idx, unfiltered.eval_start_idx);
    assert_eq!(filtered.latest_trade_date, unfiltered.latest_trade_date);
    assert_eq!((timing.rows, timing.cols), (dates.len(), columns.len()));
    assert_eq!(timing.daily_bar_rows, 16);

    for (actual, expected) in [
        (&filtered.bench_open, &unfiltered.bench_open),
        (&filtered.bench_close, &unfiltered.bench_close),
        (&filtered.bench_amount, &unfiltered.bench_amount),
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
    assert_cells!(
        adj_open.to_bits(),
        adj_high.to_bits(),
        adj_low.to_bits(),
        adj_close.to_bits(),
        adj_vwap.to_bits(),
        adj_volume.to_bits(),
        adj_factor.to_bits(),
        amount.to_bits(),
        raw_open.to_bits(),
        raw_high.to_bits(),
        raw_low.to_bits(),
        raw_close.to_bits(),
        pre_close.to_bits(),
        limit_up.to_bits(),
        limit_down.to_bits(),
        list_days.to_bits(),
        last_adj_close.to_bits(),
        volume,
        trade_status,
        risk_status,
        has_price_limit,
        is_st,
    );
}

#[test]
#[allow(clippy::float_arithmetic)]
fn observation_day_forward_adjustment_at_expression_boundaries() {
    let fixture = market_fixture();
    let p = MarketPanel::load(&fixture.store, fixture.dates[1], fixture.dates[5], 1, None).unwrap();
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
    let panel =
        MarketPanel::load(&fixture.store, fixture.dates[1], fixture.dates[5], 3, None).unwrap();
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
    let panel = MarketPanel::load(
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
    assert_eq!(smooth.dates, fixture.dates[1..]);
    assert_eq!(ranked.dates, smooth.dates);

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
        ops::cross(Op::CsRank, &expected, universe.row(t), &mut expected_ranks);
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
fn ts_regbeta_if_typechecking() {
    let checked = check_factor(&formula(
        "ts_regbeta_if(list_days, to_raw_number(bench_close), bench_close < bench_open, 252)",
    ))
    .unwrap();
    assert_eq!(
        checked.output_type,
        ExprType {
            shape: Shape::Panel,
            value_type: ValueType::Number,
        }
    );
    assert_eq!(checked.warmup_days, 252);

    for args in [
        "close, to_raw_number(bench_close), is_st, 2",
        "is_st, is_st, is_st, 2",
        "close, bench_close, bench_open, 2",
        "1, list_days, is_st, 2",
        "list_days, 1, is_st, 2",
        "close, bench_close, 1 < 2, 2",
        "close, bench_close, is_st, 1",
        "close, bench_close, is_st, 253",
        "close, bench_close, is_st, 2.0",
    ] {
        let spec = FactorSpec::parse_toml(&format!(
            "[steps]\nbad = 'ts_regbeta_if({args})'\noutput = 'list_days'"
        ))
        .unwrap();
        assert!(
            matches!(check_factor(&spec), Err(FactorError::TypeError { step, .. }) if step == "bad"),
            "{args}"
        );
    }
}

#[test]
fn alpha191_alpha149_checks() {
    let spec = FactorSpec::parse_toml(include_str!(
        "../../../factors/alpha191/alpha191_alpha149.toml"
    ))
    .unwrap();
    let checked = check_factor(&spec).unwrap();
    assert_eq!(checked.warmup_days, 253);
}

#[test]
fn ts_regbeta_if_filters_samples_and_handles_invalid_windows() {
    use BoolVal::{False, Missing, True};

    let x = [1., 3., f64::INFINITY, 5., 7., 9.];
    let y = [5., 9., 100., f64::NAN, 100., 100.];
    let cond = [True, True, True, True, Missing, False];
    let eval = |t, d, x: &[f64], cond: &[BoolVal]| {
        ts_ops::regbeta_if(t, d, |day| y[day], |day| x[day], |day| cond[day])
    };

    assert_eq!(eval(5, 6, &x, &cond).to_bits(), 2.0_f64.to_bits());
    assert!(eval(5, 5, &x, &cond).is_nan());
    assert!(eval(5, 6, &[1.0; 6], &cond).is_nan());
    assert!(eval(1, 3, &x, &cond).is_nan());
    assert!(eval(3, 4, &x, &[True, True, True, False, Missing, False]).is_nan());
}

#[test]
fn ts_regbeta_if_broadcasts_benchmark_inputs() {
    let fixture = market_fixture();
    let dates = &fixture.dates;
    let mut panel = MarketPanel::load(&fixture.store, dates[0], dates[2], 0, None).unwrap();
    let width = panel.securities.len();
    panel.bench_close.copy_from_slice(&[1., 3., 9.]);
    panel.bench_open.fill(4.);
    for (row, value) in panel.list_days.chunks_exact_mut(width).zip([5., 9., 100.]) {
        row.fill(value);
    }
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
    let panel = MarketPanel::load(&fixture.store, dates[2], dates[2], 2, None).unwrap();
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
    let panel = MarketPanel::load(&fixture.store, dates[0], dates[3], 0, None).unwrap();
    let universe = UniverseMask::all_trading(&panel);
    let evaluate = |expr| {
        let checked = check_factor(&formula(expr)).unwrap();
        assert_eq!(checked.output_type.value_type, ValueType::Number);
        evaluate_on_panel(&checked, &panel, &universe).unwrap()
    };
    let assert_row = |output: &FactorOutput, date, expected: [Option<f64>; 3]| {
        let row = output.dates.iter().position(|&d| d == date).unwrap();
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
    let panel = MarketPanel::load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    for (&open, &close) in panel.bench_open[..5].iter().zip(&panel.bench_close[..5]) {
        assert_eq!(open.to_bits(), 8_f64.to_bits());
        assert_eq!(close.to_bits(), 10_f64.to_bits());
    }
    assert!(panel.bench_open[5].is_nan());
}

#[test]
fn tushare_field_ratios_typecheck_as_numbers() {
    for expr in [
        "margin_balance / circ_cap",
        "mf_main_net_amount / amount",
        "fin_equity / cap",
        "fin_ocf_ttm / fin_net_profit_ttm",
        "short_volume / volume",
        "where(!evt_forecast_is_loss, evt_forecast_pchg, 0.0)",
        "evt_float_ratio_30d",
        "evt_holder_net_ratio_60d",
        "evt_pledge_ratio",
        "evt_holder_num_chg",
        "etf_share / volume",
    ] {
        assert_eq!(
            check_factor(&formula(expr)).unwrap().output_type,
            ExprType {
                shape: Shape::Panel,
                value_type: ValueType::Number,
            },
            "{expr}"
        );
    }
}

#[test]
fn phase2_field_metadata_has_the_expected_panel_types() {
    for (name, value_type) in [
        ("evt_forecast_pchg", ValueType::Number),
        ("evt_forecast_net_profit", ValueType::Amount),
        ("evt_forecast_is_loss", ValueType::Bool),
        ("evt_express_revenue", ValueType::Amount),
        ("evt_express_net_profit", ValueType::Amount),
        ("evt_express_roe", ValueType::Number),
        ("evt_float_ratio_30d", ValueType::Number),
        ("evt_float_ratio_90d", ValueType::Number),
        ("evt_holder_net_ratio_60d", ValueType::Number),
        ("evt_repurchase_amount_90d", ValueType::Amount),
        ("evt_pledge_ratio", ValueType::Number),
        ("evt_holder_num", ValueType::Number),
        ("evt_holder_num_chg", ValueType::Number),
        ("etf_share", ValueType::AdjVolume),
    ] {
        assert_eq!(
            BuiltinField::from_ident(name).unwrap().expr_type(),
            ExprType {
                shape: Shape::Panel,
                value_type
            },
            "{name}",
        );
    }
}

fn tushare_values(panel: &MarketPanel, expr: &str, security: SecurityId) -> Vec<f64> {
    let output = evaluate_on_panel(
        &check_factor(&formula(expr)).unwrap(),
        panel,
        &UniverseMask::all_trading(panel),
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
    let panel =
        MarketPanel::load(&fixture.store, fixture.dates[0], fixture.dates[5], 0, None).unwrap();
    let mask = UniverseMask::all_trading(&panel);
    let loaded = load_tushare_columns(&panel, [BuiltinField::MarginBalance]).unwrap();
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
                if message == format!("field '{}' is not loaded in pruned dataset", field.code())
        ));
    }
    let unused = FactorSpec::parse_toml("[steps]\nunused = 'free_cap'\noutput = 'close'").unwrap();
    assert!(required_tushare_fields(&unused).unwrap().is_empty());
}

#[test]
fn tushare_fields_are_nan_when_optional_tables_are_absent() {
    let fixture = market_fixture();
    let panel =
        MarketPanel::load(&fixture.store, fixture.dates[0], fixture.dates[5], 0, None).unwrap();
    let mask = UniverseMask::all_trading(&panel);
    for field in BuiltinField::ALL
        .iter()
        .filter(|field| field.dataset().is_some())
    {
        let checked = if *field == BuiltinField::EvtForecastIsLoss {
            check_factor(&formula("where(!evt_forecast_is_loss, 1.0, 0.0)")).unwrap()
        } else {
            check_factor(&formula(field.as_str())).unwrap()
        };
        let output = evaluate_on_panel(&checked, &panel, &mask).unwrap();
        assert_eq!(
            output.values.len(),
            panel.dates.len() * panel.securities.len()
        );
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
    let panel = MarketPanel::load(&fixture.store, dates[0], dates[5], 0, None).unwrap();

    let equity = tushare_values(&panel, "fin_equity", id);
    assert!(equity[0].is_nan());
    assert_eq!(equity[1..], [10.0, 30.0, 30.0, 30.0, 35.0]);

    let sq = tushare_values(&panel, "fin_revenue_sq", id);
    assert!(sq[0].is_nan());
    assert_eq!(sq[1..], [10.0, 20.0, 20.0, 18.0, 23.0]);
    assert!(
        tushare_values(&panel, "fin_revenue_ttm", id)
            .iter()
            .all(|v| v.is_nan())
    );

    let other_equity = tushare_values(&panel, "fin_equity", other);
    assert_eq!(other_equity[3], 90.0);
    assert!(other_equity[5].is_nan());
    assert!(
        tushare_values(&panel, "fin_revenue_sq", other)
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

    let panel = MarketPanel::load(&fixture.store, dates[1], dates[4], 0, None).unwrap();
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
        for (actual, expected) in tushare_values(&panel, expr, id).into_iter().zip(expected) {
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

    let panel = MarketPanel::load(&fixture.store, dates[1], dates[3], 0, None).unwrap();
    assert_eq!(tushare_values(&panel, "free_cap", id)[1], 12_000.0);
    assert!(tushare_values(&panel, "free_cap", other)[2].is_nan());
    assert_eq!(tushare_values(&panel, "turnover_rate", id)[1], 0.005807);
    assert_eq!(tushare_values(&panel, "margin_balance", id)[1], 900.0);
    assert_eq!(tushare_values(&panel, "short_volume", id)[1], 24.0);
    assert_eq!(tushare_values(&panel, "short_volume / volume", id)[1], 0.24);
    assert_eq!(
        tushare_values(&panel, "ts_delay(short_volume, 1)", id)[1],
        20.0
    );
    assert_eq!(tushare_values(&panel, "mf_main_net_amount", id)[1], 400.0);
    assert_eq!(
        tushare_values(&panel, "mf_main_net_vol / volume", id)[1],
        0.12
    );
    assert_eq!(tushare_values(&panel, "mf_net_vol", id)[1], -5.0);

    let fields = [
        BuiltinField::FreeCap,
        BuiltinField::TurnoverRate,
        BuiltinField::MarginBalance,
        BuiltinField::ShortVolume,
        BuiltinField::MfMainNetAmount,
        BuiltinField::MfMainNetVol,
        BuiltinField::MfNetVol,
    ];
    let loaded = load_tushare_columns(&panel, fields).unwrap();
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
        load_tushare_columns(&panel, [BuiltinField::FreeCap]),
        Err(FactorError::Store(message))
            if message.contains(&format!("missing column 'free_share' in table 'daily_basic' ({daily_path})"))
    ));

    std::fs::remove_file(fixture.store.root().join(daily_path)).unwrap();
    let checked = check_factor(&formula("free_cap")).unwrap();
    let mask = UniverseMask::all_trading(&panel);
    let output = evaluate_on_panel_with_loaded(&checked, &panel, &mask, &loaded).unwrap();
    assert_eq!(output.values[cell].to_bits(), 12_000.0_f64.to_bits());
    assert_eq!(tushare_values(&panel, "close", id)[1], 12.0);
    assert_eq!(tushare_values(&panel, "margin_balance", id)[1], 900.0);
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
    let panel = MarketPanel::load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    for (field, expected) in [
        ("evt_forecast_pchg", 0.3),
        ("evt_forecast_net_profit", 1_000.0),
        ("evt_express_revenue", 50_000.0),
        ("evt_express_net_profit", 4_000.0),
        ("evt_express_roe", 0.08),
    ] {
        let values = tushare_values(&panel, field, id);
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
    let loss = tushare_values(&panel, expr, id);
    assert_eq!(loss[..2], [1.0, 1.0]);
    assert!(loss[2..4].iter().all(|value| value.is_nan()));
    assert_eq!(loss[4..], [0.0, 0.0]);
    let filtered = tushare_values(
        &panel,
        "where(!evt_forecast_is_loss, evt_forecast_pchg, 0.0)",
        id,
    );
    assert_eq!(filtered[..2], [0.3, 0.3]);
    assert!(filtered[2..4].iter().all(|value| value.is_nan()));
    assert_eq!(filtered[4..], [0.0, 0.0]);
    assert!(
        tushare_values(&panel, expr, fixture.ids[2])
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
    let panel = MarketPanel::load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    assert_eq!(
        tushare_values(&panel, "evt_float_ratio_30d", id),
        [0.0, 0.0, 0.5, 0.5, 0.3, 0.3]
    );
    assert_eq!(
        tushare_values(&panel, "evt_float_ratio_90d", id),
        [0.0, 0.0, 0.9, 0.9, 0.7, 0.7]
    );
    let delisted = tushare_values(&panel, "evt_float_ratio_30d", fixture.ids[1]);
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
    let panel = MarketPanel::load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    let counts = tushare_values(&panel, "evt_holder_num", id);
    assert!(counts[0].is_nan());
    assert_eq!(counts[1..], [200.0, 200.0, 200.0, 300.0, 300.0]);
    let change = tushare_values(&panel, "evt_holder_num_chg", id);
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
    let panel = MarketPanel::load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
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
        assert_eq!(tushare_values(&panel, field, id), expected, "{field}");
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
    let panel = MarketPanel::load(&fixture.store, dates[0], dates[5], 0, None).unwrap();
    let loaded = load_tushare_columns(&panel, [BuiltinField::EtfShare]).unwrap();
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
    let values = tushare_values(&panel, "etf_share", etf);
    assert!(values[0].is_nan());
    assert_eq!(values[1..3], [125.0, 250.0]);
    assert!(values[3..].iter().all(|value| value.is_nan()));
    assert_eq!(
        tushare_values(&panel, "ts_delay(etf_share, 1)", etf)[2],
        250.0
    );
    assert_eq!(
        tushare_values(&panel, "etf_share / volume", etf)[1..3],
        [1.0, 2.0]
    );
    assert!(
        tushare_values(&panel, "etf_share", stock)
            .iter()
            .all(|value| value.is_nan())
    );
}
