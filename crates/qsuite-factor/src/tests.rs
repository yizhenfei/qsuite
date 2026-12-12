use super::*;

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

#[test]
fn field_sets_follow_reachable_dependencies_and_batch_union() {
    let spec =
        FactorSpec::parse_toml("[steps]\nunused='turnover_rate'\noutput='free_cap / circ_cap'")
            .unwrap();
    let a = FieldSet::from_factor(&spec).unwrap();
    let b = FieldSet::from_factor(&formula("margin_balance / circ_cap")).unwrap();
    use BuiltinField::{CircCap, FreeCap, MarginBalance};
    assert_eq!(a.intersection(&b), [CircCap].into_iter().collect());
    assert_eq!(a.difference(&b), [FreeCap].into_iter().collect());
    assert_eq!(
        a.union(&b).tushare_fields(),
        [FreeCap, MarginBalance].into_iter().collect()
    );
    assert_eq!(a, FieldSet::from_checked(&check_factor(&spec).unwrap()));
}

#[test]
fn fill_nan_checks_shapes_units_and_warmup() {
    let check = |expr: &str| {
        check_factor(
            &FactorSpec::parse_toml(&format!("[steps]\nvalue = '{expr}'\noutput = 'close'"))
                .unwrap(),
        )
    };
    for expr in [
        "fill_nan(amount, 0)",
        "fill_nan(volume, 0.0)",
        "fill_nan(close, open)",
        "fill_nan(list_days, 1.5)",
        "fill_nan(bench_amount, 0)",
    ] {
        check(expr).unwrap();
    }
    for expr in [
        "fill_nan(amount, 1.0)",
        "fill_nan(1.0, 0.0)",
        "fill_nan(is_st, 0)",
        "fill_nan(close, raw_close)",
    ] {
        assert!(
            matches!(check(expr), Err(FactorError::TypeError { .. })),
            "{expr}"
        );
    }
    assert_eq!(
        check_factor(&formula("fill_nan(ts_mean(close, 3), ts_mean(open, 5))"))
            .unwrap()
            .warmup_days,
        5
    );
}

#[test]
#[allow(clippy::float_cmp)]
fn fill_nan_respects_universe_before_rolling() {
    use qsuite_core::{Board, SecurityInfo, TradeDate};
    let dates: Vec<TradeDate> = (1..=4)
        .map(|day| TradeDate::from_ymd(2024, 1, day).unwrap())
        .collect();
    let mut loaded = LoadedColumns::default();
    loaded.numeric.insert(
        BuiltinField::Amount,
        ColumnBuffer::contiguous(vec![f64::NAN, 6., f64::NAN, 8.], 1),
    );
    let panel = MarketPanel {
        loaded,
        eval_start_idx: 0,
        latest_trade_date: dates[3],
        securities: vec![
            SecurityInfo::stock(
                "600000.SH".parse().unwrap(),
                Board::Main,
                "A",
                dates[1],
                None,
            )
            .unwrap(),
        ],
        dates,
        adj_factor: ColumnBuffer::contiguous(vec![1.; 4], 1),
        trade_status: ColumnBuffer::contiguous(vec![None; 4], 1),
        risk_status: ColumnBuffer::contiguous(vec![None; 4], 1),
        sector_group: ColumnBuffer::contiguous(vec![0; 4], 1),
        industry_group: ColumnBuffer::contiguous(vec![0; 4], 1),
        subindustry_group: ColumnBuffer::contiguous(vec![0; 4], 1),
    };
    let mask = UniverseMask::new(4, 1, vec![false, true, true, false]).unwrap();
    let eval = |expr| {
        evaluate_on_panel(&check_factor(&formula(expr)).unwrap(), &panel, &mask)
            .unwrap()
            .values
    };
    let filled = eval("fill_nan(amount, 0)");
    assert!(filled[0].is_nan());
    assert_eq!(filled[1..], [6., 0., 8.]);
    let mean = eval("ts_mean(fill_nan(amount, 0), 2)");
    assert!(mean[1].is_nan());
    assert_eq!(mean[2], 3.);
}
