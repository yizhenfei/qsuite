use super::*;
use qsuite_core::MarketDomain;

fn checked(expr: &str) -> CheckedFactor {
    check_factor(&formula(expr)).unwrap()
}

fn equivalent(left: &str, right: &str) {
    let (a, b) = (checked(left), checked(right));
    assert_eq!(
        a.oriented_canonical_hash, b.oriented_canonical_hash,
        "{left} vs {right}"
    );
    assert_eq!(a.canonical_hash, b.canonical_hash);
    assert_eq!(a.rank_equiv_hash, b.rank_equiv_hash);
    assert_eq!(a.skeleton_hash, b.skeleton_hash);
}

#[test]
fn canonical_commutative_calls() {
    for (a, b) in [
        ("ts_corr(close,open,20)", "ts_corr(open,close,20)"),
        ("close+open", "open+close"),
        ("pe*pb", "pb*pe"),
        ("max(close,open)", "max(open,close)"),
        ("min(close,open)", "min(open,close)"),
        (
            "where(is_st && has_price_limit,close,0)",
            "where(has_price_limit && is_st,close,0)",
        ),
        (
            "where(is_st || has_price_limit,close,0)",
            "where(has_price_limit || is_st,close,0)",
        ),
    ] {
        equivalent(a, b);
    }
    assert_ne!(checked("pe+pb").expr_hash, checked("pb+pe").expr_hash);
}

#[test]
fn canonical_signs_and_identities() {
    for (a, b) in [
        ("-(neg(close))", "close"),
        ("abs(abs(-close))", "abs(close)"),
        ("cs_rank(cs_rank(close))", "cs_rank(close)"),
        (
            "to_raw_number(to_raw_number(close))",
            "to_raw_number(close)",
        ),
        ("(-pe)*(-pb)", "pe*pb"),
        ("(-close)/open", "-(close/open)"),
        ("close/(-open)", "-(close/open)"),
        ("close/-2.0", "-(close/2.0)"),
        ("-2.0/pe", "-(2.0/pe)"),
        ("close * -2.0", "-(close * 2.0)"),
        ("-close * 2.0", "-(close * 2.0)"),
        ("-1 * close", "-close"),
        ("close / -1.0", "-close"),
        ("0.0 + pe - 0", "pe"),
        ("0-pe", "-pe"),
        ("-close + open", "open-close"),
        ("close + -open", "close-open"),
        ("-close + -open", "-(close+open)"),
        ("-close - open", "-(close+open)"),
        ("close - -open", "close+open"),
    ] {
        equivalent(a, b);
    }
    assert_ne!(
        checked("pe*0").canonical_hash,
        checked("pb*0").canonical_hash
    );
    assert_ne!(
        checked("pe-pe").canonical_hash,
        checked("pb-pb").canonical_hash
    );
}

#[test]
fn canonical_subtraction_orientation() {
    let [a, b, c, d] = ["close-open", "open-close", "-(close-open)", "-(open-close)"].map(checked);
    for other in [&b, &c, &d] {
        assert_eq!(a.canonical_hash, other.canonical_hash);
        assert_eq!(a.rank_equiv_hash, other.rank_equiv_hash);
    }
    assert_eq!(a.oriented_canonical_hash, d.oriented_canonical_hash);
    assert_eq!(b.oriented_canonical_hash, c.oriented_canonical_hash);
    assert_ne!(a.oriented_canonical_hash, b.oriented_canonical_hash);
}

#[test]
fn canonical_conditionals() {
    for (a, b) in [
        ("close<open", "open>close"),
        ("close<=open", "open>=close"),
        ("!!is_st", "is_st"),
    ] {
        equivalent(
            &format!("where({a},close,0)"),
            &format!("where({b},close,0.0)"),
        );
    }
    equivalent("where(!is_st,open,close)", "where(is_st,close,open)");
}

#[test]
fn canonical_outer_peeling_respects_scope() {
    let a = checked("-cs_rank(cs_ind_neutralize_industry(pe-pb))");
    let b = checked("cs_zscore(pb-pe)*3.0");
    assert_eq!(a.rank_equiv_hash, b.rank_equiv_hash);
    assert!(a.has_outer_ind_neut && !b.has_outer_ind_neut);
    assert!(!checked("cs_ind_neutralize_sector(close)+pe").has_outer_ind_neut);
    let base = checked("close");
    assert_ne!(
        base.rank_equiv_hash,
        checked("cs_ind_neutralize_sector(close)").rank_equiv_hash
    );
    assert_ne!(
        base.canonical_hash,
        checked("cs_rank(close)").canonical_hash
    );
    assert_eq!(
        base.rank_equiv_hash,
        checked("cs_scale(close)/-3.0").rank_equiv_hash
    );
    assert_ne!(base.rank_equiv_hash, checked("close*0").rank_equiv_hash);
}

#[test]
fn canonical_skeleton_parameters() {
    for (a, b) in [
        ("ts_ret(close,1)", "ts_ret(close,20)"),
        ("ts_delay(close,1)", "ts_delay(close,5)"),
        ("ts_sma(close,1,1)", "ts_sma(close,5,2)"),
        ("ts_corr(close,open,1)", "ts_corr(close,open,20)"),
        ("where(pe>0.2,pe,0)", "where(pe>0.4,pe,0)"),
        ("ts_ret(close,1)+pe", "ts_ret(close,10)+pe"),
    ] {
        let (x, y) = (checked(a), checked(b));
        assert_eq!(x.skeleton_hash, y.skeleton_hash);
        assert_ne!(x.canonical_hash, y.canonical_hash);
    }
    assert_ne!(checked("pe+1").skeleton_hash, checked("pe+2").skeleton_hash);
}

#[test]
fn reachable_asset_groups_and_mixed_scope() {
    let base = checked("turnover_rate");
    assert_eq!(base.asset_scope, AssetScope::Universal);
    let dead = check_factor(
        &FactorSpec::parse_toml(
            "[steps]\na='etf_share'\nb='cs_ind_neutralize_sector(fin_roe)'\noutput='turnover_rate'",
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(dead.asset_scope, base.asset_scope);
    assert_eq!(dead.field_groups, [FieldGroup::Ohlcv]);
    assert_eq!(dead.expr_hash, base.expr_hash);
    assert_eq!(dead.canonical_hash, base.canonical_hash);
    assert_eq!(dead.oriented_canonical_hash, base.oriented_canonical_hash);
    assert_eq!(dead.rank_equiv_hash, base.rank_equiv_hash);
    assert_eq!(dead.skeleton_hash, base.skeleton_hash);
    let etf = checked("etf_share+volume");
    assert_eq!(etf.asset_scope, AssetScope::EtfOnly);
    assert_eq!(etf.field_groups, [FieldGroup::Ohlcv, FieldGroup::Etf]);
    assert_eq!(
        checked("turnover_rate_f").asset_scope,
        AssetScope::StockOnly
    );
    let intraday = checked("id_ret_first30m + id_path_efficiency");
    assert_eq!(intraday.asset_scope, AssetScope::StockOnly);
    assert_eq!(intraday.field_groups, [FieldGroup::Intraday]);
    let stock = checked(
        "evt_holder_num + fin_roe + cs_rank(margin_buy) + pe + cs_ind_neutralize_sector(close/bench_close)",
    );
    assert_eq!(stock.asset_scope, AssetScope::StockOnly);
    assert_eq!(
        stock.field_groups,
        [
            FieldGroup::Ohlcv,
            FieldGroup::Benchmark,
            FieldGroup::Industry,
            FieldGroup::CapValuation,
            FieldGroup::Fundamental,
            FieldGroup::FlowMargin,
            FieldGroup::Event,
        ]
    );
    let crypto = check_factor_for_market(
        &formula("taker_buy_ratio + funding_rate + top_ls_pos_ratio + ts_ret(close, 1)"),
        MarketDomain::Crypto,
    )
    .unwrap();
    assert_eq!(crypto.asset_scope, AssetScope::Universal);
    assert_eq!(
        crypto.field_groups,
        [
            FieldGroup::Ohlcv,
            FieldGroup::CryptoOrderflow,
            FieldGroup::CryptoPerp,
            FieldGroup::CryptoSentiment,
        ]
    );
    // Legacy local variable shadowing `id_vol` must NOT classify as intraday.
    let shadowed_id = compile_expr(
        MarketDomain::CnA,
        "[steps]\nid_vol = 'close - open'\noutput = 'id_vol'",
    )
    .unwrap();
    assert_eq!(shadowed_id.field_groups, [FieldGroup::Ohlcv]);
    for expr in [
        "to_raw_number(etf_share)+fin_roe",
        "cs_ind_neutralize_sector(to_raw_number(etf_share))",
    ] {
        let error = check_factor(&formula(expr)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot mix stock-only fields or operators with ETF-only fields")
        );
    }
}

#[test]
fn canonical_shared_diamond() {
    use std::fmt::Write;
    let mut source = String::from("[steps]\ns0='close'\n");
    for i in 0..20 {
        writeln!(source, "s{}='s{i}+s{i}'", i + 1).unwrap();
    }
    source.push_str("output='s20'");
    let spec = FactorSpec::parse_toml(&source).unwrap();
    assert_eq!(check_factor(&spec).unwrap().canonical_hash.len(), 64);
}

fn formula(expr: &str) -> FactorSpec {
    FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap()
}

#[test]
fn panel_workspace_counts_owned_call_buffers_and_root_copy() {
    for (expr, bytes) in [
        ("close", 8),
        ("close + open", 8),
        ("where(is_st, close, 0)", 8),
        ("cs_rank(abs(ts_mean(close, 5)))", 16),
        ("abs(close) + abs(close)", 24),
        ("(close - open) + ((high - low) + (open - close))", 32),
        ("close + ts_mean(bench_close, 5)", 16),
        ("close * (2 + 3)", 16),
        // Three boolean buffers peak at &&, three numeric buffers later at where.
        (
            "where(close > open && high > low, abs(close), abs(open))",
            27,
        ),
    ] {
        assert_eq!(
            checked(expr).panel_workspace_bytes_per_cell,
            bytes,
            "{expr}"
        );
    }
}

#[test]
fn panel_workspace_recycles_shared_steps_only_after_the_last_reference() {
    for (steps, bytes) in [
        ("x='abs(close)'\noutput='abs(x + x)'", 16),
        // x is still live alongside twice and left when right is allocated.
        (
            "x='close-open'\ntwice='x+x'\nleft='abs(x)'\nright='abs(twice)'\noutput='left+right+x'",
            32,
        ),
        (
            "cond='close>open'\na='where(cond && cond,close,open)'\noutput='where(cond || is_st,a,close)'",
            18,
        ),
    ] {
        let factor = compile_expr(MarketDomain::CnA, &format!("[steps]\n{steps}")).unwrap();
        assert_eq!(factor.panel_workspace_bytes_per_cell, bytes, "{steps}");
    }
}

#[test]
fn panel_workspace_and_fields_skip_unreachable_steps_with_overrides() {
    let factor = compile_expr_with_overrides(
        MarketDomain::Crypto,
        "[params]\nw=5\n[steps]\nx='ts_mean(close,w)'\ndead='where(open>low,abs(high),abs(low))'\noutput='x'",
        &[("w".into(), "300".into())],
    )
    .unwrap();
    assert_eq!(factor.warmup_days, 300);
    assert_eq!(factor.panel_workspace_bytes_per_cell, 8);
    assert_eq!(
        factor.fields,
        [BuiltinField::AdjClose].into_iter().collect()
    );
}

#[test]
fn builtin_typing_metadata_matches_the_typechecker() {
    for &field in BuiltinField::ALL {
        let spec = FactorSpec::parse_toml(&format!(
            "[steps]\nvalue = '{}'\noutput = 'close'",
            field.as_str()
        ))
        .unwrap();
        let market = if field
            .supported_markets()
            .supports(qsuite_core::MarketDomain::CnA)
        {
            qsuite_core::MarketDomain::CnA
        } else {
            qsuite_core::MarketDomain::Crypto
        };
        let checked = check_factor_for_market(&spec, market).unwrap();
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
        ("is_soe", ValueType::Bool),
        ("is_central_soe", ValueType::Bool),
        ("is_local_soe", ValueType::Bool),
        ("is_private", ValueType::Bool),
        ("own_change_days", ValueType::Number),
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
    let checked = check_factor(&formula("where(is_soe, cs_rank(close), 0.0)")).unwrap();
    assert_eq!(checked.asset_scope, AssetScope::StockOnly);
    assert!(checked.field_groups.contains(&FieldGroup::Ownership));
    let ev = check_factor(&formula("where(lt(own_change_days, 120), 1.0, 0.0)")).unwrap();
    assert_eq!(ev.asset_scope, AssetScope::StockOnly);
    assert!(ev.field_groups.contains(&FieldGroup::Ownership));
    let err = check_factor_for_market(
        &formula("where(is_soe, 1.0, 0.0)"),
        qsuite_core::MarketDomain::Crypto,
    );
    assert!(err.is_err());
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
        market: qsuite_core::MarketDomain::CnA,
        interval: qsuite_core::BarInterval::D1,
        asset_ids: vec!["600000.SH".into()],
        calendar_offset: 0,
        loaded,
        eval_start_idx: 0,
        latest_bar_time: qsuite_core::BarTime::from_cn_a_trade_date(dates[3]),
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
        bar_times: dates
            .into_iter()
            .map(qsuite_core::BarTime::from_cn_a_trade_date)
            .collect(),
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

#[test]
fn standard_windows_only_inspect_reachable_defaults() {
    assert!(checked("ts_mean(close, 20)").has_standard_windows);
    assert!(!checked("ts_mean(close, 19)").has_standard_windows);
    assert!(!checked("ts_sma(close, 20, 7)").has_standard_windows);
    let spec =
        FactorSpec::parse_toml("[steps]\ndead = 'ts_mean(close, 19)'\noutput = 'close'").unwrap();
    assert!(check_factor(&spec).unwrap().has_standard_windows);
}

#[test]
fn bidirectional_market_checks_and_crypto_window_limit() {
    use qsuite_core::MarketDomain;
    let parse =
        |expr: &str| FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap();

    // Crypto rejects cross-sectional ops & A-share exclusive fields.
    for expr in [
        "cs_rank(close)",
        "cs_ind_neutralize_sector(close)",
        "pe_ttm",
        "bench_close",
        "limit_up",
        "is_st",
    ] {
        let err = check_factor_for_market(&parse(expr), MarketDomain::Crypto).unwrap_err();
        assert!(
            err.to_string().contains("crypto") || err.to_string().contains("capabilities"),
            "expr={expr} err={err}"
        );
    }

    // CnA symmetrically rejects crypto-only fields.
    for expr in [
        "funding_rate",
        "open_interest",
        "perp_basis",
        "taker_buy_vol",
    ] {
        let err = check_factor_for_market(&parse(expr), MarketDomain::CnA).unwrap_err();
        assert!(
            err.to_string().contains("cn_a") || err.to_string().contains("crypto-only"),
            "expr={expr} err={err}"
        );
    }

    // Crypto accepts rolling window up to 2880 (and marks 720 as standard), CnA caps at 252.
    let c720 =
        check_factor_for_market(&parse("ts_mean(close, 720)"), MarketDomain::Crypto).unwrap();
    assert_eq!(c720.warmup_days, 720);
    assert!(c720.has_standard_windows);
    assert!(check_factor_for_market(&parse("ts_mean(close, 720)"), MarketDomain::CnA).is_err());
    assert!(check_factor_for_market(&parse("ts_mean(close, 2881)"), MarketDomain::Crypto).is_err());
}

#[test]
fn evaluates_crypto_factor_on_single_asset_panel() {
    use qsuite_core::{BarInterval, BarTime, MarketDomain, TradeStatus};
    let bar_times: Vec<_> = (0..4)
        .map(|i| BarTime::from_millis(1_735_689_600_000 + i * BarInterval::H1.millis()))
        .collect();
    let mut loaded = LoadedColumns::default();
    loaded.numeric.insert(
        BuiltinField::AdjClose,
        ColumnBuffer::contiguous(vec![100., 102., 104., 106.], 1),
    );
    loaded.numeric.insert(
        BuiltinField::FundingRate,
        ColumnBuffer::contiguous(vec![0.0001, 0.0001, 0.0002, 0.0003], 1),
    );
    let panel = MarketPanel {
        market: MarketDomain::Crypto,
        interval: BarInterval::H1,
        asset_ids: vec!["BTCUSDT-PERP.BINANCE".into()],
        latest_bar_time: bar_times[3],
        bar_times,
        calendar_offset: 0,
        loaded,
        eval_start_idx: 0,
        securities: vec![],
        adj_factor: ColumnBuffer::contiguous(vec![1.; 4], 1),
        trade_status: ColumnBuffer::contiguous(vec![Some(TradeStatus::Trading); 4], 1),
        risk_status: ColumnBuffer::contiguous(vec![None; 4], 1),
        sector_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; 4], 1),
        industry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; 4], 1),
        subindustry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; 4], 1),
    };
    let mask = UniverseMask::all_trading(&panel);
    let spec =
        FactorSpec::parse_toml("[steps]\nr = 'ts_ret(close, 1)'\noutput = 'r - funding_rate'")
            .unwrap();
    let checked = check_factor_for_market(&spec, MarketDomain::Crypto).unwrap();
    let out = evaluate_on_panel(&checked, &panel, &mask).unwrap();
    assert_eq!(out.asset_ids, vec!["BTCUSDT-PERP.BINANCE"]);
    assert_eq!(out.bar_times.len(), 4);
    assert!(out.values[0].is_nan());
    assert!((out.values[1] - (0.02 - 0.0001)).abs() < 1e-12);
}

#[test]
fn start_date_invariance_excludes_ts_sma() {
    assert!(!checked("ts_sma(close, 10, 2)").is_start_date_invariant());
    assert!(checked("cs_rank(ts_mean(close, 20))").is_start_date_invariant());
}

#[test]
fn compile_expr_preserves_market_and_raw_toml() {
    let cn_toml = "[steps]\noutput = 'cs_rank(close - open)'";
    let cn = compile_expr(MarketDomain::CnA, cn_toml).unwrap();
    assert_eq!(cn.market, MarketDomain::CnA);
    assert_eq!(cn.expr_toml, cn_toml);

    let crypto_toml = "[steps]\nr = 'ts_ret(close, 1)'\noutput = 'r - funding_rate'";
    let crypto = compile_expr(MarketDomain::Crypto, crypto_toml).unwrap();
    assert_eq!(crypto.market, MarketDomain::Crypto);
    assert_eq!(crypto.expr_toml, crypto_toml);

    // Crypto-only field rejected in CnA market.
    assert!(compile_expr(MarketDomain::CnA, crypto_toml).is_err());
}

#[test]
fn compile_expr_with_overrides_updates_effective_params_and_warmup() {
    let raw = "[params]\nw = 5\n[steps]\noutput = 'ts_mean(close, w)'";
    let base = compile_expr(MarketDomain::CnA, raw).unwrap();
    let overridden =
        compile_expr_with_overrides(MarketDomain::CnA, raw, &[("w".into(), "20".into())]).unwrap();
    assert_eq!(overridden.market, MarketDomain::CnA);
    assert_eq!(overridden.expr_toml, raw);
    assert_eq!(overridden.spec.effective_params[0].1, ParamValue::Int(20));
    assert!(overridden.warmup_days > base.warmup_days);
    assert!(
        compile_expr_with_overrides(MarketDomain::CnA, raw, &[("missing".into(), "10".into())])
            .is_err()
    );
}

#[test]
fn classify_equivalence_covers_all_variants_and_market_isolation() {
    let base = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'close - open'").unwrap();
    let exact = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'close - open'").unwrap();
    let oriented = compile_expr(MarketDomain::CnA, "[steps]\noutput = '-(open - close)'").unwrap();
    let flipped = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'open - close'").unwrap();
    let rank_wrapped = compile_expr(
        MarketDomain::CnA,
        "[steps]\noutput = 'cs_rank(close - open)'",
    )
    .unwrap();
    let distinct = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'close / open'").unwrap();
    let crypto_same =
        compile_expr(MarketDomain::Crypto, "[steps]\noutput = 'close - open'").unwrap();

    assert_eq!(
        classify_equivalence(&base, &exact),
        Some(ExprEquivalence::Exact)
    );
    assert_eq!(
        classify_equivalence(&base, &oriented),
        Some(ExprEquivalence::OrientedAlgebraic)
    );
    assert_eq!(
        classify_equivalence(&base, &flipped),
        Some(ExprEquivalence::SignFlipped)
    );
    assert_eq!(
        classify_equivalence(&base, &rank_wrapped),
        Some(ExprEquivalence::RankWrapper)
    );
    assert_eq!(classify_equivalence(&base, &distinct), None);
    assert_eq!(classify_equivalence(&base, &crypto_same), None);
}

#[test]
fn expr_equivalence_display_and_from_str_round_trip() {
    for (variant, expected) in [
        (ExprEquivalence::Exact, "exact"),
        (ExprEquivalence::OrientedAlgebraic, "oriented_algebraic"),
        (ExprEquivalence::SignFlipped, "sign_flipped"),
        (ExprEquivalence::RankWrapper, "rank_wrapper"),
    ] {
        assert_eq!(variant.as_str(), expected);
        assert_eq!(variant.to_string(), expected);
        assert_eq!(expected.parse::<ExprEquivalence>().unwrap(), variant);
    }
    assert!("distinct".parse::<ExprEquivalence>().is_err());
}

#[test]
fn sequential_lexical_scoping_and_market_shadowing_guard() {
    use qsuite_core::{BarInterval, BarTime, MarketDomain, TradeStatus};

    // 1. Legacy shadowed steps compile cleanly in CnA without loading shadowed builtins.
    let id_vol_shadow = compile_expr(
        MarketDomain::CnA,
        "[params]\nwin = 3\n[steps]\nid_vol = 'abs(ts_ret(close, 1))'\nrec = 'ts_argmax(id_vol, win)'\noutput = '-rec'",
    )
    .unwrap();
    assert!(!id_vol_shadow.fields.contains(&BuiltinField::IdVol));
    assert!(
        !id_vol_shadow
            .spec
            .referenced_builtins()
            .contains(&BuiltinField::IdVol)
    );
    assert!(id_vol_shadow.fields.contains(&BuiltinField::AdjClose));
    assert!(
        id_vol_shadow
            .spec
            .referenced_builtins()
            .contains(&BuiltinField::AdjClose)
    );

    let fr_shadow = compile_expr(
        MarketDomain::CnA,
        "[steps]\nfunding_rate = 'close - open'\noutput = 'funding_rate'",
    )
    .unwrap();
    assert!(!fr_shadow.fields.contains(&BuiltinField::FundingRate));
    assert!(
        !fr_shadow
            .spec
            .referenced_builtins()
            .contains(&BuiltinField::FundingRate)
    );

    // 2. Shadowed step holding AdjPrice preserves AdjPrice type instead of BuiltinField::Ps (Number).
    let ps_price = compile_expr(
        MarketDomain::CnA,
        "[steps]\nps = 'ts_decay_linear(vwap, 3)'\noutput = 'ps'",
    )
    .unwrap();
    assert_eq!(ps_price.output_type.value_type, ValueType::AdjPrice);
    assert!(!ps_price.fields.contains(&BuiltinField::Ps));
    assert!(
        !ps_price
            .spec
            .referenced_builtins()
            .contains(&BuiltinField::Ps)
    );

    // 3. Shadowed rolling window parameter resolves to ParamValue::Int, not BuiltinField::Ps.
    let ps_param = compile_expr(
        MarketDomain::CnA,
        "[params]\nps = 3\n[steps]\noutput = 'ts_mean(close, ps)'",
    )
    .unwrap();
    assert_eq!(ps_param.warmup_days, 3);
    assert!(!ps_param.fields.contains(&BuiltinField::Ps));
    assert!(
        !ps_param
            .spec
            .referenced_builtins()
            .contains(&BuiltinField::Ps)
    );

    // 4. Pre-shadow builtin reference then local shadow resolves sequentially.
    let pre_shadow = compile_expr(
        MarketDomain::CnA,
        "[steps]\nbase = 'ps'\nps = 'base * 2.0'\noutput = 'ps'",
    )
    .unwrap();
    assert!(pre_shadow.fields.contains(&BuiltinField::Ps));
    assert!(
        pre_shadow
            .spec
            .referenced_builtins()
            .contains(&BuiltinField::Ps)
    );

    // 5. Shadow step RHS referring to its own builtin name reads the builtin field.
    let self_builtin = compile_expr(
        MarketDomain::CnA,
        "[steps]\nclose = 'ts_delay(close, 1)'\noutput = 'close'",
    )
    .unwrap();
    let self_builtin_renamed = compile_expr(
        MarketDomain::CnA,
        "[steps]\n__tmp__ = 'ts_delay(close, 1)'\noutput = '__tmp__'",
    )
    .unwrap();
    assert_eq!(self_builtin.expr_hash, self_builtin_renamed.expr_hash);
    assert!(self_builtin.fields.contains(&BuiltinField::AdjClose));

    // 6. Authoring guard is market-scoped for both params and steps.
    assert!(
        id_vol_shadow
            .spec
            .reject_builtin_shadowing(MarketDomain::CnA)
            .is_err()
    );
    assert!(
        id_vol_shadow
            .spec
            .reject_builtin_shadowing(MarketDomain::Crypto)
            .is_ok()
    );
    assert!(
        fr_shadow
            .spec
            .reject_builtin_shadowing(MarketDomain::CnA)
            .is_ok()
    );
    assert!(
        fr_shadow
            .spec
            .reject_builtin_shadowing(MarketDomain::Crypto)
            .is_err()
    );
    assert!(
        ps_price
            .spec
            .reject_builtin_shadowing(MarketDomain::CnA)
            .is_err()
    );
    assert!(
        ps_price
            .spec
            .reject_builtin_shadowing(MarketDomain::Crypto)
            .is_ok()
    );
    assert!(
        ps_param
            .spec
            .reject_builtin_shadowing(MarketDomain::CnA)
            .is_err()
    );
    assert!(
        ps_param
            .spec
            .reject_builtin_shadowing(MarketDomain::Crypto)
            .is_ok()
    );
    let close_param = compile_expr(
        MarketDomain::Crypto,
        "[params]\nclose = 3\n[steps]\noutput = 'ts_mean(open, close)'",
    )
    .unwrap();
    assert!(
        close_param
            .spec
            .reject_builtin_shadowing(MarketDomain::CnA)
            .is_err()
    );
    assert!(
        close_param
            .spec
            .reject_builtin_shadowing(MarketDomain::Crypto)
            .is_err()
    );

    // 7. Alpha-equivalence: shadowed vs renamed formulas yield identical metadata & bit-exact output.
    let bar_times: Vec<_> = (0..6)
        .map(|i| BarTime::from_millis(1_735_689_600_000 + i * BarInterval::H1.millis()))
        .collect();
    let mut loaded = LoadedColumns::default();
    loaded.numeric.insert(
        BuiltinField::AdjOpen,
        ColumnBuffer::contiguous(vec![10., 11., 12., 11.5, 13., 12.5], 1),
    );
    loaded.numeric.insert(
        BuiltinField::AdjClose,
        ColumnBuffer::contiguous(vec![10.5, 11.2, 11.8, 12.1, 12.9, 13.4], 1),
    );
    loaded.numeric.insert(
        BuiltinField::AdjVwap,
        ColumnBuffer::contiguous(vec![10.2, 11.1, 11.9, 11.8, 12.95, 13.0], 1),
    );
    loaded.numeric.insert(
        BuiltinField::Ps,
        ColumnBuffer::contiguous(vec![1.5, 1.6, 1.7, 1.65, 1.8, 1.75], 1),
    );
    let panel = MarketPanel {
        market: MarketDomain::CnA,
        interval: BarInterval::H1,
        asset_ids: vec!["000001.SZ".into()],
        latest_bar_time: bar_times[5],
        bar_times,
        calendar_offset: 0,
        loaded,
        eval_start_idx: 0,
        securities: vec![],
        adj_factor: ColumnBuffer::contiguous(vec![1.; 6], 1),
        trade_status: ColumnBuffer::contiguous(vec![Some(TradeStatus::Trading); 6], 1),
        risk_status: ColumnBuffer::contiguous(vec![None; 6], 1),
        sector_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; 6], 1),
        industry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; 6], 1),
        subindustry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; 6], 1),
    };
    let mask = UniverseMask::all_trading(&panel);
    let pairs = [
        (
            "[params]\nwin = 3\n[steps]\nid_vol = 'abs(ts_ret(close, 1))'\noutput = 'ts_argmax(id_vol, win)'",
            "[params]\nwin = 3\n[steps]\n__tmp__ = 'abs(ts_ret(close, 1))'\noutput = 'ts_argmax(__tmp__, win)'",
        ),
        (
            "[steps]\nfunding_rate = 'close - open'\noutput = 'funding_rate'",
            "[steps]\n__tmp__ = 'close - open'\noutput = '__tmp__'",
        ),
        (
            "[steps]\nps = 'ts_decay_linear(vwap, 3)'\noutput = 'ps'",
            "[steps]\n__tmp__ = 'ts_decay_linear(vwap, 3)'\noutput = '__tmp__'",
        ),
        (
            "[params]\nps = 3\n[steps]\noutput = 'ts_mean(close, ps)'",
            "[params]\n__tmp__ = 3\n[steps]\noutput = 'ts_mean(close, __tmp__)'",
        ),
        (
            "[steps]\nbase = 'ps'\nps = 'base * 2.0'\noutput = 'ps'",
            "[steps]\nbase = 'ps'\n__tmp__ = 'base * 2.0'\noutput = '__tmp__'",
        ),
        (
            "[steps]\nclose = 'ts_delay(close, 1)'\noutput = 'close'",
            "[steps]\n__tmp__ = 'ts_delay(close, 1)'\noutput = '__tmp__'",
        ),
    ];
    for (shadowed_toml, renamed_toml) in pairs {
        let a = compile_expr(MarketDomain::CnA, shadowed_toml).unwrap();
        let b = compile_expr(MarketDomain::CnA, renamed_toml).unwrap();
        assert_eq!(a.expr_hash, b.expr_hash, "{shadowed_toml}");
        assert_eq!(a.canonical_hash, b.canonical_hash, "{shadowed_toml}");
        assert_eq!(
            a.oriented_canonical_hash, b.oriented_canonical_hash,
            "{shadowed_toml}"
        );
        assert_eq!(a.rank_equiv_hash, b.rank_equiv_hash, "{shadowed_toml}");
        assert_eq!(a.skeleton_hash, b.skeleton_hash, "{shadowed_toml}");
        assert_eq!(a.fields, b.fields, "{shadowed_toml}");
        assert_eq!(
            a.spec.referenced_builtins(),
            b.spec.referenced_builtins(),
            "{shadowed_toml}"
        );
        assert_eq!(a.asset_scope, b.asset_scope, "{shadowed_toml}");
        assert_eq!(a.field_groups, b.field_groups, "{shadowed_toml}");
        assert_eq!(a.warmup_days, b.warmup_days, "{shadowed_toml}");
        assert_eq!(a.output_type, b.output_type, "{shadowed_toml}");
        let out_a = evaluate_on_panel(&a, &panel, &mask).unwrap().values;
        let out_b = evaluate_on_panel(&b, &panel, &mask).unwrap().values;
        assert_eq!(
            out_a.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            out_b.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            "{shadowed_toml}"
        );
    }
}
