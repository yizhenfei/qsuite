use super::*;
use qsuite_core::*;
use qsuite_store::DataStore;

fn formula(expr: &str) -> FactorSpec {
    FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap()
}

#[test]
fn reject_incompatible_units_shapes_and_windows() {
    // A valid, independent output prevents final-output validation from hiding
    // a missed error in the expression under test.
    for expr in [
        "adj_close + adj_volume",
        "(limit_up-adj_close)/pre_close",
        "cs_rank(adj_close)",
        "adj_close+1.0",
        "adj_close+0",
        "log1p(amount)",
        "1/adj_close",
        "ts_mean(adj_close,0)",
        "ts_mean(adj_close,253)",
        "ts_mean(adj_close,2.0)",
        "ts_mean(1,2)",
        "cs_rank(bench_amount)",
        "where(is_st,is_st,is_st)",
        "ts_corr(adj_close,1,3)",
        "clip(list_days,2,-1)",
    ] {
        let spec =
            FactorSpec::parse_toml(&format!("[steps]\nbad='{expr}'\noutput='list_days'")).unwrap();
        assert!(
            matches!(check_factor(&spec),Err(FactorError::TypeError{step,..}) if step=="bad"),
            "{expr}"
        );
    }
    for expr in ["adj_close", "ts_ret(bench_close,1)", "is_st"] {
        assert!(check_factor(&formula(expr)).is_err(), "{expr}");
    }
    assert!(check_factor(&formula("where(adj_close > -0.0,adj_close,0)/adj_close")).is_ok());
}
#[test]
fn canonical_hash_and_parameter_warmup() {
    let spec=FactorSpec::parse_toml("[params]\nw=20\n[steps]\nunused='ts_mean(adj_volume,252)'\na='ts_mean(adj_volume,w)'\noutput='ts_decay_linear(adj_volume/a,w) + -0.0'").unwrap();
    let renamed=FactorSpec::parse_toml("[steps] # comment\nb='ts_mean(adj_volume, 20)'\noutput='ts_decay_linear(adj_volume / b,20)+0.0'").unwrap();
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

struct FixtureDir(std::path::PathBuf);
impl Drop for FixtureDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
#[test]
fn market_panel_and_point_in_time_returns() {
    let dir = FixtureDir(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "fixture-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )),
    );
    std::fs::create_dir(&dir.0).unwrap();
    let store = DataStore::new(&dir.0);
    let dates: Vec<_> = [19, 20, 21, 24, 25, 26]
        .map(|d| TradeDate::from_ymd(1990, 12, d).unwrap())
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
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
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
        [18, 20, 11, 10, 9, 10],
        [20, 20, 20, 20, 20, 20],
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
            let volume = if suspended { 0 } else { 100 };
            bars.push(DailyBar {
                security_id: id,
                trade_date: date,
                pre_close: pre.into(),
                open: close.into(),
                high: close.into(),
                low: close.into(),
                close: close.into(),
                amount: (volume * i64::from(close)).into(),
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
                10.into(),
                10.into(),
                10.into(),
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
        .publish_market_tables(&actions, &[(1990, bars)].into(), true)
        .unwrap();
    let p = MarketPanel::load(&store, dates[1], dates[5], 20, None).unwrap();
    assert_eq!(p.eval_start_idx, 1);
    assert_eq!(p.securities.len(), 3);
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
    let output = evaluate_factor(
        &store,
        &formula("ts_ret(adj_close,1)"),
        dates[0],
        dates[5],
        None,
    )
    .unwrap();
    assert_eq!(output.dates, dates);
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
