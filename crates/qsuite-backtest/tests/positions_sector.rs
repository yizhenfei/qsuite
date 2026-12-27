use qsuite_backtest::{
    BacktestConfig, BacktestEngine, MarketView, SubPortfolioConfig, SubPortfolioKind,
};
use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, FeeType, FutureContract, FutureDailyBar,
    FutureDominant, RiskStatus, SecurityId, SecurityIndustry, SecurityInfo, SettlementCycle,
    TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{
    BarOpenContext, BaseContext, NoParams, OrderRequest, OrderType, PositionSide, Qty, Strategy,
    StrategyMeta, StrategyResult, Symbol, TradingContext,
};
use rust_decimal::prelude::ToPrimitive;
use std::collections::{BTreeMap, HashMap};

fn d(s: &str) -> Decimal {
    s.parse().unwrap()
}

fn day(s: &str) -> TradeDate {
    s.parse().unwrap()
}

fn bar(id: SecurityId, trade_date: TradeDate, close: &str) -> DailyBar {
    let px = d(close);
    DailyBar {
        security_id: id,
        trade_date,
        open: px,
        high: px,
        low: px,
        close: px,
        pre_close: px,
        volume: 1_000_000,
        amount: px * Decimal::from(1_000_000),
        has_price_limit: false,
        limit_up: Decimal::ZERO,
        limit_down: Decimal::ZERO,
        trade_status: TradeStatus::Trading,
        risk_status: RiskStatus::Normal,
    }
}

/// Minimal RFC-4180 single-line CSV parser for test assertions.
fn parse_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut chars = line.chars().peekable();
    let mut in_quotes = false;
    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    current.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                current.push(ch);
            }
        } else if ch == '"' && current.is_empty() {
            in_quotes = true;
        } else if ch == ',' {
            fields.push(std::mem::take(&mut current));
        } else {
            current.push(ch);
        }
    }
    assert!(!in_quotes, "unterminated CSV quote in line: {line}");
    fields.push(current);
    fields
}

struct BuyPortfolio {
    orders: Vec<(Symbol, i64)>,
    short_future: Option<Symbol>,
}

impl Strategy for BuyPortfolio {
    type Params = NoParams;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "pit-sector-test".into(),
            version: "1".into(),
            description: String::new(),
        }
    }

    fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        if ctx.trade_day_index() == 0 {
            for &(sym, qty) in &self.orders {
                ctx.order_target_qty(sym, Qty::shares(qty), OrderType::Market)?;
            }
            if let Some(fut) = self.short_future {
                ctx.submit_order_in(
                    1,
                    &OrderRequest::future_open(fut, PositionSide::Short, 1, OrderType::Market),
                )?;
            }
        }
        Ok(())
    }
}

struct HoldCash;

impl Strategy for HoldCash {
    type Params = NoParams;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "hold-cash".into(),
            version: "1".into(),
            description: String::new(),
        }
    }
}

#[test]
fn positions_csv_matches_pit_sector_switches_missing_rows_futures_and_holdings_attribution() {
    let days = [
        day("2024-01-02"),
        day("2024-01-03"),
        day("2024-01-04"),
        day("2024-01-05"),
    ];
    let stock_switch: SecurityId = "600000.SH".parse().unwrap();
    let stock_missing: SecurityId = "600001.SH".parse().unwrap();
    let stock_gap: SecurityId = "000001.SZ".parse().unwrap();
    let etf: SecurityId = "510300.SH".parse().unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path());
    let mut cal_days = vec![CALENDAR_START_DATE];
    cal_days.extend_from_slice(&days);
    store
        .publish_trading_calendar(&TradingCalendar::new(cal_days).unwrap())
        .unwrap();

    let mut securities = vec![
        SecurityInfo::stock(stock_switch, Board::Main, "Switch", days[0], None).unwrap(),
        SecurityInfo::stock(stock_missing, Board::Main, "Missing", days[0], None).unwrap(),
        SecurityInfo::stock(stock_gap, Board::Main, "Gap", days[0], None).unwrap(),
        SecurityInfo::etf_with_fee_type(
            etf,
            "HS300ETF",
            days[0],
            None,
            SettlementCycle::TPlus0,
            FeeType::Etf,
        )
        .unwrap(),
    ];
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();

    let mut daily_bars = Vec::new();
    for &dt in &days {
        daily_bars.push(bar(stock_switch, dt, "10"));
        daily_bars.push(bar(stock_missing, dt, "20"));
        daily_bars.push(bar(stock_gap, dt, "30"));
        daily_bars.push(bar(etf, dt, "4"));
    }
    daily_bars.sort_by_key(|b| (b.security_id, b.trade_date));
    store
        .publish_market_tables(&[], &BTreeMap::from([(2024, daily_bars)]), true)
        .unwrap();

    // PIT industries:
    // - stock_switch: [d0, d2) -> 银行 (801780), [d2, None) -> 电子 (801080)
    // - stock_gap: [d0, d1) -> 医药生物 (801150), unassigned on d1, [d2, None) -> 计算机 (801750)
    // - stock_missing & etf: no industry rows
    let mut industries = vec![
        SecurityIndustry {
            security_id: stock_gap,
            in_date: days[0],
            out_date: Some(days[1]),
            sector: "医药生物".into(),
            industry: "化学制药".into(),
            subindustry: "化学制药".into(),
        },
        SecurityIndustry {
            security_id: stock_gap,
            in_date: days[2],
            out_date: None,
            sector: "计算机".into(),
            industry: "软件开发".into(),
            subindustry: "软件开发".into(),
        },
        SecurityIndustry {
            security_id: stock_switch,
            in_date: days[0],
            out_date: Some(days[2]),
            sector: "银行".into(),
            industry: "股份制银行".into(),
            subindustry: "股份制银行".into(),
        },
        SecurityIndustry {
            security_id: stock_switch,
            in_date: days[2],
            out_date: None,
            sector: "电子".into(),
            industry: "半导体".into(),
            subindustry: "半导体".into(),
        },
    ];
    industries.sort_by_key(|r| (r.security_id, r.in_date));
    store.publish_security_industry(&industries).unwrap();

    // Also publish an index future so we verify futures rows emit empty sector columns.
    let fut_id: qsuite_core::FutureContractId = "IF2403.CCFX".parse().unwrap();
    let delist_date = day("2024-03-15");
    let contract = FutureContract {
        contract_id: fut_id,
        product: fut_id.product(),
        underlying_index: fut_id.product().underlying_index(),
        name: "Test IF2403".into(),
        multiplier: fut_id.product().default_multiplier(),
        tick_size: fut_id.product().default_tick_size(),
        list_date: days[0],
        delist_date,
        last_delivery_date: delist_date,
    };
    let fut_bars: Vec<FutureDailyBar> = days
        .iter()
        .map(|&dt| FutureDailyBar {
            contract_id: fut_id,
            trade_date: dt,
            pre_close: d("3500"),
            pre_settle: d("3500"),
            open: d("3500"),
            high: d("3500"),
            low: d("3500"),
            close: d("3500"),
            settle: d("3500"),
            volume: 1000,
            amount: d("1050000000"),
            open_interest: 5000,
            limit_up: d("3850"),
            limit_down: d("3150"),
        })
        .collect();
    let dom: Vec<FutureDominant> = days
        .iter()
        .map(|&dt| FutureDominant {
            product: fut_id.product(),
            trade_date: dt,
            dominant_contract_id: fut_id,
        })
        .collect();
    store.publish_future_contract(&[contract]).unwrap();
    store
        .publish_future_daily_bar(&BTreeMap::from([(2024, fut_bars)]))
        .unwrap();
    store.publish_future_dominant(&dom).unwrap();

    let mut config = BacktestConfig::new(days[0], days[3]);
    config.benchmark = None;
    config.holdings_attribution = true;
    config.commission_rate = Decimal::ZERO;
    config.min_commission = Decimal::ZERO;
    config.etf_min_commission = Decimal::ZERO;
    config.transfer_fee_rate = Decimal::ZERO;
    config.slippage_bps = Decimal::ZERO;
    config.slippage_ticks = 0;
    config.subportfolios = vec![
        SubPortfolioConfig {
            kind: SubPortfolioKind::Stock,
            initial_cash: d("500000"),
        },
        SubPortfolioConfig {
            kind: SubPortfolioKind::IndexFutures,
            initial_cash: d("500000"),
        },
    ];

    let market = MarketView::load(&store, days[0], days[3], 0).unwrap();
    let mut strat = BuyPortfolio {
        orders: vec![
            (Symbol::from_str("600000.SH"), 1000), // mv = 10,000
            (Symbol::from_str("600001.SH"), 500),  // mv = 10,000
            (Symbol::from_str("000001.SZ"), 1000), // mv = 30,000
            (Symbol::from_str("510300.SH"), 2500), // mv = 10,000
        ],
        short_future: Some(Symbol::from_str("IF2403.CCFX")),
    };
    let mut csv_bytes = Vec::new();
    let result = BacktestEngine::run_with_outputs::<_, Vec<u8>>(
        market,
        config,
        &mut strat,
        &BTreeMap::new(),
        (None, Some(&mut csv_bytes)),
        None,
        None,
    )
    .unwrap();

    let csv = std::str::from_utf8(&csv_bytes).unwrap();
    let mut lines = csv.lines();
    assert_eq!(
        lines.next(),
        Some(
            "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name"
        )
    );

    let mut rows_by_day: BTreeMap<String, HashMap<String, Vec<String>>> = BTreeMap::new();
    for line in lines {
        let cols = parse_csv_line(line);
        assert_eq!(cols.len(), 10, "expected 10 columns in line: {line}");
        rows_by_day
            .entry(cols[0].clone())
            .or_default()
            .insert(cols[1].clone(), cols);
    }
    assert_eq!(rows_by_day.len(), 4);

    // 1. Check exact PIT sector switches, gaps, missing mappings, ETF, futures, and unchanged columns.
    let expected_sectors: &[(&str, &str, &str, &str)] = &[
        // d0 (2024-01-02)
        ("2024-01-02", "600000.SH", "801780", "银行"),
        ("2024-01-02", "000001.SZ", "801150", "医药生物"),
        ("2024-01-02", "600001.SH", "", ""),
        ("2024-01-02", "510300.SH", "", ""),
        ("2024-01-02", "IF2403.CCFX", "", ""),
        // d1 (2024-01-03): stock_gap enters unassigned gap, stock_switch still 银行
        ("2024-01-03", "600000.SH", "801780", "银行"),
        ("2024-01-03", "000001.SZ", "", ""),
        ("2024-01-03", "600001.SH", "", ""),
        ("2024-01-03", "510300.SH", "", ""),
        ("2024-01-03", "IF2403.CCFX", "", ""),
        // d2 (2024-01-04): stock_switch becomes 电子, stock_gap becomes 计算机
        ("2024-01-04", "600000.SH", "801080", "电子"),
        ("2024-01-04", "000001.SZ", "801750", "计算机"),
        ("2024-01-04", "600001.SH", "", ""),
        ("2024-01-04", "510300.SH", "", ""),
        ("2024-01-04", "IF2403.CCFX", "", ""),
        // d3 (2024-01-05): retains d2 assignments
        ("2024-01-05", "600000.SH", "801080", "电子"),
        ("2024-01-05", "000001.SZ", "801750", "计算机"),
        ("2024-01-05", "600001.SH", "", ""),
        ("2024-01-05", "510300.SH", "", ""),
        ("2024-01-05", "IF2403.CCFX", "", ""),
    ];
    for &(dt, sec, code, name) in expected_sectors {
        let cols = &rows_by_day[dt][sec];
        assert_eq!(cols[8], code, "sector_code mismatch for {sec} on {dt}");
        assert_eq!(cols[9], name, "sector_name mismatch for {sec} on {dt}");
    }

    // 2. Verify existing 8 columns remain 100% consistent with equity_curve.
    for eq in &result.equity_curve {
        let dt = eq.trade_date.to_string();
        let day_rows = &rows_by_day[&dt];
        assert_eq!(day_rows.len(), eq.position_count);
        let mut stock_mv = Decimal::ZERO;
        for (sym, cols) in day_rows {
            let mv = d(&cols[6]);
            let expected_weight = (mv / eq.total_equity)
                .round_dp_with_strategy(12, rust_decimal::RoundingStrategy::MidpointAwayFromZero);
            assert_eq!(d(&cols[7]), expected_weight);
            if sym != "IF2403.CCFX" {
                assert_eq!(d(&cols[2]) * d(&cols[5]), mv);
                stock_mv += mv;
            } else {
                assert_eq!(cols[2], "-1");
            }
        }
        assert_eq!(stock_mv, eq.market_value);
    }

    // 3. Recompute holdings_attribution sector metrics purely from positions.csv
    //    (excluding futures rows, matching Attribution::observe(&ctx.positions))
    //    and verify exact agreement with result.holdings_attribution.
    let attr = result
        .holdings_attribution
        .as_ref()
        .expect("holdings_attribution");
    let mut sum_coverage = Decimal::ZERO;
    let mut sum_top3 = Decimal::ZERO;
    let mut peak = Decimal::ZERO;
    let mut sum_counts = 0usize;
    let mut sector_days = 0usize;
    for day_rows in rows_by_day.values() {
        let mut total_stock_mv = Decimal::ZERO;
        let mut by_sector: BTreeMap<(&str, &str), Decimal> = BTreeMap::new();
        for (sym, cols) in day_rows {
            if sym == "IF2403.CCFX" {
                continue;
            }
            let mv = d(&cols[6]);
            total_stock_mv += mv;
            if !cols[9].is_empty() {
                assert!(
                    !cols[8].is_empty(),
                    "canonical sector {} should have code",
                    cols[9]
                );
                *by_sector
                    .entry((cols[8].as_str(), cols[9].as_str()))
                    .or_default() += mv;
            }
        }
        assert!(total_stock_mv > Decimal::ZERO);
        if !by_sector.is_empty() {
            sector_days += 1;
            sum_counts += by_sector.len();
            let mut vals: Vec<Decimal> = by_sector.into_values().collect();
            vals.sort_by(|a, b| b.cmp(a));
            let covered: Decimal = vals.iter().copied().sum();
            sum_coverage += covered / total_stock_mv;
            peak = peak.max(vals[0] / total_stock_mv);
            let top3: Decimal = vals.iter().take(3).copied().sum();
            sum_top3 += top3 / total_stock_mv;
        }
    }
    let eps = 1e-12;
    assert_eq!(attr.invested_days, 4);
    assert!(
        (attr.sector_coverage.unwrap() - (sum_coverage / Decimal::from(4)).to_f64().unwrap()).abs()
            < eps
    );
    assert!(
        (attr.mean_top3_sector_weight.unwrap()
            - (sum_top3 / Decimal::from(sector_days)).to_f64().unwrap())
        .abs()
            < eps
    );
    assert!((attr.peak_sector_weight.unwrap() - peak.to_f64().unwrap()).abs() < eps);
    assert!(
        (attr.mean_sector_count.unwrap() - (sum_counts as f64 / sector_days as f64)).abs() < eps
    );
}

#[test]
fn positions_csv_escapes_special_sector_names_and_handles_empty_positions() {
    let days = [day("2024-01-02"), day("2024-01-03")];
    let stock: SecurityId = "600000.SH".parse().unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path());
    let mut cal_days = vec![CALENDAR_START_DATE];
    cal_days.extend_from_slice(&days);
    store
        .publish_trading_calendar(&TradingCalendar::new(cal_days).unwrap())
        .unwrap();
    store
        .publish_security_info(&[
            SecurityInfo::stock(stock, Board::Main, "Special", days[0], None).unwrap(),
        ])
        .unwrap();
    store
        .publish_market_tables(
            &[],
            &BTreeMap::from([(
                2024,
                vec![bar(stock, days[0], "10"), bar(stock, days[1], "10")],
            )]),
            true,
        )
        .unwrap();
    // Non-canonical sector name containing CSV comma and quote.
    store
        .publish_security_industry(&[SecurityIndustry {
            security_id: stock,
            in_date: days[0],
            out_date: None,
            sector: "测试,行业\"A\"".into(),
            industry: "子类".into(),
            subindustry: "子类".into(),
        }])
        .unwrap();

    let mut cfg = BacktestConfig::new(days[0], days[1]);
    cfg.benchmark = None;
    let market = MarketView::load(&store, days[0], days[1], 0).unwrap();
    let mut csv_bytes = Vec::new();
    BacktestEngine::run_with_outputs::<_, Vec<u8>>(
        market,
        cfg.clone(),
        &mut BuyPortfolio {
            orders: vec![(Symbol::from_str("600000.SH"), 100)],
            short_future: None,
        },
        &BTreeMap::new(),
        (None, Some(&mut csv_bytes)),
        None,
        None,
    )
    .unwrap();
    let csv = std::str::from_utf8(&csv_bytes).unwrap();
    let lines: Vec<_> = csv.lines().collect();
    assert_eq!(lines.len(), 3);
    let cols = parse_csv_line(lines[1]);
    assert_eq!(cols.len(), 10);
    assert_eq!(cols[8], "");
    assert_eq!(cols[9], "测试,行业\"A\"");
    assert!(lines[1].ends_with(",\"测试,行业\"\"A\"\"\""));

    // Empty positions run produces header-only 10-column CSV.
    let market_empty = MarketView::load(&store, days[0], days[1], 0).unwrap();
    let mut empty_csv = Vec::new();
    BacktestEngine::run_with_outputs::<_, Vec<u8>>(
        market_empty,
        cfg,
        &mut HoldCash,
        &BTreeMap::new(),
        (None, Some(&mut empty_csv)),
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        std::str::from_utf8(&empty_csv).unwrap(),
        "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name\n"
    );
}

#[test]
fn corrupt_registered_security_industry_fails_market_view_load_explicitly() {
    let days = [day("2024-01-02"), day("2024-01-03")];
    let stock: SecurityId = "600000.SH".parse().unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path());
    let mut cal_days = vec![CALENDAR_START_DATE];
    cal_days.extend_from_slice(&days);
    store
        .publish_trading_calendar(&TradingCalendar::new(cal_days).unwrap())
        .unwrap();
    store
        .publish_security_info(&[
            SecurityInfo::stock(stock, Board::Main, "Bank", days[0], None).unwrap(),
        ])
        .unwrap();
    store
        .publish_market_tables(
            &[],
            &BTreeMap::from([(
                2024,
                vec![bar(stock, days[0], "10"), bar(stock, days[1], "10")],
            )]),
            true,
        )
        .unwrap();
    store
        .publish_security_industry(&[SecurityIndustry {
            security_id: stock,
            in_date: days[0],
            out_date: None,
            sector: "银行".into(),
            industry: "股份制银行".into(),
            subindustry: "股份制银行".into(),
        }])
        .unwrap();

    let manifest = store.read_manifest().unwrap();
    let ind_rel = manifest.tables.security_industry.unwrap().path;
    let ind_path = tmp.path().join(ind_rel);

    // 1. Corrupt registered parquet file -> MarketView::load must error explicitly.
    std::fs::write(&ind_path, b"corrupt-parquet-bytes").unwrap();
    let err = MarketView::load(&store, days[0], days[1], 0)
        .err()
        .expect("expected MarketView::load error on corrupt security_industry");
    assert!(
        err.to_string().contains("security_industry")
            || err.to_string().contains("integrity")
            || err.to_string().contains("mismatch")
            || err.to_string().contains("size"),
        "unexpected error for corrupt security_industry: {err}"
    );

    // 2. Delete registered parquet file -> MarketView::load must error explicitly.
    std::fs::remove_file(&ind_path).unwrap();
    assert!(MarketView::load(&store, days[0], days[1], 0).is_err());
}
