use std::collections::BTreeMap;

use chrono::Datelike;
use qsuite_core::*;
use qsuite_store::{DataStore, SnapshotTables};

pub const STOCKS: i32 = 100;

fn report(security_id: SecurityId, i: i64, year: i32) -> FinancialReport {
    let t = i64::from(year - 2019);
    let equity = 300 + i * 37 % 401;
    let debt = 140 + i * 23 % 271;
    let millions = |x: i64| Some(Decimal::from(x * 1_000_000));
    FinancialReport {
        security_id,
        end_date: TradeDate::from_ymd(year, 12, 31).unwrap(),
        ann_date: TradeDate::from_ymd(year + 1, 3, 31).unwrap(),
        update_flag: 0,
        comp_type: 1,
        revenue: millions(500 + i + t * (i * 19 % 121)),
        n_income_attr_p: millions(25 + i * 7 % 31 + t * (i % 9)),
        n_cashflow_act: millions(20 + i * 13 % 47),
        total_assets: millions(equity + debt),
        total_liab: millions(debt),
        equity_attr_p: millions(equity),
        total_cur_liab: millions(50 + i % 53),
        total_revenue: None,
        oper_cost: None,
        operate_profit: None,
        n_income: None,
        profit_dedt: None,
        rd_exp: None,
        total_cur_assets: None,
        money_cap: None,
        inventories: None,
        accounts_receiv: None,
        n_cashflow_inv_act: None,
        capex: None,
        roe: None,
        roe_dt: None,
        roa: None,
        grossprofit_margin: None,
    }
}

pub fn publish(store: &DataStore) {
    let listed = "2018-01-02".parse().unwrap();
    let start: TradeDate = "2021-11-01".parse().unwrap();
    let end: TradeDate = "2022-12-30".parse().unwrap();
    let mut dates = vec![CALENDAR_START_DATE];
    dates.extend(
        std::iter::successors(Some(start), |d| d.next_day().ok())
            .take_while(|d| *d <= end)
            .filter(|d| d.as_naive_date().weekday().number_from_monday() <= 5),
    );
    dates.extend([
        TradeDate::from_ymd(2023, 1, 3).unwrap(),
        TradeDate::from_ymd(2023, 1, 4).unwrap(),
    ]);
    let calendar = TradingCalendar::new(dates).unwrap();
    let mut securities = Vec::new();
    let mut industries = Vec::new();
    let mut shares = Vec::new();
    let mut reports = Vec::new();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut basics = BTreeMap::<_, Vec<_>>::new();
    // Fixed integer innovations keep the price paths reproducible and independent.
    let mut seed = 17_u32;
    let mut draw = || {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        i64::from(seed >> 8)
    };
    for i in 0..i64::from(STOCKS) {
        let security_id = format!("{}.SH", 600000 + i).parse().unwrap();
        securities
            .push(SecurityInfo::stock(security_id, Board::Main, "样本", listed, None).unwrap());
        let sector = if i % 2 == 0 { "银行" } else { "电子" };
        industries.push(SecurityIndustry {
            security_id,
            sector: sector.into(),
            industry: sector.into(),
            subindustry: sector.into(),
            in_date: listed,
            out_date: None,
        });
        shares.push(ShareCapital {
            security_id,
            change_date: listed,
            total_shares: (100 + i) * 1_000_000,
            circulating_shares: (60 + i * 11 % 40) * 1_000_000,
        });
        reports.extend((2019..=2021).map(|year| report(security_id, i, year)));
        let base = 1500 + i * 4;
        let mut last = base;
        for &trade_date in &calendar.dates()[1..] {
            let close = base + draw() % (30 + i % 29) - 25;
            let open = last + draw() % 21 - 10;
            bars.entry(trade_date.year()).or_default().push(DailyBar {
                security_id,
                trade_date,
                pre_close: Decimal::new(last, 2),
                open: Decimal::new(open, 2),
                close: Decimal::new(close, 2),
                low: Decimal::new(open.min(close), 2),
                high: Decimal::new(open.max(close), 2),
                volume: 100,
                amount: close.into(),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: true,
                limit_up: Decimal::new((last * 11 + 5) / 10, 2),
                limit_down: Decimal::new((last * 9 + 5) / 10, 2),
            });
            last = close;
            basics
                .entry(trade_date.year())
                .or_default()
                .push(DailyBasic {
                    security_id,
                    trade_date,
                    turnover_rate: Some(Decimal::new(50 + i * 17 % 137 + draw() % 50, 4)),
                    turnover_rate_f: None,
                    pe: None,
                    pe_ttm: None,
                    pb: None,
                    ps: None,
                    ps_ttm: None,
                    dv_ratio: None,
                    dv_ttm: None,
                    free_share: None,
                });
        }
    }
    let mut manifest = store.publish_trading_calendar(&calendar).unwrap();
    let mut session = store.begin_publish().unwrap();
    store
        .stage_snapshot_into(
            &mut session,
            &mut manifest,
            SnapshotTables {
                calendar: &calendar,
                securities: &securities,
                industry: Some(&industries),
                actions: &[],
                index: None,
                bars_by_year: &bars,
            },
            Some(&shares),
            None,
            true,
            |_| {},
        )
        .unwrap();
    DataStore::stage_daily_basic(&mut session, &mut manifest, &calendar, &securities, &basics)
        .unwrap();
    DataStore::stage_financial_report(
        &mut session,
        &mut manifest,
        &calendar,
        &securities,
        &reports,
    )
    .unwrap();
    session.commit(manifest).unwrap();
}
