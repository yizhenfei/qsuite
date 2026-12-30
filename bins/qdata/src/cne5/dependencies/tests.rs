use super::*;
use qsuite_core::*;

#[path = "../../../tests/cne5/fixture.rs"]
mod fixture;

#[test]
fn event_dates_and_daily_fields_are_independent() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let store = DataStore::new(dir.path());
    fixture::publish(&store);
    let m = store.read_manifest()?;
    let dates = ["2022-12-30", "2023-01-03", "2023-01-04"].map(|d| d.parse().unwrap());
    let [fri, tue, wed] = dates;
    let mut events = Events {
        securities: store.read_security_info()?,
        industries: store.read_security_industry()?,
        shares: store.read_share_capital()?,
        reports: store.read_financial_report()?,
        actions: vec![],
    };
    let full = |events: &Events| build(&store, &m, events, &dates, 2022).unwrap();
    let initial = full(&events);
    events.securities[0].delist_date = Some(wed);
    events.industries[0].out_date = Some(wed);
    events.actions.push(CorporateAction {
        security_id: events.securities[0].security_id,
        ex_date: wed,
        action_kind: ActionKind::Ordinary,
        cash_dividend_per_unit: Decimal::ONE,
        share_multiplier: Decimal::ONE,
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: Decimal::new(11, 1),
    });
    let closed = full(&events);
    assert_eq!(closed[&fri], initial[&fri]);
    assert_eq!(closed[&tue], initial[&tue]);
    assert_ne!(closed[&wed], initial[&wed]);
    assert_eq!(
        build(&store, &m, &events, &dates[..2], 2022)?,
        BTreeMap::from([(fri, initial[&fri].clone()), (tue, initial[&tue].clone())])
    );

    let mut report = events.reports[0].clone();
    report.ann_date = fri.next_day()?;
    events.reports.push(report);
    let announced = full(&events);
    assert_ne!(announced[&tue], closed[&tue]);
    events.reports.last_mut().unwrap().grossprofit_margin = Some(Decimal::ZERO);
    let revised = full(&events);
    assert_eq!(revised[&fri], closed[&fri]);
    assert_ne!(revised[&tue], announced[&tue]);
    assert_eq!(revised[&wed], closed[&wed]);
    assert_eq!(
        build(&store, &m, &events, &dates, 2023)?,
        revised.clone().split_off(&tue)
    );
    assert!(build(&store, &m, &events, &dates, 2024)?.is_empty());

    let mut bars = [store.read_daily_bar_year(2023)?.remove(0)];
    let mut basic = [store.read_daily_basic_year(2023)?.remove(0)];
    let value = daily(&bars, &basic);
    assert_eq!(value.len(), 64);
    assert!(
        value
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    bars[0].risk_status = RiskStatus::St;
    let st = daily(&bars, &basic);
    assert_ne!(value, st);
    basic[0].ps_ttm = Some(Decimal::ZERO);
    assert_ne!(st, daily(&bars, &basic));
    Ok(())
}

#[test]
fn optional_changes_respect_announcements_and_skip_frozen_partitions() -> Result<(), Box<dyn Error>>
{
    let dir = tempfile::tempdir()?;
    let store = DataStore::new(dir.path());
    let dates = ["2022-12-30", "2023-01-03", "2023-01-04"].map(|d| d.parse().unwrap());
    let [fri, tue, wed] = dates;
    store.publish_trading_calendar(&TradingCalendar::new(vec![
        CALENDAR_START_DATE,
        fri,
        tue,
        wed,
    ])?)?;
    let security_id = "600000.SH".parse()?;
    let events = Events {
        securities: vec![SecurityInfo::stock(
            security_id,
            Board::Main,
            "样本",
            fri,
            None,
        )?],
        industries: vec![],
        actions: vec![],
        reports: vec![],
        shares: vec![],
    };
    let m = store.publish_security_info(&events.securities)?;
    let full = |m: &Manifest| build(&store, m, &events, &dates, 2022).unwrap();
    let none = full(&m);
    let announced = store.publish_share_float(&[ShareFloat {
        security_id,
        ann_date: fri.next_day()?,
        float_date: wed,
        float_share: 123,
        float_ratio: Some(Decimal::new(1, 2)),
    }])?;
    let floats = full(&announced);
    assert_ne!(announced.cne5_input_source(), m.cne5_input_source());
    assert_eq!(floats[&fri], none[&fri]);
    assert_ne!(floats[&tue], none[&tue]);
    assert_eq!(floats[&wed], none[&wed]);

    let flow = |trade_date| MoneyFlow {
        security_id,
        trade_date,
        buy_sm_vol: 1,
        sell_sm_vol: 0,
        buy_md_vol: 0,
        sell_md_vol: 0,
        buy_lg_vol: 0,
        sell_lg_vol: 0,
        buy_elg_vol: 0,
        sell_elg_vol: 0,
        buy_sm_amount: Decimal::ONE,
        sell_sm_amount: Decimal::ZERO,
        buy_md_amount: Decimal::ZERO,
        sell_md_amount: Decimal::ZERO,
        buy_lg_amount: Decimal::ZERO,
        sell_lg_amount: Decimal::ZERO,
        buy_elg_amount: Decimal::ZERO,
        sell_elg_amount: Decimal::ZERO,
        net_mf_vol: 1,
        net_mf_amount: Decimal::ONE,
    };
    let m = store.publish_money_flow(&[(2022, vec![flow(fri)]), (2023, vec![flow(wed)])].into())?;
    let mut all = full(&m);
    assert_ne!(all[&fri], floats[&fri]);
    assert_eq!(all[&tue], floats[&tue]);
    assert_ne!(all[&wed], floats[&wed]);
    let mut changed = m.clone();
    let old = &mut changed.tables.money_flow.as_mut().unwrap().partitions[0];
    std::fs::remove_file(dir.path().join(&old.path))?;
    old.path = "moved".into();
    assert_eq!(changed.cne5_input_source(), m.cne5_input_source());
    changed.tables.money_flow.as_mut().unwrap().partitions[0].sha256 = "0".repeat(64);
    assert_ne!(changed.cne5_input_source(), m.cne5_input_source());
    assert_eq!(
        build(&store, &m, &events, &dates, 2023)?,
        all.split_off(&tue)
    );
    assert!(build(&store, &m, &events, &dates, 2022).is_err());
    Ok(())
}

#[test]
fn membership_and_ownership_exits_do_not_rewrite_entries() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let store = DataStore::new(dir.path());
    let dates = ["2023-01-03", "2023-01-04", "2023-01-05"].map(|d| d.parse().unwrap());
    let [start, middle, end] = dates;
    store.publish_trading_calendar(&TradingCalendar::new(vec![
        CALENDAR_START_DATE,
        start,
        middle,
        end,
    ])?)?;
    let security_id = "600000.SH".parse()?;
    let index = "000300.SH".parse()?;
    let events = Events {
        securities: vec![
            SecurityInfo::index(index, "沪深300", start, None)?,
            SecurityInfo::stock(security_id, Board::Main, "样本", start, None)?,
        ],
        industries: vec![],
        actions: vec![],
        reports: vec![],
        shares: vec![],
    };
    store.publish_security_info(&events.securities)?;
    let inputs = |out, volume| -> Result<_, Box<dyn Error>> {
        let p = Decimal::ONE;
        store.publish_index_tables(
            &[IndexDailyBar::new(index, middle, p, p, p, p, p, volume, p)?],
            &[IndexConstituent::new(index, security_id, start, out)?],
        )?;
        let m = store.publish_security_ownership(&[SecurityOwnership {
            security_id,
            in_date: start,
            out_date: out,
            ownership_type: OwnershipType::Private,
            controller_name: "甲".into(),
        }])?;
        Ok((
            m.cne5_input_source(),
            build(&store, &m, &events, &dates, 2023)?,
        ))
    };
    let (source, initial) = inputs(None, 10)?;
    let (new_source, closed) = inputs(Some(end), 10)?;
    assert_ne!(source, new_source);
    assert_eq!(initial[&start], closed[&start]);
    assert_eq!(initial[&middle], closed[&middle]);
    assert_ne!(initial[&end], closed[&end]);
    let (_, revised) = inputs(Some(end), 11)?;
    assert_ne!(closed[&middle], revised[&middle]);
    assert_eq!(closed[&end], revised[&end]);
    Ok(())
}
