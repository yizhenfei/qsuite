use super::fixture;
use qsuite_core::{Decimal, RiskStatus, TradeDate, TradeStatus, cne5::Cne5ReturnKind};
use qsuite_risk_cne5::precompute::{Builder, Day, Events};
use qsuite_store::DataStore;

fn replay(store: &DataStore, perturb: bool) -> (Day, Day) {
    let date: TradeDate = "2022-12-30".parse().unwrap();
    let next: TradeDate = "2023-01-03".parse().unwrap();
    let mut reports = store.read_financial_report().unwrap();
    if perturb {
        let mut amendment = reports[2].clone();
        amendment.ann_date = next;
        amendment.n_income_attr_p = Some(1_500_000_000.into());
        amendment.equity_attr_p = Some(123.into());
        reports.push(amendment);
    }
    let events = Events {
        securities: store.read_security_info().unwrap(),
        shares: store.read_share_capital().unwrap(),
        industries: store.read_security_industry().unwrap(),
        actions: store.read_corporate_action().unwrap(),
        reports,
    };
    let mut builder = Builder::new(date, events);
    let mut bars = store.read_daily_bar_range(2021, 2023).unwrap();
    let mut basics = store.read_daily_basic_range(2021, 2023).unwrap();
    if perturb {
        let b = bars.iter_mut().find(|b| b.trade_date == next).unwrap();
        b.close = b.limit_up;
        b.high = b.limit_up;
        b.open = b.limit_up;
        b.amount = 2_000_000.into();
        b.volume *= 50;
        basics
            .iter_mut()
            .find(|b| b.trade_date == next)
            .unwrap()
            .turnover_rate = Some(Decimal::ONE);
    }
    bars.sort_by_key(|b| b.trade_date);
    basics.sort_by_key(|b| b.trade_date);
    let mut first = None;
    for (prices, data) in bars
        .chunk_by(|a, b| a.trade_date == b.trade_date)
        .zip(basics.chunk_by(|a, b| a.trade_date == b.trade_date))
    {
        let current = prices[0].trade_date;
        if let Some(day) = builder.observe(current, prices, data).unwrap() {
            first = Some(day);
        }
    }
    let last: TradeDate = "2023-01-04".parse().unwrap();
    assert!(builder.observe(last, &[], &[]).is_err());
    (first.unwrap(), builder.settle().unwrap())
}

#[test]
fn next_session_amendments_and_quotes_change_labels_but_never_observation_fields() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    fixture::publish(&store);
    let (day, following) = replay(&store, false);
    let (changed, revised) = replay(&store, true);
    assert_eq!(day.rows.len(), fixture::STOCKS as usize);
    for (a, b) in day.rows.iter().zip(&changed.rows) {
        assert_eq!(a.security_id, b.security_id);
        assert_eq!(a.styles.map(f32::to_bits), b.styles.map(f32::to_bits));
        assert_eq!(a.sector_code, b.sector_code);
        assert_eq!(a.in_est_universe, b.in_est_universe);
        assert_eq!(a.est_weight.to_bits(), b.est_weight.to_bits());
    }
    assert_ne!(
        day.rows[0].specific_ret_c2c,
        changed.rows[0].specific_ret_c2c
    );
    assert_ne!(following.rows[0].styles, revised.rows[0].styles);
    assert_eq!(day.returns.len(), 2);
    assert_eq!(changed.returns.len(), 1);
    assert_eq!(changed.returns[0].ret_kind, Cne5ReturnKind::C2c);
    assert_eq!(
        changed.skipped,
        vec![(Cne5ReturnKind::O2o, "insufficient samples")]
    );
    assert!(changed.rows.iter().all(|r| r.specific_ret_o2o.is_none()));
}

#[test]
fn nontradable_st_and_unmapped_stocks_keep_rows_without_estimation_weight() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    fixture::publish(&store);
    let mut industries = store.read_security_industry().unwrap();
    let date: TradeDate = "2022-12-30".parse().unwrap();
    industries[4].out_date = Some(date);
    let mut securities = store.read_security_info().unwrap();
    securities[5].list_date = date;
    securities[6].delist_date = Some(date);
    let events = Events {
        securities,
        industries,
        shares: store.read_share_capital().unwrap(),
        reports: vec![],
        actions: vec![],
    };
    let mut bars = store.read_daily_bar_year(2022).unwrap();
    bars.retain(|b| b.trade_date == date);
    bars[0].risk_status = RiskStatus::St;
    bars[1].risk_status = RiskStatus::Delisting;
    bars[2].volume = 0;
    bars[3].trade_status = TradeStatus::Suspended;
    bars[3].volume = 0;
    let mut builder = Builder::new(date, events);
    assert!(builder.observe(date, &bars, &[]).unwrap().is_none());
    let day = builder.settle().unwrap();
    assert_eq!(day.rows.len(), 99);
    assert_eq!(day.rows[4].sector_code, 0);
    assert_eq!(day.rows[6].security_id, bars[7].security_id);
    assert!(day.rows[..6].iter().all(|r| !r.in_est_universe
        && r.est_weight.to_bits() == 0
        && r.styles.iter().all(|v| v.is_finite())));
    assert!(
        day.rows[6..]
            .iter()
            .all(|r| r.in_est_universe && r.est_weight > 0.0)
    );
}
