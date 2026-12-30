use super::*;
use qsuite_core::{
    ActionKind, Board, CALENDAR_START_DATE, DailyBar, FutureDailyBar, RiskStatus, SecurityInfo,
    SettlementCycle, TradeStatus, cne5::SPEC_VERSION,
};
use qsuite_store::{Cne5Source, PartitionedTableManifest};

pub(in super::super) fn dates() -> [TradeDate; 4] {
    ["2023-12-28", "2023-12-29", "2024-01-02", "2024-01-03"].map(|s| s.parse().unwrap())
}

fn ids() -> [SecurityId; 4] {
    ["000300.SH", "510300.SH", "600000.SH", "600001.SH"].map(|s| s.parse().unwrap())
}

fn bar(security_id: SecurityId, trade_date: TradeDate, price: i32) -> DailyBar {
    DailyBar {
        security_id,
        trade_date,
        pre_close: price.into(),
        open: price.into(),
        high: price.into(),
        low: price.into(),
        close: price.into(),
        volume: 100,
        amount: (100 * price).into(),
        trade_status: TradeStatus::Trading,
        risk_status: RiskStatus::Normal,
        has_price_limit: false,
        limit_up: Decimal::ZERO,
        limit_down: Decimal::ZERO,
    }
}

fn publish_model(store: &DataStore, stocks: &[SecurityInfo]) {
    let [_, t, end, last] = dates();
    let [_, _, stock, _] = ids();
    store.publish_security_industry(&[]).unwrap();
    store.publish_financial_report(&[]).unwrap();
    store.publish_share_capital(&[]).unwrap();
    let mut manifest = store.publish_daily_basic(&BTreeMap::new()).unwrap();
    let mut session = store.begin_publish().unwrap();
    let exposure = |security_id, trade_date, residual: Option<f64>| Cne5ExposureRow {
        security_id,
        trade_date,
        styles: [0.; 10],
        sector_code: 801780,
        in_est_universe: true,
        est_weight: if residual.is_some() { 0.01 } else { 1. },
        specific_ret_c2c: residual,
        specific_ret_o2o: residual,
    };
    let sample: Vec<_> = stocks
        .iter()
        .map(|s| exposure(s.security_id, t, Some(0.09)))
        .collect();
    let factor = |ret_kind| Cne5FactorReturnRow {
        trade_date: t,
        ret_kind,
        country: 0.01,
        styles: [0.; 10],
        industries: [0.; 31],
        r2: 0.,
        adj_r2: 0.,
        sample_count: sample.len() as i32,
    };
    manifest.tables.cne5_exposure = Some(PartitionedTableManifest {
        row_count: sample.len() as u64 + 2,
        partitions: vec![
            session.stage_cne5_year(t.year(), &sample).unwrap(),
            session
                .stage_cne5_year(
                    end.year(),
                    &[exposure(stock, end, None), exposure(stock, last, None)],
                )
                .unwrap(),
        ],
        latest_trade_date: Some(last.to_string()),
    });
    manifest.tables.cne5_factor_return = Some(
        session
            .stage_cne5_returns(&[factor(Cne5ReturnKind::C2c), factor(Cne5ReturnKind::O2o)])
            .unwrap(),
    );
    manifest.tables.cne5_source = Some(Cne5Source {
        spec_version: SPEC_VERSION.into(),
        snapshot_digest: manifest.cne5_source_hash().unwrap(),
        years: BTreeMap::new(),
        openings: BTreeMap::new(),
    });
    for date in [t, end, last] {
        manifest
            .tables
            .cne5_digests
            .insert(date, std::array::from_fn(|_| "a".repeat(64)));
    }
    session.commit(manifest).unwrap();
    store.verify_cne5().unwrap();
}

pub(in super::super) fn fixture(root: &std::path::Path) -> DataStore {
    let store = DataStore::new(root);
    let [a, t, end, last] = dates();
    let [index, etf, stock, other] = ids();
    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, a, t, end, last]).unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    let mut securities = vec![
        SecurityInfo::index(index, "沪深300", a, None).unwrap(),
        SecurityInfo::etf(etf, "ETF", a, None, SettlementCycle::TPlus1).unwrap(),
    ];
    for code in 600000..600100 {
        let id = format!("{code}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, code.to_string(), a, None).unwrap());
    }
    store.publish_security_info(&securities).unwrap();
    let split = |ex_date, factor| CorporateAction {
        security_id: stock,
        ex_date,
        action_kind: ActionKind::Ordinary,
        cash_dividend_per_unit: Decimal::ZERO,
        share_multiplier: 2.into(),
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: Decimal::from(factor),
    };
    let suspended = DailyBar {
        trade_status: TradeStatus::Suspended,
        volume: 0,
        amount: Decimal::ZERO,
        ..bar(stock, last, 11)
    };
    store
        .publish_market_tables(
            &[split(a, 2_i32), split(end, 4)],
            &BTreeMap::from([
                (
                    t.year(),
                    vec![bar(etf, t, 10), bar(stock, a, 16), bar(stock, t, 20)],
                ),
                (
                    end.year(),
                    vec![bar(etf, end, 9), bar(stock, end, 11), suspended],
                ),
            ]),
            false,
        )
        .unwrap();
    store
        .publish_index_tables(
            &[IndexDailyBar::new(
                index,
                end,
                100.into(),
                100.into(),
                103.into(),
                99.into(),
                102.into(),
                20,
                2000.into(),
            )
            .unwrap()],
            &[],
        )
        .unwrap();
    let weight = |trade_date, security_id, n| IndexWeight {
        index_id: index,
        trade_date,
        security_id,
        weight: Decimal::new(n, 1),
    };
    store
        .publish_index_weight(&[
            weight(a, stock, 2),
            weight(a, other, 6),
            weight(t, stock, 0),
            weight(end, other, 5),
        ])
        .unwrap();
    publish_future(&store);
    let (_, before) = store.open_snapshot(None).unwrap();
    assert!(Snapshot::new(&before, last).is_err());
    publish_model(&store, &securities[2..]);
    assert!(Snapshot::new(&store, last).is_err());
    store.open_snapshot(None).unwrap().1
}

fn publish_future(store: &DataStore) {
    let [a, _, end, last] = dates();
    let contract_id = FutureContractId::parse("IF2401.CCFX").unwrap();
    let product = contract_id.product();
    store
        .publish_future_contract(&[FutureContract {
            contract_id,
            product,
            underlying_index: product.underlying_index(),
            name: "IF2401".into(),
            multiplier: 300,
            tick_size: product.default_tick_size(),
            list_date: a,
            delist_date: last,
            last_delivery_date: last,
        }])
        .unwrap();
    let bar = FutureDailyBar {
        contract_id,
        trade_date: end,
        pre_close: 3000.into(),
        pre_settle: 3001.into(),
        open: 3000.into(),
        high: 3050.into(),
        low: 2950.into(),
        close: 3010.into(),
        settle: 3020.into(),
        volume: 10,
        amount: 9000000.into(),
        open_interest: 7,
        limit_up: 3300.into(),
        limit_down: 2700.into(),
    };
    store
        .publish_future_daily_bar(&BTreeMap::from([(end.year(), vec![bar])]))
        .unwrap();
}

#[test]
fn observation_labels_and_settlement_prices_roll_on_different_days() {
    let root = tempfile::tempdir().unwrap();
    let store = fixture(root.path());
    let [a, t, end, last] = dates();
    let [_, etf, stock, _] = ids();
    let mut market = Snapshot::new(&store, last).unwrap();
    market.prepare(a, t).unwrap();
    assert!(market.exposure(stock).is_none());
    assert_eq!(
        market.close_return(stock).unwrap().to_bits(),
        0.25_f64.to_bits()
    );
    market.prepare(t, end).unwrap();
    assert_eq!(market.factors().unwrap().ret_kind, Cne5ReturnKind::C2c);
    let x = market.exposure(stock).unwrap();
    assert_eq!(x.trade_date, t);
    assert_eq!(x.specific_ret_c2c, Some(0.09));
    assert!(x.specific_ret_o2o.is_none());
    assert!(market.is_stock(stock).unwrap());
    assert!(!market.is_stock(etf).unwrap());
    assert_eq!(
        market.close_return(stock).unwrap().to_bits(),
        0.1_f64.to_bits()
    );
    assert_eq!(
        market.close_return(etf).unwrap().to_bits(),
        (-0.1_f64).to_bits()
    );
    assert_eq!(
        market.prices.carry.get().unwrap().as_ref().unwrap().len(),
        1
    );
    market.prepare(end, last).unwrap();
    assert!(market.prices.closes.get().is_some());
    assert!(market.factors().is_none());
    assert_eq!(market.exposure(stock).unwrap().trade_date, end);
    assert_eq!(
        market.close_return(stock).unwrap().to_bits(),
        0.0_f64.to_bits()
    );
    let error = market.close_return(etf).unwrap_err();
    assert!(error.contains("2024-01-03") && error.contains("510300.SH"));
    assert!(market.indices.get().is_none() && market.contracts.get().is_none());
}

#[test]
fn first_session_uses_previous_close_and_rejects_unavailable_dates() {
    let root = tempfile::tempdir().unwrap();
    let store = fixture(root.path());
    let [a, t, end, last] = dates();
    let [index, _, stock, _] = ids();
    let mut market = Snapshot::new(&store, end).unwrap();
    assert!(market.close_return(stock).is_err());
    market.prepare(t, end).unwrap();
    assert_eq!(
        market.close_return(stock).unwrap().to_bits(),
        0.1_f64.to_bits()
    );
    assert_eq!(
        market.index_return(index).unwrap().to_bits(),
        0.02_f64.to_bits()
    );
    assert!(market.is_stock(index).is_err());
    assert!(market.is_stock("600108.SH".parse().unwrap()).is_err());
    assert!(
        market
            .prepare(end, last)
            .unwrap_err()
            .contains("2024-01-03")
    );
    assert!(market.exposure(stock).is_none() && market.factors().is_none());
    assert!(market.index_return(index).is_err());
    assert!(market.prepare(a, end).is_err());
    assert!(market.prepare(t.next_day().unwrap(), end).is_err());
    assert!(market.prepare(end, t).is_err());
}

#[test]
fn basket_is_as_of_observation_and_contract_settles_on_end() {
    let root = tempfile::tempdir().unwrap();
    let store = fixture(root.path());
    let [a, t, end, last] = dates();
    let [index, _, stock, other] = ids();
    let contract = FutureContractId::parse("IF2401.CCFX").unwrap();
    let mut market = Snapshot::new(&store, last).unwrap();
    market.prepare(CALENDAR_START_DATE, a).unwrap();
    let error = market.weights(index).unwrap_err();
    assert!(error.contains("1990-12-19") && error.contains("000300.SH"));
    market.prepare(a, t).unwrap();
    assert!(market.future(contract).unwrap_err().contains("2023-12-29"));
    market.prepare(t, end).unwrap();
    assert_eq!(
        market.weights(index).unwrap(),
        &[(stock, 0.25), (other, 0.75)]
    );
    assert!(market.weights("000905.SH".parse().unwrap()).is_err());
    let (metadata, settle) = market.future(contract).unwrap();
    assert_eq!(metadata.underlying_index, Some(index));
    assert_eq!(settle, Decimal::from(3020));
    let error = market.future("IF2402.CCFX".parse().unwrap()).unwrap_err();
    assert!(error.contains("2023-12-29") && error.contains("IF2402.CCFX"));
    market.prepare(end, last).unwrap();
    assert_eq!(market.weights(index).unwrap(), &[(other, 1.)]);
    assert!(
        market
            .index_return(index)
            .unwrap_err()
            .contains("2024-01-03")
    );
    let error = market.future(contract).unwrap_err();
    assert!(error.contains("2024-01-03") && error.contains("IF2401.CCFX"));
}
