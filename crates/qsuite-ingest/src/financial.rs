use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;

use chrono::Utc;
use qsuite_core::{Decimal, FinancialReport, PRICE_SCALE, RATIO_SCALE, SecurityId, TradeDate};
use qsuite_store::{DataStore, Manifest};
use serde_json::{Map, Value, json};

use crate::tushare::{
    FetchOptions, FetchProgress, TushareClient, compact_date, completed, read_pages,
};
use crate::tushare_build::{Row, Warnings, securities};
use crate::{AuditEvent, AuditLog, IngestError, RawCache};

const QUARTERS: [(u8, u8); 4] = [(3, 31), (6, 30), (9, 30), (12, 31)];
const ENDPOINTS: [(&str, &str); 4] = [
    (
        "income_vip",
        "ts_code,end_date,ann_date,f_ann_date,update_flag,comp_type,total_revenue,revenue,oper_cost,operate_profit,n_income,n_income_attr_p,rd_exp",
    ),
    (
        "balancesheet_vip",
        "ts_code,end_date,ann_date,f_ann_date,update_flag,comp_type,total_assets,total_liab,total_hldr_eqy_exc_min_int,total_cur_assets,total_cur_liab,money_cap,inventories,accounts_receiv",
    ),
    (
        "cashflow_vip",
        "ts_code,end_date,ann_date,f_ann_date,update_flag,comp_type,n_cashflow_act,n_cashflow_inv_act,c_pay_acq_const_fiolta",
    ),
    (
        "fina_indicator_vip",
        "ts_code,end_date,ann_date,update_flag,profit_dedt,roe,roe_dt,roa,grossprofit_margin",
    ),
];
const INDICATOR: usize = 3;

fn periods(cutoff: TradeDate) -> impl Iterator<Item = TradeDate> {
    (2004..=cutoff.year())
        .flat_map(|year| {
            QUARTERS.map(|(month, day)| TradeDate::from_ymd(year, month, day).unwrap())
        })
        .take_while(move |&date| date <= cutoff)
}

fn key(endpoint: &str, date: TradeDate) -> String {
    format!("{endpoint}/{}", compact_date(date))
}

pub fn fetch(
    client: &mut TushareClient,
    cache: &RawCache,
    options: FetchOptions,
    mut progress: impl FnMut(FetchProgress),
) -> Result<(), IngestError> {
    let FetchOptions { cutoff, force, .. } = options;
    let periods: Vec<_> = periods(cutoff).collect();
    let mut total_rows = 0;
    for (idx, &period) in periods.iter().enumerate() {
        let frozen = !force
            && idx + 6 < periods.len()
            && cutoff.days_since_epoch() - period.days_since_epoch() > 540;
        for (table, &(api, fields)) in ENDPOINTS.iter().enumerate() {
            let key = key(api, period);
            if frozen && let Some(done) = completed(cache, &key)? {
                total_rows += done.total_rows;
                continue;
            }
            let mut params = Map::from_iter([("period".into(), json!(compact_date(period)))]);
            if table != INDICATOR {
                params.insert("report_type".into(), json!("1"));
            }
            total_rows += client
                .fetch_key(cache, &key, api, fields, params, true)?
                .total_rows;
        }
        progress(FetchProgress {
            done: idx + 1,
            total: periods.len(),
            date: period,
            interval_ms: client.interval_ms(),
            total_rows,
        });
    }
    Ok(())
}

pub fn stage(
    store: &DataStore,
    session: &mut qsuite_store::PublishSession<'_>,
    manifest: &mut Manifest,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<(), IngestError> {
    let (calendar, refs) = session.table_references(manifest)?;
    let rows = prepare(
        &RawCache::new(store.raw_dir()),
        &securities(&refs, false),
        cutoff.min(manifest.latest_trade_date()?),
        audit,
    )?;
    DataStore::stage_financial_report(session, manifest, &calendar, &refs, &rows)?;
    Ok(())
}

pub fn build(
    store: &DataStore,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<Manifest, IngestError> {
    let mut session = store.begin_publish()?;
    let mut manifest = store.read_manifest()?;
    stage(store, &mut session, &mut manifest, cutoff, audit)?;
    manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    Ok(session.commit(manifest)?)
}

struct Filing {
    fields: Rc<[String]>,
    values: Vec<Value>,
    ann_date: Option<TradeDate>,
}

impl Filing {
    fn row(&self) -> Row<'_> {
        Row {
            fields: &self.fields,
            values: &self.values,
        }
    }
}

fn prepare(
    cache: &RawCache,
    allowed: &HashSet<SecurityId>,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<Vec<FinancialReport>, IngestError> {
    let mut reports = BTreeMap::new();
    for period in periods(cutoff) {
        let mut filings: BTreeMap<(SecurityId, i32), [Option<Filing>; 4]> = BTreeMap::new();
        let mut completed_tables = 0;
        for (table, &(api, _)) in ENDPOINTS.iter().enumerate() {
            let present = read_pages(cache, &key(api, period), |page| {
                let fields: Rc<[String]> = Rc::from(page.fields);
                for values in page.items {
                    let row = Row {
                        fields: &fields,
                        values: &values,
                    };
                    let Some(id) = row.security_id().filter(|id| allowed.contains(id)) else {
                        continue;
                    };
                    if row.date("end_date") != Some(period)
                        || (table != INDICATOR
                            && row.int("report_type").is_some_and(|kind| kind != 1))
                    {
                        continue;
                    }
                    let flag = i32::from(row.int("update_flag") == Some(1));
                    let ann_date = row
                        .date("f_ann_date")
                        .filter(|&date| date >= period)
                        .or_else(|| row.date("ann_date").filter(|&date| date >= period));
                    let slot = &mut filings.entry((id, flag)).or_default()[table];
                    if slot
                        .as_ref()
                        .is_none_or(|filing| ann_date >= filing.ann_date)
                    {
                        *slot = Some(Filing {
                            fields: Rc::clone(&fields),
                            values,
                            ann_date,
                        });
                    }
                }
                Ok(())
            })?;
            completed_tables += usize::from(present);
        }
        if completed_tables != ENDPOINTS.len() {
            if completed_tables != 0 {
                audit.record(AuditEvent::SpecialRuleApplied {
                    entity: "financial_report".into(),
                    key: period.to_string(),
                    rule: "incomplete_period".into(),
                    detail: format!("{completed_tables}/{} completed endpoints", ENDPOINTS.len()),
                })?;
            }
            continue;
        }
        for (&(id, flag), current) in &filings {
            let alternate = filings.get(&(id, 1 - flag));
            if !has_statements(current) && alternate.is_some_and(has_statements) {
                continue;
            }
            let mut effective_date = current
                .iter()
                .flatten()
                .filter_map(|f| f.ann_date)
                .max()
                .or_else(|| alternate?[INDICATOR].as_ref()?.ann_date);
            if effective_date.is_none() {
                effective_date = deadline(period);
                audit.record(AuditEvent::SpecialRuleApplied {
                    entity: "financial_report".into(),
                    key: format!("{id}/{period}/{flag}"),
                    rule: "statutory_disclosure_deadline".into(),
                    detail: effective_date
                        .map_or_else(|| "deadline out of range".into(), |date| date.to_string()),
                })?;
            }
            let Some(ann_date) = effective_date.filter(|&date| date <= cutoff) else {
                continue;
            };
            let mut tables = current.each_ref().map(Option::as_ref);
            for (slot_idx, slot) in tables.iter_mut().enumerate() {
                if slot.is_none() {
                    *slot = alternate
                        .and_then(|alt| alt[slot_idx].as_ref())
                        .filter(|f| f.ann_date.is_none_or(|alt_ann| alt_ann <= ann_date));
                }
            }
            let mut warnings = Warnings::default();
            let report = convert(id, period, ann_date, flag, tables, &mut warnings);
            warnings.record(audit, "financial_report", format!("{id}/{period}/{flag}"))?;
            reports.insert((id, period, ann_date), report);
        }
    }
    Ok(reports.into_values().collect())
}

fn has_statements(tables: &[Option<Filing>; 4]) -> bool {
    tables[..INDICATOR].iter().any(Option::is_some)
}

fn deadline(period: TradeDate) -> Option<TradeDate> {
    let (year, month, _) = period.to_ymd();
    let (year, month, day) = match month {
        3 => (year, 4, 30),
        6 => (year, 8, 31),
        9 => (year, 10, 31),
        12 => (year + 1, 4, 30),
        _ => return None,
    };
    TradeDate::from_ymd(year, month, day).ok()
}

fn convert(
    security_id: SecurityId,
    end_date: TradeDate,
    ann_date: TradeDate,
    update_flag: i32,
    tables: [Option<&Filing>; 4],
    warnings: &mut Warnings,
) -> FinancialReport {
    let [income, balance, cashflow, indicator] =
        tables.map(|filing| filing.map(Filing::row).unwrap_or_default());
    let comp_type = [income, balance, cashflow]
        .iter()
        .find_map(|row| row.int("comp_type").filter(|kind| (1..=4).contains(kind)))
        .unwrap_or_default();
    let mut amount =
        |row, field| warnings.decimal(row, field, PRICE_SCALE, Decimal::ONE, false, false);
    let revenue = amount(income, "revenue");
    let total_revenue = if income.is_missing("total_revenue") {
        revenue
    } else {
        amount(income, "total_revenue")
    };
    FinancialReport {
        security_id,
        end_date,
        ann_date,
        update_flag,
        comp_type,
        total_revenue,
        revenue,
        oper_cost: amount(income, "oper_cost"),
        operate_profit: amount(income, "operate_profit"),
        n_income: amount(income, "n_income"),
        n_income_attr_p: amount(income, "n_income_attr_p"),
        profit_dedt: amount(indicator, "profit_dedt"),
        rd_exp: amount(income, "rd_exp"),
        total_assets: amount(balance, "total_assets"),
        total_liab: amount(balance, "total_liab"),
        equity_attr_p: amount(balance, "total_hldr_eqy_exc_min_int"),
        total_cur_assets: amount(balance, "total_cur_assets"),
        total_cur_liab: amount(balance, "total_cur_liab"),
        money_cap: amount(balance, "money_cap"),
        inventories: amount(balance, "inventories"),
        accounts_receiv: amount(balance, "accounts_receiv"),
        n_cashflow_act: amount(cashflow, "n_cashflow_act"),
        n_cashflow_inv_act: amount(cashflow, "n_cashflow_inv_act"),
        capex: amount(cashflow, "c_pay_acq_const_fiolta"),
        roe: ratio(warnings, indicator, "roe"),
        roe_dt: ratio(warnings, indicator, "roe_dt"),
        roa: ratio(warnings, indicator, "roa"),
        grossprofit_margin: ratio(warnings, indicator, "grossprofit_margin"),
    }
}

fn ratio(warnings: &mut Warnings, row: Row<'_>, field: &'static str) -> Option<Decimal> {
    warnings.decimal(row, field, RATIO_SCALE, Decimal::new(1, 2), false, false)
}
