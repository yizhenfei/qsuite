#![allow(clippy::float_arithmetic, clippy::float_cmp_const)]

use super::{BoolVal, Buffers, MarketPanel, TradingDayRows};
use arrow_array::{
    Array, Date32Array, Decimal64Array, Float64Array, Int64Array, RecordBatch, StringArray,
};
use qsuite_core::{
    Decimal, FinancialReport, SecurityId, SecurityInfo, SecurityType, TradeDate, TradeStatus,
};
use qsuite_factor::{BuiltinField, Dataset, FactorError, ValueType};
use qsuite_store::{
    DataStore, EXPRESS_TABLE_STEM, FORECAST_TABLE_STEM, FUND_SHARE_TABLE_STEM,
    HOLDER_NUMBER_TABLE_STEM, HOLDER_TRADE_TABLE_STEM, PLEDGE_STAT_TABLE_STEM,
    REPURCHASE_TABLE_STEM, SECURITY_OWNERSHIP_TABLE_STEM, SHARE_FLOAT_TABLE_STEM, StoreError,
};
use std::collections::BTreeMap;

mod events;

type DatasetColumns<'a> = [(&'a BuiltinField, &'a mut Vec<f64>)];

fn decimal(value: Option<Decimal>) -> f64 {
    value.map_or(f64::NAN, |value| {
        value.mantissa() as f64 / 10_f64.powi(value.scale() as i32)
    })
}

pub(crate) fn load_tushare_columns(
    store: &DataStore,
    panel: &MarketPanel,
    fields: impl IntoIterator<Item = BuiltinField>,
) -> Result<Buffers, FactorError> {
    let dates = panel.cn_a_dates();
    let cells = dates.len() * panel.securities.len();
    let mut columns = Buffers::default();
    for field in fields.into_iter().filter(|field| field.dataset().is_some()) {
        if field.expr_type().value_type == ValueType::Bool {
            columns
                .boolean
                .entry(field)
                .or_insert_with(|| vec![BoolVal::Missing; cells]);
        } else {
            columns
                .numeric
                .entry(field)
                .or_insert_with(|| vec![f64::NAN; cells]);
        }
    }
    if cells == 0 || (columns.numeric.is_empty() && columns.boolean.is_empty()) {
        return Ok(columns);
    }

    let start = dates[0].year();
    let end = dates[dates.len() - 1].year();
    let first_date = dates[0];
    for (dataset, name, coverage_start) in [
        (Dataset::DailyBasic, "daily_basic", (2005, 1, 4)),
        (Dataset::MarginTrading, "margin_trading", (2010, 3, 31)),
        (Dataset::MoneyFlow, "money_flow", (2010, 1, 4)),
        (Dataset::FinancialReport, "financial_report", (2004, 3, 31)),
        (Dataset::Forecast, FORECAST_TABLE_STEM, (2005, 3, 31)),
        (Dataset::Express, EXPRESS_TABLE_STEM, (2005, 3, 31)),
        (Dataset::ShareFloat, SHARE_FLOAT_TABLE_STEM, (2006, 1, 1)),
        (Dataset::HolderTrade, HOLDER_TRADE_TABLE_STEM, (2008, 1, 1)),
        (Dataset::Repurchase, REPURCHASE_TABLE_STEM, (2011, 1, 1)),
        (Dataset::PledgeStat, PLEDGE_STAT_TABLE_STEM, (2014, 1, 1)),
        (
            Dataset::HolderNumber,
            HOLDER_NUMBER_TABLE_STEM,
            (2005, 1, 1),
        ),
        (Dataset::FundShare, FUND_SHARE_TABLE_STEM, (2010, 1, 4)),
        (Dataset::IntradayAgg, "intraday_agg_daily", (2010, 1, 4)),
        (
            Dataset::SecurityOwnership,
            SECURITY_OWNERSHIP_TABLE_STEM,
            (2010, 1, 4),
        ),
    ] {
        let mut fields: Vec<_> = columns
            .numeric
            .iter_mut()
            .filter(|(field, _)| field.dataset() == Some(dataset))
            .collect();
        let has_bool = columns
            .boolean
            .keys()
            .any(|field| field.dataset() == Some(dataset));
        if fields.is_empty() && !has_bool {
            continue;
        }
        let start_date = TradeDate::from_ymd(coverage_start.0, coverage_start.1, coverage_start.2)
            .expect("valid static dataset coverage start date");
        if first_date < start_date {
            eprintln!(
                "warning: dataset '{name}' coverage starts at {start_date}; panel starts at {first_date}"
            );
        }
        match dataset {
            Dataset::DailyBasic
            | Dataset::MarginTrading
            | Dataset::MoneyFlow
            | Dataset::FundShare
            | Dataset::IntradayAgg => {
                load_daily(store, panel, &mut fields, dataset, name, start..=end)?;
            }
            Dataset::FinancialReport => {
                let rows = optional_table(store.read_financial_report(), name)?.unwrap_or_default();
                populate_financial(panel, &mut fields, rows);
            }
            Dataset::Forecast => {
                if let Some(rows) = optional_table(store.read_forecast(), name)? {
                    let loss = columns
                        .boolean
                        .get_mut(&BuiltinField::EvtForecastIsLoss)
                        .map(Vec::as_mut_slice);
                    events::forecast(panel, &mut fields, loss, rows);
                }
            }
            Dataset::Express => {
                if let Some(rows) = optional_table(store.read_express(), name)? {
                    events::express(panel, &mut fields, rows);
                }
            }
            Dataset::ShareFloat => {
                if let Some(rows) = optional_table(store.read_share_float(), name)? {
                    events::share_float(panel, &mut fields, rows);
                }
            }
            Dataset::HolderTrade => {
                if let Some(rows) = optional_table(store.read_holder_trade(), name)? {
                    events::holder_trade(panel, &mut fields, rows);
                }
            }
            Dataset::Repurchase => {
                if let Some(rows) = optional_table(store.read_repurchase(), name)? {
                    events::repurchase(panel, &mut fields, rows);
                }
            }
            Dataset::PledgeStat => {
                if let Some(rows) = optional_table(store.read_pledge_stat_range(1, end), name)? {
                    events::pledge_stat(panel, &mut fields, rows);
                }
            }
            Dataset::HolderNumber => {
                if let Some(rows) = optional_table(store.read_holder_number(), name)? {
                    events::holder_number(panel, &mut fields, rows);
                }
            }
            Dataset::SecurityOwnership => {
                if let Some(rows) = optional_table(store.read_security_ownership(), name)? {
                    let mut bool_fields: Vec<_> = columns
                        .boolean
                        .iter_mut()
                        .filter(|(field, _)| field.dataset() == Some(dataset))
                        .collect();
                    events::ownership(panel, &mut fields, &mut bool_fields, rows);
                }
            }
        }
    }
    Ok(columns)
}

fn optional_table<T>(result: Result<T, StoreError>, name: &str) -> Result<Option<T>, FactorError> {
    match result {
        Ok(rows) => Ok(Some(rows)),
        Err(StoreError::InvariantViolation(message))
            if message.strip_suffix(" missing from manifest") == Some(name) =>
        {
            eprintln!(
                "warning: dataset '{name}' is absent from manifest; referenced fields will evaluate to NaN"
            );
            Ok(None)
        }
        Err(error) => Err(FactorError::DataError(error.to_string())),
    }
}

fn listed(security: &SecurityInfo, date: TradeDate) -> bool {
    security.list_date <= date && security.delist_date.is_none_or(|end| date < end)
}

const MAIN_AMOUNTS: [&str; 4] = [
    "buy_elg_amount",
    "buy_lg_amount",
    "sell_elg_amount",
    "sell_lg_amount",
];
const MAIN_VOLUMES: [&str; 4] = ["buy_elg_vol", "buy_lg_vol", "sell_elg_vol", "sell_lg_vol"];

fn parquet_column(field: BuiltinField) -> &'static str {
    use BuiltinField::*;
    match field {
        FreeCap => "free_share",
        EtfShare => "fund_share",
        MfBuyElgAmount => "buy_elg_amount",
        MfSellElgAmount => "sell_elg_amount",
        MfBuyLgAmount => "buy_lg_amount",
        MfSellLgAmount => "sell_lg_amount",
        MfNetAmount => "net_mf_amount",
        MfNetVol => "net_mf_vol",
        _ => field.as_str(),
    }
}

fn load_daily(
    store: &DataStore,
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    dataset: Dataset,
    name: &str,
    years: std::ops::RangeInclusive<i32>,
) -> Result<(), FactorError> {
    let mut requested = Vec::new();
    for (field, _) in fields.iter() {
        match field {
            BuiltinField::MfMainNetAmount => requested.extend(MAIN_AMOUNTS),
            BuiltinField::MfMainNetVol => requested.extend(MAIN_VOLUMES),
            field => requested.push(parquet_column(**field)),
        }
    }
    let panel_dates = panel.cn_a_dates();
    let day_rows = TradingDayRows::new(&panel_dates);
    let mut batch_error = None;
    let visit = |batch: &RecordBatch| {
        populate_batch(panel, &day_rows, fields, dataset, batch).map_err(|error| {
            let message = error.to_string();
            batch_error = Some(error);
            StoreError::InvariantViolation(message)
        })
    };
    let (start, end) = (*years.start(), *years.end());
    let result = match dataset {
        Dataset::DailyBasic => store.visit_daily_basic_columns(start, end, &requested, visit),
        Dataset::MarginTrading => store.visit_margin_trading_columns(start, end, &requested, visit),
        Dataset::MoneyFlow => store.visit_money_flow_columns(start, end, &requested, visit),
        Dataset::FundShare => store.visit_fund_share_columns(start, end, &requested, visit),
        Dataset::IntradayAgg => {
            store.visit_intraday_agg_daily_columns(start, end, &requested, visit)
        }
        _ => unreachable!(),
    };
    if let Some(error) = batch_error {
        return Err(error);
    }
    optional_table(result, name)?;
    Ok(())
}

fn column<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a T, FactorError> {
    let array = batch
        .column_by_name(name)
        .ok_or_else(|| FactorError::DataError(format!("missing Arrow column '{name}'")))?;
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        FactorError::DataError(format!(
            "unexpected Arrow type {} for column '{name}'",
            array.data_type()
        ))
    })
}

enum BatchValue<'a> {
    Decimal(&'a Decimal64Array, f64),
    Float64(&'a Float64Array),
    FreeCap(&'a Int64Array),
    AdjustedVolume(&'a Int64Array),
    MainAmount([&'a Decimal64Array; 4], f64),
    MainVolume([&'a Int64Array; 4]),
}

fn main_columns<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    [buy_elg, buy_lg, sell_elg, sell_lg]: [&str; 4],
) -> Result<[&'a T; 4], FactorError> {
    Ok([
        column(batch, buy_elg)?,
        column(batch, buy_lg)?,
        column(batch, sell_elg)?,
        column(batch, sell_lg)?,
    ])
}

fn main_net([buy_elg, buy_lg, sell_elg, sell_lg]: [i64; 4]) -> i128 {
    (i128::from(buy_elg) + i128::from(buy_lg)) - (i128::from(sell_elg) + i128::from(sell_lg))
}

impl<'a> BatchValue<'a> {
    fn new(batch: &'a RecordBatch, field: BuiltinField) -> Result<Self, FactorError> {
        use BuiltinField::*;
        let name = parquet_column(field);
        Ok(match field {
            FreeCap => Self::FreeCap(column(batch, name)?),
            ShortVolume | ShortSellVolume | ShortRepayVolume | MfNetVol | EtfShare => {
                Self::AdjustedVolume(column(batch, name)?)
            }
            MfMainNetAmount => {
                let arrays = main_columns::<Decimal64Array>(batch, MAIN_AMOUNTS)?;
                let scale = arrays[0].scale();
                if arrays.iter().any(|array| array.scale() != scale) {
                    return Err(FactorError::DataError(
                        "inconsistent decimal scales for main money flow amount".into(),
                    ));
                }
                Self::MainAmount(arrays, 10_f64.powi(i32::from(scale)))
            }
            MfMainNetVol => Self::MainVolume(main_columns(batch, MAIN_VOLUMES)?),
            _ if field.dataset() == Some(Dataset::IntradayAgg) => {
                Self::Float64(column::<Float64Array>(batch, name)?)
            }
            _ => {
                let array = column::<Decimal64Array>(batch, name)?;
                Self::Decimal(array, 10_f64.powi(i32::from(array.scale())))
            }
        })
    }

    fn value(&self, row: usize, panel: &MarketPanel, cell: usize) -> f64 {
        match self {
            Self::Decimal(array, scale) if array.is_valid(row) => array.value(row) as f64 / scale,
            Self::Float64(array) if array.is_valid(row) => array.value(row),
            Self::FreeCap(array) if array.is_valid(row) => array.value(row) as f64,
            Self::AdjustedVolume(array) if array.is_valid(row) => {
                array.value(row) as f64 / panel.adj_factor[cell]
            }
            Self::MainAmount(arrays, scale) if arrays.iter().all(|array| array.is_valid(row)) => {
                main_net(arrays.map(|array| array.value(row))) as f64 / scale
            }
            Self::MainVolume(arrays) if arrays.iter().all(|array| array.is_valid(row)) => {
                main_net(arrays.map(|array| array.value(row))) as f64 / panel.adj_factor[cell]
            }
            _ => f64::NAN,
        }
    }
}

fn populate_batch(
    panel: &MarketPanel,
    day_rows: &TradingDayRows,
    fields: &mut DatasetColumns<'_>,
    dataset: Dataset,
    batch: &RecordBatch,
) -> Result<(), FactorError> {
    let ids = column::<StringArray>(batch, "security_id")?;
    let dates = column::<Date32Array>(batch, "trade_date")?;
    let mut projected = fields
        .iter_mut()
        .map(|(field, values)| Ok((BatchValue::new(batch, **field)?, values)))
        .collect::<Result<Vec<_>, FactorError>>()?;
    let width = panel.securities.len();
    let mut last_id = None;
    let mut current = None;
    let nullable = ids.null_count() != 0 || dates.null_count() != 0;
    for row in 0..batch.num_rows() {
        if nullable && (ids.is_null(row) || dates.is_null(row)) {
            return Err(FactorError::DataError(
                "null security_id or trade_date in daily dataset".into(),
            ));
        }
        let symbol = ids.value(row);
        if last_id != Some(symbol) {
            let id: SecurityId = symbol.parse().map_err(|error| {
                FactorError::DataError(format!("invalid security_id in daily dataset: {error}"))
            })?;
            last_id = Some(symbol);
            current = panel
                .securities
                .binary_search_by_key(&id, |security| security.security_id)
                .ok();
        }
        let day = dates.value(row);
        let Some(t) = day_rows.get(day) else {
            TradeDate::from_days_since_epoch(day).map_err(|error| {
                FactorError::DataError(format!("invalid trade_date in daily dataset: {error}"))
            })?;
            continue;
        };
        let Some(col) = current else {
            continue;
        };
        let date = panel.bar_times[t]
            .to_cn_a_trade_date()
            .expect("cn_a bar_time");
        let security = &panel.securities[col];
        let cell = t * width + col;
        if !listed(security, date)
            || (dataset == Dataset::DailyBasic
                && panel.trade_status[cell] != Some(TradeStatus::Trading))
            || (dataset == Dataset::FundShare && security.security_type != SecurityType::Etf)
        {
            continue;
        }
        for (value, values) in &mut projected {
            values[cell] = value.value(row, panel, cell);
        }
    }
    Ok(())
}

type VisibleReports = BTreeMap<TradeDate, FinancialReport>;
type FinancialMetric = fn(&FinancialReport) -> Option<Decimal>;

fn merge_financial_report(prev: &FinancialReport, next: &FinancialReport) -> FinancialReport {
    FinancialReport {
        security_id: next.security_id,
        end_date: next.end_date,
        ann_date: next.ann_date,
        update_flag: next.update_flag,
        comp_type: if next.comp_type != 0 {
            next.comp_type
        } else {
            prev.comp_type
        },
        total_revenue: next.total_revenue.or(prev.total_revenue),
        revenue: next.revenue.or(prev.revenue),
        oper_cost: next.oper_cost.or(prev.oper_cost),
        operate_profit: next.operate_profit.or(prev.operate_profit),
        n_income: next.n_income.or(prev.n_income),
        n_income_attr_p: next.n_income_attr_p.or(prev.n_income_attr_p),
        profit_dedt: next.profit_dedt.or(prev.profit_dedt),
        rd_exp: next.rd_exp.or(prev.rd_exp),
        total_assets: next.total_assets.or(prev.total_assets),
        total_liab: next.total_liab.or(prev.total_liab),
        equity_attr_p: next.equity_attr_p.or(prev.equity_attr_p),
        total_cur_assets: next.total_cur_assets.or(prev.total_cur_assets),
        total_cur_liab: next.total_cur_liab.or(prev.total_cur_liab),
        money_cap: next.money_cap.or(prev.money_cap),
        inventories: next.inventories.or(prev.inventories),
        accounts_receiv: next.accounts_receiv.or(prev.accounts_receiv),
        n_cashflow_act: next.n_cashflow_act.or(prev.n_cashflow_act),
        n_cashflow_inv_act: next.n_cashflow_inv_act.or(prev.n_cashflow_inv_act),
        capex: next.capex.or(prev.capex),
        roe: next.roe.or(prev.roe),
        roe_dt: next.roe_dt.or(prev.roe_dt),
        roa: next.roa.or(prev.roa),
        grossprofit_margin: next.grossprofit_margin.or(prev.grossprofit_margin),
    }
}

fn populate_financial(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    mut reports: Vec<FinancialReport>,
) {
    reports.sort_unstable_by_key(|r| (r.security_id, r.ann_date, r.end_date, r.update_flag));
    let width = panel.securities.len();
    let mut projected = vec![f64::NAN; fields.len()];
    for history in reports.chunk_by(|a, b| a.security_id == b.security_id) {
        let id = history[0].security_id;
        let Ok(col) = panel
            .securities
            .binary_search_by_key(&id, |s| s.security_id)
        else {
            continue;
        };
        let security = &panel.securities[col];
        let mut visible = VisibleReports::new();
        let mut incoming = history.iter().peekable();
        projected.fill(f64::NAN);
        let panel_dates = panel.cn_a_dates();
        for (t, &date) in panel_dates.iter().enumerate() {
            if incoming
                .peek()
                .is_some_and(|report| report.ann_date <= date)
            {
                while incoming
                    .peek()
                    .is_some_and(|report| report.ann_date <= date)
                {
                    let report = incoming.next().unwrap();
                    let merged = match visible.get(&report.end_date) {
                        Some(prev) => merge_financial_report(prev, report),
                        None => report.clone(),
                    };
                    visible.insert(report.end_date, merged);
                }
                let (_, latest) = visible.last_key_value().unwrap();
                for ((field, _), value) in fields.iter().zip(&mut projected) {
                    *value = financial_value(**field, latest, &visible);
                }
            }
            if listed(security, date) {
                let cell = t * width + col;
                for ((_, column), &value) in fields.iter_mut().zip(&projected) {
                    column[cell] = value;
                }
            }
        }
    }
}

fn financial_value(field: BuiltinField, latest: &FinancialReport, visible: &VisibleReports) -> f64 {
    use BuiltinField::*;
    let revenue = |r: &FinancialReport| r.revenue.or(r.total_revenue);
    let net_profit = |r: &FinancialReport| r.n_income_attr_p;
    let ocf = |r: &FinancialReport| r.n_cashflow_act;
    decimal(match field {
        FinTotalAssets => latest.total_assets,
        FinTotalLiab => latest.total_liab,
        FinEquity => latest.equity_attr_p,
        FinCurAssets => latest.total_cur_assets,
        FinCurLiab => latest.total_cur_liab,
        FinMoneyCap => latest.money_cap,
        FinRoe => latest.roe,
        FinRoeDt => latest.roe_dt,
        FinRoa => latest.roa,
        FinGrossMargin => latest.grossprofit_margin,
        FinRevenueSq => single_quarter(latest, visible, revenue),
        FinNetProfitSq => single_quarter(latest, visible, net_profit),
        FinOcfSq => single_quarter(latest, visible, ocf),
        FinRevenueTtm => trailing_year(latest, visible, revenue),
        FinNetProfitTtm => trailing_year(latest, visible, net_profit),
        FinOcfTtm => trailing_year(latest, visible, ocf),
        FinProfitDedtTtm => trailing_year(latest, visible, |r| r.profit_dedt),
        FinRdExpTtm => trailing_year(latest, visible, |r| r.rd_exp),
        FinCapexTtm => trailing_year(latest, visible, |r| r.capex),
        FinRevenueYoy => yoy(latest, visible, revenue),
        FinNetProfitYoy => yoy(latest, visible, net_profit),
        _ => unreachable!(),
    })
}

const QUARTER_ENDS: [(u8, u8); 4] = [(3, 31), (6, 30), (9, 30), (12, 31)];

fn quarter(date: TradeDate) -> Option<usize> {
    QUARTER_ENDS
        .iter()
        .position(|&(month, day)| (date.month(), date.day()) == (month, day))
}

fn report_at(visible: &VisibleReports, year: i32, quarter: usize) -> Option<&FinancialReport> {
    let (month, day) = QUARTER_ENDS[quarter];
    let end = TradeDate::from_ymd(year, month, day).ok()?;
    visible.get(&end)
}

fn single_quarter(
    latest: &FinancialReport,
    visible: &VisibleReports,
    metric: FinancialMetric,
) -> Option<Decimal> {
    let current = metric(latest)?;
    let quarter = quarter(latest.end_date)?;
    if quarter == 0 {
        return Some(current);
    }
    let previous = report_at(visible, latest.end_date.year(), quarter - 1)?;
    Some(current - metric(previous)?)
}

fn trailing_year(
    latest: &FinancialReport,
    visible: &VisibleReports,
    metric: FinancialMetric,
) -> Option<Decimal> {
    let current = metric(latest)?;
    let quarter = quarter(latest.end_date)?;
    if quarter == 3 {
        return Some(current);
    }
    let year = latest.end_date.year() - 1;
    let annual = metric(report_at(visible, year, 3)?)?;
    let prior = metric(report_at(visible, year, quarter)?)?;
    Some(current + annual - prior)
}

fn yoy(
    latest: &FinancialReport,
    visible: &VisibleReports,
    metric: FinancialMetric,
) -> Option<Decimal> {
    let prior = report_at(
        visible,
        latest.end_date.year() - 1,
        quarter(latest.end_date)?,
    )?;
    let previous = single_quarter(prior, visible, metric)?;
    let current = single_quarter(latest, visible, metric)?;
    let denominator = previous.abs();
    (denominator > Decimal::new(1, 6)).then(|| (current - previous) / denominator)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::ArrayRef;
    use std::sync::Arc;

    fn batch(ids: &[Option<&str>], days: &[Option<i32>], values: Vec<Option<i64>>) -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "security_id",
                Arc::new(StringArray::from(ids.to_vec())) as ArrayRef,
            ),
            (
                "trade_date",
                Arc::new(Date32Array::from(days.to_vec())) as ArrayRef,
            ),
            ("free_share", Arc::new(Int64Array::from(values)) as ArrayRef),
        ])
        .unwrap()
    }

    #[test]
    fn daily_key_validation_also_covers_skipped_cells() {
        let panel = crate::tests::daily_dataset_panel();
        let dates = panel.cn_a_dates();
        let rows = TradingDayRows::new(&dates);
        let mut output = vec![f64::NAN; dates.len() * panel.securities.len()];
        let unknown = Some("000001.SZ");
        let day = Some(dates[0].days_since_epoch());
        for (id, date, error) in [
            (unknown, Some(i32::MAX), "invalid trade_date"),
            (unknown, Some(i32::MIN), "invalid trade_date"),
            (Some("wrong"), Some(0), "invalid security_id"),
            (Some(""), day, "invalid security_id"),
            (None, day, "null security_id"),
            (unknown, None, "null security_id"),
        ] {
            let record = batch(&[unknown, id], &[day, date], vec![Some(10), Some(11)]);
            let result = populate_batch(
                &panel,
                &rows,
                &mut [(&BuiltinField::FreeCap, &mut output)],
                Dataset::DailyBasic,
                &record,
            );
            assert!(matches!(result, Err(FactorError::DataError(msg)) if msg.starts_with(error)));
        }
    }

    #[test]
    fn daily_rows_follow_symbol_changes_and_trading_calendar() {
        let panel = crate::tests::daily_dataset_panel();
        let dates = panel.cn_a_dates();
        let rows = TradingDayRows::new(&dates);
        let a = Some("600000.SH");
        let b = Some("600001.SH");
        let etf = Some("510300.SH");
        let days: Vec<_> = dates.iter().map(|d| Some(d.days_since_epoch())).collect();
        let gap = Some(dates[2].days_since_epoch() + 1);
        let width = panel.securities.len();
        let mut output = vec![f64::NAN; days.len() * width];
        let first = batch(
            &[a, a, b, b, b, etf, etf, a],
            &[
                days[0], gap, days[1], days[3], days[5], days[0], days[1], days[2],
            ],
            vec![
                Some(1),
                Some(2),
                Some(3),
                Some(4),
                Some(5),
                Some(6),
                Some(7),
                Some(8),
            ],
        );
        let second = batch(
            &[a, a, Some("000001.SZ"), a],
            &[days[3], days[4], days[4], days[5]],
            vec![Some(9), None, Some(10), Some(11)],
        );
        for record in [first, second] {
            populate_batch(
                &panel,
                &rows,
                &mut [(&BuiltinField::FreeCap, &mut output)],
                Dataset::DailyBasic,
                &record,
            )
            .unwrap();
        }
        for (symbol, expected) in [
            (a, [1, 0, 8, 9, 0, 11]),
            (b, [0, 3, 0, 0, 0, 0]),
            (etf, [0, 7, 0, 0, 0, 0]),
        ] {
            let col = panel
                .securities
                .iter()
                .position(|s| s.security_id.to_string() == symbol.unwrap())
                .unwrap();
            for (t, v) in expected.into_iter().enumerate() {
                let actual = output[t * width + col];
                if v == 0 {
                    assert!(actual.is_nan())
                } else {
                    assert_eq!(actual.to_bits(), f64::from(v).to_bits());
                }
            }
        }
    }
}
