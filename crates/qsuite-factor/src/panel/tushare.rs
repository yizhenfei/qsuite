#![allow(clippy::float_arithmetic, clippy::float_cmp_const)]

use super::{BoolVal, MarketPanel};
use crate::ast::Dataset;
use crate::{BuiltinField, FactorError};
use qsuite_core::{
    DailyBasic, Decimal, FinancialReport, FundShare, MarginTrading, MoneyFlow, SecurityId,
    SecurityInfo, SecurityType, TradeDate, TradeStatus,
};
use qsuite_store::{
    EXPRESS_TABLE_STEM, FORECAST_TABLE_STEM, FUND_SHARE_TABLE_STEM, HOLDER_NUMBER_TABLE_STEM,
    HOLDER_TRADE_TABLE_STEM, PLEDGE_STAT_TABLE_STEM, REPURCHASE_TABLE_STEM, SHARE_FLOAT_TABLE_STEM,
    StoreError,
};
use std::collections::{BTreeMap, HashMap};

mod events;

#[derive(Default)]
pub(crate) struct Columns {
    pub(crate) numeric: HashMap<BuiltinField, Vec<f64>>,
    pub(crate) forecast_is_loss: Option<Vec<BoolVal>>,
}

type DatasetColumns<'a> = [(&'a BuiltinField, &'a mut Vec<f64>)];

fn decimal(value: Option<Decimal>) -> f64 {
    value.map_or(f64::NAN, |value| {
        value.mantissa() as f64 / 10_f64.powi(value.scale() as i32)
    })
}

pub(crate) fn load(
    panel: &MarketPanel,
    fields: impl Iterator<Item = BuiltinField>,
) -> Result<Columns, FactorError> {
    let cells = panel.dates.len() * panel.securities.len();
    let mut columns = Columns::default();
    for field in fields.filter(|field| field.dataset().is_some()) {
        if field == BuiltinField::EvtForecastIsLoss {
            columns
                .forecast_is_loss
                .get_or_insert_with(|| vec![BoolVal::Missing; cells]);
        } else {
            columns
                .numeric
                .entry(field)
                .or_insert_with(|| vec![f64::NAN; cells]);
        }
    }
    let Some(store) = &panel.dataset_store else {
        return Ok(columns);
    };
    if cells == 0 || (columns.numeric.is_empty() && columns.forecast_is_loss.is_none()) {
        return Ok(columns);
    }

    let start = panel.dates[0].year();
    let end = panel.dates[panel.dates.len() - 1].year();
    let first_date = panel.dates[0];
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
    ] {
        let mut fields: Vec<_> = columns
            .numeric
            .iter_mut()
            .filter(|(field, _)| field.dataset() == Some(dataset))
            .collect();
        let loss = if dataset == Dataset::Forecast {
            columns.forecast_is_loss.as_deref_mut()
        } else {
            None
        };
        if fields.is_empty() && loss.is_none() {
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
            Dataset::DailyBasic => {
                let rows = optional_table(store.read_daily_basic_range(start, end), name)?
                    .unwrap_or_default();
                populate_daily(panel, &mut fields, rows, daily_basic_value);
            }
            Dataset::MarginTrading => {
                let rows = optional_table(store.read_margin_trading_range(start, end), name)?
                    .unwrap_or_default();
                populate_daily(panel, &mut fields, rows, margin_value);
            }
            Dataset::MoneyFlow => {
                let rows = optional_table(store.read_money_flow_range(start, end), name)?
                    .unwrap_or_default();
                populate_daily(panel, &mut fields, rows, money_flow_value);
            }
            Dataset::FinancialReport => {
                let rows = optional_table(store.read_financial_report(), name)?.unwrap_or_default();
                populate_financial(panel, &mut fields, rows);
            }
            Dataset::Forecast => {
                if let Some(rows) = optional_table(store.read_forecast(), name)? {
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
            Dataset::FundShare => {
                let rows = optional_table(store.read_fund_share_range(start, end), name)?
                    .unwrap_or_default();
                populate_daily(panel, &mut fields, rows, fund_share_value);
            }
        }
    }
    Ok(columns)
}

fn optional_table<T>(
    result: Result<Vec<T>, StoreError>,
    name: &str,
) -> Result<Option<Vec<T>>, FactorError> {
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
        Err(error) => Err(error.into()),
    }
}

trait DailyRow {
    fn key(&self) -> (SecurityId, TradeDate);
}

macro_rules! daily_rows {
    ($($row:ty),+ $(,)?) => {$(
        impl DailyRow for $row {
            fn key(&self) -> (SecurityId, TradeDate) {
                (self.security_id, self.trade_date)
            }
        }
    )+};
}

daily_rows!(DailyBasic, MarginTrading, MoneyFlow, FundShare);

fn listed(security: &SecurityInfo, date: TradeDate) -> bool {
    security.list_date <= date && security.delist_date.is_none_or(|end| date < end)
}

fn populate_daily<T: DailyRow>(
    panel: &MarketPanel,
    fields: &mut DatasetColumns<'_>,
    rows: Vec<T>,
    value: impl Fn(BuiltinField, &T, &MarketPanel, usize) -> f64,
) {
    let width = panel.securities.len();
    for row in rows {
        let (id, date) = row.key();
        let Ok(t) = panel.dates.binary_search(&date) else {
            continue;
        };
        let Ok(col) = panel
            .securities
            .binary_search_by_key(&id, |s| s.security_id)
        else {
            continue;
        };
        if listed(&panel.securities[col], date) {
            let cell = t * width + col;
            for (field, values) in &mut *fields {
                values[cell] = value(**field, &row, panel, cell);
            }
        }
    }
}

fn daily_basic_value(
    field: BuiltinField,
    row: &DailyBasic,
    panel: &MarketPanel,
    cell: usize,
) -> f64 {
    use BuiltinField::*;
    if panel.trade_status[cell] != Some(TradeStatus::Trading) {
        return f64::NAN;
    }
    decimal(match field {
        TurnoverRate => row.turnover_rate,
        TurnoverRateF => row.turnover_rate_f,
        Pe => row.pe,
        PeTtm => row.pe_ttm,
        Pb => row.pb,
        Ps => row.ps,
        PsTtm => row.ps_ttm,
        DvRatio => row.dv_ratio,
        DvTtm => row.dv_ttm,
        FreeCap => {
            return row
                .free_share
                .map_or(f64::NAN, |shares| panel.raw_close[cell] * shares as f64);
        }
        _ => unreachable!(),
    })
}

fn margin_value(field: BuiltinField, row: &MarginTrading, panel: &MarketPanel, cell: usize) -> f64 {
    use BuiltinField::*;
    decimal(match field {
        MarginBalance => Some(row.margin_balance),
        MarginBuy => Some(row.margin_buy),
        MarginRepay => row.margin_repay,
        ShortBalance => row.short_balance,
        ShortVolume => return row.short_volume as f64 / panel.adj_factor[cell],
        ShortSellVolume => return row.short_sell_volume as f64 / panel.adj_factor[cell],
        ShortRepayVolume => {
            return row
                .short_repay_volume
                .map_or(f64::NAN, |v| v as f64 / panel.adj_factor[cell]);
        }
        _ => unreachable!(),
    })
}

fn money_flow_value(field: BuiltinField, row: &MoneyFlow, panel: &MarketPanel, cell: usize) -> f64 {
    use BuiltinField::*;
    decimal(Some(match field {
        MfBuyElgAmount => row.buy_elg_amount,
        MfSellElgAmount => row.sell_elg_amount,
        MfBuyLgAmount => row.buy_lg_amount,
        MfSellLgAmount => row.sell_lg_amount,
        MfNetAmount => row.net_mf_amount,
        MfMainNetAmount => {
            (row.buy_elg_amount + row.buy_lg_amount) - (row.sell_elg_amount + row.sell_lg_amount)
        }
        MfNetVol => return row.net_mf_vol as f64 / panel.adj_factor[cell],
        MfMainNetVol => {
            let net = i128::from(row.buy_elg_vol) + i128::from(row.buy_lg_vol)
                - i128::from(row.sell_elg_vol)
                - i128::from(row.sell_lg_vol);
            return net as f64 / panel.adj_factor[cell];
        }
        _ => unreachable!(),
    }))
}

fn fund_share_value(_: BuiltinField, row: &FundShare, panel: &MarketPanel, cell: usize) -> f64 {
    let security = &panel.securities[cell % panel.securities.len()];
    if security.security_type == SecurityType::Etf {
        row.fund_share as f64 / panel.adj_factor[cell]
    } else {
        f64::NAN
    }
}

type VisibleReports<'a> = BTreeMap<TradeDate, &'a FinancialReport>;
type FinancialMetric = fn(&FinancialReport) -> Option<Decimal>;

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
        for (t, &date) in panel.dates.iter().enumerate() {
            if incoming
                .peek()
                .is_some_and(|report| report.ann_date <= date)
            {
                while incoming
                    .peek()
                    .is_some_and(|report| report.ann_date <= date)
                {
                    let report = incoming.next().unwrap();
                    visible.insert(report.end_date, report);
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

fn financial_value(
    field: BuiltinField,
    latest: &FinancialReport,
    visible: &VisibleReports<'_>,
) -> f64 {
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

fn report_at<'a>(
    visible: &VisibleReports<'a>,
    year: i32,
    quarter: usize,
) -> Option<&'a FinancialReport> {
    let (month, day) = QUARTER_ENDS[quarter];
    let end = TradeDate::from_ymd(year, month, day).ok()?;
    visible.get(&end).copied()
}

fn single_quarter(
    latest: &FinancialReport,
    visible: &VisibleReports<'_>,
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
    visible: &VisibleReports<'_>,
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
    visible: &VisibleReports<'_>,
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
