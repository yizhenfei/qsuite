use qsuite_core::{FinancialReport, TradeDate};

use crate::{
    StoreError,
    dataset_codec::{SecurityReferences, dataset_codec, validate_rows},
};

pub const FINANCIAL_REPORT_TABLE_STEM: &str = "financial_report";

dataset_codec!(FinancialReport, read_financial_report_parquet, write_financial_report_parquet, validate_financial_report_table, {
    security_id: id,
    end_date: date,
    ann_date: date,
    update_flag: flag,
    comp_type: flag,
    total_revenue: opt_money,
    revenue: opt_money,
    oper_cost: opt_money,
    operate_profit: opt_money,
    n_income: opt_money,
    n_income_attr_p: opt_money,
    profit_dedt: opt_money,
    rd_exp: opt_money,
    total_assets: opt_money,
    total_liab: opt_money,
    equity_attr_p: opt_money,
    total_cur_assets: opt_money,
    total_cur_liab: opt_money,
    money_cap: opt_money,
    inventories: opt_money,
    accounts_receiv: opt_money,
    n_cashflow_act: opt_money,
    n_cashflow_inv_act: opt_money,
    capex: opt_money,
    roe: ratio,
    roe_dt: ratio,
    roa: ratio,
    grossprofit_margin: ratio,
});

pub fn validate_financial_report_table(rows: &[FinancialReport]) -> Result<(), StoreError> {
    validate_rows(
        FINANCIAL_REPORT_TABLE_STEM,
        rows,
        |row| (row.security_id, row.end_date, row.ann_date),
        |row| {
            if row.ann_date < row.end_date {
                return Err(StoreError::InvariantViolation(format!(
                    "financial_report {} ann_date {} precedes end_date {}",
                    row.security_id, row.ann_date, row.end_date
                )));
            }
            Ok(())
        },
    )
}

pub(crate) fn validate_financial_refs(
    rows: &[FinancialReport],
    securities: &SecurityReferences,
    latest: TradeDate,
) -> Result<(), StoreError> {
    for row in rows {
        securities.check(FINANCIAL_REPORT_TABLE_STEM, row.security_id, false)?;
        if row.ann_date > latest {
            return Err(StoreError::InvariantViolation(format!(
                "financial_report {} ann_date {} exceeds latest_trade_date {latest}",
                row.security_id, row.ann_date
            )));
        }
    }
    Ok(())
}
