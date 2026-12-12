use qsuite_core::Forecast;

use crate::{
    StoreError,
    dataset_codec::{dataset_codec, validate_rows},
    phase2::{announcement_table, validate_update_flag},
};

pub const FORECAST_TABLE_STEM: &str = "forecast";

dataset_codec!(Forecast, read_forecast_parquet, write_forecast_parquet, validate_forecast_table, {
    security_id: id,
    end_date: date,
    ann_date: date,
    first_ann_date: opt_date,
    forecast_type: string,
    p_change_min: ratio,
    p_change_max: ratio,
    net_profit_min: opt_money,
    net_profit_max: opt_money,
    last_parent_net: opt_money,
    update_flag: flag,
});

announcement_table!(Forecast, FORECAST_TABLE_STEM, read_forecast_parquet);

pub fn validate_forecast_table(rows: &[Forecast]) -> Result<(), StoreError> {
    validate_rows(
        FORECAST_TABLE_STEM,
        rows,
        |row| (row.security_id, row.end_date, row.ann_date),
        |row| validate_update_flag(FORECAST_TABLE_STEM, row.update_flag),
    )
}
