use std::path::Path;

use qsuite_core::{INTRADAY_AGG_START_DATE, IntradayAggDaily, SecurityId, SecurityType, TradeDate};

use crate::{
    StoreError,
    dataset_codec::{PartitionedDataset, dataset_codec, validate_rows},
};

pub const INTRADAY_AGG_TABLE_STEM: &str = "intraday_agg_daily";
pub const INTRADAY_AGG_DIR: &str = "data/intraday_agg_daily";

const NEG_BOUND_EPS: f64 = -1e-9;

dataset_codec!(
    IntradayAggDaily,
    read_intraday_agg_daily_parquet,
    write_intraday_agg_daily_parquet,
    validate_intraday_agg_daily_table,
    {
        security_id: id,
        trade_date: date,
        source_bar_mins: flag,
        valid_bars: flag,
        id_ret_first30m: opt_float,
        id_ret_last30m: opt_float,
        id_vol_share_first30m: opt_float,
        id_vol_share_last30m: opt_float,
        id_vol: opt_float,
        id_skew: opt_float,
        id_kurt: opt_float,
        id_down_vol_share: opt_float,
        id_corr_close_vol: opt_float,
        id_corr_ret_vol: opt_float,
        id_corr_ret_vol_lag1: opt_float,
        id_smart_vwap_ratio: opt_float,
        id_smart_q_vwap_ratio: opt_float,
        id_up_vol_share: opt_float,
        id_amihud: opt_float,
        id_path_efficiency: opt_float,
    }
);

fn check_finite(name: &str, value: Option<f64>) -> Result<(), StoreError> {
    if let Some(v) = value
        && !v.is_finite()
    {
        return Err(StoreError::InvariantViolation(format!(
            "intraday_agg_daily {name} must be finite when present, got {v}"
        )));
    }
    Ok(())
}

fn check_range(name: &str, value: Option<f64>, lo: f64, hi: f64) -> Result<(), StoreError> {
    check_finite(name, value)?;
    if let Some(v) = value
        && (v < lo || v > hi)
    {
        return Err(StoreError::InvariantViolation(format!(
            "intraday_agg_daily {name} out of range [{lo}, {hi}], got {v}"
        )));
    }
    Ok(())
}

fn check_min(name: &str, value: Option<f64>, lo: f64) -> Result<(), StoreError> {
    check_finite(name, value)?;
    if let Some(v) = value
        && v < lo
    {
        return Err(StoreError::InvariantViolation(format!(
            "intraday_agg_daily {name} must be >= {lo}, got {v}"
        )));
    }
    Ok(())
}

fn check_strict_gt(name: &str, value: Option<f64>, lo: f64) -> Result<(), StoreError> {
    check_finite(name, value)?;
    if let Some(v) = value
        && v <= lo
    {
        return Err(StoreError::InvariantViolation(format!(
            "intraday_agg_daily {name} must be > {lo}, got {v}"
        )));
    }
    Ok(())
}

pub fn validate_intraday_agg_daily_table(rows: &[IntradayAggDaily]) -> Result<(), StoreError> {
    validate_rows(
        INTRADAY_AGG_TABLE_STEM,
        rows,
        PartitionedDataset::key,
        |row| {
            let valid_range = match row.source_bar_mins {
                1 => 30..=240,
                5 => 12..=48,
                other => {
                    return Err(StoreError::InvariantViolation(format!(
                        "intraday_agg_daily {} {} invalid source_bar_mins {other}",
                        row.security_id, row.trade_date
                    )));
                }
            };
            if !valid_range.contains(&row.valid_bars) {
                return Err(StoreError::InvariantViolation(format!(
                    "intraday_agg_daily {} {} valid_bars {} outside {valid_range:?}",
                    row.security_id, row.trade_date, row.valid_bars
                )));
            }
            check_finite("id_ret_first30m", row.id_ret_first30m)?;
            check_finite("id_ret_last30m", row.id_ret_last30m)?;
            check_range(
                "id_vol_share_first30m",
                row.id_vol_share_first30m,
                NEG_BOUND_EPS,
                1.000_000_001,
            )?;
            check_range(
                "id_vol_share_last30m",
                row.id_vol_share_last30m,
                NEG_BOUND_EPS,
                1.000_000_001,
            )?;
            check_min("id_vol", row.id_vol, 0.0)?;
            check_finite("id_skew", row.id_skew)?;
            check_min("id_kurt", row.id_kurt, -2.000_000_001)?;
            check_range(
                "id_down_vol_share",
                row.id_down_vol_share,
                NEG_BOUND_EPS,
                1.000_000_001,
            )?;
            check_range(
                "id_corr_close_vol",
                row.id_corr_close_vol,
                -1.000_000_001,
                1.000_000_001,
            )?;
            check_range(
                "id_corr_ret_vol",
                row.id_corr_ret_vol,
                -1.000_000_001,
                1.000_000_001,
            )?;
            check_range(
                "id_corr_ret_vol_lag1",
                row.id_corr_ret_vol_lag1,
                -1.000_000_001,
                1.000_000_001,
            )?;
            check_strict_gt("id_smart_vwap_ratio", row.id_smart_vwap_ratio, -1.0)?;
            check_strict_gt("id_smart_q_vwap_ratio", row.id_smart_q_vwap_ratio, -1.0)?;
            check_range(
                "id_up_vol_share",
                row.id_up_vol_share,
                NEG_BOUND_EPS,
                1.000_000_001,
            )?;
            check_min("id_amihud", row.id_amihud, 0.0)?;
            check_range(
                "id_path_efficiency",
                row.id_path_efficiency,
                NEG_BOUND_EPS,
                1.000_000_001,
            )?;
            Ok(())
        },
    )
}

impl PartitionedDataset for IntradayAggDaily {
    const NAME: &'static str = INTRADAY_AGG_TABLE_STEM;
    const DIR: &'static str = INTRADAY_AGG_DIR;
    const START_DATE: Option<(i32, u8, u8)> = Some(INTRADAY_AGG_START_DATE);
    const SECURITY_TYPES: &'static [SecurityType] = &[SecurityType::Stock];

    fn key(&self) -> (SecurityId, TradeDate) {
        (self.security_id, self.trade_date)
    }

    fn read(path: &Path) -> Result<Vec<Self>, StoreError> {
        read_intraday_agg_daily_parquet(path)
    }

    fn write(path: &Path, rows: &[Self]) -> Result<(), StoreError> {
        write_intraday_agg_daily_parquet(path, rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> IntradayAggDaily {
        IntradayAggDaily {
            security_id: "600000.SH".parse().unwrap(),
            trade_date: TradeDate::from_ymd(2024, 6, 3).unwrap(),
            source_bar_mins: 1,
            valid_bars: 240,
            id_ret_first30m: Some(0.01),
            id_ret_last30m: Some(-0.005),
            id_vol_share_first30m: Some(0.25),
            id_vol_share_last30m: Some(0.18),
            id_vol: Some(0.02),
            id_skew: Some(0.5),
            id_kurt: Some(1.2),
            id_down_vol_share: Some(0.4),
            id_corr_close_vol: Some(0.3),
            id_corr_ret_vol: Some(-0.2),
            id_corr_ret_vol_lag1: Some(0.1),
            id_smart_vwap_ratio: Some(0.003),
            id_smart_q_vwap_ratio: Some(0.008),
            id_up_vol_share: Some(0.55),
            id_amihud: Some(0.001),
            id_path_efficiency: Some(0.45),
        }
    }

    #[test]
    fn intraday_agg_round_trip_and_invariant_checks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("2024.parquet");
        let row = sample();
        write_intraday_agg_daily_parquet(&path, std::slice::from_ref(&row)).unwrap();
        assert_eq!(
            read_intraday_agg_daily_parquet(&path).unwrap(),
            vec![row.clone()]
        );

        let mut bad_nan = row.clone();
        bad_nan.id_vol = Some(f64::NAN);
        assert!(validate_intraday_agg_daily_table(&[bad_nan]).is_err());

        let mut bad_inf = row.clone();
        bad_inf.id_skew = Some(f64::INFINITY);
        assert!(validate_intraday_agg_daily_table(&[bad_inf]).is_err());

        let mut bad_corr = row.clone();
        bad_corr.id_corr_close_vol = Some(1.5);
        assert!(validate_intraday_agg_daily_table(&[bad_corr]).is_err());

        let mut bad_share = row.clone();
        bad_share.id_up_vol_share = Some(-0.1);
        assert!(validate_intraday_agg_daily_table(&[bad_share]).is_err());

        let mut bad_kurt = row.clone();
        bad_kurt.id_kurt = Some(-2.5);
        assert!(validate_intraday_agg_daily_table(&[bad_kurt]).is_err());

        let mut bad_smart = row.clone();
        bad_smart.id_smart_vwap_ratio = Some(-1.0);
        assert!(validate_intraday_agg_daily_table(&[bad_smart]).is_err());

        let mut bad_mins = row.clone();
        bad_mins.source_bar_mins = 15;
        assert!(validate_intraday_agg_daily_table(&[bad_mins]).is_err());

        let mut bad_bars = row.clone();
        bad_bars.valid_bars = 20;
        assert!(validate_intraday_agg_daily_table(&[bad_bars]).is_err());

        let mut bad_bars_5m = row;
        bad_bars_5m.source_bar_mins = 5;
        bad_bars_5m.valid_bars = 49;
        assert!(validate_intraday_agg_daily_table(&[bad_bars_5m]).is_err());
    }
}
