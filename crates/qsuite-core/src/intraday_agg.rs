use crate::{SecurityId, TradeDate};

/// Earliest historical trade date covered by `intraday_agg_daily`.
pub const INTRADAY_AGG_START_DATE: (i32, u8, u8) = (2010, 1, 4);

/// Daily dimensionless intraday microstructure features derived offline from `minute_bar`.
///
/// Optional floating-point fields store pure statistical aggregates only (no prices, amounts,
/// or ledger values). `None` serializes as Parquet `null` and loads into `MarketPanel` as `NaN`.
#[derive(Clone, Debug, PartialEq)]
pub struct IntradayAggDaily {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub source_bar_mins: i32,
    pub valid_bars: i32,
    pub id_ret_first30m: Option<f64>,
    pub id_ret_last30m: Option<f64>,
    pub id_vol_share_first30m: Option<f64>,
    pub id_vol_share_last30m: Option<f64>,
    pub id_vol: Option<f64>,
    pub id_skew: Option<f64>,
    pub id_kurt: Option<f64>,
    pub id_down_vol_share: Option<f64>,
    pub id_corr_close_vol: Option<f64>,
    pub id_corr_ret_vol: Option<f64>,
    pub id_corr_ret_vol_lag1: Option<f64>,
    pub id_smart_vwap_ratio: Option<f64>,
    pub id_smart_q_vwap_ratio: Option<f64>,
    pub id_up_vol_share: Option<f64>,
    pub id_amihud: Option<f64>,
    pub id_path_efficiency: Option<f64>,
}
