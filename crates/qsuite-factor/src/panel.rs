use crate::{BuiltinField, FactorError};
use qsuite_core::{RiskStatus, SecurityInfo, TradeDate, TradeStatus};
use std::collections::HashMap;

#[derive(Debug, Default, Clone)]
pub struct LoadedColumns {
    pub numeric: HashMap<BuiltinField, Vec<f64>>,
    pub forecast_is_loss: Option<Vec<BoolVal>>,
}

pub type PanelView<'a> = &'a MarketPanel;

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoolVal {
    False = 0,
    True = 1,
    Missing = 2,
}

impl From<bool> for BoolVal {
    fn from(value: bool) -> Self {
        if value { Self::True } else { Self::False }
    }
}

pub const MISSING_GROUP: u16 = u16::MAX;
pub const DEFAULT_BENCHMARK_INDEX: &str = "000300.SH";

#[derive(Debug, Clone)]
pub struct UniverseMask {
    rows: usize,
    cols: usize,
    mask: Vec<bool>,
}

impl UniverseMask {
    pub fn new(rows: usize, cols: usize, mask: Vec<bool>) -> Result<Self, FactorError> {
        if rows.checked_mul(cols) != Some(mask.len()) {
            return Err(FactorError::DataError("invalid universe dimensions".into()));
        }
        Ok(Self { rows, cols, mask })
    }

    pub fn all_trading(panel: &MarketPanel) -> Self {
        Self {
            rows: panel.dates.len(),
            cols: panel.securities.len(),
            mask: panel
                .trade_status
                .iter()
                .map(|s| *s == Some(TradeStatus::Trading))
                .collect(),
        }
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn cols(&self) -> usize {
        self.cols
    }

    pub fn row(&self, t: usize) -> &[bool] {
        &self.mask[t * self.cols..(t + 1) * self.cols]
    }

    pub fn get(&self, t: usize, i: usize) -> bool {
        self.row(t)[i]
    }
}

#[derive(Debug, Clone)]
pub struct MarketPanel {
    pub loaded: LoadedColumns,
    pub dates: Vec<TradeDate>,
    pub eval_start_idx: usize,
    pub latest_trade_date: TradeDate,
    pub securities: Vec<SecurityInfo>,
    pub adj_open: Vec<f64>,
    pub adj_high: Vec<f64>,
    pub adj_low: Vec<f64>,
    pub adj_close: Vec<f64>,
    pub adj_vwap: Vec<f64>,
    pub adj_volume: Vec<f64>,
    pub adj_factor: Vec<f64>,
    pub amount: Vec<f64>,
    pub cap: Vec<f64>,
    pub circ_cap: Vec<f64>,
    pub raw_open: Vec<f64>,
    pub raw_high: Vec<f64>,
    pub raw_low: Vec<f64>,
    pub raw_close: Vec<f64>,
    pub pre_close: Vec<f64>,
    pub limit_up: Vec<f64>,
    pub limit_down: Vec<f64>,
    pub list_days: Vec<f64>,
    pub last_adj_close: Vec<f64>,
    pub volume: Vec<i64>,
    pub trade_status: Vec<Option<TradeStatus>>,
    pub risk_status: Vec<Option<RiskStatus>>,
    pub sector_group: Vec<u16>,
    pub industry_group: Vec<u16>,
    pub subindustry_group: Vec<u16>,
    pub has_price_limit: Vec<BoolVal>,
    pub is_st: Vec<BoolVal>,
    pub bench_open: Vec<f64>,
    pub bench_close: Vec<f64>,
    pub bench_amount: Vec<f64>,
}
