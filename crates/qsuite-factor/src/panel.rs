use crate::{BuiltinField, FactorError};
use qsuite_core::{
    BarInterval, BarTime, MarketDomain, RiskStatus, SecurityInfo, TradeDate, TradeStatus,
};
use std::{collections::HashMap, sync::Arc};

#[derive(Debug, Clone)]
pub enum ColumnBuffer<T> {
    Contiguous {
        data: Vec<T>,
        cols: usize,
    },
    Partitioned {
        blocks: Vec<Arc<[T]>>,
        rows: Vec<(u16, u32)>,
        cols: usize,
    },
}
pub type RowTableView<T> = ColumnBuffer<T>;

impl<T> ColumnBuffer<T> {
    pub fn contiguous(data: Vec<T>, cols: usize) -> Self {
        assert!(data.is_empty() || (cols != 0 && data.len().is_multiple_of(cols)));
        Self::Contiguous { data, cols }
    }
    pub fn rows(&self) -> usize {
        match self {
            Self::Contiguous { data, cols } => data.len().checked_div(*cols).unwrap_or(0),
            Self::Partitioned { rows, .. } => rows.len(),
        }
    }
    pub fn cols(&self) -> usize {
        match self {
            Self::Contiguous { cols, .. } | Self::Partitioned { cols, .. } => *cols,
        }
    }
    pub fn row(&self, t: usize) -> &[T] {
        match self {
            Self::Contiguous { data, cols } => &data[t * cols..(t + 1) * cols],
            Self::Partitioned { blocks, rows, cols } => {
                let (b, off) = rows[t];
                &blocks[b as usize][off as usize..off as usize + cols]
            }
        }
    }
    pub fn get(&self, t: usize, i: usize) -> &T {
        &self.row(t)[i]
    }
    pub fn len(&self) -> usize {
        match self {
            Self::Contiguous { data, .. } => data.len(),
            Self::Partitioned { rows, cols, .. } => rows.len() * cols,
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn iter(&self) -> impl Iterator<Item = &T> {
        (0..self.rows()).flat_map(|t| self.row(t))
    }
}
impl<T> std::ops::Index<usize> for ColumnBuffer<T> {
    type Output = T;
    fn index(&self, k: usize) -> &T {
        match self {
            Self::Contiguous { data, .. } => &data[k],
            Self::Partitioned { cols, .. } => self.get(k / cols, k % cols),
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct LoadedColumns {
    pub numeric: HashMap<BuiltinField, ColumnBuffer<f64>>,
    pub boolean: HashMap<BuiltinField, ColumnBuffer<BoolVal>>,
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
            rows: panel.rows(),
            cols: panel.cols(),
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
    pub market: MarketDomain,
    pub interval: BarInterval,
    pub bar_times: Vec<BarTime>,
    pub asset_ids: Vec<String>,
    pub calendar_offset: usize,
    pub loaded: LoadedColumns,
    pub eval_start_idx: usize,
    pub latest_bar_time: BarTime,
    pub securities: Vec<SecurityInfo>,
    pub adj_factor: ColumnBuffer<f64>,
    pub trade_status: ColumnBuffer<Option<TradeStatus>>,
    pub risk_status: ColumnBuffer<Option<RiskStatus>>,
    pub sector_group: ColumnBuffer<u16>,
    pub industry_group: ColumnBuffer<u16>,
    pub subindustry_group: ColumnBuffer<u16>,
}

pub fn is_base_investable(
    panel: &MarketPanel,
    mask: &UniverseMask,
    row: usize,
    col: usize,
) -> bool {
    if row >= panel.rows()
        || col >= panel.securities.len()
        || row >= mask.rows()
        || col >= mask.cols()
    {
        return false;
    }
    if !mask.get(row, col)
        || *panel.risk_status.get(row, col) != Some(RiskStatus::Normal)
        || *panel.trade_status.get(row, col) != Some(TradeStatus::Trading)
    {
        return false;
    }
    let Some(volumes) = panel.loaded.numeric.get(&BuiltinField::AdjVolume) else {
        return false;
    };
    if row >= volumes.rows() || col >= volumes.cols() {
        return false;
    }
    let vol = *volumes.get(row, col);
    vol.is_finite()
        && vol > 0.0
        && panel.securities[col].delist_date.is_none_or(|delist| {
            panel.bar_times[row]
                .to_cn_a_trade_date()
                .is_ok_and(|date| date < delist)
        })
}

pub fn fill_base_investable_row(
    panel: &MarketPanel,
    mask: &UniverseMask,
    row: usize,
    out: &mut [bool],
) {
    out.fill(false);
    if row >= panel.rows() || row >= mask.rows() || out.len() != panel.securities.len() {
        return;
    }
    let Some(volumes) = panel.loaded.numeric.get(&BuiltinField::AdjVolume) else {
        return;
    };
    if row >= volumes.rows() || volumes.cols() != panel.securities.len() {
        return;
    }
    let date = panel.bar_times[row]
        .to_cn_a_trade_date()
        .expect("cn_a bar_time");
    let mask_row = mask.row(row);
    let risk_row = panel.risk_status.row(row);
    let trade_row = panel.trade_status.row(row);
    let vol_row = volumes.row(row);
    for (col, security) in panel.securities.iter().enumerate() {
        let vol = vol_row[col];
        out[col] = mask_row[col]
            && risk_row[col] == Some(RiskStatus::Normal)
            && trade_row[col] == Some(TradeStatus::Trading)
            && vol.is_finite()
            && vol > 0.0
            && security.delist_date.is_none_or(|delist| date < delist);
    }
}

impl MarketPanel {
    pub fn rows(&self) -> usize {
        self.bar_times.len()
    }

    pub fn cols(&self) -> usize {
        if !self.asset_ids.is_empty() {
            self.asset_ids.len()
        } else {
            self.securities.len()
        }
    }

    pub fn cn_a_dates(&self) -> Vec<TradeDate> {
        self.bar_times
            .iter()
            .map(|bt| bt.to_cn_a_trade_date().expect("cn_a bar_time"))
            .collect()
    }

    pub fn latest_trade_date(&self) -> TradeDate {
        self.latest_bar_time
            .to_cn_a_trade_date()
            .expect("cn_a bar_time")
    }

    pub fn index_of_date(&self, date: TradeDate) -> Result<usize, usize> {
        self.bar_times
            .binary_search(&BarTime::from_cn_a_trade_date(date))
    }
}
