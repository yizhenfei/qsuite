use crate::{BuiltinField, FactorError};
use qsuite_core::{RiskStatus, SecurityInfo, TradeDate, TradeStatus};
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
    pub calendar_offset: usize,
    pub loaded: LoadedColumns,
    pub dates: Vec<TradeDate>,
    pub eval_start_idx: usize,
    pub latest_trade_date: TradeDate,
    pub securities: Vec<SecurityInfo>,
    pub adj_factor: ColumnBuffer<f64>,
    pub trade_status: ColumnBuffer<Option<TradeStatus>>,
    pub risk_status: ColumnBuffer<Option<RiskStatus>>,
    pub sector_group: ColumnBuffer<u16>,
    pub industry_group: ColumnBuffer<u16>,
    pub subindustry_group: ColumnBuffer<u16>,
}
