use crate::FactorError;
use qsuite_core::{RiskStatus, SecurityId, SecurityInfo, SecurityType, TradeDate, TradeStatus};
use qsuite_store::DataStore;
use std::collections::HashSet;
use std::time::{Duration, Instant};

pub(crate) mod tushare;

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
    pub dataset_store: Option<DataStore>,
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

#[derive(Debug, Clone, Default)]
pub struct PanelLoadTiming {
    pub total: Duration,
    pub init_and_meta: Duration,
    pub read_corporate_action: Duration,
    pub read_daily_bar: Duration,
    pub read_index_bar: Duration,
    pub populate_matrix: Duration,
    pub rows: usize,
    pub cols: usize,
    pub daily_bar_rows: usize,
}

#[derive(Debug, Clone, Default)]
pub struct PanelFilter<'a> {
    pub security_type: Option<SecurityType>,
    pub allowed_securities: Option<&'a HashSet<SecurityId>>,
}

impl MarketPanel {
    pub fn release_eval_only_fields(&mut self) {
        for values in [
            &mut self.raw_open,
            &mut self.raw_high,
            &mut self.raw_low,
            &mut self.last_adj_close,
        ] {
            values.clear();
            values.shrink_to_fit();
        }
        self.volume.clear();
        self.volume.shrink_to_fit();
    }

    pub fn load(
        store: &DataStore,
        eval_start: TradeDate,
        eval_end: TradeDate,
        warmup_days: usize,
        benchmark_id: Option<SecurityId>,
    ) -> Result<Self, FactorError> {
        Self::load_with_timing(store, eval_start, eval_end, warmup_days, benchmark_id)
            .map(|(panel, _)| panel)
    }

    pub fn load_with_timing(
        store: &DataStore,
        eval_start: TradeDate,
        eval_end: TradeDate,
        warmup_days: usize,
        benchmark_id: Option<SecurityId>,
    ) -> Result<(Self, PanelLoadTiming), FactorError> {
        Self::load_filtered_with_timing(
            store,
            eval_start,
            eval_end,
            warmup_days,
            benchmark_id,
            &PanelFilter::default(),
        )
    }

    pub fn load_filtered_with_timing(
        store: &DataStore,
        eval_start: TradeDate,
        eval_end: TradeDate,
        warmup_days: usize,
        benchmark_id: Option<SecurityId>,
        filter: &PanelFilter<'_>,
    ) -> Result<(Self, PanelLoadTiming), FactorError> {
        let started = Instant::now();
        if eval_start > eval_end {
            return Err(FactorError::DataError(
                "reversed evaluation interval".into(),
            ));
        }
        let latest_trade_date = store.read_manifest()?.latest_trade_date()?;
        if eval_end > latest_trade_date {
            return Err(FactorError::DataError(
                "interval extends past latest trade date".into(),
            ));
        }
        let calendar = store.read_trading_calendar()?;
        let start = calendar.dates().partition_point(|d| *d < eval_start);
        let end = calendar.dates().partition_point(|d| *d <= eval_end);
        if start >= end {
            return Err(FactorError::DataError(
                "no trading days in [eval_start, eval_end]".into(),
            ));
        }
        let load = start.saturating_sub(warmup_days);
        let dates = calendar.dates()[load..end].to_vec();
        let mut securities = store.read_security_info()?;
        securities.retain(|s| {
            matches!(s.security_type, SecurityType::Stock | SecurityType::Etf)
                && filter.security_type.is_none_or(|ty| s.security_type == ty)
                && filter
                    .allowed_securities
                    .is_none_or(|ids| ids.contains(&s.security_id))
        });
        securities.sort_by_key(|s| s.security_id);
        let rows = dates.len();
        let cells = rows
            .checked_mul(securities.len())
            .ok_or_else(|| FactorError::DataError("panel size overflow".into()))?;
        let mut panel = Self {
            dataset_store: Some(store.clone()),
            dates,
            securities,
            eval_start_idx: start - load,
            latest_trade_date,
            adj_open: vec![f64::NAN; cells],
            adj_high: vec![f64::NAN; cells],
            adj_low: vec![f64::NAN; cells],
            adj_close: vec![f64::NAN; cells],
            adj_vwap: vec![f64::NAN; cells],
            adj_volume: vec![f64::NAN; cells],
            adj_factor: vec![1.0; cells],
            amount: vec![f64::NAN; cells],
            cap: vec![f64::NAN; cells],
            circ_cap: vec![f64::NAN; cells],
            raw_open: vec![f64::NAN; cells],
            raw_high: vec![f64::NAN; cells],
            raw_low: vec![f64::NAN; cells],
            raw_close: vec![f64::NAN; cells],
            pre_close: vec![f64::NAN; cells],
            limit_up: vec![f64::NAN; cells],
            limit_down: vec![f64::NAN; cells],
            list_days: vec![f64::NAN; cells],
            last_adj_close: vec![f64::NAN; cells],
            volume: vec![0; cells],
            trade_status: vec![None; cells],
            risk_status: vec![None; cells],
            sector_group: vec![MISSING_GROUP; cells],
            industry_group: vec![MISSING_GROUP; cells],
            subindustry_group: vec![MISSING_GROUP; cells],
            has_price_limit: vec![BoolVal::Missing; cells],
            is_st: vec![BoolVal::Missing; cells],
            bench_open: vec![f64::NAN; rows],
            bench_close: vec![f64::NAN; rows],
            bench_amount: vec![f64::NAN; rows],
        };
        let benchmark = benchmark_id.unwrap_or(DEFAULT_BENCHMARK_INDEX.parse()?);
        let mut timing = PanelLoadTiming {
            init_and_meta: started.elapsed(),
            rows,
            cols: panel.securities.len(),
            ..Default::default()
        };
        math::populate(&mut panel, store, benchmark, &mut timing)?;
        timing.total = started.elapsed();
        Ok((panel, timing))
    }
}

mod math {
    #![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
    use super::*;
    use qsuite_core::{ADJ_FACTOR_SCALE, CorporateAction, Decimal, PRICE_SCALE, to_scaled_i64};
    use qsuite_store::StoreError;
    use std::collections::{HashMap, hash_map::Entry};
    use std::hash::Hash;

    fn intern_group<K: Eq + Hash>(
        groups: &mut HashMap<K, u16>,
        name: K,
    ) -> Result<u16, FactorError> {
        let next = groups.len();
        match groups.entry(name) {
            Entry::Occupied(entry) => Ok(*entry.get()),
            Entry::Vacant(entry) if next + 1 < usize::from(MISSING_GROUP) => {
                Ok(*entry.insert(next as u16))
            }
            Entry::Vacant(_) => Err(FactorError::DataError(
                "too many distinct industry groups".into(),
            )),
        }
    }

    fn scaled_price(v: i64) -> f64 {
        v as f64 / 10_000.0
    }

    fn price(v: Decimal) -> Result<f64, FactorError> {
        Ok(scaled_price(to_scaled_i64(v, PRICE_SCALE)?))
    }
    pub(super) fn populate(
        p: &mut MarketPanel,
        store: &DataStore,
        benchmark: SecurityId,
        timing: &mut PanelLoadTiming,
    ) -> Result<(), FactorError> {
        let stage = Instant::now();
        let security_ids: HashSet<_> = p.securities.iter().map(|s| s.security_id).collect();
        let mut actions: HashMap<SecurityId, Vec<CorporateAction>> = HashMap::new();
        for a in store.read_corporate_action()? {
            if security_ids.contains(&a.security_id) {
                actions.entry(a.security_id).or_default().push(a);
            }
        }
        timing.read_corporate_action = stage.elapsed();

        let stage = Instant::now();
        let cols = p.securities.len();
        let columns = p
            .securities
            .iter()
            .enumerate()
            .map(|(col, s)| {
                (
                    s.security_id.to_string(),
                    (
                        col,
                        s.list_date.days_since_epoch(),
                        s.delist_date.map(TradeDate::days_since_epoch),
                    ),
                )
            })
            .collect::<HashMap<_, _>>();
        let first = p.dates[0];
        let last = p.dates[p.dates.len() - 1];
        let first_day = first.days_since_epoch();
        let last_day = last.days_since_epoch();
        if p.dates.len() > u32::MAX as usize {
            return Err(FactorError::DataError("panel date index overflow".into()));
        }
        let mut rows = vec![u32::MAX; (last_day - first_day) as usize + 1];
        for (row, date) in p.dates.iter().enumerate() {
            rows[(date.days_since_epoch() - first_day) as usize] = row as u32;
        }
        timing.daily_bar_rows = store.scan_daily_bar_range(first.year(), last.year(), |batch| {
            for i in 0..batch.num_rows() {
                let Some(&(col, listed, delisted)) = columns.get(batch.security_id(i)) else {
                    continue;
                };
                let day = batch.trade_date_days(i);
                if day < first_day
                    || day > last_day
                    || day < listed
                    || delisted.is_some_and(|end| day >= end)
                {
                    continue;
                }
                let row = rows[(day - first_day) as usize];
                if row == u32::MAX {
                    continue;
                }
                let k = row as usize * cols + col;
                let trade_status = match batch.trade_status(i) {
                    "trading" => TradeStatus::Trading,
                    "suspended" => TradeStatus::Suspended,
                    status => status.parse().map_err(StoreError::from)?,
                };
                let risk_status = match batch.risk_status(i) {
                    "normal" => RiskStatus::Normal,
                    "st" => RiskStatus::St,
                    "delisting" => RiskStatus::Delisting,
                    status => status.parse().map_err(StoreError::from)?,
                };
                let has_price_limit = batch.has_price_limit(i);
                p.trade_status[k] = Some(trade_status);
                p.risk_status[k] = Some(risk_status);
                p.volume[k] = batch.volume(i);
                p.has_price_limit[k] = has_price_limit.into();
                p.is_st[k] = (risk_status == RiskStatus::St).into();
                if trade_status == TradeStatus::Trading {
                    p.raw_open[k] = scaled_price(batch.open_scaled(i));
                    p.raw_high[k] = scaled_price(batch.high_scaled(i));
                    p.raw_low[k] = scaled_price(batch.low_scaled(i));
                    p.raw_close[k] = scaled_price(batch.close_scaled(i));
                    p.pre_close[k] = scaled_price(batch.pre_close_scaled(i));
                    p.amount[k] = scaled_price(batch.amount_scaled(i));
                    if has_price_limit {
                        p.limit_up[k] = scaled_price(batch.limit_up_scaled(i));
                        p.limit_down[k] = scaled_price(batch.limit_down_scaled(i));
                    }
                }
            }
            Ok(())
        })?;
        timing.read_daily_bar = stage.elapsed();

        let stage = Instant::now();
        for b in store.read_index_daily_bar()? {
            if b.index_id == benchmark
                && let Ok(t) = p.dates.binary_search(&b.trade_date)
            {
                p.bench_open[t] = price(b.open)?;
                p.bench_close[t] = price(b.close)?;
                p.bench_amount[t] = price(b.amount)?;
            }
        }
        timing.read_index_bar = stage.elapsed();

        let stage = Instant::now();
        let records = match store.read_security_industry() {
            Ok(records) => records,
            Err(StoreError::InvariantViolation(message))
                if message == "security_industry missing from manifest" =>
            {
                Vec::new()
            }
            Err(error) => return Err(error.into()),
        };
        let mut assignments = HashMap::<SecurityId, Vec<_>>::new();
        let mut sectors = HashMap::new();
        let mut industries = HashMap::new();
        let mut subindustries = HashMap::new();
        for record in records {
            if security_ids.contains(&record.security_id) {
                let sector = intern_group(&mut sectors, record.sector)?;
                let industry = intern_group(&mut industries, record.industry)?;
                let subindustry = intern_group(&mut subindustries, record.subindustry)?;
                assignments.entry(record.security_id).or_default().push((
                    record.in_date,
                    record.out_date,
                    sector,
                    industry,
                    subindustry,
                ));
            }
        }
        let records = match store.read_share_capital() {
            Ok(records) => records,
            Err(StoreError::InvariantViolation(message))
                if message == "share_capital missing from manifest" =>
            {
                Vec::new()
            }
            Err(error) => return Err(error.into()),
        };
        let mut share_capital = HashMap::<SecurityId, Vec<_>>::new();
        for record in records {
            if security_ids.contains(&record.security_id) {
                share_capital
                    .entry(record.security_id)
                    .or_default()
                    .push(record);
            }
        }
        for (i, s) in p.securities.iter().enumerate() {
            let windows = assignments.get(&s.security_id);
            let mut history = actions.remove(&s.security_id).unwrap_or_default();
            history.sort_by_key(|a| a.ex_date);
            let mut history = history.into_iter().peekable();
            let mut shares = share_capital
                .remove(&s.security_id)
                .unwrap_or_default()
                .into_iter()
                .peekable();
            let mut current_shares = None;
            let mut factor = 1.0;
            let mut last = f64::NAN;
            for (t, &date) in p.dates.iter().enumerate() {
                let k = t * cols + i;
                if let Some(windows) = windows
                    && let Some(&(_, _, sector, industry, subindustry)) = windows
                        .iter()
                        .find(|(from, to, _, _, _)| *from <= date && to.is_none_or(|d| date < d))
                {
                    p.sector_group[k] = sector;
                    p.industry_group[k] = industry;
                    p.subindustry_group[k] = subindustry;
                }
                p.last_adj_close[k] = last;
                while history.peek().is_some_and(|a| a.ex_date <= date) {
                    factor =
                        to_scaled_i64(history.next().unwrap().cum_adj_factor, ADJ_FACTOR_SCALE)?
                            as f64
                            / 10_000_000_000.0;
                }
                p.adj_factor[k] = factor;
                while shares.peek().is_some_and(|row| row.change_date <= date) {
                    let row = shares.next().unwrap();
                    current_shares = Some((row.total_shares, row.circulating_shares));
                }
                if date < s.list_date || s.delist_date.is_some_and(|d| date >= d) {
                    continue;
                }
                p.list_days[k] =
                    f64::from(date.days_since_epoch() - s.list_date.days_since_epoch());
                if p.trade_status[k] != Some(TradeStatus::Trading) {
                    continue;
                }
                if s.security_type == SecurityType::Stock
                    && p.raw_close[k].is_finite()
                    && let Some((total_shares, circ_shares)) = current_shares
                {
                    p.cap[k] = p.raw_close[k] * total_shares as f64;
                    if circ_shares > 0 {
                        p.circ_cap[k] = p.raw_close[k] * circ_shares as f64;
                    }
                }
                p.adj_open[k] = p.raw_open[k] * factor;
                p.adj_high[k] = p.raw_high[k] * factor;
                p.adj_low[k] = p.raw_low[k] * factor;
                p.adj_close[k] = p.raw_close[k] * factor;
                let volume = p.volume[k];
                p.adj_volume[k] = volume as f64 / factor;
                if volume > 0 {
                    p.adj_vwap[k] =
                        (p.amount[k] / volume as f64).clamp(p.raw_low[k], p.raw_high[k]) * factor;
                    last = p.adj_close[k];
                    p.last_adj_close[k] = last;
                }
            }
        }
        timing.populate_matrix = stage.elapsed();
        Ok(())
    }
}
