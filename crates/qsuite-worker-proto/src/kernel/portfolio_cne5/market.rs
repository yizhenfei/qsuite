//! Pinned, close-to-close market view for portfolio attribution.
use std::{
    cell::OnceCell,
    collections::{BTreeMap, HashMap},
};

use arrow_array::{Array, Date32Array, Decimal64Array, RecordBatch, StringArray};
use qsuite_core::{
    CorporateAction, Decimal, FutureContract, FutureContractId, IndexDailyBar, IndexWeight,
    PRICE_SCALE, SecurityId, SecurityType, TradeDate, TradingCalendar,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind},
};
use qsuite_risk_cne5::portfolio::Market;
use qsuite_store::{DataStore, StoreError};
use rust_decimal::prelude::ToPrimitive;

#[cfg(test)]
pub(super) mod tests;

type Cached<T> = OnceCell<Result<T, StoreError>>;
type Closes = HashMap<TradeDate, HashMap<SecurityId, i64>>;
type Weights = BTreeMap<(SecurityId, TradeDate), Vec<(SecurityId, f64)>>;

pub(super) struct Snapshot<'a> {
    store: &'a DataStore,
    unlocked_end: TradeDate,
    calendar: TradingCalendar,
    dates: Option<(TradeDate, TradeDate)>,
    securities: HashMap<SecurityId, SecurityType>,
    factors: HashMap<TradeDate, Cne5FactorReturnRow>,
    exposures: Option<(i32, Vec<Cne5ExposureRow>)>,
    actions: Cached<Vec<CorporateAction>>,
    indices: Cached<Vec<IndexDailyBar>>,
    weights: Cached<Weights>,
    contracts: Cached<Vec<FutureContract>>,
    prices: Prices,
}

// Prices roll on the settlement date, one session before exposures roll.
#[derive(Default)]
struct Prices {
    year: i32,
    carry: Cached<Closes>,
    closes: Cached<Closes>,
    settlements: Cached<HashMap<(TradeDate, FutureContractId), Decimal>>,
}

impl Prices {
    fn roll(&mut self, t: TradeDate, end: TradeDate) {
        if self.year == end.year() {
            return;
        }
        let mut next = Self {
            year: end.year(),
            ..Self::default()
        };
        if self.year == t.year()
            && let Some(Ok(mut closes)) = self.closes.take()
        {
            let day = closes.remove(&t).unwrap_or_default();
            next.carry = OnceCell::from(Ok(HashMap::from([(t, day)])));
        }
        *self = next;
    }

    fn close(&self, store: &DataStore, id: SecurityId, date: TradeDate) -> Result<Decimal, String> {
        // A report starting on the first session of a year has no cached prior day.
        let prior = date.year() != self.year;
        let cache = if prior { &self.carry } else { &self.closes };
        let prices = cache
            .get_or_init(|| read_closes(store, date.year(), prior.then_some(date)))
            .as_ref()
            .map_err(|e| format!("{date} {id} 读取收盘价失败，{e}"))?;
        prices
            .get(&date)
            .and_then(|day| day.get(&id))
            .filter(|&&raw| raw > 0)
            .map(|&raw| Decimal::new(raw, PRICE_SCALE))
            .ok_or_else(|| format!("{date} {id} 缺少有效收盘价"))
    }
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T, StoreError> {
    batch
        .column_by_name(name)
        .and_then(|col| col.as_any().downcast_ref::<T>())
        .filter(|col| col.null_count() == 0)
        .ok_or_else(|| StoreError::InvariantViolation(format!("invalid daily_bar column {name}")))
}

fn read_closes(
    store: &DataStore,
    year: i32,
    only: Option<TradeDate>,
) -> Result<Closes, StoreError> {
    let mut closes = Closes::new();
    store.visit_daily_bar_columns(year, year, &["close"], |batch| {
        let ids = column::<StringArray>(batch, "security_id")?;
        let days = column::<Date32Array>(batch, "trade_date")?;
        let prices = column::<Decimal64Array>(batch, "close")?;
        for i in 0..batch.num_rows() {
            let day = days.value(i);
            if only.is_some_and(|d| day != d.days_since_epoch()) {
                continue;
            }
            let date = TradeDate::from_days_since_epoch(day)?;
            let id = SecurityId::parse(ids.value(i))?;
            closes.entry(date).or_default().insert(id, prices.value(i));
        }
        Ok(())
    })?;
    Ok(closes)
}

// The store validates strict (index, date, member) order. Never carry a
// constituent forward independently of the rest of its published basket.
fn normalize(rows: &[IndexWeight]) -> Result<Weights, StoreError> {
    let mut weights = Weights::new();
    for period in rows.chunk_by(|a, b| a.index_id == b.index_id && a.trade_date == b.trade_date) {
        let total: Decimal = period.iter().map(|row| row.weight).sum();
        if total <= Decimal::ZERO {
            continue;
        }
        let key = (period[0].index_id, period[0].trade_date);
        let mut basket = Vec::with_capacity(period.len());
        for row in period {
            let weight = (row.weight / total).to_f64().ok_or_else(|| {
                StoreError::InvariantViolation(format!(
                    "{} {} 权重溢出",
                    row.trade_date, row.index_id
                ))
            })?;
            basket.push((row.security_id, weight));
        }
        weights.insert(key, basket);
    }
    Ok(weights)
}

fn daily_return(start: Decimal, end: Decimal) -> Option<f64> {
    end.checked_div(start)?.checked_sub(Decimal::ONE)?.to_f64()
}

impl<'a> Snapshot<'a> {
    pub(super) fn new(store: &'a DataStore, unlocked_end: TradeDate) -> Result<Self, String> {
        if store.pinned_manifest_id().is_none() {
            return Err("CNE5 归因需要固定行情快照".into());
        }
        if !store
            .read_manifest()
            .map_err(|e| e.to_string())?
            .cne5_available()
        {
            return Err("行情快照缺少有效的 CNE5 暴露和因子收益".into());
        }
        let factors = store
            .read_cne5_factor_return()
            .map_err(|e| e.to_string())?
            .into_iter()
            .filter(|row| row.ret_kind == Cne5ReturnKind::C2c && row.trade_date < unlocked_end)
            .map(|row| (row.trade_date, row))
            .collect();
        let securities = store
            .read_security_info()
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|row| (row.security_id, row.security_type))
            .collect();
        Ok(Self {
            store,
            unlocked_end,
            factors,
            securities,
            calendar: store.read_trading_calendar().map_err(|e| e.to_string())?,
            dates: None,
            exposures: None,
            actions: OnceCell::new(),
            indices: OnceCell::new(),
            weights: OnceCell::new(),
            contracts: OnceCell::new(),
            prices: Prices::default(),
        })
    }

    fn dates(&self) -> Result<(TradeDate, TradeDate), String> {
        self.dates.ok_or_else(|| "尚未准备 CNE5 归因交易日".into())
    }

    fn adjusted_close(&self, id: SecurityId, date: TradeDate) -> Result<Decimal, String> {
        let close = self.prices.close(self.store, id, date)?;
        let actions = self
            .actions
            .get_or_init(|| self.store.read_corporate_action())
            .as_ref()
            .map_err(|e| format!("{date} {id} 读取复权事件失败，{e}"))?;
        let n = actions.partition_point(|row| (row.security_id, row.ex_date) <= (id, date));
        let factor = actions[..n]
            .last()
            .filter(|row| row.security_id == id)
            .map_or(Decimal::ONE, |row| row.cum_adj_factor);
        close
            .checked_mul(factor)
            .ok_or_else(|| format!("{date} {id} 后复权收盘价溢出"))
    }
}

impl Market for Snapshot<'_> {
    fn prepare(&mut self, t: TradeDate, end: TradeDate) -> Result<(), String> {
        self.dates = None;
        if end > self.unlocked_end {
            return Err(format!(
                "{t} 至 {end} 收益实现日超过解锁日 {}",
                self.unlocked_end
            ));
        }
        if !self.calendar.contains(t) || self.calendar.next_trade_date(t) != Some(end) {
            return Err(format!("{t} 和 {end} 必须为相邻交易日"));
        }
        if self
            .exposures
            .as_ref()
            .is_none_or(|(year, _)| *year != t.year())
        {
            self.exposures = None;
            let mut rows = self
                .store
                .read_cne5_exposure_year(t.year())
                .map_err(|e| format!("{t} 读取 CNE5 暴露失败，{e}"))?;
            // Only settled observations are eligible for this close-to-close view.
            rows.retain(|row| row.trade_date < self.unlocked_end);
            for row in &mut rows {
                row.specific_ret_o2o = None;
            }
            self.exposures = Some((t.year(), rows));
        }
        self.prices.roll(t, end);
        self.dates = Some((t, end));
        Ok(())
    }

    fn factors(&self) -> Option<&Cne5FactorReturnRow> {
        self.factors.get(&self.dates?.0)
    }

    fn exposure(&self, id: SecurityId) -> Option<&Cne5ExposureRow> {
        let (t, _) = self.dates?;
        let (_, rows) = self.exposures.as_ref()?;
        let i = rows
            .binary_search_by_key(&(id, t), |r| (r.security_id, r.trade_date))
            .ok()?;
        Some(&rows[i])
    }

    fn is_stock(&self, id: SecurityId) -> Result<bool, String> {
        let (t, _) = self.dates()?;
        match self.securities.get(&id) {
            Some(SecurityType::Stock) => Ok(true),
            Some(SecurityType::Etf) => Ok(false),
            Some(kind) => Err(format!("{t} {id} 不支持持仓类型 {kind}")),
            None => Err(format!("{t} {id} 缺少证券信息")),
        }
    }

    fn close_return(&self, id: SecurityId) -> Result<f64, String> {
        let (t, end) = self.dates()?;
        daily_return(self.adjusted_close(id, t)?, self.adjusted_close(id, end)?)
            .ok_or_else(|| format!("{t} 至 {end} {id} 后复权收盘收益溢出"))
    }

    fn index_return(&self, id: SecurityId) -> Result<f64, String> {
        let (t, end) = self.dates()?;
        let bars = self
            .indices
            .get_or_init(|| self.store.read_index_daily_bar())
            .as_ref()
            .map_err(|e| format!("{end} {id} 读取指数日线失败，{e}"))?;
        let i = bars
            .binary_search_by_key(&(id, end), |r| (r.index_id, r.trade_date))
            .map_err(|_| format!("{end} {id} 缺少指数日线"))?;
        // Match BacktestMarket's benchmark baseline even when a vendor revises pre_close.
        let previous = bars[..i]
            .last()
            .filter(|row| row.index_id == id && row.trade_date == t)
            .map_or(bars[i].pre_close, |row| row.close);
        daily_return(previous, bars[i].close)
            .ok_or_else(|| format!("{end} {id} 指数前收或收盘价无效"))
    }

    fn weights(&self, id: SecurityId) -> Result<&[(SecurityId, f64)], String> {
        let (t, _) = self.dates()?;
        let weights = self
            .weights
            .get_or_init(|| normalize(&self.store.read_index_weight()?))
            .as_ref()
            .map_err(|e| format!("{t} {id} 读取历史指数权重失败，{e}"))?;
        weights
            .range(..=(id, t))
            .next_back()
            .filter(|((index, _), _)| *index == id)
            .map(|(_, basket)| basket.as_slice())
            .ok_or_else(|| format!("{t} {id} 缺少历史指数权重"))
    }

    fn future(&self, id: FutureContractId) -> Result<(&FutureContract, Decimal), String> {
        let (t, end) = self.dates()?;
        let contracts = self
            .contracts
            .get_or_init(|| self.store.read_future_contract())
            .as_ref()
            .map_err(|e| format!("{t} {id} 读取期货合约失败，{e}"))?;
        let i = contracts
            .binary_search_by_key(&id, |r| r.contract_id)
            .map_err(|_| format!("{t} {id} 缺少期货合约"))?;
        let settlements = self
            .prices
            .settlements
            .get_or_init(|| {
                let bars = self.store.read_future_daily_bar_year(end.year())?;
                Ok(bars
                    .into_iter()
                    .map(|r| ((r.trade_date, r.contract_id), r.settle))
                    .collect())
            })
            .as_ref()
            .map_err(|e| format!("{end} {id} 读取期货结算价失败，{e}"))?;
        let settle = settlements
            .get(&(end, id))
            .copied()
            .ok_or_else(|| format!("{end} {id} 缺少期货结算价"))?;
        Ok((&contracts[i], settle))
    }
}
