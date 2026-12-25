use crate::DataEngineError;
use crate::PartitionBase;
use qsuite_core::{RiskStatus, SecurityId, SecurityType, TradeDate, TradeStatus};
use qsuite_factor::{BoolVal, BuiltinField, FieldSet, MISSING_GROUP, MarketPanel};
#[cfg(test)]
use qsuite_factor::{ColumnBuffer, LoadedColumns};
use qsuite_store::DataStore;
use std::collections::HashMap;
#[cfg(test)]
use std::collections::HashSet;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct Buffers {
    pub numeric: HashMap<BuiltinField, Vec<f64>>,
    pub boolean: HashMap<BuiltinField, Vec<BoolVal>>,
}
#[cfg(test)]
impl Buffers {
    pub fn contiguous(self, cols: usize) -> LoadedColumns {
        LoadedColumns {
            numeric: self
                .numeric
                .into_iter()
                .map(|(f, v)| {
                    (
                        f,
                        ColumnBuffer::contiguous(v, if crate::series(f) { 1 } else { cols }),
                    )
                })
                .collect(),
            boolean: self
                .boolean
                .into_iter()
                .map(|(f, v)| (f, ColumnBuffer::contiguous(v, cols)))
                .collect(),
        }
    }
}
type Window = (TradeDate, Option<TradeDate>, u16, u16, u16);
pub(crate) struct Metadata {
    actions: HashMap<SecurityId, Vec<qsuite_core::CorporateAction>>,
    assignments: HashMap<SecurityId, Vec<Window>>,
    pub(super) shares: HashMap<SecurityId, Vec<qsuite_core::ShareCapital>>,
    pub(super) has_security_ownership: bool,
    pub(super) ownership:
        HashMap<SecurityId, Vec<(TradeDate, Option<TradeDate>, qsuite_core::OwnershipType)>>,
}

pub(crate) mod tushare;

struct TradingDayRows {
    start: i32,
    rows: Vec<usize>,
}

impl TradingDayRows {
    fn new(dates: &[TradeDate]) -> Self {
        let start = dates[0].days_since_epoch();
        let end = dates[dates.len() - 1].days_since_epoch();
        let mut rows = vec![usize::MAX; (end - start) as usize + 1];
        for (row, date) in dates.iter().enumerate() {
            rows[(date.days_since_epoch() - start) as usize] = row;
        }
        Self { start, rows }
    }

    fn get(&self, day: i32) -> Option<usize> {
        let row = *self.rows.get(day.wrapping_sub(self.start) as usize)?;
        (row != usize::MAX).then_some(row)
    }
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

#[cfg(test)]
#[derive(Debug, Clone, Default)]
pub struct PanelFilter<'a> {
    pub security_type: Option<SecurityType>,
    pub allowed_securities: Option<&'a HashSet<SecurityId>>,
}

#[cfg(test)]
pub fn load_filtered_with_timing(
    store: &DataStore,
    eval_start: TradeDate,
    eval_end: TradeDate,
    warmup_days: usize,
    benchmark_id: Option<SecurityId>,
    filter: &PanelFilter<'_>,
) -> Result<(MarketPanel, PanelLoadTiming), DataEngineError> {
    if eval_start > eval_end {
        return Err(DataEngineError::DataError(
            "reversed evaluation interval".into(),
        ));
    }
    let latest_trade_date = store.read_manifest()?.latest_trade_date()?;
    if eval_end > latest_trade_date {
        return Err(DataEngineError::DataError(
            "interval extends past latest trade date".into(),
        ));
    }
    let calendar = store.read_trading_calendar()?;
    let start = calendar.dates().partition_point(|d| *d < eval_start);
    let end = calendar.dates().partition_point(|d| *d <= eval_end);
    if start >= end {
        return Err(DataEngineError::DataError(
            "no trading days in [eval_start, eval_end]".into(),
        ));
    }
    let load = start.saturating_sub(warmup_days);
    let dates = calendar.dates()[load..end].to_vec();
    let mut securities = store.read_security_info()?;
    let started = Instant::now();
    let metadata = Metadata::read(store)?;
    securities.retain(|s| {
        matches!(s.security_type, SecurityType::Stock | SecurityType::Etf)
            && filter.security_type.is_none_or(|ty| s.security_type == ty)
            && filter
                .allowed_securities
                .is_none_or(|ids| ids.contains(&s.security_id))
    });
    securities.sort_by_key(|s| s.security_id);
    let mut timing = PanelLoadTiming {
        rows: dates.len(),
        cols: securities.len(),
        ..Default::default()
    };
    let base = math::load_base(store, &metadata, &dates, &securities, &mut timing)?;
    let n = securities.len();
    let mut panel = MarketPanel {
        market: qsuite_core::MarketDomain::CnA,
        interval: qsuite_core::BarInterval::D1,
        asset_ids: securities
            .iter()
            .map(|s| s.security_id.to_string())
            .collect(),
        calendar_offset: load,
        bar_times: dates
            .into_iter()
            .map(qsuite_core::BarTime::from_cn_a_trade_date)
            .collect(),
        securities,
        eval_start_idx: start - load,
        latest_bar_time: qsuite_core::BarTime::from_cn_a_trade_date(latest_trade_date),
        loaded: Default::default(),
        adj_factor: ColumnBuffer::contiguous(base.adj_factor.to_vec(), n),
        trade_status: ColumnBuffer::contiguous(base.trade_status.to_vec(), n),
        risk_status: ColumnBuffer::contiguous(base.risk_status.to_vec(), n),
        sector_group: ColumnBuffer::contiguous(base.sector_group.to_vec(), n),
        industry_group: ColumnBuffer::contiguous(base.industry_group.to_vec(), n),
        subindustry_group: ColumnBuffer::contiguous(base.subindustry_group.to_vec(), n),
    };
    let fields = BuiltinField::ALL
        .iter()
        .copied()
        .filter(|f| {
            f.dataset().is_none()
                && f.supported_markets()
                    .supports(qsuite_core::MarketDomain::CnA)
        })
        .collect();
    panel.loaded = load_columns(
        store,
        &metadata,
        &panel,
        benchmark_id.unwrap_or(qsuite_factor::DEFAULT_BENCHMARK_INDEX.parse()?),
        &fields,
        &mut Default::default(),
    )?
    .contiguous(n);
    timing.total = started.elapsed();
    Ok((panel, timing))
}
mod math {
    #![allow(clippy::float_arithmetic)]
    use super::*;
    use qsuite_core::{ADJ_FACTOR_SCALE, CorporateAction, Decimal, PRICE_SCALE, to_scaled_i64};
    use qsuite_store::StoreError;
    use std::collections::{HashMap, hash_map::Entry};
    use std::hash::Hash;

    fn intern_group<K: Eq + Hash>(
        groups: &mut HashMap<K, u16>,
        name: K,
    ) -> Result<u16, DataEngineError> {
        let next = groups.len();
        match groups.entry(name) {
            Entry::Occupied(entry) => Ok(*entry.get()),
            Entry::Vacant(entry) if next + 1 < usize::from(MISSING_GROUP) => {
                Ok(*entry.insert(next as u16))
            }
            Entry::Vacant(_) => Err(DataEngineError::DataError(
                "too many distinct industry groups".into(),
            )),
        }
    }

    fn scaled_price(v: i64) -> f64 {
        v as f64 / 10_000.0
    }

    fn price(v: Decimal) -> Result<f64, DataEngineError> {
        Ok(scaled_price(to_scaled_i64(v, PRICE_SCALE)?))
    }
    impl Metadata {
        pub(crate) fn read(store: &DataStore) -> Result<Self, DataEngineError> {
            let mut actions: HashMap<SecurityId, Vec<CorporateAction>> = HashMap::new();
            for a in store.read_corporate_action()? {
                actions.entry(a.security_id).or_default().push(a);
            }
            for history in actions.values_mut() {
                history.sort_by_key(|a| a.ex_date);
            }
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
            let records = match store.read_share_capital() {
                Ok(records) => records,
                Err(StoreError::InvariantViolation(msg))
                    if msg == "share_capital missing from manifest" =>
                {
                    vec![]
                }
                Err(e) => return Err(e.into()),
            };
            let mut shares = HashMap::new();
            for r in records {
                shares.entry(r.security_id).or_insert_with(Vec::new).push(r);
            }
            let (has_security_ownership, ownership_records) = match store.read_security_ownership()
            {
                Ok(records) => (true, records),
                Err(StoreError::InvariantViolation(msg))
                    if msg == "security_ownership missing from manifest" =>
                {
                    (false, Vec::new())
                }
                Err(e) => return Err(e.into()),
            };
            let mut ownership = HashMap::new();
            for r in ownership_records {
                ownership
                    .entry(r.security_id)
                    .or_insert_with(Vec::new)
                    .push((r.in_date, r.out_date, r.ownership_type));
            }

            Ok(Self {
                actions,
                assignments,
                shares,
                has_security_ownership,
                ownership,
            })
        }
    }

    pub(crate) fn load_base(
        store: &DataStore,
        metadata: &Metadata,
        dates: &[TradeDate],
        securities: &[qsuite_core::SecurityInfo],
        timing: &mut PanelLoadTiming,
    ) -> Result<PartitionBase, DataEngineError> {
        let stage = Instant::now();
        let cols = securities.len();
        let cells = dates
            .len()
            .checked_mul(cols)
            .filter(|&n| u32::try_from(n).is_ok())
            .ok_or_else(|| DataEngineError::DataError("partition size overflow".into()))?;
        let mut adj_factor = vec![1.0; cells];
        let mut trade_status = vec![None; cells];
        let mut risk_status = vec![None; cells];
        let mut sector_group = vec![MISSING_GROUP; cells];
        let mut industry_group = vec![MISSING_GROUP; cells];
        let mut subindustry_group = vec![MISSING_GROUP; cells];
        let mut count = 0;
        visit(
            store,
            dates,
            securities,
            &["trade_status", "risk_status"],
            |batch, rows| {
                count += batch.num_rows();
                let trade = column::<StringArray>(batch, "trade_status")?;
                let risk = column::<StringArray>(batch, "risk_status")?;
                for &(i, k) in rows {
                    trade_status[k] = Some(trade.value(i).parse::<TradeStatus>()?);
                    risk_status[k] = Some(risk.value(i).parse::<RiskStatus>()?);
                }
                Ok(())
            },
        )?;
        timing.daily_bar_rows += count;
        timing.read_daily_bar += stage.elapsed();
        let stage = Instant::now();
        for (i, s) in securities.iter().enumerate() {
            let windows = metadata.assignments.get(&s.security_id);
            let mut history = metadata
                .actions
                .get(&s.security_id)
                .into_iter()
                .flatten()
                .peekable();
            let mut factor = 1.0;

            for (t, &date) in dates.iter().enumerate() {
                let k = t * cols + i;
                if let Some(windows) = windows
                    && let Some(&(_, _, sector, industry, subindustry)) = windows
                        .iter()
                        .find(|(from, to, _, _, _)| *from <= date && to.is_none_or(|d| date < d))
                {
                    sector_group[k] = sector;
                    industry_group[k] = industry;
                    subindustry_group[k] = subindustry;
                }

                while history.peek().is_some_and(|a| a.ex_date <= date) {
                    factor =
                        to_scaled_i64(history.next().unwrap().cum_adj_factor, ADJ_FACTOR_SCALE)?
                            as f64
                            / 10_000_000_000.0;
                }
                adj_factor[k] = factor;
            }
        }
        timing.populate_matrix += stage.elapsed();
        Ok(PartitionBase {
            adj_factor: adj_factor.into(),
            trade_status: trade_status.into(),
            risk_status: risk_status.into(),
            sector_group: sector_group.into(),
            industry_group: industry_group.into(),
            subindustry_group: subindustry_group.into(),
        })
    }
    use BuiltinField::*;
    use arrow_array::{
        Array, BooleanArray, Date32Array, Decimal64Array, Int64Array, RecordBatch, StringArray,
    };

    fn column<'a, T: Array + 'static>(
        batch: &'a RecordBatch,
        name: &str,
    ) -> Result<&'a T, StoreError> {
        batch
            .column_by_name(name)
            .and_then(|a| a.as_any().downcast_ref())
            .ok_or_else(|| {
                StoreError::InvariantViolation(format!("invalid daily_bar column '{name}'"))
            })
    }

    pub(crate) fn visit(
        store: &DataStore,
        dates: &[TradeDate],
        securities: &[qsuite_core::SecurityInfo],
        names: &[&str],
        mut visitor: impl FnMut(&RecordBatch, &[(usize, usize)]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let first = dates[0];
        let last = dates[dates.len() - 1];
        let rows = TradingDayRows::new(dates);
        let cols: HashMap<_, _> = securities
            .iter()
            .enumerate()
            .map(|(i, s)| (s.security_id.to_string(), i))
            .collect();
        let mut cells = Vec::new();
        store.visit_daily_bar_columns(first.year(), last.year(), names, |batch| {
            let ids = column::<StringArray>(batch, "security_id")?;
            let days = column::<Date32Array>(batch, "trade_date")?;
            cells.clear();
            cells.reserve(batch.num_rows());
            let mut last_id = None;
            let mut current = None;
            for i in 0..batch.num_rows() {
                let id = ids.value(i);
                if last_id != Some(id) {
                    last_id = Some(id);
                    current = cols.get(id).map(|&col| {
                        let s = &securities[col];
                        (
                            col,
                            s.list_date.days_since_epoch(),
                            s.delist_date.map_or(i32::MAX, TradeDate::days_since_epoch),
                        )
                    });
                }
                let Some((col, list, delist)) = current else {
                    continue;
                };
                let day = days.value(i);
                if day >= list
                    && day < delist
                    && let Some(row) = rows.get(day)
                {
                    cells.push((i, row * securities.len() + col));
                }
            }
            visitor(batch, &cells)
        })
    }

    pub(crate) struct Bars<'a> {
        open: Option<&'a Decimal64Array>,
        high: Option<&'a Decimal64Array>,
        low: Option<&'a Decimal64Array>,
        close: Option<&'a Decimal64Array>,
        amount: Option<&'a Decimal64Array>,
        pre_close: Option<&'a Decimal64Array>,
        volume: Option<&'a Int64Array>,
        limit_up: Option<&'a Decimal64Array>,
        limit_down: Option<&'a Decimal64Array>,
        limited: Option<&'a BooleanArray>,
    }
    impl<'a> Bars<'a> {
        pub(crate) fn new(batch: &'a RecordBatch) -> Result<Self, StoreError> {
            fn optional<'b, T: Array + 'static>(
                b: &'b RecordBatch,
                n: &str,
            ) -> Result<Option<&'b T>, StoreError> {
                b.column_by_name(n).map(|_| column(b, n)).transpose()
            }
            Ok(Self {
                open: optional(batch, "open")?,
                high: optional(batch, "high")?,
                low: optional(batch, "low")?,
                close: optional(batch, "close")?,
                amount: optional(batch, "amount")?,
                pre_close: optional(batch, "pre_close")?,
                volume: optional(batch, "volume")?,
                limit_up: optional(batch, "limit_up")?,
                limit_down: optional(batch, "limit_down")?,
                limited: optional(batch, "has_price_limit")?,
            })
        }
        pub(crate) fn raw_close(&self, i: usize) -> i64 {
            self.close.expect("projected close").value(i)
        }
        pub(crate) fn raw_amount(&self, i: usize) -> i64 {
            self.amount.expect("projected amount").value(i)
        }
        pub(crate) fn locked_up(&self, i: usize) -> bool {
            self.limited(i)
                && self.high.expect("projected high").value(i)
                    == self.limit_up.expect("projected limit").value(i)
                && self.low.expect("projected low").value(i)
                    == self.limit_up.expect("projected limit").value(i)
        }
        pub(crate) fn volume(&self, i: usize) -> i64 {
            self.volume.expect("projected volume").value(i)
        }
        pub(crate) fn limited(&self, i: usize) -> bool {
            self.limited.expect("projected has_price_limit").value(i)
        }
        pub(crate) fn value(&self, f: BuiltinField, i: usize, factor: f64) -> f64 {
            let read =
                |a: Option<&Decimal64Array>| scaled_price(a.expect("projected price").value(i));
            match f {
                AdjOpen => read(self.open) * factor,
                AdjHigh => read(self.high) * factor,
                AdjLow => read(self.low) * factor,
                AdjClose => read(self.close) * factor,
                RawClose => read(self.close),
                PreClose => read(self.pre_close),
                Amount => read(self.amount),
                AdjVolume => self.volume(i) as f64 / factor,
                AdjVwap if self.volume(i) > 0 => {
                    (read(self.amount) / self.volume(i) as f64)
                        .clamp(read(self.low), read(self.high))
                        * factor
                }
                LimitUp if self.limited(i) => read(self.limit_up),
                LimitDown if self.limited(i) => read(self.limit_down),
                AdjVwap | LimitUp | LimitDown => f64::NAN,
                _ => unreachable!(),
            }
        }
    }

    fn project(field: BuiltinField) -> &'static [&'static str] {
        match field {
            AdjOpen => &["open"],
            AdjHigh => &["high"],
            AdjLow => &["low"],
            AdjClose | RawClose => &["close"],
            AdjVolume => &["volume"],
            AdjVwap => &["amount", "volume", "low", "high"],
            Amount => &["amount"],
            PreClose => &["pre_close"],
            HasPriceLimit => &["has_price_limit"],
            LimitUp => &["limit_up", "has_price_limit"],
            LimitDown => &["limit_down", "has_price_limit"],
            _ => &[],
        }
    }

    pub(crate) fn load_columns(
        store: &DataStore,
        metadata: &Metadata,
        p: &MarketPanel,
        benchmark: SecurityId,
        fields: &FieldSet,
        timing: &mut crate::PanelLoadTimingSummary,
    ) -> Result<Buffers, DataEngineError> {
        let started = Instant::now();
        let dates = p.cn_a_dates();
        let mut out = tushare::load_tushare_columns(store, p, fields.iter().copied())?;
        let n = p.securities.len();
        let cells = p.adj_factor.len();
        let mut projection = Vec::new();
        for &field in fields.iter().filter(|f| f.dataset().is_none()) {
            projection.extend_from_slice(project(field));
            match field {
                IsSt => {
                    out.boolean.insert(
                        field,
                        p.risk_status
                            .iter()
                            .map(|v| v.map_or(BoolVal::Missing, |s| (s == RiskStatus::St).into()))
                            .collect(),
                    );
                }
                HasPriceLimit => {
                    out.boolean.insert(field, vec![BoolVal::Missing; cells]);
                }
                BenchOpen | BenchClose | BenchAmount => {
                    out.numeric.insert(field, vec![f64::NAN; dates.len()]);
                }
                _ => {
                    out.numeric.insert(field, vec![f64::NAN; cells]);
                }
            }
        }
        if [BenchOpen, BenchClose, BenchAmount]
            .iter()
            .any(|f| fields.contains(f))
        {
            let stage = Instant::now();
            for b in store.read_index_daily_bar()? {
                if b.index_id == benchmark
                    && let Ok(t) = dates.binary_search(&b.trade_date)
                {
                    for (f, v) in [
                        (BenchOpen, b.open),
                        (BenchClose, b.close),
                        (BenchAmount, b.amount),
                    ] {
                        if let Some(values) = out.numeric.get_mut(&f) {
                            values[t] = price(v)?;
                        }
                    }
                }
            }
            timing.read_index_bar_us += crate::dur_us(stage.elapsed());
        }
        if let Some(days) = out.numeric.get_mut(&ListDays) {
            for (i, s) in p.securities.iter().enumerate() {
                for (t, &date) in dates.iter().enumerate() {
                    if date >= s.list_date && s.delist_date.is_none_or(|d| date < d) {
                        days[t * n + i] =
                            f64::from(date.days_since_epoch() - s.list_date.days_since_epoch());
                    }
                }
            }
        }
        if fields.contains(&Cap) || fields.contains(&CircCap) {
            let shares = &metadata.shares;
            let [mut cap, mut circ_cap] = out.numeric.get_disjoint_mut([&Cap, &CircCap]);
            for (i, s) in p.securities.iter().enumerate() {
                let Some(history) = shares.get(&s.security_id) else {
                    continue;
                };
                if s.security_type != SecurityType::Stock {
                    continue;
                }
                let mut next = history.iter().peekable();
                let mut current = None;
                for (t, &date) in dates.iter().enumerate() {
                    while next.peek().is_some_and(|r| r.change_date <= date) {
                        current = next.next();
                    }
                    let k = t * n + i;
                    if p.trade_status[k] == Some(TradeStatus::Trading)
                        && let Some(r) = current
                    {
                        if let Some(v) = &mut cap {
                            v[k] = r.total_shares as f64;
                        }
                        if r.circulating_shares > 0
                            && let Some(v) = &mut circ_cap
                        {
                            v[k] = r.circulating_shares as f64;
                        }
                    }
                }
            }
        }
        let mut daily = Vec::new();
        for (&field, values) in &mut out.numeric {
            if matches!(field, Cap | CircCap | FreeCap) {
                if let Some(close) = p.loaded.numeric.get(&RawClose) {
                    for (v, &price) in values.iter_mut().zip(close.iter()) {
                        let shares = *v;
                        *v = price * shares;
                    }
                    continue;
                }
                projection.push("close");
            } else if project(field).is_empty() {
                continue;
            }
            daily.push((field, values));
        }
        if !projection.is_empty() {
            let stage = Instant::now();
            let mut limited = out.boolean.get_mut(&HasPriceLimit);
            visit(store, &dates, &p.securities, &projection, |batch, rows| {
                let bars = Bars::new(batch)?;
                if let Some(flags) = limited.as_mut() {
                    for &(i, k) in rows {
                        flags[k] = bars.limited(i).into();
                    }
                }
                for &(i, k) in rows {
                    if p.trade_status[k] != Some(TradeStatus::Trading) {
                        continue;
                    }
                    let factor = p.adj_factor[k];
                    for (field, values) in &mut daily {
                        values[k] = match field {
                            Cap | CircCap | FreeCap => bars.value(RawClose, i, 1.0) * values[k],
                            _ => bars.value(*field, i, factor),
                        };
                    }
                }
                Ok(())
            })?;
            timing.read_daily_bar_us += crate::dur_us(stage.elapsed());
        }
        timing.total_us += crate::dur_us(started.elapsed());
        Ok(out)
    }
    pub(crate) fn load_raw_sim_columns(
        store: &DataStore,
        dates: &[TradeDate],
        securities: &[qsuite_core::SecurityInfo],
        trade_status: &[Option<TradeStatus>],
        cols: &[crate::RawSimCol],
        timing: &mut crate::PanelLoadTimingSummary,
    ) -> Result<HashMap<crate::RawSimCol, Vec<f64>>, DataEngineError> {
        use crate::RawSimCol;
        let cells = dates.len() * securities.len();
        let mut out: HashMap<RawSimCol, Vec<f64>> = cols
            .iter()
            .map(|&col| (col, vec![f64::NAN; cells]))
            .collect();
        if cols.is_empty() || cells == 0 {
            return Ok(out);
        }
        let names: Vec<&str> = cols.iter().map(|c| c.column_name()).collect();
        let stage = Instant::now();
        visit(store, dates, securities, &names, |batch, rows| {
            let bars = Bars::new(batch)?;
            for &(i, k) in rows {
                if trade_status[k] != Some(TradeStatus::Trading) {
                    continue;
                }
                for &col in cols {
                    let value = match col {
                        RawSimCol::Open => bars.value(AdjOpen, i, 1.0),
                        RawSimCol::Low => bars.value(AdjLow, i, 1.0),
                        RawSimCol::High => bars.value(AdjHigh, i, 1.0),
                    };
                    out.get_mut(&col).unwrap()[k] = value;
                }
            }
            Ok(())
        })?;
        timing.read_daily_bar_us += crate::dur_us(stage.elapsed());
        Ok(out)
    }
}
pub(crate) use math::{Bars, load_base, load_columns, load_raw_sim_columns, visit};
