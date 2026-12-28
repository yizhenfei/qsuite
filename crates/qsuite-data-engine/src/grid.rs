use super::*;
use qsuite_core::{IndexConstituent, SecurityInfo, SecurityType, TradeStatus};
use qsuite_factor::{BoolVal, ColumnBuffer};
use std::collections::{HashMap, HashSet};

pub(super) fn base_member(
    u: &UniverseSpec,
    ty: SecurityType,
    listed: bool,
    old_enough: bool,
    active: bool,
) -> bool {
    listed
        && match u {
            UniverseSpec::Index(_) => active,
            UniverseSpec::AllStock => ty == SecurityType::Stock && old_enough,
            UniverseSpec::AllEtf => ty == SecurityType::Etf && old_enough,
        }
}
pub(super) struct Grid {
    pub layout: Layout,
    pub securities: Vec<SecurityInfo>,
    pub fingerprint_columns: Option<FingerprintColumns>,
    pub dates: Vec<TradeDate>,
    pub calendar_offset: usize,
    pub eval_start_idx: usize,
    pub latest: TradeDate,
    pub membership: HashMap<SecurityId, Vec<IndexConstituent>>,
    pub has_active_constituents: bool,
}
pub(super) fn plan(snap: &ManifestSnapshot, c: &DataRequest) -> Result<Grid, DataEngineError> {
    let manifest = &snap.manifest;
    let for_signals = c.sim_context.is_none();
    let max_warmup_days = c.warmup_days;
    let latest = manifest.latest_trade_date()?;
    let end = c.eval_end.unwrap_or(latest);
    if c.eval_start > end {
        return Err(DataEngineError::InvalidConfig("start exceeds end".into()));
    }
    if end > latest {
        return Err(DataEngineError::DataError(
            "end exceeds data watermark".into(),
        ));
    }
    let calendar = &snap.calendar;
    let dates = calendar.dates();
    let start = dates.partition_point(|d| *d < c.eval_start);
    let stop = dates.partition_point(|d| *d <= end);
    let obs_start = qsuite_factor_types::eval::observation_range(start..stop, c.lookback()).start;
    let benchmark = c.resolved_benchmark();
    let securities = &snap.all_securities;
    let find_index = |id| {
        securities
            .iter()
            .find(|s| s.security_id == id && s.security_type == SecurityType::Index)
    };
    if find_index(benchmark).is_none() {
        return Err(DataEngineError::InvalidConfig(format!(
            "unknown benchmark index {benchmark}"
        )));
    }
    let mut membership = HashMap::<SecurityId, Vec<_>>::new();
    let mut has_active_constituents = true;
    if let UniverseSpec::Index(id) = c.universe {
        let index = find_index(id)
            .ok_or_else(|| DataEngineError::InvalidConfig(format!("unknown index {id}")))?;
        let no_active_constituents = || {
            DataEngineError::DataError(format!(
                "no active constituents for {id} in {}..={end}",
                c.eval_start
            ))
        };
        let eval_dates = &dates[start..stop];
        let listed_start = eval_dates.partition_point(|&d| d < index.list_date);
        let listed_stop = index.delist_date.map_or(eval_dates.len(), |delist| {
            eval_dates.partition_point(|&d| d < delist)
        });
        let listed_dates = eval_dates
            .get(listed_start..listed_stop)
            .unwrap_or_default();
        if !for_signals && (listed_dates.is_empty() || manifest.tables.index_constituent.is_none())
        {
            return Err(no_active_constituents());
        }
        has_active_constituents = false;
        for m in snap.constituents.iter().filter(|m| m.index_id == id) {
            if !has_active_constituents {
                let day = listed_dates.partition_point(|&d| d < m.in_date);
                has_active_constituents = listed_dates.get(day).is_some_and(|&d| m.is_active_on(d));
            }
            membership.entry(m.security_id).or_default().push(*m);
        }
        if !for_signals && !has_active_constituents {
            return Err(no_active_constituents());
        }
    }
    if for_signals && obs_start >= stop {
        return Err(DataEngineError::DataError(
            "no observation dates in range".into(),
        ));
    }
    if !for_signals && (stop - start < 2 || start == 0) {
        return Err(DataEngineError::DataError(
            "evaluation requires two trading dates and a prior observation".into(),
        ));
    }
    let (security_type, allowed_securities) = match &c.universe {
        UniverseSpec::Index(_) => {
            let first = dates[obs_start.saturating_sub(max_warmup_days)];
            let last = dates[stop - 1];
            let ids: HashSet<_> = membership
                .iter()
                .filter_map(|(&id, windows)| {
                    windows
                        .iter()
                        .any(|m| m.in_date <= last && m.out_date.is_none_or(|out| out > first))
                        .then_some(id)
                })
                .collect();
            (None, Some(ids))
        }
        UniverseSpec::AllStock => (Some(SecurityType::Stock), None),
        UniverseSpec::AllEtf => (Some(SecurityType::Etf), None),
    };
    let fp_window = match (&c.universe, c.sim_context) {
        (UniverseSpec::Index(_), Some(_)) => {
            Some((dates[start.saturating_sub(1)], dates[stop - 1]))
        }
        _ => None,
    };
    let load = obs_start.saturating_sub(max_warmup_days);
    let dates = dates[load..stop].to_vec();
    let securities: Vec<_> = securities
        .iter()
        .filter(|s| {
            matches!(s.security_type, SecurityType::Stock | SecurityType::Etf)
                && security_type.is_none_or(|ty| s.security_type == ty)
                && allowed_securities
                    .as_ref()
                    .is_none_or(|ids| ids.contains(&s.security_id))
        })
        .cloned()
        .collect();
    let fingerprint_columns = fp_window.and_then(|(fp_first, fp_last)| {
        let mut width = 0usize;
        let mut panel_to_fp = Vec::with_capacity(securities.len());
        for s in &securities {
            let in_eval_window = membership.get(&s.security_id).is_some_and(|windows| {
                windows
                    .iter()
                    .any(|m| m.in_date <= fp_last && m.out_date.is_none_or(|out| out > fp_first))
            });
            if in_eval_window {
                panel_to_fp.push(Some(width));
                width += 1;
            } else {
                panel_to_fp.push(None);
            }
        }
        (width != securities.len()).then_some(FingerprintColumns { width, panel_to_fp })
    });
    let axes = match c.universe {
        UniverseSpec::AllStock => vec![AssetAxis::Stock],
        UniverseSpec::AllEtf => vec![AssetAxis::Etf],
        UniverseSpec::Index(_) => {
            let mut axes = vec![AssetAxis::Stock];
            if securities
                .iter()
                .any(|s| s.security_type == SecurityType::Etf)
            {
                axes.push(AssetAxis::Etf)
            }
            axes
        }
    };
    let projection = allowed_securities.map(|_| {
        securities
            .iter()
            .map(|s| {
                let axis = usize::from(s.security_type == SecurityType::Etf);
                let col = snap
                    .securities(axes[axis])
                    .binary_search_by_key(&s.security_id, |s| s.security_id)
                    .unwrap();
                (axis, col)
            })
            .collect()
    });
    let parts = dates
        .chunk_by(|a, b| a.year() == b.year())
        .map(|d| TimePartition::Year(d[0].year()))
        .collect();
    let layout = Layout::new(snap, axes, parts, &dates, projection);
    Ok(Grid {
        layout,
        dates,
        securities,
        fingerprint_columns,
        calendar_offset: load,
        eval_start_idx: obs_start - load,
        latest,
        membership,
        has_active_constituents,
    })
}
pub(super) fn mask(
    panel: &MarketPanel,
    c: &DataRequest,
    membership: HashMap<SecurityId, Vec<IndexConstituent>>,
) -> Result<UniverseMask, DataEngineError> {
    let n = panel.securities.len();
    let dates = panel.cn_a_dates();
    let mut mask = Vec::with_capacity(n * dates.len());
    for (r, &date) in dates.iter().enumerate() {
        for (i, s) in panel.securities.iter().enumerate() {
            let listed = date >= s.list_date && s.delist_date.is_none_or(|d| date < d);
            let old_enough =
                date.days_since_epoch() - s.list_date.days_since_epoch() >= c.min_list_days;
            let active = membership
                .get(&s.security_id)
                .is_some_and(|ms| ms.iter().any(|m| m.is_active_on(date)));
            let member = base_member(&c.universe, s.security_type, listed, old_enough, active);
            mask.push(member && panel.trade_status.row(r)[i] == Some(TradeStatus::Trading));
        }
    }
    Ok(UniverseMask::new(dates.len(), n, mask)?)
}

pub(super) struct Layout {
    pub keys: Vec<Vec<BaseKey>>,
    widths: Vec<usize>,
    rows: Vec<(u16, u32)>,
    projection: Option<Vec<(usize, usize)>>,
}
impl Layout {
    pub fn new(
        snap: &ManifestSnapshot,
        axes: Vec<AssetAxis>,
        parts: Vec<TimePartition>,
        dates: &[TradeDate],
        projection: Option<Vec<(usize, usize)>>,
    ) -> Self {
        let widths = axes.iter().map(|&a| snap.securities(a).len()).collect();
        let keys = axes
            .into_iter()
            .map(|a| parts.iter().map(|&p| (snap.id.clone(), a, p)).collect())
            .collect();
        let mut rows = Vec::with_capacity(dates.len());
        for (i, &part) in parts.iter().enumerate() {
            let full = snap.dates(part);
            let first = full.partition_point(|d| *d < dates[0]);
            let stop = full.partition_point(|d| *d <= dates[dates.len() - 1]);
            rows.extend((first..stop).map(|t| {
                (
                    u16::try_from(i).expect("calendar partition index"),
                    t as u32,
                )
            }));
        }
        Self {
            keys,
            widths,
            rows,
            projection,
        }
    }
    pub fn has_projection(&self) -> bool {
        self.projection.is_some()
    }
    fn column<T: Copy>(
        &self,
        is_series: bool,
        get: impl Fn(&BaseKey) -> Arc<[T]>,
    ) -> ColumnBuffer<T> {
        let mut columns = self.keys.iter().zip(&self.widths).map(|(keys, &width)| {
            let cols = if is_series { 1 } else { width };
            let blocks = keys.iter().map(&get).collect();
            let rows = self
                .rows
                .iter()
                .map(|&(b, r)| (b, r * cols as u32))
                .collect();
            ColumnBuffer::Partitioned { blocks, rows, cols }
        });
        if !is_series && let Some(projection) = &self.projection {
            let axes: Vec<_> = columns.collect();
            let mut data = Vec::with_capacity(projection.len() * self.rows.len());
            for t in 0..self.rows.len() {
                data.extend(projection.iter().map(|&(axis, i)| *axes[axis].get(t, i)));
            }
            ColumnBuffer::contiguous(data, projection.len())
        } else {
            columns.next().unwrap()
        }
    }
    pub fn panel(
        &self,
        bases: &HashMap<BaseKey, Arc<PartitionBase>>,
        dates: Vec<TradeDate>,
        securities: Vec<SecurityInfo>,
        calendar_offset: usize,
        eval_start_idx: usize,
        latest_trade_date: TradeDate,
    ) -> MarketPanel {
        MarketPanel {
            market: qsuite_core::MarketDomain::CnA,
            interval: qsuite_core::BarInterval::D1,
            asset_ids: securities
                .iter()
                .map(|s| s.security_id.to_string())
                .collect(),
            loaded: Default::default(),
            bar_times: dates
                .into_iter()
                .map(qsuite_core::BarTime::from_cn_a_trade_date)
                .collect(),
            securities,
            calendar_offset,
            eval_start_idx,
            latest_bar_time: qsuite_core::BarTime::from_cn_a_trade_date(latest_trade_date),
            adj_factor: self.column(false, |k| bases[k].adj_factor.clone()),
            trade_status: self.column(false, |k| bases[k].trade_status.clone()),
            risk_status: self.column(false, |k| bases[k].risk_status.clone()),
            sector_group: self.column(false, |k| bases[k].sector_group.clone()),
            industry_group: self.column(false, |k| bases[k].industry_group.clone()),
            subindustry_group: self.column(false, |k| bases[k].subindustry_group.clone()),
        }
    }
    pub fn field_column(
        &self,
        blocks: &HashMap<BlockKey, Arc<FieldBlock>>,
        field: qsuite_factor::BuiltinField,
        benchmark: SecurityId,
    ) -> ColumnBuffer<f64> {
        self.column(series(field), |k| {
            let (FieldBlock::Numeric(v) | FieldBlock::Series(v)) =
                blocks[&BlockKey::new(k, field, benchmark)].as_ref()
            else {
                unreachable!()
            };
            v.clone()
        })
    }
    pub fn bool_column(
        &self,
        blocks: &HashMap<BlockKey, Arc<FieldBlock>>,
        field: qsuite_factor::BuiltinField,
        benchmark: SecurityId,
    ) -> ColumnBuffer<BoolVal> {
        self.column(false, |k| {
            let FieldBlock::Boolean(v) = blocks[&BlockKey::new(k, field, benchmark)].as_ref()
            else {
                unreachable!()
            };
            v.clone()
        })
    }
    pub fn raw_sim_column(
        &self,
        blocks: &HashMap<RawSimKey, Arc<[f64]>>,
        col: RawSimCol,
    ) -> ColumnBuffer<f64> {
        self.column(false, |k| blocks[&RawSimKey::new(k, col)].clone())
    }
    pub fn attach(
        &self,
        panel: &mut MarketPanel,
        blocks: &HashMap<BlockKey, Arc<FieldBlock>>,
        field: qsuite_factor::BuiltinField,
        benchmark: SecurityId,
    ) {
        let block = |key: &BaseKey| blocks[&BlockKey::new(key, field, benchmark)].as_ref();
        match block(&self.keys[0][0]) {
            FieldBlock::Boolean(_) => {
                panel
                    .loaded
                    .boolean
                    .insert(field, self.bool_column(blocks, field, benchmark));
            }
            _ => {
                panel
                    .loaded
                    .numeric
                    .insert(field, self.field_column(blocks, field, benchmark));
            }
        }
    }
}
