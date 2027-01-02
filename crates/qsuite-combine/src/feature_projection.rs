//! Shared pre-model transform. Each row in the plan is an absolute panel row.
//! The plan controls work, never which stocks fit a particular column.
use crate::{CombineError, FeatureNeutralizeConfig, FeatureNeutralizeSummary};
use qsuite_core::{MarketDomain, SecurityId, TradeDate};
use qsuite_data_engine::DataView;
use qsuite_factor::{BuiltinField, MISSING_GROUP, MarketPanel};
use qsuite_store::DataStore;
use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
    time::Instant,
};

#[derive(Default)]
pub struct FeaturePlan {
    width: usize,
    roles: BTreeMap<usize, Vec<u8>>,
}

impl FeaturePlan {
    pub fn new(width: usize) -> Self {
        Self {
            width,
            ..Self::default()
        }
    }

    /// Overlapping folds can consume the same observation with different columns.
    /// Bit 0 denotes history, bit 1 denotes the actual prediction day.
    pub fn include(
        &mut self,
        rows: Range<usize>,
        columns: &[usize],
        prediction: bool,
    ) -> Result<(), CombineError> {
        if columns.iter().any(|&i| i >= self.width) {
            return Err(CombineError::InvalidConfig(
                "feature_neutralize column outside model".into(),
            ));
        }
        for day in rows {
            let entries = self.roles.entry(day).or_insert_with(|| vec![0; self.width]);
            for &i in columns {
                entries[i] |= if prediction { 2 } else { 1 };
            }
        }
        Ok(())
    }
}

struct Observations {
    store: DataStore,
    styles: Vec<usize>,
    sector: bool,
    securities: HashMap<SecurityId, usize>,
    dates: Vec<TradeDate>,
    rows: Vec<usize>,
    start: usize,
    // At most one year. Slots are indexed by panel column, not file order.
    sectors: Vec<u32>,
    values: Vec<f32>,
    bytes: u64,
}

impl Observations {
    fn load(&mut self, row: usize, n: usize) -> Result<usize, CombineError> {
        let pos = self
            .rows
            .binary_search(&row)
            .map_err(|_| CombineError::Data("unplanned CNE5 date".into()))?;
        if pos >= self.start && pos - self.start < self.sectors.len() / n {
            return Ok((pos - self.start) * n);
        }
        let k = self.styles.len();
        let limit = (64 * 1024 * 1024 / (n * (k + 1) * size_of::<u32>())).max(1);
        let days = &self.dates[pos..];
        let len = days
            .partition_point(|d| d.year() == days[0].year())
            .min(limit);
        self.start = pos;
        self.sectors.clear();
        self.sectors.resize(len * n, 0);
        self.values.clear();
        self.values.resize(len * n * k, 0.);
        self.bytes += self
            .store
            .visit_cne5_observations(
                &days[..len],
                &self.styles,
                self.sector,
                |offset, id, group, values| {
                    if let Some(col) = self.securities.get(&id) {
                        let i = offset * n + col;
                        self.sectors[i] = group;
                        self.values[i * k..(i + 1) * k].copy_from_slice(values);
                    }
                },
            )
            .map_err(|e| CombineError::Data(format!("feature_neutralize {}: {e}", days[0])))?;
        Ok(0)
    }
}

#[derive(Default)]
struct Work {
    groups: u64,
    decompositions: u64,
    columns: u64,
    micros: u128,
}

pub struct FeatureProjector {
    plan: FeaturePlan,
    cne5: Option<Observations>,
    summary: FeatureNeutralizeSummary,
    work: Work,
    observation_days: Vec<TradeDate>,
    sectors: Vec<u32>,
    values: Vec<[f64; 10]>,
}

impl FeatureProjector {
    /// Panel-only callers can use sector_size. A CNE5 projection must have an
    /// immutable market view, including when the caller is replaying a model.
    pub fn new(
        view: Option<&DataView>,
        panel: &MarketPanel,
        config: &FeatureNeutralizeConfig,
        plan: FeaturePlan,
    ) -> Result<Self, CombineError> {
        config.validate()?;
        if panel.market != MarketDomain::CnA {
            return Err(CombineError::InvalidConfig(
                "feature_neutralize requires cn_a".into(),
            ));
        }
        if let Some(view) = view {
            config.validate_universe(&view.universe.to_string())?;
        }
        let n = panel.securities.len();
        if n == 0
            || plan
                .roles
                .last_key_value()
                .is_some_and(|(&d, _)| d >= panel.rows())
        {
            return Err(CombineError::Data(
                "invalid feature_neutralize panel dimensions".into(),
            ));
        }
        let cne5 = if config.is_cne5() {
            let view = view.ok_or_else(|| {
                CombineError::Data("feature_neutralize requires a pinned CNE5 view".into())
            })?;
            let source = view
                .sample_source
                .as_ref()
                .ok_or_else(|| CombineError::Data("missing CNE5 sample source".into()))?;
            let (_, store) = source
                .store()
                .open_snapshot(Some(view.manifest_id.as_str()))
                .map_err(|e| CombineError::Data(e.to_string()))?;
            let rows = plan.roles.keys().copied().collect::<Vec<_>>();
            let dates = rows
                .iter()
                .map(|&r| {
                    panel.bar_times[r]
                        .to_cn_a_trade_date()
                        .map_err(|e| CombineError::Data(e.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            store
                .cne5_observation_digest(&dates)
                .map_err(|e| CombineError::Data(e.to_string()))?;
            Some(Observations {
                store,
                styles: config.style_indices(),
                sector: config.controls_sector(),
                rows,
                dates,
                securities: panel
                    .securities
                    .iter()
                    .enumerate()
                    .map(|(i, s)| (s.security_id, i))
                    .collect(),
                start: 0,
                sectors: Vec::new(),
                values: Vec::new(),
                bytes: 0,
            })
        } else {
            if !panel.loaded.numeric.contains_key(&BuiltinField::CircCap) {
                return Err(CombineError::Data(
                    "feature_neutralize requires circ_cap".into(),
                ));
            }
            None
        };
        Ok(Self {
            plan,
            cne5,
            summary: FeatureNeutralizeSummary::default(),
            work: Work::default(),
            observation_days: Vec::new(),
            sectors: vec![0; n],
            values: vec![[0.; 10]; n],
        })
    }

    pub fn roles(&self, row: usize) -> &[u8] {
        self.plan.roles.get(&row).map_or(&[], Vec::as_slice)
    }

    /// Input is column-major, with one entry per panel security (NaN outside
    /// the base pool). Only reported columns contribute to OOS quality counts.
    pub fn apply(
        &mut self,
        panel: &MarketPanel,
        row: usize,
        reference: &[bool],
        columns: &mut [Vec<f64>],
        report: &[bool],
    ) -> Result<(), CombineError> {
        if columns.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        let n = self.sectors.len();
        if reference.len() != n
            || report.len() != columns.len()
            || columns.iter().any(|c| c.len() != n)
            || !self.plan.roles.contains_key(&row)
        {
            return Err(CombineError::Data(
                "invalid feature_neutralize input shape or date".into(),
            ));
        }
        let date = panel.bar_times[row]
            .to_cn_a_trade_date()
            .map_err(|e| CombineError::Data(e.to_string()))?;
        let k = if let Some(obs) = self.cne5.as_mut() {
            let begin = obs.load(row, n)?;
            let k = obs.styles.len();
            self.sectors.copy_from_slice(&obs.sectors[begin..begin + n]);
            for (dst, src) in self
                .values
                .iter_mut()
                .zip(obs.values[begin * k..(begin + n) * k].chunks_exact(k))
            {
                for (v, &s) in dst.iter_mut().zip(src) {
                    *v = f64::from(s);
                }
            }
            k
        } else {
            let caps = panel.loaded.numeric[&BuiltinField::CircCap].row(row);
            for (i, (&group, &cap)) in panel.sector_group.row(row).iter().zip(caps).enumerate() {
                self.sectors[i] = if group != MISSING_GROUP && cap.is_finite() && cap > 0. {
                    self.values[i][0] = cap.ln_1p();
                    u32::from(group) + 1
                } else {
                    0
                };
            }
            1
        };
        let summary = &mut self.summary;
        for (column, &emit) in columns.iter().zip(report) {
            if !emit {
                continue;
            }
            summary.column_days += 1;
            for (i, &value) in column.iter().enumerate().filter(|(i, _)| reference[*i]) {
                summary.reference_cells += 1;
                if !value.is_finite() {
                    summary.missing_features += 1;
                } else if self.sectors[i] == 0 {
                    summary.uncovered_exposures += 1;
                }
            }
        }
        let stats = qsuite_risk_cne5::feature::residualize_reported(
            columns,
            reference,
            &self.sectors,
            &self.values,
            k,
            report,
        )
        .map_err(|e| CombineError::Data(format!("feature_neutralize {date}: {e}")))?;
        self.work.groups += stats.groups;
        self.work.decompositions += stats.decompositions;
        self.work.columns += columns.len() as u64;
        if report.iter().any(|&r| r) {
            self.observation_days.push(date);
            summary.rank_deficient_columns += stats.rank_deficient_columns;
            summary.recomputed_columns += stats.recomputed_columns;
            summary.max_error_f64 = summary.max_error_f64.max(stats.max_error_f64);
            summary.max_error_f32 = summary.max_error_f32.max(stats.max_error_f32);
            summary.insufficient_columns += stats.insufficient_columns;
            summary.zero_columns += stats.zero_columns;
            summary.valid_cells += stats.valid_cells;
        }
        self.work.micros += start.elapsed().as_micros();
        Ok(())
    }

    pub fn take_summary(&mut self) -> Result<FeatureNeutralizeSummary, CombineError> {
        let mut summary = std::mem::take(&mut self.summary);
        if let Some(obs) = self.cne5.as_ref() {
            summary.observation_digest = Some(
                obs.store
                    .cne5_observation_digest(&self.observation_days)
                    .map_err(|e| CombineError::Data(e.to_string()))?,
            );
        }
        self.observation_days.clear();
        Ok(summary)
    }

    pub fn work_log(&self) -> String {
        format!(
            "特征中性化 {} 列日，{} 组有效样本，{} 次分解，{} µs，选列压缩块合计 {} 字节",
            self.work.columns,
            self.work.groups,
            self.work.decompositions,
            self.work.micros,
            self.cne5.as_ref().map_or(0, |obs| obs.bytes)
        )
    }
}
