mod config;
mod error;
mod grid;
mod panel;
pub mod quotes;
mod simulation;
#[cfg(test)]
mod tests;
mod timing;

pub use config::*;
pub use error::DataEngineError;
use grid::{Base, load_panel_and_mask};
pub use panel::PanelLoadTiming;
use qsuite_core::{SecurityId, TradeDate};
use qsuite_factor::{FieldSet, MarketPanel, PanelView, UniverseMask};
use qsuite_store::DataStore;
use simulation::build_sim;
use std::time::Instant;
use timing::dur_us;
pub use timing::{ContextLoadTiming, PanelLoadTimingSummary};

mod display_serde {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::{fmt::Display, str::FromStr};
    pub fn serialize<T: Display, S: Serializer>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(v)
    }

    pub fn deserialize<'de, T: FromStr, D: Deserializer<'de>>(d: D) -> Result<T, D::Error>
    where
        T::Err: Display,
    {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Copy, Default)]
pub struct Restrictions(u8);

impl Restrictions {
    pub fn from_flags(delisted: bool, suspended: bool, up: bool, down: bool) -> Self {
        Self(
            u8::from(delisted)
                | (u8::from(suspended) << 1)
                | (u8::from(up) << 2)
                | (u8::from(down) << 3),
        )
    }

    pub fn delisted(self) -> bool {
        self.0 & 1 != 0
    }

    pub fn suspended(self) -> bool {
        self.0 & (1 << 1) != 0
    }

    pub fn up(self) -> bool {
        self.0 & (1 << 2) != 0
    }

    pub fn down(self) -> bool {
        self.0 & (1 << 3) != 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SimContextRequest {
    pub neutralize: NeutralizeMode,
    pub exec_price: ExecPriceMode,
    pub decay: usize,
    pub history_days: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct DataRequest {
    pub eval_start: TradeDate,
    pub eval_end: Option<TradeDate>,
    pub warmup_days: usize,
    pub universe: UniverseSpec,
    pub benchmark: Option<SecurityId>,
    pub min_list_days: i32,
    pub fields: FieldSet,
    pub sim_context: Option<SimContextRequest>,
}

impl DataRequest {
    fn lookback(&self) -> usize {
        self.sim_context.map_or(1, |s| s.decay.max(1))
    }
    fn resolved_benchmark(&self) -> SecurityId {
        self.benchmark.unwrap_or_else(|| match self.universe {
            UniverseSpec::Index(id) => id,
            _ => qsuite_factor::DEFAULT_BENCHMARK_INDEX
                .parse()
                .expect("valid benchmark"),
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PrepareStats {
    pub grid_rebuilt: bool,
    pub sim_rebuilt: bool,
    pub fields_loaded: Vec<String>,
    pub fields_reused: usize,
    pub fields_dropped: usize,
    pub elapsed_ms: u64,
}

pub struct DataView {
    pub prepare_stats: PrepareStats,
    pub load_timing: ContextLoadTiming,
    pub price_history: Vec<f64>,
    pub sim_context: Option<SimContextRequest>,
    pub latest: TradeDate,
    pub eval_dates: Vec<TradeDate>,
    pub obs_dates: Vec<TradeDate>,
    pub panel: MarketPanel,
    pub mask: UniverseMask,
    pub obs_groups: Vec<Vec<u16>>,
    pub first: usize,
    pub prices: Vec<Vec<f64>>,
    pub limits: Vec<Vec<Restrictions>>,
    pub initial_price_history: Vec<Option<(usize, usize)>>,
    pub max_warmup_days: usize,
    pub start: TradeDate,
    pub end: Option<TradeDate>,
    pub universe: UniverseSpec,
    pub benchmark: SecurityId,
    pub min_list_days: i32,
}

impl DataView {
    pub fn last_prepare_stats(&self) -> &PrepareStats {
        &self.prepare_stats
    }

    pub fn panel(&self) -> &MarketPanel {
        &self.panel
    }

    pub fn mask(&self) -> &UniverseMask {
        &self.mask
    }

    pub fn obs_dates(&self) -> &[TradeDate] {
        &self.obs_dates
    }

    pub fn eval_dates(&self) -> &[TradeDate] {
        &self.eval_dates
    }

    pub fn panel_view(&self) -> PanelView<'_> {
        &self.panel
    }

    pub fn dates(&self) -> &[TradeDate] {
        &self.panel.dates
    }

    pub fn securities(&self) -> &[qsuite_core::SecurityInfo] {
        &self.panel.securities
    }

    pub fn latest_trade_date(&self) -> TradeDate {
        self.latest
    }
}

struct Resident {
    view: DataView,
    has_industry: bool,
    has_active_constituents: bool,
    lookback: usize,
}

pub struct DataEngine {
    store: DataStore,
    resident: Option<Resident>,
}

impl DataEngine {
    pub fn new(store: DataStore) -> Self {
        Self {
            store,
            resident: None,
        }
    }

    pub fn prepare(&mut self, c: &DataRequest) -> Result<&DataView, DataEngineError> {
        let started = Instant::now();
        let manifest = c
            .eval_end
            .is_none()
            .then(|| self.store.read_manifest())
            .transpose()?;
        let end = match &manifest {
            Some(manifest) => manifest.latest_trade_date()?,
            None => c.eval_end.expect("explicit end"),
        };
        let mut timing = ContextLoadTiming::default();
        let same = self.resident.as_ref().is_some_and(|state| {
            let v = &state.view;
            v.start == c.eval_start
                && v.end.unwrap_or(v.latest) == end
                && v.max_warmup_days == c.warmup_days
                && v.universe == c.universe
                && v.benchmark == c.resolved_benchmark()
                && v.min_list_days == c.min_list_days
                && state.lookback == c.lookback()
        });
        let previous = self.resident.as_ref().map_or(0, |state| {
            let columns = &state.view.panel.loaded;
            columns.numeric.len() + columns.boolean.len()
        });
        if !same {
            self.resident = None;
            let Base {
                panel,
                mask,
                has_industry,
                has_active_constituents,
            } = load_panel_and_mask(&self.store, c, manifest, &mut timing)?;
            let start = panel.dates.partition_point(|date| *date < c.eval_start);

            let view = DataView {
                prepare_stats: PrepareStats::default(),
                latest: panel.latest_trade_date,
                eval_dates: panel.dates[start..].to_vec(),
                obs_dates: vec![],
                panel,
                mask,
                obs_groups: vec![],
                first: 0,
                prices: vec![],
                limits: vec![],
                initial_price_history: vec![],

                max_warmup_days: c.warmup_days,
                start: c.eval_start,
                end: c.eval_end,
                universe: c.universe.clone(),
                benchmark: c.resolved_benchmark(),
                min_list_days: c.min_list_days,

                load_timing: Default::default(),
                price_history: vec![],
                sim_context: None,
            };
            self.resident = Some(Resident {
                view,
                has_industry,
                has_active_constituents,
                lookback: c.lookback(),
            });
        }
        let Resident {
            view,
            has_industry,
            has_active_constituents,
            ..
        } = self.resident.as_mut().expect("prepared base");
        view.end = c.eval_end;
        let columns = &mut view.panel.loaded;
        columns.numeric.retain(|field, _| c.fields.contains(field));
        columns.boolean.retain(|field, _| c.fields.contains(field));
        let fields_reused = columns.numeric.len() + columns.boolean.len();
        let current = columns
            .numeric
            .keys()
            .chain(columns.boolean.keys())
            .copied()
            .collect();
        let missing = c.fields.difference(&current);
        let rebuild = view.sim_context != c.sim_context;
        if rebuild {
            view.sim_context = None;
            view.obs_dates = vec![];
            view.obs_groups = vec![];
            view.prices = vec![];
            view.limits = vec![];
            view.initial_price_history = vec![];
            view.price_history = vec![];
            view.first = 0;
        }
        if !missing.is_empty() {
            let new = panel::load_columns(
                &self.store,
                &view.panel,
                view.benchmark,
                &missing,
                &mut timing.panel_load,
            )?;
            view.panel.loaded.numeric.extend(new.numeric);
            view.panel.loaded.boolean.extend(new.boolean);
        }
        if rebuild && let Some(sim) = c.sim_context {
            if !*has_active_constituents {
                return Err(DataEngineError::DataError(format!(
                    "no active constituents for {} in {}..={end}",
                    c.universe, c.eval_start
                )));
            }
            if sim.neutralize.grouped() && !*has_industry {
                return Err(DataEngineError::DataError(
                    "security_industry missing from manifest".into(),
                ));
            }
            build_sim(view, &self.store, sim, &mut timing)?;
        }
        let mut fields_loaded: Vec<_> = missing.iter().map(|f| f.as_str().to_owned()).collect();
        fields_loaded.sort_unstable();
        timing.total_us = dur_us(started.elapsed());
        view.prepare_stats = PrepareStats {
            grid_rebuilt: !same,
            sim_rebuilt: rebuild && c.sim_context.is_some(),
            fields_loaded,
            fields_reused,
            fields_dropped: previous - fields_reused,
            elapsed_ms: timing.total_us / 1000,
        };
        view.load_timing = timing;
        Ok(view)
    }
}
