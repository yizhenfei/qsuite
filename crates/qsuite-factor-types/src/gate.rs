use serde::{Deserialize, Serialize};

mod style;
pub use style::{StyleFailure, StyleGateConfig};

section! { ComplexityGateConfig, "complexity_gate",
    max_ast_nodes: usize = 64 => |v| *v > 0,
    max_ast_depth: usize = 10 => |v| *v > 0,
    max_params: usize = 6,
}

section! { QualityGateConfig, "quality_gate",
    auto_flip_sign: bool = true,
    min_coverage_ratio: f64 = 0.70 => |v| (0.0..=1.0).contains(v),
    min_ic_periods: usize = 200,
    max_limit_up_blocked_ratio: f64 = 0.05 => |v| (0.0..=1.0).contains(v),
    min_rank_ic_mean: f64 = 0.015 => |v| (0.0..=1.0).contains(v),
    min_rank_ic_ann_ir: f64 = 1.00 => |v| v.is_finite(),
    min_rank_ic_t_stat: f64 = 2.00 => |v| v.is_finite(),
    min_monotonicity_corr: f64 = 0.70 => |v| (-1.0..=1.0).contains(v),
    min_ir: f64 = 0.80 => |v| v.is_finite(),
    min_fitness: f64 = 0.25 => |v| v.is_finite(),
    min_margin_bps: f64 = 2.0 => |v| v.is_finite(),
    max_two_sided_turnover: Option<f64> = Some(1.20) => |v| v.is_none_or(nonnegative),
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min_rank_autocorr_1d: Option<f64> = None => |v| v.is_none_or(|x| x.is_finite() && (-1.0..=1.0).contains(&x)),
    min_positive_year_ratio: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
    max_single_year_pnl_share: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
}

section! { DedupGateConfig, "dedup_gate",
    max_abs_rank_corr: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
    coarse_margin: f64 = 0.10 => |v| (0.0..=1.0).contains(v),
    sample_days: usize = 60 => |v| *v > 0,
    low_coverage_fallback: f64 = 0.50 => |v| (0.0..=1.0).contains(v),
    allow_replace: bool = false,
    replace_min_fitness_gain: f64 = 0.20 => |v| nonnegative(*v),
    replace_max_turnover_ratio: f64 = 1.10 => |v| nonnegative(*v),
}

section! { WindowProbeConfig, "window_probe",
    enabled: bool = true,
    grid: Vec<i64> = vec![5, 20, 60, 120, 250] => |grid| grid.iter().all(|w| (1..=252).contains(w)),
    require_neighbor_support: bool = true,
}

impl WindowProbeConfig {
    pub fn default_gp() -> Self {
        Self {
            enabled: true,
            grid: vec![5, 20, 60, 120],
            require_neighbor_support: true,
        }
    }

    pub fn validate_nonempty(&self) -> Result<(), &'static str> {
        self.validate()?;
        if self.enabled && self.grid.is_empty() {
            return Err("window_probe.grid");
        }
        Ok(())
    }

    pub fn normalized_grid(&self) -> Vec<i64> {
        let mut grid = self.grid.clone();
        grid.sort_unstable();
        grid.dedup();
        grid
    }
}

section! { TimeSeriesQualityGateConfig, "ts_quality_gate",
    auto_flip_sign: bool = true,
    min_net_sharpe: f64 = 1.0 => |v| v.is_finite(),
    min_profit_factor: f64 = 1.10 => |v| v.is_finite() && *v >= 0.0,
    min_net_bps_per_turnover: f64 = 1.5 => |v| v.is_finite(),
    min_positive_subperiod_ratio: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
    min_active_exposure_ratio: f64 = 0.10 => |v| (0.0..=1.0).contains(v),
    min_valid_coverage_ratio: f64 = 0.25 => |v| (0.0..=1.0).contains(v),
    max_drawdown: Option<f64> = None => |v| v.is_none_or(|d| (0.0..=1.0).contains(&d)),
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_daily_turnover: Option<f64> = None => |v| v.is_none_or(nonnegative),
}

section! { TimeSeriesDedupGateConfig, "ts_dedup_gate",
    max_corr: f64 = 0.75 => |v| (0.0..=1.0).contains(v),
    max_buckets: usize = 2048 => |v| *v > 0,
}

fn nonnegative(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}

#[derive(Debug, Clone, Copy, Default)]
pub struct QualityGateExplicit {
    pub min_rank_ic_mean: bool,
    pub min_rank_ic_ann_ir: bool,
    pub min_ic_periods: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArenaAdmissionGate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_two_sided_turnover: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_margin_bps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_rank_autocorr_1d: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_rank_ic: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_rank_ic_ann_ir: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_corr_size: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_abs_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_corr_size: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_abs_corr_size: Option<f64>,
}

impl ArenaAdmissionGate {
    pub fn style_gate(&self) -> StyleGateConfig {
        StyleGateConfig {
            min_corr_vol: self.min_corr_vol,
            min_corr_size: self.min_corr_size,
            max_corr_vol: self.max_corr_vol,
            max_abs_corr_vol: self.max_abs_corr_vol,
            max_corr_size: self.max_corr_size,
            max_abs_corr_size: self.max_abs_corr_size,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.max_two_sided_turnover.is_none()
            && self.min_margin_bps.is_none()
            && self.min_rank_autocorr_1d.is_none()
            && self.min_rank_ic.is_none()
            && self.min_rank_ic_ann_ir.is_none()
            && self.style_gate().is_empty()
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        if let Some(v) = self.max_two_sided_turnover
            && (!v.is_finite() || v <= 0.0 || v > 2.0)
        {
            return Err("arena_admission_gate.max_two_sided_turnover");
        }
        if let Some(v) = self.min_margin_bps
            && (!v.is_finite() || v < 0.0)
        {
            return Err("arena_admission_gate.min_margin_bps");
        }
        if let Some(v) = self.min_rank_autocorr_1d
            && (!v.is_finite() || !(-1.0..=1.0).contains(&v))
        {
            return Err("arena_admission_gate.min_rank_autocorr_1d");
        }
        if let Some(v) = self.min_rank_ic
            && (!v.is_finite() || v <= 0.0 || v > 1.0)
        {
            return Err("arena_admission_gate.min_rank_ic");
        }
        if let Some(v) = self.min_rank_ic_ann_ir
            && (!v.is_finite() || v <= 0.0)
        {
            return Err("arena_admission_gate.min_rank_ic_ann_ir");
        }
        self.style_gate().validate()
    }

    pub fn tighten(&mut self, other: Self) {
        let mut style = self.style_gate();
        style.tighten(other.style_gate());
        self.min_corr_vol = style.min_corr_vol;
        self.min_corr_size = style.min_corr_size;
        self.max_corr_vol = style.max_corr_vol;
        self.max_abs_corr_vol = style.max_abs_corr_vol;
        self.max_corr_size = style.max_corr_size;
        self.max_abs_corr_size = style.max_abs_corr_size;
        if let Some(cap) = other.max_two_sided_turnover {
            self.max_two_sided_turnover = Some(match self.max_two_sided_turnover {
                Some(cur) => cur.min(cap),
                None => cap,
            });
        }
        if let Some(floor) = other.min_margin_bps {
            self.min_margin_bps = Some(match self.min_margin_bps {
                Some(cur) => cur.max(floor),
                None => floor,
            });
        }
        if let Some(floor) = other.min_rank_autocorr_1d {
            self.min_rank_autocorr_1d = Some(match self.min_rank_autocorr_1d {
                Some(cur) => cur.max(floor),
                None => floor,
            });
        }
        if let Some(floor) = other.min_rank_ic {
            self.min_rank_ic = Some(match self.min_rank_ic {
                Some(cur) => cur.max(floor),
                None => floor,
            });
        }
        if let Some(floor) = other.min_rank_ic_ann_ir {
            self.min_rank_ic_ann_ir = Some(match self.min_rank_ic_ann_ir {
                Some(cur) => cur.max(floor),
                None => floor,
            });
        }
    }

    /// Pure monotonic floor/cap enforcement for execution-time safety.
    /// Never relaxes an already-resolved threshold and never compares against `Default`.
    pub fn enforce_quality_gate_floors(&self, gate: &mut QualityGateConfig) {
        if let Some(cap) = self.max_two_sided_turnover {
            gate.max_two_sided_turnover = Some(match gate.max_two_sided_turnover {
                Some(cur) => cur.min(cap),
                None => cap,
            });
        }
        if let Some(floor) = self.min_margin_bps {
            gate.min_margin_bps = gate.min_margin_bps.max(floor);
        }
        if let Some(floor) = self.min_rank_autocorr_1d {
            gate.min_rank_autocorr_1d = Some(match gate.min_rank_autocorr_1d {
                Some(cur) => cur.max(floor),
                None => floor,
            });
        }
        if let Some(floor) = self.min_rank_ic {
            gate.min_rank_ic_mean = gate.min_rank_ic_mean.max(floor);
        }
        if let Some(floor) = self.min_rank_ic_ann_ir {
            gate.min_rank_ic_ann_ir = gate.min_rank_ic_ann_ir.max(floor);
        }
    }

    pub fn tighten_quality_gate(&self, gate: &mut QualityGateConfig) {
        self.tighten_quality_gate_with_explicit(gate, QualityGateExplicit::default());
    }

    /// Submit-time baseline + monotonic tighten driven strictly by caller presence flags.
    /// Absent fields inherit the arena baseline (even when lower than system default);
    /// explicitly supplied fields are monotonically tightened against the arena floor
    /// and never overwritten by a looser arena baseline.
    pub fn tighten_quality_gate_with_explicit(
        &self,
        gate: &mut QualityGateConfig,
        explicit: QualityGateExplicit,
    ) {
        if let Some(cap) = self.max_two_sided_turnover {
            gate.max_two_sided_turnover = Some(match gate.max_two_sided_turnover {
                Some(cur) => cur.min(cap),
                None => cap,
            });
        }
        if let Some(floor) = self.min_margin_bps {
            gate.min_margin_bps = gate.min_margin_bps.max(floor);
        }
        if let Some(floor) = self.min_rank_autocorr_1d {
            gate.min_rank_autocorr_1d = Some(match gate.min_rank_autocorr_1d {
                Some(cur) => cur.max(floor),
                None => floor,
            });
        }
        if let Some(floor) = self.min_rank_ic {
            if !explicit.min_rank_ic_mean {
                gate.min_rank_ic_mean = floor;
            } else {
                gate.min_rank_ic_mean = gate.min_rank_ic_mean.max(floor);
            }
        }
        if let Some(floor) = self.min_rank_ic_ann_ir {
            if !explicit.min_rank_ic_ann_ir {
                gate.min_rank_ic_ann_ir = floor;
            } else {
                gate.min_rank_ic_ann_ir = gate.min_rank_ic_ann_ir.max(floor);
            }
        }
    }
}
