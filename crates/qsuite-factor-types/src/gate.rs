use serde::{Deserialize, Serialize};
macro_rules! section {
    ($name:ident, $section:literal, $($(#[$attr:meta])* $field:ident: $ty:ty = $value:expr $(=> |$input:ident| $valid:expr)?,)+) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name { $( $(#[$attr])* pub $field: $ty,)* }
        impl $name {
            pub fn validate(&self) -> Result<(), &'static str> {
                $($(
                    let $input = &self.$field;
                    if !($valid) {
                        return Err(concat!($section, ".", stringify!($field)));
                    }
                )?)*
                Ok(())
            }
        }
        impl Default for $name {
            fn default() -> Self {
                Self { $($field: $value,)* }
            }
        }
    };
}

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

fn nonnegative(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}
