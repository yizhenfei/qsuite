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

section! { TimeSeriesQualityGateConfig, "ts_quality_gate",
    auto_flip_sign: bool = true,
    min_net_sharpe: f64 = 1.0 => |v| v.is_finite(),
    min_profit_factor: f64 = 1.10 => |v| v.is_finite() && *v >= 0.0,
    min_net_bps_per_turnover: f64 = 1.5 => |v| v.is_finite(),
    min_positive_subperiod_ratio: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
    min_active_exposure_ratio: f64 = 0.10 => |v| (0.0..=1.0).contains(v),
    min_valid_coverage_ratio: f64 = 0.25 => |v| (0.0..=1.0).contains(v),
    max_drawdown: Option<f64> = None => |v| v.is_none_or(|d| (0.0..=1.0).contains(&d)),
}

section! { TimeSeriesDedupGateConfig, "ts_dedup_gate",
    max_corr: f64 = 0.75 => |v| (0.0..=1.0).contains(v),
    max_buckets: usize = 2048 => |v| *v > 0,
}

fn nonnegative(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpgradeTomlOutcome {
    pub toml: String,
    pub changed: bool,
    pub renamed_sections: Vec<(String, String)>,
    pub removed_keys: Vec<String>,
}

pub fn rename_toml_section_strict(
    table: &mut toml::Table,
    old: &str,
    new: &str,
) -> Result<bool, String> {
    let Some(old_val) = table.remove(old) else {
        return Ok(false);
    };
    let Some(existing) = table.get_mut(new) else {
        table.insert(new.to_owned(), old_val);
        return Ok(true);
    };
    let (Some(old_tbl), Some(new_tbl)) = (old_val.as_table(), existing.as_table_mut()) else {
        if *existing != old_val {
            return Err(format!("conflicting synonym sections [{old}] and [{new}]"));
        }
        return Ok(true);
    };
    for (k, v) in old_tbl {
        match new_tbl.get(k) {
            Some(cur) if cur != v => {
                return Err(format!(
                    "conflicting synonym field [{old}].{k} vs [{new}].{k}"
                ));
            }
            Some(_) => {}
            None => {
                new_tbl.insert(k.clone(), v.clone());
            }
        }
    }
    Ok(true)
}

pub fn check_legacy_mining_toml_keys(table: &toml::Table) -> Result<(), String> {
    for (old, new) in [
        ("gate0_complexity", "complexity_gate"),
        ("gate1_quality", "quality_gate"),
        ("gate2_dedup", "dedup_gate"),
    ] {
        if table.contains_key(old) {
            return Err(format!(
                "legacy section [{old}] has been replaced by [{new}]"
            ));
        }
    }
    for (section, keys) in [
        ("budget", &["max_accepted", "patience_rounds"][..]),
        ("llm", &["max_repairs", "library_sample_limit"][..]),
    ] {
        if let Some(tbl) = table.get(section).and_then(toml::Value::as_table) {
            for key in keys {
                if tbl.contains_key(*key) {
                    return Err(format!("field [{section}].{key} has been removed"));
                }
            }
        }
    }
    Ok(())
}

pub fn upgrade_mining_toml(raw: &str) -> Result<UpgradeTomlOutcome, String> {
    let mut table: toml::Table =
        toml::from_str(raw).map_err(|e| format!("invalid mining TOML: {}", e.message()))?;
    let mut renamed_sections = Vec::new();
    let mut removed_keys = Vec::new();
    for (old, new) in [
        ("gate0_complexity", "complexity_gate"),
        ("gate1_quality", "quality_gate"),
        ("gate2_dedup", "dedup_gate"),
    ] {
        if rename_toml_section_strict(&mut table, old, new)? {
            renamed_sections.push((old.to_owned(), new.to_owned()));
        }
    }
    for (section, keys) in [
        ("budget", &["max_accepted", "patience_rounds"][..]),
        ("llm", &["max_repairs", "library_sample_limit"][..]),
    ] {
        if let Some(tbl) = table.get_mut(section).and_then(toml::Value::as_table_mut) {
            for key in keys {
                if tbl.remove(*key).is_some() {
                    removed_keys.push(format!("{section}.{key}"));
                }
            }
        }
    }
    let changed = !renamed_sections.is_empty() || !removed_keys.is_empty();
    let upgraded_toml = if changed {
        toml::to_string(&table).map_err(|e| format!("failed to serialize upgraded TOML: {e}"))?
    } else {
        raw.to_owned()
    };
    Ok(UpgradeTomlOutcome {
        toml: upgraded_toml,
        changed,
        renamed_sections,
        removed_keys,
    })
}

pub fn redact_mining_toml(raw: &str) -> String {
    let Ok(mut table) = toml::from_str::<toml::Table>(raw) else {
        return "[unparseable-toml]".into();
    };
    if let Some(llm) = table.get_mut("llm").and_then(toml::Value::as_table_mut) {
        llm.remove("api_key");
    }
    toml::to_string(&table).unwrap_or_else(|_| "[unserializable-toml]".into())
}
