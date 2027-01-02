//! Normalize CLI-only filter syntax and complete outstanding diagnostics before
//! consuming a page, preview or factor-set creation result.
use super::*;
use clap::ValueEnum;
use enums::{Cne5ReturnKindArg, FactorSortArg};
use serde::Deserialize;
use std::collections::HashSet;

const PURE_IR: &str = "min_pure_rank_ic_ann_ir_5d";
const ABS_PURE_IR: &str = "min_abs_pure_rank_ic_ann_ir_5d";

fn normalize_thresholds(fields: &mut serde_json::Map<String, Value>) -> Result<bool> {
    for (alias, key) in [
        ("min_pure_ic_ir_5d", PURE_IR),
        ("min_abs_pure_ic_ir_5d", ABS_PURE_IR),
    ] {
        if let Some(value) = fields.remove(alias)
            && fields.insert(key.into(), value).is_some()
        {
            return Err(CliError::invalid_argument(format!(
                "cannot specify both {key} and {alias}"
            ))
            .into());
        }
    }
    let mut enabled = false;
    for key in ["max_r2_total", "max_r2_style", PURE_IR, ABS_PURE_IR] {
        let Some(value) = fields.get(key).filter(|v| !v.is_null()) else {
            continue;
        };
        let Some(n) = value.as_f64().filter(|v| v.is_finite()) else {
            return Err(
                CliError::invalid_argument(format!("{key} must be a finite number")).into(),
            );
        };
        if key.starts_with("max_r2_") && !(0.0..=1.0).contains(&n) {
            return Err(CliError::invalid_argument(format!("{key} must be in [0, 1]")).into());
        }
        if key == ABS_PURE_IR && n < 0.0 {
            return Err(CliError::invalid_argument(format!("{key} must be nonnegative")).into());
        }
        enabled = true;
    }
    Ok(enabled)
}

fn parse_pairs(raw: &str) -> Result<Value> {
    let mut fields = serde_json::Map::new();
    for pair in raw.split(',') {
        let (key, value) = pair
            .split_once('=')
            .map(|(k, v)| (k.trim(), v.trim()))
            .filter(|(k, _)| !k.is_empty())
            .ok_or_else(|| {
                CliError::invalid_argument("expected comma-separated key=value pairs in --filter")
            })?;
        let number = value
            .parse::<serde_json::Number>()
            .ok()
            .filter(|n| n.as_f64().is_some_and(f64::is_finite))
            .ok_or_else(|| CliError::invalid_argument(format!("{key} must be a finite number")))?;
        if fields.insert(key.into(), Value::Number(number)).is_some() {
            return Err(CliError::invalid_argument(format!("duplicate filter key {key}")).into());
        }
    }
    Ok(Value::Object(fields))
}

pub(super) fn list_filter(
    raw: Option<String>,
    sort: Option<FactorSortArg>,
    ret_kind: Option<Cne5ReturnKindArg>,
    study: bool,
) -> Result<Option<String>> {
    use FactorSortArg::*;
    let mut enabled = matches!(
        sort,
        Some(R2Total | R2Style | PureRankIcAnnIr5d | IcRetention5d)
    );
    let filter = if let Some(raw) = raw {
        let mut parsed = if !raw.trim_start().starts_with(['{', '@']) && raw.contains('=') {
            parse_pairs(&raw)?
        } else {
            parse_json_arg(&raw)?
        };
        let fields = parsed.as_object_mut().ok_or_else(|| {
            CliError::invalid_argument("--filter must be a JSON object or key=value pairs")
        })?;
        if fields.contains_key("cne5_ret_kind") {
            return Err(CliError::invalid_argument("use --cne5-ret-kind outside --filter").into());
        }
        enabled |= normalize_thresholds(fields)?;
        Some(parsed.to_string())
    } else {
        None
    };
    if ret_kind.is_some() && !enabled {
        return Err(
            CliError::invalid_argument("--cne5-ret-kind requires a CNE5 filter or sort").into(),
        );
    }
    if enabled && !study {
        return Err(CliError::invalid_argument(
            "CNE5 screening requires a stock study (--study) and cannot use the global registry",
        )
        .into());
    }
    Ok(filter)
}

pub(super) fn set_spec(raw: &str) -> Result<Value> {
    let mut spec = parse_json_arg(raw)?;
    let fields = spec
        .as_object_mut()
        .ok_or_else(|| CliError::invalid_argument("--spec must be a JSON object"))?;
    let enabled = normalize_thresholds(fields)?
        || ["sort_by", "priority"]
            .iter()
            .any(|key| spec[key] == "pure_rank_ic_ann_ir_5d");
    if !spec["cne5_ret_kind"].is_null() {
        if !enabled {
            return Err(
                CliError::invalid_argument("cne5_ret_kind requires a CNE5 filter or sort").into(),
            );
        }
        if !matches!(spec["cne5_ret_kind"].as_str(), Some("o2o" | "c2c")) {
            return Err(CliError::invalid_argument("cne5_ret_kind must be o2o or c2c").into());
        }
    }
    Ok(spec)
}

#[derive(Deserialize)]
struct Pending {
    study_id: i64,
    segment: i32,
    ret_kind: String,
    factor_ids: Vec<i64>,
    missing_count: usize,
}

pub(super) fn with_diagnostics(c: &Client, request: impl Fn() -> Result<Value>) -> Result<Value> {
    let mut seen = HashSet::new();
    let mut context = None;
    loop {
        let mut response = request()?;
        let Some(pending) = response.get_mut("cne5_pending") else {
            return Ok(response);
        };
        let Pending {
            study_id,
            segment,
            ret_kind,
            factor_ids,
            missing_count,
        } = serde_json::from_value(pending.take())?;
        let kind =
            Cne5ReturnKindArg::from_str(&ret_kind, false).map_err(CliError::invalid_response)?;
        let scope = (study_id, segment, kind);
        if c.cfg.study.is_none()
            || study_id < 1
            || segment < 1
            || !(1..=100).contains(&factor_ids.len())
            || factor_ids.len() > missing_count
            || factor_ids.iter().any(|id| *id <= 0 || !seen.insert(*id))
            || context
                .replace(scope)
                .is_some_and(|previous| previous != scope)
        {
            return Err(
                CliError::invalid_response("invalid or repeated CNE5 backfill request").into(),
            );
        }
        eprintln!(
            "CNE5 · 正在补算 {} 项，尚缺 {missing_count} 项",
            factor_ids.len()
        );
        let batch = c.post(
            &format!("studies/{study_id}/factors/cne5-backfill"),
            json!({"segment":segment,"ret_kind":ret_kind,"factor_ids":factor_ids,"apply":true}),
        )?;
        let tasks = batch["tasks"]
            .as_array()
            .ok_or_else(|| CliError::invalid_response("missing CNE5 backfill tasks"))?;
        for task in tasks {
            let tid = task["task_id"]
                .as_i64()
                .filter(|id| *id > 0)
                .ok_or_else(|| CliError::invalid_response("invalid CNE5 task_id"))?;
            c.poll_task(tid, |_, _| Ok(Value::Null))?;
        }
    }
}
