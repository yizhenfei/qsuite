use super::{Client, HttpError, Result, Value, compare, encode, json, pairs, scalar};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    fmt::Write as _,
    fs,
    io::Read,
    path::Path,
    time::{Duration, Instant},
};

const MAX_CASES_FILE_BYTES: u64 = 1024 * 1024;
const MAX_SWEEP_CASES: usize = 256;
const SOFT_SWEEP_CASES: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SweepCase {
    pub name: String,
    pub params: BTreeMap<String, String>,
    pub factors: BTreeMap<String, i64>,
}

struct NoDupMap<V>(BTreeMap<String, V>);

impl<'de, V: Deserialize<'de>> Deserialize<'de> for NoDupMap<V> {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct MapVisitor<V>(std::marker::PhantomData<V>);
        impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for MapVisitor<V> {
            type Value = NoDupMap<V>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map without duplicate keys")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut access: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut map = BTreeMap::new();
                while let Some((key, val)) = access.next_entry::<String, V>()? {
                    if map.contains_key(&key) {
                        return Err(serde::de::Error::custom(format!("duplicate key: {key}")));
                    }
                    map.insert(key, val);
                }
                Ok(NoDupMap(map))
            }
        }
        deserializer.deserialize_map(MapVisitor(std::marker::PhantomData))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CaseFile {
    cases: Vec<CaseEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CaseEntry {
    name: String,
    #[serde(default)]
    params: Option<NoDupMap<String>>,
    #[serde(default)]
    factors: Option<NoDupMap<i64>>,
}

pub(super) fn expand_grid(prefix: &str, specs: &[String]) -> Result<Vec<SweepCase>> {
    if specs.is_empty() {
        return Err("at least one --grid or --cases is required".into());
    }
    let mut dims: Vec<(String, Vec<String>)> = Vec::with_capacity(specs.len());
    let mut seen_keys = HashSet::new();
    let mut total: usize = 1;
    for raw in specs {
        let (key, vals_raw) = raw.split_once('=').ok_or_else(|| {
            format!("invalid --grid specification {raw:?}: expected KEY=V1,V2,...")
        })?;
        let key = key.trim();
        if key.is_empty() {
            return Err(format!("invalid --grid specification {raw:?}: empty key").into());
        }
        if !seen_keys.insert(key.to_owned()) {
            return Err(format!("duplicate --grid dimension: {key}").into());
        }
        let mut vals = Vec::new();
        for item in vals_raw.split(',') {
            let v = item.trim();
            if v.is_empty() {
                return Err(format!("--grid {key} contains an empty value").into());
            }
            vals.push(v.to_owned());
        }
        if vals.is_empty() {
            return Err(format!("--grid {key} must have at least one value").into());
        }
        total = total
            .checked_mul(vals.len())
            .ok_or("sweep grid combination count overflowed")?;
        if total > MAX_SWEEP_CASES {
            return Err(format!(
                "sweep grid exceeds maximum of {MAX_SWEEP_CASES} cases (got > {MAX_SWEEP_CASES})"
            )
            .into());
        }
        dims.push((key.to_owned(), vals));
    }
    let mut cases = Vec::with_capacity(total);
    let mut current = BTreeMap::new();
    fn recurse(
        dims: &[(String, Vec<String>)],
        depth: usize,
        prefix: &str,
        current: &mut BTreeMap<String, String>,
        out: &mut Vec<SweepCase>,
    ) {
        if depth == dims.len() {
            let idx = out.len() + 1;
            out.push(SweepCase {
                name: format!("{prefix}-{idx:03}"),
                params: current.clone(),
                factors: BTreeMap::new(),
            });
            return;
        }
        let (key, vals) = &dims[depth];
        for v in vals {
            current.insert(key.clone(), v.clone());
            recurse(dims, depth + 1, prefix, current, out);
        }
        current.remove(key);
    }
    recurse(&dims, 0, prefix, &mut current, &mut cases);
    Ok(cases)
}

pub(super) fn parse_cases_str(content: &str, is_toml: bool) -> Result<Vec<SweepCase>> {
    let parsed: CaseFile = if is_toml {
        toml::from_str(content).map_err(|e| format!("invalid TOML cases file: {e}"))?
    } else {
        serde_json::from_str(content).map_err(|e| format!("invalid JSON cases file: {e}"))?
    };
    if parsed.cases.is_empty() {
        return Err("cases file must contain at least 1 case".into());
    }
    if parsed.cases.len() > MAX_SWEEP_CASES {
        return Err(format!(
            "cases file exceeds maximum of {MAX_SWEEP_CASES} cases (got {})",
            parsed.cases.len()
        )
        .into());
    }
    let mut names = HashSet::with_capacity(parsed.cases.len());
    let mut out = Vec::with_capacity(parsed.cases.len());
    for entry in parsed.cases {
        let name = entry.name.trim();
        if name.is_empty() {
            return Err("case name cannot be empty".into());
        }
        if !names.insert(name.to_owned()) {
            return Err(format!("duplicate case name: {name}").into());
        }
        let params = entry.params.map(|m| m.0).unwrap_or_default();
        for key in params.keys() {
            if key.trim().is_empty() {
                return Err(format!("case {name:?} has empty param key").into());
            }
        }
        let factors = entry.factors.map(|m| m.0).unwrap_or_default();
        for (slot, &fid) in &factors {
            if slot.trim().is_empty() {
                return Err(format!("case {name:?} has empty factor slot").into());
            }
            if fid <= 0 {
                return Err(format!(
                    "case {name:?} factor {slot:?} must be positive integer ID (got {fid})"
                )
                .into());
            }
        }
        out.push(SweepCase {
            name: name.to_owned(),
            params,
            factors,
        });
    }
    Ok(out)
}

fn load_cases_file(path: &Path) -> Result<Vec<SweepCase>> {
    let file = fs::File::open(path)?;
    let meta = file.metadata()?;
    if meta.len() > MAX_CASES_FILE_BYTES {
        return Err(format!("cases file exceeds 1 MiB limit ({} bytes)", meta.len()).into());
    }
    let mut buf = String::new();
    file.take(MAX_CASES_FILE_BYTES + 1)
        .read_to_string(&mut buf)?;
    if buf.len() as u64 > MAX_CASES_FILE_BYTES {
        return Err("cases file exceeds 1 MiB limit".into());
    }
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .map(str::to_ascii_lowercase);
    let is_toml = match ext.as_deref() {
        Some("toml") => true,
        Some("json") => false,
        other => {
            return Err(format!(
                "unsupported cases file extension {other:?}: expected .json or .toml"
            )
            .into());
        }
    };
    parse_cases_str(&buf, is_toml)
}

pub(super) struct SweepSpec {
    pub strategy: String,
    pub build_id: Option<i64>,
    pub name: Option<String>,
    pub factor: Vec<String>,
    pub param: Vec<String>,
    pub start: Option<String>,
    pub end: Option<String>,
    pub cash: Option<String>,
    pub subportfolio: Vec<String>,
    pub future_margin_rate: Option<String>,
    pub future_maintenance_margin_rate: Option<String>,
    pub future_open_commission_rate: Option<String>,
    pub future_close_yesterday_commission_rate: Option<String>,
    pub future_close_today_commission_rate: Option<String>,
    pub future_slippage_ticks: Option<u32>,
    pub future_margin: Vec<String>,
    pub future_commission: Vec<String>,
    pub slippage_bps: Option<String>,
    pub slippage_ticks: Option<u32>,
    pub etf_slippage_bps: Option<String>,
    pub etf_slippage_ticks: Option<u32>,
    pub money_market_etf_slippage_bps: Option<String>,
    pub money_market_etf_slippage_ticks: Option<u32>,
    pub risk_free_rate: Option<String>,
    pub holdings_attribution: bool,
    pub grid: Vec<String>,
    pub cases_file: Option<std::path::PathBuf>,
    pub dry_run: bool,
    pub yes: bool,
    pub max_concurrency: u8,
    pub baseline: Option<i64>,
}

fn parse_common_factors(raw: Vec<String>) -> Result<BTreeMap<String, i64>> {
    let map = pairs(raw)?;
    let mut out = BTreeMap::new();
    for (slot, val) in map.as_object().unwrap() {
        let fid = scalar(val).parse::<i64>()?;
        if fid <= 0 {
            return Err(format!("factor {slot:?} must be positive integer ID (got {fid})").into());
        }
        out.insert(slot.clone(), fid);
    }
    Ok(out)
}

fn parse_common_params(raw: Vec<String>) -> Result<BTreeMap<String, String>> {
    let map = pairs(raw)?;
    let mut out = BTreeMap::new();
    for (k, v) in map.as_object().unwrap() {
        out.insert(k.clone(), scalar(v));
    }
    Ok(out)
}

fn sanitize_err(msg: &str) -> String {
    msg.lines()
        .next()
        .unwrap_or(msg)
        .chars()
        .take(240)
        .collect()
}

pub(super) fn run_sweep(c: &Client, spec: SweepSpec) -> Result<Value> {
    if !(1..=8).contains(&spec.max_concurrency) {
        return Err("--max-concurrency must be between 1 and 8".into());
    }
    let cases = match (&spec.grid[..], &spec.cases_file) {
        (grid, None) if !grid.is_empty() => {
            let prefix = spec
                .name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("sweep");
            expand_grid(prefix, grid)?
        }
        ([], Some(path)) => load_cases_file(path)?,
        _ => return Err("specify either --grid or --cases (mutually exclusive)".into()),
    };
    if cases.len() > SOFT_SWEEP_CASES && !spec.dry_run && !spec.yes {
        return Err(format!(
            "sweep has {} cases (soft limit {SOFT_SWEEP_CASES}); re-run with --yes to confirm",
            cases.len()
        )
        .into());
    }
    let common_factors = parse_common_factors(spec.factor)?;
    let common_params = parse_common_params(spec.param)?;
    let subportfolios = super::parse_subportfolios(&spec.subportfolio)?;
    let future_product_overrides =
        super::parse_future_product_overrides(&spec.future_margin, &spec.future_commission)?;

    // Read-only preflight
    let root = c.cfg.study_path(None)?;
    let study_resp = c.get(&root)?;
    let study = &study_resp["study"];
    let study_id = study["id"].as_i64().ok_or("study response missing id")?;
    if study["status"].as_str() != Some("active") {
        return Err("study is not active; cannot run backtest sweep".into());
    }
    let expected_segment_seq = study["current_segment_seq"]
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .ok_or("study response missing current_segment_seq")?;
    let bt_seg = study["phases"]
        .as_array()
        .and_then(|phases| {
            phases
                .iter()
                .find(|p| p["phase_kind"].as_str() == Some("strategy_backtest"))
        })
        .and_then(|p| p["segment_seq"].as_i64())
        .and_then(|n| i32::try_from(n).ok())
        .ok_or("study does not enable strategy_backtest phase")?;
    if expected_segment_seq < bt_seg {
        return Err("strategy_backtest segment is not unlocked yet".into());
    }
    let seg = study["segments"]
        .as_array()
        .and_then(|segs| {
            segs.iter()
                .find(|s| s["seq"].as_i64() == Some(i64::from(expected_segment_seq)))
        })
        .ok_or("missing current segment definition in study response")?;
    let seg_start = seg["start_date"]
        .as_str()
        .ok_or("current segment missing start_date")?;
    let seg_end = seg["end_date"].as_str();
    let start_date = spec
        .start
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(seg_start)
        .to_owned();
    if start_date.as_str() < seg_start {
        return Err(format!("start_date {start_date} precedes segment start {seg_start}").into());
    }
    let end_date = match spec.end.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(e) => e.to_owned(),
        None => match seg_end {
            Some(e) => e.to_owned(),
            None => {
                let caps = c.get("capabilities")?;
                caps["data_store"]["latest_trade_date"]
                    .as_str()
                    .ok_or("capabilities missing data_store.latest_trade_date")?
                    .to_owned()
            }
        },
    };
    if let Some(max_end) = seg_end
        && end_date.as_str() > max_end
    {
        return Err(format!("end_date {end_date} exceeds unlocked segment end {max_end}").into());
    }
    if start_date > end_date {
        return Err(format!("start_date {start_date} exceeds end_date {end_date}").into());
    }

    // Strategy & build resolution
    let strategy_detail = c.get(&format!("strategies/{}", encode(&spec.strategy)))?;
    let strategy_id = strategy_detail["strategy"]["id"]
        .as_i64()
        .ok_or("strategy response missing strategy.id")?;
    let (build_id, build_obj) = match spec.build_id {
        Some(bid) => {
            let b = c.get(&format!("strategies/{strategy_id}/builds/{bid}"))?;
            (bid, b)
        }
        None => {
            let b = strategy_detail["latest_build"].clone();
            if b.is_null() {
                return Err("strategy has no compiled build; compile first".into());
            }
            let bid = b["id"].as_i64().ok_or("latest_build missing id")?;
            (bid, b)
        }
    };
    let mut base_params = BTreeMap::new();
    for ps in build_obj["param_specs"].as_array().into_iter().flatten() {
        let Some(k) = ps["key"].as_str() else {
            continue;
        };
        if let Some(dv) = ps["default_value"].as_str() {
            base_params.insert(k.to_owned(), dv.to_owned());
        }
    }
    let required_slots: Vec<String> = build_obj["factor_slots"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|s| s["required"].as_bool() == Some(true))
        .filter_map(|s| s["slot"].as_str().map(str::to_owned))
        .collect();

    // Baseline preflight
    if let Some(baseline_id) = spec.baseline {
        let resp = c.get(&format!(
            "studies/{study_id}/backtests/summaries?ids={baseline_id}"
        ))?;
        let base_item = resp
            .as_array()
            .and_then(|a| a.first())
            .ok_or_else(|| format!("baseline run {baseline_id} not found in study {study_id}"))?;
        if base_item["study_id"].as_i64() != Some(study_id) {
            return Err(format!("baseline run {baseline_id} belongs to another study").into());
        }
        if base_item["segment_seq"].as_i64() != Some(i64::from(expected_segment_seq)) {
            return Err(format!(
                "baseline run {baseline_id} is not in current segment {expected_segment_seq}"
            )
            .into());
        }
    }

    // Build materialized case payloads
    let mut planned = Vec::with_capacity(cases.len());
    for case in &cases {
        let mut params = base_params.clone();
        params.extend(common_params.clone());
        params.extend(case.params.clone());
        let mut factors = common_factors.clone();
        factors.extend(case.factors.clone());
        for slot in &required_slots {
            if !factors.contains_key(slot) {
                return Err(format!(
                    "case {:?} missing required factor slot {:?}",
                    case.name, slot
                )
                .into());
            }
        }
        let factor_bindings: Vec<Value> = factors
            .iter()
            .map(|(slot, fid)| json!({"slot": slot, "factor_id": fid}))
            .collect();
        let mut req = json!({
            "factor_bindings": factor_bindings,
            "params": params,
            "start_date": start_date,
            "end_date": end_date,
            "holdings_attribution": spec.holdings_attribution,
        });
        if let Some(v) = &spec.cash {
            req["initial_cash"] = json!(v);
        }
        if !subportfolios.is_empty() {
            req["subportfolios"] = json!(subportfolios);
        }
        if let Some(v) = &spec.future_margin_rate {
            req["future_margin_rate"] = json!(v);
        }
        if let Some(v) = &spec.future_maintenance_margin_rate {
            req["future_maintenance_margin_rate"] = json!(v);
        }
        if let Some(v) = &spec.future_open_commission_rate {
            req["future_open_commission_rate"] = json!(v);
        }
        if let Some(v) = &spec.future_close_yesterday_commission_rate {
            req["future_close_yesterday_commission_rate"] = json!(v);
        }
        if let Some(v) = &spec.future_close_today_commission_rate {
            req["future_close_today_commission_rate"] = json!(v);
        }
        if let Some(v) = spec.future_slippage_ticks {
            req["future_slippage_ticks"] = json!(v);
        }
        if !future_product_overrides.is_empty() {
            req["future_product_overrides"] = json!(future_product_overrides);
        }
        if let Some(v) = &spec.slippage_bps {
            req["slippage_bps"] = json!(v);
        }
        if let Some(v) = spec.slippage_ticks {
            req["slippage_ticks"] = json!(v);
        }
        if let Some(v) = &spec.etf_slippage_bps {
            req["etf_slippage_bps"] = json!(v);
        }
        if let Some(v) = spec.etf_slippage_ticks {
            req["etf_slippage_ticks"] = json!(v);
        }
        if let Some(v) = &spec.money_market_etf_slippage_bps {
            req["money_market_etf_slippage_bps"] = json!(v);
        }
        if let Some(v) = spec.money_market_etf_slippage_ticks {
            req["money_market_etf_slippage_ticks"] = json!(v);
        }
        if let Some(v) = &spec.risk_free_rate {
            req["risk_free_rate"] = json!(v);
        }
        planned.push((case.name.clone(), req));
    }

    if spec.dry_run {
        let items: Vec<Value> = planned
            .iter()
            .map(|(name, req)| json!({"name": name, "request": req}))
            .collect();
        return Ok(json!({
            "dry_run": true,
            "ok": true,
            "study_id": study_id,
            "expected_segment_seq": expected_segment_seq,
            "strategy_id": strategy_id,
            "strategy_build_id": build_id,
            "start_date": start_date,
            "end_date": end_date,
            "max_concurrency": spec.max_concurrency,
            "baseline_id": spec.baseline,
            "cases": items,
        }));
    }

    // Dispatch with bounded concurrency
    let tasks_path = format!("studies/{study_id}/backtest-tasks");
    let max_conc = usize::from(spec.max_concurrency);
    let mut results: Vec<Value> = planned
        .iter()
        .map(|(name, _)| {
            json!({
                "name": name,
                "status": "not_dispatched",
                "task_id": Value::Null,
                "run_id": Value::Null,
                "error": Value::Null,
            })
        })
        .collect();
    let mut in_flight: Vec<(usize, String, Instant)> = Vec::new();
    let mut next_idx = 0usize;
    let mut stop_reason: Option<String> = None;

    while (next_idx < planned.len() && stop_reason.is_none()) || !in_flight.is_empty() {
        while next_idx < planned.len() && in_flight.len() < max_conc && stop_reason.is_none() {
            let (name, req) = &planned[next_idx];
            let body = json!({
                "name": name,
                "strategy": {
                    "strategy_id": strategy_id,
                    "expected_segment_seq": expected_segment_seq,
                },
                "strategy_build_id": build_id,
                "request": req,
            });
            match c.post(&tasks_path, body) {
                Ok(task) => {
                    let tid = match task["id"].as_i64() {
                        Some(id) => id,
                        None => {
                            let msg = "submit response missing task id".to_owned();
                            results[next_idx]["status"] = json!("unknown");
                            results[next_idx]["error"] = json!(msg.clone());
                            stop_reason = Some(msg);
                            next_idx += 1;
                            break;
                        }
                    };
                    results[next_idx]["task_id"] = json!(tid);
                    results[next_idx]["status"] = task["status"].clone();
                    in_flight.push((next_idx, format!("{tasks_path}/{tid}"), Instant::now()));
                }
                Err(err) => {
                    let msg = sanitize_err(&err.to_string());
                    if let Some(http) = err.downcast_ref::<HttpError>() {
                        match http.status {
                            409 => {
                                results[next_idx]["status"] = json!("rejected");
                                results[next_idx]["error"] = json!(msg.clone());
                                stop_reason = Some(format!("segment conflict: {msg}"));
                            }
                            429 | 503 => {
                                results[next_idx]["status"] = json!("backpressure");
                                results[next_idx]["error"] = json!(msg.clone());
                                stop_reason = Some(format!("server backpressure: {msg}"));
                            }
                            400 | 404 | 422 => {
                                results[next_idx]["status"] = json!("rejected");
                                results[next_idx]["error"] = json!(msg);
                            }
                            _ => {
                                results[next_idx]["status"] = json!("unknown");
                                results[next_idx]["error"] = json!(msg.clone());
                                stop_reason = Some(format!("submit error: {msg}"));
                            }
                        }
                    } else {
                        results[next_idx]["status"] = json!("unknown");
                        results[next_idx]["error"] = json!(msg.clone());
                        stop_reason = Some(format!("submit error: {msg}"));
                    }
                }
            }
            next_idx += 1;
        }

        if in_flight.is_empty() {
            break;
        }

        let mut remaining = Vec::with_capacity(in_flight.len());
        let mut poll_failed = false;
        for (idx, path, started) in in_flight.drain(..) {
            if poll_failed {
                remaining.push((idx, path, started));
                continue;
            }
            let left = c
                .limit()
                .map(|limit| limit.saturating_sub(started.elapsed()));
            if left == Some(Duration::ZERO) {
                let msg = format!("wait timeout for {path}");
                results[idx]["status"] = json!("timeout");
                results[idx]["error"] = json!(msg.clone());
                stop_reason.get_or_insert(msg);
                continue;
            }
            match c.get_with_limit(&path, left) {
                Ok(task) => match task["status"].as_str() {
                    Some("completed" | "succeeded") => {
                        results[idx]["status"] = json!("completed");
                        if let Some(rid) = task["run_id"].as_i64() {
                            results[idx]["run_id"] = json!(rid);
                        } else {
                            results[idx]["error"] = json!("completed task missing run_id");
                        }
                    }
                    Some("failed") => {
                        results[idx]["status"] = json!("failed");
                        let reason = task["error_message"]
                            .as_str()
                            .or_else(|| task["error"].as_str())
                            .unwrap_or("task failed");
                        results[idx]["error"] = json!(sanitize_err(reason));
                    }
                    Some("cancelled" | "canceled") => {
                        results[idx]["status"] = json!("cancelled");
                    }
                    Some(st) => {
                        results[idx]["status"] = json!(st);
                        remaining.push((idx, path, started));
                    }
                    None => {
                        let msg = format!("task response missing status for {path}");
                        results[idx]["status"] = json!("unknown");
                        results[idx]["error"] = json!(msg.clone());
                        stop_reason.get_or_insert(msg);
                    }
                },
                Err(err) => {
                    let msg = sanitize_err(&err.to_string());
                    results[idx]["error"] = json!(msg.clone());
                    stop_reason.get_or_insert(format!("poll error: {msg}"));
                    poll_failed = true;
                }
            }
        }
        in_flight = remaining;
        if poll_failed {
            break;
        }
        if !in_flight.is_empty() {
            std::thread::sleep(c.interval());
        }
    }

    if let Some(reason) = &stop_reason {
        for r in &mut results {
            if r["status"] == "not_dispatched" && r["error"].is_null() {
                r["error"] = json!(reason);
            }
        }
    }

    let mut completed_run_ids = Vec::new();
    for r in &results {
        if r["status"] == "completed"
            && let Some(rid) = r["run_id"].as_i64()
            && !completed_run_ids.contains(&rid)
        {
            completed_run_ids.push(rid);
        }
    }
    let mut comparison = Value::Null;
    let mut comparison_error = Value::Null;
    if let Some(baseline_id) = spec.baseline
        && !completed_run_ids.is_empty()
    {
        let mut ids = vec![baseline_id];
        for rid in &completed_run_ids {
            if *rid != baseline_id {
                ids.push(*rid);
            }
        }
        if ids.len() >= 2 {
            let joined = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
            match c
                .get(&format!(
                    "studies/{study_id}/backtests/summaries?ids={joined}"
                ))
                .and_then(|summaries| compare::multi_comparison(summaries, &ids, baseline_id, None))
            {
                Ok(cmp) => comparison = cmp,
                Err(err) => comparison_error = json!(sanitize_err(&err.to_string())),
            }
        }
    }

    let all_completed = results
        .iter()
        .all(|r| r["status"] == "completed" && r["run_id"].is_i64());
    let ok = all_completed && stop_reason.is_none() && comparison_error.is_null();

    Ok(json!({
        "dry_run": false,
        "ok": ok,
        "study_id": study_id,
        "expected_segment_seq": expected_segment_seq,
        "strategy_id": strategy_id,
        "strategy_build_id": build_id,
        "start_date": start_date,
        "end_date": end_date,
        "max_concurrency": spec.max_concurrency,
        "baseline_id": spec.baseline,
        "stop_reason": stop_reason,
        "cases": results,
        "comparison": comparison,
        "comparison_error": comparison_error,
    }))
}

pub fn table(report: &Value) -> String {
    let mut out = String::new();
    if report["dry_run"].as_bool() == Some(true) {
        let count = report["cases"].as_array().map_or(0, Vec::len);
        let _ = writeln!(
            out,
            "dry-run: {count} cases (study={}, segment={}, strategy={}, build={}, {}..{})",
            report["study_id"],
            report["expected_segment_seq"],
            report["strategy_id"],
            report["strategy_build_id"],
            report["start_date"].as_str().unwrap_or(""),
            report["end_date"].as_str().unwrap_or(""),
        );
        for case in report["cases"].as_array().into_iter().flatten() {
            let _ = writeln!(
                out,
                "  {} params={}",
                case["name"].as_str().unwrap_or(""),
                case["request"]["params"]
            );
        }
        return out;
    }
    let _ = writeln!(
        out,
        "{:<24} {:<14} {:<8} {:<8} ERROR",
        "CASE", "STATUS", "TASK", "RUN"
    );
    let cell = |v: &Value| match v {
        Value::Null => "—".to_owned(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    for case in report["cases"].as_array().into_iter().flatten() {
        let _ = writeln!(
            out,
            "{:<24} {:<14} {:<8} {:<8} {}",
            cell(&case["name"]),
            cell(&case["status"]),
            cell(&case["task_id"]),
            cell(&case["run_id"]),
            cell(&case["error"]),
        );
    }
    if let Some(reason) = report["stop_reason"].as_str() {
        let _ = writeln!(out, "stopped: {reason}");
    }
    if let Some(err) = report["comparison_error"].as_str() {
        let _ = writeln!(out, "comparison error: {err}");
    }
    if report["comparison"].is_object() {
        out.push('\n');
        out.push_str(&compare::multi_table(&report["comparison"]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grid_expands_cartesian_last_dim_fastest_and_enforces_limits() {
        let cases = expand_grid("lab", &["a=1,2".into(), "b=x,y,z".into()]).unwrap();
        assert_eq!(cases.len(), 6);
        assert_eq!(cases[0].name, "lab-001");
        assert_eq!(cases[0].params["a"], "1");
        assert_eq!(cases[0].params["b"], "x");
        assert_eq!(cases[1].params["a"], "1");
        assert_eq!(cases[1].params["b"], "y");
        assert_eq!(cases[3].params["a"], "2");
        assert_eq!(cases[3].params["b"], "x");
        assert_eq!(cases[5].name, "lab-006");
        assert_eq!(cases[5].params["b"], "z");

        assert!(expand_grid("p", &[]).is_err());
        assert!(expand_grid("p", &["a=1".into(), "a=2".into()]).is_err());
        assert!(expand_grid("p", &["a=1,,2".into()]).is_err());
        assert!(expand_grid("p", &["=1".into()]).is_err());
        let big: Vec<String> = (0..9).map(|i| format!("d{i}=0,1")).collect(); // 512 > 256
        assert!(expand_grid("p", &big).is_err());
    }

    #[test]
    fn cases_parse_json_and_toml_and_reject_invalid() {
        let json_ok = r#"{"cases":[{"name":"c1","params":{"k":"v"},"factors":{"signal":12}}]}"#;
        let parsed = parse_cases_str(json_ok, false).unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].name, "c1");
        assert_eq!(parsed[0].factors["signal"], 12);

        let toml_ok = r#"
[[cases]]
name = "t1"
[cases.params]
k = "10"
[cases.factors]
signal = 5
"#;
        let parsed_toml = parse_cases_str(toml_ok, true).unwrap();
        assert_eq!(parsed_toml[0].name, "t1");
        assert_eq!(parsed_toml[0].params["k"], "10");

        for bad in [
            r#"{"cases":[]}"#,
            r#"{"cases":[{"name":"a"},{"name":"a"}]}"#,
            r#"{"cases":[{"name":"a","unknown":1}]}"#,
            r#"{"cases":[{"name":"a","factors":{"s":0}}]}"#,
            r#"{"cases":[{"name":"a","params":{"x":"1","x":"2"}}]}"#,
        ] {
            assert!(parse_cases_str(bad, false).is_err(), "bad={bad}");
        }
    }
}
