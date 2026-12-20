use super::{JobsError, Result, TaskActor, TaskManager};
use qsuite_storage::tasks::{TaskKind, TaskPriority};
use rusqlite::{Connection, params, types::ValueRef};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Redacts host absolute paths, Bearer tokens, and secret key/value pairs from
/// text returned to non-admin research or read-only API clients.
pub fn sanitize_public_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        // Redact "Bearer <token>" (case-insensitive)
        if raw[i..]
            .get(..7)
            .is_some_and(|s| s.eq_ignore_ascii_case("bearer "))
        {
            out.push_str("Bearer [REDACTED]");
            i += 7;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            continue;
        }
        // Redact common secret key=value / key:value fragments
        let secret_prefix = ["api_key", "secret", "password", "token"]
            .into_iter()
            .find(|k| {
                raw[i..]
                    .get(..k.len())
                    .is_some_and(|s| s.eq_ignore_ascii_case(k))
                    && raw[i + k.len()..]
                        .chars()
                        .next()
                        .is_some_and(|c| c == '=' || c == ':')
                    && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
            });
        if let Some(k) = secret_prefix {
            out.push_str(&raw[i..i + k.len() + 1]);
            out.push_str("[REDACTED]");
            i += k.len() + 1;
            while i < bytes.len()
                && !matches!(
                    bytes[i],
                    b' ' | b'\t' | b'\r' | b'\n' | b',' | b';' | b'"' | b'\'' | b')' | b'}'
                )
            {
                i += 1;
            }
            continue;
        }
        // Redact absolute POSIX paths with known host roots or 2+ segments
        let boundary = i == 0
            || matches!(
                bytes[i - 1],
                b' ' | b'\t' | b'\r' | b'\n' | b':' | b'=' | b'"' | b'\'' | b'(' | b'['
            );
        if boundary
            && bytes[i] == b'/'
            && let Some(rest) = raw[i..].get(1..)
        {
            let host_root = [
                "Users/", "home/", "var/", "tmp/", "Volumes/", "opt/", "etc/", "private/", "root/",
                "mnt/", "srv/",
            ]
            .into_iter()
            .any(|p| rest.starts_with(p));
            if host_root {
                out.push_str("[REDACTED_PATH]");
                i += 1;
                while i < bytes.len()
                    && !matches!(
                        bytes[i],
                        b' ' | b'\t'
                            | b'\r'
                            | b'\n'
                            | b','
                            | b';'
                            | b'"'
                            | b'\''
                            | b')'
                            | b']'
                            | b'}'
                    )
                {
                    i += 1;
                }
                continue;
            }
        }
        // Redact Windows drive paths (e.g. C:\...)
        if boundary && bytes[i].is_ascii_alphabetic() && raw[i + 1..].starts_with(":\\") {
            out.push_str("[REDACTED_PATH]");
            i += 3;
            while i < bytes.len()
                && !matches!(
                    bytes[i],
                    b' ' | b'\t' | b'\r' | b'\n' | b',' | b';' | b'"' | b'\'' | b')' | b']' | b'}'
                )
            {
                i += 1;
            }
            continue;
        }
        let ch = raw[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn sanitize_json(v: &mut Value) {
    match v {
        Value::String(s) => *s = sanitize_public_text(s),
        Value::Array(arr) => arr.iter_mut().for_each(sanitize_json),
        Value::Object(map) => {
            map.retain(|k, _| {
                !matches!(
                    k.as_str(),
                    "submitted_by" | "llm_cost" | "llm_cost_usd" | "llm_currency"
                )
            });
            for val in map.values_mut() {
                sanitize_json(val);
            }
        }
        _ => {}
    }
}

type Filters = BTreeMap<String, String>;
fn invalid(field: &str) -> JobsError {
    JobsError::Invalid(format!("invalid {field}"))
}
fn number(q: &Filters, k: &str, default: i64, min: i64, max: i64) -> Result<i64> {
    match q.get(k) {
        None => Ok(default),
        Some(s) => s
            .parse()
            .ok()
            .filter(|n| (min..=max).contains(n))
            .ok_or_else(|| invalid(k)),
    }
}
fn choice<'a>(q: &'a Filters, key: &str, options: &[&str]) -> Result<Option<&'a str>> {
    let v = q.get(key).map(String::as_str);
    if v.is_some_and(|s| !options.contains(&s)) {
        return Err(invalid(key));
    }
    Ok(v)
}
fn priority(s: &str) -> Result<(TaskPriority, i64)> {
    match s {
        "high" | "4" => Ok((TaskPriority::High, 4)),
        "normal" | "2" => Ok((TaskPriority::Normal, 2)),
        "low" | "1" => Ok((TaskPriority::Low, 1)),
        _ => Err(invalid("priority")),
    }
}
fn rows(db: &Connection, sql: &str, args: impl rusqlite::Params) -> Result<Vec<Value>> {
    let mut st = db.prepare(sql)?;
    let cols: Vec<_> = st.column_names().into_iter().map(String::from).collect();
    Ok(st
        .query_map(args, |row| {
            let mut obj = json!({});
            for (i, key) in cols.iter().enumerate() {
                obj[key] = match row.get_ref(i)? {
                    ValueRef::Integer(n) => json!(n),
                    ValueRef::Real(n) => json!(n),
                    ValueRef::Text(_) => json!(row.get::<_, String>(i)?),
                    _ => Value::Null,
                };
            }
            Ok(obj)
        })?
        .collect::<rusqlite::Result<_>>()?)
}
const TASK: &str = "SELECT t.task_id,t.kind,t.title,t.study_id,t.source_task_id,t.submitted_by _submitted_by,t.priority,t.status,t.stage,t.wait_reason,t.wait_started_at,t.progress_done,t.progress_total,t.progress_unit,t.run_epoch,t.state_version,t.stop_reason,t.error_message,t.created_at,t.started_at,t.finished_at,t.updated_at,coalesce(s.total_core_secs,0) total_core_secs,coalesce(s.stage_durations_json,'{}') _stage_durations_json,coalesce(s.biz_counters_json,'{}') _biz_counters_json,coalesce(s.llm_input_tokens,0) llm_input_tokens,coalesce(s.llm_output_tokens,0) llm_output_tokens,coalesce(s.llm_cost_usd,'0') llm_cost_usd,j.total_cost _job_total_cost,j.currency _job_currency,ct.params_json _curation_params_json,ct.summary_json _curation_summary_json,ct.active_ms _curation_active_ms,(SELECT r.id FROM backtest_tasks bt JOIN backtest_runs r ON r.id=bt.run_id WHERE t.kind='backtest' AND bt.task_id=t.task_id) _bt_run_id,(SELECT fst.set_id FROM study_factor_set_tasks fst WHERE t.kind='factor_set' AND fst.task_id=t.task_id) _fs_set_id FROM tasks t LEFT JOIN task_stats s USING(task_id) LEFT JOIN jobs j USING(task_id) LEFT JOIN curation_tasks ct ON ct.task_id=t.task_id";
fn decorate_for(t: &mut Value, usd_to_cny: rust_decimal::Decimal, actor: &TaskActor) {
    let submitted_by = t
        .as_object_mut()
        .and_then(|o| o.remove("_submitted_by"))
        .and_then(|v| v.as_str().map(String::from));
    let parse_obj = |raw: Option<String>| -> Value {
        raw.and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}))
    };
    let stage_durations = t
        .as_object_mut()
        .and_then(|o| o.remove("_stage_durations_json"))
        .and_then(|v| v.as_str().map(String::from));
    let biz_counters = t
        .as_object_mut()
        .and_then(|o| o.remove("_biz_counters_json"))
        .and_then(|v| v.as_str().map(String::from));
    t["stage_durations"] = parse_obj(stage_durations);
    t["biz_counters"] = parse_obj(biz_counters);
    let curation_params = t
        .as_object_mut()
        .and_then(|o| o.remove("_curation_params_json"))
        .and_then(|v| v.as_str().map(String::from));
    let curation_summary = t
        .as_object_mut()
        .and_then(|o| o.remove("_curation_summary_json"))
        .and_then(|v| v.as_str().map(String::from));
    let curation_active_ms = t
        .as_object_mut()
        .and_then(|o| o.remove("_curation_active_ms"))
        .and_then(|v| v.as_i64());
    if t["kind"].as_str() == Some("curation") {
        t["curation_params"] = parse_obj(curation_params);
        t["curation_summary"] = parse_obj(curation_summary);
        t["curation_active_ms"] = json!(curation_active_ms.unwrap_or(0));
    }
    let fs_set_id = t
        .as_object_mut()
        .and_then(|o| o.remove("_fs_set_id"))
        .and_then(|v| v.as_i64());
    let bt_run_id = t
        .as_object_mut()
        .and_then(|o| o.remove("_bt_run_id"))
        .and_then(|v| v.as_i64());
    let job_cost = t
        .as_object_mut()
        .and_then(|o| o.remove("_job_total_cost"))
        .and_then(|v| v.as_str().map(String::from));
    let job_currency = t
        .as_object_mut()
        .and_then(|o| o.remove("_job_currency"))
        .and_then(|v| v.as_str().map(String::from));
    if let (Some(cost_raw), Some(currency)) = (job_cost, job_currency) {
        if let Ok(amount) = rust_decimal::Decimal::from_str_exact(cost_raw.trim()) {
            let usd = crate::store::cost_to_usd(amount, &currency, usd_to_cny);
            t["llm_cost_usd"] = json!(usd.to_string());
        }
        t["llm_cost"] = json!(cost_raw);
        t["llm_currency"] = json!(currency);
    } else {
        t["llm_cost"] = t["llm_cost_usd"].clone();
        t["llm_currency"] = json!("USD");
    }
    let kind_parsed = t["kind"].as_str().and_then(|s| match s {
        "mining" => Some(TaskKind::Mining),
        "seed" => Some(TaskKind::Seed),
        "combine" => Some(TaskKind::Combine),
        "curation" => Some(TaskKind::Curation),
        "backtest" => Some(TaskKind::Backtest),
        "factor_set" => Some(TaskKind::FactorSet),
        "gru" => Some(TaskKind::Gru),
        "factor_eval" => Some(TaskKind::FactorEval),
        "segment_eval" => Some(TaskKind::SegmentEval),
        _ => None,
    });
    let actions: &[&str] = if actor.is_admin() {
        match (t["status"].as_str(), t["kind"].as_str()) {
            (Some("running" | "queued"), Some("curation")) => &["pause", "cancel"],
            (Some("paused"), Some("curation")) => &["resume", "cancel"],
            (Some("queued" | "running" | "pausing" | "paused"), _) => &["cancel"],
            (Some("completed"), Some("factor_set")) => &[],
            (Some("completed" | "failed" | "cancelled"), _) => &["retry"],
            _ => &[],
        }
    } else if matches!(
        t["status"].as_str(),
        Some("queued" | "running" | "pausing" | "paused")
    ) && kind_parsed.is_some_and(|k| actor.can_cancel_task(k, submitted_by.as_deref()))
    {
        &["cancel"]
    } else {
        &[]
    };
    t["allowed_actions"] = json!(actions);
    if !actor.is_admin() {
        if let Some(clean) = t
            .get("error_message")
            .and_then(Value::as_str)
            .map(sanitize_public_text)
        {
            t["error_message"] = json!(clean);
        }
        if let Some(o) = t.as_object_mut() {
            o.remove("llm_cost");
            o.remove("llm_cost_usd");
            o.remove("llm_currency");
            o.remove("llm_input_tokens");
            o.remove("llm_output_tokens");
        }
    }
    t["progress"] =
        json!({"done":t["progress_done"],"total":t["progress_total"],"unit":t["progress_unit"]});
    let route = match t["kind"].as_str() {
        Some("mining") => format!("/api/jobs/{}", t["task_id"]),
        Some("curation") => format!("/api/curation/tasks/{}", t["task_id"]),
        Some("segment_eval") => format!("/api/studies/{}", t["study_id"]),
        Some("seed") => format!("/api/studies/{}/seed-runs/{}", t["study_id"], t["task_id"]),
        Some("combine") => format!(
            "/api/studies/{}/combine-runs/{}",
            t["study_id"], t["task_id"]
        ),
        Some("gru") => format!("/api/studies/{}/gru-runs/{}", t["study_id"], t["task_id"]),
        Some("factor_eval") => format!(
            "/api/studies/{}/factor-evals/fe_{}",
            t["study_id"], t["task_id"]
        ),
        Some("factor_set") => match fs_set_id {
            Some(id) => format!("/api/studies/{}/factor-sets/{id}", t["study_id"]),
            None => format!("/api/studies/{}/factor-sets", t["study_id"]),
        },
        _ => match bt_run_id {
            Some(run_id) => format!("/api/studies/{}/backtests/{run_id}", t["study_id"]),
            None => format!(
                "/api/studies/{}/backtest-tasks/{}",
                t["study_id"], t["task_id"]
            ),
        },
    };
    t["detail_route"] = json!(route);
}
impl TaskManager {
    pub(super) fn task_view_in(&self, db: &Connection, id: i64) -> Result<Value> {
        self.task_view_for_in(db, &TaskActor::Admin, id)
    }
    pub(super) fn task_view_for_in(
        &self,
        db: &Connection,
        actor: &TaskActor,
        id: i64,
    ) -> Result<Value> {
        let mut t = rows(db, &format!("{TASK} WHERE t.task_id=?"), [id])?
            .pop()
            .ok_or(JobsError::NotFound("task"))?;
        if !actor.is_admin() && t["kind"].as_str() == Some("mining") {
            return Err(JobsError::NotFound("task"));
        }
        decorate_for(&mut t, self.usd_to_cny(), actor);
        Ok(t)
    }
    pub fn task_view(&self, id: i64) -> Result<Value> {
        self.task_view_for(&TaskActor::Admin, id)
    }
    pub fn task_view_for(&self, actor: &TaskActor, id: i64) -> Result<Value> {
        self.task_view_for_in(&self.db_pool().read(), actor, id)
    }
    pub fn task_command(&self, id: i64, action: &str, body: &Value) -> Result<Value> {
        self.task_command_for(&TaskActor::Admin, id, action, body)
    }
    pub fn task_command_for(
        &self,
        actor: &TaskActor,
        id: i64,
        action: &str,
        body: &Value,
    ) -> Result<Value> {
        if !actor.is_admin() && action != "cancel" {
            return Err(JobsError::Forbidden(
                "only admin may execute this task action".into(),
            ));
        }
        let v = body["expected_state_version"]
            .as_i64()
            .filter(|v| *v > 0)
            .ok_or_else(|| invalid("expected_state_version"))?;
        match action {
            "pause" => {
                let task = self.pause(id, v)?;
                self.task_view(task.task_id)
            }
            "resume" => self
                .resume_with_snapshot(id, v, |tx, t| self.task_view_in(tx, t.task_id))
                .map(|(_, view)| view),
            "cancel" => {
                let (_, view) = self.cancel_for_actor_with_snapshot(
                    actor,
                    id,
                    Some(v),
                    None,
                    None,
                    |tx, t| self.task_view_for_in(tx, actor, t.task_id),
                )?;
                Ok(view)
            }
            "retry" => {
                let (_, view) = self.retry_checked_with_snapshot(
                    id,
                    body["op_id"]
                        .as_str()
                        .filter(|s| s.len() <= 128)
                        .ok_or_else(|| invalid("op_id"))?,
                    Some(v),
                    |tx, t| self.task_view_in(tx, t.task_id),
                )?;
                self.wake_tasks();
                Ok(view)
            }
            "priority" => {
                let p = &body["priority"];
                let task =
                    self.set_priority(id, priority(p.as_str().unwrap_or(&p.to_string()))?.0, v)?;
                self.task_view(task.task_id)
            }
            _ => Err(invalid("action")),
        }
    }
    pub fn task_page(&self, q: &Filters) -> Result<Value> {
        self.task_page_for(&TaskActor::Admin, q)
    }
    pub fn task_page_for(&self, actor: &TaskActor, q: &Filters) -> Result<Value> {
        let kind = choice(
            q,
            "kind",
            &[
                "mining",
                "seed",
                "combine",
                "curation",
                "backtest",
                "factor_set",
                "gru",
                "factor_eval",
                "segment_eval",
            ],
        )?;
        let non_admin_flag: i64 = i64::from(!actor.is_admin());
        let show_completed_factor_evals =
            match q.get("include_short_factor_evals").map(String::as_str) {
                None | Some("false" | "0") => false,
                Some("true" | "1") => true,
                Some(_) => return Err(invalid("include_short_factor_evals")),
            } || kind == Some("factor_eval");
        let statuses = [
            "queued",
            "running",
            "pausing",
            "paused",
            "cancelling",
            "cancelled",
            "completed",
            "failed",
        ];
        let allowed_status_filters = [
            "active",
            "queued",
            "running",
            "pausing",
            "paused",
            "cancelling",
            "cancelled",
            "completed",
            "failed",
        ];
        let status = choice(q, "status", &allowed_status_filters)?;
        let study = number(q, "study_id", 0, 1, i64::MAX)?;
        let p = q
            .get("priority")
            .map(|s| priority(s))
            .transpose()?
            .map(|a| a.1);
        let search = q.get("q");
        let page = number(q, "page", 1, 1, 100000000)?;
        let limit = number(q, "limit", number(q, "page_size", 50, 1, 200)?, 1, 200)?;
        let offset = number(q, "offset", (page - 1) * limit, 0, i64::MAX)?;
        let filter = "WHERE (?1 IS NULL OR t.kind=?1) AND (?2=0 OR t.study_id=?2) AND (?3 IS NULL OR t.priority=?3) AND (?4 IS NULL OR instr(lower(t.title),lower(?4)) OR cast(t.task_id AS TEXT)=?4) AND (?5=1 OR NOT (t.kind='factor_eval' AND t.status='completed')) AND (?9=0 OR t.kind!='mining')";
        let conn = self.db_pool().read();
        let db = conn.unchecked_transaction()?;
        let mut counts = json!({});
        for s in statuses {
            counts[s] = json!(0);
        }
        let mut total = 0;
        let show_flag: i64 = i64::from(show_completed_factor_evals);
        for r in rows(
            &db,
            &format!("SELECT t.status status,count(*) n FROM tasks t {filter} GROUP BY t.status"),
            params![
                kind,
                study,
                p,
                search,
                show_flag,
                Option::<&str>::None,
                0i64,
                0i64,
                non_admin_flag
            ],
        )? {
            let s = r["status"].as_str().unwrap();
            counts[s] = r["n"].clone();
            let matches_filter = match status {
                None => true,
                Some("active") => matches!(s, "queued" | "running" | "pausing" | "cancelling"),
                Some(v) => s == v,
            };
            if matches_filter {
                total += r["n"].as_i64().unwrap();
            }
        }
        let mut items = rows(
            &db,
            &format!(
                "{TASK} {filter} AND (?6 IS NULL OR (?6='active' AND t.status IN ('queued','running','pausing','cancelling')) OR t.status=?6) ORDER BY t.task_id DESC LIMIT ?7 OFFSET ?8"
            ),
            params![
                kind,
                study,
                p,
                search,
                show_flag,
                status,
                limit,
                offset,
                non_admin_flag
            ],
        )?;
        let rate = self.usd_to_cny();
        items.iter_mut().for_each(|t| decorate_for(t, rate, actor));
        Ok(json!({"items":items,"total":total,"status_counts":counts,"page":page,"limit":limit}))
    }
    pub fn event_page(&self, id: Option<i64>, q: &Filters) -> Result<Value> {
        self.event_page_for(&TaskActor::Admin, id, q)
    }
    pub fn event_page_for(&self, actor: &TaskActor, id: Option<i64>, q: &Filters) -> Result<Value> {
        let before = number(q, "before_event_id", i64::MAX, 1, i64::MAX)?;
        let limit = number(q, "limit", 100, 1, 500)?;
        let filter = q.get("filter");
        let mut items = if let Some(id) = id {
            let task = self.task(id)?;
            if !actor.can_read_task_kind(task.kind) {
                return Err(JobsError::NotFound("task"));
            }
            rows(
                &self.db_pool().read(),
                "SELECT event_id,task_id,run_epoch,event_kind,actor,from_status,to_status,stage,wait_reason,detail_json,created_at FROM task_events WHERE task_id=?1 AND event_id<?2 AND (?3 IS NULL OR to_status=?3 OR event_kind=?3) ORDER BY event_id DESC LIMIT ?4",
                params![id, before, filter, limit],
            )?
        } else {
            if !actor.is_admin() {
                return Err(JobsError::Forbidden(
                    "only admin may view autoscaler events".into(),
                ));
            }
            rows(
                &self.db_pool().read(),
                "SELECT * FROM autoscaler_events WHERE event_id<?1 AND (?2 IS NULL OR reason=?2 OR action=?2) ORDER BY event_id DESC LIMIT ?3",
                params![before, filter, limit],
            )?
        };
        if !actor.is_admin() {
            for item in &mut items {
                sanitize_json(item);
            }
        }
        Ok(json!({"items":items,"next_before_event_id":items.last().map(|r|&r["event_id"])}))
    }
    pub fn alert_page(&self, q: &Filters) -> Result<Value> {
        let status = choice(q, "status", &["active", "resolved"])?;
        let limit = number(q, "limit", 100, 1, 500)?;
        let since = time(q, "since")?;
        let offset = number(q, "offset", 0, 0, i64::MAX)?;
        let items = rows(
            &self.db_pool().read(),
            "SELECT alert_id,target_kind,target_id,alert_reason,severity,status,occurrence_count,first_seen_at,last_seen_at,resolved_at FROM system_alerts WHERE (?1 IS NULL OR status=?1) AND (?2 IS NULL OR target_kind=?2) AND (?3 IS NULL OR target_id=?3) AND (?4 IS NULL OR julianday(last_seen_at)>=julianday(?4)) ORDER BY last_seen_at DESC,alert_id DESC LIMIT ?5 OFFSET ?6",
            params![
                status,
                q.get("target_kind"),
                q.get("target_id"),
                since,
                limit,
                offset
            ],
        )?;
        Ok(json!({"items":items}))
    }
    pub fn metric_series(&self, id: &str, q: &Filters) -> Result<Value> {
        let g = choice(q, "granularity", &["1m", "1h"])?.unwrap_or("1m");
        let from = time(q, "from")?;
        let to = time(q, "to")?;
        if matches!((&from,&to),(Some(a),Some(b)) if a>=b) {
            return Err(invalid("to"));
        }
        let items = rows(
            &self.db_pool().read(),
            "SELECT *,sample_secs/(CASE WHEN granularity='1m' THEN 60.0 ELSE 3600.0 END) coverage_ratio,busy_thread_secs/nullif(capacity_thread_secs,0) utilization_weighted,remaining_core_secs_weighted/nullif(sample_secs,0) remaining_core_secs_avg,1.0*cache_hits/nullif(cache_requests,0) cache_hit_ratio FROM worker_metrics WHERE granularity=?1 AND worker_id=?2 AND (?3 IS NULL OR julianday(bucket_utc)>=julianday(?3)) AND (?4 IS NULL OR julianday(bucket_utc)<julianday(?4)) ORDER BY bucket_utc",
            params![g, id, from, to],
        )?;
        Ok(json!({"items":items}))
    }
}
fn time(q: &Filters, key: &str) -> Result<Option<String>> {
    q.get(key)
        .map(|s| {
            s.parse::<chrono::DateTime<chrono::Utc>>()
                .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
                .map_err(|_| invalid(key))
        })
        .transpose()
}
