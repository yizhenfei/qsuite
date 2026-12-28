mod common;
#[path = "factor_set_explicit/connections.rs"]
mod connections;
#[path = "factor_set_explicit/numeric.rs"]
mod numeric;

use common::factor_set_builds;
use qsuite_factor_service::{
    CreateStudyFactorSetInput, FactorService, FactorServiceError, FactorSetFilterSpec,
    FactorSetSourceKind, ResearchFilter,
};
use qsuite_jobs::JobManager;
use qsuite_storage::config::{ApiTokenConfig, ApiTokenRole, AuthConfig};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn seed(manager: &JobManager) {
    manager.db_pool().write_tx(|tx| tx.execute_batch(r#"
        INSERT INTO studies(id,name,universe,benchmark,neutralize,exec_price,created_at,updated_at)
        VALUES (26,'screen','all-stock','000300.SH','none','open','d','d');
        INSERT INTO study_segments(study_id,seq,name,start_date,end_date)
        VALUES (26,1,'in sample','2024-01-02','2024-12-31');
        INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES (26,'factor_screening',1);
        WITH seed(id,src,wm) AS (VALUES
            (70825,'llm','2024-09-03'), (70828,'gp','2024-07-03'), (70831,'manual','2024-05-17'),
            (70835,'gp','2024-09-17'), (70837,'gp','2024-12-31'), (70838,'gp',NULL))
        INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,discovery_end_date,field_groups_json,created_at,updated_at)
        SELECT id,'expr','[steps]
output="close + '||id||'"','h'||id,'h'||id,'h'||id,src,wm,'["ohlcv"]','d','d' FROM seed;
        INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
        SELECT 26,id,CASE id WHEN 70828 THEN 'evaluated' ELSE 'accepted' END,'manual','d','d' FROM factors;
        INSERT INTO factor_curations(factor_id,curation_version,verdict,canonical_hash,oriented_canonical_hash,
            canonical_factor_id,asset_scope,ast_nodes,ast_depth,warmup_days,rank_autocorr_1d,curated_at)
        SELECT id,1,'keep',expr_hash,expr_hash,id,'universal',1,1,0,0.6,'d' FROM factors;
        INSERT INTO factor_evals(factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,
            universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,
            param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,
            max_drawdown,max_dd_days,win_days_ratio,fitness,ir,avg_long_count,avg_pool_count,two_sided_turnover,
            limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,
            detail_json,evaluated_at)
        SELECT id,'h','2024-12-31','2024-01-02','2024-12-31',240,'all-stock','000300.SH',60,'none','open',
            0.05,0,1.0,1,'{}',240,0.1,0.1,0.1,0.1,0.1,10,0.5,2,CASE id WHEN 70835 THEN 2 ELSE 1 END,
            50,100,0.25,0,0,0,0,CASE id WHEN 70831 THEN '{}' ELSE
            '{"research":{"coverage":0.8,"top5_ann_excess_5d":0.05,"top5_one_sided_turnover_5d":0.5},
            "yearly_breakdown":[{"trading_days":1,"ann_excess_return":1},{"trading_days":1,"ann_excess_return":-1}]}' END,'d'
        FROM factors WHERE id != 70838;
        INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id)
        SELECT 26,factor_id,1,id FROM factor_evals;
    "#)).unwrap();
}

struct Fixture {
    manager: JobManager,
    store: FactorService,
    url: String,
    http: ureq::Agent,
    stop: tokio::sync::oneshot::Sender<()>,
    server: tokio::task::JoinHandle<()>,
    build_tasks: Vec<i64>,
    tmp: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self::with_listener(listener).await
    }

    async fn with_listener(
        listener: impl axum::serve::Listener<Addr = std::net::SocketAddr>,
    ) -> Self {
        let (tmp, manager, _) = common::fixture(None);
        seed(&manager);
        let token = |name: &str, role| ApiTokenConfig {
            name: name.into(),
            role,
            enabled: true,
            token_hash: format!("sha256:{:x}", Sha256::digest(name)),
        };
        let auth = AuthService::from_config(
            AuthConfig {
                api_tokens: vec![
                    token("research", ApiTokenRole::Research),
                    token("readonly", ApiTokenRole::ReadOnly),
                    token("admin", ApiTokenRole::Admin),
                ],
                ..Default::default()
            },
            &manager.layout().home_dir,
        )
        .unwrap();
        let store = manager.factor_service();
        let router = build_router_with_auth(manager.clone(), tmp.path().join("web"), auth);
        let addr = listener.local_addr().unwrap();
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = shutdown.await;
                })
                .await
                .unwrap()
        });
        Self {
            tmp,
            manager,
            store,
            stop,
            server,
            build_tasks: Vec::new(),
            url: format!("http://{addr}/api/studies/26/factor-sets"),
            http: common::loopback_agent(std::time::Duration::from_secs(10)),
        }
    }

    async fn close(self) {
        drop(self.http);
        self.stop.send(()).unwrap();
        self.server.await.unwrap();
        factor_set_builds::cancel_and_drain(&self.manager, &self.build_tasks).await;
        drop((self.store, self.manager));
        self.tmp.close().unwrap();
    }

    fn post(&self, path: &str, role: &str, body: &Value, expected: u16) -> Value {
        self.post_raw(path, role, &body.to_string(), expected)
    }

    fn post_raw(&self, path: &str, role: &str, body: &str, expected: u16) -> Value {
        let mut response = self
            .http
            .post(format!("{}{path}", self.url))
            .header("Authorization", format!("Bearer {role}"))
            .header("Content-Type", "application/json")
            .send(body.as_bytes())
            .unwrap_or_else(|err| panic!("POST {}{path} expected {expected}: {err:?}", self.url));
        let result: Value =
            serde_json::from_slice(&response.body_mut().read_to_vec().unwrap()).unwrap();
        assert_eq!(response.status(), expected, "{path} {body} -> {result}");
        result
    }

    fn reopen(&self) -> Connection {
        Connection::open_with_flags(self.store.path(), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    }

    // Compare full rows, including existing members, evaluation links, watermarks and sequences.
    fn snapshot(
        &self,
    ) -> std::collections::BTreeMap<&'static str, Vec<Vec<rusqlite::types::Value>>> {
        let db = self.reopen();
        [
            "study_factor_sets",
            "study_factor_set_items",
            "tasks",
            "study_factor_set_tasks",
            "study_factor_set_inputs",
            "study_factor_set_slices",
            "task_checkpoints",
            "task_events",
            "task_stats",
            "compute_cost_stats",
            "worker_metrics",
            "study_factors",
            "factor_evals",
            "study_segment_evals",
            "factor_curations",
            "factors",
            "studies",
            "study_segments",
            "sqlite_sequence",
        ]
        .into_iter()
        .map(|table| {
            let mut stmt = db
                .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
                .unwrap();
            let columns = stmt.column_count();
            let rows = stmt
                .query_map([], |row| {
                    (0..columns)
                        .map(|i| row.get(i))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            (table, rows)
        })
        .collect()
    }

    fn assert_rejected(&self, body: Value, field: &str) {
        let before = self.snapshot();
        let result = self.post("", "research", &body, 400);
        let error = &result["error"];
        assert_eq!(error["code"], "invalid_request");
        assert!(
            error["message"].as_str().unwrap().contains(field),
            "{body} -> {error}"
        );
        assert_eq!(self.snapshot(), before, "HTTP {body}");
        let input = serde_json::from_value(body).unwrap();
        let err = self
            .store
            .create_study_factor_set(Some("26"), &input)
            .unwrap_err();
        assert!(
            matches!(&err, FactorServiceError::InvalidInput(msg) if msg.contains(field)),
            "{err}"
        );
        assert_eq!(self.snapshot(), before, "service {input:?}");
    }

    fn assert_ready(&self, body: Value, ids: &[i64], gaps: Value) -> i64 {
        let input: CreateStudyFactorSetInput = serde_json::from_value(body.clone()).unwrap();
        let result = self.post("", "research", &body, 201);
        assert_eq!(result["status"], "ready");
        assert_eq!(result["factor_ids"], json!(ids));
        assert_eq!(result["spec"], json!(input.spec));
        assert_eq!(result["quota_shortfalls"], gaps);
        let id = result["id"].as_i64().unwrap();
        let mut response = self
            .http
            .get(format!("{}/{id}", self.url))
            .header("Authorization", "Bearer research")
            .call()
            .unwrap();
        assert_eq!(response.status(), 200);
        let detail: Value =
            serde_json::from_slice(&response.body_mut().read_to_vec().unwrap()).unwrap();
        assert_eq!(detail, result);
        let db = self.reopen();
        let (spec, saved_gaps, members): (String, String, String) = db.query_row(
            "SELECT spec_json, COALESCE(quota_shortfalls_json,'[]'),
                (SELECT json_group_array(factor_id ORDER BY factor_id) FROM study_factor_set_items WHERE set_id=?1)
             FROM study_factor_sets WHERE id=?1", [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        ).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&spec).unwrap(),
            result["spec"]
        );
        assert_eq!(serde_json::from_str::<Value>(&saved_gaps).unwrap(), gaps);
        let mut sorted = ids.to_vec();
        sorted.sort_unstable();
        assert_eq!(serde_json::from_str::<Vec<i64>>(&members).unwrap(), sorted);
        assert!(
            !db.prepare("SELECT 1 FROM tasks")
                .unwrap()
                .exists([])
                .unwrap()
        );
        id
    }
}

fn quotas(max: usize) -> Value {
    json!({"ohlcv":{"max":max},"fundamental":{"min":1}})
}

fn gap() -> Value {
    json!([{"field_group":"fundamental","required_min":1,"actual_count":0}])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_filters_with_and_without_quotas_are_atomic() {
    let f = Fixture::new().await;
    let filters = [
        ("accepted_only", json!(true), 70828),
        ("exclude_sources", json!(["manual"]), 70831),
        ("max_discovery_end_date", json!("2024-09-30"), 70837),
    ];
    for mask in 1..8 {
        let mut spec = json!({});
        for (bit, (field, value, _)) in filters.iter().enumerate() {
            if mask & (1 << bit) != 0 {
                spec[field] = value.clone();
            }
        }
        for with_quotas in [false, true] {
            if with_quotas {
                spec["field_group_quotas"] = quotas(1);
            }
            f.assert_ready(
                json!({"name":format!("good-{mask}-{with_quotas}"),"factor_ids":[70825],"spec":spec}),
                &[70825],
                if with_quotas { gap() } else { json!([]) },
            );
            for (field, _, id) in &filters {
                if spec.get(field).is_some() {
                    f.assert_rejected(json!({"name":"bad","factor_ids":[id],"spec":spec}), field);
                }
            }
        }
    }
    let mut spec = json!({"accepted_only":true,"exclude_sources":["manual"],"max_discovery_end_date":"2024-09-30"});
    f.assert_ready(
        json!({"name":"derived","spec":spec}),
        &[70825, 70835],
        json!([]),
    );
    spec["field_group_quotas"] = quotas(4);
    f.assert_rejected(
        json!({"name":"mixed","factor_ids":[70825,70828,70831,70837],"spec":spec}),
        "accepted_only",
    );
    spec["include_ids"] = json!([70825]);
    spec.as_object_mut().unwrap().remove("field_group_quotas");
    f.assert_rejected(
        json!({"name":"original","factor_ids":[70828,70831,70837],"spec":spec}),
        "include_ids",
    );
    f.assert_ready(
        json!({"name":"spec-only","spec":spec}),
        &[70825, 70835],
        json!([]),
    );
    f.assert_ready(
        json!({"name":"null-list","factor_ids":null,"spec":spec}),
        &[70825, 70835],
        json!([]),
    );
    f.assert_rejected(
        json!({"name":"missing","factor_ids":[70838],"spec":{"max_discovery_end_date":"2024-12-31"}}),
        "max_discovery_end_date",
    );
    f.assert_rejected(
        json!({"name":"source","factor_ids":[70825],"spec":{"sources":["gp"]}}),
        "sources",
    );
    f.assert_ready(
        json!({"name":"boundary","factor_ids":[70825],
            "spec":{"sources":["llm"],"max_discovery_end_date":"2024-09-03"}}),
        &[70825],
        json!([]),
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_count_limit_is_independent_of_quotas() {
    let f = Fixture::new().await;
    assert_eq!(FactorSetFilterSpec::default().max_factors, None);
    for (kind, base) in [
        ("absent", json!({})),
        ("empty", json!({"field_group_quotas":{}})),
        ("bounded", json!({"field_group_quotas":quotas(4)})),
    ] {
        for cap in [Some(1), Some(2), Some(3), None] {
            let mut spec = base.clone();
            if let Some(v) = cap {
                spec["max_factors"] = json!(v);
            }
            let body =
                json!({"name":format!("{kind}-{cap:?}"),"factor_ids":[70825,70835],"spec":spec});
            if cap == Some(1) {
                f.assert_rejected(body, "max_factors");
            } else {
                f.assert_ready(
                    body,
                    &[70825, 70835],
                    if kind == "bounded" { gap() } else { json!([]) },
                );
            }
        }
    }
    let mut spec = json!({"accepted_only":true,"exclude_sources":["manual"],
        "max_discovery_end_date":"2024-09-30","field_group_quotas":quotas(1)});
    f.assert_ready(
        json!({"name":"quota","factor_ids":[70825],"spec":{"field_group_quotas":quotas(1)}}),
        &[70825],
        gap(),
    );
    f.assert_rejected(
        json!({"name":"upper","factor_ids":[70825,70835],"spec":spec}),
        "field_group_quotas",
    );
    f.assert_rejected(
        json!({"name":"multiple","factor_ids":[70825,70828],"spec":spec}),
        "accepted_only",
    );
    f.assert_rejected(
        json!({"name":"zero","factor_ids":[70825],"spec":{"field_group_quotas":{"ohlcv":{"max":0}}}}),
        "field_group_quotas",
    );
    f.assert_rejected(
        json!({"name":"zero-cap","factor_ids":[70825],"spec":{"max_factors":0}}),
        "max_factors",
    );
    f.assert_rejected(
        json!({"name":"ratio","factor_ids":[70825,70835],
            "spec":{"max_factors":1,"field_group_quotas":{"ohlcv":{"max_ratio":1.0}}}}),
        "max_factors",
    );
    f.assert_rejected(
        json!({"name":"absent","factor_ids":[70827],"spec":spec}),
        "not an evaluated or accepted expression",
    );
    spec["max_factors"] = json!(1);
    spec["include_field_groups"] = json!(["ohlcv"]);
    f.assert_ready(
        json!({"name":"dedup","factor_ids":[70825,70825],"spec":spec}),
        &[70825],
        gap(),
    );
    spec["include_field_groups"] = json!(["intraday"]);
    f.assert_rejected(
        json!({"name":"group","factor_ids":[70825],"spec":spec}),
        "include_field_groups",
    );
    spec["include_field_groups"] = json!([]);
    spec["exclude_field_groups"] = json!(["ohlcv"]);
    f.assert_rejected(
        json!({"name":"group","factor_ids":[70825],"spec":spec}),
        "exclude_field_groups",
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_members_must_meet_scalar_filters_including_year_ratio() {
    let f = Fixture::new().await;
    let mut spec = json!({"min_ir":1.0,"max_two_sided_turnover":0.25,"min_autocorr":0.6,
        "min_positive_year_ratio":0.5,"max_abs_rank_corr":0.9});
    let list = |s: &Value| json!({"name":"manual","factor_ids":[70825,70835],"spec":s});
    f.assert_rejected(list(&spec), "max_abs_rank_corr");
    spec.as_object_mut().unwrap().remove("max_abs_rank_corr");
    for (key, value) in [
        ("min_ir", 1.1),
        ("max_two_sided_turnover", 0.24),
        ("min_autocorr", 0.61),
        ("min_positive_year_ratio", 0.51),
        ("min_fitness", 3.0),
        ("min_abs_rank_ic", 0.01),
        ("min_two_sided_turnover", 0.26),
        ("max_autocorr", 0.59),
        ("min_net_top5_excess_5d", 0.0),
        ("min_net_top5_excess_10d", 0.0),
    ] {
        f.assert_rejected(list(&json!({key:value})), key);
    }
    for &key in ResearchFilter::FIELD_NAMES {
        let limit = if key.starts_with("max_") { 0.0 } else { 1.0 };
        f.assert_rejected(list(&json!({key:limit})), key);
    }
    // An evaluation with no yearly detail and an absent evaluation both lack a ratio.
    for id in [70831, 70838] {
        f.assert_rejected(
            json!({"name":"missing","factor_ids":[70825,id],"spec":{"min_positive_year_ratio":0.0}}),
            "min_positive_year_ratio",
        );
    }
    f.assert_ready(
        json!({"name":"gross","factor_ids":[70825],
            "spec":{"min_net_top5_excess_5d":0.04,"round_trip_cost_bps":0.0}}),
        &[70825],
        json!([]),
    );
    spec["sort_by"] = json!("ir");
    spec["min_coverage"] = json!(0.8);
    spec["max_top5_one_sided_turnover_5d"] = json!(0.5);
    f.assert_ready(list(&spec), &[70835, 70825], json!([]));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_lists_reject_derived_inputs_before_build_or_lookup() {
    let mut f = Fixture::new().await;
    let parent = f.assert_ready(
        json!({"name":"parent","factor_ids":[70825,70828]}),
        &[70825, 70828],
        json!([]),
    );
    let rolling =
        json!({"step_bars":10,"window_bars":40,"auto_import_global":true,"eval_horizon":5});
    for (field, value) in [
        ("parent_set_id", json!(parent)),
        ("secondary_set_id", json!(parent)),
        ("combine_op", json!("diff")),
        ("include_ids", json!([70825])),
        ("exclude_ids", json!([70825])),
        ("exclude_set_ids", json!([parent])),
        ("rolling", rolling.clone()),
        ("eval_start", json!("2024-03-01")),
        ("eval_end", json!("2024-10-01")),
        ("neutralize", json!("sector")),
        ("max_abs_rank_corr", json!(1.0)),
        ("exact_orthogonal", json!(true)),
    ] {
        f.assert_rejected(
            json!({"name":"bad","factor_ids":[70825],"spec":{field:value}}),
            field,
        );
    }
    f.assert_rejected(
        json!({"name":"bad","factor_ids":[70828,70837],
            "spec":{"accepted_only":true,"eval_end":"2024-10-01","max_discovery_end_date":"2024-10-01"}}),
        "eval_end",
    );
    f.assert_rejected(
        json!({"name":"bad","factor_ids":[70828],
            "spec":{"accepted_only":true,"field_group_quotas":quotas(1),"exact_orthogonal":true}}),
        "exact_orthogonal",
    );
    f.assert_rejected(
        json!({"name":"bad","factor_ids":[70825],
            "spec":{"rolling":rolling,"include_ids":[70825,70826,70827],"field_group_quotas":quotas(1)}}),
        "rolling",
    );
    let preview = f.post(
        "/preview",
        "research",
        &json!({"accepted_only":true,"exclude_sources":["manual"],"max_discovery_end_date":"2024-09-30"}),
        200,
    );
    assert_eq!(preview["selected_count"], 2);
    f.post("/preview", "research", &json!({"factor_ids":[70825]}), 422);
    f.post(&format!("/{parent}/retry"), "research", &json!({}), 409);
    factor_set_builds::hold_for_worker(&f.manager);
    for (name, spec) in [
        ("rolling", json!({"rolling":rolling})),
        ("pit", json!({"eval_end":"2024-10-01"})),
        (
            "orthogonal",
            json!({"max_abs_rank_corr":0.9,"exact_orthogonal":true}),
        ),
    ] {
        let r = f.post("", "research", &json!({"name":name,"spec":spec}), 202);
        assert_eq!(r["status"], "queued");
        assert!(r["build_task_id"].is_i64());
        f.build_tasks.push(r["build_task_id"].as_i64().unwrap());
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_defaults_permissions_and_service_construction() {
    let f = Fixture::new().await;
    let mixed = json!({"name":"private-note","factor_ids":[70828],"spec":{"accepted_only":true}});
    let before = f.snapshot();
    for (role, status, code) in [
        ("invalid", 401, "unauthorized"),
        ("readonly", 403, "forbidden_role"),
        ("admin", 400, "invalid_request"),
    ] {
        let result = f.post("", role, &mixed, status);
        assert_eq!(result["error"]["code"], code);
        assert!(!result.to_string().contains("private-note"));
        assert_eq!(result.to_string().contains("accepted_only"), status == 400);
    }
    let null = f.post(
        "",
        "research",
        &json!({"name":"null","factor_ids":[70825],"spec":null}),
        422,
    );
    assert_eq!(null["error"]["field"], "spec");
    f.assert_rejected(
        json!({"name":"empty","factor_ids":[],"spec":{}}),
        "at least one factor",
    );
    let mut input = CreateStudyFactorSetInput {
        name: "typed".into(),
        description: None,
        tags: Vec::new(),
        source_kind: FactorSetSourceKind::Manual,
        source_model_id: None,
        spec: FactorSetFilterSpec {
            accepted_only: true,
            ..Default::default()
        },
        factor_ids: Some(vec![70828]),
    };
    assert!(
        matches!(f.store.create_study_factor_set_with_submitter(Some("26"), &input, Some("actor")),
        Err(FactorServiceError::InvalidInput(msg)) if msg.contains("accepted_only"))
    );
    assert_eq!(f.snapshot(), before);
    input.spec = FactorSetFilterSpec::default();
    assert_eq!(
        f.store
            .create_study_factor_set(Some("26"), &input)
            .unwrap()
            .factor_ids,
        [70828]
    );
    input.name = "roundtrip".into();
    f.assert_ready(serde_json::to_value(input).unwrap(), &[70828], json!([]));
    f.assert_ready(
        json!({"name":"cli","factor_ids":[70828],"description":"","tags":["manual"]}),
        &[70828],
        json!([]),
    );
    f.assert_ready(
        json!({"name":"empty-spec","factor_ids":[70828],"spec":{}}),
        &[70828],
        json!([]),
    );
    f.assert_ready(json!({"name":"defaults","factor_ids":[70828],"spec":{
        "accepted_only":false,"exact_orthogonal":false,"priority":"fitness","exclude_sources":[],
        "max_discovery_end_date":null,"neutralize":"none","eval_end":null,"rolling":null,
        "parent_set_id":null,"include_ids":[],"exclude_ids":null,"exclude_set_ids":[],
        "max_factors":null,"field_group_quotas":{},"min_coverage":null
    }}), &[70828],json!([]));
    f.close().await;
}
