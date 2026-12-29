mod common;

use axum::{
    Router,
    extract::Request,
    http::{Method, StatusCode, header::AUTHORIZATION},
    middleware,
};
use common::{api, fixture, get};
use qsuite_jobs::JobManager;
use qsuite_storage::config::{ApiTokenConfig, ApiTokenRole, AuthConfig};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const SETS: &str = "/api/studies/12/factor-sets";
const IMPORT: &str = "/api/studies/12/factor-sets/import";
const ATTACH: &str = "/api/studies/12/factors/attach-from-arenas";

fn seed(manager: &JobManager) {
    manager.disable_auto_dispatch();
    manager.db_pool().write_tx(|tx| tx.execute_batch(r#"
        INSERT INTO studies(id,name,universe,benchmark,neutralize,exec_price,created_at,updated_at)
        VALUES (12,'research','all-stock','000300.SH','none','open','d','d');
        INSERT INTO study_segments(study_id,seq,name,start_date,end_date)
        VALUES (12,1,'screen','2024-01-02','2024-12-31');
        INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES (12,'factor_screening',1);
        INSERT INTO mining_arenas(id,name,universe,benchmark,neutralize,exec_price,start_date,end_date,created_at,updated_at)
        VALUES (6,'A','all-stock','000300.SH','none','open','2024-01-02','2025-02-01','d','d'),
               (7,'B','all-stock','000300.SH','none','open','2024-01-02','2025-02-01','d','d');
        WITH RECURSIVE ids(id) AS (VALUES(1) UNION ALL SELECT id+1 FROM ids WHERE id < 112)
        INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,
                            source,discovery_end_date,field_groups_json,created_at,updated_at)
        SELECT id,'expr','[steps]
output="open + '||id||'"',printf('%064x',id),'c'||id,'o'||id,'gp',
               CASE id WHEN 111 THEN NULL WHEN 112 THEN '2025-01-01' ELSE '2024-02-01' END,
               '["ohlcv"]','d','d' FROM ids;
        INSERT INTO factor_evals(factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,
            universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,
            param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,
            max_drawdown,max_dd_days,win_days_ratio,fitness,ir,avg_long_count,avg_pool_count,two_sided_turnover,
            limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,
            detail_json,evaluated_at)
        SELECT id,'arena','2025-02-01','2024-01-02','2025-02-01',240,'all-stock','000300.SH',60,'none','open',
            0.05,0,1.0,1,'{}',240,0.1,0.1,0.1,0.1,0.1,10,0.5,2,1,50,100,0.25,0,0,0,0,'{}','d'
        FROM factors;
        INSERT INTO mining_arena_factors(arena_id,factor_id,eval_id,status,origin,added_at,updated_at)
        SELECT 6,factor_id,id,CASE WHEN factor_id BETWEEN 101 AND 110 THEN 'rejected' ELSE 'accepted' END,
               'gp','d','d' FROM factor_evals
        UNION ALL SELECT 7,factor_id,id,'accepted','import','d','d' FROM factor_evals WHERE factor_id=4;
    "#)).unwrap();
}

fn authenticated(manager: &JobManager, role: ApiTokenRole) -> Router {
    let cfg = AuthConfig {
        api_tokens: vec![ApiTokenConfig {
            name: "intake".into(),
            role,
            enabled: true,
            token_hash: format!("sha256:{:x}", Sha256::digest("test-intake")),
        }],
        ..Default::default()
    };
    let home = &manager.layout().home_dir;
    let auth = AuthService::from_config(cfg, home).unwrap();
    build_router_with_auth(manager.clone(), home.join("web"), auth).layer(middleware::map_request(
        |mut req: Request| async move {
            req.headers_mut()
                .insert(AUTHORIZATION, "Bearer test-intake".parse().unwrap());
            req
        },
    ))
}

async fn post(router: &Router, path: &str, input: Value, expected: StatusCode) -> Value {
    api(router, Method::POST, path, Some(input), expected).await
}

#[tokio::test]
async fn full_snapshot_reimport_keeps_set_id_and_rebuilds_selected_child_as_researcher() {
    let (_dir, manager, admin) = fixture(None);
    seed(&manager);
    let research = authenticated(&manager, ApiTokenRole::Research);
    let first = post(
        &admin,
        IMPORT,
        json!({"name":"snapshot","source_arena_ids":[7,6,7]}),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(first["source_arena_ids"], json!([6, 7]));
    assert_eq!(first["version"], 1);
    assert_eq!(first["factor_count"], 100);
    let set = first["set_id"].as_i64().unwrap();
    let path = format!("{SETS}/{set}");
    let detail = get(&research, &path).await;
    assert_eq!(detail["source_arena_ids"], json!([6, 7]));
    assert_eq!(detail["snapshot_version"], 1);
    assert_eq!(detail["factor_ids"].as_array().unwrap().len(), 100);
    assert_eq!(detail["items"].as_array().unwrap().len(), 100);
    assert_eq!(detail["unattached_ids"].as_array().unwrap().len(), 100);
    assert!(detail["items"][0]["ir"].is_null());
    let child = post(&research, SETS, json!({
        "name":"rolling", "spec":{"parent_set_id":set,"max_factors":20,
            "rolling":{"step_bars":10,"window_bars":40,"eval_horizon":5,"auto_import_global":false}}
    }), StatusCode::ACCEPTED).await;
    let old_id = child["id"].as_i64().unwrap();
    assert_eq!(child["spec"]["parent_snapshot_version"], 1);
    // The fixture has no market history. Finish the task before reusing its rules.
    let old_task = child["build_task_id"].as_i64().unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='completed' WHERE task_id=?",
                [old_task],
            )
        })
        .unwrap();
    let preview = json!({"set_id":set,"dry_run":true});
    let before = post(&research, IMPORT, preview.clone(), StatusCode::OK).await;
    assert_eq!(before["changed"], false);
    assert_eq!(before["rolling_set_ids"], json!([old_id]));
    let stale = json!({"set_id":set,"preview_token":before["preview_token"]});
    let unchanged = post(&research, IMPORT, stale.clone(), StatusCode::OK).await;
    assert_eq!(unchanged["version"], 1);
    assert_eq!(unchanged["rebuilds"], json!([]));
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute_batch(
                "UPDATE mining_arena_factors SET status='rejected' WHERE factor_id<=3;
         UPDATE mining_arena_factors SET status='accepted' WHERE factor_id BETWEEN 101 AND 110;",
            )
        })
        .unwrap();
    post(&research, IMPORT, stale, StatusCode::CONFLICT).await;
    let current = post(&research, IMPORT, preview, StatusCode::OK).await;
    assert_eq!(current["version"], 1);
    assert_eq!(current["added_ids"].as_array().unwrap().len(), 10);
    assert_eq!(current["removed_ids"], json!([1, 2, 3]));
    assert_eq!(current["unchanged_ids"].as_array().unwrap().len(), 97);
    assert_eq!(get(&research, &path).await, detail);
    let updated = post(
        &research,
        IMPORT,
        json!({
            "set_id":set, "preview_token":current["preview_token"],"rebuild_set_ids":[old_id]
        }),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(updated["set_id"], set);
    assert_eq!(updated["version"], 2);
    assert_eq!(updated["factor_count"], 107);
    assert_eq!(get(&research, &path).await["factor_count"], 107);
    let rebuilt = &updated["rebuilds"][0];
    assert_ne!(rebuilt["id"], old_id);
    assert_eq!(rebuilt["parent_set_id"], set);
    assert_eq!(rebuilt["spec"]["parent_snapshot_version"], 2);
    assert_eq!(
        get(&research, &format!("{SETS}/{old_id}")).await["spec"]["parent_snapshot_version"],
        1
    );
    let task = manager
        .task(rebuilt["build_task_id"].as_i64().unwrap())
        .unwrap();
    assert!(task.submitted_by.is_some());
    assert_eq!(
        task.submitted_by,
        manager.task(old_task).unwrap().submitted_by
    );
    assert_eq!(
        manager
            .db_pool()
            .read()
            .query_row("SELECT COUNT(*) FROM study_factors", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn batch_attach_previews_drafts_and_skips_existing_and_unavailable_members() {
    let (_dir, manager, admin) = fixture(None);
    seed(&manager);
    let research = authenticated(&manager, ApiTokenRole::Research);
    let input = json!({"source_arena_ids":[6,7], "max_discovery_end_date":"2024-02-01"});
    let mut dry = input.clone();
    dry["dry_run"] = json!(true);
    let preview = post(&research, ATTACH, dry, StatusCode::OK).await;
    assert_eq!(preview["total_candidates"], 102);
    assert_eq!(preview["attached_ids"], json!([]));
    assert_eq!(preview["skipped"]["missing_watermark"]["ids"], json!([111]));
    assert_eq!(preview["skipped"]["after_cutoff"]["ids"], json!([112]));
    let attached = post(&research, ATTACH, input.clone(), StatusCode::OK).await;
    assert_eq!(attached["attached_ids"], preview["would_attach_ids"]);
    assert_eq!(attached["attached_ids"].as_array().unwrap().len(), 100);
    let repeat = post(&admin, ATTACH, input, StatusCode::OK).await;
    assert_eq!(repeat["skipped"]["already_attached"]["count"], 100);
    assert_eq!(repeat["attached_ids"], json!([]));
    assert_eq!(
        manager
            .db_pool()
            .read()
            .query_row(
                "SELECT COUNT(*) FROM study_factors WHERE status='draft' AND origin='manual'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        100
    );
    let single = "/api/studies/12/factors";
    let target = json!({"factor":"101"});
    let result = post(&research, single, target.clone(), StatusCode::CREATED).await;
    assert_eq!(result["id"], 101);
    post(&research, single, target, StatusCode::CONFLICT).await;
}

#[tokio::test]
async fn intake_rejects_readonly_and_invalid_input_before_writing() {
    let (_dir, manager, admin) = fixture(None);
    seed(&manager);
    let readonly = authenticated(&manager, ApiTokenRole::ReadOnly);
    for path in [IMPORT, ATTACH] {
        for dry in [true, false] {
            let input = json!({"source_arena_ids":[6],"dry_run":dry});
            let error = post(&readonly, path, input, StatusCode::FORBIDDEN).await;
            assert_eq!(error["error"]["code"], "forbidden_role");
        }
        let error = post(
            &admin,
            path,
            json!({"source_arrena_ids":[6]}),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await;
        assert!(
            error["error"]["message"]
                .as_str()
                .unwrap()
                .contains("source_arrena_ids")
        );
        let invalid = post(&admin, path, json!({}), StatusCode::BAD_REQUEST).await;
        assert_eq!(invalid["error"]["code"], "invalid_request");
    }
    assert_eq!(get(&admin, SETS).await, json!([]));
}
