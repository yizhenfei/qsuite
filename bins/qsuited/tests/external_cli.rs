#[path = "support/workbench.rs"]
mod workbench;
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{ApiTokenConfig, ApiTokenRole, AuthConfig},
};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{fs, path::Path, process::Command, time::Instant};
use workbench::{build_bin, market_fixture};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn external_cli() {
    // Nextest retains stderr on timeout, even if the child never returns its output.
    let start = Instant::now();
    let stage =
        |label: &str| eprintln!("[external_cli +{}ms] {label}", start.elapsed().as_millis());
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let repo = root.join("repo");
    fs::create_dir(&repo).unwrap();
    let layout = StorageLayout::new(root.join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let days = market_fixture(&layout, 100, true);
    let mut jobs = JobsConfig::new(layout);
    // StrategyCompiler sets its own temporary CARGO_TARGET_DIR. An inherited
    // build-dir would still serialize pushes on the workspace's release lock.
    #[cfg(unix)]
    if std::env::var_os("CARGO_BUILD_BUILD_DIR").is_some() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        symlink(
            std::path::absolute(&jobs.cargo_bin).unwrap(),
            root.join("cargo"),
        )
        .unwrap();
        jobs.cargo_bin = root.join("strategy-cargo");
        fs::write(
            &jobs.cargo_bin,
            br#"#!/bin/sh
unset CARGO_BUILD_BUILD_DIR
exec "${0%/*}/cargo" "$@"
"#,
        )
        .unwrap();
        fs::set_permissions(&jobs.cargo_bin, fs::Permissions::from_mode(0o700)).unwrap();
    }
    stage("build qworker");
    jobs.qworker_bin = build_bin("qworker");
    stage("build qsuite");
    let bin = build_bin("qsuite");
    stage("start server and scheduler");
    let manager = JobManager::new(jobs).unwrap();
    let token = |name: &str, role| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    };
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                token("research-key", ApiTokenRole::Research),
                token("readonly-key", ApiTokenRole::ReadOnly),
                token("admin-key", ApiTokenRole::Admin),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), root.join("web"), auth);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let factors = manager.factor_service();
    let scheduler = tokio::spawn(async move { manager.run_scheduler(shutdown).await });
    let profile = root.join("client.toml");
    fs::write(
        &profile,
        format!(
            "[profiles.prod]\nurl='{url}'\ntoken='research-key'\n[profiles.ro]\nurl='{url}'\ntoken='readonly-key'\n"
        ),
    )
    .unwrap();
    let run_cli_raw = |args: &str, profile_override: Option<&str>| {
        let mut cmd = Command::new(&bin);
        cmd.current_dir(&repo)
            .env("QSUITE_CLIENT_CONFIG", &profile)
            .env_remove("QSUITE_PROFILE")
            .env_remove("QSUITE_STUDY")
            .env_remove("QSUITE_URL")
            .env_remove("QSUITE_TOKEN");
        if let Some(p) = profile_override {
            cmd.args(["--profile", p]);
        }
        stage(&format!(
            "qsuite [{}] {args}",
            profile_override.unwrap_or("default")
        ));
        let output = cmd
            .args(args.split_whitespace())
            .args(["--json", "--poll-ms", "50", "--wait-timeout-secs", "90"])
            .output()
            .unwrap();
        stage(&format!("qsuite returned {}", output.status));
        output
    };
    let cli = |args: &str| -> Value {
        let out = run_cli_raw(args, None);
        assert!(
            out.status.success(),
            "{args}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };
    let cli_ro = |args: &str| -> Value {
        let out = run_cli_raw(args, Some("ro"));
        assert!(
            out.status.success(),
            "ro {args}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };
    let cli_ro_forbidden = |args: &str| {
        let out = run_cli_raw(args, Some("ro"));
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !out.status.success()
                && (combined.contains("forbidden_role") || combined.contains("403")),
            "expected 403 forbidden_role for ro {args}, got status={} output={combined}",
            out.status
        );
    };
    cli("init --study signals --profile prod");
    assert!(repo.join(".qsuite.toml").is_file());
    assert!(
        fs::read_to_string(repo.join(".gitignore"))
            .unwrap()
            .contains(".qsuite/")
    );
    assert!(
        repo.join(".qsuite/sdk/qsuite-strategy-sdk/Cargo.toml")
            .is_file()
    );
    let synced = cli("sdk sync");
    let sdk = repo.join(".qsuite/sdk/qsuite-strategy-sdk");
    assert_eq!(
        synced["sdk_fingerprint"],
        qsuite_strategy_compiler::sdk_fingerprint()
    );
    assert!(sdk.join("src/stats.rs").is_file());
    let project_cargo = |dir: &Path, action: &str| {
        stage(&format!("cargo {action} --offline in {}", dir.display()));
        let mut cmd = Command::new(env!("CARGO"));
        cmd.current_dir(dir)
            .args([action, "--offline"])
            .env_remove("CARGO_TARGET_DIR")
            .env_remove("CARGO_BUILD_BUILD_DIR");
        cmd
    };
    let tested = project_cargo(&sdk, "test").output().unwrap();
    assert!(
        tested.status.success(),
        "{}",
        String::from_utf8_lossy(&tested.stderr)
    );
    assert!(String::from_utf8_lossy(&tested.stdout).contains("stats::tests::"));
    let me = cli("auth whoami");
    assert_eq!(me["role"], "research");
    assert_eq!(me["via_token"], true);
    let caps = cli("capabilities");
    assert_eq!(caps["data_store"]["available_etf_count"], 5);
    assert!(caps["factor_dsl"]["operators"].is_array());
    assert!(caps["strategy_sdk"]["templates"].is_array());
    cli(&format!(
        "study create --name signals --template standard_2seg --universe 000300.SH --segment {}:{} --segment {}:{}",
        days[72], days[92], days[93], days[115]
    ));
    fs::write(
        repo.join("alpha.toml"),
        "[steps]\noutput = 'ts_ret(close, 2)'",
    )
    .unwrap();
    assert_eq!(cli("factor check alpha.toml")["ok"], true);
    let id = cli("factor create alpha.toml")["id"].as_i64().unwrap();
    let eval = cli(&format!(
        "factor eval {id} --wait --daily-csv daily.csv --ic-csv ic.csv --out report.json"
    ));
    assert_eq!(eval["status"], "succeeded");
    for path in ["daily.csv", "ic.csv"] {
        assert!(fs::read_to_string(repo.join(path)).unwrap().lines().count() > 1);
    }
    assert_eq!(cli("factor list")["items"][0]["factor"]["id"], id);
    fs::write(
        repo.join("other.toml"),
        "[steps]\noutput = 'ts_ret(close, 3)'",
    )
    .unwrap();
    let other = cli("factor create other.toml")["id"].as_i64().unwrap();
    let second_eval = cli(&format!(
        "factor eval {other} --wait --no-quantiles --min-list-days 2 --booksize 1000 --ic-horizon 1"
    ));
    assert_eq!(second_eval["report"]["config"]["min_list_days"], 2);
    assert!(second_eval["report"]["quantiles"].is_null());
    let show = || cli(&format!("factor show {other}"))["evals"][0].clone();
    let original = show();
    assert!(original["coverage"].is_number());
    assert!(original.get("rank_ic_10d").is_some());
    assert!(original.get("top5_one_sided_turnover_5d").is_some());
    let filtered = cli(r#"factor list --sort rank_ic_5d --filter {"min_coverage":0}"#);
    assert_eq!(filtered["total"], 2);
    factors.write_tx(|tx| {
        tx.execute("UPDATE factor_evals SET detail_json=json_remove(detail_json,'$.research') WHERE factor_id=?", [other])?;
        Ok(())
    }).unwrap();
    let filtered = cli(r#"factor list --sort rank_ic_5d --filter {"min_coverage":0}"#);
    assert_eq!(filtered["total"], 1);
    let selected = cli(r#"factor-set preview --filter {"min_coverage":0,"priority":"rank_ic_5d"}"#);
    assert_eq!(selected["selected_count"], 1);
    let decimals =
        cli(r#"factor-set preview --filter {"min_coverage":0.0,"priority":"rank_ic_5d"}"#);
    assert_eq!(selected, decimals);
    let whole = cli(r#"factor-set preview --filter {"min_margin_bps":15}"#);
    assert_eq!(
        whole,
        cli(r#"factor-set preview --filter {"min_margin_bps":15.0}"#)
    );
    let combined = cli(
        r#"factor-set preview --filter {"min_abs_rank_ic_5d":0.035,"min_ic_decay_5d":1.4,"min_top5_ann_excess":0.15,"min_margin_bps":15.0,"min_corr_size":-0.25,"min_coverage":0.75,"max_tie_ratio":0.30,"max_two_sided_turnover":0.30,"min_positive_year_ratio":0.80}"#,
    );
    assert_eq!(combined["selected_count"], 0);
    let preview = "factor eval-backfill --segment 1 --limit 1";
    let missing = cli(preview);
    assert_eq!(missing["items"][0]["factor_id"], other);
    assert!(show()["coverage"].is_null());
    assert_eq!(cli(&format!("{preview} --apply"))["next_after"], other);
    assert_eq!(cli(preview)["missing_before"], 0);
    assert_eq!(show(), original);
    fs::write(
        repo.join("inverse.toml"),
        "[steps]\noutput = '-cs_rank(circ_cap)'",
    )
    .unwrap();
    let inverse = cli("factor create inverse.toml")["id"].as_i64().unwrap();
    cli(&format!("factor eval {inverse} --wait --neutralize market"));
    let detail = cli(&format!("factor show {inverse}"));
    assert!(detail["evals"][0]["corr_size"].as_f64().unwrap() < -0.999);
    let all = cli(r#"factor-set preview --filter {"min_corr_size":-1.0}"#);
    let screened = cli(r#"factor-set preview --filter {"min_corr_size":-0.25,"min_coverage":0.0}"#);
    assert!(
        all["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["factor_id"] == inverse)
    );
    assert!(
        screened["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["factor_id"] != inverse)
    );
    assert!(
        screened["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["factor_id"] == other)
    );
    let set = cli(&format!(
        "factor-set create --name signals --factors {id},{other}"
    ));
    let set_id = set["id"].as_i64().unwrap();
    assert_eq!(set["factor_ids"].as_array().unwrap().len(), 2);
    let fs_tagged = cli(&format!(
        "factor-set tag {set_id} --add baseline --note fs_note"
    ));
    assert_eq!(fs_tagged["tags"], serde_json::json!(["baseline"]));
    let fs_archived = cli(&format!("factor-set archive {set_id}"));
    assert!(fs_archived["archived_at"].is_string());
    let fs_unarchived = cli(&format!("factor-set unarchive {set_id}"));
    assert!(fs_unarchived["archived_at"].is_null());
    cli_ro_forbidden(&format!("factor-set tag {set_id} --add ro_bad"));
    cli("strategy init strategies/demo --template blank_skeleton");
    assert!(
        project_cargo(&repo.join("strategies/demo"), "check")
            .status()
            .unwrap()
            .success()
    );
    let src = repo.join("strategies/demo/strategy.rs");
    let original = fs::read_to_string(&src).unwrap();
    let original = original
        .replace(
            "rebalance_days: usize,",
            "rebalance_days: usize,\n    #[param(default = \"\", desc = \"目标 ETF\")]\n    etfs: String,",
        )
        .replace(
            "params: Params,",
            "params: Params,\n    etfs: Vec<Symbol>,",
        )
        .replace(
            "self.params = params;",
            r#"self.etfs = params.etfs.split(',').filter(|s| !s.trim().is_empty()).map(|code| Symbol::from_str(code.trim())).collect();
        self.params = params;"#,
        );
    let source = original.replace(
        "ctx.log(LogLevel::Debug, \"调仓日\");",
        r#"
        let stock = ctx.history(Symbol::from_str("600000.SH"), 61, AdjustMode::Raw);
        let _mean = stats::avg_amount(stock, 15);
        if let Some((s, b)) = stats::aligned_returns(stock, ctx.index_history(Symbol::from_str("000300.SH"), 61)) {
            let _beta = stats::rolling_beta(&s, &b, 40);
            let _vol = stats::realized_vol_annualized(&s);
        }
        ctx.log(LogLevel::Info, "策略归档");
        if ctx.trade_day_index()==0{
            for code in ["511260.SH", "511880.SH", "518880.SH"] {
                let sym = Symbol::from_str(code);
                if ctx.bar(sym).is_none() || ctx.factor("signal",sym).is_some() {
                    return Err("unexpected ETF visibility or factor leakage".into());
                }
            }
            if self.etfs.is_empty() {
                ctx.order_target_qty(Symbol::from_str("600000.SH"),qsuite_strategy_sdk::Qty::shares(100),OrderType::Market)?;
            } else {
                for &target in &self.etfs {
                    ctx.order_target_qty(target,qsuite_strategy_sdk::Qty::shares(100),OrderType::Market)?;
                }
            }
        }
    "#,
    );
    assert_ne!(source, original);
    fs::write(src, source).unwrap();
    for action in ["check", "test"] {
        let out = project_cargo(&repo.join("strategies/demo"), action)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let push = "strategy push strategies/demo --compile --wait";
    let first = cli(push);
    assert_eq!(first["reused"], false);
    let second = cli(push);
    assert_eq!(second["reused"], true);
    assert_eq!(first["build"]["id"], second["build"]["id"]);
    cli(&format!(
        "study create --name stocks --template standard_2seg --universe all-stock --segment {}:{} --segment {}:{}",
        days[72], days[92], days[93], days[115]
    ));
    let stock_factor = cli(&format!("factor --study stocks attach {id}"))["id"]
        .as_i64()
        .unwrap();
    let result = cli(&format!("factor --study stocks eval {stock_factor} --wait"));
    assert_eq!(result["status"], "succeeded");
    for (study, signal, code) in [
        ("stocks", stock_factor, "511260.SH"),
        ("stocks", stock_factor, "511880.SH"),
        ("stocks", stock_factor, "511260.SH,518880.SH"),
        ("signals", id, "511260.SH"),
    ] {
        let output = cli(&format!(
            "backtest --study {study} run --strategy demo --factor signal={signal} --param etfs={code} --wait"
        ));
        let run = output["id"].as_i64().unwrap();
        let trades = cli(&format!("backtest --study {study} trades {run}"));
        let expected: Vec<&str> = code.split(',').collect();
        assert_eq!(trades["total"], expected.len(), "{trades}");
        for (i, expected_code) in expected.iter().enumerate() {
            let fill = &trades["items"][i];
            assert_eq!(fill["security_id"], *expected_code);
            assert_eq!(fill["stamp_duty"], "0");
            assert_eq!(fill["price"], "100.007");
            assert_eq!(fill["qty"], "100");
        }
    }
    cli("strategy init strategies/rolling --template factor_topk_staggered");
    assert!(
        project_cargo(&repo.join("strategies/rolling"), "check")
            .status()
            .unwrap()
            .success()
    );
    let compiled = cli("strategy push strategies/rolling --compile --wait");
    let build = compiled["build"]["id"].as_i64().unwrap();
    let cmd = format!(
        "backtest run --strategy rolling --build-id {build} --factor signal={id} --param top_k=1 --param rebalance_days=5 --cash 10000000 --wait"
    );
    let scan = cli(&format!("{cmd} --phase-sweep 5 --name shifted"));
    let group_id = scan["group_id"].as_str().unwrap().to_owned();
    let shown_group = cli(&format!("backtest show {group_id}"));
    assert_eq!(shown_group["kind"], "group");
    let group_cmp = cli(&format!("backtest compare {group_id}"));
    assert_eq!(group_cmp["rows"].as_array().unwrap().len(), 5);
    assert_eq!(
        cli_ro(&format!("backtest show {group_id}"))["kind"],
        "group"
    );
    assert_eq!(
        cli_ro(&format!("backtest compare {group_id}"))["rows"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    let phases = scan["phase_sweep_summary"]["phases"].as_array().unwrap();
    assert_eq!(phases.len(), 5);
    for (k, p) in phases.iter().enumerate() {
        assert_eq!(p["offset"], k);
        assert_eq!(p["start_date"], days[72 + k].to_string());
        assert_eq!(p["end_date"], days[88 + k].to_string());
        assert_eq!(p["trading_days"], 17);
        assert_eq!(p["task_id"], scan["task_ids"][k]);
        let detail = cli(&format!("backtest show {}", p["run_id"]));
        assert_eq!(
            detail["summary"]["holdings_attribution"],
            p["holdings_attribution"]
        );
    }
    let plain = cli(&cmd);
    let stats = cli(&format!("{cmd} --holdings-attribution"));
    assert!(plain["summary"].get("holdings_attribution").is_none());
    assert!(plain["summary"]["metrics"]["capacity_wan"].is_null());
    assert!(stats["summary"]["metrics"]["capacity_wan"].is_number());
    let mut plain_metrics = plain["summary"]["metrics"].clone();
    let mut stats_metrics = stats["summary"]["metrics"].clone();
    plain_metrics
        .as_object_mut()
        .unwrap()
        .remove("capacity_wan");
    stats_metrics
        .as_object_mut()
        .unwrap()
        .remove("capacity_wan");
    assert_eq!(plain_metrics, stats_metrics);
    assert_eq!(plain["equity_curve"], stats["equity_curve"]);
    let attr = &stats["summary"]["holdings_attribution"];
    assert!(attr["invested_days"].as_u64().unwrap() > 0, "{attr}");
    assert!(attr["cap_weights"][0].as_f64().unwrap() > 0.99);
    assert!(
        attr["index_exposures"]["000300.SH"]["pairs"]
            .as_u64()
            .unwrap()
            >= 2
    );
    assert!(attr["index_exposures"]["000852.SH"]["beta"].is_null());
    let run = cli("backtest run --strategy demo --name demo_unique --wait");
    let id = run["summary"]["id"].as_i64().unwrap();
    assert_eq!(run["id"], id);
    let shown = cli(&format!("backtest show {id}"));
    assert_eq!(shown["id"], id);
    assert_eq!(shown["summary"], run["summary"]);
    let shown_named = cli("backtest show demo_unique");
    assert_eq!(shown_named["id"], id);
    assert_eq!(cli_ro("backtest show demo_unique")["id"], id);
    let bt_task_id = scan["task_ids"][0].as_i64().unwrap();
    let bt_task_logs = cli(&format!("tasks logs {bt_task_id}"));
    assert!(bt_task_logs["content"].is_string());
    let priced = cli("backtest run --strategy demo --slippage-bps 15 --risk-free-rate 0.02 --wait");
    let other_id = priced["id"].as_i64().unwrap();
    assert_eq!(priced["summary"]["config"]["slippage_bps"], "15");
    assert_eq!(priced["summary"]["config"]["risk_free_rate"], "0.02");
    let comparison = cli(&format!("backtest compare {id} {other_id}"));
    assert_eq!(comparison["baseline_id"], id.to_string());
    assert_eq!(comparison["rows"].as_array().unwrap().len(), 2);
    assert_eq!(comparison["rows"][1]["id"], other_id.to_string());
    assert_eq!(comparison["rows"][1]["delta"].as_object().unwrap().len(), 5);
    assert!(comparison["overlap_days"].as_u64().unwrap() > 0);
    assert_eq!(
        comparison["correlation_matrix"]["ids"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(comparison["warnings"].as_array().unwrap().len(), 2);
    let rep = cli(&format!("backtest report {id} --monthly"));
    assert_eq!(rep["kind"], "single");
    assert!(rep["monthly"].is_array());
    assert!(rep["reject_stats"].is_object());
    assert_eq!(rep["log_diagnostics"]["source"], "archive");
    assert!(
        rep["index_exposures"]["000300.SH"]["pairs"]
            .as_u64()
            .unwrap()
            >= 2
    );
    cli(&format!("backtest export {id} --out exported"));
    let export: Value =
        serde_json::from_slice(&fs::read(repo.join("exported/export.json")).unwrap()).unwrap();
    assert_eq!(export["summary"], run["summary"]);
    assert!(export["trades"].is_array());
    assert_eq!(fs::read_dir(repo.join("exported")).unwrap().count(), 1);
    for (name, positions, logs) in [
        ("pos", true, false),
        ("log", false, true),
        ("both", true, true),
    ] {
        let flags = format!(
            "{} {}",
            if positions { "--include-positions" } else { "" },
            if logs { "--include-logs" } else { "" }
        );
        cli(&format!("backtest export {id} --out {name} {flags}"));
        let dir = repo.join(name);
        assert_eq!(
            fs::read(dir.join("export.json")).unwrap(),
            fs::read(repo.join("exported/export.json")).unwrap()
        );
        assert_eq!(dir.join("positions.csv").exists(), positions);
        assert_eq!(dir.join("logs.txt").exists(), logs);
    }
    let positions = fs::read_to_string(repo.join("both/positions.csv")).unwrap();
    let mut rows = positions.lines();
    assert_eq!(
        rows.next(),
        Some(
            "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name"
        )
    );
    for row in export["equity_curve"].as_array().unwrap().iter().skip(1) {
        let fields = rows.next().unwrap().split(',').collect::<Vec<_>>();
        assert_eq!(fields.len(), 10);
        assert_eq!(row["trade_date"], fields[0]);
        assert_eq!(&fields[1..3], &["600000.SH", "100"]);
        assert_eq!(row["position_count"], 1);
        assert_eq!(row["market_value"], fields[6]);
        assert_eq!(&fields[8..10], &["", ""]);
    }
    assert_eq!(rows.next(), None);
    let logs = fs::read_to_string(repo.join("both/logs.txt")).unwrap();
    assert_eq!(logs.matches("策略归档").count(), 2);
    assert!(!logs.contains("[qsuited]"));
    let bt_tagged = cli("backtest tag demo_unique --add prod_cand --note bt_note");
    assert_eq!(
        bt_tagged["summary"]["tags"],
        serde_json::json!(["prod_cand"])
    );
    let bt_archived = cli("backtest archive demo_unique");
    assert!(bt_archived["summary"]["archived_at"].is_string());
    let bt_unarchived = cli("backtest unarchive demo_unique");
    assert!(bt_unarchived["summary"]["archived_at"].is_null());
    cli_ro_forbidden("backtest tag demo_unique --add ro_bad");
    stage("POST study advance");
    let mut response = ureq::post(format!("{url}/api/studies/signals/advance"))
        .header("Authorization", "Bearer research-key")
        .config()
        .http_status_as_error(false)
        .build()
        .send_empty()
        .unwrap();
    assert_eq!(response.status(), 403);
    let error: Value = serde_json::from_slice(&response.body_mut().read_to_vec().unwrap()).unwrap();
    assert_eq!(error["error"]["code"], "forbidden_role");
    stage("stop scheduler");
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
    stage("scheduler stopped");
    let combine_dry = cli(&format!(
        "combine run --factor-set {set_id} --model-type equal_rank --dry-run"
    ));
    assert_eq!(combine_dry["valid"], true);
    assert!(combine_dry["resolved_config"].is_object());
    let named_dry = cli(&format!(
        "combine run --factor-set {set_id} --name cli_named_eq --model-type equal_rank --dry-run"
    ));
    assert_eq!(named_dry["valid"], true);
    let named_combine = cli(&format!(
        "combine run --factor-set {set_id} --name cli_named_eq --model-type equal_rank --no-wait"
    ));
    assert_eq!(named_combine["target_name"], "cli_named_eq");
    assert_eq!(named_combine["status"], "queued");
    cli_ro_forbidden(&format!(
        "combine run --factor-set {set_id} --model-type equal_rank --dry-run"
    ));
    let combine = cli(&format!("combine run --factor-set {set_id} --no-wait"));
    let combine_id = combine["id"].as_i64().unwrap();
    assert_eq!(combine["factor_set_id"], set_id);
    assert_eq!(combine["status"], "queued");
    assert!(combine["combine_config"]["train_window"].is_number());
    let cb_tagged = cli(&format!("combine tag {combine_id} --add v1 --note cb_note"));
    assert_eq!(cb_tagged["tags"], serde_json::json!(["v1"]));
    let cb_archived = cli(&format!("combine archive {combine_id}"));
    assert!(cb_archived["archived_at"].is_string());
    let cb_unarchived = cli(&format!("combine unarchive {combine_id}"));
    assert!(cb_unarchived["archived_at"].is_null());
    cli_ro_forbidden(&format!("combine tag {combine_id} --add ro_bad"));
    let cb_logs = cli(&format!("tasks logs {combine_id}"));
    assert!(cb_logs["content"].is_string());
    assert!(cli_ro(&format!("tasks logs {combine_id}"))["content"].is_string());
    let filtered = cli(&format!(
        r#"combine run --factor-set {set_id} --no-wait --overrides {{"label_horizon":5,"embargo_days":6,"train_window":480,"valid_window":60,"sample_filter":{{"min_circ_cap_yi":20.0,"min_avg_amount_20d_wan":3000.0,"min_price":2.0,"min_circ_cap_pct":0.30,"exclude_st":true,"exclude_star":true,"exclude_entry_limit_up":true}},"rank_within_filtered":true}}"#
    ));
    let config = &filtered["combine_config"];
    assert_eq!(config["train_window"], 480);
    assert_eq!(config["rank_within_filtered"], true);
    assert_eq!(
        config["sample_filter"]["min_circ_cap_pct"].to_string(),
        "0.3"
    );
    assert_eq!(config["sample_filter"]["exclude_entry_limit_up"], true);
    stage("abort server and clean up");
    server.abort();
}
