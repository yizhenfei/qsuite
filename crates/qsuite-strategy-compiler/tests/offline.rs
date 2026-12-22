use qsuite_storage::{PathSource, StorageLayout};
use qsuite_strategy_compiler::{
    CompileOutcome, StrategyCacheGcPolicy, StrategyCacheGcReport, StrategyCompiler,
    WorkerTargetAbi, builtin_strategy_templates, current_abi_cache_key,
};
use qsuite_strategy_sdk::ABI_VERSION;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    env::consts::DLL_SUFFIX,
    fs,
    path::PathBuf,
    process::Command,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn compiler(dir: &tempfile::TempDir) -> StrategyCompiler {
    StrategyCompiler::new(
        StorageLayout::new(dir.path().into(), PathSource::Cli),
        env!("CARGO"),
        "qworker",
    )
}

fn build_qworker() -> PathBuf {
    if let Some(path) = option_env!("CARGO_BIN_EXE_qworker") {
        return PathBuf::from(path);
    }
    let workspace = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut cmd = Command::new(env!("CARGO"));
    cmd.current_dir(workspace).args([
        "build",
        "--offline",
        "--message-format=json",
        "-p",
        "qworker",
        "--bin",
        "qworker",
    ]);
    if !cfg!(debug_assertions) {
        cmd.arg("--release");
    }
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find_map(|v| {
            if v["target"]["name"] == "qworker" {
                v["executable"].as_str().map(PathBuf::from)
            } else {
                None
            }
        })
        .expect("qworker executable")
}

#[test]
fn templates_pass_standalone_inspection() {
    let root = tempfile::tempdir().unwrap();
    let mut c = compiler(&root);
    c.qworker_bin = build_qworker();
    let templates = builtin_strategy_templates();
    assert_eq!(templates.len(), 6);
    let mut hashes = std::collections::HashSet::new();
    for t in templates {
        let outcome = c.compile(t.source_code).unwrap();
        let CompileOutcome::Succeeded {
            plugin_sha256,
            source_sha256,
            abi_version,
            meta_name,
            meta_version,
            meta_description,
            diagnostics,
            ..
        } = outcome
        else {
            panic!("{outcome:?}")
        };
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
        assert_eq!(abi_version, ABI_VERSION);
        assert_eq!(meta_name, t.name);
        assert_eq!(meta_description, t.description);
        assert!(!meta_version.is_empty());
        let path = c.cached_plugin_path(&source_sha256);
        assert_eq!(
            path,
            c.layout
                .strategies_cache_dir()
                .join(current_abi_cache_key())
                .join(format!("{source_sha256}{DLL_SUFFIX}"))
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(std::fs::read(path).unwrap())),
            plugin_sha256
        );
        assert!(hashes.insert(plugin_sha256));
    }
    assert_eq!(
        std::fs::read_dir(c.layout.strategy_build_cache_dir().join("work"))
            .unwrap()
            .count(),
        0
    );
}
#[test]
fn errors_report_primary_source_line() {
    let root = tempfile::tempdir().unwrap();
    let c = compiler(&root);
    for (source, line, needle) in [
        ("fn bad() {\n let x = ;\n}", 2, "expected"),
        (
            "fn bad() {\n\n unsafe { std::ptr::null::<u8>().read(); }\n}",
            3,
            "unsafe",
        ),
    ] {
        let CompileOutcome::Failed {
            diagnostics,
            compiler_output,
            ..
        } = c.compile(source).unwrap()
        else {
            panic!("accepted {source}")
        };
        assert!(
            diagnostics.iter().any(|d| d.level == "error"
                && d.line == Some(line)
                && d.column.is_some_and(|n| n > 0)
                && d.message.contains(needle)),
            "{compiler_output}"
        );
    }
}

#[test]
fn transparent_rebuild_is_shared_by_concurrent_cache_misses() {
    let root = tempfile::tempdir().unwrap();
    let mut c = compiler(&root);
    c.qworker_bin = build_qworker();
    let source = builtin_strategy_templates()[0].source_code;
    let sha = format!("{:x}", Sha256::digest(source.as_bytes()));
    assert!(c.ensure_compiled("../unsafe", source).is_err());
    assert!(c.ensure_compiled(&sha, "different").is_err());
    let load = || c.ensure_compiled(&sha, source).unwrap().unwrap();
    let built = load();
    assert!(built.recompiled);
    let hit = load();
    assert!(!hit.recompiled);
    assert_eq!(hit.bytes, built.bytes);
    assert_eq!(hit.plugin_sha256, built.plugin_sha256);
    fs::remove_dir_all(c.layout.strategies_cache_dir()).unwrap();
    let (a, b) = std::thread::scope(|scope| {
        let other = scope.spawn(load);
        (load(), other.join().unwrap())
    });
    assert_ne!(a.recompiled, b.recompiled);
    assert!(!a.bytes.is_empty());
    assert_eq!(a.bytes, b.bytes);
    assert_eq!(a.plugin_sha256, format!("{:x}", Sha256::digest(&a.bytes)));
}

#[test]
fn cache_gc_keeps_active_plugins_current_sdk_and_recent_writes() {
    let root = tempfile::tempdir().unwrap();
    let c = compiler(&root);
    let active = "a".repeat(64);
    let live = c.cached_plugin_path(&active);
    let obsolete = c.cached_plugin_path(&"b".repeat(64));
    let tmp = live.with_file_name(".tmp.new");
    let keep = BTreeSet::from([active]);
    assert_eq!(
        c.gc_cache(&keep, false).unwrap(),
        StrategyCacheGcReport::default()
    );
    let old = c.layout.strategies_cache_dir().join("abi-v0");
    let sdk = c.layout.strategy_build_cache_dir().join("sdk-v0");
    let current = c.layout.strategy_build_cache_dir().join(format!(
        "sdk-v{ABI_VERSION}-{:016x}",
        qsuite_strategy_sdk::ffi::LAYOUT_HASH
    ));
    for dir in [&old, &sdk, &current] {
        fs::create_dir_all(dir.join("nested")).unwrap();
        fs::write(dir.join("nested/data"), b"123").unwrap();
    }
    fs::create_dir_all(live.parent().unwrap()).unwrap();
    for file in [&live, &obsolete, &tmp] {
        fs::write(file, b"data").unwrap();
    }
    let expected = StrategyCacheGcReport {
        deleted_dirs: 2,
        deleted_plugins: 1,
        freed_bytes: 10,
    };
    assert_eq!(c.gc_cache(&keep, true).unwrap(), expected);
    assert!(old.exists() && sdk.exists() && obsolete.exists());
    assert_eq!(c.gc_cache(&keep, false).unwrap(), expected);
    assert!(!old.exists() && !sdk.exists() && !obsolete.exists());
    assert!(live.exists() && tmp.exists() && current.exists());
    assert_eq!(
        c.gc_cache(&keep, false).unwrap(),
        StrategyCacheGcReport::default()
    );
}

#[test]
fn cache_gc_cleans_expired_work_and_target_by_last_used_with_dry_run_parity() {
    let root = tempfile::tempdir().unwrap();
    let c = compiler(&root);
    let active = "a".repeat(64);
    let keep = BTreeSet::from([active.clone()]);

    // Dry run on empty cache performs zero writes (no compile.lock created).
    assert_eq!(
        c.gc_cache(&keep, true).unwrap(),
        StrategyCacheGcReport::default()
    );
    assert!(!c.layout.strategy_build_cache_dir().exists());

    // Retain current-ABI foreign target dir as well as host dir.
    let foreign = if cfg!(target_os = "linux") {
        WorkerTargetAbi::for_target("macos", "aarch64")
    } else {
        WorkerTargetAbi::for_target("linux", "x86_64")
    };
    let foreign_plugin = c.cached_plugin_path_for(&foreign, &active).unwrap();
    fs::create_dir_all(foreign_plugin.parent().unwrap()).unwrap();
    fs::write(&foreign_plugin, b"foreign-bin").unwrap();

    // Unknown file inside current ABI dir must be skipped.
    let unknown = c.cached_plugin_path(&active).with_file_name("README.txt");
    fs::create_dir_all(unknown.parent().unwrap()).unwrap();
    fs::write(&unknown, b"keep-me").unwrap();

    // Symlink inside strategies dir must be skipped.
    #[cfg(unix)]
    {
        let sym = c.layout.strategies_cache_dir().join("abi-v0-symlink");
        std::os::unix::fs::symlink(root.path(), &sym).unwrap();
    }

    // Create expired work/build-* and shared target/ with old target.last_used marker.
    let build_root = c.layout.strategy_build_cache_dir();
    let work_dir = build_root.join("work/build-old-1");
    let target_dir = build_root.join("target/release");
    fs::create_dir_all(&work_dir).unwrap();
    fs::create_dir_all(&target_dir).unwrap();
    fs::write(work_dir.join("Cargo.toml"), b"x").unwrap();
    fs::write(target_dir.join("artifact"), b"12345").unwrap();
    let old_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .saturating_sub(10 * 24 * 3600);
    fs::write(build_root.join("target.last_used"), old_epoch.to_string()).unwrap();

    let policy = StrategyCacheGcPolicy {
        recent_grace: Duration::from_secs(3600),
        work_ttl: Duration::ZERO,
        shared_target_ttl: Duration::from_secs(24 * 3600),
    };
    let dry = c.gc_cache_with_policy(&keep, policy, true).unwrap();
    assert_eq!(dry.deleted_dirs, 2);
    assert_eq!(dry.freed_bytes, 6);
    assert!(work_dir.exists() && target_dir.exists() && !build_root.join("compile.lock").exists());

    let real = c.gc_cache_with_policy(&keep, policy, false).unwrap();
    assert_eq!(real, dry);
    assert!(!work_dir.exists() && !build_root.join("target").exists());
    assert!(foreign_plugin.exists() && unknown.exists());
}

#[test]
fn foreign_target_compile_rejected_locally_and_timeout_kills_process() {
    let root = tempfile::tempdir().unwrap();
    let mut c = compiler(&root);
    let foreign = if cfg!(target_os = "linux") {
        WorkerTargetAbi::for_target("macos", "aarch64")
    } else {
        WorkerTargetAbi::for_target("linux", "x86_64")
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let err = rt
        .block_on(c.compile_for_target_async(&foreign, "fn main() {}", None))
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::Unsupported);

    // Timeout kills a slow cargo subprocess cleanly and releases compile lock.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let slow_cargo = root.path().join("slow-cargo.sh");
        fs::write(&slow_cargo, "#!/bin/sh\nsleep 30\n").unwrap();
        fs::set_permissions(&slow_cargo, fs::Permissions::from_mode(0o755)).unwrap();
        c.cargo_bin = slow_cargo;
        c.build_timeout = Duration::from_millis(200);
        let outcome = c.compile("pub fn ok() {}").unwrap();
        assert!(matches!(
            outcome,
            CompileOutcome::Failed { compiler_output, .. } if compiler_output.contains("timed out")
        ));
        // Subsequent GC acquires the lock immediately (lock was released).
        assert_eq!(
            c.gc_cache(&BTreeSet::new(), false).unwrap(),
            StrategyCacheGcReport::default()
        );
    }
}

#[test]
fn portfolio_tranche_book_and_rebalancer_compile_via_embedded_sdk() {
    let embedded = qsuite_strategy_compiler::embedded_sdk_files();
    for expected in [
        "src/portfolio.rs",
        "src/portfolio/filter.rs",
        "src/portfolio/allocate.rs",
    ] {
        assert!(
            embedded.iter().any(|(path, _)| *path == expected),
            "missing embedded SDK file: {expected}"
        );
    }
    let root = tempfile::tempdir().unwrap();
    let mut c = compiler(&root);
    c.qworker_bin = build_qworker();
    let source = r#"
use std::collections::BTreeMap;
use qsuite_strategy_sdk::*;

struct RollingTrancheStrategy {
    book: StaggeredWeightBook,
}

impl Default for RollingTrancheStrategy {
    fn default() -> Self {
        Self {
            book: StaggeredWeightBook::with_warmup_mode(3, TrancheWarmupMode::RampIn),
        }
    }
}

impl Strategy for RollingTrancheStrategy {
    type Params = NoParams;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "rolling_tranche_smoke".into(),
            version: "0.1.0".into(),
            description: "Smoke test for full portfolio execution infrastructure".into(),
        }
    }

    fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        let locked = LockedPositions::scan(ctx, Some(SecurityType::Stock))?;
        let slot_held = self.book.current_slot_symbols();
        let ranked = ranked_factor_symbols(ctx.factors("signal"));
        let filter = PoolFilter::default().with_min_list_days(60);
        let cfg = TopKBufferConfig::new(2, 4, 50);
        let sel = select_topk_with_buffer(
            ctx,
            &ranked,
            &slot_held,
            &locked.locked,
            &locked.locked_sector_counts,
            &filter,
            &cfg,
        )?;
        let weights = WeightAllocator::inv_vol(21).allocate_bps(ctx, &sel.selected, 7_000)?;
        let merged = merge_sleeves(&[&weights], 7_000)?;
        self.book.push_tranche(merged.weights_bps)?;
        let stocks = self
            .book
            .target_weights_bps_with_locked(&locked.locked, locked.locked_bps, 7_000);
        let mut etfs = BTreeMap::new();
        etfs.insert(Symbol::from_str("511260.SH"), 2_000);
        let exec = ThreePassExecutor::new()
            .with_stock_deadband(Deadband::RelativePct(20))
            .with_etf_deadband(Deadband::Bps(50))
            .with_max_total_weight_bps(9_900)
            .with_tag("tranche");
        let _report: RebalanceReport =
            exec.execute_with_etf(ctx, &stocks, &etfs, locked.locked_bps)?;
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(RollingTrancheStrategy);
"#;
    let outcome = c.compile(source).unwrap();
    match outcome {
        CompileOutcome::Succeeded { meta_name, .. } => {
            assert_eq!(meta_name, "rolling_tranche_smoke");
        }
        CompileOutcome::Failed {
            diagnostics,
            compiler_output,
            ..
        } => {
            panic!("compile failed: {diagnostics:?}\n{compiler_output}");
        }
    }
}
