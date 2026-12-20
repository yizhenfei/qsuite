use qsuite_storage::{PathSource, StorageLayout};
use qsuite_strategy_compiler::{
    CompileOutcome, StrategyCacheGcReport, StrategyCompiler, builtin_strategy_templates,
    current_abi_cache_key,
};
use qsuite_strategy_sdk::ABI_VERSION;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, env::consts::DLL_SUFFIX, fs, path::PathBuf, process::Command};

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
    assert_eq!(templates.len(), 4);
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
