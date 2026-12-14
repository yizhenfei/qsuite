use qsuite_storage::{PathSource, StorageLayout};
use qsuite_strategy_compiler::{CompileOutcome, StrategyCompiler, builtin_strategy_templates};
use qsuite_strategy_sdk::ABI_VERSION;
use sha2::{Digest, Sha256};
use std::{env::consts::DLL_SUFFIX, path::PathBuf, process::Command};

fn compiler(dir: &tempfile::TempDir) -> StrategyCompiler {
    StrategyCompiler::new(
        StorageLayout::new(dir.path().into(), PathSource::Cli),
        env!("CARGO"),
        "qbacktest",
    )
}

fn build_qbacktest() -> PathBuf {
    let workspace = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = Command::new(env!("CARGO"))
        .current_dir(workspace)
        .args([
            "build",
            "--offline",
            "--message-format=json",
            "-p",
            "qbacktest",
            "--bin",
            "qbacktest",
        ])
        .output()
        .unwrap();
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
            if v["target"]["name"] == "qbacktest" {
                v["executable"].as_str().map(PathBuf::from)
            } else {
                None
            }
        })
        .expect("qbacktest executable")
}

#[test]
fn templates_pass_standalone_inspection() {
    let root = tempfile::tempdir().unwrap();
    let mut c = compiler(&root);
    c.qbacktest_bin = build_qbacktest();
    let templates = builtin_strategy_templates();
    assert_eq!(templates.len(), 3);
    let mut hashes = std::collections::HashSet::new();
    for t in templates {
        let outcome = c.compile(t.source_code).unwrap();
        let CompileOutcome::Succeeded {
            plugin_sha256,
            artifact_rel_path,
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
        let path = root.path().join(artifact_rel_path);
        assert_eq!(
            path,
            c.layout
                .strategies_dir()
                .join(format!("{plugin_sha256}{DLL_SUFFIX}"))
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(std::fs::read(path).unwrap())),
            plugin_sha256
        );
        assert!(hashes.insert(plugin_sha256));
    }
    assert_eq!(
        std::fs::read_dir(c.layout.cache_dir.join("strategy-build/work"))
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
