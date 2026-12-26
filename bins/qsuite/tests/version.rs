use serde_json::Value;
use std::{fs, process::Command};
use tempfile::TempDir;

fn offline_cli(dir: &TempDir) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_qsuite"));
    for key in ["PROFILE", "URL", "TOKEN", "STUDY"] {
        cmd.env_remove(format!("QSUITE_{key}"));
    }
    cmd.current_dir(dir.path())
        .env("HOME", dir.path())
        .env(
            "QSUITE_CLIENT_CONFIG",
            dir.path().join("nonexistent-client.toml"),
        )
        .env("NO_PROXY", "*")
        .env("no_proxy", "*");
    cmd
}

#[test]
fn dash_dash_version_outputs_pkg_version_and_build_id() {
    let dir = tempfile::tempdir().unwrap();
    let out = offline_cli(&dir).arg("--version").output().unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    let trimmed = stdout.trim();
    let expected_prefix = format!("qsuite {} (", env!("CARGO_PKG_VERSION"));
    assert!(
        trimmed.starts_with(&expected_prefix) && trimmed.ends_with(')'),
        "unexpected --version output: {trimmed:?}"
    );
    let build_id = &trimmed[expected_prefix.len()..trimmed.len() - 1];
    assert!(!build_id.is_empty(), "build_id must not be empty");
    let expected_target = format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH);
    assert!(
        build_id.ends_with(&expected_target),
        "build_id {build_id:?} should end with target {expected_target:?}"
    );
}

#[test]
fn version_json_works_offline_without_config_and_matches_schema() {
    let dir = tempfile::tempdir().unwrap();
    // Place an invalid project config to prove `qsuite version` exits before config loading.
    fs::write(dir.path().join(".qsuite.toml"), "invalid = [unclosed").unwrap();

    let out = offline_cli(&dir)
        .args(["--profile", "missing-profile", "version", "--json"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert_eq!(
        stdout.lines().count(),
        1,
        "expected compact single-line JSON"
    );
    let doc: Value = serde_json::from_str(&stdout).unwrap();
    let obj = doc.as_object().unwrap();
    assert_eq!(obj.len(), 5, "unexpected fields in version JSON: {doc}");

    let version = doc["version"].as_str().unwrap();
    let git_sha = doc["git_sha"].as_str().unwrap();
    let short_sha = doc["short_sha"].as_str().unwrap();
    let build_id = doc["build_id"].as_str().unwrap();
    let target = doc["target"].as_str().unwrap();

    assert_eq!(version, env!("CARGO_PKG_VERSION"));
    let expected_target = format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH);
    assert_eq!(target, expected_target);
    assert!(
        git_sha == "unknown"
            || ((git_sha.len() == 64 || git_sha.len() == 40)
                && git_sha.bytes().all(|b| b.is_ascii_hexdigit())),
        "unexpected git_sha: {git_sha:?}"
    );
    if git_sha == "unknown" {
        assert_eq!(short_sha, "unknown");
    } else {
        assert_eq!(short_sha, &git_sha[..12]);
    }
    assert!(
        build_id.ends_with(&expected_target),
        "build_id {build_id:?} must end with {expected_target:?}"
    );

    // Verify consistency with `--version`.
    let ver_out = offline_cli(&dir).arg("--version").output().unwrap();
    assert!(ver_out.status.success());
    assert_eq!(
        String::from_utf8(ver_out.stdout).unwrap().trim(),
        format!("qsuite {version} ({build_id})")
    );
}

#[test]
fn version_without_json_flag_outputs_pretty_json_offline() {
    let dir = tempfile::tempdir().unwrap();
    let pretty_out = offline_cli(&dir).arg("version").output().unwrap();
    assert!(
        pretty_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&pretty_out.stderr)
    );
    let compact_out = offline_cli(&dir)
        .args(["version", "--json"])
        .output()
        .unwrap();
    assert!(compact_out.status.success());

    let pretty_str = String::from_utf8(pretty_out.stdout).unwrap();
    assert!(
        pretty_str.lines().count() > 1,
        "expected pretty-printed multi-line JSON"
    );
    let pretty_doc: Value = serde_json::from_str(&pretty_str).unwrap();
    let compact_doc: Value = serde_json::from_slice(&compact_out.stdout).unwrap();
    assert_eq!(pretty_doc, compact_doc);
}
