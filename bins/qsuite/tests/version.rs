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

#[test]
fn build_rs_tracks_packed_refs_and_refreshes_sha_after_empty_commit() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    fs::create_dir_all(&repo).unwrap();

    let run_git = |args: &[&str]| -> String {
        let out = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    };

    run_git(&["init"]);
    run_git(&["config", "user.email", "test@example.com"]);
    run_git(&["config", "user.name", "Test"]);
    fs::write(repo.join("README.md"), "v1\n").unwrap();
    run_git(&["add", "."]);
    run_git(&["commit", "-m", "init"]);
    let sha1 = run_git(&["rev-parse", "HEAD"]);

    // Pack all refs so the loose branch ref file is deleted and lives in packed-refs.
    run_git(&["pack-refs", "--all"]);

    // Compile bins/qsuite/build.rs (pure std, zero deps) into a helper binary in tempdir.
    let build_rs_src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("build.rs");
    let build_bin = dir.path().join("qsuite_build_script");
    let compile = Command::new("rustc")
        .args(["--edition=2024", "-o"])
        .arg(&build_bin)
        .arg(&build_rs_src)
        .output()
        .unwrap();
    assert!(
        compile.status.success(),
        "rustc build.rs failed: {}",
        String::from_utf8_lossy(&compile.stderr)
    );

    let run_build_script = || -> String {
        let out = Command::new(&build_bin)
            .current_dir(&repo)
            .env_remove("QSUITE_BUILD_ID")
            .env_remove("QSUITE_GIT_SHA")
            .env("CARGO_CFG_TARGET_OS", "linux")
            .env("CARGO_CFG_TARGET_ARCH", "x86_64")
            .env("PROFILE", "release")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "build script failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };

    let out1 = run_build_script();
    assert!(
        out1.contains("packed-refs"),
        "expected cargo:rerun-if-changed for packed-refs, got:\n{out1}"
    );
    assert!(
        out1.contains("refs/heads"),
        "expected cargo:rerun-if-changed for refs/heads ancestor when ref is packed, got:\n{out1}"
    );
    assert!(
        out1.contains(&format!("cargo:rustc-env=QSUITE_CLI_GIT_SHA={sha1}")),
        "expected sha1={sha1}, got:\n{out1}"
    );

    // Create an empty commit on the packed branch and verify build.rs picks up the new SHA.
    run_git(&["commit", "--allow-empty", "-m", "empty-bump"]);
    let sha2 = run_git(&["rev-parse", "HEAD"]);
    assert_ne!(sha1, sha2);

    let out2 = run_build_script();
    assert!(
        out2.contains(&format!("cargo:rustc-env=QSUITE_CLI_GIT_SHA={sha2}")),
        "expected sha2={sha2}, got:\n{out2}"
    );
    assert!(
        out2.contains(&format!(
            "cargo:rustc-env=QSUITE_CLI_BUILD_ID={}-linux-x86_64",
            &sha2[..12]
        )),
        "expected release build_id for sha2, got:\n{out2}"
    );
}
