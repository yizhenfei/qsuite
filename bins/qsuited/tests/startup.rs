use chrono::Utc;
use qsuite_storage::{PathSource, StorageLayout, fs::InstanceLock};
use std::{fs, process::Command};

#[test]
fn missing_home_exits_with_configuration_guidance() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("qsuited.toml");
    fs::write(&config, "").unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_qsuited"))
        .arg("--config")
        .arg(&config)
        .env("QSUITE_HOME", dir.path().join("legacy"))
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("[paths].home_dir"), "{stderr}");
    assert!(stderr.contains(config.to_str().unwrap()), "{stderr}");
}

#[test]
fn occupied_home_is_rejected_before_opening_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("qsuited.toml");
    fs::write(
        &config,
        "[paths]\nhome_dir = 'home'\n[scheduler]\nmax_concurrent_jobs = 0\n",
    )
    .unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Config);
    let _lock = InstanceLock::acquire(
        &layout,
        Utc::now(),
        env!("CARGO_PKG_VERSION"),
        "127.0.0.1:0".parse().unwrap(),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_qsuited"))
        .arg("--config")
        .arg(&config)
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("qsuited.lock"), "{stderr}");
    let pid = std::process::id();
    assert!(stderr.contains(&format!("PID {pid}")), "{stderr}");
    assert!(!layout.db_path().exists());
}

#[cfg(unix)]
#[test]
fn startup_warns_about_config_permissions() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("qsuited.toml");
    fs::write(&config, "").unwrap();
    fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_qsuited"))
        .arg("--config")
        .arg(&config)
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("0644"), "{stderr}");
    assert!(stderr.contains("0600"), "{stderr}");
}

#[test]
fn home_flag_is_rejected() {
    let output = Command::new(env!("CARGO_BIN_EXE_qsuited"))
        .args(["storage", "check", "--home", "legacy"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("unexpected argument '--home'"), "{stderr}");
}
