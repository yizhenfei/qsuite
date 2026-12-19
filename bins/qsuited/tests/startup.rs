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
        "[paths]\nhome_dir = 'home'\n[scheduler]\nretry_backoff_secs = []\n",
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

#[test]
fn daemon_daily_file_requires_explicit_log_directory() {
    use std::{
        process::Stdio,
        time::{Duration, Instant},
    };
    for explicit in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("qsuited.toml");
        let log = if explicit {
            "log_dir = 'home/logs'"
        } else {
            ""
        };
        fs::write(&config, format!("[paths]\nhome_dir = 'home'\n{log}\n")).unwrap();
        let stderr = dir.path().join("stderr");
        let mut daemon = Command::new(env!("CARGO_BIN_EXE_qsuited"))
            .args(["--bind", "127.0.0.1:0", "--config"])
            .arg(config)
            .stderr(Stdio::from(fs::File::create(&stderr).unwrap()))
            .spawn()
            .unwrap();
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(15) && daemon.try_wait().unwrap().is_none() {
            if fs::read_to_string(&stderr)
                .unwrap()
                .contains("qsuited listening")
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let _ = daemon.kill();
        daemon.wait().unwrap();
        let output = fs::read_to_string(stderr).unwrap();
        assert!(output.contains("qsuited listening"), "{output}");
        let logs = dir.path().join("home/logs");
        let files = fs::read_dir(&logs)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("qsuited.log."))
            .count();
        assert_eq!(files, usize::from(explicit));
        if explicit {
            assert!(
                fs::read_to_string(logs.join(format!("qsuited.log.{}", Utc::now().date_naive())))
                    .unwrap()
                    .contains("qsuited listening")
            );
        }
    }
}
