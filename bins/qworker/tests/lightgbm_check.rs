use std::process::Command;

#[test]
fn offline_probe_reports_verified_images_and_predictions_without_config() {
    let output = Command::new(env!("CARGO_BIN_EXE_qworker"))
        .arg("check-lightgbm")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let proof: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let library = qsuite_lgbm::LgbmLibrary::load_default().unwrap();
    let (lgbm, gomp) = library.runtime_sha256();
    assert_eq!(proof["lightgbm_sha256"], lgbm);
    assert_eq!(proof["libgomp_sha256"], gomp);
    assert_eq!(proof["build_id"], qsuite_worker_proto::QSUITE_BUILD_ID);
    assert_eq!(proof["predictions_verified"], 64);
}

#[test]
fn unverified_file_and_thread_cap_fail_without_a_success_record() {
    let bad = tempfile::tempdir().unwrap();
    std::fs::write(bad.path().join("lib_lightgbm.so"), b"unverified").unwrap();
    std::fs::write(bad.path().join("libgomp.so.1"), b"unverified").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_qworker"))
        .args(["check-lightgbm", "--library-path"])
        .arg(bad.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unverified Linux LightGBM"));
    let capped = Command::new(env!("CARGO_BIN_EXE_qworker"))
        .arg("check-lightgbm")
        .env("OMP_THREAD_LIMIT", "1")
        .output()
        .unwrap();
    assert!(!capped.status.success());
    assert!(capped.stdout.is_empty());
    assert!(String::from_utf8_lossy(&capped.stderr).contains("cannot guarantee 2 OpenMP threads"));
}
