use super::{cli_cmd, spawn_capture_server};
use serde_json::json;
use tempfile::TempDir;

#[test]
fn proposal_style_caps_keep_sign_and_precision_and_reject_nonfinite_arguments() {
    let dir = TempDir::new().unwrap();
    let (url, server) = spawn_capture_server(json!({ "id": 1, "status": "pending" }));
    let args = [
        "llm-mine",
        "propose",
        "--arena",
        "stocks",
        "--topic",
        "exposure",
        "--model-id",
        "1",
    ];
    let output = cli_cmd(&dir, &url)
        .args(args)
        .args([
            "--max-corr-size",
            "-0.005",
            "--max-abs-corr-size",
            "0.11111",
            "--max-corr-vol",
            "-0.01",
            "--max-abs-corr-vol",
            "0.14999",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, payload) = server.join().unwrap();
    assert_eq!(
        payload,
        json!({
            "topic": "exposure", "requested_model_id": 1,
            "max_corr_size": -0.005, "max_abs_corr_size": 0.11111,
            "max_corr_vol": -0.01, "max_abs_corr_vol": 0.14999,
        })
    );
    for (flag, value) in [
        ("--max-corr-size", "-inf"),
        ("--max-abs-corr-size", "NaN"),
        ("--max-corr-vol", "inf"),
        ("--max-abs-corr-vol", "1e999"),
    ] {
        let failed = cli_cmd(&dir, "http://127.0.0.1:1")
            .args(args)
            .args([flag, value])
            .output()
            .unwrap();
        assert!(!failed.status.success());
        let message = format!(
            "{}{}",
            String::from_utf8_lossy(&failed.stdout),
            String::from_utf8_lossy(&failed.stderr)
        );
        assert!(message.contains(flag), "{message}");
    }
}
