use std::process::Command;

fn qsuite_bin() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_BIN_EXE_qsuite"))
}

#[test]
fn combine_run_help_and_fixed_weights_flag_validation() {
    let out = Command::new(qsuite_bin())
        .args(["combine", "run", "--help"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout);
    assert!(
        help.contains("fixed_weights"),
        "help missing fixed_weights: {help}"
    );
    assert!(help.contains("--factors"), "help missing --factors: {help}");
    assert!(help.contains("--weights"), "help missing --weights: {help}");
    assert!(
        help.contains("--preprocess"),
        "help missing --preprocess: {help}"
    );
    assert!(
        help.contains("--missing-policy"),
        "help missing --missing-policy: {help}"
    );

    // --factor-set and --factors are mutually exclusive at clap parse time.
    let conflict = Command::new(qsuite_bin())
        .args([
            "combine",
            "run",
            "--factor-set",
            "1",
            "--factors",
            "10,20",
            "--weights",
            "0.5,0.5",
        ])
        .output()
        .unwrap();
    assert!(!conflict.status.success());

    // --weights requires --factors.
    let weights_only = Command::new(qsuite_bin())
        .args(["combine", "run", "--weights", "0.5,0.5"])
        .output()
        .unwrap();
    assert!(!weights_only.status.success());
}
