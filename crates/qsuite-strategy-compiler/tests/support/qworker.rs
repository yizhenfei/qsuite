use std::{
    env,
    path::{Path, PathBuf},
    process::Command,
    time::Instant,
};

pub fn build_qworker() -> PathBuf {
    // The workspace's prebuilt qworker has different unified features. Share Cargo's
    // build cache, but publish the single-package binary under the consuming crate.
    let tmp = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let target = tmp.join(env!("CARGO_PKG_NAME"));
    let mut cmd = Command::new(env!("CARGO"));
    cmd.current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .args([
            "build",
            "--offline",
            "-p",
            "qworker",
            "--bin",
            "qworker",
            "--message-format=json",
            "--target-dir",
        ])
        .arg(&target);
    if env::var_os("CARGO_BUILD_BUILD_DIR").is_none() {
        cmd.env("CARGO_BUILD_BUILD_DIR", tmp.parent().unwrap());
    }
    if !cfg!(debug_assertions) {
        cmd.arg("--release");
    }
    let start = Instant::now();
    eprintln!("Building single-package qworker in {}", target.display());
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (exe, fresh) = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find_map(|v| {
            if v["target"]["name"] == "qworker" {
                Some((
                    PathBuf::from(v["executable"].as_str()?),
                    v["fresh"].as_bool()?,
                ))
            } else {
                None
            }
        })
        .expect("qworker executable");
    assert!(exe.starts_with(&target) && exe.is_file(), "{exe:?}");
    eprintln!("qworker ready in {:?} (fresh={fresh})", start.elapsed());
    exe
}
