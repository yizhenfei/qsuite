use std::{
    env,
    path::{Component, Path, PathBuf},
    process::Command,
    time::Instant,
};

// The jobs lib tests include this module via the market fixture. Cargo only sets
// CARGO_TARGET_TMPDIR for integration tests and benches.
pub(super) fn worker_dirs(
    tmp: Option<&str>,
    executable: impl FnOnce() -> PathBuf,
) -> Option<(PathBuf, PathBuf)> {
    let tmp = match tmp {
        Some(path) => PathBuf::from(path),
        None => {
            // Match the test artifact itself, never an arbitrary ancestor named build or deps.
            let exe = executable();
            let hash = exe
                .file_name()?
                .to_str()?
                .strip_suffix(env::consts::EXE_SUFFIX)?
                .strip_prefix(concat!(env!("CARGO_CRATE_NAME"), "-"))?;
            if hash.len() != 16 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            let dir = exe.parent()?;
            let build = Path::new("build")
                .join(env!("CARGO_PKG_NAME"))
                .join(hash)
                .join("out");
            let profile = if dir.ends_with("deps") {
                dir.parent()?
            } else if dir.ends_with(&build) {
                dir.ancestors().nth(build.components().count())?
            } else {
                return None;
            };
            if !profile.ends_with("debug") && !profile.ends_with("release") {
                return None;
            }
            profile.parent()?.join("tmp")
        }
    };
    let root = tmp.parent()?;
    if !tmp.is_absolute()
        || root.file_name().is_none()
        || tmp.components().any(|c| c == Component::ParentDir)
    {
        return None;
    }
    Some((tmp.join(env!("CARGO_PKG_NAME")), root.to_owned()))
}

pub fn build_qworker() -> PathBuf {
    // The workspace's prebuilt qworker has different unified features. Share Cargo's
    // build cache, but publish the single-package binary under the consuming crate.
    let tmp = option_env!("CARGO_TARGET_TMPDIR");
    let (target, build_dir) = worker_dirs(tmp, || env::current_exe().unwrap())
        .expect("expected an absolute Cargo test tmp directory or a known Cargo test executable");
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
    if tmp.is_none() || env::var_os("CARGO_BUILD_BUILD_DIR").is_none() {
        cmd.env("CARGO_BUILD_BUILD_DIR", build_dir);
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
