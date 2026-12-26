use std::{env, path::Path, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn non_empty_env(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=QSUITE_BUILD_ID");
    println!("cargo:rerun-if-env-changed=QSUITE_GIT_SHA");

    for reference in [
        Some("HEAD".to_owned()),
        git(&["symbolic-ref", "-q", "HEAD"]),
        Some("packed-refs".to_owned()),
    ]
    .into_iter()
    .flatten()
    {
        if let Some(path) = git(&["rev-parse", "--git-path", &reference])
            && Path::new(&path).is_file()
        {
            println!("cargo:rerun-if-changed={path}");
        }
    }

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_else(|_| "unknown".to_owned());
    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_else(|_| "unknown".to_owned());
    let target = format!("{target_os}-{target_arch}");

    let git_sha = non_empty_env("QSUITE_GIT_SHA")
        .or_else(|| git(&["rev-parse", "HEAD"]))
        .unwrap_or_else(|| "unknown".to_owned());

    let short_sha = if git_sha == "unknown" {
        "unknown".to_owned()
    } else {
        git_sha.chars().take(12).collect()
    };

    let build_id = non_empty_env("QSUITE_BUILD_ID").unwrap_or_else(|| {
        if env::var("PROFILE").as_deref() == Ok("debug") {
            format!("dev-{target}")
        } else {
            format!("{short_sha}-{target}")
        }
    });

    println!("cargo:rustc-env=QSUITE_CLI_GIT_SHA={git_sha}");
    println!("cargo:rustc-env=QSUITE_CLI_SHORT_SHA={short_sha}");
    println!("cargo:rustc-env=QSUITE_CLI_TARGET={target}");
    println!("cargo:rustc-env=QSUITE_CLI_BUILD_ID={build_id}");
}
