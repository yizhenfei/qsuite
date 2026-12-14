use std::{env, process::Command};
fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}
fn main() {
    println!("cargo:rerun-if-env-changed=QSUITE_BUILD_ID");
    let id = env::var("QSUITE_BUILD_ID")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            for reference in [
                Some("HEAD".to_owned()),
                git(&["symbolic-ref", "-q", "HEAD"]),
            ]
            .into_iter()
            .flatten()
            {
                if let Some(path) = git(&["rev-parse", "--git-path", &reference])
                    && std::path::Path::new(&path).is_file()
                {
                    println!("cargo:rerun-if-changed={path}");
                }
            }
            let head = git(&["rev-parse", "--short=12", "HEAD"])
                .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned());
            format!(
                "{head}-{}-{}",
                env::var("CARGO_CFG_TARGET_OS").unwrap(),
                env::var("CARGO_CFG_TARGET_ARCH").unwrap()
            )
        });
    println!("cargo:rustc-env=QSUITE_RESOLVED_BUILD_ID={id}");
}
