use std::{
    env,
    path::{Path, PathBuf},
    process::Command,
};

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

fn emit_rerun_if_exists(path: &Path) {
    if path.exists() {
        let resolved = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        println!("cargo:rerun-if-changed={}", resolved.display());
    }
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=QSUITE_BUILD_ID");
    println!("cargo:rerun-if-env-changed=QSUITE_GIT_SHA");

    if let Some(head_path) = git(&["rev-parse", "--git-path", "HEAD"]) {
        emit_rerun_if_exists(Path::new(&head_path));
    }
    if let Some(logs_head) = git(&["rev-parse", "--git-path", "logs/HEAD"]) {
        emit_rerun_if_exists(Path::new(&logs_head));
    }
    if let Some(packed_refs) = git(&["rev-parse", "--git-path", "packed-refs"]) {
        emit_rerun_if_exists(Path::new(&packed_refs));
    } else if let Some(common_dir) = git(&["rev-parse", "--git-common-dir"]) {
        emit_rerun_if_exists(&PathBuf::from(common_dir).join("packed-refs"));
    }

    if let Some(sym_ref) = git(&["symbolic-ref", "-q", "HEAD"])
        && let Some(ref_path_str) = git(&["rev-parse", "--git-path", &sym_ref])
    {
        let ref_path = Path::new(&ref_path_str);
        if ref_path.is_file() {
            emit_rerun_if_exists(ref_path);
        } else {
            // When refs are packed into packed-refs, an empty commit creates a new
            // loose ref file; watch the nearest existing ancestor directory (e.g. refs/heads)
            // so Cargo detects the newly created ref file.
            let mut cur = ref_path.parent();
            while let Some(dir) = cur {
                if dir.is_dir() {
                    emit_rerun_if_exists(dir);
                    break;
                }
                cur = dir.parent();
            }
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
