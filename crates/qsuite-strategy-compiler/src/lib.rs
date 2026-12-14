mod templates;
pub use templates::{StrategyTemplate, builtin_strategy_templates};

use qsuite_backtest_store::CompilerDiagnostic;
use qsuite_storage::{StorageLayout, fs::atomic_write_bytes};
use qsuite_strategy_sdk::{ABI_VERSION, ffi::LAYOUT_HASH};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    env::consts::{DLL_EXTENSION, DLL_PREFIX, DLL_SUFFIX},
    fs::{self, OpenOptions},
    io,
    path::{Path, PathBuf},
    process::Output,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
use tokio::process::Command;

const SDK: &[(&str, &str)] = &[
    (
        "Cargo.toml",
        "[package]\nname = \"qsuite-strategy-sdk\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    ),
    (
        "src/lib.rs",
        include_str!("../../qsuite-strategy-sdk/src/lib.rs"),
    ),
    (
        "src/types.rs",
        include_str!("../../qsuite-strategy-sdk/src/types.rs"),
    ),
    (
        "src/context.rs",
        include_str!("../../qsuite-strategy-sdk/src/context.rs"),
    ),
    (
        "src/ffi.rs",
        include_str!("../../qsuite-strategy-sdk/src/ffi.rs"),
    ),
];
static SEQUENCE: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum CompileOutcome {
    Succeeded {
        source_sha256: String,
        plugin_sha256: String,
        artifact_rel_path: String,
        abi_version: u32,
        meta_name: String,
        meta_version: String,
        meta_description: String,
        diagnostics: Vec<CompilerDiagnostic>,
        compiler_output: String,
        duration_ms: u64,
    },
    Failed {
        diagnostics: Vec<CompilerDiagnostic>,
        compiler_output: String,
        duration_ms: u64,
    },
}
#[derive(Debug, Clone)]
pub struct StrategyCompiler {
    pub layout: StorageLayout,
    pub cargo_bin: PathBuf,
    pub qbacktest_bin: PathBuf,
    pub build_timeout: Duration,
    pub inspect_timeout: Duration,
}
#[derive(Deserialize)]
struct Inspection {
    sha256: String,
    abi_version: u32,
    layout_hash: u64,
    metadata: Metadata,
}
#[derive(Deserialize)]
struct Metadata {
    name: String,
    version: String,
    description: String,
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn command_output(mut cmd: Command, timeout: Duration) -> io::Result<Output> {
    cmd.kill_on_drop(true);
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async move {
                tokio::time::timeout(timeout, cmd.output())
                    .await
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::TimedOut,
                            format!("{cmd:?} timed out after {timeout:?}"),
                        )
                    })?
            })
    })
    .join()
    .map_err(|_| io::Error::other("compiler subprocess worker panicked"))?
}

fn diagnostic(line: &str) -> Option<CompilerDiagnostic> {
    let event: serde_json::Value = serde_json::from_str(line).ok()?;
    if event["reason"] != "compiler-message" {
        return None;
    }
    let msg = &event["message"];
    let level = msg["level"].as_str()?;
    if !matches!(level, "error" | "warning") {
        return None;
    }
    let span = msg["spans"].as_array()?.iter().find(|s| {
        s["is_primary"] == true
            && s["file_name"]
                .as_str()
                .is_some_and(|p| Path::new(p).ends_with("src/lib.rs"))
    });
    let location = |key: &str| {
        span.and_then(|s| s[key].as_u64())
            .and_then(|n| usize::try_from(n).ok())
    };
    let message = msg["message"].as_str()?;
    Some(CompilerDiagnostic {
        level: level.into(),
        message: message.into(),
        line: location("line_start"),
        column: location("column_start"),
        rendered: msg["rendered"].as_str().unwrap_or(message).into(),
    })
}

impl StrategyCompiler {
    pub fn new(
        layout: StorageLayout,
        cargo_bin: impl Into<PathBuf>,
        qbacktest_bin: impl Into<PathBuf>,
    ) -> Self {
        Self {
            layout,
            cargo_bin: cargo_bin.into(),
            qbacktest_bin: qbacktest_bin.into(),
            build_timeout: Duration::from_secs(60),
            inspect_timeout: Duration::from_secs(10),
        }
    }
    pub fn compile(&self, source: &str) -> io::Result<CompileOutcome> {
        let start = Instant::now();
        let duration = || start.elapsed().as_millis() as u64;
        let mut diagnostics = Vec::new();
        let mut compiler_output = String::new();
        let failed = |diagnostics, compiler_output| {
            Ok(CompileOutcome::Failed {
                diagnostics,
                compiler_output,
                duration_ms: duration(),
            })
        };
        if source.trim().is_empty() || source.len() > 256 * 1024 {
            return failed(
                diagnostics,
                "expected nonempty strategy source up to 256 KiB".into(),
            );
        }
        let root = self.layout.cache_dir.join("strategy-build");
        fs::create_dir_all(root.join("work"))?;
        let root = root.canonicalize()?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join("compile.lock"))?;
        lock.lock()?;
        let sdk = root.join(format!("sdk-v{ABI_VERSION}-{LAYOUT_HASH:016x}"));
        fs::create_dir_all(sdk.join("src"))?;
        for (file, text) in SDK {
            let path = sdk.join(file);
            if fs::read(&path).as_deref().ok() != Some(text.as_bytes()) {
                atomic_write_bytes(&path, text.as_bytes()).map_err(io::Error::other)?
            }
        }
        let seq = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let temp = tempfile::Builder::new()
            .prefix(&format!("build-{}-{seq}", std::process::id()))
            .rand_bytes(0)
            .tempdir_in(root.join("work"))?;
        let dir = temp.path();
        fs::create_dir(dir.join("src"))?;
        fs::write(dir.join("src/lib.rs"), source)?;
        let manifest = dir.join("Cargo.toml");
        fs::write(
            &manifest,
            format!(
                r#"[package]
name = "qsuite_user_strategy"
version = "0.1.0"
edition = "2024"

[workspace]

[lib]
crate-type = ["cdylib"]

[dependencies]
qsuite-strategy-sdk = {{ path = {sdk:?} }}

[lints.rust]
unsafe_code = "deny"
"#
            ),
        )?;
        let target = root.join("target");
        let cargo_bin = if self.cargo_bin.components().count() > 1 {
            std::path::absolute(&self.cargo_bin)?
        } else {
            self.cargo_bin.clone()
        };
        let mut cargo = Command::new(cargo_bin);
        cargo
            .current_dir(dir)
            .args([
                "build",
                "--release",
                "--offline",
                "--message-format=json",
                "--color",
                "never",
                "--manifest-path",
            ])
            .arg(manifest)
            .env("CARGO_TARGET_DIR", &target);
        let output = match command_output(cargo, self.build_timeout) {
            Ok(out) => out,
            Err(e) => return failed(diagnostics, e.to_string()),
        };
        for d in String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(diagnostic)
        {
            compiler_output.push_str(&d.rendered);
            diagnostics.push(d);
        }
        if !output.status.success() {
            if !diagnostics.iter().any(|d| d.level == "error") {
                compiler_output.push_str(&String::from_utf8_lossy(&output.stderr))
            }
            return failed(diagnostics, compiler_output);
        }
        let bytes = fs::read(
            target
                .join("release")
                .join(format!("{DLL_PREFIX}qsuite_user_strategy{DLL_SUFFIX}")),
        )?;
        let plugin = dir.join(format!("plugin.{DLL_EXTENSION}"));
        fs::write(&plugin, &bytes)?;
        drop(lock);
        let mut inspect = Command::new(&self.qbacktest_bin);
        inspect.args(["inspect", "--format", "json"]).arg(&plugin);
        let output = match command_output(inspect, self.inspect_timeout) {
            Ok(out) => out,
            Err(e) => {
                compiler_output.push_str(&e.to_string());
                return failed(diagnostics, compiler_output);
            }
        };
        if !output.status.success() {
            compiler_output.push_str(&format!(
                "qbacktest inspect (qbt_plugin_entry): {}\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ));
            return failed(diagnostics, compiler_output);
        }
        let info: Inspection = match serde_json::from_slice(&output.stdout) {
            Ok(i) => i,
            Err(e) => {
                compiler_output.push_str(&format!("invalid qbacktest inspect output: {e}"));
                return failed(diagnostics, compiler_output);
            }
        };
        let plugin_sha256 = hash(&bytes);
        if info.abi_version != ABI_VERSION
            || info.layout_hash != LAYOUT_HASH
            || info.sha256 != plugin_sha256
        {
            compiler_output.push_str("plugin ABI or SHA-256 mismatch");
            return failed(diagnostics, compiler_output);
        }
        let artifacts = self.layout.strategies_dir();
        fs::create_dir_all(&artifacts)?;
        let path = artifacts.join(format!("{plugin_sha256}{DLL_SUFFIX}"));
        atomic_write_bytes(&path, &bytes).map_err(io::Error::other)?;
        let artifact_rel_path = path
            .strip_prefix(&self.layout.home_dir)
            .map_err(io::Error::other)?
            .to_string_lossy()
            .into_owned();
        Ok(CompileOutcome::Succeeded {
            source_sha256: hash(source.as_bytes()),
            plugin_sha256,
            artifact_rel_path,
            abi_version: info.abi_version,
            meta_name: info.metadata.name,
            meta_version: info.metadata.version,
            meta_description: info.metadata.description,
            diagnostics,
            compiler_output,
            duration_ms: duration(),
        })
    }
}
