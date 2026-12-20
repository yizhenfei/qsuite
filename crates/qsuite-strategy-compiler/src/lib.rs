mod templates;
pub use templates::{StrategyTemplate, builtin_strategy_templates};

use qsuite_backtest_store::CompilerDiagnostic;
use qsuite_storage::{StorageLayout, fs::atomic_write_bytes};
use qsuite_strategy_sdk::{ABI_VERSION, ffi::LAYOUT_HASH};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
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
        "src/stats.rs",
        include_str!("../../qsuite-strategy-sdk/src/stats.rs"),
    ),
    (
        "src/tests.rs",
        include_str!("../../qsuite-strategy-sdk/src/tests.rs"),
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
pub struct CachedPlugin {
    pub plugin_sha256: String,
    pub bytes: Vec<u8>,
    pub recompiled: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct StrategyCacheGcReport {
    pub deleted_plugins: usize,
    pub deleted_dirs: usize,
    pub freed_bytes: u64,
}

pub fn current_abi_cache_key() -> String {
    format!(
        "abi-v{ABI_VERSION}-{LAYOUT_HASH:016x}-{}-{}",
        std::env::consts::OS,
        std::env::consts::ARCH
    )
}

pub fn embedded_sdk_files() -> &'static [(&'static str, &'static str)] {
    SDK
}
pub fn sdk_fingerprint() -> String {
    sdk_cache_key()
}
fn sdk_cache_key() -> String {
    format!("sdk-v{ABI_VERSION}-{LAYOUT_HASH:016x}")
}

fn cached_plugin(path: &Path) -> Option<CachedPlugin> {
    let bytes = fs::read(path).ok()?;
    if bytes.is_empty() {
        return None;
    }
    Some(CachedPlugin {
        plugin_sha256: hash(&bytes),
        bytes,
        recompiled: false,
    })
}

fn cache_entries(root: &Path) -> io::Result<Option<fs::ReadDir>> {
    match fs::symlink_metadata(root) {
        Ok(meta) if meta.is_dir() => fs::read_dir(root).map(Some),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected cache directory {}", root.display()),
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn entry_size(entry: &fs::DirEntry) -> io::Result<u64> {
    let meta = entry.metadata()?;
    if !meta.is_dir() {
        return Ok(meta.len());
    }
    let mut total = 0;
    for child in fs::read_dir(entry.path())? {
        total += entry_size(&child?)?;
    }
    Ok(total)
}

impl StrategyCacheGcReport {
    fn discard(&mut self, entry: &fs::DirEntry, dry_run: bool) -> io::Result<()> {
        self.freed_bytes += entry_size(entry)?;
        self.deleted_dirs += 1;
        if !dry_run {
            if entry.file_type()?.is_dir() {
                fs::remove_dir_all(entry.path())?;
            } else {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }

    fn prune_plugins(
        &mut self,
        dir: &Path,
        active: &BTreeSet<String>,
        dry_run: bool,
    ) -> io::Result<()> {
        for file in fs::read_dir(dir)? {
            let file = file?;
            if !file.file_type()?.is_file() {
                continue;
            }
            let path = file.path();
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if path.extension().is_none() || active.contains(stem) {
                continue;
            }
            let meta = file.metadata()?;
            if file.file_name().as_encoded_bytes().starts_with(b".tmp.")
                && meta.modified()?.elapsed().unwrap_or_default() < Duration::from_secs(3600)
            {
                continue;
            }
            self.deleted_plugins += 1;
            self.freed_bytes += meta.len();
            if !dry_run {
                fs::remove_file(path)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct StrategyCompiler {
    pub layout: StorageLayout,
    pub cargo_bin: PathBuf,
    pub qworker_bin: PathBuf,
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
        qworker_bin: impl Into<PathBuf>,
    ) -> Self {
        Self {
            layout,
            cargo_bin: cargo_bin.into(),
            qworker_bin: qworker_bin.into(),
            build_timeout: Duration::from_secs(60),
            inspect_timeout: Duration::from_secs(10),
        }
    }
    pub fn cached_plugin_path(&self, source_sha256: &str) -> PathBuf {
        self.layout
            .strategies_cache_dir()
            .join(current_abi_cache_key())
            .join(format!("{source_sha256}.{DLL_EXTENSION}"))
    }

    pub fn gc_cache(
        &self,
        active_source_hashes: &BTreeSet<String>,
        dry_run: bool,
    ) -> io::Result<StrategyCacheGcReport> {
        let mut report = StrategyCacheGcReport::default();
        let abi = current_abi_cache_key();
        if let Some(entries) = cache_entries(&self.layout.strategies_cache_dir())? {
            for entry in entries {
                let entry = entry?;
                if entry.file_name() != abi.as_str() {
                    report.discard(&entry, dry_run)?;
                } else if entry.file_type()?.is_dir() {
                    report.prune_plugins(&entry.path(), active_source_hashes, dry_run)?;
                }
            }
        }
        let sdk = sdk_cache_key();
        if let Some(entries) = cache_entries(&self.layout.strategy_build_cache_dir())? {
            for entry in entries {
                let entry = entry?;
                let name = entry.file_name();
                if name.as_encoded_bytes().starts_with(b"sdk-v")
                    && name != sdk.as_str()
                    && entry.file_type()?.is_dir()
                {
                    report.discard(&entry, dry_run)?;
                }
            }
        }
        Ok(report)
    }

    pub fn ensure_compiled(
        &self,
        expected_source_sha256: &str,
        source: &str,
    ) -> io::Result<Result<CachedPlugin, CompileOutcome>> {
        if qsuite_storage::blobs::validate_sha256(expected_source_sha256).is_err()
            || hash(source.as_bytes()) != expected_source_sha256
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid or mismatched strategy source SHA-256",
            ));
        }
        let path = self.cached_plugin_path(expected_source_sha256);
        if let Some(plugin) = cached_plugin(&path) {
            return Ok(Ok(plugin));
        }
        self.compile_locked(|root| {
            if let Some(plugin) = cached_plugin(&path) {
                return Ok(Ok(plugin));
            }
            match self.build(root, source)? {
                CompileOutcome::Succeeded { plugin_sha256, .. } => Ok(Ok(CachedPlugin {
                    plugin_sha256,
                    bytes: fs::read(&path)?,
                    recompiled: true,
                })),
                failed @ CompileOutcome::Failed { .. } => Ok(Err(failed)),
            }
        })
    }

    pub fn compile(&self, source: &str) -> io::Result<CompileOutcome> {
        self.compile_locked(|root| self.build(root, source))
    }

    fn compile_locked<T>(&self, run: impl FnOnce(&Path) -> io::Result<T>) -> io::Result<T> {
        let root = self.layout.strategy_build_cache_dir();
        fs::create_dir_all(root.join("work"))?;
        let root = root.canonicalize()?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join("compile.lock"))?;
        lock.lock()?;
        run(&root)
    }

    fn build(&self, root: &Path, source: &str) -> io::Result<CompileOutcome> {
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
        let sdk = root.join(sdk_cache_key());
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
        let mut inspect = Command::new(&self.qworker_bin);
        inspect
            .arg("inspect-strategy")
            .arg(&plugin)
            .args(["--format", "json"]);
        let output = match command_output(inspect, self.inspect_timeout) {
            Ok(out) => out,
            Err(e) => {
                compiler_output.push_str(&e.to_string());
                return failed(diagnostics, compiler_output);
            }
        };
        if !output.status.success() {
            compiler_output.push_str(&format!(
                "qworker inspect-strategy (qbt_plugin_entry): {}\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ));
            return failed(diagnostics, compiler_output);
        }
        let info: Inspection = match serde_json::from_slice(&output.stdout) {
            Ok(i) => i,
            Err(e) => {
                compiler_output.push_str(&format!("invalid qworker inspect-strategy output: {e}"));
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
        let source_sha256 = hash(source.as_bytes());
        let path = self.cached_plugin_path(&source_sha256);
        fs::create_dir_all(path.parent().expect("cache path includes ABI directory"))?;
        atomic_write_bytes(&path, &bytes).map_err(io::Error::other)?;
        Ok(CompileOutcome::Succeeded {
            source_sha256,
            plugin_sha256,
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
