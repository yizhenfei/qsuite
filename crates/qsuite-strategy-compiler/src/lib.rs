mod templates;
pub use templates::{StrategyTemplate, builtin_strategy_templates};

pub use qsuite_backtest_types::{CompilerDiagnostic, WorkerTargetAbi};
use qsuite_storage::{StorageLayout, fs::atomic_write_bytes};
use qsuite_strategy_sdk::{ABI_VERSION, ffi::LAYOUT_HASH};
pub use qsuite_strategy_sdk::{embed::EMBEDDED_STRATEGY_SDK_FILES, strategy_sdk_fingerprint};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    env::consts::{DLL_PREFIX, DLL_SUFFIX},
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::io::AsyncReadExt;
use tokio::process::Command;

const MAX_SOURCE_BYTES: usize = 256 * 1024;
const MAX_DIAGNOSTIC_BYTES: usize = 256 * 1024;
const TARGET_LAST_USED_FILE: &str = "target.last_used";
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
        #[serde(default)]
        param_specs: Vec<qsuite_backtest_types::StrategyParamSpec>,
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
    pub target_abi: WorkerTargetAbi,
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

#[derive(Debug, Clone, Copy)]
pub struct StrategyCacheGcPolicy {
    pub recent_grace: Duration,
    pub work_ttl: Duration,
    pub shared_target_ttl: Duration,
}

impl Default for StrategyCacheGcPolicy {
    fn default() -> Self {
        Self {
            recent_grace: Duration::from_secs(3600),
            work_ttl: Duration::from_secs(3600),
            shared_target_ttl: Duration::from_secs(7 * 24 * 3600),
        }
    }
}

pub fn current_abi_cache_key() -> String {
    WorkerTargetAbi::current().strategy_abi_key
}

pub fn embedded_sdk_files() -> &'static [(&'static str, &'static str)] {
    EMBEDDED_STRATEGY_SDK_FILES
}

pub fn sdk_fingerprint() -> String {
    strategy_sdk_fingerprint()
}

fn sdk_cache_key() -> String {
    strategy_sdk_fingerprint()
}

fn current_abi_dir_prefix() -> String {
    format!("abi-v{ABI_VERSION}-{LAYOUT_HASH:016x}-")
}

fn is_hex_sha256(raw: &str) -> bool {
    raw.len() == 64 && raw.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_current_abi_dir_name(name: &str) -> bool {
    let prefix = current_abi_dir_prefix();
    let Some(rest) = name.strip_prefix(&prefix) else {
        return false;
    };
    let Some((os, arch)) = rest.split_once('-') else {
        return false;
    };
    WorkerTargetAbi::for_target(os, arch).validate().is_ok()
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn read_regular_file_if_present(path: &Path) -> io::Result<Option<Vec<u8>>> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected regular non-symlink plugin file: {}",
                path.display()
            ),
        ));
    }
    let bytes = fs::read(path)?;
    if bytes.is_empty() {
        return Ok(None);
    }
    Ok(Some(bytes))
}

fn cached_plugin(target_abi: &WorkerTargetAbi, path: &Path) -> Option<CachedPlugin> {
    let bytes = read_regular_file_if_present(path).ok().flatten()?;
    Some(CachedPlugin {
        target_abi: target_abi.clone(),
        plugin_sha256: hash(&bytes),
        bytes,
        recompiled: false,
    })
}

fn cache_entries(root: &Path) -> io::Result<Option<fs::ReadDir>> {
    match fs::symlink_metadata(root) {
        Ok(meta) if meta.file_type().is_dir() && !meta.file_type().is_symlink() => {
            fs::read_dir(root).map(Some)
        }
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected cache directory {}", root.display()),
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn entry_size(path: &Path) -> io::Result<u64> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Ok(0);
    }
    if !meta.file_type().is_dir() {
        return Ok(meta.len());
    }
    let mut total = 0u64;
    for child in fs::read_dir(path)? {
        let child = child?;
        total = total.saturating_add(entry_size(&child.path())?);
    }
    Ok(total)
}

fn newest_file_mtime(path: &Path) -> Option<SystemTime> {
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() {
        return None;
    }
    if !meta.file_type().is_dir() {
        return meta.modified().ok();
    }
    let mut newest = meta.modified().ok();
    let entries = fs::read_dir(path).ok()?;
    for entry in entries.flatten() {
        if let Some(m) = newest_file_mtime(&entry.path()) {
            newest = Some(newest.map_or(m, |cur| cur.max(m)));
        }
    }
    newest
}

fn touch_target_last_used(root: &Path) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let path = root.join(TARGET_LAST_USED_FILE);
    let _ = atomic_write_bytes(&path, secs.to_string().as_bytes());
}

fn read_target_last_used(root: &Path, target_dir: &Path) -> Option<SystemTime> {
    let marker = root.join(TARGET_LAST_USED_FILE);
    if let Ok(meta) = fs::symlink_metadata(&marker)
        && !meta.file_type().is_symlink()
        && meta.file_type().is_file()
        && let Ok(raw) = fs::read_to_string(&marker)
        && let Ok(secs) = raw.trim().parse::<u64>()
    {
        return Some(UNIX_EPOCH + Duration::from_secs(secs));
    }
    newest_file_mtime(target_dir)
}

fn system_time_age(at: SystemTime, now: SystemTime) -> Duration {
    now.duration_since(at).unwrap_or_default()
}

impl StrategyCacheGcReport {
    fn discard(&mut self, entry: &fs::DirEntry, dry_run: bool) -> io::Result<()> {
        let ft = entry.file_type()?;
        if ft.is_symlink() {
            return Ok(());
        }
        let path = entry.path();
        self.freed_bytes = self.freed_bytes.saturating_add(entry_size(&path)?);
        self.deleted_dirs += 1;
        if !dry_run {
            if ft.is_dir() {
                fs::remove_dir_all(&path)?;
            } else {
                fs::remove_file(&path)?;
            }
        }
        Ok(())
    }

    fn discard_path(&mut self, path: &Path, dry_run: bool) -> io::Result<()> {
        let meta = match fs::symlink_metadata(path) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        if meta.file_type().is_symlink() {
            return Ok(());
        }
        self.freed_bytes = self.freed_bytes.saturating_add(entry_size(path)?);
        self.deleted_dirs += 1;
        if !dry_run {
            if meta.file_type().is_dir() {
                fs::remove_dir_all(path)?;
            } else {
                fs::remove_file(path)?;
            }
        }
        Ok(())
    }

    fn prune_plugins(
        &mut self,
        dir: &Path,
        active: &BTreeSet<String>,
        policy: StrategyCacheGcPolicy,
        now: SystemTime,
        dry_run: bool,
    ) -> io::Result<()> {
        for file in fs::read_dir(dir)? {
            let file = file?;
            let ft = file.file_type()?;
            if ft.is_symlink() || !ft.is_file() {
                continue;
            }
            let name = file.file_name();
            let name_bytes = name.as_encoded_bytes();
            let path = file.path();
            let meta = file.metadata()?;
            let age = meta
                .modified()
                .ok()
                .map_or(Duration::ZERO, |m| system_time_age(m, now));
            if name_bytes.starts_with(b".tmp.") {
                if age >= policy.recent_grace {
                    self.deleted_plugins += 1;
                    self.freed_bytes = self.freed_bytes.saturating_add(meta.len());
                    if !dry_run {
                        fs::remove_file(path)?;
                    }
                }
                continue;
            }
            if name_bytes.ends_with(b".lock") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if path.extension().is_none() || !is_hex_sha256(stem) {
                continue;
            }
            if active.contains(&stem.to_ascii_lowercase()) || active.contains(stem) {
                continue;
            }
            self.deleted_plugins += 1;
            self.freed_bytes = self.freed_bytes.saturating_add(meta.len());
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
    compile_lock: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Deserialize)]
struct Inspection {
    sha256: String,
    abi_version: u32,
    layout_hash: u64,
    metadata: Metadata,
    #[serde(default)]
    param_specs: Vec<qsuite_backtest_types::StrategyParamSpec>,
}

#[derive(Deserialize)]
struct Metadata {
    name: String,
    version: String,
    description: String,
}

struct CapturedOutput {
    status: std::process::ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

async fn read_capped<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    cap: usize,
) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if out.len() < cap {
            let take = n.min(cap - out.len());
            out.extend_from_slice(&buf[..take]);
        }
    }
    Ok(out)
}

#[cfg(unix)]
async fn kill_process_group(child: &mut tokio::process::Child) {
    if let Some(pid) = child.id() {
        let neg = format!("-{pid}");
        let _ = Command::new("kill")
            .args(["-TERM", "--", &neg])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        if tokio::time::timeout(Duration::from_millis(500), child.wait())
            .await
            .is_ok()
        {
            return;
        }
        let _ = Command::new("kill")
            .args(["-KILL", "--", &neg])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
    let _ = child.start_kill();
    let _ = child.wait().await;
}

#[cfg(not(unix))]
async fn kill_process_group(child: &mut tokio::process::Child) {
    let _ = child.start_kill();
    let _ = child.wait().await;
}

async fn command_output_async(
    mut cmd: Command,
    timeout: Duration,
    stop: Option<&AtomicBool>,
) -> io::Result<CapturedOutput> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    let mut child = cmd.spawn()?;
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let out_task = tokio::spawn(read_capped(stdout, MAX_DIAGNOSTIC_BYTES));
    let err_task = tokio::spawn(read_capped(stderr, MAX_DIAGNOSTIC_BYTES));

    let deadline = tokio::time::Instant::now() + timeout;
    let status = loop {
        if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
            kill_process_group(&mut child).await;
            out_task.abort();
            err_task.abort();
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "compiler subprocess cancelled",
            ));
        }
        if tokio::time::Instant::now() >= deadline {
            kill_process_group(&mut child).await;
            out_task.abort();
            err_task.abort();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("compiler subprocess timed out after {timeout:?}"),
            ));
        }
        match tokio::time::timeout(Duration::from_millis(50), child.wait()).await {
            Ok(res) => break res?,
            Err(_) => continue,
        }
    };
    let stdout = out_task.await.unwrap_or_else(|_| Ok(Vec::new()))?;
    let stderr = err_task.await.unwrap_or_else(|_| Ok(Vec::new()))?;
    Ok(CapturedOutput {
        status,
        stdout,
        stderr,
    })
}

fn push_capped(dst: &mut String, text: &str) {
    if dst.len() >= MAX_DIAGNOSTIC_BYTES {
        return;
    }
    let remaining = MAX_DIAGNOSTIC_BYTES - dst.len();
    if text.len() <= remaining {
        dst.push_str(text);
    } else {
        let mut end = remaining;
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        dst.push_str(&text[..end]);
    }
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

fn acquire_file_lock(build_root: &Path, create: bool) -> io::Result<Option<(PathBuf, File)>> {
    if create {
        fs::create_dir_all(build_root.join("work"))?;
        let canonical = build_root.canonicalize()?;
        let lock_path = canonical.join("compile.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)?;
        lock.lock()?;
        return Ok(Some((canonical, lock)));
    }
    match fs::symlink_metadata(build_root) {
        Ok(meta) if meta.file_type().is_dir() && !meta.file_type().is_symlink() => {}
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("expected build cache directory {}", build_root.display()),
            ));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    }
    let canonical = build_root.canonicalize()?;
    let lock_path = canonical.join("compile.lock");
    match OpenOptions::new().read(true).open(lock_path) {
        Ok(lock) => {
            lock.lock_shared()?;
            Ok(Some((canonical, lock)))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            Ok(Some((canonical, File::open(build_root)?)))
        }
        Err(e) => Err(e),
    }
}

fn run_sync<F: std::future::Future>(fut: F) -> F::Output {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        tokio::task::block_in_place(|| handle.block_on(fut))
    } else {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("create current-thread tokio runtime for sync compiler call")
            .block_on(fut)
    }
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
            compile_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub fn cached_plugin_path(&self, source_sha256: &str) -> PathBuf {
        self.cached_plugin_path_for(&WorkerTargetAbi::current(), source_sha256)
            .expect("host target ABI is valid")
    }

    pub fn cached_plugin_path_for(
        &self,
        target: &WorkerTargetAbi,
        source_sha256: &str,
    ) -> io::Result<PathBuf> {
        target
            .validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let ext = target
            .dll_extension()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let normalized = source_sha256.to_ascii_lowercase();
        if !is_hex_sha256(&normalized) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid strategy source SHA-256",
            ));
        }
        Ok(self
            .layout
            .strategies_cache_dir()
            .join(&target.strategy_abi_key)
            .join(format!("{normalized}.{ext}")))
    }

    pub fn read_cached_plugin_for(
        &self,
        target: &WorkerTargetAbi,
        source_sha256: &str,
    ) -> io::Result<Option<CachedPlugin>> {
        let path = self.cached_plugin_path_for(target, source_sha256)?;
        Ok(cached_plugin(target, &path))
    }

    pub fn has_cached_plugin_for(&self, target: &WorkerTargetAbi, source_sha256: &str) -> bool {
        self.cached_plugin_path_for(target, source_sha256)
            .ok()
            .and_then(|p| fs::symlink_metadata(p).ok())
            .is_some_and(|m| !m.file_type().is_symlink() && m.file_type().is_file() && m.len() > 0)
    }

    pub async fn gc_cache_async(
        &self,
        active_source_hashes: &BTreeSet<String>,
        dry_run: bool,
    ) -> io::Result<StrategyCacheGcReport> {
        self.gc_cache_with_policy_async(
            active_source_hashes,
            StrategyCacheGcPolicy::default(),
            dry_run,
        )
        .await
    }

    pub async fn gc_cache_with_policy_async(
        &self,
        active_source_hashes: &BTreeSet<String>,
        policy: StrategyCacheGcPolicy,
        dry_run: bool,
    ) -> io::Result<StrategyCacheGcReport> {
        // Lock order: process-local compile_lock -> cross-process compile.lock.
        let _mem = self.compile_lock.lock().await;
        let layout = self.layout.clone();
        let active = active_source_hashes.clone();
        tokio::task::spawn_blocking(move || {
            let build_root = layout.strategy_build_cache_dir();
            let _file_lock = acquire_file_lock(&build_root, !dry_run)?;
            gc_cache_locked(&layout, &active, policy, SystemTime::now(), dry_run)
        })
        .await
        .map_err(io::Error::other)?
    }

    pub fn gc_cache(
        &self,
        active_source_hashes: &BTreeSet<String>,
        dry_run: bool,
    ) -> io::Result<StrategyCacheGcReport> {
        self.gc_cache_with_policy(
            active_source_hashes,
            StrategyCacheGcPolicy::default(),
            dry_run,
        )
    }

    pub fn gc_cache_with_policy(
        &self,
        active_source_hashes: &BTreeSet<String>,
        policy: StrategyCacheGcPolicy,
        dry_run: bool,
    ) -> io::Result<StrategyCacheGcReport> {
        run_sync(self.gc_cache_with_policy_async(active_source_hashes, policy, dry_run))
    }

    pub async fn ensure_compiled_async(
        &self,
        expected_source_sha256: &str,
        source: &str,
    ) -> io::Result<Result<CachedPlugin, CompileOutcome>> {
        self.ensure_compiled_for_target_async(
            &WorkerTargetAbi::current(),
            expected_source_sha256,
            source,
            None,
        )
        .await
    }

    pub async fn ensure_compiled_for_target_async(
        &self,
        target: &WorkerTargetAbi,
        expected_source_sha256: &str,
        source: &str,
        stop: Option<&AtomicBool>,
    ) -> io::Result<Result<CachedPlugin, CompileOutcome>> {
        target
            .validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let expected = expected_source_sha256.to_ascii_lowercase();
        if qsuite_storage::blobs::validate_sha256(&expected).is_err()
            || hash(source.as_bytes()) != expected
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid or mismatched strategy source SHA-256",
            ));
        }
        let path = self.cached_plugin_path_for(target, &expected)?;
        if let Some(plugin) = cached_plugin(target, &path) {
            return Ok(Ok(plugin));
        }
        if !target.is_host() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "cannot compile foreign strategy target {target} locally on {}",
                    WorkerTargetAbi::current()
                ),
            ));
        }
        let _mem = self.compile_lock.lock().await;
        let build_root = self.layout.strategy_build_cache_dir();
        let (canonical_root, _file_lock) =
            tokio::task::spawn_blocking(move || acquire_file_lock(&build_root, true))
                .await
                .map_err(io::Error::other)??
                .expect("created lock");
        if let Some(plugin) = cached_plugin(target, &path) {
            return Ok(Ok(plugin));
        }
        match self
            .build_async(&canonical_root, target, source, stop)
            .await?
        {
            CompileOutcome::Succeeded { plugin_sha256, .. } => {
                let bytes = read_regular_file_if_present(&path)?.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        "compiled strategy plugin missing after build",
                    )
                })?;
                Ok(Ok(CachedPlugin {
                    target_abi: target.clone(),
                    plugin_sha256,
                    bytes,
                    recompiled: true,
                }))
            }
            failed @ CompileOutcome::Failed { .. } => Ok(Err(failed)),
        }
    }

    pub async fn publish_verified_artifact_async(
        &self,
        target: &WorkerTargetAbi,
        source_sha256: &str,
        expected_plugin_sha256: &str,
        bytes: &[u8],
    ) -> io::Result<CachedPlugin> {
        target
            .validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let source_sha256 = source_sha256.to_ascii_lowercase();
        let expected_plugin_sha256 = expected_plugin_sha256.to_ascii_lowercase();
        if !is_hex_sha256(&source_sha256) || !is_hex_sha256(&expected_plugin_sha256) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid source or plugin SHA-256",
            ));
        }
        if bytes.is_empty() || hash(bytes) != expected_plugin_sha256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "remote plugin attachment SHA-256 mismatch",
            ));
        }
        let path = self.cached_plugin_path_for(target, &source_sha256)?;
        let _mem = self.compile_lock.lock().await;
        let build_root = self.layout.strategy_build_cache_dir();
        let bytes_owned = bytes.to_vec();
        let target_owned = target.clone();
        tokio::task::spawn_blocking(move || {
            let _file_lock = acquire_file_lock(&build_root, true)?;
            fs::create_dir_all(path.parent().expect("cache path includes ABI directory"))?;
            atomic_write_bytes(&path, &bytes_owned).map_err(io::Error::other)?;
            Ok(CachedPlugin {
                target_abi: target_owned,
                plugin_sha256: expected_plugin_sha256,
                bytes: bytes_owned,
                recompiled: true,
            })
        })
        .await
        .map_err(io::Error::other)?
    }

    pub async fn compile_async(&self, source: &str) -> io::Result<CompileOutcome> {
        self.compile_for_target_async(&WorkerTargetAbi::current(), source, None)
            .await
    }

    pub async fn compile_for_target_async(
        &self,
        target: &WorkerTargetAbi,
        source: &str,
        stop: Option<&AtomicBool>,
    ) -> io::Result<CompileOutcome> {
        target
            .validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        if !target.is_host() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "cannot compile foreign strategy target {target} locally on {}",
                    WorkerTargetAbi::current()
                ),
            ));
        }
        let _mem = self.compile_lock.lock().await;
        let build_root = self.layout.strategy_build_cache_dir();
        let (canonical_root, _file_lock) =
            tokio::task::spawn_blocking(move || acquire_file_lock(&build_root, true))
                .await
                .map_err(io::Error::other)??
                .expect("created lock");
        self.build_async(&canonical_root, target, source, stop)
            .await
    }

    pub fn ensure_compiled(
        &self,
        expected_source_sha256: &str,
        source: &str,
    ) -> io::Result<Result<CachedPlugin, CompileOutcome>> {
        run_sync(self.ensure_compiled_async(expected_source_sha256, source))
    }

    pub fn compile(&self, source: &str) -> io::Result<CompileOutcome> {
        run_sync(self.compile_async(source))
    }

    async fn build_async(
        &self,
        root: &Path,
        target_abi: &WorkerTargetAbi,
        source: &str,
        stop: Option<&AtomicBool>,
    ) -> io::Result<CompileOutcome> {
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
        if source.trim().is_empty() || source.len() > MAX_SOURCE_BYTES {
            return failed(
                diagnostics,
                "expected nonempty strategy source up to 256 KiB".into(),
            );
        }
        let sdk = root.join(sdk_cache_key());
        for (file, text) in EMBEDDED_STRATEGY_SDK_FILES {
            let path = sdk.join(file);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            if fs::read(&path).as_deref().ok() != Some(text.as_bytes()) {
                atomic_write_bytes(&path, text.as_bytes()).map_err(io::Error::other)?;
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
            .arg(&manifest)
            .env("CARGO_TARGET_DIR", &target)
            .env("CARGO_NET_OFFLINE", "true");
        let output = match command_output_async(cargo, self.build_timeout, stop).await {
            Ok(out) => out,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => return Err(e),
            Err(e) => return failed(diagnostics, e.to_string()),
        };
        for d in String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(diagnostic)
        {
            push_capped(&mut compiler_output, &d.rendered);
            diagnostics.push(d);
        }
        if !output.status.success() {
            if !diagnostics.iter().any(|d| d.level == "error") {
                push_capped(
                    &mut compiler_output,
                    &String::from_utf8_lossy(&output.stderr),
                );
            }
            return failed(diagnostics, compiler_output);
        }
        let bytes = fs::read(
            target
                .join("release")
                .join(format!("{DLL_PREFIX}qsuite_user_strategy{DLL_SUFFIX}")),
        )?;
        let ext = target_abi
            .dll_extension()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let plugin = dir.join(format!("plugin.{ext}"));
        fs::write(&plugin, &bytes)?;
        let mut inspect = Command::new(&self.qworker_bin);
        inspect
            .arg("inspect-strategy")
            .arg(&plugin)
            .args(["--format", "json"]);
        let output = match command_output_async(inspect, self.inspect_timeout, stop).await {
            Ok(out) => out,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => return Err(e),
            Err(e) => {
                push_capped(&mut compiler_output, &e.to_string());
                return failed(diagnostics, compiler_output);
            }
        };
        if !output.status.success() {
            push_capped(
                &mut compiler_output,
                &format!(
                    "qworker inspect-strategy (qbt_plugin_entry): {}\n{}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr)
                ),
            );
            return failed(diagnostics, compiler_output);
        }
        let info: Inspection = match serde_json::from_slice(&output.stdout) {
            Ok(i) => i,
            Err(e) => {
                push_capped(
                    &mut compiler_output,
                    &format!("invalid qworker inspect-strategy output: {e}"),
                );
                return failed(diagnostics, compiler_output);
            }
        };
        let plugin_sha256 = hash(&bytes);
        if info.abi_version != ABI_VERSION
            || info.layout_hash != LAYOUT_HASH
            || info.sha256.to_ascii_lowercase() != plugin_sha256
        {
            push_capped(&mut compiler_output, "plugin ABI or SHA-256 mismatch");
            return failed(diagnostics, compiler_output);
        }
        let source_sha256 = hash(source.as_bytes());
        let path = self.cached_plugin_path_for(target_abi, &source_sha256)?;
        fs::create_dir_all(path.parent().expect("cache path includes ABI directory"))?;
        atomic_write_bytes(&path, &bytes).map_err(io::Error::other)?;
        touch_target_last_used(root);
        Ok(CompileOutcome::Succeeded {
            source_sha256,
            plugin_sha256,
            abi_version: info.abi_version,
            meta_name: info.metadata.name,
            meta_version: info.metadata.version,
            meta_description: info.metadata.description,
            param_specs: info.param_specs,
            diagnostics,
            compiler_output,
            duration_ms: duration(),
        })
    }
}

fn gc_cache_locked(
    layout: &StorageLayout,
    active_source_hashes: &BTreeSet<String>,
    policy: StrategyCacheGcPolicy,
    now: SystemTime,
    dry_run: bool,
) -> io::Result<StrategyCacheGcReport> {
    let mut report = StrategyCacheGcReport::default();
    if let Some(entries) = cache_entries(&layout.strategies_cache_dir())? {
        for entry in entries {
            let entry = entry?;
            let ft = entry.file_type()?;
            if ft.is_symlink() {
                continue;
            }
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if is_current_abi_dir_name(name_str) {
                if ft.is_dir() {
                    report.prune_plugins(
                        &entry.path(),
                        active_source_hashes,
                        policy,
                        now,
                        dry_run,
                    )?;
                }
            } else if name_str.starts_with("abi-v") {
                report.discard(&entry, dry_run)?;
            }
        }
    }
    let sdk = sdk_cache_key();
    let build_root = layout.strategy_build_cache_dir();
    if let Some(entries) = cache_entries(&build_root)? {
        for entry in entries {
            let entry = entry?;
            let ft = entry.file_type()?;
            if ft.is_symlink() {
                continue;
            }
            let name = entry.file_name();
            let bytes = name.as_encoded_bytes();
            if bytes.starts_with(b"sdk-v") && name != sdk.as_str() && ft.is_dir() {
                report.discard(&entry, dry_run)?;
            } else if name == "work" && ft.is_dir() {
                for work_entry in fs::read_dir(entry.path())? {
                    let work_entry = work_entry?;
                    let wft = work_entry.file_type()?;
                    if wft.is_symlink() || !wft.is_dir() {
                        continue;
                    }
                    if !work_entry
                        .file_name()
                        .as_encoded_bytes()
                        .starts_with(b"build-")
                    {
                        continue;
                    }
                    let age = newest_file_mtime(&work_entry.path())
                        .map_or(Duration::ZERO, |m| system_time_age(m, now));
                    if age >= policy.work_ttl {
                        report.discard(&work_entry, dry_run)?;
                    }
                }
            } else if name == "target" && ft.is_dir() {
                let target_path = entry.path();
                if let Some(last_used) = read_target_last_used(&build_root, &target_path)
                    && system_time_age(last_used, now) >= policy.shared_target_ttl
                {
                    report.discard_path(&target_path, dry_run)?;
                    if !dry_run {
                        let _ = fs::remove_file(build_root.join(TARGET_LAST_USED_FILE));
                    }
                }
            }
        }
    }
    Ok(report)
}
