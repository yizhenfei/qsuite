use qsuite_factor_types::backtest::{
    CompilerDiagnostic, EMBEDDED_STRATEGY_SDK_FILES, WorkerTargetAbi, strategy_sdk_fingerprint,
};
use qsuite_strategy_sdk::{ABI_VERSION, ffi::LAYOUT_HASH};
use qsuite_worker_proto::{
    BlobRef, CompileStrategyOutcome, CompileStrategyOutput, CompileStrategyRequest, ProtoError,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    env::consts::{DLL_EXTENSION, DLL_PREFIX, DLL_SUFFIX},
    fs::{self, OpenOptions},
    io,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::io::AsyncReadExt;
use tokio::process::Command;

const MAX_SOURCE_BYTES: usize = 256 * 1024;
const MAX_DIAGNOSTIC_BYTES: usize = 256 * 1024;
const INSPECT_TIMEOUT: Duration = Duration::from_secs(10);
static BUILD_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
pub struct StrategyBuilder {
    pub cargo_bin: PathBuf,
    pub qworker_bin: PathBuf,
    pub work_dir: PathBuf,
    pub max_timeout: Duration,
    in_process_lock: Arc<Mutex<()>>,
}

#[derive(Deserialize)]
struct Inspection {
    sha256: String,
    abi_version: u32,
    layout_hash: u64,
    metadata: InspectionMetadata,
    #[serde(default)]
    param_specs: Vec<qsuite_factor_types::backtest::StrategyParamSpec>,
}

#[derive(Deserialize)]
struct InspectionMetadata {
    name: String,
    version: String,
    description: String,
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn ensure_dir_private(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.file_type().is_dir() => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "builder path must be a regular directory: {}",
                    path.display()
                ),
            ));
        }
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => fs::create_dir_all(path)?,
        Err(e) => return Err(e),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn sanitize_command_env(cmd: &mut Command) {
    for key in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "NO_PROXY",
        "no_proxy",
        "TUSHARE_TOKEN",
        "OPENAI_API_KEY",
        "DEEPSEEK_API_KEY",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "CARGO_REGISTRY_TOKEN",
    ] {
        cmd.env_remove(key);
    }
    cmd.env("CARGO_NET_OFFLINE", "true");
    cmd.env("CARGO_TERM_COLOR", "never");
}

fn parse_diagnostic(line: &str) -> Option<CompilerDiagnostic> {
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

struct CapturedOutput {
    status: std::process::ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

async fn run_command_bounded(
    mut cmd: Command,
    timeout: Duration,
    stop: &AtomicBool,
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
        if stop.load(Ordering::Acquire) {
            kill_process_group(&mut child).await;
            out_task.abort();
            err_task.abort();
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "strategy compile cancelled",
            ));
        }
        if tokio::time::Instant::now() >= deadline {
            kill_process_group(&mut child).await;
            out_task.abort();
            err_task.abort();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("strategy build subprocess timed out after {timeout:?}"),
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

impl StrategyBuilder {
    pub fn new(
        cargo_bin: PathBuf,
        qworker_bin: PathBuf,
        work_dir: PathBuf,
        max_timeout: Duration,
    ) -> io::Result<Self> {
        ensure_dir_private(&work_dir)?;
        ensure_dir_private(&work_dir.join("work"))?;
        Ok(Self {
            cargo_bin,
            qworker_bin,
            work_dir: work_dir.canonicalize()?,
            max_timeout,
            in_process_lock: Arc::new(Mutex::new(())),
        })
    }

    pub fn compile(
        &self,
        req: CompileStrategyRequest,
        stop: &AtomicBool,
    ) -> Result<CompileStrategyOutput, ProtoError> {
        let current_abi = WorkerTargetAbi::current();
        if req.target_abi != current_abi {
            return Err(ProtoError::AbiMismatch(format!(
                "compile target {} does not match worker {}",
                req.target_abi, current_abi
            )));
        }
        let sdk_fp = strategy_sdk_fingerprint();
        if req.sdk_fingerprint != sdk_fp {
            return Err(ProtoError::CapabilityUnavailable(format!(
                "compile SDK fingerprint mismatch: expected {sdk_fp}, got {}",
                req.sdk_fingerprint
            )));
        }
        if req.request_id.trim().is_empty()
            || req.request_id.len() > 128
            || req.source_code.trim().is_empty()
            || req.source_code.len() > MAX_SOURCE_BYTES
        {
            return Err(ProtoError::Invalid("invalid compile request payload"));
        }
        let source_sha256 = sha256_hex(req.source_code.as_bytes());
        if req.source_sha256.to_ascii_lowercase() != source_sha256 {
            return Err(ProtoError::Invalid("strategy source SHA-256 mismatch"));
        }
        let timeout = Duration::from_secs(req.timeout_secs.clamp(5, 600)).min(self.max_timeout);

        let _mem_guard = self
            .in_process_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        let lock_file = {
            ensure_dir_private(&self.work_dir.join("work"))?;
            let lock_path = self.work_dir.join("compile.lock");
            let mut opts = OpenOptions::new();
            opts.create(true).truncate(false).read(true).write(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let file = opts.open(lock_path)?;
            file.lock()?;
            file
        };
        if stop.load(Ordering::Acquire) {
            drop(lock_file);
            return Err(ProtoError::Cancelled);
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let result = rt.block_on(self.build_async(&req, &source_sha256, &sdk_fp, timeout, stop));
        drop(lock_file);
        result
    }

    async fn build_async(
        &self,
        req: &CompileStrategyRequest,
        source_sha256: &str,
        sdk_fp: &str,
        timeout: Duration,
        stop: &AtomicBool,
    ) -> Result<CompileStrategyOutput, ProtoError> {
        let start = Instant::now();
        let duration_ms = || start.elapsed().as_millis() as u64;
        let mut diagnostics = Vec::new();
        let mut compiler_output = String::new();
        let make_output = |outcome, blobs| CompileStrategyOutput {
            request_id: req.request_id.clone(),
            target_abi: WorkerTargetAbi::current(),
            sdk_fingerprint: sdk_fp.to_owned(),
            source_sha256: source_sha256.to_owned(),
            outcome,
            blobs,
        };
        let sdk_dir = self.work_dir.join(sdk_fp);
        ensure_dir_private(&sdk_dir)?;
        for (file, text) in EMBEDDED_STRATEGY_SDK_FILES {
            let path = sdk_dir.join(file);
            if let Some(parent) = path.parent() {
                ensure_dir_private(parent)?;
            }
            if fs::read(&path).as_deref().ok() != Some(text.as_bytes()) {
                let mut tmp = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
                use std::io::Write;
                tmp.write_all(text.as_bytes())?;
                tmp.persist(&path).map_err(|e| e.error)?;
            }
        }
        let seq = BUILD_SEQ.fetch_add(1, Ordering::Relaxed);
        let temp = tempfile::Builder::new()
            .prefix(&format!("build-{}-{seq}", std::process::id()))
            .rand_bytes(0)
            .tempdir_in(self.work_dir.join("work"))?;
        let dir = temp.path();
        fs::create_dir(dir.join("src"))?;
        fs::write(dir.join("src/lib.rs"), &req.source_code)?;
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
qsuite-strategy-sdk = {{ path = {sdk_dir:?} }}

[lints.rust]
unsafe_code = "deny"
"#
            ),
        )?;
        let target = self.work_dir.join("target");
        let mut cargo = Command::new(&self.cargo_bin);
        sanitize_command_env(&mut cargo);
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
            .env("CARGO_TARGET_DIR", &target);
        let output = match run_command_bounded(cargo, timeout, stop).await {
            Ok(out) => out,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => return Err(ProtoError::Cancelled),
            Err(e) => {
                push_capped(&mut compiler_output, &e.to_string());
                return Ok(make_output(
                    CompileStrategyOutcome::Failed {
                        diagnostics,
                        compiler_output,
                        duration_ms: duration_ms(),
                    },
                    Vec::new(),
                ));
            }
        };
        for d in String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(parse_diagnostic)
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
            return Ok(make_output(
                CompileStrategyOutcome::Failed {
                    diagnostics,
                    compiler_output,
                    duration_ms: duration_ms(),
                },
                Vec::new(),
            ));
        }
        let bytes = fs::read(
            target
                .join("release")
                .join(format!("{DLL_PREFIX}qsuite_user_strategy{DLL_SUFFIX}")),
        )?;
        let plugin = dir.join(format!("plugin.{DLL_EXTENSION}"));
        fs::write(&plugin, &bytes)?;
        let mut inspect = Command::new(&self.qworker_bin);
        sanitize_command_env(&mut inspect);
        inspect
            .arg("inspect-strategy")
            .arg(&plugin)
            .args(["--format", "json"]);
        let output = match run_command_bounded(inspect, INSPECT_TIMEOUT, stop).await {
            Ok(out) => out,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => return Err(ProtoError::Cancelled),
            Err(e) => {
                push_capped(&mut compiler_output, &e.to_string());
                return Ok(make_output(
                    CompileStrategyOutcome::Failed {
                        diagnostics,
                        compiler_output,
                        duration_ms: duration_ms(),
                    },
                    Vec::new(),
                ));
            }
        };
        if !output.status.success() {
            push_capped(
                &mut compiler_output,
                &format!(
                    "qworker inspect-strategy failed: {}\n{}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr)
                ),
            );
            return Ok(make_output(
                CompileStrategyOutcome::Failed {
                    diagnostics,
                    compiler_output,
                    duration_ms: duration_ms(),
                },
                Vec::new(),
            ));
        }
        let info: Inspection = match serde_json::from_slice(&output.stdout) {
            Ok(i) => i,
            Err(e) => {
                push_capped(
                    &mut compiler_output,
                    &format!("invalid qworker inspect-strategy output: {e}"),
                );
                return Ok(make_output(
                    CompileStrategyOutcome::Failed {
                        diagnostics,
                        compiler_output,
                        duration_ms: duration_ms(),
                    },
                    Vec::new(),
                ));
            }
        };
        let plugin_sha256 = sha256_hex(&bytes);
        if info.abi_version != ABI_VERSION
            || info.layout_hash != LAYOUT_HASH
            || info.sha256.to_ascii_lowercase() != plugin_sha256
        {
            push_capped(&mut compiler_output, "plugin ABI or SHA-256 mismatch");
            return Ok(make_output(
                CompileStrategyOutcome::Failed {
                    diagnostics,
                    compiler_output,
                    duration_ms: duration_ms(),
                },
                Vec::new(),
            ));
        }
        let len: u32 = bytes.len().try_into().map_err(|_| ProtoError::TooLarge)?;
        Ok(make_output(
            CompileStrategyOutcome::Succeeded {
                plugin_sha256,
                plugin_blob: BlobRef { offset: 0, len },
                abi_version: info.abi_version,
                layout_hash: info.layout_hash,
                meta_name: info.metadata.name,
                meta_version: info.metadata.version,
                meta_description: info.metadata.description,
                param_specs: info.param_specs,
                diagnostics,
                compiler_output,
                duration_ms: duration_ms(),
            },
            bytes,
        ))
    }
}
