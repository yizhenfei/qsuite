use crate::{ChatMessage, CompletionResponse, LlmConfig, LlmError, LlmProvider, TokenUsage};
use serde_json::Value;
use std::{
    collections::{HashMap, VecDeque},
    env, fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime},
};
use tempfile::TempDir;

pub const MINING_CANDIDATES_JSON_SCHEMA: &str = r#"{
  "type":"object","additionalProperties":false,"required":["candidates"],
  "properties":{"candidates":{"type":"array","items":{
    "type":"object","additionalProperties":false,
    "required":["name","hypothesis","expr_toml"],
    "properties":{"name":{"type":"string"},"hypothesis":{"type":"string"},"expr_toml":{"type":"string"}}
  }}}
}"#;

const SHORT_TIMEOUT: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(25);

fn is_executable_file(path: &Path) -> io::Result<()> {
    let meta = path.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "codex CLI path is not a regular file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o111 == 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "codex CLI binary is not executable",
            ));
        }
    }
    Ok(())
}

fn ensure_binary_exists(binary: &Path) -> io::Result<()> {
    if binary.as_os_str().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "codex CLI binary not found",
        ));
    }
    if binary.components().count() > 1
        || binary
            .to_string_lossy()
            .contains(['/', std::path::MAIN_SEPARATOR])
    {
        return is_executable_file(binary);
    }
    let dirs: Vec<_> = match env::var_os("PATH") {
        Some(paths) => env::split_paths(&paths).collect(),
        None => ["/usr/bin", "/bin"]
            .into_iter()
            .map(PathBuf::from)
            .collect(),
    };
    let mut denied = None;
    for dir in dirs {
        match is_executable_file(&dir.join(binary)) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => denied = Some(e),
            Err(_) => {}
        }
    }
    Err(denied.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("{} not found in PATH", binary.display()),
        )
    }))
}

pub fn resolve_codex_binary(endpoint: &str) -> PathBuf {
    let name = match endpoint.trim() {
        "" => "codex",
        s => s,
    };
    if name.contains(['/', std::path::MAIN_SEPARATOR]) {
        return name.into();
    }
    let mut dirs: Vec<_> = env::var_os("PATH")
        .iter()
        .flat_map(env::split_paths)
        .collect();
    if let Some(home) = env::var_os("HOME").map(PathBuf::from) {
        dirs.extend([home.join(".local/bin"), home.join(".npm-global/bin")]);
    }
    dirs.extend(["/data/app/bin", "/usr/local/bin", "/usr/bin", "/bin"].map(PathBuf::from));
    for dir in dirs {
        let path = dir.join(name);
        if is_executable_file(&path).is_ok() {
            return path;
        }
    }
    name.into()
}

fn wait(
    child: &mut Child,
    timeout: Duration,
    cancelled: Option<&AtomicBool>,
) -> io::Result<ExitStatus> {
    let start = Instant::now();
    let interval = if cancelled.is_some() {
        POLL
    } else {
        Duration::from_millis(20)
    };
    let error = loop {
        if cancelled.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            break io::Error::other("cancelled");
        }
        if start.elapsed() >= timeout {
            break io::Error::new(io::ErrorKind::TimedOut, "codex CLI timed out");
        }
        match child.try_wait() {
            Ok(Some(status)) => return Ok(status),
            Ok(None) => thread::sleep(interval),
            Err(e) => break e,
        }
    };
    let _ = child.kill();
    let _ = child.wait();
    Err(error)
}

struct Output {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

fn reader(mut pipe: impl Read + Send + 'static) -> thread::JoinHandle<io::Result<String>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        pipe.read_to_end(&mut bytes)?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    })
}

fn capture(
    command: &mut Command,
    input: Option<&str>,
    timeout: Duration,
    cancelled: Option<&AtomicBool>,
) -> io::Result<Output> {
    ensure_binary_exists(Path::new(command.get_program()))?;
    let mut child = command
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdout = reader(child.stdout.take().unwrap());
    let stderr = reader(child.stderr.take().unwrap());
    let writer = input.map(|s| {
        let mut stdin = child.stdin.take().unwrap();
        let prompt = s.to_owned();
        thread::spawn(move || stdin.write_all(prompt.as_bytes()))
    });
    let status = wait(&mut child, timeout, cancelled)?;
    let stdout = stdout
        .join()
        .map_err(|_| io::Error::other("stdout reader failed"))??;
    let stderr = stderr
        .join()
        .map_err(|_| io::Error::other("stderr reader failed"))??;
    if let Some(writer) = writer {
        let result = writer
            .join()
            .map_err(|_| io::Error::other("stdin writer failed"))?;
        if status.success()
            && let Err(e) = result
            && e.kind() != io::ErrorKind::BrokenPipe
        {
            return Err(e);
        }
    }
    if status.code() == Some(127) && stdout.trim().is_empty() && stderr.trim().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "codex CLI exited with status 127 (command not found)",
        ));
    }
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

#[derive(Debug, Clone)]
pub struct CodexLoginProbe {
    pub logged_in: bool,
    pub detail: Option<String>,
}

pub fn probe_codex_login_status(endpoint: &str) -> CodexLoginProbe {
    let mut command = Command::new(resolve_codex_binary(endpoint));
    match capture(command.args(["login", "status"]), None, SHORT_TIMEOUT, None) {
        Ok(out) => {
            let combined = format!("{}{}", out.stdout, out.stderr);
            let detail = out
                .stdout
                .lines()
                .chain(out.stderr.lines())
                .find(|s| !s.trim().is_empty())
                .map(|s| {
                    s.split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" ")
                        .chars()
                        .take(60)
                        .collect()
                });
            CodexLoginProbe {
                logged_in: out.status.success()
                    && !combined.to_ascii_lowercase().contains("not logged in"),
                detail,
            }
        }
        Err(e) => CodexLoginProbe {
            logged_in: false,
            detail: Some(match e.kind() {
                io::ErrorKind::NotFound => "未安装 CLI".into(),
                io::ErrorKind::TimedOut => "CLI 状态探测超时".into(),
                _ => e.to_string().chars().take(60).collect(),
            }),
        },
    }
}

const FEATURE_CACHE_OK_TTL: Duration = Duration::from_secs(300);
const FEATURE_CACHE_ERR_TTL: Duration = Duration::from_secs(10);
const CLEANUP_QUEUE_CAPACITY: usize = 64;
const CLEANUP_MAX_RETRIES: usize = 2;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BinaryIdentity {
    path: PathBuf,
    modified: Option<SystemTime>,
    len: u64,
}

fn binary_identity(binary: &Path) -> BinaryIdentity {
    let resolved = resolve_codex_binary(&binary.to_string_lossy());
    let canonical = fs::canonicalize(&resolved).unwrap_or(resolved);
    match fs::metadata(&canonical) {
        Ok(meta) => BinaryIdentity {
            path: canonical,
            modified: meta.modified().ok(),
            len: meta.len(),
        },
        Err(_) => BinaryIdentity {
            path: canonical,
            modified: None,
            len: 0,
        },
    }
}

struct FeatureCacheEntry {
    features: Vec<String>,
    expires_at: Instant,
}

#[derive(Default)]
struct FeatureCacheState {
    entries: HashMap<BinaryIdentity, FeatureCacheEntry>,
    in_flight: HashMap<BinaryIdentity, ()>,
}

struct FeatureProbeCache {
    state: Mutex<FeatureCacheState>,
    cv: Condvar,
}

impl FeatureProbeCache {
    fn new() -> Self {
        Self {
            state: Mutex::new(FeatureCacheState::default()),
            cv: Condvar::new(),
        }
    }

    fn get_or_probe(
        &self,
        binary: &Path,
        ok_ttl: Duration,
        err_ttl: Duration,
        probe: impl FnOnce(&Path) -> Option<Vec<String>>,
    ) -> Vec<String> {
        struct InFlightGuard<'a> {
            cache: &'a FeatureProbeCache,
            key: Option<BinaryIdentity>,
        }
        impl Drop for InFlightGuard<'_> {
            fn drop(&mut self) {
                if let Some(key) = self.key.take() {
                    let mut state = self.cache.state.lock().unwrap_or_else(|e| e.into_inner());
                    state.in_flight.remove(&key);
                    self.cache.cv.notify_all();
                }
            }
        }

        let key = binary_identity(binary);
        {
            let mut state = self.state.lock().unwrap();
            loop {
                let now = Instant::now();
                if let Some(entry) = state.entries.get(&key) {
                    if entry.expires_at > now {
                        return entry.features.clone();
                    }
                    state.entries.remove(&key);
                }
                if state.in_flight.contains_key(&key) {
                    state = self.cv.wait(state).unwrap();
                    continue;
                }
                state.in_flight.insert(key.clone(), ());
                break;
            }
        }
        let mut guard = InFlightGuard {
            cache: self,
            key: Some(key.clone()),
        };
        let result = probe(binary);
        let (features, ttl) = match result {
            Some(list) => (list, ok_ttl),
            None => (Vec::new(), err_ttl),
        };
        let mut state = self.state.lock().unwrap();
        state.in_flight.remove(&key);
        guard.key = None;
        state.entries.insert(
            key,
            FeatureCacheEntry {
                features: features.clone(),
                expires_at: Instant::now() + ttl,
            },
        );
        self.cv.notify_all();
        features
    }
}

fn feature_cache() -> &'static FeatureProbeCache {
    static CACHE: OnceLock<FeatureProbeCache> = OnceLock::new();
    CACHE.get_or_init(FeatureProbeCache::new)
}

fn disabled_features(binary: &Path) -> Vec<String> {
    const FLAGS: &[&str] = &[
        "plugins",
        "apps",
        "computer_use",
        "browser_use",
        "in_app_browser",
        "image_generation",
        "goals",
        "daemon_auto_start",
        "shell_tool",
        "shell_snapshot",
        "multi_agent",
        "tool_suggest",
        "sleep_tool",
    ];
    feature_cache().get_or_probe(binary, FEATURE_CACHE_OK_TTL, FEATURE_CACHE_ERR_TTL, |bin| {
        let out = capture(
            Command::new(bin).args(["features", "list"]),
            None,
            SHORT_TIMEOUT,
            None,
        )
        .ok()?;
        if !out.status.success() {
            return None;
        }
        Some(
            out.stdout
                .lines()
                .filter_map(|line| {
                    let cols: Vec<_> = line.split_whitespace().collect();
                    (cols.len() >= 3 && cols[1] != "removed" && FLAGS.contains(&cols[0]))
                        .then(|| cols[0].to_owned())
                })
                .collect(),
        )
    })
}

struct CleanupTask {
    binary: PathBuf,
    thread_id: String,
    attempts: usize,
}

struct CleanerState {
    reserved: usize,
    in_flight: usize,
    queue: VecDeque<CleanupTask>,
}

struct SessionCleaner {
    capacity: usize,
    timeout: Duration,
    failures: AtomicU64,
    state: Mutex<CleanerState>,
    cv: Condvar,
    worker: OnceLock<()>,
}

impl SessionCleaner {
    fn new(capacity: usize, timeout: Duration) -> Self {
        Self {
            capacity,
            timeout,
            failures: AtomicU64::new(0),
            state: Mutex::new(CleanerState {
                reserved: 0,
                in_flight: 0,
                queue: VecDeque::new(),
            }),
            cv: Condvar::new(),
            worker: OnceLock::new(),
        }
    }

    fn ensure_worker(self: &Arc<Self>) {
        self.worker.get_or_init(|| {
            let cleaner = Arc::clone(self);
            let _ = thread::Builder::new()
                .name("codex-session-cleaner".into())
                .spawn(move || cleaner.run_loop());
        });
    }

    fn try_reserve(self: &Arc<Self>) -> Option<CleanupPermit> {
        self.ensure_worker();
        let mut state = self.state.lock().unwrap();
        if state.reserved + state.queue.len() + state.in_flight >= self.capacity {
            return None;
        }
        state.reserved += 1;
        Some(CleanupPermit {
            cleaner: Arc::clone(self),
            active: true,
        })
    }

    fn enqueue_with_permit(&self, binary: PathBuf, thread_id: String) {
        if thread_id.is_empty() {
            let mut state = self.state.lock().unwrap();
            state.reserved = state.reserved.saturating_sub(1);
            self.cv.notify_all();
            return;
        }
        let mut state = self.state.lock().unwrap();
        state.reserved = state.reserved.saturating_sub(1);
        state.queue.push_back(CleanupTask {
            binary,
            thread_id,
            attempts: 0,
        });
        self.cv.notify_all();
    }

    fn release_permit(&self) {
        let mut state = self.state.lock().unwrap();
        state.reserved = state.reserved.saturating_sub(1);
        self.cv.notify_all();
    }

    fn try_enqueue_best_effort(self: &Arc<Self>, binary: PathBuf, thread_id: String) {
        if let Some(mut permit) = self.try_reserve() {
            permit.submit(binary, thread_id);
        } else {
            self.failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn run_loop(&self) {
        loop {
            let task = {
                let mut state = self.state.lock().unwrap();
                while state.queue.is_empty() {
                    state = self.cv.wait(state).unwrap();
                }
                let task = state.queue.pop_front().unwrap();
                state.in_flight += 1;
                task
            };
            let ok = delete_thread_once(&task.binary, &task.thread_id, self.timeout);
            let mut state = self.state.lock().unwrap();
            state.in_flight = state.in_flight.saturating_sub(1);
            if !ok {
                if task.attempts < CLEANUP_MAX_RETRIES {
                    state.queue.push_back(CleanupTask {
                        binary: task.binary,
                        thread_id: task.thread_id,
                        attempts: task.attempts + 1,
                    });
                } else {
                    self.failures.fetch_add(1, Ordering::Relaxed);
                }
            }
            self.cv.notify_all();
        }
    }

    fn drain(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap();
        while !state.queue.is_empty() || state.in_flight > 0 {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (next, _) = self.cv.wait_timeout(state, deadline - now).unwrap();
            state = next;
        }
        true
    }

    fn failure_count(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }
}

struct CleanupPermit {
    cleaner: Arc<SessionCleaner>,
    active: bool,
}

impl CleanupPermit {
    fn submit(&mut self, binary: PathBuf, thread_id: String) {
        if self.active {
            self.active = false;
            self.cleaner.enqueue_with_permit(binary, thread_id);
        }
    }
}

impl Drop for CleanupPermit {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.cleaner.release_permit();
        }
    }
}

fn global_cleaner() -> &'static Arc<SessionCleaner> {
    static CLEANER: OnceLock<Arc<SessionCleaner>> = OnceLock::new();
    CLEANER.get_or_init(|| Arc::new(SessionCleaner::new(CLEANUP_QUEUE_CAPACITY, SHORT_TIMEOUT)))
}

pub fn codex_cleanup_failures() -> u64 {
    global_cleaner().failure_count()
}

pub fn drain_codex_cleanup(timeout: Duration) -> bool {
    global_cleaner().drain(timeout)
}

struct CodexSession {
    work_dir: TempDir,
    thread_id: String,
    system_prompt: String,
    synced_conversation: Vec<ChatMessage>,
    cumulative_usage: TokenUsage,
    binary: PathBuf,
    cleanup_permit: Option<CleanupPermit>,
}

fn turn_usage_delta(cumulative: &mut TokenUsage, reported: TokenUsage) -> TokenUsage {
    if reported.prompt_tokens >= cumulative.prompt_tokens
        && reported.cached_tokens >= cumulative.cached_tokens
        && reported.completion_tokens >= cumulative.completion_tokens
    {
        let delta = TokenUsage {
            prompt_tokens: reported.prompt_tokens - cumulative.prompt_tokens,
            cached_tokens: reported.cached_tokens - cumulative.cached_tokens,
            completion_tokens: reported.completion_tokens - cumulative.completion_tokens,
            prompt_cache_miss_tokens: None,
            reported_cost: None,
        };
        *cumulative = reported;
        delta
    } else {
        cumulative.add_assign(reported);
        reported
    }
}

impl Drop for CodexSession {
    fn drop(&mut self) {
        if let Some(mut permit) = self.cleanup_permit.take() {
            let thread_id = std::mem::take(&mut self.thread_id);
            permit.submit(self.binary.clone(), thread_id);
        }
    }
}

fn delete_thread_once(binary: &Path, thread_id: &str, timeout: Duration) -> bool {
    if thread_id.is_empty() {
        return true;
    }
    let Ok(mut child) = Command::new(binary)
        .args(["delete", "--force", thread_id])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    else {
        return false;
    };
    wait(&mut child, timeout, None).is_ok_and(|status| status.success())
}

pub struct CodexCliClient {
    cfg: LlmConfig,
    binary: PathBuf,
    cancelled: Arc<AtomicBool>,
    output_schema: Option<&'static str>,
    request_guard: Option<crate::client::RequestGuard>,
    log: Option<Box<dyn Fn(String) + Send + Sync>>,
    session: Mutex<Option<CodexSession>>,
}

#[derive(Clone, Copy)]
enum Mode<'a> {
    Ephemeral,
    New,
    Resume(&'a str),
}

impl CodexCliClient {
    pub fn from_config(cfg: LlmConfig) -> Result<Self, LlmError> {
        if cfg.endpoint.trim().is_empty() || cfg.model.trim().is_empty() {
            return Err(LlmError::Config(
                "codex CLI endpoint and model required".into(),
            ));
        }
        let mut binary = resolve_codex_binary(&cfg.endpoint);
        if binary.is_relative() && binary.components().count() > 1 {
            binary = std::path::absolute(binary)?;
        }
        Ok(Self {
            cfg,
            binary,
            cancelled: Arc::default(),
            output_schema: None,
            log: None,
            request_guard: None,
            session: Mutex::new(None),
        })
    }
    pub fn with_output_schema(mut self, schema: &'static str) -> Self {
        self.output_schema = Some(schema);
        self
    }
    pub fn with_request_guard(mut self, guard: crate::client::RequestGuard) -> Self {
        self.request_guard = Some(guard);
        self
    }
    pub fn with_log(mut self, log: impl Fn(String) + Send + Sync + 'static) -> Self {
        self.log = Some(Box::new(log));
        self
    }
    pub fn cancel_handle(&self) -> impl FnOnce() + Send + use<> {
        let cancelled = self.cancelled.clone();
        move || cancelled.store(true, Ordering::Release)
    }

    fn check_cancelled(&self) -> Result<(), LlmError> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(LlmError::Http("cancelled".into()));
        }
        Ok(())
    }

    fn run(
        &self,
        dir: &Path,
        mode: Mode<'_>,
        system: &str,
        prompt: &str,
    ) -> Result<(CompletionResponse, Option<String>), LlmError> {
        self.check_cancelled()?;
        let mut cmd = Command::new(&self.binary);
        cmd.current_dir(dir).arg("exec");
        match mode {
            Mode::Ephemeral => {
                cmd.arg("--ephemeral");
            }
            Mode::Resume(_) => {
                cmd.arg("resume");
            }
            Mode::New => {}
        }
        cmd.args([
            "--skip-git-repo-check",
            "--ignore-user-config",
            "--ignore-rules",
        ]);
        if !matches!(mode, Mode::Resume(_)) {
            cmd.args(["-s", "read-only", "-C"])
                .arg(dir)
                .args(["--color", "never"]);
        }
        cmd.args(["--json", "-m", &self.cfg.model]);
        for flag in disabled_features(&self.binary) {
            cmd.arg("--disable").arg(flag);
        }
        let instructions = dir.join("instructions.md");
        let directive = "IMPORTANT: Do not invoke any tools or shell commands. Respond directly with the requested output.";
        fs::write(
            &instructions,
            if system.is_empty() {
                directive.into()
            } else {
                format!("{system}\n\n{directive}")
            },
        )?;
        cmd.arg("-c").arg(format!(
            "model_instructions_file={}",
            Value::from(instructions.to_string_lossy().as_ref())
        ));
        if let Some(effort) = self
            .cfg
            .reasoning_effort
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            cmd.arg("-c")
                .arg(format!("model_reasoning_effort={}", Value::from(effort)));
        }
        if self.cfg.supports_json_object
            && let Some(schema) = self.output_schema
        {
            let path = dir.join("schema.json");
            fs::write(&path, schema)?;
            cmd.arg("--output-schema").arg(path);
        }
        if let Mode::Resume(id) = mode {
            cmd.arg(id);
        }
        cmd.arg("-");
        for attempt in 0..=self.cfg.max_retries {
            self.check_cancelled()?;
            let mut thread_id = None;
            let captured = {
                let _permit = self
                    .request_guard
                    .as_ref()
                    .map(|acquire| acquire())
                    .transpose()?;
                capture(
                    &mut cmd,
                    Some(prompt),
                    Duration::from_secs(self.cfg.timeout_secs),
                    Some(&self.cancelled),
                )
            };
            let result = match captured {
                Ok(out) => parse_output(out, &mut thread_id),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                    ) =>
                {
                    return Err(LlmError::Config(format!("{}: {e}", self.binary.display())));
                }
                Err(e) => Err(LlmError::Http(e.to_string())),
            };
            let result = self.check_cancelled().and(result);
            let error = match result {
                Ok(response) => return Ok((response, thread_id)),
                Err(error) => error,
            };
            if matches!(mode, Mode::New)
                && let Some(id) = thread_id
            {
                global_cleaner().try_enqueue_best_effort(self.binary.clone(), id);
            }
            self.check_cancelled()?;
            if attempt == self.cfg.max_retries
                || !matches!(error, LlmError::Http(_) | LlmError::Parse(_))
            {
                return Err(error);
            }
            let delay_ms = 500_u64 << attempt.min(4);
            let line = format!(
                "[qsuite-llm] codex_cli model={} attempt {}/{} failed: {error}; retrying in {delay_ms}ms",
                self.cfg.model,
                attempt + 1,
                self.cfg.max_retries + 1
            );
            if let Some(log) = &self.log {
                log(line)
            } else {
                eprintln!("{line}")
            }
            for _ in 0..delay_ms / 25 {
                self.check_cancelled()?;
                thread::sleep(POLL);
            }
        }
        unreachable!()
    }
}

impl LlmProvider for CodexCliClient {
    fn complete(&self, system: &str, prompt: &str) -> Result<CompletionResponse, LlmError> {
        let dir = tempfile::tempdir()?;
        self.run(dir.path(), Mode::Ephemeral, system, prompt)
            .map(|(response, _)| response)
    }

    fn complete_messages(&self, messages: &[ChatMessage]) -> Result<CompletionResponse, LlmError> {
        let (system, conversation): (Vec<_>, Vec<_>) =
            messages.iter().partition(|m| m.role == "system");
        let system = system
            .iter()
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        let Some((&last, history)) = conversation.split_last() else {
            return Err(LlmError::Config(
                "conversation messages cannot be empty".into(),
            ));
        };
        let mut slot = self.session.lock().unwrap();
        if let Some(session) = slot.as_mut()
            && session.system_prompt == system
            && last.role == "user"
            && history.iter().copied().eq(&session.synced_conversation)
        {
            let (mut response, _) = self.run(
                session.work_dir.path(),
                Mode::Resume(&session.thread_id),
                &system,
                &last.content,
            )?;
            response.usage = turn_usage_delta(&mut session.cumulative_usage, response.usage);
            session.synced_conversation.push(last.clone());
            session
                .synced_conversation
                .push(ChatMessage::assistant(response.content.clone()));
            return Ok(response);
        }
        *slot = None;
        let Some(cleanup_permit) = global_cleaner().try_reserve() else {
            return Err(LlmError::Http("codex session cleanup queue full".into()));
        };
        let work_dir = tempfile::tempdir()?;
        let prompt = if history.is_empty() && last.role == "user" {
            last.content.clone()
        } else {
            let transcript = history
                .iter()
                .map(|m| format!("[{}]\n{}", m.role, m.content))
                .collect::<Vec<_>>()
                .join("\n\n");
            format!(
                "Conversation history so far:\n\n{transcript}\n\nCurrent user request:\n{}",
                last.content
            )
        };
        let (response, id) = self.run(work_dir.path(), Mode::New, &system, &prompt)?;
        if let Some(thread_id) = id.filter(|s| !s.is_empty()) {
            let mut synced_conversation: Vec<_> = conversation.into_iter().cloned().collect();
            synced_conversation.push(ChatMessage::assistant(response.content.clone()));
            *slot = Some(CodexSession {
                work_dir,
                thread_id,
                system_prompt: system,
                synced_conversation,
                cumulative_usage: response.usage,
                binary: self.binary.clone(),
                cleanup_permit: Some(cleanup_permit),
            });
        }
        Ok(response)
    }
}

fn item_text(item: &Value, fallback: &str) -> String {
    if let Some(text) = item["text"].as_str().or_else(|| item[fallback].as_str()) {
        return text.into();
    }
    item[fallback]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v["text"].as_str().or_else(|| v.as_str()))
        .collect::<Vec<_>>()
        .join("\n")
}

fn parse_output(out: Output, id: &mut Option<String>) -> Result<CompletionResponse, LlmError> {
    let mut content = String::new();
    let mut reasoning = Vec::new();
    let mut errors = Vec::new();
    let mut fatal = Vec::new();
    let mut completed = false;
    let mut usage = TokenUsage::default();
    for line in out.stdout.lines() {
        let Ok(event) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let item = &event["item"];
        match event["type"].as_str().unwrap_or_default() {
            "thread.started" => *id = event["thread_id"].as_str().map(str::to_owned),
            "item.completed" => match item["type"].as_str().unwrap_or_default() {
                "agent_message" => {
                    let text = item_text(item, "content");
                    if !text.trim().is_empty() {
                        content = text;
                    }
                }
                "reasoning" => {
                    let text = item_text(item, "summary");
                    if !text.is_empty() {
                        reasoning.push(text);
                    }
                }
                "error" => errors.push(item["message"].as_str().unwrap_or_default().to_owned()),
                _ => {}
            },
            "turn.completed" => {
                completed = true;
                let u = &event["usage"];
                usage.prompt_tokens = u["input_tokens"].as_u64().unwrap_or_default();
                usage.cached_tokens = u["cached_input_tokens"].as_u64().unwrap_or_default();
                usage.completion_tokens = u["output_tokens"].as_u64().unwrap_or_default();
            }
            "turn.failed" => fatal.push(
                event["error"]["message"]
                    .as_str()
                    .or_else(|| event["message"].as_str())
                    .unwrap_or_default()
                    .to_owned(),
            ),
            "error" => errors.push(event["message"].as_str().unwrap_or_default().to_owned()),
            _ => {}
        }
    }
    if out.status.success() && completed && !content.is_empty() {
        return Ok(CompletionResponse {
            content,
            reasoning_content: (!reasoning.is_empty()).then(|| reasoning.join("\n")),
            usage,
        });
    }
    fatal.extend(errors);
    fatal.push(out.stderr);
    let diagnostic = fatal.join("\n");
    let lower = diagnostic.to_ascii_lowercase();
    let contains = |patterns: &[&str]| patterns.iter().any(|s| lower.contains(s));
    let detail = format!("codex CLI ({}): {}", out.status, diagnostic.trim());
    if contains(&[
        "not logged in",
        "login required",
        "please log in",
        "run codex login",
        "unauthorized",
        "status 401",
        "401 unauthorized",
        "invalid_api_key",
        "authentication failed",
        "token expired",
        "refresh token",
    ]) {
        Err(LlmError::Config(detail))
    } else if contains(&[
        "usage limit",
        "usage_limit",
        "rate limit",
        "rate_limit",
        "too many requests",
        "status 429",
        "status: 429",
        "http 429",
        "error 429",
        "code 429",
        "code: 429",
        "429 too many",
        "quota",
        "limit reached",
        "upgrade to pro",
        "try again in",
        "try again at",
    ]) {
        Err(LlmError::Quota(detail))
    } else if out.status.success() && completed {
        Err(LlmError::Parse(
            "missing agent_message in codex CLI output".into(),
        ))
    } else {
        Err(LlmError::Http(detail))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn write_script(path: &Path, body: &str) {
        fs::write(path, body).unwrap();
        let mut perms = fs::metadata(path).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(path, perms).unwrap();
    }

    #[test]
    fn feature_probe_cache_invalidates_on_binary_change_and_expires_errors() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("fake-codex");
        write_script(&bin, "#!/bin/sh\necho v1\n");
        let cache = FeatureProbeCache::new();
        let mut calls = 0usize;
        let first = cache.get_or_probe(
            &bin,
            Duration::from_secs(60),
            Duration::from_millis(20),
            |_| {
                calls += 1;
                Some(vec!["plugins".into()])
            },
        );
        assert_eq!(first, vec!["plugins"]);
        let second = cache.get_or_probe(
            &bin,
            Duration::from_secs(60),
            Duration::from_millis(20),
            |_| {
                calls += 1;
                Some(vec!["apps".into()])
            },
        );
        assert_eq!(second, vec!["plugins"]);
        assert_eq!(calls, 1);

        // Replacing binary with different size invalidates cache immediately.
        write_script(&bin, "#!/bin/sh\necho version-2-longer\n");
        let third = cache.get_or_probe(
            &bin,
            Duration::from_secs(60),
            Duration::from_millis(20),
            |_| {
                calls += 1;
                Some(vec!["apps".into()])
            },
        );
        assert_eq!(third, vec!["apps"]);
        assert_eq!(calls, 2);

        // Failed probe uses short error TTL.
        let err_bin = dir.path().join("err-codex");
        write_script(&err_bin, "#!/bin/sh\nexit 1\n");
        let _ = cache.get_or_probe(
            &err_bin,
            Duration::from_secs(60),
            Duration::from_millis(30),
            |_| {
                calls += 1;
                None
            },
        );
        thread::sleep(Duration::from_millis(45));
        let recovered = cache.get_or_probe(
            &err_bin,
            Duration::from_secs(60),
            Duration::from_millis(30),
            |_| {
                calls += 1;
                Some(vec!["recovered".into()])
            },
        );
        assert_eq!(recovered, vec!["recovered"]);
        assert_eq!(calls, 4);
    }

    #[test]
    fn session_cleaner_drop_is_non_blocking_and_enforces_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let slow_bin = dir.path().join("slow-delete");
        write_script(&slow_bin, "#!/bin/sh\nsleep 2\nexit 0\n");
        let cleaner = Arc::new(SessionCleaner::new(2, Duration::from_secs(3)));
        let p1 = cleaner.try_reserve().unwrap();
        let p2 = cleaner.try_reserve().unwrap();
        assert!(
            cleaner.try_reserve().is_none(),
            "queue should be at capacity"
        );

        let t0 = Instant::now();
        drop(CodexSession {
            work_dir: tempfile::tempdir().unwrap(),
            thread_id: "t1".into(),
            system_prompt: String::new(),
            synced_conversation: Vec::new(),
            cumulative_usage: TokenUsage::default(),
            binary: slow_bin.clone(),
            cleanup_permit: Some(p1),
        });
        assert!(
            t0.elapsed() < Duration::from_millis(200),
            "Drop must be non-blocking"
        );
        assert!(!cleaner.drain(Duration::from_millis(50)));
        drop(p2);
        // After permit released without submit, a new permit is available even while t1 runs.
        assert!(cleaner.try_reserve().is_some());
    }

    #[test]
    fn codex_client_rebuilds_session_when_sliding_window_changes_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("calls.log");
        let fake = dir.path().join("fake-codex");
        write_script(
            &fake,
            &format!(
                "#!/bin/sh\nif [ \"$1\" = \"features\" ]; then exit 0; fi\nif [ \"$1\" = \"delete\" ]; then exit 0; fi\necho \"$1 $2\" >> \"{}\"\necho '{{\"type\":\"thread.started\",\"thread_id\":\"tid-1\"}}'\necho '{{\"type\":\"item.completed\",\"item\":{{\"type\":\"agent_message\",\"text\":\"ok\"}}}}'\necho '{{\"type\":\"turn.completed\",\"usage\":{{\"input_tokens\":5,\"cached_input_tokens\":0,\"output_tokens\":2}}}}'\n",
                log_path.display()
            ),
        );
        let cfg = LlmConfig {
            endpoint: fake.to_string_lossy().into_owned(),
            model: "fake".into(),
            timeout_secs: 5,
            max_retries: 0,
            ..LlmConfig::default()
        };
        let client = CodexCliClient::from_config(cfg).unwrap();
        let r1 = client
            .complete_messages(&[ChatMessage::system("sys"), ChatMessage::user("open")])
            .unwrap();
        assert_eq!(r1.content, "ok");
        // Exact prefix match -> resume.
        let r2 = client
            .complete_messages(&[
                ChatMessage::system("sys"),
                ChatMessage::user("open"),
                ChatMessage::assistant("ok"),
                ChatMessage::user("round1-feedback"),
            ])
            .unwrap();
        assert_eq!(r2.content, "ok");
        // Window evicted round 1 -> must start a fresh session (no resume).
        let r3 = client
            .complete_messages(&[
                ChatMessage::system("sys"),
                ChatMessage::user("open"),
                ChatMessage::assistant("a2"),
                ChatMessage::user("round2-feedback"),
            ])
            .unwrap();
        assert_eq!(r3.content, "ok");
        let lines: Vec<String> = fs::read_to_string(&log_path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines.len(), 3);
        assert!(!lines[0].contains("resume"));
        assert!(lines[1].contains("resume"));
        assert!(!lines[2].contains("resume"));
        let _ = drain_codex_cleanup(Duration::from_secs(2));
    }
}
