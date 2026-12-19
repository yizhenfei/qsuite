use crate::{ChatMessage, CompletionResponse, LlmConfig, LlmError, LlmProvider, TokenUsage};
use serde_json::Value;
use std::{
    collections::HashMap,
    env, fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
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

fn disabled_features(binary: &Path) -> Vec<String> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, Vec<String>>>> = OnceLock::new();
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
    let mut cache = CACHE.get_or_init(Mutex::default).lock().unwrap();
    cache
        .entry(binary.to_owned())
        .or_insert_with(|| {
            let Ok(out) = capture(
                Command::new(binary).args(["features", "list"]),
                None,
                SHORT_TIMEOUT,
                None,
            ) else {
                return vec![];
            };
            if !out.status.success() {
                return vec![];
            }
            out.stdout
                .lines()
                .filter_map(|line| {
                    let cols: Vec<_> = line.split_whitespace().collect();
                    (cols.len() >= 3 && cols[1] != "removed" && FLAGS.contains(&cols[0]))
                        .then(|| cols[0].to_owned())
                })
                .collect()
        })
        .clone()
}

struct CodexSession {
    work_dir: TempDir,
    thread_id: String,
    system_prompt: String,
    synced_conversation: Vec<ChatMessage>,
    cumulative_usage: TokenUsage,
    binary: PathBuf,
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
        delete_thread(&self.binary, &self.thread_id);
    }
}

fn delete_thread(binary: &Path, thread_id: &str) {
    if !thread_id.is_empty()
        && let Ok(mut child) = Command::new(binary)
            .args(["delete", "--force", thread_id])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
    {
        let _ = wait(&mut child, SHORT_TIMEOUT, None);
    }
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
                delete_thread(&self.binary, &id);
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
