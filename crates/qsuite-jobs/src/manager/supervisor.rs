use super::{JobsConfig, WaveExit, shutdown_requested, wait_deadline};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io,
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdout, Command},
    sync::{mpsc, watch},
    time::Instant,
};

#[derive(Clone)]
pub(super) struct WorkerSupervisor {
    tx: mpsc::UnboundedSender<Request>,
    next: Arc<AtomicU64>,
}

enum Request {
    Start(u64, Value, mpsc::UnboundedSender<Event>),
    Cancel(u64),
}

pub(super) enum Event {
    Started(u32),
    Log(String),
    Progress(Value),
    Finished(WaveExit),
}

struct Route {
    tx: mpsc::UnboundedSender<Event>,
    cancel_deadline: Option<Instant>,
}

struct Process {
    retiring: bool,
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    routes: HashMap<u64, Route>,
}

enum Message {
    WorkerReady,
    TaskProgress {
        task_id: u64,
        progress: Value,
    },
    TaskLog {
        task_id: u64,
        line: String,
    },
    TaskFinished {
        task_id: u64,
        exit_code: i32,
        interrupted: bool,
        stop_reason: Option<String>,
        error: Option<String>,
        error_kind: Option<String>,
    },
}

impl Message {
    fn parse(line: &str) -> Option<Self> {
        let mut value: Value = serde_json::from_str(line).ok()?;
        match value.get("event")?.as_str()? {
            "worker_ready" => Some(Self::WorkerReady),
            "study_seed_completed" | "study_combine_completed" => Some(Self::TaskProgress {
                task_id: value.get("task_id")?.as_u64()?,
                progress: value,
            }),
            "task_progress" => Some(Self::TaskProgress {
                task_id: value.get("task_id")?.as_u64()?,
                progress: value.get_mut("progress")?.take(),
            }),
            "task_log" => Some(Self::TaskLog {
                task_id: value.get("task_id")?.as_u64()?,
                line: value.get("line")?.as_str()?.to_owned(),
            }),
            "task_finished" => Some(Self::TaskFinished {
                task_id: value.get("task_id")?.as_u64()?,
                exit_code: i32::try_from(value.get("exit_code")?.as_i64()?).ok()?,
                interrupted: value.get("interrupted")?.as_bool()?,
                stop_reason: value
                    .get("stop_reason")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                error: value
                    .get("error")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                error_kind: value
                    .get("error_kind")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            }),
            _ => None,
        }
    }
}

#[cfg(any(test, all(target_os = "linux", target_env = "gnu")))]
fn configure_allocator(cmd: &mut Command, mut defined: impl FnMut(&str) -> bool) {
    for (key, value) in [
        ("MALLOC_MMAP_THRESHOLD_", "1048576"),
        ("MALLOC_ARENA_MAX", "4"),
        ("MALLOC_TRIM_THRESHOLD_", "131072"),
    ] {
        if !defined(key) {
            cmd.env(key, value);
        }
    }
}

#[cfg(test)]
#[test]
fn allocator_settings_only_fill_worker_defaults() {
    let mut cmd = Command::new("qworker");
    configure_allocator(&mut cmd, |key| key == "MALLOC_ARENA_MAX");
    let vars = cmd
        .as_std()
        .get_envs()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(vars.len(), 2);
    assert_eq!(
        vars[std::ffi::OsStr::new("MALLOC_MMAP_THRESHOLD_")],
        Some(std::ffi::OsStr::new("1048576"))
    );
    assert!(!vars.contains_key(std::ffi::OsStr::new("MALLOC_ARENA_MAX")));
}

impl Process {
    fn spawn(cfg: &JobsConfig) -> io::Result<Self> {
        let mut cmd = Command::new(&cfg.qworker_bin);
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        configure_allocator(&mut cmd, |key| std::env::var_os(key).is_some());
        let mut child = cmd
            .arg("--config")
            .arg(cfg.layout.config_path.as_ref().expect("validated path"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Ok(Self {
            retiring: false,
            child,
            lines,
            routes: HashMap::new(),
        })
    }
    async fn send(&mut self, command: Value) -> io::Result<()> {
        let mut bytes = serde_json::to_vec(&command)?;
        bytes.push(b'\n');
        self.child.stdin.as_mut().unwrap().write_all(&bytes).await
    }
    fn route(&mut self, message: Message) {
        let (id, event) = match message {
            Message::WorkerReady => return,
            Message::TaskProgress { task_id, progress } => (task_id, Event::Progress(progress)),
            Message::TaskLog { task_id, line } => (task_id, Event::Log(line)),
            Message::TaskFinished {
                task_id,
                exit_code,
                interrupted,
                stop_reason,
                error,
                error_kind,
            } => {
                if interrupted && stop_reason.as_deref() == Some("drain_requested") {
                    self.retiring = true;
                }
                if let Some(route) = self.routes.remove(&task_id) {
                    if let Some(line) = &error {
                        let _ = route.tx.send(Event::Log(line.clone()));
                    }
                    let _ = route.tx.send(Event::Finished(WaveExit {
                        code: exit_code,
                        interrupted,
                        stop_reason,
                        error_kind,
                        error,
                    }));
                }
                return;
            }
        };
        if let Some(route) = self.routes.get(&id) {
            let _ = route.tx.send(event);
        }
    }
    fn cancel_deadline(&self) -> Option<Instant> {
        if self.routes.values().any(|r| r.cancel_deadline.is_none()) {
            return None;
        }
        self.routes.values().filter_map(|r| r.cancel_deadline).max()
    }
}

impl WorkerSupervisor {
    pub(super) fn launch(
        cfg: JobsConfig,
        shutdown: watch::Receiver<bool>,
    ) -> (Self, tokio::task::JoinHandle<()>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(supervise(cfg, shutdown, rx));
        (
            Self {
                tx,
                next: Arc::new(AtomicU64::new(1)),
            },
            task,
        )
    }
    pub(super) fn start(&self, mut command: Value) -> (u64, mpsc::UnboundedReceiver<Event>) {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        command["task_id"] = id.into();
        let (tx, rx) = mpsc::unbounded_channel();
        let _ = self.tx.send(Request::Start(id, command, tx));
        (id, rx)
    }
    pub(super) fn cancel(&self, id: u64) {
        let _ = self.tx.send(Request::Cancel(id));
    }
}

async fn dispatch(
    cfg: &JobsConfig,
    process: &mut Option<Process>,
    request: Request,
) -> io::Result<()> {
    match request {
        Request::Start(id, command, tx) => {
            if process.is_none() {
                match Process::spawn(cfg) {
                    Ok(worker) => *process = Some(worker),
                    Err(error) => {
                        let _ = tx.send(Event::Log(format!("cannot start qworker: {error}")));
                        return Ok(());
                    }
                }
            }
            let worker = process.as_mut().unwrap();
            let _ = tx.send(Event::Started(worker.child.id().unwrap()));
            worker.routes.insert(
                id,
                Route {
                    tx,
                    cancel_deadline: None,
                },
            );
            worker.send(command).await
        }
        Request::Cancel(id) => {
            let Some(worker) = process else { return Ok(()) };
            let Some(route) = worker.routes.get_mut(&id) else {
                return Ok(());
            };
            if route.cancel_deadline.is_some() {
                return Ok(());
            }
            route.cancel_deadline =
                Some(Instant::now() + Duration::from_secs(cfg.cancel_grace_secs));
            worker.send(json!({"cmd":"cancel_task","task_id":id})).await
        }
    }
}

async fn supervise(
    cfg: JobsConfig,
    mut shutdown: watch::Receiver<bool>,
    mut requests: mpsc::UnboundedReceiver<Request>,
) {
    let mut process: Option<Process> = None;
    let mut drain = None;
    loop {
        let deadline = drain.or_else(|| process.as_ref().and_then(Process::cancel_deadline));
        tokio::select! {
            biased;
            _ = shutdown_requested(&mut shutdown), if drain.is_none() => {
                let Some(worker) = process.as_mut() else { return };
                let secs = cfg.shutdown_grace_secs;
                drain = Some(Instant::now() + Duration::from_secs(secs));
                let note = format!("[qsuited] daemon shutting down; waiting up to {secs}s for current round to finish");
                for route in worker.routes.values() {
                    let _ = route.tx.send(Event::Log(note.clone()));
                }
                if worker.send(json!({"cmd":"drain","grace_secs":secs})).await.is_ok() {
                    continue;
                }
            }
            _ = wait_deadline(deadline), if deadline.is_some() => {}
            line = async { process.as_mut().unwrap().lines.next_line().await }, if process.is_some() => {
                if let Ok(Some(line)) = line && let Some(message) = Message::parse(&line) {
                    let worker = process.as_mut().unwrap();
                    worker.route(message);
                    if !worker.retiring || !worker.routes.is_empty() || drain.is_some() {
                        continue;
                    }
                }
            }
            request = requests.recv(), if drain.is_none() && !process.as_ref().is_some_and(|worker| worker.retiring) => {
                let Some(request) = request else { return };
                if dispatch(&cfg, &mut process, request).await.is_ok() {
                    continue;
                }
            }
        }
        if let Some(mut worker) = process.take() {
            let end = drain.unwrap_or_else(Instant::now);
            if !matches!(
                tokio::time::timeout_at(end, worker.child.wait()).await,
                Ok(Ok(_))
            ) {
                let _ = worker.child.kill().await;
            }
            for route in worker.routes.into_values() {
                let _ = route.tx.send(Event::Log(
                    "[qsuited] qworker exited before task_finished".into(),
                ));
                let _ = route.tx.send(Event::Finished(WaveExit {
                    code: 3,
                    interrupted: true,
                    stop_reason: None,
                    error_kind: None,
                    error: None,
                }));
            }
        }
        if drain.is_some() {
            return;
        }
    }
}
