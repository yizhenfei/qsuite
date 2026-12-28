//! Local control only. No business router, writer, recovery or worker listener
//! exists in the held state. A proof is single-use, scoped to a boot and action.
mod database;
mod guard;

use crate::{config::Config, storage_cli::with_read_only_database};
use argon2::password_hash::rand_core::{OsRng, RngCore};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use database::{Database, Seal};
use guard::Guard;
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{fs::InstanceLock, sqlite};
use qsuite_worker_proto::{PROTOCOL_VERSION, QSUITE_BUILD_ID};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    error::Error,
    fs::{self, File},
    io::{self, IsTerminal, Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{FileTypeExt, MetadataExt, PermissionsExt},
        net::UnixStream,
    },
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
    time::timeout,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const SOCKET: &str = "qsuited.control";
const TTL: Duration = Duration::from_secs(60);
const MAX_MESSAGE: u64 = 8192;

#[derive(Clone, Copy, PartialEq, Eq, clap::ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Activate,
    Finish,
    Drain,
}

#[derive(clap::Args, Serialize, Deserialize)]
pub struct Target {
    /// Boot identifier returned by this daemon's maintenance status
    #[arg(long)]
    instance_id: String,
    #[arg(long)]
    build_id: String,
    #[arg(skip)]
    proof: String,
}

#[derive(clap::Subcommand, Serialize, Deserialize)]
pub enum Command {
    /// Arm an offline, already initialized home before creating the container
    Prepare {
        #[arg(long)]
        build_id: String,
        /// Pinned before the first offline SQLite read by maintenance-handoff.py snapshot
        #[arg(long)]
        database_sha256: String,
    },
    /// Probe local dependencies. Pipe --issue-for output directly to the matching command
    Status {
        #[arg(long, value_enum)]
        issue_for: Option<Action>,
    },
    /// Start this held boot once. Read the status proof on stdin
    Activate(Target),
    /// Restore the original configuration after verifying business health. Read proof on stdin
    Finish(Target),
    /// Arm the next boot, close admission and gracefully stop. Read proof on stdin
    Drain(Target),
}

pub fn run(mut command: Command, args: crate::config::Args) -> Result<()> {
    let config = Config::load(args)?;
    let layout = &config.jobs.layout;
    match &mut command {
        Command::Prepare {
            build_id,
            database_sha256,
        } => {
            if build_id != QSUITE_BUILD_ID || !layout.db_path().is_file() {
                return Err("unexpected build or missing database".into());
            }
            let _lock =
                InstanceLock::acquire(layout, Utc::now(), env!("CARGO_PKG_VERSION"), config.bind)?;
            let mut guard = Guard::load(layout, config.maintenance, &config.loaded_sha256)?;
            if guard.seal.is_some() {
                return Err("cannot replace an existing handoff baseline".into());
            }
            let db = layout.db_path();
            let database = Database::capture(&db, database_sha256)?;
            let (versions, day) = dependencies(&config.jobs, &config.web_dir, None)?;
            guard.arm(Some(database.seal(&db)?))?;
            println!(
                "{}",
                json!({"armed":true,"original":guard.original,"seal":guard.seal,"build_id":QSUITE_BUILD_ID,"protocol_version":PROTOCOL_VERSION,"schemas":versions,"latest_trade_date":day})
            );
            return Ok(());
        }
        Command::Status { issue_for } => {
            if issue_for.is_some() && io::stdout().is_terminal() {
                return Err("pipe the proof directly to the requested operation".into());
            }
        }
        Command::Activate(target) | Command::Finish(target) | Command::Drain(target) => {
            let input: Value = serde_json::from_reader(io::stdin().take(MAX_MESSAGE))?;
            target.proof = input["proof"].as_str().ok_or("missing proof")?.to_owned();
        }
    }
    let mut stream = UnixStream::connect(layout.home_dir.join(SOCKET))?;
    let timeout = if matches!(
        command,
        Command::Status {
            issue_for: Some(Action::Activate)
        }
    ) {
        // Content hashing precedes proof issuance. Never grant extra time to consume a proof.
        3600
    } else {
        20
    };
    stream.set_read_timeout(Some(Duration::from_secs(timeout)))?;
    let reply = (|| -> Result<Value> {
        serde_json::to_writer(&mut stream, &command)?;
        stream.shutdown(Shutdown::Write)?;
        Ok(serde_json::from_reader(stream.take(MAX_MESSAGE))?)
    })()
    .map_err(|e| -> Box<dyn Error> {
        if matches!(command, Command::Status { .. }) {
            e
        } else {
            "maintenance outcome unknown, inspect this instance without retrying".into()
        }
    })?;
    if reply.get("error").is_some() {
        return Err("maintenance check or transition rejected".into());
    }
    writeln!(io::stdout(), "{reply}")?;
    Ok(())
}

fn nonce() -> Result<String> {
    let mut bytes = [0; 24];
    OsRng.try_fill_bytes(&mut bytes)?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn schemas(db: &mut rusqlite::Connection) -> Result<BTreeMap<&'static str, i64>> {
    let mut result = BTreeMap::new();
    for (name, migrations) in [
        ("jobs", qsuite_jobs::JOBS_MIGRATIONS),
        ("factor", qsuite_factor_service::FACTOR_MIGRATIONS),
        ("tasks", qsuite_storage::tasks::TASK_MIGRATIONS),
        ("backtest", qsuite_backtest_store::BACKTEST_MIGRATIONS),
    ] {
        let current = sqlite::validate_migrations(db, name, migrations)?;
        if current != migrations.len() as i64 {
            return Err(format!("{name} schema is not current").into());
        }
        result.insert(name, current);
    }
    db.query_row(
        "SELECT (SELECT task_id FROM tasks LIMIT 1), (SELECT task_id FROM jobs LIMIT 1),
                (SELECT task_id FROM gp_mining_runs LIMIT 1), (SELECT key FROM settings LIMIT 1)",
        [],
        |_| Ok(()),
    )?;
    Ok(result)
}

fn readable(path: &Path, executable: bool) -> Result<()> {
    if !path.is_file() {
        return Err("missing local dependency".into());
    }
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || (executable && meta.mode() & 0o111 == 0) {
        return Err("invalid local dependency".into());
    }
    file.read_exact(&mut [0])?;
    Ok(())
}

fn dependencies(
    jobs: &JobsConfig,
    web_dir: &Path,
    manager: Option<&JobManager>,
) -> Result<(BTreeMap<&'static str, i64>, String)> {
    let layout = &jobs.layout;
    let versions = if let Some(manager) = manager {
        schemas(&mut manager.db_pool().read())?
    } else {
        with_read_only_database(&layout.db_path(), &(&jobs.storage).into(), schemas)?
    };
    let manifest = qsuite_store::DataStore::new(layout.market_dir()).read_manifest()?;
    readable(&jobs.qworker_bin, true)?;
    readable(&web_dir.join("index.html"), false)?;
    if let Some(library) = &jobs.lightgbm_library_path {
        readable(library, false)?;
    }
    Ok((versions, manifest.latest_trade_date))
}

pub struct Control {
    listener: UnixListener,
    socket: fs::Metadata,
    jobs: JobsConfig,
    web_dir: PathBuf,
    instance_id: String,
    started_at: DateTime<Utc>,
    guard: Guard,
    loaded_sha256: String,
    proof: Option<(Action, String, Instant)>,
}

impl Drop for Control {
    fn drop(&mut self) {
        let path = self.jobs.layout.home_dir.join(SOCKET);
        if path
            .symlink_metadata()
            .is_ok_and(|m| m.dev() == self.socket.dev() && m.ino() == self.socket.ino())
        {
            let _ = fs::remove_file(path);
        }
    }
}

impl Control {
    /// InstanceLock must be held through listener teardown, including after SIGKILL recovery.
    pub fn open(config: &Config, started_at: DateTime<Utc>) -> Result<Option<Self>> {
        let layout = &config.jobs.layout;
        if !config.maintenance
            && std::env::var_os("QSUITE_LOCAL_CONTROL").as_deref() != Some("1".as_ref())
        {
            guard::require_absent(&layout.home_dir.join("qsuited.toml.normal"))?;
            return Ok(None);
        }
        let mut guard = Guard::load(layout, config.maintenance, &config.loaded_sha256)?;
        if config.maintenance {
            guard
                .seal
                .as_mut()
                .ok_or("offline database evidence required after drain")?
                .on_boot(&layout.db_path())?;
        }
        let path = layout.home_dir.join(SOCKET);
        if path
            .symlink_metadata()
            .is_ok_and(|m| m.file_type().is_socket())
        {
            fs::remove_file(&path)?;
        }
        let listener = UnixListener::bind(&path)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let socket = fs::symlink_metadata(&path)?;
        // This public identifier travels as a separate CLI value. Both clap
        // and argparse can interpret a leading '-' as another option.
        let mut instance_id = nonce()?;
        while instance_id.starts_with('-') {
            instance_id = nonce()?;
        }
        Ok(Some(Self {
            listener,
            socket,
            jobs: config.jobs.clone(),
            web_dir: config.web_dir.clone(),
            instance_id,
            started_at,
            guard,
            loaded_sha256: config.loaded_sha256.clone(),
            proof: None,
        }))
    }

    pub fn writer_guard(&self) -> Result<Guard> {
        self.guard.verify_held(&self.jobs.layout.db_path())?;
        Ok(self.guard.clone())
    }

    fn sealed_database(&self) -> Result<&Seal> {
        self.guard
            .seal
            .as_ref()
            .ok_or_else(|| "missing offline database evidence".into())
    }

    fn status(&mut self, manager: Option<&JobManager>) -> Result<Value> {
        self.guard.verify()?;
        let layout = &self.jobs.layout;
        let lock: Value = serde_json::from_reader(File::open(layout.lock_file())?)?;
        if lock["pid"] != std::process::id() || lock["started_at"] != json!(self.started_at) {
            return Err("instance lock changed".into());
        }
        if manager.is_none() {
            self.sealed_database()?.verify(&layout.db_path())?;
        }
        let checked = dependencies(&self.jobs, &self.web_dir, manager);
        if manager.is_none() {
            self.guard
                .seal
                .as_mut()
                .ok_or("missing database evidence")?
                .after_read(&layout.db_path())?;
        }
        let (versions, day) = checked?;
        Ok(json!({
            "state": if manager.is_some() {"active"} else {"held"},
            "armed": self.guard.armed(),
            "instance_id":self.instance_id, "started_at": self.started_at, "pid":std::process::id(),
            "build_id":QSUITE_BUILD_ID, "protocol_version":PROTOCOL_VERSION,
            "schemas":versions, "latest_trade_date":day,
            "database_sha256":self.guard.seal.as_ref().map(|s| &s.database_sha256),
            "original":self.guard.original, "loaded_sha256":self.loaded_sha256
        }))
    }

    fn handle(&mut self, command: Command, manager: Option<&JobManager>) -> Result<(Value, bool)> {
        let (action, target) = match command {
            Command::Status { issue_for } => {
                if issue_for.is_some() {
                    self.proof = None;
                }
                let mut status = self.status(manager)?;
                if issue_for == Some(Action::Activate) && manager.is_none() {
                    self.guard.verify()?;
                    self.sealed_database()?
                        .verify_contents(&self.jobs.layout.db_path())?;
                }
                if let Some(action) = issue_for {
                    let proof = nonce()?;
                    status["proof"] = json!(proof);
                    status["proof_expires_at_ms"] = json!((Utc::now() + TTL).timestamp_millis());
                    self.proof = Some((action, proof, Instant::now()));
                }
                return Ok((status, false));
            }
            Command::Activate(t) => (Action::Activate, t),
            Command::Finish(t) => (Action::Finish, t),
            Command::Drain(t) => (Action::Drain, t),
            Command::Prepare { .. } => return Err("prepare requires an offline home".into()),
        };
        let Some((expected, proof, when)) = self.proof.take() else {
            return Err("missing maintenance proof".into());
        };
        let mut status = self.status(manager)?;
        if expected != action
            || proof != target.proof
            || when.elapsed() >= TTL
            || self.instance_id != target.instance_id
            || target.build_id != QSUITE_BUILD_ID
        {
            return Err("stale maintenance proof or wrong instance".into());
        }
        match action {
            Action::Activate if manager.is_none() && self.guard.armed() => {
                status["state"] = json!("activating");
            }
            Action::Finish if manager.is_some() && self.guard.armed() => {
                self.guard.restore()?;
                status["armed"] = json!(false);
            }
            Action::Drain if manager.is_some() => {
                // The final HTTP response, worker settlement and WAL writes
                // can still be in flight. Only a stopped owner can seal them.
                self.guard.arm(None)?;
                status["armed"] = json!(true);
                status["state"] = json!("draining");
            }
            _ => return Err("invalid maintenance transition".into()),
        }
        Ok((status, action != Action::Finish))
    }

    pub async fn wait(&mut self, manager: Option<&JobManager>, on_drain: impl Fn()) -> Result<()> {
        loop {
            let (mut stream, _) = self.listener.accept().await?;
            if stream.peer_cred()?.uid() != self.socket.uid() {
                continue;
            }
            let mut buf = Vec::new();
            let mut input = (&mut stream).take(MAX_MESSAGE);
            if !matches!(
                timeout(Duration::from_secs(3), input.read_to_end(&mut buf)).await,
                Ok(Ok(_))
            ) || buf.len() as u64 >= MAX_MESSAGE
            {
                continue;
            }
            let result =
                tokio::task::block_in_place(|| self.handle(serde_json::from_slice(&buf)?, manager));
            let (reply, transition) = result.unwrap_or_else(|_| {
                tracing::warn!("local maintenance request rejected");
                (json!({"error":"rejected"}), false)
            });
            if transition && manager.is_some() {
                // Close admission before acknowledging the drain, even if the
                // caller disconnects while reading its receipt.
                on_drain();
            }
            let write = stream.write_all(&serde_json::to_vec(&reply)?).await;
            if transition && (manager.is_some() || write.is_ok()) {
                return Ok(());
            }
        }
    }
}
