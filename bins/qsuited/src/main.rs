mod auth_cli;
mod config;
mod maintenance;
mod storage_cli;

use chrono::{NaiveDate, Utc};
use clap::Parser;
use config::{Args, Config};
use qsuite_jobs::{JobManager, maintenance::StorageMaintenanceWorker};
use qsuite_storage::fs::InstanceLock;
use qsuited::{auth::AuthService, http::build_router_with_auth};
use std::net::SocketAddr;
use std::{
    error::Error,
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::watch;
use tracing_subscriber::fmt::writer::{MakeWriterExt as _, OptionalWriter};

static DAEMON_LOG: OnceLock<DaemonFileLogger> = OnceLock::new();

struct DaemonFileLogger {
    dir: PathBuf,
    current: Mutex<Option<(NaiveDate, Arc<File>)>>,
}

impl DaemonFileLogger {
    fn writer(&self) -> io::Result<ArcFileWriter> {
        let mut current = self.current.lock().unwrap_or_else(|e| e.into_inner());
        let today = Utc::now().date_naive();
        if let Some((date, file)) = &*current
            && *date == today
        {
            return Ok(ArcFileWriter(Arc::clone(file)));
        }
        let file = Arc::new(open_daemon_log(&self.dir, today)?);
        *current = Some((today, Arc::clone(&file)));
        Ok(ArcFileWriter(file))
    }
}

struct ArcFileWriter(Arc<File>);
impl io::Write for ArcFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self.0).write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        (&*self.0).flush()
    }
}

fn main() -> ExitCode {
    init_tracing();
    let mut args = match Args::try_parse() {
        Ok(args) => args,
        Err(error) if !error.use_stderr() => error.exit(),
        Err(error) => {
            tracing::error!(%error, "qsuited: invalid command line");
            return ExitCode::from(error.exit_code() as u8);
        }
    };
    if let Some(command) = args.command.take() {
        return exit(match command {
            config::Command::Maintenance(command) => maintenance::run(command, args),
            config::Command::Storage(command) => storage_cli::run(command),
            config::Command::Auth(command) => auth_cli::run(command),
        });
    }
    exit((|| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        runtime.block_on(run(args))
    })())
}

fn exit(result: Result<(), Box<dyn Error>>) -> ExitCode {
    if let Err(error) = result {
        tracing::error!(%error, "qsuited failed");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run(args: Args) -> Result<(), Box<dyn Error>> {
    let started_at = Utc::now();
    let config = Config::load(args)?;
    config.jobs.layout.check_no_legacy_split_dbs()?;
    let _instance_lock = InstanceLock::acquire(
        &config.jobs.layout,
        started_at,
        env!("CARGO_PKG_VERSION"),
        config.bind,
    )?;
    let mut control = maintenance::Control::open(&config, started_at)?;
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let signal = async {
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = sigterm.recv() => Ok(()),
        }
    };
    tokio::pin!(signal);

    // Auth can create a key. JobManager opens a writer and recovers tasks in
    // its constructor. Keep both, and all network listeners, behind this gate.
    let writer_guard = if config.maintenance {
        let held = control
            .as_mut()
            .ok_or("missing local maintenance control")?;
        tracing::info!("qsuited holding for local maintenance verification");
        tokio::select! {
            biased;
            result = &mut signal => return Ok(result?),
            result = held.wait(None, || {}) => result?,
        }
        Some(held.writer_guard()?)
    } else {
        None
    };
    let managed = control.is_some();
    let bind = config.bind;
    let mut remote = None;
    let mut bound = None;
    if managed {
        bound = Some(tokio::net::TcpListener::bind(bind).await?);
        if let Some(addr) = config.jobs.worker_server.as_ref().and_then(|w| w.bind) {
            remote = Some(tokio::net::TcpListener::bind(addr).await?);
        }
    }
    let (manager, maintenance, web_dir, auth) = tokio::task::spawn_blocking(move || {
        if config.auth.is_none() && !bind.ip().is_loopback() {
            tracing::warn!(%bind, "listening on a non-loopback address without authentication");
        }
        let auth = match config.auth {
            Some(auth) => AuthService::from_config(auth, &config.jobs.layout.home_dir)?,
            None => AuthService::disabled(),
        };
        let storage = config.jobs.storage.clone();
        // Last check at the writer boundary, after binding and auth. The
        // operator retains exclusive custody through SQLite's pathname opens.
        if let Some(guard) = writer_guard {
            guard
                .verify_held(&config.jobs.layout.db_path())
                .map_err(|e| qsuite_jobs::JobsError::Invalid(e.to_string()))?;
        }
        let manager = JobManager::new(config.jobs)?;
        if manager.layout().daemon_file_log_enabled() {
            enable_daemon_log(&manager.layout().log_dir);
        }
        let maintenance = StorageMaintenanceWorker::new(manager.clone(), storage);
        Ok::<_, qsuite_jobs::JobsError>((manager, maintenance, config.web_dir, auth))
    })
    .await??;
    let listener = match bound {
        Some(listener) => listener,
        None => tokio::net::TcpListener::bind(bind).await?,
    };
    let address = listener.local_addr()?;
    if !managed {
        tokio::task::spawn_blocking({
            let manager = manager.clone();
            move || manager.recover_running_jobs()
        })
        .await??;
    }
    let (shutdown, receiver) = watch::channel(false);
    let (http_shutdown, mut server_shutdown) = watch::channel(false);
    let (ready, started) = tokio::sync::oneshot::channel();
    let mut scheduler = tokio::spawn({
        let manager = manager.clone();
        let receiver = receiver.clone();
        async move {
            if managed {
                manager
                    .run_recovered_scheduler(receiver, remote, ready)
                    .await
            } else {
                manager.run_scheduler(receiver).await
            }
        }
    });
    if managed && started.await.is_err() {
        scheduler.await??;
        return Err("scheduler exited before readiness".into());
    }
    let pricing = tokio::spawn({
        let manager = manager.clone();
        let receiver = receiver.clone();
        async move { manager.run_pricing_checker(receiver).await }
    });
    let mut maintenance = tokio::spawn(maintenance.run(receiver));

    tracing::info!(%address, "qsuited listening on {address}");
    let mut server = tokio::spawn({
        let manager = manager.clone();
        async move {
            let mut router = build_router_with_auth(manager, web_dir, auth);
            if managed {
                let stop = server_shutdown.clone();
                router = router.layer(axum::middleware::from_fn(
                    move |req, next: axum::middleware::Next| {
                        let closed = *stop.borrow();
                        async move {
                            if closed {
                                Err(axum::http::StatusCode::SERVICE_UNAVAILABLE)
                            } else {
                                Ok(next.run(req).await)
                            }
                        }
                    },
                ));
            }
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = server_shutdown.wait_for(|stopping| *stopping).await;
            })
            .await
        }
    });

    let mut server_result = None;
    let mut scheduler_result = None;
    let mut maintenance_result = None;
    let mut signal_result = Ok(());
    let mut control_result = Ok(());
    let drain = || {
        http_shutdown.send_replace(true);
        shutdown.send_replace(true);
        manager.begin_maintenance_drain();
    };
    tokio::select! {
        result = &mut server => server_result = Some(result),
        result = &mut scheduler => scheduler_result = Some(result),
        result = &mut maintenance => maintenance_result = Some(result),
        result = &mut signal => signal_result = result,
        result = async {
            match control.as_mut() {
                Some(control) => control.wait(Some(&manager), drain).await,
                None => std::future::pending().await,
            }
        } => control_result = result,
    }
    if managed && !*shutdown.borrow() {
        drain();
    } else if !managed {
        shutdown.send_replace(true);
    }
    tracing::info!(%address, "daemon draining background workers before shutdown");
    let scheduler_result = match scheduler_result {
        Some(result) => result,
        None => scheduler.await,
    };
    let pricing_result = pricing.await;
    let maintenance_result = match maintenance_result {
        Some(result) => result,
        None => maintenance.await,
    };
    http_shutdown.send_replace(true);
    tracing::info!(%address, "daemon shutting down HTTP server");
    let server_result = match server_result {
        Some(result) => result,
        None => server.await,
    };
    tokio::task::spawn_blocking(move || drop(manager)).await?;
    pricing_result?;
    maintenance_result??;
    signal_result?;
    control_result?;
    server_result??;
    scheduler_result??;
    Ok(())
}

fn init_tracing() {
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(
            io::stderr.and(|| {
                OptionalWriter::from(DAEMON_LOG.get().and_then(|logger| logger.writer().ok()))
            }),
        )
        .init();
}

fn enable_daemon_log(dir: &Path) {
    let logger = DAEMON_LOG.get_or_init(|| DaemonFileLogger {
        dir: dir.to_owned(),
        current: Mutex::new(None),
    });
    if let Err(error) = logger.writer() {
        tracing::warn!(path = %dir.display(), %error, "could not open daemon log file");
    }
}

fn open_daemon_log(dir: &Path, date: NaiveDate) -> io::Result<File> {
    let path = dir.join(format!("qsuited.log.{date}"));
    match fs::symlink_metadata(&path) {
        Ok(metadata) if !metadata.is_file() => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{} must be a regular file", path.display()),
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o640).custom_flags(libc::O_NOFOLLOW);
    }
    options.open(path)
}
