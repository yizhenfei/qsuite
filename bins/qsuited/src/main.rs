mod config;

use chrono::Utc;
use clap::Parser;
use config::{Args, Config};
use qsuite_jobs::JobManager;
use qsuite_storage::fs::InstanceLock;
use qsuited::http::build_router;
use std::{future::IntoFuture as _, process::ExitCode};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(error) = run(Args::parse()).await {
        eprintln!("qsuited: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let started_at = Utc::now();
    let (manager, _instance_lock, bind, web_dir) = tokio::task::spawn_blocking(move || {
        let config = Config::load(args)?;
        let instance_lock = InstanceLock::acquire(
            &config.jobs.layout,
            started_at,
            env!("CARGO_PKG_VERSION"),
            config.bind,
        )?;
        let manager = JobManager::new(config.jobs)?;
        Ok::<_, qsuite_jobs::JobsError>((manager, instance_lock, config.bind, config.web_dir))
    })
    .await??;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let signal = async {
        #[cfg(unix)]
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = sigterm.recv() => Ok(()),
        }
        #[cfg(not(unix))]
        tokio::signal::ctrl_c().await
    };

    tokio::task::spawn_blocking({
        let manager = manager.clone();
        move || manager.recover_running_jobs()
    })
    .await??;
    let (shutdown, receiver) = watch::channel(false);
    let mut server_shutdown = receiver.clone();
    let mut scheduler = tokio::spawn({
        let manager = manager.clone();
        let receiver = receiver.clone();
        async move { manager.run_scheduler(receiver).await }
    });
    let pricing = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_pricing_checker(receiver).await }
    });

    eprintln!("qsuited listening on {}", listener.local_addr()?);
    let server = axum::serve(listener, build_router(manager.clone(), web_dir))
        .with_graceful_shutdown(async move {
            let _ = server_shutdown.wait_for(|stopping| *stopping).await;
        })
        .into_future();
    tokio::pin!(server);

    let mut server_result = None;
    let mut scheduler_result = None;
    let mut signal_result = Ok(());
    tokio::select! {
        result = &mut server => server_result = Some(result),
        result = &mut scheduler => scheduler_result = Some(result),
        result = signal => signal_result = result,
    }
    shutdown.send_replace(true);
    let server_result = match server_result {
        Some(result) => result,
        None => server.await,
    };
    let scheduler_result = match scheduler_result {
        Some(result) => result,
        None => scheduler.await,
    };
    let pricing_result = pricing.await;
    tokio::task::spawn_blocking(move || drop(manager)).await?;
    pricing_result?;
    signal_result?;
    server_result?;
    scheduler_result??;
    Ok(())
}
