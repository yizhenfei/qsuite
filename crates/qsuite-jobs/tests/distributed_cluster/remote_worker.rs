use super::binary;
use std::{
    io,
    os::unix::process::ExitStatusExt,
    path::Path,
    process::ExitStatus,
    thread,
    time::{Duration, Instant},
};
use tokio::{
    process::{Child, Command},
    time::timeout,
};

const REAP_TIMEOUT: Duration = Duration::from_secs(5);

// The scheduler owns its local child only. These real processes reconnect
// after a remote disconnect, so each spawn needs its own owner through wait.
#[must_use]
pub(super) struct RemoteWorker {
    child: Child,
    kill_sent: bool,
}

impl RemoteWorker {
    pub(super) fn spawn(config: &Path) -> Self {
        let child = Command::new(binary())
            .arg("--config")
            .arg(config)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self {
            child,
            kill_sent: false,
        }
    }

    fn request_stop(&mut self) -> io::Result<()> {
        if self.child.try_wait()?.is_none() {
            self.child.start_kill()?;
            self.kill_sent = true;
        }
        Ok(())
    }

    fn check_exit(&self, status: ExitStatus) -> io::Result<()> {
        const SIGKILL: i32 = 9;
        if status.success() || (self.kill_sent && status.signal() == Some(SIGKILL)) {
            Ok(())
        } else {
            Err(io::Error::other(format!("unexpected exit {status}")))
        }
    }

    async fn stop_and_wait(&mut self) -> io::Result<()> {
        self.request_stop()?;
        let status = timeout(REAP_TIMEOUT, self.child.wait()).await??;
        self.check_exit(status)
    }

    pub(super) async fn stop(mut self) {
        let pid = self.child.id().unwrap();
        self.stop_and_wait()
            .await
            .unwrap_or_else(|err| panic!("failed to stop remote qworker {pid}: {err}"));
    }

    // A failed hello, cancelled future or panic may drop us on the only
    // runtime thread. Reap synchronously without scheduling more Tokio work.
    fn reap_on_drop(&mut self) -> io::Result<()> {
        let stop = self.request_stop();
        if stop.is_err() {
            // Retry a failed signal once, but still report the original error.
            self.request_stop()?;
        }
        let deadline = Instant::now() + REAP_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait()? {
                self.check_exit(status)?;
                return stop;
            }
            if Instant::now() >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            thread::sleep(Duration::from_millis(1));
        }
    }
}

impl Drop for RemoteWorker {
    fn drop(&mut self) {
        let Some(pid) = self.child.id() else { return };
        if let Err(err) = self.reap_on_drop() {
            if thread::panicking() {
                eprintln!("failed to reap remote qworker {pid} during unwinding: {err}");
            } else {
                panic!("failed to reap remote qworker {pid}: {err}");
            }
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn explicit_and_cancelled_stops_reap_their_own_workers() {
    let server = super::Server::new(0).await;
    let cluster = super::Cluster::start(&server, 0).await;
    let (a, b) = tokio::join!(cluster.remote("stop-a", 1), cluster.remote("stop-b", 1));
    let proc_dir = |worker: &RemoteWorker| {
        std::path::PathBuf::from(format!("/proc/{}", worker.child.id().unwrap()))
    };
    let first = proc_dir(&a);
    let second = proc_dir(&b);
    assert!(first.try_exists().unwrap() && second.try_exists().unwrap());

    let cancelled = b.stop();
    a.stop().await;
    assert!(!first.try_exists().unwrap());
    assert!(second.try_exists().unwrap());
    drop(cancelled);
    // A zombie still has a /proc entry. Check before the runtime gets another turn.
    assert!(!second.try_exists().unwrap());
    cluster.finish().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn already_failed_worker_is_reaped_and_reported() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("broken.toml");
    qsuite_storage::fs::atomic_write_str(&config, "[worker").unwrap();
    let mut worker = RemoteWorker::spawn(&config);
    let stat = format!("/proc/{}/stat", worker.child.id().unwrap());
    super::wait(|| std::fs::read_to_string(&stat).unwrap().contains(") Z ")).await;
    let err = worker.stop_and_wait().await.unwrap_err();
    assert!(err.to_string().contains("unexpected exit"), "{err}");
    assert!(!worker.kill_sent);
    assert_eq!(worker.child.try_wait().unwrap().unwrap().code(), Some(1));
    assert!(!Path::new(&stat).try_exists().unwrap());
}
