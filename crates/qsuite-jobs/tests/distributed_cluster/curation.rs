use super::{Cluster, JobManager, RemoteWorker, poll_background};
use qsuite_jobs::{TaskViewDto, sanitize_public_text};
use qsuite_storage::tasks::TaskStatus;
use qsuite_worker_proto::{ComputeResponse, ProtoError, WorkerToMaster, ws::*};
use std::panic::Location;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional},
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
};

#[track_caller]
pub(super) fn wait_for(
    m: &JobManager,
    id: i64,
    target: &'static str,
    condition: impl Fn(&TaskViewDto) -> bool,
) -> impl Future<Output = TaskViewDto> {
    let at = Location::caller();
    async move {
        let mut last = None;
        let result = poll_background(|| {
            let Ok(task) = m.task_view(id) else {
                return Some(Err("task_view failed"));
            };
            if !matches!(task.status, TaskStatus::Failed | TaskStatus::Cancelled)
                && condition(&task)
            {
                return Some(Ok(task));
            }
            let terminal = matches!(
                task.status,
                TaskStatus::Failed | TaskStatus::Cancelled | TaskStatus::Completed
            );
            last = Some(task);
            terminal.then_some(Err("unexpected terminal state"))
        })
        .await;
        let reason = match result {
            Ok(Ok(task)) => return task,
            Ok(Err(reason)) => reason,
            Err(_) => "timed out",
        };
        let state = last.as_ref().map(|t| {
            format!(
                "status={:?} stage={:?} wait={:?} progress={}/{} epoch={} version={}",
                t.status,
                t.stage.as_deref().map(sanitize_public_text),
                t.wait_reason.as_deref().map(sanitize_public_text),
                t.progress.done,
                t.progress
                    .total
                    .map_or_else(|| "?".into(), |n| n.to_string()),
                t.run_epoch,
                t.state_version
            )
        });
        panic!(
            "{at} task {id} waiting for {target}: {reason}, last={}",
            state.as_deref().unwrap_or("unavailable")
        );
    }
}

// Pass through the original upgrade (including authentication) and CAS traffic.
// Stop exactly at the HTTP boundary so neither side loses the first WS frame.
async fn forward_headers(from: &mut TcpStream, to: &mut TcpStream) -> Result<bool, ProtoError> {
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        if header.len() == 16384 {
            return Err(ProtoError::TooLarge);
        }
        header.push(from.read_u8().await?);
    }
    to.write_all(&header).await?;
    Ok(header.starts_with(b"GET /internal/v1/ws "))
}

#[derive(Debug, PartialEq, Eq)]
enum Inspection {
    Waiting,
    Held { worker_pid: u32 },
    Forwarded,
}

async fn relay(
    mut worker: TcpStream,
    addr: String,
    mut stop: watch::Receiver<bool>,
    inspection: watch::Sender<Inspection>,
) -> Result<(), ProtoError> {
    // add_expressions inserts close, -close, then to_raw_number(volume).
    const VOLUME_FACTOR: i64 = 3;
    let mut master = TcpStream::connect(addr).await?;
    worker.set_nodelay(true)?;
    master.set_nodelay(true)?;
    if !forward_headers(&mut worker, &mut master).await? {
        copy_bidirectional(&mut worker, &mut master).await?;
        return Ok(());
    }
    forward_headers(&mut master, &mut worker).await?;
    let mut worker = WebSocket::new(worker, WsRole::Server);
    let mut master = WebSocket::new(master, WsRole::Client);
    let mut pid = None;
    let mut pending = None;
    loop {
        tokio::select! {
            biased;
            changed = stop.changed(), if pending.is_some() => {
                changed.expect("scheduler stop signal");
                master.send(pending.take().unwrap()).await?;
                inspection.send_replace(Inspection::Forwarded);
            }
            msg = master.recv() => worker.send(msg?).await?,
            msg = worker.recv() => {
                let msg = msg?;
                // The single-item stream commits in order. Hold the volume result
                // behind the leading close factor, even if replies arrive reversed.
                // Other results, screening requests and heartbeats must keep flowing.
                if let WsMessage::Binary(bytes) = &msg {
                    match WorkerToMaster::decode(bytes)? {
                        WorkerToMaster::Hello(hello) => pid = Some(hello.pid),
                        WorkerToMaster::Response {
                            result: Ok(ComputeResponse::CurationInspected(out)), ..
                        } if out.items.len() == 1 && out.items[0].factor_id == VOLUME_FACTOR => {
                            let held = Inspection::Held { worker_pid: pid.expect("worker hello before response") };
                            assert_eq!(inspection.send_replace(held), Inspection::Waiting);
                            pending = Some(msg);
                            continue;
                        }
                        _ => {}
                    }
                }
                master.send(msg).await?;
            }
        }
    }
}

pub(super) async fn drain(
    mut cluster: Cluster,
    id: i64,
    total: usize,
) -> (RemoteWorker, RemoteWorker) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = std::mem::replace(
        &mut cluster.addr,
        listener.local_addr().unwrap().to_string(),
    );
    let stop = cluster.stop.subscribe();
    let (inspection, mut observed) = watch::channel(Inspection::Waiting);
    let mut sessions = JoinSet::new();
    let run = async {
        let children = tokio::join!(cluster.remote("bg-a", 2), cluster.remote("bg-b", 2));
        wait_for(
            &cluster.manager,
            id,
            "running stock evaluation with partial progress and a held reply",
            |t| {
                t.status == TaskStatus::Running
                    && t.stage.as_deref() == Some("评估股票域因子")
                    && (1..total as i64).contains(&t.progress.done)
                    && t.progress.total == Some(total as i64)
                    && matches!(*observed.borrow(), Inspection::Held { .. })
            },
        )
        .await;
        let workers = cluster.manager.cluster_status().workers;
        assert_eq!(workers.len(), 2);
        assert!(workers.iter().all(|w| w.active_jobs.is_empty()));
        let Inspection::Held { worker_pid } = *observed.borrow() else {
            panic!("inspection missing before drain");
        };
        assert!(
            workers
                .iter()
                .any(|w| { w.hello.pid == worker_pid && w.active_task_ids.contains(&id) })
        );
        // Wait for both the scheduler and the original frame under the same shutdown budget.
        cluster
            .finish_with(async {
                observed
                    .wait_for(|state| *state == Inspection::Forwarded)
                    .await
                    .unwrap();
            })
            .await;
        children
    };
    tokio::pin!(run);
    loop {
        tokio::select! {
            result = &mut run => {
                sessions.shutdown().await;
                return result;
            }
            connection = listener.accept() => {
                let (worker, _) = connection.unwrap();
                sessions.spawn(relay(worker, addr.clone(), stop.clone(), inspection.clone()));
            }
            Some(result) = sessions.join_next() => {
                let session = result.unwrap();
                if !*stop.borrow() {
                    session.expect("curation relay failed before drain");
                }
            }
        }
    }
}
