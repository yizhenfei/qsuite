use super::{CONFIG, Cluster, Server, mock_worker, respond, wait};
use qsuite_jobs::{CostPolicy, JobManager, JobStatus, SubmitMiningJobRequest};
use qsuite_storage::tasks::TaskCheckpoint;
use qsuite_worker_proto::{
    MasterToWorker,
    ws::{WebSocket, WsMessage},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::{
    net::TcpStream,
    time::{Duration, timeout},
};

fn cursor(m: &JobManager, id: i64) -> TaskCheckpoint {
    m.db_pool()
        .read()
        .query_row(
            "SELECT * FROM task_checkpoints WHERE task_id=?",
            [id],
            TaskCheckpoint::from_row,
        )
        .unwrap()
}

// One successful, fully settled wave. Leave the first request of wave two on the wire.
async fn second_wave(server: &Server) -> (Cluster, i64, TcpStream) {
    let c = Cluster::start_with(server, 0, |cfg| cfg.shutdown_grace_secs = 1).await;
    let id = c
        .manager
        .submit_mining_job(SubmitMiningJobRequest {
            mining_arena_id: 1,
            model_id: 1,
            title: None,
            extra_prompt: None,
            config_path: None,
            config_toml: Some(
                CONFIG
                    .replace("reasoning_effort = \"medium\"", "")
                    .replace("[eval]", "[eval]\nend_date = ''"),
            ),
            cost_policy: CostPolicy {
                max_cost_per_factor: None,
                max_total_cost: None,
                max_total_output_tokens: Some(40),
                window_secs: 3600,
            },
        })
        .unwrap()
        .id;
    for _ in 0..2 {
        respond(server.request().await.0, &["undefined_field"]).await;
    }
    let socket = server.request().await.0;
    let job = c.manager.store().get_job(id).unwrap();
    assert_eq!(
        (
            job.waves_completed,
            job.total_rounds,
            job.total_output_tokens
        ),
        (1, 2, 20)
    );
    let cp = cursor(&c.manager, id);
    assert_eq!(cp.commit_seq, 4);
    assert_eq!(
        serde_json::from_str::<Value>(&cp.cursor_json).unwrap(),
        json!({"run":job.current_run_id.unwrap(),"rounds":2,"waves":1})
    );
    assert_eq!(c.manager.mining_job_reconcile_summary(id).unwrap().1, 1);
    (c, id, socket)
}

// Hold a real dispatched batch after durable confirmation but before its first attempt.
async fn hold_batch(c: &Cluster, socket: TcpStream) -> WebSocket<TcpStream> {
    let mut worker = mock_worker(c).await;
    wait(|| c.manager.cluster_status().remote_capacity == 1).await;
    respond(socket, &["ts_ret(close, 1)"]).await;
    timeout(Duration::from_secs(30), async {
        loop {
            match worker.recv().await.unwrap() {
                WsMessage::Ping(p) => worker.send(WsMessage::Pong(p)).await.unwrap(),
                WsMessage::Binary(b) => {
                    if let MasterToWorker::Request { .. } = MasterToWorker::decode(&b).unwrap() {
                        break;
                    }
                }
                _ => panic!("worker disconnected before receiving the batch"),
            }
        }
    })
    .await
    .unwrap();
    worker
}

async fn check_no_more_calls(server: &Server) {
    assert!(
        timeout(Duration::from_millis(150), server.listener.accept())
            .await
            .is_err()
    );
}

async fn check_confirmed_restart(after_first_round: bool) {
    let server = Server::new(0).await;
    let (c, id, mut socket) = second_wave(&server).await;
    if after_first_round {
        respond(socket, &["undefined_field"]).await;
        socket = server.request().await.0;
    }
    let worker = hold_batch(&c, socket).await;
    let saved = cursor(&c.manager, id);
    let before = c.manager.store().get_job(id).unwrap();
    assert!(saved.snapshot_ref.is_some());
    assert_eq!(before.total_rounds, if after_first_round { 3 } else { 2 });
    assert_eq!(c.manager.mining_job_reconcile_summary(id).unwrap().1, 0);
    c.finish().await;
    drop(worker);
    let c = Cluster::start(&server, 1).await;
    if !after_first_round {
        let socket = server.request().await.0;
        // Only the next round may call the model. A replay of round one would still have 20.
        assert_eq!(
            c.manager.store().get_job(id).unwrap().total_output_tokens,
            30
        );
        respond(socket, &["undefined_field"]).await;
    }
    let job = c.terminal(id).await;
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(
        job.stop_reason.as_deref(),
        Some("total_output_tokens_exceeded")
    );
    assert_eq!(job.current_run_id, before.current_run_id);
    assert_eq!(
        (
            job.total_rounds,
            job.total_generated,
            job.total_output_tokens,
            job.total_cost
        ),
        (4, 4, 40, Decimal::from(5))
    );
    let cp = cursor(&c.manager, id);
    assert_eq!(cp.snapshot_ref, saved.snapshot_ref);
    assert_eq!(cp.commit_seq, 6);
    assert_eq!(
        serde_json::from_str::<Value>(&cp.cursor_json).unwrap(),
        json!({"run":job.current_run_id,"rounds":4,"waves":1})
    );
    let mut rows = c.manager.store().metrics(id, None, None, 10, 0).unwrap();
    rows.sort_by_key(|r| (r.wave_no, r.round_no));
    assert_eq!(
        rows.iter()
            .map(|r| (r.wave_no, r.round_no))
            .collect::<Vec<_>>(),
        [(1, 1), (1, 2), (2, 1), (2, 2)]
    );
    for row in rows {
        assert_eq!(
            (
                row.input_cache_hit_tokens,
                row.input_cache_miss_tokens,
                row.output_tokens
            ),
            (30, 25, 10)
        );
        assert_eq!(row.round_cost, Decimal::new(125, 2));
        assert_eq!(row.pricing_tier, "provider_reported");
    }
    let counts:(i64,i64,i64)=c.manager.db_pool().read().query_row(
        "SELECT COUNT(*),COUNT(DISTINCT run_id),
          (SELECT COUNT(*) FROM mining_messages m JOIN mining_requests r USING(run_id,round_no)
           WHERE r.task_id=?1 AND m.role='assistant' AND m.content=json_extract(r.response_json,'$.content'))
         FROM mining_requests WHERE task_id=?1 AND reconcile_status='confirmed'",
         [id],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(counts, (4, 2, 4));
    c.finish().await;
    check_no_more_calls(&server).await;
}

#[tokio::test]
async fn restart_before_first_settlement_reuses_the_confirmed_reply() {
    check_confirmed_restart(false).await;
}
#[tokio::test]
async fn restart_after_first_settlement_keeps_each_round_once() {
    check_confirmed_restart(true).await;
}

#[tokio::test]
async fn unconfirmed_second_wave_still_requires_reconciliation() {
    let server = Server::new(0).await;
    let (c, id, socket) = second_wave(&server).await;
    let saved = cursor(&c.manager, id);
    c.finish().await;
    drop(socket);
    let c = Cluster::start(&server, 1).await;
    let job = c.terminal(id).await;
    assert_eq!(job.status, JobStatus::Failed);
    assert!(
        job.error_message
            .unwrap()
            .contains("unconfirmed LLM request")
    );
    assert_eq!(c.manager.mining_job_reconcile_summary(id).unwrap().1, 1);
    assert_eq!(cursor(&c.manager, id), saved);
    assert_eq!(
        (job.total_rounds, job.total_output_tokens, job.total_cost),
        (2, 20, Decimal::new(25, 1))
    );
    c.finish().await;
    check_no_more_calls(&server).await;
}

#[tokio::test]
async fn cancelled_second_wave_stays_cancelled_on_restart() {
    let server = Server::new(0).await;
    let (c, id, socket) = second_wave(&server).await;
    let worker = hold_batch(&c, socket).await;
    let saved = cursor(&c.manager, id);
    c.manager.cancel_job(id).unwrap();
    drop(worker);
    assert_eq!(c.terminal(id).await.status, JobStatus::Cancelled);
    c.finish().await;
    let c = Cluster::start(&server, 1).await;
    let job = c.manager.store().get_job(id).unwrap();
    assert_eq!(job.status, JobStatus::Cancelled);
    assert_eq!(
        (job.total_rounds, job.total_output_tokens, job.total_cost),
        (2, 20, Decimal::new(25, 1))
    );
    assert_eq!(cursor(&c.manager, id), saved);
    c.finish().await;
    check_no_more_calls(&server).await;
}

#[tokio::test]
async fn legacy_mismatch_is_not_repaired_on_reopen() {
    let server = Server::new(0).await;
    let (c, id, socket) = second_wave(&server).await;
    let worker = hold_batch(&c, socket).await;
    let m = c.manager.clone();
    c.finish().await;
    drop(worker);
    m.db_pool().write_tx(|tx| tx.execute(
        "UPDATE task_checkpoints SET cursor_json=json_set(cursor_json,'$.run',NULL) WHERE task_id=?",[id])).unwrap();
    let old = cursor(&m, id);
    drop(m);
    let c = Cluster::start(&server, 1).await;
    let job = c.terminal(id).await;
    assert_eq!(job.status, JobStatus::Failed);
    assert!(
        job.error_message
            .unwrap()
            .contains("checkpoint does not match committed task inputs")
    );
    assert_eq!(cursor(&c.manager, id), old);
    assert_eq!(
        (job.total_rounds, job.total_output_tokens, job.total_cost),
        (2, 20, Decimal::new(25, 1))
    );
    c.finish().await;
    check_no_more_calls(&server).await;
}
