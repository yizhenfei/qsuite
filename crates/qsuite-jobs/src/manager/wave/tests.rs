use super::*;
use crate::ProviderPermitPool;
use qsuite_storage::{
    PathSource,
    tasks::{TaskPriority, TaskRecord, TaskStore},
};

struct Fixture {
    db: SqlitePool,
    ctrl: Arc<Control>,
    permits: ProviderPermitPool,
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
        let store = Store::open(&layout, &StorageSettings::default(), false).unwrap();
        let db = store.pool().clone();
        let id = db
            .write_tx(|tx| {
                let stamp = timestamp(Utc::now());
                let id = TaskStore::create_task_in(
                    tx,
                    TaskKind::Mining,
                    "model wait",
                    None,
                    TaskPriority::Normal,
                    None,
                    &stamp,
                )?;
                tx.execute(
                    "UPDATE tasks SET status='running',run_epoch=1,stage='生成候选',
                        progress_done=8,progress_total=50,progress_unit='轮' WHERE task_id=?",
                    [id],
                )?;
                Ok::<_, rusqlite::Error>(id)
            })
            .unwrap();
        let ctrl = Arc::new(Control::new(db.for_task(id, 1), id, 1, false));
        let permits = ProviderPermitPool::default();
        permits.resize("model", 2).unwrap();
        Self {
            db,
            ctrl,
            permits,
            dir,
        }
    }

    fn task(&self) -> TaskRecord {
        self.db
            .read()
            .query_row(
                "SELECT * FROM tasks WHERE task_id=?",
                [self.ctrl.task_id],
                TaskRecord::from_row,
            )
            .unwrap()
    }

    fn events(&self) -> Vec<Option<WaitReason>> {
        self.db
            .read()
            .prepare(
                "SELECT wait_reason FROM task_events
             WHERE task_id=? AND event_kind='wait' ORDER BY event_id",
            )
            .unwrap()
            .query_map([self.ctrl.task_id], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn guard(&self) -> qsuite_llm_client::client::RequestGuard {
        let (ctrl, permits) = (self.ctrl.clone(), self.permits.clone());
        let pending = Arc::new(Mutex::new(Some((7, 9, "digest".to_owned()))));
        Box::new(move || ctrl.request(&pending, permits.acquire("model")))
    }

    async fn request(&self) -> Box<dyn Send> {
        let guard = self.guard();
        tokio::task::spawn_blocking(guard).await.unwrap().unwrap()
    }

    async fn queue_request(
        &self,
    ) -> tokio::task::JoinHandle<std::result::Result<Box<dyn Send>, ClientError>> {
        let permits = self.permits.clone();
        let ctrl = self.ctrl.clone();
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let blocked = tokio::task::spawn_blocking(move || {
            ctrl.request(&PendingRequest::default(), async {
                ready.send(()).unwrap();
                permits.acquire("model").await
            })
        });
        waiting.await.unwrap();
        blocked
    }

    fn assert_clear(&self) {
        let task = self.task();
        assert_eq!((task.wait_reason, task.wait_started_at), (None, None));
        assert_eq!((task.progress_done, task.progress_total), (8, Some(50)));
        assert_eq!(task.stage.as_deref(), Some("生成候选"));
    }
}

#[tokio::test]
async fn http_send_failure_clears_each_attempt() {
    let f = Fixture::new();
    // Force a URI error inside send, after the HTTP client acquires its guard.
    let client = OpenAiCompatClient::with_api_key(
        LlmConfig {
            endpoint: "http://invalid host".into(),
            max_retries: 0,
            ..Default::default()
        },
        "test".into(),
    )
    .unwrap()
    .with_request_guard(f.guard());
    tokio::task::spawn_blocking(move || {
        for _ in 0..2 {
            assert!(matches!(
                client.complete("system", "prompt"),
                Err(ClientError::Http(_))
            ));
        }
    })
    .await
    .unwrap();
    f.assert_clear();
    assert_eq!(
        f.events(),
        [
            Some(WaitReason::Provider),
            Some(WaitReason::ProviderResponse),
            None
        ]
        .repeat(2)
    );
}

#[tokio::test]
async fn heartbeat_preserves_journal_progress_and_wait_start() {
    let f = Fixture::new();
    let response = f.request().await;
    let before = f.task();
    assert_eq!(before.wait_reason.as_deref(), Some("provider_response"));
    assert!(before.wait_started_at.is_some());
    let journal: (String, String) =
        f.db.read()
            .query_row(
                "SELECT reconcile_status,digest FROM mining_requests
         WHERE task_id=? AND run_id=7 AND round_no=9",
                [f.ctrl.task_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
    assert_eq!(journal, ("pending".to_owned(), "digest".to_owned()));
    f.db.write_tx(|tx| tx.execute("UPDATE tasks SET updated_at='2000-01-01T00:00:00Z'", []))
        .unwrap();
    f.ctrl.heartbeat().unwrap();
    let after = f.task();
    assert_ne!(after.updated_at, "2000-01-01T00:00:00Z");
    assert_eq!(before.wait_started_at, after.wait_started_at);
    assert_eq!((after.progress_done, after.progress_total), (8, Some(50)));
    drop(response);
    f.assert_clear();
    assert_eq!(
        f.events(),
        [
            Some(WaitReason::Provider),
            Some(WaitReason::ProviderResponse),
            None
        ]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cli_process_waits_until_success_or_cancellation() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let f = Fixture::new();
    let binary = f.dir.path().join("fake-model");
    fs::write(
        &binary,
        r#"#!/bin/sh
if [ "$1" = features ]; then exit 0; fi
cat > "$0.prompt"
if grep -q block "$0.prompt"; then
    touch "$0.waiting"
    exec sleep 10
fi
echo '{"type":"item.completed","item":{"type":"agent_message","text":"done"}}'
echo '{"type":"turn.completed"}'
"#,
    )
    .unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let client = CodexCliClient::from_config(LlmConfig {
        protocol: "codex_cli".into(),
        endpoint: binary.display().to_string(),
        model: "offline".into(),
        max_retries: 0,
        timeout_secs: 15,
        ..Default::default()
    })
    .unwrap()
    .with_request_guard(f.guard());
    *f.ctrl.abort.lock().unwrap() = Some(Box::new(client.cancel_handle()));
    let client = tokio::task::spawn_blocking(move || {
        assert_eq!(client.complete("system", "prompt").unwrap().content, "done");
        client
    })
    .await
    .unwrap();
    f.assert_clear();
    assert_eq!(
        f.events(),
        [
            Some(WaitReason::Provider),
            Some(WaitReason::ProviderResponse),
            None
        ]
    );
    let call = tokio::task::spawn_blocking(move || client.complete("system", "block"));
    tokio::time::timeout(Duration::from_secs(5), async {
        while !binary.with_extension("waiting").exists() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.task().wait_reason.as_deref(), Some("provider_response"));
    f.ctrl.cancel();
    assert!(matches!(call.await.unwrap(), Err(ClientError::Http(s)) if s.contains("cancel")));
    f.assert_clear();
}

#[tokio::test]
async fn waiting_for_quota_cancels_without_starting_a_request() {
    let f = Fixture::new();
    let slots = [
        f.permits.acquire("model").await.unwrap(),
        f.permits.acquire("model").await.unwrap(),
    ];
    let blocked = f.queue_request().await;
    assert_eq!(f.task().wait_reason.as_deref(), Some("provider"));
    f.ctrl.cancel();
    assert!(matches!(blocked.await.unwrap(), Err(ClientError::Http(_))));
    assert_eq!(f.events(), [Some(WaitReason::Provider), None]);
    f.assert_clear();
    drop(slots);
}

#[tokio::test]
async fn releasing_an_older_response_preserves_the_new_quota_wait() {
    let f = Fixture::new();
    f.permits.resize("model", 1).unwrap();
    let first = f.request().await;
    let blocked = f.queue_request().await;
    assert_eq!(f.task().wait_reason.as_deref(), Some("provider"));
    drop(first);
    let second = tokio::time::timeout(Duration::from_secs(5), blocked)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f.task().wait_reason.as_deref(), Some("provider_response"));
    drop(second);
    f.assert_clear();
    assert_eq!(
        f.events(),
        [
            Some(WaitReason::Provider),
            Some(WaitReason::ProviderResponse),
            Some(WaitReason::Provider),
            Some(WaitReason::ProviderResponse),
            None,
        ]
    );
}

#[tokio::test]
async fn cancellation_status_clears_the_response_before_guard_release() {
    let f = Fixture::new();
    let response = f.request().await;
    f.db.write_tx(|tx| {
        tx.execute(
            "UPDATE tasks SET status='cancelling' WHERE task_id=?",
            [f.ctrl.task_id],
        )
    })
    .unwrap();
    f.assert_clear();
    let events = f.events();
    drop(response);
    assert!(
        tokio::task::spawn_blocking(f.guard())
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(f.events(), events);
    f.assert_clear();
}

#[tokio::test]
async fn failed_permit_or_journal_write_releases_the_wait_and_permit() {
    let f = Fixture::new();
    let ctrl = f.ctrl.clone();
    let permits = f.permits.clone();
    let missing = tokio::task::spawn_blocking(move || {
        ctrl.request(&PendingRequest::default(), permits.acquire("missing"))
    })
    .await
    .unwrap();
    assert!(matches!(missing, Err(ClientError::Config(_))));
    f.assert_clear();
    f.db.write_tx(|tx| tx.execute_batch(
        "CREATE TRIGGER reject_request BEFORE INSERT ON mining_requests BEGIN SELECT RAISE(ABORT,'test journal failure'); END;"
    )).unwrap();
    let failed = tokio::task::spawn_blocking(f.guard()).await.unwrap();
    assert!(matches!(failed, Err(ClientError::Config(s)) if s.contains("test journal failure")));
    f.assert_clear();
    assert_eq!(f.events(), [Some(WaitReason::Provider), None].repeat(2));
    let _one = f.permits.acquire("model").await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), f.permits.acquire("model"))
            .await
            .unwrap()
            .is_ok()
    );
}

#[tokio::test]
async fn overlapping_requests_keep_the_newest_live_wait() {
    let f = Fixture::new();
    for oldest_first in [true, false] {
        let first = f.request().await;
        let second = f.request().await;
        let stamp = f.task().wait_started_at;
        let (early, late) = if oldest_first {
            (first, second)
        } else {
            (second, first)
        };
        drop(early);
        assert_eq!(f.task().wait_reason.as_deref(), Some("provider_response"));
        assert_eq!(f.task().wait_started_at, stamp);
        drop(late);
        f.assert_clear();
    }
}

#[tokio::test]
async fn stale_guard_cannot_release_replacement_wait_or_new_epoch() {
    let f = Fixture::new();
    for (reason, epoch) in [
        (WaitReason::Memory, 1),
        (WaitReason::ProviderResponse, 1),
        (WaitReason::ProviderResponse, 2),
    ] {
        let request = f.request().await;
        let stamp = if epoch == 2 {
            f.task().wait_started_at.unwrap()
        } else {
            "2000-01-01T00:00:00Z".into()
        };
        f.db.write_tx(|tx| tx.execute(
            "UPDATE tasks SET run_epoch=?1,wait_reason=?2,wait_started_at=?3,updated_at=?3 WHERE task_id=?4",
            params![epoch,reason,stamp,f.ctrl.task_id])).unwrap();
        drop(request);
        let task = f.task();
        assert_eq!(task.wait_reason.as_deref(), Some(reason.as_str()));
        assert_eq!(task.wait_started_at.as_deref(), Some(stamp.as_str()));
        f.db.write_tx(|tx| {
            tx.execute("UPDATE tasks SET wait_reason=NULL,wait_started_at=NULL", [])
        })
        .unwrap();
    }
    assert!(
        tokio::task::spawn_blocking(f.guard())
            .await
            .unwrap()
            .is_err()
    );
    f.assert_clear();
}

#[tokio::test]
async fn response_wait_spans_a_real_http_round_trip() {
    let f = Fixture::new();
    let accepted = Arc::new(tokio::sync::Notify::new());
    let finish = Arc::new(tokio::sync::Notify::new());
    let app = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post({
            let accepted = accepted.clone();
            let finish = finish.clone();
            move || async move {
                accepted.notify_one();
                finish.notified().await;
                axum::Json(json!({"choices":[{"message":{"content":"ok"}}]}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = OpenAiCompatClient::with_api_key(
        LlmConfig {
            endpoint: format!("http://{}/v1", listener.local_addr().unwrap()),
            max_retries: 0,
            timeout_secs: 10,
            ..Default::default()
        },
        "offline".into(),
    )
    .unwrap()
    .with_request_guard(f.guard());
    let http = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let request = tokio::task::spawn_blocking(move || client.complete("system", "prompt"));
    tokio::time::timeout(Duration::from_secs(5), accepted.notified())
        .await
        .unwrap();
    let row = f.task();
    assert_eq!(row.wait_reason.as_deref(), Some("provider_response"));
    assert!(row.wait_started_at.is_some());
    finish.notify_one();
    assert_eq!(request.await.unwrap().unwrap().content, "ok");
    f.assert_clear();
    assert_eq!(
        f.events(),
        [
            Some(WaitReason::Provider),
            Some(WaitReason::ProviderResponse),
            None
        ]
    );
    http.abort();
    assert!(http.await.unwrap_err().is_cancelled());
}
