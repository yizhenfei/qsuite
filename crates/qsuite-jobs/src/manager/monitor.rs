#![allow(
    clippy::float_arithmetic,
    reason = "worker telemetry uses core seconds"
)]
use super::{Result, TaskManager, shutdown_requested};
use chrono::{DateTime, Utc};
use qsuite_storage::tasks::TaskStore;
use rusqlite::{Transaction, params};
use std::{collections::HashMap, time::Duration};
use tokio::sync::watch;
#[derive(Default)]
struct State {
    previous: HashMap<String, (u64, u64, i64)>,
    hour: String,
}
fn maintain(tx: &Transaction<'_>, now: &str, hour: &str) -> Result<()> {
    TaskStore::rollup_worker_metrics_1m_to_1h_in(tx, hour)?;
    TaskStore::cleanup_worker_metrics_in(tx, now)?;
    Ok(())
}
fn detect(tx: &Transaction<'_>, now: &str, signals: &[(&str, String, &str)]) -> Result<()> {
    tx.execute_batch("CREATE TEMP TABLE IF NOT EXISTS observed(kind TEXT,id TEXT,reason TEXT, PRIMARY KEY(kind,id,reason));DELETE FROM observed;")?;
    tx.execute("INSERT INTO observed SELECT 'task',task_id,'task_stalled' FROM tasks WHERE status='running' AND julianday(updated_at)<=julianday(?,'-15 minutes')",[now])?;
    for (kind, id, reason) in signals {
        tx.execute(
            "INSERT OR IGNORE INTO observed VALUES(?,?,?)",
            params![kind, id, reason],
        )?;
    }
    tx.execute("UPDATE system_alerts SET status='resolved',resolved_at=? WHERE status='active' AND alert_reason IN ('task_stalled','worker_offline','high_memory_pressure','request_repeated_failure') AND NOT EXISTS(SELECT 1 FROM observed WHERE kind=target_kind AND id=target_id AND reason=alert_reason)",[now])?;
    tx.execute("INSERT INTO system_alerts(target_kind,target_id,alert_reason,severity,status,first_seen_at,last_seen_at)
SELECT kind,id,reason,'warning','active',?1,?1 FROM observed WHERE true
ON CONFLICT(target_kind,target_id,alert_reason) WHERE status='active' DO UPDATE SET last_seen_at=excluded.last_seen_at,occurrence_count=occurrence_count+1",[now])?;
    Ok(())
}
impl TaskManager {
    pub(super) async fn monitor(self, mut stop: watch::Receiver<bool>) {
        let mut state = State::default();
        loop {
            let result = self
                .blocking(move |m| {
                    m.sample(Utc::now(), &mut state)?;
                    Ok(state)
                })
                .await;
            state = match result {
                Ok(s) => s,
                Err(_) => {
                    tracing::warn!("worker metrics sampling failed");
                    State::default()
                }
            };
            let delay = 60000 - Utc::now().timestamp_millis().rem_euclid(60000);
            tokio::select! {_=shutdown_requested(&mut stop)=>break,_=tokio::time::sleep(Duration::from_millis(delay as u64))=>{}}
        }
    }
    #[doc(hidden)]
    pub fn sample_worker_metrics_at(&self, at: DateTime<Utc>) -> Result<()> {
        self.sample(at, &mut State::default())
    }
    fn sample(&self, at: DateTime<Utc>, state: &mut State) -> Result<()> {
        let workers = self.cluster_status().workers;
        let now = at.to_rfc3339();
        let hour = at.format("%Y-%m-%dT%H:00:00Z").to_string();
        let bucket = at.format("%Y-%m-%dT%H:%M:00Z").to_string();
        let mut signals = Vec::new();
        let mut sums = {
            let mut obs = self.inner.cluster.observations.lock().unwrap();
            obs.offline
                .retain(|_, name| !workers.iter().any(|w| w.hello.name == *name));
            for id in obs.offline.keys() {
                signals.push(("worker", id.to_string(), "worker_offline"))
            }
            for id in obs.failures.drain() {
                signals.push(("task", id.to_string(), "request_repeated_failure"))
            }
            std::mem::take(&mut obs.completed)
        };
        let mut next = HashMap::new();
        self.db_pool().write_tx(|tx|->Result<()>{
if hour!=state.hour{maintain(tx,&now,&hour)?;}
for w in workers{
let t=w.telemetry;
let key=w.hello.session_id;
let id=w.worker_id.to_string();
let (hits,requests,pressure)=state.previous.get(&key).copied().unwrap_or_default();
let pressure=if t.memory_pressure{pressure+1}else{0};
if pressure>=3{signals.push(("worker",id.clone(),"high_memory_pressure"))}
let (wait,done)=sums.remove(&key).unwrap_or_default();
let secs=(at-w.connected_at).num_seconds().clamp(1,60);
let kind=match w.hello.kind{qsuite_worker_proto::WorkerKind::Local=>"local",qsuite_worker_proto::WorkerKind::Remote=>"remote"};
tx.execute("INSERT INTO worker_metrics(granularity,worker_id,bucket_utc,worker_kind,sample_secs,capacity_thread_secs,busy_thread_secs,remaining_core_secs_weighted,inflight_chunks_peak,memory_used_mb_peak,memory_limit_mb,cache_hits,cache_requests,memory_wait_ms,completed_core_secs)
VALUES('1m',?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14) ON CONFLICT DO NOTHING",params![id,bucket,kind,secs,t.effective_threads as i64*secs,t.busy_threads as i64*secs,t.remaining_core_secs*secs as f64,t.inflight_chunks,t.memory_used_mb,t.memory_safe_limit_mb,t.cache_hits.saturating_sub(hits),t.cache_requests.saturating_sub(requests),wait,done])?;
next.insert(key,(t.cache_hits,t.cache_requests,pressure));
}
detect(tx,&now,&signals)
})?;
        state.previous = next;
        state.hour = hour;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retention_and_alert_convergence() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        let tx = db.transaction().unwrap();
        tx.execute_batch(include_str!("../../../qsuite-storage/src/tasks/schema.sql"))
            .unwrap();
        tx.execute_batch("INSERT INTO worker_metrics VALUES('1m','1','2026-01-01T00:00:00Z','remote',60,120,30,120,1,40,100,1,2,3,4),('1m','1','2026-01-01T00:01:00Z','remote',60,60,30,60,2,30,100,2,4,5,6);
INSERT INTO tasks(kind,title,priority,status,created_at,enqueued_at,updated_at) VALUES('curation','x',2,'running','2026-01-01','2026-01-01','2026-01-01');").unwrap();
        let day = "2026-01-02T01:00:00Z";
        for _ in 0..2 {
            maintain(&tx, day, day).unwrap();
            detect(&tx, day, &[]).unwrap();
        }
        assert!(tx.prepare("SELECT 1 FROM worker_metrics WHERE granularity='1h' AND sample_secs=120 AND capacity_thread_secs=180 AND memory_used_mb_peak=40 AND cache_hits=3 AND completed_core_secs=10").unwrap().exists([]).unwrap());
        assert!(
            !tx.prepare("SELECT 1 FROM worker_metrics WHERE granularity='1m'")
                .unwrap()
                .exists([])
                .unwrap()
        );
        tx.execute("UPDATE tasks SET status='paused'", []).unwrap();
        let week = "2026-01-08T01:00:00Z";
        detect(&tx, week, &[]).unwrap();
        maintain(&tx, week, week).unwrap();
        assert!(
            !tx.prepare("SELECT 1 FROM worker_metrics")
                .unwrap()
                .exists([])
                .unwrap()
        );
        assert!(
            tx.prepare(
                "SELECT 1 FROM system_alerts WHERE status='resolved' AND occurrence_count=2"
            )
            .unwrap()
            .exists([])
            .unwrap()
        );
    }
}
