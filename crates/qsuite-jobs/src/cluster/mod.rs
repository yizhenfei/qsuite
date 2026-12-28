mod backend;
#[derive(Default)]
pub(crate) struct Observations {
    pub offline: HashMap<u64, String>,
    pub failures: HashSet<i64>,
    pub completed: HashMap<String, (u64, f64)>,
}
mod batch;
mod correlation;
pub(crate) mod market_lock;
mod observation;
mod scheduler;
mod server;
mod waits;
use crate::{JobsConfig, JobsError};
pub(crate) use backend::ClusterComputeBackend;
use chrono::{DateTime, Utc};
use qsuite_storage::sqlite::SqlitePool;
use scheduler::{ComputeScheduler, Load};
pub use scheduler::{SchedulerDemandSnapshot, SupplyForecast};

use qsuite_storage::config::{WorkerConfig, WorkerServerConfig};
use qsuite_worker_proto::{ws::WsMessage, *};
use rusqlite::{OptionalExtension as _, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    sync::{Notify, mpsc, oneshot, watch},
    task::JoinSet,
    time::timeout,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum WorkerState {
    Active,
    Draining,
}
#[derive(Clone, Debug, Serialize)]
pub struct WorkerNodeSnapshot {
    pub state_version: u64,
    pub worker_id: u64,
    pub hello: WorkerHello,
    pub peer_addr: SocketAddr,
    pub connected_at: DateTime<Utc>,
    pub state: WorkerState,
    pub active_batches: usize,
    pub telemetry: WorkerTelemetry,
    pub active_jobs: HashSet<i64>,
    pub active_task_ids: HashSet<i64>,
}
#[derive(Clone, Debug, Serialize)]
pub struct ClusterStatusSnapshot {
    pub workers: Vec<WorkerNodeSnapshot>,
    pub local_enabled: bool,
    pub remote_capacity: usize,
    pub worker_server_addr: Option<SocketAddr>,
}
type Reply = (Result<ComputeResponse, ComputeErrorWire>, ChunkExecStats);
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum WorkloadId {
    MiningJob(i64),
    BackgroundTask(i64),
    BacktestTask(i64),
    SeedRun(i64),
    FactorSetBuild(i64),
    CombineRun(i64),
    GruRun(i64),
    GpRun(i64),
    SegmentLgbmEval(i64, i64, i32),
    FactorEval(u64),
    StrategyCompile(u64),
}

// Local queue metadata only. Never encoded in the WebSocket frame.
type Outbound = (FrameTag, WsMessage);
struct FrameTag {
    id: u64,
    sampled: bool,
    // Study sends bypass the node lock at queue admission. Only sampled
    // requests need a local receipt for their send-return observation.
    receipt: Option<oneshot::Receiver<()>>,
}

impl FrameTag {
    fn control(id: u64) -> Self {
        Self {
            id,
            sampled: false,
            receipt: None,
        }
    }

    fn study_receipt(&mut self) -> Option<oneshot::Sender<()>> {
        self.sampled.then(|| {
            let (issue, receipt) = oneshot::channel();
            self.receipt = Some(receipt);
            issue
        })
    }
}

struct Pending {
    sampled: bool,
    cancel_requested: bool,
    load: Option<Load>,
    progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    workload: WorkloadId,
    reply: oneshot::Sender<Reply>,
}

impl Pending {
    fn cancelled(&self) -> bool {
        self.cancel_requested || self.reply.is_closed()
    }
}

// The nodes lock pins each worker's session, but the receiver can close without
// that lock. Sample once so work, host releases and worker status agree.
fn cancelled_requests(nodes: &BTreeMap<u64, Node>) -> HashSet<(u64, u64)> {
    let mut cancelled = HashSet::new();
    for (&worker, n) in nodes {
        for (&req, p) in &n.pending {
            if p.load.is_some() && p.cancelled() {
                cancelled.insert((worker, req));
            }
        }
    }
    cancelled
}

pub(super) const CONTROL_DRAIN_TAG: u64 = 1;

struct Node {
    state_version: u64,
    refilling: bool,
    manual: bool,
    drain_requested: bool,
    drain_flushed_at: Option<std::time::Instant>,
    drain_acknowledged: bool,
    control: mpsc::UnboundedSender<Outbound>,
    hello: WorkerHello,
    peer: SocketAddr,
    connected_at: DateTime<Utc>,
    state: WorkerState,
    telemetry: WorkerTelemetry,
    pending: HashMap<u64, Pending>,
    tx: mpsc::UnboundedSender<Outbound>,
}
impl Node {
    fn cancel_pending(&mut self, session: &str, req_id: u64) -> bool {
        if self.hello.session_id != session {
            return false;
        }
        let Some(p) = self.pending.get_mut(&req_id).filter(|p| p.load.is_some()) else {
            return false;
        };
        // Cancel may reach the writer before the queued request. Keep the load
        // until complete(), even while the receiver task is still being aborted.
        if !p.cancel_requested {
            p.cancel_requested = true;
            p.progress_tx = None;
            self.send(MasterToWorker::Cancel { req_id });
        }
        true
    }

    fn send(&self, msg: MasterToWorker) {
        self.send_tagged(0, msg);
    }
    fn send_tagged(&self, tag: u64, msg: MasterToWorker) {
        if let Ok(frame) = encode_frame(&msg, &[]) {
            let _ = self
                .control
                .send((FrameTag::control(tag), WsMessage::Binary(frame)));
        }
    }
    fn drain(&mut self, grace_secs: u64) {
        if self.active() || self.manual {
            self.state_version += 1;
        }
        self.manual = false;
        self.state = WorkerState::Draining;
        if !self.drain_requested {
            self.drain_requested = true;
            self.send_tagged(CONTROL_DRAIN_TAG, MasterToWorker::Drain { grace_secs });
        }
    }
    fn retire(&mut self, grace: u64) {
        if self.active() || self.manual {
            self.state_version += 1;
            self.manual = false;
            self.state = WorkerState::Draining;
            if self.pending.is_empty() {
                self.drain(grace);
            }
        }
    }
    fn complete(&mut self, id: u64, grace: u64) -> Option<Pending> {
        let pending = self.pending.remove(&id)?;
        if self.pending.is_empty() && !self.active() && !self.manual {
            self.drain(grace);
        }
        Some(pending)
    }
    fn remote(&self) -> bool {
        #[cfg(test)]
        scheduler::count_remote();
        self.hello.kind == WorkerKind::Remote
    }
    fn active(&self) -> bool {
        self.state == WorkerState::Active
    }
    fn usable(&self, local: bool) -> bool {
        self.active() && (local || self.remote())
    }
    fn effective_threads(&self) -> usize {
        #[cfg(test)]
        scheduler::count_effective_threads();
        match self.telemetry.effective_threads {
            0 => self.hello.compute_threads,
            n => n.min(self.hello.compute_threads),
        }
    }
}
fn dedup_workers(
    nodes: &BTreeMap<u64, Node>,
    local: bool,
    kind: ComputeKind,
) -> impl Fn(&Node) -> bool {
    let capable = move |node: &Node| {
        node.usable(local) && node.hello.capabilities.compute_kinds.contains(&kind)
    };
    let training = |node: &Node| {
        node.pending.values().any(|p| {
            matches!(
                p.workload,
                WorkloadId::CombineRun(_) | WorkloadId::GruRun(_)
            )
        })
    };
    let has_alternative = nodes.values().any(|n| capable(n) && !training(n));
    move |node| capable(node) && (!has_alternative || !training(node))
}

#[derive(Default)]
struct JobWorkers {
    batch: u64,
    ids: Vec<u64>,
}

pub(crate) struct WaveWorkers<'a> {
    cluster: &'a WorkerCluster,
    job: i64,
}

impl Drop for WaveWorkers<'_> {
    fn drop(&mut self) {
        self.cluster
            .last_job_workers
            .lock()
            .unwrap()
            .remove(&self.job);
    }
}

#[derive(Default, Serialize, Deserialize)]
struct WorkerRegistry {
    #[serde(default)]
    version: u64,
    #[serde(default)]
    next_id: u64,
    #[serde(default)]
    by_identity: BTreeMap<String, u64>,
}

const WORKER_REGISTRY_KEY: &str = "cluster_worker_registry";

impl WorkerRegistry {
    fn has_table(conn: &rusqlite::Connection, name: &str) -> rusqlite::Result<bool> {
        conn.prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1")?
            .exists([name])
    }

    fn load(pool: &SqlitePool) -> crate::Result<Self> {
        let conn = pool.read();
        let mut reg = if Self::has_table(&conn, "settings")? {
            let raw: Option<String> = conn
                .query_row(
                    "SELECT value_json FROM settings WHERE key=?1",
                    [WORKER_REGISTRY_KEY],
                    |row| row.get(0),
                )
                .optional()?;
            match raw {
                Some(text) => serde_json::from_str(&text).unwrap_or_default(),
                None => Self::default(),
            }
        } else {
            Self::default()
        };
        let max_metric_id: i64 = if Self::has_table(&conn, "worker_metrics")? {
            conn.query_row(
                "SELECT coalesce(max(CASE WHEN worker_id GLOB '[0-9]*' AND worker_id != '' THEN CAST(worker_id AS INTEGER) ELSE 0 END), 0) FROM worker_metrics",
                [],
                |row| row.get(0),
            )?
        } else {
            0
        };
        let max_seen = reg
            .by_identity
            .values()
            .copied()
            .max()
            .unwrap_or(0)
            .max(u64::try_from(max_metric_id).unwrap_or(0));
        reg.next_id = reg.next_id.max(max_seen + 1).max(1);
        Ok(reg)
    }

    fn persist(pool: &SqlitePool, version: u64, raw: &str) -> crate::Result<()> {
        pool.write_tx(|tx| {
            if !Self::has_table(tx, "settings")? {
                return Ok(());
            }
            let current: Option<String> = tx
                .query_row(
                    "SELECT value_json FROM settings WHERE key=?1",
                    [WORKER_REGISTRY_KEY],
                    |row| row.get(0),
                )
                .optional()?;
            let current_version = current
                .as_deref()
                .and_then(|s| serde_json::from_str::<Self>(s).ok())
                .map_or(0, |r| r.version);
            if current_version < version {
                tx.execute(
                    "INSERT INTO settings(key,value_json,updated_at)
                     VALUES(?1,?2,?3)
                     ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at",
                    params![WORKER_REGISTRY_KEY, raw, Utc::now().to_rfc3339()],
                )?;
            }
            Ok(())
        })
    }
}

pub(crate) struct ManifestPin {
    cluster: Arc<WorkerCluster>,
    manifest_id: String,
    shape: std::sync::OnceLock<correlation::MarketShape>,
}

impl ManifestPin {
    fn shape(&self) -> correlation::MarketShape {
        *self.shape.get_or_init(|| {
            let store = qsuite_store::DataStore::new(&self.cluster.root);
            store
                .open_snapshot(Some(self.manifest_id()))
                .and_then(|(_, bound)| bound.read_manifest())
                .map(|m| correlation::MarketShape {
                    latest: m.latest_trade_date().ok(),
                    securities: m.tables.security_info.map_or(0, |s| s.row_count as usize),
                })
                .unwrap_or_default()
        })
    }
    pub(crate) fn manifest_id(&self) -> &str {
        &self.manifest_id
    }
}

impl Drop for ManifestPin {
    fn drop(&mut self) {
        let mut pinned = self.cluster.pinned_manifests.lock().unwrap();
        if let Some(count) = pinned.get_mut(&self.manifest_id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                pinned.remove(&self.manifest_id);
            }
        }
    }
}

pub(crate) struct WorkerCluster {
    #[cfg(test)]
    pub(crate) scaling_time: Mutex<Option<std::time::Instant>>,
    scheduler: Mutex<ComputeScheduler>,
    market_pin_coord: Mutex<()>,
    pinned_manifests: Mutex<HashMap<String, usize>>,
    pub(crate) scale_wake: Notify,
    pub(crate) cloud_enabled: AtomicBool,
    cloud_capabilities: Mutex<Vec<WorkerCapabilities>>,
    local_failed: AtomicBool,
    starting: AtomicBool,
    pool: SqlitePool,
    cost_writer: Mutex<()>,
    retry_backoff_base: Mutex<Duration>,
    resource_wait_timeout: Mutex<Duration>,
    waiters: waits::Waiters,
    security_count_hint: Mutex<Option<(std::time::Instant, usize)>>,
    pub(crate) observations: Mutex<Observations>,
    last_job_workers: Mutex<HashMap<i64, JobWorkers>>,
    pub(super) screen_revisions: Mutex<HashMap<(u64, String, String, String), u64>>,
    nodes: Mutex<BTreeMap<u64, Node>>,
    registry: Mutex<WorkerRegistry>,
    seq: AtomicU64,
    local_enabled: AtomicBool,
    wake: Arc<Notify>,
    updates: watch::Sender<()>,
    local_addr: Mutex<Option<SocketAddr>>,
    remote_addr: Mutex<Option<SocketAddr>>,
    server: WorkerServerConfig,
    token: String,
    worker: Mutex<WorkerConfig>,
    stale_child: AtomicBool,
    lightgbm: Option<PathBuf>,
    local_capabilities: WorkerCapabilities,
    root: PathBuf,
    local_plugin_cache_dir: PathBuf,
    local_config_path: PathBuf,
    bin: PathBuf,
    grace: u64,
    child: tokio::sync::Mutex<JoinSet<std::io::Result<std::process::ExitStatus>>>,
    serving: AtomicBool,
    closing: watch::Sender<bool>,
}
impl WorkerCluster {
    pub(crate) fn new(
        cfg: &JobsConfig,
        pool: SqlitePool,
        wake: Arc<Notify>,
    ) -> crate::Result<Arc<Self>> {
        let server = cfg.worker_server.clone().unwrap_or_default();
        server.validate(
            cfg.layout
                .config_path
                .as_deref()
                .unwrap_or_else(|| std::path::Path::new("qsuited.toml")),
        )?;
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).map_err(|e| JobsError::External(e.to_string()))?;
        let token = secret.iter().fold(String::with_capacity(64), |mut s, b| {
            use std::fmt::Write;
            write!(&mut s, "{b:02x}").unwrap();
            s
        });
        let scheduler = ComputeScheduler::load(&pool)?;
        let registry = WorkerRegistry::load(&pool)?;
        Ok(Arc::new(Self {
            #[cfg(test)]
            scaling_time: Mutex::default(),
            scheduler: Mutex::new(scheduler),
            market_pin_coord: Mutex::default(),
            pinned_manifests: Mutex::default(),
            pool,
            cost_writer: Mutex::default(),
            retry_backoff_base: Mutex::new(Duration::from_secs(1)),
            resource_wait_timeout: Mutex::new(Duration::from_secs(
                cfg.worker.resource_wait_timeout_secs.max(1),
            )),
            waiters: Default::default(),
            security_count_hint: Mutex::default(),
            observations: Mutex::default(),
            scale_wake: Notify::new(),
            cloud_enabled: AtomicBool::new(
                cfg.autoscaler.aliyun.is_some()
                    && cfg.autoscaler.enabled
                    && cfg.autoscaler.max_instances > 0,
            ),
            cloud_capabilities: Mutex::new(
                cfg.autoscaler
                    .aliyun
                    .as_ref()
                    .map(|a| {
                        a.instance_types
                            .iter()
                            .map(|ty| crate::autoscaler::cloud_capabilities_for_instance(ty))
                            .collect()
                    })
                    .unwrap_or_default(),
            ),
            local_failed: AtomicBool::new(false),
            starting: AtomicBool::new(false),
            nodes: Mutex::default(),
            last_job_workers: Mutex::default(),
            screen_revisions: Mutex::default(),
            registry: Mutex::new(registry),
            seq: AtomicU64::new(1),
            local_enabled: AtomicBool::new(cfg.worker.local_enabled),
            wake,
            updates: watch::channel(()).0,
            server,
            worker: Mutex::new(cfg.worker),
            stale_child: AtomicBool::new(false),
            root: cfg.layout.market_dir(),
            local_plugin_cache_dir: cfg.layout.worker_plugins_cache_dir(),
            lightgbm: cfg.lightgbm_library_path.clone(),
            local_capabilities: WorkerCapabilities::probe(cfg.lightgbm_library_path.as_deref()),
            local_config_path: cfg.layout.local_worker_config_path(),
            bin: cfg.qworker_bin.clone(),
            grace: cfg.shutdown_grace_secs,
            token,
            local_addr: Mutex::default(),
            remote_addr: Mutex::default(),
            child: Default::default(),
            serving: AtomicBool::new(false),
            closing: watch::channel(false).0,
        }))
    }
    #[cfg(test)]
    pub(crate) fn is_serving(&self) -> bool {
        self.serving.load(Ordering::Acquire)
    }
    #[cfg(test)]
    pub(crate) fn register_test_remote_worker(&self, name: &str, peer: SocketAddr) -> u64 {
        let (tx, _rx) = mpsc::unbounded_channel();
        let (control, _ctrl_rx) = mpsc::unbounded_channel();
        self.register_node(Node {
            state_version: 1,
            control,
            manual: false,
            drain_requested: false,
            drain_flushed_at: None,
            drain_acknowledged: false,
            refilling: true,
            hello: WorkerHello {
                worker_id: name.into(),
                session_id: format!("sess-{name}"),
                memory_limit_mb: 768,
                capabilities: WorkerCapabilities::new(true),
                name: name.into(),
                kind: WorkerKind::Remote,
                build_id: QSUITE_BUILD_ID.into(),
                protocol_version: PROTOCOL_VERSION,
                pid: 1,
                cpu_cores: 64,
                compute_threads: 64,
                total_memory_mb: 262_144,
                field_cache_limit_mb: 128,
                dedup_cache_limit_mb: 128,
                cas_disk_limit_mb: 1024,
                combine_slots: 1,
                scratch_volume_id: None,
                scratch_total_bytes: 0,
                scratch_reserve_bytes: 0,
            },
            peer,
            connected_at: Utc::now(),
            state: WorkerState::Active,
            telemetry: Default::default(),
            pending: Default::default(),
            tx,
        })
        .0
    }
    #[cfg(test)]
    pub(crate) fn unregister_test_worker(&self, worker_id: u64) {
        self.nodes.lock().unwrap().remove(&worker_id);
    }
    pub(super) fn retry_backoff_base(&self) -> Duration {
        *self.retry_backoff_base.lock().unwrap()
    }
    pub(crate) fn resource_wait_timeout(&self) -> Duration {
        *self.resource_wait_timeout.lock().unwrap()
    }
    #[cfg(test)]
    pub(super) fn set_retry_backoff_base(&self, d: Duration) {
        *self.retry_backoff_base.lock().unwrap() = d;
    }
    #[cfg(test)]
    pub(super) fn set_resource_wait_timeout(&self, d: Duration) {
        *self.resource_wait_timeout.lock().unwrap() = d;
    }
    #[cfg(test)]
    pub(super) fn set_starvation_threshold(&self, d: Duration) {
        self.scheduler.lock().unwrap().starvation_threshold = d;
    }
    pub(super) fn security_count_hint(&self) -> usize {
        let now = std::time::Instant::now();
        {
            let cache = self.security_count_hint.lock().unwrap();
            if let Some((cached_at, count)) = cache.as_ref()
                && now.saturating_duration_since(*cached_at) < Duration::from_secs(5)
            {
                return *count;
            }
        }
        let store = qsuite_store::DataStore::new(&self.root);
        let count = store
            .read_manifest()
            .ok()
            .and_then(|manifest| manifest.tables.security_info)
            .map_or(0, |s| s.row_count as usize);
        *self.security_count_hint.lock().unwrap() = Some((now, count));
        count
    }
    pub(super) fn load_resource_wait_ms(
        &self,
        task_id: i64,
        run_epoch: i64,
        chunk_key: &str,
    ) -> u64 {
        self.pool
            .read()
            .query_row(
                "SELECT elapsed_wait_ms FROM task_resource_waits WHERE task_id=?1 AND run_epoch=?2 AND chunk_key=?3",
                params![task_id, run_epoch, chunk_key],
                |r| r.get::<_, i64>(0),
            )
            .optional()
            .ok()
            .flatten()
            .map_or(0, |v| v.max(0) as u64)
    }
    pub(super) fn save_resource_wait_ms(
        &self,
        task_id: i64,
        run_epoch: i64,
        chunk_key: &str,
        elapsed_ms: u64,
        reason: Option<&str>,
    ) {
        let now = crate::store::timestamp(Utc::now());
        if let Err(error) = self.pool.write_tx(|tx| -> qsuite_storage::Result<()> {
            tx.execute(
                "INSERT INTO task_resource_waits(task_id,run_epoch,chunk_key,elapsed_wait_ms,last_reason,updated_at)
                 SELECT ?1,?2,?3,?4,?5,?6
                 WHERE EXISTS(SELECT 1 FROM tasks WHERE task_id=?1 AND run_epoch=?2 AND status='running')
                 ON CONFLICT(task_id,run_epoch,chunk_key) DO UPDATE SET
                     elapsed_wait_ms=excluded.elapsed_wait_ms,
                     last_reason=excluded.last_reason,
                     updated_at=excluded.updated_at",
                params![task_id, run_epoch, chunk_key, elapsed_ms.min(i64::MAX as u64) as i64, reason, now],
            )?;
            Ok(())
        }) {
            tracing::debug!(%error, task_id, chunk_key, "skipping resource wait persistence");
        }
    }
    pub(super) fn clear_resource_wait(&self, task_id: i64, run_epoch: i64, chunk_key: &str) {
        let _ = self.pool.write_tx(|tx| -> qsuite_storage::Result<()> {
            tx.execute(
                "DELETE FROM task_resource_waits WHERE task_id=?1 AND run_epoch=?2 AND chunk_key=?3",
                params![task_id, run_epoch, chunk_key],
            )?;
            Ok(())
        });
    }
    pub(super) fn release_lease_by_req(&self, worker_id: u64, session_id: &str, req_id: u64) {
        let removed = {
            let mut s = self.scheduler.lock().unwrap();
            let before = s.leases.len();
            s.leases.retain(|_, l| {
                !(l.worker_id == worker_id && l.session_id == session_id && l.req_id == req_id)
            });
            s.leases.len() != before
        };
        if removed {
            self.updates.send_replace(());
        }
    }
    pub(super) fn release_worker_session(&self, worker_id: u64, session_id: &str) {
        let removed = {
            let mut s = self.scheduler.lock().unwrap();
            let before = s.leases.len();
            s.leases
                .retain(|_, l| !(l.worker_id == worker_id && l.session_id == session_id));
            s.leases.len() != before
        };
        if removed {
            self.updates.send_replace(());
        }
    }
    pub(super) fn resource_snapshot_summary(&self) -> String {
        let nodes = self.nodes.lock().unwrap();
        let local = self.local_enabled();
        let parts: Vec<String> = nodes
            .iter()
            .filter(|(_, n)| n.usable(local))
            .map(|(id, n)| {
                let t = &n.telemetry;
                format!(
                    "worker={id} mem={}MiB/{}MiB(res={}MiB) slots={}/{} scratch_avail={}B/total={}B(res={}B,ok={})",
                    t.memory_used_mb,
                    if t.memory_safe_limit_mb > 0 {
                        t.memory_safe_limit_mb.min(n.hello.memory_limit_mb)
                    } else {
                        n.hello.memory_limit_mb
                    },
                    t.memory_reserved_mb,
                    t.combine_slots_used,
                    n.hello.combine_slots.max(1),
                    t.scratch_available_bytes,
                    t.scratch_total_bytes.max(n.hello.scratch_total_bytes),
                    t.scratch_reserved_bytes,
                    t.scratch_probe_ok
                )
            })
            .collect();
        if parts.is_empty() {
            "no usable workers".into()
        } else {
            parts.join("; ")
        }
    }
    pub(crate) fn lock_market_pin_coord(&self) -> std::sync::MutexGuard<'_, ()> {
        self.market_pin_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }
    fn pin_manifest_coordinated(self: &Arc<Self>, manifest_id: String) -> ManifestPin {
        let normalized = manifest_id.to_ascii_lowercase();
        let mut pinned = self.pinned_manifests.lock().unwrap();
        *pinned.entry(normalized.clone()).or_insert(0) += 1;
        ManifestPin {
            cluster: self.clone(),
            manifest_id: normalized,
            shape: Default::default(),
        }
    }
    pub(crate) fn pin_manifest(self: &Arc<Self>, manifest_id: String) -> ManifestPin {
        let _coord = self.lock_market_pin_coord();
        self.pin_manifest_coordinated(manifest_id)
    }
    pub(crate) fn pin_current_manifest(
        self: &Arc<Self>,
    ) -> Result<Option<ManifestPin>, ProtoError> {
        // Strict lock order: market_pin_coord < market_file_lock < pinned_manifests.
        let _coord = self.lock_market_pin_coord();
        let store = qsuite_store::DataStore::new(&self.root);
        let pin = store
            .with_market_read_lock(|| {
                let id = store.current_manifest_id()?;
                Ok(id.map(|id| self.pin_manifest_coordinated(id)))
            })
            .map_err(|e| ProtoError::Storage(e.to_string()))?;
        Ok(pin)
    }
    pub(crate) fn active_pinned_manifests(&self) -> HashSet<String> {
        self.pinned_manifests
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }
    fn next_id(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }
    fn register_node(&self, mut node: Node) -> (u64, Option<(u64, String)>) {
        let kind = node.hello.kind;
        let identity = format!("{kind:?}:{}", node.hello.worker_id.trim());
        let mut nodes = self.nodes.lock().unwrap();
        if kind == WorkerKind::Local
            && (!self.local_enabled() || self.stale_child.load(Ordering::Acquire))
        {
            node.drain(self.grace);
        }
        let mut reg = self.registry.lock().unwrap();
        let (id, persisted) = match reg.by_identity.get(&identity).copied() {
            Some(existing) if !nodes.contains_key(&existing) => (existing, None),
            existing => {
                let id = reg.next_id.max(1);
                reg.next_id = id + 1;
                reg.version += 1;
                if existing.is_none_or(|prev| nodes.get(&prev).is_some_and(|n| !n.active())) {
                    reg.by_identity.insert(identity, id);
                }
                let raw = serde_json::to_string(&*reg).expect("serialize worker registry");
                (id, Some((reg.version, raw)))
            }
        };
        drop(reg);
        nodes.insert(id, node);
        (id, persisted)
    }
    fn persist_registry(&self, version: u64, raw: &str) {
        if let Err(error) = WorkerRegistry::persist(&self.pool, version, raw) {
            tracing::warn!(%error, "failed to persist worker identity registry");
        }
    }
    pub(crate) fn changed(&self) {
        self.scale_wake.notify_one();
        self.updates.send_replace(());
        self.wake.notify_one()
    }
    pub(crate) fn local_enabled(&self) -> bool {
        self.local_enabled.load(Ordering::Acquire)
    }
    #[cfg(test)]
    pub(crate) fn set_local_enabled(self: &Arc<Self>, enabled: bool) {
        let mut worker = *self.worker.lock().unwrap();
        worker.local_enabled = enabled;
        self.configure_local(worker);
    }
    pub(crate) fn configure_local(self: &Arc<Self>, worker: WorkerConfig) {
        let mut nodes = self.nodes.lock().unwrap();
        let mut current = self.worker.lock().unwrap();
        let rebuild = current.compute_threads != worker.compute_threads
            || current.memory_limit_mb != worker.memory_limit_mb
            || current.field_cache_mb != worker.field_cache_mb
            || current.dedup_panel_cache_mb != worker.dedup_panel_cache_mb
            || current.idle_timeout_secs != worker.idle_timeout_secs
            || current.max_combine_slots != worker.max_combine_slots
            || current.scratch_reserve_mb != worker.scratch_reserve_mb;
        let enabled = worker.local_enabled;
        *current = worker;
        self.local_failed.store(false, Ordering::Release);
        self.local_enabled.store(enabled, Ordering::Release);
        if rebuild || !enabled {
            self.stale_child.store(true, Ordering::Release);
            for node in nodes.values_mut().filter(|n| !n.remote()) {
                node.retire(self.grace);
            }
        }
        let restart = rebuild && nodes.values().any(|n| !n.remote());
        drop(current);
        drop(nodes);
        self.changed();
        if restart {
            self.respawn_if_stale();
        }
    }
    pub(crate) fn updates(&self) -> watch::Receiver<()> {
        self.updates.subscribe()
    }

    pub(crate) fn cloud_can_satisfy(&self, req: &ComputeRequest) -> bool {
        if !self.cloud_enabled.load(Ordering::Acquire) {
            return false;
        }
        let caps = self.cloud_capabilities.lock().unwrap();
        if caps.is_empty() {
            return WorkerCapabilities::new(true).supports(req);
        }
        caps.iter().any(|c| c.supports(req))
    }

    pub(super) fn clear_screen_revisions(&self, worker_id: u64) {
        self.screen_revisions
            .lock()
            .unwrap()
            .retain(|(id, _, _, _), _| *id != worker_id);
    }

    pub(crate) fn clear_offline_worker_names(&self, names: &HashSet<String>) {
        if names.is_empty() {
            return;
        }
        self.observations
            .lock()
            .unwrap()
            .offline
            .retain(|_, name| !names.contains(name));
    }

    pub(crate) fn drain_worker(&self, worker_id: u64) {
        let mut drained = false;
        if let Some(node) = self.nodes.lock().unwrap().get_mut(&worker_id)
            && node.remote()
            && (node.active() || node.manual || !node.drain_requested)
        {
            node.drain(self.grace);
            drained = true;
        }
        if drained {
            self.clear_screen_revisions(worker_id);
            self.changed();
        }
    }

    pub(crate) fn retire_worker(&self, worker_id: u64) {
        let mut retired = false;
        if let Some(node) = self.nodes.lock().unwrap().get_mut(&worker_id)
            && node.remote()
            && (node.active() || node.manual)
        {
            node.retire(self.grace);
            retired = true;
        }
        if retired {
            self.clear_screen_revisions(worker_id);
            self.changed();
        }
    }

    pub(crate) fn is_drain_complete(&self, worker_id: u64) -> bool {
        let grace = Duration::from_secs(self.grace.min(u32::MAX.into()));
        match self.nodes.lock().unwrap().get(&worker_id) {
            None => true,
            Some(node) => {
                node.drain_requested
                    && !node.active()
                    && (node.drain_acknowledged
                        || node
                            .drain_flushed_at
                            .is_some_and(|at| at.elapsed() >= grace))
            }
        }
    }

    pub(crate) fn manual_drain(&self, worker_id: u64, drain: bool) -> bool {
        self.control_worker(worker_id, None, None, drain).is_ok()
    }

    pub(crate) fn control_worker(
        &self,
        id: u64,
        session: Option<&str>,
        version: Option<u64>,
        drain: bool,
    ) -> crate::Result<WorkerNodeSnapshot> {
        let mut nodes = self.nodes.lock().unwrap();
        let n = nodes.get_mut(&id).ok_or(JobsError::NotFound("worker"))?;
        if session.is_some_and(|s| s != n.hello.session_id)
            || (!n.active() && !n.manual)
            || (!n.remote() && !self.local_enabled())
        {
            return Err(JobsError::Conflict("worker session unavailable".into()));
        }
        if n.manual != drain {
            if version.is_some_and(|v| v != n.state_version) {
                return Err(JobsError::Conflict("worker state changed".into()));
            }
            n.state_version += 1;
            n.manual = drain;
            if !drain {
                n.drain_requested = false;
                n.drain_flushed_at = None;
                n.drain_acknowledged = false;
            }
            n.state = if drain {
                WorkerState::Draining
            } else {
                WorkerState::Active
            };
            self.changed();
        }
        Ok(self
            .snapshot_locked(&nodes)
            .workers
            .into_iter()
            .find(|w| w.worker_id == id)
            .unwrap())
    }

    pub(crate) fn release_worker(
        &self,
        id: u64,
        session: &str,
        version: Option<u64>,
        persist: impl FnOnce(&[WorkerNodeSnapshot]) -> crate::Result<()>,
    ) -> crate::Result<()> {
        let mut nodes = self.nodes.lock().unwrap();
        let n = nodes.get(&id).ok_or(JobsError::NotFound("worker"))?;
        if !n.remote()
            || n.hello.session_id != session
            || (!n.active() && !n.manual)
            || version.is_some_and(|v| v != n.state_version)
        {
            return Err(JobsError::Conflict("worker session unavailable".into()));
        }
        persist(&self.snapshot_locked(&nodes).workers)?;
        nodes.get_mut(&id).unwrap().retire(self.grace);
        self.changed();
        Ok(())
    }
    fn drain_local(&self) {
        for n in self
            .nodes
            .lock()
            .unwrap()
            .values_mut()
            .filter(|n| !n.remote() && (n.active() || n.manual))
        {
            n.drain(self.grace)
        }
    }
    fn remote_capacity(nodes: &BTreeMap<u64, Node>) -> usize {
        nodes
            .values()
            .filter(|w| w.remote() && w.active())
            .fold(0usize, |total, n| {
                total.saturating_add((n.hello.compute_threads / 4).max(1))
            })
    }
    pub(crate) fn track_wave(&self, job: i64) -> WaveWorkers<'_> {
        self.last_job_workers
            .lock()
            .unwrap()
            .insert(job, JobWorkers::default());
        WaveWorkers { cluster: self, job }
    }

    pub(crate) fn active_workers(&self, job: i64) -> Vec<String> {
        let nodes = self.nodes.lock().unwrap();
        let mut names: Vec<_> = nodes
            .values()
            .filter(|node| {
                node.pending.values().any(|p| {
                    p.load.is_some() && !p.cancelled() && p.workload == WorkloadId::MiningJob(job)
                })
            })
            .map(|node| node.hello.name.clone())
            .collect();
        if names.is_empty()
            && let Some(last) = self.last_job_workers.lock().unwrap().get(&job)
        {
            names.extend(
                last.ids
                    .iter()
                    .filter_map(|id| nodes.get(id))
                    .map(|node| node.hello.name.clone()),
            );
        }
        names.sort_unstable();
        names.dedup();
        names
    }

    pub(crate) fn snapshot(&self) -> ClusterStatusSnapshot {
        let nodes = self.nodes.lock().unwrap();
        self.snapshot_locked(&nodes)
    }
    fn snapshot_locked(&self, nodes: &BTreeMap<u64, Node>) -> ClusterStatusSnapshot {
        self.worker_status(nodes, &cancelled_requests(nodes))
    }
    fn worker_status(
        &self,
        nodes: &BTreeMap<u64, Node>,
        cancelled: &HashSet<(u64, u64)>,
    ) -> ClusterStatusSnapshot {
        let mut workers: BTreeMap<_, _> = nodes
            .iter()
            .map(|(&id, n)| {
                let mut active_batches = 0;
                let mut active_jobs = HashSet::new();
                let mut active_task_ids = HashSet::new();
                for (&req, p) in &n.pending {
                    if p.load.is_none() || cancelled.contains(&(id, req)) {
                        continue;
                    }
                    active_batches += 1;
                    if let WorkloadId::MiningJob(job) = p.workload {
                        active_jobs.insert(job);
                    }
                    active_task_ids.extend(p.workload.task_id());
                }
                (
                    id,
                    WorkerNodeSnapshot {
                        worker_id: id,
                        state_version: n.state_version,
                        hello: n.hello.clone(),
                        peer_addr: n.peer,
                        connected_at: n.connected_at,
                        state: n.state,
                        active_batches,
                        telemetry: n.telemetry.clone(),
                        active_jobs,
                        active_task_ids,
                    },
                )
            })
            .collect();
        let in_flight: HashSet<_> = workers
            .values()
            .flat_map(|w| w.active_jobs.iter().copied())
            .collect();
        for (&job, last) in self.last_job_workers.lock().unwrap().iter() {
            if !in_flight.contains(&job) {
                for id in &last.ids {
                    if let Some(worker) = workers.get_mut(id) {
                        worker.active_jobs.insert(job);
                    }
                }
            }
        }
        let remote_capacity = Self::remote_capacity(nodes);
        ClusterStatusSnapshot {
            workers: workers.into_values().collect(),
            remote_capacity,
            local_enabled: self.local_enabled(),
            worker_server_addr: *self.remote_addr.lock().unwrap(),
        }
    }
    pub(crate) async fn shutdown(&self) {
        let was_enabled = self.local_enabled.swap(false, Ordering::AcqRel);
        self.serving.store(false, Ordering::Release);
        self.drain_local();
        self.changed();
        let mut child = self.child.lock().await;
        if timeout(Duration::from_secs(self.grace), child.join_next())
            .await
            .is_err()
        {
            child.shutdown().await;
        }
        let _ = std::fs::remove_file(&self.local_config_path);
        self.closing.send_replace(true);
        self.nodes.lock().unwrap().clear();
        *self.local_addr.lock().unwrap() = None;
        *self.remote_addr.lock().unwrap() = None;
        self.local_enabled.store(was_enabled, Ordering::Release);
        self.changed()
    }
    fn spawn(&self) -> Result<Child, ProtoError> {
        let addr = self
            .local_addr
            .lock()
            .unwrap()
            .ok_or_else(|| ProtoError::Config("local worker listener unavailable".into()))?;
        let path = &self.local_config_path;
        #[derive(Serialize)]
        struct LocalLightgbm<'a> {
            library_path: &'a std::path::Path,
        }
        #[derive(Serialize)]
        struct LocalNode<'a> {
            master: SocketAddr,
            auth_token: &'a str,
            kind: &'static str,
        }
        #[derive(Serialize)]
        struct LocalMarket<'a> {
            dir: &'a std::path::Path,
        }
        let worker = {
            let current = self.worker.lock().unwrap();
            self.stale_child.store(false, Ordering::Release);
            *current
        };
        #[derive(Serialize)]
        struct LocalWorkerSettings<'a> {
            #[serde(flatten)]
            base: WorkerConfig,
            plugin_cache_dir: &'a std::path::Path,
        }
        #[derive(Serialize)]
        struct LocalConfigWithPluginCache<'a> {
            node: LocalNode<'a>,
            market: LocalMarket<'a>,
            worker: LocalWorkerSettings<'a>,
            lightgbm: Option<LocalLightgbm<'a>>,
        }
        let settings = toml::to_string(&LocalConfigWithPluginCache {
            node: LocalNode {
                master: addr,
                auth_token: &self.token,
                kind: "local",
            },
            market: LocalMarket { dir: &self.root },
            worker: LocalWorkerSettings {
                base: worker,
                plugin_cache_dir: &self.local_plugin_cache_dir,
            },
            lightgbm: self
                .lightgbm
                .as_deref()
                .map(|library_path| LocalLightgbm { library_path }),
        })
        .map_err(|_| ProtoError::Config("invalid local worker configuration".into()))?;
        qsuite_storage::fs::ensure_dir(path.parent().unwrap(), 0o700)
            .map_err(std::io::Error::other)?;
        qsuite_storage::fs::atomic_write_str(path, &settings).map_err(std::io::Error::other)?;
        let mut cmd = Command::new(&self.bin);
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        configure_allocator(&mut cmd, |key| std::env::var_os(key).is_some());
        configure_gru_threads(&mut cmd, |key| std::env::var_os(key).is_some());
        Ok(cmd
            .arg("--config")
            .arg(path)
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()?)
    }

    pub(crate) fn find_compile_provider(
        &self,
        target_abi: &WorkerTargetAbi,
        sdk_fp: &str,
    ) -> Option<u64> {
        let local = self.local_enabled();
        let nodes = self.nodes.lock().unwrap();
        nodes
            .iter()
            .filter(|(_, n)| {
                n.usable(local)
                    && n.remote()
                    && n.hello.protocol_version == PROTOCOL_VERSION
                    && n.hello.capabilities.supports_strategy_compile
                    && n.hello
                        .capabilities
                        .compute_kinds
                        .contains(&ComputeKind::CompileStrategy)
                    && n.hello.capabilities.target_abi == *target_abi
                    && n.hello.capabilities.strategy_sdk_fingerprint.as_deref() == Some(sdk_fp)
                    && self
                        .server
                        .authorized_build_workers
                        .iter()
                        .any(|id| id.trim() == n.hello.worker_id.trim())
            })
            .min_by_key(|(_, n)| n.pending.len())
            .map(|(&id, _)| id)
    }

    pub(crate) fn has_warm_plugin_for_abi(
        &self,
        target_abi: &WorkerTargetAbi,
        plugin_sha256: &str,
        requires_lightgbm: bool,
    ) -> bool {
        let normalized = plugin_sha256.to_ascii_lowercase();
        let local = self.local_enabled();
        self.nodes.lock().unwrap().values().any(|n| {
            n.usable(local)
                && n.hello
                    .capabilities
                    .compute_kinds
                    .contains(&ComputeKind::RunBacktest)
                && n.hello.capabilities.target_abi == *target_abi
                && (!requires_lightgbm || n.hello.capabilities.lightgbm_available)
                && n.telemetry
                    .cached_plugins
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(&normalized))
        })
    }

    pub(crate) fn select_backtest_target_abi(
        &self,
        source_sha256: &str,
        compiler: &qsuite_strategy_compiler::StrategyCompiler,
        requires_lightgbm: bool,
        excluded_abis: &HashSet<WorkerTargetAbi>,
    ) -> crate::Result<WorkerTargetAbi> {
        let host = WorkerTargetAbi::current();
        let sdk_fp = qsuite_worker_proto::strategy_sdk_fingerprint();
        let local = self.local_enabled();
        let online_abis: Vec<WorkerTargetAbi> = {
            let nodes = self.nodes.lock().unwrap();
            let mut abis = Vec::new();
            for n in nodes.values() {
                if n.usable(local)
                    && n.hello
                        .capabilities
                        .compute_kinds
                        .contains(&ComputeKind::RunBacktest)
                    && (!requires_lightgbm || n.hello.capabilities.lightgbm_available)
                    && !excluded_abis.contains(&n.hello.capabilities.target_abi)
                    && !abis.contains(&n.hello.capabilities.target_abi)
                {
                    abis.push(n.hello.capabilities.target_abi.clone());
                }
            }
            abis
        };
        // 1. Prefer an online eligible ABI that already has a cached plugin artifact.
        if online_abis.contains(&host) && compiler.has_cached_plugin_for(&host, source_sha256) {
            return Ok(host);
        }
        if let Some(abi) = online_abis
            .iter()
            .find(|abi| compiler.has_cached_plugin_for(abi, source_sha256))
        {
            return Ok(abi.clone());
        }
        // 2. Next prefer local/online host ABI (compiled locally on host).
        if !excluded_abis.contains(&host) && (local || online_abis.contains(&host)) {
            return Ok(host);
        }
        // 3. If cloud autoscaler is enabled, consider its target ABIs (preferring cached artifacts).
        let cloud_abis: Vec<WorkerTargetAbi> = if self.cloud_enabled.load(Ordering::Acquire) {
            self.cloud_capabilities
                .lock()
                .unwrap()
                .iter()
                .filter(|c| {
                    c.compute_kinds.contains(&ComputeKind::RunBacktest)
                        && (!requires_lightgbm || c.lightgbm_available)
                        && !excluded_abis.contains(&c.target_abi)
                })
                .map(|c| c.target_abi.clone())
                .collect()
        } else {
            Vec::new()
        };
        if let Some(abi) = cloud_abis
            .iter()
            .find(|abi| compiler.has_cached_plugin_for(abi, source_sha256))
        {
            return Ok(abi.clone());
        }
        // 4. Prefer an online foreign ABI with an authorized compile provider.
        if let Some(abi) = online_abis
            .iter()
            .find(|abi| self.find_compile_provider(abi, &sdk_fp).is_some())
        {
            return Ok(abi.clone());
        }
        // 5. Otherwise check cloud target ABI with authorized compile provider (or fail explicitly).
        if let Some(abi) = cloud_abis
            .iter()
            .find(|abi| abi.is_host() || self.find_compile_provider(abi, &sdk_fp).is_some())
        {
            return Ok(abi.clone());
        }
        if online_abis.is_empty() && cloud_abis.is_empty() {
            if !excluded_abis.contains(&host) {
                return Ok(host);
            }
            return Err(JobsError::External(format!(
                "目标平台 {:?} 算力节点不可用且无其他可用 ABI",
                excluded_abis
            )));
        }
        Err(JobsError::External(format!(
            "没有与当前可用算力节点匹配且具备授权编译能力的策略目标平台（在线节点 ABI: {:?}）",
            online_abis
        )))
    }

    pub(crate) async fn compile_strategy_remote(
        self: &Arc<Self>,
        worker_id: u64,
        req: CompileStrategyRequest,
        cancel: watch::Receiver<bool>,
    ) -> Result<CompileStrategyOutput, ProtoError> {
        let mut backend = ClusterComputeBackend::new(
            self.clone(),
            WorkloadId::StrategyCompile(self.next_id()),
            cancel,
            Arc::default(),
        );
        let request_id = req.request_id.clone();
        let target_abi = req.target_abi.clone();
        let sdk_fp = req.sdk_fingerprint.clone();
        let source_sha = req.source_sha256.clone();
        let out = backend
            .compute_on(
                ComputeRequest::CompileStrategy(Box::new(req)),
                Some(worker_id),
                None,
            )
            .await?;
        let ComputeResponse::StrategyCompiled(compiled) = out else {
            return Err(ProtoError::Invalid("unexpected compile strategy response"));
        };
        if compiled.request_id != request_id
            || compiled.target_abi != target_abi
            || compiled.sdk_fingerprint != sdk_fp
            || !compiled.source_sha256.eq_ignore_ascii_case(&source_sha)
        {
            return Err(ProtoError::Invalid(
                "remote compile response metadata mismatch",
            ));
        }
        Ok(*compiled)
    }
    pub(crate) fn start_forecast_local(self: &Arc<Self>) {
        if !self.serving.load(Ordering::Acquire)
            || !self.local_enabled()
            || self.local_failed.load(Ordering::Acquire)
            || self.demand_snapshot().forecast_core_secs <= 0.
            || self
                .nodes
                .lock()
                .unwrap()
                .values()
                .any(|n| !n.remote() && (n.active() || n.manual))
            || self.starting.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let cluster = self.clone();
        tokio::spawn(async move {
            let _ = cluster.ensure_local(&AtomicBool::new(false)).await;
            cluster.starting.store(false, Ordering::Release);
        });
    }
    fn respawn_if_stale(self: &Arc<Self>) {
        if !self.stale_child.load(Ordering::Acquire) || !self.local_enabled() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let cluster = self.clone();
        runtime.spawn(async move {
            let drain = AtomicBool::new(false);
            for _ in 0..2 {
                if !cluster.stale_child.load(Ordering::Acquire)
                    || !cluster.local_enabled()
                    || *cluster.closing.borrow()
                {
                    break;
                }
                if let Err(error) = cluster.ensure_local(&drain).await {
                    tracing::warn!(%error, "local worker restart failed");
                    break;
                }
            }
        });
    }
    async fn ensure_local(&self, drain: &AtomicBool) -> Result<(), ProtoError> {
        self.prepare_local(drain, None).await
    }
    async fn prepare_local(
        &self,
        drain: &AtomicBool,
        scan: Option<&observation::Scan>,
    ) -> Result<(), ProtoError> {
        if let Some(s) = scan {
            s.local_start.get_or_init(std::time::Instant::now);
        }
        let result = self.register_local_observed(drain, scan).await;
        if let Some(s) = scan {
            s.local_end.get_or_init(std::time::Instant::now);
        }
        if !matches!(result, Err(ProtoError::Cancelled)) {
            self.local_failed.store(result.is_err(), Ordering::Release);
            self.scale_wake.notify_one();
        }
        result
    }
    #[cfg(test)]
    async fn register_local(&self, drain: &AtomicBool) -> Result<(), ProtoError> {
        self.register_local_observed(drain, None).await
    }
    async fn register_local_observed(
        &self,
        drain: &AtomicBool,
        scan: Option<&observation::Scan>,
    ) -> Result<(), ProtoError> {
        let finishing_round = drain.load(Ordering::Acquire);
        let mut updates = self.updates.subscribe();
        let mut child = self.child.lock().await;
        if let Some(s) = scan {
            s.child.get_or_init(std::time::Instant::now);
        }
        if *self.closing.borrow() || !self.serving.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        if !self.local_enabled()
            || self
                .nodes
                .lock()
                .unwrap()
                .values()
                .any(|n| !n.remote() && (n.active() || n.manual))
        {
            return Ok(());
        }
        while self
            .nodes
            .lock()
            .unwrap()
            .values()
            .any(|n| !n.remote() && !n.pending.is_empty())
        {
            if *self.closing.borrow() || !self.serving.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            if !self.local_enabled() {
                return Ok(());
            }
            let _ = updates.changed().await;
        }
        if *self.closing.borrow() || !self.serving.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        if let Some(s) = scan {
            s.drained.get_or_init(std::time::Instant::now);
        }
        let _ = child.try_join_next();
        let started = child.is_empty();
        if started {
            let mut process = self.spawn()?;
            child.spawn(async move { process.wait().await });
        }
        if let Some(s) = scan {
            s.registering.get_or_init(std::time::Instant::now);
        }
        let registration = async {
            loop {
                if *self.closing.borrow() || (!finishing_round && drain.load(Ordering::Acquire)) {
                    return Err(ProtoError::Cancelled);
                }
                if !self.local_enabled()
                    || self
                        .nodes
                        .lock()
                        .unwrap()
                        .values()
                        .any(|n| !n.remote() && (n.active() || n.manual))
                {
                    return Ok(());
                }
                tokio::select! {
                    Some(status) = child.join_next() => {
                        let status = status.map_err(std::io::Error::other)??;
                        if started && !status.success() {
                            return Err(ProtoError::Config(format!("local worker exited: {status}")));
                        }
                        return Ok(());
                    }
                    _ = updates.changed() => {}
                }
            }
        };
        let wait_secs = if started { 30 } else { self.grace.max(30) };
        let result = timeout(Duration::from_secs(wait_secs), registration).await;
        match result {
            Ok(r) => r,
            Err(_) => {
                child.shutdown().await;
                Err(ProtoError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "local worker registration timeout",
                )))
            }
        }
    }
}
fn configure_gru_threads(cmd: &mut Command, mut defined: impl FnMut(&str) -> bool) {
    for (key, value) in [("CANDLE_NUM_THREADS", "1"), ("RAYON_NUM_THREADS", "1")] {
        if !defined(key) {
            cmd.env(key, value);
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
fn gru_thread_settings_only_fill_worker_defaults() {
    let mut cmd = Command::new("qworker");
    configure_gru_threads(&mut cmd, |key| key == "RAYON_NUM_THREADS");
    let vars = cmd
        .as_std()
        .get_envs()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(vars.len(), 1);
    assert_eq!(
        vars[std::ffi::OsStr::new("CANDLE_NUM_THREADS")],
        Some(std::ffi::OsStr::new("1"))
    );
    assert!(!vars.contains_key(std::ffi::OsStr::new("RAYON_NUM_THREADS")));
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

#[test]
fn local_worker_resource_settings_are_forwarded() {
    let cfg = WorkerConfig {
        memory_limit_mb: Some(1024),
        field_cache_mb: Some(400),
        dedup_panel_cache_mb: Some(250),
        compute_threads: Some(3),
        ..Default::default()
    };
    let settings = toml::Value::try_from(cfg).unwrap();
    for (key, value) in [
        ("memory_limit_mb", 1024),
        ("field_cache_mb", 400),
        ("dedup_panel_cache_mb", 250),
        ("compute_threads", 3),
    ] {
        assert_eq!(settings[key].as_integer(), Some(value));
    }
    assert!(settings.get("local_enabled").is_none());
}
