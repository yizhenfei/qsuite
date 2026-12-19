mod aliyun;

use crate::{
    JobsConfig, JobsError, Result, Store, WorkerNodeSnapshot, WorkerState, cluster::WorkerCluster,
    store::AutoscalerSettingsOverride,
};
use aliyun::{AliyunEcsClient, CloudInstance};
use chrono::Utc;
use qsuite_storage::config::AutoscalerConfig;
use qsuite_worker_proto::WorkerKind;
use serde::Serialize;
use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::sync::{Notify, watch};

pub type UpdateAutoscalerSettingsInput = AutoscalerSettingsOverride;

#[derive(Clone, Debug, Serialize)]
pub struct AutoscalerRuntimeSettings {
    pub enabled: bool,
    pub max_instances: usize,
    pub idle_shutdown_secs: u64,
    pub allow_pay_as_you_go_fallback: bool,
}

impl AutoscalerRuntimeSettings {
    fn resolve(cfg: &AutoscalerConfig, saved: &AutoscalerSettingsOverride) -> Self {
        Self {
            enabled: saved.enabled.unwrap_or(cfg.enabled),
            max_instances: saved
                .max_instances
                .filter(|n| *n <= 16)
                .unwrap_or(cfg.max_instances),
            idle_shutdown_secs: saved
                .idle_shutdown_secs
                .filter(|n| (60..=86400).contains(n))
                .unwrap_or(cfg.idle_shutdown_secs),
            allow_pay_as_you_go_fallback: saved
                .allow_pay_as_you_go_fallback
                .unwrap_or(cfg.allow_pay_as_you_go_fallback),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct AutoscalerProviderInfo {
    pub region_id: String,
    pub instance_types: Vec<String>,
    pub vswitch_count: usize,
    pub custom_image_id: Option<String>,
    pub cluster_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CloudBillingKind {
    Spot,
    PayAsYouGo,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedInstanceLifecycle {
    Booting,
    Running,
    Draining,
}

#[derive(Clone, Debug, Serialize)]
pub struct ManagedInstanceView {
    #[serde(skip)]
    instance_name: String,
    pub instance_id: String,
    pub name: String,
    pub instance_type: String,
    pub zone_id: String,
    pub private_ip: Option<String>,
    pub billing: CloudBillingKind,
    pub lifecycle: ManagedInstanceLifecycle,
    pub vcpus: usize,
    pub memory_mb: u64,
    pub worker_connected: bool,
    pub active_batches: usize,
    pub idle_secs: Option<u64>,
    pub created_at: Option<String>,
}

impl ManagedInstanceView {
    fn overlay_worker(&mut self, workers: &[WorkerNodeSnapshot]) {
        let worker = find_worker(
            workers,
            &self.name,
            &self.instance_name,
            self.private_ip.as_deref(),
        );
        self.worker_connected = worker.is_some();
        self.active_batches = worker.map_or(0, |w| w.active_batches);
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct AutoscalerSnapshot {
    pub configured: bool,
    pub settings: AutoscalerRuntimeSettings,
    pub defaults: AutoscalerRuntimeSettings,
    pub provider: Option<AutoscalerProviderInfo>,
    pub desired_instances: usize,
    pub demand_cores: usize,
    pub instances: Vec<ManagedInstanceView>,
    pub last_action: Option<String>,
    pub last_error: Option<String>,
}

fn infer_instance_vcpus(instance_type: &str) -> usize {
    match instance_type.rsplit('.').next().unwrap_or_default() {
        "small" => 1,
        "medium" | "large" => 2,
        "xlarge" => 4,
        s => s
            .strip_suffix("xlarge")
            .and_then(|v| v.parse::<usize>().ok())
            .and_then(|n| n.checked_mul(4))
            .filter(|n| *n > 0)
            .unwrap_or(16),
    }
}

pub(crate) fn candidate_cores(cfg: &AutoscalerConfig) -> usize {
    cfg.aliyun
        .as_ref()
        .and_then(|a| a.instance_types.first())
        .map_or(16, |ty| infer_instance_vcpus(ty))
        .max(1)
}

fn matches_worker(host: &str, name: &str, ip: Option<&str>, worker: &WorkerNodeSnapshot) -> bool {
    worker.hello.kind == WorkerKind::Remote
        && (worker.hello.name == host
            || worker.hello.name == name
            || ip.and_then(|s| s.parse().ok()) == Some(worker.peer_addr.ip()))
}

fn find_worker<'a>(
    workers: &'a [WorkerNodeSnapshot],
    host: &str,
    name: &str,
    ip: Option<&str>,
) -> Option<&'a WorkerNodeSnapshot> {
    workers
        .iter()
        .filter(|w| matches_worker(host, name, ip, w))
        .max_by_key(|w| {
            (
                w.state == WorkerState::Active,
                w.active_batches,
                w.worker_id,
            )
        })
}

#[derive(Default)]
struct LaunchBackoff {
    failures: usize,
    until: Option<Instant>,
}
impl LaunchBackoff {
    fn fail(&mut self) {
        self.until =
            Some(Instant::now() + Duration::from_secs([30, 60, 120, 300][self.failures.min(3)]));
        self.failures += 1;
    }
}

struct State {
    snapshot: AutoscalerSnapshot,
    revision: u64,
    release_all: bool,
    reconnect_until: Option<Instant>,
    managed_workers: Vec<u64>,
    draining_ids: HashSet<String>,
    drain_since: HashMap<String, Instant>,
    first_seen: HashMap<String, Instant>,
    seen_connected: HashSet<String>,
    unconnected_since: HashMap<String, Instant>,
    idle_since: HashMap<String, Instant>,
    pending: HashMap<String, CloudInstance>,
    backoff: LaunchBackoff,
}

pub(crate) struct CloudAutoscaler {
    pub wake: Notify,
    reconnect_grace: Duration,
    client: Option<AliyunEcsClient>,
    overrides: Mutex<AutoscalerSettingsOverride>,
    state: Mutex<State>,
}

impl CloudAutoscaler {
    pub fn new(cfg: &JobsConfig, store: &Store) -> Result<Self> {
        let config = &cfg.autoscaler;
        let provider = config.aliyun.as_ref().map(|c| AutoscalerProviderInfo {
            region_id: c.region_id.clone(),
            instance_types: c.instance_types.clone(),
            vswitch_count: c.vswitch_ids.len(),
            custom_image_id: c.image_id.clone(),
            cluster_id: c.cluster_id.clone(),
        });
        let client = config.aliyun.as_ref().map(|c| {
            let token = cfg
                .worker_server
                .as_ref()
                .and_then(|s| s.auth_token.clone())
                .unwrap_or_default();
            AliyunEcsClient::new(c.clone(), token)
        });
        let overrides = store.get_autoscaler_settings()?;
        let snapshot = AutoscalerSnapshot {
            configured: provider.is_some(),
            settings: AutoscalerRuntimeSettings::resolve(config, &overrides),
            defaults: AutoscalerRuntimeSettings::resolve(config, &Default::default()),
            provider,
            desired_instances: 0,
            demand_cores: 0,
            instances: vec![],
            last_action: None,
            last_error: None,
        };
        Ok(Self {
            wake: Notify::new(),
            reconnect_grace: Duration::from_secs(
                config
                    .reconcile_interval_secs
                    .saturating_mul(4)
                    .clamp(6, 90),
            ),
            client,
            overrides: Mutex::new(overrides),
            state: Mutex::new(State {
                snapshot,
                revision: 0,
                release_all: false,
                reconnect_until: None,
                managed_workers: vec![],
                draining_ids: Default::default(),
                drain_since: Default::default(),
                first_seen: Default::default(),
                seen_connected: Default::default(),
                unconnected_since: Default::default(),
                idle_since: Default::default(),
                pending: Default::default(),
                backoff: Default::default(),
            }),
        })
    }

    pub fn begin(&self) {
        self.state.lock().unwrap().reconnect_until = Some(Instant::now() + self.reconnect_grace);
    }

    pub fn interrupt(&self) {
        if let Some(client) = &self.client {
            client.interrupt();
        }
    }

    pub fn next_delay(&self, interval: Duration) -> Duration {
        let state = self.state.lock().unwrap();
        let now = Instant::now();
        let disc_deadlines = state
            .unconnected_since
            .iter()
            .filter(|(id, _)| state.seen_connected.contains(*id))
            .map(|(_, since)| *since + self.reconnect_grace);
        [state.backoff.until, state.reconnect_until]
            .into_iter()
            .flatten()
            .chain(disc_deadlines)
            .filter_map(|t| t.checked_duration_since(now))
            .fold(interval, Duration::min)
    }

    pub fn snapshot(&self, cluster: &WorkerCluster) -> AutoscalerSnapshot {
        let mut snapshot = self.state.lock().unwrap().snapshot.clone();
        if !snapshot.instances.is_empty() {
            let live = cluster.snapshot();
            for inst in &mut snapshot.instances {
                inst.overlay_worker(&live.workers);
            }
        }
        snapshot
    }

    pub fn update(
        &self,
        store: &Store,
        cfg: &AutoscalerConfig,
        cluster: &WorkerCluster,
        input: UpdateAutoscalerSettingsInput,
        release: bool,
    ) -> Result<AutoscalerSnapshot> {
        if input.max_instances.is_some_and(|n| n > 16) {
            return Err(JobsError::Invalid("最大云算力机台数须为 0–16".into()));
        }
        if input
            .idle_shutdown_secs
            .is_some_and(|n| !(60..=86400).contains(&n))
        {
            return Err(JobsError::Invalid(
                "空闲自动释放等待须为 60–86400 秒".into(),
            ));
        }
        let mut saved = self.overrides.lock().unwrap();
        let next = AutoscalerSettingsOverride {
            enabled: if release {
                Some(false)
            } else {
                input.enabled.or(saved.enabled)
            },
            max_instances: input.max_instances.or(saved.max_instances),
            idle_shutdown_secs: input.idle_shutdown_secs.or(saved.idle_shutdown_secs),
            allow_pay_as_you_go_fallback: input
                .allow_pay_as_you_go_fallback
                .or(saved.allow_pay_as_you_go_fallback),
        };
        store.set_autoscaler_settings(&next)?;
        *saved = next;
        let mut state = self.state.lock().unwrap();
        state.snapshot.settings = AutoscalerRuntimeSettings::resolve(cfg, &saved);
        state.revision += 1;
        self.interrupt();
        state.backoff = Default::default();
        state.snapshot.last_error = None;
        if !state.snapshot.settings.enabled || state.snapshot.settings.max_instances == 0 {
            state.snapshot.desired_instances = 0;
        }
        if release {
            state.release_all = true;
            for &worker_id in &state.managed_workers {
                cluster.drain_worker(worker_id);
            }
            let state = &mut *state;
            for instance in &mut state.snapshot.instances {
                state.draining_ids.insert(instance.instance_id.clone());
                instance.lifecycle = ManagedInstanceLifecycle::Draining;
            }
            state.snapshot.last_action = Some("已暂停自动扩缩容，正在排空并释放全部云实例".into());
        }
        self.wake.notify_one();
        Ok(state.snapshot.clone())
    }

    pub fn error(&self, error: JobsError) {
        self.state.lock().unwrap().snapshot.last_error = Some(error.to_string());
    }
}

struct Node<'a> {
    inst: &'a CloudInstance,
    worker: Option<&'a WorkerNodeSnapshot>,
}

impl Node<'_> {
    fn cores(&self) -> usize {
        self.worker
            .map_or_else(
                || {
                    self.inst
                        .cpu
                        .max(infer_instance_vcpus(&self.inst.instance_type))
                },
                |w| w.hello.compute_threads,
            )
            .max(1)
    }

    fn view(&self, state: &State, now: Instant) -> ManagedInstanceView {
        let inst = self.inst;
        let id = &inst.instance_id;
        let lifecycle = if state.draining_ids.contains(id) {
            ManagedInstanceLifecycle::Draining
        } else if self.worker.is_some() {
            ManagedInstanceLifecycle::Running
        } else {
            ManagedInstanceLifecycle::Booting
        };
        ManagedInstanceView {
            instance_name: inst.instance_name.clone(),
            instance_id: id.clone(),
            name: if inst.host_name.is_empty() {
                inst.instance_name.clone()
            } else {
                inst.host_name.clone()
            },
            instance_type: inst.instance_type.clone(),
            zone_id: inst.zone_id.clone(),
            private_ip: inst.private_ip.clone(),
            billing: inst.billing(),
            lifecycle,
            vcpus: if inst.cpu == 0 {
                infer_instance_vcpus(&inst.instance_type)
            } else {
                inst.cpu
            },
            memory_mb: inst.memory,
            worker_connected: self.worker.is_some(),
            active_batches: self.worker.map_or(0, |w| w.active_batches),
            idle_secs: state
                .idle_since
                .get(id)
                .map(|since| now.duration_since(*since).as_secs()),
            created_at: inst.created_at.map(|t| t.to_rfc3339()),
        }
    }
}

fn desired_instances(
    settings: &AutoscalerRuntimeSettings,
    uncovered_cores: usize,
    nodes: &[&Node<'_>],
    candidate_cores: usize,
) -> usize {
    if !settings.enabled || settings.max_instances == 0 || uncovered_cores == 0 {
        return 0;
    }
    let mut remaining = uncovered_cores;
    for (index, node) in nodes.iter().enumerate() {
        remaining = remaining.saturating_sub(node.cores());
        if remaining == 0 {
            return (index + 1).min(settings.max_instances);
        }
    }
    (nodes.len() + remaining.div_ceil(candidate_cores)).min(settings.max_instances)
}

struct Plan {
    revision: u64,
    launches: usize,
    fallback: bool,
    delete: Vec<CloudInstance>,
}

impl State {
    fn plan(
        &mut self,
        cfg: &JobsConfig,
        cluster: &WorkerCluster,
        demand: usize,
        mut instances: Vec<CloudInstance>,
    ) -> Plan {
        let now = Instant::now();
        let utc = Utc::now();
        let config = &cfg.autoscaler;
        let settings = &self.snapshot.settings;
        let boot = config.boot_timeout_secs;
        let cluster_status = cluster.snapshot();
        let workers = &cluster_status.workers;

        for inst in &instances {
            self.pending.remove(&inst.instance_id);
        }
        self.pending.retain(|_, i| {
            i.created_at
                .is_some_and(|t| (utc - t).num_seconds() < boot as i64)
        });
        instances.extend(self.pending.values().cloned());
        let ids: HashSet<_> = instances.iter().map(|i| i.instance_id.as_str()).collect();
        self.first_seen.retain(|id, _| ids.contains(id.as_str()));
        self.seen_connected.retain(|id| ids.contains(id.as_str()));
        self.unconnected_since
            .retain(|id, _| ids.contains(id.as_str()));
        self.idle_since.retain(|id, _| ids.contains(id.as_str()));
        self.draining_ids.retain(|id| ids.contains(id.as_str()));
        self.drain_since.retain(|id, _| ids.contains(id.as_str()));
        self.managed_workers.clear();
        let mut manual_cores = 0usize;
        for worker in workers
            .iter()
            .filter(|w| w.hello.kind == WorkerKind::Remote)
        {
            if instances.iter().any(|i| {
                matches_worker(
                    &i.host_name,
                    &i.instance_name,
                    i.private_ip.as_deref(),
                    worker,
                )
            }) {
                self.managed_workers.push(worker.worker_id);
            } else if worker.state == WorkerState::Active {
                manual_cores = manual_cores.saturating_add(worker.hello.compute_threads.max(1));
            }
        }
        let nodes: Vec<_> = instances
            .iter()
            .map(|inst| Node {
                inst,
                worker: find_worker(
                    workers,
                    &inst.host_name,
                    &inst.instance_name,
                    inst.private_ip.as_deref(),
                ),
            })
            .collect();
        let reconnect_grace = config
            .reconcile_interval_secs
            .saturating_mul(4)
            .clamp(6, 90);
        for node in &nodes {
            let inst = node.inst;
            let id = &inst.instance_id;
            let first = *self.first_seen.entry(id.clone()).or_insert(now);
            let age = inst.created_at.map_or_else(
                || now.duration_since(first).as_secs(),
                |t| (utc - t).num_seconds().max(0) as u64,
            );
            if node.worker.is_some() {
                self.seen_connected.insert(id.clone());
                self.unconnected_since.remove(id);
            }
            let reconnecting = inst.status == "Running"
                && (self.reconnect_until.is_some_and(|t| now < t)
                    || (self.seen_connected.contains(id)
                        && now
                            .duration_since(
                                *self.unconnected_since.entry(id.clone()).or_insert(now),
                            )
                            .as_secs()
                            < reconnect_grace));
            if self.release_all
                || (node.worker.is_none()
                    && ((inst.status == "Stopped" && age >= 60.min(boot))
                        || (age >= boot && !reconnecting)))
            {
                self.draining_ids.insert(id.clone());
            }
        }
        self.release_all = false;
        let mut available: Vec<_> = nodes
            .iter()
            .filter(|n| !self.draining_ids.contains(&n.inst.instance_id))
            .collect();
        available.sort_by_key(|n| {
            (
                n.worker.is_none_or(|w| w.state != WorkerState::Active),
                n.worker.is_none_or(|w| w.active_batches == 0),
                std::cmp::Reverse(
                    self.idle_since
                        .get(&n.inst.instance_id)
                        .copied()
                        .unwrap_or(now),
                ),
                &n.inst.instance_id,
            )
        });
        if settings.enabled && available.len() > settings.max_instances {
            for node in available.drain(settings.max_instances..) {
                self.draining_ids.insert(node.inst.instance_id.clone());
            }
        }
        let desired = desired_instances(
            settings,
            demand.saturating_sub(manual_cores),
            &available,
            candidate_cores(config),
        );
        self.snapshot.desired_instances = desired;
        self.snapshot.demand_cores = demand;
        for (index, node) in available.iter().enumerate() {
            let id = &node.inst.instance_id;
            if index < desired || node.worker.is_none_or(|w| w.active_batches > 0) {
                self.idle_since.remove(id);
            } else {
                let since = *self.idle_since.entry(id.clone()).or_insert(now);
                if now.duration_since(since).as_secs() >= settings.idle_shutdown_secs {
                    self.draining_ids.insert(id.clone());
                }
            }
        }
        let mut delete = vec![];
        for node in &nodes {
            let id = &node.inst.instance_id;
            if !self.draining_ids.contains(id) {
                continue;
            }
            self.idle_since.remove(id);
            let since = *self.drain_since.entry(id.clone()).or_insert(now);
            if let Some(w) = node.worker {
                if w.state == WorkerState::Active {
                    cluster.drain_worker(w.worker_id);
                    continue;
                }
                if w.active_batches > 0
                    && now.duration_since(since).as_secs() < cfg.shutdown_grace_secs
                {
                    continue;
                }
            }
            if !self.pending.contains_key(id) {
                delete.push(node.inst.clone());
            }
        }
        self.snapshot.instances = nodes.iter().map(|n| n.view(self, now)).collect();
        // Hard global cap: count ALL managed instances (including draining/initializing)
        // against max_instances so failed/pending deletions can NEVER cause instance count explosion.
        let total_managed = nodes.len();
        let launches = if self.backoff.until.is_some_and(|t| t > now) {
            0
        } else {
            desired
                .min(settings.max_instances)
                .saturating_sub(total_managed)
        };
        Plan {
            revision: self.revision,
            launches,
            fallback: settings.allow_pay_as_you_go_fallback,
            delete,
        }
    }
}

impl CloudAutoscaler {
    pub fn reconcile(
        &self,
        cfg: &JobsConfig,
        cluster: &WorkerCluster,
        demand: impl FnOnce() -> Result<usize>,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<()> {
        let Some(client) = &self.client else {
            return Ok(());
        };
        client.resume();
        let stopping = || *shutdown.borrow() || shutdown.has_changed().is_err();
        if stopping() {
            return Ok(());
        }
        let instances = client
            .describe_managed_instances()
            .map_err(|e| JobsError::External(e.to_string()))?;
        let demand = demand()?;
        let plan = {
            let mut state = self.state.lock().unwrap();
            if stopping() {
                return Ok(());
            }
            client.resume();
            state.plan(cfg, cluster, demand, instances)
        };
        let mut error = None;
        for inst in plan.delete {
            if stopping() {
                return Ok(());
            }
            let current = cluster.snapshot();
            if current.workers.iter().any(|w| {
                matches_worker(
                    &inst.host_name,
                    &inst.instance_name,
                    inst.private_ip.as_deref(),
                    w,
                ) && w.state == WorkerState::Active
            }) {
                self.wake.notify_one();
                continue;
            }
            match client.delete_managed_instance(&inst) {
                Ok(()) => {
                    let mut state = self.state.lock().unwrap();
                    state
                        .snapshot
                        .instances
                        .retain(|i| i.instance_id != inst.instance_id);
                    state.snapshot.last_action = Some(format!("已释放云实例 {}", inst.instance_id));
                }
                Err(e) => error = Some(e.to_string()),
            }
        }
        for _ in 0..plan.launches {
            if stopping() || self.state.lock().unwrap().revision != plan.revision {
                return Ok(());
            }
            let port = cfg
                .autoscaler
                .aliyun
                .as_ref()
                .and_then(|c| c.master_worker_port)
                .or_else(|| cluster.snapshot().worker_server_addr.map(|a| a.port()))
                .ok_or_else(|| JobsError::Invalid("未配置节点端口".into()))?;
            let token = cfg
                .worker_server
                .as_ref()
                .and_then(|c| c.auth_token.as_deref())
                .ok_or_else(|| JobsError::Invalid("未配置节点令牌".into()))?;
            let result = client.launch_worker(plan.fallback, port, token);
            let mut state = self.state.lock().unwrap();
            match result {
                Ok(launched) => {
                    let (strategy, label) = match launched.billing {
                        CloudBillingKind::Spot => ("SpotAsPriceGo", "抢占式"),
                        CloudBillingKind::PayAsYouGo => ("NoSpot", "按量付费"),
                    };
                    let inst = CloudInstance {
                        instance_id: launched.instance_id,
                        host_name: launched.host_name,
                        instance_type: launched.instance_type,
                        vswitch_id: launched.vswitch_id,
                        created_at: Some(Utc::now()),
                        spot_strategy: strategy.into(),
                        ..Default::default()
                    };
                    state.snapshot.last_action = Some(format!(
                        "已创建{label}实例 {}（{}）",
                        inst.host_name, inst.vswitch_id
                    ));
                    state.backoff = Default::default();
                    state.snapshot.last_error = None;
                    let view = Node {
                        inst: &inst,
                        worker: None,
                    }
                    .view(&state, Instant::now());
                    state.snapshot.instances.push(view);
                    state.pending.insert(inst.instance_id.clone(), inst);
                }
                Err(e) => {
                    if state.revision == plan.revision {
                        state.backoff.fail();
                        state.snapshot.last_error = Some(e.to_string());
                    }
                    return Ok(());
                }
            }
        }
        let mut state = self.state.lock().unwrap();
        if state.revision == plan.revision && (state.backoff.until.is_none() || error.is_some()) {
            state.snapshot.last_error = error;
        }
        Ok(())
    }
}

#[test]
fn live_worker_overlay_tracks_batches_and_disconnects() {
    let mut inst = ManagedInstanceView {
        instance_name: "cloud-name".into(),
        name: "host".into(),
        instance_id: "id".into(),
        instance_type: String::new(),
        zone_id: String::new(),
        private_ip: None,
        billing: CloudBillingKind::Spot,
        lifecycle: ManagedInstanceLifecycle::Running,
        vcpus: 2,
        memory_mb: 1024,
        worker_connected: false,
        active_batches: 0,
        idle_secs: None,
        created_at: None,
    };
    let mut worker = WorkerNodeSnapshot {
        worker_id: 1,
        hello: qsuite_worker_proto::WorkerHello {
            worker_id: "cloud-name".into(),
            session_id: "test-session".into(),
            memory_limit_mb: 768,
            capabilities: qsuite_worker_proto::WorkerCapabilities::new(true),
            name: "cloud-name".into(),
            kind: WorkerKind::Remote,
            build_id: String::new(),
            protocol_version: 1,
            pid: 1,
            cpu_cores: 2,
            compute_threads: 2,
            total_memory_mb: 1024,
            field_cache_limit_mb: 0,
            dedup_cache_limit_mb: 0,
            cas_disk_limit_mb: 0,
        },
        peer_addr: "127.0.0.1:1".parse().unwrap(),
        connected_at: Utc::now(),
        state: WorkerState::Active,
        active_batches: 3,
        telemetry: Default::default(),
        active_jobs: Default::default(),
    };
    for n in [3, 0, 2] {
        worker.active_batches = n;
        inst.overlay_worker(std::slice::from_ref(&worker));
        assert!(inst.worker_connected);
        assert_eq!(inst.active_batches, n);
    }
    inst.overlay_worker(&[]);
    assert!(!inst.worker_connected);
    assert_eq!(inst.active_batches, 0);
}
