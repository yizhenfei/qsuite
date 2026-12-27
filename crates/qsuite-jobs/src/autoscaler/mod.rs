mod journal;
pub mod multi_slice;
#[cfg(test)]
mod reclaimed_tests;
mod solver;
pub mod specs;
use journal::Journal;
pub use multi_slice::{ShadowMultiSlicePlan, SpecLaunchPlan, UnsolvableDemandGroup, plan_shadow};
use qsuite_worker_proto::WorkerCapabilities;
pub use solver::*;
pub use specs::{DisabledInstanceSpec, VerifiedInstanceSpec, resolve_instance_specs};
use std::sync::atomic::Ordering;
mod aliyun;

use crate::{
    JobsConfig, JobsError, Result, Store, WorkerNodeSnapshot, WorkerState, cluster::WorkerCluster,
    store::AutoscalerSettingsOverride,
};
use aliyun::{AliyunEcsClient, CloudInstance};
use chrono::Utc;
use qsuite_storage::config::AutoscalerConfig;
use qsuite_worker_proto::WorkerKind;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::sync::{Notify, watch};

pub type UpdateAutoscalerSettingsInput = AutoscalerSettingsOverride;

#[derive(Clone, Debug, Serialize)]
pub struct AutoscalerRuntimeSettings {
    pub scale_up_debounce_secs: u64,
    pub target_backlog_secs: u64,
    pub check_interval_secs: u64,
    pub boot_timeout_secs: u64,
    pub boot_estimate_secs: u64,

    pub enabled: bool,
    pub max_instances: usize,
    pub idle_shutdown_secs: u64,
    pub allow_pay_as_you_go_fallback: bool,
}

impl Default for AutoscalerRuntimeSettings {
    fn default() -> Self {
        Self::resolve(&Default::default(), &Default::default())
    }
}
impl AutoscalerRuntimeSettings {
    fn resolve(cfg: &AutoscalerConfig, saved: &AutoscalerSettingsOverride) -> Self {
        Self {
            scale_up_debounce_secs: saved
                .scale_up_debounce_secs
                .unwrap_or(cfg.scale_up_debounce_secs),
            target_backlog_secs: saved.target_backlog_secs.unwrap_or(cfg.target_backlog_secs),
            check_interval_secs: saved
                .check_interval_secs
                .unwrap_or(cfg.reconcile_interval_secs),
            boot_timeout_secs: saved.boot_timeout_secs.unwrap_or(cfg.boot_timeout_secs),
            boot_estimate_secs: saved.boot_estimate_secs.unwrap_or(cfg.boot_estimate_secs),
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
    pub worker_id: Option<u64>,
    pub session_id: Option<String>,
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
        self.worker_id = worker.map(|w| w.worker_id);
        self.session_id = worker.map(|w| w.hello.session_id.clone());
        self.active_batches = worker.map_or(0, |w| w.active_batches);
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct AutoscalerSnapshot {
    pub state_version: i64,
    pub release_pending: bool,
    pub configured: bool,
    pub settings: AutoscalerRuntimeSettings,
    pub defaults: AutoscalerRuntimeSettings,
    pub provider: Option<AutoscalerProviderInfo>,
    pub desired_instances: usize,
    pub demand_cores: usize,
    pub decision: AutoscalerDecisionSnapshot,
    pub release_summary: Option<ReleaseSummary>,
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

fn matches_worker(host: &str, name: &str, ip: Option<&str>, worker: &WorkerNodeSnapshot) -> bool {
    worker.hello.kind == WorkerKind::Remote
        && (worker.hello.name == host || worker.hello.name == name)
        && ip.and_then(|s| s.parse().ok()) == Some(worker.peer_addr.ip())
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReleaseSummary {
    pub op_id: String,
    pub worker_id: Option<u64>,
    pub session_id: Option<String>,
    pub instance_ids: Vec<String>,
    pub active_batches: usize,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReleaseAllInput {
    pub preview: bool,
    pub op_id: Option<String>,
    #[serde(alias = "expected_state_version")]
    pub state_version: Option<i64>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerActionInput {
    pub session_id: String,
    #[serde(alias = "expected_state_version")]
    pub state_version: Option<u64>,
    pub op_id: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum WorkerActionResult {
    Worker(Box<WorkerNodeSnapshot>),
    Release(ReleaseSummary),
}

fn operation_id(id: Option<&str>) -> Result<&str> {
    id.filter(|id| {
        !id.is_empty()
            && id.len() <= 128
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
    })
    .ok_or_else(|| JobsError::Invalid("invalid or missing op_id".into()))
}

impl AutoscalerSnapshot {
    fn summary(&self, op_id: String) -> ReleaseSummary {
        ReleaseSummary {
            op_id,
            worker_id: None,
            session_id: None,
            instance_ids: self
                .instances
                .iter()
                .map(|i| i.instance_id.clone())
                .collect(),
            active_batches: self.instances.iter().map(|i| i.active_batches).sum(),
        }
    }
}

struct State {
    policy: ScalingPolicy,
    snapshot: AutoscalerSnapshot,
    release_all: bool,
    reconnect_until: Option<Instant>,
    managed_workers: Vec<u64>,
    draining_ids: HashSet<String>,

    first_seen: HashMap<String, Instant>,
    seen_connected: HashSet<String>,
    unconnected_since: HashMap<String, Instant>,
    known_instance_names: HashMap<String, HashSet<String>>,
    recently_vanished_names: HashMap<String, Instant>,

    pending: HashMap<String, CloudInstance>,
    backoff: LaunchBackoff,
    last_audited_decision: Option<(String, String)>,
}

pub(crate) struct CloudAutoscaler {
    pub wake: Notify,
    serial: Mutex<()>,
    pool: qsuite_storage::sqlite::SqlitePool,
    client: Option<AliyunEcsClient>,
    overrides: Mutex<AutoscalerSettingsOverride>,
    state: Mutex<State>,
}

fn reconnect_grace_secs(check_interval_secs: u64) -> u64 {
    check_interval_secs.saturating_mul(4).clamp(6, 90)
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
        let release_all = store.autoscaler_release_pending()?;
        let snapshot = AutoscalerSnapshot {
            state_version: Utc::now().timestamp_micros(),
            release_pending: release_all,
            configured: provider.is_some(),
            settings: AutoscalerRuntimeSettings::resolve(config, &overrides),
            defaults: AutoscalerRuntimeSettings::resolve(config, &Default::default()),
            provider,
            desired_instances: 0,
            demand_cores: 0,
            decision: Default::default(),
            release_summary: None,
            instances: vec![],
            last_action: None,
            last_error: None,
        };
        Ok(Self {
            wake: Notify::new(),
            serial: Mutex::new(()),
            pool: store.pool().clone(),
            client,
            overrides: Mutex::new(overrides),
            state: Mutex::new(State {
                snapshot,
                release_all,
                reconnect_until: None,
                managed_workers: vec![],
                draining_ids: Default::default(),
                first_seen: Default::default(),
                seen_connected: Default::default(),
                unconnected_since: Default::default(),
                known_instance_names: Default::default(),
                recently_vanished_names: Default::default(),
                policy: Default::default(),
                pending: Default::default(),
                backoff: Default::default(),
                last_audited_decision: None,
            }),
        })
    }

    pub fn begin(&self) {
        let mut state = self.state.lock().unwrap();
        let grace = Duration::from_secs(reconnect_grace_secs(
            state.snapshot.settings.check_interval_secs,
        ));
        state.reconnect_until = Some(Instant::now() + grace);
    }

    pub fn interrupt(&self) {
        if let Some(client) = &self.client {
            client.interrupt();
        }
    }

    pub fn next_delay(&self) -> Duration {
        let state = self.state.lock().unwrap();
        let now = Instant::now();
        let settings = &state.snapshot.settings;
        let interval = Duration::from_secs(settings.check_interval_secs.max(1));
        let debounce = state
            .policy
            .gap_since
            .filter(|_| state.snapshot.decision.reason == "debouncing")
            .map(|since| since + Duration::from_secs(settings.scale_up_debounce_secs));
        let idle = state
            .policy
            .idle_since
            .values()
            .map(|since| *since + Duration::from_secs(settings.idle_shutdown_secs));
        let reconnect_grace =
            Duration::from_secs(reconnect_grace_secs(settings.check_interval_secs));
        let disc_deadlines = state
            .unconnected_since
            .iter()
            .filter(|(id, _)| state.seen_connected.contains(*id))
            .map(|(_, since)| *since + reconnect_grace);
        [state.backoff.until, state.reconnect_until, debounce]
            .into_iter()
            .flatten()
            .chain(disc_deadlines)
            .chain(idle)
            .filter_map(|t| t.checked_duration_since(now))
            .fold(interval, Duration::min)
    }

    pub fn snapshot(&self, cluster: &WorkerCluster) -> AutoscalerSnapshot {
        let mut snapshot = self.state.lock().unwrap().snapshot.clone();
        if !snapshot.configured {
            let (demand, live, boot) = cluster.scaling_snapshot();
            let pool: Vec<_> = live
                .workers
                .iter()
                .flat_map(|worker| {
                    if worker.state == WorkerState::Active {
                        worker_capacity(worker, &demand)
                    } else {
                        worker_draining_capacity(worker, &demand)
                            .into_iter()
                            .collect()
                    }
                })
                .chain(boot)
                .collect();
            let candidate = Capacity::host(
                0,
                snapshot.settings.boot_estimate_secs as f64,
                0,
                WorkerCapabilities::new(false),
            );
            snapshot.decision = ScalingPolicy::default().decide(
                Instant::now(),
                &snapshot.settings,
                demand,
                &pool,
                &candidate,
                0,
            );
            snapshot.demand_cores = (snapshot.decision.demand_core_secs.ceil() as usize)
                .div_ceil(snapshot.settings.target_backlog_secs.max(1) as usize);
        } else if !snapshot.instances.is_empty() {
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
        release: Option<ReleaseAllInput>,
    ) -> Result<AutoscalerSnapshot> {
        for (field, value, min, max) in [
            (
                "max_instances",
                input.max_instances.map(|v| v as u64),
                0,
                16,
            ),
            ("idle_shutdown_secs", input.idle_shutdown_secs, 60, 86400),
            ("target_backlog_secs", input.target_backlog_secs, 1, 86400),
            ("check_interval_secs", input.check_interval_secs, 5, 300),
            ("boot_timeout_secs", input.boot_timeout_secs, 60, 1800),
            (
                "scale_up_debounce_secs",
                input.scale_up_debounce_secs,
                0,
                86400,
            ),
            ("boot_estimate_secs", input.boot_estimate_secs, 0, 86400),
        ] {
            if value.is_some_and(|n| !(min..=max).contains(&n)) {
                return Err(JobsError::Invalid(format!("{field} out of range")));
            }
        }
        let _guard = self.serial.lock().unwrap();
        let mut current = self.snapshot(cluster);
        let summary = if let Some(request) = &release {
            if request.preview {
                current.release_summary =
                    Some(current.summary(request.op_id.clone().unwrap_or_default()));
                return Ok(current);
            }
            let id = operation_id(request.op_id.as_deref())?;
            if let Some(receipt) = store.release_receipt(id)? {
                if receipt.worker_id.is_some() {
                    return Err(JobsError::Conflict("op_id already used".into()));
                }
                current.release_summary = Some(receipt);
                return Ok(current);
            }
            Some(current.summary(id.to_owned()))
        } else {
            None
        };
        let expected = release
            .as_ref()
            .and_then(|r| r.state_version)
            .or(input.state_version);
        if expected.is_some_and(|v| v != current.state_version) {
            return Err(JobsError::Conflict("autoscaler state changed".into()));
        }
        let mut saved = self.overrides.lock().unwrap();
        let next = AutoscalerSettingsOverride {
            state_version: Some(current.state_version + 1),
            enabled: if release.is_some() {
                Some(false)
            } else {
                input.enabled.or(saved.enabled)
            },
            scale_up_debounce_secs: input
                .scale_up_debounce_secs
                .or(saved.scale_up_debounce_secs),
            target_backlog_secs: input.target_backlog_secs.or(saved.target_backlog_secs),
            check_interval_secs: input.check_interval_secs.or(saved.check_interval_secs),
            boot_timeout_secs: input.boot_timeout_secs.or(saved.boot_timeout_secs),
            boot_estimate_secs: input.boot_estimate_secs.or(saved.boot_estimate_secs),
            max_instances: input.max_instances.or(saved.max_instances),
            idle_shutdown_secs: input.idle_shutdown_secs.or(saved.idle_shutdown_secs),
            allow_pay_as_you_go_fallback: input
                .allow_pay_as_you_go_fallback
                .or(saved.allow_pay_as_you_go_fallback),
        };
        store.save_autoscaler_change(&next, summary.as_ref(), current.configured)?;
        *saved = next;
        let mut state = self.state.lock().unwrap();
        state.snapshot.settings = AutoscalerRuntimeSettings::resolve(cfg, &saved);
        state.snapshot.state_version += 1;
        cluster.cloud_enabled.store(
            self.client.is_some()
                && state.snapshot.settings.enabled
                && state.snapshot.settings.max_instances > 0,
            Ordering::Release,
        );
        state.backoff = Default::default();
        state.snapshot.last_error = None;
        if !state.snapshot.settings.enabled || state.snapshot.settings.max_instances == 0 {
            state.snapshot.desired_instances = 0;
        }
        if release.is_some() {
            state.release_all = current.configured;
            state.snapshot.release_pending = current.configured;
            let live = cluster.snapshot();
            for w in &live.workers {
                if state
                    .snapshot
                    .instances
                    .iter()
                    .any(|i| matches_worker(&i.name, &i.instance_name, i.private_ip.as_deref(), w))
                {
                    cluster.drain_worker(w.worker_id);
                }
            }
            let state = &mut *state;
            for instance in &mut state.snapshot.instances {
                instance.overlay_worker(&live.workers);
                state.draining_ids.insert(instance.instance_id.clone());
                instance.lifecycle = ManagedInstanceLifecycle::Draining;
            }
            state.snapshot.release_summary = summary;
            state.snapshot.last_action = Some("已暂停自动扩缩容，正在排空并释放全部云实例".into());
        }
        drop(state);
        self.wake.notify_one();
        cluster.changed();
        Ok(self.snapshot(cluster))
    }

    pub fn release_worker(
        &self,
        store: &Store,
        cluster: &WorkerCluster,
        id: u64,
        input: WorkerActionInput,
    ) -> Result<ReleaseSummary> {
        let op_id = operation_id(input.op_id.as_deref())?;
        let _guard = self.serial.lock().unwrap();
        if let Some(summary) = store.release_receipt(op_id)? {
            if summary.worker_id == Some(id)
                && summary.session_id.as_deref() == Some(input.session_id.as_str())
            {
                return Ok(summary);
            }
            return Err(JobsError::Conflict("op_id already used".into()));
        }
        let live = cluster.snapshot();
        let worker = live
            .workers
            .iter()
            .find(|w| w.worker_id == id)
            .ok_or(JobsError::NotFound("worker"))?;
        if worker.hello.session_id != input.session_id {
            return Err(JobsError::Conflict("worker session changed".into()));
        }
        let conflict = || JobsError::Conflict("worker has no unique managed instance".into());
        let client = self.client.as_ref().ok_or_else(conflict)?;
        let instances = client
            .describe_managed_instances(None)
            .map_err(|e| JobsError::External(e.to_string()))?;
        let mut matching = instances.iter().filter(|i| {
            matches_worker(
                &i.host_name,
                &i.instance_name,
                i.private_ip.as_deref(),
                worker,
            )
        });
        let inst = matching.next().ok_or_else(conflict)?;
        if matching.next().is_some() || client.validate_owned(inst).is_err() {
            return Err(conflict());
        }
        let mut state = self.state.lock().unwrap();
        let target = &inst.instance_id;
        if state.draining_ids.contains(target) || state.release_all {
            return Err(JobsError::Conflict("instance already releasing".into()));
        }
        let mut summary = ReleaseSummary {
            op_id: op_id.to_owned(),
            worker_id: Some(id),
            session_id: Some(input.session_id.clone()),
            instance_ids: vec![target.clone()],
            active_batches: 0,
        };
        let version = state.snapshot.state_version + 1;
        cluster.release_worker(id, &input.session_id, input.state_version, |workers| {
            let mut sessions = workers.iter().filter(|w| {
                matches_worker(
                    &inst.host_name,
                    &inst.instance_name,
                    inst.private_ip.as_deref(),
                    w,
                )
            });
            let current = sessions.next().ok_or_else(conflict)?;
            if current.worker_id != id || sessions.next().is_some() {
                return Err(conflict());
            }
            summary.active_batches = current.active_batches;
            let now = Utc::now().to_rfc3339();
            let op = qsuite_storage::tasks::CloudInstanceOp {
                op_id: op_id.to_owned(),
                config_version: version,
                op_kind: "delete".into(),
                provider: "aliyun".into(),
                billing_kind: Some(
                    match inst.billing() {
                        CloudBillingKind::Spot => "spot",
                        CloudBillingKind::PayAsYouGo => "pay_as_you_go",
                    }
                    .into(),
                ),
                instance_type: Some(inst.instance_type.clone()),
                cloud_instance_id: Some(target.clone()),
                status: "pending".into(),
                error_message: None,
                created_at: now.clone(),
                updated_at: now,
            };
            self.pool.write_tx::<_, JobsError>(|tx| {
                Store::save_release_in(tx, &summary)?;
                qsuite_storage::tasks::TaskStore::upsert_cloud_instance_op_in(tx, &op)?;
                Ok(())
            })
        })?;
        state.draining_ids.insert(target.clone());
        state.snapshot.state_version = version;
        if let Some(view) = state
            .snapshot
            .instances
            .iter_mut()
            .find(|i| &i.instance_id == target)
        {
            view.lifecycle = ManagedInstanceLifecycle::Draining;
        }
        state.snapshot.last_action = Some(format!("正在排空并释放云实例 {target}"));
        self.wake.notify_one();
        Ok(summary)
    }

    pub fn error(&self, error: JobsError) {
        self.state.lock().unwrap().snapshot.last_error = Some(error.to_string());
    }

    #[cfg(test)]
    pub(crate) fn set_gap_since_for_test(&self, since: Option<Instant>) {
        self.state.lock().unwrap().policy.gap_since = since;
    }

    #[cfg(test)]
    pub(crate) fn gap_since_for_test(&self) -> Option<Instant> {
        self.state.lock().unwrap().policy.gap_since
    }

    #[cfg(test)]
    pub(crate) fn mark_draining_for_test(&self, instance_id: &str) {
        self.state
            .lock()
            .unwrap()
            .draining_ids
            .insert(instance_id.to_owned());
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
                    if self.inst.cpu > 0 {
                        self.inst.cpu
                    } else {
                        infer_instance_vcpus(&self.inst.instance_type)
                    }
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
            worker_id: self.worker.map(|w| w.worker_id),
            session_id: self.worker.map(|w| w.hello.session_id.clone()),
            active_batches: self.worker.map_or(0, |w| w.active_batches),
            idle_secs: state
                .policy
                .idle_since
                .get(id)
                .map(|since| now.duration_since(*since).as_secs()),
            created_at: inst.created_at.map(|t| t.to_rfc3339()),
        }
    }
}

pub(crate) fn cloud_capabilities_for_instance(instance_type: &str) -> WorkerCapabilities {
    let mut caps = WorkerCapabilities::new(true);
    caps.target_abi = qsuite_worker_proto::WorkerTargetAbi::for_target("linux", "x86_64");
    let lower = instance_type.to_ascii_lowercase();
    let family = lower.split('.').nth(1).unwrap_or("");
    if family.starts_with("gn")
        || family.starts_with("vgn")
        || family.starts_with("ebmgn")
        || family.starts_with("sccgn")
    {
        caps.gru_backend = qsuite_worker_proto::GruBackendCapability::Cuda;
    }
    caps
}

fn estimated_memory(ty: &str) -> u64 {
    let ratio = match ty.split('.').nth(1).and_then(|s| s.chars().next()) {
        Some('r') => 8192,
        Some('g') => 4096,
        _ => 2048,
    };
    infer_instance_vcpus(ty) as u64 * ratio * 4 / 5
}

fn worker_host_capacity(
    w: &WorkerNodeSnapshot,
    d: &crate::SchedulerDemandSnapshot,
    accepts_new_queued: bool,
) -> Capacity {
    let threads = match w.telemetry.effective_threads {
        0 => w.hello.compute_threads,
        n => n.min(w.hello.compute_threads),
    };
    let (
        safe_memory_mb,
        memory_mb,
        resident_mem_mb,
        reclaimable_cache_mb,
        memory_pressure,
        releases,
    ) = if let Some(budget) = d.host_budgets.get(&w.worker_id) {
        (
            budget.effective_safe_mb,
            budget.idle_mem_limit_mb,
            budget.resident_mem_mb,
            budget.reclaimable_cache_mb,
            budget.memory_pressure,
            budget.releases.clone(),
        )
    } else {
        let safe_memory_mb = if w.telemetry.memory_safe_limit_mb > 0 {
            w.telemetry
                .memory_safe_limit_mb
                .min(w.hello.memory_limit_mb)
        } else {
            w.hello.memory_limit_mb
        };
        let memory_mb = safe_memory_mb.saturating_sub(w.telemetry.non_reclaimable_baseline_mb);
        let resident_mem_mb = w.telemetry.memory_used_mb;
        let reclaimable_cache_mb = if w.active_batches == 0 {
            w.telemetry
                .reclaimable_cache_mb
                .min(w.telemetry.memory_used_mb)
        } else {
            0
        };
        let memory_pressure =
            w.telemetry.memory_pressure || w.telemetry.wait_reason.as_deref() == Some("memory");
        let releases = d
            .releases
            .get(&w.worker_id)
            .into_iter()
            .flatten()
            .map(|&(rel_threads, ready_secs)| HostRelease {
                threads: rel_threads,
                ready_secs,
                reserved_mem_mb: 0,
            })
            .collect();
        (
            safe_memory_mb,
            memory_mb,
            resident_mem_mb,
            reclaimable_cache_mb,
            memory_pressure,
            releases,
        )
    };
    Capacity {
        worker_id: Some(w.worker_id),
        threads,
        ready_secs: 0.,
        memory_mb,
        safe_memory_mb,
        resident_mem_mb,
        reclaimable_cache_mb,
        memory_pressure,
        accepts_new_queued,
        releases,
        capabilities: w.hello.capabilities.clone(),
    }
}

pub(crate) fn worker_capacity(
    w: &WorkerNodeSnapshot,
    d: &crate::SchedulerDemandSnapshot,
) -> Vec<Capacity> {
    if w.state != WorkerState::Active {
        return vec![];
    }
    vec![worker_host_capacity(w, d, true)]
}

pub(crate) fn worker_draining_capacity(
    w: &WorkerNodeSnapshot,
    d: &crate::SchedulerDemandSnapshot,
) -> Option<Capacity> {
    (w.active_batches > 0 || d.has_in_flight_for(w.worker_id))
        .then(|| worker_host_capacity(w, d, false))
}

fn blocks_delete(state: WorkerState, active: usize, drain_complete: bool) -> bool {
    state == WorkerState::Active || active > 0 || !drain_complete
}
#[test]
fn draining_with_no_batches_still_requires_acknowledgment() {
    assert!(blocks_delete(WorkerState::Draining, 0, false));
    assert!(blocks_delete(WorkerState::Active, 0, true));
    assert!(blocks_delete(WorkerState::Draining, 1, true));
    assert!(!blocks_delete(WorkerState::Draining, 0, true));
}

struct Plan {
    launches: Vec<Vec<String>>,
    fallback: bool,
    delete: Vec<CloudInstance>,
}

const CONCENTRATE_HORIZON_SECS: u64 = 15;
const VANISHED_OFFLINE_CLEAR_WINDOW: Duration = Duration::from_secs(300);
impl State {
    fn plan(
        &mut self,
        cfg: &JobsConfig,
        cluster: &WorkerCluster,
        pending_ops: &[qsuite_storage::tasks::CloudInstanceOp],
        mut instances: Vec<CloudInstance>,
    ) -> Plan {
        let now = Instant::now();
        #[cfg(test)]
        let now = cluster.scaling_time.lock().unwrap().unwrap_or(now);
        let utc = Utc::now();
        let config = &cfg.autoscaler;
        let settings = &self.snapshot.settings;
        let boot = settings.boot_timeout_secs;
        let (demand, cluster_status, local_boot) = cluster.scaling_snapshot();
        let workers = &cluster_status.workers;

        for inst in &instances {
            self.pending.remove(&inst.instance_id);
        }
        instances.extend(self.pending.values().cloned());
        let ids: HashSet<_> = instances.iter().map(|i| i.instance_id.as_str()).collect();
        self.first_seen.retain(|id, _| ids.contains(id.as_str()));
        self.seen_connected.retain(|id| ids.contains(id.as_str()));
        self.unconnected_since
            .retain(|id, _| ids.contains(id.as_str()));
        self.policy
            .idle_since
            .retain(|id, _| ids.contains(id.as_str()));
        self.draining_ids.retain(|id| ids.contains(id.as_str()));

        self.managed_workers.clear();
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
        let mut live_names = HashSet::new();
        for node in &nodes {
            let names = self
                .known_instance_names
                .entry(node.inst.instance_id.clone())
                .or_default();
            for candidate in [
                node.inst.host_name.as_str(),
                node.inst.instance_name.as_str(),
            ]
            .into_iter()
            .chain(node.worker.map(|w| w.hello.name.as_str()))
            {
                if !candidate.is_empty() {
                    names.insert(candidate.to_owned());
                    live_names.insert(candidate.to_owned());
                }
            }
        }
        self.known_instance_names.retain(|id, names| {
            if ids.contains(id.as_str()) {
                true
            } else {
                for name in names.drain() {
                    self.recently_vanished_names.insert(name, now);
                }
                false
            }
        });
        self.recently_vanished_names.retain(|name, at| {
            !live_names.contains(name) && now.duration_since(*at) <= VANISHED_OFFLINE_CLEAR_WINDOW
        });
        let clear_names: HashSet<String> = self.recently_vanished_names.keys().cloned().collect();
        cluster.clear_offline_worker_names(&clear_names);
        for op in pending_ops {
            if op.op_kind == "delete"
                && let Some(id) = &op.cloud_instance_id
            {
                self.draining_ids.insert(id.clone());
            }
        }
        let reconnect_grace = reconnect_grace_secs(settings.check_interval_secs);
        for node in &nodes {
            let inst = node.inst;
            let id = &inst.instance_id;
            let first = *self.first_seen.entry(id.clone()).or_insert(now);
            let age = inst.created_at.map_or_else(
                || now.duration_since(first).as_secs(),
                |t| (utc - t).num_seconds().max(0) as u64,
            );
            let reconnecting = if node.worker.is_some() {
                self.seen_connected.insert(id.clone());
                self.unconnected_since.remove(id);
                false
            } else if self.seen_connected.contains(id) {
                let since = *self.unconnected_since.entry(id.clone()).or_insert(now);
                inst.status != "Stopped" && now.duration_since(since).as_secs() < reconnect_grace
            } else {
                !matches!(inst.status.as_str(), "Stopped" | "Pending")
                    && self.reconnect_until.is_some_and(|t| now < t)
            };
            if self.release_all
                || (node.worker.is_none()
                    && ((inst.status == "Stopped" && age >= 60.min(boot))
                        || (!reconnecting && (age >= boot || self.seen_connected.contains(id)))))
            {
                self.draining_ids.insert(id.clone());
            }
        }
        let unresolved = pending_ops
            .iter()
            .filter(|op| op.op_kind == "create")
            .count();

        let mut available: Vec<_> = nodes
            .iter()
            .filter(|n| !self.draining_ids.contains(&n.inst.instance_id))
            .collect();
        available.sort_by_key(|n| {
            (
                n.worker.is_none_or(|w| w.state != WorkerState::Active),
                n.worker
                    .is_none_or(|w| w.active_batches == 0 && w.telemetry.warm_scopes.is_empty()),
                std::cmp::Reverse(n.cores()),
                std::cmp::Reverse(
                    self.policy
                        .idle_since
                        .get(&n.inst.instance_id)
                        .copied()
                        .unwrap_or(now),
                ),
                &n.inst.instance_id,
            )
        });
        if available.len() > settings.max_instances {
            for node in available.drain(settings.max_instances..) {
                self.draining_ids.insert(node.inst.instance_id.clone());
            }
        }
        let mut pool: Vec<_> = workers
            .iter()
            .filter(|w| {
                !self.managed_workers.contains(&w.worker_id)
                    && (w.hello.kind == WorkerKind::Remote || cluster_status.local_enabled)
            })
            .flat_map(|w| {
                if w.state == WorkerState::Active {
                    worker_capacity(w, &demand)
                } else {
                    worker_draining_capacity(w, &demand).into_iter().collect()
                }
            })
            .chain(local_boot)
            .collect();
        // Include draining/retired cloud workers that still carry in-flight work as
        // fixed non-accepting hosts so simulate_work computes exact finite ETAs without
        // routing any new queued work to them or counting them as active cloud capacity.
        for node in &nodes {
            let is_draining = self.draining_ids.contains(&node.inst.instance_id)
                || node.worker.is_some_and(|w| w.state != WorkerState::Active);
            if is_draining
                && let Some(w) = node.worker
                && let Some(cap) = worker_draining_capacity(w, &demand)
            {
                pool.push(cap);
            }
        }
        let (verified_specs, disabled_specs) = config
            .aliyun
            .as_ref()
            .map_or_else(|| (Vec::new(), Vec::new()), specs::resolve_instance_specs);
        let mut surplus = HashSet::new();
        let mut candidates = vec![];
        let mut groups = Vec::new();
        for node in &available {
            let start = pool.len();
            if let Some(w) = node.worker {
                pool.extend(worker_capacity(w, &demand));
            } else {
                let age = node.inst.created_at.map_or_else(
                    || {
                        now.duration_since(self.first_seen[&node.inst.instance_id])
                            .as_secs()
                    },
                    |t| (utc - t).num_seconds().max(0) as u64,
                );
                pool.push(Capacity::host(
                    node.cores(),
                    settings.boot_estimate_secs.saturating_sub(age).max(1) as f64,
                    if node.inst.memory == 0 {
                        estimated_memory(&node.inst.instance_type)
                    } else {
                        node.inst.memory * 4 / 5
                    },
                    cloud_capabilities_for_instance(&node.inst.instance_type),
                ));
            }
            groups.push(start..pool.len());
        }
        let retained = solver::retained(&demand, &pool, &groups, settings.target_backlog_secs);
        for (node, &keep) in available.iter().zip(&retained) {
            let id = &node.inst.instance_id;
            let extra = !keep;
            if extra {
                candidates.push(id.clone());
            }
            if self.policy.idle_expired(
                id,
                extra && node.worker.is_some_and(|w| w.active_batches == 0),
                now,
                settings.idle_shutdown_secs,
            ) {
                self.draining_ids.insert(id.clone());
            }
        }
        let horizon = settings.target_backlog_secs.min(CONCENTRATE_HORIZON_SECS);
        let mut retained_dispatch = if horizon == settings.target_backlog_secs {
            retained.clone()
        } else {
            solver::retained(&demand, &pool, &groups, horizon)
        };
        let has_fixed = groups.first().is_some_and(|first| first.start > 0);
        if !has_fixed
            && !retained_dispatch.iter().any(|&keep| keep)
            && let Some(anchor) = available
                .iter()
                .position(|n| n.worker.is_some_and(|w| w.state == WorkerState::Active))
        {
            retained_dispatch[anchor] = true;
        }
        for (node, &keep) in available.iter().zip(&retained_dispatch) {
            if !keep && let Some(w) = node.worker {
                surplus.insert(w.worker_id);
            }
        }
        cluster.concentrate(surplus);
        let active_cloud_instances = available
            .iter()
            .zip(&groups)
            .filter(|(node, g)| {
                !self.draining_ids.contains(&node.inst.instance_id)
                    && pool[(*g).clone()]
                        .iter()
                        .any(|c| c.accepts_new_queued && c.threads > 0)
            })
            .count();
        let (mut decision, mut launch_plans) = self.policy.decide_multi_slice_for_cluster(
            now,
            settings,
            demand,
            &pool,
            &verified_specs,
            disabled_specs,
            nodes.len(),
            active_cloud_instances,
        );
        decision.scale_down_candidates = candidates;
        decision.pending_operations = pending_ops.len();
        if let Some(plan) = decision.shadow_plan.as_ref()
            && (!plan.unsolvable_groups.is_empty() || !plan.disabled_specs.is_empty())
        {
            tracing::warn!(
                requested = decision.requested_instances,
                unsolvable = plan.unsolvable_groups.len(),
                disabled_specs = plan.disabled_specs.len(),
                reason = %decision.reason,
                "autoscaler multi-slice plan encountered unsolvable groups or disabled specs"
            );
        }
        if unresolved > 0
            || self.backoff.until.is_some_and(|t| t > now)
            || (self.release_all && !nodes.is_empty() && decision.requested_instances > 0)
        {
            decision.requested_instances = 0;
            decision.projected_eta_secs = decision.eta_secs;
            decision.reason = if unresolved > 0 || self.release_all {
                "reconciling"
            } else {
                "backoff"
            }
            .into();
            launch_plans.clear();
        }
        let mut launches = Vec::with_capacity(decision.requested_instances);
        for spec_plan in launch_plans {
            let mut types = Vec::with_capacity(1 + spec_plan.fallback_types.len());
            types.push(spec_plan.instance_type);
            types.extend(spec_plan.fallback_types);
            for _ in 0..spec_plan.count {
                launches.push(types.clone());
            }
        }
        self.snapshot.demand_cores = (decision.demand_core_secs.ceil() as usize)
            .div_ceil(settings.target_backlog_secs.max(1) as usize);
        self.snapshot.desired_instances =
            retained.iter().filter(|&&keep| keep).count() + decision.requested_instances;
        self.snapshot.decision = decision;
        let mut delete = vec![];
        for node in &nodes {
            let id = &node.inst.instance_id;
            if !self.draining_ids.contains(id) {
                continue;
            }
            self.policy.idle_since.remove(id);
            let mut busy = false;
            for w in workers.iter().filter(|w| {
                matches_worker(
                    &node.inst.host_name,
                    &node.inst.instance_name,
                    node.inst.private_ip.as_deref(),
                    w,
                )
            }) {
                if self.release_all {
                    if w.state == WorkerState::Active || !cluster.is_drain_complete(w.worker_id) {
                        cluster.drain_worker(w.worker_id);
                    }
                } else if w.state == WorkerState::Active {
                    cluster.retire_worker(w.worker_id);
                }
                busy |= blocks_delete(
                    w.state,
                    w.active_batches,
                    cluster.is_drain_complete(w.worker_id),
                );
            }
            if !busy && !self.pending.contains_key(id) {
                delete.push(node.inst.clone());
            }
        }
        let views: Vec<_> = nodes.iter().map(|n| n.view(self, now)).collect();
        let identity = |i: &ManagedInstanceView| (i.instance_id.clone(), i.lifecycle, i.worker_id);
        if self
            .snapshot
            .instances
            .iter()
            .map(identity)
            .ne(views.iter().map(identity))
        {
            self.snapshot.state_version += 1;
        }
        self.snapshot.instances = views;
        Plan {
            launches,
            fallback: settings.allow_pay_as_you_go_fallback,
            delete,
        }
    }
}

impl CloudAutoscaler {
    fn observe_workers(&self, cluster: &WorkerCluster) {
        let live = cluster.snapshot();
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        let state = &mut *state;
        for inst in &state.snapshot.instances {
            let id = &inst.instance_id;
            let connected = find_worker(
                &live.workers,
                &inst.name,
                &inst.instance_name,
                inst.private_ip.as_deref(),
            )
            .is_some();
            if connected {
                state.seen_connected.insert(id.clone());
                state.unconnected_since.remove(id);
            } else if state.seen_connected.contains(id) {
                state.unconnected_since.entry(id.clone()).or_insert(now);
            }
        }
    }

    pub fn reconcile(
        &self,
        cfg: &JobsConfig,
        cluster: &WorkerCluster,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<()> {
        let Some(client) = &self.client else {
            return Ok(());
        };
        let _guard = self.serial.lock().unwrap();
        client.resume();
        let stopping = || *shutdown.borrow() || shutdown.has_changed().is_err();
        if stopping() {
            return Ok(());
        }
        self.observe_workers(cluster);
        let mut instances = client
            .describe_managed_instances(None)
            .map_err(|e| JobsError::External(e.to_string()))?;
        let mut error = None;
        instances.retain(|i| match client.validate_owned(i) {
            Ok(()) => true,
            Err(e) => {
                error = Some(e.to_string());
                false
            }
        });

        let journal = Journal {
            pool: self.pool.clone(),
            version: self.state.lock().unwrap().snapshot.state_version,
        };
        let mut pending = Vec::new();
        let timeout = self
            .state
            .lock()
            .unwrap()
            .snapshot
            .settings
            .boot_timeout_secs;
        for op in journal.reconcile(&instances)? {
            let age = chrono::DateTime::parse_from_rfc3339(&op.created_at)
                .map_or(0, |t| (Utc::now() - t.to_utc()).num_seconds().max(0) as u64);
            if op.op_kind != "create" || age < timeout || error.is_some() {
                pending.push(op);
                continue;
            }
            let found = client
                .describe_managed_instances(Some(&op.op_id))
                .map_err(|e| JobsError::External(e.to_string()))?;
            if found.is_empty() {
                if let Some(id) = &op.cloud_instance_id {
                    self.state.lock().unwrap().pending.remove(id);
                }
                journal.finish(
                    op,
                    "absent",
                    Some("启动超时，按所有权与操作标签复查无实例".into()),
                )?;
            } else {
                pending.push(op);
            }
        }
        let reclaimed = if error.is_none() {
            journal.detect_reclaimed(&instances)?
        } else {
            Vec::new()
        };
        let plan = {
            let mut state = self.state.lock().unwrap();
            if stopping() {
                return Ok(());
            }
            client.resume();
            cluster.cloud_enabled.store(
                state.snapshot.settings.enabled && state.snapshot.settings.max_instances > 0,
                Ordering::Release,
            );
            let mut plan = state.plan(cfg, cluster, &pending, instances);
            if error.is_some() {
                plan.launches.clear();
                state.snapshot.decision.requested_instances = 0;
                state.snapshot.decision.reason = "ownership_mismatch".into();
            }
            if state.release_all && state.snapshot.instances.is_empty() && pending.is_empty() {
                self.pool.write_tx(|tx| {
                    tx.execute(
                        "DELETE FROM settings WHERE key='autoscaler_release_pending'",
                        [],
                    )
                })?;
                state.release_all = false;
                state.snapshot.release_pending = false;
                state.snapshot.state_version += 1;
            }
            let action = if state.snapshot.decision.requested_instances > 0 {
                "create"
            } else if !plan.delete.is_empty() {
                "delete"
            } else {
                "hold"
            };
            let current_key = (action.to_owned(), state.snapshot.decision.reason.clone());
            let record_event =
                action != "hold" || state.last_audited_decision.as_ref() != Some(&current_key);
            let d = &state.snapshot.decision;
            journal.record_reclaimed(&reclaimed, d)?;
            journal.audit(
                d,
                &plan.delete,
                d.reason == "at_capacity"
                    && d.gap_duration_secs >= state.snapshot.settings.scale_up_debounce_secs,
                record_event,
            )?;
            if record_event {
                state.last_audited_decision = Some(current_key);
            }
            plan
        };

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
                ) && blocks_delete(
                    w.state,
                    w.active_batches,
                    cluster.is_drain_complete(w.worker_id),
                )
            }) {
                self.wake.notify_one();
                continue;
            }
            let id = &inst.instance_id;
            let op = if let Some(op) = pending
                .iter()
                .find(|o| o.op_kind == "delete" && o.cloud_instance_id.as_ref() == Some(id))
            {
                let age = chrono::DateTime::parse_from_rfc3339(&op.updated_at)
                    .map_or(30, |t| (Utc::now() - t.to_utc()).num_seconds());
                if age < 30 && (op.status == "accepted" || op.error_message.is_some()) {
                    continue;
                }
                op.clone()
            } else {
                let token =
                    aliyun::random_hex::<16>().map_err(|e| JobsError::External(e.to_string()))?;
                let billing = match inst.billing() {
                    CloudBillingKind::Spot => "spot",
                    CloudBillingKind::PayAsYouGo => "pay_as_you_go",
                };
                journal.begin(&token, billing, &inst.instance_type, Some(id))?
            };
            match client.delete_managed_instance(&inst) {
                Ok(()) => {
                    journal.finish(op, "accepted", None)?;
                    self.state.lock().unwrap().snapshot.last_action =
                        Some(format!("已请求释放云实例 {id}"));
                    self.wake.notify_one();
                }
                Err(e) => {
                    journal.finish(op, "pending", Some(e.to_string()))?;
                    error = Some(e.to_string());
                }
            }
        }
        for instance_types in &plan.launches {
            if stopping() {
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
            let result = client.launch_worker(plan.fallback, port, token, &journal, instance_types);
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
                    state.snapshot.decision.pending_operations += 1;
                    state.snapshot.instances.push(view);
                    state.snapshot.state_version += 1;
                    state.pending.insert(inst.instance_id.clone(), inst);
                }
                Err(e) => {
                    let msg = e.to_string();
                    journal.failure_alert(true, Some(&msg))?;
                    state.backoff.fail();
                    state.snapshot.last_error = Some(msg);
                    return Ok(());
                }
            }
        }
        let mut state = self.state.lock().unwrap();
        if state.backoff.until.is_some_and(|t| t <= Instant::now()) {
            state.backoff.until = None;
        }
        if state.backoff.until.is_none() || error.is_some() {
            let active_detail = error
                .as_deref()
                .or_else(|| pending.iter().find_map(|op| op.error_message.as_deref()));
            journal.failure_alert(active_detail.is_some(), active_detail)?;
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
        private_ip: Some("127.0.0.1".into()),
        billing: CloudBillingKind::Spot,
        lifecycle: ManagedInstanceLifecycle::Running,
        vcpus: 2,
        memory_mb: 1024,
        worker_connected: false,
        worker_id: None,
        session_id: None,
        active_batches: 0,
        idle_secs: None,
        created_at: None,
    };
    let mut worker = WorkerNodeSnapshot {
        state_version: 1,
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
            combine_slots: 1,
            scratch_volume_id: None,
            scratch_total_bytes: 0,
            scratch_reserve_bytes: 0,
        },
        peer_addr: "127.0.0.1:1".parse().unwrap(),
        connected_at: Utc::now(),
        state: WorkerState::Active,
        active_batches: 3,
        telemetry: Default::default(),
        active_jobs: Default::default(),
        active_task_ids: Default::default(),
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

#[cfg(test)]
pub(crate) fn plan_four_workers(cfg: &JobsConfig, cluster: &WorkerCluster) -> AutoscalerSnapshot {
    let release_all = false;
    let snapshot = AutoscalerSnapshot {
        state_version: Utc::now().timestamp_micros(),
        release_pending: release_all,
        configured: true,
        settings: AutoscalerRuntimeSettings {
            target_backlog_secs: 300,
            max_instances: 4,
            ..Default::default()
        },
        defaults: Default::default(),
        provider: None,
        desired_instances: 0,
        demand_cores: 0,
        decision: Default::default(),
        release_summary: None,
        instances: vec![],
        last_action: None,
        last_error: None,
    };

    let mut state = State {
        snapshot,
        release_all,
        reconnect_until: None,
        managed_workers: vec![],
        draining_ids: Default::default(),
        first_seen: Default::default(),
        seen_connected: Default::default(),
        unconnected_since: Default::default(),
        known_instance_names: Default::default(),
        recently_vanished_names: Default::default(),
        policy: Default::default(),
        pending: Default::default(),
        backoff: Default::default(),
        last_audited_decision: None,
    };
    let instances = (2..=5)
        .map(|id| CloudInstance {
            instance_id: format!("i-{id}"),
            private_ip: Some("127.0.0.1".into()),
            host_name: id.to_string(),
            instance_name: id.to_string(),
            status: "Running".into(),
            ..Default::default()
        })
        .collect();
    state.plan(cfg, cluster, &[], instances);
    state.snapshot
}

#[test]
fn vanished_cloud_instances_clear_offline_worker_alerts_in_both_orders() {
    use qsuite_storage::{PathSource, StorageLayout, sqlite::SqlitePool};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
    cfg.worker.local_enabled = false;
    let pool = SqlitePool::open_with_init(
        dir.path().join("autoscaler_offline.db"),
        &Default::default(),
        1,
        qsuite_storage::tasks::migrate_task_schema,
    )
    .unwrap();
    let cluster = WorkerCluster::new(&cfg, pool, Arc::default()).unwrap();

    let mut state = State {
        snapshot: AutoscalerSnapshot {
            state_version: 1,
            release_pending: false,
            configured: true,
            settings: AutoscalerRuntimeSettings::default(),
            defaults: Default::default(),
            provider: None,
            desired_instances: 0,
            demand_cores: 0,
            decision: Default::default(),
            release_summary: None,
            instances: vec![],
            last_action: None,
            last_error: None,
        },
        release_all: false,
        reconnect_until: None,
        managed_workers: vec![],
        draining_ids: Default::default(),
        first_seen: Default::default(),
        seen_connected: Default::default(),
        unconnected_since: Default::default(),
        known_instance_names: Default::default(),
        recently_vanished_names: Default::default(),
        policy: Default::default(),
        pending: Default::default(),
        backoff: Default::default(),
        last_audited_decision: None,
    };

    let inst = |id: &str, host: &str| CloudInstance {
        instance_id: id.into(),
        host_name: host.into(),
        instance_name: format!("ecs-{host}"),
        status: "Running".into(),
        ..Default::default()
    };

    // Empty set clear is a no-op.
    {
        let mut obs = cluster.observations.lock().unwrap();
        obs.offline.insert(999, "static-worker".into());
    }
    cluster.clear_offline_worker_names(&HashSet::new());
    assert!(
        cluster
            .observations
            .lock()
            .unwrap()
            .offline
            .contains_key(&999)
    );

    // 1. Still-running cloud instance keeps its offline alert.
    state.plan(
        &cfg,
        &cluster,
        &[],
        vec![
            inst("i-1", "qsuite-worker-a1"),
            inst("i-2", "qsuite-worker-b2"),
        ],
    );
    cluster
        .observations
        .lock()
        .unwrap()
        .offline
        .insert(101, "qsuite-worker-a1".into());
    state.plan(
        &cfg,
        &cluster,
        &[],
        vec![
            inst("i-1", "qsuite-worker-a1"),
            inst("i-2", "qsuite-worker-b2"),
        ],
    );
    {
        let obs = cluster.observations.lock().unwrap();
        assert!(obs.offline.contains_key(&101));
        assert!(obs.offline.contains_key(&999));
    }

    // 2. Disconnect-before-vanish clears i-1's offline alert; i-2 vanishes before heartbeat timeout.
    state.plan(&cfg, &cluster, &[], vec![]);
    {
        let obs = cluster.observations.lock().unwrap();
        assert!(!obs.offline.contains_key(&101));
        assert!(obs.offline.contains_key(&999));
    }

    // 3. Vanish-before-heartbeat-timeout clears i-2's delayed offline alert on the next reconcile.
    cluster
        .observations
        .lock()
        .unwrap()
        .offline
        .insert(102, "qsuite-worker-b2".into());
    state.plan(&cfg, &cluster, &[], vec![]);
    {
        let obs = cluster.observations.lock().unwrap();
        assert!(!obs.offline.contains_key(&102));
        assert!(obs.offline.contains_key(&999));
    }

    // 4. Entries older than VANISHED_OFFLINE_CLEAR_WINDOW expire cleanly.
    let expired = Instant::now()
        .checked_sub(VANISHED_OFFLINE_CLEAR_WINDOW + Duration::from_secs(1))
        .unwrap();
    state
        .recently_vanished_names
        .insert("qsuite-worker-expired".into(), expired);
    state.plan(&cfg, &cluster, &[], vec![]);
    assert!(
        !state
            .recently_vanished_names
            .contains_key("qsuite-worker-expired")
    );
    assert!(
        cluster
            .observations
            .lock()
            .unwrap()
            .offline
            .contains_key(&999)
    );
}
