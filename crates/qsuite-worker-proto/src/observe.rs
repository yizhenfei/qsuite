//! Process-local diagnostics only. No protocol fields or business callbacks.
use crate::{ComputeKind, ComputeRequest, QSUITE_BUILD_ID};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    hash::{BuildHasher, RandomState},
    io::Write,
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc::{SyncSender, sync_channel},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

// Keep frequent stage/span events typed. The consumer serializes each event
// once, without cloning its Value tree to build the outer JSON object.
#[derive(Serialize)]
#[serde(untagged)]
enum Fields {
    Stage {
        scope: Scope,
        stage: &'static str,
    },
    Span {
        scope: Scope,
        stage: &'static str,
        start_us: u64,
        status: &'static str,
    },
    Json(Value),
}

#[derive(Serialize)]
struct Event {
    event: &'static str,
    at_us: u64,
    utc_us: Option<u64>,
    built_us: u64,
    fields: Fields,
}

#[derive(Serialize)]
struct Row<'a> {
    qsuite_tail: u8,
    process: &'a str,
    build: &'a str,
    eligible: u64,
    sampled: u64,
    emitted: u64,
    dropped: u64,
    rate_dropped: u64,
    data: Event,
}

struct Sink {
    start: Instant,
    ttl: Duration,
    every: u64,
    gru: bool,
    rank: bool,
    tx: SyncSender<Event>,
}
static SINK: OnceLock<Option<Sink>> = OnceLock::new();
static DROPPED: AtomicU64 = AtomicU64::new(0);
static RATE_DROPPED: AtomicU64 = AtomicU64::new(0);
static ELIGIBLE: AtomicU64 = AtomicU64::new(0);
static SAMPLED: AtomicU64 = AtomicU64::new(0);
static EMITTED: AtomicU64 = AtomicU64::new(0);
static MINUTE: AtomicU64 = AtomicU64::new(0);

fn number(key: &str) -> Option<u64> {
    std::env::var(key).ok()?.parse().ok()
}

fn sink() -> Option<&'static Sink> {
    SINK.get_or_init(|| {
        let seconds = number("QSUITE_TAIL_SECS")?.min(86400);
        if seconds == 0 {
            return None;
        }
        let (tx, rx) = sync_channel(256);
        let instance = format!("{:016x}", RandomState::new().hash_one(std::process::id()));
        let build = tag(QSUITE_BUILD_ID);
        std::thread::Builder::new()
            .name("tail-log".into())
            .spawn(move || {
                // Never hold the global Rust stderr lock across a stalled write.
                #[cfg(unix)]
                let mut out = {
                    use std::os::fd::AsFd;
                    let Ok(fd) = std::io::stderr().as_fd().try_clone_to_owned() else {
                        return;
                    };
                    std::fs::File::from(fd)
                };
                #[cfg(not(unix))]
                let mut out = std::io::stderr();
                let mut bytes = Vec::with_capacity(1024);
                for data in rx {
                    let row = Row {
                        qsuite_tail: 1,
                        process: &instance,
                        build: &build,
                        eligible: ELIGIBLE.load(Relaxed),
                        sampled: SAMPLED.load(Relaxed),
                        emitted: EMITTED.load(Relaxed),
                        dropped: DROPPED.load(Relaxed),
                        rate_dropped: RATE_DROPPED.load(Relaxed),
                        data,
                    };
                    if !write_row(&mut out, &mut bytes, &row) {
                        DROPPED.fetch_add(1, Relaxed);
                        break;
                    }
                    EMITTED.fetch_add(1, Relaxed);
                }
            })
            .ok()?;
        Some(Sink {
            start: Instant::now(),
            ttl: Duration::from_secs(seconds),
            every: number("QSUITE_TAIL_EVERY").unwrap_or(16).max(1),
            gru: number("QSUITE_TAIL_GRU") != Some(0),
            rank: number("QSUITE_TAIL_RANK") != Some(0),
            tx,
        })
    })
    .as_ref()
    .filter(|s| s.start.elapsed() < s.ttl)
}

fn write_row(out: &mut impl Write, bytes: &mut Vec<u8>, row: &impl Serialize) -> bool {
    bytes.clear();
    if serde_json::to_writer(&mut *bytes, row).is_err() {
        return false;
    };
    bytes.push(b'\n');
    out.write_all(bytes).is_ok()
}

pub fn enabled() -> bool {
    sink().is_some()
}
pub fn us(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}
pub fn offset(t: Instant) -> Option<u64> {
    sink().map(|s| us(t.saturating_duration_since(s.start)))
}
pub fn now() -> Option<u64> {
    sink().map(|s| us(s.start.elapsed()))
}
fn utc() -> Option<u64> {
    SystemTime::now().duration_since(UNIX_EPOCH).ok().map(us)
}
fn enqueue<T>(tx: &SyncSender<T>, row: T) {
    if tx.try_send(row).is_err() {
        DROPPED.fetch_add(1, Relaxed);
    }
}
pub fn event(name: &'static str, fields: impl FnOnce() -> Value) {
    if let Some(s) = sink() {
        emit(s, name, us(s.start.elapsed()), fields);
    }
}

fn emit(s: &Sink, name: &'static str, at: u64, fields: impl FnOnce() -> Value) {
    let utc_us = utc();
    send_event(s, name, at, utc_us, Fields::Json(fields()));
}

fn send_event(s: &Sink, event: &'static str, at_us: u64, utc_us: Option<u64>, fields: Fields) {
    let built = s.start.elapsed();
    if built < s.ttl {
        enqueue(
            &s.tx,
            Event {
                event,
                at_us,
                utc_us,
                built_us: us(built),
                fields,
            },
        );
    }
}
fn tag(value: &str) -> String {
    let hash = Sha256::digest(value.as_bytes());
    format!("{:x}", hash).chars().take(32).collect()
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct Scope {
    pub task_id: Option<i64>,
    pub run_epoch: Option<i64>,
    pub set_id: Option<i64>,
    pub segment: Option<i32>,
    pub window: Option<usize>,
    pub prefetch: bool,
    pub wave: Option<usize>,
    pub comparison: Option<&'static str>,
    pub model: Option<usize>,
    pub continuation: Option<i64>,
    pub h: Option<usize>,
}
impl Scope {
    pub fn task(id: i64, epoch: i64) -> Self {
        Self {
            task_id: Some(id),
            run_epoch: Some(epoch),
            ..Default::default()
        }
    }
    pub fn mark(self, stage: &'static str) {
        if let Some(s) = sink() {
            send_event(
                s,
                "stage",
                us(s.start.elapsed()),
                utc(),
                Fields::Stage { scope: self, stage },
            );
        }
    }
    pub fn span(self, stage: &'static str) -> Span {
        Span {
            scope: self,
            stage,
            start: now(),
            status: "interrupted",
        }
    }
}

pub struct Span {
    scope: Scope,
    stage: &'static str,
    start: Option<u64>,
    pub status: &'static str,
}
impl Drop for Span {
    fn drop(&mut self) {
        if let Some(start_us) = self.start
            && let Some(s) = sink()
        {
            send_event(
                s,
                "span",
                us(s.start.elapsed()),
                utc(),
                Fields::Span {
                    scope: self.scope,
                    stage: self.stage,
                    start_us,
                    status: self.status,
                },
            );
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Key {
    pub session: String,
    pub req_id: u64,
}
impl Key {
    pub fn new(session: &str, req_id: u64) -> Self {
        Self {
            session: tag(session),
            req_id,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Action {
    pub kind: ComputeKind,
    pub action: &'static str,
    pub g: Option<usize>,
    pub expressions: Option<usize>,
    pub fold_start: Option<usize>,
    pub fold_end: Option<usize>,
    pub total_folds: Option<usize>,
    pub offset: Option<usize>,
    pub seeds: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queries: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub targets: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pairs: Option<usize>,
}

impl Action {
    pub fn new(req: &ComputeRequest) -> Self {
        let mut a = Self {
            kind: req.kind(),
            action: "request",
            g: None,
            expressions: None,
            fold_start: None,
            fold_end: None,
            total_folds: None,
            offset: None,
            seeds: None,
            queries: None,
            targets: None,
            pairs: None,
        };
        match req {
            ComputeRequest::PrepareGru(r) => {
                a.action = "prepare";
                a.offset = Some(r.fold_index_offset);
                a.seeds = Some(r.gru_config.gru.seeds.len());
            }
            ComputeRequest::FinalizeGru(r) => {
                a.action = "finalize";
                a.offset = Some(r.fold_index_offset);
                a.seeds = Some(r.gru_config.gru.seeds.len());
            }
            ComputeRequest::RunGruTrain(r) => {
                a.action = "train";
                a.offset = Some(r.fold_index_offset);
                a.seeds = Some(r.gru_config.gru.seeds.len());
            }
            ComputeRequest::RunGruShard(r) => {
                a.action = "shard";
                a.offset = Some(r.fold_index_offset);
                a.seeds = Some(r.gru_config.gru.seeds.len());
                a.fold_start = Some(r.fold_start);
                a.fold_end = Some(r.fold_end);
                a.total_folds = Some(r.total_folds);
            }
            ComputeRequest::ScreenTop5(r) => {
                a.g = Some(r.horizon);
                a.expressions = Some(r.items.len());
            }
            ComputeRequest::EvalSeeds(r) => a.expressions = Some(r.items.len()),
            ComputeRequest::EvalGru(r) => match &r.task {
                crate::GruEvalTask::CorrMatrix { queries, targets } => {
                    a.action = rank_corr_action(req).unwrap_or("request");
                    a.queries = Some(queries.len());
                    a.targets = Some(targets.len());
                    let pairs = if targets.is_empty() {
                        let n = queries.len();
                        n.saturating_mul(n.saturating_add(1)) / 2
                    } else {
                        queries
                            .iter()
                            .flat_map(|(q_id, _)| {
                                targets.iter().filter(move |(t_id, _)| q_id != t_id)
                            })
                            .count()
                    };
                    a.pairs = Some(pairs);
                }
                crate::GruEvalTask::CorrPairSpill { left, right } => {
                    a.action = rank_corr_action(req).unwrap_or("request");
                    a.queries = Some(1);
                    a.targets = Some(usize::from(left.0 != right.0));
                    a.pairs = Some(1);
                }
                _ => {}
            },
            _ => {}
        }
        a
    }
}

// Use the same key at both ends. The worker's final rate cap is independent.
fn selected(key: &Key, kind: ComputeKind, every: u64) -> bool {
    if every == 1
        || !matches!(
            kind,
            ComputeKind::ScreenTop5 | ComputeKind::EvalSeeds | ComputeKind::RankCorrelation
        )
    {
        return true;
    }
    // Sequential request IDs share a counter with other cluster IDs. Mix
    // the entire key before sampling, including the action discriminator.
    let hash = Sha256::new()
        .chain_update(key.session.as_bytes())
        .chain_update(key.req_id.to_le_bytes())
        .chain_update([kind as u8])
        .finalize();
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&hash[..8]);
    u64::from_le_bytes(bytes).is_multiple_of(every)
}
pub fn is_selected(key: &Key, kind: ComputeKind) -> bool {
    sink().is_some_and(|s| selected(key, kind, s.every))
}
pub fn sample(key: &Key, kind: ComputeKind, worker: bool) -> bool {
    let Some(s) = sink() else { return false };
    ELIGIBLE.fetch_add(1, Relaxed);
    if !selected(key, kind, s.every) {
        return false;
    }
    SAMPLED.fetch_add(1, Relaxed);
    if worker
        && !quota(
            &MINUTE,
            s.start.elapsed().as_secs() / 60,
            if matches!(kind, ComputeKind::RunGruTrain | ComputeKind::RunBacktest) {
                60
            } else {
                48
            },
        )
    {
        DROPPED.fetch_add(1, Relaxed);
        RATE_DROPPED.fetch_add(1, Relaxed);
        return false;
    }
    true
}
fn quota(counter: &AtomicU64, minute: u64, max: u64) -> bool {
    let base = minute.saturating_mul(64);
    let mut prev = counter.load(Relaxed);
    loop {
        let current = prev.max(base);
        if current >= base.saturating_add(max) {
            return false;
        }
        // Every failed exchange observes a strictly newer admission or minute.
        match counter.compare_exchange(prev, current + 1, Relaxed, Relaxed) {
            Ok(_) => return true,
            Err(actual) => prev = actual,
        }
    }
}

#[derive(Default, Debug, Clone, Serialize)]
pub struct RankCorrPoolPhase {
    pub executed: bool,
    pub wall_us: Option<u64>,
    pub pool_wall_us: Option<u64>,
    pub pool_busy_us: Option<u64>,
    pub pool_queue_us: Option<u64>,
    pub pool_queue_max_ms: Option<u64>,
    pub pool_tail_idle_ms: Option<u64>,
    pub pool_active_workers_max: Option<usize>,
}

#[derive(Default, Debug, Clone, Serialize)]
pub struct RankCorrPrepareStats {
    pub base_prepare_wall_us: Option<u64>,
    pub cache_lookup_wall_us: Option<u64>,
    pub unique_sources: usize,
    pub panel_cache_hits: usize,
    pub panel_cache_misses: usize,
    pub gru_miss_sources: usize,
    pub pool_miss_sources: usize,
    pub skipped_projection: Option<bool>,
    pub field_cache_hits: u64,
    pub field_cache_requests: u64,
}

#[derive(Default, Debug, Clone, Serialize)]
pub struct RankCorrGruProjectStats {
    pub executed: bool,
    pub completed_sources: usize,
    pub wall_us: Option<u64>,
    pub lease_wait_us: Option<u64>,
    pub ext_wall_us: Option<u64>,
    pub ext_busy_us: Option<u64>,
    pub ext_queue_us: Option<u64>,
    pub field_cache_hits: u64,
    pub field_cache_requests: u64,
}

#[derive(Default, Debug, Clone, Serialize)]
pub struct RankCorrPoolProjectStats {
    pub waves: usize,
    pub wave_size: usize,
    pub completed_sources: usize,
    #[serde(flatten)]
    pub pool: RankCorrPoolPhase,
    pub field_cache_hits: u64,
    pub field_cache_requests: u64,
}

#[derive(Default, Debug, Clone, Serialize)]
pub struct RankCorrPairwiseStats {
    pub pairs_planned: usize,
    pub pairs_completed: usize,
    #[serde(flatten)]
    pub pool: RankCorrPoolPhase,
}

#[derive(Default, Debug, Clone, Serialize)]
pub struct RankCorrSpillStats {
    pub same_factor: bool,
    pub base_prepare_wall_us: Option<u64>,
    pub left_visit_wall_us: Option<u64>,
    pub sync_wall_us: Option<u64>,
    pub right_visit_wall_us: Option<u64>,
    pub scratch_bytes_written: Option<u64>,
    pub pairs_planned: usize,
    pub pairs_completed: usize,
    #[serde(flatten)]
    pub pool: RankCorrPoolPhase,
    pub field_cache_hits: u64,
    pub field_cache_requests: u64,
}

/// Sentinel-backed atomic slots (`u64::MAX` means not evaluated).
pub struct RankCorrSpillProbe {
    pub base_prepare_wall_us: AtomicU64,
    pub left_visit_wall_us: AtomicU64,
    pub sync_wall_us: AtomicU64,
    pub right_visit_wall_us: AtomicU64,
    pub scratch_bytes_written: AtomicU64,
}

impl Default for RankCorrSpillProbe {
    fn default() -> Self {
        Self::new()
    }
}

impl RankCorrSpillProbe {
    pub fn new() -> Self {
        Self {
            base_prepare_wall_us: AtomicU64::new(u64::MAX),
            left_visit_wall_us: AtomicU64::new(u64::MAX),
            sync_wall_us: AtomicU64::new(u64::MAX),
            right_visit_wall_us: AtomicU64::new(u64::MAX),
            scratch_bytes_written: AtomicU64::new(u64::MAX),
        }
    }

    pub fn store_opt(slot: &AtomicU64, value: u64) {
        slot.store(value.min(u64::MAX - 1), Relaxed);
    }

    pub fn load_opt(slot: &AtomicU64) -> Option<u64> {
        let v = slot.load(Relaxed);
        (v != u64::MAX).then_some(v)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RankCorrObservation {
    pub mode: &'static str,
    pub manifest_wall_us: Option<u64>,
    pub entry_reserve_wall_us: Option<u64>,
    pub entry_memory_wait_us: Option<u64>,
    pub pool_threads: Option<usize>,
    pub effective_pool_threads: Option<usize>,
    pub total_field_cache_hits: Option<u64>,
    pub total_field_cache_requests: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepare: Option<RankCorrPrepareStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gru_project: Option<RankCorrGruProjectStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_project: Option<RankCorrPoolProjectStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pairwise: Option<RankCorrPairwiseStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spill: Option<RankCorrSpillStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed_phase: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<crate::ErrorKind>,
}

/// Single source-of-truth action discriminator for `RankCorrelation` payloads.
pub fn rank_corr_action(req: &ComputeRequest) -> Option<&'static str> {
    let ComputeRequest::EvalGru(r) = req else {
        return None;
    };
    match &r.task {
        crate::GruEvalTask::CorrMatrix { .. } => Some("corr_matrix"),
        crate::GruEvalTask::CorrPairSpill { .. } => Some("corr_pair_spill"),
        _ => None,
    }
}

impl RankCorrObservation {
    pub fn for_request(req: &ComputeRequest) -> Option<Self> {
        let mode = rank_corr_action(req)?;
        Some(Self {
            mode,
            manifest_wall_us: None,
            entry_reserve_wall_us: None,
            entry_memory_wait_us: None,
            pool_threads: None,
            effective_pool_threads: None,
            total_field_cache_hits: None,
            total_field_cache_requests: None,
            prepare: None,
            gru_project: None,
            pool_project: None,
            pairwise: None,
            spill: None,
            failed_phase: None,
            error_kind: None,
        })
    }
}

#[derive(Default)]
pub struct Probe {
    pub gru: Option<qsuite_gru::TrainObservation>,
    pub rank: Option<std::sync::Arc<qsuite_factor::RankObservation>>,
    pub rank_corr: Option<RankCorrObservation>,
    pub lease: Option<Value>,
}
/// Submission is to the ordered report buffer. Only the controller knows
/// whether a frame was actually received, validated and accepted.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Debug)]
#[serde(rename_all = "snake_case")]
pub enum ReplyState {
    Submitted,
    CasFailed,
    Fallback,
    SendFailed,
}

pub struct WorkerSample {
    key: Key,
    action: Action,
    pub probe: Probe,
    start: Instant,
    queue_us: u64,
}
impl WorkerSample {
    pub fn begin(
        session: &str,
        req_id: u64,
        req: &ComputeRequest,
        queued: Instant,
        start: Instant,
    ) -> Option<Self> {
        let s = sink()?;
        let kind = req.kind();
        if !matches!(
            kind,
            ComputeKind::RunGruTrain
                | ComputeKind::PrepareGru
                | ComputeKind::FinalizeGru
                | ComputeKind::PrepareSeedEval
                | ComputeKind::PrepareCombine
                | ComputeKind::RunCombine
                | ComputeKind::FinalizeCombine
                | ComputeKind::RunBacktest
                | ComputeKind::RunCryptoBacktest
                | ComputeKind::EvalSingleFactor
                | ComputeKind::EvalCryptoFactor
                | ComputeKind::EvalGru
                | ComputeKind::EvalCombine
                | ComputeKind::ScreenTop5
                | ComputeKind::EvalSeeds
                | ComputeKind::RankCorrelation
        ) {
            return None;
        }
        let key = Key::new(session, req_id);
        if !sample(&key, kind, true) {
            return None;
        }
        Some(Self {
            key,
            action: Action::new(req),
            start,
            queue_us: us(start.saturating_duration_since(queued)),
            probe: Probe {
                gru: (s.gru && kind == ComputeKind::RunGruTrain).then(Default::default),
                rank: match req {
                    ComputeRequest::ScreenTop5(r) if s.rank => Some(std::sync::Arc::new(
                        qsuite_factor::RankObservation::for_screen(r.horizon),
                    )),
                    _ => None,
                },
                rank_corr: s
                    .rank
                    .then(|| RankCorrObservation::for_request(req))
                    .flatten(),
                lease: None,
            },
        })
    }
    pub fn finish(
        self,
        end: Instant,
        kernel_status: &'static str,
        reply: ReplyState,
        stats: &crate::ChunkExecStats,
    ) {
        let Some(s) = sink() else { return };
        let start = us(self.start.saturating_duration_since(s.start));
        let end = us(end.saturating_duration_since(s.start));
        let report = us(s.start.elapsed());
        let status = if reply == ReplyState::Submitted {
            kernel_status
        } else {
            "error"
        };
        emit(s, "worker", end, || {
            let mut obj = json!({"key":self.key,"request":self.action,"status":status,
            "kernel_status":kernel_status,"reply":reply,"report_us":report,
            "start_us":start,"elapsed_us":end.saturating_sub(start),"queue_us":self.queue_us,
            "lease_status":if self.probe.gru.is_some()&&self.probe.lease.is_none(){Some("before_lease")}else{None},
            "lease":self.probe.lease,"train":self.probe.gru.map(|p|p.snapshot()),
            "rank":self.probe.rank.map(|p|p.snapshot()),"stats":stats});
            if let Some(rc) = self.probe.rank_corr
                && let Some(map) = obj.as_object_mut()
            {
                map.insert("rank_corr".into(), json!(rc));
            }
            obj
        });
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Winner {
    pub scope: Scope,
    pub key: Key,
    pub batch_id: u64,
    pub attempt_id: u64,
    pub worker_id: u64,
}

#[cfg(test)]
mod tests;
