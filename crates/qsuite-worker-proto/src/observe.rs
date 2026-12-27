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

struct Sink {
    start: Instant,
    ttl: Duration,
    every: u64,
    gru: bool,
    rank: bool,
    tx: SyncSender<Value>,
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
                for data in rx {
                    let row = json!({"qsuite_tail":1,"process":instance,"build":build,
                    "eligible":ELIGIBLE.load(Relaxed),"sampled":SAMPLED.load(Relaxed),
                    "emitted":EMITTED.load(Relaxed),"dropped":DROPPED.load(Relaxed),
                    "rate_dropped":RATE_DROPPED.load(Relaxed),"data":data});
                    if !write_row(&mut out, &row) {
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

fn write_row(out: &mut impl Write, row: &Value) -> bool {
    let Ok(mut bytes) = serde_json::to_vec(row) else {
        return false;
    };
    bytes.push(b'\n');
    out.write_all(&bytes).is_ok()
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
fn enqueue(tx: &SyncSender<Value>, row: Value) {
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
    let mut data = json!({"event":name,"at_us":at,"utc_us":utc()});
    data["fields"] = fields();
    let built = s.start.elapsed();
    if built < s.ttl {
        data["built_us"] = us(built).into();
        enqueue(&s.tx, data);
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
        event("stage", || json!({"scope":self,"stage":stage}));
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
        if let Some(start) = self.start {
            event(
                "span",
                || json!({"scope":self.scope,"stage":self.stage,"start_us":start,"status":self.status}),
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

#[derive(Default)]
pub struct Probe {
    pub gru: Option<qsuite_gru::TrainObservation>,
    pub rank: Option<std::sync::Arc<qsuite_factor::RankObservation>>,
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
            json!({"key":self.key,"request":self.action,"status":status,
            "kernel_status":kernel_status,"reply":reply,"report_us":report,
            "start_us":start,"elapsed_us":end.saturating_sub(start),"queue_us":self.queue_us,
            "lease_status":if self.probe.gru.is_some()&&self.probe.lease.is_none(){Some("before_lease")}else{None},
            "lease":self.probe.lease,"train":self.probe.gru.map(|p|p.snapshot()),
            "rank":self.probe.rank.map(|p|p.snapshot()),"stats":stats})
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
