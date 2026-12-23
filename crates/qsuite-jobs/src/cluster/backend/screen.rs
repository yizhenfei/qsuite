use super::*;
use qsuite_storage::tasks::WaitReason;

// Snapshot only the hints needed for this wave. In particular, never call a
// provider (which may walk the mining history) while holding cluster locks.
pub(super) struct Worker {
    pub id: u64,
    pub session: String,
    pub rank: ScreenWorkerRank,
    pub cache_bytes: u64,
    pub cache_empty: bool,
    pub revisions: Vec<Option<u64>>,
    available_mb: u64,
}

fn available_mb(node: &Node) -> u64 {
    let t = &node.telemetry;
    let limit = match t.memory_safe_limit_mb {
        0 => node.hello.memory_limit_mb,
        safe => safe.min(node.hello.memory_limit_mb),
    };
    limit
        .saturating_sub(t.memory_used_mb)
        .saturating_sub(t.memory_reserved_mb)
}

pub(super) fn workers(
    cluster: &WorkerCluster,
    domain: &str,
    keys: &[String],
    busy: &HashSet<u64>,
    used: &HashMap<(u64, String), u64>,
) -> Result<Vec<Worker>, ProtoError> {
    let local = cluster.local_enabled();
    let nodes = cluster.nodes.lock().unwrap();
    let eligible = dedup_workers(&nodes, local, ComputeKind::CurateScreen);
    let mut revisions = cluster.screen_revisions.lock().unwrap();
    let mut workers = Vec::new();
    for (&id, node) in nodes
        .iter()
        .filter(|(id, n)| !busy.contains(id) && eligible(n))
    {
        let session = node.hello.session_id.clone();
        let safe_mb = match node.telemetry.memory_safe_limit_mb {
            0 => node.hello.memory_limit_mb.max(512),
            safe => safe,
        };
        let cache_bytes = screen_cache_budget_bytes(
            node.hello.dedup_cache_limit_mb.saturating_mul(1024 * 1024),
            safe_mb,
            node.telemetry.memory_pressure,
        )
        .saturating_sub(used.get(&(id, session.clone())).copied().unwrap_or(0));
        let cache_empty =
            node.telemetry.cache_telemetry_v2 && node.telemetry.curation_cache_entries == 0;
        let mut lookup = (id, session.clone(), domain.to_owned(), String::new());
        let revisions = keys
            .iter()
            .map(|key| {
                lookup.3.clone_from(key);
                if cache_empty {
                    revisions.remove(&lookup);
                    None
                } else {
                    revisions.get(&lookup).copied()
                }
            })
            .collect();
        workers.push(Worker {
            id,
            session,
            cache_bytes,
            cache_empty,
            revisions,
            rank: rank_screen_worker(id, node, true, false, false, false, false),
            available_mb: available_mb(node),
        });
    }
    if workers.is_empty() && busy.is_empty() && nodes.values().any(|n| n.usable(local)) {
        return Err(ProtoError::CapabilityUnavailable(
            "no qworker supports CurateScreen".into(),
        ));
    }
    Ok(workers)
}

struct Decline {
    session: String,
    available_mb: u64,
    until: Instant,
    reason: WaitReason,
}

pub(super) struct FrameSize {
    pub count: usize,
    candidate_bytes: usize,
    largest_rep: usize,
}

impl FrameSize {
    pub fn new(batch: &CurateScreenBatch, candidate_bytes: usize) -> Result<Self, ProtoError> {
        let mut largest_rep = 1;
        for rep in &batch.added_reps {
            let fp = &rep.fingerprint;
            largest_rep = largest_rep
                .max(fp.expanded_len()?)
                .max(fp.data.len as usize);
        }
        Ok(Self {
            count: batch.added_reps.len(),
            candidate_bytes,
            largest_rep,
        })
    }

    fn smaller(&self, available_mb: u64) -> usize {
        // The kernel reserves twice max(expanded, compressed). The last report
        // is only a sizing hint. Admission remains with the worker's guard.
        let room = (available_mb as usize).saturating_mul(1024 * 1024) / 2;
        let fit = room.saturating_sub(self.candidate_bytes) / self.largest_rep;
        fit.clamp(1, self.count / 2)
    }
}

#[derive(Default)]
pub(super) struct Retry {
    limit: Option<usize>,
    declined: HashMap<u64, Decline>,
    attempts: u32,
}

impl Retry {
    pub fn blocked(&self, worker: &Worker, now: Instant) -> Option<WaitReason> {
        self.declined
            .get(&worker.id)
            .filter(|d| {
                d.session == worker.session
                    && now < d.until
                    && (d.reason != WaitReason::Memory || worker.available_mb <= d.available_mb)
            })
            .map(|d| d.reason)
    }

    pub fn limit<'a>(&self, ids: &'a [i64]) -> &'a [i64] {
        &ids[..ids.len().min(self.limit.unwrap_or(usize::MAX))]
    }

    // Reduce the number actually rejected, never the protocol byte limits.
    // Provider batches can be much smaller than either byte limit suggests.
    pub fn reject(
        &mut self,
        cluster: &WorkerCluster,
        worker: u64,
        session: String,
        size: FrameSize,
        reason: WaitReason,
    ) {
        if reason == WaitReason::Memory && size.count > 1 {
            let nodes = cluster.nodes.lock().unwrap();
            let available = nodes
                .get(&worker)
                .filter(|n| n.hello.session_id == session)
                .map_or(u64::MAX, available_mb);
            self.limit = Some(size.smaller(available));
            self.declined.clear();
            return;
        }
        self.attempts = self.attempts.saturating_add(1);
        let delay = resource_backoff(cluster.retry_backoff_base(), self.attempts, worker);
        let nodes = cluster.nodes.lock().unwrap();
        self.declined.retain(|id, d| {
            nodes
                .get(id)
                .is_some_and(|n| n.hello.session_id == d.session)
        });
        if let Some(n) = nodes.get(&worker).filter(|n| n.hello.session_id == session) {
            self.declined.insert(
                worker,
                Decline {
                    session,
                    available_mb: available_mb(n),
                    until: Instant::now() + delay,
                    reason,
                },
            );
        }
        cluster.scale_wake.notify_one();
    }
}

// The kernel orders each frame independently. Restore the same order as a
// single full-bucket response without recomputing or rounding any scores.
pub(super) fn merge(
    previous: Option<LogicalScreenChunk>,
    frame: LogicalScreenChunk,
    last: bool,
    signed: bool,
) -> Result<LogicalScreenChunk, ProtoError> {
    let Some(mut combined) = previous else {
        return Ok(frame);
    };
    combined.comparisons = combined
        .comparisons
        .checked_add(frame.comparisons)
        .ok_or(ProtoError::Invalid("screen comparison count"))?;
    for (row, hits) in combined.matches.iter_mut().zip(frame.matches) {
        row.extend(hits);
    }
    if last {
        let score = |hit: &CoarseMatchWire| {
            if signed {
                hit.approx_corr
            } else {
                hit.approx_abs_corr
            }
        };
        for row in &mut combined.matches {
            row.sort_by(|a, b| score(b).total_cmp(&score(a)).then(a.id.cmp(&b.id)));
        }
    }
    Ok(combined)
}

// A delta is a property of the logical request, independent of the chosen
// worker or candidate range. Memoize misses as well as successful lookups.
#[derive(Default)]
pub(super) struct Deltas(HashMap<(u32, u64), Option<ScreenShardDelta>>);
impl Deltas {
    pub fn get(
        &mut self,
        provider: &dyn ScreenShardProvider,
        shard: &LogicalScreenShard,
        base: u64,
    ) -> Option<&ScreenShardDelta> {
        self.0
            .entry((shard.shard_id, base))
            .or_insert_with(|| {
                if base == shard.target_revision {
                    Some(ScreenShardDelta {
                        base_revision: base,
                        added_ids: Vec::new(),
                        removed_ids: Vec::new(),
                    })
                } else {
                    provider.delta_for(shard.shard_id, base)
                }
            })
            .as_ref()
    }
}
