use super::*;

#[cfg(test)]
mod tests;

pub(super) enum Outcome {
    Complete(BTreeMap<usize, f64>),
    Unreadable(i64),
}

#[expect(
    clippy::too_many_arguments,
    reason = "screen a GP generation against its immutable training inventory"
)]
pub(super) fn screen(
    backend: &mut dyn KernelBackend,
    inventory: &StoredScreen<'_>,
    candidates: Vec<WireCurationRep>,
    candidate_blobs: Vec<u8>,
    threshold: f64,
    fp_cfg: &FingerprintConfig,
    arena_id: i64,
    stop: &AtomicBool,
    probe: bool,
) -> Result<Outcome> {
    check_stop(Some(stop))?;
    if candidates.is_empty() {
        return Ok(Outcome::Complete(BTreeMap::new()));
    }
    let shards = inventory.shards(probe);
    if shards.is_empty() {
        return Err(invalid("missing GP evolution inventory shards"));
    }
    // The batch can be sparse. Candidate positions in the stream index this
    // vector, while fitness inputs use the original population keys.
    let keys: Vec<_> = candidates
        .iter()
        .map(|c| {
            (-1_i64)
                .checked_sub(c.factor_id)
                .and_then(|key| usize::try_from(key).ok())
                .ok_or_else(|| invalid("invalid GP evolution candidate ID"))
        })
        .collect::<Result<_>>()?;
    let mut best = vec![0.0_f64; keys.len()];
    let mut pending: BTreeMap<_, _> = shards
        .iter()
        .map(|s| {
            (
                s.shard_id,
                (s.target_revision, vec![s.representative_count; keys.len()]),
            )
        })
        .collect();
    let total = shards.iter().map(|s| s.representative_count).sum::<usize>();
    let mut guard = GpSupplyGuard::new(
        backend,
        ComputeKind::CurateScreen,
        total.saturating_mul(keys.len()),
        shards.len(),
    );
    let req = LogicalScreenRequest {
        domain: format!("gp-evolution:{arena_id}"),
        snapshot_ref: None,
        fp_config_hash: inventory.hash.clone(),
        expected_dims: Some(inventory.dims),
        threshold,
        fp: fp_cfg.clone(),
        include_intra_candidates: false,
        signed: false,
        shards,
        candidates,
        candidate_blobs,
    };
    let result = guard
        .backend()
        .execute_screen_stream(req, inventory, stop, &mut |chunk| {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let Some((revision, remaining)) = pending.get_mut(&chunk.shard_id) else {
                return Err(ProtoError::Invalid("unknown GP evolution shard"));
            };
            if *revision != chunk.target_revision {
                return Err(ProtoError::Invalid("GP evolution shard revision mismatch"));
            }
            // Each frame covers a rectangle of candidates × representatives.
            // A local backend can emit multiple frames for the same range.
            let range = chunk.candidate_range;
            let comparisons =
                usize::try_from(chunk.comparisons).map_err(|_| ProtoError::TooLarge)?;
            if range.is_empty()
                || range.end > keys.len()
                || range.len() != chunk.matches.len()
                || comparisons == 0
                || !comparisons.is_multiple_of(range.len())
            {
                return Err(ProtoError::Invalid("invalid GP evolution screen coverage"));
            }
            let covered = comparisons / range.len();
            for (pos, hits) in range.zip(chunk.matches) {
                if hits.len() > covered {
                    return Err(ProtoError::Invalid("excess GP evolution hits"));
                }
                remaining[pos] = remaining[pos]
                    .checked_sub(covered)
                    .ok_or(ProtoError::Invalid("excess GP evolution comparisons"))?;
                for hit in hits {
                    if inventory.shard_for(hit.id) != Some(chunk.shard_id)
                        || !(0.0..=1.0).contains(&hit.approx_abs_corr)
                        || !hit.approx_corr.is_finite()
                    {
                        return Err(ProtoError::Invalid("invalid GP evolution correlation hit"));
                    }
                    best[pos] = best[pos].max(hit.approx_abs_corr);
                }
            }
            Ok(StreamDecision::Continue)
        });
    check_stop(Some(stop))?;
    if let Err(ProtoError::UnreadableFingerprint(id)) = result {
        return Ok(Outcome::Unreadable(id));
    }
    result.map_err(proto_error)?;
    let incomplete = (0..keys.len())
        .filter(|&pos| pending.values().any(|(_, remaining)| remaining[pos] > 0))
        .count();
    if incomplete > 0 {
        return Err(invalid(format!(
            "incomplete GP evolution screen for {incomplete} of {} candidates",
            keys.len()
        )));
    }
    Ok(Outcome::Complete(keys.into_iter().zip(best).collect()))
}
