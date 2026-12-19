#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use super::*;
use FactorStoreError::{Conflict, Interrupted, InvalidInput, NotFound, StudyBoundaryViolation};
use flate2::read::ZlibDecoder;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    io::Read,
    sync::atomic::{AtomicBool, Ordering},
};

pub const MAX_CLUSTER_CANDIDATES: usize = 4_000;
const PREVIEW_ITEMS_LIMIT: usize = 500;
const SQL_BATCH_SIZE: usize = 500;
const CLUSTER_MICRO_BATCH: usize = 256;

#[derive(Clone)]
struct PoolEntry {
    item: FactorSetItemSummary,
    eval_id: Option<i64>,
    accepted: bool,
}

type Pool = BTreeMap<i64, PoolEntry>;

#[derive(Clone, Copy)]
struct EvalScalar {
    eval_id: i64,
    ir: Option<f64>,
    fitness: Option<f64>,
    rank_ic_mean: Option<f64>,
    rank_ic_ir: Option<f64>,
    ann_excess_return: Option<f64>,
    two_sided_turnover: Option<f64>,
}

#[derive(Deserialize)]
struct YearlyDetailSlice {
    #[serde(default)]
    yearly_breakdown: Vec<YearlyRowSlice>,
}

#[derive(Deserialize)]
struct YearlyRowSlice {
    #[serde(default)]
    trading_days: usize,
    #[serde(default)]
    ann_excess_return: f64,
}

fn check_stop(stop: Option<&AtomicBool>) -> Result<()> {
    if stop.is_some_and(|flag| flag.load(Ordering::Acquire)) {
        return Err(Interrupted("preview_cancelled".into()));
    }
    Ok(())
}

fn resolve(db: &Connection, target: Option<&str>) -> Result<StudyRecord> {
    load_study(db, Some(study::resolve_id(db, target)?))
}

fn editable(db: &Connection, target: Option<&str>) -> Result<StudyRecord> {
    let s = resolve(db, target)?;
    if s.status != StudyStatus::Active
        || ![PhaseKind::FactorMining, PhaseKind::FactorCombine]
            .into_iter()
            .any(|k| {
                s.phase_segment_seq(k)
                    .is_some_and(|seq| seq >= s.current_segment_seq)
            })
    {
        return Err(StudyBoundaryViolation(
            "factor sets are read-only in this study phase".into(),
        ));
    }
    Ok(s)
}

fn exists(db: &Connection, sid: i64, id: i64) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM study_factor_sets WHERE study_id=? AND id=?)",
        [sid, id],
        |r| r.get(0),
    )?)
}

pub(super) fn validate_link(db: &Connection, sid: i64, id: Option<i64>) -> Result<()> {
    if let Some(id) = id
        && !exists(db, sid, id)?
    {
        return Err(InvalidInput(format!(
            "invalid factor set #{id} for this study"
        )));
    }
    Ok(())
}

fn check_name(db: &Connection, sid: i64, name: &str, id: i64) -> Result<String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 80 || name.chars().any(char::is_control) {
        return Err(InvalidInput(
            "factor set name must contain 1–80 printable characters".into(),
        ));
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM study_factor_sets WHERE study_id=? AND name=? AND id<>?)",
        params![sid, name, id],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Conflict(format!("duplicate factor set name {name}")));
    }
    Ok(name.into())
}

fn validate(db: &Connection, sid: i64, s: &FactorSetFilterSpec) -> Result<()> {
    for id in [s.parent_set_id, s.secondary_set_id].into_iter().flatten() {
        if !exists(db, sid, id)? {
            return Err(NotFound(format!("set #{id}")));
        }
    }
    if [
        s.min_ir,
        s.min_fitness,
        s.min_abs_rank_ic,
        s.max_two_sided_turnover,
        s.min_two_sided_turnover,
        s.min_autocorr,
        s.max_autocorr,
        s.min_positive_year_ratio,
        s.max_abs_rank_corr,
    ]
    .into_iter()
    .flatten()
    .any(|x| !x.is_finite())
        || s.max_abs_rank_corr.is_some_and(|x| x <= 0. || x > 1.)
        || s.max_candidates.is_some_and(|n| n == 0)
        || [s.min_two_sided_turnover, s.max_two_sided_turnover]
            .into_iter()
            .flatten()
            .any(|x| x < 0.)
        || s.min_two_sided_turnover
            .zip(s.max_two_sided_turnover)
            .is_some_and(|(a, b)| a > b)
        || s.min_autocorr
            .zip(s.max_autocorr)
            .is_some_and(|(a, b)| a > b)
        || s.min_positive_year_ratio
            .is_some_and(|x| !(0.0..=1.0).contains(&x))
    {
        return Err(InvalidInput("invalid factor set filter bounds".into()));
    }
    Ok(())
}

fn load_best_evals(
    db: &Connection,
    s: &StudyRecord,
    eligible_pool: bool,
    set_id: Option<i64>,
    stop: Option<&AtomicBool>,
) -> Result<HashMap<i64, EvalScalar>> {
    let preferred: Vec<i32> = [PhaseKind::FactorMining, PhaseKind::FactorCombine]
        .into_iter()
        .filter_map(|k| s.phase_segment_seq(k))
        .collect();
    let end_bound = s.current_segment().and_then(|v| v.end_date.as_deref());
    let sql = if eligible_pool {
        "SELECT a.factor_id, a.segment_seq, v.id, v.ir, v.fitness, v.rank_ic_mean, v.rank_ic_ir,
                v.ann_excess_return, v.two_sided_turnover
         FROM study_segment_evals a
         JOIN study_factors sf ON sf.study_id = a.study_id AND sf.factor_id = a.factor_id
         JOIN factor_evals v ON v.id = a.eval_id
         WHERE a.study_id = ?1
           AND sf.status IN ('evaluated', 'accepted')
           AND a.segment_seq <= ?2
           AND (?3 IS NULL OR v.end_date <= ?3)"
    } else {
        "SELECT a.factor_id, a.segment_seq, v.id, v.ir, v.fitness, v.rank_ic_mean, v.rank_ic_ir,
                v.ann_excess_return, v.two_sided_turnover
         FROM study_segment_evals a
         JOIN factor_evals v ON v.id = a.eval_id
         WHERE a.study_id = ?1
           AND a.segment_seq <= ?2
           AND (?3 IS NULL OR v.end_date <= ?3)
           AND a.factor_id IN (
               SELECT i.factor_id
               FROM study_factor_set_items i
               JOIN study_factor_sets fs ON fs.id = i.set_id
               WHERE fs.study_id = ?1 AND (?4 IS NULL OR i.set_id = ?4)
           )"
    };
    let mut stmt = db.prepare(sql)?;
    let mut rows = if eligible_pool {
        stmt.query(params![s.id, s.current_segment_seq, end_bound])?
    } else {
        stmt.query(params![s.id, s.current_segment_seq, end_bound, set_id])?
    };
    let mut best: HashMap<i64, ((bool, i32), EvalScalar)> = HashMap::new();
    let mut n = 0usize;
    while let Some(r) = rows.next()? {
        if n.is_multiple_of(1024) {
            check_stop(stop)?;
        }
        n += 1;
        let fid: i64 = r.get(0)?;
        let seq: i32 = r.get(1)?;
        let rank = (preferred.contains(&seq), seq);
        let scalar = EvalScalar {
            eval_id: r.get(2)?,
            ir: r.get(3)?,
            fitness: r.get(4)?,
            rank_ic_mean: r.get(5)?,
            rank_ic_ir: r.get(6)?,
            ann_excess_return: r.get(7)?,
            two_sided_turnover: r.get(8)?,
        };
        match best.get_mut(&fid) {
            Some((prev_rank, prev_val)) if rank > *prev_rank => {
                *prev_rank = rank;
                *prev_val = scalar;
            }
            None => {
                best.insert(fid, (rank, scalar));
            }
            _ => {}
        }
    }
    Ok(best.into_iter().map(|(k, (_, v))| (k, v)).collect())
}

fn pool(
    db: &Connection,
    s: &StudyRecord,
    eligible_pool: bool,
    set_id: Option<i64>,
    stop: Option<&AtomicBool>,
) -> Result<Pool> {
    let evals = load_best_evals(db, s, eligible_pool, set_id, stop)?;
    let mut stmt = db.prepare(
        "SELECT f.id, f.name, f.description, sf.status = 'accepted', c.rank_autocorr_1d
         FROM study_factors sf
         JOIN factors f ON f.id = sf.factor_id
         LEFT JOIN factor_curations c ON c.factor_id = f.id
         WHERE sf.study_id = ?1
           AND f.kind = 'expr'
           AND (
               (?2 AND sf.status IN ('evaluated', 'accepted'))
               OR (NOT ?2 AND f.id IN (
                   SELECT i.factor_id
                   FROM study_factor_set_items i
                   JOIN study_factor_sets fs ON fs.id = i.set_id
                   WHERE fs.study_id = ?1 AND (?3 IS NULL OR i.set_id = ?3)
               ))
           )",
    )?;
    let mut rows = stmt.query(params![s.id, eligible_pool, set_id])?;
    let mut out = BTreeMap::new();
    let mut n = 0usize;
    while let Some(r) = rows.next()? {
        if n.is_multiple_of(1024) {
            check_stop(stop)?;
        }
        n += 1;
        let factor_id: i64 = r.get(0)?;
        let ev = evals.get(&factor_id).copied();
        out.insert(
            factor_id,
            PoolEntry {
                item: FactorSetItemSummary {
                    factor_id,
                    name: r.get(1)?,
                    description: r.get(2)?,
                    ir: ev.and_then(|e| e.ir),
                    fitness: ev.and_then(|e| e.fitness),
                    rank_ic_mean: ev.and_then(|e| e.rank_ic_mean),
                    rank_ic_ir: ev.and_then(|e| e.rank_ic_ir),
                    ann_excess_return: ev.and_then(|e| e.ann_excess_return),
                    two_sided_turnover: ev.and_then(|e| e.two_sided_turnover),
                    rank_autocorr_1d: r.get(4)?,
                    positive_year_ratio: None,
                    folded_count: 0,
                    has_fingerprint: false,
                },
                eval_id: ev.map(|e| e.eval_id),
                accepted: r.get(3)?,
            },
        );
    }
    Ok(out)
}

fn parse_positive_year_ratio(raw: &str) -> Option<f64> {
    let parsed: YearlyDetailSlice = serde_json::from_str(raw).ok()?;
    let mut total = 0usize;
    let mut positive = 0usize;
    for row in parsed.yearly_breakdown {
        if row.trading_days > 0 {
            total += 1;
            if row.ann_excess_return > 0.0 {
                positive += 1;
            }
        }
    }
    (total > 0).then(|| positive as f64 / total as f64)
}

fn populate_positive_year_ratios(
    db: &Connection,
    items: &mut [FactorSetItemSummary],
    all: &Pool,
    stop: Option<&AtomicBool>,
) -> Result<()> {
    let mut eval_ids: Vec<i64> = items
        .iter()
        .filter(|i| i.positive_year_ratio.is_none())
        .filter_map(|i| all.get(&i.factor_id).and_then(|e| e.eval_id))
        .collect();
    if eval_ids.is_empty() {
        return Ok(());
    }
    eval_ids.sort_unstable();
    eval_ids.dedup();
    let mut ratios: HashMap<i64, Option<f64>> = HashMap::with_capacity(eval_ids.len());
    for chunk in eval_ids.chunks(SQL_BATCH_SIZE) {
        check_stop(stop)?;
        let placeholders = vec!["?"; chunk.len()].join(",");
        let mut stmt = db.prepare_cached(&format!(
            "SELECT id, detail_json FROM factor_evals WHERE id IN ({placeholders})"
        ))?;
        for (idx, eid) in chunk.iter().enumerate() {
            stmt.raw_bind_parameter(idx + 1, eid)?;
        }
        let mut rows = stmt.raw_query();
        while let Some(r) = rows.next()? {
            let eid: i64 = r.get(0)?;
            let raw: String = r.get(1)?;
            ratios.insert(eid, parse_positive_year_ratio(&raw));
        }
    }
    for item in items.iter_mut() {
        if item.positive_year_ratio.is_none()
            && let Some(eid) = all.get(&item.factor_id).and_then(|e| e.eval_id)
        {
            item.positive_year_ratio = ratios.get(&eid).copied().flatten();
        }
    }
    Ok(())
}

fn study_fingerprint_bounds(study: &StudyRecord) -> (&str, Option<&str>) {
    let min_start = study
        .segments
        .first()
        .map_or("", |seg| seg.start_date.as_str());
    let max_end = study
        .current_segment()
        .and_then(|seg| seg.end_date.as_deref());
    (min_start, max_end)
}

fn populate_has_fingerprint(
    db: &Connection,
    study: &StudyRecord,
    items: &mut [FactorSetItemSummary],
    stop: Option<&AtomicBool>,
) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    let (min_start, max_end) = study_fingerprint_bounds(study);
    let ids: Vec<i64> = items.iter().map(|i| i.factor_id).collect();
    let mut present: HashSet<i64> = HashSet::with_capacity(ids.len());
    for chunk in ids.chunks(SQL_BATCH_SIZE) {
        check_stop(stop)?;
        let placeholders = vec!["?"; chunk.len()].join(",");
        let mut stmt = db.prepare_cached(&format!(
            "SELECT DISTINCT factor_id FROM factor_fingerprints
             WHERE universe = ?1
               AND neutralize = ?2
               AND start_date >= ?3
               AND (?4 IS NULL OR end_date <= ?4)
               AND sample_days > 0
               AND security_count > 0
               AND factor_id IN ({placeholders})"
        ))?;
        stmt.raw_bind_parameter(1, &study.universe)?;
        stmt.raw_bind_parameter(2, &study.neutralize)?;
        stmt.raw_bind_parameter(3, min_start)?;
        stmt.raw_bind_parameter(4, max_end)?;
        for (idx, fid) in chunk.iter().enumerate() {
            stmt.raw_bind_parameter(idx + 5, fid)?;
        }
        let mut rows = stmt.raw_query();
        while let Some(r) = rows.next()? {
            present.insert(r.get(0)?);
        }
    }
    for item in items.iter_mut() {
        item.has_fingerprint = present.contains(&item.factor_id);
    }
    Ok(())
}

fn passes_scalar(i: &FactorSetItemSummary, s: &FactorSetFilterSpec) -> bool {
    [
        (i.ir, s.min_ir),
        (i.fitness, s.min_fitness),
        (i.rank_ic_mean.map(f64::abs), s.min_abs_rank_ic),
        (i.two_sided_turnover, s.min_two_sided_turnover),
        (i.rank_autocorr_1d, s.min_autocorr),
    ]
    .into_iter()
    .all(|(value, min)| value >= min)
        && s.max_two_sided_turnover
            .is_none_or(|max| i.two_sided_turnover.is_some_and(|x| x <= max))
        && s.max_autocorr
            .is_none_or(|max| i.rank_autocorr_1d.is_some_and(|x| x <= max))
}

fn sort(items: &mut [FactorSetItemSummary], priority: FactorSetPriority) {
    let score = |i: &FactorSetItemSummary| match priority {
        FactorSetPriority::Fitness => i.fitness,
        FactorSetPriority::Ir => i.ir,
        FactorSetPriority::AbsRankIcIr => i.rank_ic_ir.map(f64::abs),
        FactorSetPriority::LowTurnover => i.two_sided_turnover.map(|x| -x),
    };
    items.sort_unstable_by(|a, b| {
        score(b)
            .partial_cmp(&score(a))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.factor_id.cmp(&b.factor_id))
    });
}

fn mean(
    items: &[FactorSetItemSummary],
    f: fn(&FactorSetItemSummary) -> Option<f64>,
) -> Option<f64> {
    let (sum, n) = items
        .iter()
        .filter_map(f)
        .fold((0., 0usize), |(sum, n), x| (sum + x, n + 1));
    (n > 0).then(|| sum / n as f64)
}

fn summarize_cycle_mix(items: &[FactorSetItemSummary]) -> Option<String> {
    let mut fast = 0usize;
    let mut mid = 0usize;
    let mut slow = 0usize;
    for item in items {
        if let Some(ac) = item.rank_autocorr_1d {
            if ac >= 0.7 {
                slow += 1;
            } else if ac <= 0.5 {
                fast += 1;
            } else {
                mid += 1;
            }
        } else if let Some(to) = item.two_sided_turnover {
            if to <= 0.4 {
                slow += 1;
            } else if to >= 0.8 {
                fast += 1;
            } else {
                mid += 1;
            }
        }
    }
    (fast + mid + slow > 0).then(|| format!("快 {fast} / 中 {mid} / 慢 {slow}"))
}

fn dot(a: &[i8], b: &[i8]) -> i64 {
    a.chunks(4096)
        .zip(b.chunks(4096))
        .map(|(a, b)| {
            i64::from(
                a.iter()
                    .zip(b)
                    .map(|(&x, &y)| i32::from(x) * i32::from(y))
                    .sum::<i32>(),
            )
        })
        .sum()
}

struct Signal {
    data: Vec<i8>,
    norms: Vec<i64>,
    valid_mask: u64,
}

impl Signal {
    fn decode_compressed(blob: &[u8], days: usize, width: usize) -> Result<Self> {
        let expected = days
            .checked_mul(width)
            .ok_or_else(|| FactorStoreError::Storage("fingerprint dimensions overflow".into()))?;
        let mut bytes = Vec::with_capacity(expected.min(1024 * 1024));
        ZlibDecoder::new(blob)
            .take((expected as u64).saturating_add(1))
            .read_to_end(&mut bytes)?;
        if bytes.len() != expected {
            return Err(FactorStoreError::Storage(format!(
                "stored fingerprint has {} bytes, expected {expected}",
                bytes.len()
            )));
        }
        // Zero-allocation in-place conversion via std::vec::IntoIter InPlaceIterable specialization.
        let data: Vec<i8> = bytes.into_iter().map(|b| b as i8).collect();
        let mut norms = Vec::with_capacity(days);
        let mut valid_mask = 0u64;
        for (idx, chunk) in data.chunks_exact(width).enumerate() {
            let n = dot(chunk, chunk);
            if n > 0 && idx < 64 {
                valid_mask |= 1u64 << idx;
            }
            norms.push(n);
        }
        Ok(Self {
            data,
            norms,
            valid_mask,
        })
    }

    fn exceeds(&self, b: &Self, width: usize, limit: f64) -> bool {
        let total = if self.norms.len() <= 64 {
            (self.valid_mask & b.valid_mask).count_ones() as usize
        } else {
            self.norms
                .iter()
                .zip(&b.norms)
                .filter(|&(&x, &y)| x > 0 && y > 0)
                .count()
        };
        if total == 0 {
            return false;
        }
        let total_f = total as f64;
        let check_bounds = total >= 12;
        let mut sum = 0.0;
        let mut seen = 0usize;
        for ((x, y), (&xx, &yy)) in self
            .data
            .chunks_exact(width)
            .zip(b.data.chunks_exact(width))
            .zip(self.norms.iter().zip(&b.norms))
        {
            if xx > 0 && yy > 0 {
                sum += dot(x, y) as f64 / (xx as f64 * yy as f64).sqrt();
                seen += 1;
                if check_bounds && seen < total && matches!(seen, 6 | 12 | 20 | 32 | 48) {
                    let rem = (total - seen) as f64;
                    let abs_sum = sum.abs();
                    if (abs_sum + rem) / total_f <= limit - 1e-9 {
                        return false;
                    }
                    if (abs_sum - rem) / total_f > limit + 1e-9 {
                        return true;
                    }
                }
            }
        }
        (sum / total_f).abs().min(1.0) > limit
    }
}

fn dominant_fingerprint_group(
    db: &Connection,
    study: &StudyRecord,
    ids: &[i64],
    stop: Option<&AtomicBool>,
) -> Result<Option<(String, usize, usize)>> {
    let (min_start, max_end) = study_fingerprint_bounds(study);
    let preferred_seq = [PhaseKind::FactorMining, PhaseKind::FactorCombine]
        .into_iter()
        .filter_map(|k| study.phase_segment_seq(k))
        .filter(|&seq| seq <= study.current_segment_seq)
        .max()
        .unwrap_or(study.current_segment_seq);
    let preferred_seg = study.segment(preferred_seq);
    let mut groups: HashMap<(String, usize, usize), (bool, usize, String)> = HashMap::new();
    for chunk in ids.chunks(SQL_BATCH_SIZE) {
        check_stop(stop)?;
        let placeholders = vec!["?"; chunk.len()].join(",");
        let mut stmt = db.prepare_cached(&format!(
            "SELECT fp_config_hash, sample_days, security_count, data_latest_date, start_date, end_date
             FROM factor_fingerprints
             WHERE universe = ?1
               AND neutralize = ?2
               AND start_date >= ?3
               AND (?4 IS NULL OR end_date <= ?4)
               AND sample_days > 0
               AND security_count > 0
               AND factor_id IN ({placeholders})"
        ))?;
        stmt.raw_bind_parameter(1, &study.universe)?;
        stmt.raw_bind_parameter(2, &study.neutralize)?;
        stmt.raw_bind_parameter(3, min_start)?;
        stmt.raw_bind_parameter(4, max_end)?;
        for (idx, fid) in chunk.iter().enumerate() {
            stmt.raw_bind_parameter(idx + 5, fid)?;
        }
        let mut rows = stmt.raw_query();
        while let Some(r) = rows.next()? {
            let key = (
                r.get::<_, String>(0)?,
                r.get::<_, usize>(1)?,
                r.get::<_, usize>(2)?,
            );
            let date: String = r.get(3)?;
            let start_date: String = r.get(4)?;
            let end_date: String = r.get(5)?;
            let exact_seg = preferred_seg.is_some_and(|seg| {
                seg.start_date == start_date
                    && seg
                        .end_date
                        .as_deref()
                        .is_none_or(|seg_end| seg_end == end_date)
            });
            let entry = groups.entry(key).or_insert((false, 0, String::new()));
            entry.0 |= exact_seg;
            entry.1 += 1;
            if date > entry.2 {
                entry.2 = date;
            }
        }
    }
    Ok(groups
        .into_iter()
        .max_by(|(ka, (ea, ca, da)), (kb, (eb, cb, db_date))| {
            ca.cmp(cb)
                .then_with(|| ea.cmp(eb))
                .then_with(|| da.cmp(db_date))
                .then_with(|| kb.0.cmp(&ka.0))
                .then_with(|| kb.1.cmp(&ka.1))
                .then_with(|| kb.2.cmp(&ka.2))
        })
        .map(|(k, _)| k))
}

fn decode_batch_parallel(
    blobs_dir: &Path,
    blobs: Vec<(i64, String)>,
    days: usize,
    width: usize,
    stop: Option<&AtomicBool>,
) -> Result<HashMap<i64, Signal>> {
    let decode = |sha: &str| {
        let bytes = qsuite_storage::blobs::read_blob(blobs_dir, sha)?;
        Signal::decode_compressed(&bytes, days, width)
    };
    if blobs.is_empty() {
        return Ok(HashMap::new());
    }
    let workers = std::thread::available_parallelism()
        .map(|n| n.get().clamp(1, 6))
        .unwrap_or(4)
        .min(blobs.len());
    if workers <= 1 || blobs.len() < 8 {
        let mut out = HashMap::with_capacity(blobs.len());
        for (fid, blob) in blobs {
            check_stop(stop)?;
            out.insert(fid, decode(&blob)?);
        }
        return Ok(out);
    }
    let chunk_size = blobs.len().div_ceil(workers);
    let slices: Vec<&[(i64, String)]> = blobs.chunks(chunk_size).collect();
    let results: Vec<Result<Vec<(i64, Signal)>>> = std::thread::scope(|scope| {
        let handles: Vec<_> = slices
            .into_iter()
            .map(|slice| {
                scope.spawn(move || {
                    let mut decoded = Vec::with_capacity(slice.len());
                    for (fid, blob) in slice {
                        check_stop(stop)?;
                        decoded.push((*fid, decode(blob)?));
                    }
                    Ok(decoded)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join().unwrap_or_else(|_| {
                    Err(FactorStoreError::Storage("decode worker panicked".into()))
                })
            })
            .collect()
    });
    let mut out = HashMap::with_capacity(blobs.len());
    for batch in results {
        for (fid, sig) in batch? {
            out.insert(fid, sig);
        }
    }
    Ok(out)
}

fn cluster(
    blobs_dir: &Path,
    db: &Connection,
    study: &StudyRecord,
    items: &mut Vec<FactorSetItemSummary>,
    limit: f64,
    stop: Option<&AtomicBool>,
) -> Result<usize> {
    if items.is_empty() {
        return Ok(0);
    }
    let ids: Vec<i64> = items.iter().map(|i| i.factor_id).collect();
    let Some((hash, days, width)) = dominant_fingerprint_group(db, study, &ids, stop)? else {
        for item in items.iter_mut() {
            item.has_fingerprint = false;
        }
        return Ok(items.len());
    };
    let (min_start, max_end) = study_fingerprint_bounds(study);
    let candidates = std::mem::take(items);
    let mut reps: Vec<(usize, Signal)> = Vec::new();
    let mut missing = 0usize;

    for micro in candidates.chunks(CLUSTER_MICRO_BATCH) {
        check_stop(stop)?;
        let placeholders = vec!["?"; micro.len()].join(",");
        let mut stmt = db.prepare_cached(&format!(
            "SELECT factor_id, blob_sha256
             FROM factor_fingerprints
             WHERE fp_config_hash = ?1
               AND universe = ?2
               AND neutralize = ?3
               AND start_date >= ?4
               AND (?5 IS NULL OR end_date <= ?5)
               AND sample_days = ?6
               AND security_count = ?7
               AND factor_id IN ({placeholders})"
        ))?;
        stmt.raw_bind_parameter(1, &hash)?;
        stmt.raw_bind_parameter(2, &study.universe)?;
        stmt.raw_bind_parameter(3, &study.neutralize)?;
        stmt.raw_bind_parameter(4, min_start)?;
        stmt.raw_bind_parameter(5, max_end)?;
        stmt.raw_bind_parameter(6, days)?;
        stmt.raw_bind_parameter(7, width)?;
        for (idx, item) in micro.iter().enumerate() {
            stmt.raw_bind_parameter(idx + 8, item.factor_id)?;
        }
        let mut raw_blobs = Vec::with_capacity(micro.len());
        let mut rows = stmt.raw_query();
        while let Some(r) = rows.next()? {
            raw_blobs.push((r.get::<_, i64>(0)?, r.get::<_, String>(1)?));
        }
        let mut signals = decode_batch_parallel(blobs_dir, raw_blobs, days, width, stop)?;
        for mut item in micro.iter().cloned() {
            check_stop(stop)?;
            let Some(signal) = signals.remove(&item.factor_id) else {
                missing += 1;
                item.has_fingerprint = false;
                items.push(item);
                continue;
            };
            item.has_fingerprint = true;
            let mut matched_rep = None;
            for (idx, rep) in &reps {
                if signal.exceeds(rep, width, limit) {
                    matched_rep = Some(*idx);
                    break;
                }
            }
            if let Some(idx) = matched_rep {
                items[idx].folded_count += 1;
            } else {
                reps.push((items.len(), signal));
                items.push(item);
            }
        }
    }
    Ok(missing)
}

fn evaluate_set(
    blobs_dir: &Path,
    db: &Connection,
    study: &StudyRecord,
    s: &FactorSetFilterSpec,
    all: &Pool,
    for_preview: bool,
    stop: Option<&AtomicBool>,
) -> Result<FactorSetPreview> {
    let members = |id: Option<i64>| -> Result<BTreeSet<i64>> {
        let Some(id) = id else {
            if s.accepted_only {
                return Ok(all
                    .iter()
                    .filter_map(|(&fid, e)| e.accepted.then_some(fid))
                    .collect());
            }
            return Ok(all.keys().copied().collect());
        };
        Ok(db
            .prepare("SELECT factor_id FROM study_factor_set_items WHERE set_id=?")?
            .query_map([id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    };
    let mut ids = members(s.parent_set_id)?;
    if s.secondary_set_id.is_some() {
        let b = members(s.secondary_set_id)?;
        use FactorSetCombineOp::*;
        match s.combine_op.unwrap_or(Union) {
            Union => ids.extend(b),
            Intersect => ids.retain(|id| b.contains(id)),
            Subtract => ids.retain(|id| !b.contains(id)),
        }
    }
    check_stop(stop)?;
    let mut items: Vec<_> = ids
        .iter()
        .filter_map(|id| all.get(id).map(|e| e.item.clone()))
        .collect();
    let source_count = items.len();
    items.retain(|i| passes_scalar(i, s));
    if let Some(min_pyr) = s.min_positive_year_ratio {
        populate_positive_year_ratios(db, &mut items, all, stop)?;
        items.retain(|i| i.positive_year_ratio.is_some_and(|v| v >= min_pyr));
    }
    let metric_passed_count = items.len();
    sort(&mut items, s.priority);

    let mut corr_folded_count = 0usize;
    let mut missing_fingerprint_count = 0usize;
    if let Some(limit) = s.max_abs_rank_corr {
        if let Some(cap) = s.max_candidates {
            items.truncate(cap);
        }
        let candidate_len = items.len();
        if candidate_len > MAX_CLUSTER_CANDIDATES {
            if for_preview {
                return Ok(FactorSetPreview {
                    source_count,
                    metric_passed_count,
                    corr_folded_count: 0,
                    missing_fingerprint_count: 0,
                    selected_count: 0,
                    cluster_limit_exceeded: Some(MAX_CLUSTER_CANDIDATES),
                    items_truncated: false,
                    cycle_mix: None,
                    mean_ir: None,
                    mean_fitness: None,
                    mean_turnover: None,
                    mean_autocorr: None,
                    items: Vec::new(),
                });
            }
            return Err(InvalidInput(format!(
                "当前指标达标候选共 {candidate_len} 项，超过实时正交聚类上限 {MAX_CLUSTER_CANDIDATES} 项，请先补充指标下限或设置正交前候选上限"
            )));
        }
        missing_fingerprint_count = cluster(blobs_dir, db, study, &mut items, limit, stop)?;
        corr_folded_count = candidate_len - items.len();
    }

    let excluded: BTreeSet<_> = s.exclude_ids.iter().copied().collect();
    items.retain(|i| !excluded.contains(&i.factor_id));
    let mut seen: BTreeSet<_> = items.iter().map(|i| i.factor_id).collect();
    let mut added_manual = false;
    for id in &s.include_ids {
        if seen.insert(*id)
            && let Some(e) = all.get(id)
        {
            items.push(e.item.clone());
            added_manual = true;
        }
    }
    sort(&mut items, s.priority);

    let selected_count = items.len();
    let mean_ir = mean(&items, |i| i.ir);
    let mean_fitness = mean(&items, |i| i.fitness);
    let mean_turnover = mean(&items, |i| i.two_sided_turnover);
    let mean_autocorr = mean(&items, |i| i.rank_autocorr_1d);
    let cycle_mix = summarize_cycle_mix(&items);

    let mut items_truncated = false;
    if for_preview && items.len() > PREVIEW_ITEMS_LIMIT {
        items.truncate(PREVIEW_ITEMS_LIMIT);
        items_truncated = true;
    }

    if for_preview {
        populate_positive_year_ratios(db, &mut items, all, stop)?;
        if s.max_abs_rank_corr.is_none() || added_manual {
            populate_has_fingerprint(db, study, &mut items, stop)?;
        }
    }

    Ok(FactorSetPreview {
        source_count,
        metric_passed_count,
        missing_fingerprint_count,
        corr_folded_count,
        selected_count,
        cluster_limit_exceeded: None,
        items_truncated,
        cycle_mix,
        mean_ir,
        mean_fitness,
        mean_turnover,
        mean_autocorr,
        items,
    })
}

fn save_items(db: &Connection, id: i64, items: impl Iterator<Item = (i64, usize)>) -> Result<()> {
    let mut stmt = db.prepare_cached(
        "INSERT INTO study_factor_set_items(set_id,factor_id,folded_count) VALUES(?,?,?)",
    )?;
    for (fid, count) in items {
        stmt.execute(params![id, fid, count])?;
    }
    Ok(())
}

fn records(
    db: &Connection,
    study: &StudyRecord,
    id: Option<i64>,
) -> Result<Vec<StudyFactorSetDetail>> {
    let mut stmt = db.prepare("SELECT s.*,p.name AS parent_name,b.name AS secondary_name,m.name AS model_name FROM study_factor_sets s
 LEFT JOIN study_factor_sets p ON p.id=s.parent_set_id LEFT JOIN study_factor_sets b ON b.id=s.secondary_set_id
 LEFT JOIN factors m ON m.id=s.source_model_id WHERE s.study_id=?1 AND (?2 IS NULL OR s.id=?2) ORDER BY s.id DESC")?;
    let mut rows = stmt.query(params![study.id, id])?;
    let mut result = Vec::new();
    let all = pool(db, study, false, id, None)?;
    let mut members =
        db.prepare("SELECT factor_id,folded_count FROM study_factor_set_items WHERE set_id=?")?;
    while let Some(r) = rows.next()? {
        let include_items = id.is_some();
        let id: i64 = r.get("id")?;
        let mut spec: FactorSetFilterSpec =
            serde_json::from_str(&r.get::<_, String>("spec_json")?)?;
        spec.parent_set_id = r.get("parent_set_id")?;
        spec.secondary_set_id = r.get("secondary_set_id")?;
        let mut items = Vec::new();
        let mut entries = members.query([id])?;
        while let Some(entry) = entries.next()? {
            if let Some(pool_entry) = all.get(&entry.get::<_, i64>(0)?) {
                let mut item = pool_entry.item.clone();
                item.folded_count = entry.get(1)?;
                items.push(item);
            }
        }
        if include_items {
            populate_positive_year_ratios(db, &mut items, &all, None)?;
            populate_has_fingerprint(db, study, &mut items, None)?;
            sort(&mut items, spec.priority);
        }
        let set = StudyFactorSetRecord {
            id,
            study_id: study.id,
            name: r.get("name")?,
            description: r.get("description")?,
            source_kind: parse_stored(r.get("source_kind")?)?,
            parent_set_id: spec.parent_set_id,
            secondary_set_id: spec.secondary_set_id,
            parent_set_name: r.get("parent_name")?,
            secondary_set_name: r.get("secondary_name")?,
            source_seed_run_id: r.get("source_seed_run_id")?,
            source_model_id: r.get("source_model_id")?,
            source_model_name: r.get("model_name")?,
            spec,
            factor_count: items.len(),
            mean_ir: mean(&items, |i| i.ir),
            mean_fitness: mean(&items, |i| i.fitness),
            mean_turnover: mean(&items, |i| i.two_sided_turnover),
            mean_autocorr: mean(&items, |i| i.rank_autocorr_1d),
            created_at: r.get("created_at")?,
            updated_at: r.get("updated_at")?,
        };
        if !include_items {
            items = Vec::new();
        }
        result.push(StudyFactorSetDetail {
            set,
            factor_ids: items.iter().map(|i| i.factor_id).collect(),
            items,
        });
    }
    Ok(result)
}

pub(super) fn detail(
    db: &Connection,
    study: &StudyRecord,
    id: i64,
) -> Result<StudyFactorSetDetail> {
    records(db, study, Some(id))?
        .pop()
        .ok_or_else(|| NotFound(format!("set #{id}")))
}

impl FactorStore {
    pub fn preview_study_factor_set(
        &self,
        target: Option<&str>,
        spec: &FactorSetFilterSpec,
    ) -> Result<FactorSetPreview> {
        self.preview_study_factor_set_cancellable(target, spec, None)
    }

    pub fn preview_study_factor_set_cancellable(
        &self,
        target: Option<&str>,
        spec: &FactorSetFilterSpec,
        stop: Option<&AtomicBool>,
    ) -> Result<FactorSetPreview> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = resolve(&tx, target)?;
        validate(&tx, study.id, spec)?;
        let all = pool(&tx, &study, true, None, stop)?;
        evaluate_set(&self.blobs_dir(), &tx, &study, spec, &all, true, stop)
    }

    pub fn accept_study_factor_set(&self, target: Option<&str>, set_id: i64) -> Result<usize> {
        self.write_tx(|db| {
            let study = resolve(db, target)?;
            if study.status != StudyStatus::Active
                || !study.is_phase_active(PhaseKind::FactorMining)
            {
                return Err(StudyBoundaryViolation(
                    "factor mining phase is locked or inactive".into(),
                ));
            }
            if !exists(db, study.id, set_id)? {
                return Err(NotFound(format!("set #{set_id}")));
            }
            Ok(db.execute(
                "UPDATE study_factors SET status='accepted', updated_at=?1 WHERE
                study_id=?2 AND status='evaluated' AND factor_id IN (SELECT
                i.factor_id FROM study_factor_set_items i JOIN factors f ON
                f.id=i.factor_id WHERE i.set_id=?3 AND f.kind='expr')",
                params![now(), study.id, set_id],
            )?)
        })
    }

    pub fn list_study_factor_sets(&self, study_id: i64) -> Result<Vec<StudyFactorSetRecord>> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        Ok(records(&tx, &load_study(&tx, Some(study_id))?, None)?
            .into_iter()
            .map(|d| d.set)
            .collect())
    }

    pub fn get_study_factor_set(
        &self,
        target: Option<&str>,
        id: i64,
    ) -> Result<StudyFactorSetDetail> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        detail(&tx, &resolve(&tx, target)?, id)
    }

    pub fn create_study_factor_set(
        &self,
        target: Option<&str>,
        input: &CreateStudyFactorSetInput,
    ) -> Result<StudyFactorSetDetail> {
        self.write_tx(|db| {
            let study = editable(db, target)?;
            let sid = study.id;
            let name = check_name(db, sid, &input.name, 0)?;
            let spec = &input.spec;
            validate(db, sid, spec)?;
            if let Some(mid) = input.source_model_id {
                let valid = db
                    .prepare(
                        "SELECT 1 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
                WHERE sf.study_id=? AND f.id=? AND f.kind='lgbm'",
                    )?
                    .exists([sid, mid])?;
                if !valid {
                    return Err(InvalidInput(format!("invalid source model #{mid}")));
                }
            }
            let all = pool(db, &study, true, None, None)?;
            let mut counts = BTreeMap::new();
            if input.factor_ids.is_none() || input.source_kind == FactorSetSourceKind::Derived {
                counts.extend(
                    evaluate_set(&self.blobs_dir(),db, &study, spec, &all, false, None)?
                        .items
                        .into_iter()
                        .map(|i| (i.factor_id, i.folded_count)),
                );
            }
            if let Some(ids) = &input.factor_ids {
                counts = ids
                    .iter()
                    .map(|&id| {
                        if !all.contains_key(&id) {
                            return Err(InvalidInput(format!(
                                "factor #{id} is not an evaluated or accepted expression in this study"
                            )));
                        }
                        Ok((id, counts.get(&id).copied().unwrap_or_default()))
                    })
                    .collect::<Result<_>>()?;
            }
            if counts.is_empty() {
                return Err(InvalidInput(
                    "factor set must contain at least one factor".into(),
                ));
            }
            db.execute(
                "INSERT INTO study_factor_sets(study_id, name, description,
                source_kind, parent_set_id, secondary_set_id, source_model_id,
                spec_json, factor_count, created_at, updated_at) VALUES(?1, ?2,
                ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10)",
                params![
                    sid,
                    name,
                    input.description,
                    input.source_kind.to_string(),
                    spec.parent_set_id,
                    spec.secondary_set_id,
                    input.source_model_id,
                    serde_json::to_string(spec)?,
                    counts.len(),
                    now()
                ],
            )?;
            let id = db.last_insert_rowid();
            save_items(db, id, counts.into_iter())?;
            detail(db, &study, id)
        })
    }

    pub fn update_study_factor_set(
        &self,
        target: Option<&str>,
        id: i64,
        input: &UpdateStudyFactorSetInput,
    ) -> Result<StudyFactorSetDetail> {
        self.write_tx(|db| {
            let study = editable(db, target)?;
            if !exists(db, study.id, id)? {
                return Err(NotFound(format!("set #{id}")));
            }
            let name = input
                .name
                .as_deref()
                .map(|name| check_name(db, study.id, name, id))
                .transpose()?;
            db.execute(
                "UPDATE study_factor_sets SET name=coalesce(?, name),
                description=coalesce(?, description), updated_at=? WHERE id=?",
                params![name, input.description, now(), id],
            )?;
            detail(db, &study, id)
        })
    }

    pub fn delete_study_factor_set(&self, target: Option<&str>, id: i64) -> Result<bool> {
        self.write_tx(|db| {
            let study = editable(db, target)?;
            if db.execute(
                "DELETE FROM study_factor_sets WHERE id=? AND study_id=?",
                [id, study.id],
            )? == 0
            {
                return Err(NotFound(format!("set #{id}")));
            }
            Ok(true)
        })
    }
}
