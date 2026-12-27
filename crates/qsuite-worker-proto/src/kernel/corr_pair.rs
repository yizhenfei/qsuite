use super::*;
use qsuite_combine::ScratchAdmission;
use qsuite_data_engine::AdmittedSessionFactory;
use qsuite_eval::{CorrelationGrid, ExactCorrResult, StrictRankCorrelation};
use qsuite_factor::{ExprKind, FactorStream};
use sha2::{Digest, Sha256};
use std::io::{self, Read, Seek, Write};

const BLOCK_DAYS: usize = 16;
// Keep membership separate: even a non-finite neutralization result is
// distinct from a security that did not enter the cross section.
const CELL: usize = 1 + size_of::<f64>();

fn logical_bytes(days: u64, securities: u64) -> Result<u64, ProtoError> {
    let cells = checked_mul(days, securities, "corr_spill_cells")?;
    checked_mul(cells, CELL as u64, "corr_spill_file")
}

/// Required scratch volume space, including block rounding and safety margin.
pub fn corr_pair_scratch_bytes(days: u64, securities: u64) -> Result<u64, ProtoError> {
    combine_scratch_required_bytes(logical_bytes(days, securities)?, 0)
        .ok_or_else(|| ProtoError::Config("correlation scratch size overflow".into()))
}

/// Formula metadata for a logical matrix. Built outside the scheduler lock
/// and reused for every node, retry and submatrix. It is never sent over the
/// wire: the worker derives its own plan from the actual request.
#[derive(Default)]
pub struct EvalMemoryPlan {
    sources: HashMap<i64, ExprWorkspace>,
    base: Grid,
}

#[derive(Default)]
struct Grid {
    fields: u64,
    cell: u64,
}

impl Grid {
    fn new(eval: &EvalConfig, warmup: usize, fields: FieldSet) -> Result<Self, ProtoError> {
        let fields = eval
            .signal_data_request(warmup, fields)?
            .fields
            .iter()
            .count() as u64;
        // Partition blocks have their own LoadAdmission. A session owns
        // masks and group rows. An index also gathers all six base columns
        // and the requested fields into contiguous buffers.
        let mut cell = 3u64;
        if matches!(eval.universe, qsuite_eval::UniverseSpec::Index(_)) {
            let base = size_of::<f64>()
                + 3 * size_of::<u16>()
                + size_of::<Option<qsuite_core::RiskStatus>>()
                + size_of::<Option<qsuite_core::TradeStatus>>();
            cell += base as u64 + 8 * fields;
        }
        Ok(Self { fields, cell })
    }

    fn bytes(&self, rows: u64, securities: u64) -> Result<u64, ProtoError> {
        let row = checked_add(
            checked_mul(securities, self.cell, "corr_grid_row")?,
            256 + self.fields * 8,
            "corr_dates",
        )?;
        checked_mul(rows, row, "corr_view")
    }
}

struct ExprWorkspace {
    warmup: u64,
    calls: u64,
    cell: u64,
    grid: Grid,
}

impl ExprWorkspace {
    fn new(expr: &str, eval: &EvalConfig) -> Result<Self, ProtoError> {
        let checked = check_factor(&FactorSpec::parse_toml(expr)?)?;
        let mut pending: Vec<_> = checked.spec.steps.iter().map(|s| &s.expr).collect();
        let mut calls = 0u64;
        while let Some(node) = pending.pop() {
            if let ExprKind::Call { args, .. } = &node.kind {
                calls += 1;
                pending.extend(args);
            }
        }
        // The projection may hold both the unaligned and the aligned f64
        // output if the warmup period includes former index constituents.
        let align = if matches!(eval.universe, qsuite_eval::UniverseSpec::Index(_)) {
            16
        } else {
            8
        };
        Ok(Self {
            warmup: checked.warmup_days as u64,
            calls: calls.max(1),
            cell: checked.panel_workspace_bytes_per_cell.max(align) as u64,
            grid: Grid::new(eval, checked.warmup_days, FieldSet::from_checked(&checked))?,
        })
    }

    fn bytes(&self, days: u64, securities: u64, spill: bool) -> Result<u64, ProtoError> {
        let history = checked_add(days, self.warmup, "corr_history")?;
        let (rows, cell) = if spill {
            // Allow one checkpoint per call in addition to the 16-row stream.
            let rows = checked_add(self.warmup, BLOCK_DAYS as u64 + 1, "corr_rows")?;
            (rows, checked_mul(8, self.calls, "corr_buffers")?)
        } else {
            (history, self.cell)
        };
        let cells = checked_mul(rows, securities, "corr_values")?;
        let values = checked_mul(cells, cell, "corr_values_bytes")?;
        let scan = checked_mul(rows, 512, "corr_scan")?;
        let work = checked_add(values, scan, "corr_source")?;
        checked_add(
            work,
            self.grid.bytes(history, securities)?,
            "corr_grid_and_source",
        )
    }
}

impl EvalMemoryPlan {
    pub fn prepare(req: &ComputeRequest) -> Result<Self, ProtoError> {
        match req {
            ComputeRequest::EvalGru(r) => Self::from_eval(r),
            _ => Ok(Self::default()),
        }
    }

    pub(super) fn from_eval(req: &EvalGruRequest) -> Result<Self, ProtoError> {
        let mut plan = Self::default();
        let eval = &req.eval;
        match &req.task {
            GruEvalTask::CorrMatrix { queries, targets } => {
                plan.base = Grid::new(eval, 0, FieldSet::new())?;
                let mut seen = HashSet::new();
                for (id, src) in queries.iter().chain(targets) {
                    if seen.insert(*id)
                        && let WireFactorSource::Expr { expr_toml } = src
                    {
                        plan.sources
                            .insert(*id, ExprWorkspace::new(expr_toml, eval)?);
                    }
                }
            }
            GruEvalTask::CorrPairSpill { left, right } => {
                plan.sources
                    .insert(left.0, ExprWorkspace::new(&left.1, eval)?);
                if left.0 != right.0 {
                    plan.sources
                        .insert(right.0, ExprWorkspace::new(&right.1, eval)?);
                }
            }
            _ => {}
        }
        Ok(plan)
    }

    pub(super) fn base_bytes(&self, days: u64, securities: u64) -> Result<u64, ProtoError> {
        self.base.bytes(days, securities)
    }

    pub(super) fn expression_bytes(
        &self,
        id: i64,
        days: u64,
        securities: u64,
        spill: bool,
    ) -> Result<u64, ProtoError> {
        self.sources
            .get(&id)
            .ok_or(ProtoError::Invalid("missing matrix expression plan"))?
            .bytes(days, securities, spill)
    }

    pub(super) fn spill_bytes(
        &self,
        left: &(i64, String),
        right: &(i64, String),
        days: u64,
        securities: u64,
    ) -> Result<u64, ProtoError> {
        let mut peak = self.expression_bytes(left.0, days, securities, true)?;
        if left.0 != right.0 {
            peak = peak.max(self.expression_bytes(right.0, days, securities, true)?);
        }
        // Alignment, group maps, neutralizer, file row and strict rank workspaces.
        // Fixed allowance covers rolling suffix (2 MiB), u16 group slots and
        // allocator overhead. The base view is dropped before opening a source.
        let rows = checked_mul(securities, 1024, "corr_row_workspaces")?;
        let metadata = checked_mul(left.1.len().max(right.1.len()) as u64, 256, "corr_expr")?;
        let fixed = checked_add(8 * 1024 * 1024, metadata, "corr_fixed")?;
        checked_add(
            checked_add(peak, rows, "corr_workspace")?,
            fixed,
            "corr_total",
        )
    }
}

pub(super) fn signed_pair(left_id: i64, right_id: i64, res: ExactCorrResult) -> SignedCorrPair {
    let mean_rank_corr = if left_id == right_id {
        (res.overlap_days > 0).then_some(1.0)
    } else if res.overlap_days > 0 && res.mean_rank_corr.is_finite() {
        Some(res.mean_rank_corr.clamp(-1.0, 1.0))
    } else {
        None
    };
    SignedCorrPair {
        left_id,
        right_id,
        mean_rank_corr,
        overlap_days: res.overlap_days,
    }
}

fn disk_error(err: io::Error) -> ProtoError {
    match err.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => {
            ProtoError::InsufficientTemporaryDisk(format!("correlation spill: {err}"))
        }
        _ => ProtoError::Io(err),
    }
}

fn visit(
    sessions: &AdmittedSessionFactory,
    eval: &EvalConfig,
    base: &CorrelationGrid,
    checked: &CheckedFactor,
    stop: &AtomicBool,
    mut row: impl FnMut(&[usize], &[f64]) -> Result<(), ProtoError>,
) -> Result<(), ProtoError> {
    check_stop(stop)?;
    let source = sessions.open().prepare_projection_shared(
        &eval.signal_data_request(checked.warmup_days, FieldSet::from_checked(checked))?,
    )?;
    let mut projection = base.projector(&source, eval)?;
    let start = source.panel.eval_start_idx;
    let width = source.securities().len();
    // A single stream starts at the matrix evaluator's original epoch.
    // Advance through pre-sample observations as well, preserving recursive
    // state, downstream lags and calendar-relative rolling reduction order.
    let mut stream = FactorStream::new(checked, source.panel(), source.mask(), start)?;
    let days = source.obs_dates().len();
    for begin in (0..days).step_by(BLOCK_DAYS) {
        check_stop(stop)?;
        let end = (begin + BLOCK_DAYS).min(days);
        let values = stream.advance(start + end)?;
        for o in begin.max(source.first)..end {
            check_stop(stop)?;
            let offset = (o - begin) * width;
            let (cols, neutralized) = projection.project(o, &values[offset..offset + width])?;
            row(cols, neutralized)?;
        }
    }
    check_stop(stop)
}

pub(super) fn spill(
    sessions: &AdmittedSessionFactory,
    eval: &EvalConfig,
    left: &(i64, String),
    right: &(i64, String),
    scratch: Option<&dyn ScratchAdmission>,
    stop: &AtomicBool,
) -> Result<SignedCorrPair, ProtoError> {
    spill_observed(sessions, eval, left, right, scratch, stop, None)
}

pub(super) fn spill_observed(
    sessions: &AdmittedSessionFactory,
    eval: &EvalConfig,
    left: &(i64, String),
    right: &(i64, String),
    scratch: Option<&dyn ScratchAdmission>,
    stop: &AtomicBool,
    probe: Option<&crate::observe::RankCorrSpillProbe>,
) -> Result<SignedCorrPair, ProtoError> {
    check_stop(stop)?;
    let a = check_factor(&FactorSpec::parse_toml(&left.1)?)?;
    let base_start = probe.map(|_| Instant::now());
    let base_res = sessions
        .open()
        .prepare_projection_shared(&eval.signal_data_request(0, FieldSet::new())?);
    if let (Some(p), Some(s)) = (probe, base_start) {
        crate::observe::RankCorrSpillProbe::store_opt(
            &p.base_prepare_wall_us,
            crate::observe::us(s.elapsed()),
        );
    }
    let base_view = base_res?;
    let base = CorrelationGrid::new(&base_view);
    let mut corr = StrictRankCorrelation::default();
    if left.0 == right.0 {
        // CorrMatrix deduplicates by id, retaining the first source.
        let left_start = probe.map(|_| Instant::now());
        let res = visit(sessions, eval, &base, &a, stop, |cols, values| {
            let row = cols.iter().copied().zip(values.iter().copied());
            corr.push(row.clone(), row);
            Ok(())
        });
        if let (Some(p), Some(s)) = (probe, left_start) {
            crate::observe::RankCorrSpillProbe::store_opt(
                &p.left_visit_wall_us,
                crate::observe::us(s.elapsed()),
            );
        }
        res?;
    } else {
        let b = check_factor(&FactorSpec::parse_toml(&right.1)?)?;
        let days = base.days() as u64;
        let width = base.width() as u64;
        let bytes = logical_bytes(days, width)?;
        let required = corr_pair_scratch_bytes(days, width)?;
        check_stop(stop)?;
        let lease = scratch.map(|s| s.reserve(bytes, required)).transpose()?;
        let mut file = <dyn ScratchAdmission>::preallocated_file(bytes).map_err(disk_error)?;
        let mut buf = vec![0u8; width as usize * CELL];
        let mut written = 0;
        let mut digest = Sha256::new();
        let left_start = probe.map(|_| Instant::now());
        let left_res = visit(sessions, eval, &base, &a, stop, |cols, values| {
            buf.fill(0);
            for (&i, &value) in cols.iter().zip(values) {
                let cell = &mut buf[i * CELL..(i + 1) * CELL];
                cell[0] = 1;
                cell[1..].copy_from_slice(&value.to_le_bytes());
            }
            file.write_all(&buf).map_err(disk_error)?;
            digest.update(&buf);
            written += buf.len() as u64;
            if let Some(lease) = &lease {
                lease.record_high_water(written);
            }
            Ok(())
        });
        if let (Some(p), Some(s)) = (probe, left_start) {
            crate::observe::RankCorrSpillProbe::store_opt(
                &p.left_visit_wall_us,
                crate::observe::us(s.elapsed()),
            );
            crate::observe::RankCorrSpillProbe::store_opt(&p.scratch_bytes_written, written);
        }
        left_res?;
        // On filesystems without fallocate a delayed allocation failure
        // may surface only at writeback, after write_all has succeeded.
        let sync_start = probe.map(|_| Instant::now());
        let sync_res = file.sync_data().map_err(disk_error);
        if let (Some(p), Some(s)) = (probe, sync_start) {
            crate::observe::RankCorrSpillProbe::store_opt(
                &p.sync_wall_us,
                crate::observe::us(s.elapsed()),
            );
        }
        sync_res?;
        let expected = digest.finalize_reset();
        file.rewind().map_err(disk_error)?;
        let right_start = probe.map(|_| Instant::now());
        let right_res = visit(sessions, eval, &base, &b, stop, |cols, values| {
            file.read_exact(&mut buf).map_err(disk_error)?;
            digest.update(&buf);
            let stored = buf
                .as_chunks::<CELL>()
                .0
                .iter()
                .enumerate()
                .filter(|(_, cell)| cell[0] != 0)
                .map(|(i, cell)| (i, f64::from_le_bytes(cell[1..].try_into().unwrap())));
            corr.push(stored, cols.iter().copied().zip(values.iter().copied()));
            Ok(())
        });
        if let (Some(p), Some(s)) = (probe, right_start) {
            crate::observe::RankCorrSpillProbe::store_opt(
                &p.right_visit_wall_us,
                crate::observe::us(s.elapsed()),
            );
        }
        right_res?;
        if digest.finalize() != expected {
            return Err(ProtoError::Invalid("correlation spill checksum mismatch"));
        }
    }
    Ok(signed_pair(left.0, right.0, corr.finish(right.0)))
}

#[cfg(test)]
mod matrix_tests;
#[cfg(test)]
mod observation_tests;
#[cfg(test)]
mod tests;
