//! A logical matrix remains one ordered item. Its outstanding rectangles are
//! a depth-first stack, so only the current rectangle can be retried. Other
//! logical items are free to run on other workers at the same time.
use super::{batch::Input, scheduler::ComputeBatch, *};
use std::ops::Range;

#[derive(Clone, Copy, Default)]
pub(super) struct MarketShape {
    pub securities: usize,
    pub latest: Option<qsuite_core::TradeDate>,
}

impl MarketShape {
    pub fn days(&self, req: &EvalGruRequest) -> u64 {
        estimate_trading_days(req.eval.start, req.eval.end, self.latest)
    }
}

type Source = (i64, WireFactorSource);

struct Matrix<'a> {
    req: &'a EvalGruRequest,
    queries: &'a [Source],
    targets: &'a [Source],
}

impl<'a> Matrix<'a> {
    fn from(req: &'a ComputeRequest) -> Option<Self> {
        let ComputeRequest::EvalGru(req) = req else {
            return None;
        };
        let GruEvalTask::CorrMatrix { queries, targets } = &req.task else {
            return None;
        };
        Some(Self {
            req,
            queries,
            targets,
        })
    }

    fn whole(&self) -> Tile {
        Tile {
            rows: 0..self.queries.len(),
            columns: 0..self.targets.len(),
            spill: false,
        }
    }

    fn targets(&self) -> &'a [Source] {
        if self.targets.is_empty() {
            self.queries
        } else {
            self.targets
        }
    }

    fn positions<'b>(&'b self, tile: &'b Tile) -> impl Iterator<Item = (usize, i64, i64)> + 'b {
        tile.rows.clone().flat_map(move |i| {
            let left = self.queries[i].0;
            let diagonal = tile.columns.is_empty();
            let columns = if diagonal {
                i..tile.rows.end
            } else {
                tile.columns.clone()
            };
            columns.filter_map(move |j| {
                let right = self.targets()[j].0;
                (diagonal || left != right).then_some((i, left, right))
            })
        })
    }
}

#[derive(Clone, Debug)]
pub(super) struct Tile {
    rows: Range<usize>,
    // Empty columns designate a triangular block on the original query axis.
    columns: Range<usize>,
    pub spill: bool,
}

impl Tile {
    pub fn units(&self) -> usize {
        #[cfg(test)]
        super::scheduler::count_tile_units();
        let n = self.rows.len();
        if self.columns.is_empty() {
            n.saturating_mul(n.saturating_add(1)) / 2
        } else {
            n.saturating_mul(self.columns.len())
        }
    }

    fn children(&self, matrix: &Matrix<'_>, allow_spill: bool) -> Vec<Self> {
        let (n, m) = (self.rows.len(), self.columns.len());
        let middle = self.rows.start + n / 2;
        let left = self.rows.start..middle;
        let right = middle..self.rows.end;
        let rect = |rows, columns| Self {
            rows,
            columns,
            spill: false,
        };
        if n == 0 || self.spill {
            vec![]
        } else if m == 0 && n > 1 {
            vec![
                rect(left.clone(), 0..0),
                rect(left, right.clone()),
                rect(right, 0..0),
            ]
        } else if m > n {
            let j = self.columns.start + m / 2;
            vec![
                rect(self.rows.clone(), self.columns.start..j),
                rect(self.rows.clone(), j..self.columns.end),
            ]
        } else if n > 1 {
            vec![
                rect(left, self.columns.clone()),
                rect(right, self.columns.clone()),
            ]
        } else if allow_spill && self.spill_sources(matrix).is_some() {
            vec![Self {
                spill: true,
                ..self.clone()
            }]
        } else {
            vec![]
        }
    }

    fn spill_sources<'a>(&self, matrix: &Matrix<'a>) -> Option<(&'a Source, &'a Source)> {
        let left = &matrix.queries[self.rows.start];
        let right = if self.columns.is_empty() {
            left
        } else {
            &matrix.targets()[self.columns.start]
        };
        (matches!(left.1, WireFactorSource::Expr { .. })
            && matches!(right.1, WireFactorSource::Expr { .. })
            && (self.columns.is_empty() || left.0 != right.0))
            .then_some((left, right))
    }

    /// During admission only count selected attachments. Validate and copy raw
    /// bytes once when sending, outside the scheduler lock.
    fn project(&self, m: &Matrix<'_>, send: bool) -> Result<(EvalGruRequest, u64), ProtoError> {
        let mut builder = BlobAttachmentBuilder::new();
        let mut bytes = 0u64;
        let task = if self.spill {
            let (left, right) = self
                .spill_sources(m)
                .ok_or(ProtoError::Invalid("invalid spill pair"))?;
            let expr = |(id, source): &Source| {
                let WireFactorSource::Expr { expr_toml } = source else {
                    unreachable!()
                };
                (*id, expr_toml.clone())
            };
            GruEvalTask::CorrPairSpill {
                left: expr(left),
                right: expr(right),
            }
        } else {
            let mut seen = HashSet::new();
            let mut sources = |items: &[Source]| -> Result<Vec<Source>, ProtoError> {
                let mut sources = items.to_vec();
                for (_, s) in &mut sources {
                    if let WireFactorSource::Gru {
                        model_blob,
                        model_sha256,
                        ..
                    }
                    | WireFactorSource::Combine {
                        model_blob,
                        model_sha256,
                        ..
                    } = s
                    {
                        if send {
                            *model_blob = builder
                                .attach_bytes(model_sha256, model_blob.bytes(&m.req.blobs)?)?;
                        } else if seen.insert(model_sha256.clone()) {
                            bytes = bytes.saturating_add(u64::from(model_blob.len));
                        }
                    }
                }
                Ok(sources)
            };
            GruEvalTask::CorrMatrix {
                queries: sources(&m.queries[self.rows.clone()])?,
                targets: sources(&m.targets()[self.columns.clone()])?,
            }
        };
        Ok((
            EvalGruRequest {
                eval: m.req.eval.clone(),
                fp: m.req.fp.clone(),
                task,
                blobs: builder.into_bytes(),
            },
            bytes,
        ))
    }

    pub fn request(&self, input: &Input, idx: usize) -> Result<ComputeRequest, ProtoError> {
        input
            .with_request(idx, |req| {
                let matrix = Matrix::from(req).ok_or(ProtoError::Invalid("missing matrix"))?;
                Ok(ComputeRequest::EvalGru(self.project(&matrix, true)?.0))
            })
            .ok_or(ProtoError::Invalid("missing matrix item"))?
    }
}

struct SessionLimit {
    session: String,
    max_mb: u64,
    declined_pair: bool,
}

/// Keep completed rows until the last tile of this logical item. Left children
/// run first, so each row is appended in its original target order.
pub(super) struct Plan {
    pending: Vec<Tile>,
    rows: Vec<Vec<SignedCorrPair>>,
    // A cold load or workspace can make the static estimate optimistic.
    // Learn only within this matrix and this worker session.
    limits: HashMap<u64, SessionLimit>,
    pub bytes: usize,
}

impl Plan {
    pub fn record_refusal(&mut self, worker: u64, session: &str, requested_mb: u64) {
        // Leave room for small differences in warmup and field footprints
        // between siblings. Only the size of future tiles is affected.
        let limit = requested_mb.saturating_sub(requested_mb.div_ceil(10));
        // Called after shrinking. A spill tile means even the RAM-only
        // singleton was rejected, not merely a larger parent matrix.
        let declined_pair = self.tile().spill;
        if let Some(entry) = self.limits.get_mut(&worker)
            && entry.session == session
        {
            entry.max_mb = entry.max_mb.min(limit);
            entry.declined_pair |= declined_pair;
        } else {
            self.limits.insert(
                worker,
                SessionLimit {
                    session: session.to_owned(),
                    max_mb: limit,
                    declined_pair,
                },
            );
        }
    }

    pub fn tile_limit(&self, worker: u64, session: &str) -> Option<u64> {
        // Keep RAM available as a fallback for a single pair.
        self.limits.get(&worker).and_then(|entry| {
            (entry.session == session && self.tile().units() > 1).then_some(entry.max_mb)
        })
    }

    pub fn prefers_spill(&self, worker: u64, session: &str, requested_mb: u64) -> bool {
        !self.tile().spill
            && self.tile().units() == 1
            && self.limits.get(&worker).is_some_and(|entry| {
                entry.session == session && entry.declined_pair && requested_mb > entry.max_mb
            })
    }

    pub fn set_spill(&mut self, spill: bool) {
        self.pending.last_mut().expect("unfinished matrix").spill = spill;
    }

    pub fn tile(&self) -> &Tile {
        #[cfg(test)]
        super::scheduler::count_plan_tile();
        self.pending.last().expect("unfinished matrix")
    }

    pub fn remaining_units(&self) -> usize {
        self.pending.iter().map(Tile::units).sum()
    }

    pub fn projected(&self, req: &ComputeRequest) -> Result<(EvalGruRequest, u64), ProtoError> {
        let matrix = Matrix::from(req).ok_or(ProtoError::Invalid("missing matrix"))?;
        self.tile().project(&matrix, false)
    }

    pub fn accept(
        &mut self,
        input: &Input,
        idx: usize,
        response: ComputeResponse,
    ) -> Result<Option<ComputeResponse>, ProtoError> {
        let ComputeResponse::EvalGru(out) = response else {
            return Err(ProtoError::Invalid("expected correlation response"));
        };
        let EvalGruResponse::CorrPairs(pairs) = *out else {
            return Err(ProtoError::Invalid("expected correlation pairs"));
        };
        let tile = self.pending.pop().expect("unfinished matrix");
        input
            .with_request(idx, |req| {
                let matrix = Matrix::from(req).ok_or(ProtoError::Invalid("missing matrix"))?;
                let mut pairs = pairs.into_iter();
                for (row, left, right) in matrix.positions(&tile) {
                    let pair = pairs
                        .next()
                        .ok_or(ProtoError::Invalid("truncated correlation tile"))?;
                    check_pair(left, right, &pair)?;
                    self.rows[row].push(pair);
                }
                if pairs.next().is_some() {
                    return Err(ProtoError::Invalid("extra correlation pair"));
                }
                Ok(())
            })
            .ok_or(ProtoError::Invalid("missing matrix item"))??;
        Ok(self.pending.is_empty().then(|| {
            let rows = std::mem::take(&mut self.rows)
                .into_iter()
                .flatten()
                .collect();
            ComputeResponse::EvalGru(Box::new(EvalGruResponse::CorrPairs(rows)))
        }))
    }
}

fn check_pair(left: i64, right: i64, pair: &SignedCorrPair) -> Result<(), ProtoError> {
    if (left, right) != (pair.left_id, pair.right_id)
        || pair
            .mean_rank_corr
            .is_some_and(|v| !(-1.0..=1.0).contains(&v))
        || (pair.overlap_days > 0) != pair.mean_rank_corr.is_some()
        || (left == right
            && pair
                .mean_rank_corr
                .is_some_and(|r| r.to_bits() != 1.0_f64.to_bits()))
    {
        return Err(ProtoError::Invalid("invalid correlation cell"));
    }
    Ok(())
}

impl ComputeBatch {
    pub fn shrink_matrix(&mut self, idx: usize, allow_spill: bool) -> bool {
        if self.input.kind() != ComputeKind::RankCorrelation {
            return false;
        }
        self.input.with_request(idx, |request| {
            let Some(matrix) = Matrix::from(request) else { return false };
            let current = self.matrices.get(&idx);
            if current.is_none() {
                // The kernel treats an ID as the first source carrying it.
                // Only tile a matrix when this identity is unambiguous.
                let mut ids = HashMap::new();
                for (id, source) in matrix.queries.iter().chain(matrix.targets) {
                    if let Some(previous) = ids.insert(id, source)
                        && (matrix.targets.is_empty() || !matches!((previous, source),
                            (WireFactorSource::Expr { expr_toml: x }, WireFactorSource::Expr { expr_toml: y }) if x == y))
                    {
                        return false;
                    }
                }
            }
            let tile = current.map_or_else(|| matrix.whole(), |p| p.tile().clone());
            let mut children = tile.children(&matrix, allow_spill);
            // A rectangular singleton on the diagonal has no output. It
            // cannot be sent as an ordinary (self-inclusive) diagonal tile.
            children.retain(|child| matrix.positions(child).next().is_some());
            if children.is_empty() { return false; }
            let plan = self.matrices.entry(idx).or_insert_with(|| Plan {
                pending: vec![tile],
                rows: vec![Vec::new(); matrix.queries.len()],
                limits: HashMap::new(),
                bytes: 0,
            });
            plan.pending.pop();
            plan.pending.extend(children.into_iter().rev());
            true
        }).unwrap_or(false)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct TileIdentity {
    pub rows_start: usize,
    pub rows_end: usize,
    pub cols_start: usize,
    pub cols_end: usize,
    pub spill: bool,
    pub units: usize,
}

impl Tile {
    pub(super) fn identity_from_units(&self, units: usize) -> TileIdentity {
        TileIdentity {
            rows_start: self.rows.start,
            rows_end: self.rows.end,
            cols_start: self.columns.start,
            cols_end: self.columns.end,
            spill: self.spill,
            units,
        }
    }

    #[cfg(test)]
    pub(super) fn identity(&self) -> TileIdentity {
        super::scheduler::count_tile_identity();
        self.identity_from_units(self.units())
    }
}
