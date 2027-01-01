use super::*;
use qsuite_worker_proto::observe;
mod cache;
pub(super) use cache::WindowCorrelations;
#[cfg(test)]
mod observation_tests;

struct WaveTiming {
    scope: observe::Scope,
    expected: usize,
    kept: bool,
    valid: usize,
    start: u64,
    previous: Option<(usize, u64)>,
    last: Option<(usize, u64)>,
    closed: Option<u64>,
    status: &'static str,
}
impl WaveTiming {
    fn accepted(&mut self, index: usize, at: u64) {
        self.valid = self.valid.saturating_add(1);
        self.previous = self.last.replace((index, at));
    }
    fn fields(&self) -> serde_json::Value {
        let complete =
            self.status == "complete" && self.expected > 0 && self.valid == self.expected;
        serde_json::json!({"scope":self.scope,"phase":if self.kept{"kept"}else{"peer"},
            "expected":self.expected,"valid":self.valid,"start_us":self.start,
            "previous":self.previous.filter(|_|complete),"last":self.last.filter(|_|complete),
            "close_us":self.closed,"status":self.status})
    }
}
impl Drop for WaveTiming {
    fn drop(&mut self) {
        observe::event("corr", || self.fields());
    }
}

const QUERY_CHUNK: usize = 8;
const TARGET_CHUNK: usize = 16;

#[derive(Default)]
pub(super) struct WaveConflicts {
    against_kept: HashSet<i64>,
    within_wave: HashSet<(i64, i64)>,
}

impl WaveConflicts {
    fn record(
        &mut self,
        left: i64,
        right: i64,
        value: Option<f64>,
        limit: f64,
        against_kept: bool,
    ) {
        if left == right || !value.is_some_and(|corr| corr.abs() > limit) {
            return;
        }
        if against_kept {
            self.against_kept.insert(left);
        } else {
            self.within_wave.insert(corr_pair_key(left, right));
        }
    }

    pub(super) fn conflicts(&self, id: i64, added: &[i64]) -> bool {
        self.against_kept.contains(&id)
            || added
                .iter()
                .any(|&other| self.within_wave.contains(&corr_pair_key(id, other)))
    }
}

struct CorrBlock {
    queries: Vec<i64>,
    targets: Vec<i64>,
    against_kept: bool,
}

impl CorrBlock {
    fn units(&self) -> usize {
        let n = self.queries.len();
        if self.targets.is_empty() {
            n * (n + 1) / 2
        } else {
            n * self.targets.len()
        }
    }

    // CorrMatrix preserves row order within a block, including the diagonal.
    fn pairs(&self) -> impl Iterator<Item = (i64, i64)> + '_ {
        self.queries.iter().enumerate().flat_map(|(i, &left)| {
            let row = if self.targets.is_empty() {
                &self.queries[i..]
            } else {
                &self.targets
            };
            row.iter().map(move |&right| (left, right))
        })
    }

    fn consume(
        &self,
        response: ComputeResponse,
        limit: f64,
        conflicts: &mut WaveConflicts,
    ) -> std::result::Result<Vec<SignedCorrPair>, ProtoError> {
        let ComputeResponse::EvalGru(out) = response else {
            return Err(ProtoError::Invalid(
                "expected EvalGru for rolling correlation",
            ));
        };
        let EvalGruResponse::CorrPairs(pairs) = *out else {
            return Err(ProtoError::Invalid("expected rolling CorrPairs"));
        };
        if pairs.len() != self.units() {
            return Err(ProtoError::Invalid(
                "rolling correlation pair count mismatch",
            ));
        }
        for (pair, (left, right)) in pairs.iter().zip(self.pairs()) {
            if (pair.left_id, pair.right_id) != (left, right) {
                return Err(ProtoError::Invalid("unexpected rolling correlation pair"));
            }
            if pair.mean_rank_corr.is_some() != (pair.overlap_days > 0) {
                return Err(ProtoError::Invalid(
                    "inconsistent rolling correlation overlap",
                ));
            }
            let Some(corr) = pair.mean_rank_corr else {
                continue;
            };
            if !(-1.0..=1.0).contains(&corr) || (left == right && corr != 1.0) {
                return Err(ProtoError::Invalid("invalid rolling correlation value"));
            }
            conflicts.record(left, right, Some(corr), limit, self.against_kept);
        }
        Ok(pairs)
    }
}

struct CorrSource<'a> {
    blocks: &'a [CorrBlock],
    eval: &'a EvalConfig,
    expressions: &'a HashMap<i64, &'a str>,
}

impl OrderedRequestSource for CorrSource<'_> {
    fn len(&self) -> usize {
        self.blocks.len()
    }

    fn kind(&self) -> ComputeKind {
        ComputeKind::RankCorrelation
    }

    fn deliver_out_of_order(&self) -> bool {
        true
    }

    fn item_spec(&self, index: usize) -> OrderedItemSpec {
        let units = self.blocks[index].units();
        OrderedItemSpec {
            kind: self.kind(),
            work_units: units,
            max_parallelism: units,
            requires_lightgbm: false,
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        }
    }

    fn build_request(&mut self, index: usize) -> std::result::Result<ComputeRequest, ProtoError> {
        let block = &self.blocks[index];
        let sources = |ids: &[i64]| {
            ids.iter()
                .map(|&id| {
                    let &expr = self
                        .expressions
                        .get(&id)
                        .ok_or(ProtoError::Invalid("missing rolling factor expression"))?;
                    Ok((
                        id,
                        WireFactorSource::Expr {
                            expr_toml: expr.to_owned(),
                        },
                    ))
                })
                .collect::<std::result::Result<Vec<_>, ProtoError>>()
        };
        Ok(ComputeRequest::EvalGru(EvalGruRequest {
            eval: self.eval.clone(),
            fp: FingerprintConfig::default(),
            task: GruEvalTask::CorrMatrix {
                queries: sources(&block.queries)?,
                targets: sources(&block.targets)?,
            },
            blobs: Vec::new(),
        }))
    }
}

fn kept_blocks(wave: &[i64], kept: &[i64]) -> Vec<CorrBlock> {
    wave.chunks(QUERY_CHUNK)
        .flat_map(|queries| {
            kept.chunks(TARGET_CHUNK).map(move |targets| CorrBlock {
                queries: queries.to_vec(),
                targets: targets.to_vec(),
                against_kept: true,
            })
        })
        .collect()
}

fn peer_blocks(mut wave: &[i64]) -> Vec<CorrBlock> {
    let mut blocks = Vec::new();
    while !wave.is_empty() {
        let (queries, rest) = wave.split_at(QUERY_CHUNK.min(wave.len()));
        // Only the local triangle needs diagonal entries. Each cross-block pair
        // belongs to the earlier query chunk, never to its reverse.
        if queries.len() > 1 {
            blocks.push(CorrBlock {
                queries: queries.to_vec(),
                targets: Vec::new(),
                against_kept: false,
            });
        }
        for targets in rest.chunks(TARGET_CHUNK) {
            blocks.push(CorrBlock {
                queries: queries.to_vec(),
                targets: targets.to_vec(),
                against_kept: false,
            });
        }
        wave = rest;
    }
    blocks
}

/// A nonempty target list requests only the cross product. With no targets,
/// compare the surviving candidates with one another, as in CorrMatrix.
#[cfg(test)]
pub(super) fn compare_wave(
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    expressions: &HashMap<i64, &str>,
    wave: &[i64],
    kept: &[i64],
    limit: f64,
    stop: Option<&AtomicBool>,
) -> Result<WaveConflicts> {
    let blocks = if kept.is_empty() {
        peer_blocks(wave)
    } else {
        kept_blocks(wave, kept)
    };
    compare_blocks(backend, prepared, expressions, &blocks, limit, stop).map(|(c, _)| c)
}

fn compare_blocks(
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    expressions: &HashMap<i64, &str>,
    blocks: &[CorrBlock],
    limit: f64,
    stop: Option<&AtomicBool>,
) -> Result<(WaveConflicts, Vec<SignedCorrPair>)> {
    let mut timing = observe::now().map(|start| WaveTiming {
        scope: backend.observation(),
        start,
        expected: blocks.len(),
        kept: blocks.first().map_or_else(
            || backend.observation().comparison == Some("kept"),
            |b| b.against_kept,
        ),
        valid: 0,
        previous: None,
        last: None,
        closed: None,
        status: "cancelled",
    });
    check_stop(stop)?;
    let mut conflicts = WaveConflicts::default();
    if blocks.is_empty() {
        if let Some(t) = &mut timing {
            t.status = "skipped";
        }
        return Ok((conflicts, Vec::new()));
    }
    let mut source = CorrSource {
        blocks,
        eval: &prepared.eval,
        expressions,
    };
    let mut seen = vec![false; blocks.len()];
    // The cluster debits this forecast as each ordered item is enqueued.
    let units = blocks.iter().map(CorrBlock::units).sum::<usize>();
    let mut validated = Vec::with_capacity(units);
    let supply = SupplyClear(backend, source.kind());
    supply.0.report_supply(supply.1, units, units);
    let local_stop = AtomicBool::new(false);
    let stop = stop.unwrap_or(&local_stop);
    if let Some(t) = &mut timing {
        t.status = "failed";
    }
    let stream = supply.0.execute_request_stream(
        RequestStream::Ordered {
            source: &mut source,
            on_progress: None,
        },
        stop,
        &mut |_, range, response| {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let response = response?;
            let i = range.start;
            if range.len() != 1 || i >= blocks.len() || seen[i] {
                return Err(ProtoError::Invalid(
                    "invalid or duplicate rolling correlation block",
                ));
            }
            let pairs = blocks[i].consume(response, limit, &mut conflicts)?;
            validated.extend(pairs.into_iter().filter(|p| p.left_id != p.right_id));
            seen[i] = true;
            if let Some(t) = &mut timing
                && let Some(at) = observe::now()
            {
                t.accepted(i, at);
            }
            Ok(StreamDecision::Continue)
        },
    );
    if let Some(t) = &mut timing {
        t.closed = observe::now();
        if stop.load(Ordering::Acquire) || matches!(stream, Err(ProtoError::Cancelled)) {
            t.status = "cancelled";
        }
    }
    stream.map_err(proto_error)?;
    check_stop(Some(stop))?;
    if !seen.into_iter().all(|delivered| delivered) {
        return Err(invalid("incomplete rolling correlation stream"));
    }
    if let Some(t) = &mut timing {
        t.status = "complete";
    }
    Ok((conflicts, validated))
}

#[cfg(test)]
mod tests {
    mod reuse_tests;
    use super::*;

    fn prepared() -> PrepareSeedEvalOutput {
        let end = TradeDate::from_ymd(2024, 1, 2).unwrap();
        PrepareSeedEvalOutput {
            eval: EvalConfig::new(end),
            resolved_end: end,
            eval_config_hash: String::new(),
            fp_config_hash: String::new(),
            panel_scope: String::new(),
            calendar_dates: vec![end.to_string()],
        }
    }

    #[derive(Default, Debug, Clone, Copy)]
    enum Fault {
        #[default]
        None,
        Truncate,
        Duplicate,
        BadRange,
        OutOfBounds,
        WrongResponse,
        WrongTask,
        BadPairs(fn(&mut Vec<SignedCorrPair>)),
        Cancel,
        CancelAfterDelivery,
        WorkerError,
    }

    #[derive(Default)]
    struct Mock {
        fault: Fault,
        supply: Vec<usize>,
        pairs: HashSet<(i64, i64)>,
        streams: usize,
    }

    impl KernelBackend for Mock {
        fn execute_request(
            &mut self,
            _: ComputeRequest,
            _: &AtomicBool,
        ) -> std::result::Result<ComputeResponse, ProtoError> {
            panic!("rolling correlations must use the ordered stream");
        }

        fn report_supply(&mut self, kind: ComputeKind, units: usize, parallelism: usize) {
            assert_eq!(kind, ComputeKind::RankCorrelation);
            assert_eq!(units, parallelism);
            self.supply.push(units);
        }

        fn execute_request_stream(
            &mut self,
            stream: RequestStream<'_>,
            stop: &AtomicBool,
            on_chunk: &mut StreamChunkCallback<'_>,
        ) -> std::result::Result<(), ProtoError> {
            let RequestStream::Ordered { source, .. } = stream else {
                panic!("expected ordered stream")
            };
            self.streams += 1;
            assert!(source.deliver_out_of_order());
            assert_eq!(source.kind(), ComputeKind::RankCorrelation);
            for i in (0..source.len()).rev() {
                if i == 0 && matches!(self.fault, Fault::Truncate) {
                    return Ok(());
                }
                let spec = source.item_spec(i);
                let req = source.build_request(i)?;
                assert_eq!(spec.kind, req.kind());
                assert_eq!(spec.work_units, req.estimated_units());
                assert_eq!(spec.max_parallelism, spec.work_units);
                assert!(!spec.requires_lightgbm);
                let ComputeRequest::EvalGru(req) = req else {
                    panic!("expected EvalGru")
                };
                assert_eq!(req.eval.start, prepared().eval.start);
                let GruEvalTask::CorrMatrix { queries, targets } = req.task else {
                    panic!("expected CorrMatrix")
                };
                assert!((1..=8).contains(&queries.len()));
                assert!(targets.len() <= 16);
                assert!(!targets.is_empty() || queries.len() > 1);
                let mut sources = HashSet::new();
                for (id, src) in queries.iter().chain(&targets) {
                    assert!(sources.insert(id));
                    assert!(
                        matches!(src, WireFactorSource::Expr { expr_toml } if *expr_toml == id.to_string())
                    );
                }
                let mut pairs = Vec::new();
                for (j, &(left_id, _)) in queries.iter().enumerate() {
                    let row = if targets.is_empty() {
                        &queries[j..]
                    } else {
                        &targets
                    };
                    for &(right_id, _) in row {
                        assert!(self.pairs.insert((left_id, right_id)));
                        let mean_rank_corr = match (left_id, right_id) {
                            (a, b) if a == b => Some(1.0),
                            (1, 101) | (2, 3) => Some(-0.9),
                            (2, 9) => Some(0.9),
                            (3, 101) => None,
                            (4, 101) => Some(-0.8),
                            _ => Some(0.8),
                        };
                        pairs.push(SignedCorrPair {
                            left_id,
                            right_id,
                            mean_rank_corr,
                            overlap_days: usize::from(mean_rank_corr.is_some()),
                        });
                    }
                }
                assert_eq!(pairs.len(), spec.work_units);
                let mut range = i..i + 1;
                match self.fault {
                    Fault::BadRange => range.end += 1,
                    Fault::OutOfBounds => range = source.len()..source.len() + 1,
                    Fault::BadPairs(edit) => edit(&mut pairs),
                    Fault::Cancel => stop.store(true, Ordering::Release),
                    _ => {}
                }
                let response = match self.fault {
                    Fault::WrongResponse => Ok(ComputeResponse::RoundFinalized),
                    Fault::WrongTask => Ok(ComputeResponse::EvalGru(Box::new(
                        EvalGruResponse::Screened(vec![]),
                    ))),
                    Fault::WorkerError => Err(ProtoError::Storage("worker failed".into())),
                    _ => Ok(ComputeResponse::EvalGru(Box::new(
                        EvalGruResponse::CorrPairs(pairs),
                    ))),
                };
                if matches!(self.fault, Fault::Duplicate) {
                    on_chunk(self, range.clone(), Ok(response.as_ref().unwrap().clone()))?;
                }
                on_chunk(self, range, response)?;
            }
            if matches!(self.fault, Fault::CancelAfterDelivery) {
                stop.store(true, Ordering::Release);
            }
            Ok(())
        }
    }

    fn run(
        mock: &mut Mock,
        wave: &[i64],
        kept: &[i64],
        stop: Option<&AtomicBool>,
    ) -> Result<WaveConflicts> {
        let raw: Vec<_> = wave
            .iter()
            .chain(kept)
            .map(|&id| (id, id.to_string()))
            .collect();
        let expressions = raw.iter().map(|(id, expr)| (*id, expr.as_str())).collect();
        let mut blocks = peer_blocks(wave);
        blocks.extend(kept_blocks(wave, kept));
        compare_blocks(mock, &prepared(), &expressions, &blocks, 0.8, stop).map(|(c, _)| c)
    }

    #[test]
    fn bounded_blocks_cover_each_required_pair_once() {
        for (n, k) in [(1, 1), (2, 0), (8, 16), (9, 17), (17, 0), (24, 97)] {
            let mut mock = Mock::default();
            let wave: Vec<_> = (1..=n).rev().collect();
            let kept: Vec<_> = (101..101 + k).collect();
            run(&mut mock, &wave, &kept, None).unwrap();
            let mut expected = HashSet::new();
            for (i, &left) in wave.iter().enumerate() {
                for &right in wave[i + 1..].iter().chain(&kept) {
                    expected.insert((left, right));
                }
                if wave.len() % 8 != 1 || i + 1 < wave.len() {
                    expected.insert((left, left));
                }
            }
            assert_eq!(mock.pairs, expected);
            assert_eq!(mock.streams, 1);
            assert_eq!(mock.supply, [expected.len(), 0]);
        }
    }

    #[test]
    fn out_of_order_blocks_only_conflict_with_kept_and_selected_peers() {
        let mut mock = Mock::default();
        let conflicts = run(&mut mock, &(1..=9).collect::<Vec<_>>(), &[101], None).unwrap();
        assert_eq!(conflicts.against_kept, HashSet::from([1]));
        assert_eq!(conflicts.within_wave, HashSet::from([(2, 3), (2, 9)]));
        assert!(conflicts.conflicts(1, &[]));
        assert!(!conflicts.conflicts(3, &[1]));
        assert!(conflicts.conflicts(3, &[2]));
        assert!(conflicts.conflicts(9, &[4, 2]));
        assert!(!conflicts.conflicts(9, &[3]));
        assert!(!conflicts.conflicts(4, &[2]));
    }

    #[test]
    fn no_work_or_pre_cancelled_wave_never_dispatches() {
        let mut mock = Mock::default();
        for (wave, kept) in [(&[][..], &[1][..]), (&[1], &[])] {
            let result = run(&mut mock, wave, kept, None).unwrap();
            assert!(!result.conflicts(1, &[]));
        }
        assert!(matches!(
            run(&mut mock, &[1, 2], &[], Some(&AtomicBool::new(true))),
            Err(FactorServiceError::Interrupted(_))
        ));
        assert_eq!(mock.streams, 0);
        assert!(mock.supply.is_empty());
    }

    #[test]
    fn malformed_streams_fail_closed_and_clear_supply() {
        use Fault::*;
        for fault in [
            Truncate,
            Duplicate,
            BadRange,
            OutOfBounds,
            WrongResponse,
            WrongTask,
            WorkerError,
            BadPairs(|p| {
                p.pop();
            }),
            BadPairs(|p| p.push(p[0].clone())),
            BadPairs(|p| p.swap(0, 1)),
            BadPairs(|p| p[1] = p[0].clone()),
            BadPairs(|p| p[1].right_id = 999),
            BadPairs(|p| p[1].mean_rank_corr = Some(f64::NAN)),
            BadPairs(|p| p[1].mean_rank_corr = Some(f64::INFINITY)),
            BadPairs(|p| p[1].mean_rank_corr = Some(-1.01)),
            BadPairs(|p| p[1].overlap_days = 0),
            BadPairs(|p| p[1].mean_rank_corr = Option::None),
            BadPairs(|p| p[0].mean_rank_corr = Some(0.5)),
        ] {
            let mut mock = Mock {
                fault,
                ..Mock::default()
            };
            let result = run(&mut mock, &[1, 2], &[], Option::None);
            assert!(
                matches!(
                    result,
                    Err(FactorServiceError::Storage(_) | FactorServiceError::InvalidInput(_))
                ),
                "{fault:?}"
            );
            assert_eq!(mock.supply, [3, 0], "{fault:?}");
        }
    }

    #[test]
    fn cancellation_during_and_after_delivery_clears_supply() {
        for fault in [Fault::Cancel, Fault::CancelAfterDelivery] {
            let mut mock = Mock {
                fault,
                ..Mock::default()
            };
            let stop = AtomicBool::new(false);
            assert!(matches!(
                run(&mut mock, &[1, 2], &[101], Some(&stop)),
                Err(FactorServiceError::Interrupted(_))
            ));
            assert!(stop.load(Ordering::Acquire));
            assert_eq!(mock.supply.first(), Some(&5));
            assert_eq!(mock.supply.last(), Some(&0));
        }
    }
}
