//! Evaluate eligible candidates on the exact PIT or rolling window.
use super::*;
use qsuite_storage::blobs::validate_sha256;

#[derive(Default)]
pub(super) struct Coverage {
    candidates: usize,
    invalid: usize,
}

impl Coverage {
    pub(super) fn passes(
        &mut self,
        spec: &FactorSetFilterSpec,
        item: &FactorSetItemSummary,
        included: bool,
        retain: bool,
    ) -> bool {
        self.candidates += 1;
        if !spec.cne5_sortable(item)
            || (!included && !spec.cne5.available(item.cne5.as_ref(), retain))
        {
            self.invalid += 1;
            return false;
        }
        included || spec.cne5.matches(item.cne5.as_ref(), retain)
    }

    pub(super) fn selection<'a>(
        &self,
        spec: &FactorSetFilterSpec,
        members: impl Iterator<Item = &'a FactorSetItemSummary>,
    ) -> Cne5Selection {
        Cne5Selection::new(
            spec.cne5.effective_ret_kind(),
            self.candidates,
            self.invalid,
            members
                .filter_map(|item| Some((item.factor_id, item.cne5?)))
                .collect(),
        )
    }
}

/// Use the same maximum lookback as the original candidate pool, even after
/// scalar screening. Stable input order also makes split requests reproducible.
pub(super) fn evaluate(
    backend: &mut dyn KernelBackend,
    spec: &FactorSetFilterSpec,
    prepared: &PrepareSeedEvalOutput,
    compiled: &[Candidate],
    items: &mut [FactorSetItemSummary],
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<()> {
    let total = items.len();
    if total == 0 {
        return Ok(());
    }
    check_stop(stop)?;
    let mut by_id: HashMap<_, _> = compiled.iter().map(|c| (c.id, c)).collect();
    items.sort_unstable_by_key(|i| i.factor_id);
    let ordered = items
        .iter()
        .map(|i| {
            by_id
                .remove(&i.factor_id)
                .ok_or_else(|| invalid("unexpected CNE5 candidate"))
        })
        .collect::<Result<Vec<_>>>()?;
    drop(by_id);
    let ret_kind = spec.cne5.effective_ret_kind();
    let req = ComputeRequest::ScreenCne5(ScreenCne5Batch {
        eval: prepared.eval.clone(),
        warmup_days: compiled.iter().map(|c| c.warmup).max().unwrap_or_default(),
        ret_kind,
        items: ordered.iter().map(|c| (c.id, c.expr.clone())).collect(),
    });
    let mut spec_hash = None;
    let supply = SupplyClear(backend, ComputeKind::ScreenCne5);
    supply.0.report_supply(supply.1, total, total);
    progress("CNE5 诊断", 0, total)?;
    stream_compute(
        supply.0,
        req,
        Some(ScreenCne5Batch::MAX_ITEMS),
        stop,
        |_, range, response| {
            let ComputeResponse::Cne5Screened(out) = response else {
                return Err(invalid("expected Cne5Screened"));
            };
            out.validate_metrics().map_err(proto_error)?;
            if out.eval_config_hash != prepared.eval_config_hash
                || out.ret_kind != ret_kind
                || out.items.len() != range.len()
                || validate_sha256(&out.cne5_spec_hash).is_err()
                || out.cne5_spec_hash.bytes().all(|b| b == b'0')
                || spec_hash
                    .as_ref()
                    .is_some_and(|hash| *hash != out.cne5_spec_hash)
            {
                return Err(invalid("CNE5 evaluation window mismatch"));
            }
            spec_hash = Some(out.cne5_spec_hash);
            check_stop(stop)?;
            for ((id, hash, metrics), (input, item)) in out
                .items
                .into_iter()
                .zip(ordered[range.clone()].iter().zip(&mut items[range.clone()]))
            {
                if id != input.id || hash != input.hash {
                    return Err(invalid("CNE5 factor or expression hash mismatch"));
                }
                item.cne5 = Some(metrics);
            }
            progress("CNE5 诊断", range.end, total)
        },
    )
}
