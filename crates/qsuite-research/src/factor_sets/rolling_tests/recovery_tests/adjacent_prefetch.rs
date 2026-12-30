use super::*;

struct Observed<'a> {
    front: &'a mut Backend,
    next: &'a mut Backend,
    launches: Vec<(String, usize)>,
    foreground_supply: Vec<ComputeKind>,
}

impl KernelBackend for Observed<'_> {
    fn with_prefetch(
        &mut self,
        stop: &AtomicBool,
        foreground: &mut dyn FnMut(&mut dyn KernelBackend) -> bool,
        prefetch: &mut PrefetchCallback<'_>,
    ) {
        self.launches.push((
            self.front.inner.eval_config_hash.clone(),
            self.foreground_supply.len(),
        ));
        // Force all independent work to complete before the foreground. This
        // makes the following window warm without relying on thread timing.
        prefetch(self.next, stop);
        foreground(self);
    }

    fn report_supply(&mut self, kind: ComputeKind, units: usize, _: usize) {
        if units > 0 {
            self.foreground_supply.push(kind);
        }
    }

    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        self.front.execute_request(req, stop)
    }
}

#[test]
fn cold_owner_launches_before_first_supply_and_warm_window_only_during_correlation() {
    for gate in [None, Some(1.)] {
        for correlation in [None, Some(0.7)] {
            let mut build = Build::with_ir_gate(gate);
            let mut other = Build::new();
            let mut plan = build.plan();
            plan.spec.max_abs_rank_corr = correlation;
            let mut backend = Observed {
                front: &mut build.backend,
                next: &mut other.backend,
                launches: vec![],
                foreground_supply: vec![],
            };
            let (slices, _) = build_rolling_slices_with_backend(
                &build.store,
                &plan.study,
                plan.set_id,
                plan.segment_seq,
                &plan.spec,
                plan.spec.rolling.as_ref().unwrap(),
                None,
                &[],
                None,
                &mut backend,
                None,
                &mut |_, _, _| Ok(()),
            )
            .unwrap();
            assert_eq!(slices.len(), 3);
            assert_eq!(backend.launches[0], ("2024-01-25".into(), 0));
            assert_eq!(
                backend.foreground_supply[0],
                if gate.is_some() {
                    ComputeKind::ScreenTop5
                } else {
                    ComputeKind::EvalSeeds
                }
            );
            // Jan 20 is empty. Jan 30 has no missing work, and Feb 4 is final.
            if correlation.is_some() {
                assert_eq!(backend.launches.len(), 2);
                assert_eq!(backend.launches[1].0, "2024-01-30");
                assert_eq!(backend.front.inner.evaluated_ids, [1, 2, 3, 4]);
                assert_eq!(
                    backend.next.inner.evaluated_ids,
                    [1, 2, 3, 4, 5, 1, 2, 3, 4, 5]
                );
            } else {
                assert_eq!(backend.launches.len(), 1);
                assert_eq!(
                    backend.front.inner.evaluated_ids,
                    [1, 2, 3, 4, 1, 2, 3, 4, 5]
                );
                assert_eq!(backend.next.inner.evaluated_ids, [1, 2, 3, 4, 5]);
            }
        }
    }
}
