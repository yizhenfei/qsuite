use super::*;

struct Backend {
    candidate_error_first: bool,
    batches: Vec<usize>,
}

impl KernelBackend for Backend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        _: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        let ComputeRequest::ExactDedup(batch) = req else {
            panic!("expected exact deduplication");
        };
        self.batches.push(batch.candidates.len());
        if self.candidate_error_first && self.batches.len() == 1 {
            return Err(ProtoError::Invalid("candidate hash"));
        }
        Err(ProtoError::MarketLockTimeout(1800))
    }
}

#[test]
fn market_timeout_stops_the_batch_even_during_candidate_isolation() {
    for candidate_error_first in [false, true] {
        let mut backend = Backend {
            candidate_error_first,
            batches: vec![],
        };
        let candidates = (0..2)
            .map(|candidate_pos| DedupCandidateSpec {
                candidate_pos,
                expr_toml: String::new(),
                expr_hash: format!("candidate-{candidate_pos}"),
                historical_suspect_ids: vec![],
            })
            .collect();
        let result = run_gp_exact_dedup(
            &mut backend,
            &AtomicBool::new(false),
            1,
            &EvalConfig::new("2024-01-02".parse().unwrap()),
            &Default::default(),
            &Default::default(),
            0,
            "private",
            candidates,
            vec![],
            vec![(0, 1)],
        );
        assert!(
            matches!(result, Err(FactorServiceError::MarketLockTimeout(reason))
            if reason == ProtoError::MarketLockTimeout(1800).to_string())
        );
        assert_eq!(
            backend.batches,
            if candidate_error_first {
                vec![2, 1]
            } else {
                vec![2]
            }
        );
    }
}
