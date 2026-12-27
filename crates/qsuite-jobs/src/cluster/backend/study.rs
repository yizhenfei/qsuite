use super::*;
use qsuite_factor_service::{FactorServiceError, StudyDispatchGuard};

fn dispatch_error(error: FactorServiceError) -> ProtoError {
    match error {
        FactorServiceError::Interrupted(_) => ProtoError::Cancelled,
        FactorServiceError::StudyBoundaryViolation(msg) | FactorServiceError::InvalidInput(msg) => {
            ProtoError::Config(msg)
        }
        error => ProtoError::Storage(error.to_string()),
    }
}

impl Dispatch {
    // Only the indexed policy/claim check and nonblocking channel handoff
    // share the policy writer. Hold no node or scheduler lock here. The
    // socket writer and frame encoding are outside the critical section.
    pub(super) fn enqueue_study(
        &self,
        guard: &StudyDispatchGuard,
        sender: mpsc::UnboundedSender<Outbound>,
        mut message: Outbound,
        preparing: bool,
        mut enqueued: Option<&mut Option<Instant>>,
    ) -> Result<bool, ProtoError> {
        let pool = &self.cluster.pool;
        let receipt = message.0.study_receipt();
        loop {
            let outcome = pool.with_writer(|db| {
                if !guard.allowed_in(db, preparing).map_err(dispatch_error)? {
                    return Ok(Err(message));
                }
                if self.drain.load(Ordering::Acquire) {
                    return Err(ProtoError::Cancelled);
                }
                Ok(Ok(Self::enqueue(&sender, message, enqueued.take())))
            })?;
            match outcome {
                Ok(sent) => {
                    if let (Some(receipt), true) = (receipt, sent) {
                        // Nonblocking, after the policy lock and before tracing.
                        let _ = receipt.send(());
                    }
                    return Ok(sent);
                }
                Err(pending) => message = pending,
            }
            let mut reader = pool.read();
            let tx = reader
                .transaction()
                .map_err(|e| ProtoError::Storage(e.to_string()))?;
            guard.check_frozen_in(&tx).map_err(dispatch_error)?;
        }
    }
}
