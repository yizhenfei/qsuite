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
    ) -> Result<bool, ProtoError> {
        let pool = &self.cluster.pool;
        loop {
            let outcome = pool.with_writer(|db| {
                if !guard.allowed_in(db, preparing).map_err(dispatch_error)? {
                    return Ok(Err(message));
                }
                if self.drain.load(Ordering::Acquire) {
                    return Err(ProtoError::Cancelled);
                }
                Ok(Ok(sender.send(message).is_ok()))
            })?;
            match outcome {
                Ok(sent) => return Ok(sent),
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
