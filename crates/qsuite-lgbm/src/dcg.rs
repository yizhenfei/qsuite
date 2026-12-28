//! LightGBM 4.6 rewrites DCGCalculator's process-wide gain and discount vectors
//! in both the LambdaRank objective and the NDCG metric constructors. All our
//! boosters use the same default label_gain and fixed discount table. Seeds,
//! eval_at and truncation do not change either table, so calls can interleave.
//! Revisit this invariant before exposing configurable gains in TrainParams.

use super::{LgbmError, Objective};
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, LazyLock, Mutex};
use std::time::Duration;

#[cfg(test)]
mod tests;

static DCG: LazyLock<Gate> = LazyLock::new(Gate::default);

pub(super) enum Operation {
    Initialize,
    Gradient,
    Evaluate,
}

impl Operation {
    pub(super) fn run<T>(
        self,
        objective: Objective,
        stopped: &impl Fn() -> bool,
        call: impl FnOnce() -> Result<T, LgbmError>,
    ) -> Result<T, LgbmError> {
        use Objective::*;
        let access = match (objective, self) {
            (Regression | Huber, _) | (RankXendcg, Self::Gradient) => return call(),
            (LambdaRank | RankXendcg, Self::Initialize) => Access::Write,
            (LambdaRank, Self::Gradient) | (LambdaRank | RankXendcg, Self::Evaluate) => {
                Access::Read
            }
        };
        let _permit = DCG.enter(access, stopped)?;
        call()
    }
}

#[derive(Clone, Copy)]
enum Access {
    Read,
    Write,
}

// Queue only contended calls. FIFO admits adjacent readers together, but new
// readers cannot jump ahead of a waiting initializer. std::sync::RwLock does
// not guarantee that ordering or support a cancellable wait.
#[derive(Default)]
struct Gate(Mutex<State>);

#[derive(Default)]
struct State {
    readers: usize,
    writing: bool,
    queue: VecDeque<Arc<Condvar>>,
}

impl State {
    fn available(&self, access: Access) -> bool {
        !self.writing && (self.readers == 0 || matches!(access, Access::Read))
    }

    fn wake_next(&self) {
        if let Some(next) = self.queue.front() {
            next.notify_one();
        }
    }
}

struct Permit<'a> {
    gate: &'a Gate,
    access: Access,
    waiting: Option<Arc<Condvar>>,
}

impl Gate {
    fn enter(&self, access: Access, stopped: &impl Fn() -> bool) -> Result<Permit<'_>, LgbmError> {
        if stopped() {
            return Err(LgbmError::Cancelled);
        }
        let mut permit = Permit {
            gate: self,
            access,
            waiting: None,
        };
        let mut state = self.0.lock().unwrap();
        if !state.queue.is_empty() || !state.available(access) {
            let ready = Arc::new(Condvar::new());
            state.queue.push_back(Arc::clone(&ready));
            permit.waiting = Some(Arc::clone(&ready));
            loop {
                // Neither the caller's stop check nor native code runs under the mutex.
                drop(
                    ready
                        .wait_timeout(state, Duration::from_millis(10))
                        .unwrap(),
                );
                if stopped() {
                    return Err(LgbmError::Cancelled);
                }
                state = self.0.lock().unwrap();
                if state.queue.front().is_some_and(|w| Arc::ptr_eq(w, &ready))
                    && state.available(access)
                {
                    state.queue.pop_front();
                    permit.waiting = None;
                    break;
                }
            }
        }
        match access {
            Access::Read => {
                state.readers += 1;
                state.wake_next();
            }
            Access::Write => state.writing = true,
        }
        Ok(permit)
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.0.lock().unwrap();
        if let Some(ready) = &self.waiting {
            state.queue.retain(|w| !Arc::ptr_eq(w, ready));
        } else {
            match self.access {
                Access::Read => state.readers -= 1,
                Access::Write => state.writing = false,
            }
        }
        state.wake_next();
    }
}
