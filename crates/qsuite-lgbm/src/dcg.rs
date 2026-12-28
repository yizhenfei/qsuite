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

// Default width and DCG permissions are granted atomically before entering
// native object locks. No lock upgrade or nested acquisition is needed.
#[derive(Clone, Copy)]
pub(super) enum Operation {
    SetDefault,
    ReadDefault,
    Create(Objective),
    AddValid(Objective),
    Gradient(Objective),
    Evaluate(Objective),
}

impl Operation {
    pub(super) fn run<T>(
        self,
        api: &super::ffi::RawApi,
        width: i32,
        stopped: &dyn Fn() -> bool,
        call: impl FnOnce() -> Result<T, LgbmError>,
    ) -> Result<T, LgbmError> {
        use Objective::*;
        let access = match self {
            Self::Create(LambdaRank | RankXendcg) | Self::AddValid(LambdaRank | RankXendcg) => {
                Access::Write
            }
            Self::Gradient(LambdaRank) | Self::Evaluate(LambdaRank | RankXendcg) => Access::Read,
            _ => Access::None,
        };
        // Even identical values race. Each of these calls writes the default.
        let writing = matches!(self, Self::SetDefault | Self::Create(_));
        let threads = &api.images.threads;
        let permit = DCG.enter(access, writing, stopped)?;
        let scope = threads.bind(width, writing)?;
        // A pre-existing positive LightGBM default overrides the caller's ICV.
        // Never write it under shared access. Repair once, then fail closed.
        if !writing && threads.effective() != scope.target {
            drop(scope);
            drop(permit);
            {
                let _repair = DCG.enter(Access::None, true, stopped)?;
                threads.park();
            }
            let _permit = DCG.enter(access, false, stopped)?;
            let restored = threads.bind(width, false)?;
            if threads.effective() != restored.target {
                return Err(LgbmError::Native(
                    "LightGBM thread default is not isolated".into(),
                ));
            }
            return call();
        }
        // Drop scope before permit on both error and unwind.
        call()
    }
}

#[derive(Clone, Copy)]
enum Access {
    None,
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
    active: usize,
    setting: bool,
    readers: usize,
    writing: bool,
    queue: VecDeque<Arc<Condvar>>,
}

impl State {
    fn available(&self, access: Access, setting: bool) -> bool {
        !self.setting
            && (!setting || self.active == 0)
            && match access {
                Access::None => true,
                Access::Read => !self.writing,
                Access::Write => !self.writing && self.readers == 0,
            }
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
    setting: bool,
    waiting: Option<Arc<Condvar>>,
}

impl Gate {
    fn enter(
        &self,
        access: Access,
        setting: bool,
        stopped: &dyn Fn() -> bool,
    ) -> Result<Permit<'_>, LgbmError> {
        if stopped() {
            return Err(LgbmError::Cancelled);
        }
        let mut permit = Permit {
            gate: self,
            access,
            setting,
            waiting: None,
        };
        let mut state = self.0.lock().unwrap();
        if !state.queue.is_empty() || !state.available(access, setting) {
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
                    && state.available(access, setting)
                {
                    state.queue.pop_front();
                    permit.waiting = None;
                    break;
                }
            }
        }
        state.active += 1;
        state.setting = setting;
        match access {
            Access::None => {}
            Access::Read => state.readers += 1,
            Access::Write => state.writing = true,
        }
        if !setting {
            state.wake_next();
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
            state.active -= 1;
            if self.setting {
                state.setting = false;
            }
            match self.access {
                Access::None => {}
                Access::Read => state.readers -= 1,
                Access::Write => state.writing = false,
            }
        }
        state.wake_next();
    }
}

#[cfg(test)]
mod width_tests;
