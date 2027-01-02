use serde_json::{Value, json};
use std::sync::{
    OnceLock,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

#[derive(Default)]
pub struct TrainObservation {
    pub(crate) device: OnceLock<&'static str>,
    pub(crate) projection: OnceLock<String>,
    pub(crate) plan: OnceLock<Value>,
    pub(crate) folds: Concurrency,
    pub(crate) seeds: Concurrency,
}
impl TrainObservation {
    pub fn snapshot(&self) -> Value {
        let mut value = json!({"device":self.device.get(),"plan":self.plan.get(),
            "fold_peak":self.folds.peak.load(Relaxed),"seed_peak":self.seeds.peak.load(Relaxed),
            "fold_starts":self.folds.starts.load(Relaxed),"seed_starts":self.seeds.starts.load(Relaxed)});
        if let Some(log) = self.projection.get() {
            value["feature_neutralize"] = json!(log);
        }
        value
    }
}
#[derive(Default)]
pub(crate) struct Concurrency {
    active: AtomicUsize,
    peak: AtomicUsize,
    starts: AtomicUsize,
}
pub(crate) struct Active<'a>(&'a Concurrency);
impl Concurrency {
    pub(crate) fn enter(&self) -> Active<'_> {
        self.starts.fetch_add(1, Relaxed);
        let active = self.active.fetch_add(1, Relaxed);
        self.peak.fetch_max(active.saturating_add(1), Relaxed);
        Active(self)
    }
}
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Relaxed);
    }
}
