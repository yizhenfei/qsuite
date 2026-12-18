use crate::{JobsError, Result};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone, Default)]
pub struct ProviderPermitPool(Arc<Mutex<HashMap<String, Arc<Provider>>>>);
struct Provider {
    slots: Arc<Semaphore>,
    capacity: Mutex<Capacity>,
}
struct Capacity {
    limit: usize,
    retiring: usize,
}
pub struct LlmPermit {
    provider: Arc<Provider>,
    slot: Option<OwnedSemaphorePermit>,
}
impl Drop for LlmPermit {
    fn drop(&mut self) {
        let mut cap = self.provider.capacity.lock().unwrap();
        if cap.retiring > 0 {
            cap.retiring -= 1;
            self.slot.take().unwrap().forget();
        } else {
            drop(self.slot.take());
        }
    }
}
impl ProviderPermitPool {
    pub fn resize(&self, id: &str, limit: u32) -> Result<()> {
        let limit = limit as usize;
        if limit == 0 || limit > Semaphore::MAX_PERMITS {
            return Err(JobsError::Invalid("invalid provider concurrency".into()));
        }
        let mut map = self.0.lock().unwrap();
        let provider = map.entry(id.into()).or_insert_with(|| {
            Arc::new(Provider {
                slots: Arc::new(Semaphore::new(0)),
                capacity: Mutex::new(Capacity {
                    limit: 0,
                    retiring: 0,
                }),
            })
        });
        let mut cap = provider.capacity.lock().unwrap();
        let physical = cap.limit + cap.retiring;
        cap.limit = limit;
        cap.retiring = if physical > limit {
            let excess = physical - limit;
            excess - provider.slots.forget_permits(excess)
        } else {
            provider.slots.add_permits(limit - physical);
            0
        };
        Ok(())
    }
    pub async fn acquire(&self, id: &str) -> Result<LlmPermit> {
        let provider = self
            .0
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or(JobsError::NotFound("LLM provider"))?;
        loop {
            let slot = provider
                .slots
                .clone()
                .acquire_owned()
                .await
                .expect("provider semaphore open");
            let mut cap = provider.capacity.lock().unwrap();
            if cap.retiring == 0 {
                drop(cap);
                return Ok(LlmPermit {
                    provider,
                    slot: Some(slot),
                });
            }
            cap.retiring -= 1;
            slot.forget();
        }
    }
}
