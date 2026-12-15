use qsuite_eval::PreparedFingerprint;
use qsuite_factor_store::FactorRecord;
use qsuite_worker_proto::ContextMeta;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};
#[derive(Default)]
pub struct FingerprintIndex {
    studies: Mutex<HashMap<i64, Arc<Mutex<StudyIndex>>>>,
}
impl FingerprintIndex {
    pub(crate) fn study(&self, id: i64) -> Arc<Mutex<StudyIndex>> {
        self.studies
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(id)
            .or_default()
            .clone()
    }
    pub fn accepted_epoch(&self, id: i64) -> u64 {
        self.study(id)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .epoch
    }
}
type Fingerprints = BTreeMap<i64, Arc<PreparedFingerprint>>;
#[derive(Default)]
pub(crate) struct StudyIndex {
    pub epoch: u64,
    pub active: BTreeMap<i64, FactorRecord>,
    added: BTreeMap<i64, u64>,
    cache: HashMap<(String, (usize, usize)), Fingerprints>,
}
impl StudyIndex {
    pub fn fingerprints(&mut self, meta: &ContextMeta) -> &mut Fingerprints {
        self.cache
            .entry((meta.fp_config_hash.clone(), meta.expected_dims))
            .or_default()
    }
    pub fn sync(&mut self, records: &[FactorRecord]) -> Vec<i64> {
        let current: BTreeMap<_, _> = records.iter().map(|r| (r.id, r.clone())).collect();
        let removed = self
            .active
            .keys()
            .copied()
            .filter(|id| !current.contains_key(id))
            .collect::<Vec<_>>();
        for &id in &removed {
            self.remove(id);
            self.epoch += 1;
        }
        for &id in current.keys().filter(|id| !self.active.contains_key(id)) {
            self.epoch += 1;
            self.added.insert(id, self.epoch);
        }
        self.active = current;
        removed
    }
    fn remove(&mut self, id: i64) {
        self.active.remove(&id);
        self.added.remove(&id);
        for cache in self.cache.values_mut() {
            cache.remove(&id);
        }
    }
    pub fn commit(
        &mut self,
        record: FactorRecord,
        old: Option<i64>,
        meta: &ContextMeta,
        fp: Arc<PreparedFingerprint>,
    ) {
        if let Some(old) = old {
            self.remove(old);
        }
        self.epoch += 1;
        self.added.insert(record.id, self.epoch);
        self.fingerprints(meta).insert(record.id, fp);
        self.active.insert(record.id, record);
    }
    pub fn since(&self, epoch: u64) -> impl Iterator<Item = &FactorRecord> {
        self.added
            .iter()
            .filter(move |(_, e)| **e > epoch)
            .map(|(id, _)| &self.active[id])
    }
}
