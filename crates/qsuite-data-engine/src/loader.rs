use super::*;
use qsuite_factor::BuiltinField::*;
use shared::Flight;
use std::collections::BTreeMap;

pub(super) struct Pending {
    key: BaseKey,
    fields: FieldSet,
    flight: Arc<Flight>,
    benchmark: Option<SecurityId>,
}

impl JobDataSession {
    pub(super) fn load_bases(
        &mut self,
        snap: &ManifestSnapshot,
        layout: &Layout,
        timing: &mut PanelLoadTimingSummary,
    ) -> Result<(), DataEngineError> {
        let started = Instant::now();
        let mut times = PanelLoadTiming::default();
        let shared = &self.shared;
        for key in layout.keys.iter().flatten() {
            if self.active_bases.contains_key(key) {
                continue;
            }
            let lookup = || {
                shared
                    .bases
                    .read()
                    .unwrap()
                    .get(key)
                    .and_then(|w| w.upgrade())
            };
            if let Some(base) = lookup() {
                self.active_bases.insert(key.clone(), base);
                continue;
            }
            let flight = shared.flight(key, DatasetKey::DailyBarBase);
            let mut result = flight.result.lock().unwrap();
            let base = if let Some(b) = lookup() {
                b
            } else {
                let b = Arc::new(panel::load_base(
                    &snap.store,
                    &snap.metadata,
                    snap.dates(key.2),
                    snap.securities(key.1),
                    &mut times,
                )?);
                shared
                    .bases
                    .write()
                    .unwrap()
                    .insert(key.clone(), Arc::downgrade(&b));
                result.base = Some(b.clone());
                b
            };
            self.active_bases.insert(key.clone(), base);
        }
        times.total = started.elapsed();
        *timing = times.into();
        Ok(())
    }

    pub(super) fn schedule(&mut self, required: HashSet<BlockKey>) -> Vec<Vec<Pending>> {
        let mut groups = BTreeMap::<(AssetAxis, DatasetKey, TimePartition), Pending>::new();
        for key in required {
            if self.active_blocks.contains_key(&key) {
                continue;
            }
            let hit = self
                .shared
                .blocks
                .read()
                .unwrap()
                .get(&key)
                .and_then(|w| w.upgrade());
            if let Some(block) = hit {
                self.shared.touch_block(&key, &block);
                self.active_blocks.insert(key, block);
                continue;
            }
            let ds = DatasetKey::of(key.field);
            let job = groups
                .entry((key.asset_axis, ds, key.partition))
                .or_insert_with(|| {
                    let base = (key.manifest_id.clone(), key.asset_axis, key.partition);
                    let flight = self.shared.flight(&base, ds);
                    Pending {
                        key: base,
                        flight,
                        fields: FieldSet::new(),
                        benchmark: key.benchmark,
                    }
                });
            job.fields.insert(key.field);
        }
        let mut batches: Vec<Vec<Pending>> = vec![];
        let mut previous = None;
        for ((axis, ds, _), job) in groups {
            let mut queue = job.flight.pending.lock().unwrap();
            let fields = queue.entry(job.benchmark).or_default();
            *fields = fields.union(&job.fields);
            drop(queue);
            if !ds.batch() || previous != Some((axis, ds)) {
                batches.push(vec![]);
            }
            previous = Some((axis, ds));
            batches.last_mut().unwrap().push(job);
        }
        batches
    }
    pub(super) fn load_fields(
        &mut self,
        snap: &ManifestSnapshot,
        batches: Vec<Vec<Pending>>,
        benchmark: SecurityId,
        timing: &mut PanelLoadTimingSummary,
    ) -> Result<FieldSet, DataEngineError> {
        let mut loaded = FieldSet::new();
        for batch in batches {
            let mut results: Vec<_> = batch
                .iter()
                .map(|job| job.flight.result.lock().unwrap())
                .collect();
            let mut needed = Vec::new();
            let mut union = FieldSet::new();
            for (job, result) in batch.iter().zip(&mut results) {
                let queued = job
                    .flight
                    .pending
                    .lock()
                    .unwrap()
                    .remove(&job.benchmark)
                    .unwrap_or_default();
                let mut missing = FieldSet::new();
                for &field in queued.union(&job.fields).iter() {
                    let key = BlockKey::new(&job.key, field, benchmark);
                    let hit = self
                        .shared
                        .blocks
                        .read()
                        .unwrap()
                        .get(&key)
                        .and_then(|w| w.upgrade());
                    if let Some(block) = hit {
                        self.shared.touch_block(&key, &block);
                        if job.fields.contains(&field) {
                            self.active_blocks.insert(key, block);
                        }
                    } else if field != FreeCap
                        || job.fields.contains(&FreeCap)
                        || self
                            .active_blocks
                            .contains_key(&BlockKey::new(&job.key, RawClose, benchmark))
                    {
                        missing.insert(field);
                    }
                }
                if !missing.is_empty() {
                    union = union.union(&missing);
                    needed.push((job, missing, result));
                }
            }
            if needed.is_empty() {
                continue;
            }
            let axis = needed[0].0.key.1;
            let dates: Vec<_> = needed
                .iter()
                .flat_map(|(job, _, _)| snap.dates(job.key.2).iter().copied())
                .collect();
            let parts = needed.iter().map(|(job, _, _)| job.key.2).collect();
            let source = Layout::new(snap, vec![axis], parts, &dates, None);
            let calendar_offset = dates.first().map_or(0, |first| {
                snap.calendar.dates().partition_point(|date| date < first)
            });
            let mut panel = source.panel(
                &self.active_bases,
                dates,
                snap.securities(axis).to_vec(),
                calendar_offset,
                0,
                snap.manifest.latest_trade_date()?,
            );
            if union.iter().any(|f| matches!(f, Cap | CircCap | FreeCap)) {
                source.attach(&mut panel, &self.active_blocks, RawClose, benchmark);
            }
            let buffers = panel::load_columns(
                &snap.store,
                &snap.metadata,
                &panel,
                benchmark,
                &union,
                timing,
            )?;
            let n = panel.securities.len();
            let mut start = 0;
            for (job, missing, result) in needed {
                let stop = start + snap.dates(job.key.2).len();
                for &f in missing.iter() {
                    let block = if let Some(v) = buffers.boolean.get(&f) {
                        FieldBlock::Boolean(Arc::from(&v[start * n..stop * n]))
                    } else if series(f) {
                        FieldBlock::Series(Arc::from(&buffers.numeric[&f][start..stop]))
                    } else {
                        FieldBlock::Numeric(Arc::from(&buffers.numeric[&f][start * n..stop * n]))
                    };
                    let block = Arc::new(block);
                    let k = BlockKey::new(&job.key, f, benchmark);
                    self.shared
                        .blocks
                        .write()
                        .unwrap()
                        .insert(k.clone(), Arc::downgrade(&block));
                    self.shared.touch_block(&k, &block);
                    result.blocks.push(block.clone());
                    if job.fields.contains(&f) {
                        self.active_blocks.insert(k, block);
                        loaded.insert(f);
                    }
                }
                start = stop;
            }
        }
        Ok(loaded)
    }

    pub(super) fn load_raw_sim(
        &mut self,
        snap: &ManifestSnapshot,
        required: &HashSet<RawSimKey>,
        timing: &mut PanelLoadTimingSummary,
    ) -> Result<(), DataEngineError> {
        let mut by_base: BTreeMap<BaseKey, Vec<RawSimCol>> = BTreeMap::new();
        for key in required {
            if self.active_raw_sim.contains_key(key) {
                continue;
            }
            let hit = self
                .shared
                .raw_sim_blocks
                .read()
                .unwrap()
                .get(key)
                .and_then(|w| w.upgrade());
            if let Some(block) = hit {
                self.shared.touch_raw_sim(key, &block);
                self.active_raw_sim.insert(key.clone(), block);
                continue;
            }
            let base = (key.manifest_id.clone(), key.asset_axis, key.partition);
            by_base.entry(base).or_default().push(key.col);
        }
        for (base, cols) in by_base {
            let flight = self.shared.raw_sim_flight(&base);
            let _guard = flight.lock().unwrap_or_else(|e| e.into_inner());
            let mut missing = Vec::new();
            for col in cols {
                let key = RawSimKey::new(&base, col);
                let hit = self
                    .shared
                    .raw_sim_blocks
                    .read()
                    .unwrap()
                    .get(&key)
                    .and_then(|w| w.upgrade());
                if let Some(block) = hit {
                    self.shared.touch_raw_sim(&key, &block);
                    self.active_raw_sim.insert(key, block);
                } else {
                    missing.push(col);
                }
            }
            if missing.is_empty() {
                continue;
            }
            let dates = snap.dates(base.2);
            let securities = snap.securities(base.1);
            let part_base = &self.active_bases[&base];
            let loaded = panel::load_raw_sim_columns(
                &snap.store,
                dates,
                securities,
                &part_base.trade_status,
                &missing,
                timing,
            )?;
            for col in missing {
                let block: Arc<[f64]> = Arc::from(loaded[&col].as_slice());
                let key = RawSimKey::new(&base, col);
                self.shared
                    .raw_sim_blocks
                    .write()
                    .unwrap()
                    .insert(key.clone(), Arc::downgrade(&block));
                self.shared.touch_raw_sim(&key, &block);
                self.active_raw_sim.insert(key, block);
            }
        }
        Ok(())
    }
}
