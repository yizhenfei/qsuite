use super::*;
use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
use qsuite_store::{DataStore, blob_path, reclaim_archived_raw_and_logs_batch};

struct Fixture {
    dir: tempfile::TempDir,
    raw: PathBuf,
    sealed: PathBuf,
    archive: ArchiveStore,
    now: DateTime<Utc>,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let raw = dir.path().join("raw");
        let archive = ArchiveStore::new(dir.path().join("backup"));
        let cache = RawCache::new(&raw);
        let now = "2026-02-01T00:00:00Z".parse().unwrap();
        let before = "2026-01-01T00:00:00Z".parse().unwrap();
        let seal = "2026-01-02T00:00:00Z".parse().unwrap();
        let write = |bytes: &[u8], time| {
            cache
                .write_at("calendar/day.txt", "offline", 200, bytes, time)
                .unwrap()
        };
        let first = write(b"old calendar", before);
        write(b"new calendar", seal);
        let sealed = raw.join("calendar/.generations").join(&first.sha256);
        Self {
            dir,
            raw,
            sealed,
            archive,
            now,
        }
    }

    fn run(&self, dry: bool) -> RawMaintenanceReport {
        maintain_raw_cache(&self.raw, self.now, Some(&self.archive), true, dry).unwrap()
    }

    fn archived(&self) -> PathBuf {
        let preview = self.run(true);
        let first = self.run(false);
        assert_eq!(preview.uneligible_bytes, first.uneligible_bytes);
        assert_eq!(preview.deleted_generations, first.deleted_generations);
        assert_eq!(
            (first.deleted_generations, first.archived_generations),
            (0, 1)
        );
        let hash = self.sealed.file_name().unwrap().to_str().unwrap();
        let entry = self.archive.verify_entry_readback(hash).unwrap().unwrap();
        let blob = blob_path(&self.archive.blobs_dir(), &entry.stored_sha256).unwrap();
        assert_eq!(
            fs::read(&blob).unwrap(),
            fs::read(self.sealed.join("day.txt.gz")).unwrap()
        );
        let mut plain = Vec::new();
        GzDecoder::new(File::open(&blob).unwrap())
            .read_to_end(&mut plain)
            .unwrap();
        assert_eq!(plain, b"old calendar");
        blob
    }

    fn plan(&self) -> RawReclaimPlan {
        RawReclaimPlan::collect(
            &self.raw,
            self.now,
            Some(&self.archive),
            &mut RawMaintenanceReport::default(),
        )
        .unwrap()
    }

    fn apply(&self, plan: RawReclaimPlan) -> RawMaintenanceReport {
        let mut report = RawMaintenanceReport::default();
        plan.apply(&self.raw, self.now, Some(&self.archive), false, &mut report)
            .unwrap();
        report
    }
}

#[test]
fn raw_reclamation_requires_a_prior_archive_and_never_recurses() {
    let f = Fixture::new();
    assert_eq!(f.run(true).deleted_generations, 0);
    assert!(!f.archive.manifest_path().exists());
    let blob = f.archived();
    let original = fs::read(&blob).unwrap();
    let payload = f.sealed.join("day.txt.gz");
    let meta = f.sealed.join("day.meta.json");
    let bytes = payload.metadata().unwrap().len() + meta.metadata().unwrap().len();
    let note = f.sealed.join("notes");
    fs::write(&note, b"not raw").unwrap();
    let preview = f.run(true);
    assert_eq!(
        (preview.deleted_generations, preview.freed_bytes),
        (1, bytes)
    );
    assert_eq!(fs::read(&payload).unwrap(), original);
    for dry in [true, false] {
        let control =
            reclaim_archived_raw_and_logs_batch(f.dir.path(), f.now, Some(&f.archive), 256, dry)
                .unwrap();
        assert_eq!(
            (control.deleted_raw_generations, control.freed_bytes),
            (0, 0)
        );
        assert!(control.uneligible_bytes >= bytes);
        assert_eq!(fs::read(&payload).unwrap(), original);
    }
    let applied = f.run(false);
    assert_eq!(
        (applied.deleted_generations, applied.freed_bytes),
        (1, bytes)
    );
    assert_eq!(applied.uneligible_bytes, preview.uneligible_bytes);
    assert_eq!(applied.uneligible_bytes, 7);
    assert!(!payload.exists() && !meta.exists());
    assert_eq!(fs::read(&note).unwrap(), b"not raw");
    assert_eq!(fs::read(blob).unwrap(), original);
    assert_eq!(f.run(false).deleted_generations, 0);
}

#[test]
fn raw_reclamation_protects_real_publish_in_both_orders_and_its_history() {
    for first in [true, false] {
        let f = Fixture::new();
        f.archived();
        let plan = f.plan();
        let nested = f.sealed.join("independent");
        let old = TradingCalendar::new(vec![CALENDAR_START_DATE]).unwrap();
        let new =
            TradingCalendar::new(vec![CALENDAR_START_DATE, "1990-12-20".parse().unwrap()]).unwrap();
        let publish = || {
            let store = DataStore::new(&nested);
            store.publish_trading_calendar(&old).unwrap();
            let id = store.current_manifest_id().unwrap().unwrap();
            store.publish_trading_calendar(&new).unwrap();
            id
        };
        let id = first.then(publish);
        assert_eq!(f.apply(plan).deleted_generations, 1);
        assert_eq!(nested.is_dir(), first);
        let id = id.unwrap_or_else(publish);
        assert_eq!(f.run(false).deleted_generations, 0);
        for (which, calendar) in [(Some(id.as_str()), old), (None, new)] {
            let (_, view) = DataStore::new(&nested).open_snapshot(which).unwrap();
            assert_eq!(view.verify_trading_calendar().unwrap(), calendar);
        }
    }
}

#[test]
fn raw_reclamation_preserves_pairs_on_corruption_or_interrupted_archive() {
    for change in [
        "same size",
        "truncated",
        "missing",
        "bad metadata",
        "missing metadata",
        "bad payload",
        "missing payload",
        "active",
        "manifest",
    ] {
        let f = Fixture::new();
        let blob = f.archived();
        let payload = f.sealed.join("day.txt.gz");
        let meta = f.sealed.join("day.meta.json");
        let plan = f.plan();
        let mut broken = fs::read(&blob).unwrap();
        broken[0] ^= 1;
        match change {
            "same size" => fs::write(&blob, broken).unwrap(),
            "truncated" => fs::write(&blob, b"x").unwrap(),
            "missing" => fs::remove_file(&blob).unwrap(),
            "bad metadata" => fs::write(&meta, b"invalid").unwrap(),
            "missing metadata" => fs::remove_file(&meta).unwrap(),
            "bad payload" => fs::write(&payload, broken).unwrap(),
            "missing payload" => fs::remove_file(&payload).unwrap(),
            "active" => {
                fs::copy(&meta, f.raw.join("calendar/sibling.meta.json")).unwrap();
            }
            "manifest" => fs::remove_file(f.archive.manifest_path()).unwrap(),
            _ => unreachable!(),
        }
        let remaining = || (fs::read(&payload).ok(), fs::read(&meta).ok());
        let expected = remaining();
        assert_eq!(f.apply(plan).deleted_generations, 0, "{change}");
        assert_eq!(f.run(true).deleted_generations, 0, "{change}");
        assert_eq!(f.run(false).deleted_generations, 0, "{change}");
        assert_eq!(remaining(), expected, "{change}");
    }
}

#[test]
fn raw_maintenance_never_compresses_or_deletes_market_paths_as_payloads() {
    for name in ["quote.parquet", "manifest.json", "data.unknown"] {
        let f = Fixture::new();
        let raw = RawCache::new(&f.raw);
        raw.write(name, "offline", 200, b"before").unwrap();
        let prior = raw.read_meta(name).unwrap();
        raw.write(name, "offline", 200, b"after").unwrap();
        let retired = f.raw.join(".generations").join(prior.sha256).join(name);
        for dry in [true, false] {
            assert_eq!(f.run(dry).deleted_generations, 0);
            assert_eq!(fs::read(raw.data_path(name)).unwrap(), b"after");
            assert_eq!(fs::read(&retired).unwrap(), b"before");
        }
    }
}
