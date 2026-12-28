use super::*;
use qsuite_store::blob_path;
use std::cell::RefCell;
use std::io::Write;
use tempfile::tempdir;

type Action = Box<dyn FnOnce()>;
thread_local! {
    static BEFORE_COMMIT: RefCell<Option<Action>> = const { RefCell::new(None) };
}

// Place a real writer or a private-fixture fault precisely after the last
// long read. No sleeps, polling or test-specific lock implementation.
pub(super) fn before_commit() {
    if let Some(action) = BEFORE_COMMIT.take() {
        action();
    }
}

fn during_next_commit(action: impl FnOnce() + 'static) {
    BEFORE_COMMIT.set(Some(Box::new(action)));
}

const DAY: &str = "calendar/day.txt";
const OLD: &[u8] = b"first calendar response";

struct Fixture {
    _dir: tempfile::TempDir,
    cache: RawCache,
    archive: ArchiveStore,
    sealed: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        let cache = RawCache::new(dir.path().join("raw"));
        let archive = ArchiveStore::new(dir.path().join("backup"));
        let mut sealed = PathBuf::new();
        for name in [DAY, "calendar/other/day.txt"] {
            let old = cache
                .write_at(name, "local", 200, OLD, time("2026-01-01"))
                .unwrap();
            cache
                .write_at(name, "local", 200, b"current", time("2026-01-02"))
                .unwrap();
            if name == DAY {
                sealed = cache.root().join("calendar/.generations").join(old.sha256);
            }
        }
        Self {
            _dir: dir,
            cache,
            archive,
            sealed,
        }
    }

    fn run(&self, preview: bool) -> RawMaintenanceReport {
        maintain_raw_cache(
            self.cache.root(),
            time("2026-02-01"),
            Some(&self.archive),
            true,
            preview,
        )
        .unwrap()
    }

    fn prepare(&self) -> PathBuf {
        // Use a single candidate so the selected before-commit action is unambiguous.
        let raw = self.cache.root();
        let other = raw.join("calendar/other");
        fs::rename(&other, self._dir.path().join("unused")).unwrap();
        let first = self.run(false);
        assert_eq!(
            (first.archived_generations, first.deleted_generations),
            (1, 0)
        );
        let record = self
            .archive
            .verify_entry_readback(&sha256_hex(OLD))
            .unwrap()
            .unwrap();
        assert_eq!(self.run(true).deleted_generations, 1);
        blob_path(&self.archive.blobs_dir(), &record.stored_sha256).unwrap()
    }

    fn pair(&self) -> (Vec<u8>, Vec<u8>) {
        (
            fs::read(self.sealed.join("day.txt.gz")).unwrap(),
            fs::read(self.sealed.join("day.meta.json")).unwrap(),
        )
    }
}

fn time(ymd: &str) -> DateTime<Utc> {
    format!("{ymd}T00:00:00Z").parse().unwrap()
}

#[test]
fn busy_owner_skips_both_phases_and_allows_independent_directory_then_retry() {
    let f = Fixture::new();
    let writer = f.cache.writer(DAY).unwrap();
    for dry in [true, false] {
        let report = f.run(dry);
        assert_eq!(
            (report.compressed_files, report.deleted_generations),
            (2, 0)
        );
        assert!(report.warnings.iter().any(|s| s.contains("busy")));
        assert_eq!(fs::read(f.sealed.join("day.txt")).unwrap(), OLD);
        assert_eq!(f.cache.read_verified(DAY).unwrap().0, b"current");
    }
    assert_eq!(f.run(false).deleted_generations, 1);
    assert!(
        writer
            .write("unrelated/day.txt", "local", 200, b"not a page")
            .is_err()
    );
    drop(writer);
    assert_eq!(f.run(false).compressed_files, 2);
    assert_eq!(f.cache.read_verified(DAY).unwrap().0, b"current");
}

#[test]
fn busy_after_verification_preserves_pair_without_counting_then_retry_reclaims_exact_bytes() {
    let f = Fixture::new();
    let blob = f.prepare();
    let before = f.pair();
    let lock = File::open(f.cache.root().join("calendar/.write.lock")).unwrap();
    let copy = lock.try_clone().unwrap();
    during_next_commit(move || copy.lock().unwrap());
    let skipped = f.run(false);
    assert!(skipped.warnings.iter().any(|s| s.contains("busy")));
    assert_eq!((skipped.deleted_generations, skipped.freed_bytes), (0, 0));
    assert_eq!(f.pair(), before);
    assert_eq!(f.run(true).deleted_generations, 0);
    drop(lock);
    for dry in [true, false] {
        let report = f.run(dry);
        assert_eq!(
            (report.deleted_generations, report.freed_bytes),
            (1, (before.0.len() + before.1.len()) as u64)
        );
    }
    assert_eq!(f.run(false).deleted_generations, 0);
    assert_eq!(fs::read(blob).unwrap(), before.0);
    assert_eq!(
        RawCache::new(f.cache.root()).read_verified(DAY).unwrap().0,
        b"current"
    );
}

#[test]
fn reactivation_of_the_same_name_or_digest_after_verification_keeps_the_sealed_pair() {
    for (key, data) in [
        (DAY, OLD),
        ("calendar/sibling.txt", OLD),
        (DAY, b"third calendar"),
    ] {
        let f = Fixture::new();
        f.prepare();
        let pair = f.pair();
        let writer = f.cache.clone();
        during_next_commit(move || {
            writer.write(key, "local", 200, data).unwrap();
            assert_eq!(writer.read_verified(key).unwrap().0, data);
        });
        let report = f.run(false);
        assert_eq!(report.deleted_generations, 0);
        assert!(
            report
                .warnings
                .iter()
                .any(|s| s.contains("changed raw generation"))
        );
        assert_eq!(f.pair(), pair);
        assert_eq!(
            RawCache::new(f.cache.root()).read_verified(key).unwrap().0,
            data
        );
        if data == OLD {
            assert_eq!(f.run(true).deleted_generations, 0);
        }
    }
}

#[test]
fn late_archive_manifest_and_source_faults_never_authorize_deletion() {
    for fault in [
        "missing",
        "replace",
        "manifest",
        "same-length",
        "local",
        "sidecar",
    ] {
        let f = Fixture::new();
        let blob = f.prepare();
        let pair = f.pair();
        let manifest = f.archive.manifest_path();
        let local = f.sealed.join("day.txt.gz");
        let sidecar = f.sealed.join("day.meta.json");
        during_next_commit(move || {
            let replace = |path: &Path| {
                let other = path.with_extension("replacement");
                fs::copy(path, &other).unwrap();
                fs::rename(other, path).unwrap();
            };
            match fault {
                "missing" => fs::remove_file(blob).unwrap(),
                "replace" => replace(&blob),
                "manifest" => fs::remove_file(manifest).unwrap(),
                "same-length" => {
                    let mut file = File::options().write(true).open(blob).unwrap();
                    let before = file.metadata().unwrap().modified().unwrap();
                    file.write_all(b"!").unwrap();
                    file.set_modified(before).unwrap();
                }
                "local" => replace(&local),
                "sidecar" => replace(&sidecar),
                _ => unreachable!(),
            }
        });
        let report = f.run(false);
        assert_eq!(
            (report.deleted_generations, report.freed_bytes),
            (0, 0),
            "{fault}"
        );
        assert!(
            report
                .warnings
                .iter()
                .any(|s| s.contains("changed raw generation")),
            "{fault}"
        );
        assert_eq!(f.pair(), pair);
        assert_eq!(
            RawCache::new(f.cache.root()).read_verified(DAY).unwrap().0,
            b"current"
        );
    }
}

#[test]
fn compression_and_duplicate_cleanup_cannot_revert_an_interleaved_fetch() {
    for duplicate in [false, true] {
        let dir = tempdir().unwrap();
        let cache = RawCache::new(dir.path());
        let run = || maintain_raw_cache(dir.path(), Utc::now(), None, true, false).unwrap();
        cache.write(DAY, "local", 200, OLD).unwrap();
        if duplicate {
            assert_eq!(run().compressed_files, 1);
            fs::write(cache.data_path(DAY), OLD).unwrap();
        }
        let writer = cache.clone();
        during_next_commit(move || {
            writer.write(DAY, "local", 200, b"new response").unwrap();
            assert_eq!(writer.read_verified(DAY).unwrap().0, b"new response");
        });
        let report = run();
        assert_eq!((report.compressed_files, report.deduplicated_files), (0, 0));
        assert!(!report.warnings.is_empty());
        let reopened = RawCache::new(dir.path());
        assert_eq!(reopened.read_verified(DAY).unwrap().0, b"new response");
        run();
        assert_eq!(reopened.read_verified(DAY).unwrap().0, b"new response");
    }
}

#[test]
fn unknown_gzip_before_or_during_publish_and_abandoned_temps_survive() {
    for late in [true, false] {
        let dir = tempdir().unwrap();
        let cache = RawCache::new(dir.path());
        cache.write(DAY, "local", 200, OLD).unwrap();
        let plain = cache.data_path(DAY);
        let gzip = gzip_sibling_path(&plain);
        let sidecar = fs::read(cache.meta_path(DAY)).unwrap();
        let leftover = temp_sibling(&gzip, "gz.tmp");
        fs::write(&leftover, b"incomplete").unwrap();
        let target = gzip.clone();
        let occupy = move || fs::write(target, b"unknown target").unwrap();
        if late {
            during_next_commit(occupy);
        } else {
            occupy();
        }
        for dry in [false, true] {
            let report = maintain_raw_cache(dir.path(), Utc::now(), None, true, dry).unwrap();
            assert_eq!((report.compressed_files, report.saved_bytes), (0, 0));
            assert!(!report.warnings.is_empty());
            assert_eq!(fs::read(&gzip).unwrap(), b"unknown target");
            assert_eq!(fs::read(&leftover).unwrap(), b"incomplete");
            assert_eq!(fs::read(cache.meta_path(DAY)).unwrap(), sidecar);
            assert_eq!(cache.read_verified(DAY).unwrap().0, OLD);
        }
    }
    let f = Fixture::new();
    let gz = f.sealed.join("day.txt.gz");
    fs::write(&gz, b"foreign").unwrap();
    for dry in [true, false] {
        assert_eq!(f.run(dry).deleted_generations, 0);
        assert_eq!(fs::read(&gz).unwrap(), b"foreign");
        assert_eq!(fs::read(f.sealed.join("day.txt")).unwrap(), OLD);
    }
}

#[test]
fn writer_renews_the_seal_of_a_reactivated_verified_digest_without_overwriting_unknowns() {
    let f = Fixture::new();
    f.prepare();
    let gz = f.pair().0;
    for (date, body) in [("2026-02-02", OLD), ("2026-02-03", b"again")] {
        f.cache
            .write_at(DAY, "local", 200, body, time(date))
            .unwrap();
    }
    assert_eq!(f.pair().0, gz);
    let renewed: RawMeta = serde_json::from_slice(&f.pair().1).unwrap();
    assert_eq!(renewed.sealed_at.as_deref(), Some("2026-02-03T00:00:00Z"));
    assert_eq!(f.run(false).deleted_generations, 0);
    let unknown = f.cache.data_path("calendar/unknown.txt");
    fs::write(&unknown, b"unowned").unwrap();
    assert!(
        f.cache
            .write("calendar/unknown.txt", "local", 200, OLD)
            .is_err()
    );
    assert_eq!(fs::read(unknown).unwrap(), b"unowned");
    let stale = f
        .cache
        .root()
        .join("calendar/.generations")
        .join(sha256_hex(b"again"));
    fs::create_dir_all(&stale).unwrap();
    let occupied = stale.join("day.txt.gz");
    fs::write(&occupied, b"unknown").unwrap();
    assert!(f.cache.write(DAY, "local", 200, b"later").is_err());
    assert_eq!(fs::read(occupied).unwrap(), b"unknown");
    assert_eq!(f.cache.read_verified(DAY).unwrap().0, b"again");
}

#[test]
fn legacy_preview_never_creates_a_lock_and_an_unusable_lock_blocks_only_its_owner() {
    let dir = tempdir().unwrap();
    let cache = RawCache::new(dir.path());
    cache.write(DAY, "local", 200, OLD).unwrap();
    let path = dir.path().join("calendar/.write.lock");
    let run = |dry| maintain_raw_cache(dir.path(), time("2026-02-01"), None, true, dry).unwrap();
    fs::remove_file(&path).unwrap();
    assert_eq!(run(true).compressed_files, 1);
    assert!(!path.exists());
    fs::create_dir(&path).unwrap();
    assert!(cache.write(DAY, "local", 200, b"replace").is_err());
    for dry in [true, false] {
        let report = run(dry);
        assert_eq!(report.compressed_files, 0);
        assert!(report.warnings.iter().any(|s| s.contains("unavailable")));
        assert_eq!(cache.read_verified(DAY).unwrap().0, OLD);
    }
    fs::remove_dir(&path).unwrap();
    assert_eq!(run(false).compressed_files, 1);
    assert!(path.is_file());
    let plain = cache.data_path(DAY);
    fs::write(&plain, b"unknown duplicate").unwrap();
    assert_eq!(run(false).deduplicated_files, 0);
    assert_eq!(fs::read(&plain).unwrap(), b"unknown duplicate");
    assert!(cache.write(DAY, "local", 200, b"replace").is_err());
    assert_eq!(cache.read_verified(DAY).unwrap().0, OLD);
}

#[test]
fn ambiguous_plain_names_and_unowned_seals_are_not_replaced() {
    let dir = tempdir().unwrap();
    let cache = RawCache::new(dir.path());
    let meta = cache.write(DAY, "local", 200, OLD).unwrap();
    let ambiguous = cache.data_path("calendar/day.json");
    fs::write(&ambiguous, OLD).unwrap();
    let run = || maintain_raw_cache(dir.path(), Utc::now(), None, true, false).unwrap();
    assert_eq!(run().compressed_files, 0);
    assert_eq!(fs::read(&ambiguous).unwrap(), OLD);
    let generation = dir.path().join("calendar/.generations").join(&meta.sha256);
    fs::create_dir_all(&generation).unwrap();
    let marker = generation.join(".lock");
    fs::write(&marker, b"independent").unwrap();
    assert!(cache.write(DAY, "local", 200, b"replace").is_err());
    assert_eq!(fs::read(&marker).unwrap(), b"independent");
    fs::remove_file(marker).unwrap();
    fs::write(generation.join("day.txt"), OLD).unwrap();
    let sidecar = fs::read(cache.meta_path(DAY)).unwrap();
    fs::write(generation.join("day.meta.json"), &sidecar).unwrap();
    assert!(cache.write(DAY, "local", 200, b"replace").is_err());
    assert_eq!(fs::read(generation.join("day.meta.json")).unwrap(), sidecar);
    assert_eq!(cache.read_verified(DAY).unwrap().0, OLD);
    assert!(
        cache
            .write("calendar/.generations/reserved.txt", "local", 200, OLD)
            .is_err()
    );
    let mut writer = cache.writer(DAY).unwrap();
    assert!(writer.withdraw_first_page("different/day.txt").is_err());
}

#[test]
fn verified_plain_archive_is_reclaimed_as_planned_without_a_format_switch() {
    let f = Fixture::new();
    fs::rename(
        f.cache.root().join("calendar/other"),
        f._dir.path().join("unused"),
    )
    .unwrap();
    let plain = f.sealed.join("day.txt");
    let path = plain
        .strip_prefix(f.cache.root())
        .unwrap()
        .to_str()
        .unwrap();
    let hash = sha256_hex(OLD);
    f.archive
        .archive_file(
            &plain,
            ArchiveKind::RawGeneration,
            path,
            &hash,
            OLD.len() as u64,
            false,
            time("2026-01-03"),
        )
        .unwrap();
    let preview = f.run(true);
    assert_eq!(
        (preview.deleted_generations, preview.compressed_files),
        (1, 1)
    );
    assert_eq!(fs::read(&plain).unwrap(), OLD);
    let applied = f.run(false);
    assert_eq!(
        (applied.deleted_generations, applied.compressed_files),
        (1, 1)
    );
    assert_eq!(preview.freed_bytes, applied.freed_bytes);
    assert!(!plain.exists());
    let recovered = f._dir.path().join("restored");
    f.archive.restore_file(&hash, &recovered).unwrap();
    assert_eq!(fs::read(recovered).unwrap(), OLD);
    assert_eq!(f.run(false).deleted_generations, 0);
}

#[test]
fn changed_or_busy_seal_does_not_publish_a_stale_manifest() {
    for busy in [false, true] {
        let f = Fixture::new();
        fs::rename(
            f.cache.root().join("calendar/other"),
            f._dir.path().join("unused"),
        )
        .unwrap();
        let prepare =
            maintain_raw_cache(f.cache.root(), time("2026-02-01"), None, true, false).unwrap();
        assert_eq!(prepare.compressed_files, 2);
        let pair = f.pair();
        let file = f.sealed.join("day.meta.json");
        let lock = File::open(f.cache.root().join("calendar/.write.lock")).unwrap();
        let copy = lock.try_clone().unwrap();
        during_next_commit(move || {
            if busy {
                copy.lock().unwrap();
            } else {
                let new = file.with_extension("replacement");
                fs::copy(&file, &new).unwrap();
                fs::rename(new, file).unwrap();
            }
        });
        let report = f.run(false);
        assert_eq!(
            (report.archived_generations, report.deleted_generations),
            (0, 0)
        );
        assert!(!report.warnings.is_empty());
        assert_eq!(f.pair(), pair);
        assert!(f.archive.load_manifest().unwrap().is_none());
        drop(lock);
        assert_eq!(f.run(false).archived_generations, 1);
        assert_eq!(f.run(false).deleted_generations, 1);
    }
}

#[test]
fn invalid_sidecar_or_payload_never_authorizes_a_different_target() {
    let f = Fixture::new();
    let file = f.cache.meta_path(DAY);
    let before = f.cache.read_meta(DAY).unwrap();
    for (compression, name) in [("invalid", "day.txt"), ("gzip", "unknown.txt.gz")] {
        let mut meta = before.clone();
        meta.compression = Some(compression.to_owned());
        meta.payload_file = Some(name.to_owned());
        write_meta_atomic(&file, &meta).unwrap();
        assert!(Source::read(&file, &f.cache.data_path(DAY), &before).is_err());
        assert!(f.cache.write(DAY, "local", 200, OLD).is_err());
        assert_eq!(fs::read(f.cache.data_path(DAY)).unwrap(), b"current");
    }
    write_meta_atomic(&file, &before).unwrap();
    let damaged = f.sealed.join("day.txt");
    fs::write(&damaged, b"damaged").unwrap();
    let report = maintain_raw_cache(
        f.cache.root(),
        time("2026-02-01"),
        Some(&f.archive),
        false,
        false,
    )
    .unwrap();
    assert_eq!(report.deleted_generations, 0);
    assert!(
        report
            .warnings
            .iter()
            .any(|s| s.contains("corrupt raw generation"))
    );
    assert_eq!(fs::read(damaged).unwrap(), b"damaged");
}

#[test]
fn paged_publication_reuses_the_guard_and_never_replaces_an_unknown_marker() {
    use crate::tushare::{TushareClient, TushareResponse};
    use serde_json::{Value, json};

    for late in [false, true] {
        let dir = tempdir().unwrap();
        let cache = RawCache::new(dir.path());
        let marker = cache.data_path("tushare/case/days.done.json");
        fs::create_dir_all(marker.parent().unwrap()).unwrap();
        if !late {
            fs::write(&marker, b"unknown").unwrap();
        }
        let target = marker.clone();
        let transport = move |request: &Value| {
            let offset = request["params"]["offset"].as_u64().unwrap();
            if offset == 1 {
                fs::write(&target, b"unknown").unwrap();
            }
            let data = json!({"fields":["n"],"items":[[offset]],"has_more":offset==0});
            Ok(TushareResponse {
                status: 200,
                body: serde_json::to_vec(&json!({"code":0,"msg":null,"data":data})).unwrap(),
            })
        };
        let mut client = TushareClient::with_transport("local".into(), 0, 1, transport).unwrap();
        let result = client.fetch_key(&cache, "case/days", "demo", "n", Default::default(), true);
        assert!(result.is_err());
        assert_eq!(fs::read(&marker).unwrap(), b"unknown");
        assert_eq!(cache.is_valid("tushare/case/days_p0.json"), late);
        assert!(
            File::open(marker.with_file_name(WRITE_LOCK))
                .unwrap()
                .try_lock()
                .is_ok()
        );
    }
}

#[test]
fn archive_lost_before_publication_never_commits_a_broken_reference() {
    let f = Fixture::new();
    fs::rename(
        f.cache.root().join("calendar/other"),
        f._dir.path().join("unused"),
    )
    .unwrap();
    let prepared =
        maintain_raw_cache(f.cache.root(), time("2026-02-01"), None, true, false).unwrap();
    assert_eq!(prepared.compressed_files, 2);
    let before = f.pair();
    let blob = blob_path(&f.archive.blobs_dir(), &sha256_hex(&before.0)).unwrap();
    during_next_commit(move || fs::remove_file(blob).unwrap());
    let result = f.run(false);
    assert_eq!(
        (result.deleted_generations, result.archived_generations),
        (0, 0)
    );
    assert!(!result.warnings.is_empty());
    assert!(f.archive.load_manifest().unwrap().is_none());
    assert_eq!(f.pair(), before);
    assert_eq!(f.run(false).archived_generations, 1);
    assert_eq!(f.run(false).deleted_generations, 1);
}
