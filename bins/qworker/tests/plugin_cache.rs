use qsuite_plugin_loader::library_load_count;
use qsuite_worker_proto::{
    ProtoError, WorkerTargetAbi,
    kernel::plugin_cache::{PluginCacheLimits, StrategyPluginCache},
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

fn build_example_plugin(target: &Path) -> (PathBuf, Vec<u8>, String) {
    let manifest =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/etf-momentum/Cargo.toml");
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let out = Command::new(cargo)
        .args(["build", "--offline", "--locked", "--manifest-path"])
        .arg(&manifest)
        .arg("--target-dir")
        .arg(target)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let path = target.join("debug").join(format!(
        "{}etf_momentum{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ));
    let bytes = fs::read(&path).unwrap();
    let sha = format!("{:x}", Sha256::digest(&bytes));
    (path, bytes, sha)
}

#[test]
fn plugin_cache_singleflight_integrity_ref_only_and_abi_checks() {
    let tmp = tempfile::tempdir().unwrap();
    let (_, bytes, sha) = build_example_plugin(&tmp.path().join("build"));
    let cache = Arc::new(
        StrategyPluginCache::new(
            Some(tmp.path().join("plugins")),
            PluginCacheLimits {
                max_handles: 4,
                max_resident_bytes: 256 * 1024 * 1024,
                max_disk_bytes: 256 * 1024 * 1024,
                stale_ttl: Duration::from_secs(3600),
                tmp_ttl: Duration::from_secs(3600),
            },
        )
        .unwrap(),
    );
    let abi = WorkerTargetAbi::current();
    let stop = AtomicBool::new(false);

    // Ref-only miss fails with PluginCacheMiss.
    assert!(matches!(
        cache.acquire_strategy(&abi, &sha, None, &stop),
        Err(ProtoError::PluginCacheMiss(_))
    ));

    // Wrong ABI fails explicitly.
    let wrong_abi = if abi.os == "linux" {
        WorkerTargetAbi::for_target("macos", "aarch64")
    } else {
        WorkerTargetAbi::for_target("linux", "x86_64")
    };
    assert!(matches!(
        cache.acquire_strategy(&wrong_abi, &sha, Some(&bytes), &stop),
        Err(ProtoError::AbiMismatch(_))
    ));

    // Concurrent same-key cold loads coalesce into a single Library::new call.
    let load_before = library_load_count();
    let barrier = Barrier::new(4);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let cache = Arc::clone(&cache);
                let abi = abi.clone();
                let bytes = &bytes;
                let sha = &sha;
                let stop = &stop;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    let s = cache
                        .acquire_strategy(&abi, sha, Some(bytes), stop)
                        .unwrap();
                    assert_eq!(s.plugin_sha256(), sha);
                    std::thread::sleep(Duration::from_millis(20));
                    drop(s);
                })
            })
            .collect();
        for w in workers {
            w.join().unwrap();
        }
    });
    assert_eq!(library_load_count() - load_before, 1);
    let m = cache.metrics();
    assert_eq!(m.loads, 1);
    assert_eq!(m.active_instances, 0);
    assert!(m.hits + m.singleflight_waits >= 3);
    assert!(cache.warm_plugin_hashes().contains(&sha));

    // Corrupted attachment bytes MUST be rejected even when hot cache holds the key.
    let mut bad_bytes = bytes.clone();
    bad_bytes[0] ^= 0xff;
    assert!(matches!(
        cache.acquire_strategy(&abi, &sha, Some(&bad_bytes), &stop),
        Err(ProtoError::Invalid(_))
    ));

    // Explicit ref-only hot hit succeeds without resending bytes.
    let hot = cache.acquire_strategy(&abi, &sha, None, &stop).unwrap();
    assert_eq!(hot.plugin_sha256(), sha);
    drop(hot);

    // Corrupt on-disk file is quarantined and rebuilt when valid bytes arrive.
    let fresh_cache = Arc::new(
        StrategyPluginCache::new(
            Some(tmp.path().join("plugins-corrupt")),
            PluginCacheLimits::default(),
        )
        .unwrap(),
    );
    let abi_dir = fresh_cache.root().join(&abi.strategy_abi_key);
    fs::create_dir_all(&abi_dir).unwrap();
    let ext = abi.dll_extension().unwrap();
    let plugin_path = abi_dir.join(format!("{sha}.{ext}"));
    fs::write(&plugin_path, b"corrupted").unwrap();
    assert!(matches!(
        fresh_cache.acquire_strategy(&abi, &sha, None, &stop),
        Err(ProtoError::PluginCacheMiss(_))
    ));
    let rebuilt = fresh_cache
        .acquire_strategy(&abi, &sha, Some(&bytes), &stop)
        .unwrap();
    assert_eq!(rebuilt.plugin_sha256(), sha);
    assert_eq!(fs::read(&plugin_path).unwrap(), bytes);
    drop(rebuilt);

    // Symlink at cache path is rejected and quarantined/rebuilt.
    #[cfg(unix)]
    {
        let sym_cache = Arc::new(
            StrategyPluginCache::new(
                Some(tmp.path().join("plugins-sym")),
                PluginCacheLimits::default(),
            )
            .unwrap(),
        );
        let sym_dir = sym_cache.root().join(&abi.strategy_abi_key);
        fs::create_dir_all(&sym_dir).unwrap();
        let sym_path = sym_dir.join(format!("{sha}.{ext}"));
        std::os::unix::fs::symlink(&plugin_path, &sym_path).unwrap();
        let rebuilt = sym_cache
            .acquire_strategy(&abi, &sha, Some(&bytes), &stop)
            .unwrap();
        assert_eq!(rebuilt.plugin_sha256(), sha);
        assert!(
            !fs::symlink_metadata(&sym_path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }
}

#[test]
fn plugin_cache_lru_eviction_and_all_busy_cancellable_wait() {
    let tmp = tempfile::tempdir().unwrap();
    let (_, bytes, sha) = build_example_plugin(&tmp.path().join("build"));
    let cache = Arc::new(
        StrategyPluginCache::new(
            Some(tmp.path().join("plugins-bound")),
            PluginCacheLimits {
                max_handles: 1,
                max_resident_bytes: 256 * 1024 * 1024,
                max_disk_bytes: 256 * 1024 * 1024,
                stale_ttl: Duration::from_secs(3600),
                tmp_ttl: Duration::from_secs(3600),
            },
        )
        .unwrap(),
    );
    let abi = WorkerTargetAbi::current();
    let stop = AtomicBool::new(false);

    // Pin the only handle slot with an active instance.
    let active = cache
        .acquire_strategy(&abi, &sha, Some(&bytes), &stop)
        .unwrap();
    assert_eq!(cache.metrics().active_instances, 1);

    // Request for a different key must block cleanly and cancel when stop + wake_waiters fire.
    let waiter_stop = Arc::new(AtomicBool::new(false));
    let other_sha = "f".repeat(64);
    let cache_w = Arc::clone(&cache);
    let abi_w = abi.clone();
    let stop_w = Arc::clone(&waiter_stop);
    let handle = std::thread::spawn(move || {
        cache_w
            .acquire_strategy(&abi_w, &other_sha, None, &stop_w)
            .map(|s| s.plugin_sha256().to_owned())
    });
    std::thread::sleep(Duration::from_millis(60));
    assert!(!handle.is_finished());
    waiter_stop.store(true, Ordering::Release);
    cache.wake_waiters();
    assert!(matches!(handle.join().unwrap(), Err(ProtoError::Cancelled)));

    // After releasing the active instance, requesting another key triggers logical LRU eviction.
    drop(active);
    let before_evict = cache.metrics();
    assert_eq!(before_evict.active_instances, 0);
    assert_eq!(before_evict.cached_handles, 1);
    let _ = cache.acquire_strategy(&abi, &"e".repeat(64), None, &stop);
    let after = cache.metrics();
    assert!(after.evictions >= 1);
    assert_eq!(after.cached_handles, 0);
}
