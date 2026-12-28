use super::qworker::worker_dirs;
use std::{env::consts::EXE_SUFFIX, path::Path};

#[test]
fn supplied_tmp_keeps_the_callers_private_target_without_probing_the_executable() {
    let root = tempfile::tempdir().unwrap();
    let tmp = root.path().join("isolated build/tmp");
    let dirs = worker_dirs(tmp.to_str(), || panic!("unexpected executable lookup"));
    assert_eq!(
        dirs,
        Some((
            tmp.join("qsuite-strategy-compiler"),
            root.path().join("isolated build")
        ))
    );
    for invalid in ["", "relative/tmp", "/tmp", "/build/../tmp"] {
        assert_eq!(
            worker_dirs(Some(invalid), || panic!("unexpected fallback")),
            None
        );
    }
}

#[test]
fn missing_tmp_keeps_simultaneous_builds_in_separate_targets() {
    let dir = tempfile::tempdir().unwrap();
    let debug = dir.path().join("target");
    let release = debug.join("llvm-cov");
    let name = format!("offline-0123456789abcdef{EXE_SUFFIX}");
    let deps = debug.join("debug/deps").join(&name);
    let out = release
        .join("release/build/qsuite-strategy-compiler/0123456789abcdef/out")
        .join(name);
    let (a, b) = std::thread::scope(|scope| {
        let first = scope.spawn(|| worker_dirs(None, || deps).unwrap());
        let second = worker_dirs(None, || out).unwrap();
        (first.join().unwrap(), second)
    });
    assert_eq!(a, (debug.join("tmp/qsuite-strategy-compiler"), debug));
    assert_eq!(b, (release.join("tmp/qsuite-strategy-compiler"), release));
}

#[test]
fn missing_tmp_rejects_unrelated_or_unrecognized_test_artifacts() {
    let root = tempfile::tempdir().unwrap();
    for suffix in [
        "debug/deps/nested/offline-0123456789abcdef",
        "debug/deps/other-0123456789abcdef",
        "debug/deps/offline-unknown",
        "debug/build/other/0123456789abcdef/out/offline-0123456789abcdef",
        "debug/build/qsuite-strategy-compiler/1111111111111111/out/offline-0123456789abcdef",
        "custom/deps/offline-0123456789abcdef",
        "debug/offline-0123456789abcdef",
    ] {
        let exe = root.path().join(format!("{suffix}{EXE_SUFFIX}"));
        assert_eq!(worker_dirs(None, || exe), None, "{suffix}");
    }
    assert_eq!(
        worker_dirs(None, || Path::new("debug/deps/offline-0123456789abcdef")
            .into()),
        None
    );
}
