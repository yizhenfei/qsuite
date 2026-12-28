use qsuite_jobs::sanitize_public_text;

#[test]
fn arbitrary_mounts_are_independent_of_diagnostic_wording_and_current_layout() {
    for (input, expected) in [
        (
            "market lock must be a regular file: /dev/shm/old feed/.lock",
            "market lock must be a regular file: [REDACTED_PATH]",
        ),
        (
            "data store lock busy: /vol-2/.lock",
            "data store lock busy: [REDACTED_PATH]",
        ),
        (
            "读取失败：/行情仓/上海 (一区)/.lock: permission denied (os error 13)",
            "读取失败：[REDACTED_PATH]: permission denied (os error 13)",
        ),
        (
            "manifest not found: /9ssd/Mixed Case/manifest.json",
            "manifest not found: [REDACTED_PATH]",
        ),
        (
            "open '/.vault/私有 目录/quotes, 2020/.lock' failed",
            "open '[REDACTED_PATH]' failed",
        ),
        (
            "/api/extra drive/O'Brien, [east]/.lock must be a regular file",
            "[REDACTED_PATH] must be a regular file",
        ),
        (
            "paths: /one/a b/manifest.json and /two/c d/.lock OR ~/tmp/e: not readable",
            "paths: [REDACTED_PATH] and [REDACTED_PATH] OR [REDACTED_PATH]: not readable",
        ),
        (
            "open /volume one/file: denied\npath=/second/b.log; access denied",
            "open [REDACTED_PATH]: denied\npath=[REDACTED_PATH]; access denied",
        ),
        (
            r"roots D:\行情\cn a\.lock and C:/market/a or \\server\share\index",
            "roots [REDACTED_PATH] and [REDACTED_PATH] or [REDACTED_PATH]",
        ),
        (
            "api_key=a; Bearer xyz password=b /nas/symbol/.lock",
            "api_key=[REDACTED]; Bearer [REDACTED] password=[REDACTED] [REDACTED_PATH]",
        ),
    ] {
        assert_eq!(sanitize_public_text(input), expected, "{input}");
        assert_eq!(sanitize_public_text(expected), expected);
    }
}

#[test]
fn pinned_snapshot_diagnostics_keep_the_id_and_failure_category() {
    let id = "b".repeat(64);
    let prefix = format!("missing or corrupt pinned market snapshot {id}");
    for path in [
        format!("manifest.history/{id}.json"),
        format!("../../old-feed/manifest.history/{id}.json"),
        format!(r"market\manifest.history\{id}.json"),
        format!("manifests/{id}.json"),
    ] {
        assert_eq!(
            sanitize_public_text(&format!(
                "{prefix}: integrity mismatch for {path}: manifest digest mismatch"
            )),
            format!("{prefix}: integrity mismatch for [REDACTED_PATH]: manifest digest mismatch")
        );
    }
    assert_eq!(
        sanitize_public_text(&format!(
            "unavailable: archived feed/manifest.history/{id}.json (os error 2)"
        )),
        "unavailable: [REDACTED_PATH] (os error 2)"
    );
    let normal = format!("src/strategy.rs:32 sdk/config.json manifest_id={id}");
    assert_eq!(sanitize_public_text(&normal), normal);
}

#[test]
fn routes_sdk_references_and_path_free_failures_are_preserved() {
    for text in [
        "GET /api/tasks/19 and /api/studies/7/factor-evals/fe_19",
        "https://example.invalid/api/tasks/9?kind=backtest",
        "sdk/src/lib.rs:10:3 ./src/策略.rs:7 量价/成交量 cn_a/crypto i/o",
        "2025/04/01 09:30:00 2/3 1 / 2 close / volume 000300.SH",
        "market snapshot binding timed out after 1800s (data store lock busy)",
        "invalid segment_seq: 2 is not unlocked",
        "manifest json error: expected value at line 1 column 1",
        "i/o error: Permission denied (os error 13)",
        "收益率回撤 -4.5% (停牌) 0/1",
    ] {
        assert_eq!(sanitize_public_text(text), text);
    }
}
