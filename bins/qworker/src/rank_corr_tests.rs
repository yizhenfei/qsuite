use super::*;
use qsuite_eval::{EvalConfig, FingerprintConfig};

fn corr_req() -> ComputeRequest {
    ComputeRequest::EvalGru(EvalGruRequest {
        eval: EvalConfig::new("2024-01-02".parse().unwrap()),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(
                1,
                WireFactorSource::Expr {
                    expr_toml: "[steps]\noutput = 'close'".into(),
                },
            )],
            targets: vec![],
        },
        blobs: Vec::new(),
    })
}

#[test]
fn apply_rank_corr_error_fallback_sets_panic_only_when_unset() {
    if std::env::var_os("QSUITE_TEST_QWORKER_PANIC_FALLBACK_CHILD").is_some() {
        let req = corr_req();
        let now = std::time::Instant::now();
        let mut sample = observe::WorkerSample::begin("sess-panic", 1, &req, now, now);
        assert!(sample.is_some());
        let err_res: Result<ComputeResponse, ProtoError> =
            Err(ProtoError::Invalid("compute task panicked"));
        apply_rank_corr_error_fallback(&mut sample, &err_res);
        let rc = sample.as_ref().unwrap().probe.rank_corr.as_ref().unwrap();
        assert_eq!(rc.failed_phase, Some("panic"));
        assert_eq!(rc.error_kind, Some(ErrorKind::DeterministicInput));

        // Existing failed_phase / error_kind must not be overwritten by the fallback.
        let rc_mut = sample.as_mut().unwrap().probe.rank_corr.as_mut().unwrap();
        rc_mut.failed_phase = Some("manifest");
        rc_mut.error_kind = Some(ErrorKind::Transient);
        apply_rank_corr_error_fallback(&mut sample, &err_res);
        let rc = sample.as_ref().unwrap().probe.rank_corr.as_ref().unwrap();
        assert_eq!(rc.failed_phase, Some("manifest"));
        assert_eq!(rc.error_kind, Some(ErrorKind::Transient));
        return;
    }

    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "rank_corr_tests::apply_rank_corr_error_fallback_sets_panic_only_when_unset",
            "--nocapture",
        ])
        .env("QSUITE_TEST_QWORKER_PANIC_FALLBACK_CHILD", "1")
        .env("QSUITE_TAIL_SECS", "60")
        .env("QSUITE_TAIL_EVERY", "1")
        .env("QSUITE_TAIL_RANK", "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn worker_execute_pre_cancelled_marks_pre_kernel_phase() {
    if std::env::var_os("QSUITE_TEST_QWORKER_PRECANCEL_CHILD").is_some() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let engine = SharedDataEngine::with_field_cache_bytes(
            qsuite_store::DataStore::new(&data_dir),
            16 * 1024 * 1024,
        );
        let kernel = ComputeKernel::new(
            Arc::new(engine),
            Arc::new(ComputePool::new(1)),
            Arc::new(DedupPanelCache::new(16 * 1024 * 1024)),
        );
        let hello = WorkerHello {
            worker_id: "w-precancel".into(),
            session_id: "sess-precancel".into(),
            memory_limit_mb: 512,
            capabilities: WorkerCapabilities::new(false),
            name: "w-precancel".into(),
            kind: WorkerKind::Remote,
            build_id: QSUITE_BUILD_ID.into(),
            protocol_version: PROTOCOL_VERSION,
            pid: 1,
            cpu_cores: 2,
            compute_threads: 1,
            total_memory_mb: 1024,
            field_cache_limit_mb: 16,
            dedup_cache_limit_mb: 16,
            cas_disk_limit_mb: 0,
            combine_slots: 1,
            scratch_volume_id: None,
            scratch_total_bytes: 0,
            scratch_reserve_bytes: 0,
        };
        let worker = Worker {
            guard: kernel.memory_guard(&hello),
            capabilities: hello.capabilities.clone(),
            kernel,
            cas: None,
            builder: None,
            crypto_cas: None,
            warm: Mutex::default(),
        };
        let (tx, mut rx) = mpsc::unbounded_channel();
        let reports = SessionReports {
            session_id: "sess-precancel".into(),
            order: Mutex::default(),
            drain: Arc::default(),
            last_degraded: AtomicBool::new(false),
            estimates: Mutex::default(),
            output: tx,
        };
        let flag = Arc::new(AtomicBool::new(true));
        worker
            .execute(77, None, corr_req(), flag, &reports, Instant::now())
            .unwrap();
        let WsMessage::Binary(frame) = rx.try_recv().unwrap() else {
            panic!("expected binary response frame");
        };
        let WorkerToMaster::Response {
            req_id,
            result: Err(wire_err),
            ..
        } = WorkerToMaster::decode(&frame).unwrap()
        else {
            panic!("expected cancelled response");
        };
        assert_eq!(req_id, 77);
        assert_eq!(wire_err.kind, qsuite_worker_proto::ErrorKind::Cancelled);
        std::thread::sleep(Duration::from_millis(120));
        return;
    }

    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "rank_corr_tests::worker_execute_pre_cancelled_marks_pre_kernel_phase",
            "--nocapture",
        ])
        .env("QSUITE_TEST_QWORKER_PRECANCEL_CHILD", "1")
        .env("QSUITE_TAIL_SECS", "60")
        .env("QSUITE_TAIL_EVERY", "1")
        .env("QSUITE_TAIL_RANK", "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    let row = stderr
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find(|v| {
            v["qsuite_tail"] == 1
                && v["data"]["event"] == "worker"
                && v["data"]["fields"]["key"]["req_id"] == 77
        })
        .unwrap_or_else(|| panic!("missing req 77 tail row in {stderr}"));
    let rc = &row["data"]["fields"]["rank_corr"];
    assert_eq!(rc["failed_phase"], "pre_kernel");
    assert_eq!(rc["error_kind"], "Cancelled");
}
