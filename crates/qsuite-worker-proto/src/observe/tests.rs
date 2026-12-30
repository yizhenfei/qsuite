use super::*;

mod boundaries;

#[test]
fn stalled_disconnected_and_failed_writers_drop_diagnostics() {
    let (tx, rx) = sync_channel(1);
    let before = DROPPED.load(Relaxed);
    enqueue(&tx, json!(1));
    enqueue(&tx, json!(2));
    assert_eq!(rx.try_recv().unwrap(), json!(1));
    drop(rx);
    enqueue(&tx, json!(3));
    assert!(DROPPED.load(Relaxed) >= before + 2);
    let mut scratch = Vec::new();
    let mut buf = [0u8; 1];
    assert!(!write_row(
        &mut buf.as_mut_slice(),
        &mut scratch,
        &json!({"long":true})
    ));
    let mut bytes = Vec::new();
    assert!(write_row(&mut bytes, &mut scratch, &json!(1)));
    assert_eq!(bytes, b"1\n");
}

#[test]
fn session_aliases_sampling_bounds_and_concurrent_quota() {
    let key = Key::new("private-node/secret", u64::MAX);
    assert!(!serde_json::to_string(&key).unwrap().contains("private"));
    assert_ne!(key.session, Key::new("reconnected", key.req_id).session);
    for every in [1, 16, u64::MAX] {
        assert!(selected(&key, ComputeKind::RunBacktest, every));
        assert_eq!(
            selected(&key, ComputeKind::ScreenTop5, every),
            selected(
                &Key::new("private-node/secret", key.req_id),
                ComputeKind::ScreenTop5,
                every
            )
        );
    }
    let count = AtomicU64::new(0);
    std::thread::scope(|scope| {
        let jobs: Vec<_> = (0..4)
            .map(|_| scope.spawn(|| (0..60).filter(|_| quota(&count, 0, 48)).count()))
            .collect();
        assert_eq!(
            jobs.into_iter().map(|h| h.join().unwrap()).sum::<usize>(),
            48
        );
    });
    assert_eq!((0..20).filter(|_| quota(&count, 0, 60)).count(), 12);
    assert!(quota(&count, 1, 48));
    assert!(!quota(&count, 0, 60));
    assert_eq!(us(Duration::MAX), u64::MAX);
}

#[test]
fn opt_in_and_independent_probes_do_not_modify_requests() {
    if let Ok(mode) = std::env::var("QSUITE_TEST_TAIL_MODE") {
        let eval = qsuite_eval::EvalConfig::new("2024-01-01".parse().unwrap());
        let screen = ComputeRequest::ScreenTop5(crate::ScreenTop5Batch {
            eval: eval.clone(),
            warmup_days: 0,
            horizon: 5,
            items: vec![],
        });
        let train = ComputeRequest::RunGruTrain(crate::RunGruTrainRequest {
            diagnose_cne5: false,
            eval,
            gru_config: Default::default(),
            extra_factors: vec![],
            device_preference: Default::default(),
            fingerprint: None,
            factor_set_slices: vec![],
            fold_index_offset: usize::MAX,
        });
        let queued = Instant::now();
        let before = serde_json::to_vec(&train).unwrap();
        let s = WorkerSample::begin("secret", 7, &screen, queued, queued);
        let t = WorkerSample::begin("secret", 8, &train, queued, queued);
        if mode == "off" {
            assert!(s.is_none() && t.is_none());
            event("disabled", || panic!("disabled callbacks must stay lazy"));
        } else {
            let s = s.unwrap();
            let t = t.unwrap();
            assert_eq!(s.action.expressions, Some(0));
            assert_eq!(s.action.g, Some(5));
            assert_eq!(t.action.offset, Some(usize::MAX));
            assert_eq!(t.probe.gru.is_some(), mode == "gru");
            assert_eq!(s.probe.rank.is_some(), mode == "rank");
            s.finish(
                Instant::now(),
                "error",
                ReplyState::Submitted,
                &Default::default(),
            );
            t.finish(
                Instant::now(),
                "cancelled",
                ReplyState::Submitted,
                &Default::default(),
            );
            // Warmup and GRU have both consumed one slot. Check the actual
            // process counters without depending on a consumer flush at exit.
            for id in 9..55 {
                assert!(WorkerSample::begin("secret", id, &screen, queued, queued).is_some());
            }
            assert!(WorkerSample::begin("secret", 55, &screen, queued, queued).is_none());
            assert!(WorkerSample::begin("secret", 56, &train, queued, queued).is_some());
            assert_eq!(ELIGIBLE.load(Relaxed), 50);
            assert_eq!(SAMPLED.load(Relaxed), 50);
            assert_eq!(RATE_DROPPED.load(Relaxed), 1);
            assert!(DROPPED.load(Relaxed) >= 1);
        }
        assert_eq!(serde_json::to_vec(&train).unwrap(), before);
        return;
    }
    for mode in ["off", "gru", "rank"] {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "observe::tests::opt_in_and_independent_probes_do_not_modify_requests",
            ])
            .env("QSUITE_TEST_TAIL_MODE", mode)
            .env(
                "QSUITE_TAIL_SECS",
                if mode == "off" { "0" } else { "999999" },
            )
            .env("QSUITE_TAIL_GRU", if mode == "gru" { "1" } else { "0" })
            .env("QSUITE_TAIL_RANK", if mode == "rank" { "1" } else { "0" })
            .env("QSUITE_TAIL_EVERY", "1")
            .output()
            .unwrap();
        let log = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && log.contains("1 passed"), "{log}");
        assert!(!log.contains("qsuite_tail"));
        assert!(!String::from_utf8_lossy(&out.stderr).contains("secret"));
    }
}
