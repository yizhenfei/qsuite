use super::*;
use crate::{EvalGruRequest, GruEvalTask, WireFactorSource};
use qsuite_eval::{EvalConfig, FingerprintConfig};
use std::process::Command;

fn expr(id: i64) -> (i64, WireFactorSource) {
    (
        id,
        WireFactorSource::Expr {
            expr_toml: "[steps]\noutput = 'close'".into(),
        },
    )
}

fn eval_gru(task: GruEvalTask) -> ComputeRequest {
    ComputeRequest::EvalGru(EvalGruRequest {
        eval: EvalConfig::new("2024-01-01".parse().unwrap()),
        fp: FingerprintConfig::default(),
        task,
        blobs: Vec::new(),
    })
}

#[test]
fn action_metadata_covers_matrix_and_spill_without_clamping_empty() {
    let diag = Action::new(&eval_gru(GruEvalTask::CorrMatrix {
        queries: vec![expr(1), expr(2), expr(3)],
        targets: vec![],
    }));
    assert_eq!(diag.kind, ComputeKind::RankCorrelation);
    assert_eq!(diag.action, "corr_matrix");
    assert_eq!(diag.queries, Some(3));
    assert_eq!(diag.targets, Some(0));
    assert_eq!(diag.pairs, Some(6));

    let cross = Action::new(&eval_gru(GruEvalTask::CorrMatrix {
        queries: vec![expr(1), expr(2)],
        targets: vec![expr(2), expr(3)],
    }));
    assert_eq!(cross.action, "corr_matrix");
    assert_eq!(cross.queries, Some(2));
    assert_eq!(cross.targets, Some(2));
    assert_eq!(cross.pairs, Some(3));

    let empty = Action::new(&eval_gru(GruEvalTask::CorrMatrix {
        queries: vec![],
        targets: vec![],
    }));
    assert_eq!(empty.action, "corr_matrix");
    assert_eq!(empty.queries, Some(0));
    assert_eq!(empty.targets, Some(0));
    assert_eq!(empty.pairs, Some(0));

    let spill_same = Action::new(&eval_gru(GruEvalTask::CorrPairSpill {
        left: (7, "[steps]\noutput = 'close'".into()),
        right: (7, "[steps]\noutput = 'close'".into()),
    }));
    assert_eq!(spill_same.action, "corr_pair_spill");
    assert_eq!(spill_same.queries, Some(1));
    assert_eq!(spill_same.targets, Some(0));
    assert_eq!(spill_same.pairs, Some(1));

    let spill_diff = Action::new(&eval_gru(GruEvalTask::CorrPairSpill {
        left: (7, "[steps]\noutput = 'close'".into()),
        right: (9, "[steps]\noutput = 'open'".into()),
    }));
    assert_eq!(spill_diff.action, "corr_pair_spill");
    assert_eq!(spill_diff.queries, Some(1));
    assert_eq!(spill_diff.targets, Some(1));
    assert_eq!(spill_diff.pairs, Some(1));

    assert!(RankCorrObservation::for_request(&eval_gru(GruEvalTask::Prepare)).is_none());
}

#[test]
fn rank_corr_probe_respects_flags_omits_non_rank_and_keeps_is_selected_pure() {
    if let Ok(mode) = std::env::var("QSUITE_TEST_RANK_CORR_MODE") {
        let matrix = eval_gru(GruEvalTask::CorrMatrix {
            queries: vec![expr(10), expr(11)],
            targets: vec![],
        });
        let spill = eval_gru(GruEvalTask::CorrPairSpill {
            left: (10, "[steps]\noutput = 'secret_formula_close'".into()),
            right: (11, "[steps]\noutput = 'secret_formula_open'".into()),
        });
        let other = ComputeRequest::EvalSeeds(crate::EvalSeedBatch {
            fp: FingerprintConfig::default(),
            eval: EvalConfig::new("2024-01-01".parse().unwrap()),
            warmup_days: 0,
            omit_series: true,
            items: vec![],
        });
        let queued = Instant::now();
        if mode == "off" {
            assert!(!is_selected(
                &Key::new("raw-secret-session", 1),
                ComputeKind::RankCorrelation
            ));
            assert!(
                WorkerSample::begin("raw-secret-session", 1, &matrix, queued, queued).is_none()
            );
            assert_eq!(ELIGIBLE.load(Relaxed), 0);
            assert_eq!(SAMPLED.load(Relaxed), 0);
            return;
        }
        if mode == "rank_on_sampled" {
            let every = sink().unwrap().every;
            for req_id in 0..64u64 {
                let key = Key::new("raw-secret-session", req_id);
                assert_eq!(
                    is_selected(&key, ComputeKind::RankCorrelation),
                    selected(&key, ComputeKind::RankCorrelation, every)
                );
            }
            assert_eq!(ELIGIBLE.load(Relaxed), 0);
            assert_eq!(SAMPLED.load(Relaxed), 0);
            return;
        }
        // Check is_selected does not increment counters while matching selected().
        let key = Key::new("raw-secret-session", 42);
        let every = sink().unwrap().every;
        assert_eq!(
            is_selected(&key, ComputeKind::RankCorrelation),
            selected(&key, ComputeKind::RankCorrelation, every)
        );
        assert_eq!(ELIGIBLE.load(Relaxed), 0);
        assert_eq!(SAMPLED.load(Relaxed), 0);

        let s_matrix =
            WorkerSample::begin("raw-secret-session", 1, &matrix, queued, queued).unwrap();
        let s_spill = WorkerSample::begin("raw-secret-session", 2, &spill, queued, queued).unwrap();
        let s_other = WorkerSample::begin("raw-secret-session", 3, &other, queued, queued).unwrap();
        assert_eq!(s_matrix.probe.rank_corr.is_some(), mode == "rank_on");
        assert_eq!(s_spill.probe.rank_corr.is_some(), mode == "rank_on");
        assert!(s_other.probe.rank_corr.is_none());
        if mode == "rank_on" {
            assert_eq!(
                s_matrix.probe.rank_corr.as_ref().unwrap().mode,
                "corr_matrix"
            );
            assert_eq!(
                s_spill.probe.rank_corr.as_ref().unwrap().mode,
                "corr_pair_spill"
            );
        }
        s_matrix.finish(
            Instant::now(),
            "ok",
            ReplyState::Submitted,
            &Default::default(),
        );
        s_spill.finish(
            Instant::now(),
            "ok",
            ReplyState::Submitted,
            &Default::default(),
        );
        s_other.finish(
            Instant::now(),
            "ok",
            ReplyState::Submitted,
            &Default::default(),
        );
        assert_eq!(ELIGIBLE.load(Relaxed), 3);
        assert_eq!(SAMPLED.load(Relaxed), 3);
        let deadline = Instant::now() + Duration::from_secs(2);
        while EMITTED.load(Relaxed) < 3 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        return;
    }

    for (mode, secs, rank, every) in [
        ("off", "0", "1", "1"),
        ("rank_off", "60", "0", "1"),
        ("rank_on", "60", "1", "1"),
        ("rank_on_sampled", "60", "1", "16"),
    ] {
        let out = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "observe::tests::rank_corr::rank_corr_probe_respects_flags_omits_non_rank_and_keeps_is_selected_pure",
                "--nocapture",
            ])
            .env("QSUITE_TEST_RANK_CORR_MODE", mode)
            .env("QSUITE_TAIL_SECS", secs)
            .env("QSUITE_TAIL_RANK", rank)
            .env("QSUITE_TAIL_EVERY", every)
            .output()
            .unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(out.status.success(), "mode={mode}: {stderr}");
        assert!(!stderr.contains("raw-secret-session"));
        assert!(!stderr.contains("secret_formula"));
        let rows: Vec<Value> = stderr
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .filter(|v| v["qsuite_tail"] == 1)
            .collect();
        match mode {
            "off" | "rank_on_sampled" => assert!(rows.is_empty()),
            "rank_off" => {
                assert_eq!(rows.len(), 3);
                for row in &rows {
                    assert!(row["data"]["fields"].get("rank_corr").is_none());
                }
            }
            "rank_on" => {
                assert_eq!(rows.len(), 3);
                let by_req = |id: u64| {
                    rows.iter()
                        .find(|r| r["data"]["fields"]["key"]["req_id"] == id)
                        .unwrap()
                };
                assert_eq!(
                    by_req(1)["data"]["fields"]["rank_corr"]["mode"],
                    "corr_matrix"
                );
                assert_eq!(
                    by_req(1)["data"]["fields"]["request"]["action"],
                    "corr_matrix"
                );
                assert_eq!(
                    by_req(2)["data"]["fields"]["rank_corr"]["mode"],
                    "corr_pair_spill"
                );
                assert_eq!(
                    by_req(2)["data"]["fields"]["request"]["action"],
                    "corr_pair_spill"
                );
                assert!(by_req(3)["data"]["fields"].get("rank_corr").is_none());
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn proto_error_kind_covers_all_variants_and_action_shares_rank_corr_action() {
    use crate::{ErrorKind, ProtoError};
    let cases = [
        (ProtoError::Cancelled, ErrorKind::Cancelled),
        (ProtoError::DrainingRejected, ErrorKind::DrainingRejected),
        (
            ProtoError::CapabilityUnavailable("no".into()),
            ErrorKind::CapabilityUnavailable,
        ),
        (
            ProtoError::AbiMismatch("abi".into()),
            ErrorKind::AbiMismatch,
        ),
        (
            ProtoError::PluginCacheMiss("miss".into()),
            ErrorKind::PluginCacheMiss,
        ),
        (
            ProtoError::InsufficientMemory("mem".into()),
            ErrorKind::InsufficientMemory,
        ),
        (
            ProtoError::ResourceBusy("busy".into()),
            ErrorKind::ResourceBusy,
        ),
        (
            ProtoError::ResourceLimitExceeded("lim".into()),
            ErrorKind::ResourceLimitExceeded,
        ),
        (
            ProtoError::InsufficientTemporaryDisk("disk".into()),
            ErrorKind::InsufficientTemporaryDisk,
        ),
        (
            ProtoError::ManifestMismatch("mf".into()),
            ErrorKind::ManifestMismatch,
        ),
        (ProtoError::Storage("io".into()), ErrorKind::Transient),
        (
            ProtoError::Io(std::io::Error::other("io")),
            ErrorKind::Transient,
        ),
        (ProtoError::Invalid("bad"), ErrorKind::DeterministicInput),
    ];
    for (err, expected) in cases {
        assert_eq!(err.error_kind(), expected);
    }

    let mat = eval_gru(GruEvalTask::CorrMatrix {
        queries: vec![expr(1)],
        targets: vec![],
    });
    let spill = eval_gru(GruEvalTask::CorrPairSpill {
        left: (1, "[steps]\noutput = 'close'".into()),
        right: (2, "[steps]\noutput = 'volume'".into()),
    });
    assert_eq!(Action::new(&mat).action, rank_corr_action(&mat).unwrap());
    assert_eq!(
        Action::new(&spill).action,
        rank_corr_action(&spill).unwrap()
    );
    assert_eq!(
        RankCorrObservation::for_request(&mat).unwrap().mode,
        Action::new(&mat).action
    );
    assert_eq!(
        RankCorrObservation::for_request(&spill).unwrap().mode,
        Action::new(&spill).action
    );
}
