use super::*;

#[test]
fn observed_retry_backoff_uses_the_cursor_snapshot() {
    let (_dir, c) = cluster();
    let _worker = attach(&c, 1);
    let scan = Arc::new(Scan {
        batch_id: 4,
        ..Default::default()
    });
    let mut b = batch(1, 4, Arc::new(Input::new(seeds(1), None).unwrap()));
    b.scan = Some(scan.clone());
    c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
    let (a, _rx) = c.allocate(4, None).unwrap().unwrap();
    {
        let mut scheduler = c.scheduler.lock().unwrap();
        assert!(scheduler.settle(&a, Default::default(), false, false));
        let b = scheduler.batches.get_mut(&4).unwrap();
        let mut retry = a.chunk;
        retry.retry_at = Instant::now() + Duration::from_secs(30);
        b.retries.push(retry);
        assert!(b.waiting_for_backoff(Instant::now()));
    }
    assert!(c.allocate(4, None).unwrap().is_none());
    assert_eq!(scan.backoff.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn injected_delay_is_inside_the_actual_request() {
    if std::env::var_os("QSUITE_TEST_OBS_DELAY").is_some() {
        let (_dir, c) = cluster();
        let _setup = backend(&c);
        let mut b = ClusterComputeBackend::new(
            c.clone(),
            WorkloadId::FactorEval(1),
            watch::channel(false).1,
            Arc::default(),
        )
        .with_observation_claim(Some((1, 1)));
        let mut local = attach(&c, 1);
        let serve = async {
            let (id, items) = request(&mut local).await;
            let start = Instant::now();
            tokio::time::sleep(Duration::from_millis(35)).await;
            let delay = start.elapsed();
            reply(&c, 1, id, &items, None);
            delay
        };
        let outer = Instant::now();
        let (out, delay) = tokio::join!(b.compute(seeds(1), None), serve);
        let total = outer.elapsed();
        assert!(matches!(out, Ok(ComputeResponse::SeedsEvaluated(_))));
        println!("delay_us {} {}", delay.as_micros(), total.as_micros());
        tokio::time::sleep(Duration::from_millis(100)).await;
        return;
    }
    let out=std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact","cluster::scheduler::tests::observation_tests::boundaries::injected_delay_is_inside_the_actual_request","--nocapture"])
        .env("QSUITE_TEST_OBS_DELAY","1")
        .env("QSUITE_TAIL_SECS","60")
        .env("QSUITE_TAIL_EVERY","1")
        .output().unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success(), "{stderr}");
    let stdout = String::from_utf8(out.stdout).unwrap();
    let measured: Vec<u64> = stdout
        .lines()
        .find_map(|s| s.strip_prefix("delay_us "))
        .unwrap()
        .split_whitespace()
        .map(|n| n.parse().unwrap())
        .collect();
    let rows: Vec<serde_json::Value> = stderr
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|row| row["data"]["event"] == "attempt")
        .collect();
    assert_eq!(rows.len(), 1, "{stderr}");
    let d = &rows[0]["data"];
    let f = &d["fields"];
    let duration = d["at_us"].as_u64().unwrap() - f["grant_us"].as_u64().unwrap();
    let on_channel = f["resumed_us"].as_u64().unwrap() - f["enqueued_us"].as_u64().unwrap();
    let rtt = f["rtt_us"].as_u64().unwrap();
    assert_eq!(f["disposition"], "inserted");
    assert!(measured[0] >= 34_999 && measured[0] <= on_channel + 1);
    assert!(on_channel <= rtt + 1 && rtt <= duration + 1 && duration <= measured[1] + 1);
    println!(
        "delay_us={} enqueued_to_resume_us={on_channel} rtt_us={rtt} grant_to_attempt_us={duration} compute_us={}",
        measured[0], measured[1]
    );
}
