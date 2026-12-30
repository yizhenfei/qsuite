#[path = "cne5/fixture.rs"]
mod fixture;
#[path = "cne5/pit.rs"]
mod pit;
#[path = "cne5/verification.rs"]
mod verification;

use std::{fs, sync::Arc};

use clap::Parser;
use fixture::STOCKS;
use qdata::{Cli, run_with_transports};
use qsuite_core::{
    TradeDate,
    cne5::Cne5ReturnKind::{C2c, O2o},
};
use qsuite_ingest::{HttpClient, HttpConfig, HttpResponse, HttpTransport, IngestError};
use qsuite_store::DataStore;

struct Offline;

impl HttpTransport for Offline {
    fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        panic!("unexpected HTTP request to {url}")
    }
}

fn run_config(config: &std::path::Path, args: &[&str]) -> Result<String, String> {
    let client = HttpClient::with_transport(HttpConfig::default(), Arc::new(Offline));
    let cli = Cli::try_parse_from(
        ["qdata", "--config", config.to_str().unwrap()]
            .into_iter()
            .chain(args.iter().copied()),
    )
    .unwrap();
    let mut out = Vec::new();
    run_with_transports(
        cli,
        "2023-01-05T08:00:00Z".parse().unwrap(),
        &client,
        &mut || panic!("unexpected BaoStock connection"),
        &mut out,
    )
    .map(|()| String::from_utf8(out).unwrap())
}

fn check_year_end(store: &DataStore, settled: usize) {
    let date: TradeDate = "2022-12-30".parse().unwrap();
    let mut rows = store.read_cne5_exposure_year(2022).unwrap();
    rows.retain(|r| r.trade_date == date);
    assert_eq!(rows.len(), STOCKS as usize);
    for j in 0..10 {
        assert!(
            rows.iter().any(|r| r.styles[j] < 0.0) && rows.iter().any(|r| r.styles[j] > 0.0),
            "degenerate style {j}"
        );
    }
    for row in rows {
        assert!(row.in_est_universe);
        assert_eq!(row.specific_ret_c2c.is_some(), settled >= 1);
        assert_eq!(row.specific_ret_o2o.is_some(), settled >= 2);
    }
    let returns = store.read_cne5_factor_return().unwrap();
    let actual = returns
        .iter()
        .filter(|r| r.trade_date == date)
        .map(|r| (r.ret_kind, r.sample_count))
        .collect::<Vec<_>>();
    assert_eq!(actual, &[(C2c, STOCKS), (O2o, STOCKS)][..settled]);
}

#[test]
fn offline_build_settles_across_years_and_invalidates_revised_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("qsuited.toml");
    fs::write(&config, "[paths]\nhome_dir = '.'\n").unwrap();
    let store = DataStore::new(dir.path().join("market"));
    fixture::publish(&store);
    let run = |args: &[&str]| run_config(&config, args);
    let verify = ["verify", "--only", "cne5"];
    let old = fs::read_to_string(store.manifest_path()).unwrap();
    assert!(!old.contains("cne5"));
    assert!(!store.read_manifest().unwrap().cne5_available());
    assert!(
        run(&["status"])
            .unwrap()
            .contains("latest_trade_date=2023-01-04")
    );
    let error = run(&["fetch", "--only", "cne5"]).unwrap_err();
    assert!(error.contains("build --only cne5"), "{error}");
    assert_eq!(fs::read_to_string(store.manifest_path()).unwrap(), old);
    assert!(!store.raw_dir().exists() || store.raw_dir().read_dir().unwrap().next().is_none());

    let year_end: TradeDate = "2022-12-30".parse().unwrap();
    run(&["build", "--only", "cne5", "--until", "2022-12-30"]).unwrap();
    check_year_end(&store, 0);
    let initial = store.read_manifest().unwrap();
    assert!(initial.cne5_available());
    assert_eq!(
        initial.tables.cne5_digests.keys().next_back(),
        Some(&year_end)
    );
    let mut previous = initial.tables.cne5_digests[&year_end].clone();

    for (settled, last) in [(1, "2023-01-03"), (2, "2023-01-04")] {
        let mut args = vec!["build", "--only", "cne5"];
        if settled == 1 {
            args.extend(["--until", last]);
        }
        let log = run(&args).unwrap();
        assert!(log.contains("reused=1"), "{log}");
        check_year_end(&store, settled);
        let incremental = store.read_manifest().unwrap().tables;
        assert_eq!(
            incremental
                .cne5_digests
                .keys()
                .next_back()
                .unwrap()
                .to_string(),
            last
        );
        let current = &incremental.cne5_digests[&year_end];
        assert_eq!(current[..settled], previous[..settled]);
        assert_ne!(current[settled], previous[settled]);
        previous = current.clone();
        let summary = run(&verify).unwrap();
        assert!(
            summary.contains("cne5_exposure") && summary.contains("cne5_factor_return"),
            "{summary}"
        );

        args.push("--force");
        assert!(run(&args).unwrap().contains("reused=0"));
        let full = store.read_manifest().unwrap().tables;
        assert_eq!(incremental.cne5_exposure, full.cne5_exposure);
        assert_eq!(incremental.cne5_factor_return, full.cne5_factor_return);
        assert_eq!(incremental.cne5_digests, full.cne5_digests);
        assert_eq!(incremental.cne5_input_digests, full.cne5_input_digests);
        assert_eq!(incremental.cne5_input_source, full.cne5_input_source);
    }

    assert!(run(&["status"]).unwrap().contains("cne5: available=true"));
    let before = store.read_manifest().unwrap().tables;
    // A panel-only field is absent from the CNE5 regressors. Preserve frozen
    // exposure files while refreshing the earlier signal input digest.
    let mut reports = store.read_financial_report().unwrap();
    reports[0].grossprofit_margin = Some(qsuite_core::Decimal::new(21, 2));
    store.publish_financial_report(&reports).unwrap();
    let log = run(&["build", "--only", "cne5"]).unwrap();
    assert!(log.contains("reused=2"), "{log}");
    let refreshed = store.read_manifest().unwrap().tables;
    assert_eq!(refreshed.cne5_exposure, before.cne5_exposure);
    assert_eq!(refreshed.cne5_factor_return, before.cne5_factor_return);
    assert_eq!(refreshed.cne5_digests, before.cne5_digests);
    let first = *before.cne5_input_digests.keys().next().unwrap();
    let original = &before.cne5_input_digests[&first];
    let updated = &refreshed.cne5_input_digests[&first];
    assert_ne!(updated[0], original[0]);
    assert_eq!(updated[1], original[1]);

    let mut shares = store.read_share_capital().unwrap();
    shares[0].total_shares += 1_000_000;
    let stale = store.publish_share_capital(&shares).unwrap();
    assert!(!stale.cne5_available());
    assert!(run(&["status"]).unwrap().contains("cne5: available=false"));
    assert!(store.read_cne5_exposure_year(2022).is_err());
    assert!(store.read_cne5_factor_return().is_err());
    assert!(run(&verify).unwrap_err().contains("stale"));
    let log = run(&["build", "--only", "cne5"]).unwrap();
    assert!(log.contains("reused=0"), "{log}");
    let revised = store.read_manifest().unwrap().tables;
    assert_ne!(revised.cne5_exposure, refreshed.cne5_exposure);
    run(&["build", "--only", "cne5", "--force"]).unwrap();
    assert_eq!(revised, store.read_manifest().unwrap().tables);
}
