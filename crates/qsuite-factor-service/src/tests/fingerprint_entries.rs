use super::*;

#[test]
fn malformed_fingerprints_are_recoverable_individually_without_losing_valid_rows() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let bad_date = expression(store, "open", FactorSource::Manual);
    let valid = expression(store, "high", FactorSource::Manual);
    let bad_type = expression(store, "low", FactorSource::Manual);
    let full_only = expression(store, "close", FactorSource::Manual);
    let ids = [bad_date, valid, bad_type, full_only];
    let train = fingerprint("train");
    let full = fingerprint("full");
    store
        .upsert_fingerprints(&[
            (bad_date, &train),
            (valid, &train),
            (bad_type, &train),
            (full_only, &full),
        ])
        .unwrap();
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factor_fingerprints SET start_date='bad-date' WHERE factor_id=?1",
                [bad_date],
            )?;
            tx.execute(
                "UPDATE factor_fingerprints SET sample_days='bad-integer' WHERE factor_id=?1",
                [bad_type],
            )?;
            Ok(())
        })
        .unwrap();

    let entries = store.fingerprint_entries("train", &ids).unwrap();
    let keys: Vec<_> = entries.iter().map(|(id, _)| *id).collect();
    assert_eq!(keys, [bad_date, valid, bad_type]);
    let date_error = entries[0].1.as_ref().unwrap_err();
    assert!(
        date_error
            .to_string()
            .contains("factor_fingerprints.start_date")
    );
    let hit = entries[1].1.as_ref().unwrap();
    assert_eq!(hit.factor_id, valid);
    assert_fingerprint_eq(&decode_fingerprint_record(&store.blobs_dir(), hit), &train);
    assert!(matches!(&entries[2].1, Err(FactorServiceError::Storage(_))));
    assert!(
        store
            .fingerprint_entries("train", &[full_only])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.list_fingerprints("train", &ids).unwrap_err(),
        *date_error
    );

    store.upsert_fingerprint(bad_date, &train).unwrap();
    assert!(store.list_fingerprints("train", &ids).is_err());
    store.upsert_fingerprint(bad_type, &train).unwrap();
    let recovered = store.list_fingerprints("train", &ids).unwrap();
    assert_eq!(recovered.len(), 3);
    assert_eq!(recovered[1].blob_sha256, hit.blob_sha256);
    assert_eq!(
        store.list_fingerprints("full", &ids).unwrap()[0].factor_id,
        full_only
    );
}

#[test]
fn fingerprint_lookup_failure_is_distinct_from_an_empty_result() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    store
        .write_tx(|tx| {
            tx.execute_batch("ALTER TABLE factor_fingerprints RENAME TO offline_fingerprints")?;
            Ok(())
        })
        .unwrap();
    assert!(store.fingerprint_entries("train", &[]).unwrap().is_empty());
    assert!(matches!(
        store.fingerprint_entries("train", &[1]),
        Err(FactorServiceError::Storage(message)) if message.contains("factor_fingerprints")
    ));
}
