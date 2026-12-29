use super::*;

fn refresh_digest(fp: &mut WireFingerprint, blobs: &[u8]) {
    fp.blob_sha256 = crate::sha256_hex(fp.data.bytes(blobs).unwrap());
    fp.verify_compressed_attachment(blobs).unwrap();
}

#[test]
fn unreadable_representative_reports_its_id_and_preserves_the_previous_revision() {
    let kernel = screen_kernel();
    let run = |batch| kernel.execute(ComputeRequest::CurateScreen(batch), &AtomicBool::new(false));
    run(screen_batch(0, 1, &[5], &[], &[1])).unwrap();
    let valid = screen_batch(1, 2, &[8, 23], &[], &[1]);
    let mut damaged = valid.clone();
    let fp = &mut damaged.added_reps[1].fingerprint;
    // Corrupt the Adler-32 footer and re-address the resulting compressed payload.
    damaged.blobs[(fp.data.offset + fp.data.len - 1) as usize] ^= 1;
    assert!(matches!(
        run(damaged.clone()),
        Err(ProtoError::Invalid("fingerprint blob digest mismatch"))
    ));
    refresh_digest(&mut damaged.added_reps[1].fingerprint, &damaged.blobs);

    let mut truncated = valid.clone();
    truncated.added_reps[1].fingerprint.data.len -= 1;
    refresh_digest(&mut truncated.added_reps[1].fingerprint, &truncated.blobs);

    let mut wrong_size = valid.clone();
    let fp = &mut wrong_size.added_reps[1].fingerprint;
    fp.security_count += 1;
    fp.expanded_len += 1;
    fp.verify_compressed_attachment(&wrong_size.blobs).unwrap();

    for batch in [damaged, truncated, wrong_size] {
        assert!(matches!(
            run(batch),
            Err(ProtoError::UnreadableFingerprint(23))
        ));
    }
    assert!(matches!(
        run(valid),
        Ok(ComputeResponse::CurationScreened(
            CurateScreenOutput::Screened { comparisons: 3, .. }
        ))
    ));
}

#[test]
fn unreadable_candidate_remains_invalid_even_if_its_id_is_also_in_history() {
    let mut batch = screen_batch(0, 1, &[23], &[], &[23]);
    *batch.blobs.last_mut().unwrap() ^= 1;
    refresh_digest(&mut batch.candidates[0].fingerprint, &batch.blobs);
    let err = screen_kernel()
        .execute(ComputeRequest::CurateScreen(batch), &AtomicBool::new(false))
        .unwrap_err();
    assert!(matches!(err, ProtoError::Invalid("compressed fingerprint")));
    assert_eq!(
        ComputeErrorWire::from(err).kind,
        ErrorKind::DeterministicInput
    );
}
