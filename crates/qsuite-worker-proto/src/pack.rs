use crate::{
    BlobAttachmentBuilder, FingerprintEncoding, ProtoError, WireCombineInputFactor,
    WireFactorSource, WireFingerprint,
};
use qsuite_factor_types::{FactorSourceSpec, FingerprintRecord};
use std::path::Path;

fn valid_zlib_header(bytes: &[u8]) -> bool {
    if bytes.len() < 6 {
        return false;
    }
    let cmf = bytes[0];
    let flg = bytes[1];
    (cmf & 0x0f) == 8
        && (cmf >> 4) <= 7
        && (flg & 0x20) == 0
        && ((u16::from(cmf) << 8 | u16::from(flg)) % 31 == 0)
}

/// Loads referenced model blobs from CAS `blobs_dir`, verifies SHA-256 digests,
/// deduplicates frame-tail attachments, and produces a unified `WireFactorSource`.
///
/// Must be called outside SQLite transactions.
pub fn pack_wire_factor_source(
    spec: FactorSourceSpec,
    blobs_dir: &Path,
    attachments: &mut BlobAttachmentBuilder,
) -> Result<WireFactorSource, ProtoError> {
    match spec {
        FactorSourceSpec::Expr { expr_toml, .. } => Ok(WireFactorSource::Expr { expr_toml }),
        FactorSourceSpec::Combine {
            model_kind,
            preprocess,
            sampling,
            signal_ema_halflife,
            winsor_clip_sigma,
            train_universe,
            train_benchmark,
            train_min_list_days,
            input_exprs,
            extra_exprs,
            ts_norm_window,
            ts_zscore_col_indices,
            model_blob_sha256,
            ..
        } => {
            let model_sha256 = model_blob_sha256.into_inner();
            let model_blob = attachments.attach_from_blobs_dir(blobs_dir, &model_sha256)?;
            let train_universe = train_universe.parse().map_err(|_| {
                ProtoError::Config(format!("invalid train_universe {train_universe:?}"))
            })?;
            let train_benchmark = train_benchmark.parse().map_err(|_| {
                ProtoError::Config(format!("invalid train_benchmark {train_benchmark:?}"))
            })?;
            Ok(WireFactorSource::Combine {
                model_kind,
                preprocess,
                sampling,
                signal_ema_halflife,
                winsor_clip_sigma,
                train_universe,
                train_benchmark,
                train_min_list_days,
                input_exprs,
                extra_exprs,
                ts_norm_window,
                ts_zscore_col_indices,
                model_sha256,
                model_blob,
            })
        }
        FactorSourceSpec::Gru {
            spec_hash,
            train_universe,
            train_benchmark,
            train_min_list_days,
            gru_config,
            extra_factors,
            model_blob_sha256,
            ..
        } => {
            let model_sha256 = model_blob_sha256.into_inner();
            let model_blob = attachments.attach_from_blobs_dir(blobs_dir, &model_sha256)?;
            let train_universe = train_universe.parse().map_err(|_| {
                ProtoError::Config(format!("invalid train_universe {train_universe:?}"))
            })?;
            let train_benchmark = train_benchmark.parse().map_err(|_| {
                ProtoError::Config(format!("invalid train_benchmark {train_benchmark:?}"))
            })?;
            let extra_factors = extra_factors
                .into_iter()
                .map(|f| WireCombineInputFactor {
                    id: f.id,
                    name: f.name,
                    expr_toml: f.expr_toml,
                })
                .collect();
            Ok(WireFactorSource::Gru {
                spec_hash,
                train_universe,
                train_benchmark,
                train_min_list_days,
                gru_config,
                extra_factors,
                model_sha256,
                model_blob,
            })
        }
    }
}

/// Loads a compressed zlib fingerprint blob from CAS `blobs_dir`, validates its
/// SHA-256 digest and zlib header WITHOUT decompressing, and attaches it to the
/// frame-tail `BlobAttachmentBuilder`.
///
/// Must be called outside SQLite transactions.
pub fn pack_wire_fingerprint(
    record: &FingerprintRecord,
    blobs_dir: &Path,
    attachments: &mut BlobAttachmentBuilder,
) -> Result<WireFingerprint, ProtoError> {
    let expanded_len = record
        .sample_days
        .checked_mul(record.security_count)
        .filter(|&n| n <= crate::MAX_MESSAGE_BYTES)
        .ok_or(ProtoError::Invalid("fingerprint dimensions"))?;
    let neutralize = record
        .neutralize
        .parse()
        .map_err(|_| ProtoError::Invalid("invalid fingerprint neutralize mode"))?;
    let blob_sha256 = record.blob_sha256.as_str().to_owned();
    let data = attachments.attach_from_blobs_dir(blobs_dir, &blob_sha256)?;
    let bytes = data.bytes(attachments.as_bytes())?;
    if !valid_zlib_header(bytes) {
        return Err(ProtoError::Invalid("invalid zlib fingerprint header"));
    }
    Ok(WireFingerprint {
        fp_config_hash: record.fp_config_hash.as_str().to_owned(),
        data_latest_date: record.data_latest_date.clone(),
        start_date: record.start_date.clone(),
        end_date: record.end_date.clone(),
        universe: record.universe.clone(),
        neutralize,
        sample_days: record.sample_days,
        security_count: record.security_count,
        coverage_ratio: record.coverage_ratio,
        encoding: FingerprintEncoding::Zlib,
        expanded_len,
        blob_sha256,
        data,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sha256_hex;
    use flate2::{Compression, write::ZlibEncoder};
    use qsuite_factor_types::{BlobSha256, FingerprintConfigHash};
    use std::io::Write;

    fn write_blob(dir: &Path, bytes: &[u8]) -> BlobSha256 {
        let sha = sha256_hex(bytes);
        let shard = dir.join(&sha[..2]);
        std::fs::create_dir_all(&shard).unwrap();
        std::fs::write(shard.join(&sha), bytes).unwrap();
        BlobSha256::new(sha).unwrap()
    }

    #[test]
    fn blob_attachment_builder_dedups_and_rejects_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let bytes = b"model-payload-1";
        let sha = write_blob(dir.path(), bytes);
        let mut b = BlobAttachmentBuilder::new();
        let r1 = b.attach_from_blobs_dir(dir.path(), sha.as_str()).unwrap();
        let r2 = b.attach_from_blobs_dir(dir.path(), sha.as_str()).unwrap();
        assert_eq!(r1, r2);
        assert_eq!(b.len(), bytes.len());
        assert!(b.attach_bytes(&"0".repeat(64), bytes).is_err());

        // Corrupt on-disk blob must fail verification on next builder.
        let path = dir.path().join(&sha.as_str()[..2]).join(sha.as_str());
        std::fs::write(path, b"corrupted").unwrap();
        let mut b2 = BlobAttachmentBuilder::new();
        assert!(b2.attach_from_blobs_dir(dir.path(), sha.as_str()).is_err());
    }

    #[test]
    fn pack_wire_factor_source_and_fingerprint_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let mut attachments = BlobAttachmentBuilder::new();

        // Expr source
        let expr = pack_wire_factor_source(
            FactorSourceSpec::Expr {
                factor_id: 1,
                expr_toml: "[steps]\noutput='close'".into(),
            },
            dir.path(),
            &mut attachments,
        )
        .unwrap();
        assert!(matches!(expr, WireFactorSource::Expr { .. }));
        assert!(attachments.is_empty());

        // Compressed fingerprint zero-decompression packing
        let raw = vec![10i8, -10, 20, -20];
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(&raw.iter().map(|&v| v as u8).collect::<Vec<_>>())
            .unwrap();
        let zbytes = enc.finish().unwrap();
        let sha = write_blob(dir.path(), &zbytes);
        let rec = FingerprintRecord {
            factor_id: 7,
            fp_config_hash: FingerprintConfigHash::new("fp_hash").unwrap(),
            data_latest_date: "2024-01-02".into(),
            start_date: "2024-01-01".into(),
            end_date: "2024-01-02".into(),
            universe: "all-stock".into(),
            neutralize: "none".into(),
            sample_days: 2,
            security_count: 2,
            coverage_ratio: 0.9,
            blob_sha256: sha,
        };
        let wire = pack_wire_fingerprint(&rec, dir.path(), &mut attachments).unwrap();
        assert_eq!(wire.encoding, FingerprintEncoding::Zlib);
        assert_eq!(wire.expanded_len, 4);
        assert_eq!(wire.unpack(attachments.as_bytes()).unwrap().data, raw);

        // Invalid zlib header must be rejected before returning WireFingerprint.
        let bad_bytes = b"not-zlib-at-all";
        let bad_sha = write_blob(dir.path(), bad_bytes);
        let bad_rec = FingerprintRecord {
            blob_sha256: bad_sha,
            ..rec.clone()
        };
        assert!(matches!(
            pack_wire_fingerprint(&bad_rec, dir.path(), &mut attachments),
            Err(ProtoError::Invalid("invalid zlib fingerprint header"))
        ));

        // Short blob fails header length guard (< 6 bytes).
        let short_sha = write_blob(dir.path(), b"abc");
        let short_rec = FingerprintRecord {
            blob_sha256: short_sha,
            ..rec
        };
        assert!(matches!(
            pack_wire_fingerprint(&short_rec, dir.path(), &mut attachments),
            Err(ProtoError::Invalid("invalid zlib fingerprint header"))
        ));

        // Builder capacity overflow returns TooLarge cleanly.
        let mut tiny = BlobAttachmentBuilder::with_max_bytes(4);
        let big = b"0123456789";
        let big_sha = write_blob(dir.path(), big);
        assert!(matches!(
            tiny.attach_bytes(big_sha.as_str(), big),
            Err(ProtoError::TooLarge)
        ));

        // Missing blob returns an error on Combine/GRU packing.
        let missing_sha = BlobSha256::new("f".repeat(64)).unwrap();
        let err = pack_wire_factor_source(
            FactorSourceSpec::Combine {
                factor_id: 2,
                model_kind: qsuite_factor_types::combine::CombineModelKind::Linear,
                preprocess: qsuite_factor_types::combine::FeaturePreprocess::None,
                sampling: Default::default(),
                signal_ema_halflife: None,
                winsor_clip_sigma: None,
                train_universe: "all-stock".into(),
                train_benchmark: "000300.SH".into(),
                train_min_list_days: 60,
                input_exprs: Vec::new(),
                extra_exprs: Vec::new(),
                ts_norm_window: None,
                ts_zscore_col_indices: Vec::new(),
                model_blob_sha256: missing_sha,
            },
            dir.path(),
            &mut attachments,
        );
        assert!(err.is_err());

        // Invalid train_universe / train_benchmark in Combine & Gru specs return ProtoError::Config.
        let dummy_sha = write_blob(dir.path(), b"dummy-model");
        let bad_univ = pack_wire_factor_source(
            FactorSourceSpec::Combine {
                factor_id: 3,
                model_kind: qsuite_factor_types::combine::CombineModelKind::Linear,
                preprocess: qsuite_factor_types::combine::FeaturePreprocess::None,
                sampling: Default::default(),
                signal_ema_halflife: None,
                winsor_clip_sigma: None,
                train_universe: "not-a-universe".into(),
                train_benchmark: "000300.SH".into(),
                train_min_list_days: 60,
                input_exprs: Vec::new(),
                extra_exprs: Vec::new(),
                ts_norm_window: None,
                ts_zscore_col_indices: Vec::new(),
                model_blob_sha256: dummy_sha.clone(),
            },
            dir.path(),
            &mut attachments,
        );
        assert!(matches!(bad_univ, Err(ProtoError::Config(_))));
        let bad_gru_bench = pack_wire_factor_source(
            FactorSourceSpec::Gru {
                factor_id: 4,
                spec_hash: "sh".into(),
                train_universe: "all-stock".into(),
                train_benchmark: "bad-bench".into(),
                train_min_list_days: 60,
                gru_config: qsuite_factor_types::gru::GruTrainConfig::default(),
                extra_factors: Vec::new(),
                model_blob_sha256: dummy_sha.clone(),
            },
            dir.path(),
            &mut attachments,
        );
        assert!(matches!(bad_gru_bench, Err(ProtoError::Config(_))));

        // Valid Combine & Gru packing attach model blobs and map extra_factors cleanly.
        let ok_combine = pack_wire_factor_source(
            FactorSourceSpec::Combine {
                factor_id: 5,
                model_kind: qsuite_factor_types::combine::CombineModelKind::Linear,
                preprocess: qsuite_factor_types::combine::FeaturePreprocess::None,
                sampling: Default::default(),
                signal_ema_halflife: None,
                winsor_clip_sigma: None,
                train_universe: "all-stock".into(),
                train_benchmark: "000300.SH".into(),
                train_min_list_days: 60,
                input_exprs: Vec::new(),
                extra_exprs: Vec::new(),
                ts_norm_window: None,
                ts_zscore_col_indices: Vec::new(),
                model_blob_sha256: dummy_sha.clone(),
            },
            dir.path(),
            &mut attachments,
        )
        .unwrap();
        assert!(matches!(ok_combine, WireFactorSource::Combine { .. }));
        let ok_gru = pack_wire_factor_source(
            FactorSourceSpec::Gru {
                factor_id: 6,
                spec_hash: "sh".into(),
                train_universe: "all-stock".into(),
                train_benchmark: "000300.SH".into(),
                train_min_list_days: 60,
                gru_config: qsuite_factor_types::gru::GruTrainConfig::default(),
                extra_factors: vec![qsuite_factor_types::FactorSourceExtraInput {
                    id: Some(11),
                    name: "ex".into(),
                    expr_toml: "[steps]\noutput='close'".into(),
                }],
                model_blob_sha256: dummy_sha.clone(),
            },
            dir.path(),
            &mut attachments,
        )
        .unwrap();
        assert!(matches!(
            ok_gru,
            WireFactorSource::Gru { extra_factors, .. } if extra_factors.len() == 1 && extra_factors[0].id == Some(11)
        ));

        // Bad train_benchmark on Combine & bad train_universe on Gru return Config errors.
        let bad_comb_bench = pack_wire_factor_source(
            FactorSourceSpec::Combine {
                factor_id: 7,
                model_kind: qsuite_factor_types::combine::CombineModelKind::Linear,
                preprocess: qsuite_factor_types::combine::FeaturePreprocess::None,
                sampling: Default::default(),
                signal_ema_halflife: None,
                winsor_clip_sigma: None,
                train_universe: "all-stock".into(),
                train_benchmark: "bad-bench".into(),
                train_min_list_days: 60,
                input_exprs: Vec::new(),
                extra_exprs: Vec::new(),
                ts_norm_window: None,
                ts_zscore_col_indices: Vec::new(),
                model_blob_sha256: dummy_sha.clone(),
            },
            dir.path(),
            &mut attachments,
        );
        assert!(matches!(bad_comb_bench, Err(ProtoError::Config(_))));
        let bad_gru_univ = pack_wire_factor_source(
            FactorSourceSpec::Gru {
                factor_id: 8,
                spec_hash: "sh".into(),
                train_universe: "bad-univ".into(),
                train_benchmark: "000300.SH".into(),
                train_min_list_days: 60,
                gru_config: qsuite_factor_types::gru::GruTrainConfig::default(),
                extra_factors: Vec::new(),
                model_blob_sha256: dummy_sha.clone(),
            },
            dir.path(),
            &mut attachments,
        );
        assert!(matches!(bad_gru_univ, Err(ProtoError::Config(_))));

        // Invalid neutralize in fingerprint packing & BlobAttachmentBuilder helpers.
        let bad_neut_rec = FingerprintRecord {
            neutralize: "not_a_mode".into(),
            blob_sha256: write_blob(dir.path(), &zbytes),
            ..short_rec
        };
        assert!(matches!(
            pack_wire_fingerprint(&bad_neut_rec, dir.path(), &mut attachments),
            Err(ProtoError::Invalid("invalid fingerprint neutralize mode"))
        ));
        let mut def_builder = BlobAttachmentBuilder::default();
        assert!(def_builder.is_empty());
        assert!(matches!(
            def_builder.attach_from_blobs_dir(dir.path(), "bad-hex"),
            Err(ProtoError::Invalid("invalid blob sha256"))
        ));
        assert!(
            def_builder
                .attach_from_blobs_dir(dir.path(), dummy_sha.as_str())
                .unwrap()
                .len
                > 0
        );
        assert!(def_builder.contains(dummy_sha.as_str()));
        def_builder.clear();
        assert!(def_builder.is_empty());
        assert!(!def_builder.contains(dummy_sha.as_str()));
    }
}
