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
    pack_wire_factor_source_depth(spec, blobs_dir, attachments, 0)
}

fn pack_wire_factor_source_depth(
    spec: FactorSourceSpec,
    blobs_dir: &Path,
    attachments: &mut BlobAttachmentBuilder,
    depth: usize,
) -> Result<WireFactorSource, ProtoError> {
    if depth > qsuite_factor_types::combine::MAX_COMBINE_DEPTH {
        return Err(ProtoError::Invalid(
            "meta-combine nesting depth exceeds MAX_COMBINE_DEPTH",
        ));
    }
    match spec {
        FactorSourceSpec::Expr { expr_toml, .. } => Ok(WireFactorSource::Expr { expr_toml }),
        FactorSourceSpec::Combine {
            model_kind,
            preprocess,
            sampling,
            signal_ema_halflife,
            post_neutralize,
            feature_neutralize,
            winsor_clip_sigma,
            train_universe,
            train_benchmark,
            train_min_list_days,
            input_exprs,
            extra_exprs,
            ts_norm_window,
            ts_zscore_col_indices,
            leg_sources,
            model_blob_sha256,
            ..
        } => {
            if preprocess == qsuite_factor_types::combine::FeaturePreprocess::TsZscore
                || [signal_ema_halflife, winsor_clip_sigma]
                    .into_iter()
                    .any(|v| v.is_some_and(|x| !x.is_finite() || x <= 0.0))
                || crate::invalid_feature(feature_neutralize.as_ref(), &train_universe)
                || post_neutralize
                    .as_ref()
                    .is_some_and(|p| p.validate_for_universe(&train_universe).is_err())
            {
                return Err(ProtoError::Invalid("invalid combine projection"));
            }
            let packed_legs = if leg_sources.is_empty() {
                Vec::new()
            } else {
                if depth + 1 > qsuite_factor_types::combine::MAX_COMBINE_DEPTH {
                    return Err(ProtoError::Invalid(
                        "meta-combine nesting depth exceeds MAX_COMBINE_DEPTH",
                    ));
                }
                leg_sources
                    .into_iter()
                    .map(|leg| {
                        pack_wire_factor_source_depth(leg, blobs_dir, attachments, depth + 1)
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            let model_sha256 = model_blob_sha256.into_inner();
            let model_blob = attachments.attach_from_blobs_dir(blobs_dir, &model_sha256)?;
            Ok(WireFactorSource::Combine {
                model_kind,
                preprocess,
                sampling,
                signal_ema_halflife,
                post_neutralize,
                feature_neutralize,
                winsor_clip_sigma,
                train_universe,
                train_benchmark,
                train_min_list_days,
                input_exprs,
                extra_exprs,
                ts_norm_window,
                ts_zscore_col_indices,
                leg_sources: packed_legs,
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
            if crate::invalid_feature(gru_config.feature_neutralize.as_ref(), &train_universe) {
                return Err(ProtoError::Invalid("invalid GRU feature_neutralize"));
            }
            let model_sha256 = model_blob_sha256.into_inner();
            let model_blob = attachments.attach_from_blobs_dir(blobs_dir, &model_sha256)?;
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
    let neutralize = record.neutralize;
    let blob_sha256 = record.blob_sha256.as_str().to_owned();
    let data = attachments.attach_from_blobs_dir(blobs_dir, &blob_sha256)?;
    let bytes = data.bytes(attachments.as_bytes())?;
    if !valid_zlib_header(bytes) {
        return Err(ProtoError::Invalid("invalid zlib fingerprint header"));
    }
    Ok(WireFingerprint {
        fp_config_hash: record.fp_config_hash.as_str().to_owned(),
        data_latest_date: record.data_latest_date.to_string(),
        start_date: record.start_date.to_string(),
        end_date: record.end_date.to_string(),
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
            data_latest_date: "2024-01-02".parse().unwrap(),
            start_date: "2024-01-01".parse().unwrap(),
            end_date: "2024-01-02".parse().unwrap(),
            universe: "all-stock".into(),
            neutralize: qsuite_factor_types::eval::NeutralizeMode::None,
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
                post_neutralize: None,
                feature_neutralize: None,
                winsor_clip_sigma: None,
                train_universe: qsuite_factor_types::eval::UniverseSpec::AllStock,
                train_benchmark: "000300.SH".parse().unwrap(),
                train_min_list_days: 60,
                input_exprs: Vec::new(),
                extra_exprs: Vec::new(),
                ts_norm_window: None,
                ts_zscore_col_indices: Vec::new(),
                leg_sources: Vec::new(),
                model_blob_sha256: missing_sha,
            },
            dir.path(),
            &mut attachments,
        );
        assert!(err.is_err());

        let dummy_sha = write_blob(dir.path(), b"dummy-model");

        // Valid Combine & Gru packing attach model blobs and map extra_factors cleanly.
        let ok_combine = pack_wire_factor_source(
            FactorSourceSpec::Combine {
                factor_id: 5,
                model_kind: qsuite_factor_types::combine::CombineModelKind::Linear,
                preprocess: qsuite_factor_types::combine::FeaturePreprocess::None,
                sampling: Default::default(),
                signal_ema_halflife: None,
                post_neutralize: None,
                feature_neutralize: None,
                winsor_clip_sigma: None,
                train_universe: qsuite_factor_types::eval::UniverseSpec::AllStock,
                train_benchmark: "000300.SH".parse().unwrap(),
                train_min_list_days: 60,
                input_exprs: Vec::new(),
                extra_exprs: Vec::new(),
                ts_norm_window: None,
                ts_zscore_col_indices: Vec::new(),
                leg_sources: Vec::new(),
                model_blob_sha256: dummy_sha.clone(),
            },
            dir.path(),
            &mut attachments,
        )
        .unwrap();
        assert!(matches!(ok_combine, WireFactorSource::Combine { .. }));

        // Invalid post_neutralize must be rejected before reading/attaching blobs.
        for bad_pn in [
            qsuite_factor_types::combine::PostNeutralizeConfig {
                style: qsuite_factor_types::combine::PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength: 0.0,
                controls: qsuite_factor_types::combine::PostNeutralizeControls::SectorSize,
            },
            qsuite_factor_types::combine::PostNeutralizeConfig {
                style: qsuite_factor_types::combine::PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength: -0.1,
                controls: qsuite_factor_types::combine::PostNeutralizeControls::SectorSize,
            },
            qsuite_factor_types::combine::PostNeutralizeConfig {
                style: qsuite_factor_types::combine::PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength: 1.1,
                controls: qsuite_factor_types::combine::PostNeutralizeControls::SectorSize,
            },
            qsuite_factor_types::combine::PostNeutralizeConfig {
                style: qsuite_factor_types::combine::PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength: f64::NAN,
                controls: qsuite_factor_types::combine::PostNeutralizeControls::SectorSize,
            },
            qsuite_factor_types::combine::PostNeutralizeConfig {
                style: qsuite_factor_types::combine::PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength: f64::INFINITY,
                controls: qsuite_factor_types::combine::PostNeutralizeControls::SectorSize,
            },
            qsuite_factor_types::combine::PostNeutralizeConfig {
                style: qsuite_factor_types::combine::PostNeutralizeStyle::Vol,
                lookback_days: 4,
                strength: 0.5,
                controls: qsuite_factor_types::combine::PostNeutralizeControls::SectorSize,
            },
            qsuite_factor_types::combine::PostNeutralizeConfig {
                style: qsuite_factor_types::combine::PostNeutralizeStyle::Vol,
                lookback_days: 251,
                strength: 0.5,
                controls: qsuite_factor_types::combine::PostNeutralizeControls::SectorSize,
            },
        ] {
            let err = pack_wire_factor_source(
                FactorSourceSpec::Combine {
                    factor_id: 5,
                    model_kind: qsuite_factor_types::combine::CombineModelKind::Linear,
                    preprocess: qsuite_factor_types::combine::FeaturePreprocess::None,
                    sampling: Default::default(),
                    signal_ema_halflife: None,
                    feature_neutralize: None,
                    post_neutralize: Some(bad_pn),
                    winsor_clip_sigma: None,
                    train_universe: qsuite_factor_types::eval::UniverseSpec::AllStock,
                    train_benchmark: "000300.SH".parse().unwrap(),
                    train_min_list_days: 60,
                    input_exprs: Vec::new(),
                    extra_exprs: Vec::new(),
                    ts_norm_window: None,
                    ts_zscore_col_indices: Vec::new(),
                    leg_sources: Vec::new(),
                    model_blob_sha256: dummy_sha.clone(),
                },
                dir.path(),
                &mut attachments,
            );
            assert!(matches!(
                err,
                Err(ProtoError::Invalid("invalid combine projection"))
            ));
        }
        let ok_gru = pack_wire_factor_source(
            FactorSourceSpec::Gru {
                factor_id: 6,
                spec_hash: "sh".into(),
                train_universe: qsuite_factor_types::eval::UniverseSpec::AllStock,
                train_benchmark: "000300.SH".parse().unwrap(),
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

        // BlobAttachmentBuilder helpers.
        let _ = (short_rec, zbytes);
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
