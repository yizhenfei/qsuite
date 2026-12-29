use crate::ProtoError;
use qsuite_eval::{FactorFingerprint, NeutralizeMode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::{Read, Write};
pub const MAX_MESSAGE_BYTES: usize = 128 * 1024 * 1024;
const HEADER: &[u8] = b"QSW1\x01";
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BlobRef {
    pub offset: u32,
    pub len: u32,
}
impl BlobRef {
    pub fn bytes(self, blobs: &[u8]) -> Result<&[u8], ProtoError> {
        let end = (self.offset as usize)
            .checked_add(self.len as usize)
            .ok_or(ProtoError::Invalid("blob range overflow"))?;
        blobs
            .get(self.offset as usize..end)
            .ok_or(ProtoError::Invalid("blob range"))
    }
}
pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}
pub fn verify_blob_sha256(bytes: &[u8], expected: &str) -> Result<(), ProtoError> {
    if expected.len() != 64 || !expected.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ProtoError::Invalid("invalid blob sha256"));
    }
    if !sha256_hex(bytes).eq_ignore_ascii_case(expected) {
        return Err(ProtoError::Invalid("blob sha256 mismatch"));
    }
    Ok(())
}
pub fn attach_dedup_blob(
    blobs: &mut Vec<u8>,
    index: &mut std::collections::HashMap<String, BlobRef>,
    sha256: &str,
    bytes: &[u8],
) -> Result<BlobRef, ProtoError> {
    let key = sha256.to_ascii_lowercase();
    if let Some(&existing) = index.get(&key) {
        if existing.bytes(blobs)? != bytes {
            return Err(ProtoError::Invalid("inconsistent duplicate attachment"));
        }
        return Ok(existing);
    }
    let next_len = blobs
        .len()
        .checked_add(bytes.len())
        .ok_or(ProtoError::TooLarge)?;
    if next_len > MAX_MESSAGE_BYTES {
        return Err(ProtoError::TooLarge);
    }
    let offset = u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?;
    let len = u32::try_from(bytes.len()).map_err(|_| ProtoError::TooLarge)?;
    blobs.extend_from_slice(bytes);
    let r = BlobRef { offset, len };
    index.insert(key, r);
    Ok(r)
}

/// Deduplicating builder for frame-tail binary blob attachments.
///
/// Validates SHA-256 digests and enforces a maximum total attachment byte budget
/// without pulling `qsuite-storage` or SQLite into `qsuite-worker-proto`.
#[derive(Debug, Clone)]
pub struct BlobAttachmentBuilder {
    blobs: Vec<u8>,
    index: std::collections::HashMap<String, BlobRef>,
    max_bytes: usize,
}

impl Default for BlobAttachmentBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl BlobAttachmentBuilder {
    pub fn new() -> Self {
        Self {
            blobs: Vec::new(),
            index: std::collections::HashMap::new(),
            max_bytes: MAX_MESSAGE_BYTES,
        }
    }

    pub fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            blobs: Vec::new(),
            index: std::collections::HashMap::new(),
            max_bytes,
        }
    }

    pub fn from_prefix(prefix: Vec<u8>) -> Result<Self, ProtoError> {
        if prefix.len() > MAX_MESSAGE_BYTES {
            return Err(ProtoError::TooLarge);
        }
        Ok(Self {
            blobs: prefix,
            index: std::collections::HashMap::new(),
            max_bytes: MAX_MESSAGE_BYTES,
        })
    }

    pub fn len(&self) -> usize {
        self.blobs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.blobs.is_empty()
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.blobs
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.blobs
    }

    pub fn clear(&mut self) {
        self.blobs.clear();
        self.index.clear();
    }

    pub fn contains(&self, sha256: &str) -> bool {
        self.index.contains_key(&sha256.to_ascii_lowercase())
    }

    pub fn attach_bytes(
        &mut self,
        expected_sha256: &str,
        bytes: &[u8],
    ) -> Result<BlobRef, ProtoError> {
        let key = expected_sha256.to_ascii_lowercase();
        if let Some(&existing) = self.index.get(&key) {
            if existing.bytes(&self.blobs)? != bytes {
                return Err(ProtoError::Invalid("inconsistent duplicate attachment"));
            }
            return Ok(existing);
        }
        verify_blob_sha256(bytes, &key)?;
        let next_len = self
            .blobs
            .len()
            .checked_add(bytes.len())
            .ok_or(ProtoError::TooLarge)?;
        if next_len > self.max_bytes || next_len > MAX_MESSAGE_BYTES {
            return Err(ProtoError::TooLarge);
        }
        let offset = u32::try_from(self.blobs.len()).map_err(|_| ProtoError::TooLarge)?;
        let len = u32::try_from(bytes.len()).map_err(|_| ProtoError::TooLarge)?;
        self.blobs.extend_from_slice(bytes);
        let r = BlobRef { offset, len };
        self.index.insert(key, r);
        Ok(r)
    }

    pub fn attach_from_blobs_dir(
        &mut self,
        blobs_dir: &std::path::Path,
        expected_sha256: &str,
    ) -> Result<BlobRef, ProtoError> {
        let key = expected_sha256.to_ascii_lowercase();
        if let Some(&existing) = self.index.get(&key) {
            return Ok(existing);
        }
        if key.len() != 64 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ProtoError::Invalid("invalid blob sha256"));
        }
        let path = blobs_dir.join(&key[..2]).join(&key);
        let bytes = std::fs::read(&path)?;
        self.attach_bytes(&key, &bytes)
    }
}
pub fn encode_frame<T: Serialize>(msg: &T, blobs: &[&[u8]]) -> Result<Vec<u8>, ProtoError> {
    let json = serde_json::to_vec(msg)?;
    let size = blobs.iter().fold(json.len().saturating_add(4), |n, b| {
        n.saturating_add(b.len())
    });
    if size > MAX_MESSAGE_BYTES {
        return Err(ProtoError::TooLarge);
    }
    let mut z = zstd::Encoder::new(HEADER.to_vec(), 1)?;
    z.include_checksum(true)?;
    z.write_all(&(json.len() as u32).to_le_bytes())?;
    z.write_all(&json)?;
    for blob in blobs {
        z.write_all(blob)?;
    }
    Ok(z.finish()?)
}
pub fn decode_frame<T: DeserializeOwned>(frame: &[u8]) -> Result<(T, Vec<u8>), ProtoError> {
    decode_limited(frame, MAX_MESSAGE_BYTES)
}
fn decode_limited<T: DeserializeOwned>(
    frame: &[u8],
    limit: usize,
) -> Result<(T, Vec<u8>), ProtoError> {
    let body = frame
        .strip_prefix(HEADER)
        .ok_or(ProtoError::Invalid("magic/version"))?;
    let mut z = zstd::Decoder::with_buffer(body)?.single_frame();
    z.window_log_max(27)?;
    let mut bytes = Vec::new();
    z.by_ref().take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(ProtoError::TooLarge);
    }
    if !z.finish().is_empty() {
        return Err(ProtoError::Invalid("trailing data"));
    }
    let (len, rest) = bytes
        .split_first_chunk::<4>()
        .ok_or(ProtoError::Invalid("missing length"))?;
    let (json, raw) = rest
        .split_at_checked(u32::from_le_bytes(*len) as usize)
        .ok_or(ProtoError::Invalid("json length"))?;
    let msg = serde_json::from_slice(json)?;
    let start = bytes.len() - raw.len();
    bytes.drain(..start);
    Ok((msg, bytes))
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FingerprintEncoding {
    #[default]
    Raw,
    Zlib,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireFingerprint {
    pub fp_config_hash: String,
    pub data_latest_date: String,
    pub start_date: String,
    pub end_date: String,
    pub universe: String,
    pub neutralize: NeutralizeMode,
    pub sample_days: usize,
    pub security_count: usize,
    pub coverage_ratio: f64,
    #[serde(default)]
    pub encoding: FingerprintEncoding,
    #[serde(default)]
    pub expanded_len: usize,
    #[serde(default)]
    pub blob_sha256: String,
    pub data: BlobRef,
}

fn sha256_hex_slice(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

fn valid_zlib_header(bytes: &[u8]) -> bool {
    if bytes.len() < 6 {
        return false;
    }
    let cmf = bytes[0];
    let flg = bytes[1];
    // RFC 1950: compression method 8 (deflate), CINFO <= 7, (CMF*256 + FLG) % 31 == 0, no preset dict.
    (cmf & 0x0f) == 8
        && (cmf >> 4) <= 7
        && (flg & 0x20) == 0
        && ((u16::from(cmf) << 8 | u16::from(flg)) % 31 == 0)
}

impl WireFingerprint {
    pub fn attach(fp: FactorFingerprint, blobs: &mut Vec<u8>) -> Result<Self, ProtoError> {
        use flate2::{Compression, Decompress, FlushDecompress, Status, write::ZlibEncoder};
        let expected = fp
            .security_count
            .checked_mul(fp.sample_days)
            .filter(|&n| n == fp.data.len() && n <= MAX_MESSAGE_BYTES)
            .ok_or(ProtoError::Invalid("fingerprint dimensions"))?;
        let raw_bytes: Vec<u8> = fp.data.into_iter().map(|v| v as u8).collect();
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&raw_bytes)?;
        let compressed = encoder.finish()?;
        // Worker self-verification before producing wire attachment.
        let mut decoder = Decompress::new(true);
        let mut check = Vec::with_capacity(expected.saturating_add(1));
        let status = decoder
            .decompress_vec(&compressed, &mut check, FlushDecompress::Finish)
            .map_err(|_| ProtoError::Invalid("compressed fingerprint"))?;
        if status != Status::StreamEnd
            || decoder.total_in() != compressed.len() as u64
            || check.len() != expected
        {
            return Err(ProtoError::Invalid("compressed fingerprint length"));
        }
        let end = blobs.len().saturating_add(compressed.len());
        if end > MAX_MESSAGE_BYTES {
            return Err(ProtoError::TooLarge);
        }
        let blob_sha256 = sha256_hex_slice(&compressed);
        let data = BlobRef {
            offset: u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?,
            len: u32::try_from(compressed.len()).map_err(|_| ProtoError::TooLarge)?,
        };
        blobs.extend_from_slice(&compressed);
        Ok(Self {
            fp_config_hash: fp.fp_config_hash.into_inner(),
            data_latest_date: fp.data_latest_date.to_string(),
            start_date: fp.start_date.to_string(),
            end_date: fp.end_date.to_string(),
            universe: fp.universe,
            neutralize: fp.neutralize,
            sample_days: fp.sample_days,
            security_count: fp.security_count,
            coverage_ratio: fp.coverage_ratio,
            encoding: FingerprintEncoding::Zlib,
            expanded_len: expected,
            blob_sha256,
            data,
        })
    }

    pub fn expanded_len(&self) -> Result<usize, ProtoError> {
        self.security_count
            .checked_mul(self.sample_days)
            .filter(|&n| n <= MAX_MESSAGE_BYTES)
            .ok_or(ProtoError::Invalid("fingerprint dimensions"))
    }

    /// Control-plane fast structural & digest verification without decompressing.
    pub fn verify_compressed_attachment<'a>(
        &self,
        blobs: &'a [u8],
    ) -> Result<&'a [u8], ProtoError> {
        if self.encoding != FingerprintEncoding::Zlib {
            return Err(ProtoError::Invalid("fingerprint encoding must be zlib"));
        }
        let expected = self.expanded_len()?;
        if self.expanded_len != expected {
            return Err(ProtoError::Invalid("fingerprint expanded length mismatch"));
        }
        let bytes = self.data.bytes(blobs)?;
        if !valid_zlib_header(bytes) {
            return Err(ProtoError::Invalid("invalid zlib fingerprint header"));
        }
        if self.blob_sha256.len() != 64
            || !sha256_hex_slice(bytes).eq_ignore_ascii_case(&self.blob_sha256)
        {
            return Err(ProtoError::Invalid("fingerprint blob digest mismatch"));
        }
        Ok(bytes)
    }

    /// Full bounded Zlib stream verification (for workers checking external/untrusted inputs).
    pub fn verify_zlib_stream(&self, blobs: &[u8]) -> Result<(), ProtoError> {
        use flate2::{Decompress, FlushDecompress, Status};
        let bytes = self.verify_compressed_attachment(blobs)?;
        let expected = self.expanded_len()?;
        let mut decoder = Decompress::new(true);
        let mut out = Vec::with_capacity(expected.saturating_add(1));
        let status = decoder
            .decompress_vec(bytes, &mut out, FlushDecompress::Finish)
            .map_err(|_| ProtoError::Invalid("compressed fingerprint"))?;
        if status != Status::StreamEnd
            || decoder.total_in() != bytes.len() as u64
            || out.len() != expected
        {
            return Err(ProtoError::Invalid("compressed fingerprint length"));
        }
        Ok(())
    }

    /// Attaches an already-compressed and verified Zlib fingerprint with zero recompression.
    pub fn attach_compressed(
        fp: &qsuite_factor_types::eval::CompressedFingerprint,
        blobs: &mut Vec<u8>,
    ) -> Result<Self, ProtoError> {
        let expected = fp
            .security_count
            .checked_mul(fp.sample_days)
            .filter(|&n| n == fp.expanded_len && n <= MAX_MESSAGE_BYTES)
            .ok_or(ProtoError::Invalid("fingerprint dimensions"))?;
        if !valid_zlib_header(&fp.blob_bytes) {
            return Err(ProtoError::Invalid("invalid zlib fingerprint header"));
        }
        if fp.blob_sha256.as_str().len() != 64
            || !sha256_hex_slice(&fp.blob_bytes).eq_ignore_ascii_case(fp.blob_sha256.as_str())
        {
            return Err(ProtoError::Invalid("fingerprint blob digest mismatch"));
        }
        let end = blobs.len().saturating_add(fp.blob_bytes.len());
        if end > MAX_MESSAGE_BYTES {
            return Err(ProtoError::TooLarge);
        }
        let data = BlobRef {
            offset: u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?,
            len: u32::try_from(fp.blob_bytes.len()).map_err(|_| ProtoError::TooLarge)?,
        };
        blobs.extend_from_slice(&fp.blob_bytes);
        Ok(Self {
            fp_config_hash: fp.fp_config_hash.as_str().to_owned(),
            data_latest_date: fp.data_latest_date.to_string(),
            start_date: fp.start_date.to_string(),
            end_date: fp.end_date.to_string(),
            universe: fp.universe.clone(),
            neutralize: fp.neutralize,
            sample_days: fp.sample_days,
            security_count: fp.security_count,
            coverage_ratio: fp.coverage_ratio,
            encoding: FingerprintEncoding::Zlib,
            expanded_len: expected,
            blob_sha256: fp.blob_sha256.as_str().to_owned(),
            data,
        })
    }

    /// Converts a wire-verified Zlib attachment into `CompressedFingerprint` without decompressing.
    pub fn to_compressed(
        self,
        blobs: &[u8],
    ) -> Result<qsuite_factor_types::eval::CompressedFingerprint, ProtoError> {
        let bytes = self.verify_compressed_attachment(blobs)?.to_vec();
        let date = |s: String| s.parse().map_err(|_| ProtoError::Invalid("date"));
        Ok(qsuite_factor_types::eval::CompressedFingerprint {
            fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new(self.fp_config_hash)
                .map_err(|_| ProtoError::Invalid("fp_config_hash"))?,
            data_latest_date: date(self.data_latest_date)?,
            start_date: date(self.start_date)?,
            end_date: date(self.end_date)?,
            universe: self.universe,
            neutralize: self.neutralize,
            sample_days: self.sample_days,
            security_count: self.security_count,
            coverage_ratio: self.coverage_ratio,
            expanded_len: self.expanded_len,
            blob_sha256: qsuite_factor_types::BlobSha256::new(self.blob_sha256)
                .map_err(|_| ProtoError::Invalid("blob_sha256"))?,
            blob_bytes: bytes,
        })
    }

    pub fn unpack(self, blobs: &[u8]) -> Result<FactorFingerprint, ProtoError> {
        self.unpack_with_rep_id(blobs, None)
    }

    pub(crate) fn unpack_with_rep_id(
        self,
        blobs: &[u8],
        rep_id: Option<i64>,
    ) -> Result<FactorFingerprint, ProtoError> {
        let raw = self.data.bytes(blobs)?;
        let expected = self.expanded_len()?;
        let mut expanded;
        let data = match self.encoding {
            FingerprintEncoding::Raw if expected == raw.len() => raw,
            FingerprintEncoding::Raw => return Err(ProtoError::Invalid("fingerprint dimensions")),
            FingerprintEncoding::Zlib => {
                if !self.blob_sha256.is_empty()
                    && !sha256_hex_slice(raw).eq_ignore_ascii_case(&self.blob_sha256)
                {
                    return Err(ProtoError::Invalid("fingerprint blob digest mismatch"));
                }
                if self.expanded_len != 0 && self.expanded_len != expected {
                    return Err(ProtoError::Invalid("fingerprint expanded length mismatch"));
                }
                // Only a failed decode of a stored representative triggers a targeted rebuild.
                // Attachment and metadata errors still indicate an invalid request.
                let decode_error = |reason| {
                    rep_id.map_or(
                        ProtoError::Invalid(reason),
                        ProtoError::UnreadableFingerprint,
                    )
                };
                use flate2::{Decompress, FlushDecompress, Status};
                let mut decoder = Decompress::new(true);
                expanded = Vec::with_capacity(expected.saturating_add(1));
                let status = decoder
                    .decompress_vec(raw, &mut expanded, FlushDecompress::Finish)
                    .map_err(|_| decode_error("compressed fingerprint"))?;
                if status != Status::StreamEnd || decoder.total_in() != raw.len() as u64 {
                    return Err(decode_error("compressed fingerprint length"));
                }
                if expected != expanded.len() {
                    return Err(decode_error("fingerprint dimensions"));
                }
                expanded.as_slice()
            }
        };
        let date = |s: String| s.parse().map_err(|_| ProtoError::Invalid("date"));
        Ok(FactorFingerprint {
            fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new(self.fp_config_hash)
                .map_err(|_| ProtoError::Invalid("fp_config_hash"))?,
            data_latest_date: date(self.data_latest_date)?,
            start_date: date(self.start_date)?,
            end_date: date(self.end_date)?,
            universe: self.universe,
            neutralize: self.neutralize,
            sample_days: self.sample_days,
            security_count: self.security_count,
            coverage_ratio: self.coverage_ratio,
            data: data.iter().map(|&v| v as i8).collect(),
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn binary_fingerprints() {
        let mut raw = vec![];
        let date = "2024-01-02".parse().unwrap();
        let fps = [vec![-128, -1, 0, 127], vec![], vec![1, 2]];
        let wires = fps
            .iter()
            .map(|v| {
                WireFingerprint::attach(
                    FactorFingerprint {
                        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("a")
                            .unwrap(),
                        data_latest_date: date,
                        start_date: date,
                        end_date: date,
                        universe: "all-stock".into(),
                        neutralize: NeutralizeMode::None,
                        sample_days: 1,
                        security_count: v.len(),
                        coverage_ratio: 0.9981234567891234,
                        data: v.clone(),
                    },
                    &mut raw,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let frame = encode_frame(
            &wires,
            &[
                &raw[..wires[0].data.len as usize],
                &raw[wires[0].data.len as usize
                    ..wires[0].data.len as usize + wires[1].data.len as usize],
                &raw[wires[0].data.len as usize + wires[1].data.len as usize..],
            ],
        )
        .unwrap();
        let (wires, raw) = decode_frame::<Vec<WireFingerprint>>(&frame).unwrap();
        assert!(
            wires
                .iter()
                .all(|w| w.encoding == FingerprintEncoding::Zlib)
        );
        assert!(
            wires
                .iter()
                .all(|w| w.verify_compressed_attachment(&raw).is_ok())
        );
        assert!(wires.iter().all(|w| w.verify_zlib_stream(&raw).is_ok()));
        let mut wire = wires[0].clone();
        assert_eq!(wire.clone().unpack(&raw).unwrap().data, fps[0]);
        assert_eq!(
            wire.clone().to_compressed(&raw).unwrap().blob_bytes,
            wire.verify_compressed_attachment(&raw).unwrap()
        );
        for size in [0, 3, 5, usize::MAX] {
            let mut bad = wire.clone();
            bad.security_count = size;
            assert!(bad.verify_compressed_attachment(&raw).is_err());
            assert!(bad.unpack(&raw).is_err());
        }
        let mut bad_digest = wire.clone();
        bad_digest.blob_sha256 = "0".repeat(64);
        assert!(bad_digest.verify_compressed_attachment(&raw).is_err());
        let mut truncated = raw.clone();
        wire.data.len -= 1;
        assert!(
            wire.clone()
                .verify_compressed_attachment(&truncated)
                .is_err()
        );
        assert!(wire.clone().unpack(&truncated).is_err());
        wire.data.len += 2;
        truncated.push(0);
        assert!(wire.verify_zlib_stream(&truncated).is_err());
        for (w, v) in wires.into_iter().zip(fps) {
            let fp = w.unpack(&raw).unwrap();
            assert_eq!(fp.data, v);
            assert_eq!(fp.coverage_ratio.to_bits(), 0.9981234567891234f64.to_bits());
        }
        assert!(
            BlobRef {
                offset: u32::MAX,
                len: 1
            }
            .bytes(&raw)
            .is_err()
        );
    }
    #[test]
    fn corrupt_and_bounded() {
        let mut f = encode_frame(&(), &[&[0; 1024]]).unwrap();
        assert!(matches!(
            decode_limited::<()>(&f, 1024),
            Err(ProtoError::TooLarge)
        ));
        assert!(decode_frame::<()>(&f[..f.len() - 1]).is_err());
        *f.last_mut().unwrap() ^= 1;
        assert!(decode_frame::<()>(&f).is_err());
        f[0] = 0;
        assert!(matches!(
            decode_frame::<()>(&f),
            Err(ProtoError::Invalid(_))
        ));
    }

    #[test]
    fn blob_attachment_builder_from_prefix_offsets_and_bounds() {
        let prefix = b"fake-plugin-so-prefix".to_vec();
        let mut b = BlobAttachmentBuilder::from_prefix(prefix.clone()).unwrap();
        assert_eq!(b.len(), prefix.len());
        assert!(!b.is_empty());
        assert_eq!(b.as_bytes(), prefix.as_slice());

        let m1 = b"model-blob-one";
        let sha1 = sha256_hex(m1);
        let r1 = b.attach_bytes(&sha1, m1).unwrap();
        assert_eq!(
            r1,
            BlobRef {
                offset: prefix.len() as u32,
                len: m1.len() as u32,
            }
        );
        assert_eq!(r1.bytes(b.as_bytes()).unwrap(), m1);
        assert!(verify_blob_sha256(r1.bytes(b.as_bytes()).unwrap(), &sha1).is_ok());

        let r1_dup = b.attach_bytes(&sha1, m1).unwrap();
        assert_eq!(r1_dup, r1);
        assert_eq!(b.len(), prefix.len() + m1.len());

        let m2 = b"model-blob-two-longer";
        let sha2 = sha256_hex(m2);
        let r2 = b.attach_bytes(&sha2, m2).unwrap();
        assert_eq!(
            r2,
            BlobRef {
                offset: (prefix.len() + m1.len()) as u32,
                len: m2.len() as u32,
            }
        );
        assert_eq!(r2.bytes(b.as_bytes()).unwrap(), m2);
        assert!(verify_blob_sha256(r2.bytes(b.as_bytes()).unwrap(), &sha2).is_ok());

        let raw = b.into_bytes();
        assert_eq!(&raw[..prefix.len()], prefix.as_slice());
        assert_eq!(r1.bytes(&raw).unwrap(), m1);
        assert_eq!(r2.bytes(&raw).unwrap(), m2);

        assert!(matches!(
            BlobAttachmentBuilder::from_prefix(vec![0u8; MAX_MESSAGE_BYTES + 1]),
            Err(ProtoError::TooLarge)
        ));
        let mut full = BlobAttachmentBuilder::from_prefix(vec![0u8; MAX_MESSAGE_BYTES]).unwrap();
        assert!(matches!(
            full.attach_bytes(&sha256_hex(b"x"), b"x"),
            Err(ProtoError::TooLarge)
        ));
    }
}
