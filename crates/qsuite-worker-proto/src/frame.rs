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
    pub data: BlobRef,
}
impl WireFingerprint {
    pub fn attach(fp: FactorFingerprint, blobs: &mut Vec<u8>) -> Result<Self, ProtoError> {
        let end = blobs.len().saturating_add(fp.data.len());
        if end > MAX_MESSAGE_BYTES {
            return Err(ProtoError::TooLarge);
        }
        let data = BlobRef {
            offset: blobs.len() as u32,
            len: fp.data.len() as u32,
        };
        blobs.extend(fp.data.into_iter().map(|v| v as u8));
        Ok(Self {
            fp_config_hash: fp.fp_config_hash,
            data_latest_date: fp.data_latest_date.to_string(),
            start_date: fp.start_date.to_string(),
            end_date: fp.end_date.to_string(),
            universe: fp.universe,
            neutralize: fp.neutralize,
            sample_days: fp.sample_days,
            security_count: fp.security_count,
            coverage_ratio: fp.coverage_ratio,
            encoding: FingerprintEncoding::Raw,
            data,
        })
    }
    pub fn expanded_len(&self) -> Result<usize, ProtoError> {
        self.security_count
            .checked_mul(self.sample_days)
            .filter(|&n| n <= MAX_MESSAGE_BYTES)
            .ok_or(ProtoError::Invalid("fingerprint dimensions"))
    }
    pub fn unpack(self, blobs: &[u8]) -> Result<FactorFingerprint, ProtoError> {
        let raw = self.data.bytes(blobs)?;
        let expected = self.expanded_len()?;
        let mut expanded;
        let data = match self.encoding {
            FingerprintEncoding::Raw => raw,
            FingerprintEncoding::Zlib => {
                use flate2::{Decompress, FlushDecompress, Status};
                let mut decoder = Decompress::new(true);
                expanded = Vec::with_capacity(expected + 1);
                let status = decoder
                    .decompress_vec(raw, &mut expanded, FlushDecompress::Finish)
                    .map_err(|_| ProtoError::Invalid("compressed fingerprint"))?;
                if status != Status::StreamEnd || decoder.total_in() != raw.len() as u64 {
                    return Err(ProtoError::Invalid("compressed fingerprint length"));
                }
                expanded.as_slice()
            }
        };
        if expected != data.len() {
            return Err(ProtoError::Invalid("fingerprint dimensions"));
        }
        let date = |s: String| s.parse().map_err(|_| ProtoError::Invalid("date"));
        Ok(FactorFingerprint {
            fp_config_hash: self.fp_config_hash,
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
                        fp_config_hash: "a".into(),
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
        let frame = encode_frame(&wires, &[&raw[..4], &[], &raw[4..]]).unwrap();
        let (wires, raw) = decode_frame::<Vec<WireFingerprint>>(&frame).unwrap();
        assert_eq!(raw, [128, 255, 0, 127, 1, 2]);
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        z.write_all(&raw[..4]).unwrap();
        let mut compressed = z.finish().unwrap();
        let mut wire = wires[0].clone();
        wire.encoding = FingerprintEncoding::Zlib;
        wire.data.len = compressed.len() as u32;
        assert_eq!(wire.clone().unpack(&compressed).unwrap().data, fps[0]);
        for size in [0, 3, 5, usize::MAX] {
            let mut bad = wire.clone();
            bad.security_count = size;
            assert!(bad.unpack(&compressed).is_err());
        }
        wire.data.len -= 1;
        assert!(wire.clone().unpack(&compressed).is_err());
        wire.data.len += 2;
        compressed.push(0);
        assert!(wire.unpack(&compressed).is_err());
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
}
