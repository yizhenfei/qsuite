use super::{JobManager, JobsError, Result, RollingLog, RunBacktestOutput};
use qsuite_backtest_store::BacktestArchive;
use qsuite_storage::blobs::{put_blob, read_blob};
use qsuite_worker_proto::BACKTEST_CHUNK_SIZE;
use std::{io::Read, path::Path};

fn decode(bytes: &[u8]) -> Result<String> {
    let mut text = String::new();
    let mut decoder = flate2::bufread::GzDecoder::new(bytes);
    decoder
        .by_ref()
        .take((BACKTEST_CHUNK_SIZE + 1) as u64)
        .read_to_string(&mut text)?;
    if text.len() > BACKTEST_CHUNK_SIZE || !decoder.into_inner().is_empty() {
        return Err(JobsError::Invalid("invalid archive block size".into()));
    }
    Ok(text)
}

pub(super) fn store(
    root: &Path,
    log: &RollingLog,
    out: &RunBacktestOutput,
) -> Result<BacktestArchive> {
    let mut data = out.archive.as_slice();
    let mut file = |sizes: &[u32], is_log: bool| -> Result<Vec<String>> {
        if sizes.is_empty() {
            return Err(JobsError::Invalid("missing archive".into()));
        }
        let mut hashes = Vec::with_capacity(sizes.len());
        for &size in sizes {
            let (block, rest) = data
                .split_at_checked(size as usize)
                .ok_or_else(|| JobsError::Invalid("truncated backtest archive".into()))?;
            data = rest;
            let text = decode(block)?;
            if is_log {
                log.write_if(text.as_bytes(), || Ok(true))?;
            }
            hashes.push(put_blob(root, block)?);
        }
        Ok(hashes)
    };
    let positions = file(&out.position_chunks, false)?;
    let logs = file(&out.log_chunks, true)?;
    if !data.is_empty() {
        return Err(JobsError::Invalid("unexpected archive payload".into()));
    }
    Ok(BacktestArchive { positions, logs })
}

impl JobManager {
    pub fn read_archive_part(
        &self,
        target: &str,
        run: i64,
        kind: &str,
        part: usize,
    ) -> Result<Option<(String, usize)>> {
        if !matches!(kind, "positions" | "logs") {
            return Err(JobsError::Invalid("unknown backtest material".into()));
        }
        let study = self.factor_service().resolve_study(Some(target))?;
        let Some((hash, count)) = self.backtest_store().archive_chunk_in_study(
            study.id,
            study.current_segment_seq,
            run,
            kind,
            part,
        )?
        else {
            return Ok(None);
        };
        let block = read_blob(&self.layout().blobs_dir(), &hash)?;
        Ok(Some((decode(&block)?, count)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn corrupt_overlong_or_trailing_data_is_not_an_empty_archive() {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder
            .write_all(&vec![b'x'; BACKTEST_CHUNK_SIZE + 1])
            .unwrap();
        assert!(decode(&encoder.finish().unwrap()).is_err());
        let mut empty = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast())
            .finish()
            .unwrap();
        assert_eq!(decode(&empty).unwrap(), "");
        empty.push(1);
        assert!(decode(&empty).is_err());
        assert!(decode(&[]).is_err());
    }
}
