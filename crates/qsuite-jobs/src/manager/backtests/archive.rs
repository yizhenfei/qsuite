use super::{JobManager, JobsError, Result, RollingLog, RunBacktestOutput};
use qsuite_backtest_store::BacktestArchive;
use qsuite_core::{MarketDomain, SecurityId, SecurityIndustry, TradeDate};
use qsuite_storage::blobs::{put_blob, read_blob};
use qsuite_store::StoreError;
use qsuite_worker_proto::BACKTEST_CHUNK_SIZE;
use std::{borrow::Cow, collections::HashMap, io::Read, path::Path, sync::Arc};

const LEGACY_POSITIONS_HEADER: &str =
    "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight";
const POSITIONS_HEADER: &str = "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name";
const NO_MARKET_MANIFEST: &str = "none";
const PIT_SECTOR_CACHE_CAP: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivePart {
    pub text: String,
    pub count: usize,
    pub market_manifest: Option<String>,
}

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

fn first_line(text: &str) -> Option<&str> {
    if text.is_empty() {
        return None;
    }
    let line = text.split('\n').next()?;
    Some(line.strip_suffix('\r').unwrap_or(line))
}

fn csv_field(value: &str) -> Cow<'_, str> {
    if value.contains([',', '"', '\n', '\r']) {
        Cow::Owned(format!("\"{}\"", value.replace('"', "\"\"")))
    } else {
        Cow::Borrowed(value)
    }
}

fn map_store_error(context: &str, err: StoreError) -> JobsError {
    JobsError::Io(std::io::Error::other(format!("{context}: {err}")))
}

fn valid_manifest_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

struct RegisteredTableFile {
    rel_path: String,
    byte_size: u64,
    sha256: String,
}

#[derive(Default)]
pub(in crate::manager) struct PitSectorLookup {
    listed: HashMap<SecurityId, (TradeDate, Option<TradeDate>)>,
    industries: HashMap<SecurityId, Vec<SecurityIndustry>>,
    registered_files: Vec<RegisteredTableFile>,
}

impl PitSectorLookup {
    fn from_tables(
        rows: Vec<SecurityIndustry>,
        infos: Vec<qsuite_core::SecurityInfo>,
        registered_files: Vec<RegisteredTableFile>,
    ) -> Self {
        let listed = infos
            .into_iter()
            .map(|info| (info.security_id, (info.list_date, info.delist_date)))
            .collect();
        let mut industries: HashMap<SecurityId, Vec<SecurityIndustry>> = HashMap::new();
        for row in rows {
            industries.entry(row.security_id).or_default().push(row);
        }
        Self {
            listed,
            industries,
            registered_files,
        }
    }

    fn verify_registered_files(&self, market_root: &Path) -> Result<()> {
        use sha2::{Digest, Sha256};
        for entry in &self.registered_files {
            let path = market_root.join(&entry.rel_path);
            let bytes = std::fs::read(&path).map_err(|err| {
                JobsError::Io(std::io::Error::other(format!(
                    "failed to read registered table {}: {err}",
                    entry.rel_path
                )))
            })?;
            if bytes.len() as u64 != entry.byte_size {
                return Err(JobsError::Io(std::io::Error::other(format!(
                    "integrity mismatch for {}: expected {} bytes, got {}",
                    entry.rel_path,
                    entry.byte_size,
                    bytes.len()
                ))));
            }
            let actual_sha = format!("{:x}", Sha256::digest(&bytes));
            if actual_sha != entry.sha256.to_ascii_lowercase() {
                return Err(JobsError::Io(std::io::Error::other(format!(
                    "integrity mismatch for {}: sha256 mismatch (expected {}, got {actual_sha})",
                    entry.rel_path, entry.sha256
                ))));
            }
        }
        Ok(())
    }

    fn sector_on(&self, security_id: SecurityId, date: TradeDate) -> Option<&str> {
        let &(list_date, delist_date) = self.listed.get(&security_id)?;
        if date < list_date || delist_date.is_some_and(|end| date >= end) {
            return None;
        }
        let rows = self.industries.get(&security_id)?;
        let row = qsuite_core::pit_industry_on(rows, date)?;
        (!row.sector.is_empty()).then_some(row.sector.as_str())
    }
}

fn enrich_legacy_positions_lines(
    owned: &str,
    market: MarketDomain,
    lookup: &PitSectorLookup,
) -> String {
    if owned.is_empty() {
        return String::new();
    }
    let mut out = String::with_capacity(owned.len() + 256);
    for segment in owned.split_inclusive('\n') {
        let (body, eol) = if let Some(s) = segment.strip_suffix("\r\n") {
            (s, "\r\n")
        } else if let Some(s) = segment.strip_suffix('\n') {
            (s, "\n")
        } else {
            (segment, "")
        };
        if body.is_empty() {
            out.push_str(eol);
            continue;
        }
        if body == LEGACY_POSITIONS_HEADER {
            out.push_str(POSITIONS_HEADER);
            out.push_str(eol);
            continue;
        }
        let (sector_code, sector_name) = if market == MarketDomain::CnA {
            let mut cols = body.split(',');
            match (
                cols.next().and_then(|s| s.parse::<TradeDate>().ok()),
                cols.next().and_then(|s| s.parse::<SecurityId>().ok()),
            ) {
                (Some(date), Some(sec_id)) => match lookup.sector_on(sec_id, date) {
                    Some(name) => (qsuite_core::sw_l1_sector_code(name).unwrap_or(""), name),
                    None => ("", ""),
                },
                _ => ("", ""),
            }
        } else {
            ("", "")
        };
        out.push_str(body);
        out.push(',');
        out.push_str(&csv_field(sector_code));
        out.push(',');
        out.push_str(&csv_field(sector_name));
        out.push_str(eol);
    }
    out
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
    pub(in crate::manager) fn recover_backtest_archives(&self) -> Result<()> {
        let root = self.layout().blobs_dir();
        self.backtest_store().recover_archived_backtests(|hash| {
            read_blob(&root, hash).is_ok_and(|block| decode(&block).is_ok())
        })?;
        Ok(())
    }

    fn cached_pit_sector_lookup(&self, manifest_id: &str) -> Option<Arc<PitSectorLookup>> {
        let norm = manifest_id.to_ascii_lowercase();
        let cache = self
            .inner
            .pit_sector_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache
            .iter()
            .find(|(id, _)| id == &norm)
            .map(|(_, lookup)| Arc::clone(lookup))
    }

    fn cache_pit_sector_lookup(&self, manifest_id: &str, lookup: Arc<PitSectorLookup>) {
        let norm = manifest_id.to_ascii_lowercase();
        let mut cache = self
            .inner
            .pit_sector_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if cache.len() >= PIT_SECTOR_CACHE_CAP {
            cache.pop_front();
        }
        cache.push_back((norm, lookup));
    }

    fn evict_pit_sector_lookup(&self, manifest_id: &str) {
        let norm = manifest_id.to_ascii_lowercase();
        let mut cache = self
            .inner
            .pit_sector_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.retain(|(id, _)| id != &norm);
    }

    fn verify_or_evict_cached_lookup(
        &self,
        manifest_id: &str,
        cached: Arc<PitSectorLookup>,
    ) -> Result<Arc<PitSectorLookup>> {
        if let Err(err) = cached.verify_registered_files(self.inner.market_data.root()) {
            self.evict_pit_sector_lookup(manifest_id);
            return Err(err);
        }
        Ok(cached)
    }

    fn load_pinned_sector_lookup(
        &self,
        requested_manifest: Option<&str>,
    ) -> Result<(String, Arc<PitSectorLookup>)> {
        if requested_manifest == Some(NO_MARKET_MANIFEST) {
            return Ok((
                NO_MARKET_MANIFEST.to_owned(),
                Arc::new(PitSectorLookup::default()),
            ));
        }
        if let Some(id) = requested_manifest {
            if !valid_manifest_id(id) {
                return Err(JobsError::Invalid(format!(
                    "invalid market_manifest {id:?}"
                )));
            }
            if let Some(cached) = self.cached_pit_sector_lookup(id) {
                let norm = id.to_ascii_lowercase();
                let verified = self.verify_or_evict_cached_lookup(&norm, cached)?;
                return Ok((norm, verified));
            }
        }
        let (manifest_id, pinned) = match self.inner.market_data.open_snapshot(requested_manifest) {
            Ok(pair) => pair,
            Err(StoreError::ManifestNotFound(_)) if requested_manifest.is_none() => {
                return Ok((
                    NO_MARKET_MANIFEST.to_owned(),
                    Arc::new(PitSectorLookup::default()),
                ));
            }
            Err(err) => {
                return Err(map_store_error(
                    "failed to pin market snapshot for positions export",
                    err,
                ));
            }
        };
        if let Some(cached) = self.cached_pit_sector_lookup(&manifest_id) {
            let verified = self.verify_or_evict_cached_lookup(&manifest_id, cached)?;
            return Ok((manifest_id, verified));
        }
        let manifest = pinned
            .read_manifest()
            .map_err(|err| map_store_error("failed to read pinned market manifest", err))?;
        let lookup = if let Some(ind_entry) = manifest.tables.security_industry.as_ref() {
            let rows = pinned.read_security_industry().map_err(|err| {
                map_store_error("failed to read registered security_industry", err)
            })?;
            let infos = pinned
                .read_security_info()
                .map_err(|err| map_store_error("failed to read registered security_info", err))?;
            let mut registered_files = vec![RegisteredTableFile {
                rel_path: ind_entry.path.clone(),
                byte_size: ind_entry.byte_size,
                sha256: ind_entry.sha256.clone(),
            }];
            if let Some(info_entry) = manifest.tables.security_info.as_ref() {
                registered_files.push(RegisteredTableFile {
                    rel_path: info_entry.path.clone(),
                    byte_size: info_entry.byte_size,
                    sha256: info_entry.sha256.clone(),
                });
            }
            Arc::new(PitSectorLookup::from_tables(rows, infos, registered_files))
        } else {
            Arc::new(PitSectorLookup::default())
        };
        self.cache_pit_sector_lookup(&manifest_id, Arc::clone(&lookup));
        Ok((manifest_id, lookup))
    }

    fn read_raw_archive_chunk(
        &self,
        study_id: i64,
        segment_seq: i32,
        run: i64,
        kind: &str,
        part: usize,
    ) -> Result<Option<(String, usize)>> {
        let Some((hash, count)) =
            self.backtest_store()
                .archive_chunk_in_study(study_id, segment_seq, run, kind, part)?
        else {
            return Ok(None);
        };
        let block = read_blob(&self.layout().blobs_dir(), &hash)?;
        Ok(Some((decode(&block)?, count)))
    }

    fn read_required_archive_chunk(
        &self,
        study_id: i64,
        segment_seq: i32,
        run: i64,
        kind: &str,
        part: usize,
    ) -> Result<String> {
        self.read_raw_archive_chunk(study_id, segment_seq, run, kind, part)?
            .map(|(text, _)| text)
            .ok_or_else(|| JobsError::Invalid("missing archive chunk".into()))
    }

    pub fn read_archive_part(
        &self,
        target: &str,
        run: i64,
        kind: &str,
        part: usize,
    ) -> Result<Option<(String, usize)>> {
        Ok(self
            .read_archive_part_with_manifest(target, run, kind, part, None)?
            .map(|chunk| (chunk.text, chunk.count)))
    }

    pub fn read_archive_part_with_manifest(
        &self,
        target: &str,
        run: i64,
        kind: &str,
        part: usize,
        market_manifest: Option<&str>,
    ) -> Result<Option<ArchivePart>> {
        if !matches!(kind, "positions" | "logs") {
            return Err(JobsError::Invalid("unknown backtest material".into()));
        }
        let study = self.factor_service().resolve_study(Some(target))?;
        let Some((text, count)) =
            self.read_raw_archive_chunk(study.id, study.current_segment_seq, run, kind, part)?
        else {
            return Ok(None);
        };
        if kind != "positions" {
            return Ok(Some(ArchivePart {
                text,
                count,
                market_manifest: None,
            }));
        }
        let is_legacy = if part == 0 {
            first_line(&text) == Some(LEGACY_POSITIONS_HEADER)
        } else {
            let head = self.read_required_archive_chunk(
                study.id,
                study.current_segment_seq,
                run,
                kind,
                0,
            )?;
            first_line(&head) == Some(LEGACY_POSITIONS_HEADER)
        };
        if !is_legacy {
            return Ok(Some(ArchivePart {
                text,
                count,
                market_manifest: None,
            }));
        }
        let mut prefix = String::new();
        if part > 0 {
            let mut pieces = Vec::new();
            for prev in (0..part).rev() {
                let prev_text = self.read_required_archive_chunk(
                    study.id,
                    study.current_segment_seq,
                    run,
                    kind,
                    prev,
                )?;
                if let Some(nl) = prev_text.rfind('\n') {
                    pieces.push(prev_text[nl + 1..].to_owned());
                    break;
                }
                pieces.push(prev_text);
            }
            for piece in pieces.into_iter().rev() {
                prefix.push_str(&piece);
            }
        }
        let combined = if prefix.is_empty() {
            text
        } else {
            format!("{prefix}{text}")
        };
        let owned = if part + 1 < count {
            match combined.rfind('\n') {
                Some(nl) => &combined[..=nl],
                None => "",
            }
        } else {
            combined.as_str()
        };
        let market = study.market_domain().map_err(JobsError::Invalid)?;
        let (pinned_manifest, lookup) = if market == MarketDomain::CnA {
            let (id, lookup) = self.load_pinned_sector_lookup(market_manifest)?;
            (Some(id), lookup)
        } else {
            (None, Arc::new(PitSectorLookup::default()))
        };
        let enriched = enrich_legacy_positions_lines(owned, market, &lookup);
        Ok(Some(ArchivePart {
            text: enriched,
            count,
            market_manifest: pinned_manifest,
        }))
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
