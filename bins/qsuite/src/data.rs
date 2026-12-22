use crate::*;
use clap::Subcommand;
use sha2::{Digest, Sha256};
use std::io::Write;

#[derive(Subcommand)]
pub enum Data {
    /// Export Study-firewalled index daily bars (allows history before Segment 1 start).
    Index {
        /// Comma-separated index symbols (e.g. H00300.CSI,000922.CSI,H20269.CSI).
        #[arg(long, required = true)]
        symbols: String,
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        format: Option<enums::ExportFormatArg>,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        force: bool,
    },
    /// Export Study-firewalled daily whole-market cross-sectional statistics (10 metrics).
    MarketStats {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        format: Option<enums::ExportFormatArg>,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        force: bool,
        /// Return immediately with job_id instead of waiting and downloading.
        #[arg(long, conflicts_with = "wait")]
        no_wait: bool,
        /// Explicitly wait for completion and download file (default behavior).
        #[arg(long)]
        wait: bool,
    },
}

pub(crate) fn resolve_format(out: &Path, explicit: Option<&str>) -> Result<&'static str> {
    let ext = out
        .extension()
        .and_then(|s| s.to_str())
        .map(str::to_ascii_lowercase);
    let inferred = match ext.as_deref() {
        Some("csv") => Some("csv"),
        Some("parquet") | Some("pq") => Some("parquet"),
        _ => None,
    };
    match (explicit, inferred) {
        (Some(exp), Some(inf)) if exp != inf => Err(CliError::invalid_argument(format!(
            "output extension '.{}' conflicts with --format {exp}",
            ext.unwrap_or_default()
        ))
        .into()),
        (Some("csv"), _) => Ok("csv"),
        (Some("parquet"), _) => Ok("parquet"),
        (Some(other), _) => Err(CliError::invalid_argument(format!(
            "unsupported export format {other:?} (expected parquet or csv)"
        ))
        .into()),
        (None, Some(inf)) => Ok(inf),
        (None, None) => Ok("parquet"),
    }
}

fn check_out_path(out: &Path, force: bool) -> Result<()> {
    if !force && out.symlink_metadata().is_ok() {
        return Err(CliError::invalid_argument(format!(
            "output file already exists: {} (pass --force to overwrite)",
            out.display()
        ))
        .into());
    }
    Ok(())
}

fn atomic_write_file(out: &Path, bytes: &[u8], force: bool) -> Result<()> {
    let parent = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let tmp_path = parent.join(format!(".qsuite-data-{}-{stamp}.tmp", std::process::id()));
    let write_res = (|| -> Result<()> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    if !force && out.symlink_metadata().is_ok() {
        let _ = fs::remove_file(&tmp_path);
        return Err(CliError::invalid_argument(format!(
            "output file already exists: {} (pass --force to overwrite)",
            out.display()
        ))
        .into());
    }
    if let Err(err) = fs::rename(&tmp_path, out) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err.into());
    }
    Ok(())
}

fn warn_if_truncated(truncated: bool, effective_end: &str, unlocked_end: &str) {
    if truncated {
        eprintln!(
            "note: end_date truncated by study firewall to {effective_end} (unlocked_end={unlocked_end})"
        );
    }
}

impl Data {
    pub fn run(self, c: &Client) -> Result<Value> {
        match self {
            Self::Index {
                symbols,
                start,
                end,
                format,
                out,
                force,
            } => run_index(
                c,
                symbols,
                start,
                end,
                format.map(|f| f.as_str()),
                &out,
                force,
            ),
            Self::MarketStats {
                start,
                end,
                format,
                out,
                force,
                no_wait,
                wait: _,
            } => run_market_stats(
                c,
                start,
                end,
                format.map(|f| f.as_str()),
                &out,
                force,
                no_wait,
            ),
        }
    }
}

fn run_index(
    c: &Client,
    symbols: String,
    start: String,
    end: Option<String>,
    explicit_format: Option<&str>,
    out: &Path,
    force: bool,
) -> Result<Value> {
    let fmt = resolve_format(out, explicit_format)?;
    check_out_path(out, force)?;
    let root = c.cfg.study_path(None)?;
    let path = query(
        &format!("{root}/data/index"),
        compact(json!({
            "symbols": symbols,
            "start": start,
            "end": end,
            "format": fmt,
        })),
    );
    let (bytes, headers) = c.get_bytes_with_headers(&path)?;
    let actual_sha = format!("{:x}", Sha256::digest(&bytes));
    if let Some(expected_sha) = headers.get("x-file-sha256")
        && !expected_sha.eq_ignore_ascii_case(&actual_sha)
    {
        return Err(CliError::invalid_response(format!(
            "index export SHA-256 mismatch: expected {expected_sha}, got {actual_sha}"
        ))
        .into());
    }
    atomic_write_file(out, &bytes, force)?;
    let truncated = headers
        .get("x-truncated-by-firewall")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let effective_end = headers
        .get("x-effective-end-date")
        .cloned()
        .unwrap_or_default();
    let unlocked_end = headers
        .get("x-unlocked-end-date")
        .cloned()
        .unwrap_or_default();
    warn_if_truncated(truncated, &effective_end, &unlocked_end);
    let row_count = headers
        .get("x-row-count")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let day_count = headers
        .get("x-day-count")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(0);
    let study_id = headers
        .get("x-study-id")
        .and_then(|v| v.parse::<i64>().ok());
    Ok(json!({
        "kind": "index",
        "study_id": study_id,
        "symbols": symbols.split(',').map(str::trim).filter(|s| !s.is_empty()).collect::<Vec<_>>(),
        "requested_start": start,
        "requested_end": end,
        "effective_end": effective_end,
        "unlocked_end_date": unlocked_end,
        "truncated_by_firewall": truncated,
        "format": fmt,
        "row_count": row_count,
        "day_count": day_count,
        "total_bytes": bytes.len(),
        "file_sha256": actual_sha,
        "out": out.display().to_string(),
    }))
}

fn run_market_stats(
    c: &Client,
    start: String,
    end: Option<String>,
    explicit_format: Option<&str>,
    out: &Path,
    force: bool,
    no_wait: bool,
) -> Result<Value> {
    let fmt = resolve_format(out, explicit_format)?;
    if !no_wait {
        check_out_path(out, force)?;
    }
    let root = c.cfg.study_path(None)?;
    let base = format!("{root}/data/market-stats");
    let submitted = c.post(
        &base,
        compact(json!({
            "start_date": start,
            "end_date": end,
            "format": fmt,
        })),
    )?;
    let truncated = submitted["truncated_by_firewall"]
        .as_bool()
        .unwrap_or(false);
    let effective_end = submitted["effective_end"].as_str().unwrap_or("");
    let unlocked_end = submitted["unlocked_end_date"].as_str().unwrap_or("");
    warn_if_truncated(truncated, effective_end, unlocked_end);
    if no_wait {
        return Ok(submitted);
    }
    let job_id = required(&submitted, "job_id")?.to_owned();
    let done = if submitted["status"].as_str() == Some("succeeded") {
        submitted
    } else {
        c.poll(&format!("{base}/{job_id}"), submitted)?
    };
    let chunk_count = done["chunk_count"]
        .as_u64()
        .ok_or("market-stats response missing chunk_count")? as usize;
    let expected_bytes = done["total_bytes"]
        .as_u64()
        .ok_or("market-stats response missing total_bytes")?;
    let expected_sha = done["file_sha256"]
        .as_str()
        .ok_or("market-stats response missing file_sha256")?;

    let mut combined = Vec::with_capacity(expected_bytes as usize);
    let mut hasher = Sha256::new();
    for part in 0..chunk_count {
        let (bytes, header_sha) = c.get_bytes(&format!("{base}/{job_id}/chunks/{part}"))?;
        let actual_chunk_sha = format!("{:x}", Sha256::digest(&bytes));
        if let Some(exp_chunk_sha) = header_sha
            && !exp_chunk_sha.eq_ignore_ascii_case(&actual_chunk_sha)
        {
            return Err(CliError::invalid_response(format!(
                "chunk {part} SHA-256 mismatch: expected {exp_chunk_sha}, got {actual_chunk_sha}"
            ))
            .into());
        }
        hasher.update(&bytes);
        combined.extend_from_slice(&bytes);
    }
    if combined.len() as u64 != expected_bytes {
        return Err(CliError::invalid_response(format!(
            "market-stats size mismatch: expected {expected_bytes}, got {}",
            combined.len()
        ))
        .into());
    }
    let actual_sha = format!("{:x}", hasher.finalize());
    if !actual_sha.eq_ignore_ascii_case(expected_sha) {
        return Err(CliError::invalid_response(format!(
            "market-stats SHA-256 mismatch: expected {expected_sha}, got {actual_sha}"
        ))
        .into());
    }
    atomic_write_file(out, &combined, force)?;
    Ok(json!({
        "kind": "market_stats",
        "job_id": job_id,
        "study_id": done["study_id"],
        "cache_hit": done["cache_hit"],
        "requested_start": done["start_date"],
        "requested_end": done["requested_end"],
        "effective_end": done["effective_end"],
        "unlocked_end_date": done["unlocked_end_date"],
        "truncated_by_firewall": done["truncated_by_firewall"],
        "format": done["format"],
        "row_count": done["row_count"],
        "day_count": done["day_count"],
        "total_bytes": combined.len(),
        "file_sha256": actual_sha,
        "out": out.display().to_string(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_format_infers_and_rejects_conflicts() {
        assert_eq!(resolve_format(Path::new("a.csv"), None).unwrap(), "csv");
        assert_eq!(
            resolve_format(Path::new("a.parquet"), None).unwrap(),
            "parquet"
        );
        assert_eq!(resolve_format(Path::new("a.pq"), None).unwrap(), "parquet");
        assert_eq!(resolve_format(Path::new("out"), None).unwrap(), "parquet");
        assert_eq!(
            resolve_format(Path::new("out"), Some("csv")).unwrap(),
            "csv"
        );
        assert!(resolve_format(Path::new("a.csv"), Some("parquet")).is_err());
        assert!(resolve_format(Path::new("a.parquet"), Some("csv")).is_err());
        assert!(resolve_format(Path::new("a.bin"), Some("json")).is_err());
    }

    #[test]
    fn atomic_write_respects_overwrite_guard_and_force() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("sub/data.parquet");
        assert!(check_out_path(&target, false).is_ok());
        atomic_write_file(&target, b"v1", false).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"v1");
        assert!(check_out_path(&target, false).is_err());
        assert!(atomic_write_file(&target, b"v2", false).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"v1");
        atomic_write_file(&target, b"v2", true).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"v2");
    }
}
