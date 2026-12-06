use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;
use serde::{Deserialize, Serialize};

use crate::error::IngestError;

static LOG_SEQ: AtomicU64 = AtomicU64::new(0);

/// Structured audit events appended to `<data_root>/logs/*.jsonl`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum AuditEvent {
    RunStarted {
        command: String,
        cutoff_date: String,
    },
    DiscrepancyResolved {
        entity: String,
        key: String,
        chosen: String,
        majority_sources: Vec<String>,
        dissenting_source: String,
        dissenting_value: String,
    },
    SingleSourceFallback {
        entity: String,
        key: String,
        source: String,
        value: String,
        reason: String,
    },
    IndustryUnassigned {
        security_id: String,
        reason: String,
    },
    QuorumError {
        entity: String,
        key: String,
        detail: String,
    },
    SpecialRuleApplied {
        entity: String,
        key: String,
        rule: String,
        detail: String,
    },
    SnapshotVerified {
        report: serde_json::Value,
    },
    RunFinished {
        command: String,
        elapsed_ms: u64,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
}

/// Timestamped JSONL audit record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditRecord {
    pub timestamp: String,
    #[serde(flatten)]
    pub event: AuditEvent,
}

/// Append-only JSON Lines audit logger for `fetch`, `build`, and `verify`.
pub struct AuditLog {
    path: PathBuf,
    writer: BufWriter<File>,
}

impl AuditLog {
    /// Creates a unique JSONL audit log file under `logs_dir`.
    pub fn create(logs_dir: &Path, command: &str) -> Result<Self, IngestError> {
        fs::create_dir_all(logs_dir)?;
        let seq = LOG_SEQ.fetch_add(1, Ordering::Relaxed);
        let stamp = Utc::now().format("%Y%m%dT%H%M%SZ");
        let path = logs_dir.join(format!(
            "{stamp}_{}_{seq}_{command}.jsonl",
            std::process::id()
        ));
        let file = File::create(&path)?;
        Ok(Self {
            path,
            writer: BufWriter::new(file),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Writes and flushes a single timestamped `AuditEvent`.
    pub fn record(&mut self, event: AuditEvent) -> Result<(), IngestError> {
        let rec = AuditRecord {
            timestamp: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            event,
        };
        serde_json::to_writer(&mut self.writer, &rec)?;
        self.writer.write_all(b"\n")?;
        self.writer.flush()?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), IngestError> {
        self.writer.flush()?;
        Ok(())
    }
}
