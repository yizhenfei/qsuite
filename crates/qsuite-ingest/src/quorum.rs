use std::fmt;

use crate::audit::{AuditEvent, AuditLog};
use crate::error::IngestError;

/// Candidate value submitted by a single data source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceVote<T> {
    pub source: String,
    pub value: T,
}

/// Fallback policy when fewer than 3 sources cover a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuorumPolicy {
    StrictQuorum2Of3,
    AllowSingleFallback,
}

/// Resolution result returned by [`resolve_quorum`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuorumOutcome<T> {
    Unanimous {
        value: T,
        sources: Vec<String>,
    },
    Majority {
        value: T,
        agreed_sources: Vec<String>,
        dissenters: Vec<SourceVote<T>>,
    },
    SingleFallback {
        value: T,
        source: String,
    },
}

impl<T> QuorumOutcome<T> {
    pub fn value(&self) -> &T {
        match self {
            Self::Unanimous { value, .. }
            | Self::Majority { value, .. }
            | Self::SingleFallback { value, .. } => value,
        }
    }

    pub fn into_value(self) -> T {
        match self {
            Self::Unanimous { value, .. }
            | Self::Majority { value, .. }
            | Self::SingleFallback { value, .. } => value,
        }
    }
}

fn log_quorum_error(
    audit: Option<&mut AuditLog>,
    entity: &str,
    key: &str,
    detail: &str,
) -> IngestError {
    if let Some(log) = audit {
        let _ = log.record(AuditEvent::QuorumError {
            entity: entity.to_owned(),
            key: key.to_owned(),
            detail: detail.to_owned(),
        });
    }
    IngestError::QuorumFailed {
        entity: entity.to_owned(),
        key: key.to_owned(),
        detail: detail.to_owned(),
    }
}

/// Resolves multi-source votes using `2/3` majority, `2/2` consensus, or controlled `1/1` fallback.
pub fn resolve_quorum<T: Clone + Eq + fmt::Display>(
    entity: &str,
    key: &str,
    votes: Vec<SourceVote<T>>,
    policy: QuorumPolicy,
    fallback_reason: Option<&str>,
    mut audit: Option<&mut AuditLog>,
) -> Result<QuorumOutcome<T>, IngestError> {
    let total = votes.len();
    if total == 0 {
        return Err(log_quorum_error(audit, entity, key, "no source votes"));
    }
    if total == 1 {
        let vote = votes.into_iter().next().expect("checked len == 1");
        if policy == QuorumPolicy::AllowSingleFallback {
            if let Some(log) = audit.as_deref_mut() {
                log.record(AuditEvent::SingleSourceFallback {
                    entity: entity.to_owned(),
                    key: key.to_owned(),
                    source: vote.source.clone(),
                    value: vote.value.to_string(),
                    reason: fallback_reason
                        .unwrap_or("long-tail single source")
                        .to_owned(),
                })?;
            }
            return Ok(QuorumOutcome::SingleFallback {
                value: vote.value,
                source: vote.source,
            });
        }
        return Err(log_quorum_error(
            audit,
            entity,
            key,
            "single source rejected under strict quorum",
        ));
    }

    let mut groups: Vec<(T, Vec<String>)> = Vec::new();
    for vote in votes {
        if let Some((_, srcs)) = groups.iter_mut().find(|(v, _)| *v == vote.value) {
            srcs.push(vote.source);
        } else {
            groups.push((vote.value, vec![vote.source]));
        }
    }
    if groups.len() == 1 {
        let (value, sources) = groups.remove(0);
        return Ok(QuorumOutcome::Unanimous { value, sources });
    }
    if total == 2 {
        return Err(log_quorum_error(audit, entity, key, "2-source conflict"));
    }
    groups.sort_by_key(|g| std::cmp::Reverse(g.1.len()));
    let best_count = groups[0].1.len();
    let second_count = groups[1].1.len();
    if best_count < 2 || best_count == second_count {
        return Err(log_quorum_error(
            audit,
            entity,
            key,
            &format!("no unique majority among {total} sources"),
        ));
    }
    let (value, agreed_sources) = groups.remove(0);
    let mut dissenters = Vec::new();
    for (d_val, d_srcs) in groups {
        for d_src in d_srcs {
            if let Some(log) = audit.as_deref_mut() {
                log.record(AuditEvent::DiscrepancyResolved {
                    entity: entity.to_owned(),
                    key: key.to_owned(),
                    chosen: value.to_string(),
                    majority_sources: agreed_sources.clone(),
                    dissenting_source: d_src.clone(),
                    dissenting_value: d_val.to_string(),
                })?;
            }
            dissenters.push(SourceVote {
                source: d_src,
                value: d_val.clone(),
            });
        }
    }
    Ok(QuorumOutcome::Majority {
        value,
        agreed_sources,
        dissenters,
    })
}
