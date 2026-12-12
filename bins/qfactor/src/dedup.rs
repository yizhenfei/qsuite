use super::{Failure, read_factor_toml, report};
use clap::{Args, Subcommand};
use qsuite_core::TradeDate;
use qsuite_data_engine::DataEngine;
use qsuite_eval::{
    EvalConfig, EvalContext, ExactCorrResult, FactorFingerprint, FingerprintConfig, NeutralizeMode,
    NeutralizedPanel, UniverseSpec, coarse_screen, exact_rank_corr,
};
use qsuite_factor::{FactorSpec, check_factor};
use qsuite_factor_store::{FactorStatus, FactorStore, ListFactorsQuery};
use serde::Serialize;
use std::{
    collections::{BTreeMap, btree_map::Entry},
    io::{Read, Write},
    path::Path,
};

#[derive(Args)]
pub(super) struct DedupArgs {
    #[command(subcommand)]
    command: DedupCommand,
}

#[derive(Args)]
struct DedupScopeArgs {
    #[arg(long)]
    start: TradeDate,
    #[arg(long)]
    end: Option<TradeDate>,
    #[arg(long, default_value = "000300.SH")]
    universe: UniverseSpec,
    #[arg(long, default_value_t = 60)]
    min_list_days: i32,
    #[arg(long)]
    neutralize: Option<NeutralizeMode>,
    #[arg(long, default_value_t = 60)]
    sample_days: usize,
    #[arg(long, default_value = "0.10", value_parser = fraction)]
    coarse_margin: f64,
    #[arg(long, default_value = "0.50", value_parser = fraction)]
    low_coverage_fallback: f64,
}

#[derive(Subcommand)]
enum DedupCommand {
    Build {
        #[command(flatten)]
        scope: DedupScopeArgs,
        #[arg(long)]
        force: bool,
        #[arg(long)]
        json: bool,
    },
    Check {
        target: Option<String>,
        #[arg(long = "target", conflicts_with = "target")]
        named_target: Option<String>,
        #[command(flatten)]
        scope: DedupScopeArgs,
        #[arg(long, default_value = "0.60", value_parser = fraction)]
        threshold: f64,
        #[arg(long, default_value_t = 5)]
        top: usize,
        #[arg(long)]
        json: bool,
    },
    Audit {
        #[command(flatten)]
        scope: DedupScopeArgs,
        #[arg(long, default_value = "0.60", value_parser = fraction)]
        threshold: f64,
        #[arg(long)]
        json: bool,
    },
}

fn fraction(raw: &str) -> Result<f64, String> {
    raw.parse::<f64>()
        .ok()
        .filter(|value| (0.0..=1.0).contains(value))
        .ok_or_else(|| format!("expected a number between 0 and 1, got {raw:?}"))
}

#[derive(Serialize)]
struct BuildReport<'a> {
    built: usize,
    skipped: usize,
    fp_config_hash: &'a str,
}

#[derive(Serialize)]
struct Match {
    id: i64,
    mean_rank_corr: f64,
    abs_mean_rank_corr: f64,
    overlap_days: usize,
    avg_overlap_securities: f64,
}

impl From<ExactCorrResult> for Match {
    fn from(result: ExactCorrResult) -> Self {
        Self {
            id: result.id,
            mean_rank_corr: result.mean_rank_corr,
            abs_mean_rank_corr: result.abs_mean_rank_corr,
            overlap_days: result.overlap_days,
            avg_overlap_securities: result.avg_overlap_securities,
        }
    }
}

#[derive(Serialize)]
struct CheckReport {
    is_duplicate: bool,
    threshold: f64,
    max_abs_corr: f64,
    coarse_candidates: usize,
    matches: Vec<Match>,
}

#[derive(Serialize)]
struct AuditPair {
    lhs_id: i64,
    #[serde(flatten)]
    rhs: Match,
}

struct Session<'a> {
    store: &'a FactorStore,
    eval_config: EvalConfig,
    fp_config: FingerprintConfig,
    context: EvalContext<'a>,
    hash: String,
    specs: BTreeMap<i64, FactorSpec>,
}

pub(super) fn run(
    args: DedupArgs,
    store: &FactorStore,
    data: &mut DataEngine,
    stdin: &mut dyn Read,
    tty: bool,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    let (scope, candidate) = match &args.command {
        DedupCommand::Build { scope, .. } | DedupCommand::Audit { scope, .. } => (scope, None),
        DedupCommand::Check {
            scope,
            target,
            named_target,
            ..
        } => {
            let target = target.as_deref().or(named_target.as_deref());
            let (id, spec) = match target {
                Some(value) if value != "-" && !Path::new(value).exists() => {
                    qsuite_factor_store::TargetRef::parse(value)?;
                    let factor = store.get_factor(value)?;
                    if factor.kind != qsuite_factor_store::FactorKind::Expr {
                        return Err(Failure(
                            1,
                            format!("dedup requires an expression factor: {value}"),
                        ));
                    }
                    (Some(factor.id), FactorSpec::parse_toml(&factor.expr_toml)?)
                }
                _ => (
                    None,
                    FactorSpec::parse_toml(&read_factor_toml(target, stdin, tty)?)?,
                ),
            };
            (scope, Some((id, spec)))
        }
    };
    let eval_config = EvalConfig {
        end: scope.end,
        universe: scope.universe.clone(),
        min_list_days: scope.min_list_days,
        neutralize: scope.neutralize,
        ..EvalConfig::new(scope.start)
    };
    let fp_config = FingerprintConfig {
        sample_days: scope.sample_days,
        coarse_margin: scope.coarse_margin,
        low_coverage_fallback: scope.low_coverage_fallback,
    };
    let accepted = store.list_factors(&ListFactorsQuery {
        status: Some(FactorStatus::Accepted),
        kind: Some(qsuite_factor_store::FactorKind::Expr),
        limit: usize::MAX,
        ..Default::default()
    })?;
    let mut fields = qsuite_factor::FieldSet::new();
    let mut warmup = 0;
    let mut include = |spec: &FactorSpec| -> Result<(), Failure> {
        let checked = check_factor(spec)?;
        warmup = warmup.max(checked.warmup_days);
        fields = fields.union(&qsuite_factor::FieldSet::from_checked(&checked));
        Ok(())
    };
    if let Some((_, spec)) = &candidate {
        include(spec)?;
    }
    let mut specs = BTreeMap::new();
    for item in accepted {
        let spec = FactorSpec::parse_toml(&item.factor.expr_toml)?;
        include(&spec)?;
        specs.insert(item.factor.id, spec);
    }
    let context = EvalContext::prepare(data, &eval_config, warmup, fields)?;
    let hash = context.fingerprint_config_hash(&eval_config, &fp_config);
    let session = Session {
        store,
        eval_config,
        fp_config,
        context,
        hash,
        specs,
    };

    match args.command {
        DedupCommand::Build { force, json, .. } => {
            let summary = session.build(force)?;
            if json {
                return Ok(report::json(out, &summary)?);
            }
            writeln!(
                out,
                "built={} skipped={} fp_config_hash={}",
                summary.built, summary.skipped, summary.fp_config_hash
            )?;
        }
        DedupCommand::Check {
            threshold,
            top,
            json,
            ..
        } => {
            let (id, spec) = candidate.expect("check has a target");
            let summary = session.check(id, &spec, threshold, top)?;
            if json {
                return Ok(report::json(out, &summary)?);
            }
            let CheckReport {
                is_duplicate,
                max_abs_corr,
                coarse_candidates,
                ..
            } = summary;
            writeln!(
                out,
                "is_duplicate={is_duplicate} threshold={threshold:.4} max_abs_corr={max_abs_corr:.4} coarse_candidates={coarse_candidates}"
            )?;
            let rows = summary.matches.iter().map(|entry| (None, entry));
            write_matches(out, false, rows)?;
        }
        DedupCommand::Audit {
            threshold, json, ..
        } => {
            let pairs = session.audit(threshold)?;
            if json {
                return Ok(report::json(out, &pairs)?);
            }
            writeln!(out, "pairs={} threshold={threshold:.4}", pairs.len())?;
            let rows = pairs.iter().map(|pair| (Some(pair.lhs_id), &pair.rhs));
            write_matches(out, true, rows)?;
        }
    }
    Ok(())
}

impl Session<'_> {
    fn build(&self, force: bool) -> Result<BuildReport<'_>, Failure> {
        let targets = if force {
            self.specs.keys().copied().collect()
        } else {
            self.store
                .list_missing_fingerprint_factors(&self.hash)?
                .into_iter()
                .map(|factor| factor.id)
                .collect::<Vec<_>>()
        };
        let mut built = 0;
        for (id, spec) in targets
            .into_iter()
            .filter_map(|id| self.specs.get_key_value(&id))
        {
            self.persist(*id, spec)?;
            built += 1;
        }
        Ok(BuildReport {
            built,
            skipped: self.specs.len() - built,
            fp_config_hash: &self.hash,
        })
    }

    fn persist(&self, id: i64, spec: &FactorSpec) -> Result<FactorFingerprint, Failure> {
        let fp = self
            .context
            .extract_fingerprint(spec, &self.eval_config, &self.fp_config)?;
        self.store.upsert_fingerprint(id, &fp)?;
        Ok(fp)
    }

    fn fingerprints(&self) -> Result<Vec<(i64, FactorFingerprint)>, Failure> {
        let mut existing: BTreeMap<_, _> = self
            .store
            .list_accepted_fingerprints(&self.hash)?
            .into_iter()
            .collect();
        self.specs
            .iter()
            .map(|(&id, spec)| {
                let fp = match existing.remove(&id) {
                    Some(fp) => fp,
                    None => self.persist(id, spec)?,
                };
                Ok((id, fp))
            })
            .collect()
    }

    fn panel(&self, spec: &FactorSpec) -> Result<NeutralizedPanel, Failure> {
        Ok(self
            .context
            .extract_neutralized_panel(spec, &self.eval_config)?)
    }

    fn check(
        &self,
        id: Option<i64>,
        spec: &FactorSpec,
        threshold: f64,
        top: usize,
    ) -> Result<CheckReport, Failure> {
        let mut fingerprints = self.fingerprints()?;
        fingerprints.retain(|(other, _)| Some(*other) != id);
        let panel = self.panel(spec)?;
        let candidate =
            self.context
                .fingerprint_from_panel(&panel, &self.eval_config, &self.fp_config);
        for (id, fp) in &mut fingerprints {
            if shape(fp) != shape(&candidate) {
                *fp = self.persist(*id, &self.specs[id])?;
            }
        }
        let existing: Vec<_> = fingerprints.iter().map(|(id, fp)| (*id, fp)).collect();
        let coarse = coarse_screen(&candidate, &existing, threshold, &self.fp_config)?;
        let mut matches = Vec::<Match>::with_capacity(coarse.len());
        for hit in &coarse {
            let other = self.panel(&self.specs[&hit.id])?;
            matches.push(exact_rank_corr(hit.id, &panel, &other)?.into());
        }
        matches.sort_by(|a, b| {
            b.abs_mean_rank_corr
                .total_cmp(&a.abs_mean_rank_corr)
                .then(a.id.cmp(&b.id))
        });
        let max_abs_corr = matches.first().map_or(0.0, |m| m.abs_mean_rank_corr);
        matches.truncate(top);
        Ok(CheckReport {
            is_duplicate: max_abs_corr >= threshold,
            threshold,
            max_abs_corr,
            coarse_candidates: coarse.len(),
            matches,
        })
    }

    fn audit(&self, threshold: f64) -> Result<Vec<AuditPair>, Failure> {
        let mut fingerprints = self.fingerprints()?;
        if fingerprints
            .windows(2)
            .any(|pair| shape(&pair[0].1) != shape(&pair[1].1))
        {
            for (id, fp) in &mut fingerprints {
                *fp = self.persist(*id, &self.specs[id])?;
            }
        }
        let existing: Vec<_> = fingerprints.iter().map(|(id, fp)| (*id, fp)).collect();
        let mut panels = BTreeMap::new();
        let mut pairs = Vec::new();
        for (index, &(lhs_id, lhs_fp)) in existing.iter().enumerate() {
            for hit in coarse_screen(lhs_fp, &existing[index + 1..], threshold, &self.fp_config)? {
                for id in [lhs_id, hit.id] {
                    if let Entry::Vacant(slot) = panels.entry(id) {
                        slot.insert(self.panel(&self.specs[&id])?);
                    }
                }
                let result = exact_rank_corr(hit.id, &panels[&lhs_id], &panels[&hit.id])?;
                if result.abs_mean_rank_corr >= threshold {
                    pairs.push(AuditPair {
                        lhs_id,
                        rhs: result.into(),
                    });
                }
            }
            panels.remove(&lhs_id);
        }
        pairs.sort_by(|a, b| {
            b.rhs
                .abs_mean_rank_corr
                .total_cmp(&a.rhs.abs_mean_rank_corr)
                .then(a.lhs_id.cmp(&b.lhs_id))
                .then(a.rhs.id.cmp(&b.rhs.id))
        });
        Ok(pairs)
    }
}

fn shape(fp: &FactorFingerprint) -> (usize, usize) {
    (fp.sample_days, fp.security_count)
}

fn write_matches<'a>(
    out: &mut dyn Write,
    audit: bool,
    rows: impl IntoIterator<Item = (Option<i64>, &'a Match)>,
) -> Result<(), Failure> {
    use report::Align::Right;
    let mut headers = vec![("ID", Right), ("Rank corr", Right), ("Abs corr", Right)];
    if audit {
        headers.insert(0, ("Left ID", Right));
    }
    let rows = rows
        .into_iter()
        .map(|(lhs_id, entry)| {
            let mut cells = vec![
                entry.id.to_string(),
                format!("{:.4}", entry.mean_rank_corr),
                format!("{:.4}", entry.abs_mean_rank_corr),
                entry.overlap_days.to_string(),
                format!("{:.1}", entry.avg_overlap_securities),
            ];
            if let Some(lhs_id) = lhs_id {
                cells.insert(0, lhs_id.to_string());
            }
            cells
        })
        .collect::<Vec<_>>();
    Ok(report::write_table(out, &headers, &rows)?)
}
