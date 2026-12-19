use super::{EvalInput, Failure, combine, gru, read_factor_toml, report};
use clap::{Args, Subcommand};
use qsuite_core::TradeDate;
use qsuite_data_engine::DataEngine;
use qsuite_eval::aligned_signals;
use qsuite_eval::{
    EvalConfig, EvalContext, ExactCorrResult, FactorFingerprint, FingerprintConfig,
    NeutralizedPanel, UniverseSpec, coarse_screen, evaluate_batch, exact_rank_corr,
};
use qsuite_factor::{FactorSpec, FieldSet, check_factor};
use qsuite_factor_store::{FactorStatus, FactorStore, ListFactorsQuery};
use qsuite_storage::StorageLayout;
use serde::Serialize;
use std::sync::Arc;
use std::{
    collections::{BTreeMap, BTreeSet},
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
    start: Option<TradeDate>,
    #[arg(long)]
    end: Option<TradeDate>,
    #[arg(long)]
    universe: Option<UniverseSpec>,
    #[arg(long)]
    min_list_days: Option<i32>,
    #[arg(long)]
    neutralize: Option<String>,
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
pub(super) struct Match {
    pub id: i64,
    mean_rank_corr: f64,
    pub abs_mean_rank_corr: f64,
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

struct Candidate {
    panel: NeutralizedPanel,
    fp: FactorFingerprint,
}
#[derive(Clone, Copy)]
pub(super) struct Inference<'a> {
    pub layout: &'a StorageLayout,
    pub library_path: Option<&'a Path>,
    pub workers: usize,
}

struct Session<'a> {
    inference: Inference<'a>,
    shared: Arc<qsuite_data_engine::SharedDataEngine>,
    warmup: usize,
    fingerprints: BTreeMap<i64, FactorFingerprint>,
    eval_config: EvalConfig,
    fp_config: FingerprintConfig,

    specs: BTreeMap<i64, EvalInput>,
}

pub(super) fn run(
    args: DedupArgs,
    inference: Inference<'_>,
    (store, study): (&FactorStore, &qsuite_factor_store::StudyRecord),
    data: &mut DataEngine,
    stdin: &mut dyn Read,
    tty: bool,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    let scope = match &args.command {
        DedupCommand::Build { scope, .. }
        | DedupCommand::Audit { scope, .. }
        | DedupCommand::Check { scope, .. } => scope,
    };
    let (start, end) = super::study_dates(
        study,
        study.current_segment_seq,
        false,
        scope.start,
        scope.end,
    )?;
    let eval_config = EvalConfig {
        end,
        universe: scope
            .universe
            .clone()
            .unwrap_or(super::parse(&study.universe)?),
        min_list_days: scope.min_list_days.unwrap_or(study.min_list_days),
        neutralize: super::neutralization(Some(
            scope.neutralize.as_deref().unwrap_or(&study.neutralize),
        ))?,
        benchmark: Some(super::parse(&study.benchmark)?),
        exec_price: super::parse(&study.exec_price)?,
        ..EvalConfig::new(start)
    };
    let fp_config = FingerprintConfig {
        sample_days: scope.sample_days,
        coarse_margin: scope.coarse_margin,
        low_coverage_fallback: scope.low_coverage_fallback,
    };
    let candidate = if let DedupCommand::Check {
        target,
        named_target,
        ..
    } = &args.command
    {
        let target = target.as_deref().or(named_target.as_deref());
        Some(match target {
            Some(value) if value != "-" && !Path::new(value).exists() => {
                qsuite_factor_store::TargetRef::parse(value)?;
                let factor = store.get_factor_in_study(Some(study.id), value)?;
                (
                    Some(factor.id),
                    EvalInput::registered(store, Some(study.id), &factor, &eval_config)?,
                )
            }
            _ => (
                None,
                EvalInput::Expr(FactorSpec::parse_toml(&read_factor_toml(
                    target, stdin, tty,
                )?)?),
            ),
        })
    } else {
        None
    };
    let force = matches!(args.command, DedupCommand::Build { force: true, .. });
    let (mut session, hash) = Session::new(
        inference,
        data,
        (store, study.id),
        eval_config,
        fp_config,
        force,
        candidate
            .as_ref()
            .map(|(_, spec)| warmup(spec))
            .transpose()?
            .unwrap_or(0),
    )?;
    let (built, candidate_panel) =
        session.fill_missing(data, store, candidate.as_ref().map(|(_, spec)| spec))?;
    match args.command {
        DedupCommand::Build { json, .. } => {
            let summary = BuildReport {
                built,
                skipped: session.specs.len() - built,
                fp_config_hash: &hash,
            };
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
            let (id, _) = candidate.expect("check has a target");
            let summary = session.check(
                data,
                id,
                candidate_panel.expect("prepared candidate"),
                threshold,
                top,
            )?;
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
            let pairs = session.audit(data, threshold)?;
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

fn warmup(input: &EvalInput) -> Result<usize, Failure> {
    Ok(match input {
        EvalInput::Expr(spec) => check_factor(spec)?.warmup_days,
        EvalInput::Gru(spec) => gru::warmup_days(spec),
        EvalInput::Lgbm(spec) => combine::warmup_days(spec),
    })
}

pub(super) enum GateResult {
    Duplicate(Match),
    Passed(Vec<i64>),
}

pub(super) fn check_gate(
    inference: Inference<'_>,
    training: &DataEngine,
    store: &FactorStore,
    study_id: i64,
    eval: &EvalConfig,
    gate: &qsuite_gru::GruGate2Config,
    signals: &[f64],
) -> Result<GateResult, Failure> {
    let mut engine = DataEngine::from(training.shared().new_session());
    let data = &mut engine;
    let fp_config = FingerprintConfig {
        sample_days: gate.sample_days,
        coarse_margin: gate.coarse_margin,
        low_coverage_fallback: gate.low_coverage_fallback,
    };
    let (mut session, _) = Session::new(
        inference,
        data,
        (store, study_id),
        eval.clone(),
        fp_config,
        false,
        0,
    )?;
    if session.specs.is_empty() {
        return Ok(GateResult::Passed(Vec::new()));
    }
    session.fill_missing(data, store, None)?;
    let ctx = EvalContext::load(data, eval, session.warmup)?;
    let signals = aligned_signals(
        training.resident_view().expect("training view"),
        ctx.0,
        signals,
    )?;
    let (panel, fp) = ctx.extract_fingerprint_from_signals(&signals, eval, &session.fp_config)?;
    let check = session.check(
        data,
        None,
        Candidate { panel, fp },
        gate.max_abs_rank_corr,
        1,
    )?;
    if let Some(hit) = check
        .matches
        .into_iter()
        .find(|m| m.abs_mean_rank_corr >= gate.max_abs_rank_corr)
    {
        return Ok(GateResult::Duplicate(hit));
    }
    Ok(GateResult::Passed(session.specs.into_keys().collect()))
}

impl<'s> Session<'s> {
    fn new(
        inference: Inference<'s>,
        data: &mut DataEngine,
        (store, study_id): (&FactorStore, i64),
        eval_config: EvalConfig,
        fp_config: FingerprintConfig,
        force: bool,
        mut max_warmup: usize,
    ) -> Result<(Self, String), Failure> {
        let accepted = store.list_factors(&ListFactorsQuery {
            study_id: Some(study_id),
            status: Some(FactorStatus::Accepted),
            limit: usize::MAX,
            ..Default::default()
        })?;
        let mut specs = BTreeMap::new();
        for item in accepted {
            let spec = EvalInput::registered(store, Some(study_id), &item.factor, &eval_config)?;
            max_warmup = max_warmup.max(warmup(&spec)?);
            specs.insert(item.factor.id, spec);
        }
        let grid = EvalContext::load(data, &eval_config, max_warmup)?;
        let hash = grid.fingerprint_config_hash(&eval_config, &fp_config);
        let expected = grid.fingerprint_dimensions(&fp_config);
        let mut fingerprints = BTreeMap::new();
        if !force {
            let ids = specs.keys().copied().collect::<Vec<_>>();
            for row in store.load_raw_fingerprint_rows(&hash, &ids)? {
                let (id, fp) = row.decode()?;
                if (fp.security_count, fp.sample_days) == expected {
                    fingerprints.insert(id, fp);
                }
            }
        }
        Ok((
            Self {
                inference,
                shared: data.shared().clone(),
                warmup: max_warmup,
                eval_config,
                fp_config,
                specs,
                fingerprints,
            },
            hash,
        ))
    }

    fn panel(&self, ctx: &EvalContext, input: &EvalInput) -> Result<NeutralizedPanel, Failure> {
        let signals = match input {
            EvalInput::Expr(spec) => {
                return Ok(ctx.extract_neutralized_panel(spec, &self.eval_config)?);
            }
            EvalInput::Gru(spec) => {
                let mut engine = DataEngine::from(self.shared.new_session());
                let values =
                    gru::signals(self.inference.layout, &mut engine, &self.eval_config, spec)?;
                let signals = aligned_signals(
                    engine.resident_view().expect("GRU inference view"),
                    ctx.0,
                    &values,
                )?;
                return Ok(ctx.extract_neutralized_panel_from_signals(&signals, &self.eval_config)?);
            }
            EvalInput::Lgbm(spec) => {
                let bytes = qsuite_storage::blobs::read_blob(
                    &self.inference.layout.blobs_dir(),
                    &spec.model_blob_sha256,
                )
                .map_err(|e| Failure(2, e.to_string()))?;
                let models = qsuite_combine::decode_fold_models_blob(&bytes)
                    .map_err(|e| Failure(2, e.to_string()))?;
                let rows = qsuite_combine::predict_on_view(
                    ctx.0,
                    spec.combine_config.preprocess,
                    &spec.checked_inputs()?,
                    &models,
                    self.inference.library_path,
                )?;
                qsuite_combine::signal_matrix(ctx, rows)
            }
        };
        Ok(ctx.extract_neutralized_panel_from_signals(&signals, &self.eval_config)?)
    }

    fn prepare<'a, 'b>(
        &self,
        data: &'a mut DataEngine,
        specs: impl IntoIterator<Item = &'b EvalInput>,
    ) -> Result<EvalContext<'a>, Failure> {
        let mut fields = FieldSet::new();
        for spec in specs {
            match spec {
                EvalInput::Expr(expr) => fields = fields.union(&FieldSet::from_factor(expr)?),
                EvalInput::Lgbm(model) => fields = fields.union(&combine::fields(model)?),
                EvalInput::Gru(_) => {}
            }
        }
        Ok(EvalContext::prepare(
            data,
            &self.eval_config,
            self.warmup,
            fields,
        )?)
    }

    fn fill_missing(
        &mut self,
        data: &mut DataEngine,
        store: &FactorStore,
        candidate: Option<&EvalInput>,
    ) -> Result<(usize, Option<Candidate>), Failure> {
        let missing: Vec<_> = self
            .specs
            .iter()
            .filter(|(id, _)| !self.fingerprints.contains_key(id))
            .collect();
        if missing.is_empty() && candidate.is_none() {
            return Ok((0, None));
        }
        let ctx = self.prepare(data, missing.iter().map(|(_, spec)| *spec).chain(candidate))?;
        let computed = evaluate_batch(missing, self.inference.workers, |(id, spec)| {
            let fp = match spec {
                EvalInput::Expr(expr) => {
                    ctx.extract_fingerprint(expr, &self.eval_config, &self.fp_config)?
                }
                _ => ctx.fingerprint_from_panel(
                    &self.panel(&ctx, spec)?,
                    &self.eval_config,
                    &self.fp_config,
                ),
            };
            Ok::<_, Failure>((*id, fp))
        })
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
        let panel = candidate
            .map(|spec| self.panel(&ctx, spec))
            .transpose()?
            .map(|panel| Candidate {
                fp: ctx.fingerprint_from_panel(&panel, &self.eval_config, &self.fp_config),
                panel,
            });
        store.upsert_fingerprints(
            &computed
                .iter()
                .map(|(id, fp)| (*id, fp))
                .collect::<Vec<_>>(),
        )?;
        let built = computed.len();
        self.fingerprints.extend(computed);
        Ok((built, panel))
    }

    fn check(
        &self,
        data: &mut DataEngine,
        id: Option<i64>,
        candidate: Candidate,
        threshold: f64,
        top: usize,
    ) -> Result<CheckReport, Failure> {
        let existing: Vec<_> = self
            .fingerprints
            .iter()
            .filter(|(other, _)| Some(**other) != id)
            .map(|(&id, fp)| (id, fp))
            .collect();
        let Candidate {
            panel,
            fp: candidate,
        } = candidate;
        let coarse = coarse_screen(&candidate, &existing, threshold, &self.fp_config)?;
        let mut matches = Vec::<Match>::with_capacity(coarse.len());
        if !coarse.is_empty() {
            let ctx = self.prepare(data, coarse.iter().map(|hit| &self.specs[&hit.id]))?;
            matches = evaluate_batch(coarse.iter().collect(), self.inference.workers, |hit| {
                let other = self.panel(&ctx, &self.specs[&hit.id])?;
                Ok::<_, Failure>(Match::from(exact_rank_corr(hit.id, &panel, &other)?))
            })
            .into_iter()
            .collect::<Result<_, _>>()?;
        }
        matches.sort_by(|a, b| {
            b.abs_mean_rank_corr
                .total_cmp(&a.abs_mean_rank_corr)
                .then(a.id.cmp(&b.id))
        });
        let max_abs_corr = matches.first().map_or(0.0, |m| m.abs_mean_rank_corr);
        matches.truncate(top);
        Ok(CheckReport {
            is_duplicate: !coarse.is_empty() && max_abs_corr >= threshold,
            threshold,
            max_abs_corr,
            coarse_candidates: coarse.len(),
            matches,
        })
    }

    fn audit(&self, data: &mut DataEngine, threshold: f64) -> Result<Vec<AuditPair>, Failure> {
        let existing: Vec<_> = self.fingerprints.iter().map(|(&id, fp)| (id, fp)).collect();
        let mut edges = BTreeMap::<i64, Vec<i64>>::new();
        let mut ids = BTreeSet::new();
        for (index, &(lhs, fp)) in existing.iter().enumerate() {
            for hit in coarse_screen(fp, &existing[index + 1..], threshold, &self.fp_config)? {
                ids.extend([lhs, hit.id]);
                edges.entry(hit.id).or_default().push(lhs);
            }
        }
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ctx = self.prepare(data, ids.iter().map(|id| &self.specs[id]))?;
        let mut panels = BTreeMap::new();
        let mut pairs = Vec::new();
        let mut remaining = BTreeMap::new();
        for &lhs in edges.values().flatten() {
            *remaining.entry(lhs).or_insert(0usize) += 1;
        }
        for chunk in ids
            .into_iter()
            .collect::<Vec<_>>()
            .chunks(self.inference.workers)
        {
            let batch = evaluate_batch(chunk.to_vec(), self.inference.workers, |id| {
                self.panel(&ctx, &self.specs[&id]).map(|p| (id, p))
            });
            for result in batch {
                let (rhs, panel) = result?;
                for &lhs_id in edges.get(&rhs).into_iter().flatten() {
                    let result = exact_rank_corr(rhs, &panels[&lhs_id], &panel)?;
                    if result.abs_mean_rank_corr >= threshold {
                        pairs.push(AuditPair {
                            lhs_id,
                            rhs: result.into(),
                        });
                    }
                    let count = remaining.get_mut(&lhs_id).expect("pending comparisons");
                    *count -= 1;
                    if *count == 0 {
                        panels.remove(&lhs_id);
                    }
                }
                if remaining.contains_key(&rhs) {
                    panels.insert(rhs, panel);
                }
            }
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
