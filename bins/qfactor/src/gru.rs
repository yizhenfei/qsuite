use super::{EvalOptions, Failure, dedup, report};
use clap::{Args, Subcommand};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{EvalConfig, EvalContext, EvalTiming, FactorEvalReport, FingerprintConfig};
use qsuite_factor::{FactorSpec, check_factor};
use qsuite_factor_store::{
    CreateGruFactorInput, CreateGruMiningAttemptInput, CreateGruMiningRunInput, FactorGruSpec,
    FactorKind, FactorRecord, FactorSource, FactorStatus, FactorStore, FactorStoreError,
    GruExtraFactorSnapshot, GruMiningOutcome, GruMiningRunRecord, GruMiningRunStatus, PhaseKind,
    StudyRecord, UpdateGruMiningRunInput, migrate_factor_schema, validate_factor_name,
};
use qsuite_gru::{
    BuiltinFeatureSet, DevicePreference, FeaturePreprocess, GruError, GruHyperParams, GruLoss,
    GruMineCandidate, GruMineConfig, GruTrainConfig, GruTrainOutput, GruTypeError, LabelMode,
    WindowMode, decode_gru_models_blob, encode_gru_models_blob, gru_inference_warmup,
    predict_gru_signals, run_gru_train_cancellable,
};
use qsuite_storage::{
    StorageLayout,
    blobs::{put_blob, read_blob},
    sqlite::{SqliteConfig, SqlitePool},
};
use qsuite_worker_proto::gate::evaluate_quality_gate;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    fs,
    io::{self, Write},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

#[derive(Args)]
pub(super) struct GruArgs {
    #[command(subcommand)]
    command: GruCommand,
}

#[derive(Subcommand)]
enum GruCommand {
    Train(Box<TrainArgs>),
    Mine(MineArgs),
}

#[derive(Args)]
struct TrainArgs {
    #[arg(value_name = "EXTRA_FACTORS")]
    extra_factors: Vec<String>,
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    desc: Option<String>,
    #[arg(long)]
    no_save: bool,
    #[command(flatten)]
    eval: EvalOptions,
    #[arg(long, default_value_t = GruTrainConfig::default().window_mode)]
    window_mode: WindowMode,
    #[arg(long, default_value_t = GruTrainConfig::default().train_window)]
    train_window: usize,
    #[arg(long, default_value_t = GruTrainConfig::default().valid_window)]
    valid_window: usize,
    #[arg(long, default_value_t = GruTrainConfig::default().retrain_every)]
    retrain_every: usize,
    #[arg(long)]
    embargo_days: Option<usize>,
    #[arg(long, default_value_t = GruTrainConfig::default().label_horizon)]
    label_horizon: usize,
    #[arg(long, default_value_t = GruTrainConfig::default().label_mode)]
    label_mode: LabelMode,
    #[arg(long, default_value_t = GruTrainConfig::default().preprocess)]
    preprocess: FeaturePreprocess,
    #[arg(long, default_value = "price_volume_std", value_parser = parse_choice::<BuiltinFeatureSet>)]
    feature_set: BuiltinFeatureSet,
    #[arg(long, default_value_t = GruTrainConfig::default().seq_len)]
    seq_len: usize,
    #[arg(long, default_value_t = GruTrainConfig::default().min_valid_steps_ratio)]
    min_valid_steps_ratio: f64,
    #[arg(long, default_value_t = GruHyperParams::default().hidden_size)]
    hidden_size: usize,
    #[arg(long, default_value_t = GruHyperParams::default().num_layers)]
    num_layers: usize,
    #[arg(long, default_value_t = GruHyperParams::default().dropout)]
    dropout: f64,
    #[arg(long, default_value = "ic_loss", value_parser = parse_choice::<GruLoss>)]
    loss: GruLoss,
    #[arg(long, default_value_t = GruHyperParams::default().epochs)]
    epochs: usize,
    #[arg(long, default_value_t = GruHyperParams::default().early_stopping_patience)]
    early_stopping_patience: usize,
    #[arg(long, default_value_t = GruHyperParams::default().learning_rate)]
    learning_rate: f64,
    #[arg(long, default_value_t = GruHyperParams::default().weight_decay)]
    weight_decay: f64,
    #[arg(long, default_value_t = GruHyperParams::default().grad_clip, allow_negative_numbers = true)]
    grad_clip: f64,
    #[arg(long, default_value_t = GruHyperParams::default().days_per_batch)]
    days_per_batch: usize,
    #[arg(long, value_delimiter = ',', default_value = "42")]
    seeds: Vec<u64>,
    #[arg(long, default_value = "auto", value_parser = parse_choice::<DevicePreference>)]
    device: DevicePreference,
    #[arg(long)]
    json: Option<PathBuf>,
    #[arg(long)]
    daily_csv: Option<PathBuf>,
    #[arg(long)]
    ic_csv: Option<PathBuf>,
}

fn parse_choice<T: DeserializeOwned>(raw: &str) -> Result<T, serde_json::Error> {
    serde_json::from_value(Value::String(raw.into()))
}

impl TrainArgs {
    fn config(&self) -> GruTrainConfig {
        GruTrainConfig {
            window_mode: self.window_mode,
            train_window: self.train_window,
            valid_window: self.valid_window,
            retrain_every: self.retrain_every,
            embargo_days: self.embargo_days,
            label_horizon: self.label_horizon,
            label_mode: self.label_mode,
            preprocess: self.preprocess,
            feature_set: self.feature_set,
            seq_len: self.seq_len,
            min_valid_steps_ratio: self.min_valid_steps_ratio,
            gru: GruHyperParams {
                hidden_size: self.hidden_size,
                num_layers: self.num_layers,
                dropout: self.dropout,
                loss: self.loss,
                epochs: self.epochs,
                early_stopping_patience: self.early_stopping_patience,
                learning_rate: self.learning_rate,
                weight_decay: self.weight_decay,
                grad_clip: self.grad_clip,
                days_per_batch: self.days_per_batch,
                seeds: self.seeds.clone(),
                device: self.device,
                ..GruHyperParams::default()
            },
        }
    }
}

#[derive(Args)]
struct MineArgs {
    #[arg(long)]
    mine_config: PathBuf,
    #[arg(long)]
    max_trials: Option<usize>,
    #[arg(long)]
    max_accepted: Option<usize>,
    #[arg(long)]
    resume: Option<i64>,
    #[arg(long, value_parser = parse_choice::<DevicePreference>)]
    device: Option<DevicePreference>,
    #[arg(long)]
    dry_run: bool,
    #[arg(long)]
    json: bool,
}

impl From<GruError> for Failure {
    fn from(error: GruError) -> Self {
        match error {
            GruError::Eval(error) => error.into(),
            GruError::Factor(error) => error.into(),
            GruError::Contract(_)
            | GruError::InvalidConfig(_)
            | GruError::DeviceUnavailable(..) => Self(1, error.to_string()),
            _ => Self(2, error.to_string()),
        }
    }
}

impl From<GruTypeError> for Failure {
    fn from(error: GruTypeError) -> Self {
        Self(1, error.to_string())
    }
}

struct ExtraFactors {
    specs: Vec<FactorSpec>,
    snapshots: Vec<GruExtraFactorSnapshot>,
}

impl ExtraFactors {
    fn resolve(
        store: &FactorStore,
        study: Option<&StudyRecord>,
        targets: &[String],
    ) -> Result<Self, Failure> {
        let mut extras = Self {
            specs: Vec::new(),
            snapshots: Vec::new(),
        };
        let mut seen = HashSet::new();
        for target in targets {
            let factor = store.get_factor_in_study(study.map(|s| s.id), target)?;
            if factor.kind != FactorKind::Expr {
                return Err(Failure(
                    1,
                    format!(
                        "GRU extra factor {target:?} has kind {}. Expected an expr factor",
                        factor.kind
                    ),
                ));
            }
            if seen.insert(factor.id) {
                let spec = FactorSpec::parse_toml(&factor.expr_toml)?;
                let checked = check_factor(&spec)?;
                extras.specs.push(spec);
                extras.snapshots.push(GruExtraFactorSnapshot {
                    id: Some(factor.id),
                    name: factor.name.unwrap_or_else(|| format!("#{}", factor.id)),
                    expr_hash: checked.expr_hash,
                    warmup_days: checked.warmup_days,
                    expr_toml: factor.expr_toml,
                });
            }
        }
        Ok(extras)
    }
}

pub(super) fn execute(
    args: GruArgs,
    target: Option<&str>,
    sqlite: &SqliteConfig,
    inference: dedup::Inference<'_>,
    data: &mut DataEngine,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), Failure> {
    let save = match &args.command {
        GruCommand::Train(args) => !args.no_save,
        GruCommand::Mine(args) => !args.dry_run,
    };
    let path = inference.layout.db_path();
    let store = if save {
        FactorStore::from_pool(SqlitePool::open_with_init(
            &path,
            sqlite,
            2,
            migrate_factor_schema,
        )?)
    } else {
        FactorStore::open_cli_lazy(path, sqlite)
    };
    let study = match store.resolve_study(target) {
        Ok(study) => Some(study),
        Err(FactorStoreError::StudyNotFound(_)) if !save && target.is_none() => None,
        Err(e) => return Err(e.into()),
    };
    if save
        && !study
            .as_ref()
            .is_some_and(|s| s.is_phase_active(PhaseKind::FactorMining))
    {
        return Err(Failure(1, "factor_mining phase is not active".into()));
    }
    let cli = GruCli {
        inference,
        store: &store,
        study: study.as_ref(),
    };
    match args.command {
        GruCommand::Train(args) => train(*args, &cli, data, out),
        GruCommand::Mine(args) => mine(args, &cli, data, out, err),
    }
}

struct GruCli<'a> {
    inference: dedup::Inference<'a>,
    store: &'a FactorStore,
    study: Option<&'a StudyRecord>,
}

fn train(
    args: TrainArgs,
    cli: &GruCli,
    data: &mut DataEngine,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    if !args.no_save
        && let Some(name) = &args.name
    {
        validate_factor_name(name)?;
    }
    let extras = ExtraFactors::resolve(cli.store, cli.study, &args.extra_factors)?;
    let config = args.config();
    config.validate(extras.specs.len())?;
    let eval = args
        .eval
        .resolve(
            cli.study,
            cli.study.map(|s| s.current_segment_seq),
            true,
            vec![],
        )?
        .config;
    let result = qsuite_gru::run_gru_train_with_fingerprint(
        data,
        &extras.specs,
        &eval,
        &config,
        (!args.no_save).then_some(&FingerprintConfig::default()),
    )?;
    if !args.no_save {
        let saved = cli.archive(
            &result,
            &config,
            &extras,
            Registration::Manual {
                name: args.name.as_deref(),
                description: args.desc.as_deref(),
            },
        )?;
        report::record(out, &saved.expect("manual registration has no gate"))?;
    }
    if let Some(path) = args.json {
        report::export(path, |out| {
            report::json(
                out,
                &json!({
                    "spec_hash": result.spec_hash,
                    "gru_config": config,
                    "extra_factors": extras.snapshots,
                    "folds": result.folds,
                    "oos_predicted_cells": result.oos_predicted_cells,
                    "eval": result.eval,
                }),
            )
        })?;
    }
    report::exports(&result.eval, None, args.daily_csv, args.ic_csv)?;
    writeln!(
        out,
        "Folds: {}\nOOS predicted cells: {}",
        result.folds.len(),
        result.oos_predicted_cells
    )?;
    report::evaluation(
        out,
        &result.eval,
        args.name.as_deref().unwrap_or("GRU"),
        None,
    )?;
    Ok(())
}

enum Registration<'a> {
    Manual {
        name: Option<&'a str>,
        description: Option<&'a str>,
    },
    Mined(CreateGruMiningAttemptInput<'a>, &'a [i64]),
}

impl GruCli<'_> {
    fn archive(
        &self,
        result: &GruTrainOutput,
        config: &GruTrainConfig,
        extras: &ExtraFactors,
        registration: Registration<'_>,
    ) -> Result<Option<FactorRecord>, Failure> {
        let study = self.study.expect("saving requires a study");
        let bundle = encode_gru_models_blob(&result.fold_models)?;
        use sha2::{Digest, Sha256};
        let sha = format!("{:x}", Sha256::digest(&bundle));
        let (name, description, attempt, accepted_ids) = match registration {
            Registration::Manual { name, description } => (name, description, None, None),
            Registration::Mined(attempt, ids) => (None, None, Some(attempt), Some(ids)),
        };
        let base = format!("gru_{}", &result.spec_hash[..8]);
        for suffix in 1.. {
            let generated = if suffix == 1 {
                base.clone()
            } else {
                format!("{base}_{suffix}")
            };
            let input = CreateGruFactorInput {
                name: if attempt.is_some() {
                    Some(&generated)
                } else {
                    name
                },
                description,
                study_id: Some(study.id),
                segment_seq: Some(study.current_segment_seq),
                source: if attempt.is_some() {
                    FactorSource::Gru
                } else {
                    FactorSource::Manual
                },
                status: if attempt.is_some() {
                    FactorStatus::Accepted
                } else {
                    FactorStatus::Evaluated
                },
                model_blob_sha256: &sha,
                factor_set_id: None,
                gru_config: config,
                extra_factors: &extras.snapshots,
                folds: &result.folds,
                oos_predicted_cells: result.oos_predicted_cells,
                report: &result.eval,
                fingerprint: result.fingerprint.as_ref(),
            };
            let saved = self.store.write_tx(|tx| {
                if let Some(ids) = accepted_ids {
                    let mut stmt = tx.prepare(
                        "SELECT factor_id FROM study_factors
                         WHERE study_id=?1 AND status='accepted' ORDER BY factor_id",
                    )?;
                    let current = stmt
                        .query_map([study.id], |row| row.get::<_, i64>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    if current != ids {
                        return Ok(None);
                    }
                }
                let new_model = !tx
                    .prepare("SELECT 1 FROM factors WHERE expr_hash=?1")?
                    .exists([&result.spec_hash])?;
                let (factor, _) =
                    FactorStore::create_gru_factor_in(tx, &self.store.blobs_dir(), input)?;
                if let Some(attempt) = attempt {
                    FactorStore::record_gru_mining_attempt_in(
                        tx,
                        CreateGruMiningAttemptInput {
                            factor_id: Some(factor.id),
                            ..attempt
                        },
                    )?;
                }
                if new_model {
                    put_blob(&self.inference.layout.blobs_dir(), &bundle)?;
                }
                Ok(Some(factor))
            });
            match saved {
                Err(FactorStoreError::DuplicateName { .. }) if attempt.is_some() => continue,
                result => return result.map_err(Into::into),
            }
        }
        unreachable!()
    }
}
pub(super) fn warmup_days(spec: &FactorGruSpec) -> usize {
    gru_inference_warmup(
        &spec.gru_config,
        spec.extra_factors.iter().map(|extra| extra.warmup_days),
    )
}

pub(super) fn signals(
    layout: &StorageLayout,
    engine: &mut DataEngine,
    eval: &EvalConfig,
    spec: &FactorGruSpec,
) -> Result<Vec<f64>, Failure> {
    let extras = spec
        .extra_factors
        .iter()
        .map(|s| FactorSpec::parse_toml(&s.expr_toml))
        .collect::<Result<Vec<_>, _>>()?;
    let bytes = read_blob(&layout.blobs_dir(), &spec.model_blob_sha256)
        .map_err(|e| Failure(2, e.to_string()))?;
    let models = decode_gru_models_blob(&bytes).map_err(|e| Failure(2, e.to_string()))?;
    let mut config = spec.gru_config.clone();
    config.gru.device = DevicePreference::Auto;
    Ok(predict_gru_signals(
        engine, eval, &extras, &config, &models,
    )?)
}

pub(super) fn evaluate(
    layout: &StorageLayout,
    engine: &mut DataEngine,
    config: &EvalConfig,
    factor: &FactorRecord,
    spec: &FactorGruSpec,
) -> Result<(FactorEvalReport, EvalTiming), Failure> {
    let stage = Instant::now();
    let values = signals(layout, engine, config, spec)?;
    let ctx = EvalContext(engine.resident_view().expect("GRU inference view"));
    let result =
        ctx.evaluate_signal_matrix(&values, &factor.expr_hash, warmup_days(spec), config)?;
    let load = &ctx.load_timing;
    Ok((
        result,
        EvalTiming {
            total_us: report::elapsed_us(stage),
            load_metadata_us: load.load_metadata_us,
            panel_load: load.panel_load.clone(),
            build_universe_mask_us: load.build_universe_mask_us,
            ..Default::default()
        },
    ))
}

pub(super) fn model_count(spec: &FactorGruSpec) -> usize {
    spec.folds.iter().map(|fold| fold.seeds.len()).sum()
}

pub(super) fn show(out: &mut dyn Write, spec: &FactorGruSpec) -> io::Result<()> {
    writeln!(
        out,
        "\nGRU training\nPeriod: {}..{}\nUniverse: {}\nBenchmark: {}\nMin list days: {}\nOOS predicted cells: {}",
        spec.train_start_date,
        spec.train_end_date,
        spec.train_universe,
        spec.train_benchmark,
        spec.train_min_list_days,
        spec.oos_predicted_cells
    )?;
    report::json(out, &spec.gru_config)?;
    writeln!(out, "Model blob: {}", spec.model_blob_sha256)?;
    writeln!(
        out,
        "Saved models: {}\n\nWalk-forward folds ({})",
        model_count(spec),
        spec.folds.len()
    )?;
    let rows = spec
        .folds
        .iter()
        .flat_map(|fold| {
            fold.seeds.iter().map(move |seed| {
                vec![
                    fold.fold_index.to_string(),
                    seed.seed.to_string(),
                    format!("{}..{}", fold.train_start, fold.train_end),
                    fold.valid_start
                        .zip(fold.valid_end)
                        .map_or_else(|| "-".into(), |(start, end)| format!("{start}..{end}")),
                    format!("{}..{}", fold.pred_start, fold.pred_end),
                    format!(
                        "{}/{}/{}",
                        fold.train_samples, fold.valid_samples, fold.pred_samples
                    ),
                    format!("{}/{}", seed.best_epoch, seed.epochs_run),
                    report::number(seed.best_valid_loss),
                ]
            })
        })
        .collect::<Vec<_>>();
    use report::Align::{Left, Right};
    report::write_table(
        out,
        &[
            ("Fold", Right),
            ("Seed", Right),
            ("Training", Left),
            ("Validation", Left),
            ("Prediction", Left),
            ("Train/Valid/Pred samples", Right),
            ("Best/Run epochs", Right),
            ("Valid loss", Right),
        ],
        &rows,
    )
}

fn mine(
    args: MineArgs,
    cli: &GruCli,
    data: &mut DataEngine,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), Failure> {
    let raw = fs::read_to_string(&args.mine_config)
        .map_err(|error| Failure(1, format!("{}: {error}", args.mine_config.display())))?;
    let mut parsed = raw
        .parse::<toml::Table>()
        .map_err(|e| Failure(1, e.to_string()))?;
    if let Some(gate) = parsed.get_mut("gate2").and_then(toml::Value::as_table_mut)
        && let Some(value) = gate.remove("max_abs_corr")
        && gate.insert("max_abs_rank_corr".into(), value).is_some()
    {
        return Err(Failure(1, "duplicate gate2 correlation threshold".into()));
    }
    let mut config: GruMineConfig = toml::Value::Table(parsed)
        .try_into()
        .map_err(|e: toml::de::Error| Failure(1, e.to_string()))?;
    if let Some(max_trials) = args.max_trials {
        config.search.max_trials = max_trials;
    }
    if let Some(max_accepted) = args.max_accepted {
        config.search.max_accepted = max_accepted;
    }
    if let Some(device) = args.device {
        config.search.device = device;
    }
    let eval = config.eval.to_eval_config()?;
    if let Some(study) = cli.study {
        super::study_dates(
            study,
            study.current_segment_seq,
            true,
            Some(eval.start),
            eval.end,
        )?;
    }
    let hash = config.config_hash()?;
    let extras = ExtraFactors::resolve(cli.store, cli.study, &config.search.extra_factors)?;
    let candidates = config.expand_candidates()?;
    if args.dry_run {
        if args.json {
            return Ok(report::json(
                out,
                &json!({
                    "config_hash": hash, "candidates": candidates, "extra_factors": extras.snapshots,
                }),
            )?);
        }
        writeln!(out, "Candidates: {}\nConfig hash: {hash}", candidates.len())?;
        use report::Align::{Left, Right};
        let rows = candidates
            .iter()
            .map(|candidate| {
                let cfg = &candidate.train_config;
                vec![
                    candidate.trial_index.to_string(),
                    format!("{:?}", cfg.feature_set),
                    cfg.seq_len.to_string(),
                    cfg.gru.hidden_size.to_string(),
                    cfg.gru.num_layers.to_string(),
                    cfg.gru.dropout.to_string(),
                    format!("{:?}", cfg.gru.loss),
                    cfg.label_horizon.to_string(),
                    cfg.gru.learning_rate.to_string(),
                    format!("{:?}", cfg.gru.seeds),
                ]
            })
            .collect::<Vec<_>>();
        return Ok(report::write_table(
            out,
            &[
                ("Trial", Right),
                ("Feature set", Left),
                ("Seq len", Right),
                ("Hidden size", Right),
                ("Layers", Right),
                ("Dropout", Right),
                ("Loss", Left),
                ("Label horizon", Right),
                ("Learning rate", Right),
                ("Seeds", Left),
            ],
            &rows,
        )?);
    }

    let stop = Arc::new(AtomicBool::new(false));
    let _signals = listen_for_stop(stop.clone())?;
    let study = cli.study.expect("mining requires a study");
    let effective = toml::to_string(&config).map_err(|e| Failure(1, e.to_string()))?;
    let run = cli.start_run(
        args.resume,
        CreateGruMiningRunInput {
            study_id: Some(study.id),
            segment_seq: Some(study.current_segment_seq),
            config_hash: &hash,
            config_toml: &effective,
            trials_total: candidates.len(),
        },
    )?;
    let trials = Trials {
        cli,
        study_id: study.id,
        eval: &eval,
        config: &config,
        extras: &extras,
        stop: &stop,
    };
    let result = trials.run(data, &run, candidates, err);
    let status = if result.is_err() {
        GruMiningRunStatus::Failed
    } else if stop.load(Ordering::Relaxed) {
        GruMiningRunStatus::Stopped
    } else {
        GruMiningRunStatus::Completed
    };
    let updated = cli.store.update_gru_mining_run(UpdateGruMiningRunInput {
        run_id: run.id,
        status,
        error_message: result.as_ref().err().map(|e| e.1.clone()),
    });
    result?;
    let run = updated?;
    if args.json {
        report::json(
            out,
            &json!({"run":run,"attempts":cli.store.list_gru_mining_attempts(run.id)?}),
        )?;
    } else {
        writeln!(
            out,
            "GRU mining run #{} {}: trials_completed={} total_accepted={}",
            run.id, run.status, run.trials_completed, run.total_accepted
        )?;
    }
    Ok(())
}

fn listen_for_stop(stop: Arc<AtomicBool>) -> Result<tokio::runtime::Runtime, Failure> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_io()
        .build()?;
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let _guard = runtime.enter();
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        runtime.spawn(async move {
            tokio::select! {
                _=interrupt.recv()=>{},
                _=terminate.recv()=>{},
            }
            stop.store(true, Ordering::Relaxed);
        });
    }
    #[cfg(not(unix))]
    runtime.spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            stop.store(true, Ordering::Relaxed);
        }
    });
    Ok(runtime)
}

impl GruCli<'_> {
    fn start_run(
        &self,
        resume: Option<i64>,
        input: CreateGruMiningRunInput<'_>,
    ) -> Result<GruMiningRunRecord, Failure> {
        if let Some(id) = resume {
            let run = self.store.get_gru_mining_run(id)?;
            if run.study_id != input.study_id || run.segment_seq != input.segment_seq {
                return Err(Failure(
                    1,
                    format!("study or segment mismatch for GRU mining run #{id}"),
                ));
            }
            if run.config_hash != input.config_hash {
                return Err(Failure(
                    1,
                    format!("config_hash mismatch for GRU mining run #{id}"),
                ));
            }
        }
        Ok(self.store.write_tx(|tx| {
            let run_id = if let Some(id) = resume {
                let changed = tx.execute(
                    "UPDATE gru_mining_runs SET status='queued',trials_total=?1,config_toml=?2
                    WHERE id=?3 AND study_id=?4 AND segment_seq=?5 AND config_hash=?6
                    AND status IN ('stopped','completed','failed') AND trials_completed<=?1",
                    rusqlite::params![
                        input.trials_total,
                        input.config_toml,
                        id,
                        input.study_id,
                        input.segment_seq,
                        input.config_hash
                    ],
                )?;
                if changed != 1 {
                    return Err(FactorStoreError::Conflict(format!(
                        "cannot resume GRU mining run #{id} with this budget or status"
                    )));
                }
                id
            } else {
                FactorStore::create_gru_mining_run_in(tx, input)?.id
            };
            FactorStore::update_gru_mining_run_in(
                tx,
                UpdateGruMiningRunInput {
                    run_id,
                    status: GruMiningRunStatus::Running,
                    error_message: None,
                },
            )
        })?)
    }
}

struct Trials<'a> {
    cli: &'a GruCli<'a>,
    study_id: i64,
    eval: &'a EvalConfig,
    config: &'a GruMineConfig,
    extras: &'a ExtraFactors,
    stop: &'a AtomicBool,
}

impl Trials<'_> {
    fn run(
        &self,
        data: &mut DataEngine,
        run: &GruMiningRunRecord,
        candidates: Vec<GruMineCandidate>,
        err: &mut dyn Write,
    ) -> Result<(), Failure> {
        writeln!(err, "GRU mining run #{} running", run.id)?;
        let store = self.cli.store;
        let previous = store.list_gru_mining_attempts(run.id)?;
        let mut attempted: HashSet<_> = previous.iter().map(|a| a.spec_hash.clone()).collect();
        let completed: HashSet<_> = previous.iter().map(|a| a.trial_index).collect();
        let mut accepted = run.total_accepted;
        if accepted >= self.config.search.max_accepted || completed.len() == candidates.len() {
            return Ok(());
        }
        let hashes: Vec<_> = self
            .extras
            .snapshots
            .iter()
            .map(|s| s.expr_hash.as_str())
            .collect();
        let grid = EvalContext::load(data, self.eval, 0)?;
        let end = *grid
            .eval_dates()
            .last()
            .ok_or_else(|| Failure(2, "no evaluation dates".into()))?;
        let latest = grid.latest_trade_date();
        let universe_avg = grid.avg_universe_size();
        for candidate in candidates {
            if self.stop.load(Ordering::Relaxed) || accepted >= self.config.search.max_accepted {
                break;
            }
            if completed.contains(&candidate.trial_index) {
                continue;
            }
            let hash = candidate
                .train_config
                .spec_hash(&hashes, self.eval, end, latest)?;
            let candidate_json =
                serde_json::to_string(&candidate).map_err(|e| Failure(3, e.to_string()))?;
            let started = Instant::now();
            let attempt = CreateGruMiningAttemptInput {
                run_id: run.id,
                trial_index: candidate.trial_index,
                factor_id: None,
                spec_hash: &hash,
                candidate_json: &candidate_json,
                outcome: GruMiningOutcome::HashDup,
                diagnostic_json: "{}",
                elapsed_ms: 0,
            };
            let existing = store.find_factor_by_hash_in_study(self.study_id, &hash)?;
            let (outcome, diagnostic) = if existing.is_some() || !attempted.insert(hash.clone()) {
                (
                    GruMiningOutcome::HashDup,
                    json!({"existing_factor_id":existing.map(|f|f.id)}),
                )
            } else {
                let Some(verdict) = self.evaluate(
                    data,
                    &candidate.train_config,
                    attempt,
                    started,
                    universe_avg,
                )?
                else {
                    break;
                };
                verdict
            };
            if outcome == GruMiningOutcome::Accepted {
                accepted += 1;
            } else {
                store.record_gru_mining_attempt(CreateGruMiningAttemptInput {
                    outcome,
                    diagnostic_json: &diagnostic.to_string(),
                    elapsed_ms: elapsed_ms(started),
                    ..attempt
                })?;
            }
            writeln!(
                err,
                "GRU mining run #{} trial {}: {}",
                run.id, candidate.trial_index, outcome
            )?;
        }
        Ok(())
    }

    fn evaluate(
        &self,
        data: &mut DataEngine,
        config: &GruTrainConfig,
        attempt: CreateGruMiningAttemptInput<'_>,
        started: Instant,
        universe_avg: f64,
    ) -> Result<Option<(GruMiningOutcome, Value)>, Failure> {
        use GruMiningOutcome::*;
        let gate = &self.config.gate2;
        let fp = FingerprintConfig {
            sample_days: gate.sample_days,
            coarse_margin: gate.coarse_margin,
            low_coverage_fallback: gate.low_coverage_fallback,
        };
        let output = match run_gru_train_cancellable(
            data,
            &self.extras.specs,
            self.eval,
            config,
            Some(&fp),
            self.stop,
        ) {
            Ok(result) => result,
            Err(GruError::Cancelled) => return Ok(None),
            Err(error) => return Ok(Some((TrainFailed, json!({"error":error.to_string()})))),
        };
        if output.spec_hash != attempt.spec_hash {
            return Err(Failure(2, "GRU training data changed during mining".into()));
        }
        let verdict = evaluate_quality_gate(&output.eval, universe_avg, &self.config.gate1);
        let diagnostic = json!(verdict);
        if !verdict.passed {
            return Ok(Some((Gate1Failed, diagnostic)));
        }
        while !self.stop.load(Ordering::Relaxed) {
            let ids = match dedup::check_gate(
                self.cli.inference,
                data,
                self.cli.store,
                self.study_id,
                self.eval,
                gate,
                &output.oos_signals,
            )? {
                dedup::GateResult::Duplicate(conflict) => {
                    return Ok(Some((
                        Gate2Dup,
                        json!({"conflict_factor_id": conflict.id, "abs_mean_rank_corr": conflict.abs_mean_rank_corr}),
                    )));
                }
                dedup::GateResult::Passed(ids) => ids,
            };
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            let registration = Registration::Mined(
                CreateGruMiningAttemptInput {
                    outcome: Accepted,
                    diagnostic_json: &diagnostic.to_string(),
                    elapsed_ms: elapsed_ms(started),
                    ..attempt
                },
                &ids,
            );
            match self.cli.archive(&output, config, self.extras, registration) {
                Ok(Some(_)) => return Ok(Some((Accepted, diagnostic))),
                Ok(None) => continue,
                Err(error) => {
                    if let Some(existing) = self
                        .cli
                        .store
                        .find_factor_by_hash_in_study(self.study_id, attempt.spec_hash)?
                    {
                        return Ok(Some((HashDup, json!({"existing_factor_id":existing.id}))));
                    }
                    return Err(error);
                }
            }
        }
        Ok(None)
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}
