//! On-demand projections and the optional post-combine diagnostic share one analyzer.
use super::*;
use qsuite_core::cne5::Cne5ReturnKind;
use qsuite_eval::{
    EvalError, ExecPriceMode, UniverseSpec,
    cne5::{analyze, screen, spec_hash},
};
use qsuite_risk_cne5::codec::encode_daily;

impl KernelSession<'_> {
    pub(super) fn screen_cne5(
        &mut self,
        req: ScreenCne5Batch,
        stop: &AtomicBool,
    ) -> Result<ScreenCne5Output, ProtoError> {
        let end = req.validate()?;
        check_stop(stop)?;
        let pinned = self.data.verify_pinned_manifest()?;
        let store = self.data.open_pinned_store(pinned.as_str())?;
        let cne5_spec_hash = spec_hash(
            &store.read_manifest().map_err(EvalError::from)?,
            &store.read_trading_calendar().map_err(EvalError::from)?,
            req.eval.start,
            end,
            req.ret_kind,
        )
        .map_err(ProtoError::Config)?;
        let _lease = self.lease_external(1, stop)?;
        let jobs = req
            .items
            .into_iter()
            .map(|(id, raw)| {
                check_stop(stop)?;
                let checked = super::curation::compile(&raw)?;
                if checked.warmup_days > req.warmup_days {
                    return Err(ProtoError::Invalid("insufficient CNE5 screen warmup"));
                }
                Ok((id, checked))
            })
            .collect::<Result<Vec<_>, ProtoError>>()?;
        let fields = FieldSet::from_batch(jobs.iter().map(|(_, checked)| checked));
        let mut prices = req.eval.clone();
        prices.exec_price = ExecPriceMode::Open;
        let ctx = EvalContext::prepare(self.data, &prices, req.warmup_days, fields)?;
        let n = ctx.eval_dates.len().saturating_sub(1);
        let width = ctx.securities().len();
        let first = ctx.first + usize::from(req.ret_kind == Cne5ReturnKind::C2c);
        let mut items = Vec::with_capacity(jobs.len());
        for chunk in jobs.chunks(ScreenCne5Batch::MAX_ITEMS) {
            let matrices = chunk
                .iter()
                .map(|(_, checked)| {
                    check_stop(stop)?;
                    Ok(qsuite_factor::evaluate_on_panel(checked, ctx.panel(), ctx.mask())?.values)
                })
                .collect::<Result<Vec<_>, ProtoError>>()?;
            let signals = matrices
                .iter()
                .map(|values| {
                    values
                        .get(first * width..(first + n) * width)
                        .ok_or(ProtoError::Invalid("short CNE5 signal matrix"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let result = screen(&store, &ctx, &prices, req.ret_kind, &signals, stop);
            check_stop(stop)?;
            items.extend(
                chunk
                    .iter()
                    .zip(result?)
                    .map(|((id, checked), metrics)| (*id, checked.expr_hash.clone(), metrics)),
            );
        }
        let out = ScreenCne5Output {
            eval_config_hash: ctx.base_eval_config_hash(&req.eval),
            ret_kind: req.ret_kind,
            cne5_spec_hash,
            items,
        };
        out.validate_metrics()?;
        Ok(out)
    }

    pub(super) fn eval_factor_cne5(
        &mut self,
        req: EvalFactorCne5Request,
        stop: &AtomicBool,
    ) -> Result<Cne5Output, ProtoError> {
        check_stop(stop)?;
        let mut eval = req.eval;
        let end = eval.end.unwrap_or(req.unlocked_end);
        if end > req.unlocked_end || end < eval.start || eval.universe == UniverseSpec::AllEtf {
            return Err(ProtoError::Invalid("invalid CNE5 study window or universe"));
        }
        if self.data.verify_pinned_manifest()?.as_str() != req.market_manifest {
            return Err(ProtoError::ManifestMismatch(
                "CNE5 market snapshot changed".into(),
            ));
        }
        let store = self.data.open_pinned_store(&req.market_manifest)?;
        let manifest = store.read_manifest().map_err(EvalError::from)?;
        let calendar = store.read_trading_calendar().map_err(EvalError::from)?;
        let spec = spec_hash(&manifest, &calendar, eval.start, end, req.ret_kind)
            .map_err(ProtoError::Config)?;
        eval.end = Some(end);
        // VWAP is a study simulation option. CNE5 forward outcomes always
        // settle on the specified open or close dates.
        let mut prices = eval.clone();
        prices.exec_price = ExecPriceMode::Open;
        let _lease = self.lease_external(1, stop)?;
        let mut model_data = self.data.fork_admitted_session();
        let expr = if let WireFactorSource::Expr { expr_toml } = &req.source {
            let effective =
                FactorSpec::parse_toml(expr_toml)?.with_param_overrides(&eval.param_overrides)?;
            let checked = check_factor(&effective)?;
            Some((effective, checked))
        } else {
            if !eval.param_overrides.is_empty() {
                return Err(ProtoError::Invalid(
                    "CNE5 parameter overrides require an expression",
                ));
            }
            None
        };
        let (warmup, fields) = expr.as_ref().map_or_else(
            || (0, FieldSet::new()),
            |(_, checked)| (checked.warmup_days, FieldSet::from_checked(checked)),
        );
        let ctx = EvalContext::prepare(self.data, &prices, warmup, fields)?;
        let n = ctx.eval_dates.len().saturating_sub(1);
        let width = ctx.securities().len();
        if n == 0 || width == 0 {
            return Err(ProtoError::Invalid("empty CNE5 evaluation grid"));
        }
        let first = ctx.first + usize::from(req.ret_kind == Cne5ReturnKind::C2c);
        let (matrix, params) = if let Some((effective, checked)) = expr {
            let mut values =
                qsuite_factor::evaluate_on_panel(&checked, ctx.panel(), ctx.mask())?.values;
            values.truncate((first + n) * width);
            values.drain(..first * width);
            (
                values,
                qsuite_eval::canonical_param_overrides(&effective, &eval.param_overrides),
            )
        } else {
            req.source.validate_combine_projection()?;
            let mut window = eval.clone();
            let offset = ctx.panel.eval_start_idx + first;
            let dates = &ctx.dates[offset..offset + n];
            window.start = dates[0];
            window.end = dates.last().copied();
            let rows = super::combine::compute_wire_source_signals_on_eval(
                &mut model_data,
                &window,
                &req.source,
                &req.blobs,
                self.lgbm_library_path,
                1,
                stop,
                1,
            )?;
            let columns: HashMap<_, _> = ctx
                .securities()
                .iter()
                .enumerate()
                .map(|(i, s)| (s.security_id, i))
                .collect();
            let mut values = vec![f64::NAN; n * width];
            for (t, date) in dates.iter().enumerate() {
                if let Some(day) = rows.get(date) {
                    for (id, v) in day {
                        if let Some(&i) = columns.get(id) {
                            values[t * width + i] = *v;
                        }
                    }
                }
            }
            (values, BTreeMap::new())
        };
        check_stop(stop)?;
        let result = analyze(&store, &ctx, &eval, req.ret_kind, &matrix, stop);
        check_stop(stop)?;
        let (summary, days) = result?;
        Ok(Cne5Output {
            summary,
            eval_config_hash: ctx.cne5_config_hash(&eval, &params),
            cne5_spec_hash: spec,
            start_date: eval.start,
            end_date: end,
            blobs: encode_daily(&days).map_err(ProtoError::Parse)?,
        })
    }
}

pub(super) fn attach_diagnostic(
    data: &DataEngine,
    eval: &EvalConfig,
    segment_start: qsuite_core::TradeDate,
    scope: Option<&str>,
    signals: &[f64],
    stop: &AtomicBool,
    blobs: &mut Vec<u8>,
) -> Result<(Option<Box<Cne5Attachment>>, Option<String>), ProtoError> {
    check_stop(stop)?;
    let attempt = || -> Result<_, ProtoError> {
        let source = data
            .resident_view()
            .ok_or(ProtoError::Invalid("missing combine view"))?;
        let store = data.open_pinned_store(source.manifest_id.as_str())?;
        let end = eval.end.unwrap_or(source.latest).min(source.latest);
        // The resident grid is bounded by the study segment used to train the model.
        // Its first execution can be later than the requested start (calendar warmup).
        if source
            .eval_dates()
            .first()
            .is_none_or(|d| *d < segment_start)
            || source.eval_dates().last().is_none_or(|d| *d > end)
        {
            return Err(ProtoError::Invalid(
                "CNE5 signals outside evaluation segment",
            ));
        }
        let kind = Cne5ReturnKind::O2o;
        let spec = spec_hash(
            &store.read_manifest().map_err(EvalError::from)?,
            &store.read_trading_calendar().map_err(EvalError::from)?,
            segment_start,
            end,
            kind,
        )
        .map_err(ProtoError::Config)?;
        let mut engine;
        let aligned;
        let mut prices = eval.clone();
        prices.end = Some(end);
        prices.exec_price = ExecPriceMode::Open;
        if let Some(scope) = scope {
            prices.scope_universe = Some(
                scope
                    .parse()
                    .map_err(|_| ProtoError::Invalid("invalid CNE5 projection universe"))?,
            );
        }
        let (ctx, values) = if eval.exec_price == ExecPriceMode::Open
            && prices.scope_universe == eval.scope_universe
            && source.scope_mask.is_some() == prices.scope_universe.is_some()
        {
            (EvalContext(source), signals)
        } else {
            engine = data.fork_admitted_session();
            let target = EvalContext::load(&mut engine, &prices, 0)?;
            aligned = qsuite_eval::aligned_signals(source, target.0, signals)?;
            (target, aligned.as_ref())
        };
        let prefix = ctx.first * ctx.securities().len();
        let values = values
            .get(prefix..)
            .ok_or(ProtoError::Invalid("short CNE5 signal matrix"))?;
        let (summary, days) = analyze(&store, &ctx, &prices, kind, values, stop)?;
        let bytes = encode_daily(&days).map_err(ProtoError::Parse)?;
        let output = Cne5Output {
            summary,
            eval_config_hash: ctx.base_eval_config_hash(&prices),
            cne5_spec_hash: spec,
            start_date: segment_start,
            end_date: end,
            blobs: Vec::new(),
        };
        Ok((output, bytes))
    };
    let result = attempt();
    check_stop(stop)?;
    match result {
        Ok((output, bytes)) => {
            let sha256 = sha256_hex(&bytes);
            let curve = attach_dedup_blob(blobs, &mut HashMap::new(), &sha256, &bytes)?;
            Ok((
                Some(Box::new(Cne5Attachment {
                    sha256,
                    curve,
                    output,
                })),
                None,
            ))
        }
        Err(err) => {
            let warning = err.to_string();
            eprintln!(
                "{}",
                serde_json::json!({"event":"cne5_diagnostic_skipped","reason":warning})
            );
            Ok((None, Some(warning)))
        }
    }
}
