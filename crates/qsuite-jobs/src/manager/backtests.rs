pub(super) mod archive;
use super::{
    JobManager, JobsError, LogChunk, PhaseKind, Result, StudyRecord, TaskActor, TradeDate,
    job_logs, shutdown_requested,
};
use crate::cluster::WorkloadId;
use crate::job_logs::RollingLog;
pub use archive::ArchivePart;
use qsuite_backtest_store::{
    BacktestPhase, BacktestStore, BacktestTaskRecord, BacktestTaskRequest, BacktestTaskStatus,
    StrategyBuildRecord, valid_strategy_slot,
};
use qsuite_factor_service::{FactorKind, FactorService, StudyStatus};
use qsuite_strategy_compiler::CompileOutcome;
use qsuite_worker_proto::{
    BlobAttachmentBuilder, BlobRef, ComputeRequest, ComputeResponse, ProtoError, RunBacktestOutput,
    RunBacktestRequest, RunCryptoBacktestRequest, WireBacktestFactor, WireCryptoBacktestFactor,
    observe,
};
use rust_decimal::Decimal;
use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::watch;

#[cfg(test)]
mod observation_tests;

struct BacktestResult {
    hash: String,
    output: Box<RunBacktestOutput>,
    winner: Option<observe::Winner>,
}

fn date(value: &str) -> Result<TradeDate> {
    value
        .parse()
        .map_err(|_| JobsError::Invalid(format!("invalid date {value:?}")))
}

struct CostParameters {
    slippage_bps: Decimal,
    etf_slippage_bps: Option<Decimal>,
    money_market_etf_slippage_bps: Option<Decimal>,
    risk_free_rate: Decimal,
}

fn cost_parameters(request: &BacktestTaskRequest) -> Result<CostParameters> {
    let decimal = |field: &str, raw: Option<&str>| {
        let value = raw.unwrap_or("0").trim();
        if value.contains('_')
            || value
                .split_once('.')
                .is_some_and(|(_, frac)| frac.len() > 28)
        {
            return Err(JobsError::Invalid(format!("invalid {field}")));
        }
        Decimal::from_str_exact(value).map_err(|_| JobsError::Invalid(format!("invalid {field}")))
    };
    let optional_bps = |field: &str, raw: Option<&str>| -> Result<Option<Decimal>> {
        let Some(value) = raw else {
            return Ok(None);
        };
        let parsed = decimal(field, Some(value))?;
        if !(Decimal::ZERO..Decimal::from(10_000)).contains(&parsed) {
            return Err(JobsError::Invalid(format!("{field} must be in [0, 10000)")));
        }
        Ok(Some(parsed))
    };
    let slippage_bps = decimal("slippage_bps", request.slippage_bps.as_deref())?;
    let risk_free_rate = decimal("risk_free_rate", request.risk_free_rate.as_deref())?;
    if !(Decimal::ZERO..Decimal::from(10_000)).contains(&slippage_bps) {
        return Err(JobsError::Invalid(
            "slippage_bps must be in [0, 10000)".into(),
        ));
    }
    let etf_slippage_bps = optional_bps("etf_slippage_bps", request.etf_slippage_bps.as_deref())?;
    let money_market_etf_slippage_bps = optional_bps(
        "money_market_etf_slippage_bps",
        request.money_market_etf_slippage_bps.as_deref(),
    )?;
    if risk_free_rate <= -Decimal::ONE {
        return Err(JobsError::Invalid(
            "risk_free_rate must be greater than -1".into(),
        ));
    }
    Ok(CostParameters {
        slippage_bps,
        etf_slippage_bps,
        money_market_etf_slippage_bps,
        risk_free_rate,
    })
}

fn validate_cross_market_request(market: &str, request: &BacktestTaskRequest) -> Result<()> {
    if market != "crypto" {
        return Ok(());
    }
    let mut unsupported = Vec::new();
    if !request.subportfolios.is_empty() {
        unsupported.push("subportfolios");
    }
    if request.future_margin_rate.is_some() {
        unsupported.push("future_margin_rate");
    }
    if request.future_maintenance_margin_rate.is_some() {
        unsupported.push("future_maintenance_margin_rate");
    }
    if request.future_open_commission_rate.is_some() {
        unsupported.push("future_open_commission_rate");
    }
    if request.future_close_yesterday_commission_rate.is_some() {
        unsupported.push("future_close_yesterday_commission_rate");
    }
    if request.future_close_today_commission_rate.is_some() {
        unsupported.push("future_close_today_commission_rate");
    }
    if request.future_slippage_ticks.is_some() {
        unsupported.push("future_slippage_ticks");
    }
    if !request.future_product_overrides.is_empty() {
        unsupported.push("future_product_overrides");
    }
    if request.etf_slippage_bps.is_some() {
        unsupported.push("etf_slippage_bps");
    }
    if request.etf_slippage_ticks.is_some() {
        unsupported.push("etf_slippage_ticks");
    }
    if request.money_market_etf_slippage_bps.is_some() {
        unsupported.push("money_market_etf_slippage_bps");
    }
    if request.money_market_etf_slippage_ticks.is_some() {
        unsupported.push("money_market_etf_slippage_ticks");
    }
    if !unsupported.is_empty() {
        return Err(JobsError::Invalid(format!(
            "crypto backtest does not support: {}",
            unsupported.join(", ")
        )));
    }
    Ok(())
}

struct ParsedFuturesConfig {
    initial_cash: Decimal,
    subportfolios: Vec<qsuite_worker_proto::SubPortfolioConfig>,
    margin_rate: Decimal,
    maintenance_margin_rate: Decimal,
    open_commission_rate: Decimal,
    close_yesterday_commission_rate: Decimal,
    close_today_commission_rate: Decimal,
    slippage_ticks: u32,
    product_overrides:
        BTreeMap<qsuite_core::FutureProduct, qsuite_worker_proto::FutureProductRuleOverride>,
}

fn parse_futures_config(request: &BacktestTaskRequest) -> Result<ParsedFuturesConfig> {
    let parse_dec = |field: &str, raw: &str| -> Result<Decimal> {
        let s = raw.trim();
        if s.contains('_') {
            return Err(JobsError::Invalid(format!("invalid {field}")));
        }
        Decimal::from_str_exact(s).map_err(|_| JobsError::Invalid(format!("invalid {field}")))
    };
    let mut subportfolios = Vec::with_capacity(request.subportfolios.len());
    let mut sub_sum = Decimal::ZERO;
    for spec in &request.subportfolios {
        let kind = match spec.kind.trim().to_ascii_lowercase().as_str() {
            "stock" => qsuite_worker_proto::SubPortfolioKind::Stock,
            "index_futures" | "cffex_futures" => {
                qsuite_worker_proto::SubPortfolioKind::IndexFutures
            }
            other => {
                return Err(JobsError::Invalid(format!(
                    "unknown subportfolio kind {other:?} (expected stock, index_futures, or cffex_futures)"
                )));
            }
        };
        let cash = parse_dec("subportfolio initial_cash", &spec.initial_cash)?;
        if cash < Decimal::ZERO {
            return Err(JobsError::Invalid(
                "subportfolio initial_cash must be non-negative".into(),
            ));
        }
        sub_sum += cash;
        subportfolios.push(qsuite_worker_proto::SubPortfolioConfig {
            kind,
            initial_cash: cash,
        });
    }
    if subportfolios.len() > 8 {
        return Err(JobsError::Invalid(
            "at most 8 subportfolios are supported".into(),
        ));
    }
    let initial_cash = if subportfolios.is_empty() {
        parse_dec("initial_cash", setting(&request.initial_cash, "1000000"))?
    } else if let Some(raw) = request.initial_cash.as_deref() {
        let explicit = parse_dec("initial_cash", raw)?;
        if explicit != sub_sum {
            return Err(JobsError::Invalid(format!(
                "initial_cash ({explicit}) must equal sum of subportfolios ({sub_sum})"
            )));
        }
        explicit
    } else {
        sub_sum
    };
    if initial_cash <= Decimal::ZERO {
        return Err(JobsError::Invalid("initial_cash must be positive".into()));
    }
    let margin = parse_dec(
        "future_margin_rate",
        setting(&request.future_margin_rate, "0.12"),
    )?;
    let maint = parse_dec(
        "future_maintenance_margin_rate",
        setting(&request.future_maintenance_margin_rate, "0.08"),
    )?;
    let open_comm = parse_dec(
        "future_open_commission_rate",
        setting(&request.future_open_commission_rate, "0.000023"),
    )?;
    let cy_comm = parse_dec(
        "future_close_yesterday_commission_rate",
        setting(&request.future_close_yesterday_commission_rate, "0.000023"),
    )?;
    let ct_comm = parse_dec(
        "future_close_today_commission_rate",
        setting(&request.future_close_today_commission_rate, "0.00023"),
    )?;
    let mut product_overrides = BTreeMap::new();
    for (raw_product, spec) in &request.future_product_overrides {
        let code = raw_product.trim().to_ascii_uppercase();
        let product: qsuite_core::FutureProduct = code.parse().map_err(|_| {
            JobsError::Invalid(format!(
                "unknown future product {raw_product:?} in future_product_overrides (expected IF, IH, IC, IM, TS, TF, T, or TL)"
            ))
        })?;
        let prefix = format!("future_product_overrides.{product}");
        let parse_opt = |field: &str, raw: Option<&str>| -> Result<Option<Decimal>> {
            raw.map(|v| parse_dec(&format!("{prefix}.{field}"), v))
                .transpose()
        };
        let commission_mode = spec
            .commission_mode
            .as_deref()
            .map(|raw| {
                raw.trim()
                    .to_ascii_lowercase()
                    .parse::<qsuite_worker_proto::FutureCommissionMode>()
                    .map_err(|e| JobsError::Invalid(format!("{prefix}.commission_mode: {e}")))
            })
            .transpose()?;
        let parsed_override = qsuite_worker_proto::FutureProductRuleOverride {
            margin_rate: parse_opt("margin_rate", spec.margin_rate.as_deref())?,
            maintenance_margin_rate: parse_opt(
                "maintenance_margin_rate",
                spec.maintenance_margin_rate.as_deref(),
            )?,
            commission_mode,
            open_commission: parse_opt("open_commission", spec.open_commission.as_deref())?,
            close_yesterday_commission: parse_opt(
                "close_yesterday_commission",
                spec.close_yesterday_commission.as_deref(),
            )?,
            close_today_commission: parse_opt(
                "close_today_commission",
                spec.close_today_commission.as_deref(),
            )?,
        };
        if product_overrides.insert(product, parsed_override).is_some() {
            return Err(JobsError::Invalid(format!(
                "duplicate future product override for {product}"
            )));
        }
    }
    let equity_defaults = qsuite_backtest_types::EquityIndexFutureDefaults {
        margin_rate: margin,
        maintenance_margin_rate: maint,
        open_commission_rate: open_comm,
        close_yesterday_commission_rate: cy_comm,
        close_today_commission_rate: ct_comm,
    };
    qsuite_backtest_types::validate_all_future_product_rules(equity_defaults, &product_overrides)
        .map_err(JobsError::Invalid)?;
    let slip_ticks = request.future_slippage_ticks.unwrap_or(1);
    Ok(ParsedFuturesConfig {
        initial_cash,
        subportfolios,
        margin_rate: margin,
        maintenance_margin_rate: maint,
        open_commission_rate: open_comm,
        close_yesterday_commission_rate: cy_comm,
        close_today_commission_rate: ct_comm,
        slippage_ticks: slip_ticks,
        product_overrides,
    })
}

fn validate_window(study: &StudyRecord, request: &mut BacktestTaskRequest) -> Result<()> {
    if study.status != StudyStatus::Active {
        return Err(JobsError::Conflict(
            "课题已结束或已作废，不可发起新回测".into(),
        ));
    }
    let bt_seq = study
        .phase_segment_seq(PhaseKind::StrategyBacktest)
        .ok_or_else(|| JobsError::Invalid("该课题未启用策略回测环节".into()))?;
    if study.current_segment_seq < bt_seq {
        return Err(JobsError::Conflict("策略回测所在样本段尚未解锁".into()));
    }
    if study.current_segment_seq > bt_seq {
        return Err(JobsError::Conflict(
            "策略回测阶段已定版，请通过样本外验收重放已定版回测配置".into(),
        ));
    }
    let segment = study
        .current_segment()
        .ok_or_else(|| JobsError::Invalid("missing current segment".into()))?;
    for field in [&mut request.start_date, &mut request.end_date] {
        *field = field
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
    }
    let start = date(request.start_date.as_deref().unwrap_or(&segment.start_date))?;
    if request.start_date.is_some() {
        let min_unlocked_start = study
            .segments
            .iter()
            .filter(|s| s.seq <= study.current_segment_seq)
            .map(|s| date(&s.start_date))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .min()
            .ok_or_else(|| JobsError::Invalid("missing unlocked segments".into()))?;
        if start < min_unlocked_start {
            return Err(JobsError::Invalid(
                "开始日期早于课题最早已解锁样本段起始日期".into(),
            ));
        }
    }
    let max = segment.end_date.as_deref().map(date).transpose()?;
    let end = request.end_date.as_deref().map(date).transpose()?.or(max);
    if let Some(end) = end {
        if max.is_some_and(|max| end > max) {
            return Err(JobsError::Invalid("结束日期超出已解锁样本段".into()));
        }
        if start > end {
            return Err(JobsError::Invalid("开始日期不能晚于结束日期".into()));
        }
    }
    Ok(())
}

fn reconstruct_replay_request(
    study: &StudyRecord,
    source: &qsuite_backtest_store::UpstreamReplaySource,
) -> BacktestTaskRequest {
    let mut req = if let Some(saved) = &source.persisted_request {
        saved.clone()
    } else {
        let cfg = &source.run.config;
        let str_field = |key: &str| -> Option<String> {
            match cfg.get(key) {
                Some(serde_json::Value::String(s)) => Some(s.clone()),
                Some(serde_json::Value::Number(n)) => Some(n.to_string()),
                _ => None,
            }
        };
        BacktestTaskRequest {
            holdings_attribution: cfg
                .get("holdings_attribution")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(source.run.holdings_attribution.is_some()),
            initial_cash: Some(source.run.initial_cash.clone()),
            subportfolios: cfg
                .get("subportfolios")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
                .unwrap_or_default(),
            future_margin_rate: str_field("future_margin_rate"),
            future_maintenance_margin_rate: str_field("future_maintenance_margin_rate"),
            future_open_commission_rate: str_field("future_open_commission_rate"),
            future_close_yesterday_commission_rate: str_field(
                "future_close_yesterday_commission_rate",
            ),
            future_close_today_commission_rate: str_field("future_close_today_commission_rate"),
            future_slippage_ticks: cfg
                .get("future_slippage_ticks")
                .and_then(serde_json::Value::as_u64)
                .and_then(|v| u32::try_from(v).ok()),
            future_product_overrides: cfg
                .get("future_product_overrides")
                .and_then(serde_json::Value::as_object)
                .map(|map| {
                    let val_str = |obj: &serde_json::Map<String, serde_json::Value>, k: &str| {
                        match obj.get(k) {
                            Some(serde_json::Value::String(s)) => Some(s.clone()),
                            Some(serde_json::Value::Number(n)) => Some(n.to_string()),
                            _ => None,
                        }
                    };
                    map.iter()
                        .filter_map(|(product, entry)| {
                            let obj = entry.as_object()?;
                            Some((
                                product.clone(),
                                qsuite_backtest_store::FutureProductRuleOverrideSpec {
                                    margin_rate: val_str(obj, "margin_rate"),
                                    maintenance_margin_rate: val_str(
                                        obj,
                                        "maintenance_margin_rate",
                                    ),
                                    commission_mode: val_str(obj, "commission_mode"),
                                    open_commission: val_str(obj, "open_commission"),
                                    close_yesterday_commission: val_str(
                                        obj,
                                        "close_yesterday_commission",
                                    ),
                                    close_today_commission: val_str(obj, "close_today_commission"),
                                },
                            ))
                        })
                        .collect()
                })
                .unwrap_or_default(),
            commission_rate: str_field("commission_rate"),
            min_commission: str_field("min_commission"),
            etf_min_commission: str_field("etf_min_commission"),
            stamp_duty: str_field("stamp_duty"),
            dividend_tax: str_field("dividend_tax"),
            transfer_fee_rate: str_field("transfer_fee_rate"),
            slippage_bps: str_field("slippage_bps"),
            slippage_ticks: cfg
                .get("slippage_ticks")
                .and_then(serde_json::Value::as_u64)
                .and_then(|v| u32::try_from(v).ok()),
            etf_slippage_bps: str_field("etf_slippage_bps"),
            etf_slippage_ticks: cfg
                .get("etf_slippage_ticks")
                .and_then(serde_json::Value::as_u64)
                .and_then(|v| u32::try_from(v).ok()),
            money_market_etf_slippage_bps: str_field("money_market_etf_slippage_bps"),
            money_market_etf_slippage_ticks: cfg
                .get("money_market_etf_slippage_ticks")
                .and_then(serde_json::Value::as_u64)
                .and_then(|v| u32::try_from(v).ok()),
            risk_free_rate: str_field("risk_free_rate"),
            max_volume_ratio: str_field("max_volume_ratio"),
            bar_interval: if study.market == "crypto" {
                Some(source.run.bar_interval.clone())
            } else {
                None
            },
            max_leverage: if study.market == "crypto" {
                Some(source.run.max_leverage.clone())
            } else {
                None
            },
            spot_maker_fee_rate: str_field("spot_maker_fee_rate"),
            spot_taker_fee_rate: str_field("spot_taker_fee_rate"),
            perp_maker_fee_rate: str_field("perp_maker_fee_rate"),
            perp_taker_fee_rate: str_field("perp_taker_fee_rate"),
            maintenance_margin_rate: str_field("maintenance_margin_rate"),
            liquidation_fee_rate: str_field("liquidation_fee_rate"),
            intrabar_1m: cfg.get("intrabar_1m").and_then(serde_json::Value::as_bool),
            factor_bindings: source.run.factor_bindings.clone(),
            params: source.run.params.clone(),
            ..BacktestTaskRequest::default()
        }
    };
    req.start_date = None;
    req.end_date = None;
    req.phase = None;
    req
}

fn resolve_bindings(
    factors: &FactorService,
    study_id: i64,
    build: &StrategyBuildRecord,
    request: &mut BacktestTaskRequest,
) -> Result<()> {
    let mut seen = HashSet::new();
    for binding in &request.factor_bindings {
        if !valid_strategy_slot(&binding.slot) || !seen.insert(&binding.slot) {
            return Err(JobsError::Invalid(format!(
                "invalid or duplicate slot {:?}",
                binding.slot
            )));
        }
    }
    for slot in &build.factor_slots {
        if slot.required && !seen.contains(&slot.slot) {
            return Err(JobsError::Invalid(format!(
                "缺少必填因子槽位 {:?} 的绑定",
                slot.slot
            )));
        }
    }
    for binding in &mut request.factor_bindings {
        let factor = factors
            .get_factor_detail_in_study(Some(study_id), &binding.factor_id.to_string())?
            .factor;
        binding.factor_name = factor.name;
        binding.factor_kind = factor.kind.to_string();
    }
    for spec in &build.param_specs {
        request
            .params
            .entry(spec.key.clone())
            .or_insert_with(|| spec.default_value.clone());
    }
    Ok(())
}

fn phase_windows(
    dates: &[TradeDate],
    start: TradeDate,
    end: TradeDate,
    count: u8,
) -> Result<Vec<(TradeDate, TradeDate)>> {
    if !(2..=20).contains(&count) {
        return Err(JobsError::Invalid("phase_sweep must be in [2, 20]".into()));
    }
    let first = dates.partition_point(|&d| d < start);
    let after = dates.partition_point(|&d| d <= end);
    let n = usize::from(count);
    if after.saturating_sub(first) <= n {
        return Err(JobsError::Invalid("每个相位至少需要两个交易日".into()));
    }
    Ok((0..n)
        .map(|k| (dates[first + k], dates[after - n + k]))
        .collect())
}

impl JobManager {
    fn phase_requests(
        &self,
        study: &StudyRecord,
        request: BacktestTaskRequest,
        count: Option<u8>,
        group_name: Option<&str>,
    ) -> Result<Vec<BacktestTaskRequest>> {
        if request.phase.is_some() {
            return Err(JobsError::Invalid("phase is assigned by the server".into()));
        }
        let Some(count) = count else {
            return Ok(vec![request]);
        };
        let segment = study
            .current_segment()
            .ok_or_else(|| JobsError::Invalid("missing current segment".into()))?;
        let start = date(request.start_date.as_deref().unwrap_or(&segment.start_date))?;
        let store = &self.inner.market_data;
        let digest = || -> Result<String> {
            use sha2::{Digest, Sha256};
            Ok(format!(
                "{:x}",
                Sha256::digest(std::fs::read(store.manifest_path())?)
            ))
        };
        let manifest_id = digest()?;
        let calendar = store
            .read_trading_calendar()
            .map_err(|e| JobsError::External(e.to_string()))?;
        if manifest_id != digest()? {
            return Err(JobsError::Conflict("行情更新中，请重试".into()));
        }
        let end = request
            .end_date
            .as_deref()
            .or(segment.end_date.as_deref())
            .map(date)
            .transpose()?
            .unwrap_or(calendar.last());
        let days = calendar.dates();
        let windows = phase_windows(days, start, end, count)?;
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).map_err(|e| JobsError::External(e.to_string()))?;
        let group_id = format!("{:032x}", u128::from_be_bytes(bytes));
        let group_name = group_name.map(str::to_owned);
        Ok(windows
            .into_iter()
            .enumerate()
            .map(|(k, (a, b))| BacktestTaskRequest {
                phase: Some(BacktestPhase {
                    group_id: group_id.clone(),
                    group_name: group_name.clone(),
                    manifest_id: manifest_id.clone(),
                    offset: k as u8,
                    count,
                }),
                start_date: Some(a.to_string()),
                end_date: Some(b.to_string()),
                holdings_attribution: true,
                ..request.clone()
            })
            .collect())
    }

    pub fn backtest_updates(&self) -> watch::Receiver<()> {
        self.inner.bt_changes.subscribe()
    }
    pub fn backtest_store(&self) -> BacktestStore {
        BacktestStore::from_pool(self.db_pool().clone())
    }
    pub fn backtest_task_log_path(&self, task_id: i64) -> PathBuf {
        self.layout().task_log_path(task_id)
    }

    fn backtest_log(&self, id: i64) -> RollingLog {
        RollingLog::new(
            self.backtest_task_log_path(id),
            self.inner.cfg.storage.job_log_max_bytes,
        )
    }

    pub async fn submit_backtest_tasks(
        &self,
        study_target: String,
        name: Option<String>,
        strategy_target: String,
        strategy_build_id: Option<i64>,
        request: BacktestTaskRequest,
        phase_count: Option<u8>,
    ) -> Result<Vec<BacktestTaskRecord>> {
        self.submit_backtest_tasks_checked(
            study_target,
            name,
            strategy_target,
            strategy_build_id,
            request,
            phase_count,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn submit_backtest_tasks_checked(
        &self,
        study_target: String,
        name: Option<String>,
        strategy_target: String,
        strategy_build_id: Option<i64>,
        request: BacktestTaskRequest,
        phase_count: Option<u8>,
        expected_segment_seq: Option<i32>,
    ) -> Result<Vec<BacktestTaskRecord>> {
        self.submit_backtest_tasks_for_actor(
            &TaskActor::Admin,
            study_target,
            name,
            strategy_target,
            strategy_build_id,
            request,
            phase_count,
            expected_segment_seq,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn submit_backtest_tasks_for_actor(
        &self,
        actor: &TaskActor,
        study_target: String,
        name: Option<String>,
        strategy_target: String,
        strategy_build_id: Option<i64>,
        mut request: BacktestTaskRequest,
        phase_count: Option<u8>,
        expected_segment_seq: Option<i32>,
    ) -> Result<Vec<BacktestTaskRecord>> {
        let started = observe::now();
        let submitter = actor.submitted_by().map(str::to_owned);
        self.blocking(move |manager| {
            let entered = observe::now();
            let factors = manager.factor_service();
            let study = factors.resolve_study(Some(&study_target))?;
            validate_cross_market_request(&study.market, &request)?;
            if expected_segment_seq.is_some_and(|seq| seq != study.current_segment_seq) {
                return Err(JobsError::Conflict("课题阶段已推进，停止批量派发".into()));
            }
            validate_window(&study, &mut request)?;
            cost_parameters(&request)?;
            if study.market != "crypto" {
                parse_futures_config(&request)?;
            }
            let store = manager.backtest_store();
            let detail = store.get_strategy_detail(&strategy_target)?;
            if detail.strategy.market != study.market {
                return Err(JobsError::Invalid(format!(
                    "strategy market {:?} does not match study market {:?}",
                    detail.strategy.market, study.market
                )));
            }
            let build = match strategy_build_id {
                Some(id) => store.get_strategy_build(&detail.strategy.id.to_string(), id)?,
                None => detail.latest_build.ok_or_else(|| {
                    JobsError::Conflict("该策略尚未编译成功，请先在策略库完成编译".into())
                })?,
            };
            resolve_bindings(&factors, study.id, &build, &mut request)?;
            request.tags =
                qsuite_core::meta::normalize_tags(&request.tags).map_err(JobsError::Invalid)?;
            request.note = qsuite_core::meta::normalize_note(request.note.as_deref())
                .map_err(JobsError::Invalid)?;
            let requests = manager.phase_requests(&study, request, phase_count, name.as_deref())?;
            let tx_start = observe::now();
            let task = manager.db_pool().write_tx(|tx| {
                let current = FactorService::resolve_study_in(tx, Some(&study.id.to_string()))?;
                if current.current_segment_seq != study.current_segment_seq
                    || expected_segment_seq.is_some_and(|seq| seq != current.current_segment_seq)
                    || current.status != StudyStatus::Active
                {
                    return Err(JobsError::Conflict("课题阶段或状态已变更".into()));
                }
                requests
                    .iter()
                    .map(|request| {
                        let label = match (&name, &request.phase) {
                            (Some(name), Some(phase)) => {
                                Some(format!("{name}-p{:02}", phase.offset))
                            }
                            _ => name.clone(),
                        };
                        Ok(BacktestStore::create_backtest_task_with_submitter_in(
                            tx,
                            study.id,
                            study.current_segment_seq,
                            label.as_deref(),
                            detail.strategy.id,
                            build.id,
                            request,
                            submitter.as_deref(),
                        )?)
                    })
                    .collect::<Result<Vec<_>>>()
            })?;
            super::tasks::submitted(started, entered, tx_start, task.iter().map(|t| t.id));
            manager.inner.bt_changes.send_replace(());
            manager.inner.autoscaler.wake.notify_one();
            manager.wake_tasks();
            Ok(task)
        })
        .await
    }

    pub async fn submit_holdout_backtest_replays_for_actor(
        &self,
        actor: &TaskActor,
        study_target: String,
        source_run_ids: Vec<i64>,
    ) -> Result<Vec<BacktestTaskRecord>> {
        let started = observe::now();
        if !(1..=20).contains(&source_run_ids.len()) {
            return Err(JobsError::Invalid(
                "单次样本外重放需选择 1 至 20 条定版回测记录".into(),
            ));
        }
        let mut uniq = HashSet::with_capacity(source_run_ids.len());
        for &id in &source_run_ids {
            if id <= 0 || !uniq.insert(id) {
                return Err(JobsError::Invalid(format!(
                    "source_run_ids 存在非法或重复的回测编号: {id}"
                )));
            }
        }
        let submitter = actor.submitted_by().map(str::to_owned);
        self.blocking(move |manager| {
            let entered = observe::now();
            let factors = manager.factor_service();
            let study = factors.resolve_study(Some(&study_target))?;
            if study.status != StudyStatus::Active {
                return Err(JobsError::Conflict(
                    "课题已结束或已作废，不可发起样本外回测重放".into(),
                ));
            }
            let bt_seq = study
                .phase_segment_seq(PhaseKind::StrategyBacktest)
                .ok_or_else(|| JobsError::Invalid("该课题未启用策略回测环节".into()))?;
            let holdout_seq = study
                .phase_segment_seq(PhaseKind::HoldoutAudit)
                .ok_or_else(|| JobsError::Invalid("该课题未启用样本外验收环节".into()))?;
            if study.current_segment_seq != holdout_seq {
                return Err(JobsError::Conflict("当前课题尚未进入样本外验收阶段".into()));
            }
            let store = manager.backtest_store();
            let mut prepared = Vec::with_capacity(source_run_ids.len());
            for src_id in source_run_ids {
                let source = store.load_upstream_replay_source(study.id, bt_seq, src_id)?;
                let strategy_id = source.run.strategy_id.ok_or_else(|| {
                    JobsError::Conflict(format!(
                        "上游回测 #{src_id} 缺少关联策略定义，无法执行样本外重放"
                    ))
                })?;
                let build_id = source.run.strategy_build_id.ok_or_else(|| {
                    JobsError::Conflict(format!(
                        "上游回测 #{src_id} 缺少锁定策略构建快照，无法执行样本外重放"
                    ))
                })?;
                let build = store.get_strategy_build(&strategy_id.to_string(), build_id)?;
                let mut request = reconstruct_replay_request(&study, &source);
                cost_parameters(&request)?;
                resolve_bindings(&factors, study.id, &build, &mut request)?;
                prepared.push((src_id, source.run.name, strategy_id, build.id, request));
            }
            let tx_start = observe::now();
            let tasks = manager.db_pool().write_tx(|tx| {
                let current = FactorService::resolve_study_in(tx, Some(&study.id.to_string()))?;
                if current.status != StudyStatus::Active
                    || current.current_segment_seq != holdout_seq
                {
                    return Err(JobsError::Conflict("课题阶段或状态已变更".into()));
                }
                let mut created = Vec::with_capacity(prepared.len());
                for (src_id, base_name, strategy_id, build_id, request) in &prepared {
                    created.push(BacktestStore::create_backtest_task_with_source_in(
                        tx,
                        study.id,
                        holdout_seq,
                        Some(*src_id),
                        base_name.as_deref(),
                        *strategy_id,
                        *build_id,
                        request,
                        submitter.as_deref(),
                    )?);
                }
                Ok::<_, JobsError>(created)
            })?;
            super::tasks::submitted(started, entered, tx_start, tasks.iter().map(|t| t.id));
            manager.inner.bt_changes.send_replace(());
            manager.inner.autoscaler.wake.notify_one();
            manager.wake_tasks();
            Ok(tasks)
        })
        .await
    }

    fn visible_task(
        &self,
        store: &BacktestStore,
        study_target: &str,
        id: i64,
    ) -> Result<BacktestTaskRecord> {
        let study = self.factor_service().resolve_study(Some(study_target))?;
        Ok(store.get_backtest_task_in_study(study.id, study.current_segment_seq, id)?)
    }

    pub async fn cancel_backtest_task_in_study(
        &self,
        study_target: String,
        task_id: i64,
    ) -> Result<BacktestTaskRecord> {
        self.cancel_backtest_task_in_study_for_actor(&TaskActor::Admin, study_target, task_id)
            .await
    }

    pub async fn cancel_backtest_task_in_study_for_actor(
        &self,
        actor: &TaskActor,
        study_target: String,
        task_id: i64,
    ) -> Result<BacktestTaskRecord> {
        let actor = actor.clone();
        self.blocking(move |manager| {
            let study = manager
                .factor_service()
                .resolve_study(Some(&study_target))?;
            manager.visible_task(&manager.backtest_store(), &study_target, task_id)?;
            let task = manager.cancel_for_actor(
                &actor,
                task_id,
                None,
                Some(qsuite_storage::tasks::TaskKind::Backtest),
                Some(study.id),
            )?;
            if task.status == qsuite_storage::tasks::TaskStatus::Cancelled {
                manager.log_queued_cancellation(task_id);
            }
            Ok(manager.backtest_store().get_backtest_task(task_id)?)
        })
        .await
    }

    pub(super) fn signal_backtest_cancellation(&self, ids: &[i64]) {
        for &id in ids {
            self.signal(id, super::ControlSignal::Cancel);
            append_log(&self.backtest_log(id), "[qsuited] 回测任务已取消");
        }
    }

    fn log_queued_cancellation(&self, id: i64) {
        let path = self.backtest_task_log_path(id);
        if let Err(error) = self
            .backtest_log(id)
            .write_if("[qsuited] 回测任务已取消\n".as_bytes(), || {
                Ok(!path.try_exists()?)
            })
        {
            tracing::warn!(%error,task_id=id,"could not write cancellation log");
        }
        self.inner.bt_changes.send_replace(());
    }
    pub fn active_backtest_tasks_in_study(&self, study_id: i64) -> Result<usize> {
        Ok(self
            .backtest_store()
            .count_active_backtest_tasks_in_study(study_id)?)
    }

    pub async fn read_backtest_task_logs(
        &self,
        actor: &TaskActor,
        study_target: String,
        task_id: i64,
        offset: u64,
        limit: u64,
    ) -> Result<LogChunk> {
        let admin = actor.is_admin();
        self.blocking(move |manager| {
            let task = manager.visible_task(&manager.backtest_store(), &study_target, task_id)?;
            let path = manager.backtest_task_log_path(task_id);
            if admin || task.status == BacktestTaskStatus::Completed {
                return job_logs::read_logs(&path, offset, limit);
            }
            // Failure diagnostics may be appended just before the final state
            // is committed. Include the surrounding path even during that gap.
            job_logs::read_logs_with_context(
                &path,
                offset,
                limit,
                8192,
                super::control::public_log_page,
            )
        })
        .await
    }

    pub async fn read_backtest_run_logs(
        &self,
        study_target: String,
        run_id: i64,
        offset: u64,
        limit: u64,
    ) -> Result<LogChunk> {
        self.blocking(move |manager| {
            let study = manager
                .factor_service()
                .resolve_study(Some(&study_target))?;
            let store = manager.backtest_store();
            let task_id =
                store.resolve_run_task_id_in_study(study.id, study.current_segment_seq, run_id)?;
            manager.visible_task(&store, &study_target, task_id)?;
            let path = manager.backtest_task_log_path(task_id);
            let chunk = job_logs::read_logs(&path, offset, limit)?;
            if chunk.file_size == 0
                && let Some(archived) = manager.read_archived_run_logs_chunk(
                    study.id,
                    study.current_segment_seq,
                    run_id,
                    offset,
                    limit,
                )?
            {
                return Ok(archived);
            }
            Ok(chunk)
        })
        .await
    }

    pub(super) async fn run_backtest(
        &self,
        id: i64,
        epoch: i64,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let scope = observe::Scope::task(id, epoch);
        scope.mark("backtest_read");
        let task = self
            .blocking(move |m| Ok(m.backtest_store().get_backtest_task(id)?))
            .await?;
        let (cancel, rx) = watch::channel(false);
        let abort = cancel.clone();
        let mut control = self.control.clone().unwrap();
        let task_for_plan = task.clone();
        let (build, requires_lgbm) = self
            .blocking(move |m| {
                let build = m.backtest_store().get_strategy_build(
                    &task_for_plan.strategy_id.to_string(),
                    task_for_plan.strategy_build_id,
                )?;
                let store = m.factor_service();
                let mut requires_lgbm = false;
                for b in &task_for_plan.request.factor_bindings {
                    let detail = store.get_factor_detail_in_study(
                        Some(task_for_plan.study_id),
                        &b.factor_id.to_string(),
                    )?;
                    if detail.factor.kind == FactorKind::Lgbm {
                        requires_lgbm = true;
                        break;
                    }
                }
                Ok((build, requires_lgbm))
            })
            .await?;
        scope.mark("backtest_planned");
        let compiler = self.strategy_compiler();
        let mut excluded_abis = HashSet::new();
        let work = async {
            for attempt in 0..2 {
                if *rx.borrow() {
                    return Ok(None);
                }
                scope.mark("plugin_select");
                let target_abi = self.inner.cluster.select_backtest_target_abi(
                    &build.source_sha256,
                    &compiler,
                    requires_lgbm,
                    &excluded_abis,
                )?;
                let cached = match self
                    .ensure_strategy_compiled_for_target(
                        &target_abi,
                        &build.source_sha256,
                        &build.source_code,
                        rx.clone(),
                    )
                    .await?
                {
                    Ok(cached) => cached,
                    Err(CompileOutcome::Failed {
                        compiler_output, ..
                    }) => {
                        return Err(JobsError::Invalid(format!(
                            "策略构建版本 v{} 在目标平台 {target_abi}/SDK 下自动编译失败：\n{}",
                            build.build_seq, compiler_output
                        )));
                    }
                    Err(CompileOutcome::Succeeded { .. }) => unreachable!(),
                };
                if cached.recompiled {
                    let _ = self.backtest_log(task.id).write_if(
                        format!(
                            "[qsuited] 未命中目标平台 {target_abi} 策略动态库缓存，已按构建快照源码透明编译\n"
                        )
                        .as_bytes(),
                        || Ok(true),
                    );
                }
                if *rx.borrow() {
                    return Ok(None);
                }
                let warm = self.inner.cluster.has_warm_plugin_for_abi(
                    &target_abi,
                    &cached.plugin_sha256,
                    requires_lgbm,
                );
                scope.mark("backtest_dispatch_queued");
                let dispatch_res = {
                    let task_copy = task.clone();
                    let cached_copy = cached.clone();
                    let rx_copy = rx.clone();
                    let cancel_copy = cancel.clone();
                    self.blocking(move |m| {
                        scope.mark("backtest_dispatch");
                        m.dispatch_backtest_with_plugin(
                            task_copy,
                            cached_copy,
                            !warm,
                            rx_copy,
                            cancel_copy,
                        )
                    })
                    .await
                };
                match dispatch_res {
                    Err(JobsError::External(msg)) if msg.contains("PluginCacheMiss") && warm => {
                        scope.mark("plugin_retry");
                        let task_copy = task.clone();
                        let rx_copy = rx.clone();
                        let cancel_copy = cancel.clone();
                        return self
                            .blocking(move |m| {
                                scope.mark("backtest_dispatch");
                                m.dispatch_backtest_with_plugin(
                                    task_copy,
                                    cached,
                                    true,
                                    rx_copy,
                                    cancel_copy,
                                )
                            })
                            .await;
                    }
                    Err(JobsError::External(msg))
                        if msg.contains("AbiMismatch") && attempt == 0 =>
                    {
                        scope.mark("abi_retry");
                        excluded_abis.insert(target_abi);
                        continue;
                    }
                    other => return other,
                }
            }
            unreachable!("bounded 2-attempt pre-execution ABI selection")
        };
        tokio::pin!(work);
        let result = tokio::select! {
            biased;
            _ = shutdown_requested(shutdown) => {
                abort.send_replace(true);
                let _ = work.await;
                return Ok(());
            }
            _ = super::control_requested(&mut control) => {
                abort.send_replace(true);
                let _ = work.await;
                append_log(&self.backtest_log(id), "[qsuited] 回测任务已取消");
                return Ok(());
            }
            res = &mut work => res
        };
        if *cancel.borrow() {
            return Ok(());
        }
        scope.mark("backtest_save_queued");
        let saved = self
            .blocking(move |m| {
                scope.mark("backtest_save");
                let result = m.finish_backtest(id, epoch, result);
                scope.mark("backtest_save_return");
                result
            })
            .await;
        scope.mark("backtest_save_resumed");
        saved?;
        Ok(())
    }

    fn dispatch_backtest_with_plugin(
        &self,
        task: BacktestTaskRecord,
        cached: qsuite_strategy_compiler::CachedPlugin,
        include_plugin_bytes: bool,
        cancel: watch::Receiver<bool>,
        cancel_tx: watch::Sender<bool>,
    ) -> Result<Option<BacktestResult>> {
        let log = self.backtest_log(task.id);
        let study = self
            .factor_service()
            .resolve_study(Some(&task.study_id.to_string()))?;
        let (hash, compute_req) = if study.market == "crypto" {
            let req = self.crypto_backtest_request(&task, &study)?;
            (
                req.plugin_sha256.clone(),
                ComputeRequest::RunCryptoBacktest(Box::new(req)),
            )
        } else {
            let req = self.backtest_request_with_plugin(&task, cached, include_plugin_bytes)?;
            (
                req.plugin_sha256.clone(),
                ComputeRequest::RunBacktest(Box::new(req)),
            )
        };
        let changes = self.inner.bt_changes.clone();
        let waiting = AtomicBool::new(false);
        let task_id = task.id;
        let db_pool = self.db_pool().clone();
        let db_pool_wait = db_pool.clone();
        let on_waiting = Box::new(move |is_waiting: bool| {
            let raw_status: Option<String> = db_pool_wait
                .read()
                .query_row("SELECT status FROM tasks WHERE task_id=?", [task_id], |r| {
                    r.get(0)
                })
                .ok();
            if raw_status.as_deref() != Some("running") {
                cancel_tx.send_replace(true);
                return;
            }
            if is_waiting && !waiting.swap(true, Ordering::Relaxed) {
                append_log(
                    &log,
                    "[qsuited] 正在等待算力节点提供计算资源，详情见任务中心。",
                );
                changes.send_replace(());
            }
        });
        let stop = AtomicBool::new(*cancel.borrow());
        let bt_store = self.backtest_store();
        let dispatched = self.with_backend(
            WorkloadId::BacktestTask(task.id),
            cancel,
            Arc::default(),
            Some(on_waiting),
            |backend| {
                if bt_store.get_backtest_task(task_id)?.status != BacktestTaskStatus::Running {
                    return Ok(None);
                }
                let bt_changes = self.inner.bt_changes.clone();
                let mut last_stage: Option<String> = Some("准备数据".into());
                let mut last_write: Option<std::time::Instant> = None;
                let mut on_progress = |p: qsuite_worker_proto::KernelProgress| {
                    let stage_changed = p
                        .stage
                        .as_deref()
                        .is_some_and(|s| last_stage.as_deref() != Some(s));
                    let done_complete = p.total > 0 && p.done >= p.total;
                    let throttle_due =
                        last_write.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(2));
                    if !stage_changed && !done_complete && !throttle_due {
                        return;
                    }
                    let next_stage = p
                        .stage
                        .clone()
                        .or_else(|| last_stage.clone())
                        .unwrap_or_else(|| "准备数据".into());
                    let done = p.done as i64;
                    let total = (p.total > 0).then_some(p.total as i64);
                    let _ = db_pool.write_tx(|tx| {
                        tx.execute(
                            "UPDATE tasks
                             SET stage=?1, progress_done=?2, progress_total=?3, progress_unit='交易日', updated_at=?4
                             WHERE task_id=?5 AND status='running'",
                            rusqlite::params![
                                next_stage,
                                done,
                                total,
                                super::timestamp(chrono::Utc::now()),
                                task_id
                            ],
                        )?;
                        Ok::<_, rusqlite::Error>(())
                    });
                    last_stage = Some(next_stage);
                    last_write = Some(std::time::Instant::now());
                    bt_changes.send_replace(());
                };
                let bt_mem_mb = match &compute_req {
                    ComputeRequest::RunBacktest(b) => {
                        ((b.blobs.len() as u64).saturating_add(64 * 1024 * 1024)).div_ceil(1024 * 1024)
                    }
                    ComputeRequest::RunCryptoBacktest(b) => {
                        ((b.blobs.len() as u64).saturating_add(64 * 1024 * 1024)).div_ceil(1024 * 1024)
                    }
                    _ => 64,
                };
                let bt_spec =
                    qsuite_worker_proto::ComputeDemandSpec::from_request(&compute_req, bt_mem_mb);
                let bt_units = compute_req.estimated_units().max(1);
                backend.report_supply_spec("backtest", bt_spec.clone(), bt_units, 1);
                let bt_result = backend.execute_request_with_progress(
                    compute_req,
                    &stop,
                    Some(&mut on_progress),
                );
                backend.observation().mark("backtest_compute_return");
                backend.report_supply_spec("backtest", bt_spec, 0, 0);
                backend.observation().mark("backtest_supply_cleared");
                match bt_result {
                    Ok(ComputeResponse::BacktestCompleted(out)) => Ok(Some(BacktestResult{hash,output:out,winner:backend.take_backtest_winner()})),
                    Ok(_) => Err(JobsError::External("unexpected backtest response".into())),
                    Err(ProtoError::Cancelled) => Ok(None),
                    Err(e) => Err(JobsError::External(e.to_string())),
                }
            },
        );
        if let Some((id, epoch)) = self.observation_claim {
            observe::Scope::task(id, epoch).mark("backtest_dispatch_return");
        }
        dispatched
    }
    fn finish_backtest(
        &self,
        id: i64,
        epoch: i64,
        result: Result<Option<BacktestResult>>,
    ) -> Result<()> {
        let store = BacktestStore::from_pool(self.db_pool().for_task(id, epoch));
        let path = self.backtest_log(id);
        let outcome = result.and_then(|out| {
            if let Some(BacktestResult {
                hash,
                output: out,
                winner,
            }) = out
            {
                let scope = winner.as_ref().map(|w| w.scope);
                let mut archive = scope.map(|s| s.span("archive"));
                let refs = archive::store(&self.layout().blobs_dir(), &path, &out)?;
                if let Some(s) = &mut archive {
                    s.status = "stored";
                }
                drop(archive);
                let timing = out.run.timing.as_ref().map(|t| {
                    (
                        t.mounted_factor_count,
                        t.factor_cache_hits,
                        t.factor_single_flight_waits,
                    )
                });
                let cn_a = out.run.market == "cn_a";
                let mut tx = scope.map(|s| s.span("backtest_tx"));
                let task = store.complete_with_archive(id, &hash, out.run, Some(&refs))?;
                if let Some(s) = &mut tx {
                    s.status = "committed";
                }
                drop(tx);
                if let (Some(winner), Some(run_id)) = (winner, task.run_id)
                    && winner.scope.task_id == Some(id)
                    && winner.scope.run_epoch == Some(epoch)
                    && task.id == id
                {
                    observe::event("backtest_commit", || {
                        serde_json::json!({
                            "winner": winner, "run_id": run_id, "cn_a": cn_a,
                            "n": timing.map(|t| t.0), "hits": timing.map(|t| t.1),
                            "coalesced": timing.map(|t| t.2)
                        })
                    });
                }
            } else {
                append_log(&path, "[qsuited] 回测任务已取消");
            }
            Ok(())
        });
        if let Err(e) = outcome {
            append_log(&path, &format!("[qsuited] {e}"));
            return Err(e);
        }
        Ok(())
    }

    fn backtest_request_with_plugin(
        &self,
        task: &BacktestTaskRecord,
        cached: qsuite_strategy_compiler::CachedPlugin,
        include_plugin_bytes: bool,
    ) -> Result<RunBacktestRequest> {
        let request = &task.request;
        let costs = cost_parameters(request)?;
        let study = self
            .factor_service()
            .resolve_study(Some(&task.study_id.to_string()))?;
        let segment = study
            .current_segment()
            .filter(|s| s.seq == task.segment_seq)
            .ok_or_else(|| JobsError::Conflict("课题阶段已变更".into()))?;
        let mut attachments = BlobAttachmentBuilder::new();
        let plugin_blob = if include_plugin_bytes {
            Some(
                attachments
                    .attach_bytes(&cached.plugin_sha256, &cached.bytes)
                    .map_err(|e| JobsError::Invalid(format!("plugin blob: {e}")))?,
            )
        } else {
            None
        };
        let benchmark = Some(parse(&study.benchmark)?);
        let mounted_factors = self.mounted_factors(task, &mut attachments)?;
        let blobs = attachments.into_bytes();
        let fut = parse_futures_config(request)?;
        Ok(RunBacktestRequest {
            plugin_sha256: cached.plugin_sha256,
            plugin_target_abi: cached.target_abi,
            plugin_blob,
            blobs,
            start_date: date(request.start_date.as_deref().unwrap_or(&segment.start_date))?,
            end_date: request
                .end_date
                .as_deref()
                .or(segment.end_date.as_deref())
                .map(date)
                .transpose()?,
            lookback_days: 250,
            study_universe: parse(&study.universe)?,
            study_benchmark: benchmark,
            study_min_list_days: study.min_list_days,
            benchmark,
            initial_cash: fut.initial_cash,
            subportfolios: fut.subportfolios,
            future_margin_rate: fut.margin_rate,
            future_maintenance_margin_rate: fut.maintenance_margin_rate,
            future_open_commission_rate: fut.open_commission_rate,
            future_close_yesterday_commission_rate: fut.close_yesterday_commission_rate,
            future_close_today_commission_rate: fut.close_today_commission_rate,
            future_slippage_ticks: fut.slippage_ticks,
            future_product_overrides: fut.product_overrides,
            commission_rate: parse(setting(&request.commission_rate, "0.00025"))?,
            min_commission: parse(setting(&request.min_commission, "5"))?,
            etf_min_commission: parse(setting(&request.etf_min_commission, "5"))?,
            transfer_fee_rate: parse(setting(&request.transfer_fee_rate, "0.00001"))?,
            slippage_bps: costs.slippage_bps,
            slippage_ticks: request.slippage_ticks.unwrap_or_default(),
            etf_slippage_bps: costs.etf_slippage_bps,
            etf_slippage_ticks: request.etf_slippage_ticks,
            money_market_etf_slippage_bps: costs.money_market_etf_slippage_bps,
            money_market_etf_slippage_ticks: request.money_market_etf_slippage_ticks,
            risk_free_rate: costs.risk_free_rate,
            holdings_attribution: request.holdings_attribution,
            market_manifest: request.phase.as_ref().map(|p| p.manifest_id.clone()),
            max_volume_ratio: parse(setting(&request.max_volume_ratio, "0.10"))?,
            stamp_duty: setting(&request.stamp_duty, "historical").into(),
            dividend_tax: setting(&request.dividend_tax, "statutory").into(),
            params: request.params.clone(),
            mounted_factors,
        })
    }

    fn crypto_backtest_request(
        &self,
        task: &BacktestTaskRecord,
        study: &StudyRecord,
    ) -> Result<RunCryptoBacktestRequest> {
        let request = &task.request;
        let segment = study
            .current_segment()
            .filter(|s| s.seq == task.segment_seq)
            .ok_or_else(|| JobsError::Conflict("课题阶段已变更".into()))?;
        let build = self
            .backtest_store()
            .get_strategy_build(&task.strategy_id.to_string(), task.strategy_build_id)?;
        let cached = match self
            .strategy_compiler()
            .ensure_compiled(&build.source_sha256, &build.source_code)?
        {
            Ok(cached) => cached,
            Err(CompileOutcome::Failed {
                compiler_output, ..
            }) => {
                return Err(JobsError::Invalid(format!(
                    "策略构建版本 v{} 在当前平台/SDK 下自动编译失败：\n{}",
                    build.build_seq, compiler_output
                )));
            }
            Err(CompileOutcome::Succeeded { .. }) => unreachable!(),
        };
        let blobs = cached.bytes;
        let plugin_len = blobs.len();
        let date_ms = |s: &str| -> Result<i64> {
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
                return Ok(dt.timestamp_millis());
            }
            let d: chrono::NaiveDate = s
                .parse()
                .map_err(|_| JobsError::Invalid(format!("invalid date {s:?}")))?;
            Ok(d.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_millis())
        };
        let start_time_ms = date_ms(request.start_date.as_deref().unwrap_or(&segment.start_date))?;
        let end_time_ms = match request.end_date.as_deref().or(segment.end_date.as_deref()) {
            Some(s) => date_ms(s)?,
            None => {
                let manifest =
                    qsuite_store::CryptoDataStore::new(self.layout().market_dir().join("crypto"))
                        .read_manifest()
                        .map_err(|e| JobsError::External(e.to_string()))?;
                manifest.cutoff_time_ms
            }
        };
        let interval = request
            .bar_interval
            .as_deref()
            .unwrap_or(&study.bar_interval)
            .to_owned();
        let factors = self.factor_service();
        let mut grouped = BTreeMap::<_, Vec<_>>::new();
        for b in &request.factor_bindings {
            grouped.entry(b.factor_id).or_default().push(b.slot.clone());
        }
        let mut mounted_factors = Vec::new();
        for (id, slots) in grouped {
            let detail =
                factors.get_factor_detail_in_study(Some(task.study_id), &id.to_string())?;
            if detail.factor.kind != FactorKind::Expr {
                return Err(JobsError::Invalid(
                    "crypto backtest currently supports expression factors only".into(),
                ));
            }
            mounted_factors.push(WireCryptoBacktestFactor {
                slots,
                expr_toml: detail.factor.expr_toml.ok_or_else(|| {
                    JobsError::Invalid(format!(
                        "expression factor #{} missing expr_toml",
                        detail.factor.id
                    ))
                })?,
            });
        }
        Ok(RunCryptoBacktestRequest {
            plugin_sha256: cached.plugin_sha256,
            plugin_target_abi: qsuite_worker_proto::WorkerTargetAbi::current(),
            plugin_blob: BlobRef {
                offset: 0,
                len: plugin_len
                    .try_into()
                    .map_err(|_| JobsError::Invalid("plugin too large".into()))?,
            },
            blobs,
            interval,
            start_time_ms,
            end_time_ms,
            lookback_bars: 250,
            benchmark: Some(study.benchmark.clone()),
            initial_cash: parse(setting(&request.initial_cash, "100000"))?,
            spot_maker_fee_rate: parse(setting(&request.spot_maker_fee_rate, "0.0010"))?,
            spot_taker_fee_rate: parse(setting(&request.spot_taker_fee_rate, "0.0010"))?,
            perp_maker_fee_rate: parse(setting(&request.perp_maker_fee_rate, "0.0002"))?,
            perp_taker_fee_rate: parse(setting(&request.perp_taker_fee_rate, "0.0005"))?,
            slippage_bps: parse(setting(&request.slippage_bps, "0"))?,
            max_leverage: parse(setting(&request.max_leverage, "1"))?,
            maintenance_margin_rate: parse(setting(&request.maintenance_margin_rate, "0.005"))?,
            liquidation_fee_rate: parse(setting(&request.liquidation_fee_rate, "0.005"))?,
            intrabar_1m: request.intrabar_1m.unwrap_or(false),
            mounted_factors,
            params: request.params.clone(),
        })
    }

    fn mounted_factors(
        &self,
        task: &BacktestTaskRecord,
        attachments: &mut BlobAttachmentBuilder,
    ) -> Result<Vec<WireBacktestFactor>> {
        let store = self.factor_service();
        let mut grouped = BTreeMap::<_, Vec<_>>::new();
        for b in &task.request.factor_bindings {
            grouped.entry(b.factor_id).or_default().push(b.slot.clone());
        }
        let mut factors = Vec::with_capacity(grouped.len());
        for (id, slots) in grouped {
            let spec = store
                .sync_export()
                .get_factor_source_spec_for_study_segment(id, task.study_id, task.segment_seq)?;
            let source = qsuite_worker_proto::pack_wire_factor_source(
                spec,
                &self.layout().blobs_dir(),
                attachments,
            )
            .map_err(|e| JobsError::Invalid(e.to_string()))?;
            factors.push(WireBacktestFactor { slots, source });
        }
        Ok(factors)
    }
}
fn parse<T: std::str::FromStr>(value: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| JobsError::Invalid(format!("invalid backtest setting {value:?}")))
}
fn setting<'a>(value: &'a Option<String>, default: &'a str) -> &'a str {
    value
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(default)
}

fn append_log(log: &RollingLog, message: &str) {
    if let Err(error) = log.write_if(format!("{message}\n").as_bytes(), || Ok(true)) {
        tracing::warn!(%error,"could not append backtest log");
    }
}

#[cfg(test)]
mod phase_tests {
    use super::*;
    #[test]
    fn equal_windows_respect_calendar_gaps_and_segment_bounds() {
        let dates = (1..=27)
            .filter(|d| d % 4 != 0)
            .map(|d| date(&format!("2025-01-{d:02}")).unwrap())
            .collect::<Vec<_>>();
        let windows = phase_windows(&dates, dates[2], dates[15], 5).unwrap();
        assert_eq!(windows.len(), 5);
        for (k, w) in windows.iter().enumerate() {
            assert_eq!(*w, (dates[k + 2], dates[k + 11]));
        }
        for count in [0, 1, 14, 20, 21] {
            assert!(phase_windows(&dates, dates[2], dates[15], count).is_err());
        }
        assert_eq!(
            phase_windows(&dates, dates[0], dates[20], 20)
                .unwrap()
                .len(),
            20
        );
    }

    #[test]
    fn validate_window_allows_explicit_unlocked_history_and_keeps_default_current_segment() {
        let study = StudyRecord {
            id: 1,
            name: "pit-study".into(),
            description: String::new(),
            market: "cn_a".into(),
            bar_interval: "1d".into(),
            fee_bps: 0.0,
            universe: "all_stock".into(),
            benchmark: "000300.SH".into(),
            neutralize: "none".into(),
            exec_price: "open".into(),
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            min_list_days: 60,
            status: qsuite_factor_service::StudyStatus::Active,
            is_default: false,
            current_segment_seq: 2,
            segments: vec![
                qsuite_factor_service::StudySegmentRecord {
                    seq: 1,
                    name: "seg1".into(),
                    start_date: "2018-01-02".into(),
                    end_date: Some("2020-12-31".into()),
                    unlocked_at: None,
                },
                qsuite_factor_service::StudySegmentRecord {
                    seq: 2,
                    name: "seg2".into(),
                    start_date: "2021-01-04".into(),
                    end_date: Some("2024-12-31".into()),
                    unlocked_at: None,
                },
            ],
            phases: vec![qsuite_factor_service::StudyPhaseBinding {
                phase_kind: qsuite_factor_service::PhaseKind::StrategyBacktest,
                segment_seq: 2,
            }],
            created_at: String::new(),
            updated_at: String::new(),
        };
        let base = |start: Option<&str>, end: Option<&str>| BacktestTaskRequest {
            phase: None,
            note: None,
            tags: vec![],
            holdings_attribution: false,
            start_date: start.map(str::to_owned),
            end_date: end.map(str::to_owned),
            initial_cash: None,
            commission_rate: None,
            min_commission: None,
            etf_min_commission: None,
            stamp_duty: None,
            dividend_tax: None,
            transfer_fee_rate: None,
            slippage_bps: None,
            slippage_ticks: None,
            risk_free_rate: None,
            max_volume_ratio: None,
            bar_interval: None,
            max_leverage: None,
            spot_maker_fee_rate: None,
            spot_taker_fee_rate: None,
            perp_maker_fee_rate: None,
            perp_taker_fee_rate: None,
            maintenance_margin_rate: None,
            liquidation_fee_rate: None,
            intrabar_1m: None,
            factor_bindings: vec![],
            params: Default::default(),
            ..BacktestTaskRequest::default()
        };
        // Omitted start_date still defaults to current segment start (Segment 2).
        let mut omitted = base(None, Some("2024-12-31"));
        validate_window(&study, &mut omitted).unwrap();
        assert!(omitted.start_date.is_none());

        // Explicit start_date inside unlocked Segment 1 is allowed.
        let mut hist = base(Some("2019-06-03"), Some("2024-12-31"));
        validate_window(&study, &mut hist).unwrap();
        assert_eq!(hist.start_date.as_deref(), Some("2019-06-03"));

        // Explicit start_date before earliest unlocked segment is rejected.
        let mut too_early = base(Some("2017-12-29"), Some("2024-12-31"));
        assert!(matches!(
            validate_window(&study, &mut too_early),
            Err(JobsError::Invalid(_))
        ));

        // Explicit end_date after current segment end is rejected.
        let mut too_late = base(Some("2021-01-04"), Some("2025-01-02"));
        assert!(matches!(
            validate_window(&study, &mut too_late),
            Err(JobsError::Invalid(_))
        ));
    }

    #[test]
    fn cross_market_and_futures_config_validation() {
        let mut req = BacktestTaskRequest {
            subportfolios: vec![
                qsuite_backtest_store::SubPortfolioSpec {
                    kind: "stock".into(),
                    initial_cash: "800000".into(),
                },
                qsuite_backtest_store::SubPortfolioSpec {
                    kind: "index_futures".into(),
                    initial_cash: "200000".into(),
                },
            ],
            future_margin_rate: Some("0.15".into()),
            future_maintenance_margin_rate: Some("0.10".into()),
            future_open_commission_rate: Some("0.000023".into()),
            future_close_yesterday_commission_rate: Some("0.000023".into()),
            future_close_today_commission_rate: Some("0.00023".into()),
            future_slippage_ticks: Some(2),
            ..BacktestTaskRequest::default()
        };
        let err = validate_cross_market_request("crypto", &req).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("subportfolios"));
        assert!(msg.contains("future_margin_rate"));
        assert!(msg.contains("future_slippage_ticks"));
        assert!(validate_cross_market_request("cn_a", &req).is_ok());

        // Auto-sum initial_cash from subportfolios when omitted.
        let parsed = parse_futures_config(&req).unwrap();
        assert_eq!(parsed.initial_cash, Decimal::from(1_000_000));
        assert_eq!(parsed.subportfolios.len(), 2);
        assert_eq!(parsed.margin_rate, Decimal::new(15, 2));
        assert_eq!(parsed.slippage_ticks, 2);

        // Sum mismatch rejected.
        req.initial_cash = Some("500000".into());
        assert!(matches!(
            parse_futures_config(&req),
            Err(JobsError::Invalid(_))
        ));

        // Unknown subportfolio kind rejected.
        req.initial_cash = None;
        req.subportfolios[0].kind = "options".into();
        assert!(matches!(
            parse_futures_config(&req),
            Err(JobsError::Invalid(_))
        ));

        // Negative cash, > 8 subportfolios, invalid decimal, bad margin/commission ranges.
        req.subportfolios[0].kind = "stock".into();
        req.subportfolios[0].initial_cash = "-100".into();
        assert!(matches!(
            parse_futures_config(&req),
            Err(JobsError::Invalid(_))
        ));
        req.subportfolios = (0..9)
            .map(|_| qsuite_backtest_store::SubPortfolioSpec {
                kind: "stock".into(),
                initial_cash: "100".into(),
            })
            .collect();
        assert!(matches!(
            parse_futures_config(&req),
            Err(JobsError::Invalid(_))
        ));
        req.subportfolios.clear();
        req.initial_cash = Some("1_000".into());
        assert!(matches!(
            parse_futures_config(&req),
            Err(JobsError::Invalid(_))
        ));
        req.initial_cash = Some("0".into());
        assert!(matches!(
            parse_futures_config(&req),
            Err(JobsError::Invalid(_))
        ));
        req.initial_cash = Some("1000000".into());
        req.future_maintenance_margin_rate = Some("0.20".into());
        req.future_margin_rate = Some("0.15".into());
        assert!(matches!(
            parse_futures_config(&req),
            Err(JobsError::Invalid(_))
        ));
        req.future_maintenance_margin_rate = Some("0.08".into());
        req.future_open_commission_rate = Some("1.5".into());
        assert!(matches!(
            parse_futures_config(&req),
            Err(JobsError::Invalid(_))
        ));
        // Validate crypto error includes every individual future_* field.
        let single_crypto = BacktestTaskRequest {
            future_open_commission_rate: Some("0.0001".into()),
            future_close_yesterday_commission_rate: Some("0.0001".into()),
            future_close_today_commission_rate: Some("0.0002".into()),
            future_maintenance_margin_rate: Some("0.08".into()),
            ..BacktestTaskRequest::default()
        };
        let cm = validate_cross_market_request("crypto", &single_crypto)
            .unwrap_err()
            .to_string();
        assert!(cm.contains("future_open_commission_rate"));
        assert!(cm.contains("future_close_yesterday_commission_rate"));
        assert!(cm.contains("future_close_today_commission_rate"));
        assert!(cm.contains("future_maintenance_margin_rate"));

        // cffex_futures alias & future_product_overrides validation + crypto rejection.
        let mut ov_req = BacktestTaskRequest {
            subportfolios: vec![qsuite_backtest_store::SubPortfolioSpec {
                kind: "cffex_futures".into(),
                initial_cash: "500000".into(),
            }],
            future_product_overrides: BTreeMap::from([(
                "t".into(),
                qsuite_backtest_store::FutureProductRuleOverrideSpec {
                    margin_rate: Some("0.04".into()),
                    maintenance_margin_rate: Some("0.025".into()),
                    commission_mode: Some("per_lot".into()),
                    open_commission: Some("3.5".into()),
                    close_yesterday_commission: Some("3.5".into()),
                    close_today_commission: Some("0".into()),
                },
            )]),
            ..BacktestTaskRequest::default()
        };
        let ov_crypto = validate_cross_market_request("crypto", &ov_req)
            .unwrap_err()
            .to_string();
        assert!(ov_crypto.contains("future_product_overrides"));
        let parsed_ov = parse_futures_config(&ov_req).unwrap();
        assert_eq!(
            parsed_ov.subportfolios[0].kind,
            qsuite_worker_proto::SubPortfolioKind::IndexFutures
        );
        assert_eq!(
            parsed_ov
                .product_overrides
                .get(&qsuite_core::FutureProduct::T)
                .and_then(|o| o.margin_rate),
            Some(Decimal::new(4, 2))
        );
        // Case-insensitive duplicate keys rejected.
        ov_req.future_product_overrides.insert(
            "T".into(),
            qsuite_backtest_store::FutureProductRuleOverrideSpec {
                margin_rate: Some("0.05".into()),
                ..Default::default()
            },
        );
        assert!(matches!(
            parse_futures_config(&ov_req),
            Err(JobsError::Invalid(_))
        ));
        // Unknown product and cross-mode missing legs rejected.
        ov_req.future_product_overrides.clear();
        ov_req.future_product_overrides.insert(
            "CU".into(),
            qsuite_backtest_store::FutureProductRuleOverrideSpec::default(),
        );
        assert!(matches!(
            parse_futures_config(&ov_req),
            Err(JobsError::Invalid(_))
        ));
        ov_req.future_product_overrides.clear();
        ov_req.future_product_overrides.insert(
            "T".into(),
            qsuite_backtest_store::FutureProductRuleOverrideSpec {
                commission_mode: Some("by_notional".into()),
                open_commission: Some("0.00001".into()),
                ..Default::default()
            },
        );
        assert!(matches!(
            parse_futures_config(&ov_req),
            Err(JobsError::Invalid(_))
        ));
        // Invalid commission_mode string rejected.
        ov_req.future_product_overrides.insert(
            "T".into(),
            qsuite_backtest_store::FutureProductRuleOverrideSpec {
                commission_mode: Some("flat".into()),
                ..Default::default()
            },
        );
        assert!(matches!(
            parse_futures_config(&ov_req),
            Err(JobsError::Invalid(_))
        ));

        // Optional ETF / money-market ETF slippage fields are rejected for crypto
        // and validated in 0..10000 for cn_a.
        let etf_crypto = BacktestTaskRequest {
            etf_slippage_bps: Some("1.5".into()),
            etf_slippage_ticks: Some(1),
            money_market_etf_slippage_bps: Some("0.1".into()),
            money_market_etf_slippage_ticks: Some(0),
            ..BacktestTaskRequest::default()
        };
        let cm_etf = validate_cross_market_request("crypto", &etf_crypto)
            .unwrap_err()
            .to_string();
        for field in [
            "etf_slippage_bps",
            "etf_slippage_ticks",
            "money_market_etf_slippage_bps",
            "money_market_etf_slippage_ticks",
        ] {
            assert!(cm_etf.contains(field), "missing {field} in {cm_etf}");
        }
        assert!(validate_cross_market_request("cn_a", &etf_crypto).is_ok());

        let costs = cost_parameters(&etf_crypto).unwrap();
        assert_eq!(
            costs.etf_slippage_bps,
            Some(Decimal::from_str_exact("1.5").unwrap())
        );
        assert_eq!(
            costs.money_market_etf_slippage_bps,
            Some(Decimal::from_str_exact("0.1").unwrap())
        );
        for bad in ["-0.1", "10000", "1_0"] {
            let bad_etf = BacktestTaskRequest {
                etf_slippage_bps: Some(bad.into()),
                ..BacktestTaskRequest::default()
            };
            assert!(matches!(
                cost_parameters(&bad_etf),
                Err(JobsError::Invalid(_))
            ));
            let bad_mmf = BacktestTaskRequest {
                money_market_etf_slippage_bps: Some(bad.into()),
                ..BacktestTaskRequest::default()
            };
            assert!(matches!(
                cost_parameters(&bad_mmf),
                Err(JobsError::Invalid(_))
            ));
        }

        // reconstruct_replay_request preserves optional ETF slippage from summary config JSON.
        let dummy_study = StudyRecord {
            id: 1,
            is_default: false,
            market: "cn_a".into(),
            bar_interval: "1d".into(),
            fee_bps: 0.0,
            name: "s".into(),
            description: String::new(),
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 0,
            neutralize: "none".into(),
            exec_price: "open".into(),
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::FrozenLastFold,
            status: StudyStatus::Active,
            current_segment_seq: 1,
            segments: vec![],
            phases: vec![],
            created_at: String::new(),
            updated_at: String::new(),
        };
        let mut run = crate::manager::backtest_report::tests::dummy_run(10, None, None);
        run.config = serde_json::json!({
            "slippage_bps": "15",
            "slippage_ticks": 0,
            "etf_slippage_bps": "1.5",
            "etf_slippage_ticks": 1,
            "money_market_etf_slippage_bps": 0.1,
            "money_market_etf_slippage_ticks": 0,
            "subportfolios": [{"kind": "cffex_futures", "initial_cash": "500000"}],
            "future_product_overrides": {
                "T": {
                    "margin_rate": "0.04",
                    "maintenance_margin_rate": 0.025,
                    "commission_mode": "per_lot",
                    "open_commission": 3.5,
                    "close_yesterday_commission": "3.5",
                    "close_today_commission": 0,
                }
            },
        });
        let mut replay_src = qsuite_backtest_store::UpstreamReplaySource {
            run,
            persisted_request: None,
        };
        let replayed = reconstruct_replay_request(&dummy_study, &replay_src);
        assert_eq!(replayed.etf_slippage_bps.as_deref(), Some("1.5"));
        assert_eq!(replayed.etf_slippage_ticks, Some(1));
        assert_eq!(
            replayed.money_market_etf_slippage_bps.as_deref(),
            Some("0.1")
        );
        assert_eq!(replayed.money_market_etf_slippage_ticks, Some(0));
        assert_eq!(replayed.subportfolios.len(), 1);
        assert_eq!(replayed.subportfolios[0].kind, "cffex_futures");
        let ov_t = replayed.future_product_overrides.get("T").unwrap();
        assert_eq!(ov_t.margin_rate.as_deref(), Some("0.04"));
        assert_eq!(ov_t.maintenance_margin_rate.as_deref(), Some("0.025"));
        assert_eq!(ov_t.commission_mode.as_deref(), Some("per_lot"));
        assert_eq!(ov_t.open_commission.as_deref(), Some("3.5"));
        assert_eq!(ov_t.close_yesterday_commission.as_deref(), Some("3.5"));
        assert_eq!(ov_t.close_today_commission.as_deref(), Some("0"));
        replay_src.run.config = serde_json::json!({});
        let empty_replayed = reconstruct_replay_request(&dummy_study, &replay_src);
        assert_eq!(empty_replayed.etf_slippage_bps, None);
        assert_eq!(empty_replayed.money_market_etf_slippage_ticks, None);
        assert!(empty_replayed.future_product_overrides.is_empty());
    }

    #[test]
    fn mounted_factors_rolling_continuation_and_conflict() {
        use qsuite_factor_service::{
            CreateStudyInput, HoldoutCombinePolicy, LgbmInputFactorSnapshot, PhaseKind,
            SegmentCombineModelRecord, StudyPhaseBinding, StudySegmentInput, UpdateStudyInput,
        };
        use qsuite_factor_types::combine::{CombineConfig, LinearMethod, LinearTrainParams};
        use qsuite_storage::{PathSource, StorageLayout};

        let root = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(root.path().join("home"), PathSource::Cli);
        let blobs_dir = layout.blobs_dir();
        let manager = JobManager::new(crate::JobsConfig {
            seed_defaults: false,
            ..crate::JobsConfig::new(layout)
        })
        .unwrap();
        let fstore = manager.factor_service();
        let study = fstore
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "bt-roll-test",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                ignore_discovery_watermark: true,
                holdout_policy: HoldoutCombinePolicy::FrozenLastFold,
                set_default: false,
                segments: &[
                    StudySegmentInput {
                        name: "train".into(),
                        start_date: "2020-01-02".into(),
                        end_date: Some("2022-12-30".into()),
                    },
                    StudySegmentInput {
                        name: "holdout".into(),
                        start_date: "2023-01-02".into(),
                        end_date: Some("2023-12-29".into()),
                    },
                ],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::HoldoutAudit,
                        segment_seq: 2,
                    },
                ],
            })
            .unwrap();
        let mk = |name: &str, expr: &str| {
            let checked =
                qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, expr).unwrap();
            let outcome = fstore
                .create_factor(qsuite_factor_service::CreateFactorCmd {
                    market: qsuite_core::MarketDomain::CnA,
                    name: Some(name),
                    description: None,
                    definition: qsuite_factor_service::FactorDefinition::Expr {
                        checked: &checked,
                        parents: &[],
                    },
                    origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
                    on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
                })
                .unwrap();
            let f = match outcome {
                qsuite_factor_service::CreateFactorOutcome::Created { factor }
                | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => {
                    factor
                }
            };
            fstore
                .attach_factor_to_study(
                    study.id,
                    f.id,
                    qsuite_factor_service::StudyFactorOrigin::Manual,
                )
                .unwrap()
        };
        let f1 = mk("bf1", "[steps]\noutput = 'close'");
        let f2 = mk("bf2", "[steps]\noutput = 'open'");
        let base_bytes = b"base-model-bytes";
        let seg_bytes = b"seg2-model-bytes";
        let base_sha = qsuite_storage::blobs::put_blob(&blobs_dir, base_bytes).unwrap();
        let seg_sha = qsuite_storage::blobs::put_blob(&blobs_dir, seg_bytes).unwrap();
        let mut cfg = CombineConfig {
            ts_norm_window: Some(10),
            ts_zscore_factor_ids: Some(vec![f2.id]),
            ..Default::default()
        };
        cfg.linear = Some(LinearTrainParams {
            method: LinearMethod::EqualRank,
            ..Default::default()
        });
        let snap1 = LgbmInputFactorSnapshot {
            id: Some(f1.id),
            name: "bf1".into(),
            expr_hash: f1.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: f1.expr_toml.clone().unwrap(),
        };
        let snap2 = LgbmInputFactorSnapshot {
            id: Some(f2.id),
            name: "bf2".into(),
            expr_hash: f2.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: f2.expr_toml.clone().unwrap(),
        };
        let inputs_json = serde_json::to_string(&vec![snap1.clone(), snap2.clone()]).unwrap();
        let extra_json = serde_json::to_string(&vec![snap2.clone()]).unwrap();
        let model_fid: i64 = manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO factors(market,name,expr_toml,expr_hash,kind,source,created_at,updated_at)
                     VALUES('cn_a','lin_bt',NULL,'h_lin_bt','linear','combine','2022-01-01T00:00:00Z','2022-01-01T00:00:00Z')",
                    [],
                )?;
                let fid = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                     VALUES(?1,?2,'accepted','combined','2022-01-01T00:00:00Z','2022-01-01T00:00:00Z')",
                    rusqlite::params![study.id, fid],
                )?;
                tx.execute(
                    "INSERT INTO factor_combine_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,combine_config_json,input_factors_json,extra_factors_json,model_blob_sha256,folds_json,feature_importance_json,oos_predicted_cells)
                     VALUES(?1,'all-stock','000300.SH',0,'2020-01-02','2022-12-30',?2,?3,?4,?5,json_array(json_object('fold_index',0,'train_start','2022-12-30','train_end','2022-12-30',
                            'pred_start','2022-12-30','pred_end','2022-12-30','train_samples',0,'valid_samples',0,
                            'pred_samples',1,'iterations_run',0,'best_iteration',0)),'[]',10)",
                    rusqlite::params![
                        fid,
                        serde_json::to_string(&cfg).unwrap(),
                        inputs_json,
                        extra_json,
                        base_sha
                    ],
                )?;
                Ok::<_, rusqlite::Error>(fid)
            })
            .unwrap();
        let mk_task = |seg: i32| BacktestTaskRecord {
            id: 1,
            task_id: 1,
            study_id: study.id,
            segment_seq: seg,
            source_run_id: None,
            name: None,
            strategy_id: 1,
            strategy_name: "s".into(),
            strategy_build_id: 1,
            build_seq: 1,
            build_source_sha256: "0".repeat(64),
            status: BacktestTaskStatus::Running,
            request: BacktestTaskRequest {
                factor_bindings: vec![qsuite_backtest_store::BacktestFactorBinding {
                    slot: "alpha".into(),
                    factor_id: model_fid,
                    factor_name: Some("lin_bt".into()),
                    factor_kind: "linear".into(),
                }],
                ..BacktestTaskRequest::default()
            },
            run_id: None,
            error_message: None,
            stage: None,
            progress_done: None,
            progress_total: None,
            timing: None,
            created_at: String::new(),
            started_at: None,
            finished_at: None,
            updated_at: String::new(),
        };

        // (a) FrozenLastFold uses base model blob and deduplicates extra_exprs.
        use qsuite_worker_proto::WireFactorSource;
        let mut attachments = BlobAttachmentBuilder::new();
        let mounted_frozen = manager
            .mounted_factors(&mk_task(2), &mut attachments)
            .unwrap();
        match &mounted_frozen[0].source {
            WireFactorSource::Combine {
                model_sha256,
                model_blob,
                extra_exprs,
                ts_zscore_col_indices,
                ..
            } => {
                assert_eq!(model_sha256, &base_sha);
                let bytes = model_blob.bytes(attachments.as_bytes()).unwrap();
                assert_eq!(bytes, base_bytes);
                assert!(qsuite_worker_proto::verify_blob_sha256(bytes, model_sha256).is_ok());
                assert!(extra_exprs.is_empty());
                assert_eq!(ts_zscore_col_indices, &vec![1]);
            }
            _ => panic!("expected Combine source"),
        }

        // Switch to RollingContinuation before HoldoutAudit.
        fstore
            .update_study(
                &study.id.to_string(),
                UpdateStudyInput {
                    holdout_policy: Some(HoldoutCombinePolicy::RollingContinuation),
                    ..Default::default()
                },
            )
            .unwrap();
        // (b) Missing segment 2 continuation model returns JobsError::Conflict.
        let err = manager
            .mounted_factors(&mk_task(2), &mut BlobAttachmentBuilder::new())
            .unwrap_err();
        assert!(matches!(err, JobsError::Conflict(_)));

        // (c) Saved segment 2 continuation model is mounted bit-exact.
        fstore.advance_study(&study.id.to_string()).unwrap();
        fstore
            .save_segment_combine_model(&SegmentCombineModelRecord {
                factor_id: model_fid,
                study_id: study.id,
                segment_seq: 2,
                input_factors: vec![snap1, snap2.clone()],
                extra_factors: vec![snap2],
                model_blob_sha256: seg_sha.clone(),
                folds: vec![],
                oos_predicted_cells: 20,
                created_at: String::new(),
            })
            .unwrap();
        let mut attachments2 = BlobAttachmentBuilder::new();
        let mounted_cont = manager
            .mounted_factors(&mk_task(2), &mut attachments2)
            .unwrap();
        match &mounted_cont[0].source {
            WireFactorSource::Combine {
                model_sha256,
                model_blob,
                extra_exprs,
                ts_zscore_col_indices,
                ..
            } => {
                assert_eq!(model_sha256, &seg_sha);
                let bytes = model_blob.bytes(attachments2.as_bytes()).unwrap();
                assert_eq!(bytes, seg_bytes);
                assert!(qsuite_worker_proto::verify_blob_sha256(bytes, model_sha256).is_ok());
                assert!(extra_exprs.is_empty());
                assert_eq!(ts_zscore_col_indices, &vec![1]);
            }
            _ => panic!("expected Combine source"),
        }
    }

    #[test]
    fn backtest_request_with_plugin_offsets_mounted_model_blobs_and_roundtrips() {
        use qsuite_factor_service::{
            CreateStudyInput, HoldoutCombinePolicy, LgbmInputFactorSnapshot, PhaseKind,
            StudyPhaseBinding, StudySegmentInput,
        };
        use qsuite_factor_types::combine::{CombineConfig, LinearMethod, LinearTrainParams};
        use qsuite_factor_types::gru::GruTrainConfig;
        use qsuite_storage::{PathSource, StorageLayout};
        use qsuite_strategy_compiler::CachedPlugin;
        use qsuite_worker_proto::{
            MasterToWorker, WireFactorSource, WorkerTargetAbi, verify_blob_sha256,
        };

        let root = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(root.path().join("home"), PathSource::Cli);
        let blobs_dir = layout.blobs_dir();
        let manager = JobManager::new(crate::JobsConfig {
            seed_defaults: false,
            ..crate::JobsConfig::new(layout)
        })
        .unwrap();
        let fstore = manager.factor_service();
        let study = fstore
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "bt-plugin-offset-test",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                ignore_discovery_watermark: true,
                holdout_policy: HoldoutCombinePolicy::FrozenLastFold,
                set_default: false,
                segments: &[StudySegmentInput {
                    name: "train".into(),
                    start_date: "2020-01-02".into(),
                    end_date: Some("2022-12-30".into()),
                }],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                ],
            })
            .unwrap();
        let checked = qsuite_factor::compile_expr(
            qsuite_core::MarketDomain::CnA,
            "[steps]\noutput = 'close'",
        )
        .unwrap();
        let base_factor = match fstore
            .create_factor(qsuite_factor_service::CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: Some("base_expr"),
                description: None,
                definition: qsuite_factor_service::FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        {
            qsuite_factor_service::CreateFactorOutcome::Created { factor }
            | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
        };
        fstore
            .attach_factor_to_study(
                study.id,
                base_factor.id,
                qsuite_factor_service::StudyFactorOrigin::Manual,
            )
            .unwrap();

        let combine_bytes = b"combine-model-blob-payload-bytes";
        let gru_bytes = b"gru-model-blob-payload-bytes-extra";
        let combine_sha = qsuite_storage::blobs::put_blob(&blobs_dir, combine_bytes).unwrap();
        let gru_sha = qsuite_storage::blobs::put_blob(&blobs_dir, gru_bytes).unwrap();
        let cfg = CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::EqualRank,
                ..Default::default()
            }),
            ..Default::default()
        };
        let snap = LgbmInputFactorSnapshot {
            id: Some(base_factor.id),
            name: "base_expr".into(),
            expr_hash: base_factor.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: base_factor.expr_toml.clone().unwrap(),
        };
        let inputs_json = serde_json::to_string(&vec![snap]).unwrap();
        let gru_cfg_json = serde_json::to_string(&GruTrainConfig::default()).unwrap();

        let (combine_fid, gru_fid): (i64, i64) = manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO factors(market,name,expr_toml,expr_hash,kind,source,created_at,updated_at)
                     VALUES('cn_a','lin_offset',NULL,'h_lin_offset','linear','combine','2022-01-01T00:00:00Z','2022-01-01T00:00:00Z')",
                    [],
                )?;
                let cfid = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                     VALUES(?1,?2,'accepted','combined','2022-01-01T00:00:00Z','2022-01-01T00:00:00Z')",
                    rusqlite::params![study.id, cfid],
                )?;
                tx.execute(
                    "INSERT INTO factor_combine_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,combine_config_json,input_factors_json,extra_factors_json,model_blob_sha256,folds_json,feature_importance_json,oos_predicted_cells)
                     VALUES(?1,'all-stock','000300.SH',0,'2020-01-02','2022-12-30',?2,?3,'[]',?4,'[]','[]',10)",
                    rusqlite::params![cfid, serde_json::to_string(&cfg).unwrap(), inputs_json, combine_sha],
                )?;

                tx.execute(
                    "INSERT INTO factors(market,name,expr_toml,expr_hash,kind,source,created_at,updated_at)
                     VALUES('cn_a','gru_offset',NULL,'h_gru_offset','gru','gru','2022-01-01T00:00:00Z','2022-01-01T00:00:00Z')",
                    [],
                )?;
                let gfid = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                     VALUES(?1,?2,'accepted','combined','2022-01-01T00:00:00Z','2022-01-01T00:00:00Z')",
                    rusqlite::params![study.id, gfid],
                )?;
                tx.execute(
                    "INSERT INTO factor_gru_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,gru_config_json,extra_factors_json,model_blob_sha256,folds_json,oos_predicted_cells,factor_set_id)
                     VALUES(?1,'all-stock','000300.SH',0,'2020-01-02','2022-12-30',?2,'[]',?3,'[]',10,NULL)",
                    rusqlite::params![gfid, gru_cfg_json, gru_sha],
                )?;
                Ok::<_, rusqlite::Error>((cfid, gfid))
            })
            .unwrap();

        let task = BacktestTaskRecord {
            id: 7,
            task_id: 7,
            study_id: study.id,
            segment_seq: 1,
            source_run_id: None,
            name: None,
            strategy_id: 1,
            strategy_name: "s".into(),
            strategy_build_id: 1,
            build_seq: 1,
            build_source_sha256: "0".repeat(64),
            status: BacktestTaskStatus::Running,
            request: BacktestTaskRequest {
                factor_bindings: vec![
                    qsuite_backtest_store::BacktestFactorBinding {
                        slot: "alpha_combine".into(),
                        factor_id: combine_fid,
                        factor_name: Some("lin_offset".into()),
                        factor_kind: "linear".into(),
                    },
                    qsuite_backtest_store::BacktestFactorBinding {
                        slot: "alpha_gru".into(),
                        factor_id: gru_fid,
                        factor_name: Some("gru_offset".into()),
                        factor_kind: "gru".into(),
                    },
                ],
                ..BacktestTaskRequest::default()
            },
            run_id: None,
            error_message: None,
            stage: None,
            progress_done: None,
            progress_total: None,
            timing: None,
            created_at: String::new(),
            started_at: None,
            finished_at: None,
            updated_at: String::new(),
        };

        let plugin_bytes = b"\x7fELF-fake-strategy-plugin-binary-payload".to_vec();
        let plugin_sha = qsuite_worker_proto::sha256_hex(&plugin_bytes);
        let cached = CachedPlugin {
            target_abi: WorkerTargetAbi::current(),
            plugin_sha256: plugin_sha.clone(),
            bytes: plugin_bytes.clone(),
            recompiled: true,
        };

        // Case A: include_plugin_bytes = true shifts mounted model offsets past plugin_blob.
        let req = manager
            .backtest_request_with_plugin(&task, cached.clone(), true)
            .unwrap();
        assert_eq!(
            req.plugin_blob,
            Some(BlobRef {
                offset: 0,
                len: plugin_bytes.len() as u32,
            })
        );
        let frame = MasterToWorker::Request {
            req_id: 1,
            manifest_id: None,
            estimated_core_secs: None,
            payload: ComputeRequest::RunBacktest(Box::new(req)),
        }
        .encode()
        .unwrap();
        let MasterToWorker::Request {
            payload: ComputeRequest::RunBacktest(decoded),
            ..
        } = MasterToWorker::decode(&frame).unwrap()
        else {
            panic!("expected decoded RunBacktest request");
        };
        let dec_plugin = decoded.plugin_blob.unwrap().bytes(&decoded.blobs).unwrap();
        assert_eq!(dec_plugin, plugin_bytes.as_slice());
        assert!(verify_blob_sha256(dec_plugin, &decoded.plugin_sha256).is_ok());

        for mounted in &decoded.mounted_factors {
            match &mounted.source {
                WireFactorSource::Combine {
                    model_sha256,
                    model_blob,
                    ..
                } => {
                    assert!(model_blob.offset as usize >= plugin_bytes.len());
                    let bytes = model_blob.bytes(&decoded.blobs).unwrap();
                    assert!(verify_blob_sha256(bytes, model_sha256).is_ok());
                    assert_eq!(bytes, combine_bytes);
                }
                WireFactorSource::Gru {
                    model_sha256,
                    model_blob,
                    ..
                } => {
                    assert!(model_blob.offset as usize >= plugin_bytes.len());
                    let bytes = model_blob.bytes(&decoded.blobs).unwrap();
                    assert!(verify_blob_sha256(bytes, model_sha256).is_ok());
                    assert_eq!(bytes, gru_bytes);
                }
                other => panic!("unexpected factor source: {other:?}"),
            }
        }

        // Case B: include_plugin_bytes = false starts mounted model blobs at offset 0.
        let req_warm = manager
            .backtest_request_with_plugin(&task, cached.clone(), false)
            .unwrap();
        assert!(req_warm.plugin_blob.is_none());
        let first_offset = match &req_warm.mounted_factors[0].source {
            WireFactorSource::Combine { model_blob, .. }
            | WireFactorSource::Gru { model_blob, .. } => model_blob.offset,
            other => panic!("unexpected factor source: {other:?}"),
        };
        assert_eq!(first_offset, 0);
        for mounted in &req_warm.mounted_factors {
            match &mounted.source {
                WireFactorSource::Combine {
                    model_sha256,
                    model_blob,
                    ..
                } => {
                    let bytes = model_blob.bytes(&req_warm.blobs).unwrap();
                    assert!(verify_blob_sha256(bytes, model_sha256).is_ok());
                    assert_eq!(bytes, combine_bytes);
                }
                WireFactorSource::Gru {
                    model_sha256,
                    model_blob,
                    ..
                } => {
                    let bytes = model_blob.bytes(&req_warm.blobs).unwrap();
                    assert!(verify_blob_sha256(bytes, model_sha256).is_ok());
                    assert_eq!(bytes, gru_bytes);
                }
                other => panic!("unexpected factor source: {other:?}"),
            }
        }

        // Case C: corrupted plugin_sha256 is rejected during packing.
        let mut bad_cached = cached;
        bad_cached.plugin_sha256 = "0".repeat(64);
        assert!(matches!(
            manager.backtest_request_with_plugin(&task, bad_cached, true),
            Err(JobsError::Invalid(_))
        ));
    }

    #[test]
    fn mounted_factors_resolves_gru_continuation_or_conflicts() {
        use crate::JobsConfig;
        use qsuite_backtest_store::BacktestFactorBinding;
        use qsuite_factor_service::{
            CreateStudyInput, GruExtraFactorSnapshot, HoldoutCombinePolicy, PhaseKind,
            SegmentGruModelRecord, StudyPhaseBinding, StudySegmentInput, UpdateStudyInput,
        };
        use qsuite_factor_types::gru::GruTrainConfig;
        use qsuite_storage::{PathSource, StorageLayout};
        use qsuite_worker_proto::WireFactorSource;

        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
        layout.ensure_dirs().unwrap();
        let cfg = JobsConfig::new(layout.clone());
        let manager = JobManager::new(cfg).unwrap();
        let fstore = manager.factor_service();
        let study = fstore
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "gru_mount_study",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                segments: &[
                    StudySegmentInput {
                        name: "s1".into(),
                        start_date: "2023-01-03".into(),
                        end_date: Some("2024-12-31".into()),
                    },
                    StudySegmentInput {
                        name: "s2".into(),
                        start_date: "2025-01-02".into(),
                        end_date: Some("2026-12-18".into()),
                    },
                ],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::HoldoutAudit,
                        segment_seq: 2,
                    },
                ],
                ignore_discovery_watermark: false,
                holdout_policy: HoldoutCombinePolicy::RollingContinuation,
                set_default: true,
            })
            .unwrap();
        let base_bytes = b"gru-base-seg1-blob".to_vec();
        let seg_bytes = b"gru-cont-seg2-blob".to_vec();
        let base_sha = qsuite_storage::blobs::put_blob(&layout.blobs_dir(), &base_bytes).unwrap();
        let seg_sha = qsuite_storage::blobs::put_blob(&layout.blobs_dir(), &seg_bytes).unwrap();
        let gru_cfg = serde_json::to_string(&GruTrainConfig::default()).unwrap();
        let gru_id = 601_i64;
        manager
            .db_pool()
            .write_tx(|tx| -> Result<()> {
                tx.execute(
                    "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'gru_m', 'gru', NULL, 'gru_hash_601', NULL, NULL, 'gru', '2024-01-01', '2024-01-01')",
                    [gru_id],
                )?;
                tx.execute(
                    "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                     VALUES(?1, 'all-stock', '000300.SH', 0, '2023-01-03', '2024-08-30', ?2, '[]', ?3, '[]', 10, NULL)",
                    rusqlite::params![gru_id, gru_cfg, base_sha],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES(?1, ?2, 'accepted', 'seeded', '2024-01-01', '2024-01-01')",
                    rusqlite::params![study.id, gru_id],
                )?;
                Ok(())
            })
            .unwrap();
        let mk_task = |segment_seq: i32| BacktestTaskRecord {
            id: 1,
            task_id: 1,
            study_id: study.id,
            segment_seq,
            source_run_id: None,
            name: None,
            strategy_id: 1,
            strategy_name: "s".into(),
            strategy_build_id: 1,
            build_seq: 1,
            build_source_sha256: "0".repeat(64),
            status: BacktestTaskStatus::Running,
            request: BacktestTaskRequest {
                factor_bindings: vec![BacktestFactorBinding {
                    slot: "alpha".into(),
                    factor_id: gru_id,
                    factor_name: Some("gru_m".into()),
                    factor_kind: "gru".into(),
                }],
                ..BacktestTaskRequest::default()
            },
            run_id: None,
            error_message: None,
            stage: None,
            progress_done: None,
            progress_total: None,
            timing: None,
            created_at: String::new(),
            started_at: None,
            finished_at: None,
            updated_at: String::new(),
        };
        // (a) Segment 1 mounts base GRU blob.
        let mut att1 = BlobAttachmentBuilder::new();
        let m1 = manager.mounted_factors(&mk_task(1), &mut att1).unwrap();
        match &m1[0].source {
            WireFactorSource::Gru {
                model_sha256,
                model_blob,
                ..
            } => {
                assert_eq!(model_sha256, &base_sha);
                assert_eq!(model_blob.bytes(att1.as_bytes()).unwrap(), base_bytes);
            }
            _ => panic!("expected Gru source"),
        }
        // (b) Segment 2 without continuation returns Conflict.
        assert!(matches!(
            manager.mounted_factors(&mk_task(2), &mut BlobAttachmentBuilder::new()),
            Err(JobsError::Conflict(_))
        ));
        // (c) Segment 2 with continuation mounts new blob and extra_factors.
        fstore.advance_study(&study.id.to_string()).unwrap();
        fstore
            .save_segment_gru_model(&SegmentGruModelRecord {
                factor_id: gru_id,
                study_id: study.id,
                segment_seq: 2,
                extra_factors: vec![GruExtraFactorSnapshot {
                    id: Some(901),
                    name: "ext".into(),
                    expr_hash: "h901".into(),
                    expr_toml: "[steps]\noutput = 'close'".into(),
                    warmup_days: 0,
                }],
                model_blob_sha256: seg_sha.clone(),
                folds: vec![],
                oos_predicted_cells: 20,
                created_at: String::new(),
            })
            .unwrap();
        let mut att2 = BlobAttachmentBuilder::new();
        let m2 = manager.mounted_factors(&mk_task(2), &mut att2).unwrap();
        match &m2[0].source {
            WireFactorSource::Gru {
                model_sha256,
                model_blob,
                extra_factors,
                ..
            } => {
                assert_eq!(model_sha256, &seg_sha);
                assert_eq!(model_blob.bytes(att2.as_bytes()).unwrap(), seg_bytes);
                assert_eq!(extra_factors.len(), 1);
            }
            _ => panic!("expected Gru source"),
        }
        // (d) Policy cannot be changed back after segment GRU model exists.
        assert!(matches!(
            fstore.update_study(
                &study.id.to_string(),
                UpdateStudyInput {
                    holdout_policy: Some(HoldoutCombinePolicy::FrozenLastFold),
                    ..Default::default()
                },
            ),
            Err(qsuite_factor_service::FactorServiceError::StudyBoundaryViolation(_))
        ));
    }
}
