//! Read-only attribution. SQLite is only held while gathering archive metadata.
//! The worker owns decompression, market lookups and per-security calculations.
use super::{
    BacktestReportOptions, JobManager, JobsError, Result, StudyRecord,
    study_data::resolve_unlocked_end,
};
use crate::cluster::ClusterComputeBackend;
use qsuite_backtest_store::{BacktestRunSummary, ResolvedBacktestTarget};
use qsuite_backtest_types::DailyEquityRow;
use qsuite_core::{Decimal, SecurityId, TradeDate};
use qsuite_risk_cne5::portfolio::{self, Attribution};
use qsuite_worker_proto::{
    BlobAttachmentBuilder, ComputeRequest, ComputeResponse, KernelBackend, PortfolioCne5Request,
};
use std::{
    collections::{BTreeMap, VecDeque},
    path::Path,
    sync::{Arc, Mutex, OnceLock, atomic::AtomicBool},
    time::{Duration, Instant},
};

type Days = Vec<(TradeDate, Attribution)>;
type Entry = OnceLock<(Instant, std::result::Result<Days, String>)>;
const MAX_REPORTS: usize = 8;
const REPORT_TTL: Duration = Duration::from_secs(120);
const PARTS_PER_BATCH: usize = 64;

#[derive(Debug, PartialEq, Clone)]
struct Key {
    study: i64,
    segment: i32,
    end: TradeDate,
    manifest: String,
    benchmark: Option<SecurityId>,
    runs: Vec<i64>,
}

#[derive(Default)]
pub(super) struct Cache(Mutex<VecDeque<(Key, Arc<Entry>)>>);
impl Cache {
    fn acquire(&self, key: &Key) -> Result<Arc<Entry>> {
        let mut entries = self.0.lock().unwrap();
        entries.retain(|(_, entry)| {
            entry
                .get()
                .is_none_or(|(created, days)| created.elapsed() < REPORT_TTL && days.is_ok())
        });
        if let Some((_, entry)) = entries.iter().find(|(k, _)| k == key) {
            return Ok(entry.clone());
        }
        if entries.len() >= MAX_REPORTS {
            let i = entries
                .iter()
                .position(|(_, entry)| entry.get().is_some())
                .ok_or_else(|| JobsError::Conflict("CNE5 归因计算繁忙".into()))?;
            entries.remove(i);
        }
        let entry = Arc::new(OnceLock::new());
        entries.push_back((key.clone(), entry.clone()));
        Ok(entry)
    }
}

fn benchmark(runs: &[&BacktestRunSummary], requested: Option<&str>) -> Result<Option<SecurityId>> {
    let selected = if let Some(value) = requested {
        Some(value)
    } else {
        let first = runs.first().and_then(|r| r.benchmark.as_deref());
        if runs.iter().any(|r| r.benchmark.as_deref() != first) {
            return Err(JobsError::Invalid(
                "相位组基准不同，请显式指定 benchmark".into(),
            ));
        }
        first
    };
    match selected {
        Some("none") | None => Ok(None),
        Some(raw) => SecurityId::parse(raw)
            .ok()
            .filter(|&id| qsuite_core::index_registry::broad_index_spec(id).is_some())
            .map(Some)
            .ok_or_else(|| {
                JobsError::Invalid(format!("benchmark 应为可用指数代码或 none，收到 {raw}"))
            }),
    }
}

struct Source<'a> {
    key: &'a Key,
    blobs: &'a Path,
    archive: &'a BTreeMap<i64, Vec<String>>,
    curves: &'a BTreeMap<i64, Vec<DailyEquityRow>>,
}
impl Source<'_> {
    fn compute(
        &self,
        runs: &[&BacktestRunSummary],
        backend: &mut dyn KernelBackend,
    ) -> Result<Days> {
        let mut totals = BTreeMap::<TradeDate, (usize, Attribution)>::new();
        for run in runs {
            let run_id = run.id;
            let hashes = &self.archive[&run_id];
            let initial_cash = run
                .initial_cash
                .parse::<Decimal>()
                .map_err(|_| JobsError::Invalid(format!("回测 #{run_id} 初始资金无效")))?;
            let mut pending = Vec::new();
            let mut next_row = 0;
            let mut columns = 0;
            for (batch, hashes_batch) in hashes.chunks(PARTS_PER_BATCH).enumerate() {
                let first_part = batch * PARTS_PER_BATCH;
                let prefix_size = pending.len();
                let mut wire = BlobAttachmentBuilder::from_prefix(pending)
                    .map_err(|e| JobsError::External(e.to_string()))?;
                let mut chunks = Vec::with_capacity(hashes_batch.len());
                for (i, hash) in hashes_batch.iter().enumerate() {
                    let blob = wire.attach_from_blobs_dir(self.blobs, hash).map_err(|e| {
                        JobsError::External(format!(
                            "回测 #{run_id} 持仓归档块 {} 读取失败，{e}",
                            first_part + i
                        ))
                    })?;
                    chunks.push((hash.clone(), blob));
                }
                let request = PortfolioCne5Request {
                    run_id,
                    market_manifest: self.key.manifest.clone(),
                    benchmark: self.key.benchmark,
                    unlocked_end: self.key.end,
                    initial_cash,
                    curve: self.curves[&run_id].clone(),
                    first_part,
                    last_batch: first_part + chunks.len() == hashes.len(),
                    next_row,
                    columns,
                    prefix_size,
                    chunks,
                    blobs: wire.into_bytes(),
                };
                let result = backend
                    .execute_request(
                        ComputeRequest::PortfolioCne5(Box::new(request)),
                        &AtomicBool::new(false),
                    )
                    .map_err(|e| {
                        JobsError::External(format!("回测 #{run_id} 持仓归因失败，{e}"))
                    })?;
                let ComputeResponse::PortfolioAttributed(response) = result else {
                    return Err(JobsError::External(
                        "unexpected portfolio attribution response".into(),
                    ));
                };
                next_row = response.next_row;
                columns = response.columns;
                pending = response.pending;
                for (date, day) in response.days {
                    let (count, total) = totals.entry(date).or_default();
                    *count += 1;
                    total.add_phase(&day, runs.len());
                }
            }
        }
        Ok(totals
            .into_iter()
            .filter_map(|(date, (n, day))| (n == runs.len()).then_some((date, day)))
            .collect())
    }
}

impl JobManager {
    pub(super) fn portfolio_cne5(
        &self,
        study: &StudyRecord,
        target: &ResolvedBacktestTarget,
        curves: &BTreeMap<i64, Vec<DailyEquityRow>>,
        opts: &BacktestReportOptions,
    ) -> Result<portfolio::Report> {
        let runs: Vec<&BacktestRunSummary> = match target {
            ResolvedBacktestTarget::Single { run, .. } => vec![run.as_ref()],
            ResolvedBacktestTarget::Group { phases, .. } => phases.iter().collect(),
        };
        if runs.is_empty() || runs.iter().any(|r| r.market != "cn_a") {
            return Err(JobsError::Invalid("CNE5 归因需要 A 股回测".into()));
        }
        let benchmark = benchmark(&runs, opts.benchmark.as_deref())?;
        let ids: Vec<_> = runs.iter().map(|r| r.id).collect();
        let archive = self
            .backtest_store()
            .archive_position_hashes_by_run_ids_in_study(
                study.id,
                study.current_segment_seq,
                &ids,
            )?;
        for id in &ids {
            if archive.get(id).is_none_or(Vec::is_empty) {
                return Err(JobsError::Invalid(format!(
                    "回测 #{id} 缺少日终持仓归档，无法执行 CNE5 归因"
                )));
            }
        }
        let pin = self
            .inner
            .cluster
            .pin_current_manifest()
            .map_err(|e| JobsError::External(e.to_string()))?
            .ok_or_else(|| JobsError::Invalid("缺少 CNE5 行情快照".into()))?;
        let (manifest, market) = self
            .inner
            .market_data
            .open_snapshot(Some(pin.manifest_id()))
            .map_err(|e| JobsError::External(e.to_string()))?;
        let calendar = market
            .read_trading_calendar()
            .map_err(|e| JobsError::External(e.to_string()))?;
        let (segment, end) = resolve_unlocked_end(study, calendar.last())?;
        for run in &runs {
            let Some(rows) = curves.get(&run.id).filter(|v| !v.is_empty()) else {
                return Err(JobsError::Invalid(format!("回测 #{} 缺少日终净值", run.id)));
            };
            if run
                .end_date
                .parse::<TradeDate>()
                .ok()
                .is_none_or(|d| d > end)
                || rows.iter().any(|r| r.trade_date > end)
            {
                return Err(JobsError::Invalid(format!(
                    "回测 #{} 收益实现日超过课题解锁日 {end}",
                    run.id
                )));
            }
        }
        let model = market
            .read_manifest()
            .map_err(|e| JobsError::External(e.to_string()))?;
        if !model.cne5_available() {
            return Err(JobsError::Invalid(
                "行情快照缺少有效的 CNE5 暴露和因子收益".into(),
            ));
        }
        for run in &runs {
            let rows = &curves[&run.id];
            model
                .cne5_sessions(
                    &calendar,
                    rows[0].trade_date,
                    rows[rows.len() - 1].trade_date,
                )
                .map_err(|e| JobsError::Invalid(format!("回测 #{} {e}", run.id)))?;
        }
        let key = Key {
            study: study.id,
            segment,
            end,
            manifest,
            benchmark,
            runs: ids,
        };
        let entry = self.inner.portfolio_cache.acquire(&key)?;
        let (_, days) = entry.get_or_init(|| {
            let (_cancel, rx) = tokio::sync::watch::channel(false);
            let mut backend = ClusterComputeBackend::for_portfolio(pin, rx);
            let source = Source {
                key: &key,
                blobs: &self.layout().blobs_dir(),
                archive: &archive,
                curves,
            };
            let result = source
                .compute(&runs, &mut backend)
                .map_err(|e| e.to_string());
            (Instant::now(), result)
        });
        let days = days.as_ref().map_err(|e| JobsError::External(e.clone()))?;
        let current = self
            .factor_service()
            .resolve_study(Some(&study.id.to_string()))?;
        if resolve_unlocked_end(&current, calendar.last())? != (segment, end) {
            return Err(JobsError::Conflict(
                "课题可见区间已变化，请重新读取归因".into(),
            ));
        }
        portfolio::summarize(days, benchmark, key.manifest, opts.monthly)
            .map_err(JobsError::Invalid)
    }
}

#[cfg(test)]
mod tests;
