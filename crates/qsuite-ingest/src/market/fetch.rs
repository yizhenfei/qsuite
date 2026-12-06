use super::*;
use crate::*;
use qsuite_core::{Exchange, SecurityId, SecurityType, TradeDate};
use std::sync::{Arc, Condvar, Mutex, atomic::AtomicBool};
enum BaoStockSlot<'a> {
    Borrowed(&'a mut dyn BaoStockTransport),
    Owned(Box<dyn BaoStockTransport>),
}

pub struct BaoStockPool<'a> {
    slots: Mutex<Vec<BaoStockSlot<'a>>>,
    available: Condvar,
}

struct Checkout<'pool, 'a> {
    pool: &'pool BaoStockPool<'a>,
    slot: Option<BaoStockSlot<'a>>,
}

impl Drop for Checkout<'_, '_> {
    fn drop(&mut self) {
        self.pool
            .slots
            .lock()
            .unwrap()
            .push(self.slot.take().unwrap());
        self.pool.available.notify_one();
    }
}

impl<'a> BaoStockPool<'a> {
    pub fn single(client: &'a mut dyn BaoStockTransport) -> Self {
        Self {
            slots: Mutex::new(vec![BaoStockSlot::Borrowed(client)]),
            available: Condvar::new(),
        }
    }

    pub fn owned(clients: Vec<Box<dyn BaoStockTransport>>) -> Self {
        assert!(!clients.is_empty());
        Self {
            slots: Mutex::new(clients.into_iter().map(BaoStockSlot::Owned).collect()),
            available: Condvar::new(),
        }
    }

    pub fn with_client<R>(&self, f: impl FnOnce(&mut dyn BaoStockTransport) -> R) -> R {
        let mut slots = self
            .available
            .wait_while(self.slots.lock().unwrap(), |s| s.is_empty())
            .unwrap();
        let mut checkout = Checkout {
            pool: self,
            slot: slots.pop(),
        };
        drop(slots);
        match checkout.slot.as_mut().unwrap() {
            BaoStockSlot::Borrowed(client) => f(*client),
            BaoStockSlot::Owned(client) => f(client.as_mut()),
        }
    }
}

pub struct MarketFetchContext<'a> {
    pub http: &'a HttpClient,
    pub baostock: BaoStockPool<'a>,
    pub cache: &'a RawCache,
    pub cutoff_date: TradeDate,
    pub force: bool,
    pub config: &'a BatchConfig,
    pub cancel_flag: Arc<AtomicBool>,
}
enum Request {
    Http,
    Daily(TradeDate, TradeDate),
    EmBulk { prefix: String, max_pages: usize },
}
struct Dataset {
    kind: &'static str,
    id: SecurityId,
    url: String,
    end: Option<TradeDate>,
    request: Request,
}
fn task(
    section: &str,
    kind: &'static str,
    id: SecurityId,
    file: String,
    url: String,
    end: Option<TradeDate>,
    request: Request,
) -> BatchTask<Dataset> {
    let source = url
        .split_once("://")
        .and_then(|p| p.1.split('/').next())
        .unwrap_or(BAOSTOCK_HOST)
        .split(':')
        .next()
        .unwrap();
    BatchTask {
        source: source.into(),
        key: format!("market/{section}/{kind}/{file}"),
        payload: Dataset {
            kind,
            id,
            url,
            end,
            request,
        },
    }
}
fn validate(kind: &str, id: SecurityId, body: &[u8]) -> Result<()> {
    match kind {
        "baostock" => {
            parse_baostock_market_bars(body)?;
        }
        "tencent" => {
            parse_tencent_market_bars(id, body)?;
        }
        "sohu" => {
            parse_sohu_market_bars(body)?;
        }
        "sina_klc" => {
            decode_sina_klc_bars(body)?;
        }
        "sse_yunhq" => {
            parse_sse_yunhq_bars(body)?;
        }
        "baostock_div" => {
            parse_baostock_corporate_actions(body)?;
        }
        "sina" => {
            parse_sina_corporate_actions(id, body)?;
        }
        "sohu_div" => {
            parse_sohu_corporate_actions(id, body)?;
        }
        "jqka" => {
            parse_jqka_corporate_actions(id, body)?;
        }
        "fundf10" => {
            parse_fundf10_corporate_actions(id, body)?;
        }
        "pingzhongdata" => {
            parse_pingzhongdata_corporate_actions(id, body)?;
        }
        "eastmoney_det_bulk" => {
            parse_eastmoney_bulk_corporate_actions("eastmoney_det", body)?;
        }
        "eastmoney_allot_bulk" => {
            parse_eastmoney_bulk_corporate_actions("eastmoney_allot", body)?;
        }
        "former_names_em" => {
            parse_former_names_eastmoney(body)?;
        }
        "former_names_em_bulk" => {
            parse_former_names_eastmoney_bulk(body)?;
        }
        "former_names_sina" => {
            parse_former_names_sina(body)?;
        }
        "notice" => {
            parse_delisting_notice_start(body)?;
        }
        _ => {
            parse_eastmoney_corporate_actions(id, kind, body)?;
        }
    }
    Ok(())
}
fn cached(cache: &RawCache, cutoff: TradeDate, force: bool, t: &BatchTask<Dataset>) -> bool {
    let d = &t.payload;
    let rel = &t.key;

    !force
        && (d
            .end
            .is_some_and(|e| cache.should_skip_frozen(rel, e, cutoff, false))
            || cache.is_fresh_on(rel, cutoff, false))
        && cache.read_meta(rel).is_ok_and(|m| m.url == d.url)
}
fn execute(
    ctx: &MarketFetchContext<'_>,
    tasks: Vec<BatchTask<Dataset>>,
    on_progress: impl Fn(BatchProgress<'_>) + Sync,
) -> BatchOutcome {
    super::scheduler::run_batch_cached_with_progress(
        ctx.config,
        tasks,
        ctx.cancel_flag.clone(),
        |t| cached(ctx.cache, ctx.cutoff_date, ctx.force, t),
        |t| {
            let d = &t.payload;
            let rel = &t.key;
            let (body, status) = match d.request {
                Request::Http => {
                    let r = ctx.http.get_bytes(&d.url, &[("Referer", &d.url)])?;
                    (r.body, r.status)
                }
                Request::Daily(start, end) => {
                    let rows = ctx
                        .baostock
                        .with_client(|c| c.query_daily_k(d.id, start, end))?;
                    (serde_json::to_vec(&rows)?, 200)
                }
                Request::EmBulk {
                    ref prefix,
                    max_pages,
                } => {
                    let headers = [("Referer", crate::EM_DC_REFERER)];
                    let first_url = format!("{prefix}&pageNumber=1");
                    let r = ctx.http.get_bytes(&first_url, &headers)?;
                    let first: serde_json::Value = serde_json::from_slice(&r.body)?;
                    let mut all_rows = Vec::new();
                    if !(first["result"].is_null() && first["code"] == 9201) {
                        let pages = usize::try_from(first["result"]["pages"].as_u64().unwrap_or(1))
                            .map_err(|_| invalid("invalid Eastmoney bulk page count"))?;
                        if pages > max_pages {
                            return Err(invalid(format!(
                                "Eastmoney bulk pages {pages} exceeds {max_pages}"
                            )));
                        }
                        let rows = first["result"]["data"]
                            .as_array()
                            .ok_or_else(|| invalid("missing Eastmoney bulk rows"))?;
                        all_rows.extend(rows.iter().cloned());
                        for page in 2..=pages {
                            if ctx.cancel_flag.load(std::sync::atomic::Ordering::Acquire) {
                                return Err(IngestError::Io(std::io::Error::new(
                                    std::io::ErrorKind::Interrupted,
                                    "cancelled",
                                )));
                            }
                            let url = format!("{prefix}&pageNumber={page}");
                            let resp = ctx.http.get_bytes(&url, &headers)?;
                            let json: serde_json::Value = serde_json::from_slice(&resp.body)?;
                            if !(json["result"].is_null() && json["code"] == 9201) {
                                let page_rows = json["result"]["data"]
                                    .as_array()
                                    .ok_or_else(|| invalid("missing Eastmoney bulk rows"))?;
                                all_rows.extend(page_rows.iter().cloned());
                            }
                        }
                    }
                    (
                        serde_json::to_vec(&serde_json::json!({
                            "result": { "data": all_rows }
                        }))?,
                        200,
                    )
                }
            };
            validate(d.kind, d.id, &body)?;
            ctx.cache.write(rel, &d.url, status, &body)?;
            Ok(TaskResult::Fetched)
        },
        on_progress,
    )
}
pub fn fetch_market_daily_bar_raw(
    ctx: &MarketFetchContext<'_>,
    seeds: &[SecuritySeed],
) -> BatchOutcome {
    fetch_market_daily_bar_raw_with_progress(ctx, seeds, |_| {})
}
pub fn fetch_market_daily_bar_raw_with_progress(
    ctx: &MarketFetchContext<'_>,
    seeds: &[SecuritySeed],
    on_progress: impl Fn(BatchProgress<'_>) + Sync,
) -> BatchOutcome {
    execute(ctx, daily_bar_tasks(ctx.cutoff_date, seeds), on_progress)
}
fn daily_bar_tasks(cutoff: TradeDate, seeds: &[SecuritySeed]) -> Vec<BatchTask<Dataset>> {
    let mut tasks = vec![];
    for sec in seeds {
        let Some((start, end)) = sec.effective_bounds(cutoff) else {
            continue;
        };
        let id = sec.security_id;
        let code = id.code();
        let archive = sec.delist_date.and_then(|d| d.prev_day().ok());
        let sym = crate::index::tencent_symbol(id);
        let mut add = |kind, file, url, end, request| {
            tasks.push(task("daily_bar", kind, id, file, url, end, request))
        };
        add(
            "baostock",
            format!("{id}.json"),
            format!("baostock://{BAOSTOCK_HOST}/daily/{id}/{start}/{end}"),
            archive,
            Request::Daily(start, end),
        );
        let start_str = start.as_naive_date().format("%Y%m%d");
        let end_str = end.as_naive_date().format("%Y%m%d");
        add(
            "sohu",
            format!("{id}.json"),
            format!("https://{SOHU_HOST}/hisHq?code=cn_{code}&start={start_str}&end={end_str}"),
            archive,
            Request::Http,
        );
        add(
            "sina_klc",
            format!("{id}.js"),
            format!("https://{SINA_KLC_HOST}/realstock/company/{sym}/hisdata/klc_kl.js"),
            archive,
            Request::Http,
        );
        if sec.security_type == SecurityType::Etf
            && archive.is_some()
            && id.exchange() == Exchange::Sse
        {
            add(
                "sse_yunhq",
                format!("{id}.json"),
                format!("http://{YUNHQ_HOST}:32041/v1/sh1/dayk/{code}?begin=0&end=-1"),
                archive,
                Request::Http,
            )
        }
    }
    tasks
}
fn merge_outcomes(mut a: BatchOutcome, b: BatchOutcome) -> BatchOutcome {
    a.succeeded += b.succeeded;
    a.skipped += b.skipped;
    a.failed.extend(b.failed);
    a.cancelled |= b.cancelled;
    a
}

type ActionTerms = (
    qsuite_core::Decimal,
    qsuite_core::Decimal,
    qsuite_core::Decimal,
    Option<qsuite_core::Decimal>,
    Option<qsuite_core::Decimal>,
);

fn canonical_action_map(
    events: &[RawCorporateActionEvent],
    first: TradeDate,
    last: TradeDate,
) -> std::result::Result<std::collections::BTreeMap<TradeDate, ActionTerms>, ()> {
    let mut by_date: std::collections::BTreeMap<TradeDate, Vec<&RawCorporateActionEvent>> =
        std::collections::BTreeMap::new();
    for event in events {
        if (first..=last).contains(&event.ex_date) {
            by_date.entry(event.ex_date).or_default().push(event);
        }
    }
    let mut out = std::collections::BTreeMap::new();
    for (date, recs) in by_date {
        let combined = super::corporate_action::merge_provider_day(&recs).ok_or(())?;
        out.insert(date, combined.terms());
    }
    Ok(out)
}

pub fn fetch_market_corporate_action_raw(
    ctx: &MarketFetchContext<'_>,
    seeds: &[SecuritySeed],
) -> BatchOutcome {
    fetch_market_corporate_action_raw_with_progress(ctx, seeds, |_| {})
}
pub fn fetch_market_corporate_action_raw_with_progress(
    ctx: &MarketFetchContext<'_>,
    seeds: &[SecuritySeed],
    on_progress: impl Fn(BatchProgress<'_>) + Sync,
) -> BatchOutcome {
    let outcome = execute(
        ctx,
        corporate_action_tasks(ctx.cutoff_date, seeds),
        &on_progress,
    );
    if outcome.cancelled || !outcome.failed.is_empty() {
        return outcome;
    }
    let has_stock = seeds.iter().any(|s| {
        s.security_type == SecurityType::Stock && s.effective_bounds(ctx.cutoff_date).is_some()
    });
    if !has_stock {
        return outcome;
    }
    let det_map = ctx
        .cache
        .read_verified("market/corporate_action/eastmoney_det_bulk/all.json")
        .ok()
        .and_then(|(b, _)| parse_eastmoney_bulk_corporate_actions("eastmoney_det", &b).ok())
        .unwrap_or_default();
    let allot_map = ctx
        .cache
        .read_verified("market/corporate_action/eastmoney_allot_bulk/all.json")
        .ok()
        .and_then(|(b, _)| parse_eastmoney_bulk_corporate_actions("eastmoney_allot", &b).ok())
        .unwrap_or_default();
    let mut tiebreaker_tasks = Vec::new();
    for sec in seeds
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
    {
        let Some((first, last)) = sec.effective_bounds(ctx.cutoff_date) else {
            continue;
        };
        let id = sec.security_id;
        let sina_rel = format!("market/corporate_action/sina/{id}.html");
        let needs_tiebreaker = (|| -> std::result::Result<bool, ()> {
            let (sina_bytes, _) = ctx.cache.read_verified(&sina_rel).map_err(|_| ())?;
            let sina_events = parse_sina_corporate_actions(id, &sina_bytes).map_err(|_| ())?;
            let sina_map = canonical_action_map(&sina_events, first, last)?;
            let mut em_events = det_map.get(&id).cloned().unwrap_or_default();
            if let Some(rows) = allot_map.get(&id) {
                em_events.extend(rows.iter().cloned());
            }
            let bf_rel = format!("market/corporate_action/eastmoney_bf/{id}.json");
            if ctx.cache.data_path(&bf_rel).try_exists().unwrap_or(false) {
                let (bf_bytes, _) = ctx.cache.read_verified(&bf_rel).map_err(|_| ())?;
                em_events.extend(
                    parse_eastmoney_corporate_actions(id, "eastmoney_bf", &bf_bytes)
                        .map_err(|_| ())?,
                );
            }
            let em_map = canonical_action_map(&em_events, first, last)?;
            Ok(sina_map != em_map)
        })()
        .unwrap_or(true);
        if needs_tiebreaker {
            tiebreaker_tasks.push(task(
                "corporate_action",
                "sohu_div",
                id,
                format!("{id}.html"),
                format!("https://{SOHU_HOST}/cn/{}/fhsp.shtml", id.code()),
                sec.delist_date,
                Request::Http,
            ));
        }
    }
    if tiebreaker_tasks.is_empty() {
        outcome
    } else {
        merge_outcomes(outcome, execute(ctx, tiebreaker_tasks, &on_progress))
    }
}
fn corporate_action_tasks(cutoff: TradeDate, seeds: &[SecuritySeed]) -> Vec<BatchTask<Dataset>> {
    let mut tasks = vec![];
    if let Some(first_stock) = seeds
        .iter()
        .find(|s| s.security_type == SecurityType::Stock && s.effective_bounds(cutoff).is_some())
    {
        for (kind, report, columns, max_pages) in [
            (
                "eastmoney_det_bulk",
                "RPT_SHAREBONUS_DET",
                "SECUCODE,SECURITY_CODE,EX_DIVIDEND_DATE,BONUS_IT_RATIO,BONUS_RATIO,IT_RATIO,PRETAX_BONUS_RMB",
                500,
            ),
            (
                "eastmoney_allot_bulk",
                "RPT_IPO_ALLOTMENT",
                "SECUCODE,SECURITY_CODE,EX_DIVIDEND_DATE,ISSUE_PRICE,PLACING_RATIO",
                100,
            ),
        ] {
            let prefix = format!(
                "https://{EM_DC_HOST}/api/data/v1/get?reportName={report}&columns={columns}&pageSize=500"
            );
            let url = format!("{prefix}&pageNumber=1");
            tasks.push(task(
                "corporate_action",
                kind,
                first_stock.security_id,
                "all.json".into(),
                url,
                None,
                Request::EmBulk { prefix, max_pages },
            ));
        }
    }
    for sec in seeds {
        if sec.effective_bounds(cutoff).is_none() {
            continue;
        }
        let id = sec.security_id;
        let code = id.code();
        let archive = sec.delist_date;
        let mut add = |kind, ext, url, req| {
            tasks.push(task(
                "corporate_action",
                kind,
                id,
                format!("{id}.{ext}"),
                url,
                archive,
                req,
            ))
        };
        match sec.security_type {
            SecurityType::Stock => {
                add(
                    "sina",
                    "html",
                    format!(
                        "https://{SINA_VIP_HOST}/corp/go.php/vISSUE_ShareBonus/stockid/{code}.phtml"
                    ),
                    Request::Http,
                );
                if sec.delist_date.is_some() {
                    let em = crate::index::tencent_symbol(id).to_uppercase();
                    add(
                        "eastmoney_bf",
                        "json",
                        format!("https://{EM_WEB_HOST}/PC_HSF10/BonusFinancing/PageAjax?code={em}"),
                        Request::Http,
                    );
                }
            }
            SecurityType::Etf => {
                add(
                    "fundf10",
                    "html",
                    format!("https://{EM_FUND_F10_HOST}/fhsp_{code}.html"),
                    Request::Http,
                );
                if archive.is_some() {
                    add(
                        "pingzhongdata",
                        "js",
                        format!("https://{EM_FUND_HOST}/pingzhongdata/{code}.js"),
                        Request::Http,
                    )
                }
            }
            _ => {}
        }
    }
    tasks
}
/// Notice URLs point to the exchange or CNInfo announcement title/body for that security.
pub fn fetch_market_risk_history_raw(
    ctx: &MarketFetchContext<'_>,
    seeds: &[SecuritySeed],
    notice_urls: &std::collections::BTreeMap<SecurityId, String>,
) -> BatchOutcome {
    fetch_market_risk_history_raw_with_progress(ctx, seeds, notice_urls, |_| {})
}
pub fn fetch_market_risk_history_raw_with_progress(
    ctx: &MarketFetchContext<'_>,
    seeds: &[SecuritySeed],
    notice_urls: &std::collections::BTreeMap<SecurityId, String>,
    on_progress: impl Fn(BatchProgress<'_>) + Sync,
) -> BatchOutcome {
    let mut primary_tasks = vec![];
    if let Some(first_stock) = seeds
        .iter()
        .find(|s| s.security_type == SecurityType::Stock)
    {
        let prefix = format!(
            "https://{EM_DC_HOST}/api/data/v1/get?reportName=RPT_F10_BASIC_ORGINFO&columns=SECUCODE,SECURITY_CODE,FORMERNAME&filter=(SECURITY_TYPE_CODE=%22058001001%22)&pageSize=500"
        );
        let url = format!("{prefix}&pageNumber=1");
        primary_tasks.push(task(
            "risk_history",
            "former_names_em_bulk",
            first_stock.security_id,
            "all.json".into(),
            url,
            None,
            Request::EmBulk {
                prefix,
                max_pages: 100,
            },
        ));
    }
    for sec in seeds
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
    {
        let id = sec.security_id;
        if let Some(url) = notice_urls.get(&id).cloned() {
            primary_tasks.push(task(
                "risk_history",
                "notice",
                id,
                format!("{id}.html"),
                url,
                sec.delist_date,
                Request::Http,
            ));
        }
    }
    let outcome = execute(ctx, primary_tasks, &on_progress);
    if outcome.cancelled || !outcome.failed.is_empty() {
        return outcome;
    }
    let stocks: Vec<_> = seeds
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .collect();
    if stocks.is_empty() {
        return outcome;
    }
    let em_map = ctx
        .cache
        .read_verified("market/risk_history/former_names_em_bulk/all.json")
        .ok()
        .and_then(|(b, _)| parse_former_names_eastmoney_bulk(&b).ok())
        .unwrap_or_default();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let results: Vec<std::sync::atomic::AtomicBool> = (0..stocks.len())
        .map(|_| std::sync::atomic::AtomicBool::new(false))
        .collect();
    std::thread::scope(|scope| {
        let (next_r, stocks_r, em_r, results_r, cache_r) =
            (&next, &stocks, &em_map, &results, ctx.cache);
        let workers = stocks.len().min(8);
        for _ in 0..workers {
            scope.spawn(move || {
                loop {
                    let i = next_r.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if i >= stocks_r.len() {
                        break;
                    }
                    let id = stocks_r[i].security_id;
                    let em_risk = em_r.get(&id).is_some_and(|v| has_historical_risk_name(v));
                    let bao_rel = format!("market/daily_bar/baostock/{id}.json");
                    let bao_risk = if cache_r.data_path(&bao_rel).try_exists().unwrap_or(false) {
                        cache_r
                            .read_verified(&bao_rel)
                            .ok()
                            .and_then(|(b, _)| parse_baostock_market_bars(&b).ok())
                            .is_some_and(|bars| !extract_st_dates_from_baostock(&bars).is_empty())
                    } else {
                        false
                    };
                    if bao_risk != em_risk {
                        results_r[i].store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            });
        }
    });
    let needs_sina: Vec<bool> = results
        .into_iter()
        .map(std::sync::atomic::AtomicBool::into_inner)
        .collect();
    let sina_tasks: Vec<_> = stocks
        .into_iter()
        .zip(needs_sina)
        .filter(|(_, needed)| *needed)
        .map(|(sec, _)| {
            let id = sec.security_id;
            task(
                "risk_history",
                "former_names_sina",
                id,
                format!("{id}.html"),
                sina_corp_info_url(id.code()),
                sec.delist_date,
                Request::Http,
            )
        })
        .collect();
    if sina_tasks.is_empty() {
        outcome
    } else {
        merge_outcomes(outcome, execute(ctx, sina_tasks, &on_progress))
    }
}

pub fn market_needs_baostock(
    cache: &RawCache,
    seeds: &[SecuritySeed],
    cutoff: TradeDate,
    force: bool,
) -> bool {
    let needs = |task: &BatchTask<Dataset>| {
        matches!(task.payload.request, Request::Daily(..)) && !cached(cache, cutoff, force, task)
    };
    seeds.iter().any(|seed| {
        let one = std::slice::from_ref(seed);
        daily_bar_tasks(cutoff, one).iter().any(needs)
    })
}

#[cfg(test)]
mod pool_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct Mock;
    impl BaoStockTransport for Mock {
        fn query_hs300(&mut self, _: TradeDate) -> Result<BaoStockSnapshot> {
            unreachable!()
        }
    }

    #[test]
    fn scheduler_dispatches_parallel_baostock_clients() {
        let mut config = BatchConfig::default();
        config.source_intervals.clear();
        let pool = BaoStockPool::owned(
            (0..4)
                .map(|_| Box::new(Mock) as Box<dyn BaoStockTransport>)
                .collect(),
        );
        let tasks = (0..8)
            .map(|i| BatchTask {
                source: BAOSTOCK_HOST.into(),
                key: i.to_string(),
                payload: (),
            })
            .collect();
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let outcome = run_batch(&config, tasks, Default::default(), |_| {
            pool.with_client(|_| {
                peak.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(30));
                active.fetch_sub(1, Ordering::SeqCst);
                Ok(TaskResult::Fetched)
            })
        });
        assert_eq!(outcome.succeeded, 8);
        assert!((2..=4).contains(&peak.load(Ordering::SeqCst)));
    }
}
