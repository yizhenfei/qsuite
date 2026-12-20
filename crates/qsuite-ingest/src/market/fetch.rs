use super::*;
use crate::*;
use qsuite_core::{Exchange, SecurityId, SecurityType, TradeDate};
use std::collections::BTreeSet;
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
    Archive,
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
fn url_covers(cached_url: &str, required_url: &str) -> bool {
    fn daily_range(url: &str) -> Option<(&str, &str, TradeDate, TradeDate)> {
        let mut parts = url.strip_prefix("baostock://")?.split('/');
        let host = parts.next()?;
        if parts.next()? != "daily" {
            return None;
        }
        let id = parts.next()?;
        let start = parts.next()?.parse().ok()?;
        let end = parts.next()?.parse().ok()?;
        (!host.is_empty() && !id.is_empty() && start <= end && parts.next().is_none())
            .then_some((host, id, start, end))
    }

    if cached_url == required_url {
        return true;
    }
    if let (Some((host, id, start, end)), Some((req_host, req_id, req_start, req_end))) =
        (daily_range(cached_url), daily_range(required_url))
    {
        return host == req_host && id == req_id && start <= req_start && end >= req_end;
    }
    false
}

fn cached(cache: &RawCache, cutoff: TradeDate, force: bool, t: &BatchTask<Dataset>) -> bool {
    let d = &t.payload;
    let rel = &t.key;

    if matches!(d.request, Request::Archive) {
        return !force && etf_archive(cache, d.id, None).is_ok_and(|bars| bars.is_some());
    }
    !force
        && (d
            .end
            .is_some_and(|e| cache.should_skip_frozen(rel, e, cutoff, false))
            || cache.is_fresh_on(rel, cutoff, false))
        && cache
            .read_meta(rel)
            .is_ok_and(|m| url_covers(&m.url, &d.url))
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
            let optional = d.end.is_some() && matches!(d.kind, "fundf10" | "pingzhongdata");
            let (body, status) = match d.request {
                Request::Http => {
                    let Some(r) = ctx.http.get_optional(&d.url, optional)? else {
                        return Ok(TaskResult::Skipped);
                    };
                    if optional
                        && d.kind == "pingzhongdata"
                        && std::str::from_utf8(&r.body).is_ok_and(|html| {
                            html.contains("<title>页面未找到 - 东方财富网</title>")
                        })
                    {
                        return Ok(TaskResult::Skipped);
                    }
                    (r.body, r.status)
                }
                Request::Archive => {
                    let fetch = Some((ctx.http, ctx.cutoff_date, ctx.force));
                    etf_archive(ctx.cache, d.id, fetch)?
                        .ok_or_else(|| invalid("missing historical ETF bars"))?;
                    return Ok(TaskResult::Fetched);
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
            let checked = validate(d.kind, d.id, &body);
            if optional && (body.is_empty() || checked.as_ref().is_err_and(empty_fundf10)) {
                return Ok(TaskResult::Skipped);
            }
            checked?;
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
    let mut out = execute(
        ctx,
        daily_bar_tasks(ctx.cutoff_date, seeds, None),
        &on_progress,
    );
    if !out.cancelled {
        let mut fallback = daily_bar_tasks(ctx.cutoff_date, seeds, Some(ctx.cache));
        // Full market refresh also archives secondary exchange quotes for internal gaps.
        if ctx.force {
            for sec in seeds.iter().filter(|sec| {
                sec.is_safe_haven()
                    && !sec.is_delisted_etf()
                    && sec.effective_bounds(ctx.cutoff_date).is_some()
            }) {
                let id = sec.security_id;
                fallback.push(task(
                    "daily_bar",
                    "sse_yunhq",
                    id,
                    format!("{id}.json"),
                    sse_yunhq_url(id.code()),
                    None,
                    Request::Http,
                ));
            }
        }
        let rest = execute(ctx, fallback, on_progress);
        out.succeeded += rest.succeeded;
        out.skipped += rest.skipped;
        out.failed.extend(rest.failed);
        out.cancelled = rest.cancelled;
    }
    out
}
fn daily_bar_tasks(
    cutoff: TradeDate,
    seeds: &[SecuritySeed],
    stock_fallback: Option<&RawCache>,
) -> Vec<BatchTask<Dataset>> {
    let mut tasks = vec![];
    for sec in seeds {
        let Some((start, end)) = sec.effective_bounds(cutoff) else {
            continue;
        };
        let id = sec.security_id;
        let code = id.code();
        let archive = sec.delist_date.and_then(|d| d.prev_day().ok());
        let mut add = |kind, file, url, end, request| {
            tasks.push(task("daily_bar", kind, id, file, url, end, request))
        };
        let file = format!("{id}.json");
        let url = format!("baostock://{BAOSTOCK_HOST}/daily/{id}/{start}/{end}");
        let needs_yun = if let Some(cache) = stock_fallback {
            let primary = format!("market/daily_bar/baostock/{file}");
            sec.security_type == SecurityType::Stock
                && id.exchange() == Exchange::Sse
                && cache.read_verified(&primary).is_ok_and(|(body, meta)| {
                    url_covers(&meta.url, &url)
                        && parse_baostock_market_bars(&body).is_ok_and(|rows| {
                            rows.iter()
                                .map(|row| row.trade_date)
                                .min()
                                .is_none_or(|first| {
                                    first.days_since_epoch() - start.days_since_epoch() > 15
                                })
                        })
                })
        } else if sec.is_delisted_etf() {
            let url = if id.exchange() == Exchange::Sse {
                sse_yunhq_url(code)
            } else {
                crate::sohu_delisted_etf_url(code, cutoff)
            };
            add("etf_archive", file.clone(), url, archive, Request::Archive);
            false
        } else {
            add(
                "baostock",
                file.clone(),
                url,
                archive,
                Request::Daily(start, end),
            );
            false
        };
        if id.exchange() == Exchange::Sse && needs_yun {
            add(
                "sse_yunhq",
                file,
                format!("http://{YUNHQ_HOST}:32041/v1/sh1/dayk/{code}?begin=0&end=-1"),
                archive,
                Request::Http,
            )
        }
    }
    tasks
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
    let mut outcome = execute(
        ctx,
        corporate_action_bulk_tasks(ctx.cutoff_date, seeds),
        &on_progress,
    );
    if outcome.cancelled {
        return outcome;
    }
    let det_present = ctx
        .cache
        .read_verified("market/corporate_action/eastmoney_det_bulk/all.json")
        .ok()
        .and_then(|(body, _)| parse_eastmoney_bulk_corporate_actions("eastmoney_det", &body).ok())
        .map(|rows| rows.into_keys().collect())
        .unwrap_or_default();
    let tasks = corporate_action_tasks(ctx.cutoff_date, seeds, &det_present);
    let bulk_failed = outcome.failed.len();
    let bulk_done = outcome.succeeded + outcome.skipped + bulk_failed;
    let rest = execute(ctx, tasks, |p| {
        on_progress(BatchProgress {
            done: bulk_done + p.done,
            total: bulk_done + p.total,
            succeeded: outcome.succeeded + p.succeeded,
            skipped: outcome.skipped + p.skipped,
            failed: bulk_failed + p.failed,
            ..p
        })
    });
    outcome.succeeded += rest.succeeded;
    outcome.skipped += rest.skipped;
    outcome.failed.extend(rest.failed);
    outcome.cancelled = rest.cancelled;
    outcome
}
fn corporate_action_bulk_tasks(
    cutoff: TradeDate,
    seeds: &[SecuritySeed],
) -> Vec<BatchTask<Dataset>> {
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
                "https://{EM_DC_HOST}/api/data/v1/get?reportName={report}&columns={columns}&pageSize=500&sortColumns=SECURITY_CODE,EX_DIVIDEND_DATE&sortTypes=1,1"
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
    tasks
}

fn corporate_action_tasks(
    cutoff: TradeDate,
    seeds: &[SecuritySeed],
    det_present: &BTreeSet<SecurityId>,
) -> Vec<BatchTask<Dataset>> {
    let mut tasks = Vec::new();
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
                if archive.is_some() || !det_present.contains(&id) {
                    add(
                        "sina",
                        "html",
                        format!(
                            "https://{SINA_VIP_HOST}/corp/go.php/vISSUE_ShareBonus/stockid/{code}.phtml"
                        ),
                        Request::Http,
                    );
                }
                if archive.is_some() {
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
    let mut tasks = vec![];
    for sec in seeds
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
    {
        let id = sec.security_id;
        if let Some(url) = notice_urls.get(&id).cloned() {
            tasks.push(task(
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
    execute(ctx, tasks, &on_progress)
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
        daily_bar_tasks(cutoff, one, None).iter().any(needs)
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
