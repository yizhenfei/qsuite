use super::*;
use crate::market::{MarketPatchSet, etf_archive, is_etf_id, special};
use crate::{
    AuditEvent, AuditLog, QuorumPolicy, SOHU_HOST, SourceVote, parse_sohu_dates, resolve_quorum,
};
use crate::{BROAD_INDICES, BaoStockTransport};
use qsuite_core::SettlementCycle::{TPlus0, TPlus1};
pub use qsuite_core::index_registry::{CSI300_INDEX_ID, CSI300_INDEX_NAME, CSI300_LIST_DATE_STR};
use qsuite_core::{SecurityInfo, SecurityType::Stock, infer_stock_board};
use qsuite_store::{DataStore, Manifest, validate_security_info_table};

pub const SOHU_ETF_HISTORY_START: &str = "20040101";
const SOHU_ETF_DIR: &str = "security_info/sohu/delisted_etf";
const ENTITY: &str = "SecurityInfo";
type Bounds = (TradeDate, TradeDate);
type Profiles = BTreeMap<SecurityId, RawSecurityRecord>;
type Result<T> = std::result::Result<T, IngestError>;

pub fn csi300_list_date() -> TradeDate {
    CSI300_LIST_DATE_STR
        .parse()
        .expect("valid CSI 300 listing date")
}
pub fn broad_based_indices(cutoff: TradeDate) -> Result<Vec<SecurityInfo>> {
    let mut rows = Vec::new();
    for spec in BROAD_INDICES {
        let listed = spec.list_trade_date();
        if cutoff >= listed {
            rows.push(SecurityInfo::index(
                spec.security_id(),
                spec.name,
                listed,
                None,
            )?);
        }
    }
    Ok(rows)
}

pub fn sohu_delisted_etf_rel(id: SecurityId) -> String {
    format!("{SOHU_ETF_DIR}/{id}.json")
}
pub fn sohu_delisted_etf_url(code: &str, cutoff_date: TradeDate) -> String {
    let end = cutoff_date.as_naive_date().format("%Y%m%d");
    format!("https://{SOHU_HOST}/hisHq?code=cn_{code}&start={SOHU_ETF_HISTORY_START}&end={end}")
}
pub fn parse_sohu_etf_bounds(bytes: &[u8]) -> Result<Option<Bounds>> {
    let item = &serde_json::from_slice::<Value>(bytes)?[0];
    if item["status"] != 0 || item["hq"].as_array().is_none_or(Vec::is_empty) {
        return Ok(None);
    }
    let dates = parse_sohu_dates(bytes)?;
    match (dates.first(), dates.last()) {
        (Some(&first), Some(last)) => Ok(Some((first, last.next_day()?))),
        _ => Ok(None),
    }
}
pub fn read_cached_delisted_etf_bounds(cache: &RawCache, id: SecurityId) -> Result<Option<Bounds>> {
    let Some((_, rows)) = etf_archive(cache, id, None)? else {
        return Ok(None);
    };
    let dates = || rows.iter().filter(|b| b.volume > 0).map(|b| b.trade_date);
    match (dates().min(), dates().max()) {
        (Some(first), Some(last)) => Ok(Some((first, last.next_day()?))),
        _ => Ok(None),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecurityFetchProgress<'a> {
    pub stage: &'a str,
    pub index: usize,
    pub total: usize,
    pub detail: &'a str,
    pub skipped: bool,
}
use SecurityFetchProgress as Progress;
impl<'a> SecurityFetchProgress<'a> {
    fn new(stage: &'a str, index: usize, total: usize, detail: &'a str, skipped: bool) -> Self {
        Self {
            stage,
            index,
            total,
            detail,
            skipped,
        }
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SecurityFetchReport {
    pub datasets_fetched: usize,
    pub datasets_skipped: usize,
    pub pages_fetched: usize,
    pub profiles_fetched: usize,
    pub profiles_skipped: usize,
    pub delisted_etfs_fetched: usize,
    pub delisted_etfs_skipped: usize,
}
pub struct SecurityReconcileInputs<'a> {
    pub exchange: &'a [RawSecurityRecord],
    pub eastmoney_stocks: &'a [RawSecurityRecord],
    pub eastmoney_etfs: &'a [RawSecurityRecord],
    pub sina_stocks: &'a [RawSecurityRecord],
    pub sina_etfs: &'a [RawSecurityRecord],
    pub sina_stock_profiles: &'a Profiles,
    pub sina_etf_profiles: &'a Profiles,
    pub sohu_delisted_etf_bounds: &'a BTreeMap<SecurityId, Bounds>,
}

type Sources<'a> = BTreeMap<&'static str, &'a RawSecurityRecord>;
impl<'a> SecurityReconcileInputs<'a> {
    fn grouped(&self) -> BTreeMap<SecurityId, Sources<'a>> {
        let mut rows = BTreeMap::<_, Sources>::new();
        for (source, records) in [
            ("exchange", self.exchange),
            ("eastmoney", self.eastmoney_stocks),
            ("eastmoney", self.eastmoney_etfs),
            ("list", self.sina_stocks),
            ("list", self.sina_etfs),
        ] {
            for rec in records {
                rows.entry(rec.security_id).or_default().insert(source, rec);
            }
        }
        let stock_profiles = self.sina_stock_profiles.iter();
        for (id, rec) in stock_profiles.chain(self.sina_etf_profiles) {
            rows.entry(*id).or_default().insert("sina", rec);
        }
        rows
    }
}

fn with_lists<T>(
    cache: &RawCache,
    stocks: &Profiles,
    etfs: &Profiles,
    load_history: bool,
    patches: &MarketPatchSet,
    run: impl FnOnce(SecurityReconcileInputs<'_>) -> Result<T>,
) -> Result<T> {
    let read = |rel| cache.read_verified(rel).map(|r| r.0);
    let mut etf_catalog = parse_eastmoney_etf_catalog(&read(EM_FUND_SEARCH_REL)?)?;
    let mut names = crate::TcpBaoStockClient::query_stock_basic(cache)?;
    names.extend(patches.delisted_etfs().clone());
    for (code, name) in names {
        let id = code.parse()?;
        if is_etf_id(id) && !etf_catalog.iter().any(|r| r.security_id == id) {
            etf_catalog.push(RawSecurityRecord::new(id, Board::Etf, name, "")?);
        }
    }
    let mut bounds = BTreeMap::new();
    for r in etf_catalog.iter().filter(|_| load_history) {
        if let Some(range) = read_cached_delisted_etf_bounds(cache, r.security_id)? {
            bounds.insert(r.security_id, range);
        }
    }
    run(SecurityReconcileInputs {
        exchange: &parse_exchange_security_raw(cache)?,
        eastmoney_stocks: &parse_eastmoney_stocks(&read(EM_STOCK_ORGINFO_REL)?)?,
        eastmoney_etfs: &etf_catalog,
        sina_stocks: &[],
        sina_etfs: &[],
        sina_stock_profiles: stocks,
        sina_etf_profiles: etfs,
        sohu_delisted_etf_bounds: &bounds,
    })
}
fn display_name<'a>(sources: &Sources<'a>) -> &'a str {
    ["exchange", "eastmoney", "list", "sina"]
        .iter()
        .filter_map(|source| sources.get(source))
        .map(|r| r.display_name.as_str())
        .find(|name| !name.trim().is_empty())
        .unwrap_or_default()
}
fn etf_class(rec: &RawSecurityRecord, name: &str) -> EtfClassification {
    let category = rec.category_hint.as_deref();
    let index = rec.index_hint.as_deref();
    classify_etf(rec.security_id, name, category, index, rec.is_limit_20_etf)
}
pub fn fetch_sohu_delisted_etfs(
    client: &HttpClient,
    cache: &RawCache,
    ids: &[SecurityId],
    cutoff_date: TradeDate,
    force: bool,
    mut on_progress: impl FnMut(SecurityFetchProgress<'_>),
) -> Result<ProfileFetchReport> {
    let (stage, total) = ("sohu_delisted_etf", ids.len());
    let mut report = ProfileFetchReport::default();
    for (i, &id) in ids.iter().enumerate() {
        let skipped = !force && etf_archive(cache, id, None)?.is_some();
        on_progress(Progress::new(stage, i + 1, total, &id.to_string(), skipped));
        if skipped {
            report.skipped_cached += 1;
        } else if etf_archive(cache, id, Some((client, cutoff_date, force)))?.is_some() {
            report.fetched += 1;
        }
    }
    Ok(report)
}
pub fn fetch_security_raw(
    client: &HttpClient,
    cache: &RawCache,
    cutoff_date: TradeDate,
    force: bool,
) -> Result<SecurityFetchReport> {
    fetch_security_raw_with_progress(client, cache, cutoff_date, force, |_| {})
}
pub fn fetch_security_raw_with_progress(
    client: &HttpClient,
    cache: &RawCache,
    cutoff_date: TradeDate,
    force: bool,
    mut on_progress: impl FnMut(SecurityFetchProgress<'_>),
) -> Result<SecurityFetchReport> {
    let mut report = SecurityFetchReport::default();
    enum List {
        File(String, &'static str),
        SseEtfs,
        EastmoneyStocks,
    }
    use List::*;
    let mut lists = vec![
        (
            SSE_STOCK_MAIN_REL,
            File(SSE_STOCK_MAIN_URL.into(), SSE_REFERER),
        ),
        (
            SSE_STOCK_STAR_REL,
            File(SSE_STOCK_STAR_URL.into(), SSE_REFERER),
        ),
        (SSE_ETF_ACTIVE_REL, SseEtfs),
    ];
    lists.extend(SZSE_DATASETS.map(|(catalog, tab, query, rel)| {
        (rel, File(szse_xlsx_url(catalog, tab, query), SZSE_REFERER))
    }));
    lists.extend([
        (EM_STOCK_ORGINFO_REL, EastmoneyStocks),
        (
            EM_FUND_SEARCH_REL,
            File(EM_FUND_SEARCH_URL.into(), EM_FUND_REFERER),
        ),
    ]);
    let total = lists.len();
    for (idx, (rel, list)) in lists.into_iter().enumerate() {
        let skipped = cache.is_fresh_on(rel, cutoff_date, force);
        if skipped {
            report.datasets_skipped += 1;
        } else {
            let page = |i, n| on_progress(Progress::new("list_page", i, n, rel, false));
            report.pages_fetched += match list {
                File(url, referer) => fetch_list(client, cache, rel, &url, referer)?,
                SseEtfs => fetch_sse_etfs_with_progress(client, cache, page)?,
                EastmoneyStocks => fetch_eastmoney_stocks_with_progress(client, cache, page)?,
            };
            report.datasets_fetched += 1;
        }
        on_progress(Progress::new("list", idx + 1, total, rel, skipped));
    }
    let patches = MarketPatchSet::embedded()?;
    let empty = Profiles::new();
    let discover = |inputs: SecurityReconcileInputs<'_>| {
        let (mut stocks, mut etfs, mut delisted) = (Vec::new(), Vec::new(), Vec::new());
        for (id, sources) in inputs.grouped() {
            if sources.values().any(|r| r.security_type == Stock) {
                let exchange = sources.get("exchange");
                let ex_list = exchange.and_then(|r| r.list_date);
                let em_list = sources.get("eastmoney").and_then(|r| r.list_date);
                let list_agreed = ex_list.is_some() && ex_list == em_list;
                if !list_agreed || exchange.is_none_or(|r| r.delist_date.is_some()) {
                    stocks.push(id);
                }
                continue;
            }
            let name = display_name(&sources);
            let mut records = sources.values();
            if sources.contains_key("exchange")
                && records.all(|r| etf_class(r, name).needs_profile_fetch)
            {
                etfs.push(id);
            }
            if !sources.contains_key("exchange") && sources.contains_key("eastmoney") {
                delisted.push(id);
            }
        }
        Ok((stocks, etfs, delisted))
    };
    let (stocks, etfs, delisted) = with_lists(cache, &empty, &empty, false, &patches, discover)?;
    let stock_fetch = fetch_sina_stock_profiles as fn(&_, &_, &[_], _) -> _;
    for (stage, ids, fetch) in [
        ("sina_stock_profile", stocks, stock_fetch),
        ("sina_fund_profile", etfs, fetch_sina_etf_profiles),
    ] {
        for (i, id) in ids.iter().enumerate() {
            let item = fetch(client, cache, std::slice::from_ref(id), force)?;
            report.profiles_fetched += item.fetched;
            report.profiles_skipped += item.skipped_cached;
            let skipped = item.skipped_cached != 0;
            let detail = id.to_string();
            on_progress(Progress::new(stage, i + 1, ids.len(), &detail, skipped));
        }
    }
    let cutoff_date = "2099-12-31".parse()?;
    let sohu = fetch_sohu_delisted_etfs(client, cache, &delisted, cutoff_date, force, on_progress)?;
    report.delisted_etfs_fetched = sohu.fetched;
    report.delisted_etfs_skipped = sohu.skipped_cached;
    Ok(report)
}

fn resolve_date(
    key: &str,
    sources: &Sources,
    listing: bool,
    patched: Option<TradeDate>,
    audit: Option<&mut AuditLog>,
) -> Result<Option<TradeDate>> {
    if patched.is_some() {
        return Ok(patched);
    }
    let vote = |source: &str| {
        let rec = sources.get(source)?;
        let value = match (listing, source) {
            (true, "eastmoney") if rec.security_type != Stock => None,
            (true, _) => rec.list_date,
            (false, "eastmoney") => None,
            (false, _) => rec.delist_date,
        }?;
        let source = source.to_owned();
        Some(SourceVote { source, value })
    };
    let voters = ["exchange", "eastmoney", "sina"];
    let votes: Vec<_> = voters.into_iter().filter_map(vote).collect();
    let policy = match votes.len() {
        0 => return Ok(None),
        1 => QuorumPolicy::AllowSingleFallback,
        _ => QuorumPolicy::StrictQuorum2Of3,
    };
    if let [ex, other] = votes.as_slice()
        && ex.source == "exchange"
        && ex.value != other.value
    {
        if let Some(log) = audit {
            log.record(AuditEvent::DiscrepancyResolved {
                entity: ENTITY.into(),
                key: key.into(),
                chosen: ex.value.to_string(),
                majority_sources: vec![ex.source.clone()],
                dissenting_source: other.source.clone(),
                dissenting_value: other.value.to_string(),
            })?;
        }
        return Ok(Some(ex.value));
    }
    let field = if listing { "list_date" } else { "delist_date" };
    let reason = format!("single source {field} fallback");
    let outcome = resolve_quorum(ENTITY, key, votes, policy, Some(&reason), audit)?;
    Ok(Some(outcome.into_value()))
}

pub fn reconcile_security_info(
    inputs: &SecurityReconcileInputs<'_>,
    cutoff_date: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<SecurityInfo>> {
    reconcile_with_patches(inputs, cutoff_date, &MarketPatchSet::embedded()?, audit)
}

fn reconcile_with_patches(
    inputs: &SecurityReconcileInputs<'_>,
    cutoff_date: TradeDate,
    patches: &MarketPatchSet,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<SecurityInfo>> {
    let mut rows = Vec::new();
    for (id, sources) in inputs.grouped() {
        let key = id.to_string();
        let exchange = sources.get("exchange");
        let name = display_name(&sources);
        let stock = sources.values().any(|r| r.security_type == Stock);
        let patch = patches.lifecycle(id);
        let (start, end) = patch.map_or((None, None), |p| (p.list_date, p.delist_date));
        let (listed, delisted, skip) = if stock {
            let listed = resolve_date(&key, &sources, true, start, audit.as_deref_mut())?;
            (listed, None, "skip_stock_missing_list_date")
        } else if let Some(exchange) = exchange {
            let listed = match exchange.list_date {
                Some(date) => Some(date),
                None => resolve_date(&key, &sources, true, start, audit.as_deref_mut())?,
            };
            (listed, None, "skip_etf_missing_list_date")
        } else if !sources.contains_key("eastmoney") {
            continue;
        } else if let Some(&(first, last)) = inputs.sohu_delisted_etf_bounds.get(&id) {
            if first > cutoff_date {
                continue;
            }
            if let Some(log) = audit.as_deref_mut() {
                log.record(AuditEvent::SingleSourceFallback {
                    entity: ENTITY.into(),
                    key: key.clone(),
                    source: "historical_etf_bars".into(),
                    value: format!("{first}..{last}"),
                    reason: "delisted ETF lifecycle inferred from historical bars".into(),
                })?;
            }
            (Some(first), Some(last), "")
        } else {
            (None, None, "skip_untraded_delisted_etf")
        };
        let Some(listed) = start.or(listed) else {
            if let Some(log) = audit.as_deref_mut() {
                log.record(AuditEvent::SpecialRuleApplied {
                    entity: ENTITY.into(),
                    key,
                    rule: skip.into(),
                    detail: name.into(),
                })?;
            }
            continue;
        };
        if listed > cutoff_date {
            continue;
        }
        let as_of = |date: Option<TradeDate>| date.filter(|d| *d <= cutoff_date);
        if let Some(p) = patch {
            let log = audit.as_deref_mut();
            special(log, ENTITY, &key, "patch_lifecycle", &p.reason)?;
        }
        rows.push(if stock {
            let board = exchange.map_or_else(|| infer_stock_board(id), |r| Ok(r.board))?;
            let end = resolve_date(&key, &sources, false, end, audit.as_deref_mut())?;
            SecurityInfo::stock(id, board, name, listed, as_of(end))?
        } else {
            let cycle_of = |r: &&RawSecurityRecord| etf_class(r, name).settlement_cycle;
            let mut cycles = sources.values().map(cycle_of);
            let cycle = cycles.find(|c| *c == TPlus0).unwrap_or(TPlus1);
            SecurityInfo::etf_with_fee_type(
                id,
                name,
                listed,
                as_of(end.or(delisted)),
                cycle,
                etf_fee_type(id, name, cycle),
            )?
        });
    }
    rows.extend(broad_based_indices(cutoff_date)?);
    rows.sort_by_key(|r| r.security_id);
    validate_security_info_table(&rows)?;
    Ok(rows)
}

fn cached_records<T>(
    cache: &RawCache,
    dir: &str,
    suffix: &str,
    parse: impl Fn(SecurityId, &[u8]) -> Result<Option<T>>,
) -> Result<BTreeMap<SecurityId, T>> {
    let mut records = BTreeMap::new();
    let path = cache.data_path(dir);
    if !path.try_exists()? {
        return Ok(records);
    }
    for entry in std::fs::read_dir(path)? {
        let file = entry?.file_name();
        let name = file.to_string_lossy();
        let id = name.strip_suffix(suffix).and_then(|s| s.parse().ok());
        let rel = format!("{dir}/{name}");
        if let Some(id) = id
            && cache.is_valid(&rel)
            && let Some(value) = parse(id, &cache.read_verified(&rel)?.0)?
        {
            records.insert(id, value);
        }
    }
    Ok(records)
}
pub fn build_security_info(
    store: &DataStore,
    cutoff_date: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<(Vec<SecurityInfo>, Manifest)> {
    let rows = prepare_security_info_from_raw(&store.raw_dir(), cutoff_date, audit)?;
    let manifest = store.publish_security_info(&rows)?;
    Ok((rows, manifest))
}
pub fn prepare_limit_20_etf_ids_from_raw(
    raw_dir: &std::path::Path,
) -> Result<std::collections::BTreeSet<SecurityId>> {
    with_raw_security(raw_dir, &MarketPatchSet::embedded()?, |inputs| {
        Ok(inputs
            .grouped()
            .into_iter()
            .filter_map(|(id, sources)| {
                sources
                    .values()
                    .any(|r| {
                        r.security_type == SecurityType::Etf
                            && etf_class(r, display_name(&sources)).is_limit_20
                    })
                    .then_some(id)
            })
            .collect())
    })
}
pub fn prepare_security_info_from_raw(
    raw_dir: &std::path::Path,
    cutoff_date: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<SecurityInfo>> {
    prepare_security_info_with_patches(raw_dir, cutoff_date, &MarketPatchSet::embedded()?, audit)
}

pub fn prepare_security_info_with_patches(
    raw_dir: &std::path::Path,
    cutoff_date: TradeDate,
    patches: &MarketPatchSet,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<SecurityInfo>> {
    with_raw_security(raw_dir, patches, |inputs| {
        reconcile_with_patches(&inputs, cutoff_date, patches, audit)
    })
}
fn with_raw_security<T>(
    raw_dir: &std::path::Path,
    patches: &MarketPatchSet,
    run: impl FnOnce(SecurityReconcileInputs<'_>) -> Result<T>,
) -> Result<T> {
    let cache = RawCache::new(raw_dir);
    let parse_stock = |id, bytes: &[u8]| parse_sina_corp_info(id, bytes).map(Some);
    let parse_etf = |id, bytes: &[u8]| parse_sina_fund_profile(id, bytes).map(Some);
    let stocks = cached_records(&cache, SINA_CORP_DIR, ".html", parse_stock)?;
    let etfs = cached_records(&cache, SINA_FUND_DIR, ".json", parse_etf)?;
    with_lists(&cache, &stocks, &etfs, true, patches, run)
}
