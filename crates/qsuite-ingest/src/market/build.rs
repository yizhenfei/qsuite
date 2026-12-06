use super::*;
use crate::RawCache;
use qsuite_core::*;
use qsuite_store::{DataStore, Manifest};
use std::collections::{BTreeMap, BTreeSet};

pub type DailyBarPartitions = BTreeMap<i32, Vec<DailyBar>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketBuildProgress {
    FrozenPartition {
        year: i32,
        frozen: bool,
    },
    Reconciled {
        done: usize,
        total: usize,
        security_id: SecurityId,
        bars: usize,
        actions: usize,
    },
    Sorting {
        partitions: usize,
        actions: usize,
    },
}

struct MarketBulkCache {
    det: Option<BTreeMap<SecurityId, Vec<RawCorporateActionEvent>>>,
    allot: Option<BTreeMap<SecurityId, Vec<RawCorporateActionEvent>>>,
    former_names: Option<BTreeMap<SecurityId, Vec<String>>>,
}

impl MarketBulkCache {
    fn load(cache: &RawCache) -> Result<Self> {
        let load_raw = |rel: &str| -> Result<Option<Vec<u8>>> {
            if cache.data_path(rel).try_exists()? {
                Ok(Some(cache.read_verified(rel)?.0))
            } else {
                Ok(None)
            }
        };
        Ok(Self {
            det: load_raw("market/corporate_action/eastmoney_det_bulk/all.json")?
                .as_deref()
                .map(|b| parse_eastmoney_bulk_corporate_actions("eastmoney_det", b))
                .transpose()?,
            allot: load_raw("market/corporate_action/eastmoney_allot_bulk/all.json")?
                .as_deref()
                .map(|b| parse_eastmoney_bulk_corporate_actions("eastmoney_allot", b))
                .transpose()?,
            former_names: load_raw("market/risk_history/former_names_em_bulk/all.json")?
                .as_deref()
                .map(parse_former_names_eastmoney_bulk)
                .transpose()?,
        })
    }
}

struct SecurityRaw<'a> {
    cache: &'a RawCache,
    bulk: &'a MarketBulkCache,
    id: SecurityId,
}
impl SecurityRaw<'_> {
    fn read(&self, section: &str, kind: &str, extension: &str) -> Result<Vec<u8>> {
        let rel = format!("market/{section}/{kind}/{}.{extension}", self.id);
        self.cache
            .read_verified(&rel)
            .map(|v| v.0)
            .map_err(|e| invalid(format!("{rel}: {e}")))
    }
    /// Curated exchange exceptions carry the independent sources that verified each date.
    fn unlimited_dates(&self) -> Result<BTreeSet<TradeDate>> {
        let rel = format!(
            "market/price_limit/unlimited_special_dates/{}.json",
            self.id
        );
        if !self.cache.data_path(&rel).try_exists()? && !self.cache.meta_path(&rel).try_exists()? {
            return Ok(BTreeSet::new());
        }
        let (body, _) = self.cache.read_verified(&rel)?;
        let records: BTreeMap<String, BTreeSet<String>> = serde_json::from_slice(&body)?;
        records
            .into_iter()
            .map(|(date, sources)| {
                if sources
                    .iter()
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .collect::<BTreeSet<_>>()
                    .len()
                    < 2
                {
                    return Err(invalid(format!(
                        "unconfirmed price limit exception for {} {date}",
                        self.id
                    )));
                }
                Ok(date.parse()?)
            })
            .collect()
    }
    fn actions(
        &self,
        sec: &SecuritySeed,
    ) -> Result<(Vec<RawCorporateActionEvent>, Vec<&'static str>)> {
        let read = |s, e| self.read("corporate_action", s, e);
        let id = self.id;
        if sec.security_type == SecurityType::Etf {
            let mut providers = vec!["fundf10"];
            let mut events = parse_fundf10_corporate_actions(id, &read("fundf10", "html")?)?;
            if sec.delist_date.is_some() {
                providers.push("pingzhongdata");
                events.extend(parse_pingzhongdata_corporate_actions(
                    id,
                    &read("pingzhongdata", "js")?,
                )?);
            }
            return Ok((events, providers));
        }
        let mut providers = vec!["sina", "eastmoney"];
        let mut events = parse_sina_corporate_actions(id, &read("sina", "html")?)?;
        if self
            .cache
            .data_path(&format!("market/corporate_action/sohu_div/{id}.html"))
            .try_exists()?
        {
            providers.push("sohu_div");
            events.extend(parse_sohu_corporate_actions(
                id,
                &read("sohu_div", "html")?,
            )?);
        }
        if self
            .cache
            .data_path(&format!("market/corporate_action/jqka/{id}.html"))
            .try_exists()?
        {
            providers.push("jqka");
            events.extend(parse_jqka_corporate_actions(id, &read("jqka", "html")?)?);
        }
        if self
            .cache
            .data_path(&format!("market/corporate_action/baostock_div/{id}.json"))
            .try_exists()?
        {
            providers.push("baostock_div");
            events.extend(parse_baostock_corporate_actions(&read(
                "baostock_div",
                "json",
            )?)?);
        }
        if let Some(map) = &self.bulk.det {
            if let Some(rows) = map.get(&id) {
                events.extend(rows.iter().cloned());
            }
        } else {
            events.extend(parse_eastmoney_corporate_actions(
                id,
                "eastmoney_det",
                &read("eastmoney_det", "json")?,
            )?);
        }
        if let Some(map) = &self.bulk.allot {
            if let Some(rows) = map.get(&id) {
                events.extend(rows.iter().cloned());
            }
        } else {
            events.extend(parse_eastmoney_corporate_actions(
                id,
                "eastmoney_allot",
                &read("eastmoney_allot", "json")?,
            )?);
        }
        if sec.delist_date.is_some()
            || self
                .cache
                .data_path(&format!("market/corporate_action/eastmoney_bf/{id}.json"))
                .try_exists()?
        {
            events.extend(parse_eastmoney_corporate_actions(
                id,
                "eastmoney_bf",
                &read("eastmoney_bf", "json")?,
            )?);
        }
        Ok((events, providers))
    }
    fn bars(
        &self,
        sec: &SecuritySeed,
        calendar: &TradingCalendar,
        cutoff: TradeDate,
        mut audit: Option<&mut AuditLog>,
    ) -> Result<Vec<CleanMarketBar>> {
        let id = self.id;
        let path = format!("market/daily_bar/baostock/{id}.json");
        let (bytes, meta) = self
            .cache
            .read_verified(&path)
            .map_err(|e| invalid(format!("{path}: {e}")))?;
        if meta.url.starts_with("baostock://")
            && let Some((_, through)) = meta.url.rsplit_once('/')
            && let Some((_, required)) = sec.effective_bounds(cutoff)
            && through.parse::<TradeDate>()? < required
        {
            return Err(invalid(format!(
                "{path} ends {through}, requested {required}"
            )));
        }
        let bao = parse_baostock_market_bars(&bytes)?;
        let sohu_path = format!("market/daily_bar/sohu/{id}.json");
        let (sohu_bytes, sohu_meta) = self
            .cache
            .read_verified(&sohu_path)
            .map_err(|e| invalid(format!("{sohu_path}: {e}")))?;
        if let Some((_, ymd)) = sohu_meta.url.rsplit_once("&end=")
            && let Some((_, required)) = sec.effective_bounds(cutoff)
            && ymd.len() == 8
        {
            let formatted = format!("{}-{}-{}", &ymd[..4], &ymd[4..6], &ymd[6..8]);
            if formatted.parse::<TradeDate>()? < required {
                return Err(invalid(format!(
                    "{sohu_path} ends {formatted}, requested {required}"
                )));
            }
        }
        let sohu = parse_sohu_market_bars(&sohu_bytes)?;
        let sina = decode_sina_klc_bars(&self.read("daily_bar", "sina_klc", "js")?)?;
        let mut yun = Vec::new();
        if sec.security_type == SecurityType::Etf
            && sec.delist_date.is_some()
            && id.exchange() == Exchange::Sse
        {
            yun = parse_sse_yunhq_bars(&self.read("daily_bar", "sse_yunhq", "json")?)?;
        }
        let mut notice = None;
        if sec.security_type == SecurityType::Stock {
            let em = if let Some(map) = &self.bulk.former_names {
                map.get(&id).cloned().unwrap_or_default()
            } else {
                parse_former_names_eastmoney(&self.read(
                    "risk_history",
                    "former_names_em",
                    "json",
                )?)?
            };
            if self
                .cache
                .data_path(&format!("market/risk_history/former_names_sina/{id}.html"))
                .try_exists()?
            {
                let names = parse_former_names_sina(&self.read(
                    "risk_history",
                    "former_names_sina",
                    "html",
                )?)?;
                if has_historical_risk_name(&em) != has_historical_risk_name(&names) {
                    special(
                        audit.as_deref_mut(),
                        "risk_status",
                        &id.to_string(),
                        "former_names_disagree",
                        "use daily BaoStock isST",
                    )?
                }
            }
            if self
                .cache
                .data_path(&format!("market/risk_history/notice/{id}.html"))
                .exists()
            {
                notice =
                    parse_delisting_notice_start(&self.read("risk_history", "notice", "html")?)?;
            }
            if sec.delist_date.is_some_and(|d| d <= cutoff) && notice.is_none() {
                special(
                    audit.as_deref_mut(),
                    "risk_status",
                    &id.to_string(),
                    "delisting_arrangement_countback",
                    sec.delist_date.unwrap(),
                )?;
            }
        }
        let risk = resolve_daily_risk_status_map(
            sec,
            calendar,
            &extract_st_dates_from_baostock(&bao),
            &compute_delisting_arrangement_dates(sec, calendar, notice),
        );
        reconcile_sources(
            sec,
            calendar,
            cutoff,
            &[
                ("baostock", &bao),
                ("sse_yunhq", &yun),
                ("sohu", &sohu),
                ("sina_klc", &sina),
            ],
            &risk,
            audit,
        )
    }
}
pub fn prepare_market_tables(
    store: &DataStore,
    cutoff_date: TradeDate,
    force_full_rebuild: bool,
    audit: Option<&mut AuditLog>,
) -> Result<(Vec<CorporateAction>, DailyBarPartitions)> {
    prepare_market_tables_with_calendar(
        store,
        cutoff_date,
        force_full_rebuild,
        &store.read_trading_calendar()?,
        audit,
    )
}
pub fn prepare_market_tables_with_calendar(
    store: &DataStore,
    cutoff_date: TradeDate,
    force_full_rebuild: bool,
    calendar: &TradingCalendar,
    audit: Option<&mut AuditLog>,
) -> Result<(Vec<CorporateAction>, DailyBarPartitions)> {
    prepare_market_tables_with_calendar_and_progress(
        store,
        cutoff_date,
        force_full_rebuild,
        calendar,
        audit,
        |_| {},
    )
}
pub fn prepare_market_tables_with_calendar_and_progress(
    store: &DataStore,
    cutoff_date: TradeDate,
    force_full_rebuild: bool,
    calendar: &TradingCalendar,
    mut audit: Option<&mut AuditLog>,
    mut on_progress: impl FnMut(MarketBuildProgress),
) -> Result<(Vec<CorporateAction>, DailyBarPartitions)> {
    let manifest = store.read_manifest()?;

    let cache = RawCache::new(store.raw_dir());
    let seeds = build_security_seeds_from_raw(cache.root(), cutoff_date)?;
    let mut frozen = BTreeSet::new();
    if !force_full_rebuild && let Some(daily) = &manifest.tables.daily_bar {
        let previous_end = manifest.latest_trade_date()?;
        let next_open = calendar.next_trade_date(previous_end);
        for p in &daily.partitions {
            // A watermark in December may already cover the entire previous year.
            // A cutoff earlier in the year still needs the remaining trading days.
            if p.year >= calendar.last().year() || next_open.is_some_and(|d| d.year() <= p.year) {
                continue;
            }
            let known: BTreeSet<_> = store
                .read_daily_bar_year(p.year)?
                .into_iter()
                .map(|r| r.security_id)
                .collect();
            let desired: BTreeSet<_> = seeds
                .iter()
                .filter(|s| {
                    s.effective_year_range(cutoff_date)
                        .is_some_and(|years| years.contains(&p.year))
                })
                .map(|s| s.security_id)
                .collect();
            let is_frozen = known == desired;
            if is_frozen {
                frozen.insert(p.year);
            }
            on_progress(MarketBuildProgress::FrozenPartition {
                year: p.year,
                frozen: is_frozen,
            });
        }
    }
    let mut actions = Vec::new();
    let mut years = DailyBarPartitions::new();
    if !force_full_rebuild && let Some(daily) = &manifest.tables.daily_bar {
        for p in &daily.partitions {
            if !frozen.contains(&p.year) {
                years.entry(p.year).or_default();
            }
        }
    }
    let bulk = MarketBulkCache::load(&cache)?;
    let eligible: Vec<_> = seeds
        .into_iter()
        .filter(|sec| sec.effective_bounds(cutoff_date).is_some())
        .collect();
    let total = eligible.len();
    for (idx, sec) in eligible.into_iter().enumerate() {
        let raw = SecurityRaw {
            cache: &cache,
            bulk: &bulk,
            id: sec.security_id,
        };
        let mut bars = raw.bars(&sec, calendar, cutoff_date, audit.as_deref_mut())?;
        let (raw_actions, providers) = raw.actions(&sec)?;
        let sec_actions = reconcile_and_check_corporate_actions_with_providers(
            &sec,
            &mut bars,
            &raw_actions,
            &providers,
            audit.as_deref_mut(),
        )?;
        let bar_count = bars.len();
        let action_count = sec_actions.len();
        actions.extend(sec_actions);
        for bar in
            calculate_price_limits(&sec, &bars, &raw.unlimited_dates()?, audit.as_deref_mut())?
        {
            if !frozen.contains(&bar.trade_date.year()) {
                years.entry(bar.trade_date.year()).or_default().push(bar);
            }
        }
        on_progress(MarketBuildProgress::Reconciled {
            done: idx + 1,
            total,
            security_id: sec.security_id,
            bars: bar_count,
            actions: action_count,
        });
    }
    on_progress(MarketBuildProgress::Sorting {
        partitions: years.len(),
        actions: actions.len(),
    });
    actions.sort_by_key(|r| (r.security_id, r.ex_date));
    for rows in years.values_mut() {
        rows.sort_by_key(|r| (r.security_id, r.trade_date));
    }
    Ok((actions, years))
}
pub fn build_market_tables(
    store: &DataStore,
    cutoff_date: TradeDate,
    force_full_rebuild: bool,
    audit: Option<&mut AuditLog>,
) -> Result<(Vec<CorporateAction>, DailyBarPartitions, Manifest)> {
    build_market_tables_with_progress(
        store,
        cutoff_date,
        force_full_rebuild,
        audit,
        |_| {},
        |_| {},
    )
}
pub fn build_market_tables_with_progress(
    store: &DataStore,
    cutoff_date: TradeDate,
    force_full_rebuild: bool,
    audit: Option<&mut AuditLog>,
    on_build: impl FnMut(MarketBuildProgress),
    on_stage: impl FnMut(&str),
) -> Result<(Vec<CorporateAction>, DailyBarPartitions, Manifest)> {
    let previous = store.read_manifest()?;
    let calendar = store.read_trading_calendar()?;
    let (actions, years) = prepare_market_tables_with_calendar_and_progress(
        store,
        cutoff_date,
        force_full_rebuild,
        &calendar,
        audit,
        on_build,
    )?;
    let manifest = store.publish_market_tables_from_snapshot_with_progress(
        &previous,
        &actions,
        &years,
        force_full_rebuild,
        on_stage,
    )?;
    Ok((actions, years, manifest))
}
