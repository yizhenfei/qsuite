use super::*;
use crate::RawCache;
use qsuite_core::*;
use qsuite_store::{DataStore, Manifest};
use std::collections::{BTreeMap, BTreeSet};

type RawActions = Vec<RawCorporateActionEvent>;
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
        })
    }
}

struct SecurityRaw<'a> {
    cache: &'a RawCache,
    bulk: &'a MarketBulkCache,
    patches: &'a MarketPatchSet,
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
    /// Curated exchange exceptions carry the independent sources or regime patches that verified each date.
    fn unlimited_dates(
        &self,
        cutoff: TradeDate,
        mut audit: Option<&mut AuditLog>,
    ) -> Result<BTreeSet<TradeDate>> {
        let mut out = BTreeSet::new();
        if let Some(regime) = self.patches.regime(self.id) {
            for (&date, reason) in &regime.unlimited_dates {
                if date <= cutoff {
                    special(
                        audit.as_deref_mut(),
                        "daily_bar",
                        &format!("{} {date}", self.id),
                        "patch_unlimited_date",
                        reason,
                    )?;
                    out.insert(date);
                }
            }
        }
        let rel = format!(
            "market/price_limit/unlimited_special_dates/{}.json",
            self.id
        );
        if !self.cache.data_path(&rel).try_exists()? && !self.cache.meta_path(&rel).try_exists()? {
            return Ok(out);
        }
        let (body, _) = self.cache.read_verified(&rel)?;
        let records: BTreeMap<String, BTreeSet<String>> = serde_json::from_slice(&body)?;
        for (date, sources) in records {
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
            out.insert(date.parse()?);
        }
        Ok(out)
    }
    fn actions(&self, sec: &SecuritySeed, audit: Option<&mut AuditLog>) -> Result<RawActions> {
        let read = |s, e| self.read("corporate_action", s, e);
        let id = self.id;
        if sec.security_type == SecurityType::Etf {
            let rel = |s, e| format!("market/corporate_action/{s}/{id}.{e}");
            let fund = read_optional(self.cache, &rel("fundf10", "html"))?.unwrap_or_default();
            let mut events = match parse_fundf10_corporate_actions(id, &fund) {
                Err(e) if sec.is_delisted_etf() && empty_fundf10(&e) => Vec::new(),
                result => result?,
            };
            if sec.is_delisted_etf() {
                let ping = read_optional(self.cache, &rel("pingzhongdata", "js"))?;
                if events.is_empty() {
                    let source = ping.as_ref().map_or("no_archive", |_| "pingzhongdata");
                    fallback(audit, "corporate_action", id, source)?;
                }
                if let Some(bytes) = ping {
                    events.extend(parse_pingzhongdata_corporate_actions(id, &bytes)?);
                }
            }
            return Ok(events);
        }
        let mut events = Vec::new();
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
        if events.is_empty()
            && self
                .cache
                .data_path(&format!("market/corporate_action/sina/{id}.html"))
                .try_exists()?
        {
            events.extend(parse_sina_corporate_actions(id, &read("sina", "html")?)?);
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
        Ok(events)
    }
    fn bars(
        &self,
        sec: &SecuritySeed,
        calendar: &TradingCalendar,
        cutoff: TradeDate,
        mut audit: Option<&mut AuditLog>,
    ) -> Result<(Vec<CleanMarketBar>, bool)> {
        let id = self.id;
        let path = format!("market/daily_bar/baostock/{id}.json");
        let primary = (!sec.is_delisted_etf() || self.cache.data_path(&path).try_exists()?)
            .then(|| self.cache.read_verified(&path))
            .transpose()?;
        if let Some((_, meta)) = &primary
            && meta.url.starts_with("baostock://")
            && let Some((_, through)) = meta.url.rsplit_once('/')
            && let Some((_, required)) = sec.effective_bounds(cutoff)
            && through.parse::<TradeDate>()? < required
        {
            return Err(invalid(format!(
                "{path} ends {through}, requested {required}"
            )));
        }
        let parse = |(bytes, _): (Vec<u8>, _)| parse_baostock_market_bars(&bytes);
        let mut bao = primary.map(parse).transpose()?.unwrap_or_default();
        let mut reference_from_actions = false;
        if sec.is_delisted_etf() && bao.is_empty() {
            let (source, rows) = etf_archive(self.cache, id, None)?
                .ok_or_else(|| invalid("missing historical ETF bars"))?;
            fallback(audit.as_deref_mut(), "daily_bar", id, source)?;
            reference_from_actions =
                source == "sse_yunhq" && rows.iter().all(|r| r.pre_close.is_none());
            bao = rows;
        }
        let yun_path = format!("market/daily_bar/sse_yunhq/{id}.json");
        let mut yun = Vec::new();
        if id.exchange() == Exchange::Sse
            && (((sec.is_delisted_etf() || sec.is_safe_haven())
                && self.cache.data_path(&yun_path).is_file())
                || (sec.security_type == SecurityType::Stock
                    && sec.effective_bounds(cutoff).is_some_and(|(start, end)| {
                        let dates = calendar.dates();
                        dates
                            .get(dates.partition_point(|d| *d < start))
                            .is_some_and(|first| {
                                *first <= end && bao.iter().all(|row| row.trade_date > *first)
                            })
                    })))
        {
            yun = parse_sse_yunhq_bars(&self.read("daily_bar", "sse_yunhq", "json")?)?;
            if sec.is_safe_haven() && bao.is_empty() && !yun.is_empty() {
                reference_from_actions = true;
            }
        }
        let mut notice = None;
        if sec.security_type == SecurityType::Stock
            && self
                .cache
                .data_path(&format!("market/risk_history/notice/{id}.html"))
                .exists()
        {
            notice = parse_delisting_notice_start(&self.read("risk_history", "notice", "html")?)?;
        }
        let bars = build_security_daily_bars(
            sec,
            calendar,
            cutoff,
            &bao,
            &yun,
            self.patches.daily_bar(id),
            self.patches.regime(id),
            notice,
            audit,
        )?;
        Ok((bars, reference_from_actions))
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
    audit: Option<&mut AuditLog>,
    on_progress: impl FnMut(MarketBuildProgress),
) -> Result<(Vec<CorporateAction>, DailyBarPartitions)> {
    let embedded = MarketPatchSet::embedded()?;
    prepare_market_tables_with_patches(
        store,
        cutoff_date,
        force_full_rebuild,
        calendar,
        &embedded,
        audit,
        on_progress,
    )
}

fn expected_partition_securities(
    seeds: &[SecuritySeed],
    calendar: &TradingCalendar,
    year: i32,
    cutoff_date: TradeDate,
) -> BTreeSet<SecurityId> {
    let dates = calendar.dates();
    let year_dates = &dates
        [dates.partition_point(|d| d.year() < year)..dates.partition_point(|d| d.year() <= year)];
    seeds
        .iter()
        .filter_map(|seed| {
            let (start, end) = seed.effective_bounds(cutoff_date)?;
            let date = year_dates.get(year_dates.partition_point(|&date| date < start))?;
            (*date <= end).then_some(seed.security_id)
        })
        .collect()
}

pub fn prepare_market_tables_with_patches(
    store: &DataStore,
    cutoff_date: TradeDate,
    force_full_rebuild: bool,
    calendar: &TradingCalendar,
    patches: &MarketPatchSet,
    mut audit: Option<&mut AuditLog>,
    mut on_progress: impl FnMut(MarketBuildProgress),
) -> Result<(Vec<CorporateAction>, DailyBarPartitions)> {
    let manifest = match store.read_manifest() {
        Ok(manifest) => Some(manifest),
        Err(qsuite_store::StoreError::ManifestNotFound(_)) => None,
        Err(err) => return Err(err.into()),
    };

    let cache = RawCache::new(store.raw_dir());
    let seeds = build_security_seeds_with_patches(cache.root(), cutoff_date, patches)?;
    let mut frozen = BTreeSet::new();
    if !force_full_rebuild
        && let Some(manifest) = &manifest
        && let Some(daily) = &manifest.tables.daily_bar
    {
        let previous_end = manifest.latest_trade_date()?;
        let next_open = calendar.next_trade_date(previous_end);
        for p in &daily.partitions {
            // A watermark in December may already cover the entire previous year.
            // A cutoff earlier in the year still needs the remaining trading days.
            if p.year >= calendar.last().year() || next_open.is_some_and(|d| d.year() <= p.year) {
                continue;
            }
            let rows = store.read_daily_bar_year(p.year)?;
            let mut previous_id = None;
            let known: BTreeSet<_> = rows
                .iter()
                .map(|r| r.security_id)
                .filter(|id| previous_id.replace(*id) != Some(*id))
                .collect();
            let desired = expected_partition_securities(&seeds, calendar, p.year, cutoff_date);
            // An ETF can be present yet have missing sessions. Reconcile such years
            // from raw sources, including legacy synthetic suspension rows.
            let is_frozen = known == desired
                && seeds
                    .iter()
                    .filter(|s| s.is_safe_haven() && desired.contains(&s.security_id))
                    .all(|s| {
                        let (start, end) = s.effective_bounds(cutoff_date).expect("eligible seed");
                        let first = rows.partition_point(|r| r.security_id < s.security_id);
                        let published = rows[first..]
                            .iter()
                            .take_while(|r| r.security_id == s.security_id)
                            .filter(|r| {
                                // Recheck legacy suspensions against the raw source.
                                if r.trade_status == TradeStatus::Suspended {
                                    daily.safe_haven.is_some()
                                } else {
                                    r.volume > 0 && r.amount > Decimal::ZERO
                                }
                            });
                        let expected = calendar
                            .dates()
                            .iter()
                            .copied()
                            .filter(|d| d.year() == p.year && (start..=end).contains(d));
                        published.map(|row| row.trade_date).eq(expected)
                    });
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
    if !force_full_rebuild
        && let Some(manifest) = &manifest
        && let Some(daily) = &manifest.tables.daily_bar
    {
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
            patches,
            id: sec.security_id,
        };
        let (mut bars, reference_from_actions) =
            raw.bars(&sec, calendar, cutoff_date, audit.as_deref_mut())?;
        let raw_actions = raw.actions(&sec, audit.as_deref_mut())?;
        let sec_actions = corporate_action::check_and_apply_corporate_actions_with_reference(
            &sec,
            &mut bars,
            &raw_actions,
            patches.corporate_action(sec.security_id),
            reference_from_actions,
            audit.as_deref_mut(),
        )?;
        let bar_count = bars.len();
        let action_count = sec_actions.len();
        actions.extend(sec_actions);
        let unlim = raw.unlimited_dates(cutoff_date, audit.as_deref_mut())?;
        let s_ranges = patches
            .regime(sec.security_id)
            .map_or(&[][..], |patch| patch.s_stock_5pct.as_slice());
        for bar in calculate_price_limits_with_s_ranges(
            &sec,
            &bars,
            &unlim,
            s_ranges,
            audit.as_deref_mut(),
        )? {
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
    let embedded = MarketPatchSet::embedded()?;
    build_market_tables_with_patches(
        store,
        cutoff_date,
        force_full_rebuild,
        &embedded,
        audit,
        on_build,
        on_stage,
    )
}
pub fn build_market_tables_with_patches(
    store: &DataStore,
    cutoff_date: TradeDate,
    force_full_rebuild: bool,
    patches: &MarketPatchSet,
    audit: Option<&mut AuditLog>,
    on_build: impl FnMut(MarketBuildProgress),
    on_stage: impl FnMut(&str),
) -> Result<(Vec<CorporateAction>, DailyBarPartitions, Manifest)> {
    let previous = store.read_manifest()?;
    let calendar = store.read_trading_calendar()?;
    let (actions, years) = prepare_market_tables_with_patches(
        store,
        cutoff_date,
        force_full_rebuild,
        &calendar,
        patches,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archived_etf_build_uses_bars_and_corporate_action_fallbacks() {
        let root = std::env::temp_dir().join(format!("qsuite-n11-archive-{}", std::process::id()));
        let cache = RawCache::new(root.join("raw"));
        let mut log = AuditLog::create(&root, "archive").unwrap();
        let day: TradeDate = "2024-01-02".parse().unwrap();
        let end = day.next_day().unwrap();
        let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, day, end]).unwrap();
        let patches = MarketPatchSet::default();
        let bulk = MarketBulkCache::load(&cache).unwrap();
        for (code, path, bytes) in [
            ("510110.SH", "market/daily_bar/sse_yunhq/510110.SH.json",
                br#"{"kline":[[20240102,1.101,1.101,1.101,1.101,100,110.1]]}"#.as_slice()),
            ("159503.SZ", "security_info/sohu/delisted_etf/159503.SZ.json",
                br#"[{"status":0,"hq":[["2024-01-02","1.101","1.101","0","0","1.101","1.101","1","0.01101"]]}]"#.as_slice()),
        ] {
            cache.write(path, "fixture", 200, bytes).unwrap();
            let id = code.parse().unwrap();
            let raw = SecurityRaw { cache: &cache, bulk: &bulk, patches: &patches, id };
            let sec = SecuritySeed {
                security_id: id, security_type: SecurityType::Etf, board: Board::Etf,
                list_date: day, delist_date: Some(end), is_limit_20_etf: false, is_recode_continuation: false,
            };
            let (rows, reference_from_actions) =
                raw.bars(&sec, &calendar, end, Some(&mut log)).unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(reference_from_actions, id.exchange() == Exchange::Sse);
            assert_eq!((rows[0].trade_date, rows[0].close), (day, Decimal::new(1101, 3)));
            assert!(raw.actions(&sec, Some(&mut log)).unwrap().is_empty());
            cache.write(&format!("market/corporate_action/pingzhongdata/{id}.js"), "fixture", 200,
                r#"var Data_netWorthTrend=[{"x":1704153600000,"unitMoney":"拆分：每份基金份额折算0.5份"}];"#.as_bytes()).unwrap();
            let actions = raw.actions(&sec, Some(&mut log)).unwrap();
            assert_eq!(actions[0].split_multiplier, Some(Decimal::new(5, 1)));
        }
        let path = log.path().to_owned();
        drop(log);
        let audit = std::fs::read_to_string(path).unwrap();
        for source in ["sse_yunhq", "sohu_hishq", "no_archive", "pingzhongdata"] {
            assert!(audit.contains(source));
        }
        let id = "159503.SZ".parse().unwrap();
        let official = [crate::BaoStockDailyBar {
            trade_date: day,
            pre_close: Decimal::new(1101, 3),
            open: Decimal::new(1102, 3),
            high: Decimal::new(1102, 3),
            low: Decimal::new(1102, 3),
            close: Decimal::new(1102, 3),
            volume: 100,
            amount: Decimal::new(1102, 1),
            trade_status: TradeStatus::Trading,
            is_st: false,
        }];
        cache
            .write(
                "market/daily_bar/szse_archive/159503.SZ.json",
                "fixture",
                200,
                &serde_json::to_vec(&official).unwrap(),
            )
            .unwrap();
        let (source, quotes) = etf_archive(&cache, id, None).unwrap().unwrap();
        assert_eq!(source, "szse_archive");
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].close, official[0].close);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn frozen_partition_requires_a_session_inside_the_listing_window() {
        let date = |s: &str| s.parse::<TradeDate>().unwrap();
        let session = date("2006-01-04");
        let cutoff = date("2007-01-04");
        let calendar = TradingCalendar::new(vec![
            CALENDAR_START_DATE,
            date("2005-12-30"),
            session,
            date("2006-01-09"),
            cutoff,
        ])
        .unwrap();
        let seed = |code: &str, list_date, delist_date| SecuritySeed {
            security_id: code.parse().unwrap(),
            security_type: SecurityType::Stock,
            board: Board::Main,
            list_date,
            delist_date,
            is_limit_20_etf: false,
            is_recode_continuation: false,
        };
        let seeds = [
            seed("600001.SH", date("2005-12-30"), Some(session)),
            seed("600002.SH", session, Some(date("2006-01-05"))),
            seed("600003.SH", date("2006-01-05"), Some(date("2006-01-09"))),
            seed("600004.SH", date("2006-01-09"), None),
        ];
        assert_eq!(
            expected_partition_securities(&seeds, &calendar, 2006, cutoff),
            [seeds[1].security_id, seeds[3].security_id].into()
        );
        assert_eq!(
            expected_partition_securities(&seeds, &calendar, 2005, cutoff),
            [seeds[0].security_id].into()
        );
        assert_eq!(
            expected_partition_securities(&seeds, &calendar, 2006, session),
            [seeds[1].security_id].into()
        );
    }
}
