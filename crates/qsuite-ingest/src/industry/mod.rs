mod build;
mod sources;
pub use build::*;
pub use sources::*;

use crate::{BaoStockFactory, BaoStockIndustryRow, HttpClient, IngestError, RawCache};
use qsuite_core::{SecurityId, SecurityInfo, SecurityType, TradeDate};
use std::collections::{BTreeMap, BTreeSet};

type Result<T> = std::result::Result<T, IngestError>;
fn invalid(detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: "security_industry".into(),
        detail: detail.into(),
    }
}
fn normalize(s: &str) -> Result<String> {
    let text: String = s.chars().filter(|c| !c.is_whitespace()).collect();
    let name = text.trim_end_matches(['Ⅰ', 'Ⅱ', 'Ⅲ']);
    if matches!(name, "" | "未分类" | "其他") {
        return Err(invalid(format!("invalid industry name {s:?}")));
    }
    Ok(name.into())
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum IndustryLevel {
    Sector,
    Industry,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum IndustrySource {
    Sw,
    Sina,
    Legu,
}
impl IndustrySource {
    fn name(self) -> &'static str {
        match self {
            Self::Sw => "swsresearch",
            Self::Sina => "sina",
            Self::Legu => "legulegu",
        }
    }
}
#[derive(Debug, Clone)]
pub struct Observation {
    pub security_id: SecurityId,
    pub source: IndustrySource,
    pub level: IndustryLevel,
    pub name: String,
    pub effective_date: Option<TradeDate>,
}
impl Observation {
    fn new(
        security_id: SecurityId,
        source: IndustrySource,
        node: &IndustryNode,
        effective_date: Option<TradeDate>,
    ) -> Self {
        Self {
            security_id,
            source,
            level: node.level,
            name: node.name.clone(),
            effective_date,
        }
    }
}
#[derive(Default)]
pub struct IndustryInputs {
    pub observations: Vec<Observation>,
    pub f10: BTreeMap<SecurityId, (String, String)>,
    pub baostock: Vec<BaoStockIndustryRow>,
}

const BAO_REL: &str = "industry/baostock_industry.json";
struct Request {
    path: String,
    url: String,
    referer: &'static str,
}
impl Request {
    fn new(path: String, url: String, referer: &'static str) -> Self {
        Self {
            path: format!("industry/{path}"),
            url,
            referer,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndustryFetchProgress<'a> {
    pub stage: &'static str,
    pub index: usize,
    pub rel_path: &'a str,
    pub skipped: bool,
}

struct Pages<'a> {
    cache: &'a RawCache,
    fetch: Option<(&'a HttpClient, TradeDate, bool)>,
    index: std::cell::Cell<usize>,
    on_progress: &'a mut dyn FnMut(IndustryFetchProgress<'_>),
}

impl Pages<'_> {
    fn read<T>(
        &mut self,
        stage: &'static str,
        req: Request,
        parse: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<T> {
        let idx = self.index.get() + 1;
        self.index.set(idx);
        if let Some((http, today, force)) = self.fetch
            && !self.cache.is_fresh_on(&req.path, today, force)
        {
            let resp = http.get_bytes(&req.url, &[("Referer", req.referer)])?;
            let value = parse(&resp.body)?;
            self.cache
                .write(&req.path, &req.url, resp.status, &resp.body)?;
            (self.on_progress)(IndustryFetchProgress {
                stage,
                index: idx,
                rel_path: &req.path,
                skipped: false,
            });
            return Ok(value);
        }
        (self.on_progress)(IndustryFetchProgress {
            stage,
            index: idx,
            rel_path: &req.path,
            skipped: true,
        });
        let (bytes, _) = self.cache.read_verified(&req.path)?;
        parse(&bytes)
    }
}
fn collect(
    securities: &[SecurityInfo],
    cutoff: TradeDate,
    mut pages: Pages<'_>,
) -> Result<IndustryInputs> {
    let mut inputs = IndustryInputs::default();
    for (level, key, size) in [
        (IndustryLevel::Sector, "sector", 50),
        (IndustryLevel::Industry, "industry", 200),
    ] {
        for page in 1.. {
            let (count, nodes) = pages.read(
                "swsresearch",
                Request::new(
                    format!("sw/{key}_{page}.json"),
                    sw_list_url(level, page),
                    "https://www.swsresearch.com/",
                ),
                |bytes| parse_sw_list(bytes, level),
            )?;
            if nodes.is_empty() {
                return Err(invalid("empty SW directory page"));
            }
            for node in nodes {
                for page in 1.. {
                    let (count, rows) = pages.read(
                        "swsresearch",
                        Request::new(
                            format!("sw/{}_{page}.json", node.code),
                            sw_components_url(&node.code, page),
                            "https://www.swsresearch.com/",
                        ),
                        |bytes| parse_sw_components(bytes, &node),
                    )?;
                    inputs.observations.extend(rows);
                    if page * 100 >= count {
                        break;
                    }
                }
            }
            if page * size >= count {
                break;
            }
        }
    }
    let nodes = pages.read(
        "sina",
        Request::new(
            "sina/nodes.json".into(),
            format!("{SINA_BASE}.getHQNodes"),
            crate::SINA_REFERER,
        ),
        parse_sina_nodes,
    )?;
    for node in nodes {
        for page in 1.. {
            let (count, rows) = pages.read(
                "sina",
                Request::new(
                    format!("sina/{}_{page}.json", node.code),
                    sina_components_url(&node.code, page),
                    crate::SINA_REFERER,
                ),
                |bytes| parse_sina_components(bytes, &node),
            )?;
            inputs.observations.extend(rows);
            if count < 100 {
                break;
            }
            if page >= crate::SINA_MAX_PAGES {
                return Err(invalid("Sina industry page limit exceeded"));
            }
        }
    }
    let nodes = pages.read(
        "legulegu",
        Request::new(
            "legu/overview.html".into(),
            format!("{LEGU_BASE}/sw-industry-overview"),
            "https://legulegu.com/",
        ),
        parse_legu_overview,
    )?;
    for node in nodes {
        let rows = pages.read(
            "legulegu",
            Request::new(
                format!("legu/{}.html", node.code),
                format!("{LEGU_BASE}/index-composition?industryCode={}", node.code),
                "https://legulegu.com/",
            ),
            |bytes| parse_legu_components(bytes, &node),
        )?;
        inputs.observations.extend(rows);
    }
    let covered: BTreeSet<_> = inputs
        .observations
        .iter()
        .filter(|r| r.level == IndustryLevel::Sector)
        .map(|r| r.security_id)
        .collect();
    for s in securities.iter().filter(|s| {
        s.security_type == SecurityType::Stock
            && s.list_date <= cutoff
            && !covered.contains(&s.security_id)
    }) {
        let id = s.security_id;
        let fields = pages.read(
            "eastmoney_f10",
            Request::new(
                format!("f10/{id}.json"),
                f10_industry_url(id),
                "https://data.eastmoney.com/",
            ),
            |bytes| parse_industry_f10(bytes, id),
        )?;
        inputs.f10.insert(id, fields);
    }
    Ok(inputs)
}

pub fn fetch_industry_raw(
    http: &HttpClient,
    factory: &mut BaoStockFactory<'_>,
    cache: &RawCache,
    securities: &[SecurityInfo],
    date: TradeDate,
    force: bool,
) -> Result<()> {
    fetch_industry_raw_with_progress(http, factory, cache, securities, date, force, |_| {})
}
pub fn fetch_industry_raw_with_progress(
    http: &HttpClient,
    factory: &mut BaoStockFactory<'_>,
    cache: &RawCache,
    securities: &[SecurityInfo],
    date: TradeDate,
    force: bool,
    mut on_progress: impl FnMut(IndustryFetchProgress<'_>),
) -> Result<()> {
    let beijing = chrono::Utc::now() + chrono::Duration::hours(8);
    let today = TradeDate::from_days_since_epoch(beijing.date_naive().to_epoch_days())?;
    let pages = Pages {
        cache,
        fetch: Some((http, today, force)),
        index: std::cell::Cell::new(0),
        on_progress: &mut on_progress,
    };
    collect(securities, date, pages)?;
    let fresh = cache.is_fresh_on(BAO_REL, today, force);
    if !fresh {
        let rows = factory()?.query_stock_industry(None)?;
        cache.write(
            BAO_REL,
            "baostock://query_stock_industry",
            200,
            &serde_json::to_vec(&rows)?,
        )?;
    }
    on_progress(IndustryFetchProgress {
        stage: "baostock",
        index: 0,
        rel_path: BAO_REL,
        skipped: fresh,
    });
    Ok(())
}
pub fn prepare_security_industry(
    cache: &RawCache,
    securities: &[SecurityInfo],
    cutoff: TradeDate,
    audit: Option<&mut crate::AuditLog>,
) -> Result<Vec<qsuite_core::SecurityIndustry>> {
    let mut noop = |_: IndustryFetchProgress<'_>| {};
    let mut inputs = collect(
        securities,
        cutoff,
        Pages {
            cache,
            fetch: None,
            index: std::cell::Cell::new(0),
            on_progress: &mut noop,
        },
    )?;
    inputs.baostock = serde_json::from_slice(&cache.read_verified(BAO_REL)?.0)?;
    reconcile_security_industry(securities, &inputs, cutoff, audit)
}
