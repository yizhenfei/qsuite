use super::{IndustryLevel, IndustrySource, Observation, Result, invalid, normalize};
use qsuite_core::{Exchange, SecurityId, TradeDate, infer_stock_board};
use scraper::{Html, Selector};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;

pub const SW_BASE: &str = "https://www.swsresearch.com/institute-sw/api/index_publish";
pub const SINA_BASE: &str =
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center";
pub const LEGU_BASE: &str = "https://legulegu.com/stockdata";

#[derive(Debug, Clone)]
pub struct IndustryNode {
    pub code: String,
    pub name: String,
    pub level: IndustryLevel,
}
pub fn sw_list_url(level: IndustryLevel, page: usize) -> String {
    let (size, kind) = match level {
        IndustryLevel::Sector => (50, "%E4%B8%80"),
        IndustryLevel::Industry => (200, "%E4%BA%8C"),
    };
    format!(
        "{SW_BASE}/current/?page={page}&page_size={size}&indextype={kind}%E7%BA%A7%E8%A1%8C%E4%B8%9A"
    )
}
pub fn sw_components_url(code: &str, page: usize) -> String {
    format!("{SW_BASE}/details/component_stocks/?swindexcode={code}&page={page}&page_size=100")
}
pub fn sina_components_url(node: &str, page: usize) -> String {
    format!("{SINA_BASE}.getHQNodeData?page={page}&num=100&sort=symbol&asc=1&node={node}")
}
pub fn f10_industry_url(id: SecurityId) -> String {
    format!(
        "https://datacenter-web.eastmoney.com/api/data/v1/get?reportName=RPT_F10_BASIC_ORGINFO&columns=SECUCODE,SECURITY_CODE,EM2016,INDUSTRYCSRC1&filter=(SECURITY_CODE%3D%22{}%22)&pageSize=5",
        id.code()
    )
}

#[derive(Deserialize)]
struct SwResponse<T> {
    data: SwPage<T>,
}
#[derive(Deserialize)]
struct SwPage<T> {
    count: usize,
    results: Vec<T>,
}
#[derive(Deserialize)]
struct SwIndex {
    swindexcode: String,
    swindexname: String,
}
fn valid_code(code: &str) -> bool {
    code.len() == 6 && code.bytes().all(|b| b.is_ascii_digit())
}
pub fn parse_sw_list(bytes: &[u8], level: IndustryLevel) -> Result<(usize, Vec<IndustryNode>)> {
    let page = serde_json::from_slice::<SwResponse<SwIndex>>(bytes)?.data;
    let nodes = page
        .results
        .into_iter()
        .map(|n| {
            if !valid_code(&n.swindexcode) {
                return Err(invalid("invalid sw index code"));
            }
            Ok(IndustryNode {
                code: n.swindexcode,
                name: normalize(&n.swindexname)?,
                level,
            })
        })
        .collect::<Result<_>>()?;
    Ok((page.count, nodes))
}
fn stock(code: &str, exchange: Exchange) -> Option<SecurityId> {
    let id = SecurityId::new(code, exchange).ok()?;
    infer_stock_board(id).ok().map(|_| id)
}
#[derive(Deserialize)]
struct SwStock {
    stockcode: String,
    stockname: String,
    beginningdate: Option<String>,
}
pub fn parse_sw_components(bytes: &[u8], node: &IndustryNode) -> Result<(usize, Vec<Observation>)> {
    let page = serde_json::from_slice::<SwResponse<SwStock>>(bytes)?.data;
    let mut rows = Vec::new();
    for s in page.results {
        let Some(id) = stock(
            &s.stockcode,
            if s.stockcode.starts_with('6') {
                Exchange::Sse
            } else {
                Exchange::Szse
            },
        ) else {
            continue;
        };
        if s.stockname.trim().is_empty() {
            return Err(invalid("empty sw stockname"));
        }
        let date = s
            .beginningdate
            .filter(|v| !v.is_empty())
            .map(|v| {
                v.get(..10)
                    .ok_or_else(|| invalid("invalid beginningdate"))?
                    .parse()
                    .map_err(crate::IngestError::from)
            })
            .transpose()?;
        rows.push(Observation::new(id, IndustrySource::Sw, node, date));
    }
    Ok((page.count, rows))
}
pub fn parse_sina_nodes(bytes: &[u8]) -> Result<Vec<IndustryNode>> {
    fn walk(v: &Value, nodes: &mut BTreeMap<String, IndustryNode>) -> Result<()> {
        if let Some(items) = v.as_array() {
            if let [
                Value::String(name),
                Value::String(_),
                Value::String(code),
                ..,
            ] = items.as_slice()
            {
                let level = if code.starts_with("sw2_") {
                    Some(IndustryLevel::Industry)
                } else if code.starts_with("sw_") {
                    Some(IndustryLevel::Sector)
                } else {
                    None
                };
                if let Some(level) = level {
                    if !code.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
                        return Err(invalid("invalid sina industry node"));
                    }
                    nodes.insert(
                        code.clone(),
                        IndustryNode {
                            code: code.clone(),
                            name: normalize(name)?,
                            level,
                        },
                    );
                }
            }
            for item in items {
                walk(item, nodes)?;
            }
        }
        Ok(())
    }
    let mut nodes = BTreeMap::new();
    walk(&serde_json::from_slice(bytes)?, &mut nodes)?;
    if nodes.is_empty() {
        return Err(invalid("no Sina industry nodes"));
    }
    Ok(nodes.into_values().collect())
}
#[derive(Deserialize)]
struct SinaStock {
    symbol: String,
}
pub fn parse_sina_components(
    bytes: &[u8],
    node: &IndustryNode,
) -> Result<(usize, Vec<Observation>)> {
    let rows: Option<Vec<SinaStock>> = serde_json::from_slice(bytes)?;
    let rows = rows.unwrap_or_default();
    let count = rows.len();
    let observations = rows
        .into_iter()
        .filter_map(|r| {
            let id = r
                .symbol
                .strip_prefix("sh")
                .and_then(|c| stock(c, Exchange::Sse))
                .or_else(|| {
                    r.symbol
                        .strip_prefix("sz")
                        .and_then(|c| stock(c, Exchange::Szse))
                })?;
            Some(Observation::new(id, IndustrySource::Sina, node, None))
        })
        .collect();
    Ok((count, observations))
}

fn selector(s: &str) -> Selector {
    Selector::parse(s).expect("static CSS selector")
}
fn html(bytes: &[u8]) -> Result<Html> {
    Ok(Html::parse_document(
        std::str::from_utf8(bytes).map_err(|e| invalid(e.to_string()))?,
    ))
}
pub fn parse_legu_overview(bytes: &[u8]) -> Result<Vec<IndustryNode>> {
    let doc = html(bytes)?;
    let title = selector(".lg-industries-item-number");
    let mut nodes = Vec::new();
    for e in doc.select(&selector(".lg-industries-item[id]")) {
        let code = e.attr("id").unwrap();
        if !code.strip_suffix(".SI").is_some_and(valid_code) {
            return Err(invalid("invalid Legulegu industry code"));
        }
        let name = e
            .select(&title)
            .next()
            .ok_or_else(|| invalid("missing Legulegu title"))?
            .text()
            .collect::<String>();
        nodes.push(IndustryNode {
            code: code.into(),
            name: normalize(name.split('(').next().unwrap())?,
            level: IndustryLevel::Sector,
        });
    }
    if nodes.is_empty() {
        return Err(invalid("empty Legulegu directory"));
    }
    Ok(nodes)
}
pub fn parse_legu_components(bytes: &[u8], node: &IndustryNode) -> Result<Vec<Observation>> {
    let doc = html(bytes)?;
    let cells = selector("td");
    let mut rows = Vec::new();
    let mut found = false;
    for tr in doc.select(&selector("tr.index-basic-composition-item")) {
        found = true;
        let code = tr
            .attr("data-stock-code")
            .ok_or_else(|| invalid("missing Legulegu stock code"))?;
        if code.ends_with(".BJ") {
            continue;
        }
        let id: SecurityId = code.parse()?;
        if infer_stock_board(id).is_err() {
            continue;
        }
        let mut fields = tr.select(&cells).skip(3);
        let date = fields
            .next()
            .map(|e| e.text().collect::<String>())
            .filter(|s| !matches!(s.trim(), "" | "--" | "-"))
            .map(|s| s.trim().parse::<TradeDate>())
            .transpose()?;
        let name = fields
            .next()
            .map(|e| e.text().collect::<String>())
            .filter(|s| !s.trim().is_empty());
        let mut observation = Observation::new(id, IndustrySource::Legu, node, date);
        if let Some(name) = name {
            observation.name = normalize(&name)?;
        }
        rows.push(observation);
    }
    if !found {
        return Err(invalid(format!(
            "no Legulegu composition rows for {}",
            node.code
        )));
    }
    Ok(rows)
}
pub fn parse_industry_f10(bytes: &[u8], id: SecurityId) -> Result<(String, String)> {
    let v: Value = serde_json::from_slice(bytes)?;
    if v["result"].is_null() && (v["code"] == 9201 || v["success"] == true) {
        return Ok(Default::default());
    }
    let rows = v
        .pointer("/result/data")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid(format!("missing F10 data for {id}: {}", v["message"])))?;
    for r in rows {
        if r["SECUCODE"].as_str() == Some(&id.to_string()) {
            return Ok((
                r["EM2016"].as_str().unwrap_or_default().into(),
                r["INDUSTRYCSRC1"].as_str().unwrap_or_default().into(),
            ));
        }
    }
    Ok(Default::default())
}
