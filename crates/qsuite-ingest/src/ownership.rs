//! Tushare `stock_basic` incremental snapshot fetching and offline PIT `security_ownership` builder.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};

use qsuite_core::{
    OwnershipType, SECURITY_OWNERSHIP_START_DATE, SecurityId, SecurityInfo, SecurityOwnership,
    SecurityType, TradeDate,
};
use qsuite_store::{
    DataStore, read_security_ownership_parquet, validate_security_ownership_against_refs,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::tushare::{TushareClient, api_error, completed, read_pages};
use crate::{AuditEvent, AuditLog, IngestError, RawCache};

pub const STOCK_BASIC_RAW_SUBDIR: &str = "stock_basic";
pub const STOCK_BASIC_FIELDS: &str =
    "ts_code,list_status,list_date,delist_date,act_name,act_ent_type";
pub const OWNERSHIP_OVERRIDES_FILE: &str = "ownership_overrides.csv";
/// Maximum lag (days) between a stock's `list_date` and its first populated
/// Tushare `stock_basic` snapshot for anchoring back to `list_date`.
pub const IPO_ANCHOR_MAX_LAG_DAYS: i32 = 365;
const LIST_STATUSES: [&str; 3] = ["L", "D", "P"];

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OwnershipFetchReport {
    pub fetched_statuses: usize,
    pub skipped_statuses: usize,
    pub total_rows: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OwnershipBuildReport {
    pub baseline_rows: usize,
    pub snapshots_applied: usize,
    pub ipo_anchored: usize,
    pub overrides_applied: usize,
    pub blank_skipped: usize,
    pub output_rows: usize,
}

#[derive(Debug, Deserialize)]
struct BaselineMeta {
    baseline_cutoff_date: Option<String>,
}

#[derive(Debug, Clone)]
struct SnapshotRow {
    security_id: SecurityId,
    act_name: String,
    act_ent_type: String,
}

/// Maps Tushare Pro `stock_basic.act_ent_type` into canonical `OwnershipType`.
///
/// Empty/whitespace strings return `Ok(None)` so blank snapshots never overwrite existing PIT state.
/// Any unrecognized non-empty value returns an error loudly instead of falling back to `Other`.
pub fn normalize_tushare_ent_type(raw: &str) -> Result<Option<OwnershipType>, IngestError> {
    let s = raw.trim();
    if s.is_empty() {
        return Ok(None);
    }
    let kind = match s {
        "中央国有企业" | "中央国企" | "央企" | "国务院国资委" | "中央国家机关" => {
            OwnershipType::CentralSoe
        }
        "地方国有企业" | "地方国企" | "地方国资委" | "地方政府" => {
            OwnershipType::LocalSoe
        }
        "民营企业" | "私营企业" | "自然人" | "境内自然人" | "家族企业" => {
            OwnershipType::Private
        }
        "外资企业" | "外商独资企业" | "中外合资企业" | "境外自然人" | "港澳台企业" => {
            OwnershipType::Foreign
        }
        "无" | "无实际控制人" | "公众企业" => OwnershipType::NoController,
        "集体企业" | "其他" | "其他企业" | "高校" | "事业单位" | "社团组织" => {
            OwnershipType::Other
        }
        _ => {
            return Err(IngestError::Parse {
                source: "security_ownership".into(),
                detail: format!("unrecognized Tushare act_ent_type {s:?}"),
            });
        }
    };
    Ok(Some(kind))
}

fn snapshot_key(date: TradeDate, list_status: &str) -> String {
    format!("{STOCK_BASIC_RAW_SUBDIR}/{date}/{list_status}")
}

/// Fetches daily Tushare `stock_basic` snapshots for `L`, `D`, and `P` statuses.
pub fn fetch_stock_basic_snapshot(
    client: &mut TushareClient,
    cache: &RawCache,
    cutoff: TradeDate,
    force: bool,
) -> Result<OwnershipFetchReport, IngestError> {
    let mut report = OwnershipFetchReport::default();
    for status in LIST_STATUSES {
        let key = snapshot_key(cutoff, status);
        if !force && completed(cache, &key)?.is_some() {
            report.skipped_statuses += 1;
            continue;
        }
        let mut params = Map::new();
        params.insert("exchange".into(), json!(""));
        params.insert("list_status".into(), json!(status));
        let complete = client.fetch_key(
            cache,
            &key,
            "stock_basic",
            STOCK_BASIC_FIELDS,
            params,
            status != "L",
        )?;
        report.fetched_statuses += 1;
        report.total_rows += complete.total_rows;
    }
    Ok(report)
}

fn discover_snapshot_dates(
    cache: &RawCache,
    after: Option<TradeDate>,
    cutoff: TradeDate,
) -> Result<Vec<TradeDate>, IngestError> {
    let root = cache.data_path(&format!("tushare/{STOCK_BASIC_RAW_SUBDIR}"));
    let entries = match fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    let mut dates = Vec::new();
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(s) = name.to_str() else {
            continue;
        };
        let Ok(date) = s.parse::<TradeDate>() else {
            continue;
        };
        if date <= cutoff && after.is_none_or(|base| date > base) {
            dates.push(date);
        }
    }
    dates.sort_unstable();
    Ok(dates)
}

fn cell_str(row: &[Value], idx: Option<usize>) -> String {
    let Some(val) = idx.and_then(|i| row.get(i)) else {
        return String::new();
    };
    match val {
        Value::String(s) => s.trim().to_owned(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn read_snapshot_rows(cache: &RawCache, date: TradeDate) -> Result<Vec<SnapshotRow>, IngestError> {
    let mut rows = Vec::new();
    for status in LIST_STATUSES {
        let key = snapshot_key(date, status);
        read_pages(cache, &key, |page| {
            let find = |name: &str| page.fields.iter().position(|f| f == name);
            let ts_idx = find("ts_code")
                .ok_or_else(|| api_error("Tushare stock_basic", "missing ts_code field"))?;
            let name_idx = find("act_name");
            let type_idx = find("act_ent_type")
                .ok_or_else(|| api_error("Tushare stock_basic", "missing act_ent_type field"))?;
            for item in page.items {
                let ts_code = cell_str(&item, Some(ts_idx));
                let Ok(security_id) = ts_code.parse::<SecurityId>() else {
                    // Skip Beijing (*.BJ) or malformed codes outside SSE/SZSE.
                    continue;
                };
                rows.push(SnapshotRow {
                    security_id,
                    act_name: cell_str(&item, name_idx),
                    act_ent_type: cell_str(&item, Some(type_idx)),
                });
            }
            Ok(())
        })?;
    }
    // Deterministic ordering within a snapshot day; dedupe keeping last record per security.
    let mut by_id: BTreeMap<SecurityId, SnapshotRow> = BTreeMap::new();
    for row in rows {
        by_id.insert(row.security_id, row);
    }
    Ok(by_id.into_values().collect())
}

fn load_baseline(
    baseline_path: Option<&Path>,
) -> Result<(Vec<SecurityOwnership>, Option<TradeDate>), IngestError> {
    let Some(path) = baseline_path else {
        return Ok((Vec::new(), None));
    };
    let rows = read_security_ownership_parquet(path)?;
    let meta_path = path.with_file_name("baseline.meta.json");
    let cutoff = if meta_path.is_file() {
        let text = fs::read_to_string(&meta_path)?;
        let meta: BaselineMeta = serde_json::from_str(&text)?;
        meta.baseline_cutoff_date
            .as_deref()
            .map(str::parse::<TradeDate>)
            .transpose()?
    } else {
        rows.iter().map(|r| r.in_date).max()
    };
    Ok((rows, cutoff))
}

fn parse_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut chars = line.chars().peekable();
    let mut in_quotes = false;
    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    current.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                current.push(ch);
            }
        } else if ch == '"' {
            in_quotes = true;
        } else if ch == ',' {
            fields.push(current.trim().to_owned());
            current.clear();
        } else {
            current.push(ch);
        }
    }
    fields.push(current.trim().to_owned());
    fields
}

fn load_overrides(
    path: &Path,
) -> Result<BTreeMap<SecurityId, Vec<SecurityOwnership>>, IngestError> {
    let content = fs::read_to_string(path)?;
    let mut grouped: BTreeMap<SecurityId, Vec<SecurityOwnership>> = BTreeMap::new();
    for (idx, raw_line) in content.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let cols = parse_csv_line(line);
        if idx == 0 && cols.first().map(String::as_str) == Some("security_id") {
            continue;
        }
        if cols.len() != 5 {
            return Err(IngestError::Parse {
                source: OWNERSHIP_OVERRIDES_FILE.into(),
                detail: format!("line {} expected 5 columns, got {}", idx + 1, cols.len()),
            });
        }
        let security_id: SecurityId = cols[0].parse()?;
        let in_date: TradeDate = cols[1].parse()?;
        let out_date = if cols[2].is_empty() {
            None
        } else {
            Some(cols[2].parse()?)
        };
        let ownership_type = OwnershipType::from_parquet_str(&cols[3])?;
        let controller_name = if ownership_type == OwnershipType::NoController {
            String::new()
        } else {
            cols[4].clone()
        };
        let row = SecurityOwnership {
            security_id,
            in_date,
            out_date,
            ownership_type,
            controller_name,
        };
        row.validate()?;
        grouped.entry(security_id).or_default().push(row);
    }
    for rows in grouped.values_mut() {
        rows.sort_by_key(|r| r.in_date);
    }
    Ok(grouped)
}

fn resolve_overrides_path(store: &DataStore, patch_dir: Option<&Path>) -> Option<PathBuf> {
    if let Some(dir) = patch_dir {
        let candidate = dir.join(OWNERSHIP_OVERRIDES_FILE);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    let default = store.root().join("patches").join(OWNERSHIP_OVERRIDES_FILE);
    default.is_file().then_some(default)
}

fn apply_snapshot(
    by_stock: &mut BTreeMap<SecurityId, Vec<SecurityOwnership>>,
    stock_list_dates: &HashMap<SecurityId, TradeDate>,
    start_floor: TradeDate,
    snapshot_date: TradeDate,
    rows: Vec<SnapshotRow>,
    audit: &mut AuditLog,
) -> Result<(usize, usize), IngestError> {
    let mut blank_skipped = 0usize;
    let mut ipo_anchored = 0usize;
    for row in rows {
        let Some(&list_date) = stock_list_dates.get(&row.security_id) else {
            continue;
        };
        let Some(ownership_type) = normalize_tushare_ent_type(&row.act_ent_type)? else {
            blank_skipped += 1;
            let _ = audit.record(AuditEvent::SpecialRuleApplied {
                entity: "security_ownership".into(),
                key: format!("{}:{snapshot_date}", row.security_id),
                rule: "blank_act_ent_type_preserved".into(),
                detail: "blank or null Tushare act_ent_type does not overwrite existing PIT state"
                    .into(),
            });
            continue;
        };
        let controller_name = if ownership_type == OwnershipType::NoController {
            String::new()
        } else if row.act_name.is_empty() {
            let _ = audit.record(AuditEvent::SpecialRuleApplied {
                entity: "security_ownership".into(),
                key: format!("{}:{snapshot_date}", row.security_id),
                rule: "blank_act_name_fallback".into(),
                detail: "non-empty act_ent_type had blank act_name; stored as 未披露".into(),
            });
            "未披露".to_owned()
        } else {
            row.act_name
        };

        let intervals = by_stock.entry(row.security_id).or_default();
        if let Some(last) = intervals.last_mut() {
            if last.in_date >= snapshot_date {
                continue;
            }
            if last.out_date.is_none()
                && (last.ownership_type != ownership_type
                    || last.controller_name != controller_name)
            {
                last.out_date = Some(snapshot_date);
                intervals.push(SecurityOwnership {
                    security_id: row.security_id,
                    in_date: snapshot_date,
                    out_date: None,
                    ownership_type,
                    controller_name,
                });
            }
        } else {
            let lag_days = snapshot_date.days_since_epoch() - list_date.days_since_epoch();
            let in_date = if (0..=IPO_ANCHOR_MAX_LAG_DAYS).contains(&lag_days) {
                let anchored = list_date.max(start_floor);
                ipo_anchored += 1;
                let _ = audit.record(AuditEvent::SpecialRuleApplied {
                    entity: "security_ownership".into(),
                    key: format!("{}:{snapshot_date}", row.security_id),
                    rule: "ipo_list_date_anchored".into(),
                    detail: format!(
                        "anchored new IPO from snapshot {snapshot_date} to {anchored} (lag={lag_days}d)"
                    ),
                });
                anchored
            } else {
                snapshot_date
            };
            intervals.push(SecurityOwnership {
                security_id: row.security_id,
                in_date,
                out_date: None,
                ownership_type,
                controller_name,
            });
        }
    }
    Ok((blank_skipped, ipo_anchored))
}

/// Pure offline deterministic builder merging baseline, incremental Tushare snapshots, and overrides.
pub fn build_security_ownership(
    store: &DataStore,
    securities: &[SecurityInfo],
    baseline_path: Option<&Path>,
    patch_dir: Option<&Path>,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<(Vec<SecurityOwnership>, OwnershipBuildReport), IngestError> {
    let stock_list_dates: HashMap<SecurityId, TradeDate> = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .map(|s| (s.security_id, s.list_date))
        .collect();
    let start_floor = TradeDate::from_ymd(
        SECURITY_OWNERSHIP_START_DATE.0,
        SECURITY_OWNERSHIP_START_DATE.1,
        SECURITY_OWNERSHIP_START_DATE.2,
    )?;
    let (baseline_rows, baseline_cutoff) = load_baseline(baseline_path)?;
    let mut by_stock: BTreeMap<SecurityId, Vec<SecurityOwnership>> = BTreeMap::new();
    for row in baseline_rows {
        if stock_list_dates.contains_key(&row.security_id) && row.in_date <= cutoff {
            by_stock.entry(row.security_id).or_default().push(row);
        }
    }
    let baseline_count: usize = by_stock.values().map(Vec::len).sum();

    let cache = RawCache::new(store.raw_dir());
    let snapshot_dates = discover_snapshot_dates(&cache, baseline_cutoff, cutoff)?;
    let mut blank_skipped = 0usize;
    let mut ipo_anchored = 0usize;
    for date in &snapshot_dates {
        let rows = read_snapshot_rows(&cache, *date)?;
        let (blanks, anchored) = apply_snapshot(
            &mut by_stock,
            &stock_list_dates,
            start_floor,
            *date,
            rows,
            audit,
        )?;
        blank_skipped += blanks;
        ipo_anchored += anchored;
    }

    let mut overrides_applied = 0usize;
    if let Some(overrides_path) = resolve_overrides_path(store, patch_dir) {
        for (security_id, mut replacement) in load_overrides(&overrides_path)? {
            if !stock_list_dates.contains_key(&security_id) {
                continue;
            }
            replacement.retain(|r| r.in_date <= cutoff);
            if replacement.is_empty() {
                continue;
            }
            overrides_applied += replacement.len();
            let last_override_in = replacement.last().expect("non-empty").in_date;
            let last_override_open = replacement.last().expect("non-empty").out_date.is_none();
            let mut merged = replacement;
            if let Some(existing) = by_stock.remove(&security_id) {
                for row in existing {
                    if row.in_date > last_override_in {
                        if last_override_open
                            && let Some(prev) = merged.last_mut()
                            && prev.out_date.is_none()
                        {
                            prev.out_date = Some(row.in_date);
                        }
                        merged.push(row);
                    }
                }
            }
            by_stock.insert(security_id, merged);
        }
    }

    let mut output = Vec::new();
    for (_, mut intervals) in by_stock {
        intervals.retain(|r| r.in_date <= cutoff);
        intervals.sort_by_key(|r| r.in_date);
        for row in &mut intervals {
            if row.out_date.is_some_and(|d| d > cutoff) {
                row.out_date = None;
            }
        }
        output.extend(intervals);
    }
    validate_security_ownership_against_refs(&output, securities, Some(cutoff))?;

    let report = OwnershipBuildReport {
        baseline_rows: baseline_count,
        snapshots_applied: snapshot_dates.len(),
        ipo_anchored,
        overrides_applied,
        blank_skipped,
        output_rows: output.len(),
    };
    Ok((output, report))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tushare::{TransportError, TushareResponse, TushareTransport};
    use qsuite_core::{Board, TradingCalendar};
    use qsuite_store::write_security_ownership_parquet;
    use std::collections::VecDeque;

    struct MockTransport(VecDeque<Value>);
    impl TushareTransport for MockTransport {
        fn post(&mut self, _req: &Value) -> Result<TushareResponse, TransportError> {
            let body = self.0.pop_front().expect("unexpected Tushare request");
            Ok(TushareResponse {
                status: 200,
                body: serde_json::to_vec(&body).unwrap(),
            })
        }
    }

    fn stock(code: &str) -> SecurityInfo {
        let id = SecurityId::parse(code).unwrap();
        SecurityInfo::stock(id, Board::Main, code, "1996-11-18".parse().unwrap(), None).unwrap()
    }

    fn etf(code: &str) -> SecurityInfo {
        let id = SecurityId::parse(code).unwrap();
        SecurityInfo::etf(
            id,
            code,
            "2012-05-28".parse().unwrap(),
            None,
            qsuite_core::SettlementCycle::TPlus1,
        )
        .unwrap()
    }

    fn page(items: Value) -> Value {
        json!({
            "code": 0,
            "msg": "",
            "data": {
                "fields": ["ts_code", "list_status", "list_date", "delist_date", "act_name", "act_ent_type"],
                "items": items,
                "has_more": false
            }
        })
    }

    #[test]
    fn normalize_ent_type_handles_all_categories_blanks_and_unknowns() {
        assert_eq!(normalize_tushare_ent_type("").unwrap(), None);
        assert_eq!(normalize_tushare_ent_type("  ").unwrap(), None);
        assert_eq!(
            normalize_tushare_ent_type("国务院国资委").unwrap(),
            Some(OwnershipType::CentralSoe)
        );
        assert_eq!(
            normalize_tushare_ent_type("地方国有企业").unwrap(),
            Some(OwnershipType::LocalSoe)
        );
        assert_eq!(
            normalize_tushare_ent_type("民营企业").unwrap(),
            Some(OwnershipType::Private)
        );
        assert_eq!(
            normalize_tushare_ent_type("外资企业").unwrap(),
            Some(OwnershipType::Foreign)
        );
        assert_eq!(
            normalize_tushare_ent_type("无").unwrap(),
            Some(OwnershipType::NoController)
        );
        assert_eq!(
            normalize_tushare_ent_type("集体企业").unwrap(),
            Some(OwnershipType::Other)
        );
        assert!(normalize_tushare_ent_type("未知新枚举").is_err());
    }

    #[test]
    fn fetch_build_incremental_blank_debounce_override_and_cutoff_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path().join("market"));
        let securities = vec![stock("000651.SZ"), etf("510300.SH"), stock("600519.SH")];
        let cal = TradingCalendar::new(vec![
            qsuite_core::CALENDAR_START_DATE,
            "2010-01-04".parse().unwrap(),
            "2020-02-04".parse().unwrap(),
            "2026-01-05".parse().unwrap(),
            "2026-01-06".parse().unwrap(),
            "2026-01-07".parse().unwrap(),
        ])
        .unwrap();
        store.publish_trading_calendar(&cal).unwrap();
        store.publish_security_info(&securities).unwrap();

        // Write frozen baseline + meta (cutoff 2026-01-04).
        let base_dir = dir.path().join("baseline");
        fs::create_dir_all(&base_dir).unwrap();
        let base_path = base_dir.join("baseline.parquet");
        let base_rows = vec![
            SecurityOwnership {
                security_id: SecurityId::parse("000651.SZ").unwrap(),
                in_date: "2010-01-04".parse().unwrap(),
                out_date: Some("2020-02-04".parse().unwrap()),
                ownership_type: OwnershipType::LocalSoe,
                controller_name: "珠海市国资委".into(),
            },
            SecurityOwnership {
                security_id: SecurityId::parse("000651.SZ").unwrap(),
                in_date: "2020-02-04".parse().unwrap(),
                out_date: None,
                ownership_type: OwnershipType::NoController,
                controller_name: String::new(),
            },
            SecurityOwnership {
                security_id: SecurityId::parse("600519.SH").unwrap(),
                in_date: "2010-01-04".parse().unwrap(),
                out_date: None,
                ownership_type: OwnershipType::LocalSoe,
                controller_name: "贵州省国资委".into(),
            },
        ];
        write_security_ownership_parquet(&base_path, &base_rows).unwrap();
        fs::write(
            base_dir.join("baseline.meta.json"),
            r#"{"baseline_cutoff_date":"2026-01-04"}"#,
        )
        .unwrap();

        // Fetch 2026-01-05 (000651 blank -> must NOT overwrite; 600519 unchanged; 510300 ignored; BJ ignored)
        // and 2026-01-06 (600519 switches to CentralSoe).
        let cache = RawCache::new(store.raw_dir());
        let responses = VecDeque::from(vec![
            page(json!([
                ["000651.SZ", "L", "19961118", null, "", ""],
                [
                    "600519.SH",
                    "L",
                    "20010827",
                    null,
                    "贵州省国资委",
                    "地方国有企业"
                ],
                ["510300.SH", "L", "20120528", null, "某机构", "其他"],
                ["830001.BJ", "L", "20200101", null, "某人", "民营企业"]
            ])),
            page(json!([])),
            page(json!([])),
            page(json!([
                ["000651.SZ", "L", "19961118", null, "", "无"],
                [
                    "600519.SH",
                    "L",
                    "20010827",
                    null,
                    "国务院国资委",
                    "中央国有企业"
                ]
            ])),
            page(json!([])),
            page(json!([])),
        ]);
        let mut client =
            TushareClient::with_transport("tok".into(), 0, 5000, MockTransport(responses)).unwrap();
        let d5: TradeDate = "2026-01-05".parse().unwrap();
        let d6: TradeDate = "2026-01-06".parse().unwrap();
        let f1 = fetch_stock_basic_snapshot(&mut client, &cache, d5, false).unwrap();
        assert_eq!(f1.fetched_statuses, 3);
        let f1_skip = fetch_stock_basic_snapshot(&mut client, &cache, d5, false).unwrap();
        assert_eq!(f1_skip.skipped_statuses, 3);
        fetch_stock_basic_snapshot(&mut client, &cache, d6, false).unwrap();

        let mut audit = AuditLog::create(&store.logs_dir(), "ownership_test").unwrap();
        let (rows, report) =
            build_security_ownership(&store, &securities, Some(&base_path), None, d6, &mut audit)
                .unwrap();
        assert_eq!(report.snapshots_applied, 2);
        assert_eq!(report.blank_skipped, 1);
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[2].out_date, Some(d6));
        assert_eq!(rows[3].ownership_type, OwnershipType::CentralSoe);
        assert_eq!(rows[3].in_date, d6);

        // Historical --until truncation on 2026-01-05 hides the 2026-01-06 transition.
        let (rows_d5, _) =
            build_security_ownership(&store, &securities, Some(&base_path), None, d5, &mut audit)
                .unwrap();
        assert_eq!(rows_d5.len(), 3);
        assert_eq!(rows_d5[2].out_date, None);

        // Override CSV replaces 600519 initial record while keeping newer 2026-01-06 snapshot.
        let patch_dir = dir.path().join("patches");
        fs::create_dir_all(&patch_dir).unwrap();
        fs::write(
            patch_dir.join(OWNERSHIP_OVERRIDES_FILE),
            "security_id,in_date,out_date,ownership_type,controller_name\n\
             600519.SH,2010-01-04,,local_soe,\"贵州省人民政府国有资产监督管理委员会\"\n",
        )
        .unwrap();
        let (rows_ov, ov_report) = build_security_ownership(
            &store,
            &securities,
            Some(&base_path),
            Some(&patch_dir),
            d6,
            &mut audit,
        )
        .unwrap();
        assert_eq!(ov_report.overrides_applied, 1);
        let moutai: Vec<_> = rows_ov
            .iter()
            .filter(|r| r.security_id == SecurityId::parse("600519.SH").unwrap())
            .collect();
        assert_eq!(moutai.len(), 2);
        assert_eq!(
            moutai[0].controller_name,
            "贵州省人民政府国有资产监督管理委员会"
        );
        assert_eq!(moutai[0].out_date, Some(d6));
        assert_eq!(moutai[1].ownership_type, OwnershipType::CentralSoe);

        // Baseline without sidecar meta falls back to max in_date; blank act_name becomes 未披露;
        // invalid CSV row count errors loudly.
        let no_meta_dir = dir.path().join("no_meta");
        fs::create_dir_all(&no_meta_dir).unwrap();
        let no_meta_base = no_meta_dir.join("baseline.parquet");
        write_security_ownership_parquet(&no_meta_base, &base_rows).unwrap();
        let (rows_nm, nm_rep) = build_security_ownership(
            &store,
            &securities,
            Some(&no_meta_base),
            None,
            d6,
            &mut audit,
        )
        .unwrap();
        assert_eq!(nm_rep.baseline_rows, 3);
        assert_eq!(rows_nm.len(), 4);

        let bad_patch = dir.path().join("bad_patches");
        fs::create_dir_all(&bad_patch).unwrap();
        fs::write(bad_patch.join(OWNERSHIP_OVERRIDES_FILE), "too,few,cols\n").unwrap();
        assert!(
            build_security_ownership(
                &store,
                &securities,
                Some(&base_path),
                Some(&bad_patch),
                d6,
                &mut audit,
            )
            .is_err()
        );
        assert_eq!(parse_csv_line("a,\"b\"\"c\",d"), vec!["a", "b\"c", "d"]);
        assert_eq!(cell_str(&[json!(42)], Some(0)), "42");
        assert_eq!(cell_str(&[], Some(0)), "");

        // No baseline + blank act_name fallback path.
        let blank_name_dir = dir.path().join("blank_name");
        let bn_store = DataStore::new(&blank_name_dir);
        let bn_cache = RawCache::new(bn_store.raw_dir());
        let bn_res = VecDeque::from(vec![
            page(json!([[
                "000651.SZ",
                "L",
                "19961118",
                null,
                "",
                "民营企业"
            ]])),
            page(json!([])),
            page(json!([])),
        ]);
        let mut bn_client =
            TushareClient::with_transport("tok".into(), 0, 5000, MockTransport(bn_res)).unwrap();
        fetch_stock_basic_snapshot(&mut bn_client, &bn_cache, d5, false).unwrap();
        let (bn_rows, _) =
            build_security_ownership(&bn_store, &securities, None, None, d5, &mut audit).unwrap();
        assert_eq!(bn_rows.len(), 1);
        assert_eq!(bn_rows[0].controller_name, "未披露");
    }

    #[test]
    fn ipo_first_snapshot_anchors_within_365d_and_guards_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path().join("market"));
        let mk = |code: &str, ld: &str| {
            SecurityInfo::stock(
                SecurityId::parse(code).unwrap(),
                Board::Main,
                code,
                ld.parse().unwrap(),
                None,
            )
            .unwrap()
        };
        let securities = vec![
            mk("605901.SH", "2026-06-15"), // IPO lag 193d -> anchor to 2026-06-15
            mk("605902.SH", "2025-12-25"), // exact 365d -> anchor to 2025-12-25
            mk("605903.SH", "2025-12-24"), // 366d -> keep snapshot_date 2026-12-25
            mk("605904.SH", "2009-10-01"), // pre-2010 IPO snapshot 2010-02-01 -> clamp 2010-01-04
        ];
        let cache = RawCache::new(store.raw_dir());
        let responses = VecDeque::from(vec![
            // 2010-02-01 snapshot for pre-2010 IPO clamping check.
            page(json!([[
                "605904.SH",
                "L",
                "20091001",
                null,
                "张三",
                "民营企业"
            ]])),
            page(json!([])),
            page(json!([])),
            // 2026-06-15 day-1 blank snapshot for 605901.SH.
            page(json!([["605901.SH", "L", "20260615", null, "", ""]])),
            page(json!([])),
            page(json!([])),
            // 2026-12-25 populated snapshot.
            page(json!([
                ["605901.SH", "L", "20260615", null, "李四", "民营企业"],
                [
                    "605902.SH",
                    "L",
                    "20251225",
                    null,
                    "国务院国资委",
                    "中央国有企业"
                ],
                [
                    "605903.SH",
                    "L",
                    "20251224",
                    null,
                    "上海市国资委",
                    "地方国有企业"
                ]
            ])),
            page(json!([])),
            page(json!([])),
            // 2026-12-28 subsequent transition for 605901.SH.
            page(json!([[
                "605901.SH",
                "L",
                "20260615",
                null,
                "北京市国资委",
                "地方国有企业"
            ]])),
            page(json!([])),
            page(json!([])),
        ]);
        let mut client =
            TushareClient::with_transport("tok".into(), 0, 5000, MockTransport(responses)).unwrap();
        let d_2010: TradeDate = "2010-02-01".parse().unwrap();
        let d_ipo: TradeDate = "2026-06-15".parse().unwrap();
        let d_pop: TradeDate = "2026-12-25".parse().unwrap();
        let d_chg: TradeDate = "2026-12-28".parse().unwrap();
        for d in [d_2010, d_ipo, d_pop, d_chg] {
            fetch_stock_basic_snapshot(&mut client, &cache, d, false).unwrap();
        }
        let mut audit = AuditLog::create(&store.logs_dir(), "ipo_anchor_test").unwrap();

        // --until 2026-06-20 must NOT see 2026-12-25 populated snapshot.
        let (early, early_rep) = build_security_ownership(
            &store,
            &securities,
            None,
            None,
            "2026-06-20".parse().unwrap(),
            &mut audit,
        )
        .unwrap();
        assert_eq!(early.len(), 1); // only 605904.SH
        assert_eq!(early[0].in_date, "2010-01-04".parse().unwrap());
        assert_eq!(early_rep.blank_skipped, 1);
        assert_eq!(early_rep.ipo_anchored, 1);

        let (rows, rep) =
            build_security_ownership(&store, &securities, None, None, d_chg, &mut audit).unwrap();
        assert_eq!(rep.blank_skipped, 1);
        assert_eq!(rep.ipo_anchored, 3); // 605904, 605901, 605902 (NOT 605903 lag=366d)
        let by_id = |code: &str| -> Vec<&SecurityOwnership> {
            let id = SecurityId::parse(code).unwrap();
            rows.iter().filter(|r| r.security_id == id).collect()
        };
        let s1 = by_id("605901.SH");
        assert_eq!(s1.len(), 2);
        assert_eq!(s1[0].in_date, d_ipo);
        assert_eq!(s1[0].out_date, Some(d_chg));
        assert_eq!(s1[1].in_date, d_chg);
        assert_eq!(s1[1].ownership_type, OwnershipType::LocalSoe);

        let s2 = by_id("605902.SH");
        assert_eq!(s2[0].in_date, "2025-12-25".parse().unwrap());

        let s3 = by_id("605903.SH");
        assert_eq!(s3[0].in_date, d_pop);

        let s4 = by_id("605904.SH");
        assert_eq!(s4[0].in_date, "2010-01-04".parse().unwrap());
    }
}
