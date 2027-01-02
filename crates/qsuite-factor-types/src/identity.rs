use crate::combine::{CombineModelKind, FeaturePreprocess, Sampling};
use crate::gru::GruTrainConfig;
use qsuite_core::{MarketDomain, TradeDate};
pub use qsuite_factor::FieldGroup;
use qsuite_factor::{AssetScope, ExprEquivalence};
use serde::{Deserialize, Serialize};
use std::borrow::Borrow;
use std::fmt;
use std::str::FromStr;

/// Typed wrapper for a fingerprint configuration + snapshot alignment hash.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FingerprintConfigHash(String);

impl FingerprintConfigHash {
    pub fn new(raw: impl Into<String>) -> Result<Self, String> {
        let value = raw.into();
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err("FingerprintConfigHash must not be empty".to_owned());
        }
        if trimmed.bytes().any(|b| b.is_ascii_whitespace()) {
            return Err("FingerprintConfigHash must not contain whitespace".to_owned());
        }
        Ok(Self(trimmed.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_inner(self) -> String {
        self.0
    }
}

impl fmt::Display for FingerprintConfigHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for FingerprintConfigHash {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for FingerprintConfigHash {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl FromStr for FingerprintConfigHash {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

/// Typed wrapper for a 64-character lowercase hexadecimal CAS blob SHA-256 digest.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BlobSha256(String);

impl BlobSha256 {
    pub fn new(raw: impl Into<String>) -> Result<Self, String> {
        let value = raw.into();
        if value.len() != 64
            || !value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(format!(
                "BlobSha256 must be 64 lowercase hex chars, got '{value}'"
            ));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_inner(self) -> String {
        self.0
    }
}

impl fmt::Display for BlobSha256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for BlobSha256 {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for BlobSha256 {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl FromStr for BlobSha256 {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

/// Directed expression equivalence hit in the global factor registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExprMatch {
    pub factor_id: i64,
    pub equivalence: ExprEquivalence,
}

/// Automated mining engine source allowed to write into a `MiningArena`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MinedFactorSource {
    Llm,
    Gp,
    Gru,
}

impl MinedFactorSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Llm => "llm",
            Self::Gp => "gp",
            Self::Gru => "gru",
        }
    }
}

impl fmt::Display for MinedFactorSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for MinedFactorSource {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "llm" => Ok(Self::Llm),
            "gp" => Ok(Self::Gp),
            "gru" => Ok(Self::Gru),
            other => Err(format!("invalid MinedFactorSource: {other}")),
        }
    }
}

/// Duplicate handling strategy when creating a global factor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DuplicatePolicy {
    RejectExisting,
    ReuseOriented,
    ReuseOrientedKeepWatermark,
}

/// Engine-agnostic rejection reason recorded in `mining_arena_rejections`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArenaRejectReason {
    Pathological,
    Deadwood,
    QualityFailed,
    TooCorrelated,
}

impl ArenaRejectReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pathological => "pathological",
            Self::Deadwood => "deadwood",
            Self::QualityFailed => "quality_failed",
            Self::TooCorrelated => "too_correlated",
        }
    }
}

impl fmt::Display for ArenaRejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ArenaRejectReason {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pathological" => Ok(Self::Pathological),
            "deadwood" => Ok(Self::Deadwood),
            "quality_failed" => Ok(Self::QualityFailed),
            "too_correlated" => Ok(Self::TooCorrelated),
            other => Err(format!("invalid ArenaRejectReason: {other}")),
        }
    }
}

/// Closed date window used as a stable anchor for global factor curation fingerprints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CurationAnchorWindow {
    pub start_date: TradeDate,
    pub end_date: TradeDate,
}

impl CurationAnchorWindow {
    pub fn new(start_date: TradeDate, end_date: TradeDate) -> Result<Self, String> {
        if start_date > end_date {
            return Err(format!(
                "curation anchor start_date ({start_date}) must be <= end_date ({end_date})"
            ));
        }
        Ok(Self {
            start_date,
            end_date,
        })
    }
}

/// Configurable closed anchor windows per `(MarketDomain, AssetScope)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CurationAnchorConfig {
    pub cn_a_stock: CurationAnchorWindow,
    pub cn_a_etf: CurationAnchorWindow,
    pub crypto: CurationAnchorWindow,
}

impl Default for CurationAnchorConfig {
    fn default() -> Self {
        Self {
            cn_a_stock: CurationAnchorWindow {
                start_date: TradeDate::from_ymd(2021, 1, 4).expect("valid default date"),
                end_date: TradeDate::from_ymd(2024, 12, 31).expect("valid default date"),
            },
            cn_a_etf: CurationAnchorWindow {
                start_date: TradeDate::from_ymd(2021, 1, 4).expect("valid default date"),
                end_date: TradeDate::from_ymd(2024, 12, 31).expect("valid default date"),
            },
            crypto: CurationAnchorWindow {
                start_date: TradeDate::from_ymd(2022, 1, 1).expect("valid default date"),
                end_date: TradeDate::from_ymd(2024, 12, 31).expect("valid default date"),
            },
        }
    }
}

impl CurationAnchorConfig {
    pub fn validate(&self) -> Result<(), String> {
        CurationAnchorWindow::new(self.cn_a_stock.start_date, self.cn_a_stock.end_date)?;
        CurationAnchorWindow::new(self.cn_a_etf.start_date, self.cn_a_etf.end_date)?;
        CurationAnchorWindow::new(self.crypto.start_date, self.crypto.end_date)?;
        Ok(())
    }

    pub fn window_for(
        &self,
        market: MarketDomain,
        asset_scope: AssetScope,
    ) -> Option<CurationAnchorWindow> {
        match (market, asset_scope) {
            (MarketDomain::Crypto, _) => Some(self.crypto),
            (MarketDomain::CnA, AssetScope::EtfOnly) => Some(self.cn_a_etf),
            (MarketDomain::CnA, AssetScope::StockOnly | AssetScope::Universal) => {
                Some(self.cn_a_stock)
            }
        }
    }
}

/// Resolved anchor window and optional fingerprint configuration hash recorded per curation run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurationAnchorRunEntry {
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fp_config_hash: Option<String>,
}

impl CurationAnchorRunEntry {
    pub fn range(&self) -> String {
        format!("{}..{}", self.start_date, self.end_date)
    }
}

/// Per-axis resolved anchor windows persisted in `factor_curation_runs.anchor_config_json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurationRunAnchorConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stock: Option<CurationAnchorRunEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etf: Option<CurationAnchorRunEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypto: Option<CurationAnchorRunEntry>,
}

impl CurationRunAnchorConfig {
    pub fn primary_range(&self) -> Option<String> {
        self.stock
            .as_ref()
            .or(self.crypto.as_ref())
            .or(self.etf.as_ref())
            .map(CurationAnchorRunEntry::range)
    }
}

/// Extra factor input metadata carried inside a pure-SQLite `FactorSourceSpec`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactorSourceExtraInput {
    pub id: Option<i64>,
    pub name: String,
    pub expr_toml: String,
}

/// Pure SQLite factor source specification with CAS `BlobSha256` pointer (zero disk I/O).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FactorSourceSpec {
    Expr {
        factor_id: i64,
        expr_toml: String,
    },
    Combine {
        factor_id: i64,
        model_kind: CombineModelKind,
        preprocess: FeaturePreprocess,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        feature_neutralize: Option<crate::combine::FeatureNeutralizeConfig>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sampling: Option<Sampling>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal_ema_halflife: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        post_neutralize: Option<crate::combine::PostNeutralizeConfig>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        winsor_clip_sigma: Option<f64>,
        train_universe: crate::eval::UniverseSpec,
        train_benchmark: qsuite_core::SecurityId,
        train_min_list_days: i32,
        input_exprs: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        extra_exprs: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ts_norm_window: Option<usize>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        ts_zscore_col_indices: Vec<usize>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        leg_sources: Vec<FactorSourceSpec>,
        model_blob_sha256: BlobSha256,
    },
    Gru {
        factor_id: i64,
        spec_hash: String,
        train_universe: crate::eval::UniverseSpec,
        train_benchmark: qsuite_core::SecurityId,
        train_min_list_days: i32,
        gru_config: GruTrainConfig,
        extra_factors: Vec<FactorSourceExtraInput>,
        model_blob_sha256: BlobSha256,
    },
}

/// Pure SQLite factor fingerprint metadata row pointing to a CAS zlib blob (zero disk I/O).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FingerprintRecord {
    pub factor_id: i64,
    pub fp_config_hash: FingerprintConfigHash,
    pub data_latest_date: TradeDate,
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub universe: String,
    pub neutralize: crate::eval::NeutralizeMode,
    pub sample_days: usize,
    pub security_count: usize,
    pub coverage_ratio: f64,
    pub blob_sha256: BlobSha256,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_config_hash_validation_and_serde() {
        let h = FingerprintConfigHash::new("  fp_v2:abc123  ").unwrap();
        assert_eq!(h.as_str(), "fp_v2:abc123");
        assert_eq!(h.to_string(), "fp_v2:abc123");
        assert_eq!(Borrow::<str>::borrow(&h), "fp_v2:abc123");
        assert_eq!(h.as_ref(), "fp_v2:abc123");
        let json = serde_json::to_string(&h).unwrap();
        assert_eq!(json, "\"fp_v2:abc123\"");
        assert_eq!(
            serde_json::from_str::<FingerprintConfigHash>(&json).unwrap(),
            h
        );
        assert_eq!(
            "deadbeef"
                .parse::<FingerprintConfigHash>()
                .unwrap()
                .into_inner(),
            "deadbeef"
        );

        assert!(FingerprintConfigHash::new("").is_err());
        assert!(FingerprintConfigHash::new("   ").is_err());
        assert!(FingerprintConfigHash::new("has space").is_err());
        assert!(FingerprintConfigHash::new("has\ttab").is_err());
    }

    #[test]
    fn blob_sha256_validation_and_serde() {
        let valid = "a".repeat(64);
        let digest = BlobSha256::new(valid.clone()).unwrap();
        assert_eq!(digest.as_str(), valid);
        assert_eq!(digest.to_string(), valid);
        assert_eq!(Borrow::<str>::borrow(&digest), valid.as_str());
        assert_eq!(digest.as_ref(), valid.as_str());
        let json = serde_json::to_string(&digest).unwrap();
        assert_eq!(serde_json::from_str::<BlobSha256>(&json).unwrap(), digest);
        assert_eq!(valid.parse::<BlobSha256>().unwrap().into_inner(), valid);

        assert!(BlobSha256::new("abc").is_err());
        assert!(BlobSha256::new("A".repeat(64)).is_err());
        assert!(BlobSha256::new("g".repeat(64)).is_err());
        assert!(BlobSha256::new("0".repeat(63)).is_err());
    }

    #[test]
    fn expr_match_and_enums_serde_and_parse() {
        let m = ExprMatch {
            factor_id: 42,
            equivalence: ExprEquivalence::OrientedAlgebraic,
        };
        let json = serde_json::to_string(&m).unwrap();
        assert_eq!(serde_json::from_str::<ExprMatch>(&json).unwrap(), m);

        for (v, s) in [
            (MinedFactorSource::Llm, "llm"),
            (MinedFactorSource::Gp, "gp"),
            (MinedFactorSource::Gru, "gru"),
        ] {
            assert_eq!(v.as_str(), s);
            assert_eq!(v.to_string(), s);
            assert_eq!(s.parse::<MinedFactorSource>().unwrap(), v);
            assert_eq!(
                serde_json::from_str::<MinedFactorSource>(&serde_json::to_string(&v).unwrap())
                    .unwrap(),
                v
            );
        }
        assert!("manual".parse::<MinedFactorSource>().is_err());

        for p in [
            DuplicatePolicy::RejectExisting,
            DuplicatePolicy::ReuseOriented,
            DuplicatePolicy::ReuseOrientedKeepWatermark,
        ] {
            assert_eq!(
                serde_json::from_str::<DuplicatePolicy>(&serde_json::to_string(&p).unwrap())
                    .unwrap(),
                p
            );
        }

        for (r, s) in [
            (ArenaRejectReason::Pathological, "pathological"),
            (ArenaRejectReason::Deadwood, "deadwood"),
            (ArenaRejectReason::QualityFailed, "quality_failed"),
            (ArenaRejectReason::TooCorrelated, "too_correlated"),
        ] {
            assert_eq!(r.as_str(), s);
            assert_eq!(r.to_string(), s);
            assert_eq!(s.parse::<ArenaRejectReason>().unwrap(), r);
            assert_eq!(
                serde_json::from_str::<ArenaRejectReason>(&serde_json::to_string(&r).unwrap())
                    .unwrap(),
                r
            );
        }
        assert!("unknown".parse::<ArenaRejectReason>().is_err());
    }

    #[test]
    fn curation_anchor_window_and_config_routing() {
        let d1 = TradeDate::from_ymd(2021, 1, 4).unwrap();
        let d2 = TradeDate::from_ymd(2024, 12, 31).unwrap();
        assert!(CurationAnchorWindow::new(d1, d2).is_ok());
        assert!(CurationAnchorWindow::new(d1, d1).is_ok());
        assert!(CurationAnchorWindow::new(d2, d1).is_err());

        let mut cfg = CurationAnchorConfig::default();
        assert!(cfg.validate().is_ok());
        let json = serde_json::to_string(&cfg).unwrap();
        assert_eq!(
            serde_json::from_str::<CurationAnchorConfig>(&json).unwrap(),
            cfg
        );

        assert_eq!(
            cfg.window_for(MarketDomain::CnA, AssetScope::StockOnly),
            Some(cfg.cn_a_stock)
        );
        assert_eq!(
            cfg.window_for(MarketDomain::CnA, AssetScope::Universal),
            Some(cfg.cn_a_stock)
        );
        assert_eq!(
            cfg.window_for(MarketDomain::CnA, AssetScope::EtfOnly),
            Some(cfg.cn_a_etf)
        );
        assert_eq!(
            cfg.window_for(MarketDomain::Crypto, AssetScope::Universal),
            Some(cfg.crypto)
        );

        cfg.crypto = CurationAnchorWindow {
            start_date: d2,
            end_date: d1,
        };
        assert!(cfg.validate().is_err());

        let stock_entry = CurationAnchorRunEntry {
            start_date: d1,
            end_date: d2,
            fp_config_hash: Some("h_stock".into()),
        };
        let etf_entry = CurationAnchorRunEntry {
            start_date: d1,
            end_date: d2,
            fp_config_hash: None,
        };
        let crypto_entry = CurationAnchorRunEntry {
            start_date: TradeDate::from_ymd(2022, 1, 1).unwrap(),
            end_date: d2,
            fp_config_hash: None,
        };
        assert_eq!(stock_entry.range(), "2021-01-04..2024-12-31");
        let empty = CurationRunAnchorConfig::default();
        assert_eq!(empty.primary_range(), None);
        let only_etf = CurationRunAnchorConfig {
            etf: Some(etf_entry.clone()),
            ..Default::default()
        };
        assert_eq!(
            only_etf.primary_range().as_deref(),
            Some("2021-01-04..2024-12-31")
        );
        let crypto_and_etf = CurationRunAnchorConfig {
            etf: Some(etf_entry),
            crypto: Some(crypto_entry.clone()),
            ..Default::default()
        };
        assert_eq!(
            crypto_and_etf.primary_range().as_deref(),
            Some("2022-01-01..2024-12-31")
        );
        let all_three = CurationRunAnchorConfig {
            stock: Some(stock_entry),
            etf: None,
            crypto: Some(crypto_entry),
        };
        assert_eq!(
            all_three.primary_range().as_deref(),
            Some("2021-01-04..2024-12-31")
        );
    }
}
