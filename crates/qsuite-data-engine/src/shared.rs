use super::*;
use qsuite_core::{
    IndexConstituent, RiskStatus, SecurityInfo, SecurityType, TradeStatus, TradingCalendar,
};
use qsuite_factor::{BoolVal, BuiltinField, Dataset};
use qsuite_store::Manifest;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Mutex, RwLock, Weak},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TimePartition {
    Year(i32),
    YearMonth(i32, u8),
    TradeDate(TradeDate),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum AssetAxis {
    Stock,
    Etf,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ManifestId(String);
impl ManifestId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BlockKey {
    pub manifest_id: ManifestId,
    pub asset_axis: AssetAxis,
    pub partition: TimePartition,
    pub field: BuiltinField,
    pub benchmark: Option<SecurityId>,
}
pub(super) type BaseKey = (ManifestId, AssetAxis, TimePartition);
pub(super) fn series(field: BuiltinField) -> bool {
    use BuiltinField::*;
    matches!(field, BenchOpen | BenchClose | BenchAmount)
}
impl BlockKey {
    pub(super) fn new(base: &BaseKey, field: BuiltinField, benchmark: SecurityId) -> Self {
        Self {
            manifest_id: base.0.clone(),
            asset_axis: base.1,
            partition: base.2,
            field,
            benchmark: series(field).then_some(benchmark),
        }
    }
}
#[derive(Debug)]
pub enum FieldBlock {
    Numeric(Arc<[f64]>),
    Boolean(Arc<[BoolVal]>),
    Series(Arc<[f64]>),
}
#[derive(Debug)]
pub struct PartitionBase {
    pub adj_factor: Arc<[f64]>,
    pub trade_status: Arc<[Option<TradeStatus>]>,
    pub risk_status: Arc<[Option<RiskStatus>]>,
    pub sector_group: Arc<[u16]>,
    pub industry_group: Arc<[u16]>,
    pub subindustry_group: Arc<[u16]>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DatasetKey {
    DailyBarBase,
    DailyBarField,
    IndexDailyBar,
    ShareCapitalCap,
    Tushare(Dataset),
}
impl DatasetKey {
    pub(super) fn of(f: BuiltinField) -> Self {
        if let Some(ds) = f.dataset() {
            Self::Tushare(ds)
        } else if series(f) {
            Self::IndexDailyBar
        } else if matches!(f, BuiltinField::Cap | BuiltinField::CircCap) {
            Self::ShareCapitalCap
        } else {
            Self::DailyBarField
        }
    }
    pub(super) fn batch(self) -> bool {
        use Dataset::*;
        matches!(
            self,
            Self::IndexDailyBar
                | Self::Tushare(
                    FinancialReport
                        | Forecast
                        | Express
                        | ShareFloat
                        | HolderTrade
                        | Repurchase
                        | HolderNumber
                        | PledgeStat
                )
        )
    }
}

pub(super) struct ManifestSnapshot {
    pub id: ManifestId,
    pub manifest: Manifest,
    pub calendar: TradingCalendar,
    pub all_securities: Vec<SecurityInfo>,
    stock_securities: Vec<SecurityInfo>,
    etf_securities: Vec<SecurityInfo>,
    pub metadata: panel::Metadata,
    pub constituents: Vec<IndexConstituent>,
}
impl ManifestSnapshot {
    pub fn securities(&self, axis: AssetAxis) -> &[SecurityInfo] {
        match axis {
            AssetAxis::Stock => &self.stock_securities,
            AssetAxis::Etf => &self.etf_securities,
        }
    }
    pub fn dates(&self, part: TimePartition) -> &[TradeDate] {
        let TimePartition::Year(y) = part else {
            unreachable!()
        };
        let d = self.calendar.dates();
        &d[d.partition_point(|t| t.year() < y)..d.partition_point(|t| t.year() <= y)]
    }
}
type FlightKey = (ManifestId, AssetAxis, DatasetKey, TimePartition);
#[derive(Default)]
pub(super) struct Flight {
    pub pending: Mutex<HashMap<Option<SecurityId>, FieldSet>>,
    pub result: Mutex<FlightResult>,
}
#[derive(Default)]
pub(super) struct FlightResult {
    pub blocks: Vec<Arc<FieldBlock>>,
    pub base: Option<Arc<PartitionBase>>,
}
pub struct SharedDataEngine {
    pub(super) store: DataStore,
    snapshot: RwLock<Option<Arc<ManifestSnapshot>>>,
    metadata_flight: Mutex<()>,
    pub(super) blocks: RwLock<HashMap<BlockKey, Weak<FieldBlock>>>,
    pub(super) bases: RwLock<HashMap<BaseKey, Weak<PartitionBase>>>,
    flights: Mutex<HashMap<FlightKey, Weak<Flight>>>,
}

impl SharedDataEngine {
    pub fn new(store: DataStore) -> Self {
        Self {
            store,
            snapshot: Default::default(),
            metadata_flight: Default::default(),
            blocks: Default::default(),
            bases: Default::default(),
            flights: Default::default(),
        }
    }
    pub fn new_session(self: &Arc<Self>) -> JobDataSession {
        JobDataSession {
            shared: self.clone(),
            active_blocks: Default::default(),
            active_bases: Default::default(),
            resident: None,
        }
    }
    fn bytes(&self) -> Result<(ManifestId, Vec<u8>), DataEngineError> {
        let bytes =
            std::fs::read(self.store.manifest_path()).map_err(qsuite_store::StoreError::from)?;
        Ok((ManifestId(format!("{:x}", Sha256::digest(&bytes))), bytes))
    }
    pub(super) fn ensure_current(&self, id: &ManifestId) -> Result<(), DataEngineError> {
        if self.bytes()?.0 != *id {
            return Err(DataEngineError::DataError(
                "manifest changed during prepare".into(),
            ));
        }
        Ok(())
    }
    pub(super) fn snapshot(&self) -> Result<Arc<ManifestSnapshot>, DataEngineError> {
        let (id, bytes) = self.bytes()?;
        let cached = || {
            self.snapshot
                .read()
                .unwrap()
                .as_ref()
                .filter(|s| s.id == id)
                .cloned()
        };
        if let Some(s) = cached() {
            return Ok(s);
        }
        let _guard = self.metadata_flight.lock().unwrap();
        if let Some(s) = cached() {
            return Ok(s);
        }
        let manifest: Manifest =
            serde_json::from_slice(&bytes).map_err(qsuite_store::StoreError::from)?;
        manifest.validate_header()?;
        let mut all_securities = self.store.read_security_info()?;
        all_securities.sort_by_key(|s| s.security_id);
        let axis = |ty| {
            all_securities
                .iter()
                .filter(|s| s.security_type == ty)
                .cloned()
                .collect()
        };
        let snapshot = Arc::new(ManifestSnapshot {
            calendar: self.store.read_trading_calendar()?,
            stock_securities: axis(SecurityType::Stock),
            etf_securities: axis(SecurityType::Etf),
            all_securities,
            metadata: panel::Metadata::read(&self.store)?,
            constituents: if manifest.tables.index_constituent.is_some() {
                self.store.read_index_constituent()?
            } else {
                vec![]
            },
            id,
            manifest,
        });
        self.ensure_current(&snapshot.id)?;
        let old = self.snapshot.write().unwrap().replace(snapshot.clone());
        drop(old);
        Ok(snapshot)
    }
    pub(super) fn flight(&self, key: &BaseKey, ds: DatasetKey) -> Arc<Flight> {
        let mut flights = self.flights.lock().unwrap();
        let slot = flights
            .entry((key.0.clone(), key.1, ds, key.2))
            .or_default();
        if let Some(f) = slot.upgrade() {
            return f;
        }
        let f = Arc::new(Flight::default());
        *slot = Arc::downgrade(&f);
        f
    }
    pub(super) fn prune(&self) {
        self.flights
            .lock()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
        self.blocks
            .write()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
        self.bases
            .write()
            .unwrap()
            .retain(|_, v| v.strong_count() != 0);
    }
}
