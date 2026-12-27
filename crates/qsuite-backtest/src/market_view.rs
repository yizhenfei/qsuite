use std::{
    cell::{OnceCell, RefCell},
    collections::BTreeMap,
    ops::Range,
    sync::Arc,
};

use qsuite_core as core;
use qsuite_core::{
    ADJ_FACTOR_SCALE, CorporateAction, DailyBar, FutureContract, FutureDailyBar, IndexConstituent,
    IndexDailyBar, PRICE_SCALE, SecurityId, SecurityIndustry, SecurityInfo, ShareCapital,
    TradeDate, TradingCalendar, to_scaled_i64,
};
use qsuite_store::{DataStore, StoreError};
use qsuite_strategy_sdk::{
    AdjustMode, BarIntervalView, BarView, Board, CryptoQuoteView, Currency, DATE_NONE, DateInt,
    Exchange, FeeType, FutureBarView, FutureInfoView, FutureProduct, HistoryBar, IndexBarView,
    IndustryView, Money, OwnershipType, Price, Qty, RiskStatus, SecurityFilter, SecurityInfoView,
    SecurityType, SettlementCycle, ShareCapitalView, Symbol, TradeStatus, TradingPhase,
};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};

use crate::{BacktestError, config::validate_dates, date_int, date_time_ms, symbol};

const UNIT_FACTOR: i64 = 10_i64.pow(ADJ_FACTOR_SCALE);
const FLAG_HAS_PRICE_LIMIT: u8 = 1 << 0;
const FLAG_RISK_MASK: u8 = 0b110;
const FLAG_RISK_SHIFT: u8 = 1;

fn pack_rule_flags(has_price_limit: bool, risk: core::RiskStatus) -> u8 {
    let risk_bits = match risk {
        core::RiskStatus::Normal => 0u8,
        core::RiskStatus::St => 1u8,
        core::RiskStatus::Delisting => 2u8,
    };
    u8::from(has_price_limit) | (risk_bits << FLAG_RISK_SHIFT)
}

fn unpack_has_price_limit(flags: u8) -> bool {
    flags & FLAG_HAS_PRICE_LIMIT != 0
}

fn unpack_core_risk_status(flags: u8) -> core::RiskStatus {
    match (flags & FLAG_RISK_MASK) >> FLAG_RISK_SHIFT {
        1 => core::RiskStatus::St,
        2 => core::RiskStatus::Delisting,
        _ => core::RiskStatus::Normal,
    }
}

fn unpack_sdk_risk_status(flags: u8) -> RiskStatus {
    match (flags & FLAG_RISK_MASK) >> FLAG_RISK_SHIFT {
        1 => RiskStatus::St,
        2 => RiskStatus::Delisting,
        _ => RiskStatus::Normal,
    }
}

struct SecurityBuilder {
    info: SecurityInfo,
    history: Vec<HistoryBar>,
    limit_up: Vec<i64>,
    limit_down: Vec<i64>,
    rule_flags: Vec<u8>,
    factors: Vec<(DateInt, i64)>,
    industry: Vec<SecurityIndustry>,
    ownership: Vec<(TradeDate, Option<TradeDate>, core::OwnershipType)>,
    capital: Vec<ShareCapital>,
}

impl SecurityBuilder {
    fn new(info: SecurityInfo) -> Self {
        Self {
            info,
            history: Vec::new(),
            limit_up: Vec::new(),
            limit_down: Vec::new(),
            rule_flags: Vec::new(),
            factors: Vec::new(),
            industry: Vec::new(),
            ownership: Vec::new(),
            capital: Vec::new(),
        }
    }

    fn push_daily(&mut self, row: &DailyBar) -> Result<(), core::CoreError> {
        self.history.push(history_bar(row)?);
        self.limit_up
            .push(to_scaled_i64(row.limit_up, PRICE_SCALE)?);
        self.limit_down
            .push(to_scaled_i64(row.limit_down, PRICE_SCALE)?);
        self.rule_flags
            .push(pack_rule_flags(row.has_price_limit, row.risk_status));
        Ok(())
    }

    fn row_on(&self, date: TradeDate) -> Option<usize> {
        self.history
            .binary_search_by_key(&date_int(date), |bar| bar.trade_date)
            .ok()
    }

    fn freeze(self) -> SecurityBase {
        SecurityBase {
            info: self.info,
            history: self.history.into_boxed_slice(),
            limit_up: self.limit_up.into_boxed_slice(),
            limit_down: self.limit_down.into_boxed_slice(),
            rule_flags: self.rule_flags.into_boxed_slice(),
            factors: self.factors.into_boxed_slice(),
            industry: self.industry.into_boxed_slice(),
            ownership: self.ownership.into_boxed_slice(),
            capital: self.capital.into_boxed_slice(),
        }
    }
}

struct SecurityBase {
    info: SecurityInfo,
    history: Box<[HistoryBar]>,
    limit_up: Box<[i64]>,
    limit_down: Box<[i64]>,
    rule_flags: Box<[u8]>,
    factors: Box<[(DateInt, i64)]>,
    industry: Box<[SecurityIndustry]>,
    ownership: Box<[(TradeDate, Option<TradeDate>, core::OwnershipType)]>,
    capital: Box<[ShareCapital]>,
}

impl SecurityBase {
    fn ownership_on(&self, date: TradeDate) -> Option<OwnershipType> {
        latest_on(&self.ownership, date, |row| row.0)
            .filter(|row| row.1.is_none_or(|out| date < out))
            .map(|row| sdk_ownership_type(row.2))
    }
    fn row_on(&self, date: TradeDate) -> Option<usize> {
        self.history
            .binary_search_by_key(&date_int(date), |bar| bar.trade_date)
            .ok()
    }

    fn factor_on(&self, date: TradeDate) -> i64 {
        let key = date_int(date);
        latest_on(&self.factors, key, |row| row.0).map_or(UNIT_FACTOR, |row| row.1)
    }

    fn daily_bar(&self, row: usize) -> DailyBar {
        let bar = self.history[row];
        let flags = self.rule_flags[row];
        DailyBar {
            security_id: self.info.security_id,
            trade_date: TradeDate::from_days_since_epoch(bar.trade_date.0)
                .expect("loaded trade_date is valid"),
            pre_close: Decimal::new(bar.pre_close.raw(), PRICE_SCALE),
            open: Decimal::new(bar.open.raw(), PRICE_SCALE),
            high: Decimal::new(bar.high.raw(), PRICE_SCALE),
            low: Decimal::new(bar.low.raw(), PRICE_SCALE),
            close: Decimal::new(bar.close.raw(), PRICE_SCALE),
            volume: bar.volume.raw(),
            amount: Decimal::new(bar.amount.raw(), PRICE_SCALE),
            trade_status: match bar.trade_status {
                TradeStatus::Trading => core::TradeStatus::Trading,
                TradeStatus::Suspended | TradeStatus::Halted => core::TradeStatus::Suspended,
            },
            risk_status: unpack_core_risk_status(flags),
            has_price_limit: unpack_has_price_limit(flags),
            limit_up: Decimal::new(self.limit_up[row], PRICE_SCALE),
            limit_down: Decimal::new(self.limit_down[row], PRICE_SCALE),
        }
    }

    fn heap_bytes(&self) -> usize {
        std::mem::size_of_val(&*self.history)
            + std::mem::size_of_val(&*self.limit_up)
            + std::mem::size_of_val(&*self.limit_down)
            + std::mem::size_of_val(&*self.rule_flags)
            + std::mem::size_of_val(&*self.factors)
            + std::mem::size_of_val(&*self.industry)
            + std::mem::size_of_val(&*self.ownership)
            + std::mem::size_of_val(&*self.capital)
    }
}

#[derive(Default)]
struct IndexBuilder {
    bars: Vec<IndexBarView>,
    members: Vec<IndexConstituent>,
}

impl IndexBuilder {
    fn freeze(self) -> IndexBase {
        IndexBase {
            bars: self.bars.into_boxed_slice(),
            members: self.members.into_boxed_slice(),
        }
    }
}

struct IndexBase {
    bars: Box<[IndexBarView]>,
    members: Box<[IndexConstituent]>,
}

impl IndexBase {
    fn heap_bytes(&self) -> usize {
        std::mem::size_of_val(&*self.bars) + std::mem::size_of_val(&*self.members)
    }
}

struct FutureBase {
    contract: FutureContract,
    bars: Box<[FutureDailyBar]>,
    views: Box<[FutureBarView]>,
}

impl FutureBase {
    fn row_on(&self, date: TradeDate) -> Option<usize> {
        self.bars
            .binary_search_by_key(&date, |bar| bar.trade_date)
            .ok()
    }

    fn heap_bytes(&self) -> usize {
        std::mem::size_of_val(&*self.bars) + std::mem::size_of_val(&*self.views)
    }
}

fn future_symbol(id: core::FutureContractId) -> Symbol {
    Symbol::parse(&id.to_string()).expect("valid FutureContractId symbol")
}

fn sdk_ownership_type(kind: core::OwnershipType) -> OwnershipType {
    match kind {
        core::OwnershipType::CentralSoe => OwnershipType::CentralSoe,
        core::OwnershipType::LocalSoe => OwnershipType::LocalSoe,
        core::OwnershipType::Private => OwnershipType::Private,
        core::OwnershipType::Foreign => OwnershipType::Foreign,
        core::OwnershipType::NoController => OwnershipType::NoController,
        core::OwnershipType::Other => OwnershipType::Other,
    }
}

fn sdk_future_product(p: core::FutureProduct) -> FutureProduct {
    match p {
        core::FutureProduct::If => FutureProduct::If,
        core::FutureProduct::Ih => FutureProduct::Ih,
        core::FutureProduct::Ic => FutureProduct::Ic,
        core::FutureProduct::Im => FutureProduct::Im,
        core::FutureProduct::Ts => FutureProduct::Ts,
        core::FutureProduct::Tf => FutureProduct::Tf,
        core::FutureProduct::T => FutureProduct::T,
        core::FutureProduct::Tl => FutureProduct::Tl,
    }
}

fn core_future_product(p: FutureProduct) -> core::FutureProduct {
    match p {
        FutureProduct::If => core::FutureProduct::If,
        FutureProduct::Ih => core::FutureProduct::Ih,
        FutureProduct::Ic => core::FutureProduct::Ic,
        FutureProduct::Im => core::FutureProduct::Im,
        FutureProduct::Ts => core::FutureProduct::Ts,
        FutureProduct::Tf => core::FutureProduct::Tf,
        FutureProduct::T => core::FutureProduct::T,
        FutureProduct::Tl => core::FutureProduct::Tl,
    }
}

fn future_bar_view(sym: Symbol, row: &FutureDailyBar) -> FutureBarView {
    FutureBarView {
        symbol: sym,
        trade_date: date_int(row.trade_date),
        pre_close: crate::cny_price(row.pre_close),
        pre_settle: crate::cny_price(row.pre_settle),
        open: crate::cny_price(row.open),
        high: crate::cny_price(row.high),
        low: crate::cny_price(row.low),
        close: crate::cny_price(row.close),
        settle: crate::cny_price(row.settle),
        volume: Qty::shares(row.volume),
        amount: crate::cny_money(row.amount),
        open_interest: Qty::shares(row.open_interest),
        limit_up: crate::cny_price(row.limit_up),
        limit_down: crate::cny_price(row.limit_down),
    }
}

/// Resolved snapshot identity and exact trading-day counts for a backtest window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketWindowMeta {
    pub manifest_id: String,
    pub first_date: TradeDate,
    pub last_date: TradeDate,
    pub loaded_trading_days: usize,
    pub eval_trading_days: usize,
}

type DominantSeries = Box<[(core::FutureProduct, Box<[(TradeDate, Symbol)]>)]>;

/// Immutable, snapshot-isolated, compact fixed-point market base shared across concurrent backtests.
pub struct MarketSnapshotBase {
    manifest_id: String,
    latest_date: TradeDate,
    calendar: TradingCalendar,
    loaded_first: TradeDate,
    loaded_last: TradeDate,
    securities: Box<[(Symbol, SecurityBase)]>,
    indexes: Box<[(Symbol, IndexBase)]>,
    futures: Box<[(Symbol, FutureBase)]>,
    future_dominant: DominantSeries,
    has_futures_tables: bool,
    actions: BTreeMap<TradeDate, Box<[CorporateAction]>>,
    heap_bytes: usize,
}

impl MarketSnapshotBase {
    pub fn manifest_id(&self) -> &str {
        &self.manifest_id
    }

    pub fn loaded_first(&self) -> TradeDate {
        self.loaded_first
    }

    pub fn loaded_last(&self) -> TradeDate {
        self.loaded_last
    }

    pub fn heap_bytes(&self) -> usize {
        self.heap_bytes
    }

    /// Resolves snapshot identity, lookback-extended bounds, and exact trading-day counts
    /// without loading bar tables.
    pub fn resolve_window(
        store: &DataStore,
        start_date: TradeDate,
        end_date: TradeDate,
        lookback_days: usize,
    ) -> Result<MarketWindowMeta, BacktestError> {
        validate_dates(start_date, end_date)?;
        let (manifest_id, pinned) = store.open_snapshot(None)?;
        let calendar = pinned.read_trading_calendar()?;
        let dates = calendar.dates();
        let start = dates.partition_point(|&date| date < start_date);
        let end = dates.partition_point(|&date| date <= end_date);
        if start == end {
            return Err(BacktestError::EmptyTradingRange);
        }
        let first_idx = start.saturating_sub(lookback_days);
        Ok(MarketWindowMeta {
            manifest_id,
            first_date: dates[first_idx],
            last_date: dates[end - 1],
            loaded_trading_days: end - first_idx,
            eval_trading_days: end - start,
        })
    }

    /// Loads an immutable compact market base covering `[first_date, last_date]` inclusive.
    pub fn load_range(
        store: &DataStore,
        first_date: TradeDate,
        last_date: TradeDate,
    ) -> Result<Arc<Self>, BacktestError> {
        validate_dates(first_date, last_date)?;
        let (manifest_id, pinned) = store.open_snapshot(None)?;
        let store = &pinned;
        let manifest = store.read_manifest()?;
        let calendar = store.read_trading_calendar()?;
        let mut securities: BTreeMap<_, _> = store
            .read_security_info()?
            .into_iter()
            .map(|info| (symbol(info.security_id), SecurityBuilder::new(info)))
            .collect();

        let mut actions: BTreeMap<_, Vec<_>> = BTreeMap::new();
        if manifest.tables.corporate_action.is_some() {
            for action in store.read_corporate_action()? {
                if action.ex_date > last_date {
                    continue;
                }
                security_builder_mut(&mut securities, action.security_id)?
                    .factors
                    .push((
                        date_int(action.ex_date),
                        to_scaled_i64(action.cum_adj_factor, ADJ_FACTOR_SCALE)?,
                    ));
                if action.ex_date >= first_date {
                    actions.entry(action.ex_date).or_default().push(action);
                }
            }
        }
        for year in first_date.year()..=last_date.year() {
            for row in store.read_daily_bar_year(year)? {
                if (first_date..=last_date).contains(&row.trade_date) {
                    security_builder_mut(&mut securities, row.security_id)?.push_daily(&row)?;
                }
            }
        }
        if manifest.tables.etf_nav.is_some() {
            for row in store.read_etf_nav()? {
                if (first_date..=last_date).contains(&row.trade_date) {
                    let builder = security_builder_mut(&mut securities, row.security_id)?;
                    if builder.info.security_type == core::SecurityType::Etf
                        && let Some(index) = builder.row_on(row.trade_date)
                    {
                        builder.history[index].unit_nav =
                            Price::cny_raw(to_scaled_i64(row.unit_nav, PRICE_SCALE)?);
                    }
                }
            }
        }
        if manifest.tables.security_industry.is_some() {
            for row in store.read_security_industry()? {
                if row.in_date <= last_date && row.out_date.is_none_or(|date| date > first_date) {
                    security_builder_mut(&mut securities, row.security_id)?
                        .industry
                        .push(row);
                }
            }
        }
        if manifest.tables.security_ownership.is_some() {
            for row in store.read_security_ownership()? {
                if row.in_date <= last_date && row.out_date.is_none_or(|date| date > first_date) {
                    security_builder_mut(&mut securities, row.security_id)?
                        .ownership
                        .push((row.in_date, row.out_date, row.ownership_type));
                }
            }
        }
        if manifest.tables.share_capital.is_some() {
            for row in store.read_share_capital()? {
                if row.change_date <= last_date {
                    security_builder_mut(&mut securities, row.security_id)?
                        .capital
                        .push(row);
                }
            }
        }
        let mut indexes: BTreeMap<_, IndexBuilder> = BTreeMap::new();
        if manifest.tables.index_daily_bar.is_some() {
            for row in store.read_index_daily_bar()? {
                if (first_date..=last_date).contains(&row.trade_date) {
                    let view = index_bar(&row)?;
                    indexes.entry(view.symbol).or_default().bars.push(view);
                }
            }
        }
        if manifest.tables.index_constituent.is_some() {
            for row in store.read_index_constituent()? {
                if row.in_date <= last_date && row.out_date.is_none_or(|date| date > first_date) {
                    indexes
                        .entry(symbol(row.index_id))
                        .or_default()
                        .members
                        .push(row);
                }
            }
        }
        let has_futures_tables = manifest.tables.future_contract.is_some()
            && manifest.tables.future_daily_bar.is_some()
            && manifest.tables.future_dominant.is_some();
        let mut futures_map: BTreeMap<Symbol, (FutureContract, Vec<FutureDailyBar>)> =
            BTreeMap::new();
        let mut dominant_map: BTreeMap<core::FutureProduct, Vec<(TradeDate, Symbol)>> =
            BTreeMap::new();
        if has_futures_tables {
            for contract in store.read_future_contract()? {
                let sym = future_symbol(contract.contract_id);
                futures_map.insert(sym, (contract, Vec::new()));
            }
            for bar in store.read_future_daily_bar_range(first_date.year(), last_date.year())? {
                if (first_date..=last_date).contains(&bar.trade_date) {
                    let sym = future_symbol(bar.contract_id);
                    if let Some((_, bars)) = futures_map.get_mut(&sym) {
                        bars.push(bar);
                    }
                }
            }
            for dom in store.read_future_dominant()? {
                if (first_date..=last_date).contains(&dom.trade_date) {
                    dominant_map
                        .entry(dom.product)
                        .or_default()
                        .push((dom.trade_date, future_symbol(dom.dominant_contract_id)));
                }
            }
        }
        if manifest_digest(store)? != manifest_id || store.read_manifest()? != manifest {
            return Err(StoreError::InvariantViolation(
                "snapshot changed during backtest data load".into(),
            )
            .into());
        }

        let securities: Box<[(Symbol, SecurityBase)]> = securities
            .into_iter()
            .map(|(sym, builder)| (sym, builder.freeze()))
            .collect();
        let indexes: Box<[(Symbol, IndexBase)]> = indexes
            .into_iter()
            .map(|(sym, builder)| (sym, builder.freeze()))
            .collect();
        let futures: Box<[(Symbol, FutureBase)]> = futures_map
            .into_iter()
            .map(|(sym, (contract, bars))| {
                let views: Box<[FutureBarView]> =
                    bars.iter().map(|b| future_bar_view(sym, b)).collect();
                (
                    sym,
                    FutureBase {
                        contract,
                        bars: bars.into_boxed_slice(),
                        views,
                    },
                )
            })
            .collect();
        let future_dominant: DominantSeries = dominant_map
            .into_iter()
            .map(|(product, mut rows)| {
                rows.sort_by_key(|&(d, _)| d);
                (product, rows.into_boxed_slice())
            })
            .collect();
        let actions: BTreeMap<TradeDate, Box<[CorporateAction]>> = actions
            .into_iter()
            .map(|(date, rows)| (date, rows.into_boxed_slice()))
            .collect();

        let heap_bytes = std::mem::size_of_val(&*securities)
            + securities
                .iter()
                .map(|(_, s)| s.heap_bytes())
                .sum::<usize>()
            + std::mem::size_of_val(&*indexes)
            + indexes.iter().map(|(_, i)| i.heap_bytes()).sum::<usize>()
            + std::mem::size_of_val(&*futures)
            + futures.iter().map(|(_, f)| f.heap_bytes()).sum::<usize>()
            + std::mem::size_of_val(&*future_dominant)
            + future_dominant
                .iter()
                .map(|(_, rows)| std::mem::size_of_val(&**rows))
                .sum::<usize>()
            + actions
                .values()
                .map(|rows| std::mem::size_of_val(&**rows))
                .sum::<usize>()
            + std::mem::size_of_val(calendar.dates());

        Ok(Arc::new(Self {
            manifest_id,
            latest_date: manifest.latest_trade_date()?,
            calendar,
            loaded_first: first_date,
            loaded_last: last_date,
            securities,
            indexes,
            futures,
            future_dominant,
            has_futures_tables,
            actions,
            heap_bytes,
        }))
    }

    fn security_index(&self, sym: Symbol) -> Option<usize> {
        self.securities.binary_search_by_key(&sym, |&(s, _)| s).ok()
    }

    fn security(&self, sym: Symbol) -> Option<&SecurityBase> {
        self.security_index(sym).map(|idx| &self.securities[idx].1)
    }

    fn index_pos(&self, sym: Symbol) -> Option<usize> {
        self.indexes.binary_search_by_key(&sym, |&(s, _)| s).ok()
    }

    fn index(&self, sym: Symbol) -> Option<&IndexBase> {
        self.index_pos(sym).map(|idx| &self.indexes[idx].1)
    }

    fn future(&self, sym: Symbol) -> Option<&FutureBase> {
        self.futures
            .binary_search_by_key(&sym, |&(s, _)| s)
            .ok()
            .map(|idx| &self.futures[idx].1)
    }

    fn dominant_rows(&self, product: core::FutureProduct) -> &[(TradeDate, Symbol)] {
        self.future_dominant
            .binary_search_by_key(&product, |&(p, _)| p)
            .ok()
            .map_or(&[], |idx| &self.future_dominant[idx].1)
    }
}

struct ForwardHistory {
    start: usize,
    bars: Vec<HistoryBar>,
    next: OnceCell<Box<ForwardHistory>>,
}

struct FilteredMarket {
    filter: SecurityFilter,
    symbols: Vec<Symbol>,
    bars: Vec<BarView>,
    next: OnceCell<Box<FilteredMarket>>,
}

enum BenchmarkPrior {
    Index(Symbol, TradeDate, Decimal),
    Security(Symbol, TradeDate, Decimal),
}

pub struct MarketView {
    base: Arc<MarketSnapshotBase>,
    range: Range<usize>,
    window_first: TradeDate,
    window_first_int: DateInt,
    day: usize,
    phase: TradingPhase,
    benchmark_prior: Option<BenchmarkPrior>,
    filtered: OnceCell<Box<FilteredMarket>>,
    forward_slots: Vec<OnceCell<Box<ForwardHistory>>>,
    touched_forward: RefCell<Vec<usize>>,
    constituents_slots: Vec<OnceCell<Vec<Symbol>>>,
    touched_constituents: RefCell<Vec<usize>>,
}

impl MarketView {
    pub fn load(
        store: &DataStore,
        start_date: TradeDate,
        end_date: TradeDate,
        lookback_days: usize,
    ) -> Result<Self, BacktestError> {
        Self::load_with_benchmark(store, start_date, end_date, lookback_days, None)
    }

    pub(crate) fn load_with_benchmark(
        store: &DataStore,
        start_date: TradeDate,
        end_date: TradeDate,
        lookback_days: usize,
        benchmark: Option<SecurityId>,
    ) -> Result<Self, BacktestError> {
        let window =
            MarketSnapshotBase::resolve_window(store, start_date, end_date, lookback_days)?;
        let base = MarketSnapshotBase::load_range(store, window.first_date, window.last_date)?;
        Self::from_base(base, store, start_date, end_date, lookback_days, benchmark)
    }

    /// Constructs a lightweight per-task cursor view backed by an immutable shared base.
    pub fn from_base(
        base: Arc<MarketSnapshotBase>,
        store: &DataStore,
        start_date: TradeDate,
        end_date: TradeDate,
        lookback_days: usize,
        benchmark: Option<SecurityId>,
    ) -> Result<Self, BacktestError> {
        validate_dates(start_date, end_date)?;
        let dates = base.calendar.dates();
        let start = dates.partition_point(|&date| date < start_date);
        let end = dates.partition_point(|&date| date <= end_date);
        if start == end {
            return Err(BacktestError::EmptyTradingRange);
        }
        let window_first = dates[start.saturating_sub(lookback_days)];
        let last = dates[end - 1];
        if base.loaded_first > window_first || base.loaded_last < last {
            return Err(BacktestError::InvalidConfig(format!(
                "shared market base [{}, {}] does not cover required window [{}, {}]",
                base.loaded_first, base.loaded_last, window_first, last
            )));
        }
        let benchmark_prior =
            resolve_benchmark_prior(&base, store, dates[start], window_first, benchmark)?;
        let forward_slots = (0..base.securities.len())
            .map(|_| OnceCell::new())
            .collect();
        let constituents_slots = (0..base.indexes.len()).map(|_| OnceCell::new()).collect();
        Ok(Self {
            base,
            range: start..end,
            window_first,
            window_first_int: date_int(window_first),
            day: start,
            phase: TradingPhase::Init,
            benchmark_prior,
            filtered: OnceCell::new(),
            forward_slots,
            touched_forward: RefCell::new(Vec::new()),
            constituents_slots,
            touched_constituents: RefCell::new(Vec::new()),
        })
    }

    pub fn base(&self) -> &Arc<MarketSnapshotBase> {
        &self.base
    }

    pub fn set_day_phase(
        &mut self,
        date: TradeDate,
        phase: TradingPhase,
    ) -> Result<(), BacktestError> {
        let index = self.trading_days().binary_search(&date).map_err(|_| {
            BacktestError::InvalidConfig(format!("{date} is outside the backtest trading days"))
        })?;
        let day = self.range.start + index;
        if (self.day, self.phase) != (day, phase) {
            self.day = day;
            self.phase = phase;
            self.filtered = OnceCell::new();
            for sec_idx in self.touched_forward.get_mut().drain(..) {
                self.forward_slots[sec_idx].take();
            }
            for idx_pos in self.touched_constituents.get_mut().drain(..) {
                self.constituents_slots[idx_pos].take();
            }
        }
        Ok(())
    }

    fn date(&self) -> TradeDate {
        self.base.calendar.dates()[self.day]
    }

    fn range_last(&self) -> TradeDate {
        self.base.calendar.dates()[self.range.end - 1]
    }

    pub fn current_date(&self) -> DateInt {
        date_int(self.date())
    }

    pub fn trading_phase(&self) -> TradingPhase {
        self.phase
    }

    pub fn trade_day_index(&self) -> usize {
        self.day - self.range.start
    }

    pub fn prev_trade_date(&self, offset: usize) -> Option<DateInt> {
        self.previous_session(offset).map(date_int)
    }

    pub(crate) fn previous_session(&self, offset: usize) -> Option<TradeDate> {
        self.day
            .checked_sub(offset)
            .map(|index| self.base.calendar.dates()[index])
    }

    pub fn is_month_start(&self) -> bool {
        self.period_boundary(self.day.checked_sub(1), month)
    }

    pub fn is_month_end(&self) -> bool {
        self.period_boundary(Some(self.day + 1), month)
    }

    pub fn is_week_start(&self) -> bool {
        self.period_boundary(self.day.checked_sub(1), week)
    }

    pub fn is_week_end(&self) -> bool {
        self.period_boundary(Some(self.day + 1), week)
    }

    fn period_boundary<T: Eq>(&self, neighbor: Option<usize>, period: fn(TradeDate) -> T) -> bool {
        neighbor
            .and_then(|index| self.base.calendar.dates().get(index))
            .is_none_or(|&other| period(other) != period(self.date()))
    }

    pub fn trading_days(&self) -> &[TradeDate] {
        &self.base.calendar.dates()[self.range.clone()]
    }

    pub fn raw_bar_on(&self, sym: Symbol, date: TradeDate) -> Option<DailyBar> {
        if date < self.window_first || date > self.range_last() {
            return None;
        }
        let sec = self.base.security(sym)?;
        let row = sec.row_on(date)?;
        Some(sec.daily_bar(row))
    }

    pub fn security_info_core(&self, sym: Symbol) -> Option<&SecurityInfo> {
        self.base.security(sym).map(|security| &security.info)
    }

    pub fn has_futures_tables(&self) -> bool {
        self.base.has_futures_tables
    }

    pub fn future_contract_core(&self, sym: Symbol) -> Option<&FutureContract> {
        self.base.future(sym).map(|f| &f.contract)
    }

    pub fn raw_future_bar_on(&self, sym: Symbol, date: TradeDate) -> Option<&FutureDailyBar> {
        if date < self.window_first || date > self.range_last() {
            return None;
        }
        let fut = self.base.future(sym)?;
        let row = fut.row_on(date)?;
        Some(&fut.bars[row])
    }

    pub fn future_info(&self, sym: Symbol) -> Option<FutureInfoView> {
        let c = self.future_contract_core(sym)?;
        if c.list_date > self.date() {
            return None;
        }
        Some(FutureInfoView {
            symbol: sym,
            product: sdk_future_product(c.product),
            underlying_index: c.underlying_index.map_or(Symbol::NONE, symbol),
            multiplier: c.multiplier,
            tick_size: crate::cny_price(c.tick_size),
            list_date: date_int(c.list_date),
            delist_date: date_int(c.delist_date),
            last_delivery_date: date_int(c.last_delivery_date),
        })
    }

    pub fn future_bar(&self, sym: Symbol) -> Option<FutureBarView> {
        let known = includes_today(self.phase)?;
        let fut = self.base.future(sym)?;
        let row = fut.row_on(self.date())?;
        let mut view = fut.views[row];
        if !known {
            if self.phase == TradingPhase::BeforeTrading {
                view.open = Price::NONE;
            }
            view.high = Price::NONE;
            view.low = Price::NONE;
            view.close = Price::NONE;
            view.settle = Price::NONE;
            view.volume = Qty::NONE;
            view.amount = Money::NONE;
            view.open_interest = Qty::NONE;
        }
        Some(view)
    }

    pub fn future_history(&self, sym: Symbol, count: usize) -> &[FutureBarView] {
        let Some(known) = includes_today(self.phase) else {
            return &[];
        };
        if count == 0 {
            return &[];
        }
        let Some(fut) = self.base.future(sym) else {
            return &[];
        };
        let end_date = self.date();
        let end = fut.bars.partition_point(|bar| {
            if known {
                bar.trade_date <= end_date
            } else {
                bar.trade_date < end_date
            }
        });
        let start = end.saturating_sub(count);
        &fut.views[start..end]
    }

    /// Returns dominant contract for `product`, preventing same-day volume look-ahead in
    /// `BeforeTrading` / `OnBarOpen` by using `T-1` dominant (falling back to `T` when
    /// the prior dominant contract expires on or before today).
    pub fn dominant_future(&self, product: FutureProduct) -> Option<Symbol> {
        if self.phase == TradingPhase::Finish {
            return None;
        }
        let rows = self.base.dominant_rows(core_future_product(product));
        if rows.is_empty() {
            return None;
        }
        let today = self.date();
        let exact_or_prior = |target: TradeDate| {
            let idx = rows.partition_point(|&(d, _)| d <= target);
            idx.checked_sub(1).map(|i| rows[i].1)
        };
        match self.phase {
            TradingPhase::BeforeTrading | TradingPhase::OnBarOpen => {
                if let Some(prev_date) = self.previous_session(1)
                    && let Some(sym) = exact_or_prior(prev_date)
                    && self
                        .future_contract_core(sym)
                        .is_some_and(|c| c.delist_date > today)
                {
                    return Some(sym);
                }
                exact_or_prior(today)
            }
            TradingPhase::OnBarClose | TradingPhase::AfterTrading | TradingPhase::Init => {
                exact_or_prior(today)
            }
            TradingPhase::Finish => None,
        }
    }

    pub fn corporate_actions_on(&self, date: TradeDate) -> &[CorporateAction] {
        if date < self.window_first || date > self.range_last() {
            return &[];
        }
        self.base.actions.get(&date).map_or(&[], |rows| rows)
    }

    pub fn index_close_on(&self, index_id: Symbol, date: TradeDate) -> Option<Decimal> {
        if date < self.window_first || date > self.range_last() {
            return None;
        }
        let bars = &self.base.index(index_id)?.bars;
        let date = date_int(date);
        let index = bars
            .binary_search_by_key(&date, |bar| bar.trade_date)
            .ok()?;
        Some(Decimal::new(bars[index].close.raw(), PRICE_SCALE))
    }

    pub fn benchmark_value_on(&self, benchmark: Symbol, date: TradeDate) -> Option<Decimal> {
        if let Some(close) =
            self.index_close_on(benchmark, date)
                .or_else(|| match self.benchmark_prior {
                    Some(BenchmarkPrior::Index(sym, day, close))
                        if sym == benchmark && day == date =>
                    {
                        Some(close)
                    }
                    _ => None,
                })
        {
            return Some(close);
        }
        let sec = self.base.security(benchmark)?;
        if date < sec.info.list_date || sec.info.delist_date.is_some_and(|end| date >= end) {
            return None;
        }
        let close =
            self.last_known_close(benchmark, date)
                .or_else(|| match self.benchmark_prior {
                    Some(BenchmarkPrior::Security(sym, day, close))
                        if sym == benchmark && day <= date =>
                    {
                        Some(close)
                    }
                    _ => None,
                })?;
        close.checked_mul(Decimal::new(sec.factor_on(date), ADJ_FACTOR_SCALE))
    }

    pub(crate) fn benchmark_initial_close(&self, benchmark: Symbol) -> Option<Decimal> {
        let first = self.trading_days()[0];
        if let Some(close) = self
            .base
            .calendar
            .prev_trade_date(first)
            .and_then(|previous| self.benchmark_value_on(benchmark, previous))
        {
            return Some(close);
        }
        if let Some(bars) = self.base.index(benchmark).map(|history| &history.bars)
            && let Ok(index) = bars.binary_search_by_key(&date_int(first), |bar| bar.trade_date)
        {
            return Some(Decimal::new(bars[index].pre_close.raw(), PRICE_SCALE));
        }
        let sec = self.base.security(benchmark)?;
        let bar = self.raw_bar_on(benchmark, first)?;
        bar.pre_close
            .checked_mul(Decimal::new(sec.factor_on(first), ADJ_FACTOR_SCALE))
    }

    pub fn last_known_close(&self, sym: Symbol, up_to: TradeDate) -> Option<Decimal> {
        let bars = &self.base.security(sym)?.history;
        let first = date_int(self.window_first);
        let up_to = date_int(up_to.min(self.range_last()));
        let floor = bars.partition_point(|bar| bar.trade_date < first);
        let end = bars.partition_point(|bar| bar.trade_date <= up_to);
        if end <= floor {
            return None;
        }
        bars[floor..end]
            .iter()
            .rev()
            .find(|bar| bar.trade_status == TradeStatus::Trading)
            .map(|bar| Decimal::new(bar.close.raw(), PRICE_SCALE))
    }

    pub(crate) fn previous_bar_close(&self, sym: Symbol, date: TradeDate) -> Option<Decimal> {
        let previous = self.base.calendar.prev_trade_date(date)?;
        self.raw_bar_on(sym, previous).map(|bar| bar.close)
    }

    pub fn data_latest_date(&self) -> TradeDate {
        self.base.latest_date
    }

    pub fn current_time_ms(&self) -> i64 {
        date_time_ms(self.date())
    }

    pub fn bar_interval(&self) -> BarIntervalView {
        BarIntervalView::D1
    }

    pub fn crypto_quote(&self, _sym: Symbol) -> Option<CryptoQuoteView> {
        None
    }

    pub fn security_info(&self, sym: Symbol) -> Option<SecurityInfoView> {
        let info = self.security_info_core(sym)?;
        let date = self.date();
        if info.list_date > date {
            return None;
        }
        Some(SecurityInfoView {
            symbol: sym,
            security_type: security_type(info.security_type)?,
            exchange: match info.exchange {
                core::Exchange::Sse => Exchange::Sse,
                core::Exchange::Szse => Exchange::Szse,
                core::Exchange::Cffex | core::Exchange::Csi => return None,
            },
            board: match info.board {
                core::Board::Main => Board::Main,
                core::Board::ChiNext => Board::ChiNext,
                core::Board::Star => Board::Star,
                core::Board::Etf => Board::Etf,
                core::Board::Index => Board::Index,
            },
            quote_currency: Currency::Cny,
            list_date: date_int(info.list_date),
            delist_date: info
                .delist_date
                .filter(|&end| end <= date)
                .map_or(DateInt(DATE_NONE), date_int),
            tick_size: Price::cny_raw(to_scaled_i64(info.tick_size?, PRICE_SCALE).ok()?),
            min_order_qty: Qty::shares(i64::from(info.min_order_qty?)),
            order_qty_step: Qty::shares(i64::from(info.order_qty_step?)),
            settlement_cycle: match info.settlement_cycle? {
                core::SettlementCycle::TPlus0 => SettlementCycle::T0,
                core::SettlementCycle::TPlus1 => SettlementCycle::T1,
            },
            fee_type: match info.fee_type? {
                core::FeeType::Stock => FeeType::Stock,
                core::FeeType::Etf => FeeType::Etf,
                core::FeeType::MoneyMarketEtf => FeeType::MoneyMarketEtf,
                core::FeeType::IndexFuture => return None,
            },
        })
    }

    pub fn all_securities(&self, filter: &SecurityFilter) -> &[Symbol] {
        &self.filtered_market(filter).symbols
    }

    pub fn all_bars(&self, filter: &SecurityFilter) -> &[BarView] {
        &self.filtered_market(filter).bars
    }

    fn filtered_market(&self, filter: &SecurityFilter) -> &FilteredMarket {
        let mut cell = &self.filtered;
        loop {
            let entry = cell.get_or_init(|| {
                let date = self.date();
                let (symbols, bars) = self
                    .base
                    .securities
                    .iter()
                    .filter_map(|&(sym, ref sec)| {
                        let mask = security_type(sec.info.security_type)? as u8;
                        if sec.info.security_type == core::SecurityType::Index
                            || filter.security_type_mask & mask == 0
                            || !listed_on(&sec.info, date)
                            || date.days_since_epoch() - sec.info.list_date.days_since_epoch()
                                < filter.min_list_days
                            || (filter.ownership_mask != 0
                                && !sec
                                    .ownership_on(date)
                                    .is_some_and(|own| filter.ownership_mask & own.bit() != 0))
                        {
                            return None;
                        }
                        let row = sec.row_on(date)?;
                        let bar = visible_bar(sym, sec, row, self.phase)?;
                        if (filter.exclude_suspended && bar.trade_status == TradeStatus::Suspended)
                            || (filter.exclude_st && bar.risk_status == RiskStatus::St)
                            || (filter.exclude_delisting
                                && bar.risk_status == RiskStatus::Delisting)
                        {
                            return None;
                        }
                        Some((sym, bar))
                    })
                    .unzip();
                Box::new(FilteredMarket {
                    filter: *filter,
                    symbols,
                    bars,
                    next: OnceCell::new(),
                })
            });
            if entry.filter == *filter {
                return entry;
            }
            cell = &entry.next;
        }
    }

    pub fn index_constituents(&self, index_id: Symbol) -> &[Symbol] {
        let Some(pos) = self.base.index_pos(index_id) else {
            return &[];
        };
        let slot = &self.constituents_slots[pos];
        if slot.get().is_none() {
            self.touched_constituents.borrow_mut().push(pos);
        }
        slot.get_or_init(|| {
            let mut members: Vec<_> = self.base.indexes[pos]
                .1
                .members
                .iter()
                .filter(|row| row.is_active_on(self.date()))
                .map(|row| symbol(row.security_id))
                .collect();
            members.sort_unstable();
            members.dedup();
            members
        })
        .as_slice()
    }

    fn pit_industry_row(&self, sym: Symbol) -> Option<&SecurityIndustry> {
        let sec = self.base.security(sym)?;
        let date = self.date();
        if !listed_on(&sec.info, date) {
            return None;
        }
        core::pit_industry_on(&sec.industry, date)
    }

    pub fn sector_name(&self, sym: Symbol) -> Option<&str> {
        self.pit_industry_row(sym)
            .map(|row| row.sector.as_str())
            .filter(|sector| !sector.is_empty())
    }

    pub fn industry(&self, sym: Symbol) -> Option<IndustryView> {
        let row = self.pit_industry_row(sym)?;
        let (sector_code, sector_len) = industry_label(&row.sector);
        let (industry_code, industry_len) = industry_label(&row.industry);
        Some(IndustryView {
            symbol: sym,
            sector_code,
            sector_len,
            industry_code,
            industry_len,
        })
    }

    pub fn ownership(&self, sym: Symbol) -> Option<OwnershipType> {
        let sec = self.base.security(sym)?;
        let date = self.date();
        if !listed_on(&sec.info, date) {
            return None;
        }
        sec.ownership_on(date)
    }

    pub fn share_capital(&self, sym: Symbol) -> Option<ShareCapitalView> {
        let sec = self.base.security(sym)?;
        let date = self.date();
        if !listed_on(&sec.info, date) {
            return None;
        }
        let row = latest_on(&sec.capital, date, |row| row.change_date)?;
        let bar = self.bar(sym);
        let close = bar.and_then(|bar| bar.close_opt());
        let pre_close = bar.and_then(|bar| bar.pre_close_opt());
        Some(ShareCapitalView {
            symbol: sym,
            total_shares: Qty::shares(row.total_shares),
            circulating_shares: Qty::shares(row.circulating_shares),
            total_market_cap: market_cap(close, row.total_shares),
            circulating_market_cap: market_cap(
                close.filter(|_| {
                    row.circulating_shares > 0
                        && bar.is_some_and(|bar| bar.trade_status == TradeStatus::Trading)
                }),
                row.circulating_shares,
            ),
            prev_total_market_cap: market_cap(pre_close, row.total_shares),
            prev_circulating_market_cap: market_cap(
                pre_close.filter(|_| row.circulating_shares > 0),
                row.circulating_shares,
            ),
        })
    }

    pub fn bar(&self, sym: Symbol) -> Option<BarView> {
        let sec = self.base.security(sym)?;
        let row = sec.row_on(self.date())?;
        visible_bar(sym, sec, row, self.phase)
    }

    pub fn history(&self, sym: Symbol, count: usize, adj: AdjustMode) -> &[HistoryBar] {
        let Some(sec_idx) = self.base.security_index(sym) else {
            return &[];
        };
        let Some(include_today) = includes_today(self.phase) else {
            return &[];
        };
        let sec = &self.base.securities[sec_idx].1;
        let date = self.date();
        let today = date_int(date);
        let first = date_int(self.window_first);
        let floor = sec.history.partition_point(|bar| bar.trade_date < first);
        let end = sec.history.partition_point(|bar| {
            bar.trade_date < today || (include_today && bar.trade_date == today)
        });
        if end <= floor {
            return &[];
        }
        let start = end.saturating_sub(count).max(floor);
        if start == end {
            return &[];
        }
        match adj {
            AdjustMode::Raw => &sec.history[start..end],
            AdjustMode::Forward => self.forward_history(sec_idx, sec, start..end, date),
        }
    }

    fn forward_history(
        &self,
        sec_idx: usize,
        sec: &SecurityBase,
        range: Range<usize>,
        date: TradeDate,
    ) -> &[HistoryBar] {
        let mut cell = &self.forward_slots[sec_idx];
        if cell.get().is_none() {
            self.touched_forward.borrow_mut().push(sec_idx);
        }
        loop {
            let entry = cell.get_or_init(|| {
                let base_factor = sec.factor_on(date);
                let bars = sec.history[range.clone()]
                    .iter()
                    .map(|&bar| {
                        let factor = latest_on(&sec.factors, bar.trade_date, |row| row.0)
                            .map_or(UNIT_FACTOR, |row| row.1);
                        let adjust = |price| adjusted_price(price, factor, base_factor);
                        HistoryBar {
                            pre_close: adjust(bar.pre_close),
                            open: adjust(bar.open),
                            high: adjust(bar.high),
                            low: adjust(bar.low),
                            close: adjust(bar.close),
                            ..bar
                        }
                    })
                    .collect();
                Box::new(ForwardHistory {
                    start: range.start,
                    bars,
                    next: OnceCell::new(),
                })
            });
            if range.start >= entry.start {
                return &entry.bars[range.start - entry.start..];
            }
            cell = &entry.next;
        }
    }

    pub fn index_bar(&self, index_id: Symbol) -> Option<IndexBarView> {
        let include_today = includes_today(self.phase)?;
        let bars = &self.base.index(index_id)?.bars;
        let date = self.current_date();
        let row = bars
            .binary_search_by_key(&date, |bar| bar.trade_date)
            .ok()?;
        let mut bar = bars[row];
        if self.phase == TradingPhase::BeforeTrading {
            bar.open = Price::NONE;
        }
        if !include_today {
            bar.high = Price::NONE;
            bar.low = Price::NONE;
            bar.close = Price::NONE;
            bar.volume = Qty::NONE;
            bar.amount = Money::NONE;
        }
        Some(bar)
    }

    pub fn index_history(&self, index_id: Symbol, count: usize) -> &[IndexBarView] {
        let Some(index) = self.base.index(index_id) else {
            return &[];
        };
        let Some(include_today) = includes_today(self.phase) else {
            return &[];
        };
        let date = self.current_date();
        let floor = index
            .bars
            .partition_point(|bar| bar.trade_date < self.window_first_int);
        let end = index.bars.partition_point(|bar| {
            bar.trade_date < date || (include_today && bar.trade_date == date)
        });
        if end <= floor {
            return &[];
        }
        let start = end.saturating_sub(count).max(floor);
        &index.bars[start..end]
    }
}

fn manifest_digest(store: &DataStore) -> Result<String, StoreError> {
    if let Some(id) = store.pinned_manifest_id() {
        return Ok(id.to_owned());
    }
    let bytes = std::fs::read(store.manifest_path())?;
    Ok(format!("{:x}", Sha256::digest(&bytes)))
}

fn resolve_benchmark_prior(
    base: &MarketSnapshotBase,
    store: &DataStore,
    start_date: TradeDate,
    window_first: TradeDate,
    benchmark: Option<SecurityId>,
) -> Result<Option<BenchmarkPrior>, BacktestError> {
    let Some(bench_id) = benchmark else {
        return Ok(None);
    };
    let bench_sym = symbol(bench_id);
    let prior_date = base.calendar.prev_trade_date(start_date);
    if let Some(prev) = prior_date
        && prev < window_first
    {
        if let Some(index) = base.index(bench_sym)
            && let Ok(row) = index
                .bars
                .binary_search_by_key(&date_int(prev), |bar| bar.trade_date)
        {
            return Ok(Some(BenchmarkPrior::Index(
                bench_sym,
                prev,
                Decimal::new(index.bars[row].close.raw(), PRICE_SCALE),
            )));
        }
        if prev < base.loaded_first
            && (base.index(bench_sym).is_some()
                || base
                    .security(bench_sym)
                    .is_some_and(|s| s.info.security_type == core::SecurityType::Index))
            && store.read_manifest()?.tables.index_daily_bar.is_some()
            && let Some(row) = store
                .read_index_daily_bar()?
                .into_iter()
                .find(|row| row.index_id == bench_id && row.trade_date == prev)
        {
            return Ok(Some(BenchmarkPrior::Index(bench_sym, prev, row.close)));
        }
    }
    let Some(sec) = base.security(bench_sym) else {
        return Ok(None);
    };
    if sec.info.security_type == core::SecurityType::Index {
        return Ok(None);
    }
    let window_first_int = date_int(window_first);
    let start_int = date_int(start_date);
    let has_in_window = sec
        .history
        .iter()
        .skip_while(|bar| bar.trade_date < window_first_int)
        .take_while(|bar| bar.trade_date < start_int)
        .any(|bar| bar.trade_status == TradeStatus::Trading);
    if has_in_window {
        return Ok(None);
    }
    let before_window = sec
        .history
        .partition_point(|bar| bar.trade_date < window_first_int);
    if let Some(bar) = sec.history[..before_window]
        .iter()
        .rev()
        .find(|bar| bar.trade_status == TradeStatus::Trading)
    {
        return Ok(Some(BenchmarkPrior::Security(
            bench_sym,
            TradeDate::from_days_since_epoch(bar.trade_date.0).expect("valid loaded trade_date"),
            Decimal::new(bar.close.raw(), PRICE_SCALE),
        )));
    }
    for year in (sec.info.list_date.year()..=base.loaded_first.year()).rev() {
        if let Some(row) = store
            .read_daily_bar_year(year)?
            .into_iter()
            .rev()
            .find(|row| {
                row.security_id == bench_id
                    && row.trade_date < base.loaded_first
                    && row.trade_status == core::TradeStatus::Trading
            })
        {
            return Ok(Some(BenchmarkPrior::Security(
                bench_sym,
                row.trade_date,
                row.close,
            )));
        }
    }
    Ok(None)
}

fn security_builder_mut(
    securities: &mut BTreeMap<Symbol, SecurityBuilder>,
    id: SecurityId,
) -> Result<&mut SecurityBuilder, StoreError> {
    securities.get_mut(&symbol(id)).ok_or_else(|| {
        StoreError::InvariantViolation(format!("market data references unknown security {id}"))
    })
}

fn latest_on<T, K: Ord>(rows: &[T], date: K, starts: impl Fn(&T) -> K) -> Option<&T> {
    rows[..rows.partition_point(|row| starts(row) <= date)].last()
}

fn month(date: TradeDate) -> (i32, u8) {
    (date.year(), date.month())
}

fn week(date: TradeDate) -> i32 {
    (date.days_since_epoch() + 3).div_euclid(7)
}

fn listed_on(info: &SecurityInfo, date: TradeDate) -> bool {
    info.list_date <= date && info.delist_date.is_none_or(|end| date < end)
}

fn security_type(kind: core::SecurityType) -> Option<SecurityType> {
    match kind {
        core::SecurityType::Stock => Some(SecurityType::Stock),
        core::SecurityType::Etf => Some(SecurityType::Etf),
        core::SecurityType::Index => Some(SecurityType::Index),
        core::SecurityType::IndexFuture => None,
    }
}

fn includes_today(phase: TradingPhase) -> Option<bool> {
    match phase {
        TradingPhase::BeforeTrading | TradingPhase::OnBarOpen => Some(false),
        TradingPhase::OnBarClose | TradingPhase::AfterTrading => Some(true),
        TradingPhase::Init | TradingPhase::Finish => None,
    }
}

fn history_bar(row: &DailyBar) -> Result<HistoryBar, core::CoreError> {
    let scaled = |value| to_scaled_i64(value, PRICE_SCALE);
    Ok(HistoryBar {
        trade_date: date_int(row.trade_date),
        time_ms: date_time_ms(row.trade_date),
        pre_close: Price::cny_raw(scaled(row.pre_close)?),
        open: Price::cny_raw(scaled(row.open)?),
        high: Price::cny_raw(scaled(row.high)?),
        low: Price::cny_raw(scaled(row.low)?),
        close: Price::cny_raw(scaled(row.close)?),
        volume: Qty::shares(row.volume),
        amount: Money::cny_raw(scaled(row.amount)?),
        unit_nav: Price::NONE,
        trade_status: match row.trade_status {
            core::TradeStatus::Trading => TradeStatus::Trading,
            core::TradeStatus::Suspended => TradeStatus::Suspended,
        },
    })
}

fn visible_bar(
    sym: Symbol,
    sec: &SecurityBase,
    row: usize,
    phase: TradingPhase,
) -> Option<BarView> {
    let known = includes_today(phase)?;
    let bar = &sec.history[row];
    let flags = sec.rule_flags[row];
    let price = |value| if known { value } else { Price::NONE };
    Some(BarView {
        symbol: sym,
        trade_date: bar.trade_date,
        time_ms: bar.time_ms,
        pre_close: bar.pre_close,
        open: if phase == TradingPhase::BeforeTrading {
            Price::NONE
        } else {
            bar.open
        },
        high: price(bar.high),
        low: price(bar.low),
        close: price(bar.close),
        unit_nav: price(bar.unit_nav),
        volume: if known { bar.volume } else { Qty::NONE },
        amount: if known { bar.amount } else { Money::NONE },
        trade_status: bar.trade_status,
        risk_status: unpack_sdk_risk_status(flags),
        has_price_limit: unpack_has_price_limit(flags),
        limit_up: if sec.limit_up[row] == Price::NONE.raw() {
            Price::NONE
        } else {
            Price::cny_raw(sec.limit_up[row])
        },
        limit_down: if sec.limit_down[row] == Price::NONE.raw() {
            Price::NONE
        } else {
            Price::cny_raw(sec.limit_down[row])
        },
    })
}

fn index_bar(row: &IndexDailyBar) -> Result<IndexBarView, core::CoreError> {
    let scaled = |value| to_scaled_i64(value, PRICE_SCALE);
    Ok(IndexBarView {
        symbol: symbol(row.index_id),
        trade_date: date_int(row.trade_date),
        pre_close: Price::cny_raw(scaled(row.pre_close)?),
        open: Price::cny_raw(scaled(row.open)?),
        high: Price::cny_raw(scaled(row.high)?),
        low: Price::cny_raw(scaled(row.low)?),
        close: Price::cny_raw(scaled(row.close)?),
        volume: Qty::shares(row.volume),
        amount: Money::cny_raw(scaled(row.amount)?),
    })
}

fn adjusted_price(price: Price, factor: i64, base: i64) -> Price {
    let numerator = i128::from(price.raw()) * i128::from(factor);
    let denominator = i128::from(base);
    let rounded = (numerator + denominator / 2) / denominator;
    i64::try_from(rounded).map_or(Price::NONE, Price::cny_raw)
}

fn industry_label(value: &str) -> ([u8; 16], u8) {
    let mut bytes = [0; 16];
    let mut len = value.len().min(bytes.len());
    while !value.is_char_boundary(len) {
        len -= 1;
    }
    bytes[..len].copy_from_slice(&value.as_bytes()[..len]);
    (bytes, len as u8)
}

fn market_cap(price: Option<Price>, shares: i64) -> Money {
    price
        .and_then(|price| price.raw().checked_mul(shares))
        .map_or(Money::NONE, Money::cny_raw)
}
