use std::{cell::OnceCell, collections::BTreeMap, ops::Range};

use qsuite_core as core;
use qsuite_core::{
    ADJ_FACTOR_SCALE, CorporateAction, DailyBar, IndexConstituent, IndexDailyBar, PRICE_SCALE,
    SecurityId, SecurityIndustry, SecurityInfo, ShareCapital, TradeDate, TradingCalendar,
    to_scaled_i64,
};
use qsuite_store::{DataStore, StoreError};
use qsuite_strategy_sdk::{
    AdjustMode, BarView, Board, DATE_NONE, DateInt, Exchange, FeeType, HistoryBar, IndexBarView,
    IndustryView, MONEY_NONE, Money, PRICE_NONE, Price, QTY_NONE, RiskStatus, SecurityFilter,
    SecurityInfoView, SecurityType, SettlementCycle, ShareCapitalView, Symbol, TradeStatus,
    TradingPhase,
};
use rust_decimal::Decimal;

use crate::{BacktestError, config::validate_dates, date_int, symbol};

const UNIT_FACTOR: i64 = 10_i64.pow(ADJ_FACTOR_SCALE);

struct SecurityHistory {
    info: SecurityInfo,
    raw: Vec<DailyBar>,
    history: Vec<HistoryBar>,
    factors: Vec<(TradeDate, i64)>,
    benchmark_prior_close: Option<(TradeDate, Decimal)>,
    forward: OnceCell<Box<ForwardHistory>>,
    industry: Vec<SecurityIndustry>,
    capital: Vec<ShareCapital>,
}

impl SecurityHistory {
    fn new(info: SecurityInfo) -> Self {
        Self {
            info,
            raw: Vec::new(),
            history: Vec::new(),
            factors: Vec::new(),
            benchmark_prior_close: None,
            forward: OnceCell::new(),
            industry: Vec::new(),
            capital: Vec::new(),
        }
    }

    fn row_on(&self, date: TradeDate) -> Option<usize> {
        self.raw
            .binary_search_by_key(&date, |row| row.trade_date)
            .ok()
    }

    fn factor_on(&self, date: TradeDate) -> i64 {
        latest_on(&self.factors, date, |row| row.0).map_or(UNIT_FACTOR, |row| row.1)
    }

    fn forward_history(&self, range: Range<usize>, date: TradeDate) -> &[HistoryBar] {
        let mut cell = &self.forward;
        loop {
            let entry = cell.get_or_init(|| {
                let base = self.factor_on(date);
                let bars = self.history[range.clone()]
                    .iter()
                    .zip(&self.raw[range.clone()])
                    .map(|(&bar, row)| {
                        let factor = self.factor_on(row.trade_date);
                        let adjust = |price| adjusted_price(price, factor, base);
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
}

struct ForwardHistory {
    start: usize,
    bars: Vec<HistoryBar>,
    next: OnceCell<Box<ForwardHistory>>,
}

#[derive(Default)]
struct IndexHistory {
    bars: Vec<IndexBarView>,
    members: Vec<IndexConstituent>,
    constituents: OnceCell<Vec<Symbol>>,
}

struct FilteredMarket {
    filter: SecurityFilter,
    symbols: Vec<Symbol>,
    bars: Vec<BarView>,
    next: OnceCell<Box<FilteredMarket>>,
}

pub struct MarketView {
    calendar: TradingCalendar,
    range: Range<usize>,
    day: usize,
    phase: TradingPhase,
    securities: BTreeMap<Symbol, SecurityHistory>,
    indexes: BTreeMap<Symbol, IndexHistory>,
    actions: BTreeMap<TradeDate, Vec<CorporateAction>>,
    filtered: OnceCell<Box<FilteredMarket>>,
    latest_date: TradeDate,
    benchmark_prior_index: Option<(Symbol, TradeDate, Decimal)>,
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
        validate_dates(start_date, end_date)?;
        let manifest = store.read_manifest()?;
        let calendar = store.read_trading_calendar()?;
        let dates = calendar.dates();
        let start = dates.partition_point(|&date| date < start_date);
        let end = dates.partition_point(|&date| date <= end_date);
        if start == end {
            return Err(BacktestError::EmptyTradingRange);
        }
        let first = dates[start.saturating_sub(lookback_days)];
        let last = dates[end - 1];
        let benchmark_prior_date = calendar.prev_trade_date(dates[start]);
        let mut securities: BTreeMap<_, _> = store
            .read_security_info()?
            .into_iter()
            .map(|info| (symbol(info.security_id), SecurityHistory::new(info)))
            .collect();

        let mut actions: BTreeMap<_, Vec<_>> = BTreeMap::new();
        if manifest.tables.corporate_action.is_some() {
            for action in store.read_corporate_action()? {
                if action.ex_date > last {
                    continue;
                }
                security_mut(&mut securities, action.security_id)?
                    .factors
                    .push((
                        action.ex_date,
                        to_scaled_i64(action.cum_adj_factor, ADJ_FACTOR_SCALE)?,
                    ));
                if action.ex_date >= first {
                    actions.entry(action.ex_date).or_default().push(action);
                }
            }
        }
        for year in first.year()..=last.year() {
            for row in store.read_daily_bar_year(year)? {
                if (first..=last).contains(&row.trade_date) {
                    let history = security_mut(&mut securities, row.security_id)?;
                    history.history.push(history_bar(&row)?);
                    history.raw.push(row);
                } else if Some(row.security_id) == benchmark
                    && row.trade_date < first
                    && row.trade_status == core::TradeStatus::Trading
                {
                    security_mut(&mut securities, row.security_id)?.benchmark_prior_close =
                        Some((row.trade_date, row.close));
                }
            }
        }
        if manifest.tables.etf_nav.is_some() {
            for row in store.read_etf_nav()? {
                if (first..=last).contains(&row.trade_date) {
                    let history = security_mut(&mut securities, row.security_id)?;
                    if history.info.security_type == core::SecurityType::Etf
                        && let Some(index) = history.row_on(row.trade_date)
                    {
                        history.history[index].unit_nav =
                            Price(to_scaled_i64(row.unit_nav, PRICE_SCALE)?);
                    }
                }
            }
        }
        if let Some(history) = benchmark.and_then(|id| securities.get_mut(&symbol(id)))
            && history.info.security_type != core::SecurityType::Index
            && history.benchmark_prior_close.is_none()
            && !history
                .raw
                .iter()
                .take_while(|bar| bar.trade_date < dates[start])
                .any(|bar| bar.trade_status == core::TradeStatus::Trading)
        {
            for year in (history.info.list_date.year()..first.year()).rev() {
                if let Some(row) = store
                    .read_daily_bar_year(year)?
                    .into_iter()
                    .rev()
                    .find(|row| {
                        row.security_id == history.info.security_id
                            && row.trade_status == core::TradeStatus::Trading
                    })
                {
                    history.benchmark_prior_close = Some((row.trade_date, row.close));
                    break;
                }
            }
        }
        if manifest.tables.security_industry.is_some() {
            for row in store.read_security_industry()? {
                if row.in_date <= last && row.out_date.is_none_or(|date| date > first) {
                    security_mut(&mut securities, row.security_id)?
                        .industry
                        .push(row);
                }
            }
        }
        if manifest.tables.share_capital.is_some() {
            for row in store.read_share_capital()? {
                if row.change_date <= last {
                    security_mut(&mut securities, row.security_id)?
                        .capital
                        .push(row);
                }
            }
        }
        let mut indexes: BTreeMap<_, IndexHistory> = BTreeMap::new();
        let mut benchmark_prior_index = None;
        if manifest.tables.index_daily_bar.is_some() {
            for row in store.read_index_daily_bar()? {
                if (first..=last).contains(&row.trade_date) {
                    let view = index_bar(&row)?;
                    indexes.entry(view.symbol).or_default().bars.push(view);
                } else if Some(row.index_id) == benchmark
                    && Some(row.trade_date) == benchmark_prior_date
                {
                    benchmark_prior_index = Some((symbol(row.index_id), row.trade_date, row.close));
                }
            }
        }
        if manifest.tables.index_constituent.is_some() {
            for row in store.read_index_constituent()? {
                if row.in_date <= last && row.out_date.is_none_or(|date| date > first) {
                    indexes
                        .entry(symbol(row.index_id))
                        .or_default()
                        .members
                        .push(row);
                }
            }
        }
        if store.read_manifest()? != manifest {
            return Err(StoreError::InvariantViolation(
                "snapshot changed during backtest data load".into(),
            )
            .into());
        }
        Ok(Self {
            calendar,
            range: start..end,
            day: start,
            phase: TradingPhase::Init,
            securities,
            indexes,
            actions,
            filtered: OnceCell::new(),
            latest_date: manifest.latest_trade_date()?,
            benchmark_prior_index,
        })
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
            for history in self.securities.values_mut() {
                history.forward.take();
            }
            for index in self.indexes.values_mut() {
                index.constituents.take();
            }
        }
        Ok(())
    }

    fn date(&self) -> TradeDate {
        self.calendar.dates()[self.day]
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
            .map(|index| self.calendar.dates()[index])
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
            .and_then(|index| self.calendar.dates().get(index))
            .is_none_or(|&other| period(other) != period(self.date()))
    }

    pub fn trading_days(&self) -> &[TradeDate] {
        &self.calendar.dates()[self.range.clone()]
    }

    pub fn raw_bar_on(&self, sym: Symbol, date: TradeDate) -> Option<&DailyBar> {
        let history = self.securities.get(&sym)?;
        history.raw.get(history.row_on(date)?)
    }

    pub fn security_info_core(&self, sym: Symbol) -> Option<&SecurityInfo> {
        self.securities.get(&sym).map(|security| &security.info)
    }

    pub fn corporate_actions_on(&self, date: TradeDate) -> &[CorporateAction] {
        self.actions.get(&date).map_or(&[], Vec::as_slice)
    }

    pub fn index_close_on(&self, index_id: Symbol, date: TradeDate) -> Option<Decimal> {
        let bars = &self.indexes.get(&index_id)?.bars;
        let date = date_int(date);
        let index = bars
            .binary_search_by_key(&date, |bar| bar.trade_date)
            .ok()?;
        Some(Decimal::new(bars[index].close.raw(), PRICE_SCALE))
    }

    pub fn benchmark_value_on(&self, benchmark: Symbol, date: TradeDate) -> Option<Decimal> {
        if let Some(close) = self.index_close_on(benchmark, date).or_else(|| {
            self.benchmark_prior_index
                .filter(|&(sym, day, _)| sym == benchmark && day == date)
                .map(|(_, _, close)| close)
        }) {
            return Some(close);
        }
        let history = self.securities.get(&benchmark)?;
        if date < history.info.list_date || history.info.delist_date.is_some_and(|end| date >= end)
        {
            return None;
        }
        let close = self.last_known_close(benchmark, date).or_else(|| {
            history
                .benchmark_prior_close
                .filter(|&(day, _)| day <= date)
                .map(|(_, close)| close)
        })?;
        close.checked_mul(Decimal::new(history.factor_on(date), ADJ_FACTOR_SCALE))
    }

    pub(crate) fn benchmark_initial_close(&self, benchmark: Symbol) -> Option<Decimal> {
        let first = self.trading_days()[0];
        if let Some(close) = self
            .calendar
            .prev_trade_date(first)
            .and_then(|previous| self.benchmark_value_on(benchmark, previous))
        {
            return Some(close);
        }
        if let Some(bars) = self.indexes.get(&benchmark).map(|history| &history.bars)
            && let Ok(index) = bars.binary_search_by_key(&date_int(first), |bar| bar.trade_date)
        {
            return Some(Decimal::new(bars[index].pre_close.raw(), PRICE_SCALE));
        }
        let history = self.securities.get(&benchmark)?;
        let bar = self.raw_bar_on(benchmark, first)?;
        bar.pre_close
            .checked_mul(Decimal::new(history.factor_on(first), ADJ_FACTOR_SCALE))
    }

    pub fn last_known_close(&self, sym: Symbol, up_to: TradeDate) -> Option<Decimal> {
        let bars = &self.securities.get(&sym)?.raw;
        let end = bars.partition_point(|bar| bar.trade_date <= up_to);
        bars[..end]
            .iter()
            .rev()
            .find(|bar| bar.trade_status == core::TradeStatus::Trading)
            .map(|bar| bar.close)
    }

    pub(crate) fn previous_bar_close(&self, sym: Symbol, date: TradeDate) -> Option<Decimal> {
        let previous = self.calendar.prev_trade_date(date)?;
        self.raw_bar_on(sym, previous).map(|bar| bar.close)
    }

    pub fn data_latest_date(&self) -> TradeDate {
        self.latest_date
    }

    pub fn security_info(&self, sym: Symbol) -> Option<SecurityInfoView> {
        let info = self.security_info_core(sym)?;
        let date = self.date();
        if info.list_date > date {
            return None;
        }
        Some(SecurityInfoView {
            symbol: sym,
            security_type: security_type(info.security_type),
            exchange: match info.exchange {
                core::Exchange::Sse => Exchange::Sse,
                core::Exchange::Szse => Exchange::Szse,
            },
            board: match info.board {
                core::Board::Main => Board::Main,
                core::Board::ChiNext => Board::ChiNext,
                core::Board::Star => Board::Star,
                core::Board::Etf => Board::Etf,
                core::Board::Index => Board::Index,
            },
            list_date: date_int(info.list_date),
            delist_date: info
                .delist_date
                .filter(|&end| end <= date)
                .map_or(DateInt(DATE_NONE), date_int),
            tick_size: Price(to_scaled_i64(info.tick_size?, PRICE_SCALE).ok()?),
            min_order_qty: i64::from(info.min_order_qty?),
            order_qty_step: i64::from(info.order_qty_step?),
            settlement_cycle: match info.settlement_cycle? {
                core::SettlementCycle::TPlus0 => SettlementCycle::T0,
                core::SettlementCycle::TPlus1 => SettlementCycle::T1,
            },
            fee_type: match info.fee_type? {
                core::FeeType::Stock => FeeType::Stock,
                core::FeeType::Etf => FeeType::Etf,
                core::FeeType::MoneyMarketEtf => FeeType::MoneyMarketEtf,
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
                    .securities
                    .iter()
                    .filter_map(|(&sym, security)| {
                        let mask = security_type(security.info.security_type) as u8;
                        if security.info.security_type == core::SecurityType::Index
                            || filter.security_type_mask & mask == 0
                            || !listed_on(&security.info, date)
                            || date.days_since_epoch() - security.info.list_date.days_since_epoch()
                                < filter.min_list_days
                        {
                            return None;
                        }
                        let row = security.row_on(date)?;
                        let bar = visible_bar(
                            sym,
                            &security.raw[row],
                            &security.history[row],
                            self.phase,
                        )?;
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
        self.indexes.get(&index_id).map_or(&[], |index| {
            index
                .constituents
                .get_or_init(|| {
                    let mut members: Vec<_> = index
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
        })
    }

    pub fn industry(&self, sym: Symbol) -> Option<IndustryView> {
        let history = self.securities.get(&sym)?;
        let date = self.date();
        let row = latest_on(&history.industry, date, |row| row.in_date)
            .filter(|row| row.out_date.is_none_or(|out| date < out))?;
        if !listed_on(&history.info, date) {
            return None;
        }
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

    pub fn share_capital(&self, sym: Symbol) -> Option<ShareCapitalView> {
        let history = self.securities.get(&sym)?;
        let date = self.date();
        if !listed_on(&history.info, date) {
            return None;
        }
        let row = latest_on(&history.capital, date, |row| row.change_date)?;
        let bar = self.bar(sym);
        let close = bar.and_then(|bar| bar.close_opt());
        Some(ShareCapitalView {
            symbol: sym,
            total_shares: row.total_shares,
            circulating_shares: row.circulating_shares,
            total_market_cap: market_cap(close, row.total_shares),
            circulating_market_cap: market_cap(
                close.filter(|_| {
                    row.circulating_shares > 0
                        && bar.is_some_and(|bar| bar.trade_status == TradeStatus::Trading)
                }),
                row.circulating_shares,
            ),
        })
    }

    pub fn bar(&self, sym: Symbol) -> Option<BarView> {
        let history = self.securities.get(&sym)?;
        let row = history.row_on(self.date())?;
        visible_bar(sym, &history.raw[row], &history.history[row], self.phase)
    }

    pub fn history(&self, sym: Symbol, count: usize, adj: AdjustMode) -> &[HistoryBar] {
        let Some(history) = self.securities.get(&sym) else {
            return &[];
        };
        let Some(include_today) = includes_today(self.phase) else {
            return &[];
        };
        let date = self.date();
        let end = history.raw.partition_point(|row| {
            row.trade_date < date || (include_today && row.trade_date == date)
        });
        let start = end.saturating_sub(count);
        if start == end {
            return &[];
        }
        match adj {
            AdjustMode::Raw => &history.history[start..end],
            AdjustMode::Forward => history.forward_history(start..end, date),
        }
    }

    pub fn index_bar(&self, index_id: Symbol) -> Option<IndexBarView> {
        let include_today = includes_today(self.phase)?;
        let bars = &self.indexes.get(&index_id)?.bars;
        let date = self.current_date();
        let row = bars
            .binary_search_by_key(&date, |bar| bar.trade_date)
            .ok()?;
        let mut bar = bars[row];
        if self.phase == TradingPhase::BeforeTrading {
            bar.open = Price(PRICE_NONE);
        }
        if !include_today {
            bar.high = Price(PRICE_NONE);
            bar.low = Price(PRICE_NONE);
            bar.close = Price(PRICE_NONE);
            bar.volume = QTY_NONE;
            bar.amount = Money(MONEY_NONE);
        }
        Some(bar)
    }

    pub fn index_history(&self, index_id: Symbol, count: usize) -> &[IndexBarView] {
        let Some(index) = self.indexes.get(&index_id) else {
            return &[];
        };
        let Some(include_today) = includes_today(self.phase) else {
            return &[];
        };
        let date = self.current_date();
        let end = index.bars.partition_point(|bar| {
            bar.trade_date < date || (include_today && bar.trade_date == date)
        });
        &index.bars[end.saturating_sub(count)..end]
    }
}

fn security_mut(
    securities: &mut BTreeMap<Symbol, SecurityHistory>,
    id: SecurityId,
) -> Result<&mut SecurityHistory, StoreError> {
    securities.get_mut(&symbol(id)).ok_or_else(|| {
        StoreError::InvariantViolation(format!("market data references unknown security {id}"))
    })
}

fn latest_on<T>(rows: &[T], date: TradeDate, starts: impl Fn(&T) -> TradeDate) -> Option<&T> {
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

fn security_type(kind: core::SecurityType) -> SecurityType {
    match kind {
        core::SecurityType::Stock => SecurityType::Stock,
        core::SecurityType::Etf => SecurityType::Etf,
        core::SecurityType::Index => SecurityType::Index,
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
        pre_close: Price(scaled(row.pre_close)?),
        open: Price(scaled(row.open)?),
        high: Price(scaled(row.high)?),
        low: Price(scaled(row.low)?),
        close: Price(scaled(row.close)?),
        volume: row.volume,
        amount: Money(scaled(row.amount)?),
        unit_nav: Price(PRICE_NONE),
        trade_status: match row.trade_status {
            core::TradeStatus::Trading => TradeStatus::Trading,
            core::TradeStatus::Suspended => TradeStatus::Suspended,
        },
    })
}

fn visible_bar(
    sym: Symbol,
    raw: &DailyBar,
    bar: &HistoryBar,
    phase: TradingPhase,
) -> Option<BarView> {
    let known = includes_today(phase)?;
    let price = |value| if known { value } else { Price(PRICE_NONE) };
    Some(BarView {
        symbol: sym,
        trade_date: bar.trade_date,
        pre_close: bar.pre_close,
        open: if phase == TradingPhase::BeforeTrading {
            Price(PRICE_NONE)
        } else {
            bar.open
        },
        high: price(bar.high),
        low: price(bar.low),
        close: price(bar.close),
        unit_nav: price(bar.unit_nav),
        volume: if known { bar.volume } else { QTY_NONE },
        amount: if known { bar.amount } else { Money(MONEY_NONE) },
        trade_status: bar.trade_status,
        risk_status: match raw.risk_status {
            core::RiskStatus::Normal => RiskStatus::Normal,
            core::RiskStatus::St => RiskStatus::St,
            core::RiskStatus::Delisting => RiskStatus::Delisting,
        },
        has_price_limit: raw.has_price_limit,
        limit_up: Price(to_scaled_i64(raw.limit_up, PRICE_SCALE).ok()?),
        limit_down: Price(to_scaled_i64(raw.limit_down, PRICE_SCALE).ok()?),
    })
}

fn index_bar(row: &IndexDailyBar) -> Result<IndexBarView, core::CoreError> {
    let scaled = |value| to_scaled_i64(value, PRICE_SCALE);
    Ok(IndexBarView {
        symbol: symbol(row.index_id),
        trade_date: date_int(row.trade_date),
        pre_close: Price(scaled(row.pre_close)?),
        open: Price(scaled(row.open)?),
        high: Price(scaled(row.high)?),
        low: Price(scaled(row.low)?),
        close: Price(scaled(row.close)?),
        volume: row.volume,
        amount: Money(scaled(row.amount)?),
    })
}

fn adjusted_price(price: Price, factor: i64, base: i64) -> Price {
    let numerator = i128::from(price.raw()) * i128::from(factor);
    let denominator = i128::from(base);
    let rounded = (numerator + denominator / 2) / denominator;
    i64::try_from(rounded).map_or(Price(PRICE_NONE), Price)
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
        .map_or(Money(MONEY_NONE), Money)
}
