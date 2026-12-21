use std::{collections::BTreeMap, fs, path::Path};

use qsuite_strategy_sdk::{
    BarView, DateInt, OrderRequest, OrderType, PositionView, Price, Qty, RiskStatus, Side,
    StrategyContext, StrategyResult, Symbol,
};

use crate::{cash, daily::date, value};

pub fn read_input(params: &BTreeMap<String, String>, file: &str) -> StrategyResult<String> {
    let dir = params.get("input_dir").ok_or("input_dir is required")?;
    let path = Path::new(dir).join(file);
    fs::read_to_string(&path).map_err(|err| format!("{}: {err}", path.display()))
}

pub fn parse_date(text: &str) -> Option<DateInt> {
    let (year, rest) = text.split_once('-')?;
    let (month, day) = rest.split_once('-')?;
    DateInt::from_ymd(year.parse().ok()?, month.parse().ok()?, day.parse().ok()?)
}

pub fn calendar_days_between(start: DateInt, end: DateInt) -> Option<i64> {
    Some((date(end)? - date(start)?).num_days())
}

#[derive(Default)]
struct Flags {
    st: Vec<DateInt>,
    limit_hits: Vec<DateInt>,
}

#[derive(Default)]
pub struct StockFlags(BTreeMap<Symbol, Flags>);

impl StockFlags {
    pub fn load(params: &BTreeMap<String, String>) -> StrategyResult<Self> {
        let mut flags_by_symbol = BTreeMap::<Symbol, Flags>::new();
        for line in read_input(params, "stock_flags.csv")?.lines() {
            let mut fields = line.split(',');
            let date = fields
                .next()
                .and_then(parse_date)
                .ok_or("invalid stock flag date")?;
            let symbol = fields
                .next()
                .and_then(Symbol::parse)
                .ok_or("invalid stock flag symbol")?;
            let flags = flags_by_symbol.entry(symbol).or_default();
            if fields.next() == Some("1") {
                flags.st.push(date);
            }
            if fields.next() == Some("1") {
                flags.limit_hits.push(date);
            }
        }
        for flags in flags_by_symbol.values_mut() {
            flags.st.sort_unstable();
            flags.limit_hits.sort_unstable();
        }
        Ok(Self(flags_by_symbol))
    }

    pub fn is_st(&self, symbol: Symbol, day: DateInt) -> bool {
        self.0
            .get(&symbol)
            .is_some_and(|flags| flags.st.binary_search(&day).is_ok())
    }

    pub fn hit_limit(&self, symbol: Symbol, from: DateInt, to: DateInt) -> bool {
        self.0.get(&symbol).is_some_and(|flags| {
            let index = flags.limit_hits.partition_point(|date| *date < from);
            flags.limit_hits.get(index).is_some_and(|&date| date <= to)
        })
    }
}

#[derive(Default)]
pub struct IndexSnapshots(BTreeMap<DateInt, Vec<Symbol>>);

impl IndexSnapshots {
    pub fn load(params: &BTreeMap<String, String>, index: &str) -> StrategyResult<Self> {
        let mut snapshots = BTreeMap::new();
        for line in read_input(params, &format!("{index}.csv"))?.lines() {
            let (date, members) = line.split_once(',').ok_or("missing index snapshot")?;
            let date = parse_date(date).ok_or("invalid index snapshot date")?;
            let members = members
                .split(',')
                .map(str::parse)
                .collect::<Result<_, _>>()?;
            snapshots.insert(date, members);
        }
        Ok(Self(snapshots))
    }

    pub fn on(&self, date: DateInt) -> &[Symbol] {
        self.0
            .range(..=date)
            .next_back()
            .map_or(&[], |(_, row)| row)
    }
}

pub fn sector(ctx: &dyn StrategyContext, symbol: Symbol) -> Option<[u8; 16]> {
    ctx.industry(symbol)
        .filter(|industry| industry.sector_len > 0)
        .map(|industry| industry.sector_code)
}

pub fn sh_sz(symbol: Symbol) -> bool {
    symbol.as_str().ends_with(".SH") || symbol.as_str().ends_with(".SZ")
}

pub fn can_buy(bar: BarView) -> bool {
    bar.risk_status == RiskStatus::Normal
        && (!bar.has_price_limit || bar.open.raw() < bar.limit_up.raw())
}

pub fn can_sell(bar: BarView) -> bool {
    !bar.has_price_limit || bar.open.raw() > bar.limit_down.raw()
}

fn round_qty(qty: i64, minimum: i64, step: i64) -> i64 {
    if qty < minimum {
        0
    } else {
        minimum + (qty - minimum) / step * step
    }
}

pub fn lot_qty(ctx: &dyn StrategyContext, symbol: Symbol, qty: i64) -> i64 {
    ctx.security_info(symbol).map_or(0, |info| {
        round_qty(
            qty,
            crate::whole(info.min_order_qty),
            crate::whole(info.order_qty_step),
        )
    })
}

pub fn commission_raw(amount: i128, rate_ppm: i128) -> i128 {
    rate_raw(amount, rate_ppm).max(50_000)
}

fn rate_raw(amount: i128, rate_ppm: i128) -> i128 {
    (amount * rate_ppm + 500_000) / 1_000_000
}

pub struct OpenOrders {
    pub available: i128,
    pub commission_ppm: i128,
    pub stamp_ppm: i128,
    pub slippage_bps: i128,
}

impl OpenOrders {
    pub fn new(
        ctx: &dyn StrategyContext,
        commission_ppm: i128,
        stamp_ppm: i128,
        bps: i128,
    ) -> Self {
        Self {
            available: cash(ctx),
            commission_ppm,
            stamp_ppm,
            slippage_bps: bps,
        }
    }

    pub fn price(&self, ctx: &dyn StrategyContext, bar: BarView, side: Side) -> Price {
        crate::execution_price(ctx, bar, side == Side::Buy, self.slippage_bps)
    }

    pub fn sell(
        &mut self,
        ctx: &mut dyn StrategyContext,
        bar: BarView,
        position: PositionView,
        qty: i64,
        kind: OrderType,
    ) -> StrategyResult<()> {
        let qty = qty.min(crate::whole(position.sellable_qty));
        if qty <= 0 || !can_sell(bar) {
            return Ok(());
        }
        ctx.submit_order(&OrderRequest::new(
            bar.symbol,
            Side::Sell,
            Qty::shares(qty),
            kind,
        ))?;
        let amount = value(qty, self.price(ctx, bar, Side::Sell));
        self.available +=
            amount - commission_raw(amount, self.commission_ppm) - rate_raw(amount, self.stamp_ppm);
        Ok(())
    }

    pub fn buy(
        &mut self,
        ctx: &mut dyn StrategyContext,
        bar: BarView,
        desired: i64,
        kind: OrderType,
    ) -> StrategyResult<i64> {
        if (bar.has_price_limit && bar.open.raw() >= bar.limit_up.raw()) || desired <= 0 {
            return Ok(0);
        }
        let price = self.price(ctx, bar, Side::Buy);
        let budget = (self.available - 50_000)
            .min(self.available * 1_000_000 / (1_000_000 + self.commission_ppm))
            .max(0);
        let affordable = i64::try_from(budget / i128::from(price.raw())).unwrap_or(i64::MAX);
        let qty = lot_qty(ctx, bar.symbol, desired.min(affordable));
        if qty > 0 {
            ctx.submit_order(&OrderRequest::new(
                bar.symbol,
                Side::Buy,
                Qty::shares(qty),
                kind,
            ))?;
            let amount = value(qty, price);
            self.available -= amount + commission_raw(amount, self.commission_ppm);
        }
        Ok(qty)
    }
}
