use qsuite_strategy_sdk::*;
use std::collections::BTreeMap;

#[derive(Default)]
struct CustomStrategy {
    top_k: usize,
    max_bps: i128,
    buckets: Vec<BTreeMap<Symbol, i64>>,
}

fn tradable(bar: BarView, side: Side) -> bool {
    let price = bar.open.raw();
    bar.trade_status == TradeStatus::Trading
        && price > 0
        && (!bar.has_price_limit
            || match side {
                Side::Buy => price < bar.limit_up.raw(),
                Side::Sell => price > bar.limit_down.raw(),
            })
}

impl CustomStrategy {
    // 只在盘前权益到账后重分配送转股。按累计比例取整，同一证券各桶之和严格等于实股。
    fn reconcile(&mut self, ctx: &dyn StrategyContext) -> StrategyResult<()> {
        for bucket in &mut self.buckets {
            bucket.retain(|&symbol, qty| *qty > 0 && ctx.position(symbol).is_some());
        }
        for p in ctx.positions() {
            let sum: i128 = self
                .buckets
                .iter()
                .filter_map(|bucket| bucket.get(&p.symbol))
                .map(|&qty| i128::from(qty))
                .sum();
            let actual = i128::from(p.total_qty.raw());
            if sum == actual {
                continue;
            }
            if sum == 0 {
                return Err("无法将未知持仓分配至子桶".into());
            }
            let (mut prefix, mut allocated) = (0, 0);
            for bucket in &mut self.buckets {
                if let Some(qty) = bucket.get_mut(&p.symbol) {
                    prefix += i128::from(*qty);
                    let end = prefix * actual / sum;
                    *qty = (end - allocated) as i64;
                    allocated = end;
                }
            }
        }
        Ok(())
    }
}

impl Strategy for CustomStrategy {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "因子选股分桶滚动调仓".into(),
            version: "1.0.0".into(),
            description: "每日开盘只调一个到期子桶，按前一交易日信号等权选股，按实际成交记账。"
                .into(),
        }
    }

    fn init(
        &mut self,
        _ctx: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        let read = |key: &str, default: usize| {
            params
                .get(key)
                .map(|v| v.parse::<usize>())
                .unwrap_or(Ok(default))
                .map_err(|_| format!("无效参数 {key}"))
        };
        self.top_k = read("top_k", 20)?;
        let days = read("rebalance_days", 5)?;
        self.max_bps = read("max_total_weight_bps", 9500)? as i128;
        if self.top_k == 0 || !(1..=252).contains(&days) || self.max_bps > 10000 {
            return Err("分桶调仓参数超出范围".into());
        }
        self.buckets = vec![BTreeMap::new(); days];
        Ok(())
    }

    fn on_bar_open(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let Some(day) = ctx.trade_day_index().checked_sub(1) else {
            return Ok(());
        };
        self.reconcile(ctx)?;
        let due = &self.buckets[day % self.buckets.len()];
        let account = ctx.account();
        let cash = i128::from(account.available_cash.raw());
        let mut held = 0i128;
        let mut other = 0i128;
        let mut locked = 0i128;
        let mut sellable = BTreeMap::new();
        for p in ctx.positions() {
            let sym = p.symbol;
            let qty = due.get(&sym).copied().unwrap_or(0);
            let bar = ctx.bar(sym);
            let price = i128::from(
                bar.filter(|b| b.open.raw() > 0)
                    .map_or(p.last_price.raw(), |b| b.open.raw()),
            );
            if price <= 0 {
                return Err("持仓缺少有效估值".into());
            }
            held += price * i128::from(p.total_qty.raw());
            other += price * i128::from(p.total_qty.raw() - qty);
            let allowed = if bar.is_some_and(|b| tradable(b, Side::Sell)) {
                qty.min(p.sellable_qty.raw())
            } else {
                0
            };
            locked += price * i128::from(qty - allowed);
            if allowed > 0 {
                sellable.insert(sym, (allowed, price));
            }
        }
        let target = (held + cash + i128::from(account.frozen_cash.raw())) * self.max_bps / 10000;
        let budget = ((target / self.buckets.len() as i128).min(target - other) - locked).max(0);
        let mut scores: Vec<_> = ctx
            .factors("signal")
            .iter()
            .filter(|f| f.value.is_finite())
            .collect();
        scores.sort_by(|a, b| b.value.total_cmp(&a.value).then(a.symbol.cmp(&b.symbol)));
        let selected: Vec<_> = scores
            .into_iter()
            .filter_map(|f| {
                let sym = f.symbol;
                let bar = ctx.bar(sym)?;
                let info = ctx.security_info(sym)?;
                (tradable(bar, Side::Buy)
                    && bar.risk_status == RiskStatus::Normal
                    && (info.delist_date.is_none() || info.delist_date > ctx.current_date())
                    && (!bar.has_price_limit || bar.open.raw() > bar.limit_down.raw()))
                .then_some((sym, i128::from(bar.open.raw())))
            })
            .take(self.top_k)
            .collect();
        let per = budget / selected.len().max(1) as i128;
        let mut buys = Vec::new();
        let mut retained = 0;
        for (sym, price) in selected {
            let desired = (per / price) as i64;
            let keep = if let Some((qty, _)) = sellable.get_mut(&sym) {
                let kept = desired.min(*qty);
                *qty -= kept;
                kept
            } else {
                0
            };
            retained += price * i128::from(keep);
            if desired > keep {
                buys.push((sym, desired - keep, price));
            }
        }
        // 实际卖出和可用资金仍由撮合逐笔校验。未能按手数卖出的尾股占用本桶预算。
        let mut proceeds = 0;
        for (sym, (qty, price)) in sellable {
            let pos = ctx.position(sym).ok_or("缺少实股")?;
            let step = ctx
                .security_info(sym)
                .ok_or("缺少交易单位")?
                .order_qty_step
                .raw()
                .max(1);
            let sale = if qty == pos.sellable_qty.raw() {
                qty
            } else {
                qty / step * step
            };
            retained += price * i128::from(qty - sale);
            if sale > 0 {
                ctx.submit_order(&OrderRequest::new(
                    sym,
                    Side::Sell,
                    Qty::shares(sale),
                    OrderType::Market,
                ))?;
                proceeds += price * i128::from(sale);
            }
        }
        let mut remaining = (budget - retained).min(cash + proceeds).max(0);
        for (sym, qty, price) in buys {
            let info = ctx.security_info(sym).ok_or("缺少交易单位")?;
            let buy = round_buy_qty(
                Qty::shares(qty.min((remaining / price) as i64)),
                info.min_order_qty,
                info.order_qty_step,
            );
            if buy.raw() > 0 {
                ctx.submit_order(&OrderRequest::new(sym, Side::Buy, buy, OrderType::Market))?;
                remaining -= price * i128::from(buy.raw());
            }
        }
        Ok(())
    }

    fn on_bar_close(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let Some(day) = ctx.trade_day_index().checked_sub(1) else {
            return Ok(());
        };
        let idx = day % self.buckets.len();
        // 所有委托仅属于当日到期桶，未成交和部分成交均按实际数量更新。
        for fill in ctx.today_fills() {
            let qty = self.buckets[idx].entry(fill.symbol).or_default();
            let fill_qty = fill.qty.raw();
            match fill.side {
                Side::Buy => *qty += fill_qty,
                Side::Sell if *qty >= fill_qty => *qty -= fill_qty,
                Side::Sell => return Err("卖出超过子桶持仓".into()),
            }
        }
        Ok(())
    }
}

#[cfg(not(test))]
qsuite_strategy_sdk::export_strategy!(CustomStrategy);
