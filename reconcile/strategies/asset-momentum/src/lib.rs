use jq_strategy_common::{
    MIN_TRADE, cash, commission, execution_price, held, lots, metadata, open_equity,
    rotation_budget, sell_qty, submit_qty, tradable, trading_history, value,
};
use qsuite_strategy_sdk::{
    BarView, HistoryBar, SecurityType, Side, Strategy, StrategyContext, StrategyMeta,
    StrategyResult, Symbol,
};

const ASSETS: [&str; 6] = [
    "159915.SZ",
    "512100.SH",
    "512890.SH",
    "513100.SH",
    "518880.SH",
    "511260.SH",
];
const SLOTS: usize = 2;

#[derive(Default)]
struct AssetMomentum;

fn score(rows: &[HistoryBar]) -> f64 {
    let prices: Vec<_> = rows
        .iter()
        .map(|bar| (bar.close.raw() as f64).ln())
        .collect();
    let n = prices.len() as f64;
    let center = (n - 1.0) * 0.5;
    let mean = prices.iter().sum::<f64>() / n;
    let samples = prices
        .iter()
        .enumerate()
        .map(|(i, y)| (i as f64 - center, y - mean));
    let variance = samples.clone().map(|(_, y)| y * y).sum::<f64>();
    if rows.iter().all(|bar| bar.close == rows[0].close) || variance == 0.0 {
        return 0.0;
    }
    let slope = samples.clone().map(|(x, y)| x * y).sum::<f64>()
        / samples.clone().map(|(x, _)| x * x).sum::<f64>();
    let residual = samples.map(|(x, y)| (y - slope * x).powi(2)).sum::<f64>();
    (slope * 250.0).exp_m1() * (1.0 - residual / variance).clamp(0.0, 1.0)
}

fn listed_quote(ctx: &dyn StrategyContext, symbol: Symbol) -> Option<BarView> {
    let info = ctx.security_info(symbol)?;
    let date = ctx.current_date();
    if info.security_type != SecurityType::Etf
        || info.list_date > date
        || (!info.delist_date.is_none() && info.delist_date <= date)
    {
        return None;
    }
    tradable(ctx, symbol)
}

impl Strategy for AssetMomentum {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("大类资产动量轮动ETF-v1", "12_a10791da")
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        if !ctx.is_week_start() {
            return Ok(());
        }
        let cash_etf = Symbol::from_str("511880.SH");
        let mut ranked: Vec<_> = ASSETS
            .into_iter()
            .filter_map(|code| {
                let symbol = Symbol::from_str(code);
                let bar = listed_quote(ctx, symbol)?;
                let momentum = score(&trading_history(ctx, symbol, 20)?);
                (momentum.is_finite() && momentum > 0.0).then_some((bar, momentum))
            })
            .collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1));

        let equity = open_equity(ctx);
        let reserve = equity / 200;
        let slot = (equity - reserve) / SLOTS as i128;
        let mut targets: Vec<_> = ranked
            .into_iter()
            .take(SLOTS)
            .map(|(bar, _)| (bar, slot))
            .collect();
        let vacancies = SLOTS - targets.len();
        if vacancies > 0
            && let Some(bar) = listed_quote(ctx, cash_etf)
        {
            targets.push((bar, slot * vacancies as i128));
        }

        let positions = ctx.positions().to_vec();
        if positions.len() == targets.len()
            && targets.iter().all(|(bar, _)| held(ctx, bar.symbol) > 0)
        {
            return Ok(());
        }

        let mut available = cash(ctx);
        let mut sales = Vec::new();
        for pos in positions {
            let Some(bar) = tradable(ctx, pos.symbol) else {
                continue;
            };
            let target = targets
                .iter()
                .find(|(target, _)| target.symbol == pos.symbol)
                .map_or(0, |(_, amount)| *amount);
            let qty = sell_qty(pos, bar.open, target);
            if value(qty, bar.open) >= MIN_TRADE {
                submit_qty(ctx, pos.symbol, Side::Sell, qty)?;
                let proceeds = value(qty, execution_price(ctx, bar, false, 5));
                available += proceeds - commission(proceeds, 2);
                sales.push((pos.symbol, qty));
            }
        }

        for (bar, target) in targets {
            let sold = sales
                .iter()
                .find(|(symbol, _)| *symbol == bar.symbol)
                .map_or(0, |(_, qty)| *qty);
            let held = held(ctx, bar.symbol) - sold;
            let need = target - value(held, bar.open);
            let budget = rotation_budget(available - reserve, bar.symbol == cash_etf);
            let qty = lots(need.min(budget), bar.open);
            if value(qty, bar.open) >= MIN_TRADE {
                submit_qty(ctx, bar.symbol, Side::Buy, qty)?;
                let cost = value(qty, execution_price(ctx, bar, true, 5));
                available -= cost + commission(cost, 2);
            }
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(AssetMomentum);
