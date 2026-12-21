use qsuite_strategy_sdk::*;
use std::collections::BTreeMap;

#[derive(Default)]
struct CryptoFundingArb {
    spot_symbol: Option<Symbol>,
    perp_symbol: Option<Symbol>,
    enter_rate_bps: f64,
    exit_rate_bps: f64,
    active: bool,
}

impl Strategy for CryptoFundingArb {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "加密期现资金费率套利".into(),
            version: "1.0.0".into(),
            description: "当永续资金费率高于阈值时，50% 现金买入现货 + 50% 保证金开等量永续空单赚取资金费；费率回落时通过 reduce_only 平仓。".into(),
        }
    }

    fn init(
        &mut self,
        _ctx: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        let spot = params
            .get("spot_symbol")
            .map(String::as_str)
            .unwrap_or("BTCUSDT.BINANCE");
        let perp = params
            .get("perp_symbol")
            .map(String::as_str)
            .unwrap_or("BTCUSDT-PERP.BINANCE");
        self.spot_symbol = Some(Symbol::parse(spot).ok_or("无效现货符号")?);
        self.perp_symbol = Some(Symbol::parse(perp).ok_or("无效永续符号")?);
        self.enter_rate_bps = params
            .get("enter_rate_bps")
            .map(String::as_str)
            .unwrap_or("1.0")
            .parse()
            .map_err(|_| "无效参数 enter_rate_bps")?;
        self.exit_rate_bps = params
            .get("exit_rate_bps")
            .map(String::as_str)
            .unwrap_or("0.0")
            .parse()
            .map_err(|_| "无效参数 exit_rate_bps")?;
        Ok(())
    }

    fn on_bar_open(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let (Some(spot), Some(perp)) = (self.spot_symbol, self.perp_symbol) else {
            return Ok(());
        };
        let Some(rate) = ctx.crypto_quote(perp).and_then(|q| q.funding_rate_opt()) else {
            return Ok(());
        };
        let rate_bps = rate * 10_000.0;
        if !self.active && rate_bps >= self.enter_rate_bps {
            ctx.order_target_weight_bps(spot, 4_500, OrderType::Market)?;
            ctx.order_target_weight_bps(perp, -4_500, OrderType::Market)?;
            self.active = true;
        } else if self.active && rate_bps <= self.exit_rate_bps {
            if let Some(pos) = ctx.position(spot)
                && pos.total_qty.is_positive()
            {
                let req = OrderRequest::new(spot, Side::Sell, pos.total_qty, OrderType::Market)
                    .with_reduce_only(true);
                let _ = ctx.submit_order(&req);
            }
            if let Some(pos) = ctx.position(perp)
                && pos.total_qty.is_negative()
                && let Ok(abs_qty) = pos.total_qty.abs()
            {
                let req = OrderRequest::new(perp, Side::Buy, abs_qty, OrderType::Market)
                    .with_reduce_only(true);
                let _ = ctx.submit_order(&req);
            }
            self.active = false;
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(CryptoFundingArb);
