use qsuite_strategy_sdk::*;

#[derive(StrategyParams)]
struct Params {
    #[param(default = "BTCUSDT.BINANCE", desc = "现货腿标的")]
    spot_symbol: Symbol,
    #[param(default = "BTCUSDT-PERP.BINANCE", desc = "永续合约腿标的")]
    perp_symbol: Symbol,
    #[param(default = 1.0, range = -1000.0..=1000.0, desc = "开仓资金费率阈值（基点，如 1.0 = 0.01%）")]
    enter_rate_bps: f64,
    #[param(default = 0.0, range = -1000.0..=1000.0, desc = "平仓资金费率阈值（基点）")]
    exit_rate_bps: f64,
}

#[derive(Default)]
struct CryptoFundingArb {
    params: Params,
    active: bool,
}

impl Strategy for CryptoFundingArb {
    type Params = Params;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "加密期现资金费率套利".into(),
            version: "1.0.0".into(),
            description: "当永续资金费率高于阈值时，50% 现金买入现货 + 50% 保证金开等量永续空单赚取资金费；费率回落时通过 reduce_only 平仓。".into(),
        }
    }

    fn init(&mut self, _ctx: &mut InitContext<'_>, params: Self::Params) -> StrategyResult<()> {
        self.params = params;
        Ok(())
    }

    fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        let spot = self.params.spot_symbol;
        let perp = self.params.perp_symbol;
        let Some(rate) = ctx.crypto_quote(perp).and_then(|q| q.funding_rate_opt()) else {
            return Ok(());
        };
        let rate_bps = rate * 10_000.0;
        if !self.active && rate_bps >= self.params.enter_rate_bps {
            ctx.order_target_weight_bps(spot, 4_500, OrderType::Market)?;
            ctx.order_target_weight_bps(perp, -4_500, OrderType::Market)?;
            self.active = true;
        } else if self.active && rate_bps <= self.params.exit_rate_bps {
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
