use qsuite_strategy_sdk::*;

#[derive(StrategyParams)]
struct Params {
    #[param(default = "BTCUSDT-PERP.BINANCE", desc = "交易主永续腿标的")]
    symbol: Symbol,
    #[param(default = 10000, range = 0..=100000, desc = "目标杠杆上限（万分比，10000 = 1x）")]
    target_leverage_bps: i32,
    #[param(default = 300, range = 0..=10000, desc = "开仓止损幅度（基点，0 为关闭）")]
    stop_loss_bps: i64,
    #[param(default = 1, range = 1..=1000, desc = "调仓间隔 Bar 数")]
    rebalance_bars: usize,
}

#[derive(Default)]
struct CryptoFactorCta {
    params: Params,
}

impl Strategy for CryptoFactorCta {
    type Params = Params;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "加密单因子 CTA 趋势".into(),
            version: "1.0.0".into(),
            description: "读取 signal 因子槽位在主永续腿上执行有符号权重调仓（支持做多/做空），并可挂载 reduce_only 止损单。".into(),
        }
    }

    fn init(&mut self, _ctx: &mut InitContext<'_>, params: Self::Params) -> StrategyResult<()> {
        self.params = params;
        Ok(())
    }

    fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        let sym = self.params.symbol;
        if !ctx
            .trade_day_index()
            .is_multiple_of(self.params.rebalance_bars)
        {
            return Ok(());
        }
        let Some(sig) = ctx.factor("signal", sym).filter(|v| v.is_finite()) else {
            return Ok(());
        };
        let clamped = sig.clamp(-1.0, 1.0);
        let weight_bps = (clamped * self.params.target_leverage_bps as f64).round() as i32;
        ctx.order_target_weight_bps(sym, weight_bps, OrderType::Market)?;

        if self.params.stop_loss_bps > 0
            && let Some(pos) = ctx.position(sym)
            && !pos.total_qty.is_zero()
            && !pos.avg_cost.is_none()
            && let Ok(abs_qty) = pos.total_qty.abs()
        {
            let is_long = pos.total_qty.is_positive();
            let stop_mult = if is_long {
                10_000 - self.params.stop_loss_bps
            } else {
                10_000 + self.params.stop_loss_bps
            };
            if let Ok(trigger_price) = pos.avg_cost.checked_mul_bps(stop_mult) {
                let side = if is_long { Side::Sell } else { Side::Buy };
                let req =
                    OrderRequest::new(sym, side, abs_qty, OrderType::StopMarket { trigger_price })
                        .with_reduce_only(true)
                        .with_tag("stop_loss");
                let _ = ctx.submit_order(&req);
            }
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(CryptoFactorCta);
