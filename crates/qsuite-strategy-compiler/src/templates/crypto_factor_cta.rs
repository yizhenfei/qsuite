use qsuite_strategy_sdk::*;
use std::collections::BTreeMap;

#[derive(Default)]
struct CryptoFactorCta {
    symbol: Option<Symbol>,
    target_leverage_bps: i32,
    stop_loss_bps: i64,
    rebalance_bars: usize,
}

impl Strategy for CryptoFactorCta {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "加密单因子 CTA 趋势".into(),
            version: "1.0.0".into(),
            description: "读取 signal 因子槽位在主永续腿上执行有符号权重调仓（支持做多/做空），并可挂载 reduce_only 止损单。".into(),
        }
    }

    fn init(
        &mut self,
        ctx: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        let raw_sym = params
            .get("symbol")
            .map(String::as_str)
            .unwrap_or("BTCUSDT-PERP.BINANCE");
        self.symbol = Some(Symbol::parse(raw_sym).ok_or("无效标的符号")?);
        self.target_leverage_bps = params
            .get("target_leverage_bps")
            .map(String::as_str)
            .unwrap_or("10000")
            .parse()
            .map_err(|_| "无效参数 target_leverage_bps")?;
        self.stop_loss_bps = params
            .get("stop_loss_bps")
            .map(String::as_str)
            .unwrap_or("300")
            .parse()
            .map_err(|_| "无效参数 stop_loss_bps")?;
        self.rebalance_bars = params
            .get("rebalance_bars")
            .map(String::as_str)
            .unwrap_or("1")
            .parse()
            .map_err(|_| "无效参数 rebalance_bars")?;
        if self.rebalance_bars == 0 || !(0..=100_000).contains(&self.target_leverage_bps) {
            return Err("CTA 参数超出范围".into());
        }
        let _ = ctx;
        Ok(())
    }

    fn on_bar_open(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let Some(sym) = self.symbol else {
            return Ok(());
        };
        if !ctx.trade_day_index().is_multiple_of(self.rebalance_bars) {
            return Ok(());
        }
        let Some(sig) = ctx.factor("signal", sym).filter(|v| v.is_finite()) else {
            return Ok(());
        };
        let clamped = sig.clamp(-1.0, 1.0);
        let weight_bps = (clamped * self.target_leverage_bps as f64).round() as i32;
        ctx.order_target_weight_bps(sym, weight_bps, OrderType::Market)?;

        if self.stop_loss_bps > 0
            && let Some(pos) = ctx.position(sym)
            && !pos.total_qty.is_zero()
            && !pos.avg_cost.is_none()
            && let Ok(abs_qty) = pos.total_qty.abs()
        {
            let is_long = pos.total_qty.is_positive();
            let stop_mult = if is_long {
                10_000 - self.stop_loss_bps
            } else {
                10_000 + self.stop_loss_bps
            };
            if let Ok(trigger_price) = pos.avg_cost.checked_mul_bps(stop_mult) {
                let side = if is_long { Side::Sell } else { Side::Buy };
                let req = OrderRequest::new(
                    sym,
                    side,
                    abs_qty,
                    OrderType::StopMarket { trigger_price },
                )
                .with_reduce_only(true)
                .with_tag("stop_loss");
                let _ = ctx.submit_order(&req);
            }
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(CryptoFactorCta);
