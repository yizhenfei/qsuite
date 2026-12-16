use qsuite_strategy_sdk::*;
use std::collections::BTreeMap;

#[derive(Default)]
struct CustomStrategy {
    rebalance_days: usize,
}

impl Strategy for CustomStrategy {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "空白策略最小骨架".into(),
            version: "1.0.0".into(),
            description: "不预设因子槽位的最小策略骨架，适合编写纯量价 K 线规则或 ETF 轮动策略。"
                .into(),
        }
    }

    fn init(
        &mut self,
        _ctx: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.rebalance_days = params
            .get("rebalance_days")
            .map(String::as_str)
            .unwrap_or("20")
            .parse()
            .map_err(|_| "无效参数 rebalance_days")?;
        if self.rebalance_days == 0 {
            return Err("调仓参数超出范围".into());
        }
        Ok(())
    }

    fn on_bar_close(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        if !ctx.trade_day_index().is_multiple_of(self.rebalance_days) {
            return Ok(());
        }
        ctx.log(LogLevel::Debug, "调仓日");
        Ok(())
    }
}
qsuite_strategy_sdk::export_strategy!(CustomStrategy);
