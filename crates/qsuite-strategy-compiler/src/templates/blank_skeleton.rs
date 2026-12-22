use qsuite_strategy_sdk::*;

#[derive(StrategyParams)]
struct Params {
    #[param(default = 20, range = 1..=252, desc = "调仓间隔交易日数")]
    rebalance_days: usize,
}

#[derive(Default)]
struct CustomStrategy {
    params: Params,
}

impl Strategy for CustomStrategy {
    type Params = Params;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "空白策略最小骨架".into(),
            version: "1.0.0".into(),
            description: "不预设因子槽位的最小策略骨架，适合编写纯量价 K 线规则或 ETF 轮动策略。"
                .into(),
        }
    }

    fn init(&mut self, _ctx: &mut InitContext<'_>, params: Self::Params) -> StrategyResult<()> {
        self.params = params;
        Ok(())
    }

    fn on_bar_close(&mut self, ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
        if !ctx
            .trade_day_index()
            .is_multiple_of(self.params.rebalance_days)
        {
            return Ok(());
        }
        ctx.log(LogLevel::Debug, "调仓日");
        Ok(())
    }
}
qsuite_strategy_sdk::export_strategy!(CustomStrategy);
