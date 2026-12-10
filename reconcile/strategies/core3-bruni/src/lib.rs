use std::collections::BTreeMap;

use jq_strategy_common::{core3::Core3, metadata};
use qsuite_strategy_sdk::{Strategy, StrategyContext, StrategyMeta, StrategyResult};

#[derive(Default)]
struct Plugin(Core3<true>);

impl Strategy for Plugin {
    fn metadata(&self) -> StrategyMeta {
        metadata("qfactor_lim_veto_core3_bruni", "01_45a60f82")
    }

    fn init(
        &mut self,
        _: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.0.init(params)
    }

    fn on_bar_open(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.0.on_bar_open(ctx)
    }
}

qsuite_strategy_sdk::export_strategy!(Plugin);
