use super::*;
use std::collections::HashMap;

#[derive(Default)]
pub(super) struct StreamState {
    pub(super) continuing: bool,
    pub(super) sma: HashMap<usize, ts_ops::SmaState>,
}

/// 对同一行情面板按时间顺序输出连续的因子值。每个起点有独立的递推状态。
pub struct FactorStream<'a> {
    panel: &'a MarketPanel,
    mask: &'a UniverseMask,
    program: Program,
    next: usize,
    initial_warmup: usize,
    rolling_warmup: usize,
    state: StreamState,
}

impl<'a> FactorStream<'a> {
    pub fn new(
        checked: &CheckedFactor,
        panel: &'a MarketPanel,
        mask: &'a UniverseMask,
        start: usize,
    ) -> Result<Self, FactorError> {
        validate_panel(panel, mask, start)?;
        let program = Program::compile_for_market(
            &checked.spec,
            &checked.spec.effective_params,
            panel.market,
        )?;
        let warmup = checked.warmup_days;
        let (uses, first) = node_plan(&program, program.output, warmup, panel.market, true, |_| {
            false
        });
        let mut state = StreamState::default();
        for (id, node) in program.nodes.iter().enumerate() {
            if uses[id] > 0
                && let Instruction::Call(Op::TsSma, args) = &node.instruction
                && program.nodes[args[1]].instruction != program.nodes[args[2]].instruction
            {
                state.sma.insert(
                    id,
                    ts_ops::SmaState {
                        lag: warmup - first[id],
                        values: Vec::new(),
                    },
                );
            }
        }
        let rolling_warmup = warmup - first.into_iter().min().unwrap_or(warmup);
        Ok(Self {
            panel,
            mask,
            program,
            next: start,
            initial_warmup: warmup,
            rolling_warmup,
            state,
        })
    }

    pub fn depends_on_start(&self) -> bool {
        !self.state.sma.is_empty()
    }

    /// 计算从当前位置到 end（不含）的逐日、逐证券数值。调用失败后应丢弃此流。
    pub fn advance(&mut self, end: usize) -> Result<Vec<f64>, FactorError> {
        if end < self.next || end > self.panel.rows() {
            return Err(FactorError::DataError("invalid factor stream range".into()));
        }
        if end == self.next {
            return Ok(Vec::new());
        }
        let warmup = if self.state.continuing {
            self.rolling_warmup
        } else {
            self.initial_warmup
        };
        let offset = self.next.saturating_sub(warmup);
        let execution = Execution {
            program: &self.program,
            datasets: &self.panel.loaded,
            cross: CrossSection::new(self.panel, self.mask, offset),
            start_idx: self.next - offset,
            rows: end - offset,
            cols: self.panel.cols(),
            shared: &[],
        };
        let data = execution.run(
            self.program.output,
            true,
            &mut ExprEvalTiming::default(),
            Some(&mut self.state),
            None,
        )?;
        let values = execution.output_values(data);
        self.next = end;
        self.state.continuing = true;
        Ok(values)
    }
}
