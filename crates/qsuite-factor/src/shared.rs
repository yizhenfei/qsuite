use crate::{
    CheckedFactor, ColumnBuffer, ExprEvalTiming, ExprType, FactorError, FactorOutput, FactorSpec,
    MarketPanel, Op, Shape, UniverseMask, ValueType, engine,
    typecheck::{Instruction, Program},
};
use std::{
    collections::HashMap,
    sync::{Arc, OnceLock},
};

pub trait FactorInputs: Send + Sync {
    fn factor_inputs(&self) -> (&MarketPanel, &UniverseMask);
}

pub(crate) type SharedColumn = Arc<OnceLock<Result<ColumnBuffer<f64>, FactorError>>>;

struct Plan {
    spec: FactorSpec,
    program: Program,
    shared: Vec<Option<SharedColumn>>,
}

pub struct SharedExpressions {
    inputs: Arc<dyn FactorInputs>,
    plans: Vec<Plan>,
    bytes: usize,
}

#[derive(Default)]
struct Usage {
    jobs: usize,
    last: Option<usize>,
    cost: usize,
    has_sma: bool,
    eligible: bool,
}

#[derive(Default)]
struct Interner {
    nodes: HashMap<(ExprType, Instruction), usize>,
    usage: Vec<Usage>,
}

impl Interner {
    fn record(&mut self, program: &Program, job: usize) -> Vec<usize> {
        let reachable = engine::reachable_uses(program);
        let mut mapping = Vec::with_capacity(program.nodes.len());
        for (node, uses) in program.nodes.iter().zip(reachable) {
            if uses == 0 {
                mapping.push(usize::MAX);
                continue;
            }
            let (key, cost) = match &node.instruction {
                Instruction::Constant(value) => (Instruction::Constant(*value), 0),
                Instruction::Field(field) => (Instruction::Field(*field), 0),
                Instruction::Call(op, args) => {
                    let children: Vec<_> = args.iter().map(|&i| mapping[i]).collect();
                    let weight = match op {
                        Op::CsRank | Op::TsRegBetaIf | Op::TsRank => 12usize,
                        Op::CsZscore | Op::TsSma | Op::Power => 6,
                        _ if op.rolling() => 6,
                        _ => 1,
                    };
                    (Instruction::Call(*op, children), weight)
                }
            };
            let has_sma = matches!(&key, Instruction::Call(op, children)
                if *op == Op::TsSma || children.iter().any(|&id| self.usage[id].has_sma));
            let id = *self.nodes.entry((node.ty, key)).or_insert_with(|| {
                self.usage.push(Usage {
                    cost,
                    has_sma,
                    eligible: cost > 0
                        && !has_sma
                        && node.ty.shape == Shape::Panel
                        && node.ty.value_type != ValueType::Bool,
                    ..Default::default()
                });
                self.usage.len() - 1
            });
            let usage = &mut self.usage[id];
            if usage.last != Some(job) {
                usage.last = Some(job);
                usage.jobs += 1;
            }
            mapping.push(id);
        }
        mapping
    }

    fn select(self, limit: usize) -> HashMap<usize, SharedColumn> {
        let mut children = vec![Vec::new(); self.usage.len()];
        for ((_, instr), id) in self.nodes {
            if let Instruction::Call(_, args) = instr {
                children[id] = args;
            }
        }
        let mut seen = vec![None; self.usage.len()];
        let mut candidates = Vec::new();
        for (id, usage) in self.usage.iter().enumerate() {
            if !usage.eligible || usage.jobs < 2 {
                continue;
            }
            let mut subtree = Vec::new();
            let mut stack = vec![id];
            while let Some(i) = stack.pop() {
                if seen[i] == Some(id) || self.usage[i].cost == 0 {
                    continue;
                }
                seen[i] = Some(id);
                subtree.push(i);
                stack.extend_from_slice(&children[i]);
            }
            candidates.push((id, subtree));
        }
        let mut redundant: Vec<_> = self.usage.iter().map(|u| u.jobs - 1).collect();
        let mut selected = HashMap::new();
        while selected.len() < limit {
            let best = candidates
                .iter()
                .filter(|(id, _)| redundant[*id] > 0)
                .max_by_key(|(id, nodes)| {
                    let savings = nodes
                        .iter()
                        .map(|&i| self.usage[i].cost * redundant[i].min(redundant[*id]))
                        .sum::<usize>();
                    (savings, std::cmp::Reverse(*id))
                });
            let Some((id, nodes)) = best else {
                break;
            };
            selected.insert(*id, Arc::default());
            let saved = redundant[*id];
            for &node in nodes {
                redundant[node] = redundant[node].saturating_sub(saved);
            }
        }
        selected
    }
}

impl SharedExpressions {
    pub fn new<'a>(
        inputs: Arc<dyn FactorInputs>,
        factors: impl IntoIterator<Item = &'a CheckedFactor>,
        budget_bytes: usize,
    ) -> Option<Self> {
        let (panel, _) = inputs.factor_inputs();
        let bytes = panel
            .rows()
            .checked_mul(panel.cols())?
            .checked_mul(size_of::<f64>())?;
        let limit = budget_bytes.checked_div(bytes)?;
        if limit == 0 {
            return None;
        }
        let mut interner = Interner::default();
        let mut programs = Vec::new();
        for (job, factor) in factors.into_iter().enumerate() {
            let spec = &factor.spec;
            let program =
                Program::compile_for_market(spec, &spec.effective_params, panel.market).ok()?;
            let mapping = interner.record(&program, job);
            programs.push((spec, program, mapping));
        }
        let selected = interner.select(limit);
        if selected.is_empty() {
            return None;
        }
        let plans = programs
            .into_iter()
            .map(|(spec, program, mapping)| {
                let shared = mapping
                    .into_iter()
                    .map(|id| selected.get(&id).cloned())
                    .collect();
                Plan {
                    spec: spec.clone(),
                    program,
                    shared,
                }
            })
            .collect();
        Some(Self {
            inputs,
            plans,
            bytes: bytes * selected.len(),
        })
    }

    pub fn reserved_bytes(&self) -> usize {
        self.bytes
    }

    pub fn evaluate(
        &self,
        factor: &CheckedFactor,
    ) -> Result<(FactorOutput, ExprEvalTiming), FactorError> {
        self.evaluate_inner(factor, None, None)
    }

    /// Same mask and output layout as [`crate::evaluate_on_panel_for_rows`].
    pub fn evaluate_for_rows(
        &self,
        factor: &CheckedFactor,
        rows: &[bool],
    ) -> Result<Vec<f64>, FactorError> {
        self.evaluate_rows_observed(factor, rows, None)
    }
    pub fn evaluate_rows_observed(
        &self,
        factor: &CheckedFactor,
        rows: &[bool],
        probe: Option<&crate::RankObservation>,
    ) -> Result<Vec<f64>, FactorError> {
        Ok(self.evaluate_inner(factor, Some(rows), probe)?.0.values)
    }

    fn evaluate_inner(
        &self,
        factor: &CheckedFactor,
        rows: Option<&[bool]>,
        probe: Option<&crate::RankObservation>,
    ) -> Result<(FactorOutput, ExprEvalTiming), FactorError> {
        let (panel, mask) = self.inputs.factor_inputs();
        let plan = self.plans.iter().find(|plan| plan.spec == factor.spec);
        engine::evaluate_planned(
            factor,
            panel,
            mask,
            panel.eval_start_idx,
            &panel.loaded,
            plan.map(|p| (&p.program, p.shared.as_slice())),
            rows,
            probe,
        )
    }
}
