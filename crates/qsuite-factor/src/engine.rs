use crate::shared::SharedColumn;
use crate::typecheck::{Instruction, Program, max_window_for_market, sma_warmup_for_market};
use crate::{
    BoolVal, BuiltinField, CheckedFactor, ColumnBuffer, ExprType, FactorError, FactorSpec,
    LoadedColumns, MarketPanel, Op, Shape, UniverseMask, ValueType, check_factor, ops, ts_ops,
};
use qsuite_core::{BarTime, MarketDomain, SecurityId, TradeDate};
use std::time::{Duration, Instant};

mod observation;
pub use observation::{RankObservation, RankSample};
use std::sync::atomic::Ordering::Relaxed;
mod stream;
pub use stream::FactorStream;

pub(crate) enum Values<'a, T> {
    Borrowed(&'a ColumnBuffer<T>, usize),
    Owned(Vec<T>),
}
impl<T> Values<'_, T> {
    fn matches(&self, len: usize, width: usize, panel_rows: usize) -> bool {
        match self {
            Self::Borrowed(v, _) => v.len() == panel_rows * width && v.cols() == width,
            Self::Owned(v) => v.len() == len,
        }
    }
    pub(crate) fn row(&self, t: usize, width: usize) -> &[T] {
        match self {
            Self::Borrowed(v, offset) => v.row(t + offset),
            Self::Owned(v) => &v[t * width..(t + 1) * width],
        }
    }
}

#[derive(Debug, Clone)]
pub struct FactorOutput {
    pub bar_times: Vec<BarTime>,
    pub asset_ids: Vec<String>,
    pub securities: Vec<SecurityId>,
    pub values: Vec<f64>,
}

impl FactorOutput {
    pub fn cn_a_dates(&self) -> Vec<TradeDate> {
        self.bar_times
            .iter()
            .map(|bt| bt.to_cn_a_trade_date().expect("cn_a bar_time"))
            .collect()
    }
}

#[derive(Debug, Clone)]
pub struct OpTiming {
    pub op: Op,
    pub calls: usize,
    pub total: Duration,
}

#[derive(Debug, Clone, Default)]
pub struct ExprEvalTiming {
    pub total: Duration,
    pub compile: Duration,
    pub execute: Duration,
    pub slice_output: Duration,
    pub executed_nodes: usize,
    pub shared_hits: usize,
    pub shared_builds: usize,
    pub op_timings: Vec<OpTiming>,
}

enum Data<'a> {
    Numeric(Values<'a, f64>),
    Boolean(Values<'a, BoolVal>),
}
impl<'a> Data<'a> {
    fn field(
        f: BuiltinField,
        datasets: &'a LoadedColumns,
        offset: usize,
    ) -> Result<Self, FactorError> {
        let missing = || {
            FactorError::DataError(format!(
                "field '{}' is not loaded in pruned dataset",
                f.as_str()
            ))
        };
        if let Some(values) = datasets.boolean.get(&f) {
            return Ok(Self::Boolean(Values::Borrowed(values, offset)));
        }
        Ok(Self::Numeric(Values::Borrowed(
            datasets.numeric.get(&f).ok_or_else(missing)?,
            offset,
        )))
    }
    fn numbers(&self) -> &Values<'_, f64> {
        match self {
            Self::Numeric(v) => v,
            _ => unreachable!(),
        }
    }
    fn matches(&self, len: usize, width: usize, panel_rows: usize) -> bool {
        match self {
            Self::Numeric(v) => v.matches(len, width, panel_rows),
            Self::Boolean(v) => v.matches(len, width, panel_rows),
        }
    }
}
struct Input<'a> {
    ty: ExprType,
    data: &'a Data<'a>,
    cols: usize,
}
impl<'a> Input<'a> {
    fn rows<T: Copy>(&self, v: &'a Values<'a, T>, rows: usize) -> ts_ops::Rows<'a, T> {
        match self.ty.shape {
            Shape::Panel => ts_ops::Rows::Panel(v),
            Shape::Series => ts_ops::Rows::Shared((0..rows).map(|t| v.row(t, 1)[0]).collect()),
            Shape::Scalar => ts_ops::Rows::Shared(vec![v.row(0, 1)[0]; rows]),
        }
    }
    fn numeric_rows(&self, rows: usize) -> ts_ops::Rows<'a, f64> {
        self.rows(self.data.numbers(), rows)
    }
    fn boolean_rows(&self, rows: usize) -> ts_ops::Rows<'a, BoolVal> {
        let Data::Boolean(v) = self.data else {
            unreachable!()
        };
        self.rows(v, rows)
    }
    fn row<T>(&self, v: &'a Values<'a, T>, t: usize) -> &'a [T] {
        match self.ty.shape {
            Shape::Scalar => v.row(0, 1),
            Shape::Series => v.row(t, 1),
            Shape::Panel => v.row(t, self.cols),
        }
    }
    fn numbers(&self, t: usize) -> &'a [f64] {
        self.row(self.data.numbers(), t)
    }
    fn booleans(&self, t: usize) -> &'a [BoolVal] {
        let Data::Boolean(v) = self.data else {
            unreachable!()
        };
        self.row(v, t)
    }
}

fn at<T: Copy>(row: &[T], i: usize) -> T {
    row[if row.len() == 1 { 0 } else { i }]
}

fn binary<T: Copy, U>(out: &mut Vec<U>, a: &[T], b: &[T], op: impl Fn(T, T) -> U) {
    match (a, b) {
        ([x], _) => out.extend(b.iter().map(|&y| op(*x, y))),
        (_, [y]) => out.extend(a.iter().map(|&x| op(x, *y))),
        _ => out.extend(a.iter().zip(b).map(|(&x, &y)| op(x, y))),
    }
}

fn pointwise(
    op: Op,
    args: &[Input<'_>],
    rows: std::ops::Range<usize>,
    width: usize,
    mask: &UniverseMask,
    offset: usize,
    out: &mut Vec<f64>,
) {
    use Op::*;
    out.reserve(rows.end * width);
    out.resize(rows.start * width, f64::NAN);
    for t in rows {
        let numbers = |i: usize| args[i].numbers(t);
        match op {
            Where => {
                let (cond, x, y) = (args[0].booleans(t), numbers(1), numbers(2));
                out.extend((0..width).map(|i| match at(cond, i) {
                    BoolVal::Missing => f64::NAN,
                    BoolVal::True => at(x, i),
                    BoolVal::False => at(y, i),
                }));
            }
            FillNan => {
                let (x, y) = (numbers(0), numbers(1));
                let panel = args.iter().any(|a| a.ty.shape == Shape::Panel);
                let universe = panel.then(|| mask.row(t + offset));
                out.extend((0..width).map(|i| {
                    let value = at(x, i);
                    if value.is_nan() && universe.is_none_or(|m| m[i]) {
                        at(y, i)
                    } else {
                        value
                    }
                }));
            }
            Clip => {
                let (x, y, z) = (numbers(0), numbers(1), numbers(2));
                out.extend((0..width).map(|i| ops::numeric(Clip, at(x, i), at(y, i), at(z, i))));
            }
            Add => binary(out, numbers(0), numbers(1), |x, y| {
                ops::numeric(Add, x, y, 0.0)
            }),
            Sub => binary(out, numbers(0), numbers(1), |x, y| {
                ops::numeric(Sub, x, y, 0.0)
            }),
            Mul => binary(out, numbers(0), numbers(1), |x, y| {
                ops::numeric(Mul, x, y, 0.0)
            }),
            SafeDiv => binary(out, numbers(0), numbers(1), |x, y| {
                ops::numeric(SafeDiv, x, y, 0.0)
            }),
            _ if args.len() == 1 => {
                out.extend(numbers(0).iter().map(|&x| ops::numeric(op, x, 0.0, 0.0)))
            }
            _ => binary(out, numbers(0), numbers(1), |x, y| {
                ops::numeric(op, x, y, 0.0)
            }),
        }
    }
}

#[derive(Default)]
struct Pool {
    numeric: Vec<Vec<f64>>,
    boolean: Vec<Vec<BoolVal>>,
}
impl Pool {
    fn recycle(&mut self, data: Data<'_>) {
        match data {
            Data::Numeric(Values::Owned(mut v)) if v.capacity() > 1 => {
                v.clear();
                self.numeric.push(v);
            }
            Data::Boolean(Values::Owned(mut v)) => {
                v.clear();
                self.boolean.push(v);
            }
            _ => (),
        }
    }
}
struct CrossSection<'a> {
    market: MarketDomain,
    offset: usize,
    calendar_offset: usize,
    mask: &'a UniverseMask,
    selected_rows: Option<&'a [bool]>,
    adj_factor: &'a ColumnBuffer<f64>,
    sector_group: &'a ColumnBuffer<u16>,
    industry_group: &'a ColumnBuffer<u16>,
    subindustry_group: &'a ColumnBuffer<u16>,
}

fn execute_call(
    op: Op,
    args: &[Input<'_>],
    ty: ValueType,
    (len, width, first): (usize, usize, usize),
    cross: &CrossSection<'_>,
    pool: &mut Pool,
    carry: Option<&mut ts_ops::SmaState>,
) -> Data<'static> {
    use Op::*;
    if ty == ValueType::Bool {
        let mut out = pool.boolean.pop().unwrap_or_default();
        out.reserve(len);
        out.resize(first * width, BoolVal::Missing);
        for t in first..len.checked_div(width).unwrap_or(0) {
            match op {
                Not => out.extend(
                    args[0]
                        .booleans(t)
                        .iter()
                        .map(|&x| ops::logic(Not, x, BoolVal::False)),
                ),
                And | Or => binary(
                    &mut out,
                    args[0].booleans(t),
                    args[1].booleans(t),
                    |x, y| ops::logic(op, x, y),
                ),
                _ => binary(&mut out, args[0].numbers(t), args[1].numbers(t), |x, y| {
                    ops::compare(op, x, y)
                }),
            }
        }
        return Data::Boolean(Values::Owned(out));
    }
    let mut out = pool.numeric.pop().unwrap_or_default();
    if op == ToRawNumber {
        let arg0_vt = args[0].ty.value_type;
        let input = args[0].data.numbers();
        out.reserve(len);
        out.resize(first * width, f64::NAN);
        for t in first..len.checked_div(width).unwrap_or(0) {
            let row = input.row(t, width);
            if args[0].ty.shape == Shape::Panel
                && matches!(arg0_vt, ValueType::AdjPrice | ValueType::AdjVolume)
            {
                out.extend(
                    row.iter()
                        .zip(cross.adj_factor.row(t + cross.offset))
                        .map(|(&v, &factor)| ops::rescale_adjusted(v, factor, arg0_vt)),
                );
            } else {
                out.extend_from_slice(row);
            }
        }
        return Data::Numeric(Values::Owned(out));
    }
    if matches!(
        op,
        CsRank
            | CsZscore
            | CsScale
            | CsIndNeutralizeSector
            | CsIndNeutralizeIndustry
            | CsIndNeutralizeSubindustry
    ) {
        out.resize(len, f64::NAN);
        if width > 0 {
            let arg0_vt = args[0].ty.value_type;
            let input = args[0].data.numbers();
            let mut row_buf = matches!(arg0_vt, ValueType::AdjPrice | ValueType::AdjVolume)
                .then(|| vec![0.0; width]);
            let groups = match op {
                CsIndNeutralizeSector => Some(cross.sector_group),
                CsIndNeutralizeIndustry => Some(cross.industry_group),
                CsIndNeutralizeSubindustry => Some(cross.subindustry_group),
                _ => None,
            };
            let mut scratch = ops::CrossScratch::default();
            for (t, row) in out.chunks_exact_mut(width).enumerate().skip(first) {
                if cross.selected_rows.is_some_and(|rows| !rows[t]) {
                    continue;
                }
                let mut input_row = input.row(t, width);
                if let Some(buf) = &mut row_buf {
                    for ((value, &input), &factor) in buf
                        .iter_mut()
                        .zip(input_row)
                        .zip(cross.adj_factor.row(t + cross.offset))
                    {
                        *value = ops::rescale_adjusted(input, factor, arg0_vt);
                    }
                    input_row = buf;
                }
                if let Some(groups) = groups {
                    scratch.grouped_demean(
                        input_row,
                        cross.mask.row(t + cross.offset),
                        groups.row(t + cross.offset),
                        row,
                    );
                } else {
                    scratch.cross(op, input_row, cross.mask.row(t + cross.offset), row);
                }
            }
        }
    } else if op == TsSma {
        let n = args[1].numbers(0)[0] as usize;
        let m = args[2].numbers(0)[0] as usize;
        let init_row = if carry.as_ref().is_some_and(|s| !s.values.is_empty()) {
            first
        } else {
            let max_w = max_window_for_market(cross.market) as usize;
            first.saturating_sub(sma_warmup_for_market(n, m, max_w))
        };
        out.resize(len, f64::NAN);
        ts_ops::sma_panel(
            |t| args[0].data.numbers().row(t, width),
            width,
            n,
            m,
            init_row,
            &mut out,
            carry,
        );
    } else if op.rolling() || op == TsRegBetaIf {
        out.resize(len, f64::NAN);
        if width != 0 && len != 0 {
            let rows = len / width;
            ts_ops::rolling_panel_from(
                op,
                args.last().unwrap().numbers(0)[0] as usize,
                (width, first, cross.calendar_offset),
                args[0].numeric_rows(rows),
                matches!(op, TsCorr | TsRegBetaIf).then(|| args[1].numeric_rows(rows)),
                (op == TsRegBetaIf).then(|| args[2].boolean_rows(rows)),
                &mut out,
            );
        }
    } else {
        pointwise(
            op,
            args,
            first..len.checked_div(width).unwrap_or(0),
            width,
            cross.mask,
            cross.offset,
            &mut out,
        );
    }
    Data::Numeric(Values::Owned(out))
}

pub fn evaluate_on_panel(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
) -> Result<FactorOutput, FactorError> {
    evaluate_on_panel_with_timing(checked, panel, universe).map(|(out, _)| out)
}

/// Evaluate a subset of output rows. The mask covers the entire panel, including
/// warmup. The result keeps the usual layout starting at `panel.eval_start_idx`.
/// Only selected rows have defined values.
pub fn evaluate_on_panel_for_rows(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
    rows: &[bool],
) -> Result<Vec<f64>, FactorError> {
    evaluate_rows_observed(checked, panel, universe, rows, None)
}

pub fn evaluate_rows_observed(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
    rows: &[bool],
    probe: Option<&RankObservation>,
) -> Result<Vec<f64>, FactorError> {
    let (output, _) = evaluate_planned(
        checked,
        panel,
        universe,
        panel.eval_start_idx,
        &panel.loaded,
        None,
        Some(rows),
        probe,
    )?;
    Ok(output.values)
}

pub fn evaluate_on_panel_with_timing(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
) -> Result<(FactorOutput, ExprEvalTiming), FactorError> {
    evaluate_on_panel_from_with_timing(
        checked,
        panel,
        universe,
        panel.eval_start_idx,
        &panel.loaded,
    )
}

pub fn evaluate_on_panel_from(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    mask: &UniverseMask,
    start_idx: usize,
) -> Result<FactorOutput, FactorError> {
    evaluate_on_panel_from_with_timing(checked, panel, mask, start_idx, &panel.loaded)
        .map(|(out, _)| out)
}

pub fn evaluate_on_panel_with_loaded(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
    loaded: &LoadedColumns,
) -> Result<FactorOutput, FactorError> {
    evaluate_on_panel_with_loaded_and_timing(checked, panel, universe, loaded).map(|(out, _)| out)
}

pub fn evaluate_on_panel_with_loaded_and_timing(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
    loaded: &LoadedColumns,
) -> Result<(FactorOutput, ExprEvalTiming), FactorError> {
    evaluate_on_panel_from_with_timing(checked, panel, universe, panel.eval_start_idx, loaded)
}

pub fn evaluate_on_panel_from_with_loaded(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
    start_idx: usize,
    loaded: &LoadedColumns,
) -> Result<FactorOutput, FactorError> {
    evaluate_on_panel_from_with_timing(checked, panel, universe, start_idx, loaded)
        .map(|(out, _)| out)
}

pub fn required_tushare_fields(spec: &FactorSpec) -> Result<Vec<BuiltinField>, FactorError> {
    let checked = check_factor(spec)?;
    Ok(checked.fields.tushare_fields().iter().copied().collect())
}

pub(crate) fn program_fields_and_workspace(
    p: &Program,
    mut uses: Vec<usize>,
) -> (crate::FieldSet, usize) {
    let mut fields = crate::FieldSet::new();
    let (mut numeric, mut boolean) = (0usize, 0usize);
    // output_values copies a borrowed root into an owned numeric vector.
    let (mut peak_numeric, mut peak_boolean) = (1, 0);
    for (id, node) in p.nodes.iter().enumerate() {
        if uses[id] == 0 {
            continue;
        }
        match &node.instruction {
            Instruction::Constant(_) => {}
            Instruction::Field(field) => {
                fields.insert(*field);
            }
            Instruction::Call(_, args) => {
                // Execution::run takes the output before recycling any input.
                // Even a series or scalar call can take a panel-sized buffer.
                if node.ty.value_type == ValueType::Bool {
                    boolean += 1;
                    peak_boolean = peak_boolean.max(boolean);
                } else {
                    numeric += 1;
                    peak_numeric = peak_numeric.max(numeric);
                }
                for &arg in args {
                    uses[arg] -= 1;
                    let input = &p.nodes[arg];
                    if uses[arg] == 0 && matches!(input.instruction, Instruction::Call(..)) {
                        if input.ty.value_type == ValueType::Bool {
                            boolean -= 1;
                        } else {
                            numeric -= 1;
                        }
                    }
                }
            }
        }
    }
    // Pool retains recycled buffers separately, even when the peaks occur at different calls.
    let bytes = peak_numeric * size_of::<f64>() + peak_boolean * size_of::<BoolVal>();
    (fields, bytes)
}

pub(crate) fn reachable_uses(p: &Program) -> Vec<usize> {
    reachable_uses_for_market(p, MarketDomain::CnA)
}
pub(crate) fn reachable_uses_for_market(p: &Program, market: MarketDomain) -> Vec<usize> {
    node_plan(p, p.output, 0, market, false, |_| false).0
}

fn node_plan(
    p: &Program,
    root: usize,
    start: usize,
    market: MarketDomain,
    continuing: bool,
    cached: impl Fn(usize) -> bool,
) -> (Vec<usize>, Vec<usize>) {
    let mut first = vec![start; p.nodes.len()];
    let mut uses = vec![0usize; p.nodes.len()];
    let max_w = max_window_for_market(market) as usize;
    uses[root] = 1;
    // Only dependencies reachable from output need storage or execution.
    for (i, node) in p.nodes.iter().enumerate().rev() {
        if uses[i] > 0
            && !cached(i)
            && let Instruction::Call(op, args) = &node.instruction
        {
            let begin = if first[i] == 0 {
                0
            } else if *op == Op::TsSma && !continuing {
                match (&p.nodes[args[1]].instruction, &p.nodes[args[2]].instruction) {
                    (
                        Instruction::Constant(crate::ParamValue::Int(n)),
                        Instruction::Constant(crate::ParamValue::Int(m)),
                    ) => first[i].saturating_sub(sma_warmup_for_market(
                        *n as usize,
                        *m as usize,
                        max_w,
                    )),
                    _ => 0,
                }
            } else if op.rolling() || *op == Op::TsRegBetaIf {
                match args.last().map(|&window| &p.nodes[window].instruction) {
                    Some(Instruction::Constant(crate::ParamValue::Int(window))) => {
                        first[i].saturating_sub(*window as usize)
                    }
                    _ => 0,
                }
            } else {
                first[i]
            };
            for &j in args {
                uses[j] += 1;
                first[j] = first[j].min(begin);
            }
        }
    }
    (uses, first)
}

fn evaluate_on_panel_from_with_timing(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
    start_idx: usize,
    datasets: &LoadedColumns,
) -> Result<(FactorOutput, ExprEvalTiming), FactorError> {
    evaluate_planned(
        checked, panel, universe, start_idx, datasets, None, None, None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "optional observation follows the selected row mask through a shared or standalone plan"
)]
pub(crate) fn evaluate_planned(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
    start_idx: usize,
    datasets: &LoadedColumns,
    plan: Option<(&Program, &[Option<SharedColumn>])>,
    selected_rows: Option<&[bool]>,
    probe: Option<&RankObservation>,
) -> Result<(FactorOutput, ExprEvalTiming), FactorError> {
    let started = Instant::now();
    let rows = panel.rows();
    let cols = panel.cols();
    validate_panel(panel, universe, start_idx)?;
    if selected_rows.is_some_and(|mask| mask.len() != rows) {
        return Err(FactorError::DataError("incorrect row mask length".into()));
    }
    let mut cross = CrossSection::new(panel, universe, 0);
    cross.selected_rows = selected_rows;
    let stage = Instant::now();
    let compiled;
    let (p, shared) = if let Some(plan) = plan {
        plan
    } else {
        compiled = Program::compile_for_market(
            &checked.spec,
            &checked.spec.effective_params,
            panel.market,
        )?;
        (&compiled, &[][..])
    };
    let mut timing = ExprEvalTiming {
        compile: stage.elapsed(),
        ..Default::default()
    };
    let stage = Instant::now();
    let execution = Execution {
        program: p,
        datasets,
        cross,
        start_idx,
        rows,
        cols,
        shared,
    };
    if let Some(probe) = probe {
        let reachable = reachable_uses_for_market(p, panel.market);
        let has_rank = p.nodes.iter().zip(reachable).any(|(node, count)| {
            count > 0 && matches!(node.instruction, Instruction::Call(Op::TsRank, _))
        });
        probe.expression(cols, has_rank);
    }
    let data = execution.run(p.output, true, &mut timing, None, probe)?;
    timing.execute = stage.elapsed();
    let stage = Instant::now();
    let values = execution.output_values(data);
    let output = FactorOutput {
        bar_times: panel.bar_times[start_idx..].to_vec(),
        asset_ids: panel.asset_ids.clone(),
        securities: panel.securities.iter().map(|s| s.security_id).collect(),
        values,
    };
    timing.slice_output = stage.elapsed();
    timing
        .op_timings
        .sort_unstable_by_key(|timing| (std::cmp::Reverse(timing.total), timing.op.code()));
    timing.total = started.elapsed();
    Ok((output, timing))
}

fn validate_panel(
    panel: &MarketPanel,
    universe: &UniverseMask,
    start_idx: usize,
) -> Result<(), FactorError> {
    let rows = panel.rows();
    let cols = panel.cols();
    if universe.rows() != rows
        || universe.cols() != cols
        || panel.eval_start_idx > rows
        || start_idx > rows
        || panel.adj_factor.cols() != cols
        || panel.adj_factor.len() != rows * cols
        || panel.sector_group.cols() != cols
        || panel.sector_group.len() != rows * cols
        || panel.industry_group.cols() != cols
        || panel.industry_group.len() != rows * cols
        || panel.subindustry_group.cols() != cols
        || panel.subindustry_group.len() != rows * cols
    {
        return Err(FactorError::DataError(
            "incompatible panel dimensions".into(),
        ));
    }
    Ok(())
}

impl<'a> CrossSection<'a> {
    fn new(panel: &'a MarketPanel, universe: &'a UniverseMask, offset: usize) -> Self {
        Self {
            market: panel.market,
            offset,
            calendar_offset: panel.calendar_offset + offset,
            mask: universe,
            selected_rows: None,
            adj_factor: &panel.adj_factor,
            sector_group: &panel.sector_group,
            industry_group: &panel.industry_group,
            subindustry_group: &panel.subindustry_group,
        }
    }
}

struct Execution<'a> {
    program: &'a Program,
    datasets: &'a LoadedColumns,
    cross: CrossSection<'a>,
    start_idx: usize,
    rows: usize,
    cols: usize,
    shared: &'a [Option<SharedColumn>],
}

// A node can feed both a pointwise path to the output and a temporal operator.
// Propagate the latter's need for all rows to every ancestor in reverse DAG order.
fn temporal_inputs(program: &Program, uses: &[usize]) -> Vec<bool> {
    let mut daily = vec![false; program.nodes.len()];
    for (id, node) in program.nodes.iter().enumerate().rev() {
        if uses[id] != 0
            && let Instruction::Call(op, args) = &node.instruction
            && (daily[id] || op.rolling() || matches!(op, Op::TsSma | Op::TsRegBetaIf))
        {
            for &arg in args {
                daily[arg] = true;
            }
        }
    }
    daily
}

impl<'a> Execution<'a> {
    fn output_values(&self, data: Data<'a>) -> Vec<f64> {
        let (start, rows, cols) = (self.start_idx, self.rows, self.cols);
        let mut values = match data {
            Data::Numeric(Values::Owned(mut v)) => {
                v.drain(..start * cols);
                v
            }
            Data::Numeric(Values::Borrowed(v, offset)) => {
                let mut result = Vec::with_capacity((rows - start) * cols);
                for t in start..rows {
                    result.extend_from_slice(v.row(t + offset));
                }
                result
            }
            _ => unreachable!(),
        };
        let output_vt = self.program.nodes[self.program.output].ty.value_type;
        if matches!(output_vt, ValueType::AdjPrice | ValueType::AdjVolume) {
            for (value, &factor) in values
                .iter_mut()
                .zip((start..rows).flat_map(|t| self.cross.adj_factor.row(t + self.cross.offset)))
            {
                *value = ops::rescale_adjusted(*value, factor, output_vt);
            }
        }
        values
    }
    fn run(
        &self,
        root: usize,
        reuse_root: bool,
        timing: &mut ExprEvalTiming,
        mut stream: Option<&mut stream::StreamState>,
        probe: Option<&RankObservation>,
    ) -> Result<Data<'a>, FactorError> {
        let (p, rows, cols) = (self.program, self.rows, self.cols);
        // OnceLock init follows strict AST depth order (parent -> child), with reuse_root=false preventing self-reentry.
        let cached = |id: usize| {
            if id == root && !reuse_root {
                None
            } else {
                self.shared.get(id).and_then(Option::as_ref)
            }
        };
        // Compute from 0 when !reuse_root to protect SharedColumn.
        let start = if reuse_root {
            self.start_idx.min(rows)
        } else {
            0
        };
        let (mut uses, first) = node_plan(
            p,
            root,
            start,
            self.cross.market,
            stream.as_ref().is_some_and(|s| s.continuing),
            |id| cached(id).is_some(),
        );
        // Shared columns may serve later evaluations with different row masks.
        // Build them in full, including dependencies, even on the first sparse use.
        let daily =
            (reuse_root && self.cross.selected_rows.is_some()).then(|| temporal_inputs(p, &uses));
        let all_rows = CrossSection {
            selected_rows: None,
            ..self.cross
        };
        let mut slots: Vec<Option<Data>> = (0..p.nodes.len()).map(|_| None).collect();
        let mut pool = Pool::default();
        // Mirror the proposed gate without changing the mask passed to execute_call.
        let sparse_panel = probe.is_some_and(|p| p.horizon > 1)
            && daily.is_some()
            && stream.is_none()
            && !p
                .nodes
                .iter()
                .any(|n| matches!(n.instruction, Instruction::Call(Op::TsSma, _)));
        let mut benefits = false;
        for (id, node) in p.nodes.iter().enumerate() {
            if uses[id] == 0 {
                continue;
            }
            if let Some(slot) = cached(id) {
                let mut built = false;
                let result = slot.get_or_init(|| {
                    built = true;
                    let Data::Numeric(Values::Owned(mut data)) =
                        self.run(id, false, timing, None, probe)?
                    else {
                        unreachable!()
                    };
                    data.shrink_to_fit();
                    Ok(ColumnBuffer::contiguous(data, cols))
                });
                let column = result.as_ref().map_err(Clone::clone)?;
                if built {
                    timing.shared_builds += 1;
                } else {
                    timing.shared_hits += 1;
                }
                slots[id] = Some(Data::Numeric(Values::Borrowed(column, 0)));
                continue;
            }
            timing.executed_nodes += 1;
            let (len, width) = match node.ty.shape {
                Shape::Scalar => (1, 1),
                Shape::Series => (rows, 1),
                Shape::Panel => (rows * cols, cols),
            };
            let data = match &node.instruction {
                Instruction::Constant(value) => Data::Numeric(Values::Owned(vec![value.number()])),
                Instruction::Field(f) => Data::field(*f, self.datasets, self.cross.offset)?,
                Instruction::Call(op, ids) => {
                    let call = Instant::now();
                    let inputs: Vec<_> = ids
                        .iter()
                        .map(|&j| Input {
                            data: slots[j].as_ref().unwrap(),
                            ty: p.nodes[j].ty,
                            cols,
                        })
                        .collect();
                    let out = execute_call(
                        *op,
                        &inputs,
                        node.ty.value_type,
                        (
                            len,
                            width,
                            if node.ty.shape != Shape::Scalar {
                                first[id]
                            } else {
                                0
                            },
                        ),
                        if daily.as_ref().is_some_and(|daily| !daily[id]) {
                            &self.cross
                        } else {
                            &all_rows
                        },
                        &mut pool,
                        stream.as_deref_mut().and_then(|s| s.sma.get_mut(&id)),
                    );
                    let observed = probe.map(|_| call.elapsed());
                    if let (Some(probe), Some(elapsed)) = (probe, observed) {
                        probe.operators.fetch_add(1, Relaxed);
                        if *op == Op::TsRank
                            && let Data::Numeric(Values::Owned(values)) = &out
                        {
                            // Shared initializers run with all_rows, as do all temporal ancestors.
                            let eligible = sparse_panel
                                && uses[id] == 1
                                && node.ty.shape == Shape::Panel
                                && daily.as_ref().is_some_and(|d| !d[id]);
                            let d = inputs.last().map(|i| i.numbers(0)[0] as usize).unwrap_or(0);
                            benefits |= probe.rank(
                                values,
                                width,
                                d,
                                elapsed,
                                eligible,
                                self.cross.selected_rows,
                            );
                        }
                    }
                    for &j in ids {
                        uses[j] -= 1;
                        if uses[j] == 0 {
                            pool.recycle(slots[j].take().unwrap());
                        }
                    }
                    let total = observed.unwrap_or_else(|| call.elapsed());
                    if let Some(timing) =
                        timing.op_timings.iter_mut().find(|timing| timing.op == *op)
                    {
                        timing.calls += 1;
                        timing.total += total;
                    } else {
                        timing.op_timings.push(OpTiming {
                            op: *op,
                            calls: 1,
                            total,
                        });
                    }
                    out
                }
            };
            if !data.matches(len, width, self.cross.mask.rows()) {
                return Err(FactorError::DataError(
                    "incorrect market field length".into(),
                ));
            }
            slots[id] = Some(data);
        }
        if benefits && let Some(probe) = probe {
            probe.beneficiaries.fetch_add(1, Relaxed);
        }
        Ok(slots[root].take().unwrap())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn broadcast_rows_match_scalar_ops_with_partitioned_inputs() {
        let panel = ColumnBuffer::Partitioned {
            blocks: vec![
                vec![0., -0., 1e-12, -3., f64::NAN].into(),
                vec![2., f64::NAN, 0., 1., -0.].into(),
            ],
            rows: vec![(1, 0), (0, 0)],
            cols: 5,
        };
        let fields = [
            Data::Numeric(Values::Owned(vec![2.])),
            Data::Numeric(Values::Owned(vec![-0., 3.])),
            Data::Numeric(Values::Borrowed(&panel, 0)),
        ];
        let shapes = [Shape::Scalar, Shape::Series, Shape::Panel];
        let input = |k: usize| Input {
            data: &fields[k],
            ty: ExprType {
                shape: shapes[k],
                value_type: ValueType::Number,
            },
            cols: 5,
        };
        let read = |k, t, i| match k {
            0 => 2.,
            1 => [-0., 3.][t],
            _ => panel.row(t)[i],
        };
        let mask = UniverseMask::new(
            2,
            5,
            vec![
                true, false, true, false, true, false, true, true, false, true,
            ],
        )
        .unwrap();
        for (a, b) in [(0, 2), (1, 2), (2, 0), (2, 1), (2, 2)] {
            for op in [
                Op::Add,
                Op::Sub,
                Op::Mul,
                Op::SafeDiv,
                Op::Min,
                Op::Max,
                Op::Power,
            ] {
                let mut out = Vec::new();
                pointwise(op, &[input(a), input(b)], 0..2, 5, &mask, 0, &mut out);
                assert_eq!(out.len(), 10);
                for (k, value) in out.into_iter().enumerate() {
                    let (t, i) = (k / 5, k % 5);
                    let expected = ops::numeric(op, read(a, t, i), read(b, t, i), 0.);
                    assert_eq!(value.to_bits(), expected.to_bits(), "{op:?} {a} {b} {k}");
                }
            }
        }
        let flags = Data::Boolean(Values::Owned(vec![BoolVal::True, BoolVal::Missing]));
        let cond = Input {
            data: &flags,
            ty: ExprType {
                shape: Shape::Series,
                value_type: ValueType::Bool,
            },
            cols: 5,
        };
        let mut out = Vec::new();
        pointwise(
            Op::Where,
            &[cond, input(2), input(0)],
            0..2,
            5,
            &mask,
            0,
            &mut out,
        );
        for (i, &v) in out.iter().enumerate() {
            let expected = if i < 5 { panel.row(0)[i] } else { f64::NAN };
            assert_eq!(v.to_bits(), expected.to_bits());
        }
        out.clear();
        pointwise(
            Op::Clip,
            &[input(2), input(1), input(0)],
            0..2,
            5,
            &mask,
            0,
            &mut out,
        );
        for (k, value) in out.into_iter().enumerate() {
            let expected = ops::numeric(Op::Clip, read(2, k / 5, k % 5), read(1, k / 5, k % 5), 2.);
            assert_eq!(value.to_bits(), expected.to_bits());
        }
    }

    #[test]
    fn released_numeric_and_boolean_buffers_are_reused() {
        let data = Data::Numeric(Values::Owned(vec![1., 2.]));
        let input = Input {
            ty: ExprType {
                shape: Shape::Panel,
                value_type: ValueType::Number,
            },
            data: &data,
            cols: 2,
        };
        let universe = UniverseMask::new(1, 2, vec![true, true]).unwrap();
        let cross = CrossSection {
            market: MarketDomain::CnA,
            offset: 0,
            calendar_offset: 0,
            mask: &universe,
            selected_rows: None,
            adj_factor: &ColumnBuffer::contiguous(vec![], 2),
            sector_group: &ColumnBuffer::contiguous(vec![], 2),
            industry_group: &ColumnBuffer::contiguous(vec![], 2),
            subindustry_group: &ColumnBuffer::contiguous(vec![], 2),
        };
        let mut pool = Pool::default();
        let args = [input];
        let first = execute_call(
            Op::Neg,
            &args,
            ValueType::Number,
            (2, 2, 0),
            &cross,
            &mut pool,
            None,
        );
        let address = first.numbers().row(0, 2).as_ptr();
        pool.recycle(first);
        let next = execute_call(
            Op::Abs,
            &args,
            ValueType::Number,
            (2, 2, 0),
            &cross,
            &mut pool,
            None,
        );
        assert_eq!(address, next.numbers().row(0, 2).as_ptr());
        let data = Data::Boolean(Values::Owned(vec![BoolVal::Missing, BoolVal::False]));
        let args = [Input {
            ty: ExprType {
                shape: Shape::Panel,
                value_type: ValueType::Bool,
            },
            data: &data,
            cols: 2,
        }];
        let first = execute_call(
            Op::Not,
            &args,
            ValueType::Bool,
            (2, 2, 0),
            &cross,
            &mut pool,
            None,
        );
        let Data::Boolean(Values::Owned(v)) = &first else {
            unreachable!()
        };
        let address = v.as_ptr();
        pool.recycle(first);
        let Data::Boolean(Values::Owned(next)) = execute_call(
            Op::Not,
            &args,
            ValueType::Bool,
            (2, 2, 0),
            &cross,
            &mut pool,
            None,
        ) else {
            unreachable!()
        };
        assert_eq!(address, next.as_ptr());
        assert_eq!(next.as_slice(), [BoolVal::Missing, BoolVal::True]);
    }
}
