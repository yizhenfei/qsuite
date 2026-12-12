use crate::typecheck::{Instruction, Program};
use crate::{
    BoolVal, BuiltinField, CheckedFactor, ExprType, FactorError, FactorSpec, MarketPanel, Op,
    Shape, UniverseMask, ValueType, check_factor, ops, ts_ops,
};
use crate::{LoadedColumns, load_tushare_columns};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_store::DataStore;
use std::borrow::Cow;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct FactorOutput {
    pub dates: Vec<TradeDate>,
    pub securities: Vec<SecurityId>,
    pub values: Vec<f64>,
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
    pub op_timings: Vec<OpTiming>,
}

enum Data<'a> {
    Numeric(Cow<'a, [f64]>),
    Boolean(Cow<'a, [BoolVal]>),
}
impl<'a> Data<'a> {
    fn field(
        f: BuiltinField,
        p: &'a MarketPanel,
        datasets: &'a LoadedColumns,
    ) -> Result<Self, FactorError> {
        use BuiltinField::*;
        let missing = || {
            FactorError::DataError(format!(
                "field '{}' is not loaded in pruned dataset",
                f.code()
            ))
        };
        Ok(Self::Numeric(Cow::Borrowed(match f {
            AdjOpen => &p.adj_open,
            AdjHigh => &p.adj_high,
            AdjLow => &p.adj_low,
            AdjClose => &p.adj_close,
            AdjVwap => &p.adj_vwap,
            AdjVolume => &p.adj_volume,
            Amount => &p.amount,
            RawClose => &p.raw_close,
            PreClose => &p.pre_close,
            LimitUp => &p.limit_up,
            LimitDown => &p.limit_down,
            ListDays => &p.list_days,
            BenchOpen => &p.bench_open,
            BenchClose => &p.bench_close,
            BenchAmount => &p.bench_amount,
            Cap => &p.cap,
            CircCap => &p.circ_cap,
            IsSt => return Ok(Self::Boolean(Cow::Borrowed(&p.is_st))),
            HasPriceLimit => return Ok(Self::Boolean(Cow::Borrowed(&p.has_price_limit))),
            EvtForecastIsLoss => {
                return Ok(Self::Boolean(Cow::Borrowed(
                    datasets.forecast_is_loss.as_deref().ok_or_else(missing)?,
                )));
            }
            field => datasets.numeric.get(&field).ok_or_else(missing)?,
        })))
    }
    fn numbers(&self) -> &[f64] {
        match self {
            Self::Numeric(v) => v,
            _ => unreachable!(),
        }
    }
    fn len(&self) -> usize {
        match self {
            Self::Numeric(v) => v.len(),
            Self::Boolean(v) => v.len(),
        }
    }
}
struct Input<'a> {
    ty: ExprType,
    data: &'a Data<'a>,
    cols: usize,
}
impl Input<'_> {
    fn index(&self, t: usize, i: usize) -> usize {
        match self.ty.shape {
            Shape::Scalar => 0,
            Shape::Series => t,
            Shape::Panel => t * self.cols + i,
        }
    }
    fn number(&self, t: usize, i: usize) -> f64 {
        self.data.numbers()[self.index(t, i)]
    }
    fn boolean(&self, t: usize, i: usize) -> BoolVal {
        match self.data {
            Data::Boolean(v) => v[self.index(t, i)],
            _ => unreachable!(),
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
            Data::Numeric(Cow::Owned(mut v)) => {
                v.clear();
                self.numeric.push(v);
            }
            Data::Boolean(Cow::Owned(mut v)) => {
                v.clear();
                self.boolean.push(v);
            }
            _ => (),
        }
    }
}
struct CrossSection<'a> {
    mask: &'a UniverseMask,
    adj_factor: &'a [f64],
    sector_group: &'a [u16],
    industry_group: &'a [u16],
    subindustry_group: &'a [u16],
}

fn execute_call(
    op: Op,
    args: &[Input<'_>],
    ty: ValueType,
    (len, width): (usize, usize),
    cross: &CrossSection<'_>,
    pool: &mut Pool,
) -> Data<'static> {
    use Op::*;
    if ty == ValueType::Bool {
        let mut out = pool.boolean.pop().unwrap_or_default();
        out.extend((0..len).map(|k| {
            let (t, i) = (k / width, k % width);
            match op {
                Not => ops::logic(op, args[0].boolean(t, i), BoolVal::False),
                And | Or => ops::logic(op, args[0].boolean(t, i), args[1].boolean(t, i)),
                _ => ops::compare(op, args[0].number(t, i), args[1].number(t, i)),
            }
        }));
        return Data::Boolean(Cow::Owned(out));
    }
    let mut out = pool.numeric.pop().unwrap_or_default();
    if op == ToRawNumber {
        let arg0_vt = args[0].ty.value_type;
        let input = args[0].data.numbers();
        if args[0].ty.shape == Shape::Panel
            && matches!(arg0_vt, ValueType::AdjPrice | ValueType::AdjVolume)
        {
            let adj_factor = cross.adj_factor;
            out.extend((0..len).map(|k| ops::rescale_adjusted(input[k], adj_factor[k], arg0_vt)));
        } else {
            out.extend_from_slice(input);
        }
        return Data::Numeric(Cow::Owned(out));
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
            for (t, row) in out.chunks_exact_mut(width).enumerate() {
                let range = t * width..(t + 1) * width;
                let mut input_row = &input[range.clone()];
                if let Some(buf) = &mut row_buf {
                    for ((value, &input), &factor) in buf
                        .iter_mut()
                        .zip(input_row)
                        .zip(&cross.adj_factor[range.clone()])
                    {
                        *value = ops::rescale_adjusted(input, factor, arg0_vt);
                    }
                    input_row = buf;
                }
                if let Some(groups) = groups {
                    ops::cross_grouped_demean(input_row, cross.mask.row(t), &groups[range], row);
                } else {
                    ops::cross(op, input_row, cross.mask.row(t), row);
                }
            }
        }
    } else if op == TsSma {
        let n = args[1].number(0, 0) as usize;
        let m = args[2].number(0, 0) as usize;
        out.resize(len, f64::NAN);
        ts_ops::sma_panel(args[0].data.numbers(), width, n, m, &mut out);
    } else if op == TsRegBetaIf {
        let window = args[3].number(0, 0) as usize;
        out.extend((0..len).map(|k| {
            let (t, i) = (k / width, k % width);
            ts_ops::regbeta_if(
                t,
                window,
                |day| args[0].number(day, i),
                |day| args[1].number(day, i),
                |day| args[2].boolean(day, i),
            )
        }));
    } else {
        out.extend((0..len).map(|k| {
            let (t, i) = (k / width, k % width);
            if op.rolling() {
                let window = args.last().unwrap().number(0, 0) as usize;
                return ts_ops::rolling(
                    op,
                    t,
                    window,
                    |day| args[0].number(day, i),
                    |day| args[1].number(day, i),
                );
            }
            if op == Where {
                return match args[0].boolean(t, i) {
                    BoolVal::Missing => f64::NAN,
                    BoolVal::True => args[1].number(t, i),
                    BoolVal::False => args[2].number(t, i),
                };
            }
            ops::numeric(
                op,
                args[0].number(t, i),
                args.get(1).map_or(0.0, |v| v.number(t, i)),
                args.get(2).map_or(0.0, |v| v.number(t, i)),
            )
        }));
    }
    Data::Numeric(Cow::Owned(out))
}

pub fn evaluate_on_panel(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
) -> Result<FactorOutput, FactorError> {
    evaluate_on_panel_with_timing(checked, panel, universe).map(|(out, _)| out)
}

pub fn evaluate_on_panel_with_timing(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
) -> Result<(FactorOutput, ExprEvalTiming), FactorError> {
    evaluate_on_panel_from_with_timing(checked, panel, universe, panel.eval_start_idx, None)
}

pub fn evaluate_on_panel_from(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    mask: &UniverseMask,
    start_idx: usize,
) -> Result<FactorOutput, FactorError> {
    evaluate_on_panel_from_with_timing(checked, panel, mask, start_idx, None).map(|(out, _)| out)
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
    evaluate_on_panel_from_with_timing(checked, panel, universe, panel.eval_start_idx, Some(loaded))
}

pub fn evaluate_on_panel_from_with_loaded(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
    start_idx: usize,
    loaded: &LoadedColumns,
) -> Result<FactorOutput, FactorError> {
    evaluate_on_panel_from_with_timing(checked, panel, universe, start_idx, Some(loaded))
        .map(|(out, _)| out)
}

pub fn required_tushare_fields(spec: &FactorSpec) -> Result<Vec<BuiltinField>, FactorError> {
    let checked = check_factor(spec)?;
    let program = Program::compile(&checked.spec, &checked.spec.effective_params)?;
    let uses = reachable_uses(&program);
    let mut fields: Vec<_> = tushare_fields(&program, &uses).collect();
    fields.sort_unstable_by_key(|field| field.code());
    fields.dedup();
    Ok(fields)
}

fn reachable_uses(p: &Program) -> Vec<usize> {
    let mut uses = vec![0usize; p.nodes.len()];
    uses[p.output] = 1;
    // Only dependencies reachable from output need storage or execution.
    for (i, node) in p.nodes.iter().enumerate().rev() {
        if uses[i] > 0
            && let Instruction::Call(_, args) = &node.instruction
        {
            for &j in args {
                uses[j] += 1;
            }
        }
    }
    uses
}

fn tushare_fields<'a>(
    p: &'a Program,
    uses: &'a [usize],
) -> impl Iterator<Item = BuiltinField> + 'a {
    p.nodes
        .iter()
        .zip(uses)
        .filter_map(|(node, &uses)| match node.instruction {
            Instruction::Field(field) if uses > 0 && field.dataset().is_some() => Some(field),
            _ => None,
        })
}

fn evaluate_on_panel_from_with_timing(
    checked: &CheckedFactor,
    panel: &MarketPanel,
    universe: &UniverseMask,
    start_idx: usize,
    loaded: Option<&LoadedColumns>,
) -> Result<(FactorOutput, ExprEvalTiming), FactorError> {
    let started = Instant::now();
    let rows = panel.dates.len();
    let cols = panel.securities.len();
    if universe.rows() != rows
        || universe.cols() != cols
        || panel.eval_start_idx > rows
        || start_idx > rows
        || panel.adj_factor.len() != rows * cols
        || panel.sector_group.len() != rows * cols
        || panel.industry_group.len() != rows * cols
        || panel.subindustry_group.len() != rows * cols
    {
        return Err(FactorError::DataError(
            "incompatible panel dimensions".into(),
        ));
    }
    let cross = CrossSection {
        mask: universe,
        adj_factor: &panel.adj_factor,
        sector_group: &panel.sector_group,
        industry_group: &panel.industry_group,
        subindustry_group: &panel.subindustry_group,
    };
    let stage = Instant::now();
    let p = Program::compile(&checked.spec, &checked.spec.effective_params)?;
    let mut uses = reachable_uses(&p);
    let compile = stage.elapsed();
    let stage = Instant::now();
    let owned;
    let datasets = match loaded {
        Some(loaded) => loaded,
        None => {
            owned = load_tushare_columns(panel, tushare_fields(&p, &uses))?;
            &owned
        }
    };
    let mut slots: Vec<Option<Data>> = (0..p.nodes.len()).map(|_| None).collect();
    let mut pool = Pool::default();
    let mut executed_nodes = 0;
    let mut op_timings: Vec<OpTiming> = Vec::new();
    for (id, node) in p.nodes.iter().enumerate() {
        if uses[id] == 0 {
            continue;
        }
        executed_nodes += 1;
        let (len, width) = match node.ty.shape {
            Shape::Scalar => (1, 1),
            Shape::Series => (rows, 1),
            Shape::Panel => (rows * cols, cols),
        };
        let data = match &node.instruction {
            Instruction::Constant(value) => {
                let mut v = pool.numeric.pop().unwrap_or_default();
                v.push(value.number());
                Data::Numeric(Cow::Owned(v))
            }
            Instruction::Field(f) => Data::field(*f, panel, datasets)?,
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
                    (len, width),
                    &cross,
                    &mut pool,
                );
                for &j in ids {
                    uses[j] -= 1;
                    if uses[j] == 0 {
                        pool.recycle(slots[j].take().unwrap());
                    }
                }
                let total = call.elapsed();
                if let Some(timing) = op_timings.iter_mut().find(|timing| timing.op == *op) {
                    timing.calls += 1;
                    timing.total += total;
                } else {
                    op_timings.push(OpTiming {
                        op: *op,
                        calls: 1,
                        total,
                    });
                }
                out
            }
        };
        if data.len() != len {
            return Err(FactorError::DataError(
                "incorrect market field length".into(),
            ));
        }
        slots[id] = Some(data);
    }
    let execute = stage.elapsed();
    let stage = Instant::now();
    let data = slots[p.output].take().unwrap();
    let start = start_idx;
    let mut values = match data {
        Data::Numeric(Cow::Owned(mut v)) => {
            v.drain(..start * cols);
            v
        }
        Data::Numeric(Cow::Borrowed(v)) => v[start * cols..].to_vec(),
        _ => unreachable!(),
    };
    let output_vt = p.nodes[p.output].ty.value_type;
    if matches!(output_vt, ValueType::AdjPrice | ValueType::AdjVolume) {
        for (value, &factor) in values.iter_mut().zip(&panel.adj_factor[start * cols..]) {
            *value = ops::rescale_adjusted(*value, factor, output_vt);
        }
    }
    let output = FactorOutput {
        dates: panel.dates[start..].to_vec(),
        securities: panel.securities.iter().map(|s| s.security_id).collect(),
        values,
    };
    let slice_output = stage.elapsed();
    op_timings.sort_unstable_by_key(|timing| (std::cmp::Reverse(timing.total), timing.op.code()));
    Ok((
        output,
        ExprEvalTiming {
            total: started.elapsed(),
            compile,
            execute,
            slice_output,
            executed_nodes,
            op_timings,
        },
    ))
}
pub fn evaluate_factor(
    store: &DataStore,
    spec: &FactorSpec,
    eval_start: TradeDate,
    eval_end: TradeDate,
    benchmark_id: Option<SecurityId>,
) -> Result<FactorOutput, FactorError> {
    let checked = check_factor(spec)?;
    let panel = MarketPanel::load(
        store,
        eval_start,
        eval_end,
        checked.warmup_days,
        benchmark_id,
    )?;
    evaluate_on_panel(&checked, &panel, &UniverseMask::all_trading(&panel))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn released_numeric_and_boolean_buffers_are_reused() {
        let data = Data::Numeric(Cow::Borrowed(&[1., 2.]));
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
            mask: &universe,
            adj_factor: &[],
            sector_group: &[],
            industry_group: &[],
            subindustry_group: &[],
        };
        let mut pool = Pool::default();
        let args = [input];
        let first = execute_call(Op::Neg, &args, ValueType::Number, (2, 2), &cross, &mut pool);
        let address = first.numbers().as_ptr();
        pool.recycle(first);
        let next = execute_call(Op::Abs, &args, ValueType::Number, (2, 2), &cross, &mut pool);
        assert_eq!(address, next.numbers().as_ptr());
        let data = Data::Boolean(Cow::Borrowed(&[BoolVal::Missing, BoolVal::False]));
        let args = [Input {
            ty: ExprType {
                shape: Shape::Panel,
                value_type: ValueType::Bool,
            },
            data: &data,
            cols: 2,
        }];
        let first = execute_call(Op::Not, &args, ValueType::Bool, (2, 2), &cross, &mut pool);
        let Data::Boolean(v) = &first else {
            unreachable!()
        };
        let address = v.as_ptr();
        pool.recycle(first);
        let Data::Boolean(next) =
            execute_call(Op::Not, &args, ValueType::Bool, (2, 2), &cross, &mut pool)
        else {
            unreachable!()
        };
        assert_eq!(address, next.as_ptr());
        assert_eq!(next.as_ref(), [BoolVal::Missing, BoolVal::True]);
    }
}
