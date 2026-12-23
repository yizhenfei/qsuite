use crate::grammar::GpGrammar;
use crate::tree::GpExpr;
use qsuite_factor::Op;

/// Applies lightweight fixed-point algebraic simplification and rejects degenerate
/// expressions (`sub(x,x)`, `safe_div(x,x)`, `gt(x,x)`, `lt(x,x)`, `where(c,x,x)`)
/// and bare micro-cap/amount/volume traps (`±cs_rank(cap|circ_cap|free_cap|amount|volume)`).
pub fn simplify(expr: GpExpr) -> Option<GpExpr> {
    let mut cur = expr;
    for _ in 0..16 {
        let (next, changed) = simplify_once(cur)?;
        cur = next;
        if !changed {
            break;
        }
    }
    if GpGrammar::is_banned_bare_root(&cur) {
        return None;
    }
    Some(cur)
}

fn is_known_non_negative(expr: &GpExpr) -> bool {
    if expr.literal_sign().is_some_and(|s| s >= 0) {
        return true;
    }
    match expr {
        GpExpr::Field(name) => matches!(
            name.as_str(),
            "volume"
                | "amount"
                | "cap"
                | "circ_cap"
                | "free_cap"
                | "open"
                | "high"
                | "low"
                | "close"
                | "vwap"
        ),
        GpExpr::Call { op, args } => match Op::from_func_name(op) {
            Some(Op::Abs | Op::TsStd | Op::CsRank | Op::Sqrt | Op::TsArgMax | Op::TsArgMin) => true,
            Some(Op::Log1p) => args.first().is_some_and(is_known_non_negative),
            _ => false,
        },
        _ => false,
    }
}

fn extract_const_scale(expr: &GpExpr) -> Option<(i8, &GpExpr)> {
    let GpExpr::Call { op, args } = expr else {
        return None;
    };
    if args.len() != 2 {
        return None;
    }
    match Op::from_func_name(op) {
        Some(Op::Mul) => {
            if let Some(s) = args[0].literal_sign().filter(|&s| s != 0) {
                Some((s, &args[1]))
            } else {
                args[1]
                    .literal_sign()
                    .filter(|&s| s != 0)
                    .map(|s| (s, &args[0]))
            }
        }
        Some(Op::SafeDiv) => args[1]
            .literal_sign()
            .filter(|&s| s != 0)
            .map(|s| (s, &args[0])),
        _ => None,
    }
}

fn unwrap_neg(expr: &GpExpr) -> Option<&GpExpr> {
    match expr {
        GpExpr::Call { op, args } if op == "neg" && args.len() == 1 => Some(&args[0]),
        _ => None,
    }
}

fn is_odd_first_arg_op(op: Op) -> bool {
    matches!(
        op,
        Op::CsIndNeutralizeSector
            | Op::CsIndNeutralizeIndustry
            | Op::CsIndNeutralizeSubindustry
            | Op::CsZscore
            | Op::CsScale
            | Op::TsMean
            | Op::TsDelta
            | Op::TsDelay
            | Op::TsDecayLinear
    )
}

fn simplify_once(expr: GpExpr) -> Option<(GpExpr, bool)> {
    match expr {
        GpExpr::Call { op, args } => {
            let mut changed = false;
            let mut new_args = Vec::with_capacity(args.len());
            for a in args {
                let (sa, c) = simplify_once(a)?;
                changed |= c;
                new_args.push(sa);
            }
            let parsed = Op::from_func_name(&op);
            match (parsed, new_args.as_slice()) {
                (Some(Op::Neg), [inner]) if unwrap_neg(inner).is_some() => {
                    Some((unwrap_neg(inner).unwrap().clone(), true))
                }
                (Some(Op::Abs), [inner]) if unwrap_neg(inner).is_some() => Some((
                    GpExpr::call(Op::Abs, vec![unwrap_neg(inner).unwrap().clone()]),
                    true,
                )),
                (Some(Op::Abs), [inner]) if is_known_non_negative(inner) => {
                    Some((inner.clone(), true))
                }
                (
                    Some(Op::Abs),
                    [
                        GpExpr::Call {
                            op: inner_op,
                            args: inner,
                        },
                    ],
                ) if inner_op == "abs" && inner.len() == 1 => {
                    Some((GpExpr::call(Op::Abs, inner.clone()), true))
                }
                (Some(Op::TsStd), [x, d]) if unwrap_neg(x).is_some() => Some((
                    GpExpr::call(Op::TsStd, vec![unwrap_neg(x).unwrap().clone(), d.clone()]),
                    true,
                )),
                (
                    Some(Op::CsRank),
                    [
                        GpExpr::Call {
                            op: inner_op,
                            args: inner,
                        },
                    ],
                ) if inner_op == "cs_rank" && inner.len() == 1 => {
                    Some((GpExpr::call(Op::CsRank, inner.clone()), true))
                }
                (Some(Op::CsRank), [x]) if extract_const_scale(x).is_some_and(|(s, _)| s > 0) => {
                    let (_, core) = extract_const_scale(x).unwrap();
                    Some((GpExpr::call(Op::CsRank, vec![core.clone()]), true))
                }
                (Some(scale_op @ (Op::CsScale | Op::CsZscore)), [x])
                    if extract_const_scale(x).is_some() =>
                {
                    let (sign, core) = extract_const_scale(x).unwrap();
                    let stripped = GpExpr::call(scale_op, vec![core.clone()]);
                    let out = if sign < 0 {
                        GpExpr::call(Op::Neg, vec![stripped])
                    } else {
                        stripped
                    };
                    Some((out, true))
                }
                (Some(odd_op), first_and_rest)
                    if is_odd_first_arg_op(odd_op)
                        && first_and_rest.first().and_then(unwrap_neg).is_some() =>
                {
                    let mut lifted_args = first_and_rest.to_vec();
                    lifted_args[0] = unwrap_neg(&first_and_rest[0]).unwrap().clone();
                    Some((
                        GpExpr::call(Op::Neg, vec![GpExpr::call(odd_op, lifted_args)]),
                        true,
                    ))
                }
                (
                    Some(Op::Not),
                    [
                        GpExpr::Call {
                            op: inner_op,
                            args: inner,
                        },
                    ],
                ) if inner_op == "not" && inner.len() == 1 => Some((inner[0].clone(), true)),
                (Some(Op::Add), [x, y]) if y.is_zero_literal() => Some((x.clone(), true)),
                (Some(Op::Add), [x, y]) if x.is_zero_literal() => Some((y.clone(), true)),
                (Some(Op::Add), [x, y]) if x == y => Some((
                    GpExpr::call(Op::Mul, vec![GpExpr::IntLit(2), x.clone()]),
                    true,
                )),
                (Some(Op::Sub), [x, y]) if y.is_zero_literal() => Some((x.clone(), true)),
                (Some(Op::Sub), [x, y]) if x.is_zero_literal() => {
                    Some((GpExpr::call(Op::Neg, vec![y.clone()]), true))
                }
                (Some(Op::Mul), [x, y]) if y.is_one_literal() => Some((x.clone(), true)),
                (Some(Op::Mul), [x, y]) if x.is_one_literal() => Some((y.clone(), true)),
                (Some(Op::SafeDiv), [x, y]) if y.is_one_literal() => Some((x.clone(), true)),
                (Some(Op::Sub), [x, y]) if x == y => None,
                (Some(Op::SafeDiv), [x, y]) if x == y => None,
                (Some(Op::Gt), [x, y]) if x == y => None,
                (Some(Op::Lt), [x, y]) if x == y => None,
                (Some(Op::Max), [x, y]) if x == y => Some((x.clone(), true)),
                (Some(Op::Min), [x, y]) if x == y => Some((x.clone(), true)),
                (Some(Op::Where), [_, t, f]) if t == f => Some((t.clone(), true)),
                (Some(Op::Mul), [x, y]) if x.is_zero_literal() || y.is_zero_literal() => None,
                (Some(Op::SafeDiv), [_, y]) if y.is_zero_literal() => None,
                _ => Some((GpExpr::Call { op, args: new_args }, changed)),
            }
        }
        other => Some((other, false)),
    }
}
