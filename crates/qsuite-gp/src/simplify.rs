use crate::grammar::GpGrammar;
use crate::tree::GpExpr;
use qsuite_factor::Op;

/// Applies lightweight fixed-point algebraic simplification and rejects degenerate
/// expressions (`sub(x,x)`, `safe_div(x,x)`, `gt(x,x)`, `lt(x,x)`, `where(c,x,x)`)
/// and bare micro-cap/amount traps (`±cs_rank(cap|circ_cap|free_cap|amount)`).
pub fn simplify(expr: GpExpr) -> Option<GpExpr> {
    let mut cur = expr;
    for _ in 0..8 {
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
                (
                    Some(Op::Neg),
                    [
                        GpExpr::Call {
                            op: inner_op,
                            args: inner,
                        },
                    ],
                ) if inner_op == "neg" && inner.len() == 1 => Some((inner[0].clone(), true)),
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
