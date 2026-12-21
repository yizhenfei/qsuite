use crate::generator::{BuildingBlockBank, generate_subtree, pick_terminal};
use crate::grammar::GpGrammar;
use crate::simplify::simplify;
use crate::tree::{GpExpr, is_rolling_op};
use qsuite_factor::{
    FactorSpec, Op, Shape, ValueType, check_factor_for_market, measure_complexity,
};
use rand::Rng;
use rand::seq::IndexedRandom;
use serde::{Deserialize, Serialize};

pub const MAX_ANCESTORS: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Individual {
    pub expr: GpExpr,
    pub expr_toml: String,
    pub canonical_hash: String,
    pub rank_equiv_hash: String,
    pub skeleton_hash: String,
    pub ast_nodes: usize,
    pub ast_depth: usize,
    pub warmup_days: usize,
    pub ancestors: Vec<i64>,
    pub generation_found: usize,
}

impl Individual {
    pub fn build(
        grammar: &GpGrammar,
        raw: GpExpr,
        ancestors: Vec<i64>,
        generation_found: usize,
        enforce_min_nodes: bool,
    ) -> Option<Self> {
        let expr = simplify(raw)?;
        let nodes = expr.node_count();
        let depth = expr.depth();
        if nodes > grammar.max_ast_nodes || depth > grammar.max_ast_depth {
            return None;
        }
        if enforce_min_nodes && nodes < grammar.min_ast_nodes {
            return None;
        }
        let ty = expr.expr_type(grammar.market).ok()?;
        if ty.shape != Shape::Panel || ty.value_type == ValueType::Bool {
            return None;
        }
        let expr_toml = expr.to_expr_toml();
        let spec = FactorSpec::parse_toml(&expr_toml).ok()?;
        let checked = check_factor_for_market(&spec, grammar.market).ok()?;
        let complexity = measure_complexity(&spec);
        let mut clean_ancestors = ancestors;
        clean_ancestors.sort_unstable();
        clean_ancestors.dedup();
        clean_ancestors.truncate(MAX_ANCESTORS);
        Some(Self {
            expr,
            expr_toml,
            canonical_hash: checked.canonical_hash,
            rank_equiv_hash: checked.rank_equiv_hash,
            skeleton_hash: checked.skeleton_hash,
            ast_nodes: complexity.nodes,
            ast_depth: complexity.depth,
            warmup_days: checked.warmup_days,
            ancestors: clean_ancestors,
            generation_found,
        })
    }
}

pub fn merge_ancestors(a: &[i64], b: &[i64]) -> Vec<i64> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    out.extend_from_slice(a);
    out.extend_from_slice(b);
    out.sort_unstable();
    out.dedup();
    out.truncate(MAX_ANCESTORS);
    out
}

/// Type-safe subtree crossover between parents `a` and `b`.
pub fn crossover<R: Rng>(
    grammar: &GpGrammar,
    a: &Individual,
    b: &Individual,
    generation: usize,
    rng: &mut R,
) -> Option<Individual> {
    let pos_a = a.expr.collect_positions(grammar.market).ok()?;
    let pos_b = b.expr.collect_positions(grammar.market).ok()?;
    if pos_a.is_empty() || pos_b.is_empty() {
        return None;
    }
    let merged = merge_ancestors(&a.ancestors, &b.ancestors);
    for _ in 0..4 {
        let pa = pos_a.choose(rng)?;
        let matching_b: Vec<_> = pos_b.iter().filter(|pb| pb.ty == pa.ty).collect();
        let Some(pb) = matching_b.choose(rng) else {
            continue;
        };
        let Some(sub_b) = b.expr.get_at(&pb.path) else {
            continue;
        };
        if pa.depth_above + sub_b.depth() > grammar.max_ast_depth {
            continue;
        }
        let Some(candidate) = a.expr.replace_at(&pa.path, sub_b.clone()) else {
            continue;
        };
        if candidate.node_count() > grammar.max_ast_nodes {
            continue;
        }
        if let Some(ind) = Individual::build(grammar, candidate, merged.clone(), generation, true) {
            return Some(ind);
        }
    }
    None
}

/// Type-safe subtree mutation replacing a random position with a freshly grown subtree (or building block).
pub fn subtree_mutate<R: Rng>(
    grammar: &GpGrammar,
    parent: &Individual,
    bank: Option<&BuildingBlockBank>,
    bb_prob: f64,
    generation: usize,
    rng: &mut R,
) -> Option<Individual> {
    let positions = parent.expr.collect_positions(grammar.market).ok()?;
    if positions.is_empty() {
        return None;
    }
    for _ in 0..4 {
        let pos = positions.choose(rng)?;
        let rem_depth = grammar.max_ast_depth.saturating_sub(pos.depth_above);
        let base_nodes = parent.expr.node_count().saturating_sub(pos.nodes);
        let rem_nodes = grammar.max_ast_nodes.saturating_sub(base_nodes);
        if rem_depth == 0 || rem_nodes == 0 {
            continue;
        }
        let Some((sub, anc)) = generate_subtree(
            grammar,
            pos.ty,
            rem_depth.min(3),
            rem_nodes,
            false,
            bank,
            bb_prob,
            rng,
        ) else {
            continue;
        };
        let Some(candidate) = parent.expr.replace_at(&pos.path, sub) else {
            continue;
        };
        let ancestors = match anc {
            Some(id) => merge_ancestors(&parent.ancestors, &[id]),
            None => parent.ancestors.clone(),
        };
        if let Some(ind) = Individual::build(grammar, candidate, ancestors, generation, true) {
            return Some(ind);
        }
    }
    None
}

/// Same-signature point mutation: swaps equivalent operators, shifts rolling windows within `window_grid`,
/// or replaces a terminal field with another field of the exact same `(Shape, ValueType)`.
pub fn point_mutate<R: Rng>(
    grammar: &GpGrammar,
    parent: &Individual,
    generation: usize,
    rng: &mut R,
) -> Option<Individual> {
    let positions = parent.expr.collect_positions(grammar.market).ok()?;
    if positions.is_empty() {
        return None;
    }
    for _ in 0..4 {
        let pos = positions.choose(rng)?;
        let node = parent.expr.get_at(&pos.path)?;
        let replacement = match node {
            GpExpr::Field(name) => {
                let fields = grammar.fields_by_type.get(&pos.ty)?;
                let alts: Vec<_> = fields.iter().filter(|f| f.as_str() != name).collect();
                if alts.is_empty() {
                    pick_terminal(grammar, pos.ty, rng)?
                } else {
                    GpExpr::field(**alts.choose(rng)?)
                }
            }
            GpExpr::FloatLit(_) => pick_terminal(grammar, pos.ty, rng)?,
            GpExpr::Call { op: op_name, args } => {
                let op = Op::from_func_name(op_name)?;
                if is_rolling_op(op) && rng.random_bool(0.6) {
                    let mut new_args = args.clone();
                    if let Some(last) = new_args.last_mut()
                        && let GpExpr::IntLit(cur_w) = *last
                    {
                        let alt_windows: Vec<i64> = grammar
                            .windows
                            .iter()
                            .copied()
                            .filter(|&w| w != cur_w)
                            .collect();
                        if let Some(&new_w) = alt_windows.choose(rng) {
                            *last = GpExpr::IntLit(new_w);
                            GpExpr::call(op, new_args)
                        } else {
                            continue;
                        }
                    } else {
                        continue;
                    }
                } else if op == Op::TsSma && args.len() == 3 && rng.random_bool(0.6) {
                    let mut new_args = args.clone();
                    let cur_n = match args[1] {
                        GpExpr::IntLit(v) => v,
                        _ => continue,
                    };
                    let alt_windows: Vec<i64> = grammar
                        .windows
                        .iter()
                        .copied()
                        .filter(|&w| w != cur_n)
                        .collect();
                    let Some(&new_n) = alt_windows.choose(rng) else {
                        continue;
                    };
                    let new_m = if new_n >= 2 && rng.random_bool(0.5) {
                        2
                    } else {
                        1
                    };
                    new_args[1] = GpExpr::IntLit(new_n);
                    new_args[2] = GpExpr::IntLit(new_m);
                    GpExpr::call(op, new_args)
                } else if let Some(new_op) = equivalent_op(grammar, op, rng) {
                    GpExpr::call(new_op, args.clone())
                } else {
                    continue;
                }
            }
            GpExpr::IntLit(_) => continue,
        };
        let Some(candidate) = parent.expr.replace_at(&pos.path, replacement) else {
            continue;
        };
        if let Some(ind) = Individual::build(
            grammar,
            candidate,
            parent.ancestors.clone(),
            generation,
            true,
        ) {
            return Some(ind);
        }
    }
    None
}

/// Hoist mutation: promotes a valid proper `Panel<numeric>` subtree to become the new root (anti-bloat).
pub fn hoist_mutate<R: Rng>(
    grammar: &GpGrammar,
    parent: &Individual,
    generation: usize,
    rng: &mut R,
) -> Option<Individual> {
    let positions = parent.expr.collect_positions(grammar.market).ok()?;
    let candidates: Vec<_> = positions
        .iter()
        .filter(|p| {
            !p.path.is_empty()
                && p.ty.shape == Shape::Panel
                && p.ty.value_type != ValueType::Bool
                && p.nodes >= grammar.min_ast_nodes
        })
        .collect();
    let target = candidates.choose(rng)?;
    let sub = parent.expr.get_at(&target.path)?.clone();
    Individual::build(grammar, sub, parent.ancestors.clone(), generation, true)
}

fn equivalent_op<R: Rng>(grammar: &GpGrammar, op: Op, rng: &mut R) -> Option<Op> {
    use Op::*;
    let group: &[Op] = match op {
        TsMean | TsDecayLinear | TsWma | TsMax | TsMin | TsStd | TsDelay | TsDelta => &[
            TsMean,
            TsDecayLinear,
            TsWma,
            TsMax,
            TsMin,
            TsStd,
            TsDelay,
            TsDelta,
        ],
        TsRet | TsRank | TsArgMax | TsArgMin => &[TsRet, TsRank, TsArgMax, TsArgMin],
        CsRank | CsZscore | CsScale | CsIndNeutralizeSector | CsIndNeutralizeIndustry => &[
            CsRank,
            CsZscore,
            CsScale,
            CsIndNeutralizeSector,
            CsIndNeutralizeIndustry,
        ],
        Add | Sub | Max | Min => &[Add, Sub, Max, Min],
        Gt | Lt => &[Gt, Lt],
        Sign | Log1p | Sqrt => &[Sign, Log1p, Sqrt],
        Neg | Abs => &[Neg, Abs],
        _ => return None,
    };
    let alts: Vec<Op> = group
        .iter()
        .copied()
        .filter(|&cand| cand != op && cand.supported_markets().supports(grammar.market))
        .collect();
    alts.choose(rng).copied()
}
