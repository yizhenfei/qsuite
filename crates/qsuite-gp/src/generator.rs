#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
mod inner {
    use crate::GpError;
    use crate::grammar::{GpGrammar, Production};
    use crate::simplify::simplify;
    use crate::tree::GpExpr;
    use qsuite_factor::{ExprType, FactorSpec, Op, Shape, ValueType, check_factor_for_market};
    use qsuite_factor_types::gp::{GpSeedConfig, GpSeedMode};
    use rand::Rng;
    use rand::seq::IndexedRandom;
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct SeedInput {
        pub factor_id: i64,
        pub expr_toml: String,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct BuildingBlock {
        pub expr: GpExpr,
        pub factor_id: i64,
        pub nodes: usize,
        pub depth: usize,
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct BuildingBlockBank {
        /// Keyed by JSON-encoded `ExprType` name string (`"Panel:Number"`) for stable serde.
        pub buckets: BTreeMap<String, Vec<BuildingBlock>>,
    }

    fn type_key(ty: ExprType) -> String {
        format!("{}:{}", ty.shape.as_str(), ty.value_type.as_str())
    }

    impl BuildingBlockBank {
        pub fn insert(&mut self, ty: ExprType, block: BuildingBlock) {
            let bucket = self.buckets.entry(type_key(ty)).or_default();
            if bucket.len() >= 128 {
                return;
            }
            if !bucket.iter().any(|b| b.expr == block.expr) {
                bucket.push(block);
            }
        }

        pub fn pick<R: Rng>(
            &self,
            ty: ExprType,
            max_depth: usize,
            max_nodes: usize,
            rng: &mut R,
        ) -> Option<&BuildingBlock> {
            let bucket = self.buckets.get(&type_key(ty))?;
            let eligible: Vec<_> = bucket
                .iter()
                .filter(|b| b.depth <= max_depth && b.nodes <= max_nodes)
                .collect();
            eligible.choose(rng).copied()
        }

        pub fn is_empty(&self) -> bool {
            self.buckets.values().all(Vec::is_empty)
        }
    }

    #[derive(Debug, Clone)]
    pub struct ParsedSeeds {
        pub full_trees: Vec<(GpExpr, i64)>,
        pub bank: BuildingBlockBank,
        pub warnings: Vec<String>,
    }

    pub fn parse_seeds(
        grammar: &GpGrammar,
        seeds: &[SeedInput],
        mode: GpSeedMode,
    ) -> Result<ParsedSeeds, GpError> {
        let mut full_trees = Vec::new();
        let mut bank = BuildingBlockBank::default();
        let mut warnings = Vec::new();

        for seed in seeds {
            let spec = match FactorSpec::parse_toml(&seed.expr_toml) {
                Ok(s) => s,
                Err(e) => {
                    warnings.push(format!("skip seed #{}: parse error: {e}", seed.factor_id));
                    continue;
                }
            };
            if let Err(e) = check_factor_for_market(&spec, grammar.market) {
                warnings.push(format!("skip seed #{}: type error: {e}", seed.factor_id));
                continue;
            }
            let expr = match GpExpr::from_factor_spec(&spec, grammar.market) {
                Ok(e) => e,
                Err(e) => {
                    warnings.push(format!("skip seed #{}: {e}", seed.factor_id));
                    continue;
                }
            };
            // Extract legal building blocks (2..=8 nodes) even if the full seed exceeds max_depth.
            if let Ok(positions) = expr.collect_positions(grammar.market) {
                for pos in positions {
                    if (2..=8).contains(&pos.nodes)
                        && let Some(sub) = expr.get_at(&pos.path)
                        && !sub.contains_op(Op::ToRawNumber)
                        && !sub.contains_op(Op::TsRegBetaIf)
                        && {
                            let mut wins = Vec::new();
                            sub.collect_windows(&mut wins).is_ok()
                                && wins.iter().all(|w| grammar.windows.contains(w))
                        }
                    {
                        bank.insert(
                            pos.ty,
                            BuildingBlock {
                                expr: sub.clone(),
                                factor_id: seed.factor_id,
                                nodes: pos.nodes,
                                depth: sub.depth(),
                            },
                        );
                    }
                }
            }
            if let Some(simplified) = simplify(expr) {
                let nodes = simplified.node_count();
                let depth = simplified.depth();
                let mut wins = Vec::new();
                let windows_ok = simplified.collect_windows(&mut wins).is_ok()
                    && wins.iter().all(|w| grammar.windows.contains(w));
                if nodes <= grammar.max_ast_nodes
                    && depth <= grammar.max_ast_depth
                    && windows_ok
                    && let Ok(ty) = simplified.expr_type(grammar.market)
                    && ty.shape == Shape::Panel
                    && ty.value_type != ValueType::Bool
                {
                    full_trees.push((simplified, seed.factor_id));
                } else {
                    warnings.push(format!(
                        "seed #{} exceeds complexity or window grid ({nodes} nodes, depth {depth}, windows_ok={windows_ok}); extracted building blocks only",
                        seed.factor_id
                    ));
                }
            }
        }

        if mode == GpSeedMode::SeedOnly && full_trees.is_empty() {
            return Err(GpError::NoValidSeeds);
        }
        if mode == GpSeedMode::Hybrid && full_trees.is_empty() && bank.is_empty() {
            warnings.push("no valid seeds found for hybrid mode; falling back to random".into());
        }
        Ok(ParsedSeeds {
            full_trees,
            bank,
            warnings,
        })
    }

    /// Generates a random type-safe subtree of target `ty` within `(remaining_depth, remaining_nodes)`.
    #[allow(clippy::too_many_arguments)]
    pub fn generate_subtree<R: Rng>(
        grammar: &GpGrammar,
        ty: ExprType,
        max_depth: usize,
        max_nodes: usize,
        full_mode: bool,
        bank: Option<&BuildingBlockBank>,
        bb_prob: f64,
        rng: &mut R,
    ) -> Option<(GpExpr, Option<i64>)> {
        if max_depth == 0 || max_nodes == 0 {
            return None;
        }
        // Optionally reuse a seed building block when available.
        if let Some(bank) = bank
            && bb_prob > 0.0
            && max_nodes >= 2
            && rng.random::<f64>() < bb_prob
            && let Some(bb) = bank.pick(ty, max_depth, max_nodes, rng)
        {
            return Some((bb.expr.clone(), Some(bb.factor_id)));
        }

        let can_term = grammar.has_terminal(ty);
        if max_depth == 1 || max_nodes < 2 {
            return pick_terminal(grammar, ty, rng).map(|e| (e, None));
        }

        // In Grow mode, allow stopping at a terminal with probability 0.25 if one exists.
        if !full_mode && can_term && rng.random::<f64>() < 0.25 {
            return pick_terminal(grammar, ty, rng).map(|e| (e, None));
        }

        let prods = grammar.productions_by_type.get(&ty)?;
        let eligible: Vec<&Production> = prods
            .iter()
            .filter(|p| {
                let param_nodes = match p.op {
                    Op::TsSma => 2,
                    _ if p.is_rolling => 1,
                    _ => 0,
                };
                1 + param_nodes + p.arg_types.len() <= max_nodes
            })
            .collect();

        if eligible.is_empty() {
            return pick_terminal(grammar, ty, rng).map(|e| (e, None));
        }

        // Shuffle attempts up to 4 productions to avoid hitting dead ends under tight budgets.
        for _ in 0..4 {
            let prod = *eligible.choose(rng)?;
            let param_nodes = match prod.op {
                Op::TsSma => 2,
                _ if prod.is_rolling => 1,
                _ => 0,
            };
            let mut rem_nodes = max_nodes.saturating_sub(1 + param_nodes);
            let mut args = Vec::with_capacity(prod.arg_types.len() + param_nodes);
            let mut ancestor = None;
            let mut ok = true;
            let arity = prod.arg_types.len();
            for (i, &arg_ty) in prod.arg_types.iter().enumerate() {
                let reserve = arity - i - 1;
                let budget = rem_nodes.saturating_sub(reserve);
                let Some((child, child_anc)) = generate_subtree(
                    grammar,
                    arg_ty,
                    max_depth - 1,
                    budget,
                    full_mode,
                    bank,
                    bb_prob * 0.5,
                    rng,
                ) else {
                    ok = false;
                    break;
                };
                rem_nodes = rem_nodes.saturating_sub(child.node_count());
                if ancestor.is_none() {
                    ancestor = child_anc;
                }
                args.push(child);
            }
            if !ok {
                continue;
            }
            if prod.is_rolling {
                let w = *grammar.windows.choose(rng)?;
                args.push(GpExpr::IntLit(w));
                if prod.op == Op::TsSma {
                    let m = if w >= 2 && rng.random_bool(0.5) { 2 } else { 1 };
                    args.push(GpExpr::IntLit(m));
                }
            }
            return Some((GpExpr::call(prod.op, args), ancestor));
        }

        pick_terminal(grammar, ty, rng).map(|e| (e, None))
    }

    pub fn pick_terminal<R: Rng>(grammar: &GpGrammar, ty: ExprType, rng: &mut R) -> Option<GpExpr> {
        if ty.shape == Shape::Scalar && ty.value_type == ValueType::Number {
            let bits = *grammar.constants.choose(rng)?;
            return Some(GpExpr::float_bits(bits));
        }
        let fields = grammar.fields_by_type.get(&ty)?;
        let field = *fields.choose(rng)?;
        Some(GpExpr::field(field))
    }

    /// Generates a Ramped Half-and-Half root tree targeting `Panel<Number>`.
    pub fn generate_ramped_root<R: Rng>(
        grammar: &GpGrammar,
        index: usize,
        bank: Option<&BuildingBlockBank>,
        bb_prob: f64,
        rng: &mut R,
    ) -> Option<(GpExpr, Vec<i64>)> {
        let depth_span = (grammar.max_ast_depth - 2).max(1) + 1;
        let target_depth = 2 + (index % depth_span);
        let full_mode = index.is_multiple_of(2);
        for _ in 0..8 {
            let Some((raw, anc)) = generate_subtree(
                grammar,
                grammar.target_root_type,
                target_depth,
                grammar.max_ast_nodes,
                full_mode,
                bank,
                bb_prob,
                rng,
            ) else {
                continue;
            };
            let Some(expr) = simplify(raw) else {
                continue;
            };
            let nodes = expr.node_count();
            let depth = expr.depth();
            if nodes >= grammar.min_ast_nodes
                && nodes <= grammar.max_ast_nodes
                && depth <= grammar.max_ast_depth
            {
                let ancestors = anc.into_iter().collect();
                return Some((expr, ancestors));
            }
        }
        None
    }

    pub fn seed_quota(seed_cfg: &GpSeedConfig, population_size: usize, has_seeds: bool) -> usize {
        if !has_seeds {
            return 0;
        }
        match seed_cfg.mode {
            GpSeedMode::Random => 0,
            GpSeedMode::SeedOnly => population_size,
            GpSeedMode::Hybrid => ((population_size as f64) * seed_cfg.seed_ratio)
                .round()
                .clamp(1.0, population_size as f64) as usize,
        }
    }
}

pub use inner::*;
