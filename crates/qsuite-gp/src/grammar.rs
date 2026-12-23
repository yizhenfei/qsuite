#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
mod inner {
    use crate::GpError;
    use qsuite_core::MarketDomain;
    use qsuite_factor::{BuiltinField, Dataset, ExprType, FloatBits, Op, Shape, ValueType};
    use qsuite_factor_types::gp::{GpFieldGroup, GpSpaceConfig};
    use std::collections::{BTreeMap, BTreeSet};

    /// Describes a concrete operator production yielding `output_type` from `arg_types`.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Production {
        pub op: Op,
        pub output_type: ExprType,
        pub arg_types: Vec<ExprType>,
        /// For `TsSma`: `(n, m)` chosen from grammar parameters.
        /// For other rolling ops: `d` stored as first element.
        pub is_rolling: bool,
    }

    #[derive(Debug, Clone)]
    pub struct GpGrammar {
        pub market: MarketDomain,
        pub windows: Vec<i64>,
        pub constants: Vec<FloatBits>,
        pub fields_by_type: BTreeMap<ExprType, Vec<BuiltinField>>,
        pub all_fields: Vec<BuiltinField>,
        pub productions_by_type: BTreeMap<ExprType, Vec<Production>>,
        pub target_root_type: ExprType,
        pub max_ast_depth: usize,
        pub max_ast_nodes: usize,
        pub min_ast_nodes: usize,
    }

    /// Maps a built-in field to its `GpFieldGroup`, excluding institutional/traps fields.
    pub fn field_group_of(field: BuiltinField) -> Option<GpFieldGroup> {
        use BuiltinField::*;
        if let Some(ds) = field.dataset() {
            return match ds {
                Dataset::DailyBasic => Some(GpFieldGroup::DailyBasic),
                Dataset::MoneyFlow => Some(GpFieldGroup::MoneyFlow),
                Dataset::MarginTrading => Some(GpFieldGroup::MarginTrading),
                Dataset::FinancialReport => Some(GpFieldGroup::FinancialReport),
                Dataset::IntradayAgg => Some(GpFieldGroup::Intraday),
                Dataset::SecurityOwnership => Some(GpFieldGroup::Ownership),
                Dataset::Forecast
                | Dataset::Express
                | Dataset::ShareFloat
                | Dataset::HolderTrade
                | Dataset::Repurchase
                | Dataset::PledgeStat
                | Dataset::HolderNumber => Some(GpFieldGroup::Events),
                Dataset::FundShare => None,
            };
        }
        match field {
            AdjOpen | AdjHigh | AdjLow | AdjClose | AdjVwap | AdjVolume | Amount | BenchOpen
            | BenchClose | BenchAmount | Cap | CircCap => Some(GpFieldGroup::PriceVolume),
            // Explicitly exclude raw_close, pre_close, limit_up, limit_down, has_price_limit, is_st, list_days
            // and crypto-only fields in cn_a mode.
            _ => None,
        }
    }

    impl GpGrammar {
        pub fn new(market: MarketDomain, space: &GpSpaceConfig) -> Result<Self, GpError> {
            space.validate().map_err(GpError::InvalidConfig)?;
            let selected_groups: BTreeSet<GpFieldGroup> =
                space.field_groups.iter().copied().collect();
            let windows = space.normalized_windows();
            let mut constants = Vec::new();
            for &c in &space.constants {
                let bits = FloatBits::from_f64(c)
                    .ok_or_else(|| GpError::InvalidConfig(format!("non-finite constant: {c}")))?;
                if !constants.contains(&bits) {
                    constants.push(bits);
                }
            }

            let mut fields_by_type: BTreeMap<ExprType, Vec<BuiltinField>> = BTreeMap::new();
            let mut all_fields = Vec::new();
            for &field in BuiltinField::ALL {
                if !field.supported_markets().supports(market) {
                    continue;
                }
                let Some(group) = field_group_of(field) else {
                    continue;
                };
                if !selected_groups.contains(&group) {
                    continue;
                }
                let ty = field.expr_type();
                fields_by_type.entry(ty).or_default().push(field);
                all_fields.push(field);
            }
            if all_fields.is_empty() {
                return Err(GpError::InvalidConfig(
                    "selected field_groups yield zero fields for market".into(),
                ));
            }

            let target_root_type = ExprType {
                shape: Shape::Panel,
                value_type: ValueType::Number,
            };

            let mut productions_by_type: BTreeMap<ExprType, Vec<Production>> = BTreeMap::new();
            let panel_vts: Vec<ValueType> = fields_by_type
                .keys()
                .filter(|t| t.shape == Shape::Panel && t.value_type != ValueType::Bool)
                .map(|t| t.value_type)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let series_vts: Vec<ValueType> = fields_by_type
                .keys()
                .filter(|t| t.shape == Shape::Series && t.value_type != ValueType::Bool)
                .map(|t| t.value_type)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();

            // Determine all constructible numeric types (starting from terminals and adding Number).
            let mut numeric_vts: BTreeSet<ValueType> =
                panel_vts.iter().chain(series_vts.iter()).copied().collect();
            numeric_vts.insert(ValueType::Number);

            let has_scalar_num = !constants.is_empty();
            let push_prod = |map: &mut BTreeMap<ExprType, Vec<Production>>, p: Production| {
                if p.op.supported_markets().supports(market) {
                    map.entry(p.output_type).or_default().push(p);
                }
            };

            // Add shape-preserving and Number-producing productions for Panel and Series numeric types.
            for shape in [Shape::Panel, Shape::Series] {
                let mut vts_for_shape: BTreeSet<ValueType> = fields_by_type
                    .keys()
                    .filter(|t| t.shape == shape && t.value_type != ValueType::Bool)
                    .map(|t| t.value_type)
                    .collect();
                if shape == Shape::Panel {
                    vts_for_shape.insert(ValueType::Number);
                }
                for &vt in &vts_for_shape {
                    let ty = ExprType {
                        shape,
                        value_type: vt,
                    };
                    let num_ty = ExprType {
                        shape,
                        value_type: ValueType::Number,
                    };

                    // Unary numeric-preserving
                    for op in [Op::Neg, Op::Abs] {
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op,
                                output_type: ty,
                                arg_types: vec![ty],
                                is_rolling: false,
                            },
                        );
                    }

                    // Binary numeric-preserving
                    for op in [Op::Add, Op::Sub, Op::Max, Op::Min] {
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op,
                                output_type: ty,
                                arg_types: vec![ty, ty],
                                is_rolling: false,
                            },
                        );
                    }

                    // Mul with Number (panel or scalar)
                    if vt == ValueType::Number {
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op: Op::Mul,
                                output_type: ty,
                                arg_types: vec![ty, ty],
                                is_rolling: false,
                            },
                        );
                    } else if shape == Shape::Panel {
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op: Op::Mul,
                                output_type: ty,
                                arg_types: vec![ty, num_ty],
                                is_rolling: false,
                            },
                        );
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op: Op::Mul,
                                output_type: ty,
                                arg_types: vec![num_ty, ty],
                                is_rolling: false,
                            },
                        );
                    }

                    // SafeDiv: (T, T) -> Number
                    push_prod(
                        &mut productions_by_type,
                        Production {
                            op: Op::SafeDiv,
                            output_type: num_ty,
                            arg_types: vec![ty, ty],
                            is_rolling: false,
                        },
                    );
                    if vt != ValueType::Number && shape == Shape::Panel {
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op: Op::SafeDiv,
                                output_type: ty,
                                arg_types: vec![ty, num_ty],
                                is_rolling: false,
                            },
                        );
                    }

                    // Dimensionless nonlinear ops
                    if vt == ValueType::Number {
                        for op in [Op::Sign, Op::Log1p, Op::Sqrt] {
                            push_prod(
                                &mut productions_by_type,
                                Production {
                                    op,
                                    output_type: ty,
                                    arg_types: vec![ty],
                                    is_rolling: false,
                                },
                            );
                        }
                    }

                    // Conditional Where: (Bool, T, T) -> T
                    let bool_ty = ExprType {
                        shape,
                        value_type: ValueType::Bool,
                    };
                    push_prod(
                        &mut productions_by_type,
                        Production {
                            op: Op::Where,
                            output_type: ty,
                            arg_types: vec![bool_ty, ty, ty],
                            is_rolling: false,
                        },
                    );

                    // FillNan with scalar constant if available
                    if has_scalar_num && vt == ValueType::Number {
                        let sc_num = ExprType {
                            shape: Shape::Scalar,
                            value_type: ValueType::Number,
                        };
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op: Op::FillNan,
                                output_type: ty,
                                arg_types: vec![ty, sc_num],
                                is_rolling: false,
                            },
                        );
                    }

                    // Comparisons yielding Bool
                    for op in [Op::Gt, Op::Lt] {
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op,
                                output_type: bool_ty,
                                arg_types: vec![ty, ty],
                                is_rolling: false,
                            },
                        );
                    }

                    // Rolling shape-preserving ops
                    for op in [
                        Op::TsDelay,
                        Op::TsDelta,
                        Op::TsMean,
                        Op::TsStd,
                        Op::TsMax,
                        Op::TsMin,
                        Op::TsDecayLinear,
                        Op::TsWma,
                        Op::TsSma,
                    ] {
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op,
                                output_type: ty,
                                arg_types: vec![ty],
                                is_rolling: true,
                            },
                        );
                    }

                    // Rolling Number-producing ops
                    for op in [Op::TsRet, Op::TsRank, Op::TsArgMax, Op::TsArgMin] {
                        push_prod(
                            &mut productions_by_type,
                            Production {
                                op,
                                output_type: num_ty,
                                arg_types: vec![ty],
                                is_rolling: true,
                            },
                        );
                    }

                    // Cross-sectional ops (Panel -> Panel<Number>)
                    if shape == Shape::Panel {
                        for op in [
                            Op::CsRank,
                            Op::CsZscore,
                            Op::CsScale,
                            Op::CsIndNeutralizeSector,
                            Op::CsIndNeutralizeIndustry,
                        ] {
                            push_prod(
                                &mut productions_by_type,
                                Production {
                                    op,
                                    output_type: num_ty,
                                    arg_types: vec![ty],
                                    is_rolling: false,
                                },
                            );
                        }
                    }
                }

                // TsCorr across any pair of numeric types on the same shape (or Panel x Panel).
                if shape == Shape::Panel {
                    let num_ty = ExprType {
                        shape: Shape::Panel,
                        value_type: ValueType::Number,
                    };
                    let panel_types: Vec<ValueType> = vts_for_shape.iter().copied().collect();
                    for (i, &vt1) in panel_types.iter().enumerate() {
                        for &vt2 in &panel_types[i..] {
                            push_prod(
                                &mut productions_by_type,
                                Production {
                                    op: Op::TsCorr,
                                    output_type: num_ty,
                                    arg_types: vec![
                                        ExprType {
                                            shape: Shape::Panel,
                                            value_type: vt1,
                                        },
                                        ExprType {
                                            shape: Shape::Panel,
                                            value_type: vt2,
                                        },
                                    ],
                                    is_rolling: true,
                                },
                            );
                        }
                    }
                }
            }

            // Prune productions whose arg_types are not constructible (fixed-point reachability).
            let mut reachable: BTreeSet<ExprType> = fields_by_type.keys().copied().collect();
            if has_scalar_num {
                reachable.insert(ExprType {
                    shape: Shape::Scalar,
                    value_type: ValueType::Number,
                });
            }
            loop {
                let mut changed = false;
                for (&out_ty, prods) in &productions_by_type {
                    if reachable.contains(&out_ty) {
                        continue;
                    }
                    if prods
                        .iter()
                        .any(|p| p.arg_types.iter().all(|a| reachable.contains(a)))
                    {
                        reachable.insert(out_ty);
                        changed = true;
                    }
                }
                if !changed {
                    break;
                }
            }
            for prods in productions_by_type.values_mut() {
                prods.retain(|p| p.arg_types.iter().all(|a| reachable.contains(a)));
            }
            productions_by_type.retain(|_, prods| !prods.is_empty());

            if !reachable.contains(&target_root_type) {
                return Err(GpError::InvalidConfig(
                    "target root type Panel<Number> is not constructible from selected field_groups"
                        .into(),
                ));
            }

            Ok(Self {
                market,
                windows,
                constants,
                fields_by_type,
                all_fields,
                productions_by_type,
                target_root_type,
                max_ast_depth: space.max_ast_depth,
                max_ast_nodes: space.max_ast_nodes,
                min_ast_nodes: space.min_ast_nodes,
            })
        }

        /// Computes the minimum depth required to build a valid terminal of `ty` (`1` if terminal exists).
        pub fn has_terminal(&self, ty: ExprType) -> bool {
            if ty.shape == Shape::Scalar && ty.value_type == ValueType::Number {
                return !self.constants.is_empty();
            }
            self.fields_by_type.get(&ty).is_some_and(|v| !v.is_empty())
        }

        /// Returns all valid `ExprType`s that have terminals (useful for checking mutation targets).
        pub fn terminal_types(&self) -> Vec<ExprType> {
            let mut out: Vec<_> = self.fields_by_type.keys().copied().collect();
            if !self.constants.is_empty() {
                out.push(ExprType {
                    shape: Shape::Scalar,
                    value_type: ValueType::Number,
                });
            }
            out
        }

        /// Checks whether an expression is a bare size/amount/volume micro-cap trap.
        pub fn is_banned_bare_root(expr: &crate::GpExpr) -> bool {
            let mut cur = expr;
            loop {
                match cur {
                    crate::GpExpr::Field(name) => {
                        return matches!(
                            name.as_str(),
                            "cap" | "circ_cap" | "free_cap" | "amount" | "volume"
                        );
                    }
                    crate::GpExpr::Call { op, args } if args.len() == 1 => match op.as_str() {
                        "neg"
                        | "abs"
                        | "sign"
                        | "log1p"
                        | "sqrt"
                        | "cs_rank"
                        | "cs_zscore"
                        | "cs_scale"
                        | "cs_ind_neutralize_sector"
                        | "cs_ind_neutralize_industry"
                        | "cs_ind_neutralize_subindustry" => {
                            cur = &args[0];
                        }
                        _ => return false,
                    },
                    crate::GpExpr::Call { op, args } if args.len() == 2 => match op.as_str() {
                        "mul" if args[0].is_const_literal() => {
                            cur = &args[1];
                        }
                        "mul" if args[1].is_const_literal() => {
                            cur = &args[0];
                        }
                        "safe_div" if args[1].is_const_literal() => {
                            cur = &args[0];
                        }
                        _ => return false,
                    },
                    _ => return false,
                }
            }
        }
    }
}

pub use inner::*;
