#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
mod inner {
    use crate::GpError;
    use qsuite_core::MarketDomain;
    use qsuite_factor::{
        BuiltinField, Expr, ExprKind, ExprType, FactorSpec, FloatBits, Op, ParamValue, Shape,
        ValueType, max_window_for_market,
    };
    use serde::{Deserialize, Serialize};
    use std::collections::HashMap;
    use std::fmt::Write as _;

    /// Canonical strong-typed GP expression node (no step references, no `Op::Pos`).
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    pub enum GpExpr {
        IntLit(i64),
        /// Stored as normalized IEEE-754 bits (with `-0.0` canonicalized to `+0.0`).
        FloatLit(u64),
        /// Stored as canonical built-in field identifier (e.g. `"close"`).
        Field(String),
        Call {
            op: String,
            args: Vec<GpExpr>,
        },
    }

    impl GpExpr {
        pub fn float_bits(bits: FloatBits) -> Self {
            Self::FloatLit(bits.to_bits())
        }

        pub fn float_f64(value: f64) -> Result<Self, GpError> {
            let bits = FloatBits::from_f64(value).ok_or_else(|| {
                GpError::InvalidExpr(format!("non-finite float literal: {value}"))
            })?;
            Ok(Self::FloatLit(bits.to_bits()))
        }

        pub fn field(f: BuiltinField) -> Self {
            Self::Field(f.as_str().to_owned())
        }

        pub fn call(op: Op, args: Vec<Self>) -> Self {
            Self::Call {
                op: op.func_name().to_owned(),
                args,
            }
        }

        pub fn as_op(&self) -> Result<Option<(Op, &[Self])>, GpError> {
            match self {
                Self::Call { op, args } => {
                    let parsed = Op::from_func_name(op)
                        .ok_or_else(|| GpError::InvalidExpr(format!("unknown operator '{op}'")))?;
                    Ok(Some((parsed, args.as_slice())))
                }
                _ => Ok(None),
            }
        }

        pub fn as_builtin_field(&self) -> Result<Option<BuiltinField>, GpError> {
            match self {
                Self::Field(name) => {
                    let f = BuiltinField::from_ident(name).ok_or_else(|| {
                        GpError::InvalidExpr(format!("unknown builtin field '{name}'"))
                    })?;
                    Ok(Some(f))
                }
                _ => Ok(None),
            }
        }

        pub fn is_zero_literal(&self) -> bool {
            match self {
                Self::IntLit(0) => true,
                Self::FloatLit(bits) => f64::from_bits(*bits) == 0.0,
                Self::Call { op, args } if op == "neg" && args.len() == 1 => {
                    args[0].is_zero_literal()
                }
                _ => false,
            }
        }

        pub fn is_one_literal(&self) -> bool {
            match self {
                Self::IntLit(1) => true,
                Self::FloatLit(bits) => f64::from_bits(*bits) == 1.0,
                _ => false,
            }
        }

        /// Returns `Some(1)` for positive finite literals, `Some(-1)` for negative, `Some(0)` for zero.
        pub fn literal_sign(&self) -> Option<i8> {
            match self {
                Self::IntLit(v) => Some(v.signum() as i8),
                Self::FloatLit(bits) => {
                    let v = f64::from_bits(*bits);
                    if !v.is_finite() {
                        None
                    } else if v > 0.0 {
                        Some(1)
                    } else if v < 0.0 {
                        Some(-1)
                    } else {
                        Some(0)
                    }
                }
                Self::Call { op, args } if op == "neg" && args.len() == 1 => {
                    args[0].literal_sign().map(|s| -s)
                }
                _ => None,
            }
        }

        pub fn is_const_literal(&self) -> bool {
            self.literal_sign().is_some()
        }

        pub fn node_count(&self) -> usize {
            match self {
                Self::Call { args, .. } => 1 + args.iter().map(Self::node_count).sum::<usize>(),
                _ => 1,
            }
        }

        pub fn depth(&self) -> usize {
            match self {
                Self::Call { args, .. } => 1 + args.iter().map(Self::depth).max().unwrap_or(0),
                _ => 1,
            }
        }

        pub fn contains_op(&self, target: Op) -> bool {
            match self {
                Self::Call { op, args } => {
                    op == target.func_name() || args.iter().any(|a| a.contains_op(target))
                }
                _ => false,
            }
        }

        pub fn collect_windows(&self, out: &mut Vec<i64>) -> Result<(), GpError> {
            if let Some((op, args)) = self.as_op()? {
                match op {
                    Op::TsSma => {
                        if let Some(Self::IntLit(n)) = args.get(1) {
                            out.push(*n);
                        }
                    }
                    Op::TsRegBetaIf => {
                        if let Some(Self::IntLit(d)) = args.get(3) {
                            out.push(*d);
                        }
                    }
                    _ if is_rolling_op(op) => {
                        if let Some(Self::IntLit(d)) = args.last() {
                            out.push(*d);
                        }
                    }
                    _ => {}
                }
                for arg in args {
                    arg.collect_windows(out)?;
                }
            }
            Ok(())
        }

        /// Flattens a `FactorSpec` (`[params]` + `[steps]`) into a single root `GpExpr`.
        /// Rejects `Op::ToRawNumber`, `Op::TsRegBetaIf` (not in GP grammar), or unsupported market fields/ops.
        pub fn from_factor_spec(spec: &FactorSpec, market: MarketDomain) -> Result<Self, GpError> {
            let mut env: HashMap<String, Self> = HashMap::new();
            for (name, val) in &spec.effective_params {
                let expr = match *val {
                    ParamValue::Int(i) => Self::IntLit(i),
                    ParamValue::Float(bits) => Self::FloatLit(bits.to_bits()),
                };
                env.insert(name.clone(), expr);
            }
            let mut last = None;
            for step in &spec.steps {
                let inlined = inline_expr(&step.expr, &env, market)?;
                env.insert(step.name.clone(), inlined.clone());
                last = Some(inlined);
            }
            let root = last.ok_or_else(|| GpError::InvalidExpr("empty [steps]".into()))?;
            if root.contains_op(Op::ToRawNumber) {
                return Err(GpError::InvalidExpr(
                    "to_raw_number is disallowed in GP expressions".into(),
                ));
            }
            let _ = root.expr_type(market)?;
            Ok(root)
        }

        /// Infers `(Shape, ValueType)` matching `qsuite-factor/src/typecheck.rs`.
        pub fn expr_type(&self, market: MarketDomain) -> Result<ExprType, GpError> {
            use Op::*;
            use ValueType::*;
            let max_w = max_window_for_market(market);
            match self {
                Self::IntLit(_) | Self::FloatLit(_) => Ok(ExprType {
                    shape: Shape::Scalar,
                    value_type: Number,
                }),
                Self::Field(name) => {
                    let f = BuiltinField::from_ident(name)
                        .ok_or_else(|| GpError::InvalidExpr(format!("unknown field '{name}'")))?;
                    if !f.supported_markets().supports(market) {
                        return Err(GpError::InvalidExpr(format!(
                            "field '{name}' not supported in {}",
                            market.as_str()
                        )));
                    }
                    Ok(f.expr_type())
                }
                Self::Call { op: op_name, args } => {
                    let op = Op::from_func_name(op_name).ok_or_else(|| {
                        GpError::InvalidExpr(format!("unknown operator '{op_name}'"))
                    })?;
                    if !op.supported_markets().supports(market) {
                        return Err(GpError::InvalidExpr(format!(
                            "operator '{op_name}' not supported in {}",
                            market.as_str()
                        )));
                    }
                    if args.len() != op.arity() {
                        return Err(GpError::InvalidExpr(format!(
                            "operator '{op_name}' expects {} args, got {}",
                            op.arity(),
                            args.len()
                        )));
                    }
                    let tys: Vec<ExprType> = args
                        .iter()
                        .map(|a| a.expr_type(market))
                        .collect::<Result<_, _>>()?;
                    let vt = |i: usize| tys[i].value_type;
                    let shape = tys.iter().map(|t| t.shape).max().unwrap_or(Shape::Scalar);
                    let aligned = |i: usize, j: usize| {
                        if vt(i) == Bool || vt(j) == Bool {
                            None
                        } else if vt(i) == vt(j) || args[j].is_zero_literal() {
                            Some(vt(i))
                        } else if args[i].is_zero_literal() {
                            Some(vt(j))
                        } else {
                            None
                        }
                    };
                    let first = vt(0);
                    let numeric = first != Bool;
                    let value_type = match op {
                        Pos | Neg | Abs if numeric => first,
                        Add | Sub | Max | Min if numeric && first == vt(1) => first,
                        Clip if numeric && first == vt(1) && first == vt(2) => first,
                        Mul if numeric && vt(1) != Bool && (first == Number || vt(1) == Number) => {
                            if first == Number {
                                vt(1)
                            } else {
                                first
                            }
                        }
                        SafeDiv if numeric && first == vt(1) => Number,
                        SafeDiv if numeric && vt(1) == Number => first,
                        Sign | Log1p | Sqrt if first == Number => Number,
                        Power if first == Number && vt(1) == Number => Number,
                        ToRawNumber if matches!(shape, Shape::Panel | Shape::Series) && numeric => {
                            Number
                        }
                        Gt | Ge | Lt | Le if aligned(0, 1).is_some() => Bool,
                        And | Or if first == Bool && vt(1) == Bool => Bool,
                        Not if first == Bool => Bool,
                        FillNan if tys[0].shape != Shape::Scalar && numeric => aligned(0, 1)
                            .ok_or_else(|| {
                                GpError::InvalidExpr("fill_nan incompatible units".into())
                            })?,
                        Where if first == Bool => aligned(1, 2).ok_or_else(|| {
                            GpError::InvalidExpr("where incompatible branches".into())
                        })?,
                        CsRank
                        | CsZscore
                        | CsScale
                        | CsIndNeutralizeSector
                        | CsIndNeutralizeIndustry
                        | CsIndNeutralizeSubindustry
                            if shape == Shape::Panel && numeric =>
                        {
                            Number
                        }
                        TsSma if numeric && tys[0].shape != Shape::Scalar => {
                            let n = match args[1] {
                                Self::IntLit(v) if (1..=max_w).contains(&v) => v,
                                _ => {
                                    return Err(GpError::InvalidExpr(
                                        "invalid ts_sma n window".into(),
                                    ));
                                }
                            };
                            match args[2] {
                                Self::IntLit(v) if (1..=n).contains(&v) => first,
                                _ => {
                                    return Err(GpError::InvalidExpr(
                                        "invalid ts_sma m weight".into(),
                                    ));
                                }
                            }
                        }
                        TsRegBetaIf
                            if numeric
                                && first == vt(1)
                                && tys[0].shape != Shape::Scalar
                                && tys[1].shape != Shape::Scalar
                                && vt(2) == Bool
                                && tys[2].shape != Shape::Scalar =>
                        {
                            match args[3] {
                                Self::IntLit(d) if (2..=max_w).contains(&d) => Number,
                                _ => {
                                    return Err(GpError::InvalidExpr(
                                        "invalid ts_regbeta_if window".into(),
                                    ));
                                }
                            }
                        }
                        op if is_rolling_op(op) => {
                            if op == TsProduct && first != Number {
                                return Err(GpError::InvalidExpr(
                                    "ts_product requires Number".into(),
                                ));
                            }
                            if !matches!(args.last(), Some(Self::IntLit(d)) if (1..=max_w).contains(d))
                            {
                                return Err(GpError::InvalidExpr(format!(
                                    "invalid rolling window for {}",
                                    op.func_name()
                                )));
                            }
                            if (0..args.len() - 1)
                                .any(|i| vt(i) == Bool || tys[i].shape == Shape::Scalar)
                            {
                                return Err(GpError::InvalidExpr(format!(
                                    "rolling input for {} must be numeric series/panel",
                                    op.func_name()
                                )));
                            }
                            if matches!(
                                op,
                                TsRet | TsRank | TsArgMax | TsArgMin | TsProduct | TsCorr
                            ) {
                                Number
                            } else {
                                first
                            }
                        }
                        _ => {
                            return Err(GpError::InvalidExpr(format!(
                                "incompatible types for {op_name}: {tys:?}"
                            )));
                        }
                    };
                    Ok(ExprType { shape, value_type })
                }
            }
        }

        /// Renders the expression into a pure-formula TOML document `[steps]\noutput = "..."`.
        pub fn to_expr_toml(&self) -> String {
            let mut body = String::new();
            self.write_expr(&mut body);
            format!("[steps]\noutput = \"{body}\"\n")
        }

        fn write_expr(&self, out: &mut String) {
            match self {
                Self::IntLit(i) => {
                    let _ = write!(out, "{i}");
                }
                Self::FloatLit(bits) => {
                    let mut v = f64::from_bits(*bits);
                    if v == 0.0 {
                        v = 0.0;
                    }
                    let s = format!("{v}");
                    if s.contains('.') || s.contains('e') || s.contains('E') {
                        out.push_str(&s);
                    } else {
                        out.push_str(&s);
                        out.push_str(".0");
                    }
                }
                Self::Field(name) => out.push_str(name),
                Self::Call { op, args } => match (op.as_str(), args.as_slice()) {
                    ("neg", [a]) => {
                        out.push_str("(-(");
                        a.write_expr(out);
                        out.push_str("))");
                    }
                    ("add", [a, b]) => {
                        out.push('(');
                        a.write_expr(out);
                        out.push_str(" + ");
                        b.write_expr(out);
                        out.push(')');
                    }
                    ("sub", [a, b]) => {
                        out.push('(');
                        a.write_expr(out);
                        out.push_str(" - ");
                        b.write_expr(out);
                        out.push(')');
                    }
                    ("mul", [a, b]) => {
                        out.push('(');
                        a.write_expr(out);
                        out.push_str(" * ");
                        b.write_expr(out);
                        out.push(')');
                    }
                    ("safe_div", [a, b]) => {
                        out.push('(');
                        a.write_expr(out);
                        out.push_str(" / ");
                        b.write_expr(out);
                        out.push(')');
                    }
                    _ => {
                        out.push_str(op);
                        out.push('(');
                        for (i, arg) in args.iter().enumerate() {
                            if i > 0 {
                                out.push_str(", ");
                            }
                            arg.write_expr(out);
                        }
                        out.push(')');
                    }
                },
            }
        }

        /// Returns all replaceable AST positions with their `(path, type, depth_above, is_window_arg)`.
        pub fn collect_positions(
            &self,
            market: MarketDomain,
        ) -> Result<Vec<NodePosition>, GpError> {
            let mut out = Vec::new();
            let mut path = Vec::new();
            self.collect_positions_inner(market, &mut path, false, &mut out)?;
            Ok(out)
        }

        fn collect_positions_inner(
            &self,
            market: MarketDomain,
            path: &mut Vec<usize>,
            is_param_arg: bool,
            out: &mut Vec<NodePosition>,
        ) -> Result<(), GpError> {
            if !is_param_arg {
                let ty = self.expr_type(market)?;
                out.push(NodePosition {
                    path: path.clone(),
                    ty,
                    depth_above: path.len(),
                    nodes: self.node_count(),
                    is_call: matches!(self, Self::Call { .. }),
                });
            }
            if let Some((op, args)) = self.as_op()? {
                let param_start = rolling_param_start(op, args.len());
                for (i, arg) in args.iter().enumerate() {
                    path.push(i);
                    let child_is_param = is_param_arg || i >= param_start;
                    arg.collect_positions_inner(market, path, child_is_param, out)?;
                    path.pop();
                }
            }
            Ok(())
        }

        pub fn get_at(&self, path: &[usize]) -> Option<&Self> {
            let mut cur = self;
            for &idx in path {
                match cur {
                    Self::Call { args, .. } => cur = args.get(idx)?,
                    _ => return None,
                }
            }
            Some(cur)
        }

        pub fn replace_at(&self, path: &[usize], replacement: Self) -> Option<Self> {
            if path.is_empty() {
                return Some(replacement);
            }
            let (first, rest) = path.split_first()?;
            match self {
                Self::Call { op, args } => {
                    let mut new_args = args.clone();
                    let child = new_args.get(*first)?.replace_at(rest, replacement)?;
                    new_args[*first] = child;
                    Some(Self::Call {
                        op: op.clone(),
                        args: new_args,
                    })
                }
                _ => None,
            }
        }
    }

    #[derive(Debug, Clone)]
    pub struct NodePosition {
        pub path: Vec<usize>,
        pub ty: ExprType,
        /// Number of ancestor edges above this node (`0` at root).
        pub depth_above: usize,
        pub nodes: usize,
        pub is_call: bool,
    }

    pub fn is_rolling_op(op: Op) -> bool {
        use Op::*;
        matches!(
            op,
            TsDelay
                | TsDelta
                | TsMean
                | TsStd
                | TsMax
                | TsMin
                | TsDecayLinear
                | TsWma
                | TsSumacMax
                | TsSumacMin
                | TsRet
                | TsRank
                | TsCorr
                | TsArgMax
                | TsArgMin
                | TsProduct
        )
    }

    /// Index of the first integer parameter argument (windows/weights) for `op`.
    pub fn rolling_param_start(op: Op, arity: usize) -> usize {
        match op {
            Op::TsSma => 1,
            Op::TsRegBetaIf => 3,
            _ if is_rolling_op(op) => arity.saturating_sub(1),
            _ => arity,
        }
    }

    fn inline_expr(
        expr: &Expr,
        env: &HashMap<String, GpExpr>,
        market: MarketDomain,
    ) -> Result<GpExpr, GpError> {
        match &expr.kind {
            ExprKind::IntLit(i) => Ok(GpExpr::IntLit(*i)),
            ExprKind::FloatLit(bits) => Ok(GpExpr::float_bits(*bits)),
            ExprKind::Ident(name) => {
                if let Some(val) = env.get(name) {
                    Ok(val.clone())
                } else if let Some(field) = BuiltinField::from_ident(name) {
                    if !field.supported_markets().supports(market) {
                        return Err(GpError::InvalidExpr(format!(
                            "field '{name}' not supported in {}",
                            market.as_str()
                        )));
                    }
                    Ok(GpExpr::field(field))
                } else {
                    Err(GpError::InvalidExpr(format!("unknown identifier '{name}'")))
                }
            }
            ExprKind::Call { op, args } => {
                if *op == Op::Pos {
                    let only = args
                        .first()
                        .ok_or_else(|| GpError::InvalidExpr("pos requires 1 arg".into()))?;
                    return inline_expr(only, env, market);
                }
                if *op == Op::ToRawNumber {
                    return Err(GpError::InvalidExpr(
                        "to_raw_number is disallowed in GP expressions".into(),
                    ));
                }
                if !op.supported_markets().supports(market) {
                    return Err(GpError::InvalidExpr(format!(
                        "operator '{}' not supported in {}",
                        op.func_name(),
                        market.as_str()
                    )));
                }
                let inlined_args: Vec<GpExpr> = args
                    .iter()
                    .map(|a| inline_expr(a, env, market))
                    .collect::<Result<_, _>>()?;
                Ok(GpExpr::call(*op, inlined_args))
            }
        }
    }
}

pub use inner::*;
