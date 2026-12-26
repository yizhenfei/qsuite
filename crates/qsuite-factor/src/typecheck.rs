use crate::{BuiltinField, Dataset, Expr, ExprKind, FactorError, FactorSpec, Op, ParamValue};
use qsuite_core::MarketDomain;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

pub const fn max_window_for_market(market: MarketDomain) -> i64 {
    match market {
        MarketDomain::CnA => 252,
        MarketDomain::Crypto => 2880,
    }
}

pub(crate) const fn sma_warmup_for_market(n: usize, m: usize, max_w: usize) -> usize {
    if m == n {
        return 0;
    }
    let days = (5 * n).div_ceil(m);
    if days > max_w { max_w } else { days }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Shape {
    Scalar,
    Series,
    Panel,
}
impl Shape {
    pub const ALL: &[Self] = &[Self::Scalar, Self::Series, Self::Panel];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scalar => "Scalar",
            Self::Series => "Series",
            Self::Panel => "Panel",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ValueType {
    Bool,
    AdjPrice,
    RawPrice,
    AdjVolume,
    Amount,
    Number,
}
impl ValueType {
    pub const ALL: &[Self] = &[
        Self::Bool,
        Self::AdjPrice,
        Self::RawPrice,
        Self::AdjVolume,
        Self::Amount,
        Self::Number,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bool => "Bool",
            Self::AdjPrice => "AdjPrice",
            Self::RawPrice => "RawPrice",
            Self::AdjVolume => "AdjVolume",
            Self::Amount => "Amount",
            Self::Number => "Number",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExprType {
    pub shape: Shape,
    pub value_type: ValueType,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExprEquivalence {
    Exact,
    OrientedAlgebraic,
    SignFlipped,
    RankWrapper,
}

impl ExprEquivalence {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::OrientedAlgebraic => "oriented_algebraic",
            Self::SignFlipped => "sign_flipped",
            Self::RankWrapper => "rank_wrapper",
        }
    }
}

impl std::fmt::Display for ExprEquivalence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ExprEquivalence {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "exact" => Ok(Self::Exact),
            "oriented_algebraic" => Ok(Self::OrientedAlgebraic),
            "sign_flipped" => Ok(Self::SignFlipped),
            "rank_wrapper" => Ok(Self::RankWrapper),
            other => Err(format!("invalid ExprEquivalence: {other}")),
        }
    }
}

impl serde::Serialize for ExprEquivalence {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for ExprEquivalence {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <String as serde::Deserialize>::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedFactor {
    pub market: MarketDomain,
    pub expr_toml: String,
    pub asset_scope: AssetScope,
    pub field_groups: Vec<FieldGroup>,
    pub oriented_canonical_hash: String,
    pub canonical_hash: String,
    pub rank_equiv_hash: String,
    pub skeleton_hash: String,
    pub has_outer_ind_neut: bool,
    pub has_standard_windows: bool,
    pub has_start_dependent_ops: bool,
    /// Estimated private buffer bytes per asset and bar for `evaluate_on_panel`,
    /// including the output. Excludes market data, projections, external inputs
    /// and per-row scratch space. Non-panel calls are charged at panel size.
    pub panel_workspace_bytes_per_cell: usize,
    pub(crate) fields: crate::FieldSet,
    pub spec: FactorSpec,
    pub step_types: Vec<(String, ExprType)>,
    pub output_type: ExprType,
    pub warmup_days: usize,
    pub expr_hash: String,
}

impl CheckedFactor {
    /// Returns `true` when evaluating the factor on a wider date window `[a, b]` covering
    /// `[start, end]` produces bit-exact identical values on `[start, end]`.
    /// Operators whose initialization row depends on `eval_start_idx` (currently `TsSma`)
    /// are excluded.
    pub const fn is_start_date_invariant(&self) -> bool {
        !self.has_start_dependent_ops
    }
}

impl BuiltinField {
    pub fn expr_type(self) -> ExprType {
        use BuiltinField::*;
        let shape = if matches!(self, BenchOpen | BenchClose | BenchAmount) {
            Shape::Series
        } else {
            Shape::Panel
        };
        let value_type = match self {
            AdjOpen | AdjHigh | AdjLow | AdjClose | AdjVwap | BenchOpen | BenchClose
            | MarkClose | IndexClose | SpotClose => ValueType::AdjPrice,
            Amount
            | BenchAmount
            | Cap
            | CircCap
            | FreeCap
            | MarginBalance
            | MarginBuy
            | MarginRepay
            | ShortBalance
            | MfBuyElgAmount
            | MfSellElgAmount
            | MfBuyLgAmount
            | MfSellLgAmount
            | MfNetAmount
            | MfMainNetAmount
            | FinTotalAssets
            | FinTotalLiab
            | FinEquity
            | FinCurAssets
            | FinCurLiab
            | FinMoneyCap
            | FinRevenueTtm
            | FinNetProfitTtm
            | FinProfitDedtTtm
            | FinOcfTtm
            | FinRdExpTtm
            | FinCapexTtm
            | FinRevenueSq
            | FinNetProfitSq
            | FinOcfSq
            | EvtForecastNetProfit
            | EvtExpressRevenue
            | EvtExpressNetProfit
            | EvtRepurchaseAmount90d
            | TakerBuyAmount
            | OpenInterestValue => ValueType::Amount,
            RawClose | PreClose | LimitUp | LimitDown => ValueType::RawPrice,
            HasPriceLimit | IsSt | EvtForecastIsLoss | IsSoe | IsCentralSoe | IsLocalSoe
            | IsPrivate => ValueType::Bool,
            ListDays | TurnoverRate | TurnoverRateF | Pe | PeTtm | Pb | Ps | PsTtm | DvRatio
            | DvTtm | FinRevenueYoy | FinNetProfitYoy | FinRoe | FinRoeDt | FinRoa
            | FinGrossMargin | EvtForecastPchg | EvtExpressRoe | EvtFloatRatio30d
            | EvtFloatRatio90d | EvtHolderNetRatio60d | EvtPledgeRatio | EvtHolderNum
            | EvtHolderNumChg | TakerBuyRatio | TradeCount | PerpBasis | FundingRate
            | TopLsPosRatio | TopLsAccRatio | GlobalLsAccRatio | TakerLsVolRatio
            | IdRetFirst30m | IdRetLast30m | IdVolShareFirst30m | IdVolShareLast30m | IdVol
            | IdSkew | IdKurt | IdDownVolShare | IdCorrCloseVol | IdCorrRetVol
            | IdCorrRetVolLag1 | IdSmartVwapRatio | IdSmartQVwapRatio | IdUpVolShare | IdAmihud
            | IdPathEfficiency | OwnChangeDays => ValueType::Number,
            AdjVolume | ShortVolume | ShortSellVolume | ShortRepayVolume | MfNetVol
            | MfMainNetVol | EtfShare | TakerBuyVol | NetTakerVol | SpotVolume | OpenInterest => {
                ValueType::AdjVolume
            }
        };
        ExprType { shape, value_type }
    }
}

impl ParamValue {
    pub(crate) fn number(self) -> f64 {
        match self {
            Self::Int(i) => i as f64,
            Self::Float(f) => f.as_f64(),
        }
    }
    fn negated(self) -> Option<Self> {
        match self {
            Self::Int(i) => i.checked_neg().map(Self::Int),
            Self::Float(f) => Some(Self::Float(f.negated())),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Instruction {
    Constant(ParamValue),
    Field(BuiltinField),
    Call(Op, Vec<usize>),
}
pub(crate) struct Node {
    pub instruction: Instruction,
    pub ty: ExprType,
    warmup: usize,
}
#[derive(Default)]
pub(crate) struct Program {
    pub nodes: Vec<Node>,
    pub output: usize,
    steps: Vec<(String, ExprType)>,
}

fn zero(expr: &Expr) -> bool {
    fn literal(e: &Expr) -> bool {
        matches!(e.kind, ExprKind::IntLit(0))
            || matches!(e.kind, ExprKind::FloatLit(f) if f.is_zero())
    }
    literal(expr)
        || matches!(&expr.kind, ExprKind::Call { op: Op::Pos | Op::Neg, args } if args.len()==1 && literal(&args[0]))
}

fn integer_arg(expr: &Expr, params: &[(String, ParamValue)]) -> Option<i64> {
    match &expr.kind {
        ExprKind::IntLit(value) => Some(*value),
        ExprKind::Ident(name) => params.iter().find_map(|(key, value)| match value {
            ParamValue::Int(value) if key == name => Some(*value),
            _ => None,
        }),
        _ => None,
    }
}

impl Op {
    pub fn type_rule(self) -> &'static str {
        use Op::*;
        match self {
            Pos | Neg | Abs => "(T) -> T",
            Add | Sub | Max | Min => "(T, T) -> T",
            Clip => "(T, T, T) -> T (constant lower bound <= upper bound)",
            Mul => "(T, Number) -> T | (Number, T) -> T",
            SafeDiv => "(T, T) -> Number | (T, Number) -> T",
            Sign | Log1p | Sqrt => "(Number) -> Number",
            Power => "(Number, Number) -> Number",
            Gt | Ge | Lt | Le => "(T, T) | (T, literal 0) | (literal 0, T) -> Bool",
            And | Or => "(Bool, Bool) -> Bool",
            Not => "(Bool) -> Bool",
            FillNan => "(S<T>, T) | (S<T>, literal 0) -> S<T>",
            Where => "(Bool, T, T) | (Bool, T, literal 0) | (Bool, literal 0, T) -> T",
            CsRank
            | CsZscore
            | CsScale
            | CsIndNeutralizeSector
            | CsIndNeutralizeIndustry
            | CsIndNeutralizeSubindustry => "(Panel<numeric>) -> Panel<Number>",
            ToRawNumber => "(S<numeric>) -> S<Number>",
            TsDelay | TsDelta | TsMean | TsStd | TsMax | TsMin | TsDecayLinear | TsWma
            | TsSumacMax | TsSumacMin => "(S<T>, int 1..=252) -> S<T>",
            TsRet | TsRank | TsArgMax | TsArgMin => "(S<T>, int 1..=252) -> S<Number>",
            TsProduct => "(S<Number>, int 1..=252) -> S<Number>",
            TsCorr => "(S1<T>, S2<U>, int 1..=252) -> max(S1, S2)<Number>",
            TsSma => "(S<T>, int n in 1..=252, int m in 1..=n) -> S<T>",
            TsRegBetaIf => "(S1<T>, S2<T>, S3<Bool>, int 2..=252) -> max(S1, S2, S3)<Number>",
        }
    }

    pub(crate) fn rolling(self) -> bool {
        use Op::*;
        matches!(
            self,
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
}

pub fn dsl_typing_rules() -> &'static [&'static str] {
    &[
        "add/sub require identical numeric ValueType, including when one operand is literal 0. NEVER add a non-zero Number epsilon like 1e-6 to AdjPrice/RawPrice/Amount/AdjVolume.",
        "div handles zero denominators safely as NaN, so epsilon guards like + 1e-6 are unnecessary.",
        "AdjPrice (open/high/low/close/vwap) and RawPrice (raw_close/pre_close) are distinct types and cannot be added/subtracted; use ts_delay(close, 1) for prior adjusted close.",
        "The final step named output must have Shape=Panel and a numeric ValueType (not Bool).",
        "Window arguments for ts_* operators must be positive integer literals or integer [params].",
        "With matching numeric argument types, add/sub/max/min/clip preserve ValueType. safe_div(T, T) yields Number. T / Number, T * Number, and Number * T preserve numeric type T.",
        "sign, log1p, sqrt, and power require dimensionless Number arguments and return Number.",
        "cs_rank, cs_zscore, cs_scale, cs_ind_neutralize_*, and explicit to_raw_number(x) convert any numeric Panel to dimensionless Panel<Number>.",
    ]
}

impl Program {
    pub fn compile_for_market(
        spec: &FactorSpec,
        params: &[(String, ParamValue)],
        market: MarketDomain,
    ) -> Result<Self, FactorError> {
        let mut p = Self::default();
        let mut names = HashMap::new();
        for (name, value) in params {
            let id = p.constant(*value);
            names.insert(name.as_str(), id);
        }
        for step in &spec.steps {
            let id = p.expr(&step.expr, &step.name, &names, params, market)?;
            names.insert(&step.name, id);
            p.steps.push((step.name.clone(), p.nodes[id].ty));
            p.output = id;
        }
        if !matches!(p.steps.last(), Some((name, ty))
            if name == "output" && ty.shape == Shape::Panel && ty.value_type != ValueType::Bool)
        {
            return Err(FactorError::ty(
                "output",
                spec.steps.last().map_or(0, |s| s.expr.offset),
                "expected final numeric Panel output",
            ));
        }
        Ok(p)
    }
    fn push(&mut self, instruction: Instruction, ty: ExprType, warmup: usize) -> usize {
        self.nodes.push(Node {
            instruction,
            ty,
            warmup,
        });
        self.nodes.len() - 1
    }
    fn constant(&mut self, value: ParamValue) -> usize {
        self.push(
            Instruction::Constant(value),
            ExprType {
                shape: Shape::Scalar,
                value_type: ValueType::Number,
            },
            0,
        )
    }
    fn expr(
        &mut self,
        expr: &Expr,
        step: &str,
        names: &HashMap<&str, usize>,
        params: &[(String, ParamValue)],
        market: MarketDomain,
    ) -> Result<usize, FactorError> {
        use Op::*;
        use ValueType::*;
        let err = |msg| FactorError::ty(step, expr.offset, msg);
        let max_w = max_window_for_market(market);
        let (op, args) = match &expr.kind {
            ExprKind::IntLit(i) => return Ok(self.constant(ParamValue::Int(*i))),
            ExprKind::FloatLit(f) => return Ok(self.constant(ParamValue::Float(*f))),
            ExprKind::Ident(name) => {
                if let Some(&id) = names.get(name.as_str()) {
                    return Ok(id);
                }
                if let Some(f) = BuiltinField::from_ident(name) {
                    if !f.supported_markets().supports(market) {
                        let msg = match market {
                            MarketDomain::Crypto => format!(
                                "field '{}' is not supported in crypto time-series mode; run `qsuite capabilities --market crypto` for allowed fields",
                                f.as_str()
                            ),
                            MarketDomain::CnA => format!(
                                "field '{}' is crypto-only and not supported in cn_a mode; run `qsuite capabilities --market cn-a` for allowed fields",
                                f.as_str()
                            ),
                        };
                        return Err(FactorError::ty(step, expr.offset, msg));
                    }
                    return Ok(self.push(Instruction::Field(f), f.expr_type(), 0));
                }
                return Err(err("unknown identifier"));
            }
            ExprKind::Call { op, args } => (*op, args),
        };
        if !op.supported_markets().supports(market) {
            let msg = match market {
                MarketDomain::Crypto => format!(
                    "operator '{}' is cross-sectional or A-share only and is not supported in crypto time-series mode; use ts_* operators and run `qsuite capabilities --market crypto`",
                    op.func_name()
                ),
                MarketDomain::CnA => format!(
                    "operator '{}' is not supported in cn_a mode",
                    op.func_name()
                ),
            };
            return Err(FactorError::ty(step, expr.offset, msg));
        }
        if args.len() != op.arity() {
            return Err(err("incorrect argument count"));
        }
        let ids = args
            .iter()
            .map(|a| self.expr(a, step, names, params, market))
            .collect::<Result<Vec<_>, _>>()?;
        let ty = |i: usize| self.nodes[ids[i]].ty;
        let vt = |i| ty(i).value_type;
        let shape = ids.iter().map(|&i| self.nodes[i].ty.shape).max().unwrap();
        let mut warmup = ids.iter().map(|&i| self.nodes[i].warmup).max().unwrap();
        let aligned = |i, j| {
            if vt(i) == Bool || vt(j) == Bool {
                None
            } else if vt(i) == vt(j) || zero(&args[j]) {
                Some(vt(i))
            } else if zero(&args[i]) {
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
            Clip if numeric && first == vt(1) && first == vt(2) => {
                if let (Instruction::Constant(lo), Instruction::Constant(hi)) = (
                    &self.nodes[ids[1]].instruction,
                    &self.nodes[ids[2]].instruction,
                ) {
                    let reversed = match (*lo, *hi) {
                        (ParamValue::Int(a), ParamValue::Int(b)) => a > b,
                        _ => lo.number() > hi.number(),
                    };
                    if reversed {
                        return Err(err("clip lower bound exceeds upper bound"));
                    }
                }
                first
            }
            Mul if numeric && vt(1) != Bool && (first == Number || vt(1) == Number) => {
                if first == Number { vt(1) } else { first }
            }
            SafeDiv if numeric && first == vt(1) => Number,
            SafeDiv if numeric && vt(1) == Number => first,
            Sign | Log1p | Sqrt if first == Number => Number,
            ToRawNumber if matches!(shape, Shape::Panel | Shape::Series) && numeric => Number,
            Power if first == Number && vt(1) == Number => Number,
            Gt | Ge | Lt | Le if aligned(0, 1).is_some() => Bool,
            And | Or if first == Bool && vt(1) == Bool => Bool,
            Not if first == Bool => Bool,
            FillNan => {
                if ty(0).shape == Shape::Scalar || first == Bool {
                    return Err(err(
                        "fill_nan first argument requires a numeric series or panel",
                    ));
                }
                aligned(0, 1)
                    .ok_or_else(|| err("fill_nan requires compatible numeric units or literal 0"))?
            }
            Where if first == Bool => aligned(1, 2)
                .ok_or_else(|| err("where branches require compatible numeric units"))?,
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
            TsSma => {
                if !numeric || ty(0).shape == Shape::Scalar {
                    return Err(err("ts_sma input requires a numeric series or panel"));
                }
                let n = integer_arg(&args[1], params)
                    .filter(|n| (1..=max_w).contains(n))
                    .ok_or_else(|| {
                        FactorError::ty(
                            step,
                            args[1].offset,
                            format!(
                                "ts_sma window n requires an integer literal or parameter in 1..={max_w}"
                            ),
                        )
                    })?;
                let m = integer_arg(&args[2], params)
                    .filter(|m| (1..=n).contains(m))
                    .ok_or_else(|| {
                        FactorError::ty(
                            step,
                            args[2].offset,
                            "ts_sma weight m requires an integer literal or parameter in 1..=n",
                        )
                    })?;
                warmup += sma_warmup_for_market(n as usize, m as usize, max_w as usize);
                first
            }
            TsRegBetaIf => {
                if !numeric
                    || first != vt(1)
                    || ty(0).shape == Shape::Scalar
                    || ty(1).shape == Shape::Scalar
                {
                    return Err(err(
                        "ts_regbeta_if y and x require matching numeric series or panels",
                    ));
                }
                if vt(2) != Bool || ty(2).shape == Shape::Scalar {
                    return Err(err(
                        "ts_regbeta_if condition requires a Boolean series or panel",
                    ));
                }
                let d = integer_arg(&args[3], params)
                    .filter(|d| (2..=max_w).contains(d))
                    .ok_or_else(|| {
                        FactorError::ty(
                            step,
                            args[3].offset,
                            format!(
                                "ts_regbeta_if window requires an integer literal or parameter in 2..={max_w}"
                            ),
                        )
                    })?;
                warmup += d as usize;
                Number
            }
            op if op.rolling() => {
                if op == TsProduct && first != Number {
                    return Err(err("ts_product requires dimensionless Number input"));
                }
                let window = args.last().unwrap();
                let d = integer_arg(window, params)
                    .filter(|d| (1..=max_w).contains(d))
                    .ok_or_else(|| {
                        FactorError::ty(
                            step,
                            window.offset,
                            format!(
                                "window requires an integer literal or parameter in 1..={max_w}"
                            ),
                        )
                    })?;
                if (0..ids.len() - 1).any(|i| vt(i) == Bool || ty(i).shape == Shape::Scalar) {
                    return Err(err("rolling input requires a numeric series or panel"));
                }
                warmup += d as usize;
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
                return Err(FactorError::ty(
                    step,
                    expr.offset,
                    format!(
                        "incompatible argument types for {op:?}: {:?}",
                        ids.iter().map(|&i| self.nodes[i].ty).collect::<Vec<_>>()
                    ),
                ));
            }
        };
        if op == Pos {
            return Ok(ids[0]);
        }
        if op == Neg
            && let Instruction::Constant(v) = self.nodes[ids[0]].instruction
            && let Some(v) = v.negated()
        {
            return Ok(self.constant(v));
        }
        Ok(self.push(
            Instruction::Call(op, ids),
            ExprType { shape, value_type },
            warmup,
        ))
    }

    fn hash(&self) -> String {
        let mut hash = Sha256::new();
        let mut stack = vec![self.output];
        while let Some(i) = stack.pop() {
            match &self.nodes[i].instruction {
                Instruction::Constant(ParamValue::Int(v)) => {
                    hash.update([1]);
                    hash.update(v.to_le_bytes());
                }
                Instruction::Constant(ParamValue::Float(f)) => {
                    hash.update([2]);
                    hash.update(f.to_bits().to_le_bytes());
                }
                Instruction::Field(f) => hash.update([3, f.code()]),
                Instruction::Call(op, args) => {
                    hash.update([4, op.code(), args.len() as u8]);
                    stack.extend(args.iter().rev());
                }
            }
        }
        use std::fmt::Write;
        let mut hex = String::with_capacity(64);
        for byte in hash.finalize() {
            write!(hex, "{byte:02x}").unwrap();
        }
        hex
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AssetScope {
    Universal,
    StockOnly,
    EtfOnly,
}

impl AssetScope {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Universal => "universal",
            Self::StockOnly => "stock_only",
            Self::EtfOnly => "etf_only",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FieldGroup {
    Ohlcv,
    Benchmark,
    Industry,
    CapValuation,
    Fundamental,
    FlowMargin,
    Intraday,
    Ownership,
    Event,
    Etf,
    CryptoOrderflow,
    CryptoPerp,
    CryptoSentiment,
}

impl FieldGroup {
    pub const ALL: &[Self] = &[
        Self::Ohlcv,
        Self::Benchmark,
        Self::Industry,
        Self::CapValuation,
        Self::Fundamental,
        Self::FlowMargin,
        Self::Intraday,
        Self::Ownership,
        Self::Event,
        Self::Etf,
        Self::CryptoOrderflow,
        Self::CryptoPerp,
        Self::CryptoSentiment,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ohlcv => "ohlcv",
            Self::Benchmark => "benchmark",
            Self::Industry => "industry",
            Self::CapValuation => "cap_valuation",
            Self::Fundamental => "fundamental",
            Self::FlowMargin => "flow_margin",
            Self::Intraday => "intraday",
            Self::Ownership => "ownership",
            Self::Event => "event",
            Self::Etf => "etf",
            Self::CryptoOrderflow => "crypto_orderflow",
            Self::CryptoPerp => "crypto_perp",
            Self::CryptoSentiment => "crypto_sentiment",
        }
    }

    pub const fn from_builtin_field(field: BuiltinField) -> Self {
        use BuiltinField::*;
        match field {
            BenchOpen | BenchClose | BenchAmount => Self::Benchmark,
            EtfShare => Self::Etf,
            IsSt | Cap | CircCap | FreeCap | TurnoverRateF | Pe | PeTtm | Pb | Ps | PsTtm
            | DvRatio | DvTtm => Self::CapValuation,
            TakerBuyVol | TakerBuyAmount | NetTakerVol | TakerBuyRatio | TradeCount => {
                Self::CryptoOrderflow
            }
            MarkClose | IndexClose | SpotClose | SpotVolume | PerpBasis | FundingRate => {
                Self::CryptoPerp
            }
            OpenInterest | OpenInterestValue | TopLsPosRatio | TopLsAccRatio | GlobalLsAccRatio
            | TakerLsVolRatio => Self::CryptoSentiment,
            _ => match field.dataset() {
                Some(Dataset::FinancialReport) => Self::Fundamental,
                Some(Dataset::MarginTrading | Dataset::MoneyFlow) => Self::FlowMargin,
                Some(Dataset::IntradayAgg) => Self::Intraday,
                Some(Dataset::SecurityOwnership) => Self::Ownership,
                Some(
                    Dataset::Forecast
                    | Dataset::Express
                    | Dataset::ShareFloat
                    | Dataset::HolderTrade
                    | Dataset::Repurchase
                    | Dataset::PledgeStat
                    | Dataset::HolderNumber,
                ) => Self::Event,
                _ => Self::Ohlcv,
            },
        }
    }
}

impl std::fmt::Display for FieldGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for FieldGroup {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "ohlcv" => Ok(Self::Ohlcv),
            "benchmark" => Ok(Self::Benchmark),
            "industry" => Ok(Self::Industry),
            "cap_valuation" => Ok(Self::CapValuation),
            "fundamental" => Ok(Self::Fundamental),
            "flow_margin" => Ok(Self::FlowMargin),
            "intraday" => Ok(Self::Intraday),
            "ownership" => Ok(Self::Ownership),
            "event" => Ok(Self::Event),
            "etf" => Ok(Self::Etf),
            "crypto_orderflow" => Ok(Self::CryptoOrderflow),
            "crypto_perp" => Ok(Self::CryptoPerp),
            "crypto_sentiment" => Ok(Self::CryptoSentiment),
            other => Err(format!("invalid FieldGroup: {other}")),
        }
    }
}

impl serde::Serialize for FieldGroup {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for FieldGroup {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <String as serde::Deserialize>::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

fn industry(op: Op) -> bool {
    matches!(
        op,
        Op::CsIndNeutralizeSector | Op::CsIndNeutralizeIndustry | Op::CsIndNeutralizeSubindustry
    )
}

fn scope(
    program: &Program,
    uses: &[usize],
    spec: &FactorSpec,
) -> Result<(AssetScope, Vec<FieldGroup>), FactorError> {
    let mut groups = std::collections::BTreeSet::new();
    for (node, &count) in program.nodes.iter().zip(uses) {
        if count == 0 {
            continue;
        }
        match node.instruction {
            Instruction::Field(f) => groups.insert(FieldGroup::from_builtin_field(f)),
            Instruction::Call(op, _) if industry(op) => groups.insert(FieldGroup::Industry),
            _ => continue,
        };
    }
    let stock = groups.iter().any(|g| {
        !matches!(
            g,
            FieldGroup::Ohlcv
                | FieldGroup::Benchmark
                | FieldGroup::Etf
                | FieldGroup::CryptoOrderflow
                | FieldGroup::CryptoPerp
                | FieldGroup::CryptoSentiment
        )
    });
    let scope = match (stock, groups.contains(&FieldGroup::Etf)) {
        (true, true) => {
            return Err(FactorError::ty(
                "output",
                spec.steps.last().map_or(0, |s| s.expr.offset),
                "cannot mix stock-only fields or operators with ETF-only fields in one expression",
            ));
        }
        (true, false) => AssetScope::StockOnly,
        (false, true) => AssetScope::EtfOnly,
        _ => AssetScope::Universal,
    };
    Ok((scope, groups.into_iter().collect()))
}

type Hash = [u8; 32];

fn hex(hash: Hash) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(64);
    for byte in hash {
        write!(s, "{byte:02x}").unwrap();
    }
    s
}

struct CanonNode {
    instruction: Instruction,
    hash: Hash,
    skeleton: Hash,
}

#[derive(Default)]
struct Canonical {
    ids: HashMap<Instruction, usize>,
    nodes: Vec<CanonNode>,
}

impl ParamValue {
    fn is_zero(self) -> bool {
        match self {
            Self::Int(i) => i == 0,
            Self::Float(f) => f.is_zero(),
        }
    }
    fn is_one(self) -> bool {
        self.number().to_bits() == 1.0f64.to_bits()
    }
    fn is_neg_one(self) -> bool {
        self.number().to_bits() == (-1.0f64).to_bits()
    }
}

fn commutative(op: Op) -> bool {
    matches!(
        op,
        Op::Add | Op::Mul | Op::Max | Op::Min | Op::And | Op::Or | Op::TsCorr
    )
}

impl Canonical {
    fn build(program: &Program, uses: &[usize]) -> (Self, usize) {
        let mut arena = Self::default();
        let mut memo = vec![usize::MAX; program.nodes.len()];
        for (i, node) in program.nodes.iter().enumerate() {
            if uses[i] == 0 {
                continue;
            }
            memo[i] = match &node.instruction {
                Instruction::Constant(v) => arena.constant(*v),
                Instruction::Field(_) => arena.intern(node.instruction.clone()),
                Instruction::Call(op, args) => {
                    arena.call(*op, args.iter().map(|&id| memo[id]).collect())
                }
            };
        }
        (arena, memo[program.output])
    }

    fn intern(&mut self, instruction: Instruction) -> usize {
        if let Some(&id) = self.ids.get(&instruction) {
            return id;
        }
        let hash = self.digest(&instruction, false);
        let skeleton = self.digest(&instruction, true);
        let id = self.nodes.len();
        self.ids.insert(instruction.clone(), id);
        self.nodes.push(CanonNode {
            instruction,
            hash,
            skeleton,
        });
        id
    }

    fn digest(&self, instruction: &Instruction, skeleton: bool) -> Hash {
        let mut h = Sha256::new();
        match instruction {
            Instruction::Constant(v)
                if skeleton && !(v.is_zero() || v.is_one() || v.is_neg_one()) =>
            {
                h.update(b"PARAM")
            }
            Instruction::Constant(ParamValue::Int(i)) => {
                h.update([1]);
                h.update(i.to_le_bytes());
            }
            Instruction::Constant(ParamValue::Float(f)) => {
                h.update([2]);
                h.update(f.to_bits().to_le_bytes());
            }
            Instruction::Field(f) => h.update([3, f.code()]),
            Instruction::Call(op, args) => {
                h.update([4, op.code(), args.len() as u8]);
                let mut children = [[0; 32]; 4];
                for (i, &id) in args.iter().enumerate() {
                    let window = if *op == Op::TsSma {
                        i >= 1
                    } else {
                        (op.rolling() || *op == Op::TsRegBetaIf) && i + 1 == args.len()
                    };
                    children[i] = if !skeleton {
                        self.nodes[id].hash
                    } else if window {
                        Sha256::digest(b"PARAM").into()
                    } else {
                        self.nodes[id].skeleton
                    };
                }
                if skeleton && (commutative(*op) || *op == Op::Sub) && children[0] > children[1] {
                    children.swap(0, 1);
                }
                for child in &children[..args.len()] {
                    h.update(child);
                }
            }
        }
        h.finalize().into()
    }

    fn unary(&self, id: usize, op: Op) -> Option<usize> {
        match &self.nodes[id].instruction {
            Instruction::Call(actual, args) if *actual == op => Some(args[0]),
            _ => None,
        }
    }

    fn value(&self, id: usize) -> Option<ParamValue> {
        match self.nodes[id].instruction {
            Instruction::Constant(v) => Some(v),
            _ => None,
        }
    }

    fn constant(&mut self, v: ParamValue) -> usize {
        self.intern(Instruction::Constant(if v.is_zero() {
            ParamValue::Int(0)
        } else {
            v
        }))
    }

    fn neg(&mut self, id: usize) -> usize {
        if let Some(v) = self.value(id).and_then(ParamValue::negated) {
            return self.constant(v);
        }
        if let Some(inner) = self.unary(id, Op::Neg) {
            return inner;
        }
        self.intern(Instruction::Call(Op::Neg, vec![id]))
    }

    fn unsigned(&mut self, id: usize) -> (usize, bool) {
        if let Some(inner) = self.unary(id, Op::Neg) {
            return (inner, true);
        }
        if let Some(v) = self.value(id)
            && v.number() < 0.0
            && let Some(pos) = v.negated()
        {
            return (self.constant(pos), true);
        }
        (id, false)
    }

    fn binary(&mut self, op: Op, a: usize, b: usize) -> usize {
        let reversed = self.nodes[a].hash > self.nodes[b].hash;
        let args = if reversed && (commutative(op) || op == Op::Sub) {
            vec![b, a]
        } else {
            vec![a, b]
        };
        let id = self.intern(Instruction::Call(op, args));
        if op == Op::Sub && reversed {
            self.neg(id)
        } else {
            id
        }
    }

    fn sum(&mut self, op: Op, a: usize, b: usize) -> usize {
        if self.value(b).is_some_and(ParamValue::is_zero) {
            return a;
        }
        if self.value(a).is_some_and(ParamValue::is_zero) {
            return if op == Op::Sub { self.neg(b) } else { b };
        }
        let left = self.unary(a, Op::Neg);
        let right = self.unary(b, Op::Neg);
        let (x, y) = (left.unwrap_or(a), right.unwrap_or(b));
        match (left.is_some(), right.is_some() ^ (op == Op::Sub)) {
            (false, false) => self.binary(Op::Add, x, y),
            (true, true) => {
                let id = self.binary(Op::Add, x, y);
                self.neg(id)
            }
            (true, false) => self.binary(Op::Sub, y, x),
            (false, true) => self.binary(Op::Sub, x, y),
        }
    }

    fn product(&mut self, op: Op, a: usize, b: usize) -> usize {
        let (x, nx) = self.unsigned(a);
        let (y, ny) = self.unsigned(b);
        let id = if self.value(y).is_some_and(ParamValue::is_one) {
            x
        } else if op == Op::Mul && self.value(x).is_some_and(ParamValue::is_one) {
            y
        } else {
            self.binary(op, x, y)
        };
        if nx ^ ny { self.neg(id) } else { id }
    }

    fn call(&mut self, mut op: Op, mut args: Vec<usize>) -> usize {
        use Op::*;
        let a = args[0];
        match op {
            Pos => return a,
            Neg => return self.neg(a),
            Not => {
                if let Some(x) = self.unary(a, Not) {
                    return x;
                }
            }
            Abs | CsRank | ToRawNumber if self.unary(a, op).is_some() => return a,
            Abs => args[0] = self.unary(a, Neg).unwrap_or(a),
            Add | Sub => return self.sum(op, a, args[1]),
            Mul | SafeDiv => return self.product(op, a, args[1]),
            Lt | Le => {
                op = if op == Lt { Gt } else { Ge };
                args.swap(0, 1);
            }
            Where => {
                if let Some(c) = self.unary(a, Not) {
                    args[0] = c;
                    args.swap(1, 2);
                }
            }
            _ if commutative(op) && self.nodes[a].hash > self.nodes[args[1]].hash => {
                args.swap(0, 1)
            }
            _ => {}
        }
        self.intern(Instruction::Call(op, args))
    }

    fn peel(&self, mut id: usize) -> (usize, bool) {
        use Op::*;
        let scalar = |i| {
            self.value(i)
                .is_some_and(|v| !v.is_zero() && v.number().is_finite())
        };
        let mut neutral = false;
        while let Instruction::Call(op, args) = &self.nodes[id].instruction {
            id = match *op {
                Neg | CsRank | CsZscore | CsScale => args[0],
                op if industry(op) => {
                    neutral = true;
                    args[0]
                }
                Mul if scalar(args[0]) => args[1],
                Mul | SafeDiv if scalar(args[1]) => args[0],
                _ => break,
            };
        }
        (id, neutral)
    }
}

pub fn check_factor(spec: &FactorSpec) -> Result<CheckedFactor, FactorError> {
    check_factor_for_market(spec, MarketDomain::CnA)
}

pub fn check_factor_for_market(
    spec: &FactorSpec,
    market: MarketDomain,
) -> Result<CheckedFactor, FactorError> {
    check_factor_for_market_with_raw(spec, market, None)
}

/// Parses and type-checks an expression TOML string for `market`.
pub fn compile_expr(market: MarketDomain, expr_toml: &str) -> Result<CheckedFactor, FactorError> {
    let spec = FactorSpec::parse_toml(expr_toml)?;
    check_factor_for_market_with_raw(&spec, market, Some(expr_toml.to_owned()))
}

/// Parses, applies parameter overrides, and type-checks an expression TOML string for `market`.
pub fn compile_expr_with_overrides(
    market: MarketDomain,
    expr_toml: &str,
    overrides: &[(String, String)],
) -> Result<CheckedFactor, FactorError> {
    let spec = FactorSpec::parse_toml(expr_toml)?.with_param_overrides(overrides)?;
    check_factor_for_market_with_raw(&spec, market, Some(expr_toml.to_owned()))
}

/// Classifies the algebraic equivalence relationship between two compiled factors.
/// Returns `None` when the factors target different markets or are algebraically distinct.
pub fn classify_equivalence(a: &CheckedFactor, b: &CheckedFactor) -> Option<ExprEquivalence> {
    if a.market != b.market {
        return None;
    }
    if a.expr_hash == b.expr_hash {
        return Some(ExprEquivalence::Exact);
    }
    if a.oriented_canonical_hash == b.oriented_canonical_hash {
        return Some(ExprEquivalence::OrientedAlgebraic);
    }
    if a.canonical_hash == b.canonical_hash {
        return Some(ExprEquivalence::SignFlipped);
    }
    if a.rank_equiv_hash == b.rank_equiv_hash {
        return Some(ExprEquivalence::RankWrapper);
    }
    None
}

fn check_factor_for_market_with_raw(
    spec: &FactorSpec,
    market: MarketDomain,
    expr_toml: Option<String>,
) -> Result<CheckedFactor, FactorError> {
    let defaults = Program::compile_for_market(spec, &spec.default_params, market)?;
    let uses = crate::engine::reachable_uses_for_market(&defaults, market);
    let has_standard_windows = defaults.nodes.iter().zip(&uses).all(|(node, &count)| {
        let Instruction::Call(op, args) = &node.instruction else {
            return true;
        };
        if count == 0 {
            return true;
        }
        let windows = match op {
            Op::TsSma => &args[1..=2],
            Op::TsRegBetaIf => &args[3..=3],
            op if op.rolling() => &args[args.len() - 1..],
            _ => return true,
        };
        windows.iter().all(|&i| match market {
            MarketDomain::CnA => matches!(
                defaults.nodes[i].instruction,
                Instruction::Constant(ParamValue::Int(
                    1 | 2 | 3 | 5 | 10 | 15 | 20 | 30 | 40 | 60 | 120 | 240
                ))
            ),
            MarketDomain::Crypto => matches!(
                defaults.nodes[i].instruction,
                Instruction::Constant(ParamValue::Int(
                    1 | 2
                        | 3
                        | 4
                        | 6
                        | 8
                        | 12
                        | 24
                        | 48
                        | 72
                        | 96
                        | 120
                        | 168
                        | 240
                        | 336
                        | 360
                        | 720
                ))
            ),
        })
    });
    let (asset_scope, field_groups) = scope(&defaults, &uses, spec)?;
    let (arena, root) = Canonical::build(&defaults, &uses);
    debug_assert!(arena.nodes.len() <= defaults.nodes.len() * 4);
    let unoriented = arena.unary(root, Op::Neg).unwrap_or(root);
    let (core, has_outer_ind_neut) = arena.peel(root);
    let rank = Sha256::new()
        .chain_update(asset_scope.as_str())
        .chain_update(arena.nodes[core].hash);
    let expr_hash = defaults.hash();
    let (program, uses) = if spec.default_params == spec.effective_params {
        (defaults, uses)
    } else {
        let program = Program::compile_for_market(spec, &spec.effective_params, market)?;
        let uses = crate::engine::reachable_uses_for_market(&program, market);
        (program, uses)
    };
    let (fields, panel_workspace_bytes_per_cell) =
        crate::engine::program_fields_and_workspace(&program, uses);
    let has_start_dependent_ops = program
        .nodes
        .iter()
        .any(|node| matches!(node.instruction, Instruction::Call(Op::TsSma, _)));
    let node = &program.nodes[program.output];
    Ok(CheckedFactor {
        market,
        expr_toml: expr_toml.unwrap_or_else(|| spec.to_toml()),
        asset_scope,
        field_groups,
        oriented_canonical_hash: hex(arena.nodes[root].hash),
        canonical_hash: hex(arena.nodes[unoriented].hash),
        rank_equiv_hash: format!("{:x}", rank.finalize()),
        skeleton_hash: hex(arena.nodes[core].skeleton),
        has_outer_ind_neut,
        has_standard_windows,
        has_start_dependent_ops,
        panel_workspace_bytes_per_cell,
        fields,
        spec: spec.clone(),
        step_types: program.steps,
        output_type: node.ty,
        warmup_days: node.warmup,
        expr_hash,
    })
}

#[cfg(test)]
mod expr_equivalence_serde_tests {
    use super::{ExprEquivalence, FieldGroup};

    #[test]
    fn expr_equivalence_serde_roundtrip_and_reject_invalid() {
        for eq in [
            ExprEquivalence::Exact,
            ExprEquivalence::OrientedAlgebraic,
            ExprEquivalence::SignFlipped,
            ExprEquivalence::RankWrapper,
        ] {
            let json = serde_json::to_string(&eq).unwrap();
            assert_eq!(json, format!("\"{}\"", eq.as_str()));
            assert_eq!(serde_json::from_str::<ExprEquivalence>(&json).unwrap(), eq);
        }
        assert!(serde_json::from_str::<ExprEquivalence>("\"bogus\"").is_err());
    }

    #[test]
    fn field_group_serde_display_and_parse_roundtrip() {
        assert_eq!(FieldGroup::ALL.len(), 13);
        for &g in FieldGroup::ALL {
            assert_eq!(g.to_string(), g.as_str());
            assert_eq!(g.as_str().parse::<FieldGroup>().unwrap(), g);
            let json = serde_json::to_string(&g).unwrap();
            assert_eq!(json, format!("\"{}\"", g.as_str()));
            assert_eq!(serde_json::from_str::<FieldGroup>(&json).unwrap(), g);
        }
        assert!("bogus".parse::<FieldGroup>().is_err());
        assert!(serde_json::from_str::<FieldGroup>("\"bogus\"").is_err());
    }
}
