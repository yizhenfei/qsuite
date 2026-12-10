use std::fmt;

/// Canonical IEEE-754 finite `f64` bit pattern with `-0.0` normalized to `+0.0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FloatBits(u64);

impl FloatBits {
    pub fn from_f64(value: f64) -> Option<Self> {
        if !value.is_finite() {
            return None;
        }
        let bits = if value.to_bits() == (-0.0_f64).to_bits() {
            0.0_f64.to_bits()
        } else {
            value.to_bits()
        };
        Some(Self(bits))
    }

    pub const fn to_bits(self) -> u64 {
        self.0
    }

    pub const fn as_f64(self) -> f64 {
        f64::from_bits(self.0)
    }

    pub const fn is_zero(self) -> bool {
        self.0 == 0.0_f64.to_bits()
    }

    pub fn negated(self) -> Self {
        if self.is_zero() {
            self
        } else {
            Self(self.0 ^ (1_u64 << 63))
        }
    }
}

impl fmt::Display for FloatBits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_f64())
    }
}

/// Typed scalar parameter value from `[params]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamValue {
    Int(i64),
    Float(FloatBits),
}

macro_rules! define_builtins {
    ($(($variant:ident, $name:literal)),+ $(,)?) => {
        /// Built-in market and index fields exposed to factor expressions.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum BuiltinField { $($variant),+ }

        impl BuiltinField {
            pub const ALL: &[Self] = &[$(Self::$variant),+];

            pub fn from_ident(name: &str) -> Option<Self> {
                match name { $($name => Some(Self::$variant),)+ _ => None }
            }

            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $name),+ }
            }

            pub const fn code(self) -> u8 {
                self as u8
            }
        }
    };
}

define_builtins!(
    (AdjOpen, "open"),
    (AdjHigh, "high"),
    (AdjLow, "low"),
    (AdjClose, "close"),
    (AdjVwap, "vwap"),
    (AdjVolume, "volume"),
    (Amount, "amount"),
    (RawClose, "raw_close"),
    (PreClose, "pre_close"),
    (LimitUp, "limit_up"),
    (LimitDown, "limit_down"),
    (HasPriceLimit, "has_price_limit"),
    (IsSt, "is_st"),
    (ListDays, "list_days"),
    (BenchClose, "bench_close"),
    (BenchAmount, "bench_amount"),
    (Cap, "cap"),
    (CircCap, "circ_cap"),
);

macro_rules! define_ops {
    ($(($variant:ident, $func:literal, $arity:literal)),+ $(,)?) => {
        /// Supported pure operators in factor expressions.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum Op { Pos, $($variant),+ }

        impl Op {
            pub const ALL: &[Self] = &[Self::Pos, $(Self::$variant),+];

            pub const fn func_name(self) -> &'static str {
                match self { Self::Pos => "pos", $(Self::$variant => $func),+ }
            }

            pub fn from_func_name(name: &str) -> Option<Self> {
                match name { $($func => Some(Self::$variant),)+ _ => None }
            }

            pub const fn arity(self) -> usize {
                match self { Self::Pos => 1, $(Self::$variant => $arity),+ }
            }

            pub const fn code(self) -> u8 {
                self as u8
            }
        }
    };
}

define_ops!(
    (Add, "add", 2),
    (Sub, "sub", 2),
    (Mul, "mul", 2),
    (SafeDiv, "safe_div", 2),
    (Neg, "neg", 1),
    (Abs, "abs", 1),
    (Max, "max", 2),
    (Min, "min", 2),
    (Clip, "clip", 3),
    (Sign, "sign", 1),
    (Log1p, "log1p", 1),
    (Sqrt, "sqrt", 1),
    (Power, "power", 2),
    (Gt, "gt", 2),
    (Ge, "ge", 2),
    (Lt, "lt", 2),
    (Le, "le", 2),
    (And, "and", 2),
    (Or, "or", 2),
    (Not, "not", 1),
    (Where, "where", 3),
    (TsDelay, "ts_delay", 2),
    (TsDelta, "ts_delta", 2),
    (TsMean, "ts_mean", 2),
    (TsStd, "ts_std", 2),
    (TsMax, "ts_max", 2),
    (TsMin, "ts_min", 2),
    (TsDecayLinear, "ts_decay_linear", 2),
    (TsRet, "ts_ret", 2),
    (TsRank, "ts_rank", 2),
    (TsCorr, "ts_corr", 3),
    (CsRank, "cs_rank", 1),
    (CsZscore, "cs_zscore", 1),
    (CsScale, "cs_scale", 1),
    (TsArgMax, "ts_argmax", 2),
    (TsArgMin, "ts_argmin", 2),
    (TsProduct, "ts_product", 2),
    (CsIndNeutralizeSector, "cs_ind_neutralize_sector", 1),
    (CsIndNeutralizeIndustry, "cs_ind_neutralize_industry", 1),
    (TsSma, "ts_sma", 3),
    (ToRawNumber, "to_raw_number", 1),
);

/// Abstract syntax tree node annotated with byte offset in the step expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expr {
    pub offset: usize,
    pub kind: ExprKind,
}

impl Expr {
    pub const fn int(offset: usize, v: i64) -> Self {
        Self {
            offset,
            kind: ExprKind::IntLit(v),
        }
    }

    pub const fn float(offset: usize, v: FloatBits) -> Self {
        Self {
            offset,
            kind: ExprKind::FloatLit(v),
        }
    }

    pub fn ident(offset: usize, s: String) -> Self {
        Self {
            offset,
            kind: ExprKind::Ident(s),
        }
    }

    pub fn call(offset: usize, op: Op, args: Vec<Self>) -> Self {
        Self {
            offset,
            kind: ExprKind::Call { op, args },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExprKind {
    IntLit(i64),
    FloatLit(FloatBits),
    Ident(String),
    Call { op: Op, args: Vec<Expr> },
}

#[cfg(test)]
mod metadata_tests {
    use super::*;

    #[test]
    fn builtins_have_unique_parseable_metadata() {
        assert_eq!(
            BuiltinField::ALL.len(),
            BuiltinField::CircCap.code() as usize + 1
        );
        for (code, &field) in BuiltinField::ALL.iter().enumerate() {
            assert_eq!(field.code() as usize, code);
            assert_eq!(BuiltinField::from_ident(field.as_str()), Some(field));
        }
    }

    #[test]
    fn ops_have_unique_metadata_and_callable_names_round_trip() {
        assert_eq!(Op::ALL.len(), Op::ToRawNumber.code() as usize + 1);
        for (code, &op) in Op::ALL.iter().enumerate() {
            assert_eq!(op.code() as usize, code);
            assert!((1..=3).contains(&op.arity()));
            if op == Op::Pos {
                assert_eq!(op.func_name(), "pos");
                assert_eq!(Op::from_func_name("pos"), None);
            } else {
                assert_eq!(Op::from_func_name(op.func_name()), Some(op));
            }
        }
    }
}
