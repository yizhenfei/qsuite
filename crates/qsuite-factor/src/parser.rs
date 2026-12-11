use crate::ast::{Expr, ExprKind, FloatBits, Op};
use crate::error::FactorError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyntaxOperatorSpec {
    pub symbol: &'static str,
    pub kind: &'static str,
    pub precedence: u8,
    pub op: Op,
}

impl SyntaxOperatorSpec {
    const fn new(symbol: &'static str, kind: &'static str, precedence: u8, op: Op) -> Self {
        Self {
            symbol,
            kind,
            precedence,
            op,
        }
    }
}

pub const SYNTAX_OPERATORS: &[SyntaxOperatorSpec] = &[
    SyntaxOperatorSpec::new("||", "infix", 1, Op::Or),
    SyntaxOperatorSpec::new("&&", "infix", 3, Op::And),
    SyntaxOperatorSpec::new(">", "infix", 5, Op::Gt),
    SyntaxOperatorSpec::new(">=", "infix", 5, Op::Ge),
    SyntaxOperatorSpec::new("<", "infix", 5, Op::Lt),
    SyntaxOperatorSpec::new("<=", "infix", 5, Op::Le),
    SyntaxOperatorSpec::new("+", "infix", 7, Op::Add),
    SyntaxOperatorSpec::new("-", "infix", 7, Op::Sub),
    SyntaxOperatorSpec::new("*", "infix", 9, Op::Mul),
    SyntaxOperatorSpec::new("/", "infix", 9, Op::SafeDiv),
    SyntaxOperatorSpec::new("+", "prefix", 11, Op::Pos),
    SyntaxOperatorSpec::new("-", "prefix", 11, Op::Neg),
    SyntaxOperatorSpec::new("!", "prefix", 11, Op::Not),
];

#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    Int(i64),
    Float(FloatBits),
    Ident(String),
    Sym(u8),
    Ge,
    Le,
    AndAnd,
    OrOr,
}

fn tokenize(step: &str, src: &str) -> Result<Vec<(usize, Tok)>, FactorError> {
    let bytes = src.as_bytes();
    let (mut i, mut out) = (0, Vec::new());
    let err = |offset, msg: &str| FactorError::parse(step, offset, msg);
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let start = i;
        let (adv, simple) = match (b, bytes.get(i + 1).copied()) {
            (b'>', Some(b'=')) => (2, Some(Tok::Ge)),
            (b'<', Some(b'=')) => (2, Some(Tok::Le)),
            (b'&', Some(b'&')) => (2, Some(Tok::AndAnd)),
            (b'|', Some(b'|')) => (2, Some(Tok::OrOr)),
            (b'(' | b')' | b',' | b'+' | b'-' | b'*' | b'/' | b'!' | b'>' | b'<', _) => {
                (1, Some(Tok::Sym(b)))
            }
            _ => (0, None),
        };
        if let Some(tok) = simple {
            i += adv;
            out.push((start, tok));
            continue;
        }
        let tok = if b.is_ascii_digit() {
            let mut is_float = false;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if bytes.get(i) == Some(&b'.') {
                is_float = true;
                i += 1;
                if i >= bytes.len() || !bytes[i].is_ascii_digit() {
                    return Err(err(start, "expected digit after decimal point"));
                }
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if matches!(bytes.get(i), Some(b'e' | b'E')) {
                is_float = true;
                i += 1;
                if matches!(bytes.get(i), Some(b'+' | b'-')) {
                    i += 1;
                }
                if i >= bytes.len() || !bytes[i].is_ascii_digit() {
                    return Err(err(start, "invalid float exponent"));
                }
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            let raw = &src[start..i];
            if is_float {
                let v = raw
                    .parse::<f64>()
                    .ok()
                    .and_then(FloatBits::from_f64)
                    .ok_or_else(|| err(start, "invalid or non-finite float literal"))?;
                Tok::Float(v)
            } else {
                Tok::Int(
                    raw.parse::<i64>()
                        .map_err(|_| err(start, "integer literal overflow"))?,
                )
            }
        } else if b.is_ascii_alphabetic() || b == b'_' {
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            Tok::Ident(src[start..i].to_owned())
        } else {
            return Err(err(start, "unexpected character"));
        };
        out.push((start, tok));
    }
    Ok(out)
}

struct Parser<'a> {
    step: &'a str,
    src_len: usize,
    tokens: Vec<(usize, Tok)>,
    pos: usize,
}

impl<'a> Parser<'a> {
    fn err(&self, offset: usize, msg: impl Into<String>) -> FactorError {
        FactorError::parse(self.step, offset, msg)
    }

    fn cur_offset(&self) -> usize {
        self.tokens.get(self.pos).map_or(self.src_len, |t| t.0)
    }

    fn parse_bp(&mut self, min_bp: u8) -> Result<Expr, FactorError> {
        let mut lhs = self.parse_prefix()?;
        while let Some((offset, tok)) = self.tokens.get(self.pos) {
            let (op, l_bp, r_bp) = match tok {
                Tok::OrOr => (Op::Or, 1, 2),
                Tok::AndAnd => (Op::And, 3, 4),
                Tok::Sym(b'>') => (Op::Gt, 5, 6),
                Tok::Ge => (Op::Ge, 5, 6),
                Tok::Sym(b'<') => (Op::Lt, 5, 6),
                Tok::Le => (Op::Le, 5, 6),
                Tok::Sym(b'+') => (Op::Add, 7, 8),
                Tok::Sym(b'-') => (Op::Sub, 7, 8),
                Tok::Sym(b'*') => (Op::Mul, 9, 10),
                Tok::Sym(b'/') => (Op::SafeDiv, 9, 10),
                _ => break,
            };
            if l_bp < min_bp {
                break;
            }
            let offset = *offset;
            self.pos += 1;
            lhs = Expr::call(offset, op, vec![lhs, self.parse_bp(r_bp)?]);
        }
        Ok(lhs)
    }

    fn parse_prefix(&mut self) -> Result<Expr, FactorError> {
        let offset = self.cur_offset();
        let Some((_, tok)) = self.tokens.get(self.pos).cloned() else {
            return Err(self.err(offset, "unexpected end of expression"));
        };
        self.pos += 1;
        match tok {
            Tok::Sym(b'+') => {
                let arg = self.parse_bp(11)?;
                if matches!(arg.kind, ExprKind::IntLit(_) | ExprKind::FloatLit(_)) {
                    Ok(Expr { offset, ..arg })
                } else {
                    Ok(Expr::call(offset, Op::Pos, vec![arg]))
                }
            }
            Tok::Sym(b'-') => {
                let arg = self.parse_bp(11)?;
                match arg.kind {
                    ExprKind::IntLit(v) if arg.offset == offset + 1 => {
                        if let Some(neg) = v.checked_neg() {
                            return Ok(Expr::int(offset, neg));
                        }
                    }
                    ExprKind::FloatLit(v) if arg.offset == offset + 1 => {
                        return Ok(Expr::float(offset, v.negated()));
                    }
                    _ => {}
                }
                Ok(Expr::call(offset, Op::Neg, vec![arg]))
            }
            Tok::Sym(b'!') => Ok(Expr::call(offset, Op::Not, vec![self.parse_bp(11)?])),
            Tok::Int(v) => Ok(Expr::int(offset, v)),
            Tok::Float(v) => Ok(Expr::float(offset, v)),
            Tok::Sym(b'(') => {
                let inner = self.parse_bp(0)?;
                if !matches!(self.tokens.get(self.pos), Some((_, Tok::Sym(b')')))) {
                    return Err(self.err(self.cur_offset(), "expected ')'"));
                }
                self.pos += 1;
                Ok(inner)
            }
            Tok::Ident(name) if matches!(self.tokens.get(self.pos), Some((_, Tok::Sym(b'(')))) => {
                self.pos += 1;
                let op = Op::from_func_name(&name)
                    .ok_or_else(|| self.err(offset, format!("unknown operator '{name}'")))?;
                let mut args = Vec::new();
                if !matches!(self.tokens.get(self.pos), Some((_, Tok::Sym(b')')))) {
                    loop {
                        args.push(self.parse_bp(0)?);
                        match self.tokens.get(self.pos).map(|(_, t)| t) {
                            Some(Tok::Sym(b',')) => self.pos += 1,
                            Some(Tok::Sym(b')')) => break,
                            _ => return Err(self.err(self.cur_offset(), "expected ',' or ')'")),
                        }
                    }
                }
                self.pos += 1;
                if args.len() != op.arity() {
                    return Err(self.err(
                        offset,
                        format!(
                            "operator '{name}' expects {} arguments, got {}",
                            op.arity(),
                            args.len()
                        ),
                    ));
                }
                Ok(Expr::call(offset, op, args))
            }
            Tok::Ident(name) if matches!(name.as_str(), "NaN" | "nan" | "Inf" | "inf") => {
                Err(self.err(offset, format!("non-finite literal '{name}' is forbidden")))
            }
            Tok::Ident(name) => Ok(Expr::ident(offset, name)),
            _ => Err(self.err(offset, "expected expression")),
        }
    }
}

/// Parses a single step expression string into an [`Expr`] AST.
pub fn parse_expr(step: &str, src: &str) -> Result<Expr, FactorError> {
    let tokens = tokenize(step, src)?;
    if tokens.is_empty() {
        return Err(FactorError::parse(step, 0, "empty step expression"));
    }
    let mut parser = Parser {
        step,
        src_len: src.len(),
        tokens,
        pos: 0,
    };
    let expr = parser.parse_bp(0)?;
    if parser.pos != parser.tokens.len() {
        return Err(parser.err(parser.cur_offset(), "unexpected trailing token"));
    }
    Ok(expr)
}
