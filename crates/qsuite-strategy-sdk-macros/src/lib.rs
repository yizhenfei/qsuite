extern crate proc_macro;

use proc_macro::{Delimiter, Literal, Span, TokenStream, TokenTree};
use std::collections::BTreeSet;

fn compile_error(msg: &str) -> TokenStream {
    let lit = Literal::string(msg);
    format!("::core::compile_error!({lit});")
        .parse()
        .expect("valid compile_error tokens")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FieldType {
    I32,
    I64,
    U32,
    U64,
    Usize,
    Isize,
    F64,
    Bool,
    String,
    Symbol,
}

impl FieldType {
    fn from_path(s: &str) -> Option<Self> {
        match s {
            "i32" => Some(Self::I32),
            "i64" => Some(Self::I64),
            "u32" => Some(Self::U32),
            "u64" => Some(Self::U64),
            "usize" => Some(Self::Usize),
            "isize" => Some(Self::Isize),
            "f64" => Some(Self::F64),
            "bool" => Some(Self::Bool),
            "String" | "std::string::String" | "::std::string::String" => Some(Self::String),
            "Symbol" | "qsuite_strategy_sdk::Symbol" | "::qsuite_strategy_sdk::Symbol" => {
                Some(Self::Symbol)
            }
            _ => None,
        }
    }

    fn type_name(self) -> &'static str {
        match self {
            Self::I32 => "i32",
            Self::I64 => "i64",
            Self::U32 => "u32",
            Self::U64 => "u64",
            Self::Usize => "usize",
            Self::Isize => "isize",
            Self::F64 => "f64",
            Self::Bool => "bool",
            Self::String => "string",
            Self::Symbol => "symbol",
        }
    }

    fn is_numeric(self) -> bool {
        matches!(
            self,
            Self::I32 | Self::I64 | Self::U32 | Self::U64 | Self::Usize | Self::Isize | Self::F64
        )
    }

    fn is_signed_or_float(self) -> bool {
        matches!(self, Self::I32 | Self::I64 | Self::Isize | Self::F64)
    }
}

struct RangeSpec {
    lo: String,
    hi: String,
    inclusive: bool,
}

struct FieldSpec {
    name: String,
    ty: FieldType,
    default_expr: String,
    default_str: String,
    desc: String,
    range: Option<RangeSpec>,
    choices: Option<Vec<String>>,
}

fn unescape_rust_string(lit: &str) -> Result<String, String> {
    if let Some(inner) = lit.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c != '\\' {
                out.push(c);
                continue;
            }
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some('\'') => out.push('\''),
                Some('0') => out.push('\0'),
                Some('u') => {
                    if chars.next() != Some('{') {
                        return Err(format!("invalid unicode escape in string literal: {lit}"));
                    }
                    let mut hex = String::new();
                    let mut closed = false;
                    for ch in chars.by_ref() {
                        if ch == '}' {
                            closed = true;
                            break;
                        }
                        hex.push(ch);
                    }
                    if !closed {
                        return Err(format!("unclosed unicode escape in string literal: {lit}"));
                    }
                    let code = u32::from_str_radix(&hex, 16)
                        .map_err(|_| format!("invalid unicode escape value in {lit}"))?;
                    let ch = char::from_u32(code)
                        .ok_or_else(|| format!("invalid unicode scalar in {lit}"))?;
                    out.push(ch);
                }
                Some(other) => return Err(format!("unsupported escape '\\{other}' in {lit}")),
                None => return Err(format!("trailing backslash in {lit}")),
            }
        }
        return Ok(out);
    }
    if let Some(rest) = lit.strip_prefix('r') {
        let hashes = rest.bytes().take_while(|&b| b == b'#').count();
        let body = &rest[hashes..];
        let suffix = format!("\"{}", "#".repeat(hashes));
        if let Some(inner) = body.strip_prefix('"').and_then(|s| s.strip_suffix(&suffix)) {
            return Ok(inner.to_owned());
        }
    }
    Err(format!("expected string literal, found `{lit}`"))
}

fn rust_str_lit(s: &str) -> String {
    Literal::string(s).to_string()
}

fn parse_signed_number(tokens: &[TokenTree], idx: &mut usize) -> Result<String, String> {
    let mut neg = false;
    if let Some(TokenTree::Punct(p)) = tokens.get(*idx) {
        if p.as_char() == '-' {
            neg = true;
            *idx += 1;
        } else if p.as_char() == '+' {
            *idx += 1;
        }
    }
    let Some(TokenTree::Literal(lit)) = tokens.get(*idx) else {
        return Err("expected numeric literal".into());
    };
    let raw = lit.to_string().replace('_', "");
    if raw.starts_with('"') || raw.starts_with('\'') || raw.starts_with('r') || raw.starts_with('b')
    {
        return Err(format!("expected numeric literal, found `{raw}`"));
    }
    *idx += 1;
    if neg { Ok(format!("-{raw}")) } else { Ok(raw) }
}

fn strip_num_suffix(s: &str) -> &str {
    for suffix in [
        "i128", "u128", "isize", "usize", "i64", "u64", "i32", "u32", "i16", "u16", "i8", "u8",
        "f64", "f32",
    ] {
        if let Some(base) = s.strip_suffix(suffix) {
            return base;
        }
    }
    s
}

fn format_numeric_literal(raw: &str, ty: FieldType) -> Result<(String, String), String> {
    let base = strip_num_suffix(raw);
    match ty {
        FieldType::F64 => {
            let v: f64 = base
                .parse()
                .map_err(|_| format!("invalid f64 literal `{raw}`"))?;
            if !v.is_finite() {
                return Err(format!("f64 literal `{raw}` must be finite"));
            }
            let expr = if base.contains('.') || base.contains('e') || base.contains('E') {
                format!("{base}_f64")
            } else {
                format!("{base}.0_f64")
            };
            Ok((expr, base.to_owned()))
        }
        FieldType::I32 => {
            let v: i32 = base
                .parse()
                .map_err(|_| format!("invalid i32 literal `{raw}`"))?;
            Ok((format!("{v}_i32"), v.to_string()))
        }
        FieldType::I64 => {
            let v: i64 = base
                .parse()
                .map_err(|_| format!("invalid i64 literal `{raw}`"))?;
            Ok((format!("{v}_i64"), v.to_string()))
        }
        FieldType::Isize => {
            let v: isize = base
                .parse()
                .map_err(|_| format!("invalid isize literal `{raw}`"))?;
            Ok((format!("{v}_isize"), v.to_string()))
        }
        FieldType::U32 => {
            let v: u32 = base
                .parse()
                .map_err(|_| format!("invalid u32 literal `{raw}`"))?;
            Ok((format!("{v}_u32"), v.to_string()))
        }
        FieldType::U64 => {
            let v: u64 = base
                .parse()
                .map_err(|_| format!("invalid u64 literal `{raw}`"))?;
            Ok((format!("{v}_u64"), v.to_string()))
        }
        FieldType::Usize => {
            let v: usize = base
                .parse()
                .map_err(|_| format!("invalid usize literal `{raw}`"))?;
            Ok((format!("{v}_usize"), v.to_string()))
        }
        _ => Err("internal error: expected numeric field type".into()),
    }
}

fn validate_range_order(range: &RangeSpec, ty: FieldType) -> Result<(), String> {
    if ty == FieldType::F64 {
        let lo: f64 = strip_num_suffix(&range.lo)
            .parse()
            .map_err(|_| format!("invalid f64 range lower bound `{}`", range.lo))?;
        let hi: f64 = strip_num_suffix(&range.hi)
            .parse()
            .map_err(|_| format!("invalid f64 range upper bound `{}`", range.hi))?;
        if !lo.is_finite() || !hi.is_finite() {
            return Err("range bounds must be finite".into());
        }
        if (range.inclusive && lo > hi) || (!range.inclusive && lo >= hi) {
            return Err(format!("invalid empty range `{}..{}`", range.lo, range.hi));
        }
        return Ok(());
    }
    if ty.is_signed_or_float() {
        let lo: i128 = strip_num_suffix(&range.lo)
            .parse()
            .map_err(|_| format!("invalid integer range lower bound `{}`", range.lo))?;
        let hi: i128 = strip_num_suffix(&range.hi)
            .parse()
            .map_err(|_| format!("invalid integer range upper bound `{}`", range.hi))?;
        if (range.inclusive && lo > hi) || (!range.inclusive && lo >= hi) {
            return Err(format!("invalid empty range `{}..{}`", range.lo, range.hi));
        }
    } else {
        let lo: u128 = strip_num_suffix(&range.lo)
            .parse()
            .map_err(|_| format!("invalid unsigned range lower bound `{}`", range.lo))?;
        let hi: u128 = strip_num_suffix(&range.hi)
            .parse()
            .map_err(|_| format!("invalid unsigned range upper bound `{}`", range.hi))?;
        if (range.inclusive && lo > hi) || (!range.inclusive && lo >= hi) {
            return Err(format!("invalid empty range `{}..{}`", range.lo, range.hi));
        }
    }
    Ok(())
}

fn check_default_in_range(
    default_str: &str,
    range: &RangeSpec,
    ty: FieldType,
) -> Result<(), String> {
    if ty == FieldType::F64 {
        let v: f64 = default_str.parse().map_err(|e| format!("{e}"))?;
        let lo: f64 = strip_num_suffix(&range.lo)
            .parse()
            .map_err(|e| format!("{e}"))?;
        let hi: f64 = strip_num_suffix(&range.hi)
            .parse()
            .map_err(|e| format!("{e}"))?;
        let ok = if range.inclusive {
            v >= lo && v <= hi
        } else {
            v >= lo && v < hi
        };
        if !ok {
            return Err(format!("default value {default_str} is outside range"));
        }
        return Ok(());
    }
    if ty.is_signed_or_float() {
        let v: i128 = default_str.parse().map_err(|e| format!("{e}"))?;
        let lo: i128 = strip_num_suffix(&range.lo)
            .parse()
            .map_err(|e| format!("{e}"))?;
        let hi: i128 = strip_num_suffix(&range.hi)
            .parse()
            .map_err(|e| format!("{e}"))?;
        let ok = if range.inclusive {
            v >= lo && v <= hi
        } else {
            v >= lo && v < hi
        };
        if !ok {
            return Err(format!("default value {default_str} is outside range"));
        }
    } else {
        let v: u128 = default_str.parse().map_err(|e| format!("{e}"))?;
        let lo: u128 = strip_num_suffix(&range.lo)
            .parse()
            .map_err(|e| format!("{e}"))?;
        let hi: u128 = strip_num_suffix(&range.hi)
            .parse()
            .map_err(|e| format!("{e}"))?;
        let ok = if range.inclusive {
            v >= lo && v <= hi
        } else {
            v >= lo && v < hi
        };
        if !ok {
            return Err(format!("default value {default_str} is outside range"));
        }
    }
    Ok(())
}

fn parse_param_attr(
    field_name: &str,
    ty: FieldType,
    tokens: Vec<TokenTree>,
) -> Result<FieldSpec, String> {
    let mut default_expr: Option<String> = None;
    let mut default_str: Option<String> = None;
    let mut desc: Option<String> = None;
    let mut range: Option<RangeSpec> = None;
    let mut choices: Option<Vec<String>> = None;

    let mut i = 0;
    while i < tokens.len() {
        let Some(TokenTree::Ident(key_ident)) = tokens.get(i) else {
            return Err(format!(
                "field `{field_name}`: expected attribute key inside #[param(...)]"
            ));
        };
        let key = key_ident.to_string();
        i += 1;
        match tokens.get(i) {
            Some(TokenTree::Punct(p)) if p.as_char() == '=' => i += 1,
            _ => {
                return Err(format!(
                    "field `{field_name}`: expected `=` after `{key}` in #[param(...)]"
                ));
            }
        }
        match key.as_str() {
            "default" => {
                if default_expr.is_some() {
                    return Err(format!(
                        "field `{field_name}`: duplicate `default` attribute"
                    ));
                }
                if ty.is_numeric() {
                    let raw = parse_signed_number(&tokens, &mut i)
                        .map_err(|e| format!("field `{field_name}` default: {e}"))?;
                    let (expr, canon) = format_numeric_literal(&raw, ty)
                        .map_err(|e| format!("field `{field_name}` default: {e}"))?;
                    default_expr = Some(expr);
                    default_str = Some(canon);
                } else if ty == FieldType::Bool {
                    let Some(TokenTree::Ident(id)) = tokens.get(i) else {
                        return Err(format!(
                            "field `{field_name}`: expected bool default literal"
                        ));
                    };
                    let s = id.to_string();
                    if s != "true" && s != "false" {
                        return Err(format!(
                            "field `{field_name}`: expected `true` or `false`, found `{s}`"
                        ));
                    }
                    i += 1;
                    default_expr = Some(s.clone());
                    default_str = Some(s);
                } else if ty == FieldType::String {
                    let Some(TokenTree::Literal(lit)) = tokens.get(i) else {
                        return Err(format!(
                            "field `{field_name}`: expected string default literal"
                        ));
                    };
                    let val = unescape_rust_string(&lit.to_string())
                        .map_err(|e| format!("field `{field_name}` default: {e}"))?;
                    i += 1;
                    default_expr = Some(format!(
                        "::std::string::String::from({})",
                        rust_str_lit(&val)
                    ));
                    default_str = Some(val);
                } else if ty == FieldType::Symbol {
                    let Some(TokenTree::Literal(lit)) = tokens.get(i) else {
                        return Err(format!(
                            "field `{field_name}`: expected string default literal for Symbol"
                        ));
                    };
                    let val = unescape_rust_string(&lit.to_string())
                        .map_err(|e| format!("field `{field_name}` default: {e}"))?;
                    if val.is_empty()
                        || val.len() > 24
                        || !val.bytes().all(|b| b.is_ascii_graphic())
                    {
                        return Err(format!(
                            "field `{field_name}`: invalid default Symbol `{val}`"
                        ));
                    }
                    i += 1;
                    default_expr = Some(format!(
                        "::qsuite_strategy_sdk::Symbol::from_str({})",
                        rust_str_lit(&val)
                    ));
                    default_str = Some(val);
                }
            }
            "desc" => {
                if desc.is_some() {
                    return Err(format!("field `{field_name}`: duplicate `desc` attribute"));
                }
                let Some(TokenTree::Literal(lit)) = tokens.get(i) else {
                    return Err(format!(
                        "field `{field_name}`: expected string literal for `desc`"
                    ));
                };
                let val = unescape_rust_string(&lit.to_string())
                    .map_err(|e| format!("field `{field_name}` desc: {e}"))?;
                i += 1;
                desc = Some(val);
            }
            "range" => {
                if range.is_some() {
                    return Err(format!("field `{field_name}`: duplicate `range` attribute"));
                }
                if !ty.is_numeric() {
                    return Err(format!(
                        "field `{field_name}`: `range` is only supported on numeric fields"
                    ));
                }
                let lo_raw = parse_signed_number(&tokens, &mut i)
                    .map_err(|e| format!("field `{field_name}` range lower bound: {e}"))?;
                let (lo_expr, lo_canon) = format_numeric_literal(&lo_raw, ty)
                    .map_err(|e| format!("field `{field_name}` range lower bound: {e}"))?;
                let _ = lo_expr;
                match (tokens.get(i), tokens.get(i + 1)) {
                    (Some(TokenTree::Punct(p1)), Some(TokenTree::Punct(p2)))
                        if p1.as_char() == '.' && p2.as_char() == '.' =>
                    {
                        i += 2;
                    }
                    _ => {
                        return Err(format!(
                            "field `{field_name}`: expected `..` or `..=` in `range`"
                        ));
                    }
                }
                let inclusive = matches!(
                    tokens.get(i),
                    Some(TokenTree::Punct(p)) if p.as_char() == '='
                );
                if inclusive {
                    i += 1;
                }
                let hi_raw = parse_signed_number(&tokens, &mut i)
                    .map_err(|e| format!("field `{field_name}` range upper bound: {e}"))?;
                let (_hi_expr, hi_canon) = format_numeric_literal(&hi_raw, ty)
                    .map_err(|e| format!("field `{field_name}` range upper bound: {e}"))?;
                let spec = RangeSpec {
                    lo: lo_canon,
                    hi: hi_canon,
                    inclusive,
                };
                validate_range_order(&spec, ty)
                    .map_err(|e| format!("field `{field_name}`: {e}"))?;
                range = Some(spec);
            }
            "choices" => {
                if choices.is_some() {
                    return Err(format!(
                        "field `{field_name}`: duplicate `choices` attribute"
                    ));
                }
                if ty != FieldType::String {
                    return Err(format!(
                        "field `{field_name}`: `choices` is only supported on `String` fields"
                    ));
                }
                let Some(TokenTree::Group(g)) = tokens.get(i) else {
                    return Err(format!(
                        "field `{field_name}`: expected `[...]` array for `choices`"
                    ));
                };
                if g.delimiter() != Delimiter::Bracket {
                    return Err(format!(
                        "field `{field_name}`: expected `[...]` array for `choices`"
                    ));
                }
                i += 1;
                let inner: Vec<TokenTree> = g.stream().into_iter().collect();
                let mut list = Vec::new();
                let mut j = 0;
                while j < inner.len() {
                    let Some(TokenTree::Literal(lit)) = inner.get(j) else {
                        return Err(format!(
                            "field `{field_name}`: expected string literal inside `choices`"
                        ));
                    };
                    let val = unescape_rust_string(&lit.to_string())
                        .map_err(|e| format!("field `{field_name}` choices: {e}"))?;
                    list.push(val);
                    j += 1;
                    if j < inner.len() {
                        match inner.get(j) {
                            Some(TokenTree::Punct(p)) if p.as_char() == ',' => j += 1,
                            _ => {
                                return Err(format!(
                                    "field `{field_name}`: expected `,` between `choices` entries"
                                ));
                            }
                        }
                    }
                }
                if list.is_empty() {
                    return Err(format!("field `{field_name}`: `choices` cannot be empty"));
                }
                choices = Some(list);
            }
            other => {
                return Err(format!(
                    "field `{field_name}`: unknown #[param(...)] key `{other}` (expected default, desc, range, or choices)"
                ));
            }
        }
        if i < tokens.len() {
            match tokens.get(i) {
                Some(TokenTree::Punct(p)) if p.as_char() == ',' => i += 1,
                _ => {
                    return Err(format!(
                        "field `{field_name}`: expected `,` inside #[param(...)]"
                    ));
                }
            }
        }
    }

    let default_expr = default_expr.ok_or_else(|| {
        format!("field `{field_name}`: missing required `default = ...` in #[param(...)]")
    })?;
    let default_str = default_str.expect("paired with default_expr");
    let desc = desc.ok_or_else(|| {
        format!("field `{field_name}`: missing required `desc = \"...\"` in #[param(...)]")
    })?;
    if let Some(ref r) = range {
        check_default_in_range(&default_str, r, ty)
            .map_err(|e| format!("field `{field_name}`: {e}"))?;
    }
    if let Some(ref cs) = choices
        && !cs.contains(&default_str)
    {
        return Err(format!(
            "field `{field_name}`: default `{default_str}` is not in choices {cs:?}"
        ));
    }

    Ok(FieldSpec {
        name: field_name.to_owned(),
        ty,
        default_expr,
        default_str,
        desc,
        range,
        choices,
    })
}

fn skip_visibility(tokens: &[TokenTree], i: &mut usize) {
    if matches!(tokens.get(*i), Some(TokenTree::Ident(id)) if id.to_string() == "pub") {
        *i += 1;
        if matches!(tokens.get(*i), Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Parenthesis)
        {
            *i += 1;
        }
    }
}

fn parse_struct_fields(body: TokenStream) -> Result<Vec<FieldSpec>, String> {
    let tokens: Vec<TokenTree> = body.into_iter().collect();
    let mut fields = Vec::new();
    let mut seen = BTreeSet::new();
    let mut i = 0;
    while i < tokens.len() {
        let mut param_tokens: Option<Vec<TokenTree>> = None;
        while matches!(tokens.get(i), Some(TokenTree::Punct(p)) if p.as_char() == '#') {
            i += 1;
            let Some(TokenTree::Group(attr_group)) = tokens.get(i) else {
                return Err("expected `[...]` after `#`".into());
            };
            if attr_group.delimiter() != Delimiter::Bracket {
                return Err("expected `[...]` after `#`".into());
            }
            i += 1;
            let inner: Vec<TokenTree> = attr_group.stream().into_iter().collect();
            if let Some(TokenTree::Ident(id)) = inner.first()
                && id.to_string() == "param"
            {
                if param_tokens.is_some() {
                    return Err("multiple #[param(...)] attributes on one field".into());
                }
                let Some(TokenTree::Group(pg)) = inner.get(1) else {
                    return Err("expected `(...)` after `#[param]`".into());
                };
                if pg.delimiter() != Delimiter::Parenthesis {
                    return Err("expected `(...)` after `#[param]`".into());
                }
                param_tokens = Some(pg.stream().into_iter().collect());
            }
        }
        skip_visibility(&tokens, &mut i);
        let Some(TokenTree::Ident(field_ident)) = tokens.get(i) else {
            return Err("expected field identifier in struct".into());
        };
        let field_name = field_ident.to_string();
        if !seen.insert(field_name.clone()) {
            return Err(format!("duplicate field `{field_name}`"));
        }
        i += 1;
        match tokens.get(i) {
            Some(TokenTree::Punct(p)) if p.as_char() == ':' => i += 1,
            _ => return Err(format!("field `{field_name}`: expected `:`")),
        }
        let mut ty_parts = Vec::new();
        while i < tokens.len() {
            if matches!(tokens.get(i), Some(TokenTree::Punct(p)) if p.as_char() == ',') {
                i += 1;
                break;
            }
            ty_parts.push(tokens[i].to_string());
            i += 1;
        }
        let ty_str = ty_parts.join("");
        let ty = FieldType::from_path(&ty_str).ok_or_else(|| {
            format!(
                "field `{field_name}`: unsupported parameter type `{ty_str}` (supported: i32, i64, u32, u64, usize, isize, f64, bool, String, Symbol)"
            )
        })?;
        let Some(pt) = param_tokens else {
            return Err(format!(
                "field `{field_name}`: missing required `#[param(default = ..., desc = \"...\")]` attribute"
            ));
        };
        fields.push(parse_param_attr(&field_name, ty, pt)?);
    }
    Ok(fields)
}

fn generate_impl(struct_name: &str, fields: &[FieldSpec]) -> Result<TokenStream, String> {
    let mut default_fields = String::new();
    let mut spec_entries = String::new();
    let mut allowed_arms = String::new();
    let mut parse_fields = String::new();

    for f in fields {
        let name_lit = rust_str_lit(&f.name);
        let default_str_lit = rust_str_lit(&f.default_str);
        let desc_lit = rust_str_lit(&f.desc);
        let type_lit = rust_str_lit(f.ty.type_name());

        default_fields.push_str(&format!("            {}: {},\n", f.name, f.default_expr));

        let range_opt = match &f.range {
            Some(r) => {
                let op = if r.inclusive { "..=" } else { ".." };
                format!(
                    "::core::option::Option::Some(::std::string::String::from({}))",
                    rust_str_lit(&format!("{}{op}{}", r.lo, r.hi))
                )
            }
            None => "::core::option::Option::None".to_owned(),
        };
        let choices_opt = match &f.choices {
            Some(cs) => {
                let elems: Vec<String> = cs
                    .iter()
                    .map(|c| format!("::std::string::String::from({})", rust_str_lit(c)))
                    .collect();
                format!(
                    "::core::option::Option::Some(::std::vec![{}])",
                    elems.join(", ")
                )
            }
            None => "::core::option::Option::None".to_owned(),
        };
        spec_entries.push_str(&format!(
            "            ::qsuite_strategy_sdk::ParamSpec {{\n\
                 key: ::std::string::String::from({name_lit}),\n\
                 default_value: ::std::string::String::from({default_str_lit}),\n\
                 description: ::std::string::String::from({desc_lit}),\n\
                 value_type: ::core::option::Option::Some(::std::string::String::from({type_lit})),\n\
                 range: {range_opt},\n\
                 choices: {choices_opt},\n\
             }},\n"
        ));

        allowed_arms.push_str(&format!(" {name_lit} |"));

        let parse_block = match f.ty {
            FieldType::Bool => format!(
                "let __val: bool = match params.get({name_lit}) {{\n\
                     ::core::option::Option::Some(__raw) => match __raw.trim() {{\n\
                         \"true\" => true,\n\
                         \"false\" => false,\n\
                         _ => return ::core::result::Result::Err(::std::format!(\"参数 {name} 必须是 true 或 false，收到 '{{}}'\", __raw)),\n\
                     }},\n\
                     ::core::option::Option::None => {default_expr},\n\
                 }};\n",
                name = f.name,
                default_expr = f.default_expr
            ),
            FieldType::String => {
                let choices_check = match &f.choices {
                    Some(cs) => {
                        let pats: Vec<String> = cs.iter().map(|c| rust_str_lit(c)).collect();
                        let allowed_msg = rust_str_lit(&format!(
                            "参数 {} 取值 '{{}}' 不在允许列表 [{}] 中",
                            f.name,
                            cs.join(", ")
                        ));
                        format!(
                            "if !::std::matches!(__val.as_str(), {pats}) {{\n\
                                 return ::core::result::Result::Err(::std::format!({allowed_msg}, __val));\n\
                             }}\n",
                            pats = pats.join(" | "),
                        )
                    }
                    None => String::new(),
                };
                format!(
                    "let __val: ::std::string::String = match params.get({name_lit}) {{\n\
                         ::core::option::Option::Some(__raw) => __raw.clone(),\n\
                         ::core::option::Option::None => {default_expr},\n\
                     }};\n{choices_check}",
                    default_expr = f.default_expr
                )
            }
            FieldType::Symbol => format!(
                "let __val: ::qsuite_strategy_sdk::Symbol = match params.get({name_lit}) {{\n\
                     ::core::option::Option::Some(__raw) => ::qsuite_strategy_sdk::Symbol::parse(__raw.trim()).ok_or_else(|| ::std::format!(\"参数 {name} 不是合法标的代码: '{{}}'\", __raw))?,\n\
                     ::core::option::Option::None => {default_expr},\n\
                 }};\n",
                name = f.name,
                default_expr = f.default_expr
            ),
            FieldType::F64 => {
                let range_check = match &f.range {
                    Some(r) => {
                        let (lo_expr, _) = format_numeric_literal(&r.lo, FieldType::F64)?;
                        let (hi_expr, _) = format_numeric_literal(&r.hi, FieldType::F64)?;
                        let cond = if r.inclusive {
                            format!("!({lo_expr}..={hi_expr}).contains(&__val)")
                        } else {
                            format!("!({lo_expr}..{hi_expr}).contains(&__val)")
                        };
                        let op = if r.inclusive { "..=" } else { ".." };
                        format!(
                            "if {cond} {{\n\
                                 return ::core::result::Result::Err(::std::format!(\"参数 {name} 超出范围 {lo}{op}{hi}: {{}}\", __val));\n\
                             }}\n",
                            name = f.name,
                            lo = r.lo,
                            hi = r.hi
                        )
                    }
                    None => String::new(),
                };
                format!(
                    "let __val: f64 = match params.get({name_lit}) {{\n\
                         ::core::option::Option::Some(__raw) => __raw.trim().parse::<f64>().map_err(|_| ::std::format!(\"参数 {name} 不是合法浮点数: '{{}}'\", __raw))?,\n\
                         ::core::option::Option::None => {default_expr},\n\
                     }};\n\
                     if !__val.is_finite() {{\n\
                         return ::core::result::Result::Err(::std::string::String::from(\"参数 {name} 必须是有限数值\"));\n\
                     }}\n{range_check}",
                    name = f.name,
                    default_expr = f.default_expr
                )
            }
            num_ty => {
                let ty_ident = num_ty.type_name();
                let range_check = match &f.range {
                    Some(r) => {
                        let (lo_expr, _) = format_numeric_literal(&r.lo, num_ty)?;
                        let (hi_expr, _) = format_numeric_literal(&r.hi, num_ty)?;
                        let cond = if r.inclusive {
                            format!("!({lo_expr}..={hi_expr}).contains(&__val)")
                        } else {
                            format!("!({lo_expr}..{hi_expr}).contains(&__val)")
                        };
                        let op = if r.inclusive { "..=" } else { ".." };
                        format!(
                            "if {cond} {{\n\
                                 return ::core::result::Result::Err(::std::format!(\"参数 {name} 超出范围 {lo}{op}{hi}: {{}}\", __val));\n\
                             }}\n",
                            name = f.name,
                            lo = r.lo,
                            hi = r.hi
                        )
                    }
                    None => String::new(),
                };
                format!(
                    "let __val: {ty_ident} = match params.get({name_lit}) {{\n\
                         ::core::option::Option::Some(__raw) => __raw.trim().parse::<{ty_ident}>().map_err(|_| ::std::format!(\"参数 {name} 不是合法 {ty_ident}: '{{}}'\", __raw))?,\n\
                         ::core::option::Option::None => {default_expr},\n\
                     }};\n{range_check}",
                    name = f.name,
                    default_expr = f.default_expr
                )
            }
        };
        parse_fields.push_str(&format!(
            "        let {} = {{\n{parse_block}            __val\n        }};\n",
            f.name
        ));
    }

    let assign_fields: String = fields
        .iter()
        .map(|f| format!("            {},\n", f.name))
        .collect();

    let unknown_guard = if allowed_arms.is_empty() {
        "        for __k in params.keys() {\n\
             if !::std::matches!(__k.as_str(), \"safe_haven_etf\" | \"safe_haven_income\") {\n\
                 return ::core::result::Result::Err(::std::format!(\"unknown parameter: {__k}\"));\n\
             }\n\
         }\n"
            .to_owned()
    } else {
        let arms = allowed_arms.trim_end_matches('|').trim();
        format!(
            "        for __k in params.keys() {{\n\
                 if !::std::matches!(__k.as_str(), {arms} | \"safe_haven_etf\" | \"safe_haven_income\") {{\n\
                     return ::core::result::Result::Err(::std::format!(\"unknown parameter: {{__k}}\"));\n\
                 }}\n\
             }}\n"
        )
    };

    let code = format!(
        "impl ::core::default::Default for {struct_name} {{\n\
             fn default() -> Self {{\n\
                 Self {{\n\
                     {default_fields}\
                 }}\n\
             }}\n\
         }}\n\
         impl ::qsuite_strategy_sdk::StrategyParams for {struct_name} {{\n\
             fn param_specs() -> ::std::vec::Vec<::qsuite_strategy_sdk::ParamSpec> {{\n\
                 ::std::vec![\n\
                     {spec_entries}\
                 ]\n\
             }}\n\
             fn from_map(params: &::std::collections::BTreeMap<::std::string::String, ::std::string::String>) -> ::qsuite_strategy_sdk::StrategyResult<Self> {{\n\
                 {unknown_guard}\
                 {parse_fields}\
                 ::core::result::Result::Ok(Self {{\n\
                     {assign_fields}\
                 }})\n\
             }}\n\
         }}\n"
    );

    code.parse::<TokenStream>()
        .map_err(|e| format!("macro codegen error ({}): {e:?}", Span::call_site().line()))
}

#[proc_macro_derive(StrategyParams, attributes(param))]
pub fn derive_strategy_params(input: TokenStream) -> TokenStream {
    let tokens: Vec<TokenTree> = input.into_iter().collect();
    let mut i = 0;
    while matches!(tokens.get(i), Some(TokenTree::Punct(p)) if p.as_char() == '#') {
        i += 2;
    }
    skip_visibility(&tokens, &mut i);
    match tokens.get(i) {
        Some(TokenTree::Ident(id)) if id.to_string() == "struct" => i += 1,
        _ => return compile_error("#[derive(StrategyParams)] only supports structs"),
    }
    let Some(TokenTree::Ident(struct_ident)) = tokens.get(i) else {
        return compile_error("#[derive(StrategyParams)] expected struct name");
    };
    let struct_name = struct_ident.to_string();
    i += 1;
    let Some(TokenTree::Group(body)) = tokens.get(i) else {
        return compile_error("#[derive(StrategyParams)] only supports non-generic named structs");
    };
    if body.delimiter() != Delimiter::Brace {
        return compile_error(
            "#[derive(StrategyParams)] only supports named-field structs `{ ... }`",
        );
    }
    let fields = match parse_struct_fields(body.stream()) {
        Ok(fields) => fields,
        Err(err) => return compile_error(&err),
    };
    match generate_impl(&struct_name, &fields) {
        Ok(stream) => stream,
        Err(err) => compile_error(&err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_type_and_numeric_helpers_cover_all_variants() {
        for (path, expected, numeric, signed_or_float) in [
            ("i32", "i32", true, true),
            ("i64", "i64", true, true),
            ("u32", "u32", true, false),
            ("u64", "u64", true, false),
            ("usize", "usize", true, false),
            ("isize", "isize", true, true),
            ("f64", "f64", true, true),
            ("bool", "bool", false, false),
            ("String", "string", false, false),
            ("::std::string::String", "string", false, false),
            ("Symbol", "symbol", false, false),
            ("::qsuite_strategy_sdk::Symbol", "symbol", false, false),
        ] {
            let ft = FieldType::from_path(path).unwrap();
            assert_eq!(ft.type_name(), expected);
            assert_eq!(ft.is_numeric(), numeric);
            assert_eq!(ft.is_signed_or_float(), signed_or_float);
        }
        assert!(FieldType::from_path("Vec<i32>").is_none());

        assert_eq!(strip_num_suffix("42usize"), "42");
        assert_eq!(strip_num_suffix("3.5f64"), "3.5");
        assert_eq!(strip_num_suffix("10"), "10");
    }

    #[test]
    fn unescape_rust_string_handles_escapes_raw_strings_and_errors() {
        assert_eq!(
            unescape_rust_string(r#""a\nb\rc\td\\\"'\0\u{41}""#).unwrap(),
            "a\nb\rc\td\\\"'\0A"
        );
        assert_eq!(unescape_rust_string(r##"r#"raw\n"#"##).unwrap(), r"raw\n");
        assert_eq!(unescape_rust_string(r#"r"plain""#).unwrap(), "plain");
        assert!(unescape_rust_string(r#""\u41""#).is_err());
        assert!(unescape_rust_string(r#""\u{41""#).is_err());
        assert!(unescape_rust_string(r#""\u{zzzz}""#).is_err());
        assert!(unescape_rust_string(r#""\u{110000}""#).is_err());
        assert!(unescape_rust_string(r#""\q""#).is_err());
        assert!(unescape_rust_string(r#""\""#).is_err());
        assert!(unescape_rust_string("123").is_err());
    }
}
