use std::collections::HashSet;

use crate::FieldSet;
use crate::ast::{BuiltinField, Expr, ExprKind, FloatBits, ParamValue};
use crate::error::FactorError;
use crate::parser::parse_expr;
use qsuite_core::MarketDomain;

/// Single named step in `[steps]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepDef {
    pub name: String,
    pub raw_expr: String,
    pub expr: Expr,
}

/// Parsed pure-formula factor specification (`[params]` + ordered `[steps]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FactorSpec {
    pub default_params: Vec<(String, ParamValue)>,
    pub effective_params: Vec<(String, ParamValue)>,
    pub steps: Vec<StepDef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AstComplexity {
    pub nodes: usize,
    pub depth: usize,
    pub params: usize,
}

pub fn measure_complexity(spec: &FactorSpec) -> AstComplexity {
    let mut complexity = AstComplexity {
        nodes: 0,
        depth: 0,
        params: spec.effective_params.len(),
    };
    let mut pending: Vec<_> = spec.steps.iter().map(|step| (&step.expr, 1)).collect();
    while let Some((expr, depth)) = pending.pop() {
        complexity.nodes += 1;
        complexity.depth = complexity.depth.max(depth);
        if let ExprKind::Call { args, .. } = &expr.kind {
            pending.extend(args.iter().map(|arg| (arg, depth + 1)));
        }
    }
    complexity
}

fn is_valid_ident(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn check_expr_refs(step: &str, expr: &Expr, defined: &HashSet<&str>) -> Result<(), FactorError> {
    match &expr.kind {
        ExprKind::IntLit(_) | ExprKind::FloatLit(_) => Ok(()),
        ExprKind::Ident(name)
            if BuiltinField::from_ident(name).is_some() || defined.contains(name.as_str()) =>
        {
            Ok(())
        }
        ExprKind::Ident(name) => Err(FactorError::spec(format!(
            "step '{step}' at byte {} references undefined or forward identifier '{name}'",
            expr.offset
        ))),
        ExprKind::Call { args, .. } => args
            .iter()
            .try_for_each(|a| check_expr_refs(step, a, defined)),
    }
}

impl FactorSpec {
    /// Parses a pure-formula UTF-8 TOML string into a [`FactorSpec`].
    pub fn parse_toml(src: &str) -> Result<Self, FactorError> {
        let root: toml::Table =
            toml::from_str(src).map_err(|e| FactorError::TomlParse(e.to_string()))?;
        for key in root.keys() {
            if key != "params" && key != "steps" {
                return Err(FactorError::spec(format!(
                    "unknown top-level key '{key}'; only [params] and [steps] are allowed"
                )));
            }
        }
        let mut params = Vec::new();
        let mut defined_names: HashSet<String> = HashSet::new();
        if let Some(val) = root.get("params") {
            let tbl = val
                .as_table()
                .ok_or_else(|| FactorError::spec("[params] must be a table"))?;
            for (k, v) in tbl {
                if !is_valid_ident(k) {
                    return Err(FactorError::spec(format!("invalid parameter name '{k}'")));
                }
                let pv = match v {
                    toml::Value::Integer(i) => ParamValue::Int(*i),
                    toml::Value::Float(f) => ParamValue::Float(
                        FloatBits::from_f64(*f)
                            .ok_or_else(|| FactorError::spec(format!("non-finite param '{k}'")))?,
                    ),
                    _ => {
                        return Err(FactorError::spec(format!(
                            "param '{k}' must be int or float"
                        )));
                    }
                };
                defined_names.insert(k.clone());
                params.push((k.clone(), pv));
            }
        }
        let steps_tbl = root
            .get("steps")
            .and_then(toml::Value::as_table)
            .ok_or_else(|| FactorError::spec("missing required [steps] table"))?;
        if steps_tbl.is_empty() {
            return Err(FactorError::spec("[steps] cannot be empty"));
        }
        let mut steps = Vec::with_capacity(steps_tbl.len());
        for (name, val) in steps_tbl {
            if !is_valid_ident(name) {
                return Err(FactorError::spec(format!("invalid step name '{name}'")));
            }
            if defined_names.contains(name) {
                return Err(FactorError::spec(format!(
                    "step '{name}' shadows an existing name"
                )));
            }
            let raw_expr = val
                .as_str()
                .ok_or_else(|| FactorError::spec(format!("step '{name}' must be a string")))?
                .to_owned();
            let expr = parse_expr(name, &raw_expr)?;
            let borrowed: HashSet<&str> = defined_names.iter().map(String::as_str).collect();
            check_expr_refs(name, &expr, &borrowed)?;
            defined_names.insert(name.clone());
            steps.push(StepDef {
                name: name.clone(),
                raw_expr,
                expr,
            });
        }
        if steps.last().map(|s| s.name.as_str()) != Some("output") {
            return Err(FactorError::spec(
                "the final step in [steps] must be named 'output'",
            ));
        }
        Ok(Self {
            effective_params: params.clone(),
            default_params: params,
            steps,
        })
    }

    /// Serializes this specification back to deterministic TOML text (`[params]` + ordered `[steps]`).
    pub fn to_toml(&self) -> String {
        let mut root = toml::Table::new();
        if !self.default_params.is_empty() {
            let mut params = toml::Table::new();
            for (k, v) in &self.default_params {
                let tv = match v {
                    ParamValue::Int(i) => toml::Value::Integer(*i),
                    ParamValue::Float(f) => toml::Value::Float(f.as_f64()),
                };
                params.insert(k.clone(), tv);
            }
            root.insert("params".to_owned(), toml::Value::Table(params));
        }
        let mut steps = toml::Table::new();
        for step in &self.steps {
            steps.insert(
                step.name.clone(),
                toml::Value::String(step.raw_expr.clone()),
            );
        }
        root.insert("steps".to_owned(), toml::Value::Table(steps));
        toml::to_string(&root).expect("FactorSpec always serializes to valid TOML")
    }

    /// Rejects `[params]` or `[steps]` identifiers that shadow a built-in field supported by `market`.
    pub fn reject_builtin_shadowing(&self, market: MarketDomain) -> Result<(), FactorError> {
        for (k, _) in &self.default_params {
            if BuiltinField::from_ident(k).is_some_and(|f| f.supported_markets().supports(market)) {
                return Err(FactorError::spec(format!(
                    "parameter '{k}' shadows built-in field '{k}' in market '{}'",
                    market.as_str()
                )));
            }
        }
        for step in &self.steps {
            if BuiltinField::from_ident(&step.name)
                .is_some_and(|f| f.supported_markets().supports(market))
            {
                return Err(FactorError::spec(format!(
                    "step '{}' shadows built-in field '{}' in market '{}'",
                    step.name,
                    step.name,
                    market.as_str()
                )));
            }
        }
        Ok(())
    }

    /// Returns the set of built-in fields actually referenced under sequential lexical scoping.
    pub fn referenced_builtins(&self) -> FieldSet {
        let mut defined: HashSet<&str> = self
            .default_params
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        let mut fields = FieldSet::new();
        let mut pending = Vec::new();
        for step in &self.steps {
            pending.push(&step.expr);
            while let Some(expr) = pending.pop() {
                match &expr.kind {
                    ExprKind::Ident(name) => {
                        if !defined.contains(name.as_str())
                            && let Some(field) = BuiltinField::from_ident(name)
                        {
                            fields.insert(field);
                        }
                    }
                    ExprKind::Call { args, .. } => pending.extend(args),
                    ExprKind::IntLit(_) | ExprKind::FloatLit(_) => {}
                }
            }
            defined.insert(step.name.as_str());
        }
        fields
    }

    /// Returns a copy with matching `[params]` entries replaced after category validation.
    pub fn with_param_overrides(
        &self,
        overrides: &[(String, String)],
    ) -> Result<Self, FactorError> {
        let mut next = self.effective_params.clone();
        for (key, raw) in overrides {
            let Some((_, slot)) = next.iter_mut().find(|(k, _)| k == key) else {
                return Err(FactorError::spec(format!(
                    "override unknown parameter '{key}'"
                )));
            };
            *slot = match *slot {
                ParamValue::Int(_) => ParamValue::Int(
                    raw.parse::<i64>()
                        .map_err(|_| FactorError::spec(format!("param '{key}' expects int")))?,
                ),
                ParamValue::Float(_) if raw.parse::<i64>().is_ok() => {
                    return Err(FactorError::spec(format!(
                        "param '{key}' expects float, got int"
                    )));
                }
                ParamValue::Float(_) => ParamValue::Float(
                    raw.parse::<f64>()
                        .ok()
                        .and_then(FloatBits::from_f64)
                        .ok_or_else(|| FactorError::spec(format!("param '{key}' expects float")))?,
                ),
            };
        }
        Ok(Self {
            default_params: self.default_params.clone(),
            effective_params: next,
            steps: self.steps.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::Op;

    #[test]
    fn parse_valid_spec_and_operator_precedence() {
        let toml = r#"
[params]
window = 20
eps = 1e-4

[steps]
hl_spread = "high - low"
cond      = "hl_spread > eps * close && !is_st || has_price_limit"
ratio     = "(close - open) / hl_spread"
output    = "-cs_rank(ts_decay_linear(where(cond, ratio, 0.0), window))"
"#;
        let spec = FactorSpec::parse_toml(toml).unwrap();
        assert_eq!(spec.steps.len(), 4);
        assert_eq!(spec.steps[3].name, "output");

        // Verify `/` compiled to `SafeDiv` and `*` binds tighter than `-` and `>`
        let ExprKind::Call { op: Op::Or, args } = &spec.steps[1].expr.kind else {
            panic!("expected top-level Or");
        };
        assert!(matches!(args[0].kind, ExprKind::Call { op: Op::And, .. }));
        let ExprKind::Call {
            op: Op::SafeDiv, ..
        } = &spec.steps[2].expr.kind
        else {
            panic!("expected SafeDiv");
        };

        let overridden = spec
            .with_param_overrides(&[
                ("window".into(), "30".into()),
                ("eps".into(), "0.002".into()),
            ])
            .unwrap();
        assert_eq!(overridden.effective_params[0].1, ParamValue::Int(30));
        assert_eq!(spec.default_params[0].1, ParamValue::Int(20));
    }

    #[test]
    fn reject_invalid_specs_and_overrides() {
        let bad_cases = [
            // Legacy id/description top-level keys must be rejected
            "id = 'x'\n[steps]\noutput = 'close'",
            // Missing output at end
            "[steps]\na = 'close'\noutput = 'a'\nb = 'output'",
            // Forward reference / self-recursion
            "[steps]\na = 'b + 1.0'\nb = 'close'\noutput = 'a'",
            "[steps]\noutput = 'output + 1.0'",
            // Invalid identifier names
            "[params]\n1bad = 1\n[steps]\noutput = 'close'",
            "[steps]\n1bad = 'close'\noutput = 'close'",
            // Intra-formula shadowing
            "[params]\na = 1\n[steps]\na = 'close'\noutput = 'a'",
            // Arity mismatch
            "[steps]\noutput = 'ts_mean(close)'",
            // Non-finite identifier
            "[steps]\noutput = 'NaN'",
        ];
        for case in bad_cases {
            assert!(FactorSpec::parse_toml(case).is_err(), "should fail: {case}");
        }

        let spec =
            FactorSpec::parse_toml("[params]\nw = 10\ne = 0.5\n[steps]\noutput = 'list_days'")
                .unwrap();
        assert!(
            spec.with_param_overrides(&[("unknown".into(), "1".into())])
                .is_err()
        );
        assert!(
            spec.with_param_overrides(&[("w".into(), "10.5".into())])
                .is_err()
        );
        assert!(
            spec.with_param_overrides(&[("e".into(), "1".into())])
                .is_err()
        );
        assert!(
            spec.with_param_overrides(&[("e".into(), "inf".into())])
                .is_err()
        );
    }

    #[test]
    fn to_toml_round_trips_params_and_step_order() {
        let paramless =
            FactorSpec::parse_toml("[steps]\nspread = 'high - low'\noutput = 'cs_rank(spread)'")
                .unwrap();
        let reparsed = FactorSpec::parse_toml(&paramless.to_toml()).unwrap();
        assert_eq!(reparsed, paramless);

        let parameterized = FactorSpec::parse_toml(
            "[params]\nwindow = 20\neps = -0.25\n[steps]\nraw = 'ts_mean(close, window) + eps'\noutput = 'cs_rank(raw)'",
        )
        .unwrap();
        let reparsed = FactorSpec::parse_toml(&parameterized.to_toml()).unwrap();
        assert_eq!(reparsed, parameterized);
    }
}

#[cfg(test)]
mod complexity_tests {
    use super::*;

    #[test]
    fn measures_step_trees_once_and_counts_effective_params() {
        let mut spec = FactorSpec::parse_toml(
            "[params]\nw = 3\nunused = 1.0\n[steps]\nprev = 'ts_delay(close, w)'\noutput = '-(prev - open)'",
        )
        .unwrap();
        assert_eq!(
            measure_complexity(&spec),
            AstComplexity {
                nodes: 7,
                depth: 3,
                params: 2
            }
        );
        spec.effective_params.pop();
        assert_eq!(measure_complexity(&spec).params, 1);
    }

    #[test]
    fn depth_uses_the_deepest_step_and_does_not_expand_references() {
        let mut spec =
            FactorSpec::parse_toml("[steps]\nraw = '+abs(ts_delta(close, 2))'\noutput = 'raw'")
                .unwrap();
        assert_eq!(
            measure_complexity(&spec),
            AstComplexity {
                nodes: 6,
                depth: 4,
                params: 0
            }
        );
        spec.steps.remove(0);
        assert_eq!(
            measure_complexity(&spec),
            AstComplexity {
                nodes: 1,
                depth: 1,
                params: 0
            }
        );
        spec.steps.clear();
        assert_eq!(
            measure_complexity(&spec),
            AstComplexity {
                nodes: 0,
                depth: 0,
                params: 0
            }
        );
    }
}
