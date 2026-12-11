use std::fmt::Write;

use qsuite_factor::{BuiltinField, Op, dsl_typing_rules};

use crate::{
    AnonymizedLibrary, Gate0Config, LlmConfig, SanitizedAvoidEntry, SanitizedFeedback,
    firewall::allowed_fields,
};

pub struct PromptBundle {
    pub system: String,
    pub user: String,
}

pub fn build_system_prompt(cfg: &LlmConfig, gate0: &Gate0Config) -> String {
    let fields = allowed_fields(cfg.exclude_market_specific_fields)
        .map(|field| {
            let ty = field.expr_type();
            format!(
                "{}: {}<{}>",
                field.as_str(),
                ty.shape.as_str(),
                ty.value_type.as_str()
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let ops = Op::ALL
        .iter()
        .filter(|&&op| op != Op::Pos)
        .map(|op| format!("{}/{}: {}", op.func_name(), op.arity(), op.type_rule()))
        .collect::<Vec<_>>()
        .join("\n");
    let rules = dsl_typing_rules().join("\n");
    format!(
        r#"Propose cross-sectional daily equity ranking factors for blind testing. Use only the allowed fields and DSL operations. Return a numeric value per equity for each session, with higher values indicating higher rank.

Allowed fields: {fields}
Allowed functions (name/arity):
{ops}

Typing rules:
T and U denote numeric value types. S, S1, and S2 denote Series or Panel, with Panel larger than Series.
{rules}

Complexity limits: max_ast_nodes = {}, max_ast_depth = {}, max_params = {}.

Use an optional [params] table for numeric constants and a [steps] table for ordered expression strings. Each step can reference fields, parameters, and earlier steps. The final step must be named output.

```toml
[params]
lookback = 5

[steps]
momentum = "ts_ret(close, lookback)"
output = "cs_rank(momentum)"
```

Return only a JSON object in this exact shape, without extra keys or Markdown:
{{"candidates": [{{"hypothesis": "...", "expr_toml": "...", "parent_refs": ["F001"]}}]}}
Give a brief hypothesis and the complete TOML string for each candidate. Use only supplied aliases in parent_refs, or an empty array if no library factor was used."#,
        gate0.max_ast_nodes, gate0.max_ast_depth, gate0.max_params,
    )
}

pub fn build_exploration_hint(cfg: &LlmConfig, seed: u64) -> Option<String> {
    use BuiltinField::*;

    let angles: [(&str, &[BuiltinField]); 6] = [
        (
            "Explore volume and liquidity dynamics",
            &[AdjVolume, Amount, AdjVwap],
        ),
        (
            "Compare intraday range structure with overnight gaps",
            &[AdjHigh, AdjLow, AdjOpen, PreClose],
        ),
        (
            "Explore relative performance and benchmark-adjusted signals",
            &[AdjClose, BenchClose, Amount, BenchAmount],
        ),
        (
            "Explore higher moments and upside/downside asymmetry",
            &[AdjClose, AdjVolume],
        ),
        (
            "Combine cross-sectional ranks with neutralized signals",
            &[Cap, CircCap, Amount],
        ),
        (
            "Compare decay and turning points across horizons",
            &[AdjClose, AdjVolume, AdjVwap],
        ),
    ];
    let (angle, candidates) = angles[(seed as usize) % angles.len()];
    let fields: Vec<_> = candidates
        .iter()
        .filter(|&&field| {
            allowed_fields(cfg.exclude_market_specific_fields).any(|allowed| allowed == field)
        })
        .map(|field| field.as_str())
        .collect();
    (!fields.is_empty()).then(|| format!("{angle} using {}.", fields.join(", ")))
}

pub fn build_user_prompt(
    batch_size: usize,
    library: &AnonymizedLibrary,
    feedback_window: &[SanitizedFeedback],
) -> String {
    build_user_prompt_with_context(batch_size, library, feedback_window, &[], None)
}

pub fn build_user_prompt_with_context(
    batch_size: usize,
    library: &AnonymizedLibrary,
    feedback_window: &[SanitizedFeedback],
    avoid_list: &[SanitizedAvoidEntry],
    exploration_hint: Option<&str>,
) -> String {
    let entries_json =
        serde_json::to_string_pretty(library.entries()).expect("serializable library");
    let mut prompt = format!(
        "Propose {batch_size} diverse, novel candidate factors. Aim for signals orthogonal to the library and to each other."
    );
    if let Some(hint) = exploration_hint {
        write!(prompt, "\nExploration focus for this wave: {hint}").expect("write to String");
    }
    write!(
        prompt,
        "\n\nAnonymized factor library (alias and expr_toml):\n{entries_json}"
    )
    .expect("write to String");
    if !avoid_list.is_empty() {
        let avoid_json = serde_json::to_string_pretty(avoid_list).expect("serializable avoid list");
        write!(
            prompt,
            "\n\nPreviously rejected or frequently duplicated expressions (do NOT repeat these or trivial parameter tweaks):\n{avoid_json}"
        )
        .expect("write to String");
    }
    if !feedback_window.is_empty() {
        let feedback_json =
            serde_json::to_string_pretty(feedback_window).expect("serializable feedback");
        write!(prompt, "\n\nRecent feedback (JSON):\n{feedback_json}").expect("write to String");
    }
    prompt
}

pub fn build_repair_prompt(broken_expr_toml: &str, error_message: &str) -> String {
    let input = serde_json::json!({"expr_toml": broken_expr_toml, "error": error_message});
    format!(
        "Repair the single syntax or type error in this factor TOML. Preserve the intended calculation. Return only {{\"expr_toml\": \"...\"}}.\n{input}"
    )
}
