use std::fmt::Write;

use qsuite_factor::{Op, dsl_typing_rules};

use crate::{
    ComplexityGateConfig, LibraryCoverageStats, LlmConfig, RoundFeedbackItem, SanitizedAvoidEntry,
    firewall::allowed_fields,
};

pub fn build_system_prompt(cfg: &LlmConfig, complexity_gate: &ComplexityGateConfig) -> String {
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

Use an optional [params] table for numeric constants and a [steps] table for ordered expression strings. Quote every [steps] expression with single quotes ('...') so no JSON escaping is needed, and do not name any step or parameter after an allowed field. Each step can reference fields, parameters, and earlier steps. The final step must be named output.

```toml
[params]
lookback = 5

[steps]
momentum = 'ts_ret(close, lookback)'
output = 'cs_rank(momentum)'
```

Return only a JSON object in this exact shape, without extra keys or Markdown:
{{"candidates": [{{"name": "short_snake_case_name", "hypothesis": "...", "expr_toml": "..."}}]}}
Give each candidate a descriptive name matching ^[a-z][a-z0-9_]*$, a brief hypothesis, and the complete TOML string.

Each round feedback item has a zero-based candidate_index (and candidate name, when provided) into the preceding candidates array and an outcome described by kind and, when present, details.
- accepted means the factor entered the library.
- quality_failed gives coverage (how much of the universe had a factor value), stability (how consistently the factor produced positive results across periods), and failed_checks (the quality checks it failed).
- too_correlated gives conflict_expr_preview (a truncated expression for the conflicting library factor) and correlation (the absolute rank correlation with that factor).
- exact_duplicate gives previous_status (the status of the stored factor with the same expression).
- too_complex gives reasons (the complexity limits exceeded).
- syntax_or_type_error gives error (the syntax or type diagnostic). If the idea is worth keeping, you may fix it and resubmit it in the next round. You may also move on to a new idea.
Coverage, stability, and correlation are reported as low, medium, or high.

How to use round feedback:
- Refine selectively: if a quality_failed candidate failed only 1-2 fixable checks (e.g., HighTurnover or WeakStability) with decent coverage, you may structurally improve it (e.g., smoothing, longer horizon, neutralization) instead of repeating it. Abandon directions that fail multiple core signal checks (e.g., WeakRankIc + WeakIr + WeakFitness).
- Move away from crowded space: treat too_correlated (inspect conflict_expr_preview) and exact_duplicate as saturated regions; pivot to underused fields, operators, or distinct economic mechanisms.
- Do not tweak accepted factors: avoid trivial parameter tweaks of accepted factors; expand into orthogonal directions instead.
- Fix syntax_or_type_error or too_complex only if the underlying idea is genuinely promising; otherwise move on."#,
        complexity_gate.max_ast_nodes, complexity_gate.max_ast_depth, complexity_gate.max_params,
    )
}

pub fn build_opening_user_prompt(
    batch_size: usize,
    extra_prompt: Option<&str>,
    coverage: &LibraryCoverageStats,
    avoid_list: &[SanitizedAvoidEntry],
) -> String {
    let mut prompt = format!(
        "Propose {batch_size} diverse, novel candidate factors. Aim for signals orthogonal to the existing library and to each other."
    );
    if let Some(guidance) = extra_prompt.map(str::trim).filter(|text| !text.is_empty()) {
        write!(prompt, "\n\nTask guidance:\n{guidance}").expect("write to String");
    }
    let coverage_json = serde_json::to_string_pretty(coverage).expect("serializable coverage");
    write!(
        prompt,
        "\n\nLibrary coverage stats (accepted_count and number of accepted factors using each allowed field / operator):\n{coverage_json}"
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
    prompt
}

pub fn build_followup_user_prompt(
    round_no: usize,
    batch_size: usize,
    results: &[RoundFeedbackItem],
) -> String {
    let results_json = if results.is_empty() {
        "[]".to_owned()
    } else {
        let lines: Vec<_> = results
            .iter()
            .map(|item| serde_json::to_string(item).expect("serializable round result"))
            .collect();
        format!("[\n{}\n]", lines.join(",\n"))
    };
    format!(
        "Round {round_no} evaluation results:\n{results_json}\n\nUse the Round {round_no} results above to guide your next batch: refine only the few promising near-misses or fixable errors, drop saturated or weak directions, and propose {batch_size} diverse, novel candidate factors orthogonal to the library and to each other."
    )
}
