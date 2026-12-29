use std::fmt::Write;

use qsuite_core::{BarInterval, MarketDomain};
use qsuite_factor::{FieldGroup, dsl_typing_rules};

use crate::{
    ComplexityGateConfig, LibraryCoverageStats, LlmConfig, RoundFeedbackItem, SanitizedAvoidEntry,
    SanitizedCrowdedEntry, StyleGateConfig, WindowProbeConfig,
    firewall::{
        allowed_fields_for_market_filtered, allowed_ops_for_market_filtered,
        parse_excluded_field_groups,
    },
    is_etf_universe,
};

pub fn canonical_field_groups() -> Vec<&'static str> {
    FieldGroup::ALL
        .iter()
        .copied()
        .map(FieldGroup::as_str)
        .collect()
}

pub fn normalize_field_groups(field_name: &str, groups: &[String]) -> Result<Vec<String>, String> {
    let mut normalized = Vec::with_capacity(groups.len());
    for raw in groups {
        let name = raw.trim();
        if name.is_empty() {
            return Err(format!("{field_name} cannot contain blank entries"));
        }
        let parsed = name.parse::<FieldGroup>().map_err(|_| {
            format!(
                "unknown field group '{name}'; expected one of: {}",
                canonical_field_groups().join(", ")
            )
        })?;
        let canonical = parsed.as_str();
        if !normalized
            .iter()
            .any(|existing: &String| existing == canonical)
        {
            normalized.push(canonical.to_owned());
        }
    }
    Ok(normalized)
}

pub fn normalize_preferred_field_groups(groups: &[String]) -> Result<Vec<String>, String> {
    normalize_field_groups("preferred_field_groups", groups)
}

pub fn normalize_excluded_field_groups(groups: &[String]) -> Result<Vec<String>, String> {
    normalize_field_groups("excluded_field_groups", groups)
}

pub struct TargetedResearchBrief<'a> {
    pub market: MarketDomain,
    pub topic: &'a str,
    pub preferred_field_groups: &'a [String],
    pub excluded_field_groups: &'a [String],
    pub guidance_notes: Option<&'a str>,
    pub max_two_sided_turnover: Option<f64>,
    pub max_ast_nodes: Option<usize>,
    pub max_ast_depth: Option<usize>,
    pub auto_flip_sign: Option<bool>,
    pub style_gate: StyleGateConfig,
}

pub fn format_targeted_research_brief(
    topic: &str,
    preferred_field_groups: &[String],
    guidance_notes: Option<&str>,
    max_two_sided_turnover: Option<f64>,
    max_ast_nodes: Option<usize>,
    max_ast_depth: Option<usize>,
) -> String {
    format_targeted_research_brief_for_market(
        MarketDomain::CnA,
        topic,
        preferred_field_groups,
        guidance_notes,
        max_two_sided_turnover,
        max_ast_nodes,
        max_ast_depth,
    )
}

pub fn format_targeted_research_brief_for_market(
    market: MarketDomain,
    topic: &str,
    preferred_field_groups: &[String],
    guidance_notes: Option<&str>,
    max_two_sided_turnover: Option<f64>,
    max_ast_nodes: Option<usize>,
    max_ast_depth: Option<usize>,
) -> String {
    format_targeted_research_brief_full(&TargetedResearchBrief {
        market,
        topic,
        preferred_field_groups,
        excluded_field_groups: &[],
        guidance_notes,
        max_two_sided_turnover,
        max_ast_nodes,
        max_ast_depth,
        auto_flip_sign: None,
        style_gate: StyleGateConfig::default(),
    })
}

fn format_exact_f64(value: f64) -> String {
    let normalized = if value == 0.0 { 0.0 } else { value };
    format!("{normalized}")
}

pub(crate) fn style_constraints(style: &StyleGateConfig) -> String {
    let mut limits = Vec::new();
    for (metric, min, max, max_abs) in [
        (
            "corr_vol",
            style.min_corr_vol,
            style.max_corr_vol,
            style.max_abs_corr_vol,
        ),
        (
            "corr_size",
            style.min_corr_size,
            style.max_corr_size,
            style.max_abs_corr_size,
        ),
    ] {
        if let Some(v) = min {
            limits.push(format!("{metric} >= {}", format_exact_f64(v)));
        }
        if let Some(v) = max {
            limits.push(format!("{metric} <= {}", format_exact_f64(v)));
        }
        if let Some(v) = max_abs {
            limits.push(format!("|{metric}| <= {}", format_exact_f64(v)));
        }
    }
    limits.join(", ")
}

fn format_baseline_clause(
    market: MarketDomain,
    excluded: &std::collections::HashSet<FieldGroup>,
) -> String {
    match market {
        MarketDomain::CnA => {
            let mut parts = Vec::new();
            if !excluded.contains(&FieldGroup::Ohlcv) {
                parts.push("price/volume");
            }
            if !excluded.contains(&FieldGroup::CapValuation) {
                parts.push("cap");
            }
            if !excluded.contains(&FieldGroup::Industry) {
                parts.push("industry");
            }
            if parts.is_empty() {
                "other allowed non-excluded fields".to_owned()
            } else {
                format!("baseline {} fields", parts.join("/"))
            }
        }
        MarketDomain::Crypto => {
            let has_ohlcv = !excluded.contains(&FieldGroup::Ohlcv);
            let has_perp = !excluded.contains(&FieldGroup::CryptoPerp);
            let has_orderflow = !excluded.contains(&FieldGroup::CryptoOrderflow);
            if has_ohlcv && has_perp && has_orderflow {
                "baseline OHLCV, funding_rate, and perpetual/orderflow fields".to_owned()
            } else {
                let mut parts = Vec::new();
                if has_ohlcv {
                    parts.push("OHLCV");
                }
                if has_perp {
                    parts.push("funding_rate/perpetual");
                }
                if has_orderflow {
                    parts.push("orderflow");
                }
                if parts.is_empty() {
                    "other allowed non-excluded fields".to_owned()
                } else {
                    format!("baseline {} fields", parts.join(", "))
                }
            }
        }
    }
}

pub fn format_targeted_research_brief_full(input: &TargetedResearchBrief<'_>) -> String {
    let excluded = parse_excluded_field_groups(input.excluded_field_groups);
    let mut brief = format!("Targeted Research Brief\n- Topic: {}", input.topic.trim());
    if !input.preferred_field_groups.is_empty() {
        let baseline = format_baseline_clause(input.market, &excluded);
        write!(
            brief,
            "\n- Preferred field groups (soft preference; combining with {baseline} is allowed): {}",
            input.preferred_field_groups.join(", ")
        )
        .expect("write to String");
    }
    if !input.excluded_field_groups.is_empty() {
        write!(
            brief,
            "\n- Excluded field groups (hard ban; any candidate referencing these groups will be rejected): {}",
            input.excluded_field_groups.join(", ")
        )
        .expect("write to String");
    }
    if let Some(notes) = input
        .guidance_notes
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        write!(brief, "\n- Additional guidance: {notes}").expect("write to String");
    }
    let mut constraints = Vec::new();
    if let Some(turnover) = input.max_two_sided_turnover {
        constraints.push(format!("two-sided turnover <= {turnover:.3}"));
    }
    if let Some(nodes) = input.max_ast_nodes {
        constraints.push(format!("AST nodes <= {nodes}"));
    }
    if let Some(depth) = input.max_ast_depth {
        constraints.push(format!("AST depth <= {depth}"));
    }
    if input.auto_flip_sign == Some(false) {
        constraints
            .push("auto_flip_sign = false (positive direction required; no auto-negation)".into());
    }
    if !input.style_gate.is_empty() {
        constraints.push(style_constraints(&input.style_gate));
    }
    if !constraints.is_empty() {
        write!(brief, "\n- Constraint targets: {}", constraints.join(", "))
            .expect("write to String");
    }
    brief
}

pub fn build_system_prompt_for_market(
    cfg: &LlmConfig,
    complexity_gate: &ComplexityGateConfig,
    window_probe: &WindowProbeConfig,
    market: MarketDomain,
    universe: &str,
    bar_interval: Option<BarInterval>,
) -> String {
    build_system_prompt_for_market_with_auto_flip(
        cfg,
        complexity_gate,
        window_probe,
        market,
        universe,
        bar_interval,
        true,
    )
}

pub fn build_system_prompt_for_market_with_auto_flip(
    cfg: &LlmConfig,
    complexity_gate: &ComplexityGateConfig,
    window_probe: &WindowProbeConfig,
    market: MarketDomain,
    universe: &str,
    bar_interval: Option<BarInterval>,
    auto_flip_sign: bool,
) -> String {
    match market {
        MarketDomain::CnA => build_system_prompt_with_auto_flip(
            cfg,
            complexity_gate,
            window_probe,
            universe,
            auto_flip_sign,
        ),
        MarketDomain::Crypto => build_crypto_system_prompt(
            cfg,
            complexity_gate,
            universe,
            bar_interval.unwrap_or(BarInterval::H1),
            auto_flip_sign,
        ),
    }
}

fn build_crypto_system_prompt(
    cfg: &LlmConfig,
    complexity_gate: &ComplexityGateConfig,
    universe: &str,
    interval: BarInterval,
    auto_flip_sign: bool,
) -> String {
    let excluded = parse_excluded_field_groups(&cfg.exclude_field_groups);
    let fields =
        allowed_fields_for_market_filtered(MarketDomain::Crypto, false, false, excluded.clone())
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
    let ops = allowed_ops_for_market_filtered(MarketDomain::Crypto, excluded.clone())
        .map(|op| format!("{}/{}: {}", op.func_name(), op.arity(), op.type_rule()))
        .collect::<Vec<_>>()
        .join("\n");
    let bars_per_day = (86_400_000_i64 / interval.millis()).max(1);
    let bars_per_week = bars_per_day * 7;
    let bars_per_month = bars_per_day * 30;
    let sign_rule = if auto_flip_sign {
        ""
    } else {
        "\n- Automatic sign flipping is DISABLED (auto_flip_sign = false): submit factors in the intended positive signal direction directly."
    };
    let sentiment_rule = if excluded.contains(&FieldGroup::CryptoSentiment) {
        ""
    } else {
        "\n- Late-start sentiment/OI fields (open_interest, top_ls_*, global_ls_acc_ratio, taker_ls_vol_ratio) are NaN prior to 2021-12-01; missing bars remain flat (0.0) over the full study window. You may combine them with fill_nan or where regimes."
    };
    let example_block = if !excluded.contains(&FieldGroup::Ohlcv)
        && !excluded.contains(&FieldGroup::CryptoPerp)
    {
        format!(
            "\n\n```toml\n[params]\nfast = {bars_per_day}\nslow = {bars_per_week}\n\n[steps]\ntrend = 'safe_div(sub(ts_mean(close, fast), ts_mean(close, slow)), ts_std(close, slow))'\ncrowd = 'fill_nan(funding_rate, 0)'\noutput = 'sub(trend, mul(crowd, 100.0))'\n```"
        )
    } else if !excluded.contains(&FieldGroup::Ohlcv) {
        format!(
            "\n\n```toml\n[params]\nfast = {bars_per_day}\nslow = {bars_per_week}\n\n[steps]\ntrend = 'safe_div(sub(ts_mean(close, fast), ts_mean(close, slow)), ts_std(close, slow))'\noutput = 'trend'\n```"
        )
    } else if !excluded.contains(&FieldGroup::CryptoPerp) {
        format!(
            "\n\n```toml\n[params]\nfast = {bars_per_day}\nslow = {bars_per_week}\n\n[steps]\ncrowd = 'fill_nan(funding_rate, 0)'\noutput = 'sub(ts_mean(crowd, fast), ts_mean(crowd, slow))'\n```"
        )
    } else if !excluded.contains(&FieldGroup::CryptoOrderflow) {
        format!(
            "\n\n```toml\n[params]\nfast = {bars_per_day}\nslow = {bars_per_week}\n\n[steps]\nimbalance = 'sub(ts_mean(taker_buy_ratio, fast), ts_mean(taker_buy_ratio, slow))'\noutput = 'imbalance'\n```"
        )
    } else if !excluded.contains(&FieldGroup::CryptoSentiment) {
        format!(
            "\n\n```toml\n[params]\nfast = {bars_per_day}\nslow = {bars_per_week}\n\n[steps]\noi = 'fill_nan(open_interest, 0)'\noutput = 'safe_div(sub(ts_mean(oi, fast), ts_mean(oi, slow)), ts_std(oi, slow))'\n```"
        )
    } else {
        String::new()
    };
    format!(
        r#"Propose crypto CTA / time-series alpha factors for blind testing on {universe} ({interval}). Use only the allowed fields and time-series DSL operations. Return a numeric signal per bar where higher values map causally (via rolling MAD-winsorized z-score, delay=1 bar) to larger long exposure and lower values to smaller or short exposure.

Allowed fields: {fields}
Allowed functions (name/arity):
{ops}

Physical bar scale for {interval}:
- 1 day = {bars_per_day} bars
- 7 days = {bars_per_week} bars
- 30 days = {bars_per_month} bars
- Rolling window bounds: integer literal or [params] in 1..=2880 (2..=2880 for ts_regbeta_if).

Typing & data rules:
- Time-series mode only: cross-sectional operators and equity-only fields are statically rejected.
- add/sub require identical numeric ValueType; safe_div handles zero denominators safely as NaN.
- Deriving ratios/oscillators: convert Price/Volume/Amount inputs via safe_div(T, T) or to_raw_number(x) before sign/log1p/sqrt/power.{sentiment_rule}
- Objective: maximize fee- and funding-adjusted net Sharpe, profit factor, net bps per turnover, and cross-regime positive subperiod stability while avoiding excessive churn and correlated duplicates.{sign_rule}

Complexity limits: max_ast_nodes = {}, max_ast_depth = {}, max_params = {}.

Use an optional [params] table and ordered [steps] table ending with output (Panel<numeric>). Quote expressions with single quotes ('...').{example_block}

Return only a JSON object in this exact shape, without extra keys or Markdown:
{{"candidates": [{{"name": "short_snake_case_name", "hypothesis": "...", "expr_toml": "..."}}]}}
Give each candidate a descriptive name matching ^[a-z][a-z0-9_]*$, a brief hypothesis, and the complete TOML string."#,
        complexity_gate.max_ast_nodes, complexity_gate.max_ast_depth, complexity_gate.max_params,
    )
}

pub fn build_system_prompt(
    cfg: &LlmConfig,
    complexity_gate: &ComplexityGateConfig,
    window_probe: &WindowProbeConfig,
    universe: &str,
) -> String {
    build_system_prompt_with_auto_flip(cfg, complexity_gate, window_probe, universe, true)
}

pub fn build_system_prompt_with_auto_flip(
    cfg: &LlmConfig,
    complexity_gate: &ComplexityGateConfig,
    window_probe: &WindowProbeConfig,
    universe: &str,
    auto_flip_sign: bool,
) -> String {
    let etf = is_etf_universe(universe);
    let excluded = parse_excluded_field_groups(&cfg.exclude_field_groups);
    let data_pitfalls = if etf {
        "Data distribution & numerical pitfalls:\n\
- Monotonicity traps (poor_monotonicity): multiplying two signed quantities (mul(a, b)) maps two negative values to a positive product, mixing bottom-tail and top-tail securities in the same quantile; dividing a signed numerator by a near-zero positive denominator (such as low volatility) blows small negative values out to extreme negative outliers and scrambles quantile ordering; adding raw features with mismatched magnitudes lets the larger-scale leg dominate."
            .to_owned()
    } else {
        let mut bullets = Vec::new();
        let has_flow = !excluded.contains(&FieldGroup::FlowMargin);
        let has_event = !excluded.contains(&FieldGroup::Event);
        if has_flow || has_event {
            let subject = match (has_flow, has_event) {
                (true, true) => "margin/short fields (margin_*, short_*) and event fields (evt_*)",
                (true, false) => "margin/short fields (margin_*, short_*)",
                (false, true) => "event fields (evt_*)",
                (false, false) => unreachable!(),
            };
            bullets.push(format!(
                "- Sparse cross-sections: {subject} are NaN on ~45%-60% of the equity universe (non-eligible or no recent event), failing low_coverage unless missing stocks receive a finite value via fill_nan. However, if a constant (such as 0) is filled before rolling variance/correlation or division (ts_std, ts_corr, or a denominator), every constant-filled stock evaluates to zero variance or 0/0 -> NaN, causing low_coverage again."
            ));
        }
        let has_fin = !excluded.contains(&FieldGroup::Fundamental);
        let has_cap = !excluded.contains(&FieldGroup::CapValuation);
        if has_fin || has_cap {
            let subject = match (has_fin, has_cap) {
                (true, true) => {
                    "financial statement fields (fin_*) and trailing dividend yield (dv_ttm)"
                }
                (true, false) => "financial statement fields (fin_*)",
                (false, true) => "trailing dividend yield (dv_ttm)",
                (false, false) => unreachable!(),
            };
            bullets.push(format!(
                "- Periodic step-functions: {subject} update only on periodic filings and remain constant for ~63 trading days at a time; over short daily windows (<= 60 days), ts_delta and ts_std evaluate to 0 across most stocks (turning z-score divisions into 0/0 -> NaN)."
            ));
        }
        bullets.push(
            "- Monotonicity traps (poor_monotonicity): multiplying two signed quantities (mul(a, b)) maps two negative values to a positive product, mixing bottom-tail and top-tail stocks in the same quantile; dividing a signed numerator by a near-zero positive denominator (such as low volatility) blows small negative values out to extreme negative outliers and scrambles quantile ordering; adding raw features with mismatched magnitudes lets the larger-scale leg dominate."
                .to_owned(),
        );
        format!(
            "Data distribution & numerical pitfalls:\n{}",
            bullets.join("\n")
        )
    };
    let allowed_field_list: Vec<_> = allowed_fields_for_market_filtered(
        MarketDomain::CnA,
        cfg.exclude_market_specific_fields,
        etf,
        excluded.clone(),
    )
    .collect();
    let fields = allowed_field_list
        .iter()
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
    let ops = allowed_ops_for_market_filtered(MarketDomain::CnA, excluded.clone())
        .map(|op| format!("{}/{}: {}", op.func_name(), op.arity(), op.type_rule()))
        .collect::<Vec<_>>()
        .join("\n");
    let exclude_industry = excluded.contains(&FieldGroup::Industry);
    let exclude_ohlcv = excluded.contains(&FieldGroup::Ohlcv);
    let rules = dsl_typing_rules()
        .iter()
        .filter_map(|&rule| {
            if exclude_ohlcv && rule.contains("AdjPrice (open/high/low/close/vwap)") {
                return None;
            }
            if exclude_industry && rule.contains("cs_ind_neutralize_*") {
                return Some(rule.replace("cs_ind_neutralize_*, ", ""));
            }
            Some(rule.to_owned())
        })
        .collect::<Vec<_>>()
        .join("\n");
    let cna_example = if !exclude_ohlcv {
        "\n\n```toml\n[params]\nlookback = 5\n\n[steps]\nmomentum = 'ts_ret(close, lookback)'\noutput = 'cs_rank(momentum)'\n```"
            .to_owned()
    } else if let Some(sample_field) = allowed_field_list.iter().find(|f| {
        let ty = f.expr_type();
        ty.shape == qsuite_factor::Shape::Panel && ty.value_type != qsuite_factor::ValueType::Bool
    }) {
        format!(
            "\n\n```toml\n[params]\nlookback = 5\n\n[steps]\nsignal = 'ts_delta({}, lookback)'\noutput = 'cs_rank(signal)'\n```",
            sample_field.as_str()
        )
    } else {
        String::new()
    };
    let sign_line = if auto_flip_sign {
        "- The evaluator automatically tests both positive and negated factor signs."
    } else {
        "- Automatic sign flipping is DISABLED (auto_flip_sign = false): negative-IC candidates are NOT auto-negated. Submit factors in the intended positive ranking direction directly."
    };
    let auto_mechanics = if window_probe.enabled && !window_probe.grid.is_empty() {
        let windows = window_probe
            .grid
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        let dup_note = if auto_flip_sign {
            "do NOT waste slots submitting sign-flipped copies or pure horizon-only tweaks of a single-window formula"
        } else {
            "do NOT waste slots submitting pure horizon-only tweaks of a single-window formula"
        };
        format!(
            "Automatic evaluation mechanics:\n\
{sign_line}\n\
- When a factor has a single integer lookback parameter defined in [params] (not hardcoded in [steps]), the evaluator automatically probes multiple horizons ([{windows}]) if needed.\n\
- Always define a single-window lookback in [params] rather than hardcoding it in [steps], and {dup_note} within the same batch or in later rounds. Multi-window formulas (2+ distinct window parameters) are not auto-probed and may still be tuned explicitly."
        )
    } else if auto_flip_sign {
        "Automatic evaluation mechanics:\n\
- The evaluator automatically tests both positive and negated factor signs; do NOT waste slots submitting sign-flipped copies of the same formula."
            .to_owned()
    } else {
        format!("Automatic evaluation mechanics:\n{sign_line}")
    };
    let refine_examples = match (
        window_probe.enabled && !window_probe.grid.is_empty(),
        exclude_industry,
    ) {
        (true, false) => {
            "smoothing, neutralization, multi-window spread/ratio, or adjusting horizons only for multi-window formulas"
        }
        (true, true) => {
            "smoothing, cross-sectional scaling, multi-window spread/ratio, or adjusting horizons only for multi-window formulas"
        }
        (false, false) => "smoothing, longer horizon, neutralization",
        (false, true) => "smoothing, longer horizon, cross-sectional scaling",
    };
    format!(
        r#"Propose cross-sectional daily equity ranking factors for blind testing. Use only the allowed fields and DSL operations. Return a numeric value per equity for each session, with higher values indicating higher rank.

Allowed fields: {fields}
Allowed functions (name/arity):
{ops}

Typing rules:
T and U denote numeric value types. S, S1, and S2 denote Series or Panel, with Panel larger than Series.
{rules}
There is no ts_sum operator (ts_mean(x, d) computes the rolling window average); for sign, log1p, and sqrt on Amount or AdjVolume inputs, convert to dimensionless Number via to_raw_number(x) first.

Complexity limits: max_ast_nodes = {}, max_ast_depth = {}, max_params = {}.

Use an optional [params] table for numeric constants and a [steps] table for ordered expression strings. Quote every [steps] expression with single quotes ('...') so no JSON escaping is needed, and do not name any step or parameter after an allowed field. Each step can reference fields, parameters, and earlier steps. The final step must be named output.{cna_example}

{auto_mechanics}

{data_pitfalls}

Return only a JSON object in this exact shape, without extra keys or Markdown:
{{"candidates": [{{"name": "short_snake_case_name", "hypothesis": "...", "expr_toml": "..."}}]}}
Give each candidate a descriptive name matching ^[a-z][a-z0-9_]*$, a brief hypothesis, and the complete TOML string.

Each round feedback item has a zero-based candidate_index (and candidate name, when provided) into the preceding candidates array and an outcome described by kind and, when present, details.
- accepted means the factor entered the library.
- quality_failed gives coverage (how much of the universe had a factor value), stability (how consistently the factor produced positive results across periods), failed_checks (the quality checks it failed), and style_failures (optional style guardrail violations such as low_corr_vol or low_corr_size).
- too_correlated gives conflict_expr_preview (a truncated expression for the conflicting library factor) and correlation (the absolute rank correlation with that factor).
- exact_duplicate gives previous_status (the status of the stored factor with the same expression).
- too_complex gives reasons (the complexity limits exceeded).
- syntax_or_type_error gives error (the syntax or type diagnostic). If the idea is worth keeping, you may fix it and resubmit it in the next round. You may also move on to a new idea.
Coverage and stability are reported as low, medium, or high; too_correlated correlation is reported as moderate, high, or very_high.

How to use round feedback:
- Refine promising near-misses selectively: when quality_failed does NOT include weak_rank_ic in failed_checks (for example, failing only 1-2 checks such as low_portfolio_ir, low_fitness, low_turnover_margin, unstable_periods, or poor_monotonicity) with decent coverage, the core rank-predictive signal passed—diagnose the specific failure mode (e.g., daily rank churn/turnover drag or unhedged group exposure behind low_portfolio_ir / low_fitness / low_turnover_margin, or tail outliers and signed-product/ratio distortion behind poor_monotonicity) and address it structurally (e.g., {refine_examples}) instead of discarding the idea. Abandon directions that fail core signal checks together (e.g., weak_rank_ic + low_rank_ic_ir + low_fitness).
- Move away from crowded space: treat too_correlated (inspect conflict_expr_preview) and exact_duplicate as saturated regions; pivot to underused fields, operators, or distinct economic mechanisms.
- Do not tweak accepted factors: avoid trivial parameter tweaks of accepted factors; expand into orthogonal directions instead.
- Do not farm conditional templates via lag/mask enumeration: once a base signal (such as ts_regbeta_if(y, x, cond, w) or any conditional rolling operator) is accepted, do NOT generate clones by sweeping lag offsets (e.g., ts_delay(field, k) vs ts_delay(field, k+1) across k = 1, 2, ...), pairing complementary predicates (gt vs lt on the same condition), or swapping arbitrary noise masks that merely subsample the same underlying relationship to dilute pairwise correlation. Move on to genuinely distinct economic mechanisms and data combinations.
- Fix syntax_or_type_error or too_complex only if the underlying idea is genuinely promising; otherwise move on."#,
        complexity_gate.max_ast_nodes, complexity_gate.max_ast_depth, complexity_gate.max_params,
    )
}

pub fn build_opening_user_prompt(
    batch_size: usize,
    extra_prompt: Option<&str>,
    coverage: &LibraryCoverageStats,
    crowded_list: &[SanitizedCrowdedEntry],
    avoid_list: &[SanitizedAvoidEntry],
) -> String {
    build_opening_user_prompt_for_market(
        MarketDomain::CnA,
        batch_size,
        extra_prompt,
        coverage,
        crowded_list,
        avoid_list,
    )
}

pub fn build_opening_user_prompt_for_market(
    market: MarketDomain,
    batch_size: usize,
    extra_prompt: Option<&str>,
    coverage: &LibraryCoverageStats,
    crowded_list: &[SanitizedCrowdedEntry],
    avoid_list: &[SanitizedAvoidEntry],
) -> String {
    build_opening_user_prompt_for_market_with_exclusions(
        market,
        batch_size,
        extra_prompt,
        coverage,
        crowded_list,
        avoid_list,
        &[],
    )
}

pub fn build_opening_user_prompt_for_market_with_exclusions(
    market: MarketDomain,
    batch_size: usize,
    extra_prompt: Option<&str>,
    coverage: &LibraryCoverageStats,
    crowded_list: &[SanitizedCrowdedEntry],
    avoid_list: &[SanitizedAvoidEntry],
    excluded_field_groups: &[String],
) -> String {
    let excluded = parse_excluded_field_groups(excluded_field_groups);
    let mut prompt = match market {
        MarketDomain::CnA => {
            let trivial = if excluded.contains(&FieldGroup::Industry) {
                "single-field cross-sectional ranks"
            } else {
                "single-field cross-sectional ranks/neutralizations"
            };
            format!(
                "Propose {batch_size} diverse, novel candidate factors. Aim for signals orthogonal to the existing library and to each other. Avoid trivial {trivial} or textbook two-field bare ratios, which have already been exhaustively tested; build multi-step signals combining economic interactions, time-series dynamics, or conditional regimes."
            )
        }
        MarketDomain::Crypto => {
            let has_ohlcv = !excluded.contains(&FieldGroup::Ohlcv);
            let has_perp = !excluded.contains(&FieldGroup::CryptoPerp);
            let has_orderflow = !excluded.contains(&FieldGroup::CryptoOrderflow);
            let has_sentiment = !excluded.contains(&FieldGroup::CryptoSentiment);
            let mechanisms = if has_ohlcv && has_perp && has_orderflow {
                "price/volume structure, funding_rate, perpetual basis, orderflow, or volatility regimes"
                    .to_owned()
            } else {
                let mut parts = Vec::new();
                if has_ohlcv {
                    parts.push("price/volume structure");
                }
                if has_perp {
                    parts.push("funding_rate or perpetual basis");
                }
                if has_orderflow {
                    parts.push("orderflow");
                }
                if has_sentiment {
                    parts.push("sentiment/positioning");
                }
                if parts.is_empty() {
                    "allowed non-excluded fields and time-series dynamics".to_owned()
                } else {
                    parts.join(", ")
                }
            };
            format!(
                "Propose {batch_size} diverse, novel crypto CTA / time-series candidate factors. Aim for signals orthogonal to the existing library and to each other. Avoid trivial single-bar momentum or bare ratio templates; build multi-step time-series signals combining {mechanisms}."
            )
        }
    };
    if let Some(guidance) = extra_prompt.map(str::trim).filter(|text| !text.is_empty()) {
        write!(prompt, "\n\nTask guidance:\n{guidance}").expect("write to String");
    }
    let coverage_json = serde_json::to_string_pretty(coverage).expect("serializable coverage");
    write!(
        prompt,
        "\n\nLibrary coverage stats (accepted_count and number of accepted factors using each allowed field / operator):\n{coverage_json}"
    )
    .expect("write to String");
    if !crowded_list.is_empty() {
        let crowded_json = compact_list(crowded_list);
        write!(prompt,"\n\nMost crowded accepted factors (frequently blocking new candidates via correlation; steer clear of these signal mechanisms):\n{crowded_json}").expect("write to String");
    }
    if !avoid_list.is_empty() {
        let avoid_json = compact_list(avoid_list);
        write!(
            prompt,
            "\n\nPreviously rejected or frequently duplicated expressions (do NOT repeat these or trivial parameter tweaks):\n{avoid_json}"
        )
        .expect("write to String");
    }
    prompt
}

fn compact_list(items: &[impl serde::Serialize]) -> String {
    if items.is_empty() {
        "[]".to_owned()
    } else {
        let lines: Vec<_> = items
            .iter()
            .map(|item| serde_json::to_string(item).expect("serializable prompt item"))
            .collect();
        format!("[\n{}\n]", lines.join(",\n"))
    }
}

pub fn build_followup_user_prompt(
    round_no: usize,
    batch_size: usize,
    results: &[RoundFeedbackItem],
) -> String {
    let results_json = compact_list(results);
    format!(
        "Round {round_no} evaluation results:\n{results_json}\n\nUse the Round {round_no} results above to guide your next batch: refine only the few promising near-misses or fixable errors, drop saturated or weak directions, and propose {batch_size} diverse, novel candidate factors orthogonal to the library and to each other."
    )
}
