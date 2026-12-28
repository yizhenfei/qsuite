use super::*;
use serde_json::{Value, json};

fn rules(filters: Value) -> FactorSetFilterSpec {
    let mut value = json!({
        "rolling":{"step_bars":10,"window_bars":40,"eval_horizon":5},
        "include_ids":[5,2,9],"max_factors":10
    });
    value
        .as_object_mut()
        .unwrap()
        .extend(filters.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}

#[test]
fn mandatory_columns_use_first_occurrence_and_never_sort_by_id() {
    let direct = rules(json!({}));
    let repeated = rules(json!({"include_ids":[5,2,5,9,2]}));
    assert_eq!(
        effective_rule(&direct).unwrap(),
        effective_rule(&repeated).unwrap()
    );
    assert_eq!(repeated.include_ids, vec![5, 2, 5, 9, 2]);
    assert_ne!(
        effective_rule(&direct).unwrap(),
        effective_rule(&rules(json!({"include_ids":[2,5,9]}))).unwrap()
    );
}

#[test]
fn effective_source_filter_quota_and_inactive_hysteresis_share_a_key() {
    let canonical = |o| effective_rule(&rules(o)).unwrap();
    let base = canonical(json!({}));
    for equivalent in [
        json!({"sources":["gp","llm","manual","gp"]}),
        json!({"round_trip_cost_bps":999}),
        json!({"field_group_quotas":{"intraday":{"min":0,"max":10}}}),
        json!({"rolling":{"step_bars":10,"window_bars":40,"eval_horizon":5,"max_replacements":10}}),
    ] {
        assert_eq!(canonical(equivalent), base);
    }
    assert_eq!(
        canonical(json!({"sources":["llm","gp"]})),
        canonical(json!({"exclude_sources":["manual"]}))
    );
    assert_eq!(
        canonical(json!({"field_group_quotas":{"intraday":{"min":2,"max":5}}})),
        canonical(json!({"field_group_quotas":{"intraday":{"min_ratio":0.2,"max_ratio":0.5}}}))
    );
    for different in [
        json!({"max_discovery_end_date":"2024-12-10"}),
        json!({"exclude_sources":["llm"]}),
        json!({"field_group_quotas":{"intraday":{"min":1}}}),
        json!({"rolling":{"step_bars":10,"window_bars":40,"eval_horizon":5,"max_replacements":9}}),
    ] {
        assert_ne!(canonical(different), base);
    }
    for mut active in [
        json!({"min_net_top5_excess_5d":0.2}),
        json!({"sort_by":"custom_net_head_excess"}),
        json!({"rolling":{"step_bars":10,"window_bars":40,"eval_horizon":5,"max_replacements":2}}),
    ] {
        let before = canonical(active.clone());
        active["round_trip_cost_bps"] = json!(15);
        assert_ne!(canonical(active), before);
    }
}

#[test]
fn missing_rule_is_not_fixed_and_empty_source_selection_is_not_unrestricted() {
    let none = effective_rule(&rules(json!({"exclude_sources":["gp","llm","manual"]}))).unwrap();
    assert_ne!(none, effective_rule(&rules(json!({}))).unwrap());
    assert_eq!(
        none,
        effective_rule(&rules(json!({"sources":["gp"],"exclude_sources":["gp"]}))).unwrap()
    );
    let absent = effective_rule(&rules(json!({"rolling":null}))).unwrap_err();
    assert!(absent.to_string().contains("续滚选列规则"));
}
