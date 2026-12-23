use chrono::{DateTime, Utc};
use qsuite_llm_client::{CompletionResponse, LlmError, LlmProvider, TokenUsage};
use qsuite_pricing::{
    ModelPriceSchedule, PriceRates, TimeWindow, Weekday, calculate_cost,
    default_deepseek_schedules, default_volcengine_schedules, diff_schedules,
    parse_pricing_with_known_models, scrape::strip_html, select_rates,
};
use rust_decimal::Decimal;
use serde_json::json;

fn utc(value: &str) -> DateTime<Utc> {
    value.parse().unwrap()
}

#[test]
fn deepseek_rates_respect_local_hours_weekends_and_holidays() {
    let schedules = default_deepseek_schedules();
    for schedule in &schedules {
        schedule.validate().unwrap();
        for (time, holiday, tier) in [
            ("2026-12-07T00:59:59Z", false, "off_peak"),
            ("2026-12-07T01:00:00Z", false, "peak"),
            ("2026-12-07T03:59:59Z", false, "peak"),
            ("2026-12-07T04:00:00Z", false, "off_peak"),
            ("2026-12-07T06:00:00Z", false, "peak"),
            ("2026-12-07T10:00:00Z", false, "off_peak"),
            ("2026-12-07T06:00:00Z", true, "off_peak"),
            ("2026-12-12T06:00:00Z", false, "off_peak"),
        ] {
            assert_eq!(select_rates(schedule, utc(time), holiday).0, tier, "{time}");
        }
    }
    let (_, peak) = select_rates(&schedules[1], utc("2026-12-07T01:00:00Z"), false);
    assert_eq!(peak.output_per_1m, Decimal::new(27, 0));
    assert_eq!(
        schedules[0].default_tier.input_cache_hit_per_1m,
        Decimal::new(2, 2)
    );
}

#[test]
fn overnight_window_uses_start_day_and_an_exclusive_end() {
    let mut schedule = default_deepseek_schedules().remove(0);
    let rule = &mut schedule.override_rules[0];
    rule.weekdays = vec![Weekday::Sun];
    rule.windows = vec![TimeWindow {
        start: "22:00".into(),
        end: "06:00".into(),
    }];
    schedule.validate().unwrap();
    for (time, tier) in [
        ("2026-12-06T13:59:59Z", "off_peak"),
        ("2026-12-06T14:00:00Z", "peak"),
        ("2026-12-06T21:59:59Z", "peak"),
        ("2026-12-06T22:00:00Z", "off_peak"),
        ("2026-12-07T18:00:00Z", "off_peak"),
    ] {
        assert_eq!(select_rates(&schedule, utc(time), false).0, tier);
    }
}

#[test]
fn exact_cost_accounts_for_hit_miss_and_output() {
    let rates = PriceRates {
        input_cache_hit_per_1m: Decimal::new(4, 2),
        input_cache_miss_per_1m: Decimal::new(2, 0),
        output_per_1m: Decimal::new(8, 0),
    };
    assert_eq!(calculate_cost(&rates, 11, 13, 17), Decimal::new(16244, 8));
    assert_eq!(calculate_cost(&rates, 0, 0, 0), Decimal::ZERO);
}

#[test]
fn validation_rejects_invalid_rates_offsets_and_overlapping_windows() {
    let schedule = default_deepseek_schedules().remove(0);
    let mut invalid = schedule.clone();
    invalid.timezone_offset_minutes = i32::MAX;
    assert!(invalid.validate().is_err());
    let mut invalid = schedule.clone();
    invalid.default_tier.output_per_1m = Decimal::NEGATIVE_ONE;
    assert!(invalid.validate().is_err());
    let mut invalid = schedule.clone();
    invalid.override_rules[0].windows[0].start = "9:00".into();
    assert!(invalid.validate().is_err());
    let mut invalid = schedule;
    invalid.override_rules[0].windows[1].start = "11:00".into();
    assert!(invalid.validate().is_err());
}

#[test]
fn canonical_diff_ignores_format_and_disjoint_rule_order_but_keeps_precedence() {
    let current = default_deepseek_schedules();
    let mut reordered = current.clone();
    reordered.reverse();
    let flash = &mut reordered[1];
    flash.override_rules[0].weekdays.reverse();
    flash.override_rules[0].windows.reverse();
    flash.default_tier.output_per_1m.rescale(8);
    assert!(diff_schedules(&current, &reordered).is_empty());
    reordered[1].default_tier.output_per_1m = Decimal::new(41, 1);
    let diffs = diff_schedules(&current, &reordered);
    assert_eq!(diffs.len(), 1);
    assert_eq!(
        (&*diffs[0].field, &*diffs[0].old_value, &*diffs[0].new_value),
        ("default_tier.output_per_1m", "4", "4.1")
    );

    let mut schedule = current[0].clone();
    let mut other = schedule.override_rules[0].clone();
    other.name = "night".into();
    other.windows[0] = TimeWindow {
        start: "22:00".into(),
        end: "06:00".into(),
    };
    other.windows.truncate(1);
    schedule.override_rules.push(other);
    let mut reversed = schedule.clone();
    reversed.override_rules.reverse();
    assert_eq!(schedule.canonicalize(), reversed.canonicalize());
    schedule.override_rules[1].windows = schedule.override_rules[0].windows.clone();
    let mut reversed = schedule.clone();
    reversed.override_rules.reverse();
    assert_ne!(schedule.canonicalize(), reversed.canonicalize());
}

struct MockProvider(String);

impl LlmProvider for MockProvider {
    fn complete(&self, system: &str, user: &str) -> Result<CompletionResponse, LlmError> {
        assert!(system.contains("exact decimal strings"));
        assert!(user.contains("https://pricing.example.test/"));
        assert!(user.contains("Flash | 0.02"));
        assert!(user.contains("deepseek-flash (DeepSeek Flash)"));
        Ok(CompletionResponse {
            content: self.0.clone(),
            reasoning_content: None,
            usage: TokenUsage::default(),
        })
    }
}

#[test]
fn html_preserves_table_rows_and_mock_llm_validates_fenced_json() {
    let text = strip_html(
        r#"<style>hidden</style><script>ignored()</script>
        <h1>Pricing &amp; plans</h1>
        <table><tr>
          <th>Model</th>
          <th>Hit</th>
        </tr><tr>
          <td><p>Flash</p></td>
          <td>0.02</td>
        </tr></table>"#,
    );
    assert_eq!(text, "Pricing & plans\nModel | Hit\nFlash | 0.02");
    assert!(strip_html(&"价".repeat(20_000)).len() <= 48 * 1024);
    let schedules = default_deepseek_schedules();
    let provider = MockProvider(format!("```json\n{}\n```", json!({"schedules": schedules})));
    let parse = |provider: &MockProvider| {
        parse_pricing_with_known_models(
            provider,
            &text,
            "https://pricing.example.test/",
            &["deepseek-flash (DeepSeek Flash)".into()],
        )
    };
    assert_eq!(parse(&provider).unwrap(), schedules);

    let mut invalid = serde_json::to_value(&schedules).unwrap();
    invalid[0]["default_tier"]["output_per_1m"] = json!("-4.00");
    assert!(parse(&MockProvider(invalid.to_string())).is_err());
    let repeated = json!({"schedules": [&schedules[0], &schedules[0]]});
    assert!(parse(&MockProvider(repeated.to_string())).is_err());

    let minimal = json!({"model":"flat","default_tier":{
        "input_cache_hit_per_1m":"0","input_cache_miss_per_1m":"0.1","output_per_1m":"0.2"
    }});
    let defaulted = serde_json::from_value::<ModelPriceSchedule>(minimal).unwrap();
    assert_eq!(
        (
            &*defaulted.currency,
            defaulted.timezone_offset_minutes,
            &*defaulted.default_tier_name
        ),
        ("CNY", 480, "off_peak")
    );
}

#[test]
fn volcengine_default_schedules_validate_and_calculate_exact_cost() {
    let schedules = default_volcengine_schedules();
    assert_eq!(
        schedules
            .iter()
            .map(|s| s.model.as_str())
            .collect::<Vec<_>>(),
        vec!["coze-2-2-turbo-261215", "doubao-seed-2-2-turbo-261215"]
    );
    for schedule in &schedules {
        schedule.validate().unwrap();
        assert_eq!(schedule.currency, "CNY");
        assert_eq!(schedule.timezone_offset_minutes, 480);
        assert_eq!(schedule.default_tier_name, "standard");
        assert!(schedule.override_rules.is_empty());
        assert_eq!(
            schedule.default_tier.input_cache_hit_per_1m,
            Decimal::new(15, 2)
        );
        assert_eq!(
            schedule.default_tier.input_cache_miss_per_1m,
            Decimal::new(3, 0)
        );
        assert_eq!(schedule.default_tier.output_per_1m, Decimal::new(15, 0));
        let (tier, rates) = select_rates(schedule, utc("2026-12-23T09:00:00Z"), false);
        assert_eq!(tier, "standard");
        // 1_000_000 hit (0.15) + 500_000 miss (1.50) + 100_000 output (1.50) = 3.15
        assert_eq!(
            calculate_cost(rates, 1_000_000, 500_000, 100_000),
            Decimal::new(315, 2)
        );
    }
}
