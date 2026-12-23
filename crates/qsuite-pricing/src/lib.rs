pub mod calc;
pub mod diff;
pub mod model;
pub mod scrape;

pub use calc::{calculate_cost, checked_calculate_cost, select_rates};
pub use diff::{PricingDiffItem, diff_schedules};
pub use model::{
    ModelPriceSchedule, PriceRates, TierRule, TimeWindow, Weekday, default_deepseek_schedules,
    default_kimi_schedules, default_volcengine_schedules,
};
pub use scrape::{fetch_url_text, parse_pricing_with_known_models, parse_pricing_with_llm};

#[derive(Debug, thiserror::Error)]
pub enum PricingError {
    #[error("{0}")]
    Invalid(String),
    #[error("pricing page fetch failed: {0}")]
    Fetch(String),
    #[error(transparent)]
    Llm(#[from] qsuite_llm_client::LlmError),
}
