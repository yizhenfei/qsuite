use qsuite_factor::{BuiltinField, Dataset, ExprKind, FactorSpec};
use qsuite_factor_service::RejectedAvoidEntry;
use std::{cmp::Reverse, collections::VecDeque};

fn dataset_family(expr_toml: &str) -> usize {
    use Dataset::*;
    let Ok(spec) = FactorSpec::parse_toml(expr_toml) else {
        return 6;
    };
    let mut family = 6;
    let mut pending: Vec<_> = spec.steps.iter().map(|step| &step.expr).collect();
    while let Some(expr) = pending.pop() {
        match &expr.kind {
            ExprKind::Ident(name) => {
                family = family.min(
                    match BuiltinField::from_ident(name).and_then(BuiltinField::dataset) {
                        Some(
                            Forecast | Express | ShareFloat | HolderTrade | Repurchase | PledgeStat
                            | HolderNumber | SecurityOwnership,
                        ) => return 0,
                        Some(IntradayAgg) => 1,
                        Some(MarginTrading) => 2,
                        Some(FinancialReport) => 3,
                        Some(MoneyFlow) => 4,
                        Some(DailyBasic | FundShare) => 5,
                        None => 6,
                    },
                );
            }
            ExprKind::Call { args, .. } => pending.extend(args),
            ExprKind::IntLit(_) | ExprKind::FloatLit(_) => {}
        }
    }
    family
}

/// Round-robin diversify rejected avoid-list entries across dataset families so a single
/// noisy family does not crowd out the LLM prompt memory window.
pub(crate) fn diversify_avoid_list(
    entries: Vec<RejectedAvoidEntry>,
    limit: usize,
) -> Vec<RejectedAvoidEntry> {
    if limit == 0 || entries.is_empty() {
        return Vec::new();
    }
    let mut buckets: [VecDeque<RejectedAvoidEntry>; 7] = std::array::from_fn(|_| VecDeque::new());
    for entry in entries {
        buckets[dataset_family(&entry.expr_toml)].push_back(entry);
    }
    let mut result = Vec::with_capacity(limit);
    let mut round = Vec::with_capacity(buckets.len());
    while result.len() < limit {
        round.extend(buckets.iter().enumerate().filter_map(|(i, bucket)| {
            bucket
                .front()
                .map(|entry| (Reverse((entry.dup_count, entry.factor_id)), i))
        }));
        if round.is_empty() {
            break;
        }
        round.sort_unstable();
        for (_, i) in round.drain(..).take(limit - result.len()) {
            result.push(buckets[i].pop_front().unwrap());
        }
    }
    result
}
