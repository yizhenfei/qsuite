use super::*;

#[cfg(test)]
mod tests;

pub(super) const BATCH: usize = 32;

#[derive(Clone, Copy)]
pub(super) enum ScreenOrder {
    Annual,
    Ir,
    Turnover,
    Net,
}

impl ScreenOrder {
    pub(super) fn for_spec(spec: &FactorSetFilterSpec, horizon: usize) -> Option<Self> {
        use FactorSetPriority::*;
        // A CNE5 window records coverage over the entire scalar-qualified
        // pool. The number of cached full reports must not change that pool.
        if spec.uses_cne5() {
            return None;
        }
        spec.max_factors?;
        match (spec.sort_by, horizon) {
            (Top5AnnExcess, 1)
            | (Top5AnnExcess5d, 5)
            | (Top5AnnExcess10d, 10)
            | (Top5AnnExcess20d, 20) => Some(Self::Annual),
            (Top5Ir, 1) | (Top5Ir5d, 5) | (Top5Ir10d, 10) | (Top5Ir20d, 20) => Some(Self::Ir),
            (Top5OneSidedTurnover, 1)
            | (Top5OneSidedTurnover5d, 5)
            | (Top5OneSidedTurnover10d, 10)
            | (Top5OneSidedTurnover20d, 20) => Some(Self::Turnover),
            (NetTop5Excess5d, 5) | (NetTop5Excess10d, 10) => Some(Self::Net),
            _ => None,
        }
    }

    // The worker shares its Top 5% calculations with the full report. The
    // latter passes through JSON, so include a rounding margin on both
    // operands of a net score (including nearly cancelling transaction costs).
    fn upper(self, screen: &Top5Screen, gate: &Gate) -> Option<f64> {
        let (score, scale) = match self {
            Self::Annual => (screen.ann_excess?, 1.),
            Self::Ir => (screen.ir?, 1.),
            Self::Turnover => (screen.one_sided_turnover?, 1.),
            Self::Net => {
                let score = net_head_excess(
                    screen.ann_excess,
                    screen.one_sided_turnover,
                    gate.horizon,
                    gate.cost_bps,
                    gate.ann,
                )?;
                let gross = screen.ann_excess?;
                (score, gross.abs().max((gross - score).abs()))
            }
        };
        let upper = score + 32. * f64::EPSILON * scale.max(score.abs()).max(1.);
        upper.is_finite().then_some(upper)
    }
}

pub(super) struct Deferred<'a> {
    pub candidate: &'a Candidate,
    pub upper: f64,
}

impl<'a> Missing<'a> {
    pub(super) fn defer(&mut self) -> VecDeque<Deferred<'a>> {
        if self.bounds.is_empty() {
            return VecDeque::new();
        }
        let mut jobs = Vec::with_capacity(self.bounds.len());
        self.reports.retain(|&candidate| {
            if let Some(&upper) = self.bounds.get(&candidate.id) {
                jobs.push(Deferred { candidate, upper });
                false
            } else {
                true
            }
        });
        jobs.sort_unstable_by(|a, b| {
            b.upper
                .total_cmp(&a.upper)
                .then(a.candidate.id.cmp(&b.candidate.id))
        });
        jobs.into()
    }
}

impl Gate {
    pub(super) fn accepts(&self, item: &Top5Screen, bounds: &mut HashMap<i64, f64>) -> bool {
        if self.rejects(item) {
            return false;
        }
        if let Some(bound) = self.order.and_then(|order| order.upper(item, self)) {
            bounds.insert(item.factor_id, bound);
        }
        true
    }
}
