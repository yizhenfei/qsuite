use std::{
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    time::Duration,
};

#[derive(Default)]
pub struct RankObservation {
    pub(super) horizon: usize,
    cols: AtomicUsize,
    expressions: AtomicUsize,
    with_rank: AtomicUsize,
    pub(super) operators: AtomicUsize,
    ranks: AtomicUsize,
    eligible: AtomicUsize,
    pub(super) beneficiaries: AtomicUsize,
    calls: AtomicUsize,
    skipped: AtomicUsize,
    rank_ns: AtomicUsize,
    eligible_ns: AtomicUsize,
}

#[derive(serde::Serialize)]
pub struct RankSample {
    pub cols: usize,
    pub expressions: usize,
    pub with_rank: usize,
    pub operators: usize,
    pub ranks: usize,
    pub eligible: usize,
    pub beneficiaries: usize,
    pub calls: usize,
    pub skippable: usize,
    pub rank_ns: usize,
    pub eligible_ns: usize,
}

impl RankObservation {
    /// Use the actual screening horizon. A row mask alone cannot distinguish
    /// sparse rebalancing from a daily evaluation with a warm-up prefix.
    pub fn for_screen(horizon: usize) -> Self {
        Self {
            horizon,
            ..Self::default()
        }
    }
    pub(super) fn expression(&self, cols: usize, rank: bool) {
        self.cols.store(cols, Relaxed);
        self.expressions.fetch_add(1, Relaxed);
        self.with_rank.fetch_add(usize::from(rank), Relaxed);
    }
    pub(super) fn rank(
        &self,
        values: &[f64],
        width: usize,
        d: usize,
        total: Duration,
        terminal: bool,
        mask: Option<&[bool]>,
    ) -> bool {
        let ns = usize::try_from(total.as_nanos()).unwrap_or(usize::MAX);
        self.ranks.fetch_add(1, Relaxed);
        self.rank_ns.fetch_add(ns, Relaxed);
        // d=1 is a constant fast path. Otherwise Lane::rank writes a finite
        // result exactly once per rank_window invocation, NaN everywhere else.
        if d <= 1 || width == 0 {
            return false;
        }
        let mut calls = 0;
        let mut skipped = 0;
        for (t, row) in values.chunks_exact(width).enumerate() {
            let n = row.iter().filter(|x| x.is_finite()).count();
            calls += n;
            if terminal && mask.and_then(|m| m.get(t)) == Some(&false) {
                skipped += n;
            }
        }
        self.calls.fetch_add(calls, Relaxed);
        if terminal {
            self.eligible.fetch_add(1, Relaxed);
            self.eligible_ns.fetch_add(ns, Relaxed);
            self.skipped.fetch_add(skipped, Relaxed);
        }
        skipped > 0
    }
    pub fn snapshot(&self) -> RankSample {
        RankSample {
            cols: self.cols.load(Relaxed),
            expressions: self.expressions.load(Relaxed),
            with_rank: self.with_rank.load(Relaxed),
            operators: self.operators.load(Relaxed),
            ranks: self.ranks.load(Relaxed),
            eligible: self.eligible.load(Relaxed),
            beneficiaries: self.beneficiaries.load(Relaxed),
            calls: self.calls.load(Relaxed),
            skippable: self.skipped.load(Relaxed),
            rank_ns: self.rank_ns.load(Relaxed),
            eligible_ns: self.eligible_ns.load(Relaxed),
        }
    }
}
