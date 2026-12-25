//! Display-only wall-clock estimates. Only independently verified cache misses
//! can be scheduled ahead of selection, never the extrapolated window count.
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct RollingEstimates(Mutex<HashMap<(i64, i64), Pace>>);

pub(super) struct Attempt<'a> {
    estimates: &'a RollingEstimates,
    key: (i64, i64),
}

#[derive(Default)]
struct Pace {
    done: usize,
    total: usize,
    boundary: Option<Instant>,
    recent: [Duration; 3],
    count: usize,
}

impl RollingEstimates {
    pub fn attempt(&self, task: i64, epoch: i64) -> Attempt<'_> {
        Attempt {
            estimates: self,
            key: (task, epoch),
        }
    }

    pub fn seconds(
        &self,
        task: i64,
        epoch: i64,
        done: i64,
        total: i64,
        now: Instant,
    ) -> Option<u64> {
        let entries = self.0.lock().unwrap();
        let pace = entries.get(&(task, epoch))?;
        // Storage may already be one checkpoint ahead of the callback.
        if pace.done != usize::try_from(done).ok()? || pace.total != usize::try_from(total).ok()? {
            return None;
        }
        let per_window = match pace.count {
            0 => return None,
            1 => pace.recent[0],
            2 => (pace.recent[0] + pace.recent[1]) / 2,
            _ => {
                let mut sorted = pace.recent;
                sorted.sort_unstable();
                sorted[1]
            }
        };
        let elapsed = now.saturating_duration_since(pace.boundary?);
        let left = pace.total.checked_sub(pace.done)?;
        if elapsed >= per_window || left == 0 {
            return None;
        }
        let remaining = per_window.checked_mul(u32::try_from(left).ok()?)? - elapsed;
        Some(remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0))
    }
}

impl Attempt<'_> {
    pub fn observe(&self, done: usize, total: usize, now: Instant) {
        let mut entries = self.estimates.0.lock().unwrap();
        let pace = entries.entry(self.key).or_default();
        if total != pace.total || done < pace.done || done - pace.done > 1 {
            // The first observed window can include startup or only a
            // recovered suffix. Measure intervals between actual completions.
            *pace = Pace {
                done,
                total,
                ..Pace::default()
            };
        } else if done > pace.done {
            if let Some(previous) = pace.boundary.replace(now) {
                pace.recent.rotate_right(1);
                pace.recent[0] = now.saturating_duration_since(previous);
                pace.count = (pace.count + 1).min(pace.recent.len());
            }
            pace.done = done;
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        self.estimates.0.lock().unwrap().remove(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recent_windows_exclude_startup_and_ignore_intermediate_progress() {
        let live = RollingEstimates::default();
        let run = live.attempt(1712, 1);
        let start = Instant::now();
        let at = |s| start + Duration::from_secs(s);
        let eta = |done, s| live.seconds(1712, 1, done, 8, at(s));
        run.observe(0, 8, start);
        run.observe(1, 8, at(527));
        assert_eq!(eta(1, 527), None);
        run.observe(1, 8, at(600));
        run.observe(2, 8, at(734));
        assert_eq!(eta(2, 734), Some(207 * 6));
        run.observe(2, 8, at(760));
        assert_eq!(eta(2, 760), Some(207 * 6 - 26));
        assert_eq!(eta(3, 760), None);
        assert_eq!(live.seconds(1712, 1, 2, 9, at(760)), None);
        assert_eq!(live.seconds(1712, 2, 2, 8, at(760)), None);
        run.observe(3, 8, at(930));
        assert_eq!(eta(3, 930), Some(1008));
        assert_eq!(eta(3, 1132), None);
        run.observe(4, 8, at(1630));
        assert_eq!(eta(4, 1630), Some(207 * 4));
        run.observe(5, 8, at(1810));
        assert_eq!(eta(5, 1810), Some(196 * 3));
        drop(run);
        assert_eq!(eta(5, 1810), None);
    }

    #[test]
    fn restored_partial_windows_and_replanned_prefixes_are_not_samples() {
        let live = RollingEstimates::default();
        let run = live.attempt(42, 2);
        let now = Instant::now();
        for (i, (done, total, expected)) in [
            (4, 8, None),
            (5, 8, None),
            (6, 8, Some(2)),
            (2, 8, None),
            (3, 8, None),
            (4, 8, Some(4)),
            (6, 8, None),
            (7, 8, None),
            (7, 10, None),
            (8, 10, None),
            (9, 10, Some(1)),
            (10, 10, None),
        ]
        .into_iter()
        .enumerate()
        {
            let at = now + Duration::from_secs(i as u64);
            run.observe(done, total, at);
            assert_eq!(live.seconds(42, 2, done as i64, total as i64, at), expected);
        }
    }
}
