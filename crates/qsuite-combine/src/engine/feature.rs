use super::{CombineError, FoldDatasetBundle};

/// Compact only after slicing to a fold's active columns. Preserve row/label
/// alignment, including empty days in IC windows and groups in ranking jobs.
impl FoldDatasetBundle {
    pub(super) fn retain_usable(
        &mut self,
        width: usize,
        fold: usize,
        stage: &str,
    ) -> Result<(), CombineError> {
        let len = self.y.len();
        let mut before = 0;
        let mut after = 0;
        let mut compact = |count: usize| {
            let start = after;
            for i in before..before + count {
                let row = i * width..(i + 1) * width;
                if self.x[row.clone()].iter().any(|v| v.is_finite()) {
                    if i != after {
                        self.x.copy_within(row, after * width);
                        self.y[after] = self.y[i];
                        if let Some(w) = &mut self.w {
                            w[after] = w[i];
                        }
                    }
                    after += 1;
                }
            }
            before += count;
            after - start
        };
        if let Some(groups) = self.g.as_mut() {
            for count in groups.iter_mut() {
                *count = compact(*count as usize) as i32;
            }
            groups.retain(|&size| size > 0);
        } else if let Some(counts) = self.day_counts.as_mut() {
            for count in counts {
                *count = compact(*count);
            }
        } else {
            compact(len);
        }
        if after == 0 || before != self.y.len() {
            return Err(CombineError::Data(format!(
                "feature_neutralize: fold {fold} has no usable {stage} samples or inconsistent groups"
            )));
        }
        self.x.truncate(after * width);
        self.y.truncate(after);
        if let Some(w) = &mut self.w {
            w.truncate(after);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
