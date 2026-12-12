use std::cmp::Ordering;

const RADIX_BITS: u32 = 10;
const BUCKETS: usize = 1 << RADIX_BITS;
const MAGNITUDE_BITS: u32 = RADIX_BITS * 2 - 1;

#[derive(Default)]
pub struct RankSorter {
    entries: Vec<u64>,
    scratch: Vec<u64>,
}

impl RankSorter {
    pub fn sort(&mut self, values: &[f64], indices: &mut [usize]) {
        let by_value = |&i: &usize, &j: &usize| values[i].total_cmp(&values[j]);
        if indices.len() < 256 || indices.len().max(values.len()) > u32::MAX as usize {
            indices.sort_by(by_value);
            return;
        }
        let mut min = u64::MAX;
        let mut max = 0;
        for &i in indices.iter() {
            let bits = values[i].abs().to_bits();
            if bits != 0 {
                min = min.min(bits);
            }
            max = max.max(bits);
        }
        // Pack sign + top 19 bits of magnitude spread into a 20-bit key that preserves f64::total_cmp.
        let shift =
            (u64::BITS - max.saturating_sub(min).leading_zeros()).saturating_sub(MAGNITUDE_BITS);
        let mut hist = [[0u32; BUCKETS]; 2];
        self.entries.clear();
        self.entries.reserve(indices.len());
        for &i in indices.iter() {
            let value = values[i];
            let magnitude = (value.abs().to_bits().saturating_sub(min) >> shift) as usize;
            let sign = 1 << MAGNITUDE_BITS;
            let prefix = if value.is_sign_negative() {
                (sign - 1) - magnitude
            } else {
                sign | magnitude
            };
            hist[0][prefix & (BUCKETS - 1)] += 1;
            hist[1][prefix >> RADIX_BITS] += 1;
            self.entries.push(((prefix as u64) << 32) | i as u64);
        }
        self.scratch.resize(indices.len(), 0);
        for (pass, counts) in hist.iter_mut().enumerate() {
            if counts.contains(&(indices.len() as u32)) {
                continue;
            }
            let mut offset = 0;
            for count in counts.iter_mut() {
                let next = offset + *count;
                *count = offset;
                offset = next;
            }
            let shift = 32 + pass as u32 * RADIX_BITS;
            for &entry in &self.entries {
                let bucket = (entry >> shift) as usize & (BUCKETS - 1);
                let dest = &mut counts[bucket];
                self.scratch[*dest as usize] = entry;
                *dest += 1;
            }
            std::mem::swap(&mut self.entries, &mut self.scratch);
        }
        for (idx, &entry) in indices.iter_mut().zip(&self.entries) {
            *idx = entry as u32 as usize;
        }
        let mut start = 0;
        for bucket in self.entries.chunk_by(|a, b| a >> 32 == b >> 32) {
            let end = start + bucket.len();
            match &mut indices[start..end] {
                [_] => {}
                [a, b] => {
                    if by_value(a, b) == Ordering::Greater {
                        std::mem::swap(a, b);
                    }
                }
                run => run.sort_by(by_value),
            }
            start = end;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_stable_total_order_including_colliding_prefixes() {
        let mut sorter = RankSorter::default();
        let mut seed = 7241u64;
        for n in [0, 1, 255, 256, 257, 6000, 70_001, 300] {
            for dist in 0..6 {
                let data: Vec<f64> = (0..n)
                    .map(|i| {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        match dist {
                            0 => f64::from_bits(seed),
                            1 => f64::from_bits(1.0f64.to_bits() + seed % 8192),
                            2 => {
                                if seed & 1 == 0 {
                                    -0.0
                                } else {
                                    0.0
                                }
                            }
                            3 => [
                                f64::NEG_INFINITY,
                                f64::INFINITY,
                                f64::NAN,
                                -f64::NAN,
                                -0.,
                                0.,
                                f64::MAX,
                                -f64::MAX,
                                f64::from_bits(1),
                                f64::MIN_POSITIVE,
                            ][i % 10],
                            4 => {
                                if i == 0 {
                                    f64::MAX
                                } else {
                                    f64::from_bits(1.0f64.to_bits() + seed % 128)
                                }
                            }
                            _ => (seed % 1000) as f64,
                        }
                    })
                    .collect();
                let mut actual: Vec<_> = (0..n).rev().collect();
                let mut expected = actual.clone();
                expected.sort_by(|&i, &j| data[i].total_cmp(&data[j]));
                sorter.sort(&data, &mut actual);
                assert_eq!(actual, expected, "n={n} dist={dist}");
            }
        }
    }
}
