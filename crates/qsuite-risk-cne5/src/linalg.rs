//! Small lower-triangular systems shared by signal diagnostics and feature projection.
#![expect(
    clippy::float_arithmetic,
    reason = "OLS normal equations use double precision"
)]

pub(super) type Style = [f64; 10];

pub(super) fn dot(x: &[f64], y: &[f64]) -> f64 {
    x.iter().zip(y).map(|(a, b)| a * b).sum()
}

pub(super) struct Cholesky {
    l: [Style; 10],
    k: usize,
    pub(super) ridge: bool,
}

impl Cholesky {
    pub(super) fn factor(gram: &[Style; 10], k: usize, damping: f64, floor: f64) -> Option<Self> {
        let mut l = [[0.0; 10]; 10];
        for i in 0..k {
            for j in 0..i {
                l[i][j] = (gram[i][j] - dot(&l[i][..j], &l[j][..j])) / l[j][j];
            }
            let diagonal = gram[i][i];
            let pivot = diagonal - dot(&l[i][..i], &l[i][..i]) + damping;
            // A repeated column can leave a small positive pivot by roundoff.
            let tolerance = if damping > 0.0 {
                floor
            } else {
                floor.max(32.0 * f64::EPSILON * diagonal)
            };
            if !pivot.is_finite() || pivot <= tolerance {
                return None;
            }
            l[i][i] = pivot.sqrt();
        }
        Some(Cholesky {
            l,
            k,
            ridge: damping > 0.0,
        })
    }

    pub(super) fn solve(&self, mut beta: Style) -> Option<Style> {
        let l = &self.l;
        let k = self.k;
        for i in 0..k {
            beta[i] = (beta[i] - dot(&l[i][..i], &beta[..i])) / l[i][i];
        }
        for i in (0..k).rev() {
            let tail = (i + 1..k).map(|j| l[j][i] * beta[j]).sum::<f64>();
            beta[i] = (beta[i] - tail) / l[i][i];
        }
        beta.iter().all(|v| v.is_finite()).then_some(beta)
    }
}
