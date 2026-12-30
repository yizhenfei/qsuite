//! Daily constrained WLS on the same quantized exposures that are published.
#![expect(
    clippy::float_arithmetic,
    reason = "CNE5 factor returns and WLS sufficient statistics use double precision"
)]

use qsuite_core::cne5::{
    Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind, SECTOR_CODES, STYLE_NAMES,
};

const COMMON: usize = 1 + STYLE_NAMES.len();
const SECTORS: usize = SECTOR_CODES.len();
const MAX_DIM: usize = COMMON + SECTORS - 1;
const SINGULAR: &str = "singular";

type Vector = [f64; MAX_DIM];
type Matrix = [Vector; MAX_DIM];

#[derive(Default)]
struct Sector {
    count: usize,
    cap: f64,
    // Cross-products with the intercept and styles. The intercept entry
    // doubles as the diagonal of the unreduced industry block.
    cross: [f64; COMMON],
    rhs: f64,
}

fn weight(row: &Cne5ExposureRow, cap: f64) -> f64 {
    if row.in_est_universe
        && row.est_weight.is_finite()
        && row.est_weight > 0.0
        && cap.is_finite()
        && cap > 0.0
    {
        row.est_weight
    } else {
        0.0
    }
}

pub(super) fn fit(
    exposures: &mut [Cne5ExposureRow],
    circ_caps: &[f64],
    returns: &[Option<f64>],
    kind: Cne5ReturnKind,
) -> Result<Cne5FactorReturnRow, &'static str> {
    if exposures.len() != circ_caps.len() || exposures.len() != returns.len() {
        return Err("length mismatch");
    }

    let mut gram = [[0.0; MAX_DIM]; MAX_DIM];
    let mut rhs = [0.0; MAX_DIM];
    let mut sectors = std::array::from_fn(|_| Sector::default());
    let mut sample_count = 0;
    let mut offset = None;
    for ((row, &cap), &ret) in exposures.iter().zip(circ_caps).zip(returns) {
        let Some(y) = ret.filter(|r| r.is_finite()) else {
            continue;
        };
        let w = weight(row, cap);
        if w <= 0.0 {
            continue;
        }
        sample_count += 1;
        // Shift the response so a constant cross-section is exactly zero.
        let y = y - *offset.get_or_insert(y);
        let mut x = [1.0; COMMON];
        x[1..].copy_from_slice(&row.styles.map(f64::from));
        let wx = x.map(|v| w * v);
        for (j, &wj) in wx.iter().enumerate() {
            rhs[j] += wj * y;
            for (cell, &v) in gram[j][..=j].iter_mut().zip(&x) {
                *cell += wj * v;
            }
        }
        if let Ok(k) = SECTOR_CODES.binary_search(&row.sector_code) {
            let sector = &mut sectors[k];
            sector.count += 1;
            sector.cap += cap;
            sector.rhs += w * y;
            for (cell, v) in sector.cross.iter_mut().zip(wx) {
                *cell += v;
            }
        }
    }
    if sample_count < 100 {
        return Err("insufficient samples");
    }
    let offset = offset.expect("at least 100 valid responses");
    let mean = offset + rhs[0] / gram[0][0];
    let mut industries = [0.0; SECTORS];
    let dim = solve_constrained(&mut gram, &mut rhs, &sectors, &mut industries)?;
    let country = rhs[0] + offset;
    let styles = std::array::from_fn(|i| rhs[i + 1]);

    // Publish only after the whole system has been solved. Outside the
    // estimation universe the prediction still applies, with zero WLS weight.
    let mut sse = 0.0;
    let mut tss = 0.0;
    for ((row, &cap), &ret) in exposures.iter_mut().zip(circ_caps).zip(returns) {
        let residual = ret.filter(|r| r.is_finite()).map(|y| {
            let sector = SECTOR_CODES
                .binary_search(&row.sector_code)
                .map_or(0.0, |k| industries[k]);
            let predicted = row
                .styles
                .iter()
                .zip(&styles)
                .fold(country + sector, |sum, (&x, &b)| sum + f64::from(x) * b);
            let u = y - predicted;
            let w = weight(row, cap);
            sse += w * u * u;
            tss += w * (y - mean) * (y - mean);
            u
        });
        match kind {
            Cne5ReturnKind::C2c => row.specific_ret_c2c = residual,
            Cne5ReturnKind::O2o => row.specific_ret_o2o = residual,
        }
    }
    // The intercept alone exactly fits constant returns.
    let unexplained = if tss > 0.0 { sse / tss } else { 0.0 };
    let n = f64::from(sample_count);
    Ok(Cne5FactorReturnRow {
        trade_date: exposures[0].trade_date,
        ret_kind: kind,
        country,
        styles,
        industries,
        r2: 1.0 - unexplained,
        adj_r2: 1.0 - unexplained * (n - 1.0) / (n - dim as f64),
        sample_count,
    })
}

/// Replace each free indicator D_k by D_k - (cap_k / cap_p) D_p.
/// The industry Gram block becomes a diagonal plus one rank-one update.
fn solve_constrained(
    gram: &mut Matrix,
    rhs: &mut Vector,
    sectors: &[Sector; SECTORS],
    industries: &mut [f64; SECTORS],
) -> Result<usize, &'static str> {
    let mut active: Vec<_> = sectors
        .iter()
        .enumerate()
        .filter(|(_, s)| s.count >= 3)
        .map(|(k, _)| k)
        .collect();
    let Some(p) = (0..active.len())
        .max_by(|&i, &j| sectors[active[i]].cap.total_cmp(&sectors[active[j]].cap))
    else {
        cholesky(gram, rhs, COMMON)?;
        return Ok(COMMON);
    };
    let pivot = active.remove(p);
    let base = &sectors[pivot];
    let ratio = |k: usize| sectors[k].cap / base.cap;
    for (i, &k) in active.iter().enumerate() {
        let sector = &sectors[k];
        let r = ratio(k);
        let row = &mut gram[COMMON + i];
        rhs[COMMON + i] = sector.rhs - r * base.rhs;
        for (j, cell) in row[..COMMON].iter_mut().enumerate() {
            *cell = sector.cross[j] - r * base.cross[j];
        }
        for (j, &other) in active[..=i].iter().enumerate() {
            row[COMMON + j] = r * ratio(other) * base.cross[0];
        }
        row[COMMON + i] += sector.cross[0];
    }
    let dim = COMMON + active.len();
    cholesky(gram, rhs, dim)?;
    for (&k, &b) in active.iter().zip(&rhs[COMMON..]) {
        industries[k] = b;
        industries[pivot] -= ratio(k) * b;
    }
    Ok(dim)
}

/// Factor the lower triangle in place, solving L z = rhs as each row becomes
/// available, then Lᵀ b = z. A failed pivot skips the day without damping.
fn cholesky(gram: &mut Matrix, rhs: &mut Vector, dim: usize) -> Result<(), &'static str> {
    for i in 0..dim {
        let (previous, rest) = gram.split_at_mut(i);
        let row = &mut rest[0];
        let mut diagonal = row[i];
        let mut y = rhs[i];
        for (j, other) in previous.iter().enumerate() {
            let mut value = row[j];
            for (&a, &b) in row[..j].iter().zip(other) {
                value -= a * b;
            }
            let l = value / other[j];
            row[j] = l;
            diagonal -= l * l;
            y -= l * rhs[j];
        }
        // Collinear columns may leave a small positive round-off remainder.
        if !diagonal.is_finite() || diagonal <= 64.0 * f64::EPSILON * row[i].abs() {
            return Err(SINGULAR);
        }
        row[i] = diagonal.sqrt();
        rhs[i] = y / row[i];
    }
    for i in (0..dim).rev() {
        let b = rhs[i] / gram[i][i];
        if !b.is_finite() {
            return Err(SINGULAR);
        }
        rhs[i] = b;
        for (y, &l) in rhs[..i].iter_mut().zip(&gram[i]) {
            *y -= l * b;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
