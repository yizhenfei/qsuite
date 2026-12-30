use super::*;
use Cne5ReturnKind::{C2c, O2o};
use qsuite_core::{SecurityId, TradeDate};

fn close(actual: f64, expected: f64) {
    assert!((actual - expected).abs() <= 1e-12, "{actual} vs {expected}");
}

// Each group of 16 stocks spans the intercept and ten Walsh columns.
fn panel(n: usize) -> (Vec<Cne5ExposureRow>, Vec<f64>) {
    let caps: Vec<_> = (1..=n).map(|i| i as f64).collect();
    let total: f64 = caps.iter().map(|c| c.sqrt()).sum();
    let rows = caps
        .iter()
        .enumerate()
        .map(|(i, cap)| Cne5ExposureRow {
            security_id: SecurityId::parse(&format!("{i:06}.SZ")).unwrap(),
            trade_date: TradeDate::from_ymd(2025, 6, 3).unwrap(),
            styles: std::array::from_fn(|j| {
                if (i & (j + 1)).count_ones().is_multiple_of(2) {
                    0.7
                } else {
                    -1.1
                }
            }),
            sector_code: SECTOR_CODES[i / 16],
            in_est_universe: true,
            est_weight: cap.sqrt() / total,
            specific_ret_c2c: None,
            specific_ret_o2o: None,
        })
        .collect();
    (rows, caps)
}

fn style_return(row: &Cne5ExposureRow, slopes: &[f64; 10]) -> f64 {
    row.styles
        .iter()
        .zip(slopes)
        .map(|(&x, b)| f64::from(x) * b)
        .sum()
}

#[test]
fn recovers_all_factors_with_raw_cap_constraint() {
    let (mut rows, caps) = panel(16 * SECTORS);
    let slopes = std::array::from_fn(|j| (j as f64 - 4.5) * 0.001);
    let sector_return = |k: usize| k as f64 * 0.002 - 0.02;
    let country = caps
        .iter()
        .enumerate()
        .map(|(i, cap)| cap * sector_return(i / 16))
        .sum::<f64>()
        / caps.iter().sum::<f64>();
    let returns: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(i, row)| Some(sector_return(i / 16) + style_return(row, &slopes)))
        .collect();

    let result = fit(&mut rows, &caps, &returns, C2c).unwrap();
    assert_eq!(result.trade_date, rows[0].trade_date);
    assert_eq!(result.ret_kind, C2c);
    assert_eq!(result.sample_count, 496);
    close(result.country, country);
    close(result.r2, 1.0);
    close(result.adj_r2, 1.0);
    for (b, expected) in result.styles.into_iter().zip(slopes) {
        close(b, expected);
    }
    for (k, b) in result.industries.into_iter().enumerate() {
        close(b, sector_return(k) - country);
    }
    for row in rows {
        close(row.specific_ret_c2c.unwrap(), 0.0);
        assert!(row.specific_ret_o2o.is_none());
    }
}

#[test]
fn each_kind_uses_its_own_sample_and_predicts_outside_the_pool() {
    let (mut rows, mut caps) = panel(104);
    // Two sectors start with three members each. Only sector 6 loses one at open.
    for row in &mut rows[99..102] {
        row.sector_code = SECTOR_CODES[7];
    }
    for row in &mut rows[102..] {
        row.in_est_universe = false;
        row.est_weight = 0.0;
    }
    rows[102].sector_code = SECTOR_CODES[0];
    rows[103].sector_code = 0;
    caps[103] = 0.0;
    let mut returns: Vec<_> = (0..104)
        .map(|i| Some(((i * 37) % 101) as f64 * 0.001))
        .collect();
    let close_fit = fit(&mut rows, &caps, &returns, C2c).unwrap();
    assert_eq!(close_fit.sample_count, 102);
    // Reference values from a full indicator matrix with a Lagrange multiplier.
    close(close_fit.industries[6], 0.007808282299845625);
    close(close_fit.adj_r2, -0.06871226230430771);
    let previous = rows.clone();
    returns[0] = None;
    returns[98] = None;
    let result = fit(&mut rows, &caps, &returns, O2o).unwrap();
    assert_eq!(result.ret_kind, O2o);
    assert_eq!(result.sample_count, 100);
    close(result.industries[6], 0.0);
    close(result.industries[7], -0.01871180609290875);
    close(result.adj_r2, -0.034996483180071536);

    let mut sum_w = 0.0;
    let mut sum_y = 0.0;
    let mut sum_y2 = 0.0;
    let mut sse = 0.0;
    let mut intercept_score = 0.0;
    let mut style_scores = [0.0; 10];
    let mut sector_scores = [0.0; 8];
    let mut sector_caps = [0.0; 8];
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.specific_ret_c2c, previous[i].specific_ret_c2c);
        let Some(y) = returns[i] else {
            assert!(row.specific_ret_o2o.is_none());
            continue;
        };
        let k = SECTOR_CODES
            .iter()
            .position(|&code| code == row.sector_code);
        let industry = k.map_or(0.0, |j| result.industries[j]);
        let u = row.specific_ret_o2o.unwrap();
        close(
            result.country + industry + style_return(row, &result.styles) + u,
            y,
        );
        if !row.in_est_universe {
            continue;
        }
        let k = k.unwrap();
        let w = row.est_weight;
        sum_w += w;
        sum_y += w * y;
        sum_y2 += w * y * y;
        sse += w * u * u;
        intercept_score += w * u;
        for (score, x) in style_scores.iter_mut().zip(row.styles) {
            *score += w * u * f64::from(x);
        }
        sector_scores[k] += w * u;
        sector_caps[k] += caps[i];
    }
    close(intercept_score, 0.0);
    for score in style_scores {
        close(score, 0.0);
    }
    // Free-sector scores must be proportional to raw sector caps. Sector 6
    // is fixed, so its two remaining stocks contribute only to common scores.
    for k in [1, 2, 3, 4, 5, 7] {
        close(
            sector_scores[k],
            sector_scores[0] * sector_caps[k] / sector_caps[0],
        );
    }
    let constraint: f64 = sector_caps
        .iter()
        .zip(result.industries)
        .map(|(c, b)| c * b)
        .sum();
    close(constraint / sector_caps.iter().sum::<f64>(), 0.0);
    let unexplained = sse / (sum_y2 - sum_y * sum_y / sum_w);
    close(result.r2, 1.0 - unexplained);
    // 100 observations, 11 common columns and 7 - 1 free industries.
    close(result.adj_r2, 1.0 - unexplained * 99.0 / 83.0);
}

#[test]
fn constant_returns_need_only_the_intercept() {
    let (mut rows, caps) = panel(100);
    for code in [SECTOR_CODES[0], 0] {
        for row in &mut rows {
            row.sector_code = code;
        }
        let result = fit(&mut rows, &caps, &[Some(0.012); 100], C2c).unwrap();
        close(result.country, 0.012);
        close(result.r2, 1.0);
        close(result.adj_r2, 1.0);
        assert!(result.industries.iter().all(|b| b.abs() < 1e-12));
        assert!(
            rows.iter()
                .all(|row| row.specific_ret_c2c.unwrap().abs() < 1e-12)
        );
    }
}

#[test]
fn skips_never_publish_partial_residuals() {
    let (mut rows, caps) = panel(100);
    let mut returns = [Some(0.02); 100];
    fit(&mut rows, &caps, &returns, C2c).unwrap();
    let previous = rows.clone();
    assert_eq!(
        fit(&mut rows, &caps[..99], &returns, O2o),
        Err("length mismatch")
    );
    for missing in [None, Some(f64::NAN)] {
        returns[0] = missing;
        assert_eq!(
            fit(&mut rows, &caps, &returns, O2o),
            Err("insufficient samples")
        );
    }
    assert_eq!(rows, previous);

    returns[0] = Some(0.1);
    for row in &mut rows {
        row.styles[9] = row.styles[0];
    }
    let previous = rows.clone();
    assert_eq!(fit(&mut rows, &caps, &returns, O2o), Err("singular"));
    assert_eq!(rows, previous);
}

#[test]
fn cholesky_rejects_indefinite_matrices_and_nonfinite_solutions() {
    let mut gram = [[0.0; MAX_DIM]; MAX_DIM];
    let mut rhs = [0.0; MAX_DIM];
    gram[0][0] = 1.0;
    gram[1][0] = 2.0;
    gram[1][1] = 1.0;
    assert_eq!(cholesky(&mut gram, &mut rhs, 2), Err("singular"));
    rhs[0] = f64::INFINITY;
    assert_eq!(cholesky(&mut gram, &mut rhs, 1), Err("singular"));
}
