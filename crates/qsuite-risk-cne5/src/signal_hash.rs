//! Keep observations and each forward label separate so that future settlements
//! cannot invalidate a sealed interval or enter the hash of a visible window.
use qsuite_core::cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind};
use sha2::{Digest, Sha256};

pub fn day_digest(rows: &[Cne5ExposureRow], factors: &[Cne5FactorReturnRow]) -> [String; 3] {
    let mut rows = rows.iter().collect::<Vec<_>>();
    rows.sort_unstable_by_key(|r| r.security_id);
    let mut observation = Sha256::new();
    let mut returns = [Sha256::new(), Sha256::new()];
    for row in rows {
        observation.update(row.trade_date.days_since_epoch().to_le_bytes());
        observation.update(row.security_id.to_string());
        for x in row.styles {
            observation.update(x.to_le_bytes());
        }
        observation.update(row.sector_code.to_le_bytes());
        observation.update([u8::from(row.in_est_universe)]);
        observation.update(row.est_weight.to_le_bytes());
        for (hash, specific) in returns
            .iter_mut()
            .zip([row.specific_ret_c2c, row.specific_ret_o2o])
        {
            hash.update(specific.unwrap_or(f64::NAN).to_le_bytes());
        }
    }
    for r in factors {
        let hash = &mut returns[usize::from(r.ret_kind == Cne5ReturnKind::O2o)];
        hash.update(r.country.to_le_bytes());
        for x in r
            .styles
            .into_iter()
            .chain(r.industries)
            .chain([r.r2, r.adj_r2])
        {
            hash.update(x.to_le_bytes());
        }
        hash.update(r.sample_count.to_le_bytes());
    }
    let [close, open] = returns;
    [observation, close, open].map(|h| format!("{:x}", h.finalize()))
}
