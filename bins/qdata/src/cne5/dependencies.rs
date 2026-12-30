//! Raw panel dependencies. Only the caller combines hashes across sessions.
use qsuite_core::{DailyBar, DailyBasic, Decimal, SecurityId, TradeDate};
use qsuite_risk_cne5::precompute::Events;
use qsuite_store::{DataStore, Manifest};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, error::Error};

// Reuse one row buffer. Fixed-width scalars, explicit null markers and length-prefixed
// strings keep the byte stream unambiguous without formatting prices or identifiers.
trait Field {
    fn put(&self, buf: &mut Vec<u8>);
}

macro_rules! scalar {
    ($($ty:ty),+) => {$(
        impl Field for $ty {
            fn put(&self, buf: &mut Vec<u8>) {
                buf.extend_from_slice(&self.to_le_bytes());
            }
        }
    )+};
}
scalar!(i32, i64, f64);

impl Field for Decimal {
    fn put(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.serialize());
    }
}

impl Field for TradeDate {
    fn put(&self, buf: &mut Vec<u8>) {
        self.days_since_epoch().put(buf);
    }
}

impl Field for SecurityId {
    fn put(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(self.code().as_bytes());
        self.exchange().market_suffix().put(buf);
    }
}

impl Field for str {
    fn put(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&(self.len() as u64).to_le_bytes());
        buf.extend_from_slice(self.as_bytes());
    }
}

impl<T: Field> Field for Option<T> {
    fn put(&self, buf: &mut Vec<u8>) {
        buf.push(u8::from(self.is_some()));
        if let Some(value) = self {
            value.put(buf);
        }
    }
}

macro_rules! fields {
    ($buf:ident, $r:ident; $($field:ident),+ $(,)?) => {
        $($r.$field.put(&mut $buf);)+
    };
}

pub(super) fn daily(bars: &[DailyBar], basic: &[DailyBasic]) -> String {
    let mut hash = Sha256::new();
    let mut buf = Vec::with_capacity(256);
    hash.update((bars.len() as u64).to_le_bytes());
    for r in bars {
        buf.clear();
        fields!(buf, r; security_id, trade_date, pre_close, open, high, low, close, volume, amount,
            limit_up, limit_down);
        r.trade_status.as_parquet_str().put(&mut buf);
        r.risk_status.as_parquet_str().put(&mut buf);
        buf.push(u8::from(r.has_price_limit));
        hash.update(&buf);
    }
    hash.update((basic.len() as u64).to_le_bytes());
    for r in basic {
        buf.clear();
        fields!(buf, r; security_id, trade_date, turnover_rate, turnover_rate_f, pe, pe_ttm,
            pb, ps, ps_ttm, dv_ratio, dv_ttm, free_share);
        hash.update(&buf);
    }
    format!("{:x}", hash.finalize())
}

pub(super) fn build(
    snapshot: &DataStore,
    manifest: &Manifest,
    events: &Events,
    dates: &[TradeDate],
    from: i32,
) -> Result<BTreeMap<TradeDate, String>, Box<dyn Error>> {
    let start = dates.partition_point(|d| d.year() < from);
    let (frozen, active) = dates.split_at(start);
    let Some(&last) = active.last() else {
        return Ok(BTreeMap::new());
    };

    // Calendar-day lookup gives the first session on or after each event in O(1).
    // Seed prehistory only on a full build. On resume keep the holiday gap after
    // the last frozen session, without replaying already visible announcements.
    let epoch = frozen
        .last()
        .map_or(active[0].days_since_epoch(), |d| d.days_since_epoch() + 1);
    let mut slots = Vec::new();
    let mut hashes = Vec::with_capacity(active.len());
    for (i, date) in active.iter().enumerate() {
        slots.resize((date.days_since_epoch() - epoch) as usize + 1, i);
        hashes.push(Sha256::new_with_prefix(
            date.days_since_epoch().to_le_bytes(),
        ));
    }
    let mut buf = Vec::with_capacity(512);
    macro_rules! event {
        ($date:expr, $tag:expr; $($value:expr),+ $(,)?) => {{
            let date = $date;
            let offset = date.days_since_epoch() - epoch;
            let slot = if frozen.is_empty() { offset.max(0) } else { offset };
            if let Some(&i) = slots.get(slot as usize) {
                buf.clear();
                buf.extend_from_slice(concat!($tag, "\0").as_bytes());
                date.put(&mut buf);
                $($value.put(&mut buf);)+
                hashes[i].update(&buf);
            }
        }};
    }
    for r in &events.securities {
        event!(r.list_date, "list"; r.security_id, r.security_type.as_parquet_str(), r.board.as_parquet_str());
        if let Some(d) = r.delist_date {
            event!(d, "delist"; r.security_id);
        }
    }
    for r in &events.industries {
        event!(r.in_date, "industry"; r.security_id, r.sector, r.industry, r.subindustry);
        if let Some(d) = r.out_date {
            event!(d, "industry_end"; r.security_id, r.in_date);
        }
    }
    for r in &events.shares {
        event!(r.change_date, "capital"; r.security_id, r.total_shares, r.circulating_shares);
    }
    for r in &events.actions {
        event!(r.ex_date, "action"; r.security_id, r.action_kind.as_parquet_str(),
            r.cash_dividend_per_unit, r.share_multiplier, r.rights_ratio, r.rights_price, r.cum_adj_factor);
    }
    for r in &events.reports {
        event!(r.ann_date, "report"; r.security_id, r.end_date, r.update_flag, r.comp_type,
            r.total_revenue, r.revenue, r.oper_cost, r.operate_profit, r.n_income, r.n_income_attr_p,
            r.profit_dedt, r.rd_exp, r.total_assets, r.total_liab, r.equity_attr_p, r.total_cur_assets,
            r.total_cur_liab, r.money_cap, r.inventories, r.accounts_receiv, r.n_cashflow_act,
            r.n_cashflow_inv_act, r.capex, r.roe, r.roe_dt, r.roa, r.grossprofit_margin);
    }

    let t = &manifest.tables;
    if t.index_constituent.is_some() {
        for r in snapshot.read_index_constituent()? {
            event!(r.in_date, "member"; r.index_id, r.security_id);
            if let Some(d) = r.out_date {
                event!(d, "member_end"; r.index_id, r.security_id, r.in_date);
            }
        }
    }
    if t.security_ownership.is_some() {
        for r in snapshot.read_security_ownership()? {
            event!(r.in_date, "owner"; r.security_id, r.ownership_type.as_parquet_str(), r.controller_name);
            if let Some(d) = r.out_date {
                event!(d, "owner_end"; r.security_id, r.in_date);
            }
        }
    }
    macro_rules! single {
        ($table:ident, $read:ident, $date:ident; $($field:ident),+ $(,)?) => {
            if t.$table.is_some() {
                for r in snapshot.$read()? {
                    event!(r.$date, stringify!($table); $(r.$field),+);
                }
            }
        };
    }
    single!(index_daily_bar, read_index_daily_bar, trade_date;
        index_id, pre_close, open, high, low, close, volume, amount);
    single!(forecast, read_forecast, ann_date; security_id, end_date, first_ann_date, forecast_type,
        p_change_min, p_change_max, net_profit_min, net_profit_max, last_parent_net, update_flag);
    single!(express, read_express, ann_date; security_id, end_date, revenue, operate_profit,
        total_profit, n_income, total_assets, equity_attr_p, diluted_eps, bps, diluted_roe, update_flag);
    single!(share_float, read_share_float, ann_date; security_id, float_date, float_share, float_ratio);
    single!(holder_trade, read_holder_trade, ann_date;
        security_id, in_de, holder_type, change_vol, change_ratio, avg_price);
    single!(repurchase, read_repurchase, ann_date;
        security_id, end_date, proc, vol, amount, high_limit, low_limit);
    single!(holder_number, read_holder_number, ann_date; security_id, end_date, holder_num);

    macro_rules! partitioned {
        ($table:ident, $read:ident, $date:ident; $($field:ident),+ $(,)?) => {
            if let Some(table) = &t.$table {
                for p in &table.partitions {
                    if (from..=last.year()).contains(&p.year) {
                        for r in snapshot.$read(p.year)? {
                            event!(r.$date, stringify!($table); r.security_id, $(r.$field),+);
                        }
                    }
                }
            }
        };
    }
    partitioned!(margin_trading, read_margin_trading_year, trade_date; margin_balance, margin_buy,
        margin_repay, short_balance, short_volume, short_sell_volume, short_repay_volume);
    partitioned!(money_flow, read_money_flow_year, trade_date; buy_sm_vol, sell_sm_vol,
        buy_md_vol, sell_md_vol, buy_lg_vol, sell_lg_vol, buy_elg_vol, sell_elg_vol,
        buy_sm_amount, sell_sm_amount, buy_md_amount, sell_md_amount, buy_lg_amount,
        sell_lg_amount, buy_elg_amount, sell_elg_amount, net_mf_vol, net_mf_amount);
    partitioned!(pledge_stat, read_pledge_stat_year, end_date; pledge_count, unrest_pledge,
        rest_pledge, total_share, pledge_ratio);
    partitioned!(fund_share, read_fund_share_year, trade_date; fund_share);
    partitioned!(intraday_agg_daily, read_intraday_agg_daily_year, trade_date;
        source_bar_mins, valid_bars, id_ret_first30m, id_ret_last30m,
        id_vol_share_first30m, id_vol_share_last30m, id_vol, id_skew, id_kurt,
        id_down_vol_share, id_corr_close_vol, id_corr_ret_vol, id_corr_ret_vol_lag1,
        id_smart_vwap_ratio, id_smart_q_vwap_ratio, id_up_vol_share, id_amihud, id_path_efficiency);
    Ok(active
        .iter()
        .copied()
        .zip(hashes.into_iter().map(|h| format!("{:x}", h.finalize())))
        .collect())
}

#[cfg(test)]
mod tests;
