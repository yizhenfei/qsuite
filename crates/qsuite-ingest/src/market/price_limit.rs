use super::*;
use qsuite_core::*;
use std::collections::BTreeSet;

pub fn calculate_price_limits(
    sec: &SecuritySeed,
    bars: &[CleanMarketBar],
    unlimited_special_dates: &BTreeSet<TradeDate>,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<DailyBar>> {
    calculate_price_limits_with_s_ranges(sec, bars, unlimited_special_dates, &[], audit)
}

pub fn calculate_price_limits_with_s_ranges(
    sec: &SecuritySeed,
    bars: &[CleanMarketBar],
    unlimited_special_dates: &BTreeSet<TradeDate>,
    s_stock_5pct: &[SStock5Pct],
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<DailyBar>> {
    let listing = sec.list_date.to_ymd();
    let ipo_days = match sec.board {
        _ if sec.is_recode_continuation => 0,
        Board::Star if listing >= (2019, 7, 22) => 5,
        Board::ChiNext if listing >= (2020, 8, 24) => 5,
        Board::Main if listing >= (2023, 4, 10) => 5,
        _ => 1,
    };
    let mut trading_days = 0;
    let mut delisting_trades = 0;
    let mut total_delisting_trades = 0;
    let mut rows = Vec::with_capacity(bars.len());
    for (index, b) in bars.iter().enumerate() {
        let date = b.trade_date.to_ymd();
        let trading = b.trade_status == TradeStatus::Trading;
        trading_days += usize::from(trading);
        if b.risk_status != RiskStatus::Delisting {
            delisting_trades = 0;
        } else {
            if index == 0 || bars[index - 1].risk_status != RiskStatus::Delisting {
                total_delisting_trades = bars[index..]
                    .iter()
                    .take_while(|bar| bar.risk_status == RiskStatus::Delisting)
                    .filter(|bar| bar.trade_status == TradeStatus::Trading)
                    .count();
            }
            delisting_trades += usize::from(trading);
        }
        let special_date = unlimited_special_dates.contains(&b.trade_date);
        let key = format!("{} {}", sec.security_id, b.trade_date);
        if special_date {
            special(
                audit.as_deref_mut(),
                "daily_bar",
                &key,
                "verified_unlimited_date",
                b.trade_date,
            )?
        }
        let unrestricted_delisting =
            delisting_trades == 1 && date >= (2021, 1, 1) && total_delisting_trades <= 15;
        let unrestricted = date < (1996, 12, 16)
            || special_date
            || (sec.security_type == SecurityType::Stock
                && trading
                && (unrestricted_delisting
                    || (b.risk_status != RiskStatus::Delisting && trading_days <= ipo_days)));
        let (mut upper, mut lower) = (Decimal::ZERO, Decimal::ZERO);
        if !unrestricted {
            let pct = match sec.board {
                Board::Star => 20,
                Board::ChiNext if date >= (2020, 8, 24) => 20,
                Board::Etf if sec.is_limit_20_etf => 20,
                Board::Main | Board::ChiNext
                    if b.risk_status == RiskStatus::St && date < (2026, 7, 6) =>
                {
                    5
                }
                Board::Main | Board::ChiNext
                    if b.risk_status == RiskStatus::Normal
                        && date >= (2007, 1, 8)
                        && s_stock_5pct.iter().any(|range| {
                            (range.start_date..=range.end_date).contains(&b.trade_date)
                        }) =>
                {
                    5
                }
                Board::Index => return Err(invalid("unexpected index in market bars")),
                _ => 10,
            };
            let pct = Decimal::new(pct, 2);
            upper = round_to_tick_half_up(b.pre_close * (Decimal::ONE + pct), sec.tick_size())?
                .normalize();
            lower = round_to_tick_half_up(b.pre_close * (Decimal::ONE - pct), sec.tick_size())?
                .normalize();
            if sec.security_id.exchange() == Exchange::Szse
                && date < (2002, 1, 1)
                && b.multi_source_confirmed
                && (b.high > upper || b.low < lower)
                && b.high <= upper * Decimal::new(102, 2)
                && b.low >= lower * Decimal::new(98, 2)
            {
                special(
                    audit.as_deref_mut(),
                    "daily_bar",
                    &key,
                    "szse_closing_average",
                    format!("{lower}..{upper}"),
                )?;
                lower = lower.min(b.low);
                upper = upper.max(b.high);
            }
        }
        let row = DailyBar {
            security_id: sec.security_id,
            trade_date: b.trade_date,
            pre_close: b.pre_close,
            open: b.open,
            high: b.high,
            low: b.low,
            close: b.close,
            volume: b.volume,
            amount: b.amount,
            trade_status: b.trade_status,
            risk_status: b.risk_status,
            has_price_limit: !unrestricted,
            limit_up: upper,
            limit_down: lower,
        };
        row.validate()?;
        rows.push(row);
    }
    Ok(rows)
}
