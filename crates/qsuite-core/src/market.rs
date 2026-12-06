pub use crate::enums::ActionKind;
use crate::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorporateAction {
    pub security_id: SecurityId,
    pub ex_date: TradeDate,
    pub action_kind: ActionKind,
    pub cash_dividend_per_unit: Decimal,
    pub share_multiplier: Decimal,
    pub rights_ratio: Decimal,
    pub rights_price: Decimal,
    pub cum_adj_factor: Decimal,
}

fn fits(value: Decimal, scale: u32) -> bool {
    value.scale() <= scale && to_scaled_i64(value, scale).is_ok()
}

impl CorporateAction {
    pub fn validate(&self) -> Result<(), CoreError> {
        let base_ok = self.ex_date >= CALENDAR_START_DATE
            && fits(self.cash_dividend_per_unit, DIVIDEND_SCALE)
            && fits(self.share_multiplier, DIVIDEND_SCALE)
            && fits(self.rights_ratio, DIVIDEND_SCALE)
            && fits(self.rights_price, PRICE_SCALE)
            && fits(self.cum_adj_factor, ADJ_FACTOR_SCALE)
            && self.cash_dividend_per_unit >= Decimal::ZERO
            && self.share_multiplier > Decimal::ZERO
            && self.rights_ratio >= Decimal::ZERO
            && self.rights_price >= Decimal::ZERO
            && self.cum_adj_factor > Decimal::ZERO;
        let kind_ok = match self.action_kind {
            ActionKind::Ordinary | ActionKind::ShareReform => {
                self.rights_ratio.is_zero()
                    && self.rights_price.is_zero()
                    && (self.cash_dividend_per_unit > Decimal::ZERO
                        || self.share_multiplier != Decimal::ONE)
            }
            ActionKind::EtfSplit => {
                self.rights_ratio.is_zero()
                    && self.rights_price.is_zero()
                    && self.share_multiplier != Decimal::ONE
            }
            ActionKind::RightsIssue => {
                self.rights_ratio > Decimal::ZERO && self.rights_price > Decimal::ZERO
            }
            ActionKind::Restructuring => self.rights_ratio.is_zero() && self.rights_price.is_zero(),
        };
        if !base_ok || !kind_ok {
            return Err(CoreError::InvalidCorporateAction(format!("{self:?}")));
        }
        Ok(())
    }

    pub fn validate_for_security_type(&self, security_type: SecurityType) -> Result<(), CoreError> {
        let allowed = match self.action_kind {
            ActionKind::Ordinary => {
                matches!(security_type, SecurityType::Stock | SecurityType::Etf)
            }
            ActionKind::EtfSplit => security_type == SecurityType::Etf,
            ActionKind::RightsIssue | ActionKind::Restructuring | ActionKind::ShareReform => {
                security_type == SecurityType::Stock
            }
        };
        if !allowed {
            return Err(CoreError::InvalidCorporateAction(format!(
                "action_kind {} invalid for {security_type}: {self:?}",
                self.action_kind
            )));
        }
        Ok(())
    }

    /// Computes the next 10-decimal `cum_adj_factor` from `prev_factor`, `prev_close`, and `pre_close`.
    pub fn next_cum_adj_factor(
        &self,
        prev_factor: Decimal,
        prev_close: Decimal,
        pre_close: Decimal,
    ) -> Result<Decimal, CoreError> {
        match self.action_kind {
            ActionKind::ShareReform => {
                if prev_close <= self.cash_dividend_per_unit {
                    return Err(CoreError::InvalidCorporateAction(format!(
                        "ShareReform cash dividend {} >= prev_close {prev_close}",
                        self.cash_dividend_per_unit
                    )));
                }
                let num = prev_close
                    .checked_mul(self.share_multiplier)
                    .ok_or(CoreError::DecimalOverflow)?;
                let den = prev_close - self.cash_dividend_per_unit;
                mul_div_round_half_up(prev_factor, num, den, ADJ_FACTOR_SCALE)
            }
            ActionKind::Ordinary
            | ActionKind::EtfSplit
            | ActionKind::RightsIssue
            | ActionKind::Restructuring => {
                mul_div_round_half_up(prev_factor, prev_close, pre_close, ADJ_FACTOR_SCALE)
            }
        }
    }

    /// Checks whether `pre_close` satisfies the `action_kind` reference-price invariant against
    /// `prev_close`, returning `Some(|standard - pre_close|)` on success or `None` on mismatch.
    pub fn check_reference_price(
        &self,
        prev_close: Decimal,
        pre_close: Decimal,
        security_type: SecurityType,
        tick: Decimal,
    ) -> Option<Decimal> {
        let tol = if self.ex_date.year() < 1995 {
            Decimal::new(5, 2)
        } else {
            tick
        };
        let d = self.cash_dividend_per_unit;
        let m = self.share_multiplier;
        match self.action_kind {
            ActionKind::Ordinary | ActionKind::RightsIssue => {
                let ymd = self.ex_date.to_ymd();
                let bases = [
                    prev_close * Decimal::new(98, 2),
                    prev_close,
                    prev_close * Decimal::new(102, 2),
                ];
                let bases = if self.security_id.exchange() == Exchange::Szse && ymd < (2002, 1, 1) {
                    &bases[..]
                } else {
                    std::slice::from_ref(&prev_close)
                };
                let one = Decimal::ONE;
                let (lo, hi) = (Decimal::new(10, 2), Decimal::new(90, 2));
                let alphas: &[_] = match security_type {
                    SecurityType::Stock if ymd < (2008, 7, 1) => {
                        &[(lo, lo), (lo, one), (one, lo), (one, one)]
                    }
                    SecurityType::Stock => &[(hi, hi), (one, one)],
                    _ => &[(one, one)],
                };
                let rights = self.action_kind == ActionKind::RightsIssue;
                let r = if rights {
                    self.rights_ratio
                } else {
                    Decimal::ZERO
                };
                let price =
                    |base: Decimal, alpha_d: Decimal, alpha_m: Decimal, take_up: Decimal| {
                        (base - d * alpha_d + take_up * self.rights_price)
                            .checked_div(one + (m - one) * alpha_m + take_up)
                    };
                let full = price(prev_close, one, one, r)?;
                let (mut low, mut high) = (full, full);
                for &base in bases {
                    for &(alpha_d, alpha_m) in alphas {
                        for take_up in [Decimal::ZERO, r] {
                            let val = price(base, alpha_d, alpha_m, take_up)?;
                            low = low.min(val);
                            high = high.max(val);
                        }
                    }
                }
                (pre_close >= low - tol && pre_close <= high + tol)
                    .then_some((full - pre_close).abs())
            }
            ActionKind::EtfSplit => [
                (prev_close - d).checked_div(m),
                prev_close.checked_div(m).map(|v| v - d),
            ]
            .into_iter()
            .flatten()
            .filter(|&p| {
                p > Decimal::ZERO
                    && pre_close >= p * Decimal::new(92, 2) - tol
                    && pre_close <= p * Decimal::new(108, 2) + tol
            })
            .map(|p| (p - pre_close).abs())
            .min(),
            ActionKind::Restructuring => {
                ((pre_close - prev_close).abs() >= tick).then_some(Decimal::ZERO)
            }
            ActionKind::ShareReform => {
                let full = (prev_close - d).checked_div(m)?;
                (prev_close > d && pre_close >= full - tol && pre_close <= prev_close + tol)
                    .then_some((prev_close - pre_close).abs())
            }
        }
    }
}

pub struct ExchangeReferencePriceReset {
    previous_close: Decimal,
    pre_close: Decimal,
    pub announcement: &'static str,
}

impl ExchangeReferencePriceReset {
    pub const RULE: &str = "exchange_reference_price_reset";

    pub fn for_day(security_id: SecurityId, date: TradeDate) -> Option<Self> {
        let security = (security_id.exchange(), security_id.code());
        (date.to_ymd() == (2014, 6, 16) && security == (Exchange::Sse, "600401"))
            .then(|| Self {
                previous_close: Decimal::new(735, 2),
                pre_close: Decimal::new(795, 2),
                announcement: "临2014-076 p. 1 https://static.cninfo.com.cn/finalpage/2014-06-14/64137120.PDF",
            })
    }

    pub fn check(
        &self,
        previous_close: Option<Decimal>,
        pre_close: Decimal,
        trade_status: TradeStatus,
        has_corporate_action: bool,
    ) -> Result<Decimal, CoreError> {
        let expected = (self.previous_close, self.pre_close, TradeStatus::Trading);
        let detail = match (has_corporate_action, previous_close) {
            (true, _) => "exchange reference price reset requires no corporate action".into(),
            (_, None) => "missing previous close for exchange reference price reset".into(),
            (_, Some(prev)) if (prev, pre_close, trade_status) == expected => return Ok(prev),
            (_, Some(prev)) => format!(
                "exchange reference price reset requires Trading, previous close {} and pre_close {}. Found {trade_status}, previous close {prev} and pre_close {pre_close}",
                self.previous_close, self.pre_close,
            ),
        };
        Err(CoreError::InvalidDailyBar(detail))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DailyBar {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub pre_close: Decimal,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: i64,
    pub amount: Decimal,
    pub trade_status: TradeStatus,
    pub risk_status: RiskStatus,
    pub has_price_limit: bool,
    pub limit_up: Decimal,
    pub limit_down: Decimal,
}
impl DailyBar {
    pub fn validate(&self) -> Result<(), CoreError> {
        let prices = [self.open, self.high, self.low, self.close];
        let limits_valid = if self.has_price_limit {
            self.limit_down > Decimal::ZERO && self.limit_up >= self.limit_down
        } else {
            self.limit_up.is_zero() && self.limit_down.is_zero()
        };
        let valid = match self.trade_status {
            TradeStatus::Trading => {
                self.low > Decimal::ZERO
                    && [self.open, self.close]
                        .into_iter()
                        .all(|v| self.low <= v && v <= self.high)
                    && (!self.has_price_limit
                        || (self.low >= self.limit_down && self.high <= self.limit_up))
            }
            TradeStatus::Suspended => {
                self.volume == 0
                    && self.amount.is_zero()
                    && prices.iter().all(|&v| v == self.pre_close)
            }
        };
        if self.trade_date < CALENDAR_START_DATE
            || self.volume < 0
            || self.amount < Decimal::ZERO
            || self.pre_close <= Decimal::ZERO
            || !limits_valid
            || !valid
            || !prices
                .into_iter()
                .chain([self.amount, self.pre_close, self.limit_up, self.limit_down])
                .all(|v| fits(v, PRICE_SCALE))
        {
            return Err(CoreError::InvalidDailyBar(format!("{self:?}")));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exchange_reference_price_reset_requires_exact_facts() {
        let id = "600401.SH".parse().unwrap();
        let day: TradeDate = "2014-06-16".parse().unwrap();
        let reset = ExchangeReferencePriceReset::for_day(id, day).unwrap();
        let prev = Decimal::new(735, 2);
        let pre = Decimal::new(795, 2);
        let trading = TradeStatus::Trading;
        assert_eq!(reset.check(Some(prev), pre, trading, false), Ok(prev));
        for (prev, pre, status, has_action) in [
            (None, pre, trading, false),
            (Some(Decimal::new(736, 2)), pre, trading, false),
            (Some(prev), Decimal::new(794, 2), trading, false),
            (Some(prev), prev, trading, false),
            (Some(prev), pre, TradeStatus::Suspended, false),
            (Some(prev), pre, trading, true),
        ] {
            assert!(reset.check(prev, pre, status, has_action).is_err());
        }
        for (id, date) in [
            (id, day.prev_day().unwrap()),
            (id, day.next_day().unwrap()),
            ("600402.SH".parse().unwrap(), day),
            ("600401.SZ".parse().unwrap(), day),
        ] {
            assert!(ExchangeReferencePriceReset::for_day(id, date).is_none());
        }
    }

    #[test]
    fn share_reform_reference_prices_and_factors() {
        let tick = Decimal::new(1, 2);
        let outside = Decimal::new(101, 4);
        for (id, date, prev, pre, multiplier, cash, gap, factor) in [
            (
                "000005.SZ",
                "2006-07-31",
                402,
                402,
                165,
                0,
                0,
                16_500_000_000,
            ),
            (
                "000031.SZ",
                "2006-02-14",
                733,
                723,
                126,
                27,
                10,
                13_081_869_688,
            ),
        ] {
            let prev = Decimal::new(prev, 2);
            let pre = Decimal::new(pre, 2);
            let expected_factor = Decimal::new(factor, 10);
            let action = CorporateAction {
                security_id: id.parse().unwrap(),
                ex_date: date.parse().unwrap(),
                action_kind: ActionKind::ShareReform,
                cash_dividend_per_unit: Decimal::new(cash, 2),
                share_multiplier: Decimal::new(multiplier, 2),
                rights_ratio: Decimal::ZERO,
                rights_price: Decimal::ZERO,
                cum_adj_factor: expected_factor,
            };
            assert_eq!(
                action.check_reference_price(prev, pre, SecurityType::Stock, tick),
                Some(Decimal::new(gap, 2))
            );
            assert_eq!(
                action.next_cum_adj_factor(Decimal::ONE, prev, pre).unwrap(),
                expected_factor
            );

            let full = (prev - action.cash_dividend_per_unit) / action.share_multiplier;
            for pre in [prev + outside, full - outside] {
                assert_eq!(
                    action.check_reference_price(prev, pre, SecurityType::Stock, tick),
                    None
                );
            }
        }
    }

    #[test]
    fn etf_split_accepts_nav_and_both_dividend_bases() {
        let mut action = CorporateAction {
            security_id: "510300.SH".parse().unwrap(),
            ex_date: "2025-06-02".parse().unwrap(),
            action_kind: ActionKind::EtfSplit,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: 2.into(),
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: Decimal::ONE,
        };
        let check = |a: &CorporateAction, prev, current| {
            a.check_reference_price(prev, current, SecurityType::Etf, Decimal::new(1, 3))
        };
        assert_eq!(
            check(&action, Decimal::new(2271, 3), Decimal::new(1084, 3)),
            Some(Decimal::new(515, 4))
        );
        assert_eq!(check(&action, 2.into(), 2.into()), None);
        action.share_multiplier = Decimal::new(25, 1);
        action.cash_dividend_per_unit = Decimal::new(1292, 4);
        assert_eq!(
            check(&action, Decimal::new(6159, 3), Decimal::new(2334, 3)),
            Some(Decimal::new(4, 4))
        );
    }

    #[test]
    fn historical_reference_price_uses_vwap_only_for_early_szse() {
        let mut action = CorporateAction {
            security_id: "000001.SZ".parse().unwrap(),
            ex_date: "2001-12-31".parse().unwrap(),
            action_kind: ActionKind::Ordinary,
            cash_dividend_per_unit: 1.into(),
            share_multiplier: 1.into(),
            rights_ratio: 0.into(),
            rights_price: 0.into(),
            cum_adj_factor: 1.into(),
        };
        let check = |a: &CorporateAction| {
            a.check_reference_price(
                10.into(),
                Decimal::new(880, 2),
                SecurityType::Stock,
                Decimal::new(1, 2),
            )
        };
        assert_eq!(check(&action), Some(Decimal::new(20, 2)));
        action.ex_date = "2002-01-01".parse().unwrap();
        assert_eq!(check(&action), None);
        action.ex_date = "2001-12-31".parse().unwrap();
        action.security_id = "600001.SH".parse().unwrap();
        assert_eq!(check(&action), None);
    }

    #[test]
    fn split_share_endpoints_are_independent_until_july_2008() {
        let mut action = CorporateAction {
            security_id: "600000.SH".parse().unwrap(),
            ex_date: "2008-06-30".parse().unwrap(),
            action_kind: ActionKind::Ordinary,
            cash_dividend_per_unit: 3.into(),
            share_multiplier: 2.into(),
            rights_ratio: 0.into(),
            rights_price: 0.into(),
            cum_adj_factor: 1.into(),
        };
        let check = |a: &CorporateAction, price: Decimal| {
            a.check_reference_price(10.into(), price, SecurityType::Stock, Decimal::new(1, 2))
        };
        assert_eq!(check(&action, 8.into()), Some(Decimal::new(45, 1)));
        let mut rights = CorporateAction {
            action_kind: ActionKind::RightsIssue,
            rights_ratio: 1.into(),
            rights_price: 2.into(),
            ..action.clone()
        };
        assert_eq!(check(&rights, 8.into()), Some(5.into()));
        action.ex_date = "2008-07-01".parse().unwrap();
        rights.ex_date = action.ex_date;
        assert_eq!(check(&action, 8.into()), None);
        assert_eq!(check(&rights, 8.into()), None);
        assert!(check(&action, Decimal::new(384, 2)).is_some());
        assert_eq!(check(&action, Decimal::new(386, 2)), None);
    }

    #[test]
    fn corporate_action_five_kinds_validation_and_factor() {
        let stock: SecurityId = "600000.SH".parse().unwrap();
        let etf: SecurityId = "510300.SH".parse().unwrap();
        let day: TradeDate = "2020-06-02".parse().unwrap();
        let tick = Decimal::new(1, 2);

        let ordinary = CorporateAction {
            security_id: stock,
            ex_date: day,
            action_kind: ActionKind::Ordinary,
            cash_dividend_per_unit: Decimal::ONE,
            share_multiplier: Decimal::ONE,
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: Decimal::new(11111111111, 10),
        };
        assert!(ordinary.validate().is_ok());
        assert!(
            ordinary
                .validate_for_security_type(SecurityType::Stock)
                .is_ok()
        );
        assert!(
            ordinary
                .validate_for_security_type(SecurityType::Etf)
                .is_ok()
        );
        assert!(
            ordinary
                .check_reference_price(10.into(), Decimal::new(909, 2), SecurityType::Stock, tick)
                .is_some()
        );

        // Pure rights issue keeps share_multiplier == 1.0
        let rights = CorporateAction {
            action_kind: ActionKind::RightsIssue,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: Decimal::ONE,
            rights_ratio: Decimal::new(25, 2),
            rights_price: 6.into(),
            cum_adj_factor: Decimal::new(10869565217, 10),
            ..ordinary
        };
        assert!(rights.validate().is_ok());
        assert!(
            rights
                .validate_for_security_type(SecurityType::Etf)
                .is_err()
        );
        assert!(
            rights
                .check_reference_price(10.into(), Decimal::new(920, 2), SecurityType::Stock, tick)
                .is_some()
        );
        // Mistakenly putting 1 + rights_ratio into share_multiplier fails reference check
        let wrong_mult_rights = CorporateAction {
            share_multiplier: Decimal::new(125, 2),
            ..rights
        };
        assert!(
            wrong_mult_rights
                .check_reference_price(10.into(), Decimal::new(920, 2), SecurityType::Stock, tick)
                .is_none()
        );

        // Restructuring allows zero distribution to existing shareholders when pre_close drops
        let restruct = CorporateAction {
            action_kind: ActionKind::Restructuring,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: Decimal::ONE,
            cum_adj_factor: Decimal::new(10370370370, 10),
            ..ordinary
        };
        assert!(restruct.validate().is_ok());
        assert!(
            restruct
                .check_reference_price(
                    Decimal::new(308, 2),
                    Decimal::new(297, 2),
                    SecurityType::Stock,
                    tick
                )
                .is_some()
        );
        assert!(
            restruct
                .check_reference_price(
                    Decimal::new(308, 2),
                    Decimal::new(308, 2),
                    SecurityType::Stock,
                    tick
                )
                .is_none()
        );

        // ShareReform natural ex-right: pre_close == prev_close, factor uses theoretical reference price
        let reform = CorporateAction {
            ex_date: "2006-01-12".parse().unwrap(),
            action_kind: ActionKind::ShareReform,
            cash_dividend_per_unit: Decimal::ONE,
            share_multiplier: Decimal::new(13, 1),
            cum_adj_factor: Decimal::new(14444444444, 10),
            ..ordinary
        };
        assert!(reform.validate().is_ok());
        assert!(
            reform
                .check_reference_price(10.into(), 10.into(), SecurityType::Stock, tick)
                .is_some()
        );
        assert_eq!(
            reform
                .next_cum_adj_factor(Decimal::ONE, 10.into(), 10.into())
                .unwrap(),
            Decimal::new(14444444444, 10)
        );

        // EtfSplit only valid for ETF and requires share_multiplier != 1.0
        let split = CorporateAction {
            security_id: etf,
            action_kind: ActionKind::EtfSplit,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: 2.into(),
            cum_adj_factor: 2.into(),
            ..ordinary
        };
        assert!(split.validate().is_ok());
        assert!(split.validate_for_security_type(SecurityType::Etf).is_ok());
        assert!(
            split
                .validate_for_security_type(SecurityType::Stock)
                .is_err()
        );
    }
}
