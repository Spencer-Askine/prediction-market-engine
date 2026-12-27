//! Fees, ported from fees.py / orders/kalshi_live.py / orders/pm_client.py (verified Dec 14, 2026).
//! Kalshi taker 0.07*C*p*(1-p): charged rounded UP to $0.0001 (fees.py, direct-member precision);
//!   inside the leg caps the client uses the same formula rounded UP to the whole cent (max_fee).
//! Polymarket US API taker 0.0695*C*p*(1-p), banker's-rounded to the cent, 70% rebated through Dec 31 2026.
use crate::pyfmt::{quant_ceil, quant_half_even, round};
use crate::tm::{self, Ts};

pub const KALSHI_THETA: f64 = 0.07;
pub const PM_API_THETA: f64 = 0.0695;
pub const PM_ALT_THETA: f64 = 0.11;
pub const PM_REBATE: f64 = 0.70;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Venue { Kalshi, Pm, Other }
impl Venue {
    pub fn parse(s: &str) -> Venue { match s { "kalshi" => Venue::Kalshi, "pm" => Venue::Pm, _ => Venue::Other } }
    pub fn as_str(&self) -> &'static str { match self { Venue::Kalshi => "kalshi", Venue::Pm => "pm", Venue::Other => "other" } }
    pub fn idx(&self) -> usize { match self { Venue::Kalshi => 0, Venue::Pm => 1, Venue::Other => 2 } }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Regime { Promo, Post }
impl Regime { pub fn as_str(&self) -> &'static str { match self { Regime::Promo => "promo", Regime::Post => "post" } } }

pub fn regime_for(t: Ts) -> Regime { if tm::day(t) < tm::ymd_day(2027, 1, 1) { Regime::Promo } else { Regime::Post } }

/// Kalshi fee as charged: ceil to $0.0001.
pub fn kalshi_fee(qty: f64, p: f64) -> f64 {
    if qty <= 0.0 { return 0.0; }
    quant_ceil(KALSHI_THETA * qty * p * (1.0 - p), 4)
}
/// Kalshi fee inside the caps (kalshi_live.max_fee): ceil to the cent.
pub fn kalshi_max_fee(qty: f64, p: f64) -> f64 {
    if qty <= 0.0 { return 0.0; }
    quant_ceil(KALSHI_THETA * qty * p * (1.0 - p), 2)
}
pub fn pm_fee_charged(qty: f64, p: f64, theta: f64) -> f64 {
    if qty <= 0.0 { return 0.0; }
    quant_half_even(theta * qty * p * (1.0 - p), 2)
}
/// pm_client.max_fee(qty, p_yes, theta) = round_cents(theta*q*p*(1-p))
pub fn pm_max_fee(qty: f64, p_yes: f64, theta: f64) -> f64 { quant_half_even(theta * qty * p_yes * (1.0 - p_yes), 2) }
pub fn pm_fee_net(qty: f64, p: f64, regime: Regime, alt: bool) -> f64 {
    match regime {
        Regime::Promo => { let c = pm_fee_charged(qty, p, PM_API_THETA); round(c * (1.0 - PM_REBATE), 6) }
        Regime::Post => pm_fee_charged(qty, p, if alt { PM_ALT_THETA } else { PM_API_THETA }),
    }
}
pub fn fee(v: Venue, qty: f64, p: f64, regime: Regime, alt: bool) -> f64 {
    match v { Venue::Kalshi => kalshi_fee(qty, p), Venue::Pm => pm_fee_net(qty, p, regime, alt), Venue::Other => panic!("unsupported venue") }
}
pub fn fee_per_contract_unrounded(v: Venue, p: f64, regime: Regime) -> f64 {
    match v {
        Venue::Kalshi => KALSHI_THETA * p * (1.0 - p),
        Venue::Pm => { let th = if regime == Regime::Promo { PM_API_THETA * (1.0 - PM_REBATE) } else { PM_API_THETA }; th * p * (1.0 - p) }
        Venue::Other => panic!("unsupported venue"),
    }
}
/// Cash locked at the fill (PM charges the full fee up front; rebate later).
pub fn cash_needed(v: Venue, qty: f64, p: f64, _regime: Regime) -> f64 {
    if v == Venue::Pm { qty * p + pm_fee_charged(qty, p, PM_API_THETA) } else { qty * p + kalshi_fee(qty, p) }
}
/// (edge, cost) of a pair with unrounded per-contract fees (sim.Engine.pair_edge)
#[inline]
pub fn pair_edge(va: Venue, pa: f64, vb: Venue, pb: f64, regime: Regime) -> (f64, f64) {
    let cost = pa + pb + fee_per_contract_unrounded(va, pa, regime) + fee_per_contract_unrounded(vb, pb, regime);
    ((1.0 - cost) / cost, cost)
}

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn kalshi_fee_rounding() {
        // 0.07*1*0.5*0.5 = 0.0175 exactly
        assert_eq!(kalshi_fee(1.0, 0.5), 0.0175);
        assert_eq!(kalshi_max_fee(1.0, 0.5), 0.02);
        // 0.07*3*0.37*0.63 = 0.048951 -> 0.049 (charged), 0.05 (cap)
        assert_eq!(kalshi_fee(3.0, 0.37), 0.049);
        assert_eq!(kalshi_max_fee(3.0, 0.37), 0.05);
        assert_eq!(kalshi_fee(0.0, 0.5), 0.0);
    }
    #[test]
    fn pm_fee_rounding() {
        // 0.0695*4*0.5*0.5 = 0.0695 -> 0.07 charged; net promo = 0.021
        assert_eq!(pm_fee_charged(4.0, 0.5, PM_API_THETA), 0.07);
        assert_eq!(pm_fee_net(4.0, 0.5, Regime::Promo, false), 0.021);
        assert_eq!(pm_fee_net(4.0, 0.5, Regime::Post, false), 0.07);
        assert_eq!(pm_fee_net(4.0, 0.5, Regime::Post, true), 0.11);
        // banker's: 0.0695*1*0.5*0.5=0.017375 -> 0.02
        assert_eq!(pm_fee_charged(1.0, 0.5, PM_API_THETA), 0.02);
    }
    #[test]
    fn regime_cutover() {
        assert_eq!(regime_for(tm::parse_ts("2026-12-31 23:59:59.999").unwrap()), Regime::Promo);
        assert_eq!(regime_for(tm::parse_ts("2027-01-01 00:00:00").unwrap()), Regime::Post);
    }
    #[test]
    fn cash_needed_matches_python() {
        assert!((cash_needed(Venue::Kalshi, 3.0, 0.37, Regime::Promo) - (1.11 + 0.049)).abs() < 1e-12);
        assert!((cash_needed(Venue::Pm, 4.0, 0.5, Regime::Promo) - (2.0 + 0.07)).abs() < 1e-12);
    }
}
