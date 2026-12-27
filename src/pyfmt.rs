//! Python-compatible number helpers: round(x, n), str(float), Decimal(repr(x)).quantize(...).
use rust_decimal::{Decimal, RoundingStrategy};
use std::str::FromStr;

/// Python round(x, n) for the magnitudes used here (prices, dollars).
#[inline]
pub fn round(x: f64, n: usize) -> f64 {
    if !x.is_finite() { return x; }
    let s = format!("{:.*}", n, x);
    s.parse().unwrap_or(x)
}

/// Decimal(repr(x)) : Rust's {} Display is the shortest round-trip repr, same digits as Python repr.
pub fn dec(x: f64) -> Decimal {
    let s = format!("{}", x);
    Decimal::from_str(&s).or_else(|_| Decimal::from_scientific(&format!("{:e}", x))).unwrap_or(Decimal::ZERO)
}
pub fn to_f(d: Decimal) -> f64 { use rust_decimal::prelude::ToPrimitive; d.to_f64().unwrap_or(0.0) }

pub fn quant_ceil(x: f64, dp: u32) -> f64 { to_f(dec(x).round_dp_with_strategy(dp, RoundingStrategy::ToPositiveInfinity)) }
pub fn quant_half_even(x: f64, dp: u32) -> f64 { to_f(dec(x).round_dp_with_strategy(dp, RoundingStrategy::MidpointNearestEven)) }
pub fn quant_floor(x: f64, dp: u32) -> f64 { to_f(dec(x).round_dp_with_strategy(dp, RoundingStrategy::ToNegativeInfinity)) }

/// Python str(float) for CSV output ("1.0", "0.25", "1e-05").
pub fn pystr(x: f64) -> String {
    if x.is_nan() { return "nan".into(); }
    if x.is_infinite() { return if x > 0.0 { "inf".into() } else { "-inf".into() }; }
    let a = x.abs();
    if a != 0.0 && (a < 1e-4 || a >= 1e16) {
        let s = format!("{:e}", x); // 1e-5 -> "1e-5"; python "1e-05"
        if let Some((m, e)) = s.split_once('e') {
            let (sign, digits) = if let Some(d) = e.strip_prefix('-') { ("-", d) } else { ("+", e) };
            return format!("{}e{}{:0>2}", m, sign, digits);
        }
        return s;
    }
    let s = format!("{}", x);
    if s.contains('.') { s } else { s + ".0" }
}

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn basics() {
        assert_eq!(round(0.12345, 4), 0.1235);
        assert_eq!(round(1.0 - 0.37, 4), 0.63);
        assert_eq!(pystr(1.0), "1.0");
        assert_eq!(pystr(0.25), "0.25");
        assert_eq!(pystr(2.0f64.powi(3)), "8.0");
        assert_eq!(quant_ceil(0.0069999, 4), 0.007);
        assert_eq!(quant_half_even(0.125, 2), 0.12);
        assert_eq!(quant_half_even(0.135, 2), 0.14);
    }
}

/// "%s" of a config number as pt129 prints it: config.json holds integers (10), so a whole value prints without ".0".
pub fn cfg_num(x: f64) -> String { if x.fract() == 0.0 && x.abs() < 1e15 { format!("{}", x as i64) } else { pystr(x) } }
