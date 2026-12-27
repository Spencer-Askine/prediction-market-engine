//! Place under tests/phase1_review.rs and run cargo test --test phase1_review.
//! No network, production credentials or orders. Tests assert desired behavior.
#[allow(dead_code)]
#[path = "../src/bin/maker_shadow.rs"]
mod shadow;
use shadow::{MarketEvent::*, MarketEvent, simulate, SimConfig};
use pm_rust::{engine::clamp_hedge_for_cap, fees::Venue};


fn book(t:u64, qty:f64)->MarketEvent {
    KalshiBook{t_ms:t,asks:vec![(0.45,qty)]}
}
fn print_at(t:u64,qty:f64)->MarketEvent {
    TradePrint{t_ms:t,px:0.51,qty}
}
#[test]
fn favorable_fill() {
    assert_eq!(clamp_hedge_for_cap(Venue::Kalshi,3.,0.67,0.65,0.,2.),Some((3.,0.65)));
}
#[test]
fn no_price_below_minimum() {
    assert_eq!(clamp_hedge_for_cap(Venue::Kalshi,2.,0.49,0.50,0.,2.),None);
}
#[test]
fn no_future_book() {
    let r=simulate(&[print_at(10,1.),book(100,2.)],&SimConfig::default(),0.51,1.,0.);
    assert_eq!(r[0].total_hedged_qty,0.); // target 35 ms
}
#[test]
fn depth_consumed_once() {
    let r=simulate(&[book(0,1.),print_at(10,1.),print_at(15,1.),book(150,1.)],
                   &SimConfig::default(),0.51,2.,0.);
    assert_eq!(r[0].total_hedged_qty,1.);
}
#[test]
fn aggregate_partial_exposure() {
    let r=simulate(&[book(0,3.),print_at(10,1.5),print_at(15,1.5),book(150,3.)],
                   &SimConfig::default(),0.51,3.,0.);
    assert_eq!(r[0].total_hedged_qty,3.); // full 3 available in one book
}
#[test]
fn no_taker_rebate_for_tier_one_maker() {
    let r=simulate(&[book(0,1.),print_at(10,1.),book(150,1.)],&SimConfig::default(),0.51,1.,0.);
    assert_eq!(r[0].gross_pnl_usd,r[0].net_pnl_usd);
}
#[test]
fn enforce_configured_cap() {
    let cfg=SimConfig{leg_cap_usd:0.40,..SimConfig::default()};
    let r=simulate(&[book(0,1.),print_at(10,1.),book(150,1.)],&cfg,0.51,1.,0.);
    assert_eq!(r[0].fills,0);
}
