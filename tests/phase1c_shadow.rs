#[allow(dead_code)]
#[path="../src/bin/maker_shadow.rs"]
mod shadow;
use shadow::{MarketEvent::*,simulate,simulate_replay,SimConfig};

#[test]
fn separate_hedges_keep_rounded_cap_reserves() {
    let mut events=vec![];
    for (i,p) in [0.20,0.20,0.75,0.79].into_iter().enumerate() {
        let t=i as u64*400;
        events.push(KalshiBook{t_ms:t,asks:vec![(p,1.0)]});
        events.push(TradePrint{t_ms:t+1,px:0.15,qty:1.0});
    }
    events.push(CancelReq{t_ms:1600});
    // Four individual orders would reserve 1.94 + 4 * .02 = 2.02 in the live engine.
    for r in simulate(&events,&SimConfig::default(),0.15,4.0,0.0) {
        assert!(r.total_hedged_qty<=3.0,"{r:?}");
    }
}

#[test]
fn existing_queue_precedes_same_price_bid() {
    let cfg=SimConfig::default();
    let bid=shadow::dynamic_bid(0.45,cfg.target_edge).unwrap();
    let events=[
        QuoteTouch{t_ms:0,pm_best_ask:bid+0.01,pm_best_bid:bid,pm_bid_size:100.0},
        KalshiBook{t_ms:10,asks:vec![(0.45,5.0)]},
        TradePrint{t_ms:200,px:bid,qty:1.0},
        CancelReq{t_ms:500}];
    for r in simulate_replay(&events,&cfg) {assert_eq!(r.fills,0,"{r:?}");}
}

#[test]
fn withdraw_when_hedge_depth_disappears() {
    let cfg=SimConfig::default();
    let bid=shadow::dynamic_bid(0.45,cfg.target_edge).unwrap();
    let events=[
        KalshiBook{t_ms:0,asks:vec![(0.45,5.0)]},
        KalshiBook{t_ms:100,asks:vec![]},
        TradePrint{t_ms:400,px:bid,qty:10.0},
        CancelReq{t_ms:700}];
    for r in simulate_replay(&events,&cfg) {assert_eq!(r.fills,0,"{r:?}");}
}

#[test]
fn retry_quote_after_initial_unusable_depth() {
    let cfg=SimConfig::default();
    let bid=shadow::dynamic_bid(0.45,cfg.target_edge).unwrap();
    let events=[
        KalshiBook{t_ms:0,asks:vec![(0.45,0.5)]},
        KalshiBook{t_ms:100,asks:vec![(0.45,5.0)]},
        TradePrint{t_ms:400,px:bid,qty:10.0},
        CancelReq{t_ms:700}];
    for r in simulate_replay(&events,&cfg) {assert!(r.fills>0,"{r:?}");}
}
#[test]
fn stale_depth_triggers_withdrawal() {
    let cfg=SimConfig::default();
    let bid=shadow::dynamic_bid(0.45,cfg.target_edge).unwrap();
    let events=[
        KalshiBook{t_ms:0,asks:vec![(0.45,5.0)]},
        TradePrint{t_ms:1500,px:bid,qty:10.0},
        CancelReq{t_ms:2000}];
    for r in simulate_replay(&events,&cfg) {assert_eq!(r.fills,0,"{r:?}");}
}
