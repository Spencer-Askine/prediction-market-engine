//! Unit tests for every venue limit in risk.rs (values from the pt129 config: $2 leg cap incl. max fee, $1 unwind loss,
//! $5 daily losses both venues, $10 unhedged for <= 10 s, 300 orders/day, 1 order/s, 3-tick collar, no resends).
use crate::config::{FullCfg, VenueCfg};
use crate::risk::*;

fn cfgs() -> (VenueCfg, VenueCfg) {
    let c = FullCfg::from_json(&std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/spec-py-snapshot/config.json")).unwrap()).unwrap();
    (c.kalshi, c.pm_us)
}
fn bbo(bid: f64, ask: f64, ts: f64) -> Bbo { Bbo { bid: Some(bid), ask: Some(ask), ts: Some(ts) } }

#[test]
fn kalshi_leg_cap_counts_max_fee() {
    let (k, _) = cfgs();
    // 6 x 0.30 = 1.80 + max fee ceil(0.07*6*0.3*0.7)=0.09 -> 1.89 ok; 7 x 0.28 = 1.96 + 0.10 -> 2.06 refused
    let ok = validate_kalshi(&k, "T", true, 0.30, 6.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.29, 0.30, 100.0)), None, None, 100.0).unwrap();
    assert!((ok.cost - 1.89).abs() < 1e-9, "{:?}", ok);
    let e = validate_kalshi(&k, "T", true, 0.28, 7.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.27, 0.28, 100.0)), None, None, 100.0).unwrap_err();
    assert!(matches!(e, RiskErr::Limit(_)), "{:?}", e);
}

#[test]
fn kalshi_whole_contracts_tif_and_sells() {
    let (k, _) = cfgs();
    let b = bbo(0.29, 0.30, 1.0);
    assert!(matches!(validate_kalshi(&k, "T", true, 0.30, 1.5, TifK::Ioc, Act::Buy, Purp::Entry, Some(&b), None, None, 1.0), Err(RiskErr::Value(_))));
    assert!(matches!(validate_kalshi(&k, "T", true, 0.30, 1.0, TifK::Gtc, Act::Buy, Purp::Entry, Some(&b), None, None, 1.0), Err(RiskErr::Value(_))));
    assert!(matches!(validate_kalshi(&k, "T", true, 0.30, 1.0, TifK::Ioc, Act::Sell, Purp::Entry, Some(&b), None, None, 1.0), Err(RiskErr::Value(_))));
    assert!(matches!(validate_kalshi(&k, "", true, 0.30, 1.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&b), None, None, 1.0), Err(RiskErr::Value(_))));
}

#[test]
fn collar_stale_and_blind_bbo() {
    let (k, _) = cfgs();
    // limit 4 ticks over the ask -> refused; 3 ticks -> ok
    assert!(matches!(validate_kalshi(&k, "T", true, 0.34, 1.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.29, 0.30, 1.0)), None, None, 1.0), Err(RiskErr::Collar(_))));
    assert!(validate_kalshi(&k, "T", true, 0.33, 1.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.29, 0.30, 1.0)), None, None, 1.0).is_ok());
    // stale BBO
    assert!(matches!(validate_kalshi(&k, "T", true, 0.30, 1.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.29, 0.30, 1.0)), None, None, 1.0 + k.max_bbo_age_s + 1.0), Err(RiskErr::Collar(_))));
    // no BBO at all
    if k.require_bbo { assert!(matches!(validate_kalshi(&k, "T", true, 0.30, 1.0, TifK::Ioc, Act::Buy, Purp::Entry, None, None, None, 1.0), Err(RiskErr::Collar(_)))); }
    // buying NO at 0.70 = selling YES at 0.30: collar vs the YES bid
    assert!(validate_kalshi(&k, "T", false, 0.70, 1.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.30, 0.31, 1.0)), None, None, 1.0).is_ok());
    assert!(matches!(validate_kalshi(&k, "T", false, 0.75, 1.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.30, 0.31, 1.0)), None, None, 1.0), Err(RiskErr::Collar(_))));
}

#[test]
fn unwind_loss_cap_one_dollar() {
    let (k, _) = cfgs();
    // held 5 @ 0.40, unwind sell at 0.25: loss 0.75 + max fee -> ok; at 0.20: 1.00 + fee -> over $1
    let b = bbo(0.25, 0.26, 1.0);
    assert!(validate_kalshi(&k, "T", true, 0.25, 5.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&b), Some(0.40), None, 1.0).is_ok());
    let b = bbo(0.20, 0.21, 1.0);
    assert!(matches!(validate_kalshi(&k, "T", true, 0.20, 5.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&b), Some(0.40), None, 1.0), Err(RiskErr::Limit(_))));
    // unwind without entry price is refused (cannot enforce the cap)
    assert!(matches!(validate_kalshi(&k, "T", true, 0.25, 5.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&bbo(0.25, 0.26, 1.0)), None, None, 1.0), Err(RiskErr::Value(_))));
    // unwind must be an IOC sell
    assert!(matches!(validate_kalshi(&k, "T", true, 0.25, 5.0, TifK::Fok, Act::Sell, Purp::Unwind, Some(&bbo(0.25, 0.26, 1.0)), Some(0.4), None, 1.0), Err(RiskErr::Value(_))));
}

#[test]
fn pm_fok_disabled_and_halts() {
    let (_, p) = cfgs();
    let e = validate_pm(&p, "s", true, 0.5, 1.0, TifK::Fok, Act::Buy, Purp::Entry, Some(&bbo(0.49, 0.5, 1.0)), None, None, p.theta, 1.0).unwrap_err();
    assert_eq!(e, RiskErr::FokDisabled);
    assert!(e.halts());
    assert!(matches!(validate_pm(&p, "s", true, 0.5, 1.0, TifK::Gtc, Act::Buy, Purp::Entry, Some(&bbo(0.49, 0.5, 1.0)), None, None, p.theta, 1.0), Err(RiskErr::Value(_))));
    let ok = validate_pm(&p, "s", true, 0.5, 3.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.49, 0.5, 1.0)), None, None, p.theta, 1.0).unwrap();
    assert!(ok.cost <= 2.0 + 1e-9);
    assert!(matches!(validate_pm(&p, "s", true, 0.5, 4.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.49, 0.5, 1.0)), None, None, p.theta, 1.0), Err(RiskErr::Limit(_))));
    let m = Market { status: Some("MARKET_STATUS_HALTED".into()), ..Default::default() };
    assert!(matches!(validate_pm(&p, "s", true, 0.5, 1.0, TifK::Ioc, Act::Buy, Purp::Entry, Some(&bbo(0.49, 0.5, 1.0)), None, Some(&m), p.theta, 1.0), Err(RiskErr::Limit(_))));
}

#[test]
fn daily_orders_losses_and_unhedged_shared() {
    let (k, _) = cfgs();
    assert_eq!(k.max_orders_per_day, 300);
    let mut me = VenueState::default();
    let mut peer = VenueState::default();
    // 300 orders/day per venue
    me.roll("2026-12-14"); me.orders_today = 300;
    assert!(matches!(risk_state_checks(&k, &mut me, &mut [&mut peer], "2026-12-14", Purp::Hedge, 1.0, 0.0), Err(RiskErr::Limit(_))));
    // new day resets
    assert!(risk_state_checks(&k, &mut me, &mut [&mut peer], "2026-12-15", Purp::Entry, 1.0, 0.0).is_ok());
    // $5 losses across BOTH venues stop entries (losses only; gains do not offset), hedges/unwinds still allowed
    me.record_pnl(-3.0); me.record_pnl(2.5); peer.record_pnl(-2.0);
    assert!((me.losses_today - 3.0).abs() < 1e-9);
    assert!(matches!(risk_state_checks(&k, &mut me, &mut [&mut peer], "2026-12-15", Purp::Entry, 1.0, 0.0), Err(RiskErr::Limit(_))));
    assert!(risk_state_checks(&k, &mut me, &mut [&mut peer], "2026-12-15", Purp::Unwind, 1.0, 0.0).is_ok());
    // unhedged: $10 total cap and 10 s max age, both venues
    let mut a = VenueState::default(); let mut b = VenueState::default();
    a.open_unhedged("t1", 6.0, 100.0); b.open_unhedged("t2", 3.0, 100.0);
    assert!(risk_state_checks(&k, &mut a, &mut [&mut b], "2026-12-15", Purp::Entry, 1.0, 101.0).is_ok());
    assert!(matches!(risk_state_checks(&k, &mut a, &mut [&mut b], "2026-12-15", Purp::Entry, 1.5, 101.0), Err(RiskErr::Limit(_))));
    assert!(matches!(risk_state_checks(&k, &mut a, &mut [&mut b], "2026-12-15", Purp::Entry, 0.1, 110.5), Err(RiskErr::Limit(_))));
    a.close_unhedged("t1"); b.close_unhedged("t2");
    assert!(risk_state_checks(&k, &mut a, &mut [&mut b], "2026-12-15", Purp::Entry, 2.0, 111.0).is_ok());
}

#[test]
fn one_order_per_second_slot() {
    let (k, _) = cfgs();
    let mut st = VenueState::default();
    assert_eq!(slot_wait_s(&k, &st, 10.0), 0.0);
    st.last_order_wall = Some(10.0);
    assert!((slot_wait_s(&k, &st, 10.3) - 0.7).abs() < 1e-9);
    assert_eq!(slot_wait_s(&k, &st, 11.0), 0.0);
}

#[test]
fn live_gate_and_kill_grace() {
    let (k, _) = cfgs();
    let g = |live, en, arm: Option<&'static str>, kill: Option<f64>, exit: bool, unresolved| GateIn { live, live_enabled: en, arm_text: arm, arm_phrase: "ARM", keys_loaded: true, kill_age_s: kill, exit_purpose: exit, et_date: "2026-12-14", unresolved };
    assert!(live_gate(&k, &g(false, true, Some("ARM"), None, false, 0)).is_err());
    assert!(live_gate(&k, &g(true, false, Some("ARM"), None, false, 0)).is_err());
    assert!(live_gate(&k, &g(true, true, None, None, false, 0)).is_err());
    assert!(live_gate(&k, &g(true, true, Some("nope"), None, false, 0)).is_err());
    let open = live_gate(&k, &g(true, true, Some("ARM"), None, false, 0));
    if k.resume_after_live_until || "2026-12-14" < k.live_until.as_str() { assert!(open.is_ok(), "{:?}", open); }
    // kill file: entries stop at once; exits allowed only within the 12 s grace
    assert_eq!(live_gate(&k, &g(true, true, Some("ARM"), Some(1.0), false, 0)), Err(RiskErr::Kill));
    if open.is_ok() {
        assert!(k.exit_grace_s >= 12.0 - 1e-9);
        assert!(live_gate(&k, &g(true, true, Some("ARM"), Some(k.exit_grace_s - 0.5), true, 0)).is_ok());
        assert_eq!(live_gate(&k, &g(true, true, Some("ARM"), Some(k.exit_grace_s + 0.5), true, 0)), Err(RiskErr::Kill));
        // an unresolved (ambiguous) order blocks everything
        assert!(live_gate(&k, &g(true, true, Some("ARM"), None, false, 1)).is_err());
    }
}

#[test]
fn ambiguous_orders_are_never_resent() {
    let (k, p) = cfgs();
    assert_eq!((k.max_resends, k.max_same_key_resends, p.max_resends, p.max_same_key_resends), (0, 0, 0, 0));
    assert_eq!(classify(None, None), Outcome::Ambiguous);
    assert_eq!(classify(Some(503), None), Outcome::Ambiguous);
    assert_eq!(classify(Some(408), None), Outcome::Ambiguous);
    assert_eq!(classify(Some(201), None), Outcome::Ok);
    assert_eq!(classify(Some(429), None), Outcome::RateLimited);
    assert_eq!(classify(Some(409), Some("order_already_exists")), Outcome::Dup);
    assert_eq!(classify(Some(400), Some("bad")), Outcome::Reject);
    assert_eq!(after_ambiguous(true, 0), AfterAmbiguous::Resolved);
    assert_eq!(after_ambiguous(false, 0), AfterAmbiguous::KillAndStop);
    assert_eq!(after_ambiguous(false, 5), AfterAmbiguous::KillAndStop); // even if a config ever allowed resends
}

// ---------------------------------------------------------------- r22: emergency unwind collar
#[test]
fn r22_emergency_unwind_allowed_beyond_collar_within_cap() {
    let (k, p) = cfgs();
    assert_eq!(k.collar_ticks, 3);
    // Kalshi: held YES @ 0.86, bid 0.85; sell 1 @ 0.75 = 10 ticks below the bid, loss ~0.11 + fee <= $1 -> allowed
    let b = bbo(0.85, 0.87, 1.0);
    assert!(validate_kalshi(&k, "T", true, 0.75, 1.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&b), Some(0.86), None, 1.0).is_ok());
    assert!(collar_for(&k, Some(&b), Act::Sell, true, 0.75, 0.01, 1.0, Purp::Unwind).is_ok());
    // PM US YES sell 10 ticks below the bid
    assert!(validate_pm(&p, "s", true, 0.75, 1.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&b), Some(0.86), None, p.theta, 1.0).is_ok());
    // PM US NO sell: NO bid = 1 - YES ask; selling NO @ 0.05 while NO bid is 0.15 (YES ask 0.85) is 10 ticks through
    let bn = bbo(0.13, 0.85, 1.0);
    assert!(validate_pm(&p, "s", false, 0.05, 1.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&bn), Some(0.15), None, p.theta, 1.0).is_ok());
    // Kalshi NO unwind likewise
    assert!(validate_kalshi(&k, "T", false, 0.05, 1.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&bn), Some(0.15), None, 1.0).is_ok());
    // the BBO freshness / presence checks still apply to unwinds
    assert!(matches!(collar_for(&k, Some(&bbo(0.85, 0.87, 1.0)), Act::Sell, true, 0.75, 0.01, 1.0 + k.max_bbo_age_s + 1.0, Purp::Unwind), Err(RiskErr::Collar(_))));
    if k.require_bbo { assert!(matches!(collar_for(&k, None, Act::Sell, true, 0.75, 0.01, 1.0, Purp::Unwind), Err(RiskErr::Collar(_)))); }
    // venue bounds still apply: YES price outside 0.01..0.99 refused
    assert!(validate_pm(&p, "s", true, 0.005, 1.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&b), Some(0.86), None, p.theta, 1.0).is_err());
}

#[test]
fn r22_emergency_unwind_rejected_over_unwind_cap() {
    let (k, p) = cfgs();
    assert_eq!(k.unwind_cap_usd, 1.0);
    // held 5 @ 0.40, sell 5 @ 0.15 = 10 ticks below bid 0.25: loss 1.25 + fee > $1 -> refused by the cap
    let b = bbo(0.25, 0.26, 1.0);
    assert!(matches!(validate_kalshi(&k, "T", true, 0.15, 5.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&b), Some(0.40), None, 1.0), Err(RiskErr::Limit(_))));
    assert!(matches!(validate_pm(&p, "s", true, 0.15, 5.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&b), Some(0.40), None, p.theta, 1.0), Err(RiskErr::Limit(_))));
    // unwind without entry_price still refused
    assert!(matches!(validate_pm(&p, "s", true, 0.15, 1.0, TifK::Ioc, Act::Sell, Purp::Unwind, Some(&b), None, None, p.theta, 1.0), Err(RiskErr::Value(_))));
}

#[test]
fn r22_entry_and_hedge_still_rejected_beyond_collar() {
    let (k, p) = cfgs();
    // buy YES 4 ticks above the ask
    let b = bbo(0.29, 0.30, 1.0);
    for purp in [Purp::Entry, Purp::Hedge] {
        assert!(matches!(validate_kalshi(&k, "T", true, 0.34, 1.0, TifK::Ioc, Act::Buy, purp, Some(&b), None, None, 1.0), Err(RiskErr::Collar(_))), "{:?}", purp);
        assert!(matches!(validate_pm(&p, "s", true, 0.34, 1.0, TifK::Ioc, Act::Buy, purp, Some(&b), None, None, p.theta, 1.0), Err(RiskErr::Collar(_))), "{:?}", purp);
        assert!(validate_kalshi(&k, "T", true, 0.33, 1.0, TifK::Ioc, Act::Buy, purp, Some(&b), None, None, 1.0).is_ok());
        assert!(validate_pm(&p, "s", true, 0.33, 1.0, TifK::Ioc, Act::Buy, purp, Some(&b), None, None, p.theta, 1.0).is_ok());
        // buy NO: NO price 0.75 = YES 0.25, 4 ticks below YES bid 0.29
        assert!(matches!(validate_kalshi(&k, "T", false, 0.75, 1.0, TifK::Ioc, Act::Buy, purp, Some(&b), None, None, 1.0), Err(RiskErr::Collar(_))));
        assert!(matches!(collar_for(&k, Some(&b), Act::Buy, false, 0.25, 0.01, 1.0, purp), Err(RiskErr::Collar(_))));
    }
    // plain collar() keeps the strict band
    assert!(matches!(collar(&k, Some(&b), Act::Buy, true, 0.34, 0.01, 1.0), Err(RiskErr::Collar(_))));
}
