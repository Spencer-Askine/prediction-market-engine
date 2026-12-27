//! Independent R8 audit regression tests (reviewer-authored, not part of the R8 kit).
//! Tests named ind_bug_* assert the desired safe invariant and are expected to FAIL on R8 where a defect exists.
//! Tests named ind_char_* characterize current R8 behavior (expected to PASS) that the audit reports as a risk.
//! Tests named ind_ok_* are adversarial probes that R8 is expected to survive.
use super::*;
use crate::tm::SEC;

fn cfg() -> MakerCfg {
    MakerCfg { enabled: true, dry_run: true, min_edge_pct: 0.02, max_order_usd: 2.0, max_open_orders: 3,
        max_open_usd: 6.0, min_kalshi_depth_mult: 1.25, cancel_before_expiry_s: 180.0, exclude_15m: true }
}
fn inp(mid: &str, slug: &str, k_age: f64) -> PairQuoteInput {
    PairQuoteInput { match_id: mid.into(), pm_slug: slug.into(), kalshi_ticker: format!("KX-{mid}"), pm_yes: true,
        kalshi_yes: false, k_ask: 0.55, k_ask_size: 50.0, pm_bid: Some(0.35), pm_ask: Some(0.44),
        k_age_ms: k_age, pm_age_ms: 50.0, settle_utc: 1800 * SEC }
}
fn mgr_with(quotes: &[(&str, &str, &str, &str)], t: f64) -> MakerManager {
    // (match_id, slug, idem, venue order id)
    let mut m = MakerManager::new(cfg(), 100);
    m.on_private_ws_connected();
    for (mid, slug, idem, oid) in quotes {
        let idem_s = idem.to_string();
        let a = m.on_pair_book(&inp(mid, slug, 50.0), 0, t, move || idem_s);
        assert_eq!(a.len(), 1, "expected a PostOrder for {mid}");
        if !oid.is_empty() { m.on_post_ack(idem, Some(oid.to_string()), true, false, false, false, t + 10.0); }
    }
    m
}
fn ev(id: &str, slug: &str, state: &str, cum: f64, avg: Option<f64>) -> PmOrderEvt {
    PmOrderEvt { order_side: None, order_intent: None, order_qty: None, id: id.into(), slug: slug.into(), state: state.into(), cum_qty: cum, leaves_qty: 0.0,
        avg_px: avg, last_shares: 0.0, last_px: None, exec_type: String::new(), is_snapshot: false, reject_reason: None }
}
fn hedged(a: &[MakerAction]) -> f64 {
    a.iter().map(|x| if let MakerAction::HedgeFill { fill_qty, .. } = x { *fill_qty } else { 0.0 }).sum()
}

/// Cancel-vs-fill race: venue delivers CANCELED (cum=1) and then a late execution report (cum=2) for the same order.
/// R8 only latches circuit_broken_why: it neither hedges the extra contract nor pauses / emits CancelAll, and the
/// extra contract never enters unhedged accounting. Desired: hedge it, or trip the full breaker (paused + CancelAll).
#[test]
fn ind_bug_late_fill_after_terminal_cancel_must_trip_full_breaker() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa"), ("B", "slug-b", "ib", "ob")], 1000.0);
    let qa = m.quotes["A"].qty;
    assert!(qa >= 2.0, "need qty>=2, got {qa}");
    let a1 = m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_PARTIALLY_FILLED", 1.0, Some(0.36)), 1100.0);
    assert_eq!(hedged(&a1), 1.0);
    m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_CANCELED", 1.0, Some(0.36)), 1200.0);
    assert!(!m.quotes.contains_key("A"));
    let late = m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_CANCELED", 2.0, Some(0.36)), 1300.0);
    let hedged_extra = hedged(&late) >= 1.0;
    let full_breaker = m.paused && late.iter().any(|x| matches!(x, MakerAction::CancelAll { .. }))
        && late.iter().any(|x| matches!(x, MakerAction::CancelOrder { order_id, .. } if order_id == "ob"));
    assert!(m.circuit_broken_why.is_some(), "late conflict not detected at all");
    assert!(hedged_extra || full_breaker,
        "late extra fill latched silently: paused={} actions={:?} (other market B still {:?})", m.paused, late, m.quotes.get("B").map(|q| q.state));
}

/// maker_ms() starts at 0 on first use. on_pair_book stores last_kalshi_rx_ms = max(now_ms - k_age, 0),
/// so a book that is already 1.9 s old at now_ms=100 is recorded as received at t=0. on_tick then under-reports its age
/// by 1.8 s and keeps the quote resting on a Kalshi book that is >2 s (MAX_QUOTE_AGE_MS) stale.
#[test]
fn ind_bug_startup_monotonic_clamp_hides_stale_kalshi_book() {
    let mut m = MakerManager::new(cfg(), 100);
    m.on_private_ws_connected();
    assert_eq!(m.on_pair_book(&inp("A", "slug-a", 1900.0), 0, 100.0, || "ia".into()).len(), 1);
    m.on_post_ack("ia", Some("oa".into()), true, false, false, false, 150.0);
    // True Kalshi age at now_ms=1200 is 1900 + 1100 = 3000 ms > 2000 ms.
    let a = m.on_tick(0, 1200.0);
    assert!(a.iter().any(|x| matches!(x, MakerAction::CancelOrder { reason: "kalshi_feed_stale", .. })),
        "stale Kalshi book (3.0 s) not cancelled; last_kalshi_rx_ms={}", m.quotes["A"].last_kalshi_rx_ms);
}

/// The original 01 patch documents that EXECUTION_TYPE_CANCELED frames omit cumQuantity. R8 parsed that as NaN and
/// tripped the sticky breaker + venue-wide CancelAll on every routine cancel. R9: no breaker; the quote moves to
/// Verifying (blocks new risk) and an off-loop GET /v1/order/{id} is requested. A clean reply settles the quote.
#[test]
fn ind_fix_cancel_without_cum_verifies_then_settles_cleanly() {
    let mut m = mgr_with(&[("A", "btc-hourly-100k", "ia", "oa")], 1000.0);
    let raw = br#"{"orderSubscriptionUpdate":{"execution":{"type":"EXECUTION_TYPE_CANCELED","order":{"id":"oa","marketSlug":"btc-hourly-100k","quantity":2,"leavesQuantity":0,"state":"ORDER_STATE_CANCELED"}}}}"#;
    let mut acts = vec![];
    for e in crate::feeds::parse_pm_private_frame(raw) { acts.extend(m.on_order_evt(&e, 1200.0)); }
    assert!(m.circuit_broken_why.is_none(), "{:?}", m.circuit_broken_why);
    assert!(!acts.iter().any(|x| matches!(x, MakerAction::CancelAll { .. })), "{acts:?}");
    assert!(acts.iter().any(|x| matches!(x, MakerAction::VerifyOrder { order_id, .. } if order_id == "oa")), "{acts:?}");
    assert_eq!(m.quotes["A"].state, QuoteState::Verifying);
    assert!(m.risk_blocked(), "new risk must wait for verification");
    // A duplicate frame while verifying does not re-request.
    for e in crate::feeds::parse_pm_private_frame(raw) { assert!(m.on_order_evt(&e, 1210.0).is_empty()); }
    assert!(m.on_tick(0, 1200.0 + 4_000.0).is_empty());
    let a = m.on_verify_result("oa", Ok(ev("oa", "btc-hourly-100k", "ORDER_STATE_CANCELED", 0.0, None)), 1300.0);
    assert!(a.is_empty(), "{a:?}");
    assert!(!m.quotes.contains_key("A") && m.circuit_broken_why.is_none() && !m.risk_blocked());
    assert_eq!(m.settled_intents, vec![("ia".to_string(), "oa".to_string())]);
    // Later duplicate cancel frames without totals are ignored (no late-conflict breaker).
    for e in crate::feeds::parse_pm_private_frame(raw) { assert!(m.on_order_evt(&e, 1400.0).is_empty()); }
    assert!(m.circuit_broken_why.is_none());
}

/// quantity == our qty and leavesQuantity == quantity proves zero fills: accepted without a REST round trip.
#[test]
fn ind_fix_cancel_without_cum_proven_by_leaves_is_accepted() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    let q = m.quotes["A"].qty;
    let raw = format!(r#"{{"orderSubscriptionUpdate":{{"execution":{{"type":"EXECUTION_TYPE_CANCELED","order":{{"id":"oa","marketSlug":"slug-a","quantity":{q},"leavesQuantity":{q},"state":"ORDER_STATE_CANCELED"}}}}}}}}"#);
    let mut acts = vec![];
    for e in crate::feeds::parse_pm_private_frame(raw.as_bytes()) { acts.extend(m.on_order_evt(&e, 1200.0)); }
    assert!(acts.is_empty(), "{acts:?}");
    assert!(!m.quotes.contains_key("A") && m.circuit_broken_why.is_none());
}

/// Verification that reveals a fill the WS never reported: never auto-trade it. Full breaker, CancelAll on the
/// other quotes, the inventory is booked as unhedged and the journal intent is NOT retired.
#[test]
fn ind_fix_verify_unexpected_fill_fails_closed_and_books_unhedged() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa"), ("B", "slug-b", "ib", "ob")], 1000.0);
    let px = m.quotes["A"].pm_px;
    let mut e = ev("oa", "slug-a", "ORDER_STATE_CANCELED", f64::NAN, None);
    e.exec_type = "EXECUTION_TYPE_CANCELED".into();
    assert!(matches!(m.on_order_evt(&e, 1100.0).as_slice(), [MakerAction::VerifyOrder { .. }]));
    let a = m.on_verify_result("oa", Ok(ev("oa", "slug-a", "ORDER_STATE_CANCELED", 1.0, Some(0.36))), 1200.0);
    assert_eq!(hedged(&a), 0.0);
    assert!(m.paused && m.circuit_broken_why.as_deref().is_some_and(|w| w.starts_with("verify_found_unreported_fill")));
    assert!(a.iter().any(|x| matches!(x, MakerAction::CancelAll { .. })));
    assert!(a.iter().any(|x| matches!(x, MakerAction::CancelOrder { order_id, .. } if order_id == "ob")));
    assert!(a.iter().any(|x| matches!(x, MakerAction::RecordUnhedged { qty, usd, .. } if (*qty - 1.0).abs() < 1e-9 && (*usd - px).abs() < 1e-6)), "{a:?}");
    assert!(m.settled_intents.is_empty(), "intent must stay in the journal for manual reconciliation");
    // A later WS frame with the same total is not double counted.
    let again = m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_CANCELED", 1.0, Some(0.36)), 1300.0);
    assert!(!again.iter().any(|x| matches!(x, MakerAction::RecordUnhedged { .. } | MakerAction::HedgeFill { .. })), "{again:?}");
}

/// Verification failure, an inconclusive reply (no cumQuantity) and a verification timeout all fail closed.
#[test]
fn ind_fix_verify_failure_inconclusive_or_timeout_trip_breaker() {
    let start = |m: &mut MakerManager| {
        let e = ev("oa", "slug-a", "ORDER_STATE_CANCELED", f64::NAN, None);
        assert!(matches!(m.on_order_evt(&e, 1100.0).as_slice(), [MakerAction::VerifyOrder { .. }]));
    };
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    start(&mut m);
    m.on_verify_result("oa", Err("HTTP 500".into()), 1200.0);
    assert!(m.paused && m.circuit_broken_why.as_deref().is_some_and(|w| w.starts_with("order_verify_failed")));
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    start(&mut m);
    m.on_verify_result("oa", Ok(ev("oa", "slug-a", "ORDER_STATE_CANCELED", f64::NAN, None)), 1200.0);
    assert!(m.circuit_broken_why.as_deref().is_some_and(|w| w.starts_with("order_verify_inconclusive")));
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    start(&mut m);
    m.on_verify_result("oa", Ok(ev("oa", "slug-other", "ORDER_STATE_CANCELED", 0.0, None)), 1200.0);
    assert!(m.circuit_broken_why.as_deref().is_some_and(|w| w.starts_with("order_verify_inconclusive")));
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    start(&mut m);
    m.on_tick(0, 1100.0 + 5_001.0);
    assert!(m.circuit_broken_why.as_deref().is_some_and(|w| w.starts_with("order_verify_timeout")), "{:?}", m.circuit_broken_why);
}

/// Side spellings are normalized case-insensitively (BID/BUY/ORDER_SIDE_BUY/ORDER_SIDE_BID/...): real fills hedge.
#[test]
fn ind_fix_side_spellings_normalized_and_hedged() {
    for side in ["bid", "BUY", "ORDER_SIDE_BID", "order_side_buy", " Bid "] {
        let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
        let q = m.quotes["A"].qty;
        let mut e = ev("oa", "slug-a", "ORDER_STATE_FILLED", q, Some(0.36));
        e.order_side = Some(side.into());
        let a = m.on_order_evt(&e, 1100.0);
        assert_eq!(hedged(&a), q.floor(), "side={side}");
        assert!(m.circuit_broken_why.is_none(), "side={side}: {:?}", m.circuit_broken_why);
    }
}

fn no_quote_mgr() -> MakerManager {
    let mut m = MakerManager::new(cfg(), 100);
    m.on_private_ws_connected();
    let mut i = inp("A", "slug-a", 50.0);
    i.pm_yes = false;
    i.kalshi_yes = true;
    assert_eq!(m.on_pair_book(&i, 0, 1000.0, || "ia".into()).len(), 1, "expected a NO PostOrder");
    m.on_post_ack("ia", Some("oa".into()), true, false, false, false, 1010.0);
    m
}

/// A NO quote (posted as v2 ASK) reported as ORDER_SIDE_BUY + ORDER_INTENT_BUY_SHORT, or as ASK, hedges.
#[test]
fn ind_fix_no_quote_buy_short_intent_hedges() {
    for (side, intent) in [(Some("ORDER_SIDE_BUY"), Some("ORDER_INTENT_BUY_SHORT")), (Some("ASK"), None), (Some("ORDER_SIDE_SELL"), Some("buy_short")), (None, Some("ORDER_INTENT_BUY_SHORT"))] {
        let mut m = no_quote_mgr();
        let q = m.quotes["A"].qty;
        let mut e = ev("oa", "slug-a", "ORDER_STATE_FILLED", q, Some(0.64));
        e.order_side = side.map(String::from);
        e.order_intent = intent.map(String::from);
        let a = m.on_order_evt(&e, 1100.0);
        assert_eq!(hedged(&a), q.floor(), "side={side:?} intent={intent:?}");
        assert!(m.circuit_broken_why.is_none(), "{:?}", m.circuit_broken_why);
    }
}

/// A genuine side/intent mismatch on a real fill still halts, but now books the PM inventory as unhedged exposure.
#[test]
fn ind_fix_side_mismatch_halts_and_books_unhedged() {
    let cases: [(Option<&str>, Option<&str>, bool); 4] = [
        (Some(""), None, true), (Some("ORDER_SIDE_SELL"), None, true),
        (Some("ORDER_SIDE_BUY"), Some("ORDER_INTENT_BUY_LONG"), false), (Some("BUY"), Some("ORDER_INTENT_SELL_LONG"), true),
    ];
    for (side, intent, yes_quote) in cases {
        let mut m = if yes_quote { mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0) } else { no_quote_mgr() };
        let q = m.quotes["A"].qty;
        let mut e = ev("oa", "slug-a", "ORDER_STATE_FILLED", q, Some(0.36));
        e.order_side = side.map(String::from);
        e.order_intent = intent.map(String::from);
        let a = m.on_order_evt(&e, 1100.0);
        assert_eq!(hedged(&a), 0.0);
        assert_eq!(m.circuit_broken_why.as_deref(), Some("bound_order_market_mismatch"), "side={side:?} intent={intent:?}");
        assert!(m.paused && a.iter().any(|x| matches!(x, MakerAction::CancelAll { .. })));
        assert!(a.iter().any(|x| matches!(x, MakerAction::RecordUnhedged { qty, key, .. } if (*qty - q).abs() < 1e-9 && key == "mk-unh-oa")), "{a:?}");
    }
}

/// Late fill after a terminal cancel books exactly the excess (evt.cum - terminal total) as unhedged, once.
#[test]
fn ind_fix_late_fill_books_excess_as_unhedged_once() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa"), ("B", "slug-b", "ib", "ob")], 1000.0);
    let px = m.quotes["A"].pm_px;
    m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_PARTIALLY_FILLED", 1.0, Some(0.36)), 1100.0);
    m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_CANCELED", 1.0, Some(0.36)), 1200.0);
    let late = m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_CANCELED", 2.0, Some(0.36)), 1300.0);
    assert_eq!(hedged(&late), 0.0);
    assert!(late.iter().any(|x| matches!(x, MakerAction::RecordUnhedged { qty, usd, key, .. }
        if (*qty - 1.0).abs() < 1e-9 && (*usd - px).abs() < 1e-6 && key == "mk-late-oa")), "{late:?}");
    let dup = m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_CANCELED", 2.0, Some(0.36)), 1400.0);
    assert!(dup.is_empty(), "duplicate late frame must not re-book: {dup:?}");
}

/// L4: a duplicate venue order id must never leave the second quote stuck in Submitting.
#[test]
fn ind_fix_duplicate_binding_never_leaves_quote_submitting() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa"), ("B", "slug-b", "ib", "")], 1000.0);
    m.on_post_ack("ib", Some("oa".into()), true, false, false, false, 1100.0);
    assert_eq!(m.circuit_broken_why.as_deref(), Some("duplicate_order_binding"));
    assert_ne!(m.quotes["B"].state, QuoteState::Submitting);
    assert!(m.risk_blocked());
}

/// M2: WS-proven terminal intents are retired even while a breaker is latched; a persistence failure keeps them.
#[test]
fn ind_fix_settled_intents_retire_while_breaker_active() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa"), ("B", "slug-b", "ib", "ob")], 1000.0);
    m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_CANCELED", 0.0, None), 1100.0);
    m.trip_circuit_breaker(1150.0, "test_breaker".into());
    m.on_order_evt(&ev("ob", "slug-b", "ORDER_STATE_CANCELED", 0.0, None), 1200.0);
    assert!(m.risk_blocked());
    let mut retired = vec![];
    let a = m.drain_settled_intents(1300.0, |k, o| { retired.push((k.to_string(), o.to_string())); true });
    assert!(a.is_empty());
    assert_eq!(retired, vec![("ia".to_string(), "oa".to_string()), ("ib".to_string(), "ob".to_string())]);
    assert!(m.settled_intents.is_empty());
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_CANCELED", 0.0, None), 1100.0);
    m.drain_settled_intents(1200.0, |_, _| false);
    assert_eq!(m.settled_intents.len(), 1, "failed retirement keeps the intent");
    assert_eq!(m.circuit_broken_why.as_deref(), Some("maker_close_persistence"));
}

/// L1 companion: with the offset maker clock a fresh book right after startup is not cancelled as stale.
#[test]
fn ind_fix_fresh_book_at_startup_not_stale() {
    let mut m = MakerManager::new(cfg(), 100);
    m.on_private_ws_connected();
    assert_eq!(m.on_pair_book(&inp("A", "slug-a", 100.0), 0, 1_000_000_000.0, || "ia".into()).len(), 1);
    m.on_post_ack("ia", Some("oa".into()), true, false, false, false, 1_000_000_050.0);
    assert!(m.on_tick(0, 1_000_001_000.0).is_empty());
}

/// A foreign order (e.g. our own taker IOC) on the same slug while the maker POST is ambiguous (Unknown, unbound) is
/// buffered as evidence; after 10 s it trips unbound_fill_timeout even though the fill is not ours.
#[test]
fn ind_char_foreign_fill_while_maker_unknown_trips_breaker() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "")], 1000.0);
    m.on_post_ack("ia", None, false, false, false, false, 1500.0); // ambiguous -> Unknown
    m.on_order_evt(&ev("taker-1", "slug-a", "ORDER_STATE_FILLED", 1.0, Some(0.40)), 1600.0);
    m.on_tick(0, 11_700.0);
    assert_eq!(m.circuit_broken_why.as_deref(), Some("unbound_fill_timeout"));
}

#[test]
fn ind_ok_pre_ack_fill_is_replayed_and_hedged_once() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "")], 1000.0);
    let q = m.quotes["A"].qty;
    for t in [1100.0, 1101.0] { m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_FILLED", q, Some(0.36)), t); }
    let a = m.on_post_ack("ia", Some("oa".into()), true, false, false, false, 1200.0);
    assert_eq!(hedged(&a), q.floor());
    let again = m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_FILLED", q, Some(0.36)), 1300.0);
    assert_eq!(hedged(&again), 0.0);
    assert!(m.circuit_broken_why.is_none(), "{:?}", m.circuit_broken_why);
}

#[test]
fn ind_ok_out_of_order_and_duplicate_partials_never_double_hedge() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    let q = m.quotes["A"].qty;
    assert!(q >= 3.0, "qty {q}");
    let mut total = 0.0;
    for (cum, t) in [(2.0, 1100.0), (1.0, 1101.0), (2.0, 1102.0), (2.0, 1103.0)] {
        total += hedged(&m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_PARTIALLY_FILLED", cum, Some(0.36)), t));
    }
    total += hedged(&m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_FILLED", q, Some(0.36)), 1200.0));
    assert_eq!(total, q.floor());
    assert!(m.circuit_broken_why.is_none(), "{:?}", m.circuit_broken_why);
}

#[test]
fn ind_ok_split_hedges_never_exceed_max_order_usd() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    let q = m.quotes["A"].qty;
    let mut spent = 0.0;
    for i in 1..=(q as i64) {
        let st = if i as f64 >= q { "ORDER_STATE_FILLED" } else { "ORDER_STATE_PARTIALLY_FILLED" };
        for a in m.on_order_evt(&ev("oa", "slug-a", st, i as f64, Some(0.36)), 1100.0 + i as f64) {
            if let MakerAction::HedgeFill { fill_qty, max_kalshi_px, .. } = a {
                spent += fill_qty * max_kalshi_px + kalshi_max_fee(fill_qty, max_kalshi_px);
            }
        }
    }
    assert!(spent <= 2.0 + 1e-9, "worst-case Kalshi spend {spent} > $2 leg cap");
}

#[test]
fn ind_ok_wrong_market_or_overfill_never_hedges() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    let q = m.quotes["A"].qty;
    assert_eq!(hedged(&m.on_order_evt(&ev("oa", "slug-b", "ORDER_STATE_FILLED", q, Some(0.36)), 1100.0)), 0.0);
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    assert_eq!(hedged(&m.on_order_evt(&ev("oa", "slug-a", "ORDER_STATE_FILLED", q + 1.0, Some(0.36)), 1100.0)), 0.0);
    assert!(m.risk_blocked());
}

#[test]
fn ind_ok_duplicate_binding_and_conflicting_ack_halt() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa"), ("B", "slug-b", "ib", "")], 1000.0);
    m.on_post_ack("ib", Some("oa".into()), true, false, false, false, 1100.0);
    assert_eq!(m.circuit_broken_why.as_deref(), Some("duplicate_order_binding"));
    let mut m = mgr_with(&[("A", "slug-a", "ia", "oa")], 1000.0);
    m.on_post_ack("ia", Some("other".into()), true, false, false, false, 1100.0);
    assert_eq!(m.circuit_broken_why.as_deref(), Some("conflicting_duplicate_ack"));
}

#[test]
fn ind_ok_unknown_quote_blocks_all_new_risk() {
    let mut m = mgr_with(&[("A", "slug-a", "ia", "")], 1000.0);
    m.on_post_ack("ia", None, false, false, false, false, 1100.0);
    assert!(m.risk_blocked());
    assert!(m.on_pair_book(&inp("B", "slug-b", 50.0), 0, 1200.0, || "ib".into()).is_empty());
}

/// Hot-path cost probe (ignored): decision-side MakerManager calls that R8 added to the taker book path.
#[test]
#[ignore]
fn ind_bench_hot_path_overheads() {
    let m = mgr_with(&[("A", "slug-a", "ia", "oa"), ("B", "slug-b", "ib", "ob"), ("C", "slug-c", "ic", "")], 1000.0);
    let n = 2_000_000u32;
    let t = std::time::Instant::now();
    let mut k = 0u32;
    for _ in 0..n { if std::hint::black_box(&m).risk_blocked() { k += 1; } }
    let per = t.elapsed().as_nanos() as f64 / n as f64;
    println!("IND_BENCH risk_blocked: {per:.1} ns/call (3 quotes) k={k}");
}
