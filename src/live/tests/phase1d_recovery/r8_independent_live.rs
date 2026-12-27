//! Independent R8 audit regression tests for the PM journal (reviewer-authored).
use super::*;

/// Legacy reserve_entry_order() is still public. It now writes an unbound "slot-*" pending record that is never in
/// active_makers, so the very next live_gate() closes for every purpose (taker included) until manual reconciliation.
#[test]
fn ind_char_legacy_slot_reservation_closes_live_gate_for_taker() {
    let dir = TmpDir::new("indslot");
    let C::P(mut p) = setup(&dir, false) else { panic!() };
    let (ok0, why0) = p.live_gate(Some(Purp::Entry), None);
    assert!(ok0, "precondition: gate open ({why0})");
    assert!(p.reserve_entry_order());
    let (ok, why) = p.live_gate(Some(Purp::Entry), None);
    assert!(!ok && why.contains("unresolved placements"), "gate={ok} {why}");
}

/// A maker intent reserved before a crash is never auto-resolved after restart, and blocks live trading for both paths.
#[test]
fn ind_char_restart_with_maker_intent_requires_manual_reconcile() {
    let dir = TmpDir::new("indrestart");
    {
        let C::P(mut p) = setup(&dir, false) else { panic!() };
        assert!(p.reserve_maker("pmmk-crash", serde_json::json!({"slug":"A","pm_yes":true,"qty":2,"yes_px":0.34})));
        assert!(p.update_maker("pmmk-crash", Some("venue-1"), false));
    }
    let C::P(mut p2) = setup(&dir, false) else { panic!() };
    let r = p2.reconcile_startup();
    assert!(r.as_ref().map_or(true, |(_, u, _)| *u >= 1), "{r:?}");
    let (ok, why) = p2.live_gate(Some(Purp::Entry), None);
    assert!(!ok, "gate must stay closed after restart with an unresolved maker intent: {why}");
    println!("IND restart gate reason: {why}");
    assert!(!p2.update_maker("pmmk-crash", Some("venue-1"), true), "restarted process must not retire a pre-crash intent");
}

/// Durable retirement failure keeps the intent (no silent loss of the write-ahead record).
#[test]
fn ind_ok_retire_failure_keeps_intent() {
    let dir = TmpDir::new("indretire");
    let C::P(mut p) = setup(&dir, false) else { panic!() };
    assert!(p.reserve_maker("k1", serde_json::json!({"slug":"A","pm_yes":true,"qty":2,"yes_px":0.34})));
    p.state.borrow_mut().path = Some(dir.0.join("missing_dir/state.json"));
    assert!(!p.update_maker("k1", Some("o1"), true));
    assert!(p.state.borrow().d.pending.contains_key("k1"));
    assert!(!p.reserve_maker("k2", serde_json::json!({"slug":"B"})), "reservation must fail closed after a journal fault");
}

/// Journal fsync cost on this filesystem (ignored bench). R8 adds two more save_checked() calls per maker post
/// (ACK binding and terminal retirement) on the single-threaded event loop that also runs the taker decision path.
#[test]
#[ignore]
fn ind_bench_maker_journal_fsync_on_event_loop() {
    let dir = TmpDir::new("indbench");
    let C::P(p) = setup(&dir, false) else { panic!() };
    p.state.borrow_mut().fsync = true;
    for i in 0..5 { p.state.borrow_mut().d.pending.insert(format!("k{i}"), serde_json::json!({"slug":"A","maker":true,"qty":2})); }
    let mut v = vec![];
    for _ in 0..300 {
        let t = std::time::Instant::now();
        p.state.borrow_mut().save_checked().unwrap();
        v.push(t.elapsed().as_secs_f64() * 1e6);
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!("IND_BENCH save_checked(fsync) us: median={:.0} p90={:.0} p99={:.0} max={:.0}", v[150], v[270], v[297], v[299]);
}

struct Rec(Rc<RefCell<Vec<String>>>);
impl Transport for Rec {
    fn call(&mut self, m: &str, _h: &str, p: &str, _hd: &[(String, String)], _b: Option<&[u8]>, _t: f64) -> Result<Resp, NetErr> {
        self.0.borrow_mut().push(format!("{m} {p}"));
        Err(NetErr("recorded".into()))
    }
}
fn kclient(tmp: &TmpDir) -> (KalshiClient, Rc<RefCell<Vec<String>>>) {
    let (cfg, raw) = venue_cfg(&spec_cfg(), "kalshi", &tmp.0, &json!({}));
    let clk = Rc::new(FakeClock::new(1797638400.0));
    std::fs::write(tmp.0.join("ARMED"), raw["arm_phrase"].as_str().unwrap()).unwrap();
    let calls = Rc::new(RefCell::new(vec![]));
    let k = KalshiClient::new(Mode::Live, cfg, KExtra::from_json(&raw), "external-api.kalshi.com", Some(ksigner()), Box::new(Rec(calls.clone())), clk).unwrap();
    (k, calls)
}

/// Risk-reducing cancels must never depend on journal persistence. R8 changed Kalshi cancel_checked() from save() to
/// save_checked()? before the DELETE, so after a disk-full / journal fault the venue cancel is never sent (also used by
/// the open-order sweep at kalshi.rs ~817). Desired: DELETE is still attempted, and the fault still closes the gate.
#[test]
fn ind_bug_kalshi_cancel_skipped_when_journal_faulted() {
    let tmp = TmpDir::new("indkcancel");
    let (mut k, calls) = kclient(&tmp);
    k.state.borrow_mut().path = Some(tmp.0.join("missing_dir/kalshi_state.json"));
    let r = k.cancel("ord-1", "KXTEST-1");
    let sent = calls.borrow().iter().any(|c| c.starts_with("DELETE"));
    assert!(sent, "cancel returned {r:?} without sending DELETE; calls={:?}", calls.borrow());
    assert!(k.state.borrow().save_faulted.is_some(), "journal fault must stay latched");
    let (ok, why) = k.live_gate(Some(Purp::Entry), None);
    assert!(!ok && why.contains("journal persistence failed"), "gate must close for new risk: {ok} {why}");
}

/// The emergency open-order sweep (kill) still sends every DELETE while the journal is faulted.
#[test]
fn ind_fix_kalshi_kill_sweep_cancels_despite_journal_fault() {
    let tmp = TmpDir::new("indksweep");
    let (mut k, calls) = kclient(&tmp);
    for o in ["o1", "o2"] { k.state.borrow_mut().d.open_orders.insert(o.into(), json!({"ticker": "KXTEST-1"})); }
    k.state.borrow_mut().path = Some(tmp.0.join("missing_dir/kalshi_state.json"));
    let out = k.kill("test sweep");
    assert_eq!(out.len(), 2);
    let deletes = calls.borrow().iter().filter(|c| c.starts_with("DELETE")).count();
    assert_eq!(deletes, 2, "calls={:?}", calls.borrow());
}

fn fok_res(tif: &'static str) -> OrderResult {
    OrderResult { venue: "kalshi", tif, req_qty: 2.0, limit_price: 0.5, yes_limit: 0.5, yes_no: "yes", action: "buy",
        purpose: "hedge", slug: "KXTEST-1".into(), idem_key: "cid-1".into(), ..Default::default() }
}

/// Seen live (v12b, maker-hedge FOK no-fill): order_id missing. With FOK + terminal canceled/expired + 0 filled
/// it is a clean no-fill (no halt, nothing to cancel).
#[test]
fn ind_fix_kalshi_fok_no_fill_without_id_is_clean() {
    for st in ["canceled", "expired"] {
        let tmp = TmpDir::new("indfok");
        let (mut k, calls) = kclient(&tmp);
        let body = json!({"order_id": null, "fill_count": "0.00", "remaining_count": "2.00", "status": st});
        let r = k.from_create(fok_res("fill_or_kill"), &body).expect("clean FOK no-fill");
        assert_eq!(r.status, "no_fill");
        assert_eq!(r.filled_qty, Some(0.0));
        assert!(calls.borrow().is_empty(), "nothing to cancel: {:?}", calls.borrow());
        assert!(!k.tripped);
    }
}

/// Any other missing-id reply with remaining > 0 stays Ambiguous: IOC, non-terminal, partially filled, no status.
#[test]
fn ind_fix_kalshi_missing_id_otherwise_stays_ambiguous() {
    let cases = [
        ("immediate_or_cancel", json!({"fill_count": "0.00", "remaining_count": "2.00", "status": "canceled"})),
        ("fill_or_kill", json!({"fill_count": "0.00", "remaining_count": "2.00", "status": "resting"})),
        ("fill_or_kill", json!({"fill_count": "0.00", "remaining_count": "2.00"})),
        ("fill_or_kill", json!({"fill_count": "1.00", "remaining_count": "1.00", "status": "canceled"})),
        ("fill_or_kill", json!({"fill_count": "0.00", "remaining_count": "2.00", "status": "executed"})),
    ];
    for (tif, body) in cases {
        let tmp = TmpDir::new("indfokamb");
        let (mut k, _) = kclient(&tmp);
        let r = k.from_create(fok_res(tif), &body);
        assert!(matches!(r, Err(CErr::Ambiguous(_))), "tif={tif} body={body} -> {r:?}");
    }
}

/// M3: with the fsync deferred to the post worker, the reservation is on disk (unsynced) before enqueue, the
/// worker sync target is the journal, and sync_journal() makes it durable (and fails closed on a missing file).
#[test]
fn ind_fix_deferred_maker_fsync_keeps_write_ahead() {
    let dir = TmpDir::new("inddefer");
    let C::P(mut p) = setup(&dir, false) else { panic!() };
    p.state.borrow_mut().fsync = true;
    assert!(p.maker_journal_sync_path().is_none(), "not deferred unless the live maker wires the worker");
    p.maker_defer_fsync = true;
    assert!(p.reserve_maker("k1", serde_json::json!({"slug":"A","pm_yes":true,"qty":2,"yes_px":0.34})));
    let path = p.maker_journal_sync_path().expect("worker must fsync before the POST");
    crate::live::pstate::sync_journal(&path).unwrap();
    let disk = PState::load(Some(path.clone()), "test").unwrap();
    assert!(disk.d.pending.contains_key("k1"), "write-ahead intent must be on disk before the wire POST");
    assert!(crate::live::pstate::sync_journal(&dir.0.join("missing/state.json")).is_err());
    assert!(p.update_maker("k1", Some("v1"), false));
    assert!(p.update_maker("k1", Some("v1"), true));
    assert!(!PState::load(Some(path), "test").unwrap().d.pending.contains_key("k1"));
}

/// The cancel worker's GET /v1/order/{id} reply parser: missing totals stay NaN (inconclusive), errors are errors.
#[test]
fn ind_fix_verify_reply_parser_fails_closed() {
    use crate::live::maker_worker::parse_verify_reply;
    let ok = parse_verify_reply(200, &json!({"order": {"id": "o1", "marketSlug": "s", "state": "ORDER_STATE_CANCELED", "cumQuantity": "0", "intent": "ORDER_INTENT_BUY_SHORT"}})).unwrap();
    assert_eq!((ok.id.as_str(), ok.cum_qty, ok.order_intent.as_deref()), ("o1", 0.0, Some("ORDER_INTENT_BUY_SHORT")));
    let nan = parse_verify_reply(200, &json!({"order": {"id": "o1", "marketSlug": "s", "state": "ORDER_STATE_CANCELED"}})).unwrap();
    assert!(nan.cum_qty.is_nan());
    assert!(parse_verify_reply(404, &json!({})).is_err());
    assert!(parse_verify_reply(200, &json!({"nope": 1})).is_err());
}
