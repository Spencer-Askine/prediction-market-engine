//! Order clients over the real keep-alive HTTP code against local mock servers (loopback only; no venue is contacted).
//!  * replay: the parity scenarios run again over real sockets with the real clock; results, request sequence, bodies,
//!    state and kill file must still equal the Python expected output, and every signed request must verify.
//!  * failure paths: 2.5 s timeout, dropped connection, 429 single POST, chunked bodies, PM FOK refused with no request,
//!    journal written before the order bytes leave, throttle kept across a restart.
//!  * mock_order_latency (ignored; run in release): place() round trip over loopback.
use super::clock::{Clock, SysClock};
use super::common::*;
use super::http::KeepAlive;
use super::kalshi::{KExtra, KalshiClient};
use super::mock::*;
use super::pm::{PExtra, PmClient, API_HOST, GATEWAY_HOST};
use super::pstate::PState;
use super::tests::*;
use serde_json::{json, Value};
use std::cell::RefCell;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const KHOST: &str = "external-api.kalshi.com";

fn now_wall() -> f64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64() }
fn kserver() -> MockServer { MockServer::start(Some((ksigner().ed_public().unwrap(), "KALSHI-ACCESS-TIMESTAMP", "KALSHI-ACCESS-SIGNATURE"))) }
fn pserver() -> MockServer { MockServer::start(Some((psigner().ed_public().unwrap(), "X-PM-Timestamp", "X-PM-Signature"))) }

enum C { K(KalshiClient), P(PmClient) }
impl C {
    fn place(&mut self, q: &PlaceReq) -> Result<OrderResult, CErr> { match self { C::K(k) => k.place(q), C::P(p) => p.place(q) } }
    fn st(&self) -> Rc<RefCell<PState>> { match self { C::K(k) => k.state.clone(), C::P(p) => p.state.clone() } }
    fn set_peer(&mut self, p: Peer) { match self { C::K(k) => k.peers = vec![p], C::P(c) => c.peers = vec![p] } }
}

fn client(venue: &str, srv: &MockServer, dir: &Path, over: &Value, arm: Option<String>) -> C {
    let doc = spec_cfg();
    let (cfg, raw) = venue_cfg(&doc, venue, dir, over);
    if let Some(a) = arm {
        let txt = if a.is_empty() { raw["arm_phrase"].as_str().unwrap().to_string() } else { a };
        std::fs::write(dir.join("ARMED"), format!("{}\n", txt)).unwrap();
    }
    let clk: Rc<dyn Clock> = Rc::new(SysClock::new());
    if venue == "kalshi" {
        let mut ka = KeepAlive::new(vec![KHOST], "pmr-test", 30.0);
        ka.redirect_plain(KHOST, srv.addr);
        C::K(KalshiClient::new(Mode::Live, cfg, KExtra::from_json(&raw), KHOST, Some(ksigner()), Box::new(ka), clk).unwrap())
    } else {
        let mut ka = KeepAlive::new(vec![API_HOST, GATEWAY_HOST], "pmr-test", 30.0);
        ka.redirect_plain(API_HOST, srv.addr);
        ka.redirect_plain(GATEWAY_HOST, srv.addr);
        C::P(PmClient::new(Mode::Live, cfg, PExtra::from_json(&raw), Some(psigner()), Box::new(ka), clk).unwrap())
    }
}

#[derive(Clone, Copy)]
enum Net { Hang, Drop }

fn run_on_mock(sc: &Value, timeout: f64, net: Net) -> Option<(Vec<Value>, MockServer)> {
    let tmp = TmpDir::new("mock");
    let venue = sc["venue"].as_str().unwrap();
    let pre = sc["pre"].clone();
    let srv = if venue == "kalshi" { kserver() } else { pserver() };
    let mut over = if sc["cfg"].is_object() { sc["cfg"].clone() } else { json!({}) };
    over["http_timeout_s"] = json!(timeout);
    let arm = if pre.get("arm").and_then(|x| x.as_bool()).unwrap_or(true) { Some(pre.get("arm_text").and_then(|x| x.as_str()).unwrap_or("").to_string()) } else { None };
    let mut c = client(venue, &srv, &tmp.0, &over, arm);
    let wall = now_wall();
    let peer = seed_state(&c.st(), &pre, wall);
    c.set_peer(peer);
    let kill_content = pre.get("kill").map(|k| k["content"].as_str().unwrap().to_string());
    if let Some(k) = pre.get("kill") {
        let kf = tmp.0.join("KILL");
        std::fs::write(&kf, k["content"].as_str().unwrap()).unwrap();
        set_mtime(&kf, wall - k["age"].as_f64().unwrap());
    }
    let mut outs = vec![];
    for step in sc["steps"].as_array().unwrap() {
        if step["op"] == "advance" {
            let s = step["s"].as_f64().unwrap();
            if s > 3.0 { return None; }
            std::thread::sleep(Duration::from_secs_f64(s));
            outs.push(json!({"op": "advance"}));
            continue;
        }
        srv.clear();
        for x in step["script"].as_array().unwrap() {
            let r = if x[2] == "neterr" { match net { Net::Hang => Reply::Hang(((timeout + 0.7) * 1000.0) as u64), Net::Drop => Reply::Drop } }
                    else { json_reply(x[2].as_u64().unwrap() as u16, x[3].clone()) };
            srv.route(x[0].as_str().unwrap(), x[1].as_str().unwrap(), vec![r]);
        }
        let q = place_req(&step["args"], now_wall());
        let mut o = json!({"op": "place"});
        match c.place(&q) {
            Ok(r) => { o["ok"] = json!(true); o["res"] = res_json(&r); }
            Err(e) => { o["ok"] = json!(false); o["err"] = json!(e.class()); o["msg"] = json!(e.msg()); }
        }
        let log = srv.log();
        for r in &log { assert_ne!(r.sig_ok, Some(false), "{}: bad signature on {} {}", sc["name"], r.method, r.path); }
        o["reqs"] = Value::Array(log.iter().map(|r| json!([r.method, r.path, if r.body.is_empty() { Value::Null } else { serde_json::from_str::<Value>(&r.body).unwrap_or(Value::String(r.body.clone())) }])).collect());
        o["unused_script"] = json!(srv.st.lock().unwrap().routes.iter().filter(|r| !r.queue.is_empty()).count());
        let st = c.st(); let s = st.borrow();
        o["state"] = json!({"orders_today": s.d.orders_today, "losses_today": s.d.losses_today,
            "unhedged": s.d.unhedged.iter().map(|(k, v)| (k.clone(), json!(v.usd))).collect::<serde_json::Map<String, Value>>(),
            "pending": s.d.pending.keys().cloned().collect::<Vec<_>>(), "open_orders": s.d.open_orders.keys().cloned().collect::<Vec<_>>()});
        let kf = tmp.0.join("KILL");
        o["killed"] = json!(kf.exists() && kill_content.as_ref().map_or(true, |kc| std::fs::read_to_string(&kf).unwrap_or_default() != *kc));
        outs.push(o);
    }
    Some((outs, srv))
}

/// Python expected step, reduced to what does not depend on the fake clock or the host name
fn reduce_expected(e: &Value) -> Value {
    let mut o = e.clone();
    if let Some(m) = o.as_object_mut() {
        m.remove("slept");
        m.remove("msg");
        if let Some(r) = m.get_mut("res").and_then(|r| r.as_object_mut()) { r.remove("notes"); }
        if let Some(s) = m.get_mut("state").and_then(|r| r.as_object_mut()) { s.remove("last_order_wall"); }
        if let Some(rs) = m.get_mut("reqs").and_then(|r| r.as_array_mut()) {
            for q in rs.iter_mut() {
                let p = q[1].as_str().unwrap();
                let p = no_min_ts(&p[p.find('/').unwrap()..]);
                *q = json!([q[0], p, q[2]]);
            }
        }
    }
    o
}
fn reduce_got(g: &Value) -> Value {
    let mut o = g.clone();
    if let Some(r) = o.get_mut("res").and_then(|r| r.as_object_mut()) { r.remove("notes"); }
    if let Some(m) = o.as_object_mut() { m.remove("msg"); }
    if let Some(rs) = o.get_mut("reqs").and_then(|r| r.as_array_mut()) { for q in rs.iter_mut() { let p = no_min_ts(q[1].as_str().unwrap()); q[1] = json!(p); } }
    o
}
/// lookups ask for orders since (wall - 60 s); the wall differs between the fake and the real clock
fn no_min_ts(p: &str) -> String {
    match p.find("min_ts=") { None => p.to_string(), Some(i) => { let j = p[i + 7..].find('&').map(|k| i + 7 + k).unwrap_or(p.len()); format!("{}min_ts=T{}", &p[..i], &p[j..]) } }
}

fn posts(got: &[Value]) -> usize { got.iter().filter_map(|o| o["reqs"].as_array()).flatten().filter(|q| q[0] == "POST").count() }

fn load() -> (Value, Value) {
    let doc: Value = serde_json::from_str(&std::fs::read_to_string(fix("scenarios.json")).unwrap()).unwrap();
    let exp: Value = serde_json::from_str(&std::fs::read_to_string(fix("expected.json")).unwrap()).unwrap();
    (doc, exp)
}
fn scenario<'a>(doc: &'a Value, name: &str) -> &'a Value { doc["scenarios"].as_array().unwrap().iter().find(|s| s["name"] == name).unwrap() }

fn check_against_python(name: &str, got: &[Value], exp: &Value) -> Option<String> {
    let e = exp[name].as_array().unwrap();
    if e.len() != got.len() { return Some(format!("{}: {} steps vs {}", name, got.len(), e.len())); }
    for (i, (g, x)) in got.iter().zip(e).enumerate() {
        if let Some(d) = diff(&reduce_got(g), &reduce_expected(x), &format!("{}[{}]", name, i)) { return Some(d); }
    }
    None
}

#[test]
fn mock_replay_matches_python() {
    let (doc, exp) = load();
    let (mut same, mut skipped, mut bad) = (0, vec![], vec![]);
    for sc in doc["scenarios"].as_array().unwrap() {
        let name = sc["name"].as_str().unwrap();
        // clock-pinned scenarios (date guard, Thursday maintenance) only make sense with the fake clock
        if !sc["expect_diff"].is_null() || name.contains("date_guard") || name.contains("maintenance") { skipped.push(name.to_string()); continue; }
        match run_on_mock(sc, 0.6, Net::Hang) {
            None => skipped.push(name.to_string()),
            Some((got, _)) => match check_against_python(name, &got, &exp) { None => same += 1, Some(d) => bad.push(d) },
        }
    }
    eprintln!("mock replay: {} scenarios match Python over real sockets; skipped {:?}", same, skipped);
    for b in &bad { eprintln!("{}", b); }
    assert!(bad.is_empty(), "{} mock replay mismatches", bad.len());
    assert!(same >= 55);
}

#[test]
fn mock_timeout_at_2_5s_never_resends() {
    let (doc, exp) = load();
    for name in ["k_timeout_lookup_empty_ambiguous", "k_timeout_lookup_found_filled", "p_neterr_ambiguous"] {
        let t0 = Instant::now();
        let (got, srv) = run_on_mock(scenario(&doc, name), 2.5, Net::Hang).unwrap();
        let dt = t0.elapsed().as_secs_f64();
        assert!(check_against_python(name, &got, &exp).is_none(), "{:?}", check_against_python(name, &got, &exp));
        let py_slept: f64 = exp[name].as_array().unwrap().iter().filter_map(|x| x["slept"].as_f64()).sum();
        assert!(dt >= 2.5 && dt < 2.5 + py_slept + 1.0, "{} took {:.2}s (timeout 2.5 + Python backoff {:.2})", name, dt, py_slept);
        let _ = srv;
        assert_eq!(posts(&got), 1, "{}: order POSTed more than once", name);
    }
}

#[test]
fn mock_dropped_connection_on_order_is_not_resent() {
    let (doc, exp) = load();
    for name in ["k_timeout_lookup_empty_ambiguous", "k_timeout_lookup_found_filled", "p_neterr_ambiguous"] {
        let (got, srv) = run_on_mock(scenario(&doc, name), 2.5, Net::Drop).unwrap();
        assert!(check_against_python(name, &got, &exp).is_none(), "{:?}", check_against_python(name, &got, &exp));
        let _ = srv;
        assert_eq!(posts(&got), 1, "{}", name);
    }
}

fn kroutes(srv: &MockServer) {
    srv.route_full("GET", "/trade-api/v2/markets/*", vec![], Some(json_reply(200, json!({"market": {"ticker": "KXBTCD-26DEC1417-T104999.99", "status": "active", "exchange_index": 2, "price_ranges": [{"start": "0.0000", "end": "1.0000", "step": "0.0100"}]}}))), None);
    srv.route_full("GET", "/trade-api/v2/exchange/status", vec![], Some(json_reply(200, json!({"exchange_active": true, "trading_active": true, "exchange_index_statuses": [{"exchange_index": 2, "exchange_active": true, "trading_active": true}]}))), None);
    srv.route_full("GET", "/trade-api/v2/portfolio/balance", vec![], Some(json_reply(200, json!({"balance_dollars": "500.0"}))), None);
}
fn kfill(id: &str) -> Value { json!({"order_id": id, "fill_count": "2.00", "remaining_count": "0.00", "average_fill_price": "0.4500", "average_fee_paid": "0.0174"}) }
fn kreq(tif: &str, purpose: &str, idem: &str) -> PlaceReq {
    place_req(&json!({"mkt": "KXBTCD-26DEC1417-T104999.99", "yes_no": "yes", "price": 0.45, "count": 2, "tif": tif, "action": "buy", "purpose": purpose,
        "bbo": {"bid": null, "ask": 0.45, "ts_ago": 0.2}, "entry_price": null, "market": null, "intent_id": "t1", "category": "crypto", "idem": idem}), now_wall())
}

#[test]
fn mock_keepalive_signed_and_journal_before_send() {
    let tmp = TmpDir::new("ka");
    let srv = kserver();
    kroutes(&srv);
    let sd = tmp.0.join("state");
    let seen = Arc::new(AtomicU32::new(0));
    let (sd2, seen2) = (sd.clone(), seen.clone());
    let hook: Hook = Arc::new(move |r: &Req| {
        let cid = serde_json::from_str::<Value>(&r.body).ok().and_then(|b| b["client_order_id"].as_str().map(String::from)).unwrap_or_default();
        let on_disk = std::fs::read_dir(&sd2).unwrap().filter_map(|e| std::fs::read_to_string(e.unwrap().path()).ok()).any(|t| !cid.is_empty() && t.contains(&cid));
        if on_disk { seen2.fetch_add(1, Ordering::SeqCst); }
    });
    srv.route_full("POST", "/trade-api/v2/portfolio/events/orders", vec![], Some(Reply::Chunked(201, kfill("ko-1").to_string())), Some(hook));
    let mut c = client("kalshi", &srv, &tmp.0, &json!({}), Some(String::new()));
    let r1 = c.place(&kreq("fill_or_kill", "entry", "pmpk-0000000000000000000000b1")).unwrap();
    let r2 = c.place(&kreq("immediate_or_cancel", "hedge", "pmpk-0000000000000000000000b2")).unwrap();
    assert_eq!((r1.status.as_str(), r2.status.as_str()), ("filled", "filled"));
    assert_eq!(seen.load(Ordering::SeqCst), 2, "journal entry must be on disk before the order bytes are sent");
    assert!(c.st().borrow().d.pending.is_empty());
    let log = srv.log();
    assert!(log.iter().filter(|r| r.path.contains("/portfolio/")).all(|r| r.sig_ok == Some(true)));
    assert_eq!(srv.conns.load(Ordering::SeqCst), 1, "one keep-alive connection for every request");
    let posts: Vec<&Req> = log.iter().filter(|r| r.method == "POST").collect();
    let gap = posts[1].at.duration_since(posts[0].at).as_secs_f64();
    assert!(gap >= 0.98, "orders 1/s: gap {:.3}", gap);
    let b: Value = serde_json::from_str(&posts[0].body).unwrap();
    assert_eq!(b["time_in_force"], "fill_or_kill");
    let b: Value = serde_json::from_str(&posts[1].body).unwrap();
    assert_eq!(b["time_in_force"], "immediate_or_cancel");
}

#[test]
fn mock_throttle_survives_restart() {
    let tmp = TmpDir::new("thr");
    let srv = kserver();
    kroutes(&srv);
    srv.route("POST", "/trade-api/v2/portfolio/events/orders", vec![json_reply(201, kfill("ko-1")), json_reply(201, kfill("ko-2"))]);
    {
        let mut c = client("kalshi", &srv, &tmp.0, &json!({}), Some(String::new()));
        c.place(&kreq("fill_or_kill", "entry", "pmpk-0000000000000000000000c1")).unwrap();
    }
    let mut c = client("kalshi", &srv, &tmp.0, &json!({}), None);
    c.place(&kreq("immediate_or_cancel", "hedge", "pmpk-0000000000000000000000c2")).unwrap();
    let posts: Vec<Req> = srv.log().into_iter().filter(|r| r.method == "POST").collect();
    assert_eq!(posts.len(), 2);
    assert!(posts[1].at.duration_since(posts[0].at).as_secs_f64() >= 0.98, "restart must not reset the 1 order/s limit");
}

#[test]
fn mock_429_is_one_post_both_venues() {
    let (doc, _) = load();
    for name in ["k_429_no_resend", "p_429_no_resend"] {
        let (got, srv) = run_on_mock(scenario(&doc, name), 2.5, Net::Hang).unwrap();
        let _ = srv;
        assert_eq!(posts(&got), 1, "{}", name);
        assert_eq!(got[0]["res"]["status"], "rejected", "{}", name);
        assert_eq!(got[0]["res"]["retryable"], true, "{}", name);
    }
}

#[test]
fn mock_pm_fok_refused_without_any_request() {
    let tmp = TmpDir::new("fok");
    let srv = pserver();
    let mut c = client("pm", &srv, &tmp.0, &json!({}), Some(String::new()));
    let (doc, _) = load();
    let sc = scenario(&doc, "p_fok_refused");
    let e = c.place(&place_req(&sc["steps"][0]["args"], now_wall())).unwrap_err();
    assert_eq!(e.class(), "FOKDisabledError");
    assert!(e.halts());
    assert!(srv.log().is_empty(), "no bytes may reach Polymarket for a FOK order");
}

fn pct(v: &mut Vec<f64>, p: f64) -> f64 { v.sort_by(|a, b| a.partial_cmp(b).unwrap()); v[((v.len() as f64 - 1.0) * p).round() as usize] }

#[test]
#[ignore]
fn mock_order_latency() {
    // cargo test --release --features mock --lib mock_order_latency -- --ignored --nocapture
    let tmp = TmpDir::new("lat");
    let srv = kserver();
    kroutes(&srv);
    srv.route_full("POST", "/trade-api/v2/portfolio/events/orders", vec![], Some(json_reply(201, kfill("ko-x"))), None);
    let mut c = client("kalshi", &srv, &tmp.0, &json!({"orders_per_s": 100000, "reads_per_s": 100000, "max_orders_per_day": 1000000}), Some(String::new()));
    let n = 320;
    let (mut place, mut post) = (vec![], vec![]);
    for i in 0..n {
        let q = kreq("immediate_or_cancel", "hedge", &format!("pmpk-{:024x}", 0xd000 + i));
        let n0 = srv.log().len();
        let t0 = Instant::now();
        let r = c.place(&q).unwrap();
        let dt = t0.elapsed().as_secs_f64() * 1e6;
        assert_eq!(r.status.as_str(), "filled");
        if i >= 20 { place.push(dt); }
        let log = srv.log();
        if let Some(p) = log[n0..].iter().find(|r| r.method == "POST") { if i >= 20 { post.push(p.at.duration_since(t0).as_secs_f64() * 1e6); } }
        c.st().borrow_mut().d.unhedged.clear();
        c.st().borrow_mut().d.losses_today = 0.0;
        if let C::K(k) = &mut c { k.bench_reset_throttle(); }
    }
    let mut p2 = place.clone(); let mut q2 = post.clone();
    eprintln!("place() over loopback mock, {} orders: median {:.0} us, p99 {:.0} us; place() start -> POST received by mock: median {:.0} us, p99 {:.0} us; connections {}",
        place.len(), pct(&mut place, 0.5), pct(&mut p2, 0.99), pct(&mut post, 0.5), pct(&mut q2, 0.99), srv.conns.load(Ordering::SeqCst));
}



/// End to end on mocks: a live leg 1 (Kalshi FOK) and hedge (PM US IOC) through LiveExec and the real clients over
/// signature-checking loopback venues, then the trade alert to a loopback Discord. The alert's "leg 1 / hedge" ms come
/// from the exchange fill times the venues reported (Kalshi ts_ms, PM US execution transactTime), and the order ids
/// are the venue ids, exactly as pt129's ExecEngine._rec_order / timing.trade_rec.
#[test]
fn e2e_live_orders_to_alert_timing() {
    use super::liveexec::{Client as LC, LiveExec};
    use crate::engine::{Action, Bbo as EB, OrderReq, Purpose, Tif, VenueExec};
    use crate::notify::*;
    let (kt, pt) = (TmpDir::new("e2ek"), TmpDir::new("e2ep"));
    let (ks, ps) = (kserver(), pserver());
    let C::K(k) = client("kalshi", &ks, &kt.0, &json!({}), Some(String::new())) else { panic!() };
    let C::P(p) = client("pm", &ps, &pt.0, &json!({}), Some(String::new())) else { panic!() };
    let book = Rc::new(RefCell::new(AlertBook::default()));
    let mut kx = LiveExec::new(LC::K(Box::new(k)), Some("crypto".into()), Box::new(|_| {}));
    let mut px = LiveExec::new(LC::P(Box::new(p)), None, Box::new(|_| {}));
    kx.alerts = Some(book.clone()); px.alerts = Some(book.clone());
    let t0 = (now_wall() * 1000.0).floor() / 1000.0; // detection time, whole ms like the engine record
    let kmk = "KXBTCD-26DEC1417-T104999.99";
    ks.route("GET", &format!("/trade-api/v2/markets/{}", kmk), vec![json_reply(200, json!({"market": {"ticker": kmk, "status": "active", "exchange_index": 2, "price_ranges": [{"start": "0.0000", "end": "1.0000", "step": "0.0100"}]}}))]);
    ks.route("GET", "/trade-api/v2/exchange/status", vec![json_reply(200, json!({"exchange_active": true, "trading_active": true, "exchange_index_statuses": [{"exchange_index": 2, "exchange_active": true, "trading_active": true}]}))]);
    ks.route("GET", "/trade-api/v2/portfolio/balance", vec![json_reply(200, json!({"balance_dollars": "50.0"}))]);
    ks.route("POST", "/trade-api/v2/portfolio/events/orders", vec![json_reply(201, json!({"order_id": "ko-1", "fill_count": "2.00", "remaining_count": "0.00", "average_fill_price": "0.4500", "average_fee_paid": "0.0174", "ts_ms": ((t0 + 0.142) * 1000.0).round() as i64}))]);
    let pmk = "btc-up-dec14-1700";
    let iso = |w: f64| format!("{}Z", crate::tm::fmt_ms(crate::tm::from_secs_f(w)).replace(' ', "T"));
    ps.route("GET", &format!("/v1/market/slug/{}", pmk), vec![json_reply(200, json!({"market": {"slug": pmk, "status": "MARKET_STATUS_OPEN", "orderPriceMinTickSize": 0.01, "minimumTradeQty": 1}}))]);
    ps.route("GET", "/v1/account/balances", vec![json_reply(200, json!({"balances": [{"currency": "USD", "buyingPower": 50.0, "currentBalance": 50.0}]}))]);
    ps.route("POST", "/v1/orders", vec![json_reply(200, json!({"id": "pm-1", "executions": [{"type": "EXECUTION_TYPE_FILL", "transactTime": iso(t0 + 0.391), "lastShares": "2", "lastPx": {"value": "0.55", "currency": "USD"},
        "order": {"id": "pm-1", "marketSlug": pmk, "state": "ORDER_STATE_FILLED", "cumQuantity": "2", "avgPx": {"value": "0.55", "currency": "USD"}}}]}))]);
    let q1 = OrderReq { attempt_id: "t-e2e", m: 0, market: Some(kmk), stage: "leg1", side: "Yes", yes: Some(true), price: 0.45, qty: 2.0, tif: Tif::Fok, action: Action::Buy,
        purpose: Purpose::Entry, quote_t: None, entry_price: None, bbo: Some(EB { bid: None, ask: Some(0.45), ts: Some(now_wall() - 0.5) }) };
    let r1 = kx.order(&q1).expect("kalshi leg 1");
    assert_eq!((r1.status.as_str(), r1.filled_qty), ("filled", 2.0));
    let q2 = OrderReq { attempt_id: "t-e2e", m: 0, market: Some(pmk), stage: "leg2", side: "Yes", yes: Some(true), price: 0.55, qty: 2.0, tif: Tif::Ioc, action: Action::Buy,
        purpose: Purpose::Hedge, quote_t: None, entry_price: None, bbo: Some(EB { bid: None, ask: Some(0.55), ts: Some(now_wall() - 0.5) }) };
    let r2 = px.order(&q2).expect("pm hedge");
    assert_eq!((r2.status.as_str(), r2.filled_qty), ("filled", 2.0));
    for s in [&ks, &ps] { for r in s.log() { assert_ne!(r.sig_ok, Some(false)); } }
    // the trade record the engine emits for this attempt (fixture hedged trade, our id and times)
    let mut rec: Value = serde_json::from_str::<Value>(&std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/notify-parity/cases.json")).unwrap()).unwrap()["cases"][0]["rec"].clone();
    for k in ["_timing", "kalshi_orders", "pm_orders"] { rec.as_object_mut().unwrap().remove(k); }
    let et = |w: f64| crate::tm::fmt_ms(crate::tm::utc_to_et(crate::tm::from_secs_f(w)));
    rec["trade_id"] = json!("t-e2e"); rec["t_detect"] = json!(et(t0)); rec["t_end"] = json!(et(now_wall()));
    let rec = book.borrow_mut().alert_rec(rec);
    assert_eq!(rec["kalshi_orders"], "ko-1"); assert_eq!(rec["pm_orders"], "pm-1");
    let disc = MockServer::start(None);
    disc.route_full("POST", "/api/webhooks/*", vec![], Some(Reply::Json(204, String::new())), None);
    let addr = disc.addr;
    let mut cfg = NotifyCfg::from_json(&json!({"live_ping_user_id": "000000000000000000"})); cfg.min_interval_s = 0.0;
    let n = Notifier::start("live", "https://discord.com/api/webhooks/111/LIVE-TEST-TOKEN".into(), Some("https://discord.com/api/webhooks/222/MISS-TEST-TOKEN".into()), cfg,
        Box::new(crate::tm::now_et), Box::new(|_| {}), Box::new(move || { let mut p = KeepAlivePoster::new(); p.0.redirect_plain("discord.com", addr); Box::new(p) as Box<dyn Poster> }));
    assert!(n.trade(&rec));
    n.drain(5.0);
    let log = disc.log();
    assert_eq!(log.len(), 1);
    assert!(log[0].path.ends_with("LIVE-TEST-TOKEN"));
    let b = &log[0].body;
    assert!(b.contains("leg 1 142 ms\\nhedge 249 ms"), "timing not from the exchange times: {}", b);
    assert!(b.contains("\"name\": \"Kalshi order ids\", \"value\": \"ko-1\"") && b.contains("\"name\": \"PM US order ids\", \"value\": \"pm-1\""), "{}", b);
    assert!(b.contains("\"content\": \"<@000000000000000000>\""));
}


// ---- startup: stale unhedged entry cleared only when the whole Kalshi account is flat
fn kstale(srv: &MockServer, dir: &Path, since_ago: f64) -> KalshiClient {
    kroutes(srv);
    let c = client("kalshi", srv, dir, &json!({}), Some(String::new()));
    let C::K(k) = c else { unreachable!() };
    { let mut s = k.state.borrow_mut(); s.d.unhedged.insert("20261215043206479-0003".into(), super::pstate::Unh { usd: 0.22, since: now_wall() - since_ago }); s.save(); }
    k
}
const KPOS: &str = "/trade-api/v2/portfolio/positions";
const KRES: &str = "/trade-api/v2/portfolio/orders";
fn saved_unhedged(dir: &Path) -> usize {
    std::fs::read_dir(dir.join("state")).unwrap().filter_map(|e| std::fs::read_to_string(e.unwrap().path()).ok())
        .filter_map(|t| serde_json::from_str::<Value>(&t).ok()).map(|v| v["unhedged"].as_object().map_or(0, |o| o.len())).sum()
}

#[test]
fn startup_clears_stale_unhedged_when_account_flat() {
    let tmp = TmpDir::new("stale1"); let srv = kserver();
    let mut k = kstale(&srv, &tmp.0, 4.0 * 3600.0);
    srv.route("GET", KPOS, vec![json_reply(200, json!({"market_positions": [{"ticker": "KXXRPD-26DEC1517-T0.6999", "position_fp": "0.00"}], "cursor": ""}))]);
    srv.route("GET", KRES, vec![json_reply(200, json!({"orders": [], "cursor": ""}))]);
    assert_eq!(k.overdue_unhedged().len(), 1);
    let (cleared, _) = k.clear_stale_unhedged_if_flat().unwrap();
    assert_eq!(cleared, vec!["20261215043206479-0003".to_string()]);
    assert!(k.overdue_unhedged().is_empty() && k.state.borrow().d.unhedged.is_empty());
    assert_eq!(saved_unhedged(&tmp.0), 0, "the cleared state must be saved to disk");
    assert_eq!(srv.count("POST", "/"), 0, "read-only: no order requests");
    assert!(srv.log().iter().all(|r| r.method == "GET" && r.sig_ok != Some(false)));
}

#[test]
fn startup_keeps_stale_unhedged_when_any_position_open() {
    let tmp = TmpDir::new("stale2"); let srv = kserver();
    let mut k = kstale(&srv, &tmp.0, 4.0 * 3600.0);
    srv.route("GET", KPOS, vec![json_reply(200, json!({"market_positions": [{"ticker": "KXXRPD-26DEC1517-T0.6999", "position_fp": "-2.00"}], "cursor": ""}))]);
    srv.route("GET", KRES, vec![json_reply(200, json!({"orders": []}))]);
    let (cleared, why) = k.clear_stale_unhedged_if_flat().unwrap();
    assert!(cleared.is_empty() && why.contains("not flat"), "{}", why);
    assert_eq!(k.overdue_unhedged().len(), 1);
    assert_eq!(saved_unhedged(&tmp.0), 1);
}

#[test]
fn startup_keeps_stale_unhedged_on_second_page_position_resting_order_or_missing_field() {
    // position on page 2
    let tmp = TmpDir::new("stale3"); let srv = kserver();
    let mut k = kstale(&srv, &tmp.0, 3600.0);
    srv.route("GET", KPOS, vec![json_reply(200, json!({"market_positions": [{"ticker": "A", "position_fp": "0.00"}], "cursor": "c2"})),
                                json_reply(200, json!({"market_positions": [{"ticker": "B", "position_fp": "1.00"}], "cursor": ""}))]);
    srv.route("GET", KRES, vec![json_reply(200, json!({"orders": []}))]);
    assert!(k.clear_stale_unhedged_if_flat().unwrap().0.is_empty());
    assert_eq!(srv.count("GET", KPOS), 2);
    assert_eq!(k.overdue_unhedged().len(), 1);
    // resting order
    let tmp = TmpDir::new("stale4"); let srv = kserver();
    let mut k = kstale(&srv, &tmp.0, 3600.0);
    srv.route("GET", KPOS, vec![json_reply(200, json!({"market_positions": [], "cursor": ""}))]);
    srv.route("GET", KRES, vec![json_reply(200, json!({"orders": [{"ticker": "X", "order_id": "o1"}]}))]);
    let (c, why) = k.clear_stale_unhedged_if_flat().unwrap();
    assert!(c.is_empty() && why.contains("resting"), "{}", why);
    // position row without a readable count, or no orders array -> not flat
    let tmp = TmpDir::new("stale5"); let srv = kserver();
    let mut k = kstale(&srv, &tmp.0, 3600.0);
    srv.route("GET", KPOS, vec![json_reply(200, json!({"market_positions": [{"ticker": "X"}], "cursor": ""}))]);
    assert!(k.clear_stale_unhedged_if_flat().unwrap().0.is_empty());
    let tmp = TmpDir::new("stale6"); let srv = kserver();
    let mut k = kstale(&srv, &tmp.0, 3600.0);
    srv.route("GET", KPOS, vec![json_reply(200, json!({"market_positions": [], "cursor": ""}))]);
    srv.route("GET", KRES, vec![json_reply(200, json!({"error": "x"}))]);
    assert!(k.clear_stale_unhedged_if_flat().unwrap().0.is_empty());
    assert_eq!(k.overdue_unhedged().len(), 1);
}

#[test]
fn startup_keeps_stale_unhedged_on_read_error() {
    let tmp = TmpDir::new("stale7"); let srv = kserver();
    let mut k = kstale(&srv, &tmp.0, 3600.0);
    srv.route("GET", KPOS, vec![json_reply(500, json!({"error": "boom"}))]);
    assert!(k.clear_stale_unhedged_if_flat().is_err());
    assert_eq!(k.overdue_unhedged().len(), 1);
    assert_eq!(saved_unhedged(&tmp.0), 1);
}

#[test]
fn startup_no_request_when_nothing_stale_or_journal_pending() {
    // fresh entry (younger than unhedged_max_s): untouched, no request
    let tmp = TmpDir::new("stale8"); let srv = kserver();
    let mut k = kstale(&srv, &tmp.0, 1.0);
    let (c, why) = k.clear_stale_unhedged_if_flat().unwrap();
    assert!(c.is_empty() && why == "no stale unhedged entries");
    assert_eq!(srv.count("GET", "/trade-api/v2/portfolio"), 0);
    assert_eq!(k.state.borrow().d.unhedged.len(), 1);
    // pending journal: untouched, no request
    let tmp = TmpDir::new("stale9"); let srv = kserver();
    let mut k = kstale(&srv, &tmp.0, 3600.0);
    k.state.borrow_mut().d.pending.insert("cid1".into(), json!({"ticker": "X", "t": 1.0}));
    let (c, why) = k.clear_stale_unhedged_if_flat().unwrap();
    assert!(c.is_empty() && why.contains("pending"));
    assert_eq!(srv.count("GET", "/trade-api/v2/portfolio"), 0);
}

/// The real startup path: LiveExec::startup() then the main loop's watch(). Flat -> no halt; not flat -> halts as before.
#[test]
fn startup_then_watch_halts_only_when_not_flat() {
    use crate::engine::VenueExec;
    use super::liveexec::{Client, LiveExec};
    for (pos, want_halt) in [("0.00", false), ("-2.00", true)] {
        let tmp = TmpDir::new("stale10"); let srv = kserver();
        let k = kstale(&srv, &tmp.0, 4.0 * 3600.0);
        srv.route("GET", KPOS, vec![json_reply(200, json!({"market_positions": [{"ticker": "KXXRPD-26DEC1517-T0.6999", "position_fp": pos}], "cursor": ""}))]);
        srv.route("GET", KRES, vec![json_reply(200, json!({"orders": []}))]);
        let logs = Rc::new(RefCell::new(Vec::<String>::new())); let l2 = logs.clone();
        let mut ex = LiveExec::new(Client::K(Box::new(k)), Some("crypto".into()), Box::new(move |s| l2.borrow_mut().push(s)));
        assert!(ex.startup(), "startup: {:?} {:?}", ex.halted_why, logs.borrow());
        ex.watch();
        assert_eq!(ex.halted(), want_halt, "pos {}: {:?} {:?}", pos, ex.halted_why, logs.borrow());
        let lg = logs.borrow().join("\n");
        if want_halt { assert!(lg.contains("kept (account not flat") && lg.contains("KALSHI HALT: unhedged"), "{}", lg); }
        else { assert!(lg.contains("cleared 1 stale unhedged KALSHI entry (20261215043206479-0003)"), "{}", lg); }
        assert_eq!(srv.count("POST", "/"), 0);
    }
}

/// R15 regression: PmClient::bbo() must hit GATEWAY_HOST (unauthenticated; API_HOST returns 401 without auth)
/// and refresh within the 250 ms unwind retry interval (BBO_CACHE_S = 0.10).
#[test]
fn pm_bbo_uses_gateway_host_and_refreshes_under_exit_retry_gap() {
    let tmp = TmpDir::new("pm_bbo_gw");
    let api_srv = pserver();
    let gw_srv = pserver();
    api_srv.route("GET", "/v1/markets/test-slug/bbo", vec![json_reply(401, json!({"error": "Missing required API key headers"}))]);
    gw_srv.route("GET", "/v1/markets/test-slug/bbo", vec![
        json_reply(200, json!({"marketData": {"bestBid": {"value": "0.4800", "currency": "USD"}, "bestAsk": {"value": "0.5000", "currency": "USD"}}})),
        json_reply(200, json!({"marketData": {"bestBid": {"value": "0.4500", "currency": "USD"}, "bestAsk": {"value": "0.4700", "currency": "USD"}}})),
    ]);
    let doc = spec_cfg();
    let (cfg, raw) = venue_cfg(&doc, "pm_us", &tmp.0, &json!({}));
    let clk: Rc<dyn Clock> = Rc::new(SysClock::new());
    let mut ka = KeepAlive::new(vec![API_HOST, GATEWAY_HOST], "pmr-test", 30.0);
    ka.redirect_plain(API_HOST, api_srv.addr);
    ka.redirect_plain(GATEWAY_HOST, gw_srv.addr);
    let mut pm = PmClient::new(Mode::Live, cfg, PExtra::from_json(&raw), Some(psigner()), Box::new(ka), clk).unwrap();

    let b1 = pm.bbo("test-slug").expect("bbo must succeed via GATEWAY_HOST");
    assert_eq!(b1.bid, Some(0.48));
    assert_eq!(b1.ask, Some(0.50));
    assert_eq!(api_srv.count("GET", "/v1/markets/test-slug/bbo"), 0);
    assert_eq!(gw_srv.count("GET", "/v1/markets/test-slug/bbo"), 1);

    // Immediate second call hits 100 ms cache.
    let b1_cached = pm.bbo("test-slug").expect("cached bbo");
    assert_eq!(b1_cached.ask, Some(0.50));
    assert_eq!(gw_srv.count("GET", "/v1/markets/test-slug/bbo"), 1);

    // After 115 ms (< 250 ms exit retry spacing), cache expires and fetches updated live BBO.
    std::thread::sleep(Duration::from_millis(115));
    let b2 = pm.bbo("test-slug").expect("fresh bbo after 115ms");
    assert_eq!(b2.bid, Some(0.45));
    assert_eq!(b2.ask, Some(0.47));
    assert_eq!(gw_srv.count("GET", "/v1/markets/test-slug/bbo"), 2);
}
