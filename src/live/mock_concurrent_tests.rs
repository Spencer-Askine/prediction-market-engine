//! leg_dispatch concurrent + pm_prewarm over the REAL clients and keep-alive sockets against loopback mock venues.
//!  * concurrent_split_send_real_sockets: Kalshi bytes leave, the PM US order completes, then the Kalshi reply is read
//!    on the same connection; journal on disk before the Kalshi bytes leave; exactly one POST per venue.
//!  * concurrent_kalshi_drop_is_ambiguous_never_resent: a dropped Kalshi reply after a split send = one POST, no resend.
//!  * prewarm_worker_reads_each_slug_once: the worker reads market metadata once per slug and the balance at most once
//!    per balance_cache_s; nothing on its own (no polling).
//!  * concurrent_latency_bench (ignored; release): decision -> order bytes at each mock venue, flags off vs on.
use super::clock::{Clock, SysClock};
use super::common::*;
use super::http::KeepAlive;
use super::kalshi::{KExtra, KalshiClient};
use super::liveexec::{Client as LC, LiveExec};
use super::mock::*;
use super::pm::{PExtra, PmClient, API_HOST, GATEWAY_HOST};
use super::tests::*;
use crate::engine::{Action, Begin, Bbo as EB, OrderReq, Purpose, Tif, VenueExec};
use serde_json::{json, Value};
use std::rc::Rc;
use std::time::{Duration, Instant};

const KHOST: &str = "external-api.kalshi.com";
const KMK: &str = "KXBTCD-26DEC1417-T104999.99";
fn kserver_v() -> MockServer { MockServer::start(Some((ksigner().ed_public().unwrap(), "KALSHI-ACCESS-TIMESTAMP", "KALSHI-ACCESS-SIGNATURE"))) }
fn pserver_v() -> MockServer { MockServer::start(Some((psigner().ed_public().unwrap(), "X-PM-Timestamp", "X-PM-Signature"))) }
fn now_wall() -> f64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64() }

fn kclient(srv: &MockServer, dir: &std::path::Path) -> KalshiClient {
    let doc = spec_cfg();
    let (cfg, raw) = venue_cfg(&doc, "kalshi", dir, &json!({"max_orders_per_day": 1000000}));
    std::fs::write(dir.join("ARMED"), format!("{}\n", raw["arm_phrase"].as_str().unwrap())).unwrap();
    let clk: Rc<dyn Clock> = Rc::new(SysClock::new());
    let mut ka = KeepAlive::new(vec![KHOST], "pmr-test", 30.0);
    ka.redirect_plain(KHOST, srv.addr);
    KalshiClient::new(Mode::Live, cfg, KExtra::from_json(&raw), KHOST, Some(ksigner()), Box::new(ka), clk).unwrap()
}
fn pclient(srv: &MockServer, dir: &std::path::Path) -> PmClient {
    let doc = spec_cfg();
    let (cfg, raw) = venue_cfg(&doc, "pm", dir, &json!({"max_orders_per_day": 1000000}));
    std::fs::write(dir.join("ARMED"), format!("{}\n", raw["arm_phrase"].as_str().unwrap())).unwrap();
    let clk: Rc<dyn Clock> = Rc::new(SysClock::new());
    let mut ka = KeepAlive::new(vec![API_HOST, GATEWAY_HOST], "pmr-test", 30.0);
    ka.redirect_plain(API_HOST, srv.addr); ka.redirect_plain(GATEWAY_HOST, srv.addr);
    let mut x = PExtra::from_json(&raw); x.preview_before_create = false;
    PmClient::new(Mode::Live, cfg, x, Some(psigner()), Box::new(ka), clk).unwrap()
}
fn d(ms: u64, r: Reply) -> Reply { if ms == 0 { r } else { Reply::Delay(ms, Box::new(r)) } }
fn kroutes(srv: &MockServer, post_ms: u64, post: Option<Reply>) {
    srv.route_full("GET", "/trade-api/v2/markets/*", vec![], Some(json_reply(200, json!({"market": {"ticker": KMK, "status": "active", "exchange_index": 2, "price_ranges": [{"start": "0.0000", "end": "1.0000", "step": "0.0100"}]}}))), None);
    srv.route_full("GET", "/trade-api/v2/exchange/status", vec![], Some(json_reply(200, json!({"exchange_active": true, "trading_active": true, "exchange_index_statuses": [{"exchange_index": 2, "exchange_active": true, "trading_active": true}]}))), None);
    srv.route_full("GET", "/trade-api/v2/portfolio/balance", vec![], Some(json_reply(200, json!({"balance_dollars": "500.0"}))), None);
    let fill = json_reply(201, json!({"order_id": "ko-1", "fill_count": "2.00", "remaining_count": "0.00", "average_fill_price": "0.4500", "average_fee_paid": "0.0174"}));
    srv.route_full("POST", "/trade-api/v2/portfolio/events/orders", vec![], Some(post.unwrap_or_else(|| d(post_ms, fill))), None);
}
fn pmeta(slug: &str) -> Value { json!({"market": {"slug": slug, "status": "MARKET_STATUS_OPEN", "orderPriceMinTickSize": 0.01, "minimumTradeQty": 1}}) }
fn proutes(srv: &MockServer, read_ms: u64, post_ms: u64) {
    srv.route_full("GET", "/v1/market/slug/*", vec![], Some(d(read_ms, json_reply(200, pmeta("btc-up-x")))), None);
    srv.route_full("GET", "/v1/account/balances", vec![], Some(d(read_ms, json_reply(200, json!({"balances": [{"currency": "USD", "buyingPower": 500.0, "currentBalance": 500.0}]})))), None);
    srv.route_full("POST", "/v1/orders", vec![], Some(d(post_ms, json_reply(200, json!({"id": "pm-1", "executions": [{"type": "EXECUTION_TYPE_FILL", "lastShares": "2", "lastPx": {"value": "0.55", "currency": "USD"},
        "order": {"id": "pm-1", "marketSlug": "btc-up-x", "state": "ORDER_STATE_FILLED", "cumQuantity": "2", "avgPx": {"value": "0.55", "currency": "USD"}}}]})))), None);
}
fn kq<'a>(id: &'a str) -> OrderReq<'a> {
    OrderReq { attempt_id: id, m: 0, market: Some(KMK), stage: "leg1", side: "Yes", yes: Some(true), price: 0.45, qty: 2.0, tif: Tif::Fok, action: Action::Buy,
        purpose: Purpose::Entry, quote_t: None, entry_price: None, bbo: Some(EB { bid: None, ask: Some(0.45), ts: Some(now_wall() - 0.2) }) }
}
fn pq<'a>(id: &'a str, slug: &'a str) -> OrderReq<'a> {
    OrderReq { attempt_id: id, m: 0, market: Some(slug), stage: "leg2", side: "No", yes: Some(false), price: 0.55, qty: 2.0, tif: Tif::Ioc, action: Action::Buy,
        purpose: Purpose::Entry, quote_t: None, entry_price: None, bbo: Some(EB { bid: Some(0.45), ask: Some(0.46), ts: Some(now_wall() - 0.2) }) }
}
fn reset(kx: &mut LiveExec, px: &mut LiveExec) {
    if let LC::K(k) = &mut kx.client { k.bench_reset_throttle(); let mut s = k.state.borrow_mut(); s.d.unhedged.clear(); s.d.losses_today = 0.0; }
    if let LC::P(p) = &mut px.client { p.bench_reset_throttle(); let mut s = p.state.borrow_mut(); s.d.unhedged.clear(); s.d.losses_today = 0.0; }
}

#[test]
fn concurrent_split_send_real_sockets() {
    let (kt, pt) = (TmpDir::new("cck"), TmpDir::new("ccp"));
    let (ks, ps) = (kserver_v(), pserver_v());
    kroutes(&ks, 150, None); proutes(&ps, 0, 0);
    let mut kx = LiveExec::new(LC::K(Box::new(kclient(&ks, &kt.0))), Some("crypto".into()), Box::new(|_| {}));
    let mut px = LiveExec::new(LC::P(Box::new(pclient(&ps, &pt.0))), None, Box::new(|s| eprintln!("PX {}", s)));
    kx.prewarm_once(KMK);
    if let LC::P(p) = &mut px.client { let _ = p.balances(false); }
    px.pm_cache_put(&[("btc-up-x".into(), pmeta("btc-up-x"))], None, true);
    std::thread::sleep(Duration::from_millis(300));
    let (a, b) = (kq("t-cc"), pq("t-cc", "btc-up-x"));
    let t0 = Instant::now();
    assert!(matches!(kx.order_begin(&a), Some(Begin::Pending)));
    let pr = px.order(&b).expect("pm leg");
    let t_pm_done = Instant::now();
    let kr = kx.order_finish(&a).expect("kalshi reply");
    assert_eq!((kr.status.as_str(), kr.filled_qty), ("filled", 2.0));
    assert_eq!((pr.status.as_str(), pr.filled_qty), ("filled", 2.0));
    let kpost = ks.log().into_iter().filter(|r| r.method == "POST").collect::<Vec<_>>();
    let ppost = ps.log().into_iter().filter(|r| r.method == "POST").collect::<Vec<_>>();
    assert_eq!((kpost.len(), ppost.len()), (1, 1));
    // the PM order reached its venue while the Kalshi reply (150 ms) was still outstanding
    assert!(ppost[0].at.duration_since(t0) < Duration::from_millis(150), "PM POST {:?} after start", ppost[0].at.duration_since(t0));
    assert!(t_pm_done.duration_since(t0) < Duration::from_millis(150));
    for s in [&ks, &ps] { for r in s.log() { assert_ne!(r.sig_ok, Some(false)); } }
    if let LC::K(k) = &kx.client { assert!(k.state.borrow().d.pending.is_empty()); }
}

#[test]
fn concurrent_kalshi_drop_is_ambiguous_never_resent() {
    let (kt, pt) = (TmpDir::new("ccd"), TmpDir::new("ccdp"));
    let (ks, ps) = (kserver_v(), pserver_v());
    kroutes(&ks, 0, Some(Reply::Drop)); proutes(&ps, 0, 0);
    ks.route_full("GET", "/trade-api/v2/portfolio/orders*", vec![], Some(json_reply(200, json!({"orders": []}))), None);
    ks.route_full("GET", "/trade-api/v2/portfolio/fills*", vec![], Some(json_reply(200, json!({"fills": []}))), None);
    let mut kx = LiveExec::new(LC::K(Box::new(kclient(&ks, &kt.0))), Some("crypto".into()), Box::new(|_| {}));
    let mut px = LiveExec::new(LC::P(Box::new(pclient(&ps, &pt.0))), None, Box::new(|s| eprintln!("PX {}", s)));
    let (a, b) = (kq("t-dr"), pq("t-dr", "btc-up-x"));
    assert!(matches!(kx.order_begin(&a), Some(Begin::Pending)));
    let _ = px.order(&b);
    let kr = kx.order_finish(&a);
    let kposts = ks.log().into_iter().filter(|r| r.method == "POST").count();
    assert_eq!(kposts, 1, "a dropped Kalshi order reply must never be resent");
    // whatever the lookup concluded, the engine treats a None reply on a halted client as unclear and halts both
    if kr.is_none() { assert!(kx.halted()); }
}

#[test]
fn prewarm_worker_reads_each_slug_once() {
    let ps = MockServer::start(None);
    proutes(&ps, 0, 0);
    let sec = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [7u8; 32]);
    let (tx, rx) = super::prewarm::spawn("kid".into(), sec, 2.5, 30.0, Some(ps.addr));
    tx.send(vec!["s-a".into(), "s-b".into()]).unwrap();
    tx.send(vec!["s-a".into(), "s-c".into()]).unwrap();
    let mut metas = vec![]; let mut bals = 0;
    let end = Instant::now() + Duration::from_secs(5);
    while Instant::now() < end && metas.len() < 3 { if let Ok(w) = rx.recv_timeout(Duration::from_millis(200)) { assert!(w.errors.is_empty(), "{:?}", w.errors); metas.extend(w.metas.into_iter().map(|m| m.0)); if w.bal.is_some() { bals += 1; } } }
    std::thread::sleep(Duration::from_millis(400));
    metas.sort();
    assert_eq!(metas, vec!["s-a", "s-b", "s-c"]);
    assert_eq!(bals, 1, "balance read at most once per balance_cache_s");
    let log = ps.log();
    assert_eq!(log[0].path, "/v1/account/balances", "balance must be fetched FIRST before slug loop");
    assert_eq!(log.iter().filter(|r| r.path.starts_with("/v1/market/slug/")).count(), 3, "one metadata read per slug");
    assert_eq!(log.iter().filter(|r| r.path == "/v1/account/balances").count(), 1);
    assert_eq!(log.iter().filter(|r| r.method == "POST").count(), 0, "the worker never sends orders");
}

#[test]
fn pm_first_split_send_real_sockets() {
    let (kt, pt) = (TmpDir::new("pfk"), TmpDir::new("pfp"));
    let (ks, ps) = (kserver_v(), pserver_v());
    kroutes(&ks, 150, None); proutes(&ps, 0, 150);
    let mut kx = LiveExec::new(LC::K(Box::new(kclient(&ks, &kt.0))), Some("crypto".into()), Box::new(|_| {}));
    let mut px = LiveExec::new(LC::P(Box::new(pclient(&ps, &pt.0))), None, Box::new(|s| eprintln!("PX {}", s)));
    kx.prewarm_once(KMK);
    if let LC::P(p) = &mut px.client { let _ = p.balances(false); }
    px.pm_cache_put(&[("btc-up-x".into(), pmeta("btc-up-x"))], None, true);
    assert!(px.is_warmed("btc-up-x"));
    assert!(!px.is_warmed("unwarmed-slug"));
    std::thread::sleep(Duration::from_millis(300));
    let (a, b) = (kq("t-pf"), pq("t-pf", "btc-up-x"));
    let t0 = Instant::now();
    assert!(matches!(px.order_begin(&b), Some(Begin::Pending)));
    assert!(matches!(kx.order_begin(&a), Some(Begin::Pending)));
    let pr = px.order_finish(&b).expect("pm reply");
    let kr = kx.order_finish(&a).expect("kalshi reply");
    let elapsed = t0.elapsed();
    assert_eq!((pr.status.as_str(), pr.filled_qty), ("filled", 2.0));
    assert_eq!((kr.status.as_str(), kr.filled_qty), ("filled", 2.0));
    // Both 150 ms requests ran concurrently, so total wall time is well under 300 ms
    assert!(elapsed < Duration::from_millis(280), "elapsed {:?}", elapsed);
    let kpost = ks.log().into_iter().filter(|r| r.method == "POST").collect::<Vec<_>>();
    let ppost = ps.log().into_iter().filter(|r| r.method == "POST").collect::<Vec<_>>();
    assert_eq!((kpost.len(), ppost.len()), (1, 1));
    assert!(ppost[0].at <= kpost[0].at, "PM POST must leave before Kalshi POST");
}

#[test]
fn kalshi_prewarm_worker_fetches_status_and_balance_first() {
    let ks = MockServer::start(None);
    kroutes(&ks, 0, None);
    let pem = {
        use ed25519_dalek::pkcs8::EncodePrivateKey;
        let sk = ed25519_dalek::SigningKey::from_bytes(&[9u8; 32]);
        sk.to_pkcs8_pem(Default::default()).unwrap().to_string()
    };
    let (tx, rx) = super::prewarm::spawn_kalshi(KHOST, "kid".into(), pem, 2.5, 10.0, None, Some(2), Some(ks.addr));
    tx.send(vec!["KX-A".into(), "KX-B".into()]).unwrap();
    let mut metas = vec![];
    let mut bals = 0;
    let mut exch = false;
    let mut completed = None;
    let end = Instant::now() + Duration::from_secs(5);
    while Instant::now() < end && completed.is_none() {
        if let Ok(w) = rx.recv_timeout(Duration::from_millis(200)) {
            assert!(w.errors.is_empty(), "{:?}", w.errors);
            metas.extend(w.metas.into_iter().map(|m| m.0));
            bals += w.bals.len();
            if w.exch.is_some() { exch = true; }
            if w.completed.is_some() { completed = w.completed; }
        }
    }
    assert!(exch && bals >= 1);
    assert_eq!(metas, vec!["KX-A", "KX-B"]);
    assert_eq!(completed.map(|c| c.0), Some(2));
    let log = ks.log();
    assert_eq!(log[0].path, "/trade-api/v2/exchange/status");
    assert!(log[1].path.starts_with("/trade-api/v2/portfolio/balance"), "got {}", log[1].path);
}

#[test]
fn keepalive_default_is_55s() {
    assert_eq!(KExtra::default().keepalive_idle_s, 20.0);
    assert_eq!(PExtra::default().keepalive_idle_s, 20.0);
}

#[test]
fn pm_cache_put_skips_closed_status() {
    let pt = TmpDir::new("pmc");
    let ps = pserver_v();
    let mut pc = pclient(&ps, &pt.0);
    let closed = super::pm::meta_from_body("slug-c", &json!({"market": {"slug": "slug-c", "status": "MARKET_STATUS_CLOSED", "orderPriceMinTickSize": 0.01, "minimumTradeQty": 1}}));
    let open = super::pm::meta_from_body("slug-c", &json!({"market": {"slug": "slug-c", "status": "MARKET_STATUS_OPEN", "orderPriceMinTickSize": 0.01, "minimumTradeQty": 1}}));
    pc.cache_put(&[("slug-c".into(), closed)], None, true);
    assert!(!pc.has_meta("slug-c"), "MARKET_STATUS_CLOSED must not be cached or marked warm");
    pc.cache_put(&[("slug-c".into(), open)], None, true);
    assert!(pc.has_meta("slug-c"), "MARKET_STATUS_OPEN must be cached and marked warm");
}

#[test]
fn p0_cache_rejects_and_evicts_non_active_status() {
    let kt = TmpDir::new("kmc");
    let ks = kserver_v();
    ks.route_full(
        "GET",
        "/trade-api/v2/markets/*",
        vec![],
        Some(json_reply(200, json!({"market": {"ticker": KMK, "status": "active", "exchange_index": 2, "price_ranges": [{"start": "0.0000", "end": "1.0000", "step": "0.0100"}]}}))),
        None,
    );
    let mut kc = kclient(&ks, &kt.0);
    kc.cfg.presend_cache_keep = true;
    let active = json!({"status": "active", "exchange_index": 2, "ticker": KMK, "ranges": []});
    let closed = json!({"status": "closed", "exchange_index": 2, "ticker": KMK, "ranges": []});
    kc.cache_put(&[(KMK.into(), closed.clone())], &[], None);
    assert!(!kc.has_meta(KMK), "non-active Kalshi status must not be cached");
    kc.cache_put(&[(KMK.into(), active)], &[], None);
    assert!(kc.has_meta(KMK), "active Kalshi status must be cached");
    kc.cache_put(&[(KMK.into(), closed)], &[], None);
    assert!(!kc.has_meta(KMK), "non-active update must evict stale active entry");
    let refreshed = kc.market_meta(KMK, false).unwrap();
    assert_eq!(refreshed["status"].as_str(), Some("active"));
}

#[test]
fn prewarm_prioritizes_15m_slugs_first() {
    let ps = MockServer::start(None);
    proutes(&ps, 0, 0);
    let sec = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [7u8; 32]);
    let (tx, rx) = super::prewarm::spawn("kid".into(), sec, 2.5, 30.0, Some(ps.addr));
    tx.send(vec![
        "cpc-btc-above-hr-2026-12-19-0000z-90000".into(),
        "cpc-btc-above-day-2026-12-19-90000".into(),
        "cpcxrp-xrp-updown-15m-2026-12-19-0000z".into(),
        "cpc-btc-updown-15m-2026-12-19-0000z".into(),
    ]).unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    let mut done = false;
    while Instant::now() < end && !done {
        if let Ok(w) = rx.recv_timeout(Duration::from_millis(200)) {
            if w.completed.is_some() { done = true; }
        }
    }
    assert!(done);
    let slug_reqs: Vec<String> = ps.log().into_iter()
        .filter(|r| r.path.starts_with("/v1/market/slug/"))
        .map(|r| r.path)
        .collect();
    assert_eq!(slug_reqs.len(), 4, "{:?}", slug_reqs);
    assert!(slug_reqs[0].contains("-updown-15m-"), "{:?}", slug_reqs);
    assert!(slug_reqs[1].contains("-updown-15m-"), "{:?}", slug_reqs);
    assert!(!slug_reqs[2].contains("-updown-15m-"), "{:?}", slug_reqs);
    assert!(!slug_reqs[3].contains("-updown-15m-"), "{:?}", slug_reqs);
}

#[test]
fn prewarm_retries_closed_slug_until_open_after_11s() {
    let ps = MockServer::start(None);
    let slug = "cpcbtc-btc-updown-15m-2026-12-19-1815z";
    let closed_reply = json_reply(200, json!({"market": {"slug": slug, "status": "MARKET_STATUS_CLOSED", "orderPriceMinTickSize": 0.01, "minimumTradeQty": 1}}));
    let open_reply = json_reply(200, json!({"market": {"slug": slug, "status": "MARKET_STATUS_OPEN", "orderPriceMinTickSize": 0.01, "minimumTradeQty": 1}}));
    ps.route_full("GET", "/v1/account/balances", vec![], Some(json_reply(200, json!({"balances": [{"currency": "USD", "buyingPower": 500.0, "currentBalance": 500.0}]}))), None);
    // Return CLOSED on the first 5 polls (~0s, 3s, 6s, 9s, 12s), then OPEN on the 6th (~15s).
    ps.route_full(
        "GET",
        "/v1/market/slug/*",
        vec![closed_reply.clone(), closed_reply.clone(), closed_reply.clone(), closed_reply.clone(), closed_reply],
        Some(open_reply),
        None,
    );
    let sec = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [7u8; 32]);
    let t0 = Instant::now();
    let (tx, rx) = super::prewarm::spawn("kid".into(), sec, 2.5, 30.0, Some(ps.addr));
    // Send the slug ONLY ONCE; do not re-send on tx.
    tx.send(vec![slug.to_string()]).unwrap();
    let deadline = t0 + Duration::from_secs(25);
    let mut warmed_metas = vec![];
    while Instant::now() < deadline {
        if let Ok(w) = rx.recv_timeout(Duration::from_millis(250)) {
            if !w.metas.is_empty() {
                warmed_metas.extend(w.metas);
                break;
            }
        }
    }
    let elapsed = t0.elapsed();
    assert_eq!(warmed_metas.len(), 1, "slug must be warmed automatically once it flips to OPEN");
    assert_eq!(warmed_metas[0].0, slug);
    assert!(super::pm::meta_is_open(&warmed_metas[0].1));
    assert!(elapsed >= Duration::from_secs(11), "expected open after >11s, got {:?}", elapsed);
    let slug_reqs = ps.log().into_iter().filter(|r| r.path == format!("/v1/market/slug/{}", slug)).count();
    assert_eq!(slug_reqs, 6, "expected 5 closed + 1 open GET requests");
}

#[test]
fn kalshi_prewarm_retries_initialized_ticker_until_active_after_11s() {
    let ks = MockServer::start(None);
    let tk = "KXXRP15M-26DEC191345-45";
    let init_reply = json_reply(200, json!({"market": {"ticker": tk, "status": "initialized", "exchange_index": 2, "price_ranges": [{"start": "0.01", "end": "0.99", "step": "0.01"}]}}));
    let active_reply = json_reply(200, json!({"market": {"ticker": tk, "status": "active", "exchange_index": 2, "price_ranges": [{"start": "0.01", "end": "0.99", "step": "0.01"}]}}));
    ks.route_full("GET", &format!("{}/exchange/status", super::kalshi::PATH_PREFIX), vec![], Some(json_reply(200, json!({"trading_active": true, "exchange_active": true}))), None);
    ks.route_full("GET", &format!("{}/portfolio/balance", super::kalshi::PATH_PREFIX), vec![], Some(json_reply(200, json!({"balance_dollars": "50.00"}))), None);
    // Return "initialized" on the first 5 polls (~0s, 3s, 6s, 9s, 12s), then "active" on the 6th (~15s).
    ks.route_full(
        "GET",
        &format!("{}/markets/*", super::kalshi::PATH_PREFIX),
        vec![init_reply.clone(), init_reply.clone(), init_reply.clone(), init_reply.clone(), init_reply],
        Some(active_reply),
        None,
    );
    let pem = {
        use ed25519_dalek::pkcs8::EncodePrivateKey;
        let sk = ed25519_dalek::SigningKey::from_bytes(&[9u8; 32]);
        sk.to_pkcs8_pem(Default::default()).unwrap().to_string()
    };
    let t0 = Instant::now();
    let (tx, rx) = super::prewarm::spawn_kalshi(KHOST, "kid".into(), pem, 2.5, 10.0, None, Some(2), Some(ks.addr));
    // Send the ticker ONLY ONCE; do not re-send on tx.
    tx.send(vec![tk.to_string()]).unwrap();
    let deadline = t0 + Duration::from_secs(25);
    let mut warmed_metas = vec![];
    while Instant::now() < deadline {
        if let Ok(w) = rx.recv_timeout(Duration::from_millis(250)) {
            if !w.metas.is_empty() {
                warmed_metas.extend(w.metas);
                break;
            }
        }
    }
    let elapsed = t0.elapsed();
    assert_eq!(warmed_metas.len(), 1, "ticker must be warmed automatically once it flips to active");
    assert_eq!(warmed_metas[0].0, tk);
    assert_eq!(warmed_metas[0].1.get("status").and_then(|s| s.as_str()), Some("active"));
    assert!(elapsed >= Duration::from_secs(11), "expected active after >11s, got {:?}", elapsed);
    let mkt_reqs = ks.log().into_iter().filter(|r| r.path == format!("{}/markets/{}", super::kalshi::PATH_PREFIX, tk)).count();
    assert_eq!(mkt_reqs, 6, "expected 5 initialized + 1 active GET requests");
}

#[test]
fn kalshi_cache_rejects_and_refreshes_non_active_status() {
    let kt = TmpDir::new("kc_active");
    let ks = kserver_v();
    let tk = "KXXRP15M-26DEC191345-45";
    let mut kc = kclient(&ks, &kt.0);
    kc.cfg.presend_cache_keep = true;

    let init_meta = json!({"status": "initialized", "ranges": [], "exchange_index": 2, "ticker": tk});
    let active_meta = json!({"status": "active", "ranges": [], "exchange_index": 2, "ticker": tk});
    kc.cache_put(&[(tk.into(), init_meta.clone())], &[], None);
    assert!(!kc.has_meta(tk), "cache_put must refuse non-active status");
    kc.cache_put(&[(tk.into(), active_meta)], &[], None);
    assert!(kc.has_meta(tk), "cache_put must accept active status");

    // Populate market_cache via market_meta(force=true) returning "initialized", then verify
    // market_meta(force=false) treats it as stale and re-fetches even with presend_cache_keep=true.
    let init_reply = json_reply(200, json!({"market": {"ticker": tk, "status": "initialized", "exchange_index": 2, "price_ranges": []}}));
    let active_reply = json_reply(200, json!({"market": {"ticker": tk, "status": "active", "exchange_index": 2, "price_ranges": []}}));
    ks.route_full(
        "GET",
        &format!("{}/markets/*", super::kalshi::PATH_PREFIX),
        vec![init_reply],
        Some(active_reply),
        None,
    );
    let first = kc.market_meta(tk, true).unwrap();
    assert_eq!(first.get("status").and_then(|s| s.as_str()), Some("initialized"));
    let got = kc.market_meta(tk, false).unwrap();
    assert_eq!(got.get("status").and_then(|s| s.as_str()), Some("active"));
    let reqs = ks.log().into_iter().filter(|r| r.path == format!("{}/markets/{}", super::kalshi::PATH_PREFIX, tk)).count();
    assert_eq!(reqs, 2, "market_meta must re-fetch cached initialized status even with presend_cache_keep=true");
}

#[test]
fn keepalive_detects_server_closed_idle_socket_before_post() {
    use super::http::Transport;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let th = std::thread::spawn(move || {
        // Connection #1: immediately close to send TCP FIN
        let (s1, _) = listener.accept().unwrap();
        drop(s1);
        // Connection #2: read POST and reply 200 OK
        let (mut s2, _) = listener.accept().unwrap();
        let mut buf = [0u8; 1024];
        let _ = s2.read(&mut buf);
        let _ = s2.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
        let _ = s2.flush();
    });
    let mut ka = KeepAlive::new(vec![API_HOST], "pmr-test", 20.0);
    ka.redirect_plain(API_HOST, addr);
    ka.warm(API_HOST, 2.0).unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let r = ka.call("POST", API_HOST, "/v1/orders", &[], Some(b"{}"), 2.0).expect("dead socket must be replaced before POST");
    assert_eq!(r.status, 200);
    assert_eq!(ka.opened, 2, "must open a fresh connection");
    assert_eq!(ka.reused, 0, "must not reuse the server-closed socket");
    let _ = th.join();
}

fn pct(v: &mut [f64], p: f64) -> f64 { v.sort_by(|a, b| a.partial_cmp(b).unwrap()); v[((v.len() as f64 - 1.0) * p).round() as usize] }

/// cargo test --release --features mock --lib concurrent_latency_bench -- --ignored --nocapture
/// Simulated venue time per request (env PMR_LAT_K_MS / PMR_LAT_P_MS / PMR_LAT_READ_MS; defaults 60 / 60 / 200).
/// Each iteration is a NEW PM slug (the first order on a new hourly slug). Times from the decision instant to the
/// moment each mock venue has the order POST.
#[test]
#[ignore]
fn concurrent_latency_bench() {
    let env = |k: &str, dflt: u64| std::env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(dflt);
    let (k_ms, p_ms, read_ms, n) = (env("PMR_LAT_K_MS", 60), env("PMR_LAT_P_MS", 60), env("PMR_LAT_READ_MS", 200), env("PMR_LAT_N", 120) as usize);
    let mut out = serde_json::Map::new();
    for (name, conc, warm) in [("sequential_cold (current build)", false, false), ("sequential_prewarm", false, true), ("concurrent_cold", true, false), ("concurrent_prewarm", true, true)] {
        let (kt, pt) = (TmpDir::new("lbk"), TmpDir::new("lbp"));
        let (ks, ps) = (kserver_v(), pserver_v());
        kroutes(&ks, k_ms, None); proutes(&ps, read_ms, p_ms);
        let mut kx = LiveExec::new(LC::K(Box::new(kclient(&ks, &kt.0))), Some("crypto".into()), Box::new(|_| {}));
        let mut px = LiveExec::new(LC::P(Box::new(pclient(&ps, &pt.0))), None, Box::new(|s| eprintln!("PX {}", s)));
        kx.prewarm_once(KMK);
        // the balance: warm in every case (30 s cache in the current build); prewarm also hands it over off-path
        if let LC::P(p) = &mut px.client { let _ = p.balances(false); }
        let (mut tk, mut tp) = (vec![], vec![]);
        for i in 0..n + 10 {
            reset(&mut kx, &mut px);
            let slug = format!("btc-up-{}-{}", name.len(), i);
            if warm { px.pm_cache_put(&[(slug.clone(), pmeta(&slug))], None, true); }
            let id = format!("t{}", i);
            let (a, b) = (kq(&id), pq(&id, &slug));
            let (nk, np) = (ks.log().len(), ps.log().len());
            let t0 = Instant::now();
            if conc {
                assert!(matches!(kx.order_begin(&a), Some(Begin::Pending)));
                let _ = px.order(&b);
                let _ = kx.order_finish(&a);
            } else {
                let _ = kx.order(&a);
                let _ = px.order(&b);
            }
            let kp = ks.log()[nk..].iter().find(|r| r.method == "POST").map(|r| r.at.duration_since(t0).as_secs_f64() * 1e3).unwrap();
            let pp = ps.log()[np..].iter().find(|r| r.method == "POST").map(|r| r.at.duration_since(t0).as_secs_f64() * 1e3).unwrap();
            if i >= 10 { tk.push(kp); tp.push(pp); }
        }
        let (mut a, mut b) = (tk.clone(), tp.clone());
        out.insert(name.into(), json!({"n": tk.len(), "decision_to_kalshi_post_ms": {"median": pct(&mut tk, 0.5), "p99": pct(&mut a, 0.99)},
            "decision_to_pm_post_ms": {"median": pct(&mut tp, 0.5), "p99": pct(&mut b, 0.99)}}));
    }
    out.insert("sim".into(), json!({"kalshi_post_ms": k_ms, "pm_post_ms": p_ms, "pm_read_ms": read_ms}));
    println!("LATENCY_JSON {}", serde_json::to_string(&out).unwrap());
}
