//! Discord live alerts (src/notify.rs) against a loopback mock Discord (no real webhook, no network beyond 127.0.0.1).
//!  * parity: tests/fixtures/notify-parity cases through the Rust notifier + KeepAlive; every POST body and route must
//!    equal what pt129's run.PMLiveNotifier / executor halt produce (tools/py_notify_parity.py), with and without a
//!    misses webhook. Halts go through real LiveExecs so "first halt per venue only" is the executor's behaviour.
//!  * gates: paper / dry never build a notifier (zero requests even with valid webhook files); live refuses without
//!    the live webhook file; the misses file is optional.
//!  * one post per event, restart replays never posted, 429 / 5xx / 4xx handling, enqueue never blocks, webhooks
//!    never logged.
use super::clock::{Clock, SysClock};
use super::common::Mode;
use super::http::KeepAlive;
use super::kalshi::{KExtra, KalshiClient};
use super::liveexec::{Client, LiveExec};
use super::mock::*;
use super::pm::{PExtra, PmClient, API_HOST, GATEWAY_HOST};
use super::tests::*;
use crate::engine::VenueExec;
use crate::notify::*;
use serde_json::{json, Value};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const FIX: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/notify-parity");
fn load(n: &str) -> Value { serde_json::from_str(&std::fs::read_to_string(format!("{}/{}", FIX, n)).unwrap()).unwrap() }

fn discord() -> MockServer {
    let s = MockServer::start(None);
    s.route_full("POST", "/api/webhooks/*", vec![], Some(Reply::Json(204, String::new())), None);
    s
}
fn poster_to(addr: std::net::SocketAddr) -> Box<dyn FnOnce() -> Box<dyn Poster> + Send> {
    Box::new(move || { let mut p = KeepAlivePoster::new(); p.0.redirect_plain("discord.com", addr); Box::new(p) as Box<dyn Poster> })
}
fn cfg_fast() -> NotifyCfg {
    let mut c = NotifyCfg::from_json(&json!({"live_ping_user_id": "000000000000000000"}));
    c.min_interval_s = 0.0; c.backoff_s = 0.05; c
}
type Logs = Arc<Mutex<Vec<String>>>;
fn logger() -> (Logs, Box<dyn Fn(String)>) { let l: Logs = Default::default(); let l2 = l.clone(); (l, Box::new(move |s| l2.lock().unwrap().push(s))) }
fn settled(n: &Notifier, secs: f64) {
    let end = Instant::now() + Duration::from_secs_f64(secs);
    loop {
        let s = n.stats.lock().unwrap().clone();
        if s.sent + s.failed >= s.queued || Instant::now() > end { break; }
        std::thread::sleep(Duration::from_millis(5));
    }
}
fn route_of(path: &str, doc: &Value) -> &'static str {
    let p = |k: &str| doc[k].as_str().unwrap().trim_start_matches("https://discord.com").to_string();
    if path == p("live_url") { "live" } else if path == p("miss_url") { "miss" } else { "other" }
}

fn live_execs(dir: &std::path::Path, n: Rc<Notifier>) -> (LiveExec, LiveExec) {
    let doc = spec_cfg();
    let unused: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
    let clk: Rc<dyn Clock> = Rc::new(SysClock::new());
    let (kc, kr) = venue_cfg(&doc, "kalshi", dir, &json!({}));
    let mut ka = KeepAlive::new(vec!["external-api.kalshi.com"], "pmr-test", 30.0); ka.redirect_plain("external-api.kalshi.com", unused);
    let k = KalshiClient::new(Mode::Live, kc, KExtra::from_json(&kr), "external-api.kalshi.com", Some(ksigner()), Box::new(ka), clk.clone()).unwrap();
    let (pc, pr) = venue_cfg(&doc, "pm", dir, &json!({}));
    let mut pa = KeepAlive::new(vec![API_HOST, GATEWAY_HOST], "pmr-test", 30.0); pa.redirect_plain(API_HOST, unused); pa.redirect_plain(GATEWAY_HOST, unused);
    let p = PmClient::new(Mode::Live, pc, PExtra::from_json(&pr), Some(psigner()), Box::new(pa), clk).unwrap();
    let mut kx = LiveExec::new(Client::K(Box::new(k)), None, Box::new(|_| {}));
    let mut px = LiveExec::new(Client::P(Box::new(p)), None, Box::new(|_| {}));
    kx.notifier = Some(n.clone()); px.notifier = Some(n);
    (kx, px)
}

fn parity(with_miss: bool) {
    let doc = load("cases.json");
    let exp = load("expected.json")[if with_miss { "with_miss" } else { "no_miss" }].clone();
    let srv = discord();
    let now = crate::tm::parse_ts(doc["now"].as_str().unwrap()).unwrap();
    let (logs, log) = logger();
    let miss = if with_miss { Some(doc["miss_url"].as_str().unwrap().to_string()) } else { None };
    let mut n = Notifier::start("live", doc["live_url"].as_str().unwrap().into(), miss, cfg_fast(), Box::new(move || now), log, poster_to(srv.addr));
    n.not_before = crate::tm::parse_ts(doc["not_before"].as_str().unwrap()).unwrap();
    let n = Rc::new(n);
    let tmp = TmpDir::new("notify");
    let (mut kx, mut px) = live_execs(&tmp.0, n.clone());
    let mut seen = 0;
    let mut bad = vec![];
    for c in doc["cases"].as_array().unwrap() {
        let name = c["name"].as_str().unwrap();
        match c["kind"].as_str().unwrap() {
            "trade" => { n.trade(&c["rec"]); }
            "rollup" => { n.rollup(&c["js"]); }
            "halt" => { let w = c["why"].as_str().unwrap(); if c["venue"] == "kalshi" { kx.halt(w) } else { px.halt(w) } }
            k => panic!("kind {}", k),
        }
        settled(&n, 5.0);
        let log = srv.log();
        let got: Vec<Value> = log[seen..].iter().map(|r| {
            assert_eq!(r.header("content-type"), Some("application/json"));
            json!({"route": route_of(&r.path, &doc), "body": r.body})
        }).collect();
        seen = log.len();
        if Value::Array(got.clone()) != exp[name] { bad.push(format!("{}:\n  rust {}\n  py   {}", name, Value::Array(got), exp[name])); }
    }
    assert!(bad.is_empty(), "{} case(s) differ:\n{}", bad.len(), bad.join("\n"));
    let s = n.stats.lock().unwrap().clone();
    assert_eq!((s.failed, s.dropped, s.duplicate, s.skipped_old), (0, 0, 1, 2));
    for l in logs.lock().unwrap().iter() { assert!(!l.contains("TEST-TOKEN") && !l.contains("api/webhooks"), "webhook leaked into log: {}", l); }
    assert!(!format!("{:?}", n).contains("TEST-TOKEN"));
}

#[test] fn discord_parity_with_misses_webhook() { parity(true) }
#[test] fn discord_parity_without_misses_webhook() { parity(false) }

fn hook_files(dir: &std::path::Path, live: Option<&str>, miss: Option<&str>) -> Value {
    let (lf, mf) = (dir.join("live_webhook.txt"), dir.join("miss_webhook.txt"));
    if let Some(l) = live { std::fs::write(&lf, format!("{}\n", l)).unwrap(); }
    if let Some(m) = miss { std::fs::write(&mf, m).unwrap(); }
    json!({"live_discord_webhook_file": lf.to_str().unwrap(), "miss_discord_webhook_file": mf.to_str().unwrap(), "live_ping_user_id": "000000000000000000"})
}
const L: &str = "https://discord.com/api/webhooks/111/LIVE-TEST-TOKEN";
const M: &str = "https://discord.com/api/webhooks/222/MISS-TEST-TOKEN";

#[test]
fn paper_and_dry_never_post() {
    let srv = discord();
    let tmp = TmpDir::new("nh");
    let cfg = hook_files(&tmp.0, Some(L), Some(M));
    for mode in ["paper", "dry", "shadow", ""] {
        let (_l, log) = logger();
        let r = make_live_notifier(mode, &cfg, log, Box::new(crate::tm::now_et), poster_to(srv.addr)).unwrap();
        assert!(r.is_none(), "{} built a notifier", mode);
    }
    // and with the files missing, paper / dry still start (they never read them)
    let cfg2 = json!({"live_discord_webhook_file": "/nonexistent/x", "miss_discord_webhook_file": "/nonexistent/y"});
    assert!(make_live_notifier("paper", &cfg2, Box::new(|_| {}), Box::new(crate::tm::now_et), poster_to(srv.addr)).unwrap().is_none());
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(srv.log().len(), 0);
}

#[test]
fn live_refuses_without_live_webhook_file() {
    let srv = discord();
    let tmp = TmpDir::new("nr");
    let no = |cfg: &Value| make_live_notifier("live", cfg, Box::new(|_| {}), Box::new(crate::tm::now_et), poster_to(srv.addr)).err().expect("must refuse");
    let e = no(&hook_files(&tmp.0, None, Some(M)));
    assert!(e.contains("missing or empty") && !e.contains("TEST-TOKEN"), "{}", e);
    no(&hook_files(&tmp.0, Some("short"), Some(M)));                       // <= 20 bytes, like run.check_live_webhook
    let e = no(&hook_files(&tmp.0, Some("https://example.com/api/webhooks/1/abcdefghijklmnop"), Some(M)));
    assert!(e.contains("not an https Discord webhook") && !e.contains("example.com"), "{}", e);
    // misses file missing -> starts with a warning (no URL in it); misses then go to the live webhook, no ping
    let tmp2 = TmpDir::new("nr2");
    let (logs, log) = logger();
    let n = make_live_notifier("live", &hook_files(&tmp2.0, Some(L), None), log, Box::new(crate::tm::now_et), poster_to(srv.addr)).unwrap().unwrap();
    assert!(!n.has_miss_route());
    let l = logs.lock().unwrap().join("\n");
    assert!(l.contains("WARNING misses webhook file missing") && !l.contains("TEST-TOKEN"));
    n.halt("Kalshi", "x");
    settled(&n, 5.0);
    let log = srv.log();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].path, "/api/webhooks/111/LIVE-TEST-TOKEN");
    assert!(!log[0].body.contains("content") && log[0].body.contains("\"allowed_mentions\": {\"parse\": []}"));
}

fn trade_rec(tid: &str, t: &str, outcome: &str) -> Value {
    let mut r = load("cases.json")["cases"][0]["rec"].clone();
    r["trade_id"] = json!(tid); r["t_detect"] = json!(t); r["t_end"] = json!(t); r["outcome"] = json!(outcome);
    r
}

#[test]
fn one_post_per_event_and_no_replays() {
    let srv = discord();
    let now = crate::tm::now_et();
    let ts = |us: i64| crate::tm::fmt_ms(us);
    let (_l, log) = logger();
    let n = Notifier::start("live", L.into(), Some(M.into()), cfg_fast(), Box::new(crate::tm::now_et), log, poster_to(srv.addr));
    // restart replay: trades detected before this run started (older than the 10 s grace) are never posted
    assert!(!n.trade(&trade_rec("old-1", &ts(now - 60_000_000), "hedged")));
    assert!(!n.trade(&trade_rec("old-2", &ts(now - 11_000_000), "leg1_no_fill")));
    // new events: one post each, repeats of the same trade id never post again
    for _ in 0..3 { n.trade(&trade_rec("t-new", &ts(now), "hedged")); }
    for _ in 0..2 { n.trade(&trade_rec("t-miss", &ts(now), "unwound")); }
    settled(&n, 5.0);
    let log = srv.log();
    assert_eq!(log.len(), 2, "{:?}", log.iter().map(|r| r.path.clone()).collect::<Vec<_>>());
    assert!(log[0].path.ends_with("LIVE-TEST-TOKEN") && log[0].body.contains("\"content\": \"<@000000000000000000>\""));
    assert!(log[1].path.ends_with("MISS-TEST-TOKEN") && !log[1].body.contains("\"content\""));
    let s = n.stats.lock().unwrap().clone();
    assert_eq!((s.sent, s.skipped_old, s.duplicate), (2, 2, 3));
}

#[test]
fn retries_429_then_5xx_bounded_and_4xx_gives_up() {
    let srv = MockServer::start(None);
    srv.route("POST", "/api/webhooks/111/*", vec![Reply::Json(429, r#"{"retry_after": 0.5}"#.into()), Reply::Json(204, String::new())]);
    srv.route_full("POST", "/api/webhooks/222/*", vec![], Some(Reply::Json(503, "{}".into())), None);
    srv.route_full("POST", "/api/webhooks/333/*", vec![], Some(Reply::Json(400, "{}".into())), None);
    let mk = |live: &str| Notifier::start("live", live.into(), None, cfg_fast(), Box::new(crate::tm::now_et), Box::new(|_| {}), poster_to(srv.addr));
    let t0 = Instant::now();
    let a = mk(L); a.halt("Kalshi", "x"); settled(&a, 5.0);
    let waited = t0.elapsed().as_secs_f64();
    assert!(waited >= 0.5, "429 retry_after not honoured ({:.3}s)", waited);
    assert_eq!(a.stats.lock().unwrap().sent, 1);
    let b = mk("https://discord.com/api/webhooks/222/FIVE-TEST-TOKEN"); b.halt("Kalshi", "x"); settled(&b, 5.0);
    assert_eq!(b.stats.lock().unwrap().failed, 1);
    let c = mk("https://discord.com/api/webhooks/333/FOUR-TEST-TOKEN"); c.halt("Kalshi", "x"); settled(&c, 5.0);
    assert_eq!(c.stats.lock().unwrap().failed, 1);
    let count = |p: &str| srv.log().iter().filter(|r| r.path.starts_with(p)).count();
    assert_eq!(count("/api/webhooks/111/"), 2);
    assert_eq!(count("/api/webhooks/222/"), 4);   // 1 + max_retries 3
    assert_eq!(count("/api/webhooks/333/"), 1);   // other 4xx: give up
}

#[test]
fn enqueue_never_blocks_the_order_path() {
    let srv = MockServer::start(None);
    srv.route_full("POST", "/api/webhooks/*", vec![], Some(Reply::Hang(3000)), None);
    let mut cfg = cfg_fast(); cfg.max_queue = 4; cfg.timeout_s = 3.0;
    let n = Notifier::start("live", L.into(), Some(M.into()), cfg, Box::new(crate::tm::now_et), Box::new(|_| {}), poster_to(srv.addr));
    let now = crate::tm::now_et();
    let mut worst = Duration::ZERO;
    for i in 0..50 {
        let t = Instant::now();
        n.trade(&trade_rec(&format!("t-{}", i), &crate::tm::fmt_ms(now), "hedged"));
        worst = worst.max(t.elapsed());
    }
    assert!(worst < Duration::from_millis(5), "trade() blocked for {:?}", worst);
    let s = n.stats.lock().unwrap().clone();
    assert!(s.dropped > 0 && s.queued <= 5, "{:?}", s);     // bounded queue: excess alerts dropped, never waited on
    let t = Instant::now(); n.drain(0.2); assert!(t.elapsed() < Duration::from_secs(1));
}

#[test]
fn alert_rec_timing_and_order_ids() {
    let mut b = AlertBook::default();
    let us = |s: &str| crate::tm::parse_ts(s).unwrap();
    let i = b.by_attempt.entry("t-9".into()).or_default();
    i.orders.push(OrderTime { stage: "leg1".into(), filled: 5.0, avg_px: Some(0.41), t_send: us("2026-12-14 15:00:00.000"), t_fill: Some(us("2026-12-14 15:00:00.142")) });
    i.orders.push(OrderTime { stage: "leg2".into(), filled: 5.0, avg_px: Some(0.55), t_send: us("2026-12-14 15:00:00.150"), t_fill: Some(us("2026-12-14 15:00:00.391")) });
    i.kalshi_orders.push("k-1".into()); i.pm_orders.push("p-1".into());
    let mut rec = trade_rec("t-9", "2026-12-14 15:00:00.000", "hedged");
    for k in ["_timing", "kalshi_orders", "pm_orders"] { rec.as_object_mut().unwrap().remove(k); }
    let r = b.alert_rec(rec);
    assert_eq!(r["kalshi_orders"], "k-1"); assert_eq!(r["pm_orders"], "p-1");
    assert_eq!(r["_timing"]["leg1_t_fill"], "2026-12-14 15:00:00.142");
    assert_eq!(r["_timing"]["t_hedged"], "2026-12-14 15:00:00.391");
    let body = dumps(&trade_embed(&r, "live", "PM US leg LIVE | Kalshi leg LIVE"));
    assert!(body.contains("leg 1 142 ms\\nhedge 249 ms"), "{}", body);
    assert!(b.by_attempt.is_empty());
}

#[test]
fn pm_exch_time_first_fill() {
    use super::pm::exch_time;
    assert_eq!(exch_time(Some(&json!({"executions": [{"type": "EXECUTION_TYPE_PARTIAL_FILL", "transactTime": "2026-12-14T20:00:00.142Z"}]}))), Some(json!("2026-12-14T20:00:00.142Z")));
    assert_eq!(exch_time(Some(&json!({"executions": [{"type": "NEW", "transactTime": "x"}, {"type": "FILL", "transact_time_ms": "1765742400142"}]}))), Some(json!(1765742400142i64)));
    assert_eq!(exch_time(Some(&json!({"executions": []}))), None);
    assert_eq!(exch_time(None), None);
}


/// Real data (PC, Dec 14 2026): the rollup Rust builds from the day's trades + settlements must equal pt129's own
/// daily summary (Outputs.summary) and the posted embed must be byte-identical to pt129's.
#[test]
fn rollup_matches_python_daily_summary_on_real_data() {
    let fix = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/rollup-real");
    let exp: Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/expected.json", fix)).unwrap()).unwrap();
    let csv_rows = |p: &str| -> Vec<serde_json::Map<String, Value>> {
        let t = match std::fs::read_to_string(p) { Ok(t) => t, Err(_) => return vec![] };
        let mut l = t.lines();
        let h: Vec<String> = crate::streamcsv::split_csv(l.next().unwrap().trim_start_matches('\u{feff}')).iter().map(|c| c.to_string()).collect();
        l.filter(|x| !x.is_empty()).map(|x| h.iter().cloned().zip(crate::streamcsv::split_csv(x).iter().map(|c| Value::String(c.to_string()))).collect()).collect()
    };
    for case in ["paper", "live"] {
        let trades: Vec<Value> = csv_rows(&format!("{}/{}-trades.csv", fix, case)).into_iter().map(Value::Object).collect();
        let settled: std::collections::HashMap<String, f64> = csv_rows(&format!("{}/{}-settlements.csv", fix, case)).into_iter()
            .map(|r| (r["trade_id"].as_str().unwrap().to_string(), r["realized_pnl"].as_str().unwrap().parse().unwrap())).collect();
        let s = &exp[case]["summary"];
        let w = s["would_halt_gross"].get("t").and_then(|t| t.as_str()).map(String::from);
        let js = rollup_js(s["date"].as_str().unwrap(), &trades, &settled, s["daily_loss_basis"].as_str().unwrap(),
            s["daily_net_pnl_tracked_usd"].as_f64().unwrap(), s["daily_gross_losses_tracked_usd"].as_f64().unwrap(), s["halted_by_daily_loss_limit"].as_bool().unwrap(), w);
        for b in ["normal_1_to_5pct", "over_5pct_bucket"] {
            for (k, v) in js[b].as_object().unwrap() {
                assert_eq!(v.as_f64(), s[b][k].as_f64(), "{} {}.{}: rust {} python {}", case, b, k, v, s[b][k]);
            }
        }
        let body = dumps(&J::o(vec![("embeds", J::A(vec![rollup_embed(&js, "live")])), ("allowed_mentions", J::o(vec![("parse", J::A(vec![]))]))]));
        assert_eq!(body, exp[case]["body"].as_str().unwrap(), "{} rollup embed differs", case);
    }
}

#[test]
fn rich_embed_includes_leg_totals_all_in_profit_pct_and_bot_pnl() {
    let rec = json!({
        "trade_id": "20261218184536730-0001",
        "trade_date": "2026-12-18",
        "outcome": "hedged",
        "bucket": "normal",
        "event": "XRP Up or Down 15m",
        "edge_seen_pct": 1.786,
        "leg1_venue": "kalshi",
        "leg1_side": "No XRP Up 15m",
        "leg1_px_seen": 0.44,
        "qty_leg1": 3,
        "fees_leg1": 0.0518,
        "leg2_venue": "pm",
        "leg2_side": "Yes XRP Up 15m",
        "leg2_px_seen": 0.52,
        "leg2_avg_px": 0.53,
        "qty_hedged": 3.0,
        "fees_leg2": 0.015,
        "pm_fee_charged": 0.05,
        "wagered": 2.91,
        "expected_pnl": 0.0232,
        "kalshi_ticker": "KXXRP15M-26DEC181900-00",
        "pm_slug": "cpcxrp-xrp-updown-15m-2026-12-18-2345z",
        "settle_et": "2026-12-18 19:00:00",
        "_bot_pnl": {"since": "2026-12-18", "pnl": -0.1357, "trades": 3, "start_portfolio": 65.0}
    });
    let emb = dumps(&trade_embed_with(&rec, "live", "PM US leg LIVE | Kalshi leg LIVE", true));
    assert!(emb.contains("3x @ $0.44 = $1.32 + $0.052 fee"), "{}", emb);
    assert!(emb.contains("**$1.372**"), "{}", emb);
    assert!(emb.contains("3x @ $0.53 = $1.59 + $0.015 net fee"), "{}", emb);
    assert!(emb.contains("**$1.605** ($1.64 upfront)"), "{}", emb);
    assert!(emb.contains("Wagered $2.91 + $0.067 net fees = **$2.977** ($3.01 upfront)"), "{}", emb);
    assert!(emb.contains("$3.00 payout"), "{}", emb);
    assert!(emb.contains("+$0.023 (+0.80% of wagered)"), "{}", emb);
    assert!(emb.contains("Total Bot PnL (since 2026-12-18)"), "{}", emb);
    assert!(emb.contains("-$0.136 (-0.21% of $65.00 \\u00b7 3 filled trades)"), "{}", emb);

    let halt_rec = json!({"trade_id": "h1", "outcome": "unclear_halt", "event": "ZEC Up 15m", "leg1_venue": "kalshi", "leg2_venue": "pm"});
    let hemb = dumps(&trade_embed_with(&halt_rec, "live", "PM US leg LIVE | Kalshi leg LIVE", true));
    assert!(hemb.contains("Unclear / Halted"), "{}", hemb);

    // Seed PnL from records-*.jsonl and verify deduplication
    let tmp = TmpDir::new("pnlseed");
    let lines = [
        json!({"kind":"trade","mode":"live","rec":{"trade_id":"t1","trade_date":"2026-12-17","qty_leg1":2,"expected_pnl":1.0}}),
        json!({"kind":"trade","mode":"live","rec":{"trade_id":"t2","trade_date":"2026-12-18","qty_leg1":3,"expected_pnl":0.0232}}),
        json!({"kind":"trade","mode":"live","rec":{"trade_id":"t2","trade_date":"2026-12-18","qty_leg1":3,"expected_pnl":0.0232}}),
        json!({"kind":"trade","mode":"live","rec":{"trade_id":"t3","trade_date":"2026-12-18","qty_leg1":3,"expected_pnl":-0.1589}}),
        json!({"kind":"trade","mode":"live","rec":{"trade_id":"t4","trade_date":"2026-12-18","qty_leg1":0,"expected_pnl":0.0}}),
    ];
    std::fs::write(tmp.0.join("records-2026-12-18.jsonl"), lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n")).unwrap();
    let srv = discord();
    let (_l, log) = logger();
    let n = Rc::new(Notifier::start("live", format!("https://discord.com/api/webhooks/1/tok"), None, cfg_fast(), Box::new(|| 0), log, poster_to(srv.addr)));
    let mut al = LiveAlerts::new(n, Rc::new(std::cell::RefCell::new(AlertBook::default())), &json!({}));
    al.seed_pnl_from_dir(&tmp.0, "2026-12-18");
    assert!((al.bot_pnl_usd - (0.0232 - 0.1589)).abs() < 1e-6, "got {}", al.bot_pnl_usd);
    assert_eq!(al.bot_filled_trades, 2);
}

#[test]
fn rich_embed_routes_one_sided_fill_to_live_and_respects_pnl_since_ts() {
    let srv = discord();
    let (_l, log) = logger();
    let mut cfg = cfg_fast();
    cfg.rich_embed = true;
    let now = crate::tm::parse_ts("2026-12-18 19:32:00").unwrap();
    let mut n = Notifier::start("live", L.into(), Some(M.into()), cfg, Box::new(move || now), log, poster_to(srv.addr));
    n.not_before = crate::tm::parse_ts("2026-12-18 19:30:00").unwrap();
    // One-sided unwound fill -> Route::Live (same channel as hedged)
    n.trade(&json!({
        "trade_id": "one1",
        "trade_date": "2026-12-18",
        "t_detect": "2026-12-18 19:31:00.000",
        "t_end": "2026-12-18 19:31:04.000",
        "outcome": "unwound",
        "qty_leg1": 3,
        "qty_hedged": 0,
        "event": "XRP Up 15m",
        "leg1_venue": "pm",
        "leg2_venue": "kalshi"
    }));
    // Zero-fill miss -> Route::Miss
    n.trade(&json!({
        "trade_id": "miss1",
        "trade_date": "2026-12-18",
        "t_detect": "2026-12-18 19:31:10.000",
        "t_end": "2026-12-18 19:31:10.100",
        "outcome": "leg1_no_fill",
        "qty_leg1": 0,
        "qty_hedged": 0,
        "event": "BTC Up 15m",
        "leg1_venue": "pm",
        "leg2_venue": "kalshi"
    }));
    settled(&n, 5.0);
    let logs = srv.log();
    assert_eq!(logs.len(), 2, "{:?}", logs);
    assert_eq!(logs[0].path, "/api/webhooks/111/LIVE-TEST-TOKEN", "one-sided fill must go to live channel");
    assert_eq!(logs[1].path, "/api/webhooks/222/MISS-TEST-TOKEN", "zero-fill miss must stay on miss channel");

    // Verify bot_pnl_since_ts and bot_start_portfolio_usd
    let tmp = TmpDir::new("pnlreset");
    let lines = [
        json!({"kind":"trade","mode":"live","rec":{"trade_id":"old1","trade_date":"2026-12-18","t_detect":"2026-12-18 18:45:36.730","qty_leg1":3,"expected_pnl":-0.268}}),
        json!({"kind":"trade","mode":"live","rec":{"trade_id":"new1","trade_date":"2026-12-18","t_detect":"2026-12-18 19:31:00.000","qty_leg1":2,"expected_pnl":0.05}}),
    ];
    std::fs::write(tmp.0.join("records-2026-12-18.jsonl"), lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n")).unwrap();
    let cfg_json = json!({"bot_start_portfolio_usd": 73.39, "bot_pnl_since_ts": "2026-12-18 19:30:00"});
    let mut al = LiveAlerts::new(Rc::new(n), Rc::new(std::cell::RefCell::new(AlertBook::default())), &cfg_json);
    assert!((al.bot_start_portfolio - 73.39).abs() < 1e-6);
    assert_eq!(al.bot_pnl_since, "2026-12-18 19:30:00");
    al.seed_pnl_from_dir(&tmp.0, "2026-12-18");
    assert!((al.bot_pnl_usd - 0.05).abs() < 1e-6, "got {}", al.bot_pnl_usd);
    assert_eq!(al.bot_filled_trades, 1);
}


fn r17_style_rec(style: &str, tid: &str, outcome: &str, pnl: f64) -> Value {
    json!({
        "style": style, "trade_id": tid, "trade_date": "2026-12-20", "outcome": outcome,
        "t_detect": "2026-12-20 12:30:00.000", "t_end": "2026-12-20 12:30:00.000",
        "event": "BTC hourly", "leg1_venue": "pm", "leg2_venue": "kalshi", "leg1_side": "Yes maker quote",
        "qty_leg1": 1.0, "leg1_px_seen": 0.40, "qty_hedged": if outcome == "hedged" { 1.0 } else { 0.0 },
        "leg2_avg_px": 0.55, "wagered": 0.95, "expected_pnl": pnl
    })
}

#[test]
fn r17_cards_label_maker_vs_taker_and_show_style_and_total_pnl() {
    let mut taker = r17_style_rec("taker", "t1", "hedged", 0.02);
    taker["_style_pnl"] = json!({"since": "2026-12-19 20:28:48", "pnl": 1.25, "trades": 4});
    taker["_bot_pnl"] = json!({"since": "2026-12-19 20:28:48", "pnl": 1.40, "trades": 6, "start_portfolio": 65.0});
    let t = dumps(&trade_embed_with(&taker, "live", "PM US leg LIVE | Kalshi leg LIVE", true));
    assert!(t.contains("[Taker] "), "{}", t);
    let (a, b) = (t.find("Taker PnL (since").expect(&t), t.find("Total Bot PnL (since").expect(&t));
    assert!(a < b, "style PnL must be directly above Total Bot PnL: {}", t);
    assert!(t.contains("+$1.250") && t.contains("+$1.400"), "{}", t);

    let mut maker = r17_style_rec("maker", "mk-1", "hedged", 0.03);
    maker["_style_pnl"] = json!({"since": "2026-12-19 20:28:48", "pnl": 0.15, "trades": 2});
    maker["_bot_pnl"] = json!({"since": "2026-12-19 20:28:48", "pnl": 1.40, "trades": 6, "start_portfolio": 65.0});
    let m = dumps(&trade_embed_with(&maker, "live", "PM US leg LIVE | Kalshi leg LIVE", true));
    assert!(m.contains("[Maker] "), "{}", m);
    let (a, b) = (m.find("Maker PnL (since").expect(&m), m.find("Total Bot PnL (since").expect(&m));
    assert!(a < b, "{}", m);
    assert!(!m.contains("Taker PnL"), "{}", m);
}

#[test]
fn r17_maker_and_taker_pnl_tracked_independently_and_total_is_sum() {
    let srv = discord();
    let now = crate::tm::parse_ts("2026-12-20 12:30:05").unwrap();
    let (_logs, log) = logger();
    let doc = load("cases.json");
    let n = Rc::new(Notifier::start("live", doc["live_url"].as_str().unwrap().into(), Some(doc["miss_url"].as_str().unwrap().to_string()),
        { let mut c = cfg_fast(); c.rich_embed = true; c }, Box::new(move || now), log, poster_to(srv.addr)));
    let book = Rc::new(std::cell::RefCell::new(AlertBook::default()));
    let mut al = LiveAlerts::new(n.clone(), book, &json!({"bot_pnl_since_ts": "2026-12-19 20:28:48"}));
    // taker hedged trade +0.10
    let mut tk = r17_style_rec("taker", "tk-1", "hedged", 0.10);
    tk.as_object_mut().unwrap().remove("style");
    let mut trec = crate::engine::Rec::default();
    for (k, v) in tk.as_object().unwrap() { let k: &'static str = Box::leak(k.clone().into_boxed_str()); let vv = match v { Value::String(x) => crate::engine::Val::S(x.clone()), Value::Number(n) => crate::engine::Val::F(n.as_f64().unwrap()), _ => crate::engine::Val::S(String::new()) }; trec.set(k, vv); }
    al.on_events(&[crate::engine::Event::Trade(trec)]);
    // maker hedged +0.05, maker unwound -0.02, duplicate maker id ignored
    al.on_maker_outcome(r17_style_rec("maker", "mk-a", "hedged", 0.05));
    al.on_maker_outcome(r17_style_rec("maker", "mk-b", "unwound", -0.02));
    al.on_maker_outcome(r17_style_rec("maker", "mk-b", "unwound", -0.02));
    assert!((al.bot_pnl_usd - 0.10).abs() < 1e-9, "taker {}", al.bot_pnl_usd);
    assert!((al.maker_pnl_usd - 0.03).abs() < 1e-9, "maker {}", al.maker_pnl_usd);
    settled(&n, 5.0);
    let posts: Vec<Value> = srv.log().iter().map(|r| json!({"route": route_of(&r.path, &doc), "body": r.body})).collect();
    assert_eq!(posts.len(), 3, "duplicate maker outcome must not post twice: {:?}", posts);
    let body = |i: usize| posts[i]["body"].as_str().unwrap().to_string();
    assert!(body(0).contains("[Taker] ") && body(0).contains("Taker PnL (since"), "{}", body(0));
    assert!(body(1).contains("[Maker] ") && body(1).contains("Maker PnL (since"), "{}", body(1));
    // maker hedged -> live channel with ping; maker unwound -> misses channel, no ping
    assert_eq!(posts[1]["route"], "live", "{}", body(1));
    assert!(body(1).contains("<@"), "{}", body(1));
    assert_eq!(posts[2]["route"], "miss", "{}", body(2));
    assert!(!body(2).contains("<@"), "{}", body(2));
    // totals: after maker outcomes total = 0.10 + 0.03
    assert!(body(2).contains("Total Bot PnL (since") && body(2).contains("+$0.130"), "{}", body(2));
    assert!(body(2).contains("+$0.030"), "maker pnl {}", body(2));
}
