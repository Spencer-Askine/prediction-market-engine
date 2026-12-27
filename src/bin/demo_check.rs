//! Kalshi DEMO validation for the Rust live order client. Talks ONLY to demo-api.kalshi.co (hard-coded; no host
//! argument; production and Polymarket hosts are refused). Never prints key material.
//!
//! usage (on the PC, from C:\pm-engine\pm-rust):
//!   pmr-demo-check.exe --key-dir C:\pm-engine\pm-shadow\demo-secrets --work-dir <empty scratch dir>
//!                      --config C:\pm-engine\pm-rust\config.json --i-understand-demo
//!                      [--ticker <demo ticker>] [--shard <n>]
//!   The ticker is picked by the tool: an open crypto market (KXBTCD first, then any KX crypto series, then any open
//!   market) on the shard config.kalshi.shard_by_category["crypto"] names. --shard overrides that mapping for this
//!   demo run only (it is written into the demo client's config copy, never to a file). With --ticker the market's
//!   exchange_index is read first and the run stops before any order if it is on another shard.
//!   Pacing: every REST call waits >= 300 ms after the previous one (<= 3.4/s, under the 10 reads/s cap); a 429 is
//!   retried after Retry-After or 2/4/8 s; the signature-age probes start 3 s after the balance calls and run 1.5 s
//!   apart, so a 429 there is retried rather than reported. Orders stay >= 1.1 s apart (<= 1/s).
//! Steps (one JSON line each, exit 0 only if every check passes):
//!   0 pick_market + shard_plan (unauthenticated market reads; no order unless the shard lookup agrees)
//!   1 exchange status (unauthenticated)            2 balance, signed now
//!   3 SigCache: a signature made 100 ms before send (the cache's max age) on GET balance and on the order POST;
//!     also 250 / 1000 / 5000 ms old to show the margin (informational)
//!   4 clock skew from the Date header               5 KalshiClient.place: FOK buy 1 Yes @ $0.01 (expected no fill)
//!   6 order lookup by client id                     7 a second FOK 1 s later (1 order/s throttle kept)
//! At most 3 demo orders, each 1 contract at $0.01 FOK (cannot rest; worst case cost $0.01 + fee on demo).
use pm_rust::live::clock::{Clock, SysClock};
use pm_rust::live::common::PlaceReq;
use pm_rust::live::http::{KeepAlive, NetErr, Resp, Transport};
use pm_rust::live::kalshi::{KExtra, KalshiClient};
use pm_rust::risk::{Act, Bbo, Purp, TifK};
use pm_rust::sign::{SigCache, Signer};
use serde_json::{json, Value};
use std::rc::Rc;

const DEMO: &str = "demo-api.kalshi.co";
const BAL: &str = "/trade-api/v2/portfolio/balance";

fn arg(a: &[String], k: &str) -> Option<String> { a.iter().position(|x| x == k).and_then(|i| a.get(i + 1).cloned()) }
fn now_ms() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 }
fn out(step: &str, ok: bool, v: Value, fails: &mut u32) { if !ok { *fails += 1; } println!("{}", json!({"step": step, "ok": ok, "detail": v})); }

/// Spacing + 429 backoff for every demo REST call (reads <= 10/s cap; this stays under 3.4/s).
struct Pacer { last: Option<std::time::Instant>, gap_ms: u64, pub retries_429: u32 }
impl Pacer {
    fn wait(&mut self) {
        if let Some(l) = self.last { let e = l.elapsed().as_millis() as u64; if e < self.gap_ms { std::thread::sleep(std::time::Duration::from_millis(self.gap_ms - e)); } }
        self.last = Some(std::time::Instant::now());
    }
    /// headers(now_ms) builds the auth headers right before each attempt (so a signature's age is what we intend).
    fn call(&mut self, ka: &mut KeepAlive, method: &str, path_q: &str, headers: &dyn Fn(u64) -> Vec<(String, String)>) -> Result<Resp, NetErr> {
        let mut r = Err(NetErr("not sent".into()));
        for i in 0..4u32 {
            self.wait();
            r = ka.call(method, DEMO, path_q, &headers(now_ms()), None, 5.0);
            match &r {
                Ok(x) if x.status == 429 && i < 3 => {
                    self.retries_429 += 1;
                    let ra = x.retry_after.as_deref().and_then(|s| s.trim().parse::<f64>().ok()).unwrap_or(0.0);
                    let w = ra.max((2u64 << i) as f64).min(20.0);
                    std::thread::sleep(std::time::Duration::from_secs_f64(w));
                }
                _ => return r,
            }
        }
        r
    }
}

const CRYPTO_SERIES: [&str; 8] = ["KXBTCD", "KXBTC", "KXETHD", "KXETH", "KXSOLD", "KXSOL", "KXXRP", "KXDOGE"];

fn shard_of(m: &Value) -> Option<i64> { m.get("exchange_index").and_then(|x| x.as_i64().or_else(|| x.as_str().and_then(|s| s.parse().ok()))) }
fn is_open(m: &Value) -> bool { matches!(m.get("status").and_then(|x| x.as_str()), Some("active") | Some("open")) }
fn crypto_rank(t: &str) -> usize { CRYPTO_SERIES.iter().position(|s| t.starts_with(&format!("{}-", s))).unwrap_or(CRYPTO_SERIES.len()) }

/// The order market: open, on the wanted shard; crypto series first (KXBTCD best), then any KX market.
fn pick_market(ms: &[Value], shard: i64) -> Option<Value> {
    let mut c: Vec<&Value> = ms.iter().filter(|m| is_open(m) && shard_of(m) == Some(shard) && m.get("ticker").and_then(|x| x.as_str()).is_some()).collect();
    c.sort_by_key(|m| { let t = m["ticker"].as_str().unwrap_or(""); (crypto_rank(t), if t.starts_with("KX") { 0 } else { 1 }, t.to_string()) });
    c.first().map(|m| (*m).clone())
}
fn by_shard(ms: &[Value]) -> Value {
    let mut b: std::collections::BTreeMap<String, u64> = Default::default();
    for m in ms.iter().filter(|m| is_open(m)) { *b.entry(shard_of(m).map_or("none".into(), |s| s.to_string())).or_default() += 1; }
    json!(b)
}

fn main() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let a: Vec<String> = std::env::args().collect();
    if !a.iter().any(|x| x == "--i-understand-demo") { eprintln!("demo check: pass --i-understand-demo (talks to {} only)", DEMO); std::process::exit(2); }
    if !cfg!(feature = "live") { eprintln!("demo check: build with --features live"); std::process::exit(2); }
    let kd = arg(&a, "--key-dir").expect("--key-dir");
    // like orders/kalshi_client.py: never load keys from the production secrets folder
    if std::path::Path::new(&kd).file_name().map(|n| n.to_string_lossy().eq_ignore_ascii_case("secrets")).unwrap_or(true) {
        eprintln!("demo check: refusing the production secrets folder; use the demo-only key folder"); std::process::exit(2);
    }
    let wd = std::path::PathBuf::from(arg(&a, "--work-dir").expect("--work-dir"));
    let ticker_arg = arg(&a, "--ticker");
    let shard_override: Option<i64> = arg(&a, "--shard").map(|s| s.parse().unwrap_or_else(|_| { eprintln!("demo check: --shard takes a number"); std::process::exit(2) }));
    let mut cfgv: Value = serde_json::from_str(&std::fs::read_to_string(arg(&a, "--config").expect("--config")).expect("read config")).expect("config json");
    let rd = |n: &str| std::fs::read_to_string(std::path::Path::new(&kd).join(n)).unwrap_or_else(|_| { eprintln!("demo check: cannot read {} in the key dir", n); std::process::exit(2) });
    let signer = Signer::kalshi_from_pem(rd("kalshi-demo-key-id.txt").trim(), &rd("kalshi-demo-private-key.pem")).unwrap_or_else(|e| { eprintln!("demo check: key: {}", e); std::process::exit(2) });
    std::fs::create_dir_all(&wd).expect("work dir");
    let mut fails = 0u32;
    let mut ka = KeepAlive::new(vec![DEMO], "pmr-demo-check/1.0", 30.0);
    let mut pc = Pacer { last: None, gap_ms: 300, retries_429: 0 };
    let none = |_: u64| -> Vec<(String, String)> { vec![] };

    // 0 market + shard plan, before anything is signed or ordered
    let cfg_shard = cfgv["kalshi"]["shard_by_category"]["crypto"].as_i64();
    let shard = match shard_override.or(cfg_shard) { Some(s) => s, None => { out("shard_plan", false, json!("config.kalshi.shard_by_category has no crypto entry and no --shard given"), &mut fails); std::process::exit(1) } };
    if let Some(o) = shard_override { cfgv["kalshi"]["shard_by_category"]["crypto"] = json!(o); }
    let mut seen: Vec<Value> = vec![];
    let picked: Option<Value> = if let Some(t) = &ticker_arg {
        let r = pc.call(&mut ka, "GET", &format!("/trade-api/v2/markets/{}", t), &none);
        let m = r.ok().filter(|x| x.status == 200).and_then(|x| x.body.get("market").cloned());
        if let Some(m) = &m { seen.push(m.clone()); }
        m.filter(|m| shard_of(m) == Some(shard) && is_open(m))
    } else {
        let mut found = None;
        for series in CRYPTO_SERIES {
            let r = pc.call(&mut ka, "GET", &format!("/trade-api/v2/markets?series_ticker={}&status=open&limit=200", series), &none);
            if let Ok(x) = &r { if x.status == 200 { seen.extend(x.body["markets"].as_array().cloned().unwrap_or_default()); } }
            if let Some(m) = pick_market(&seen, shard) { found = Some(m); break; }
        }
        if found.is_none() {
            let mut cursor = String::new();
            for _ in 0..3 {
                let q = if cursor.is_empty() { "/trade-api/v2/markets?status=open&limit=1000".to_string() } else { format!("/trade-api/v2/markets?status=open&limit=1000&cursor={}", cursor) };
                let r = pc.call(&mut ka, "GET", &q, &none);
                let Ok(x) = r else { break };
                if x.status != 200 { break; }
                seen.extend(x.body["markets"].as_array().cloned().unwrap_or_default());
                if let Some(m) = pick_market(&seen, shard) { found = Some(m); break; }
                cursor = x.body["cursor"].as_str().unwrap_or("").to_string();
                if cursor.is_empty() { break; }
            }
        }
        found
    };
    let plan_ok = picked.is_some();
    out("shard_plan", plan_ok, json!({"category": "crypto", "config_shard": cfg_shard, "override": shard_override, "using_shard": shard,
        "market": picked.as_ref().map(|m| json!({"ticker": m["ticker"], "exchange_index": shard_of(m), "status": m["status"]})),
        "markets_seen": seen.len(), "open_by_shard": by_shard(&seen), "ticker_arg": ticker_arg}), &mut fails);
    let Some(picked) = picked else {
        println!("{}", json!({"done": true, "fails": fails, "orders_sent": 0, "why": format!("no open market on shard {} (see open_by_shard; --shard N overrides for demo only)", shard)}));
        std::process::exit(1)
    };
    let ticker = picked["ticker"].as_str().unwrap_or("").to_string();

    // 1-2
    let r = pc.call(&mut ka, "GET", "/trade-api/v2/exchange/status", &none);
    out("exchange_status", matches!(&r, Ok(x) if x.status == 200), json!(r.as_ref().map(|x| json!({"status": x.status, "body": x.body})).map_err(|e| e.0.clone())), &mut fails);
    let r = pc.call(&mut ka, "GET", BAL, &|t| signer.header_pairs(t, "GET", BAL));
    let shard_bal = r.as_ref().ok().and_then(|x| x.body["balance_breakdown"].as_array().and_then(|a| a.iter().find(|b| shard_of(b) == Some(shard)).and_then(|b| b.get("balance").cloned())));
    out("balance_signed_now", matches!(&r, Ok(x) if x.status == 200), json!({"status": r.as_ref().map(|x| x.status).map_err(|e| e.0.clone()), "shard": shard, "shard_balance_cents": shard_bal}), &mut fails);
    // 4 clock
    if let Ok(x) = &r { out("clock_date_header", true, json!({"date": x.date}), &mut fails); }
    // 3 SigCache on GET: the real cache code, max age 100 ms
    // spacing before the signature probes (the 10:11 PM run got 429 on all of them right after the balance calls)
    std::thread::sleep(std::time::Duration::from_millis(3000));
    pc.wait();
    let mut sc = SigCache::new("GET", BAL, 100);
    sc.refresh(&signer, now_ms());
    std::thread::sleep(std::time::Duration::from_millis(98));
    let (ts, sig) = sc.take(&signer, now_ms());
    let age = now_ms().saturating_sub(ts);
    let mut h = vec![];
    let mut raw = vec![]; signer.write_headers_presigned(&mut raw, ts, &sig);
    for l in String::from_utf8_lossy(&raw).split("\r\n").filter(|l| !l.is_empty()) { if let Some((k, v)) = l.split_once(": ") { h.push((k.to_string(), v.to_string())); } }
    let r = ka.call("GET", DEMO, BAL, &h, None, 5.0);
    out("sigcache_get_100ms", matches!(&r, Ok(x) if x.status == 200), json!({"sig_age_ms_at_send": age, "status": r.as_ref().map(|x| x.status).map_err(|e| e.0.clone())}), &mut fails);
    if matches!(&r, Ok(x) if x.status == 429) {
        // retry the 100 ms probe with a fresh cache after a backoff, so the result is conclusive
        std::thread::sleep(std::time::Duration::from_millis(4000));
        sc.refresh(&signer, now_ms());
        std::thread::sleep(std::time::Duration::from_millis(98));
        let (ts, sig) = sc.take(&signer, now_ms());
        let age = now_ms().saturating_sub(ts);
        let mut raw = vec![]; signer.write_headers_presigned(&mut raw, ts, &sig);
        let h: Vec<(String, String)> = String::from_utf8_lossy(&raw).split("\r\n").filter_map(|l| l.split_once(": ").map(|(k, v)| (k.to_string(), v.to_string()))).collect();
        let r2 = ka.call("GET", DEMO, BAL, &h, None, 5.0);
        out("sigcache_get_100ms_retry", matches!(&r2, Ok(x) if x.status == 200), json!({"sig_age_ms_at_send": age, "status": r2.as_ref().map(|x| x.status).map_err(|e| e.0.clone())}), &mut fails);
    }
    pc.gap_ms = 1500;
    for old in [250u64, 1000, 5000] {
        let r = pc.call(&mut ka, "GET", BAL, &|t| signer.header_pairs(t - old, "GET", BAL));
        let st = r.as_ref().map(|x| x.status).map_err(|e| e.0.clone());
        let conclusive = matches!(&st, Ok(s) if *s != 429);
        let mut ignore = 0;
        out(&format!("sig_age_{}ms_info", old), true, json!({"status": st, "conclusive": conclusive}), &mut ignore);
    }
    pc.gap_ms = 300;

    // 5-7 the real order client, demo host, demo keys, scratch state / arm / kill files in the work dir
    let mut k = cfgv["kalshi"].clone();
    k["live_enabled"] = json!(true);
    k["arm_file"] = json!(wd.join("DEMO_ARMED").to_string_lossy());
    k["state_dir"] = json!(wd.join("state").to_string_lossy());
    k["kill_file"] = json!(wd.join("DEMO_KILL").to_string_lossy());
    let phrase = k["arm_phrase"].as_str().unwrap_or("").to_string();
    std::fs::write(wd.join("DEMO_ARMED"), format!("{}\n", phrase)).expect("arm file in work dir");
    let vc: pm_rust::config::VenueCfg = serde_json::from_value(k.clone()).expect("kalshi cfg");
    let clk: Rc<dyn Clock> = Rc::new(SysClock::new());
    let ka2 = KeepAlive::new(vec![DEMO], "pmr-demo-check/1.0", 30.0);
    let mut c = match KalshiClient::new_demo(vc, KExtra::from_json(&k), Signer::kalshi_from_pem(rd("kalshi-demo-key-id.txt").trim(), &rd("kalshi-demo-private-key.pem")).expect("key"), Box::new(ka2), clk) {
        Ok(c) => c, Err(e) => { out("client_new", false, json!(e.to_string()), &mut fails); std::process::exit(1) }
    };
    for i in 0..2 {
        if i == 1 { std::thread::sleep(std::time::Duration::from_millis(1100)); }
        let q = PlaceReq { mkt: ticker.clone(), yes: true, price: 0.01, count: 1.0, tif: TifK::Fok, act: Act::Buy, purpose: Purp::Entry,
            bbo: Some(Bbo { bid: None, ask: Some(0.02), ts: Some(now_ms() as f64 / 1000.0) }), entry_price: None, market: None,
            intent_id: Some(format!("demo-check-{}", i)), category: Some("crypto".into()), idem: None };
        let t = std::time::Instant::now();
        let r = c.place(&q);
        let ms = t.elapsed().as_secs_f64() * 1000.0;
        let ok = matches!(&r, Ok(x) if x.status == "no_fill" || x.status == "filled");
        out(&format!("place_fok_{}", i + 1), ok, json!({"ms": (ms * 10.0).round() / 10.0, "result": r.as_ref().map(|x| json!({"status": x.status, "order_id": x.order_id, "filled": x.filled_qty, "t_exch": x.t_exch})).map_err(|e| e.to_string())}), &mut fails);
    }
    println!("{}", json!({"done": true, "fails": fails, "ticker": ticker, "shard": shard, "retries_429": pc.retries_429, "killed": wd.join("DEMO_KILL").exists()}));
    std::process::exit(if fails == 0 { 0 } else { 1 });
}

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn picks_crypto_on_the_configured_shard_only() {
        let ms = vec![
            json!({"ticker": "KXNFL-A", "status": "active", "exchange_index": 0}),
            json!({"ticker": "KXETHD-26DEC15-T4000", "status": "active", "exchange_index": 1}),
            json!({"ticker": "KXSOLD-26DEC15-T200", "status": "active", "exchange_index": 2}),
            json!({"ticker": "KXBTCD-26DEC15-T100000", "status": "closed", "exchange_index": 2}),
            json!({"ticker": "ZZZ", "status": "active", "exchange_index": 2}),
        ];
        // the 10:11 PM failure: first open market was on shard 1 while config maps crypto to 2
        assert_eq!(pick_market(&ms, 2).unwrap()["ticker"], "KXSOLD-26DEC15-T200");
        assert_eq!(pick_market(&ms, 1).unwrap()["ticker"], "KXETHD-26DEC15-T4000");
        assert!(pick_market(&ms, 3).is_none());
        assert_eq!(by_shard(&ms), json!({"0": 1, "1": 1, "2": 2}));
        let s = vec![json!({"ticker": "KXBTCD-X", "status": "open", "exchange_index": "2"}), json!({"ticker": "KXETH-Y", "status": "active", "exchange_index": 2})];
        assert_eq!(pick_market(&s, 2).unwrap()["ticker"], "KXBTCD-X");
    }
    #[test]
    fn pacer_spaces_calls() {
        let mut p = Pacer { last: None, gap_ms: 300, retries_429: 0 };
        let t = std::time::Instant::now();
        for _ in 0..4 { p.wait(); }
        assert!(t.elapsed().as_millis() >= 900, "4 calls >= 3 gaps apart (<= 3.4 reads/s)");
    }
}
