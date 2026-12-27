//! One real Discord test post through the same notifier code pmr live uses (KeepAlivePoster, worker thread, retries).
//! Reads the webhook from the PC secrets file at runtime; never prints it. Posts exactly one message, then exits.
//! usage: pmr-discord-test.exe --webhook-file <path> --i-understand-this-posts [--channel misses|live]
//!   misses (default): a "TEST - ignore" halt-style embed, no ping (allowed_mentions parse []).
//!   live: a TEST embed with the same ping payload as a hedged-trade alert (content <@user>, users [user]).
use pm_rust::notify::*;
use serde_json::json;

fn arg(a: &[String], k: &str) -> Option<String> { a.iter().position(|x| x == k).and_then(|i| a.get(i + 1).cloned()) }

fn main() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let a: Vec<String> = std::env::args().collect();
    if !a.iter().any(|x| x == "--i-understand-this-posts") { eprintln!("discord test: pass --i-understand-this-posts (posts ONE real message)"); std::process::exit(2); }
    let wf = arg(&a, "--webhook-file").expect("--webhook-file");
    let ch = arg(&a, "--channel").unwrap_or("misses".into());
    let url = std::fs::read_to_string(&wf).map(|s| s.trim().to_string()).unwrap_or_default();
    if url.len() <= 20 || split_url(&url).is_none() { eprintln!("discord test: webhook file missing, short, or not an https Discord webhook"); std::process::exit(2); }
    let mut cfg = NotifyCfg::from_json(&json!({"live_ping_user_id": "000000000000000000"}));
    cfg.max_age_min = 0.0;
    let n = Notifier::start("live", url, None, cfg, Box::new(pm_rust::tm::now_et), Box::new(|s| eprintln!("{}", s)),
        Box::new(|| Box::new(KeepAlivePoster::new()) as Box<dyn Poster>));
    let now = pm_rust::tm::fmt_ms(pm_rust::tm::now_et());
    let ok = if ch == "live" {
        // a hedged-shaped record so the payload carries the real ping fields; title says TEST
        let rec = json!({"trade_id": format!("TEST-{}", now), "t_detect": now, "t_end": now, "outcome": "hedged", "event": "TEST - Rust pmr alert check, ignore",
            "match_id": "ns|btc|2026-12-15T22:00:00Z|ge|1", "bucket": "normal", "leg1_venue": "kalshi", "leg1_side": "Yes", "leg2_venue": "pm", "leg2_side": "No",
            "qty_target": 0, "qty_leg1": 0, "qty_hedged": 0, "wagered": 0, "expected_pnl": 0});
        n.trade(&rec)
    } else {
        n.halt("TEST", &format!("Rust pmr Discord check at {} ET. Not a real halt; nothing is stopped. Ignore.", now))
    };
    n.drain(20.0);
    let s = n.stats.lock().unwrap().clone();
    println!("{}", json!({"channel": ch, "queued": ok, "sent": s.sent, "failed": s.failed, "rate_limited": s.rate_limited}));
    std::process::exit(if s.sent == 1 { 0 } else { 1 });
}
