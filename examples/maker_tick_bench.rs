//! Maker tick latency bench (offline, synthetic, no network/keys): times MakerManager::on_pair_book per PM/Kalshi
//! book tick across 150 markets with 8 slots, acking posts and landing cancels so quotes cycle like live.
//! Reports p50/p99 ns for: all ticks, ticks that emit a PostOrder (decision -> order action), and ticks on a
//! market with an active quote (resting-quote management path). Usage: maker_tick_bench [ticks] [seed]
use pm_rust::feeds::PmOrderEvt;
use pm_rust::maker::{MakerAction, MakerManager, PairQuoteInput};
use pm_rust::config::MakerCfg;
use pm_rust::tm::SEC;
use std::time::Instant;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
    fn f(&mut self) -> f64 { (self.next() >> 11) as f64 / (1u64 << 53) as f64 }
}

fn pct(v: &mut Vec<u64>, q: f64) -> u64 { if v.is_empty() { return 0; } v.sort_unstable(); v[((v.len() - 1) as f64 * q).round() as usize] }

fn main() {
    let n: usize = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(2_000_000);
    let seed: u64 = std::env::args().nth(2).and_then(|s| s.parse().ok()).unwrap_or(0x9E3779B97F4A7C15);
    let edge: f64 = std::env::args().nth(3).and_then(|s| s.parse().ok()).unwrap_or(0.025);
    // mode "churn": PM bid/ask and Kalshi ask re-drawn every tick (frequent outbids);
    // mode "static": fixed books (each market's PM bid 3c under fair, Kalshi at fair), so posted quotes rest at the
    // top and every later tick takes the resting-quote management path with no outbid (pure per-tick overhead).
    let mode = std::env::args().nth(4).unwrap_or("churn".into());
    let stat = mode == "static";
    let cfg = MakerCfg { enabled: true, dry_run: false, min_edge_pct: edge, max_order_usd: 2.0, max_open_orders: 8,
        max_open_usd: 16.0, min_kalshi_depth_mult: 3.0, cancel_before_expiry_s: 180.0, exclude_15m: true };
    if mode == "post" {
        // Decision -> PostOrder action on a fresh manager each sample (manager setup is outside the timer).
        let mut v = Vec::with_capacity(n);
        let mut rng = Rng(seed);
        let now_utc = 1_700_000_000 * SEC;
        for j in 0..n {
            let mut m = MakerManager::new(cfg.clone(), u32::MAX);
            m.on_private_ws_connected();
            let fair = 0.20 + 0.60 * rng.f();
            let k_ask = ((1.0 - fair) * 100.0).round() / 100.0;
            let bid = ((1.0 - k_ask - 0.06) * 100.0).round() / 100.0;
            let inp = PairQuoteInput { match_id: format!("ns|btc|2026-12-21T20:00:00Z|ge|{}", j), pm_slug: "slug".into(),
                kalshi_ticker: "KX".into(), pm_yes: j % 2 == 0, kalshi_yes: j % 2 == 1, k_ask, k_ask_size: 60.0,
                pm_bid: Some(bid), pm_ask: Some(bid + 0.04), k_age_ms: 40.0, pm_age_ms: 40.0, settle_utc: now_utc + 3600 * SEC };
            let t0 = Instant::now();
            let acts = m.on_pair_book(&inp, now_utc, 1000.0, || "idem".to_string());
            let dt = t0.elapsed().as_nanos() as u64;
            if acts.iter().any(|a| matches!(a, MakerAction::PostOrder { .. })) { v.push(dt); }
        }
        let k = v.len();
        println!("{}", serde_json::json!({"mode": "post", "samples": n, "posts": k, "post_p50_ns": pct(&mut v, 0.5), "post_p99_ns": pct(&mut v, 0.99)}));
        return;
    }
    let mut m = MakerManager::new(cfg, u32::MAX);
    m.on_private_ws_connected();
    let mut rng = Rng(seed);
    let now_utc = 1_700_000_000 * SEC;
    let nm = 150usize;
    let fair: Vec<f64> = (0..nm).map(|i| 0.20 + 0.60 * (i as f64 / (nm - 1) as f64)).collect();
    let inputs: Vec<PairQuoteInput> = (0..nm).map(|i| PairQuoteInput {
        match_id: format!("ns|btc|2026-12-21T20:00:00Z|ge|{}", 44000 + i * 50), pm_slug: format!("slug-{}", i),
        kalshi_ticker: format!("KX-{}", i), pm_yes: i % 2 == 0, kalshi_yes: i % 2 == 1, k_ask: 0.5, k_ask_size: 60.0,
        pm_bid: Some(0.4), pm_ask: Some(0.5), k_age_ms: 40.0, pm_age_ms: 40.0, settle_utc: now_utc + 3600 * SEC }).collect();
    let mut inputs = inputs;
    let (mut all, mut post, mut manage) = (Vec::with_capacity(n), Vec::new(), Vec::new());
    let mut pending_cancels: Vec<(String, f64)> = Vec::new();
    let mut seq = 0u64;
    let mut t_ms = 1_000.0;
    for _ in 0..n {
        t_ms += 0.25;
        let i = (rng.next() % nm as u64) as usize;
        let k_fair = 1.0 - fair[i];
        let jit = if stat { 0.0 } else { (rng.f() - 0.5) * 0.04 };
        let k_ask = ((k_fair + jit) * 100.0).round() / 100.0;
        let pm_fair = 1.0 - k_ask;
        let spread = if stat { 4 } else { 1 + (rng.next() % 4) as i64 };
        let under = if stat { 6 } else { 1 + (rng.next() % 5) as i64 };
        let bid = ((pm_fair - 0.01 * under as f64) * 100.0).round() / 100.0;
        let ask = ((bid + 0.01 * spread as f64) * 100.0).round() / 100.0;
        let inp = &mut inputs[i];
        inp.k_ask = k_ask.clamp(0.05, 0.95);
        inp.pm_bid = Some(bid.clamp(0.02, 0.97));
        inp.pm_ask = Some(ask.clamp(0.03, 0.98));
        let had = m.quotes.contains_key(&inp.match_id);
        seq += 1;
        let s = seq;
        let t0 = Instant::now();
        let acts = m.on_pair_book(inp, now_utc, t_ms, || format!("idem-{}", s));
        let dt = t0.elapsed().as_nanos() as u64;
        all.push(dt);
        if had { manage.push(dt); }
        for a in &acts {
            match a {
                MakerAction::PostOrder { idem_key, .. } => {
                    post.push(dt);
                    let oid = format!("ord-{}", idem_key);
                    let _ = m.on_post_ack(idem_key, Some(oid), true, false, false, false, t_ms + 0.1);
                }
                MakerAction::CancelOrder { order_id, .. } => pending_cancels.push((order_id.clone(), t_ms + 50.0)),
                _ => {}
            }
        }
        // Land cancels ~50 ms later (no fill) so slots recycle.
        if !pending_cancels.is_empty() && pending_cancels[0].1 <= t_ms {
            let (oid, _) = pending_cancels.remove(0);
            if let Some(mid) = m.by_order_id.get(&oid).cloned() {
                let (slug, qty) = m.quotes.get(&mid).map(|q| (q.pm_slug.clone(), q.qty)).unwrap_or_default();
                let ev = PmOrderEvt { order_side: None, order_intent: None, order_qty: Some(qty), id: oid, slug,
                    state: "ORDER_STATE_CANCELED".into(), cum_qty: 0.0, leaves_qty: qty, avg_px: None, last_shares: 0.0,
                    last_px: None, exec_type: "EXECUTION_TYPE_CANCELED".into(), is_snapshot: false, reject_reason: None };
                let _ = m.on_order_evt(&ev, t_ms);
            }
        }
    }
    let (pl, cl) = (post.len(), manage.len());
    println!("{}", serde_json::json!({
        "mode": mode, "ticks": n, "posts": pl, "manage_ticks": cl, "canceled": m.stats_canceled,
        "all_p50_ns": pct(&mut all, 0.5), "all_p99_ns": pct(&mut all, 0.99),
        "post_p50_ns": pct(&mut post, 0.5), "post_p99_ns": pct(&mut post, 0.99),
        "manage_p50_ns": pct(&mut manage, 0.5), "manage_p99_ns": pct(&mut manage, 0.99),
    }));
}
