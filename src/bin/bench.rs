//! Hot-path benchmark: Kalshi WS frame -> parse + book update -> matcher row -> engine decision -> signed order bytes.
//! Synthetic frames and throwaway keys generated here (no real keys, no network). Prints JSON with per-stage p50/p99 (ns).
use pm_rust::config::FullCfg;
use pm_rust::engine::Engine;
use pm_rust::fees::Venue;
use pm_rust::kbook::KFeed;
use pm_rust::matcher::{parse_matches, Matcher};
use pm_rust::orders::{kalshi_body, OrderTemplate};
use pm_rust::risk::{Act, TifK};
use pm_rust::pmbook::PmBooks;
use pm_rust::sign::Signer;
use pm_rust::tm;
use std::time::Instant;

fn stats(v: &mut Vec<u64>) -> serde_json::Value {
    v.sort_unstable();
    let p = |q: f64| v[((v.len() - 1) as f64 * q).round() as usize];
    serde_json::json!({"n": v.len(), "p50_ns": p(0.5), "p90_ns": p(0.9), "p99_ns": p(0.99), "p999_ns": p(0.999), "max_ns": p(1.0)})
}

fn main() {
    let n: usize = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(200_000);
    let gap: f64 = std::env::args().nth(3).and_then(|s| s.parse().ok()).unwrap_or(1.0);
    let cfg_path = std::env::args().nth(2).unwrap_or("spec-py-snapshot/config.json".into());
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
    v["notify_enabled"] = false.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();

    // 200 BTC strikes so the matcher index and books look like a real day's crypto slice
    let mut ms = vec![];
    for i in 0..200 {
        let k = 90000 + i * 250;
        ms.push(serde_json::json!({"id": format!("ns|btc|2026-12-14T22:00:00Z|ge|{}", k), "kind": "ns", "category": "crypto",
            "event": "BTC price at 2026-12-14 17:00:00 ET (above-threshold contracts)", "start_utc": "2026-12-14T22:00:00Z",
            "legs": {"kalshi": [{"venue": "kalshi", "disp": format!("Yes BTC >= {}", k), "tk": format!("KXBTCD-26DEC1417-T{}.99", k - 1), "yes": true},
                                 {"venue": "kalshi", "disp": format!("No BTC >= {}", k), "tk": format!("KXBTCD-26DEC1417-T{}.99", k - 1), "yes": false}],
                     "pm": [{"venue": "pm", "disp": format!("Yes BTC >= {}", k), "slug": format!("cpc-btc-above-day-2026-12-14-{}", k), "long": true},
                            {"venue": "pm", "disp": format!("No BTC >= {}", k), "slug": format!("cpc-btc-above-day-2026-12-14-{}", k), "long": false}]}}));
    }
    let doc = serde_json::json!({"matches": ms});
    let mut mt = Matcher::new(parse_matches(&doc), &["crypto".to_string()]);
    let mut kf = KFeed::new(300);
    let mut pm = PmBooks::default();
    let tks: Vec<String> = (0..200).map(|i| format!("KXBTCD-26DEC1417-T{}.99", 90000 + i * 250 - 1)).collect();
    let slugs: Vec<String> = (0..200).map(|i| format!("cpc-btc-above-day-2026-12-14-{}", 90000 + i * 250)).collect();
    for t in &tks { kf.want(t); }
    kf.on_connect();
    let now_utc = tm::parse_iso_utc("2026-12-14T21:00:00Z").unwrap();
    let base_ms = (now_utc / 1000) as f64;
    for (i, t) in tks.iter().enumerate() {
        let f = format!(r#"{{"type":"orderbook_snapshot","sid":1,"seq":{},"msg":{{"market_ticker":"{}","yes_dollars_fp":[["0.4000","120.00"],["0.3900","300.00"]],"no_dollars_fp":[["0.5500","80.00"],["0.5400","200.00"]],"ts_ms":{}}}}}"#, i + 1, t, base_ms as u64);
        kf.handle(f.as_bytes(), base_ms);
    }
    for s in &slugs {
        let f = format!(r#"{{"marketData":{{"marketSlug":"{}","bids":[{{"px":{{"value":"0.50"}},"qty":"700"}}],"offers":[{{"px":{{"value":"0.52"}},"qty":"600"}}],"transactTime":"2026-12-14T21:00:00Z"}}}}"#, s);
        pm.handle(f.as_bytes(), base_ms);
    }
    // pre-built delta frames: alternate the NO bid 0.55/0.56 so the YES ask (and the matcher's best pair) changes every frame
    let mut seq = tks.len() as u64;
    let frames: Vec<Vec<u8>> = (0..n).map(|i| {
        seq += 1;
        let t = &tks[i % tks.len()];
        let up = (i / tks.len()) % 2 == 0;
        let (px, d) = if up { ("0.5600", "10.00") } else { ("0.5600", "-10.00") };
        format!(r#"{{"type":"orderbook_delta","sid":1,"seq":{},"msg":{{"market_ticker":"{}","price_dollars":"{}","delta_fp":"{}","side":"no","ts_ms":{}}}}}"#, seq, t, px, d, (base_ms + i as f64 * gap) as u64).into_bytes()
    }).collect();

    let mut eng = Engine::new(cfg.engine.clone());
    // PMR_BENCH_QAGE=<ms>: pm_max_quote_age_ms on, with a PM top-of-book age lookup shaped like main.rs (map by slug)
    if let Some(mx) = std::env::var("PMR_BENCH_QAGE").ok().and_then(|s| s.parse::<f64>().ok()) {
        eng.cfg.pm_max_quote_age_ms = Some(mx);
        let tops: std::collections::HashMap<String, f64> = (0..400).map(|i| (format!("slug-{}", i), 1.0)).collect();
        eng.pview_live = Some(Box::new(move |strs, ip| ip.and_then(|i| tops.get(strs.s(i)).copied()).or(Some(1.0))));
    }
    // throwaway keys
    let ed_seed: [u8; 32] = rand::random();
    use base64::Engine as _;
    let pm_signer = Signer::pm_from_b64("bench-kid", &base64::engine::general_purpose::STANDARD.encode(ed_seed)).unwrap();
    let k_ed = {
        use ed25519_dalek::pkcs8::EncodePrivateKey;
        let sk = ed25519_dalek::SigningKey::from_bytes(&rand::random());
        Signer::kalshi_from_pem("bench-kid", &sk.to_pkcs8_pem(Default::default()).unwrap()).unwrap()
    };
    let k_rsa = {
        use rsa::pkcs8::EncodePrivateKey;
        let rk = rsa::RsaPrivateKey::new(&mut rand::thread_rng(), 2048).unwrap();
        Signer::kalshi_from_pem("bench-kid", &rk.to_pkcs8_pem(Default::default()).unwrap()).unwrap()
    };
    let _ = &pm_signer;
    let tpl = OrderTemplate::new("api.elections.kalshi.com", "/trade-api/v2/portfolio/orders");
    let mut body = Vec::with_capacity(256);
    let mut req = Vec::with_capacity(1024);

    let mut sc = pm_rust::sign::SigCache::new("POST", "/trade-api/v2/portfolio/orders", 100);
    let mut sc_rsa = pm_rust::sign::SigCache::new("POST", "/trade-api/v2/portfolio/orders", 100);
    let mut s_pre = vec![];
    let (mut s_parse, mut s_match, mut s_eng, mut s_full, mut s_trig, mut s_trig_rsa) = (vec![], vec![], vec![], vec![], vec![], vec![]);
    let mut rows_out = 0u64;
    let mut quals = 0u64;
    let cid = "pmr0000000000000000000000000";
    for (i, f) in frames.iter().enumerate() {
        let now_ms = base_ms + i as f64 * gap;
        let t_utc = now_utc + (i as i64) * 1000;
        let t_et = tm::utc_to_et(t_utc);
        let t0 = Instant::now();
        let h = kf.handle(f, now_ms);
        let t1 = Instant::now();
        let tk = match h { pm_rust::kbook::Handled::Book(t) => t, _ => panic!("frame not applied: {:?}", h) };
        let rows = mt.on_book(Venue::Kalshi, &tk, t_et, t_utc, &kf, &pm, &mut eng.strs, None);
        let t2 = Instant::now();
        let mut qual = None;
        for r in rows {
            rows_out += 1;
            if qual.is_none() { qual = eng.qualifies(&r).map(|q| (q, r.a.px.unwrap_or(0.5), r.a.venue, eng.strs.s(r.a.side).starts_with("Yes"))); }
            eng.on_row(r);
        }
        let t3 = Instant::now();
        s_parse.push((t1 - t0).as_nanos() as u64);
        s_match.push((t2 - t1).as_nanos() as u64);
        s_eng.push((t3 - t2).as_nanos() as u64);
        s_full.push((t3 - t0).as_nanos() as u64);
        // trigger path: the same frame when it carries an edge -> leg-1 Kalshi IOC bytes signed and ready to write
        if let Some((_q, px, _v, yes)) = qual {
            quals += 1;
            let ta = Instant::now();
            let qty = (2.0 / (px + 0.02)).floor();
            body.clear();
            kalshi_body(&mut body, &tk, yes, px, qty, TifK::Ioc, Act::Buy, cid, false, None);
            tpl.request(&mut req, &k_ed, now_ms as u64, &body);
            let tb = Instant::now();
            s_trig.push((t3 - t0).as_nanos() as u64 + (tb - ta).as_nanos() as u64);
            // pre-signed variant: refresh happened in idle time (not timed), hot path only stitches bytes
            sc.refresh(&k_ed, now_ms as u64); if quals % 50 == 0 { sc_rsa.refresh(&k_rsa, now_ms as u64); }
            let tc = Instant::now();
            body.clear();
            kalshi_body(&mut body, &tk, yes, px, qty, TifK::Ioc, Act::Buy, cid, false, None);
            let (ts, sig) = if quals % 50 == 0 { sc_rsa.take(&k_rsa, now_ms as u64) } else { sc.take(&k_ed, now_ms as u64) };
            tpl.request_presigned(&mut req, if quals % 50 == 0 { &k_rsa } else { &k_ed }, ts, &sig, &body);
            s_pre.push((t3 - t0).as_nanos() as u64 + tc.elapsed().as_nanos() as u64);
            if quals % 50 == 0 {
                let ta = Instant::now();
                tpl.request(&mut req, &k_rsa, now_ms as u64, &body);
                s_trig_rsa.push((t3 - t0).as_nanos() as u64 + (ta.elapsed()).as_nanos() as u64 + (tb - ta).as_nanos() as u64 * 0);
            }
        }
    }
    std::hint::black_box(&req);
    println!("{}", serde_json::to_string_pretty(&serde_json::json!({
        "frames": n, "rows": rows_out, "qualifying": quals,
        "parse_book": stats(&mut s_parse), "matcher": stats(&mut s_match), "engine": stats(&mut s_eng),
        "frame_to_decision": stats(&mut s_full),
        "frame_to_signed_order_bytes_ed25519": if s_trig.is_empty() { serde_json::Value::Null } else { stats(&mut s_trig) },
        "frame_to_signed_order_bytes_rsa2048": if s_trig_rsa.is_empty() { serde_json::Value::Null } else { stats(&mut s_trig_rsa) },
        "frame_to_order_bytes_presigned": stats(&mut s_pre),
        "sample_request_bytes": req.len(),
    })).unwrap());
}
