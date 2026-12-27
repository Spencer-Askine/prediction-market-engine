//! Discovery A/B microbenchmark (box, no network, throwaway keys): the same mocked Kalshi feed replay with discovery OFF
//! (no discovery thread) and ON (the real lifecycle discovery thread fed a heavy mocked market_lifecycle_v2 stream,
//! swapping matchers into the trading loop as fast as it builds them). Frames are paced (one per --gap-us) and the
//! trading loop runs its 5 ms tick work (swap pickup) between frames exactly like main.rs.
//! usage: pmr-disc-bench [frames_per_pass=100000] [gap_us=50] [passes_each=3]
use pm_rust::config::FullCfg;
use pm_rust::engine::Engine;
use pm_rust::fees::Venue;
use pm_rust::kbook::KFeedSet;
use pm_rust::lifecycle::{self, DiscCfg, LcSource};
use pm_rust::matcher::{parse_matches, Matcher};
use pm_rust::orders::{kalshi_body, OrderTemplate};
use pm_rust::pmbook::PmBooks;
use pm_rust::risk::{Act, TifK};
use pm_rust::sign::Signer;
use pm_rust::tm;
use std::time::{Duration, Instant};

fn pct(v: &mut Vec<u64>) -> serde_json::Value {
    if v.is_empty() { return serde_json::Value::Null; }
    v.sort_unstable();
    let p = |q: f64| v[((v.len() - 1) as f64 * q).round() as usize];
    serde_json::json!({"n": v.len(), "p50_ns": p(0.5), "p99_ns": p(0.99), "p999_ns": p(0.999), "max_ns": p(1.0)})
}
fn mkt(k: i64, hour: &str, et: &str) -> serde_json::Value {
    serde_json::json!({"id": format!("ns|btc|{}|ge|{}", hour, k), "kind": "ns", "category": "crypto", "event": "BTC", "start_utc": hour,
        "legs": {"kalshi": [{"venue": "kalshi", "disp": "Y", "tk": format!("KXBTCD-{}-T{}.99", et, k - 1), "yes": true}, {"venue": "kalshi", "disp": "N", "tk": format!("KXBTCD-{}-T{}.99", et, k - 1), "yes": false}],
                 "pm": [{"venue": "pm", "disp": "Y", "slug": format!("cpc-btc-{}-{}", et, k), "long": true}, {"venue": "pm", "disp": "N", "slug": format!("cpc-btc-{}-{}", et, k), "long": false}]}})
}

struct Res { upd: Vec<u64>, d2o: Vec<u64>, tick: Vec<u64>, upd_after_swap: Vec<u64>, upd_after_pm: Vec<u64>, swaps: u64, pm_ticks: u64, lc_sent: u64 }

fn pass(on: bool, n: usize, gap_us: u64, cfg: &FullCfg) -> Res {
    // markets settle 6 h from the real clock so the discovery thread (wall time) keeps them all live
    let settle = (tm::now_utc() / 3_600_000_000 + 6) * 3_600_000_000;
    let hour = tm::fmt_s(settle).replace(' ', "T") + "Z";
    let (y, mo, d, h, ..) = tm::parts(tm::utc_to_et(settle));
    let mon = ["JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC"][(mo - 1) as usize];
    let et = format!("{:02}{}{:02}{:02}", y % 100, mon, d, h);
    let ks: Vec<i64> = (0..200).map(|i| 90000 + i * 250).collect();
    let doc = serde_json::json!({"matches": ks.iter().map(|k| mkt(*k, &hour, &et)).collect::<Vec<_>>()});
    let cats = vec!["crypto".to_string()];
    let seed = parse_matches(&doc);
    let mut mt = Matcher::new(seed.clone(), &cats);
    let mut ks_ = KFeedSet::new(300, 2);
    let mut pm = PmBooks::default();
    let tks: Vec<String> = ks.iter().map(|k| format!("KXBTCD-{}-T{}.99", et, k - 1)).collect();
    ks_.sync_to(&tks);
    ks_.shards[0].on_connect();
    let mut kf = ks_;
    let base_ms = (tm::now_utc() / 1000) as f64;
    for (i, t) in tks.iter().enumerate() {
        kf.shards[0].handle(format!(r#"{{"type":"orderbook_snapshot","sid":1,"seq":{},"msg":{{"market_ticker":"{}","yes_dollars_fp":[["0.4000","120.00"]],"no_dollars_fp":[["0.5500","80.00"]],"ts_ms":{}}}}}"#, i + 1, t, base_ms as u64).as_bytes(), base_ms);
    }
    for k in &ks { pm.handle(format!(r#"{{"marketData":{{"marketSlug":"cpc-btc-{}-{}","bids":[{{"px":{{"value":"0.50"}},"qty":"700"}}],"offers":[{{"px":{{"value":"0.52"}},"qty":"600"}}]}}}}"#, et, k).as_bytes(), base_ms); }
    let mut seq = tks.len() as u64;
    let frames: Vec<Vec<u8>> = (0..n).map(|i| { seq += 1; let t = &tks[i % tks.len()]; let d = if (i / tks.len()) % 2 == 0 { "10.00" } else { "-10.00" };
        format!(r#"{{"type":"orderbook_delta","sid":1,"seq":{},"msg":{{"market_ticker":"{}","price_dollars":"0.5600","delta_fp":"{}","side":"no","ts_ms":{}}}}}"#, seq, t, d, base_ms as u64).into_bytes() }).collect();
    let mut eng = Engine::new(cfg.engine.clone());
    let k_ed = { use ed25519_dalek::pkcs8::EncodePrivateKey; let sk = ed25519_dalek::SigningKey::from_bytes(&rand::random()); Signer::kalshi_from_pem("bench-kid", &sk.to_pkcs8_pem(Default::default()).unwrap()).unwrap() };
    let tpl = OrderTemplate::new("api.elections.kalshi.com", "/trade-api/v2/portfolio/orders");
    let (mut body, mut req) = (Vec::with_capacity(256), Vec::with_capacity(1024));

    // discovery ON: real thread + files + a heavy mocked lifecycle stream (feeder thread)
    let dir = std::env::temp_dir().join(format!("pmr-discbench-{}-{}", std::process::id(), on as u8));
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let lc_sent = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let adopted = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut k_refused: Vec<String> = vec![];
    let mut work: Option<(Vec<String>, Vec<String>, pm_rust::discovery::PmPrebuilt, u64)> = None;
    // startup plan (as main.rs): then the planner moves to the discovery thread
    let mut planner = pm_rust::discovery::PmPlanner::default();
    let shared = std::sync::Arc::new(pm_rust::discovery::PmShared::default());
    let mut connect: Vec<std::sync::Arc<Vec<String>>> = vec![];
    let mut qs: Vec<tokio::sync::mpsc::UnboundedSender<String>> = vec![];
    let mut qrx: Vec<tokio::sync::mpsc::UnboundedReceiver<String>> = vec![];
    { let s0: Vec<String> = mt.pm_slugs().into_iter().collect();
      let g = pm_rust::discovery::PmGate { ramp_stopped: false, rejected: false };
      let c = planner.apply_all(&s0, &[], &[], g);
      for x in &c { if let pm_rust::discovery::PmCmd::Open(_) = x { let (t, r) = tokio::sync::mpsc::unbounded_channel(); qs.push(t); qrx.push(r); } }
      let pb = planner.prebuilt(c); for (ci, m) in pb.connect { if connect.len() <= ci { connect.resize(ci + 1, Default::default()); } connect[ci] = m; }
      for i in 0..qs.len() { shared.set_connected(i, true); } }
    let (rx, feeder) = if on {
        std::fs::create_dir_all(dir.join("catalog")).unwrap();
        let mp = dir.join("stream-matches.json");
        std::fs::write(&mp, doc.to_string()).unwrap();
        // the PM catalog has 300 more strikes (crypto universe ~500, inside the 2 x 300 Kalshi cap), so created frames keep adding real matches
        let items: Vec<serde_json::Value> = (0..300).map(|i| { let k = 140000 + i * 50; serde_json::json!({"slug": format!("cpc-btc-new-{}", k), "key": format!("btc|{}|ge|{}", hour, k), "cat": "crypto", "fam": "crypto_above", "label": format!("BTC >= {}", k), "glabel": "BTC", "end": hour}) }).collect();
        std::fs::write(dir.join("catalog").join("pmns__crypto.json"), serde_json::json!({"items": items}).to_string()).unwrap();
        let (ftx, frx) = std::sync::mpsc::channel::<Vec<u8>>();
        let rx = lifecycle::spawn(DiscCfg { matches_path: mp.to_string_lossy().into(), catalog_path: lifecycle::catalog_path_for(&mp.to_string_lossy()), categories: cats.clone(), first_mtime: None, seed: seed.clone(), source: LcSource::Chan(frx), adopted: adopted.clone(), pm: std::mem::take(&mut planner), pm_shared: shared.clone(),
            held: lifecycle::Held { ids: mt.matches.iter().map(|m| m.id.clone()).collect(), tickers: mt.kalshi_tickers().into_iter().collect(), slugs: mt.pm_slugs().into_iter().collect() } }, |_| {});
        let (stop2, sent2, et2) = (stop.clone(), lc_sent.clone(), et.clone());
        let feeder = std::thread::spawn(move || {
            let rules = "the simple average of the sixty seconds of CF Benchmarks BRTI";
            let mut i = 0u64;
            while !stop2.load(std::sync::atomic::Ordering::Relaxed) {
                // 1000 frames/s: 80% unrelated markets (parsed, ignored), 15% crypto created, 5% determined
                let f = match i % 20 {
                    0..=15 => format!(r#"{{"type":"market_lifecycle_v2","sid":13,"seq":{},"msg":{{"market_ticker":"KXNBAGAME-X{}","event_type":"created","additional_metadata":{{"event_ticker":"KXNBAGAME-X","strike_type":"","rules_primary":"x"}}}}}}"#, i, i),
                    16..=18 => { let k = 140000 + (i % 300) * 50; format!(r#"{{"type":"market_lifecycle_v2","sid":13,"seq":{},"msg":{{"market_ticker":"KXBTCD-{}-T{}.99","event_type":"created","additional_metadata":{{"event_ticker":"KXBTCD-{}","strike_type":"greater","floor_strike":{}.99,"rules_primary":"{}"}}}}}}"#, i, et2, k - 1, et2, k - 1, rules) }
                    _ => { let k = 140000 + ((i / 7) % 300) * 50; format!(r#"{{"type":"market_lifecycle_v2","sid":13,"seq":{},"msg":{{"market_ticker":"KXBTCD-{}-T{}.99","event_type":"determined"}}}}"#, i, et2, k - 1) }
                };
                if ftx.send(f.into_bytes()).is_err() { break; }
                sent2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                i += 1;
                std::thread::sleep(Duration::from_micros(1000));
            }
        });
        std::thread::sleep(Duration::from_millis(300));
        (Some(rx), Some(feeder))
    } else { (None, None) };
    let (trash_tx, trash_rx) = std::sync::mpsc::channel::<Box<dyn Send>>();
    let freer = std::thread::spawn(move || { while let Ok(m) = trash_rx.recv() { drop(m); } });

    let mut r = Res { upd: vec![], d2o: vec![], tick: vec![], upd_after_swap: vec![], upd_after_pm: vec![], swaps: 0, pm_ticks: 0, lc_sent: 0 };
    let now_utc0 = tm::now_utc() - 3 * 3_600_000_000; // engine clock: well before settle (entry cutoff ok)
    let cid = "pmr0000000000000000000000000";
    let t_begin = Instant::now();
    let mut swapped_just_now = false;
    let mut pm_ticked_just_now = false;
    for (i, f) in frames.iter().enumerate() {
        // pace: frame i is due at i * gap
        let due = Duration::from_micros(i as u64 * gap_us);
        while t_begin.elapsed() < due { std::hint::spin_loop(); }
        // 5 ms tick work between frames (main.rs): swap pickup
        if i % (5000 / gap_us.max(1) as usize).max(1) == 0 {
            let tt = Instant::now();
            if let Some(rx) = &rx {
                // mirrors main.rs: tick 1 adopt, then Kalshi chunks (dels first), then prebuilt PM messages, then the ack
                if let Some(w) = work.as_mut() {
                    let ta = Instant::now();
                    if !w.1.is_empty() || !w.0.is_empty() {
                        let (a, d): (Vec<String>, Vec<String>) = if !w.1.is_empty() { (vec![], w.1.drain(..w.1.len().min(32)).collect()) } else { (w.0.drain(..w.0.len().min(16)).collect(), vec![]) };
                        let (_, _, refused) = kf.apply_diff(&a, &d); k_refused.extend(refused);
                        let _ = trash_tx.send(Box::new((a, d)));
                        if std::env::var("DB_TRACE").is_ok() { eprintln!("kchunk {}us", ta.elapsed().as_micros()); }
                    } else {
                        let (_, _, pb, gen) = work.take().unwrap();
                        for (ci, m) in pb.connect { if connect.len() <= ci { connect.resize(ci + 1, Default::default()); } let o = std::mem::replace(&mut connect[ci], m); let _ = trash_tx.send(Box::new(o)); }
                        let n = pb.cmds.len();
                        for c in pb.cmds { match c {
                            pm_rust::discovery::PmCmd::Send(ci, m) => { if let Some(q) = qs.get(ci) { let _ = q.send(m); } }
                            pm_rust::discovery::PmCmd::Open(_) => { let (t, rr) = tokio::sync::mpsc::unbounded_channel(); qs.push(t); qrx.push(rr); }
                        } }
                        adopted.store(gen, std::sync::atomic::Ordering::Release);
                        r.pm_ticks += 1;
                        if std::env::var("DB_TRACE").is_ok() { eprintln!("pmtick {}us cmds {}", ta.elapsed().as_micros(), n); }
                    }
                    pm_ticked_just_now = true;
                } else if let Ok(sw) = rx.try_recv() {
                    r.swaps += 1;
                    let ta = Instant::now();
                    let (mut add, mut del) = (vec![], vec![]);
                    if let Some(new_m) = sw.matcher {
                        swapped_just_now = true;
                        let old = mt.adopt_remap(new_m, &sw.remap);
                        k_refused.retain(|t| !sw.k_del.contains(t));
                        add = sw.k_add; del = sw.k_del;
                        if !del.is_empty() || kf.has_room() { add.append(&mut k_refused); }
                        let _ = trash_tx.send(Box::new((old, sw.remap, sw.pm_add, sw.pm_del)));
                    }
                    work = Some((add, del, sw.pm, sw.gen));
                    if std::env::var("DB_TRACE").is_ok() { eprintln!("adopt {}us", ta.elapsed().as_micros()); }
                }
            }
            r.tick.push(tt.elapsed().as_nanos() as u64);
            // the connection tasks drain their queues (not timed: in pmr they are separate async tasks)
            if !pm_ticked_just_now { for q in qrx.iter_mut() { while q.try_recv().is_ok() {} } }
        }
        let now_ms = base_ms + i as f64 * gap_us as f64 / 1000.0;
        let t_utc = now_utc0 + i as i64 * gap_us as i64;
        let t0 = Instant::now();
        let tk = match kf.shards[0].handle(f, now_ms) { pm_rust::kbook::Handled::Book(t) => t, h => { std::hint::black_box(h); continue } };
        let rows = mt.on_book(Venue::Kalshi, &tk, tm::utc_to_et(t_utc), t_utc, &kf, &pm, &mut eng.strs, None);
        let mut qual = None;
        for row in rows { if qual.is_none() { qual = eng.qualifies(&row).map(|_| (row.a.px.unwrap_or(0.5), eng.strs.s(row.a.side).starts_with("Yes"))); } eng.on_row(row); }
        let t1 = Instant::now();
        let u = (t1 - t0).as_nanos() as u64;
        r.upd.push(u);
        // frame 0 is cold in both modes (the first swap usually lands before it), so it is not a swap effect: skip it
        if swapped_just_now { if i > 0 { r.upd_after_swap.push(u); } swapped_just_now = false; if std::env::var("DB_TRACE").is_ok() { eprintln!("after_swap {}us swap#{} frame {}", u / 1000, r.swaps, i); } }
        if pm_ticked_just_now { r.upd_after_pm.push(u); pm_ticked_just_now = false; }
        if let Some((px, yes)) = qual {
            let qty = (2.0 / (px + 0.02)).floor();
            body.clear();
            kalshi_body(&mut body, &tk, yes, px, qty, TifK::Ioc, Act::Buy, cid, false, None);
            tpl.request(&mut req, &k_ed, now_ms as u64, &body);
            r.d2o.push(t0.elapsed().as_nanos() as u64);
        }
        let _ = eng.take_events();
    }
    std::hint::black_box(&req);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    if let Some(f) = feeder { let _ = f.join(); }
    drop(trash_tx); let _ = freer.join();
    r.lc_sent = lc_sent.load(std::sync::atomic::Ordering::Relaxed);
    let _ = std::fs::remove_dir_all(&dir);
    r
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let n: usize = a.get(1).and_then(|s| s.parse().ok()).unwrap_or(100_000);
    let gap: u64 = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(50);
    let passes: usize = a.get(3).and_then(|s| s.parse().ok()).unwrap_or(3);
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string("spec-py-snapshot/config.json").unwrap()).unwrap();
    for (k, x) in [("notify_enabled", false), ("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut off = Res { upd: vec![], d2o: vec![], tick: vec![], upd_after_swap: vec![], upd_after_pm: vec![], swaps: 0, pm_ticks: 0, lc_sent: 0 };
    let mut on = Res { upd: vec![], d2o: vec![], tick: vec![], upd_after_swap: vec![], upd_after_pm: vec![], swaps: 0, pm_ticks: 0, lc_sent: 0 };
    // interleave OFF/ON so drift (turbo, other load) hits both
    for p in 0..passes * 2 {
        let is_on = p % 2 == 1;
        let r = pass(is_on, n, gap, &cfg);
        let dst = if is_on { &mut on } else { &mut off };
        dst.upd.extend(r.upd); dst.d2o.extend(r.d2o); dst.tick.extend(r.tick); dst.upd_after_swap.extend(r.upd_after_swap); dst.upd_after_pm.extend(r.upd_after_pm); dst.pm_ticks += r.pm_ticks; dst.swaps += r.swaps; dst.lc_sent += r.lc_sent;
    }
    let mut out = serde_json::Map::new();
    for (name, r) in [("discovery_off", &mut off), ("discovery_on", &mut on)] {
        out.insert(name.into(), serde_json::json!({"per_update": pct(&mut r.upd), "decision_to_order_bytes": pct(&mut r.d2o), "tick_work_between_frames": pct(&mut r.tick),
            "per_update_right_after_a_swap": pct(&mut r.upd_after_swap), "per_update_right_after_a_kalshi_or_pm_tick": pct(&mut r.upd_after_pm), "pm_ticks": r.pm_ticks, "swaps_applied": r.swaps, "lifecycle_frames_fed": r.lc_sent}));
    }
    out.insert("setup".into(), serde_json::json!({"frames_per_pass": n, "gap_us": gap, "passes_each": passes, "cpus": std::thread::available_parallelism().map(|x| x.get()).unwrap_or(0)}));
    println!("{}", serde_json::to_string_pretty(&serde_json::Value::Object(out)).unwrap());
}
