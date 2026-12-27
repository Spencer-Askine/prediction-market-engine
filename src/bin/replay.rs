//! pmr-replay: run the Rust engine over a logger stream CSV (+ optional book CSV) exactly like run.replay / replay129,
//! and write trades + skip counters for comparison with the Python engine on the same files.
use pm_rust::bookidx::BookIndex;
use pm_rust::config::FullCfg;
use pm_rust::engine::{Engine, Event};
use pm_rust::streamcsv::{row_from_fields, Idx};
use std::io::{BufRead, BufReader, Read, Write};

const TRADE_FIELDS: [&str; 36] = ["trade_id", "trade_date", "t_detect", "t_end", "match_id", "event", "settle_et", "bucket", "fee_regime",
    "edge_seen_pct", "leg1_venue", "leg1_side", "leg1_px_seen", "leg1_size_seen", "leg2_venue", "leg2_side", "leg2_px_seen", "leg2_size_seen",
    "qty_target", "outcome", "qty_leg1", "qty_hedged", "leg2_avg_px", "leg2_limit", "leg2_attempts", "unwind_qty", "unwind_px", "unwind_px_source",
    "unwind_pnl", "naked_qty", "wagered", "fees_leg1", "fees_leg2", "expected_pnl", "expected_pnl_alt011", "would_halt_gross"];

fn open(p: &str) -> Box<dyn BufRead> {
    let f = std::fs::File::open(p).unwrap_or_else(|e| panic!("open {}: {}", p, e));
    if p.ends_with(".gz") { Box::new(BufReader::with_capacity(1 << 20, flate2::read::MultiGzDecoder::new(f))) as Box<dyn BufRead> } else { Box::new(BufReader::with_capacity(1 << 20, f)) }
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let get = |k: &str| a.iter().position(|x| x == k).map(|i| a[i + 1].clone());
    let all = |k: &str| a.iter().enumerate().filter(|(_, x)| *x == k).map(|(i, _)| a[i + 1].clone()).collect::<Vec<_>>();
    let cfg_s = std::fs::read_to_string(get("--config").expect("--config")).unwrap();
    let mut v: serde_json::Value = serde_json::from_str(&cfg_s).unwrap();
    for ov in all("--set") { let (k, val) = ov.split_once('=').unwrap(); v[k] = serde_json::from_str(val).unwrap_or(serde_json::Value::String(val.into())); }
    v["notify_enabled"] = false.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut eng = Engine::new(cfg.engine.clone());
    let t0 = std::time::Instant::now();
    let books = all("--book");
    if !books.is_empty() {
        let mut bi = BookIndex::new("crypto");
        bi.keep_venue = cfg.engine.kfeed_gate || cfg.engine.kalshi_real_fill;
        for b in &books { bi.load(open(b), &mut eng.strs).unwrap(); }
        eprintln!("book rows {} kalshi mkts {} secs {:.1}", bi.rows, bi.vseries.len(), t0.elapsed().as_secs_f64());
        eng.book = Some(bi);
    }
    let pre = cfg.prefilter.clone().unwrap_or(",crypto,".into());
    let mut trades = vec![];
    let mut n = 0u64;
    let mut last = None;
    let mut eng_ns = 0u64; let mut lat: Vec<u64> = Vec::new();
    let t1 = std::time::Instant::now();
    for s in all("--stream") {
        let mut rd = open(&s);
        let mut hdr = String::new(); rd.read_line(&mut hdr).unwrap();
        let hdr = hdr.trim_start_matches('\u{feff}').trim_end().to_string();
        let h: Vec<&str> = hdr.split(',').collect();
        let ix = Idx::from_header(&h).unwrap();
        let mut buf = Vec::new();
        let mut rd = rd;
        loop {
            buf.clear();
            let k = rd.read_until(b'\n', &mut buf).unwrap();
            if k == 0 { break; }
            if !buf.windows(pre.len()).any(|w| w == pre.as_bytes()) { continue; }
            let line = String::from_utf8_lossy(&buf);
            let line = line.trim_end_matches(['\n', '\r']);
            let cells = pm_rust::streamcsv::split_csv(line);
            let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
            if let Some(row) = row_from_fields(&f, &ix, &mut eng.strs) {
                last = Some(row.t);
                let te = std::time::Instant::now();
                eng.on_row(row);
                let ns = te.elapsed().as_nanos() as u64; eng_ns += ns; lat.push(ns);
                n += 1;
                for e in eng.take_events() { if let Event::Trade(t) = e { trades.push(t) } }
            }
        }
        let _ = rd.read_to_end(&mut buf);
    }
    if let Some(l) = last { eng.tick(l); }
    for e in eng.take_events() { if let Event::Trade(t) = e { trades.push(t) } }
    let secs = t1.elapsed().as_secs_f64();
    let out = get("--out").unwrap_or("rust-trades.csv".into());
    let mut w = std::fs::File::create(&out).unwrap();
    write!(w, "{}\r\n", TRADE_FIELDS.join(",")).unwrap();
    for t in &trades {
        let mut wr = csv::WriterBuilder::new().has_headers(false).terminator(csv::Terminator::CRLF).from_writer(vec![]);
        wr.write_record(TRADE_FIELDS.iter().map(|k| t.get(k).map(|v| v.csv()).unwrap_or_default())).unwrap();
        w.write_all(&wr.into_inner().unwrap()).unwrap();
    }
    let mut cnt: std::collections::BTreeMap<&str, u64> = Default::default();
    for d in eng.counters.values() { for (k, v) in d { *cnt.entry(k).or_default() += v; } }
    let mut oc: std::collections::BTreeMap<String, u64> = Default::default();
    for t in &trades { *oc.entry(t.get("outcome").unwrap().csv()).or_default() += 1; }
    let pnl: f64 = trades.iter().map(|t| t.get("expected_pnl").and_then(|v| v.f()).unwrap_or(0.0)).sum();
    println!("{}", serde_json::json!({"rows": n, "attempts": trades.len(), "outcomes": oc, "exp_pnl": (pnl * 10000.0).round() / 10000.0, "counters": cnt, "engine_secs": secs, "on_row_secs": eng_ns as f64 / 1e9, "on_row_p50_us": pct(&mut lat, 0.5), "on_row_p99_us": pct(&mut lat, 0.99), "on_row_max_us": pct(&mut lat, 1.0), "us_per_row": secs * 1e6 / (n.max(1) as f64)}));
}

fn pct(v: &mut Vec<u64>, q: f64) -> f64 { if v.is_empty() { return 0.0; } v.sort_unstable(); let i = ((v.len() - 1) as f64 * q).round() as usize; v[i] as f64 / 1000.0 }
