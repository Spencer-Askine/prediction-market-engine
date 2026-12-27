//! leg_dispatch "concurrent" and pm_max_quote_age_ms on the engine's LIVE path with fake executors (no network).
//! Checks: both legs leave before the Kalshi reply is read; Kalshi-FOK-miss + PM fill (PM-only) chases Kalshi at the
//! limit within the chase and then unwinds PM under the $1 cap; an unclear reply halts both venues and sends nothing
//! more; off by default (sequential order sequence unchanged); stale PM quotes skip entries.
use crate::config::FullCfg;
use crate::engine::{Action, Begin, Bbo, Engine, Event, ExecMode, OrderReq, OrderRes, Purpose, Tif, VenueExec};
use crate::fees::Venue;
use crate::streamcsv::{row_from_fields, split_csv, Idx};
use crate::tm::{self, Ts};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

#[derive(Clone, Debug)]
#[allow(dead_code)]
struct Sent { venue: Venue, stage: String, tif: Tif, act: Action, purpose: Purpose, price: f64, qty: f64, quote_t: Option<Ts>, filled: f64 }

type Policy = Rc<dyn Fn(&OrderReq) -> f64>;
struct Fake { v: Venue, log: Rc<RefCell<Vec<Sent>>>, seq: Rc<RefCell<Vec<String>>>, pol: Policy, halted: bool, wall: Rc<Cell<f64>>,
    split: bool, unclear: bool, pending: Option<OrderRes>, unh: Rc<RefCell<Vec<String>>> }
impl Fake {
    fn res(&mut self, q: &OrderReq) -> OrderRes {
        let f = ((self.pol)(q) * q.qty + 1e-9).floor();
        self.log.borrow_mut().push(Sent { venue: self.v, stage: q.stage.to_string(), tif: q.tif, act: q.action, purpose: q.purpose, price: q.price, qty: q.qty, quote_t: q.quote_t, filled: f });
        if f > 0.0 && q.purpose == Purpose::Entry { self.unh.borrow_mut().push(format!("{:?}:{}", self.v, q.attempt_id)); }
        OrderRes { status: if f > 0.0 { "filled".into() } else { "no_fill".into() }, filled_qty: f, avg_price: if f > 0.0 { Some(q.price) } else { None },
            fee_charged: 0.0, cost_usd: Some(f * q.price), order_id: Some(format!("o{}", self.log.borrow().len())), idem_key: String::new(), ..Default::default() }
    }
}
impl VenueExec for Fake {
    fn venue(&self) -> Venue { self.v }
    fn mode(&self) -> ExecMode { ExecMode::Live }
    fn halted(&self) -> bool { self.halted }
    fn halt(&mut self, _why: &str) { self.halted = true; }
    fn live_gate(&mut self) -> Result<(bool, String), String> { Ok((true, String::new())) }
    fn can_begin(&self) -> bool { self.split }
    fn order(&mut self, q: &OrderReq) -> Option<OrderRes> {
        if self.halted { return None; }
        self.seq.borrow_mut().push(format!("{:?}-order-{}", self.v, q.stage));
        if self.unclear && q.purpose == Purpose::Entry { self.halted = true; return None; }
        Some(self.res(q))
    }
    fn order_begin(&mut self, q: &OrderReq) -> Option<Begin> {
        if !self.split { return None; }
        if self.halted { return Some(Begin::Done(None)); }
        self.seq.borrow_mut().push(format!("{:?}-begin", self.v));
        let r = self.res(q);
        self.pending = Some(r);
        Some(Begin::Pending)
    }
    fn order_finish(&mut self, _q: &OrderReq) -> Option<OrderRes> {
        self.seq.borrow_mut().push(format!("{:?}-finish", self.v));
        let r = self.pending.take();
        if self.unclear { self.halted = true; return None; }
        r
    }
    fn bbo(&mut self, _m: Option<&str>) -> Result<Bbo, String> { Ok(Bbo { bid: Some(0.25), ask: Some(0.35), ts: Some(self.wall.get()) }) }
    fn position(&mut self, _m: Option<&str>) -> Option<f64> { None }
    fn close_unhedged(&mut self, k: &str) { let key = format!("{:?}:{}", self.v, k); self.unh.borrow_mut().retain(|x| *x != key); }
    fn open_unhedged(&mut self, _k: &str, _u: f64) {}
    fn record_pnl(&mut self, _u: f64) {}
    fn now_wall(&self) -> f64 { self.wall.get() }
}

struct Run { sent: Vec<Sent>, seq: Vec<String>, trades: Vec<crate::engine::Rec>, counters: std::collections::BTreeMap<String, u64>, halted: [bool; 2], open_unh: Vec<String> }

#[derive(Clone)]
struct Opt { concurrent: bool, split: bool, k_unclear: bool, p_unclear: bool, max_age: Option<f64>, pm_age_ms: Option<f64> }
impl Default for Opt { fn default() -> Self { Opt { concurrent: true, split: true, k_unclear: false, p_unclear: false, max_age: None, pm_age_ms: None } } }

fn run(fixture: &str, k_pol: Policy, p_pol: Policy, o: Opt) -> Run {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    if o.concurrent { v["leg_dispatch"] = "concurrent".into(); }
    if let Some(m) = o.max_age { v["pm_max_quote_age_ms"] = m.into(); }
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    if let Some(age) = o.pm_age_ms { e.pview_live = Some(Box::new(move |_s, _ip| Some(age))); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: k_pol, halted: false, wall: wall.clone(), split: o.split, unclear: o.k_unclear, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: p_pol, halted: false, wall: wall.clone(), split: false, unclear: o.p_unclear, pending: None, unh: unh.clone() }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/{}.csv", root, fixture)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut trades = vec![];
    let mut last = None;
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            last = Some(r.t);
            e.on_row(r);
            for ev in e.take_events() { if let Event::Trade(t) = ev { trades.push(t) } }
        }
    }
    if let Some(l) = last { let t = l + tm::from_secs_f(60.0); now.set(t); wall.set(tm::secs(t)); e.tick(t); }
    for ev in e.take_events() { if let Event::Trade(t) = ev { trades.push(t) } }
    let mut counters = std::collections::BTreeMap::new();
    for d in e.counters.values() { for (k, n) in d { *counters.entry(k.to_string()).or_default() += *n; } }
    let halted = [e.exs[0].as_ref().unwrap().halted(), e.exs[1].as_ref().unwrap().halted()];
    let (sent, seq, open_unh) = (log.borrow().clone(), seq.borrow().clone(), unh.borrow().clone());
    Run { sent, seq, trades, counters, halted, open_unh }
}
fn all(f: f64) -> Policy { Rc::new(move |_q: &OrderReq| f) }
fn by_purpose(fe: f64, fh: f64) -> Policy { Rc::new(move |q: &OrderReq| if q.purpose == Purpose::Entry { fe } else if q.purpose == Purpose::Hedge { fh } else { 1.0 }) }
fn c(r: &Run, k: &str) -> u64 { r.counters.get(k).copied().unwrap_or(0) }
fn outcomes(r: &Run) -> Vec<String> { r.trades.iter().map(|t| t.get("outcome").map(|v| v.csv()).unwrap_or_default()).collect() }

#[test]
fn concurrent_off_by_default_keeps_sequential_order_flow() {
    let base = run("leg_cap_hedged", all(1.0), all(1.0), Opt { concurrent: false, ..Default::default() });
    assert!(!base.sent.is_empty());
    assert!(base.seq.iter().all(|s| !s.contains("begin")), "{:?}", base.seq);
    assert_eq!(c(&base, "concurrent_both_filled") + c(&base, "concurrent_pm_only") + c(&base, "concurrent_kalshi_only"), 0);
    // a Kalshi client that cannot split send/receive also stays sequential with the flag on
    let nosplit = run("leg_cap_hedged", all(1.0), all(1.0), Opt { split: false, ..Default::default() });
    let key = |r: &Run| r.sent.iter().map(|s| format!("{:?}{}{}{}", s.venue, s.stage, s.price, s.qty)).collect::<Vec<_>>();
    assert_eq!(key(&base), key(&nosplit));
}

#[test]
fn concurrent_both_legs_leave_before_kalshi_reply_and_hedge() {
    let r = run("leg_cap_hedged", all(1.0), all(1.0), Opt::default());
    assert!(c(&r, "concurrent_both_filled") > 0, "{:?}", r.counters);
    // fallback (Kalshi-only split): Kalshi bytes, PM order (full round trip), then the Kalshi reply
    let i = r.seq.iter().position(|s| s == "Kalshi-begin").unwrap();
    assert_eq!(r.seq[i + 1], "Pm-order-leg2"); assert_eq!(r.seq[i + 2], "Kalshi-finish");
    for s in &r.sent {
        assert_eq!(s.qty.fract(), 0.0);
        assert!(s.qty * s.price <= 2.0 + 1e-9, "leg over $2: {:?}", s);
        if s.venue == Venue::Kalshi && s.purpose == Purpose::Entry { assert_eq!(s.tif, Tif::Fok); }
        if s.venue == Venue::Pm { assert_eq!(s.tif, Tif::Ioc); }
    }
    assert!(r.sent.iter().all(|s| s.purpose != Purpose::Unwind), "no unwind when both fill");
    assert!(outcomes(&r).iter().all(|o| o == "hedged"), "{:?}", outcomes(&r));
    assert!(r.open_unh.is_empty(), "unhedged entries left open: {:?}", r.open_unh);
    assert!(!r.halted[0] && !r.halted[1]);
}

#[test]
fn concurrent_pm_only_chases_kalshi_then_unwinds_pm_under_cap() {
    // Kalshi FOK misses and every Kalshi hedge misses; PM fills -> PM-only position must be unwound on PM
    let r = run("hedge_miss_unwind", by_purpose(0.0, 0.0), all(1.0), Opt::default());
    assert!(c(&r, "concurrent_pm_only") > 0, "{:?}", r.counters);
    let khedge: Vec<&Sent> = r.sent.iter().filter(|s| s.venue == Venue::Kalshi && s.purpose == Purpose::Hedge).collect();
    for h in &khedge { assert_eq!(h.tif, Tif::Ioc); assert!(h.qty * h.price <= 2.0 + 1e-9); }
    let pent = r.sent.iter().find(|s| s.venue == Venue::Pm && s.purpose == Purpose::Entry && s.filled > 0.0).unwrap();
    for h in &khedge { if let (Some(a), Some(b)) = (h.quote_t, pent.quote_t) { assert!(tm::secs(a - b) <= 8.0 + 1e-6, "Kalshi chase {:.2}s after the PM fill", tm::secs(a - b)); } }
    let unw: Vec<&Sent> = r.sent.iter().filter(|s| s.purpose == Purpose::Unwind).collect();
    assert!(!unw.is_empty(), "PM-only must be unwound when Kalshi never fills");
    assert!(unw.iter().all(|s| s.venue == Venue::Pm && s.act == Action::Sell && s.tif == Tif::Ioc), "{:?}", unw);
    for t in &r.trades { let f = |k: &str| t.get(k).and_then(|v| v.f()).unwrap_or(0.0); assert!(f("unwind_pnl") >= -1.0 - 1e-9); }
    assert!(outcomes(&r).iter().any(|o| o == "unwound"), "{:?}", outcomes(&r));
    assert!(r.open_unh.is_empty(), "unhedged entries left open: {:?}", r.open_unh);
}

#[test]
fn concurrent_pm_only_hedged_when_kalshi_ioc_fills() {
    let r = run("leg_cap_hedged", by_purpose(0.0, 1.0), all(1.0), Opt::default());
    assert!(c(&r, "concurrent_pm_only") > 0, "{:?}", r.counters);
    let kh: Vec<&Sent> = r.sent.iter().filter(|s| s.venue == Venue::Kalshi && s.purpose == Purpose::Hedge && s.filled > 0.0).collect();
    assert!(!kh.is_empty(), "Kalshi hedge expected");
    assert!(r.sent.iter().all(|s| s.purpose != Purpose::Unwind));
    assert!(outcomes(&r).iter().any(|o| o == "hedged"), "{:?}", outcomes(&r));
    assert!(r.open_unh.is_empty(), "unhedged entries left open: {:?}", r.open_unh);
}

#[test]
fn concurrent_kalshi_only_uses_existing_pm_chase() {
    let r = run("hedge_miss_unwind", all(1.0), all(0.0), Opt::default());
    assert!(c(&r, "concurrent_kalshi_only") > 0, "{:?}", r.counters);
    let unw: Vec<&Sent> = r.sent.iter().filter(|s| s.purpose == Purpose::Unwind).collect();
    assert!(!unw.is_empty() && unw.iter().all(|s| s.venue == Venue::Kalshi && s.act == Action::Sell));
    for t in &r.trades { let f = |k: &str| t.get(k).and_then(|v| v.f()).unwrap_or(0.0); assert!(f("unwind_pnl") >= -1.0 - 1e-9); }
}

#[test]
fn concurrent_unclear_reply_halts_both_and_never_resends() {
    for (ku, pu) in [(true, false), (false, true)] {
        let r = run("leg_cap_hedged", all(1.0), all(1.0), Opt { k_unclear: ku, p_unclear: pu, ..Default::default() });
        assert!(r.halted[0] && r.halted[1], "both venues must halt ({}, {})", ku, pu);
        assert_eq!(c(&r, "concurrent_unclear_halt"), 1, "{:?}", r.counters);
        let entries = r.seq.iter().filter(|s| s.contains("begin") || s.contains("order-leg2")).count();
        assert_eq!(entries, 2, "exactly one Kalshi + one PM send, nothing after: {:?}", r.seq);
        assert!(r.sent.iter().all(|s| s.purpose == Purpose::Entry), "no hedge/unwind after an unclear reply");
    }
}

#[test]
fn pm_quote_age_gate() {
    let fresh = run("leg_cap_hedged", all(1.0), all(1.0), Opt { concurrent: false, max_age: Some(100.0), pm_age_ms: Some(40.0), ..Default::default() });
    assert!(!fresh.sent.is_empty() && c(&fresh, "skip_pm_quote_stale") == 0);
    let stale = run("leg_cap_hedged", all(1.0), all(1.0), Opt { concurrent: false, max_age: Some(100.0), pm_age_ms: Some(250.0), ..Default::default() });
    assert!(stale.sent.is_empty(), "stale PM quote must not trade");
    assert!(c(&stale, "skip_pm_quote_stale") > 0);
    let off = run("leg_cap_hedged", all(1.0), all(1.0), Opt { concurrent: false, max_age: None, pm_age_ms: Some(250.0), ..Default::default() });
    assert!(!off.sent.is_empty(), "gate is off by default");
}

#[test]
fn pm_first_concurrent_send_order() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "concurrent".into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() }))];
    let timings = Rc::new(RefCell::new(vec![]));
    { let tl = timings.clone(); e.timing_log = Some(Box::new(move |s| tl.borrow_mut().push(s))); }
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            e.on_row(r);
        }
    }
    let s = seq.borrow().clone();
    let i = s.iter().position(|x| x == "Pm-begin").expect("PM must begin first");
    assert_eq!(s[i + 1], "Kalshi-begin", "seq: {:?}", s);
    assert_eq!(s[i + 2], "Pm-finish", "seq: {:?}", s);
    assert_eq!(s[i + 3], "Kalshi-finish", "seq: {:?}", s);
    assert!(!timings.borrow().is_empty() && timings.borrow()[0].contains("order=pm_first"), "{:?}", timings.borrow());
}

#[test]
fn pm_entry_gate_age_and_size_and_prewarm_gate() {
    struct WarmFake { inner: Fake, warmed: bool, bbo_calls: Rc<Cell<u32>> }
    impl VenueExec for WarmFake {
        fn venue(&self) -> Venue { self.inner.venue() }
        fn mode(&self) -> ExecMode { self.inner.mode() }
        fn halted(&self) -> bool { self.inner.halted() }
        fn halt(&mut self, why: &str) { self.inner.halt(why); }
        fn live_gate(&mut self) -> Result<(bool, String), String> { self.inner.live_gate() }
        fn order(&mut self, q: &OrderReq) -> Option<OrderRes> {
            if self.inner.unclear && q.purpose == Purpose::Hedge { self.inner.halted = true; return None; }
            self.inner.order(q)
        }
        fn bbo(&mut self, m: Option<&str>) -> Result<Bbo, String> { self.bbo_calls.set(self.bbo_calls.get() + 1); self.inner.bbo(m) }
        fn position(&mut self, m: Option<&str>) -> Option<f64> { self.inner.position(m) }
        fn close_unhedged(&mut self, k: &str) { self.inner.close_unhedged(k); }
        fn open_unhedged(&mut self, k: &str, u: f64) { self.inner.open_unhedged(k, u); }
        fn record_pnl(&mut self, u: f64) { self.inner.record_pnl(u); }
        fn now_wall(&self) -> f64 { self.inner.now_wall() }
        fn is_warmed(&self, _m: &str) -> bool { self.warmed }
    }
    let root = env!("CARGO_MANIFEST_DIR");
    let run_with = |prewarm: bool, warmed: bool, entry_gate: bool, age_ms: f64, fixture: &str| -> (usize, std::collections::BTreeMap<String, u64>, u32) {
        let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
        for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
        v["mode"] = "live".into();
        v["pm_prewarm"] = prewarm.into();
        v["pm_entry_gate"] = entry_gate.into();
        v["pm_entry_max_age_ms"] = 2000.0.into();
        let cfg = FullCfg::from_json(&v.to_string()).unwrap();
        let mut e = Engine::new(cfg.engine.clone());
        let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
        let wall = Rc::new(Cell::new(0.0));
        { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
        e.pview_live = Some(Box::new(move |_s, _ip| Some(age_ms)));
        let log = Rc::new(RefCell::new(vec![]));
        let seq = Rc::new(RefCell::new(vec![]));
        let unh = Rc::new(RefCell::new(vec![]));
        let bbo_calls = Rc::new(Cell::new(0u32));
        e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: false, unclear: false, pending: None, unh: unh.clone() })),
                 Some(Box::new(WarmFake { inner: Fake { v: Venue::Pm, log: log.clone(), seq, pol: all(1.0), halted: false, wall: wall.clone(), split: false, unclear: false, pending: None, unh }, warmed, bbo_calls: bbo_calls.clone() }))];
        let txt = std::fs::read_to_string(format!("{}/tests/fixtures/{}.csv", root, fixture)).unwrap();
        let mut lines = txt.lines();
        let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
        let ix = Idx::from_header(&h).unwrap();
        for l in lines {
            let cells = split_csv(l);
            let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
            if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
                let t = r.t + tm::from_secs_f(0.2);
                now.set(t); wall.set(tm::secs(t));
                e.on_row(r);
            }
        }
        let mut counters = std::collections::BTreeMap::new();
        for d in e.counters.values() { for (k, n) in d { *counters.entry(k.to_string()).or_default() += *n; } }
        let n_sent = log.borrow().len();
        (n_sent, counters, bbo_calls.get())
    };
    // Prewarm gate blocks until warmed
    let (n, cnt, _) = run_with(true, false, false, 100.0, "leg_cap_hedged");
    assert_eq!(n, 0);
    assert!(cnt.get("skip_pm_not_warmed").copied().unwrap_or(0) > 0, "{:?}", cnt);
    // Warmed allows entry
    let (n, cnt, _) = run_with(true, true, true, 1500.0, "leg_cap_hedged");
    assert!(n > 0, "{:?}", cnt);
    // Stale (>2000ms) skipped by pm_entry_gate
    let (n, cnt, _) = run_with(true, true, true, 2500.0, "leg_cap_hedged");
    assert_eq!(n, 0);
    assert!(cnt.get("skip_pm_quote_stale").copied().unwrap_or(0) > 0, "{:?}", cnt);
    // Thin book (<1 contract) skipped as skip_pm_thin_book when pm_entry_gate is on
    let (n, cnt, _) = run_with(true, true, true, 100.0, "thin_book");
    assert_eq!(n, 0, "{:?}", cnt);
    assert!(cnt.get("skip_pm_thin_book").copied().unwrap_or(0) > 0 || cnt.get("skip_under_1_contract").copied().unwrap_or(0) > 0, "{:?}", cnt);
}

#[test]
fn smart_chase_skips_moved_book_and_unwind_uses_ws_bbo() {
    struct CountBboFake { inner: Fake, rest_bbo_calls: Rc<Cell<u32>> }
    impl VenueExec for CountBboFake {
        fn venue(&self) -> Venue { self.inner.venue() }
        fn mode(&self) -> ExecMode { self.inner.mode() }
        fn halted(&self) -> bool { self.inner.halted() }
        fn halt(&mut self, why: &str) { self.inner.halt(why); }
        fn live_gate(&mut self) -> Result<(bool, String), String> { self.inner.live_gate() }
        fn order(&mut self, q: &OrderReq) -> Option<OrderRes> {
            if self.inner.unclear && q.purpose == Purpose::Hedge { self.inner.halted = true; return None; }
            self.inner.order(q)
        }
        fn bbo(&mut self, m: Option<&str>) -> Result<Bbo, String> { self.rest_bbo_calls.set(self.rest_bbo_calls.get() + 1); self.inner.bbo(m) }
        fn position(&mut self, m: Option<&str>) -> Option<f64> { self.inner.position(m) }
        fn close_unhedged(&mut self, k: &str) { self.inner.close_unhedged(k); }
        fn open_unhedged(&mut self, k: &str, u: f64) { self.inner.open_unhedged(k, u); }
        fn record_pnl(&mut self, u: f64) { self.inner.record_pnl(u); }
        fn now_wall(&self) -> f64 { self.inner.now_wall() }
    }
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["live_hedge_skip_moved"] = true.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    { let w = wall.clone(); e.bbo_live = Some(Box::new(move |_s, _v, _id| Some(Bbo { bid: Some(0.30), ask: Some(0.32), ts: Some(w.get()) }))); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    let k_bbo_calls = Rc::new(Cell::new(0u32));
    e.exs = [Some(Box::new(CountBboFake { inner: Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: false, unclear: false, pending: None, unh: unh.clone() }, rest_bbo_calls: k_bbo_calls.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq, pol: all(0.0), halted: false, wall: wall.clone(), split: false, unclear: false, pending: None, unh }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/hedge_miss_unwind.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut last = None;
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t)); last = Some(r.t);
            e.on_row(r);
        }
    }
    if let Some(l) = last { let t = l + tm::from_secs_f(60.0); now.set(t); wall.set(tm::secs(t)); e.tick(t); }
    assert_eq!(k_bbo_calls.get(), 0, "live_exit must use fresh WS bbo_live without calling REST bbo()");
    let sent = log.borrow();
    assert!(sent.iter().any(|s| s.purpose == Purpose::Unwind), "should still unwind after chase ends");
}

#[test]
fn unwind_retry_after_miss_rereads_rest_bbo_instead_of_stale_ws() {
    struct CountBboFake { inner: Fake, rest_bbo_calls: Rc<Cell<u32>> }
    impl VenueExec for CountBboFake {
        fn venue(&self) -> Venue { self.inner.venue() }
        fn mode(&self) -> ExecMode { self.inner.mode() }
        fn halted(&self) -> bool { self.inner.halted() }
        fn halt(&mut self, why: &str) { self.inner.halt(why); }
        fn live_gate(&mut self) -> Result<(bool, String), String> { self.inner.live_gate() }
        fn order(&mut self, q: &OrderReq) -> Option<OrderRes> { self.inner.order(q) }
        fn bbo(&mut self, m: Option<&str>) -> Result<Bbo, String> { self.rest_bbo_calls.set(self.rest_bbo_calls.get() + 1); self.inner.bbo(m) }
        fn position(&mut self, m: Option<&str>) -> Option<f64> { self.inner.position(m) }
        fn close_unhedged(&mut self, k: &str) { self.inner.close_unhedged(k); }
        fn open_unhedged(&mut self, k: &str, u: f64) { self.inner.open_unhedged(k, u); }
        fn record_pnl(&mut self, u: f64) { self.inner.record_pnl(u); }
        fn now_wall(&self) -> f64 { self.inner.now_wall() }
    }
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    // the WS price is stale-high (0.30 bid); the first unwind sell misses, so the retry must go to the REST book
    { let w = wall.clone(); e.bbo_live = Some(Box::new(move |_s, _v, _id| Some(Bbo { bid: Some(0.30), ask: Some(0.32), ts: Some(w.get()) }))); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    let k_bbo_calls = Rc::new(Cell::new(0u32));
    let unwind_tries = Rc::new(Cell::new(0u32));
    let ut = unwind_tries.clone();
    let k_pol: Policy = Rc::new(move |q: &OrderReq| if q.purpose == Purpose::Unwind { ut.set(ut.get() + 1); if ut.get() == 1 { 0.0 } else { 1.0 } } else { 1.0 });
    e.exs = [Some(Box::new(CountBboFake { inner: Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: k_pol, halted: false, wall: wall.clone(), split: false, unclear: false, pending: None, unh: unh.clone() }, rest_bbo_calls: k_bbo_calls.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq, pol: all(0.0), halted: false, wall: wall.clone(), split: false, unclear: false, pending: None, unh }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/hedge_miss_unwind.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut last = None;
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t)); last = Some(r.t);
            e.on_row(r);
        }
    }
    if let Some(l) = last { let t = l + tm::from_secs_f(60.0); now.set(t); wall.set(tm::secs(t)); e.tick(t); }
    assert!(unwind_tries.get() >= 2, "the first unwind sell misses, so there must be a retry: {}", unwind_tries.get());
    assert!(k_bbo_calls.get() >= 1, "the retry must re-read the REST book, not reuse the stale WS price");
    let sent = log.borrow();
    assert!(sent.iter().any(|s| s.purpose == Purpose::Unwind && s.filled > 0.0), "retry should fill: {:?}", *sent);
}

#[test]
fn pm_sequential_miss_never_sends_kalshi() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "pm_sequential".into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let timings = Rc::new(RefCell::new(vec![]));
    { let t = timings.clone(); e.timing_log = Some(Box::new(move |s| t.borrow_mut().push(s))); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(0.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut trades = vec![];
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            e.on_row(r);
            for ev in e.take_events() { if let Event::Trade(tr) = ev { trades.push(tr); } }
        }
    }
    let sent = log.borrow();
    assert!(sent.iter().any(|s| s.venue == Venue::Pm), "PM must be sent first");
    assert!(sent.iter().all(|s| s.venue != Venue::Kalshi), "Kalshi must NEVER be sent when PM misses: {:?}", *sent);
    assert!(trades.iter().any(|t| t.get("outcome").map(|v| v.csv()) == Some("leg1_no_fill".into())));
    assert!(timings.borrow().iter().any(|s| s.contains("order=pm_seq_miss")));
}

#[test]
fn pm_sequential_hit_sends_kalshi_and_hedges() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "pm_sequential".into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let timings = Rc::new(RefCell::new(vec![]));
    { let t = timings.clone(); e.timing_log = Some(Box::new(move |s| t.borrow_mut().push(s))); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut trades = vec![];
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            e.on_row(r);
            for ev in e.take_events() { if let Event::Trade(tr) = ev { trades.push(tr); } }
        }
    }
    let s = seq.borrow();
    assert_eq!(s[0], "Pm-order-leg1", "seq: {:?}", *s);
    assert_eq!(s[1], "Kalshi-order-leg2", "seq: {:?}", *s);
    assert!(trades.iter().any(|t| t.get("outcome").map(|v| v.csv()) == Some("hedged".into())));
    assert!(timings.borrow().iter().any(|x| x.contains("order=pm_seq_hit")));
}

#[test]
fn hedge_vs_unwind_allows_cheaper_hedge_over_costly_unwind() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["live_hedge_skip_moved"] = true.into();
    v["live_hedge_vs_unwind"] = true.into();
    v["chase_s_live"] = 3.5.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    // Kalshi leg1 bid is well below entry (simulating a ~10c unwind loss), so paying 2c above break-even on leg2 is far cheaper
    { let w = wall.clone(); e.bbo_live = Some(Box::new(move |_s, _v, _id| Some(Bbo { bid: Some(0.30), ask: Some(0.70), ts: Some(w.get()) }))); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    let leg2_filled = Rc::new(Cell::new(false));
    let lf = leg2_filled.clone();
    let p_pol: Policy = Rc::new(move |q: &OrderReq| if q.purpose == Purpose::Hedge && q.price > 0.55 { lf.set(true); 1.0 } else { 0.0 });
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: false, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq, pol: p_pol, halted: false, wall: wall.clone(), split: false, unclear: false, pending: None, unh }))];
    let mut strs = std::mem::take(&mut e.strs);
    let m = strs.id("ns|btc|2026-12-19T00:00:00Z|updown15m");
    let ev = strs.id("BTC Up 15m");
    let cat = strs.id("crypto");
    let kside = strs.id("Yes BTC Up 15m");
    let pside = strs.id("No BTC Up 15m");
    let kik = strs.id("KXBTC15M-26DEC181900-00");
    let ipm = strs.id("cpc-btc-updown-15m-2026-12-18-2345z");
    e.strs = strs;
    let t0 = tm::parse_ts("2026-12-18 18:45:00.000").unwrap();
    let start = tm::parse_ts("2026-12-18 19:00:00.000").unwrap();
    let mk_row = |t: Ts, kpx: f64, ppx: f64| crate::row::Row {
        t, m, category: cat, event: ev, start: Some(start), ids_kalshi: Some(kik), ids_pm: Some(ipm), venue_ts: None,
        a: crate::row::Leg { venue: Venue::Kalshi, side: kside, px: Some(kpx), size: Some(10.0) },
        b: crate::row::Leg { venue: Venue::Pm, side: pside, px: Some(ppx), size: Some(10.0) },
    };
    now.set(t0); wall.set(tm::secs(t0));
    e.on_row(mk_row(t0, 0.45, 0.51)); // ~1.8% edge after fees; leg1 fills Kalshi Yes @ 0.45, lim2 ~ 0.527
    // Move PM ask to 0.56 (3c past break-even, still way cheaper than unwinding @ 0.30)
    let t1 = t0 + tm::from_secs_f(1.2);
    now.set(t1); wall.set(tm::secs(t1));
    e.on_row(mk_row(t1, 0.45, 0.56));
    let mut trades = vec![];
    for ev in e.take_events() { if let Event::Trade(tr) = ev { trades.push(tr); } }
    assert!(leg2_filled.get(), "should have crossed PM @ 0.56 to avoid larger unwind loss: {:?}", *log.borrow());
    assert!(trades.iter().any(|t| t.get("outcome").map(|v| v.csv()) == Some("hedged".into())), "{:?}", trades);
}

#[test]
fn cutoff_15m_overrides_default_cutoff_for_updown15m_only() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["entry_cutoff_min"] = 5.0.into();
    v["entry_cutoff_min_15m"] = 2.0.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let m15 = e.strs.id("ns|btc|2026-12-19T00:00:00Z|updown15m");
    let mhr = e.strs.id("ns|btc|2026-12-19T00:00:00Z|ge|90000");
    let ev = e.strs.id("BTC");
    let cat = e.strs.id("crypto");
    let ks = e.strs.id("Yes BTC");
    let ps = e.strs.id("No BTC");
    let t0 = tm::parse_ts("2026-12-18 18:57:00.000").unwrap(); // 3 min before 19:00 settle
    let start = tm::parse_ts("2026-12-18 19:00:00.000").unwrap();
    let mk_row = |m: u32| crate::row::Row {
        t: t0, m, category: cat, event: ev, start: Some(start), ids_kalshi: None, ids_pm: None, venue_ts: None,
        a: crate::row::Leg { venue: Venue::Kalshi, side: ks, px: Some(0.45), size: Some(10.0) },
        b: crate::row::Leg { venue: Venue::Pm, side: ps, px: Some(0.51), size: Some(10.0) },
    };
    // Non-15m market at 3 min left: blocked by default 5 min cutoff
    e.on_row(mk_row(mhr));
    assert_eq!(e.counter_total("skip_cutoff"), 1);
    assert_eq!(e.counter_total("attempts"), 0);
    // 15m market at 3 min left: allowed by 2 min 15m cutoff
    e.on_row(mk_row(m15));
    assert_eq!(e.counter_total("skip_cutoff"), 1);
    assert_eq!(e.counter_total("attempts"), 1);
}

#[test]
fn pm_sequential_unclear_kalshi_auto_unwinds_pm_when_kalshi_flat() {
    struct FlatPosFake { inner: Fake, k_pos: Option<f64> }
    impl VenueExec for FlatPosFake {
        fn venue(&self) -> Venue { self.inner.venue() }
        fn mode(&self) -> ExecMode { self.inner.mode() }
        fn halted(&self) -> bool { self.inner.halted() }
        fn halt(&mut self, why: &str) { self.inner.halt(why); }
        fn live_gate(&mut self) -> Result<(bool, String), String> { self.inner.live_gate() }
        fn order(&mut self, q: &OrderReq) -> Option<OrderRes> {
            if self.inner.unclear && q.purpose == Purpose::Hedge { self.inner.halted = true; return None; }
            self.inner.order(q)
        }
        fn bbo(&mut self, m: Option<&str>) -> Result<Bbo, String> { self.inner.bbo(m) }
        fn position(&mut self, _m: Option<&str>) -> Option<f64> { self.k_pos }
        fn close_unhedged(&mut self, k: &str) { self.inner.close_unhedged(k); }
        fn open_unhedged(&mut self, k: &str, u: f64) { self.inner.open_unhedged(k, u); }
        fn record_pnl(&mut self, u: f64) { self.inner.record_pnl(u); }
        fn now_wall(&self) -> f64 { self.inner.now_wall() }
    }
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "pm_sequential".into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    { let w = wall.clone(); e.bbo_live = Some(Box::new(move |_s, _v, _id| Some(Bbo { bid: Some(0.48), ask: Some(0.52), ts: Some(w.get()) }))); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [
        Some(Box::new(FlatPosFake { inner: Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: true, pending: None, unh: unh.clone() }, k_pos: Some(0.0) })),
        Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq, pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh })),
    ];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut trades = vec![];
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            e.on_row(r);
            for ev in e.take_events() { if let Event::Trade(tr) = ev { trades.push(tr); } }
        }
    }
    let sent = log.borrow();
    assert!(sent.iter().any(|s| s.venue == Venue::Pm && s.purpose == Purpose::Unwind), "PM must be auto-unwound when Kalshi confirms 0 position: {:?}", *sent);
    assert!(e.exs[0].as_ref().unwrap().halted() && e.exs[1].as_ref().unwrap().halted(), "both venues must still halt after unclear reply");
    assert!(trades.iter().any(|t| t.get("outcome").map(|v| v.csv()) == Some("unclear_halt".into()) && t.get("naked_qty").map(|v| v.csv()) == Some("0".into())), "{:?}", trades);
}

#[test]
fn adaptive_dispatch_uses_concurrent_on_deep_wide_and_pm_seq_on_thin() {
    let root = env!("CARGO_MANIFEST_DIR");
    let run_case = |pm_size: f64, k_px: f64, p_px: f64| -> (Vec<Sent>, Vec<String>, u64, u64) {
        let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
        for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
        v["mode"] = "live".into();
        v["leg_dispatch"] = "adaptive".into();
        v["adaptive_pm_depth_mult"] = 10.0.into();
        v["adaptive_min_edge"] = 0.02.into();
        v["leg_cap_usd"] = 2.0.into();
        v["leg1_order"] = "kalshi".into();
        let cfg = FullCfg::from_json(&v.to_string()).unwrap();
        let mut e = Engine::new(cfg.engine.clone());
        let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
        let wall = Rc::new(Cell::new(0.0));
        { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
        let log = Rc::new(RefCell::new(vec![]));
        let seq = Rc::new(RefCell::new(vec![]));
        let unh = Rc::new(RefCell::new(vec![]));
        e.exs = [
            Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
            Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(0.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh })),
        ];
        let mut strs = std::mem::take(&mut e.strs);
        let m = strs.id("ns|btc|2026-12-19T01:00:00Z|updown15m");
        let ev = strs.id("BTC Up 15m");
        let cat = strs.id("crypto");
        let ks = strs.id("Yes BTC Up 15m");
        let ps = strs.id("No BTC Up 15m");
        let kik = strs.id("KXBTC15M-26DEC182000-00");
        let ipm = strs.id("cpc-btc-updown-15m-2026-12-19-0045z");
        e.strs = strs;
        let t0 = tm::parse_ts("2026-12-18 19:46:00.000").unwrap();
        let start = tm::parse_ts("2026-12-18 20:00:00.000").unwrap();
        let row = crate::row::Row {
            t: t0, m, category: cat, event: ev, start: Some(start), ids_kalshi: Some(kik), ids_pm: Some(ipm), venue_ts: None,
            a: crate::row::Leg { venue: Venue::Kalshi, side: ks, px: Some(k_px), size: Some(100.0) },
            b: crate::row::Leg { venue: Venue::Pm, side: ps, px: Some(p_px), size: Some(pm_size) },
        };
        now.set(t0); wall.set(tm::secs(t0));
        e.on_row(row);
        let out = (log.borrow().clone(), seq.borrow().clone(), e.counter_total("adaptive_concurrent"), e.counter_total("adaptive_pm_sequential"));
        out
    };
    // Case 1: thin PM book (5 < 10 * 3) -> pm_sequential, PM misses -> Kalshi never sent
    let (sent1, _seq1, cc1, sq1) = run_case(5.0, 0.45, 0.50);
    assert_eq!((cc1, sq1), (0, 1));
    assert!(sent1.iter().all(|s| s.venue != Venue::Kalshi), "thin book must use pm_sequential: {:?}", sent1);
    // Case 2: deep PM book (50 >= 10 * 3) and wide edge (~3%+) -> concurrent, both begin fired
    let (_sent2, seq2, cc2, sq2) = run_case(50.0, 0.45, 0.49);
    assert_eq!((cc2, sq2), (1, 0));
    assert!(seq2.iter().any(|x| x == "Pm-begin") && seq2.iter().any(|x| x == "Kalshi-begin"), "deep+wide must use concurrent: {:?}", seq2);
}

#[test]
fn max_edge_skips_phantom_spikes() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["max_edge"] = 0.05.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let m1 = e.strs.id("ns|btc|2026-12-19T01:15:00Z|updown15m");
    let m2 = e.strs.id("ns|eth|2026-12-19T01:15:00Z|updown15m");
    let ev = e.strs.id("Crypto");
    let cat = e.strs.id("crypto");
    let ks = e.strs.id("Yes");
    let ps = e.strs.id("No");
    let t0 = tm::parse_ts("2026-12-18 20:02:00.000").unwrap();
    let start = tm::parse_ts("2026-12-18 20:15:00.000").unwrap();
    let mk_row = |m: u32, p1: f64, p2: f64| crate::row::Row {
        t: t0, m, category: cat, event: ev, start: Some(start), ids_kalshi: None, ids_pm: None, venue_ts: None,
        a: crate::row::Leg { venue: Venue::Kalshi, side: ks, px: Some(p1), size: Some(10.0) },
        b: crate::row::Leg { venue: Venue::Pm, side: ps, px: Some(p2), size: Some(10.0) },
    };
    // ~6.2% phantom spike -> skipped
    e.on_row(mk_row(m1, 0.57, 0.35));
    assert_eq!(e.counter_total("skip_max_edge"), 1);
    assert_eq!(e.counter_total("attempts"), 0);
    // ~2.5% normal spread -> allowed
    e.on_row(mk_row(m2, 0.45, 0.50));
    assert_eq!(e.counter_total("skip_max_edge"), 1);
    assert_eq!(e.counter_total("attempts"), 1);
}

#[test]
fn tail_price_and_pm_depth_mult_guards() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["entry_min_px"] = 0.15.into();
    v["entry_max_px"] = 0.85.into();
    v["pm_entry_gate"] = true.into();
    v["pm_entry_min_depth_mult"] = 3.0.into();
    v["leg_cap_usd"] = 2.0.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let m1 = e.strs.id("ns|btc|2026-12-19T01:30:00Z|updown15m");
    let m2 = e.strs.id("ns|eth|2026-12-19T01:30:00Z|updown15m");
    let m3 = e.strs.id("ns|sol|2026-12-19T01:30:00Z|updown15m");
    let ev = e.strs.id("Crypto");
    let cat = e.strs.id("crypto");
    let ks = e.strs.id("Yes");
    let ps = e.strs.id("No");
    let t0 = tm::parse_ts("2026-12-18 20:17:00.000").unwrap();
    let start = tm::parse_ts("2026-12-18 20:30:00.000").unwrap();
    let mk_row = |m: u32, p1: f64, p2: f64, pm_sz: f64| crate::row::Row {
        t: t0, m, category: cat, event: ev, start: Some(start), ids_kalshi: None, ids_pm: None, venue_ts: None,
        a: crate::row::Leg { venue: Venue::Kalshi, side: ks, px: Some(p1), size: Some(100.0) },
        b: crate::row::Leg { venue: Venue::Pm, side: ps, px: Some(p2), size: Some(pm_sz) },
    };
    // Tail price (0.10, 0.86) outside [0.15, 0.85] -> skipped
    e.on_row(mk_row(m1, 0.10, 0.86, 50.0));
    assert_eq!(e.counter_total("skip_tail_price"), 1);
    assert_eq!(e.counter_total("attempts"), 0);
    // qty=3 at (0.45, 0.50), PM depth 5 < 3*3=9 -> skip_pm_thin_book
    e.on_row(mk_row(m2, 0.45, 0.50, 5.0));
    assert_eq!(e.counter_total("skip_pm_thin_book"), 1);
    assert_eq!(e.counter_total("attempts"), 0);
    // qty=3 at (0.45, 0.50), PM depth 10 >= 9 -> allowed
    e.on_row(mk_row(m3, 0.45, 0.50, 10.0));
    assert_eq!(e.counter_total("skip_pm_thin_book"), 1);
    assert_eq!(e.counter_total("attempts"), 1);
}


// Phase1B probe
#[cfg(test)]
mod independent_probe {
use super::*;
#[derive(Clone, Debug)]
#[allow(dead_code)]
struct Sent { venue: Venue, stage: String, tif: Tif, act: Action, purpose: Purpose, price: f64, qty: f64, quote_t: Option<Ts>, filled: f64 }

type Policy = Rc<dyn Fn(&OrderReq) -> f64>;
struct Fake { case:u8, v: Venue, log: Rc<RefCell<Vec<Sent>>>, seq: Rc<RefCell<Vec<String>>>, pol: Policy, halted: bool, wall: Rc<Cell<f64>>,
    split: bool, unclear: bool, pending: Option<OrderRes>, unh: Rc<RefCell<Vec<String>>> }
impl Fake {
    fn res(&mut self, q: &OrderReq) -> OrderRes {
        let actual = if self.v==Venue::Pm && q.purpose==Purpose::Entry {if self.case==2 {0.31} else {0.30}} else {q.price};
        let f = ((self.pol)(q) * q.qty + 1e-9).floor();
        self.log.borrow_mut().push(Sent { venue: self.v, stage: q.stage.to_string(), tif: q.tif, act: q.action, purpose: q.purpose, price: q.price, qty: q.qty, quote_t: q.quote_t, filled: f });
        if f > 0.0 && q.purpose == Purpose::Entry { self.unh.borrow_mut().push(format!("{:?}:{}", self.v, q.attempt_id)); }
        OrderRes { status: if f > 0.0 { "filled".into() } else { "no_fill".into() }, filled_qty: f, avg_price: if f > 0.0 { Some(actual) } else { None },
            fee_charged: if self.case!=2 || f==0.0 {0.0} else if self.v==Venue::Kalshi {0.02} else if q.purpose==Purpose::Entry {0.04} else {0.03}, cost_usd: Some(f * actual), order_id: Some(format!("o{}", self.log.borrow().len())), idem_key: String::new(), ..Default::default() }
    }
}
impl VenueExec for Fake {
    fn venue(&self) -> Venue { self.v }
    fn mode(&self) -> ExecMode { ExecMode::Live }
    fn halted(&self) -> bool { self.halted }
    fn halt(&mut self, _why: &str) { self.halted = true; }
    fn live_gate(&mut self) -> Result<(bool, String), String> { Ok((true, String::new())) }
    fn can_begin(&self) -> bool { self.split }
    fn order(&mut self, q: &OrderReq) -> Option<OrderRes> {
        if self.halted { return None; }
        self.seq.borrow_mut().push(format!("{:?}-order-{}", self.v, q.stage));
        if self.unclear && q.purpose == Purpose::Entry { self.halted = true; return None; }
        Some(self.res(q))
    }
    fn order_begin(&mut self, q: &OrderReq) -> Option<Begin> {
        if !self.split { return None; }
        if self.halted { return Some(Begin::Done(None)); }
        self.seq.borrow_mut().push(format!("{:?}-begin", self.v));
        let r = self.res(q);
        self.pending = Some(r);
        Some(Begin::Pending)
    }
    fn order_finish(&mut self, _q: &OrderReq) -> Option<OrderRes> {
        self.seq.borrow_mut().push(format!("{:?}-finish", self.v));
        let r = self.pending.take();
        if self.unclear { self.halted = true; return None; }
        r
    }
    fn bbo(&mut self, _m: Option<&str>) -> Result<Bbo, String> { Ok(Bbo { bid: Some(0.25), ask: Some(0.35), ts: Some(self.wall.get()) }) }
    fn position(&mut self, _m: Option<&str>) -> Option<f64> { None }
    fn close_unhedged(&mut self, k: &str) { let key = format!("{:?}:{}", self.v, k); self.unh.borrow_mut().retain(|x| *x != key); }
    fn open_unhedged(&mut self, _k: &str, _u: f64) {}
    fn record_pnl(&mut self, u: f64) { self.seq.borrow_mut().push(format!("pnl {u}")); }
    fn now_wall(&self) -> f64 { self.wall.get() }
}
#[test]
fn phase1b_retry() { run_probe(0); }
#[test]
fn phase1b_slot() { run_probe(1); }
#[test]
fn phase1b_fee() { run_probe(2); }
fn run_probe(case:u8) {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "pm_sequential".into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let timings = Rc::new(RefCell::new(vec![]));
    { let t = timings.clone(); e.timing_log = Some(Box::new(move |s| t.borrow_mut().push(s))); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { case, v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: Rc::new(move |q| if q.qty==3.0 {1.0/3.0} else if case==2 {0.0} else {1.0}), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { case, v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut last_submit=None; let mut trades = vec![];
    for (i,l) in lines.enumerate() {
        let line=l.replace("0.3000", if case==1 || i<2 {"0.6500"} else {"0.6400"}).replace("0.6000","0.3100");
        let l=line.as_str();
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            e.on_row(r);
            for ev in e.take_events() { if let Event::Trade(tr) = ev { trades.push(tr); } } if case==0 && log.borrow().len()>=3 {break;}
            if case==1 && log.borrow().len()==3 && last_submit.is_none() {last_submit=e.last_order_t[0];} if case==1 && i>=10 {break;}
            if case==2 && !trades.is_empty() {break;}
        }
    }
    let a=log.borrow();
    println!("{:?}",*a);
    if case==1 {
        assert_eq!(a.len(),3);
        assert_eq!(e.last_order_t[0],last_submit, "skip must preserve last submit time");
        return;
    }
    if case==2 {
        assert!(a.iter().any(|s|s.purpose==Purpose::Unwind && s.filled==2.0));
        let losses:Vec<_>=seq.borrow().iter().filter(|x|x.starts_with("pnl")).cloned().collect();
        // Paired contract costs .31 + .65 + .04/3 + .02 < 1. Only unwind loses.
        assert_eq!(losses.len(),1,"{losses:?}");
        return;
    }
    assert_eq!(a.len(),3);
    assert!(a[0].price>0.30 && a[0].filled==3.0);
    assert!(a[1].qty==3.0 && a[1].filled==1.0);
    assert!(a[2].qty==2.0 && a[2].filled==2.0);
    assert!(a[1].price+0.02+2.0*a[2].price+0.04<=2.00000001);
    assert!(trades.iter().any(|t| t.get("outcome").map(|v| v.csv()) == Some("hedged".into())));
}
}


fn v11_busy_slot(busy: Venue, client_only: bool) {
    run_blocked_entry(busy, client_only, false);
}
#[test] fn v112_pm_reserved() { run_blocked_entry(Venue::Pm, true, true); }
#[test] fn v112_kalshi_reserved() { run_blocked_entry(Venue::Kalshi, true, true); }
fn run_blocked_entry(busy: Venue, client_only: bool, reserved: bool) {
    let counter = if !reserved { "skip_throttle_busy" }
        else if busy == Venue::Pm { "skip_pm_exit_reserve" } else { "skip_kalshi_exit_reserve" };
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "pm_sequential".into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let timings = Rc::new(RefCell::new(vec![]));
    { let t = timings.clone(); e.timing_log = Some(Box::new(move |s| t.borrow_mut().push(s))); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh }))];
    if client_only { e.exs[busy.idx()] = Some(Box::new(BusyClient(busy, reserved))); }
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut first = true;
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            if first && !client_only { e.last_order_t[busy.idx()] = Some(r.t); first=false; }
            e.on_row(r);
            if !log.borrow().is_empty() || e.counter_total(counter)>0 { break; }
        }
    }

    assert_eq!(e.counter_total(counter),1);
    assert!(log.borrow().is_empty(),"busy {:?} submitted {:?}", busy, *log.borrow());
    assert!(e.attempts.is_empty(),"a skipped signal must be retired");
}
#[test] fn v11_busy_pm(){v11_busy_slot(Venue::Pm,false)}
#[test] fn v11_busy_kalshi(){v11_busy_slot(Venue::Kalshi,false)}

#[test] fn v11_busy_client_pm(){v11_busy_slot(Venue::Pm,true)}
#[test] fn v11_busy_client_kalshi(){v11_busy_slot(Venue::Kalshi,true)}

struct BusyClient(Venue, bool);
impl VenueExec for BusyClient {
    fn venue(&self) -> Venue { self.0 }
    fn mode(&self) -> ExecMode { ExecMode::Live }
    fn halted(&self) -> bool { false }
    fn halt(&mut self, _: &str) {}
    fn live_gate(&mut self) -> Result<(bool,String),String> { Ok((true,String::new())) }
    fn entry_wait_ms(&self) -> Option<f64> { if self.1 { None } else { Some(925.0) } }
    fn entry_slots_exhausted(&self) -> bool { self.1 }
    fn order(&mut self, _: &OrderReq) -> Option<OrderRes> { panic!("dispatch into busy client") }
    fn bbo(&mut self,_:Option<&str>)->Result<Bbo,String>{unreachable!()}
    fn position(&mut self,_:Option<&str>)->Option<f64>{None}
    fn close_unhedged(&mut self,_:&str){}
    fn open_unhedged(&mut self,_:&str,_:f64){}
    fn record_pnl(&mut self,_:f64){}
    fn now_wall(&self)->f64{0.0}
}

#[test]
fn v12_pm_seq_max_slip_caps_entry_limit() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "pm_sequential".into();
    v["pm_seq_max_slip_c"] = 0.0.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(0.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut sig_pm_px = None;
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            if sig_pm_px.is_none() {
                sig_pm_px = if r.a.venue == Venue::Pm { r.a.px } else { r.b.px };
            }
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            e.on_row(r);
            if !log.borrow().is_empty() { break; }
        }
    }
    let sent = log.borrow();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].venue, Venue::Pm);
    let spx = sig_pm_px.unwrap();
    assert!(sent[0].price <= spx + 1e-9, "pm_seq_max_slip_c=0 must cap limit {} at signal px {}", sent[0].price, spx);
}

#[test]
fn v12_unwind_start_at_bid_tries_bid_first() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "pm_sequential".into();
    v["chase_s_live"] = 0.5.into();
    v["unwind_start_at_bid"] = true.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    // PM fills leg1, Kalshi misses hedge, PM unwind fills on step 1 -> Fake::bbo returns bid=0.25, ask=0.35
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(0.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    for l in lines {
        let cells = split_csv(l);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            e.on_row(r);
            if log.borrow().iter().any(|s| s.purpose == Purpose::Unwind) { break; }
        }
    }
    let sent = log.borrow();
    let uw = sent.iter().find(|s| s.purpose == Purpose::Unwind).expect("unwind order");
    // Fake::bbo() returns bid=0.25, ask=0.35; PM is Yes so rf=0.25. With unwind_start_at_bid=true step 1 must be 0.25 (not 0.24).
    assert!((uw.price - 0.25).abs() < 1e-9, "expected unwind step 1 at live bid 0.25, got {}", uw.price);
}

#[test]
fn v12_leader_lagger_routes_by_quote_recency() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "leader_lagger".into();
    v["leader_lagger_pm_depth_mult"] = 2.0.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    for (i, l) in lines.enumerate() {
        // Row 0: no arb (PM=0.72, K=0.30) establishes quote_since for both at t0.
        // Row 1+: PM drops to 0.60 while Kalshi stays 0.30 -> PM led (tp > tk) and PM depth 500 >= 2*qty -> Kalshi FOK first!
        let line = if i == 0 { l.replace("0.6000", "0.7200").replace("0.9000", "1.0200") } else { l.to_string() };
        let cells = split_csv(&line);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            e.on_row(r);
            if !log.borrow().is_empty() { break; }
        }
    }
    assert_eq!(e.counter_total("leader_lagger_kalshi_first"), 1);
    let s = seq.borrow();
    assert_eq!(s[0], "Kalshi-order-leg1", "PM led with deep book -> Kalshi must go first: {:?}", *s);
}

/// r21 fix 3: PM price moves first (arb appears while the market is still in its post-miss cooldown), then Kalshi
/// only flickers SIZE (same price) on the first row after the cooldown, which starts the attempt. quote_since
/// (size-sensitive) would say Kalshi moved last -> PM first; price_since keeps PM as the leader -> Kalshi first.
#[test]
fn r21_leader_lagger_ignores_kalshi_size_flicker() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = "leader_lagger".into();
    v["leader_lagger_pm_depth_mult"] = 2.0.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh }))];
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let (mut fired_row, mut m_id) = (None, None);
    for (i, l) in lines.enumerate() {
        let mut cells: Vec<String> = split_csv(l).iter().map(|c| c.to_string()).collect();
        match i {
            // t0: no arb (PM 0.72 + K 0.30), both quotes start here
            0 => { cells[13] = "0.7200".into(); cells[15] = "1.0200".into(); }
            // t1: PM price drops to 0.60 (arb) during the market miss cooldown -> no attempt
            1 => {}
            // t2: Kalshi size flickers 500 -> 480 at the SAME price 0.30, cooldown over -> attempt
            _ => { cells[10] = "480".into(); }
        }
        let f: Vec<&str> = cells.iter().map(|c| c.as_str()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            m_id = Some(r.m);
            now.set(t); wall.set(tm::secs(t));
            let (rm, rt) = (r.m, r.t);
            e.on_row(r);
            // a prior PM miss put this market in cooldown until just after t1
            if i == 0 { e.miss_until.insert(rm, rt + tm::from_secs_f(0.35)); }
            if !log.borrow().is_empty() { fired_row = Some(i); break; }
        }
    }
    assert_eq!(fired_row, Some(2), "attempt must fire on the Kalshi size-flicker row {:?}", e.counters);
    let m = m_id.unwrap();
    let k_side = e.quote_since.keys().find(|k| k.0 == m && k.1 == Venue::Kalshi).copied().unwrap();
    let p_side = e.quote_since.keys().find(|k| k.0 == m && k.1 == Venue::Pm).copied().unwrap();
    // the size flicker reset quote_since (the r20 input) past PM's move, but not price_since
    assert!(e.quote_since[&k_side] > e.quote_since[&p_side], "precondition: r20 would route PM-first");
    assert!(e.price_since[&p_side] > e.price_since[&k_side]);
    assert_eq!(e.counter_total("leader_lagger_kalshi_first"), 1);
    assert_eq!(e.counter_total("leader_lagger_pm_first"), 0);
    assert_eq!(seq.borrow()[0], "Kalshi-order-leg1", "{:?}", *seq.borrow());
}

/// r21 fix 5: skip_throttle_busy keeps its aggregate and adds _maker / _taker / _kalshi attribution.
struct BusyOwned(Venue, Option<crate::engine::SlotOwner>);
impl VenueExec for BusyOwned {
    fn venue(&self) -> Venue { self.0 }
    fn mode(&self) -> ExecMode { ExecMode::Live }
    fn halted(&self) -> bool { false }
    fn halt(&mut self, _: &str) {}
    fn live_gate(&mut self) -> Result<(bool,String),String> { Ok((true,String::new())) }
    fn entry_wait_ms(&self) -> Option<f64> { Some(925.0) }
    fn entry_slot_owner(&self) -> Option<crate::engine::SlotOwner> { self.1 }
    fn order(&mut self, _: &OrderReq) -> Option<OrderRes> { panic!("dispatch into busy client") }
    fn bbo(&mut self,_:Option<&str>)->Result<Bbo,String>{unreachable!()}
    fn position(&mut self,_:Option<&str>)->Option<f64>{None}
    fn close_unhedged(&mut self,_:&str){}
    fn open_unhedged(&mut self,_:&str,_:f64){}
    fn record_pnl(&mut self,_:f64){}
    fn now_wall(&self)->f64{0.0}
}
fn r21_busy_case(dispatch: &str, client: Option<BusyOwned>, engine_busy_pm: bool) -> Engine {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    v["leg_dispatch"] = dispatch.into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let log = Rc::new(RefCell::new(vec![]));
    let seq = Rc::new(RefCell::new(vec![]));
    let unh = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(Fake { v: Venue::Kalshi, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh: unh.clone() })),
             Some(Box::new(Fake { v: Venue::Pm, log: log.clone(), seq: seq.clone(), pol: all(1.0), halted: false, wall: wall.clone(), split: true, unclear: false, pending: None, unh }))];
    if let Some(c) = client { let i = c.0.idx(); e.exs[i] = Some(Box::new(c)); }
    let txt = std::fs::read_to_string(format!("{}/tests/fixtures/leg_cap_hedged.csv", root)).unwrap();
    let mut lines = txt.lines();
    let h: Vec<&str> = lines.next().unwrap().trim_start_matches('\u{feff}').split(',').collect();
    let ix = Idx::from_header(&h).unwrap();
    let mut first = true;
    for (i, l) in lines.enumerate() {
        // leader_lagger: row 0 without arb so PM leads (Kalshi-first branch with its own busy check)
        let line = if dispatch == "leader_lagger" && i == 0 { l.replace("0.6000", "0.7200").replace("0.9000", "1.0200") } else { l.to_string() };
        let cells = split_csv(&line);
        let f: Vec<&str> = cells.iter().map(|c| c.as_ref()).collect();
        if let Some(r) = row_from_fields(&f, &ix, &mut e.strs) {
            let t = r.t + tm::from_secs_f(0.2);
            now.set(t); wall.set(tm::secs(t));
            if first && engine_busy_pm { e.last_order_t[Venue::Pm.idx()] = Some(r.t); }
            first = false;
            e.on_row(r);
            if !log.borrow().is_empty() || e.counter_total("skip_throttle_busy") > 0 { break; }
        }
    }
    assert!(log.borrow().is_empty(), "busy slot submitted {:?}", *log.borrow());
    assert_eq!(e.counter_total("skip_throttle_busy"), 1, "aggregate kept");
    e
}
#[test]
fn r21_split_busy_counters_attribute_maker_taker_kalshi() {
    use crate::engine::SlotOwner;
    let subs = |e: &Engine| ["skip_throttle_busy_maker", "skip_throttle_busy_taker", "skip_throttle_busy_kalshi"].map(|k| e.counter_total(k));
    for d in ["pm_sequential", "leader_lagger"] {
        assert_eq!(subs(&r21_busy_case(d, Some(BusyOwned(Venue::Pm, Some(SlotOwner::Maker))), false)), [1, 0, 0], "{d} maker");
        assert_eq!(subs(&r21_busy_case(d, Some(BusyOwned(Venue::Pm, Some(SlotOwner::Taker))), false)), [0, 1, 0], "{d} taker client");
        assert_eq!(subs(&r21_busy_case(d, None, true)), [0, 1, 0], "{d} taker engine throttle");
        assert_eq!(subs(&r21_busy_case(d, Some(BusyOwned(Venue::Kalshi, None)), false)), [0, 0, 1], "{d} kalshi");
    }
}
