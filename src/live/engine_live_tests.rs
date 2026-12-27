//! Engine on its LIVE code path (ExecMode::Live) with fake venue executors: checks the order-level rules the live
//! engine applies on the fixture streams (leg 1 FOK, hedges IOC at <= limit within the chase, unwind after a hedge
//! miss, live_max_row_age_s, leg-1 miss cooldown, $2 per leg, whole contracts, halted venue sends nothing).
use crate::config::FullCfg;
use crate::engine::{Action, Bbo, Engine, Event, ExecMode, OrderReq, OrderRes, Purpose, Tif, VenueExec};
use crate::fees::Venue;
use crate::streamcsv::{row_from_fields, split_csv, Idx};
use crate::tm::{self, Ts};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub struct Sent { pub venue: Venue, pub m: u32, pub stage: String, pub tif: Tif, pub act: Action, pub purpose: Purpose, pub price: f64, pub qty: f64, pub quote_t: Option<Ts>, pub filled: f64 }

type Policy = Rc<dyn Fn(&OrderReq) -> f64>; // filled fraction
struct FakeLive { v: Venue, log: Rc<RefCell<Vec<Sent>>>, pol: Policy, halted: bool, wall: Rc<Cell<f64>> }
impl VenueExec for FakeLive {
    fn venue(&self) -> Venue { self.v }
    fn mode(&self) -> ExecMode { ExecMode::Live }
    fn halted(&self) -> bool { self.halted }
    fn halt(&mut self, _why: &str) { self.halted = true; }
    fn live_gate(&mut self) -> Result<(bool, String), String> { Ok((true, String::new())) }
    fn order(&mut self, q: &OrderReq) -> Option<OrderRes> {
        if self.halted { return None; }
        let f = ((self.pol)(q) * q.qty + 1e-9).floor();
        self.log.borrow_mut().push(Sent { venue: self.v, m: q.m, stage: q.stage.to_string(), tif: q.tif, act: q.action, purpose: q.purpose, price: q.price, qty: q.qty, quote_t: q.quote_t, filled: f });
        Some(OrderRes { status: if f > 0.0 { "filled".into() } else { "no_fill".into() }, filled_qty: f, avg_price: if f > 0.0 { Some(q.price) } else { None },
            fee_charged: 0.0, cost_usd: Some(f * q.price), order_id: Some(format!("o{}", self.log.borrow().len())), idem_key: String::new(), ..Default::default() })
    }
    fn bbo(&mut self, _m: Option<&str>) -> Result<Bbo, String> { Ok(Bbo { bid: Some(0.25), ask: Some(0.35), ts: Some(self.wall.get()) }) }
    fn position(&mut self, _m: Option<&str>) -> Option<f64> { None }
    fn close_unhedged(&mut self, _k: &str) {}
    fn open_unhedged(&mut self, _k: &str, _u: f64) {}
    fn record_pnl(&mut self, _u: f64) {}
    fn now_wall(&self) -> f64 { self.wall.get() }
}

pub struct Run { pub sent: Vec<Sent>, pub trades: Vec<crate::engine::Rec>, pub counters: std::collections::BTreeMap<String, u64> }

/// age_s: how old each row is when the engine sees it (wall clock - row time)
pub fn run(fixture: &str, k_pol: Policy, p_pol: Policy, age_s: f64, halt_pm: bool) -> Run {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (k, x) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false)] { v[k] = x.into(); }
    v["mode"] = "live".into();
    let cfg = FullCfg::from_json(&v.to_string()).unwrap();
    let mut e = Engine::new(cfg.engine.clone());
    let now: Rc<Cell<Ts>> = Rc::new(Cell::new(0));
    let wall = Rc::new(Cell::new(0.0));
    { let n = now.clone(); e.wall_now = Box::new(move || n.get()); }
    let log = Rc::new(RefCell::new(vec![]));
    e.exs = [Some(Box::new(FakeLive { v: Venue::Kalshi, log: log.clone(), pol: k_pol, halted: false, wall: wall.clone() })),
             Some(Box::new(FakeLive { v: Venue::Pm, log: log.clone(), pol: p_pol, halted: halt_pm, wall: wall.clone() }))];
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
            let t = r.t + tm::from_secs_f(age_s);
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
    let sent = log.borrow().clone();
    Run { sent, trades, counters }
}

fn all(f: f64) -> Policy { Rc::new(move |_q: &OrderReq| f) }
const FIX: [&str; 8] = ["leg_cap_hedged", "thin_book", "edge_under_1pct", "entry_cutoff", "leg1_miss_cooldown", "hedge_miss_unwind", "open_cap_3", "two_markets"];

#[test]
fn live_path_tif_caps_and_whole_contracts() {
    let mut legs = 0;
    for fx in FIX {
        let r = run(fx, all(1.0), all(1.0), 0.2, false);
        for s in &r.sent {
            assert_eq!(s.qty.fract(), 0.0, "{}: whole contracts", fx);
            match s.purpose {
                Purpose::Entry => { legs += 1; assert_eq!(s.tif, Tif::Fok, "{}: leg 1 must be FOK", fx); assert!(s.qty * s.price <= 2.0 + 1e-9, "{}: leg 1 over $2", fx); }
                Purpose::Hedge => { assert_eq!(s.tif, Tif::Ioc, "{}: hedge must be IOC", fx); assert!(s.qty * s.price <= 2.0 + 1e-9, "{}: hedge over $2", fx); }
                Purpose::Unwind => assert_eq!(s.tif, Tif::Ioc),
            }
        }
        for t in &r.trades { let f = |k: &str| t.get(k).and_then(|v| v.f()).unwrap_or(0.0); assert!(f("unwind_pnl") >= -1.0 - 1e-9, "{}", fx); }
    }
    assert!(legs > 0, "the fixtures must produce live entries");
}

#[test]
fn live_hedge_miss_chases_at_limit_for_8s_then_unwinds() {
    let r = run("hedge_miss_unwind", all(1.0), all(0.0), 0.2, false);
    let leg1: Vec<&Sent> = r.sent.iter().filter(|s| s.purpose == Purpose::Entry && s.filled > 0.0).collect();
    assert!(!leg1.is_empty());
    let hedges: Vec<&Sent> = r.sent.iter().filter(|s| s.purpose == Purpose::Hedge).collect();
    assert!(!hedges.is_empty(), "a hedge must be tried");
    let t1 = leg1[0].quote_t.unwrap();
    let lim = r.trades.iter().find_map(|t| t.get("leg2_limit").and_then(|v| v.f())).unwrap();
    for h in &hedges {
        assert!(h.price <= lim + 1e-9, "hedge {} above the limit {}", h.price, lim);
        if let Some(q) = h.quote_t { assert!(tm::secs(q - t1) <= 8.0 + 1e-6, "hedge sent {:.2}s after leg 1 (chase is 8 s)", tm::secs(q - t1)); }
    }
    let unw: Vec<&Sent> = r.sent.iter().filter(|s| s.purpose == Purpose::Unwind).collect();
    assert!(!unw.is_empty() && unw.iter().all(|s| s.act == Action::Sell), "hedge miss must unwind leg 1 with a sell");
    let oc: Vec<String> = r.trades.iter().map(|t| t.get("outcome").map(|v| v.csv()).unwrap_or_default()).collect();
    assert!(oc.iter().any(|o| o == "unwound"), "{:?}", oc);
}

#[test]
fn live_rows_older_than_3s_never_trade() {
    for fx in FIX {
        let r = run(fx, all(1.0), all(1.0), 3.5, false);
        assert!(r.sent.is_empty(), "{}: sent orders on rows 3.5 s old", fx);
    }
    let r = run("leg_cap_hedged", all(1.0), all(1.0), 3.5, false);
    assert!(r.counters.get("skip_live_row_old").copied().unwrap_or(0) > 0);
}

#[test]
fn live_leg1_miss_cooldown_5s_per_market() {
    let r = run("leg1_miss_cooldown", all(0.0), all(1.0), 0.2, false);
    let mut by_m: std::collections::HashMap<u32, Vec<Ts>> = Default::default();
    for s in r.sent.iter().filter(|s| s.purpose == Purpose::Entry) { by_m.entry(s.m).or_default().push(s.quote_t.unwrap()); }
    assert!(by_m.values().any(|v| v.len() >= 2), "fixture should retry after the cooldown");
    for v in by_m.values() { for w in v.windows(2) { assert!(tm::secs(w[1] - w[0]) >= 5.0 - 1e-6, "leg 1 retried {:.2}s after a miss", tm::secs(w[1] - w[0])); } }
}

#[test]
fn live_open_cap_3_per_market() {
    // leg 1 fills, hedges never fill: attempts stay open through the chase, so the cap is what limits new entries
    let r = run("open_cap_3", all(1.0), all(0.0), 0.2, false);
    let mut by_m: std::collections::HashMap<u32, Vec<Ts>> = Default::default();
    for s in r.sent.iter().filter(|s| s.purpose == Purpose::Entry) { by_m.entry(s.m).or_default().push(s.quote_t.unwrap()); }
    assert!(!by_m.is_empty());
    let max_conc = r.sent.iter().filter(|s| s.purpose == Purpose::Entry).count();
    assert!(max_conc > 0);
    // no 4 entries on one market inside one 8 s chase window
    for v in by_m.values() { for w in v.windows(4) { assert!(tm::secs(w[3] - w[0]) > 8.0, "4 open attempts on one market"); } }
}

#[test]
fn live_halted_venue_blocks_all_entries() {
    let r = run("leg_cap_hedged", all(1.0), all(1.0), 0.2, true);
    assert!(r.sent.is_empty());
    assert!(r.counters.get("skip_pm_halted").copied().unwrap_or(0) > 0);
}
