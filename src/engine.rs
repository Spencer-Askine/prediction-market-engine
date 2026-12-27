//! Decision engine. Paper mode is a line-by-line port of sim.Engine (pt129 staged); dry/live follow
//! executor.ExecEngine (immediate timing, hedge at the break-even limit, live_exit unwinds, full exit on sublots).
//! Clock = row time (naive ET micros) so replay and live behave the same.
use crate::bookidx::BookIndex;
use crate::config::EngineCfg;
use crate::fees::{self, cash_needed, pair_edge, Regime, Venue};
use crate::pyfmt::{pystr, round};
use crate::row::{Interner, Row};
use crate::tm::{self, Ts, MS, SEC};
use rustc_hash::{FxHashMap, FxHashSet};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub enum Val { S(String), F(f64), I(i64), B(bool) }
impl Val {
    pub fn csv(&self) -> String {
        match self { Val::S(s) => s.clone(), Val::F(x) => pystr(*x), Val::I(i) => i.to_string(), Val::B(b) => if *b { "True".into() } else { "False".into() } }
    }
    pub fn f(&self) -> Option<f64> { match self { Val::F(x) => Some(*x), Val::I(i) => Some(*i as f64), Val::S(s) => s.parse().ok(), _ => None } }
    pub fn json(&self) -> serde_json::Value {
        match self { Val::S(s) => s.clone().into(), Val::F(x) => serde_json::Number::from_f64(*x).map(serde_json::Value::Number).unwrap_or(serde_json::Value::Null), Val::I(i) => (*i).into(), Val::B(b) => (*b).into() }
    }
}
/// num -> Val, int-valued -> I (Python keeps ints for whole-contract quantities)
fn qv(x: f64, int_like: bool) -> Val { if int_like && x.fract() == 0.0 { Val::I(x as i64) } else { Val::F(x) } }

#[derive(Clone, Debug, Default)]
pub struct Rec { pub fields: Vec<(&'static str, Val)> }
impl Rec {
    pub fn set(&mut self, k: &'static str, v: Val) { if let Some(x) = self.fields.iter_mut().find(|x| x.0 == k) { x.1 = v } else { self.fields.push((k, v)) } }
    pub fn get(&self, k: &str) -> Option<&Val> { self.fields.iter().find(|x| x.0 == k).map(|x| &x.1) }
    pub fn to_json(&self) -> serde_json::Value { let mut m = serde_json::Map::new(); for (k, v) in &self.fields { m.insert(k.to_string(), v.json()); } serde_json::Value::Object(m) }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Stage { Leg1, Leg2, Unwind, Done }

#[derive(Clone, Debug)]
pub struct ALeg { pub venue: Venue, pub side: u32, pub px: f64, pub size: f64, pub size_int: bool }

#[derive(Clone, Debug, Default)]
pub struct Unwind { pub qty: f64, pub px: Option<f64>, pub src: String, pub loss: f64, pub pnl: f64, pub fee_cash: f64, pub est_rebate: f64, pub confirmed_rebate: f64, pub projected_loss: f64 }

#[derive(Clone, Debug)]
pub struct Attempt {
    pub id: String, pub m: u32, pub event: u32, pub settle: Ts, pub t0: Ts, pub regime: Regime, pub bucket: &'static str,
    pub edge_seen: f64, pub cost_seen: f64, pub l1: ALeg, pub l2: ALeg, pub qty: f64, pub stage: Stage, pub due: Ts,
    pub fill1_t: Option<Ts>, pub fill1_px: Option<f64>, pub q1: f64, pub fills2: Vec<(f64, f64, Ts)>, pub attempts2: u32,
    pub chase_end: Option<Ts>, pub limit2: Option<f64>, pub limit1: Option<f64>, pub ids_k: Option<u32>, pub ids_pm: Option<u32>,
    pub unwind: Option<Unwind>, pub naked: f64, pub paid_up: bool, pub orders: Vec<String>, pub fee_charged: [f64; 2], pub entry_fee_charged: [f64; 2],
    pub hedge_sellback_qty: Option<f64>,
}
impl Attempt { pub fn hedged_qty(&self) -> f64 { self.fills2.iter().map(|f| f.0).fold(0.0, |x, y| x + y) } }

#[derive(Clone, Debug)]
pub struct PLeg { pub venue: Venue, pub side: u32, pub px: f64, pub per_cost: f64 }
#[derive(Clone, Debug)]
pub struct Position {
    pub trade_id: String, pub trade_date: String, pub m: u32, pub event: u32, pub settle: Ts, pub bucket: &'static str, pub regime: Regime,
    pub hedged_qty: f64, pub naked_qty: f64, pub leg1: PLeg, pub leg2_venue: Venue, pub leg2_side: u32, pub leg2_avg_px: Option<f64>,
    pub leg2_cost: f64, pub expected_pnl_hedged: f64,
}

#[derive(Clone, Debug, Default)]
pub struct Daily { pub realized: f64, pub halted: bool, pub hedged_settled: f64, pub would_halt_gross: Option<(String, String, f64)>, pub halted_at: Option<(String, String)> }

#[derive(Clone, Debug)]
pub enum Event { Trade(Rec), Settle(Rec), Halt(String), WouldHaltGross(String), Order(Rec) }

/// Kalshi view at decision time (kfeed.view / Engine.kview).
#[derive(Clone, Debug)]
pub struct KView { pub ok: bool, pub why: &'static str, pub px: Option<f64>, pub size: f64, pub age_ms: Option<f64>, pub lag_ms: Option<f64> }
pub enum KSrc { NoSource, View(Option<KView>) }

pub fn kfeed_reject(v: &Option<KView>, c: &EngineCfg) -> Option<&'static str> {
    let v = match v { None => return Some("skip_kfeed_no_quote"), Some(v) => v };
    if !v.ok { return Some(if v.why.contains("disconnected") || v.why.contains("silent") { "skip_kfeed_unhealthy" } else { "skip_kfeed_no_quote" }); }
    match v.lag_ms { None => return Some("skip_kfeed_lag"), Some(l) if l > c.kfeed_max_lag_ms => return Some("skip_kfeed_lag"), _ => {} }
    match v.age_ms { None => return Some("skip_kfeed_stale"), Some(a) if a > c.kfeed_max_age_ms => return Some("skip_kfeed_stale"), _ => {} }
    if v.px.is_none() || v.size == 0.0 { return Some("skip_kfeed_no_quote"); }
    None
}

// ---------------------------------------------------------------- executors (dry / live legs)
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ExecMode { Dry, Live }
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Tif { Fok, Ioc }
impl Tif { pub fn as_str(&self) -> &'static str { match self { Tif::Fok => "fill_or_kill", Tif::Ioc => "immediate_or_cancel" } } }
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Action { Buy, Sell }
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Purpose { Entry, Hedge, Unwind }

/// r21: owner of the last PM US 1/s entry slot (for skip_throttle_busy attribution).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotOwner { Taker, Maker }
#[derive(Clone, Debug)]
pub struct Bbo { pub bid: Option<f64>, pub ask: Option<f64>, pub ts: Option<f64> }

#[derive(Clone, Debug)]
pub struct OrderReq<'a> {
    pub attempt_id: &'a str, pub m: u32, pub market: Option<&'a str>, pub stage: &'static str, pub side: &'a str, pub yes: Option<bool>,
    pub price: f64, pub qty: f64, pub tif: Tif, pub action: Action, pub purpose: Purpose, pub quote_t: Option<Ts>,
    pub entry_price: Option<f64>, pub bbo: Option<Bbo>,
}
#[derive(Clone, Debug, Default)]
pub struct OrderRes {
    pub status: String, pub filled_qty: f64, pub avg_price: Option<f64>, pub fee_charged: f64,
    pub fee_net_expected: Option<f64>, pub rebate_rate: Option<f64>,
    pub cost_usd: Option<f64>, pub order_id: Option<String>, pub idem_key: String,
    pub send_us: u64, pub rtt_ms: f64,
}

/// Typed order execution outcome distinguishing definite local refusal from an ambiguous/halting venue error
/// (e.g., HTTP 5xx or timeout where an order may have filled on the exchange).
#[derive(Clone, Debug)]
pub enum ExecOutcome {
    Filled(OrderRes),
    LocalRefused,
    AmbiguousHalted,
}

/// leg_dispatch concurrent: order_begin() either finished on the spot (refused / dry: no bytes left) or wrote the
/// order and order_finish() reads its reply.
pub enum Begin { Done(Option<OrderRes>), Pending }

/// One venue's order client as the engine sees it (executor.VenueExecutor + its client).
pub trait VenueExec {
    fn venue(&self) -> Venue;
    fn mode(&self) -> ExecMode;
    fn halted(&self) -> bool;
    fn halt(&mut self, why: &str);
    /// local checks only: arm file, kill file, date guard, maintenance, journal
    fn live_gate(&mut self) -> Result<(bool, String), String>;
    /// seconds an entry would wait for the 1/s slot, in ms (None = not tracked)
    fn entry_wait_ms(&self) -> Option<f64> { None }
    /// r21: who took the venue's last shared entry slot (PM US: Taker entry vs Maker post). None = not tracked.
    fn entry_slot_owner(&self) -> Option<SlotOwner> { None }
    fn entry_slots_exhausted(&self) -> bool { false }
    fn max_queue_wait_ms(&self) -> Option<f64> { None }
    fn theta(&self) -> f64 { fees::PM_API_THETA }
    /// Some(result) or None when refused / halted (never retried)
    fn order(&mut self, req: &OrderReq) -> Option<OrderRes>;
    fn order_typed(&mut self, req: &OrderReq) -> ExecOutcome {
        match self.order(req) {
            Some(res) => ExecOutcome::Filled(res),
            None => if self.halted() { ExecOutcome::AmbiguousHalted } else { ExecOutcome::LocalRefused },
        }
    }
    fn bbo(&mut self, market: Option<&str>) -> Result<Bbo, String>;
    fn position(&mut self, market: Option<&str>) -> Option<f64>;
    fn close_unhedged(&mut self, key: &str);
    fn open_unhedged(&mut self, key: &str, usd: f64);
    fn record_pnl(&mut self, usd: f64);
    fn now_wall(&self) -> f64;
    /// executor.watch(): local state only (unhedged age, kill file) -> halt new entries
    fn watch(&mut self) {}
    /// pt129: one-time reads for a newly seen market (Kalshi, presend_cache_keep)
    fn prewarm(&mut self, _market: &str) {}
    /// leg_dispatch concurrent: None = this client cannot split send/receive (the engine stays sequential)
    fn can_begin(&self) -> bool { false }
    fn order_begin(&mut self, _req: &OrderReq) -> Option<Begin> { None }
    fn order_finish(&mut self, _req: &OrderReq) -> Option<OrderRes> { None }
    /// pm_prewarm: true once this venue has cached metadata + balance for `market` (never blocks on hot-path REST)
    fn is_warmed(&self, _market: &str) -> bool { true }
    /// pm_prewarm: adopt market metadata / balance read by the prewarm worker (PM US live client only)
    fn pm_cache_put(&mut self, _metas: &[(String, serde_json::Value)], _bal: Option<f64>, _keep: bool) {}
    /// k_prewarm: adopt market metadata / balances / exchange status read by the Kalshi prewarm worker
    fn warm_conn(&mut self) {}
    fn k_cache_put(&mut self, _metas: &[(String, serde_json::Value)], _bals: &[(i64, f64)], _exch: Option<serde_json::Value>) {}
    /// Atomically consume one persisted daily entry order slot (shares orders_today between taker and maker).
    fn reserve_maker(&mut self, _key: &str, _intent: serde_json::Value) -> bool { false }
    fn update_maker(&mut self, _key: &str, _oid: Option<&str>, _done: bool) -> bool { false }
    /// Move the maker reservation fsync off the event loop (the post worker syncs before the wire POST).
    fn set_maker_defer_fsync(&mut self, _on: bool) {}
    fn maker_journal_sync_path(&self) -> Option<std::path::PathBuf> { None }
    fn latch_journal_fault(&mut self, _why: &str) {}
    /// Combined open unhedged USD across this venue and linked peers.
    fn combined_unhedged_usd(&self) -> f64 { 0.0 }
    /// Combined realized daily losses USD across this venue and linked peers.
    fn daily_losses_usd(&self) -> f64 { 0.0 }
    /// Cached available buying power USD (less reserved & bp_buffer_usd) for `market`, if balance checks are enabled.
    fn avail_bp_usd(&self, _market: Option<&str>) -> Option<f64> { None }
    /// Credit/debit a venue's signed local position cache for fills arriving outside VenueExec::order (e.g. maker WS fills).
    fn record_external_fill(&mut self, _market: &str, _yes: bool, _action: Action, _qty: f64, _price: f64) {}
    /// Configured hard caps for cross-path (taker + maker) pre-checks.
    fn unhedged_cap_usd(&self) -> f64 { 10.0 }
    fn daily_loss_limit_usd(&self) -> f64 { 5.0 }
    fn unwind_cap_usd(&self) -> f64 { 1.0 }
    fn collar_ticks(&self) -> u32 { 3 }
    fn entry_wait_s(&self) -> f64 { 0.0 }
}

pub fn yes_no_of(side: &str) -> Option<bool> {
    if side.starts_with("Yes ") { Some(true) } else if side.starts_with("No ") { Some(false) } else { None }
}
pub fn exit_lot(v: Venue) -> f64 { if v == Venue::Pm { 0.01 } else { 1.0 } }
pub fn tick_for(v: Venue) -> f64 { if v == Venue::Kalshi { 0.01 } else { 0.001 } }

/// Worst-case fee used inside the hard $2.00 per-leg cap (matches risk::caps()).
pub fn max_fee_for_cap(v: Venue, qty: f64, p: f64) -> f64 {
    match v {
        Venue::Kalshi => fees::kalshi_max_fee(qty, p),
        Venue::Pm => fees::pm_max_fee(qty, p, fees::PM_API_THETA),
        Venue::Other => 0.0,
    }
}

/// Given remaining hedge qty, break-even limit, minimum fillable ask (`min_px`), cumulative prior leg-2 fee-inclusive spend,
/// and the per-leg cap, returns the largest whole-cent `(qty, limit_px)` that strictly fits within `cap` (including worst-case fee).
/// Fixes the favorable-fill bug where a lower leg-1 fill price lifts break-even above the cap and aborts the hedge,
/// while reducing `qty` rather than clamping `limit_px` below the reachable market price `min_px`.
pub fn clamp_hedge_for_cap(v: Venue, qty: f64, break_even_lim: f64, min_px: f64, already_cost: f64, cap: f64) -> Option<(f64, f64)> {
    let rem_cap = (cap - already_cost).max(0.0);
    if rem_cap <= 0.0 { return None; }
    let mut q = qty.floor();
    let max_px = round((break_even_lim * 100.0 + 1e-9).floor() / 100.0, 2);
    let floor_px = round(min_px.max(0.01), 2);
    if max_px < 0.01 { return None; }
    while q >= 1.0 {
        if max_px < floor_px - 1e-9 { return None; }
        let mut px = max_px;
        while px >= floor_px - 1e-9 {
            let notional = q * px;
            let cost = notional + max_fee_for_cap(v, q, px);
            if notional <= rem_cap + 1e-9 && cost <= rem_cap + 1e-9 {
                return Some((q, round(px, 2)));
            }
            px = round(px - 0.01, 2);
        }
        q -= 1.0;
    }
    None
}

// ---------------------------------------------------------------- engine
pub struct Engine {
    pub cfg: EngineCfg,
    pub strs: Interner,
    pub book: Option<BookIndex>,
    pub kview_live: Option<Box<dyn FnMut(&Interner, Option<u32>, bool) -> Option<KView>>>,
    /// pm_max_quote_age_ms / pm_entry_gate: age (ms since the last PM US book message) of a slug's top of book; None = no book
    pub pview_live: Option<Box<dyn FnMut(&Interner, Option<u32>) -> Option<f64>>>,
    /// live_exit unwinds: live WS BBO (avoids blocking REST Orderbook GET when fresh)
    pub bbo_live: Option<Box<dyn FnMut(&Interner, Venue, Option<u32>) -> Option<Bbo>>>,
    /// optional per-step timing callback for leg1_concurrent
    pub timing_log: Option<Box<dyn FnMut(String)>>,
    pub exs: [Option<Box<dyn VenueExec>>; 2],
    pub wall_now: Box<dyn Fn() -> Ts>,
    pub clock: Option<Ts>,
    pub last_row: FxHashMap<u32, Row>,
    pub quotes: FxHashMap<(u32, Venue, u32), (f64, f64, Ts)>,
    pub quote_since: FxHashMap<(u32, Venue, u32), Ts>,
    /// r21: time of the last PRICE change per (match, venue, side). Size-only updates (Kalshi flickers size every
    /// ~1 ms) do not reset it; leader_lagger reads this so a PM-led move is not masked by Kalshi size churn.
    pub price_since: FxHashMap<(u32, Venue, u32), Ts>,
    pub in_episode: FxHashMap<u32, bool>,
    pub miss_until: FxHashMap<u32, Ts>,
    pub miss_counted: FxHashSet<u32>,
    pub attempts: Vec<(u32, Attempt)>,
    pub last_order_t: [Option<Ts>; 3],
    pub counters: BTreeMap<String, BTreeMap<&'static str, u64>>,
    pub bp: [f64; 3],
    pub positions: Vec<Position>,
    pub daily: BTreeMap<String, Daily>,
    pub seq: u64,
    pub match_meta: FxHashMap<u32, (u32, Option<u32>, Option<u32>, Option<String>)>,
    pub events: Vec<Event>,
    side_info: FxHashMap<u32, (Option<bool>, Option<u32>)>,
    va_re: regex::Regex, college_re: regex::Regex,
    va_skip: std::cell::RefCell<FxHashMap<(u32, u32), bool>>,
    venues_sorted: Vec<String>,
    chase_cursor: usize,
}

impl Engine {
    pub fn new(cfg: EngineCfg) -> Engine {
        let mut cfg = cfg;
        if cfg.mode != "paper" { cfg.daily_loss_basis = "gross".into(); }
        let bp = [cfg.bp_kalshi, cfg.bp_pm, 0.0];
        let venues_sorted = { let mut v = cfg.venues.clone(); v.sort(); v.dedup(); v };
        let mut e = Engine {
            cfg, strs: Interner::default(), book: None, kview_live: None, pview_live: None, bbo_live: None, timing_log: None, exs: [None, None],
            wall_now: Box::new(|| 0), clock: None, last_row: FxHashMap::default(), quotes: FxHashMap::default(),
            quote_since: FxHashMap::default(), price_since: FxHashMap::default(), in_episode: FxHashMap::default(), miss_until: FxHashMap::default(),
            miss_counted: FxHashSet::default(), attempts: Vec::new(), last_order_t: [None; 3], counters: BTreeMap::new(),
            bp, positions: Vec::new(), daily: BTreeMap::new(), seq: 0, match_meta: FxHashMap::default(), events: Vec::new(),
            side_info: FxHashMap::default(), va_skip: Default::default(), venues_sorted: Vec::new(), chase_cursor: 0,
            va_re: regex::Regex::new(r"(?i)virginia|\bvcu\b|\buva\b|james madison|\bjmu\b|old dominion|\bodu\b|george mason|radford|\bvmi\b|william (&|and) mary|longwood|norfolk st|hampton|liberty|richmond").unwrap(),
            college_re: regex::Regex::new(r"(?i)ncaa|college|cbb|cfb").unwrap(),
        };
        e.venues_sorted = venues_sorted;
        e
    }

    fn sinfo(&mut self, side: u32) -> (Option<bool>, Option<u32>) {
        if let Some(x) = self.side_info.get(&side) { return *x; }
        let s = self.strs.s(side).to_string();
        let yn = yes_no_of(&s);
        let opp = if let Some(r) = s.strip_prefix("Yes ") { Some(format!("No {}", r)) } else if let Some(r) = s.strip_prefix("No ") { Some(format!("Yes {}", r)) } else { None };
        let oid = opp.map(|o| self.strs.id(&o));
        self.side_info.insert(side, (yn, oid));
        (yn, oid)
    }

    pub fn bump_d(&mut self, key: &'static str, d: Option<String>) {
        let d = d.unwrap_or_else(|| self.clock.map(tm::date_str).unwrap_or_else(|| "na".into()));
        *self.counters.entry(d).or_default().entry(key).or_insert(0) += 1;
    }
    pub fn bump(&mut self, key: &'static str) { self.bump_d(key, None) }
    pub fn counter_total(&self, key: &str) -> u64 { self.counters.values().map(|m| m.get(key).copied().unwrap_or(0)).sum() }
    fn day(&mut self, d: &str) -> &mut Daily { self.daily.entry(d.to_string()).or_default() }
    fn ex_mode(&self, v: Venue) -> Option<ExecMode> { if v == Venue::Other { None } else { self.exs[v.idx()].as_ref().map(|e| e.mode()) } }
    /// executor.watch() for every live venue (call each loop)
    pub fn watch_all(&mut self) { for e in self.exs.iter_mut().flatten() { if e.mode() == ExecMode::Live { e.watch(); } } }
    /// Keep idle HTTPS order sockets warm when no attempt is in flight (O(1) timestamp check unless idle_s expired).
    pub fn warm_idle_conns(&mut self) {
        if !self.attempts.is_empty() { return; }
        for e in self.exs.iter_mut().flatten() { if e.mode() == ExecMode::Live { e.warm_conn(); } }
    }
    pub fn live_any(&self) -> bool { self.exs.iter().flatten().any(|e| e.mode() == ExecMode::Live) }
    pub fn live_immediate(&self) -> bool {
        self.cfg.live_timing == "immediate" && self.exs.iter().any(|e| e.is_some()) && self.exs.iter().flatten().all(|e| e.mode() == ExecMode::Live)
    }
    fn all_live(&self) -> bool { self.exs.iter().flatten().all(|e| e.mode() == ExecMode::Live) }

    // ---------------- main entry
    pub fn on_row(&mut self, r: Row) {
        if self.clock.map_or(true, |c| r.t > c) { self.clock = Some(r.t); }
        let m = r.m;
        let need_meta = match self.match_meta.get(&m) { None => true, Some(mm) => (r.ids_kalshi.is_some() || r.ids_pm.is_some()) && mm.1.is_none() && mm.2.is_none() };
        if need_meta { self.match_meta.insert(m, (r.event, r.ids_kalshi, r.ids_pm, r.start.map(tm::fmt_s))); }
        for (v, s, p, z) in [(r.a.venue, r.a.side, r.a.px, r.a.size), (r.b.venue, r.b.side, r.b.px, r.b.size)] {
            if let Some(p) = p {
                let z = z.unwrap_or(0.0);
                let k = (m, v, s);
                let (changed, px_changed) = match self.quotes.get(&k) { None => (true, true), Some(o) => (o.0 != p || o.1 != z, o.0 != p) };
                if changed { self.quote_since.insert(k, r.t); }
                if px_changed { self.price_since.insert(k, r.t); }
                self.quotes.insert(k, (p, z, r.t));
            }
        }
        // pt129 prewarm: disabled on hot path when background k-prewarm worker is active (kalshi_inline_prewarm=false)
        if self.cfg.kalshi_inline_prewarm {
            if let Some(tk) = r.ids_kalshi.or_else(|| self.match_meta.get(&m).and_then(|x| x.1)) {
                if let Some(e) = self.exs[0].as_mut() { if e.mode() == ExecMode::Live { let t = self.strs.s(tk).to_string(); e.prewarm(&t); } }
            }
        }
        self.last_row.insert(m, r.clone());
        self.advance(Some(&r));
        let q = self.qualifies(&r);
        match q {
            None => { self.in_episode.insert(m, false); }
            Some(q) => {
                if !self.in_episode.get(&m).copied().unwrap_or(false) && !self.attempts.iter().any(|x| x.0 == m) {
                    self.in_episode.insert(m, true);
                    self.start_attempt_x(&r, q);
                }
            }
        }
        self.settle_due();
    }

    pub fn tick(&mut self, now: Ts) {
        match self.clock { None => return, Some(c) if now <= c => return, _ => {} }
        self.clock = Some(now);
        self.advance(None);
        self.settle_due();
    }

    pub fn regime(&self, t: Ts) -> Regime { fees::regime_for(t) }

    pub fn qualifies(&self, r: &Row) -> Option<(f64, f64)> {
        let c = &self.cfg;
        let cat = self.strs.s(r.category);
        if !c.categories.iter().any(|x| x == cat) { return None; }
        if r.a.venue == r.b.venue { return None; }
        let (sa, sb) = (r.a.venue.as_str(), r.b.venue.as_str());
        if r.a.venue == Venue::Other || r.b.venue == Venue::Other { return None; }
        let (h0, h1) = if sa <= sb { (sa, sb) } else { (sb, sa) };
        if self.venues_sorted.len() != 2 || self.venues_sorted[0] != h0 || self.venues_sorted[1] != h1 { return None; }
        let (pa, pb, za, zb) = (r.a.px?, r.b.px?, r.a.size?, r.b.size?);
        let _ = (za, zb);
        r.start?;
        if !(0.0 < pa && pa < 1.0 && 0.0 < pb && pb < 1.0) { return None; }
        let ev = self.strs.s(r.event);
        let skip = *self.va_skip.borrow_mut().entry((r.category, r.event)).or_insert_with(|| self.college_re.is_match(&format!("{} {}", cat, ev)) && self.va_re.is_match(ev));
        if skip { return None; }
        let (edge, cost) = pair_edge(r.a.venue, pa, r.b.venue, pb, self.regime(r.t));
        if edge < c.min_edge { return None; }
        Some((edge, cost))
    }

    fn open_kalshi(&self, t: Ts) -> usize {
        let buf = tm::from_secs_f(self.cfg.settle_buf_min("kalshi") * 60.0);
        let n = self.positions.iter().filter(|p| (p.leg1.venue == Venue::Kalshi || p.leg2_venue == Venue::Kalshi) && p.settle + buf > t).count();
        n + self.attempts.iter().filter(|(_, a)| a.l1.venue == Venue::Kalshi || a.l2.venue == Venue::Kalshi).count()
    }

    fn kview(&mut self, r: &Row, side: u32) -> KSrc {
        if let Some(f) = self.kview_live.as_mut() {
            let yes = yes_no_of(self.strs.s(side)).unwrap_or(true);
            let tk = r.ids_kalshi.or_else(|| self.match_meta.get(&r.m).and_then(|x| x.1));
            if tk.is_none() { return KSrc::View(None); }
            return KSrc::View(f(&self.strs, tk, yes));
        }
        let book = match &self.book { Some(b) if b.keep_venue && !b.vseries.is_empty() => b, _ => return KSrc::NoSource };
        let (ev, ik, ip, st) = self.match_meta.get(&r.m).cloned().unwrap_or((r.event, r.ids_kalshi, r.ids_pm, None));
        let mk = book.resolve(&self.strs, r.m, Venue::Kalshi, side, ev, ik, ip, st.as_deref());
        let mk = match mk { Some(x) => x, None => return KSrc::View(None) };
        let tf = r.t - tm::from_ms_f(self.cfg.kfeed_model_feed_ms);
        let q = book.kalshi_at_venue(mk, self.strs.s(side).starts_with("No "), tf);
        let conn = book.kalshi_conn(r.t);
        match (q, conn) {
            (Some(q), Some(conn)) => KSrc::View(Some(KView { ok: true, why: "", px: Some(q.0), size: q.1, age_ms: Some(conn.0 * 1000.0), lag_ms: Some(conn.1 * 1000.0) })),
            _ => KSrc::View(None),
        }
    }

    /// ExecEngine.start_attempt (live/dry pre-checks) then sim.Engine.start_attempt.
    fn start_attempt_x(&mut self, r: &Row, q: (f64, f64)) {
        // pm_prewarm gate: never enter a live PM market before its metadata + balance are cached off-path
        if self.cfg.pm_prewarm && (r.a.venue == Venue::Pm || r.b.venue == Venue::Pm) {
            if let Some(e) = self.exs[1].as_ref() {
                if e.mode() == ExecMode::Live {
                    if let Some(ip) = r.ids_pm.or_else(|| self.match_meta.get(&r.m).and_then(|x| x.2)) {
                        if !e.is_warmed(self.strs.s(ip)) { self.bump("skip_pm_not_warmed"); return; }
                    }
                }
            }
        }
        // pm_entry_gate / pm_max_quote_age_ms: skip when the PM US top of book is older than the limit
        let max_pm_age = if self.cfg.pm_entry_gate { Some(self.cfg.pm_entry_max_age_ms) } else { self.cfg.pm_max_quote_age_ms };
        if let Some(mx) = max_pm_age {
            if (r.a.venue == Venue::Pm || r.b.venue == Venue::Pm) && self.pview_live.is_some() {
                let ip = r.ids_pm.or_else(|| self.match_meta.get(&r.m).and_then(|x| x.2));
                let age = { let f = self.pview_live.as_mut().unwrap(); f(&self.strs, ip) };
                if !matches!(age, Some(a) if a <= mx) { self.bump("skip_pm_quote_stale"); return; }
            }
        }
        if self.exs.iter().any(|e| e.is_some()) {
            if self.live_any() {
                let age = tm::secs((self.wall_now)() - r.t);
                if age > self.cfg.live_max_row_age_s { self.bump("skip_live_row_old"); return; }
            }
            if self.exs.iter().flatten().any(|e| e.halted()) {
                let pmh = self.exs[1].as_ref().map_or(false, |e| e.halted());
                self.bump(if pmh { "skip_pm_halted" } else { "skip_kalshi_halted" });
                return;
            }
            if !self.gates_open() { return; }
            if let Some(e) = self.exs[0].as_ref() {
                if e.mode() == ExecMode::Live {
                    if let (Some(w), Some(mx)) = (e.entry_wait_ms(), e.max_queue_wait_ms()) {
                        if w > mx { self.bump("skip_kalshi_queue_wait"); return; }
                    }
                }
            }
        }
        self.start_attempt(r, q);
        if self.exs.iter().any(|e| e.is_some()) {
            if let Some(i) = self.attempts.iter().position(|x| x.0 == r.m) {
                if self.attempts[i].1.t0 == r.t && self.attempts[i].1.stage == Stage::Leg1 {
                    self.clamp_caps(r.m);
                    if self.live_immediate() {
                        if let Some(i) = self.attempts.iter().position(|x| x.0 == r.m) {
                            self.attempts[i].1.due = r.t;
                            self.advance(Some(r));
                        }
                    }
                }
            }
        }
    }

    fn gates_open(&mut self) -> bool {
        for vi in 0..2 {
            let (ok, why, maint) = {
                let e = match self.exs[vi].as_mut() { Some(e) if e.mode() == ExecMode::Live => e, _ => continue };
                let (ok, why) = match e.live_gate() { Ok(x) => x, Err(err) => (false, format!("gate check failed: {}", err)) };
                (ok, why.clone(), why.contains("maintenance"))
            };
            if !ok {
                let v = if vi == 0 { "kalshi" } else { "pm" };
                if maint { self.bump(if v == "kalshi" { "skip_kalshi_maintenance" } else { "skip_pm_maintenance" }); }
                else {
                    self.bump(if v == "kalshi" { "skip_kalshi_gate_closed" } else { "skip_pm_gate_closed" });
                    self.exs[vi].as_mut().unwrap().halt(&format!("live gate closed: {}", why));
                }
                return false;
            }
        }
        true
    }

    /// ExecEngine._clamp_caps: each client counts its max fee inside the leg cap; leg 2 at its break-even ceiling.
    fn clamp_caps(&mut self, m: u32) {
        let cap = self.cfg.leg_cap_usd;
        let i = match self.attempts.iter().position(|x| x.0 == m) { Some(i) => i, None => return };
        let q0 = self.attempts[i].1.qty;
        for vi in 0..2 {
            let theta = match self.exs[vi].as_ref() { Some(e) => e.theta(), None => continue };
            let venue = if vi == 0 { Venue::Kalshi } else { Venue::Pm };
            let a = &self.attempts[i].1;
            let (p, side) = if a.l1.venue == venue { (a.l1.px, a.l1.side) } else if a.l2.venue == venue { (a.l2.px.max(1.0 - a.l1.px), a.l2.side) } else { continue };
            let yes = yes_no_of(self.strs.s(side)) == Some(true);
            let cost = |q: f64| -> f64 {
                if venue == Venue::Pm { let yp = if yes { p } else { 1.0 - p }; q * p + fees::pm_max_fee(q, yp, theta) } else { q * p + fees::kalshi_max_fee(q, p) }
            };
            let a = &mut self.attempts[i].1;
            while a.qty > 0.0 && cost(a.qty) > cap + 1e-9 { a.qty -= 1.0; }
            if a.qty < 1.0 {
                self.attempts.remove(i);
                self.bump(if venue == Venue::Pm { "skip_pm_cap" } else { "skip_kalshi_cap" });
                return;
            }
        }
        if self.attempts[i].1.qty != q0 { let k = if self.exs[1].is_some() { "pm_cap_sized_down" } else { "kalshi_cap_sized_down" }; self.bump(k); }
    }

    pub fn start_attempt(&mut self, r: &Row, q: (f64, f64)) {
        let d = tm::date_str(r.t);
        let start = r.start.unwrap();
        let cutoff_min = if self.strs.s(r.m).ends_with("|updown15m") {
            self.cfg.entry_cutoff_min_15m.unwrap_or(self.cfg.entry_cutoff_min)
        } else {
            self.cfg.entry_cutoff_min
        };
        if tm::secs(start - r.t) < cutoff_min * 60.0 { self.bump("skip_cutoff"); return; }
        if let Some(me) = self.cfg.max_edge {
            if q.0 > me + 1e-12 { self.bump("skip_max_edge"); return; }
        }
        if let Some(lo) = self.cfg.entry_min_px {
            if r.a.px.unwrap() < lo - 1e-9 || r.b.px.unwrap() < lo - 1e-9 { self.bump("skip_tail_price"); return; }
        }
        if let Some(hi) = self.cfg.entry_max_px {
            if r.a.px.unwrap() > hi + 1e-9 || r.b.px.unwrap() > hi + 1e-9 { self.bump("skip_tail_price"); return; }
        }
        if self.day(&d).halted { self.bump("skip_daily_loss_halt"); return; }
        if self.cfg.entries_paused { self.bump("skip_stream_stale"); return; }
        if let Some(&mu) = self.miss_until.get(&r.m) {
            if r.t < mu {
                if !self.miss_counted.contains(&r.m) { self.miss_counted.insert(r.m); self.bump("skip_market_cooldown"); }
                self.in_episode.insert(r.m, false);
                return;
            }
            self.miss_until.remove(&r.m);
            self.miss_counted.remove(&r.m);
        }
        if let Some(mo) = self.cfg.max_open_per_market {
            if self.positions.iter().filter(|p| p.m == r.m).count() >= mo as usize { self.bump("skip_market_open_cap"); return; }
        }
        if let Some(mk) = self.cfg.max_open_kalshi_positions {
            if (r.a.venue == Venue::Kalshi || r.b.venue == Venue::Kalshi) && self.open_kalshi(r.t) >= mk as usize { self.bump("skip_kalshi_position_cap"); return; }
        }
        // legs: (venue, side, px, size)
        let mut legs = vec![(r.a.venue, r.a.side, r.a.px.unwrap(), r.a.size.unwrap()), (r.b.venue, r.b.side, r.b.px.unwrap(), r.b.size.unwrap())];
        let order = self.cfg.leg1_order.as_str();
        if order == "kalshi" || order == "pm" {
            let ov = Venue::parse(order);
            legs.sort_by(|x, y| ((x.0 != ov) as u8, x.3).partial_cmp(&((y.0 != ov) as u8, y.3)).unwrap());
        } else {
            legs.sort_by(|x, y| (x.3, (x.0 != Venue::Pm) as u8).partial_cmp(&(y.3, (y.0 != Venue::Pm) as u8)).unwrap());
        }
        let (mut l1, l2) = (legs[0], legs[1]);
        let regime = self.regime(r.t);
        let c_min_edge = self.cfg.min_edge;
        let mut l1_size_int = false;
        if self.cfg.kfeed_gate && l1.0 == Venue::Kalshi {
            let v = self.kview(r, l1.1);
            if let KSrc::View(v) = v {
                if let Some(why) = kfeed_reject(&v, &self.cfg) { self.bump(why); return; }
                let v = v.unwrap();
                let vpx = v.px.unwrap();
                if vpx > l1.2 + 1e-9 && pair_edge(Venue::Kalshi, vpx, l2.0, l2.2, regime).0 < c_min_edge - 1e-12 { self.bump("skip_kfeed_no_edge"); return; }
                let size = (v.size / if self.cfg.kfeed_depth_mult == 0.0 { 1.0 } else { self.cfg.kfeed_depth_mult } + 1e-9).floor();
                if size < 1.0 { self.bump("skip_kfeed_thin"); return; }
                l1 = (l1.0, l1.1, vpx, size);
                l1_size_int = true; // Python: math.floor -> int
            }
        }
        if let Some(mla) = self.cfg.max_leg_age_s {
            let ages: Vec<f64> = legs.iter().map(|lg| tm::secs(r.t - self.quote_since.get(&(r.m, lg.0, lg.1)).copied().unwrap_or(r.t))).collect();
            if ages.iter().cloned().fold(f64::MIN, f64::max) > mla { self.bump("skip_stale_quote"); return; }
        }
        let mut lim1 = l1.2;
        let tol = self.cfg.leg1_tol_c / 100.0;
        if tol > 0.0 {
            let tk = tick_for(l1.0);
            let mut n = (tol / tk).round() as i64;
            while n > 0 {
                let cand = round(l1.2 + n as f64 * tk, 4);
                if cand < 1.0 && pair_edge(l1.0, cand, l2.0, l2.2, regime).0 >= c_min_edge - 1e-12 { lim1 = cand; break; }
                n -= 1;
            }
        }
        let c = &self.cfg;
        let dm = if c.depth_mult == 0.0 { 1.0 } else { c.depth_mult };
        let pm_top_size = if l1.0 == Venue::Pm { Some(l1.3) } else if l2.0 == Venue::Pm { Some(l2.3) } else { None };
        let mut qty = (l1.3.min(l2.3) * c.size_haircut / dm + 1e-9).floor();
        let cap = c.leg_cap_usd;
        let both = c.leg_cap_mode == "both_at_limit";
        let p2cap = if both { l2.2.max(round(1.0 - lim1, 4)) } else { l2.2 };
        qty = qty.min((cap / lim1 + 1e-9).floor()).min((cap / p2cap + 1e-9).floor());
        while qty > 0.0 && (cash_needed(l1.0, qty, lim1, regime) > self.bp[l1.0.idx()] + 1e-9
            || cash_needed(l2.0, qty, l2.2, regime) > self.bp[l2.0.idx()] + 1e-9
            || qty * lim1 + max_fee_for_cap(l1.0, qty, lim1) > cap + 1e-9
            || qty * lim1 > cap + 1e-9
            || (both && (qty * p2cap + max_fee_for_cap(l2.0, qty, p2cap) > cap + 1e-9 || qty * p2cap > cap + 1e-9))) { qty -= 1.0; }
        if c.pm_entry_gate {
            if let Some(ps) = pm_top_size {
                let min_ps = (qty * c.pm_entry_min_depth_mult.max(1.0)).max(1.0);
                if ps + 1e-9 < min_ps { self.bump("skip_pm_thin_book"); return; }
            }
        }
        if qty < 1.0 {
            let k = if both && (cash_needed(l1.0, 1.0, lim1, regime) > cap + 1e-9 || cash_needed(l2.0, 1.0, p2cap, regime) > cap + 1e-9) { "skip_leg_cap" }
                else if (l1.3.min(l2.3) * c.size_haircut + 1e-9).floor() < 1.0 { "skip_under_1_contract" }
                else if (l1.3.min(l2.3) * c.size_haircut / dm + 1e-9).floor() < 1.0 { "skip_depth_mult" }
                else { "skip_buying_power" };
            self.bump(k);
            return;
        }
        if c.edge_recheck_rounded {
            let cost = (qty * lim1 + fees::fee(l1.0, qty, lim1, regime, false) + qty * l2.2 + fees::fee(l2.0, qty, l2.2, regime, false)) / qty;
            if (1.0 - cost) / cost < c.min_edge - 1e-12 { self.bump("skip_edge_rounded"); return; }
        }
        self.seq += 1;
        let a = Attempt {
            id: format!("{}-{:04}", tm::id_prefix(r.t), self.seq % 10000), m: r.m, event: r.event, settle: start, t0: r.t, regime,
            bucket: if q.0 > c.over5_edge { "over5" } else { "normal" }, edge_seen: q.0, cost_seen: q.1,
            l1: ALeg { venue: l1.0, side: l1.1, px: l1.2, size: l1.3, size_int: l1_size_int }, l2: ALeg { venue: l2.0, side: l2.1, px: l2.2, size: l2.3, size_int: false },
            qty, stage: Stage::Leg1, due: r.t + tm::from_ms_f(c.latency_ms), fill1_t: None, fill1_px: None, q1: 0.0, fills2: vec![],
            attempts2: 0, chase_end: None, limit2: None, limit1: if lim1 != l1.2 { Some(lim1) } else { None },
            ids_k: r.ids_kalshi, ids_pm: r.ids_pm, unwind: None, naked: 0.0, paid_up: false, orders: vec![], fee_charged: [0.0; 2], entry_fee_charged: [0.0; 2],
            hedge_sellback_qty: None,
        };
        self.attempts.push((r.m, a));
        self.bump("attempts");
    }

    fn kalshi_fill_quote(&mut self, a: &Attempt) -> Option<(f64, f64)> {
        let (ev, ik, ip, st) = self.match_meta.get(&a.m).cloned().unwrap_or((a.event, a.ids_k, a.ids_pm, None));
        let book = self.book.as_ref()?;
        let mk = book.resolve(&self.strs, a.m, Venue::Kalshi, a.l1.side, ev, ik, ip, st.as_deref())?;
        let ms = self.cfg.kfeed_model_send_ms + self.cfg.kfeed_model_oneway_ms;
        let q = book.kalshi_at_venue(mk, self.strs.s(a.l1.side).starts_with("No "), a.t0 + tm::from_ms_f(ms));
        self.bump(if q.is_some() { "kalshi_real_used" } else { "kalshi_real_unknown" });
        q.map(|q| (q.0, q.1))
    }

    fn book_leg(&mut self, a: &Attempt, leg: &ALeg, t_eval: Ts) -> Option<(f64, f64)> {
        if self.book.is_none() || !self.cfg.book_fill { return None; }
        let (ev, ik, ip, st) = self.match_meta.get(&a.m).cloned().unwrap_or((u32::MAX, None, None, None));
        let bq = self.book.as_ref().unwrap().quote(&self.strs, a.m, leg.venue, leg.side, ev, ik, ip, t_eval, st.as_deref());
        match bq { None => { self.bump("book_unknown"); None } Some(b) => { self.bump("book_used"); Some((b.0, b.1)) } }
    }

    /// r21: skip_throttle_busy plus one attribution sub-counter: _maker (PM entry slot last taken by a Maker post),
    /// _taker (PM slot held by Taker's own previous entry), _kalshi (PM free, Kalshi entry slot busy).
    /// Only runs on the (rare) busy-skip path.
    fn bump_busy(&mut self, t_eval: Ts) {
        self.bump("skip_throttle_busy");
        let pm_client_busy = self.exs[Venue::Pm.idx()].as_ref().and_then(|e| e.entry_wait_ms()).is_some_and(|ms| ms > 0.0);
        let pm_busy = pm_client_busy || !self.throttle_ok(Venue::Pm, t_eval);
        let owner = self.exs[Venue::Pm.idx()].as_ref().and_then(|e| e.entry_slot_owner());
        let key = if pm_client_busy && owner == Some(SlotOwner::Maker) { "skip_throttle_busy_maker" }
            else if pm_busy { "skip_throttle_busy_taker" }
            else { "skip_throttle_busy_kalshi" };
        self.bump(key);
    }
    fn throttle_ok(&self, v: Venue, t: Ts) -> bool {
        match self.last_order_t[v.idx()] { None => true, Some(lt) => tm::secs(t - lt) >= self.cfg.attempt_interval_s - 1e-9 }
    }
    fn hedge_throttle_ok(&self, v: Venue, t: Ts) -> bool {
        let gap = self.cfg.hedge_interval_s.unwrap_or(self.cfg.attempt_interval_s);
        match self.last_order_t[v.idx()] { None => true, Some(lt) => tm::secs(t - lt) >= gap - 1e-9 }
    }

    pub fn advance(&mut self, r: Option<&Row>) {
        let mw = if self.live_immediate() { 0 } else { tm::from_ms_f(self.cfg.max_wait_ms) };
        let mut keys: Vec<u32> = self.attempts.iter().map(|x| x.0).collect();
        if keys.len() > 1 {
            let rot = self.chase_cursor % keys.len();
            keys.rotate_left(rot);
            self.chase_cursor = self.chase_cursor.wrapping_add(1);
        }
        for m in keys {
            let mut idx = match self.attempts.iter().position(|x| x.0 == m) { Some(i) => i, None => continue };
            for _ in 0..50 {
                let (stage, due) = (self.attempts[idx].1.stage, self.attempts[idx].1.due);
                if stage == Stage::Done { break; }
                let clock = self.clock.unwrap();
                if stage == Stage::Unwind {
                    if clock >= due {
                        let a = &self.attempts[idx].1;
                        let rem = a.q1 - a.hedged_qty();
                        self.unwind_x(idx, rem, due);
                        idx = match self.attempts.iter().position(|x| x.0 == m) { Some(i) => i, None => break };
                        continue;
                    }
                    break;
                }
                let (obs, t_eval): (Option<Row>, Ts) = if let Some(rr) = r.filter(|rr| rr.m == m && rr.t >= due) { (Some(rr.clone()), rr.t) }
                    else if clock >= due + mw { (self.last_row.get(&m).cloned(), due) } else { break };
                let before = (stage, due);
                self.step_x(idx, obs.as_ref(), t_eval);
                idx = match self.attempts.iter().position(|x| x.0 == m) { Some(i) => i, None => break };
                let a = &self.attempts[idx].1;
                if a.stage != Stage::Done && (a.stage, a.due) == before { break; }
            }
            if let Some(i) = self.attempts.iter().position(|x| x.0 == m) { if self.attempts[i].1.stage == Stage::Done { self.attempts.remove(i); } }
        }
    }

    fn step_x(&mut self, idx: usize, row: Option<&Row>, t_eval: Ts) {
        let (stage, v1, v2) = { let a = &self.attempts[idx].1; (a.stage, a.l1.venue, a.l2.venue) };
        if stage == Stage::Leg1 { if let Some(md) = self.ex_mode(v1) { return self.leg1_exec(idx, row, t_eval, md); } }
        if stage == Stage::Leg2 { if let Some(md) = self.ex_mode(v2) { return self.leg2_exec(idx, row, t_eval, md); } }
        self.step(idx, row, t_eval)
    }

    /// sim.Engine.step (paper fill model)
    pub fn step(&mut self, idx: usize, row: Option<&Row>, t_eval: Ts) {
        let mut a = self.attempts[idx].1.clone();
        let c = self.cfg.clone();
        if a.stage == Stage::Leg1 {
            self.last_order_t[a.l1.venue.idx()] = Some(t_eval);
            let real = c.kalshi_real_fill && a.l1.venue == Venue::Kalshi && self.book.as_ref().map_or(false, |b| b.keep_venue && !b.vseries.is_empty());
            let mut q: Option<(Option<f64>, Option<f64>)> = if real { None } else { row.and_then(|r| r.leg(a.l1.venue, a.l1.side)) };
            if real { q = self.kalshi_fill_quote(&a).map(|x| (Some(x.0), Some(x.1))); }
            else if q.is_none() && row.is_some() && c.fill_on_flip {
                q = self.quotes.get(&(a.m, a.l1.venue, a.l1.side)).map(|x| (Some(x.0), Some(x.1)));
            }
            if q.is_none() && !real { let l1 = a.l1.clone(); q = self.book_leg(&a, &l1, t_eval).map(|x| (Some(x.0), Some(x.1))); }
            let lim = a.limit1.unwrap_or(a.l1.px);
            let fill = match q { Some((Some(p), s)) => p <= lim + 1e-9 && s.unwrap_or(0.0) * c.size_haircut + 1e-9 >= a.qty, _ => false };
            if fill {
                let p = q.unwrap().0.unwrap();
                if a.limit1.is_some() && p > a.l1.px + 1e-9 { a.l1.px = round(p, 4); a.paid_up = true; }
                a.q1 = a.qty;
                a.fill1_px = Some(a.l1.px);
                a.fill1_t = Some(t_eval);
                self.bp[a.l1.venue.idx()] -= cash_needed(a.l1.venue, a.q1, a.l1.px, a.regime);
                a.stage = Stage::Leg2;
                a.due = t_eval + tm::from_ms_f(c.latency_ms);
                a.chase_end = Some(t_eval + tm::from_secs_f(c.chase_s));
                a.limit2 = Some(self.break_even_limit(&a));
                self.attempts[idx].1 = a;
            } else {
                a.stage = Stage::Done;
                self.attempts[idx].1 = a.clone();
                self.bump("leg1_no_fill");
                let rec = self.finish(&mut a, "leg1_no_fill", t_eval, true);
                let _ = rec;
                self.attempts[idx].1 = a;
            }
            return;
        }
        if a.stage == Stage::Leg2 {
            let mut rem = a.q1 - a.hedged_qty();
            let ce = a.chase_end.unwrap();
            if t_eval > ce { a.stage = Stage::Unwind; a.due = ce; self.attempts[idx].1 = a; return; }
            let v2 = a.l2.venue;
            if !self.throttle_ok(v2, t_eval) { a.due = self.last_order_t[v2.idx()].unwrap() + tm::from_secs_f(c.attempt_interval_s); self.attempts[idx].1 = a; return; }
            self.last_order_t[v2.idx()] = Some(t_eval);
            a.attempts2 += 1;
            let mut q = row.and_then(|r| r.leg(v2, a.l2.side));
            if q.is_none() { let l2 = a.l2.clone(); q = self.book_leg(&a, &l2, t_eval).map(|x| (Some(x.0), Some(x.1))); }
            let lim2 = a.limit2.unwrap();
            if let Some((Some(p), Some(s))) = q {
                if p <= lim2 + 1e-9 && s != 0.0 {
                    let k = rem.min((s * c.size_haircut + 1e-9).floor());
                    if k > 0.0 {
                        a.fills2.push((k, p, t_eval));
                        self.bp[v2.idx()] -= cash_needed(v2, k, p, a.regime);
                        rem -= k;
                    }
                }
            }
            if rem <= 0.0 {
                self.finish(&mut a, "hedged", t_eval, true);
                a.stage = Stage::Done;
                self.attempts[idx].1 = a;
                return;
            }
            let nxt = t_eval + tm::from_secs_f(c.attempt_interval_s);
            if nxt > ce { a.stage = Stage::Unwind; a.due = ce; } else { a.due = nxt; }
            self.attempts[idx].1 = a;
        }
    }

    pub fn break_even_limit(&self, a: &Attempt) -> f64 {
        let q = a.q1;
        let c1 = (q * a.l1.px + fees::fee(a.l1.venue, q, a.l1.px, a.regime, false)) / q;
        let tk = tick_for(a.l2.venue);
        let mut p = ((1.0 - c1) / tk + 1e-9).floor() * tk;
        while p > 0.0 {
            let c2 = (q * p + fees::fee(a.l2.venue, q, p, a.regime, false)) / q;
            if c1 + c2 <= 1.0 + 1e-9 { return round(p, 4); }
            p = round(p - tk, 4);
        }
        0.0
    }

    /// (sell_px, src, quote_t) for leg 1's venue: 1 - opposite ask if seen recently, else entry - penalty.
    fn plan_sell_px(&mut self, a: &Attempt, t_eval: Ts) -> (f64, &'static str, Option<Ts>) {
        let (_, opp) = self.sinfo(a.l1.side);
        if let Some(o) = opp {
            if let Some(qq) = self.quotes.get(&(a.m, a.l1.venue, o)) {
                if tm::secs(t_eval - qq.2) <= self.cfg.opp_quote_max_age_s { return (round(1.0 - qq.0, 4), "opp_quote", Some(qq.2)); }
            }
        }
        ((round(a.l1.px - self.cfg.unwind_fallback_penalty, 4)).max(0.01), "fallback", None)
    }

    fn unwind_x(&mut self, idx: usize, rem: f64, t_eval: Ts) {
        let v1 = self.attempts[idx].1.l1.venue;
        match self.ex_mode(v1) {
            Some(md) if rem > 0.0 => if md == ExecMode::Dry { self.unwind_dry(idx, rem, t_eval) } else { self.unwind_live(idx, rem, t_eval) },
            _ => self.unwind(idx, rem, t_eval, None),
        }
    }

    /// sim.Engine.unwind (paper). cap_override = Some(-1) holds everything naked (dry refusal).
    pub fn unwind(&mut self, idx: usize, rem: f64, t_eval: Ts, cap_override: Option<f64>) {
        let mut a = self.attempts[idx].1.clone();
        a.stage = Stage::Done;
        if rem <= 0.0 { self.finish(&mut a, "hedged", t_eval, true); self.attempts[idx].1 = a; return; }
        let (sell_px, src, _) = self.plan_sell_px(&a, t_eval);
        let cap = cap_override.unwrap_or(self.cfg.unwind_cap_usd);
        let entry_per = a.l1.px + fees::fee(a.l1.venue, a.q1, a.l1.px, a.regime, false) / a.q1;
        let (mut k_sell, mut loss) = (0.0, 0.0);
        let mut k = rem.floor();
        while k >= 1.0 {
            let proceeds = k * sell_px - fees::fee(a.l1.venue, k, sell_px, a.regime, false);
            let ls = k * entry_per - proceeds;
            if ls <= cap + 1e-9 { k_sell = k; loss = ls; break; }
            k -= 1.0;
        }
        a.unwind = Some(Unwind { qty: k_sell, px: Some(sell_px), src: src.into(), loss: if k_sell > 0.0 { round(loss.max(0.0), 4) } else { 0.0 }, pnl: if k_sell > 0.0 { round(-loss, 4) } else { 0.0 }, ..Default::default() });
        if k_sell > 0.0 {
            let proceeds = k_sell * sell_px - fees::fee(a.l1.venue, k_sell, sell_px, a.regime, false);
            self.bp[a.l1.venue.idx()] += proceeds;
            let d = tm::date_str(t_eval);
            self.day(&d).realized -= loss;
            self.bump("unwinds");
        }
        a.naked = rem - k_sell;
        if a.naked != 0.0 { self.bump("naked_held"); }
        let mut outcome = if a.hedged_qty() == 0.0 { "unwound".to_string() } else { "partial_hedged_unwound".to_string() };
        if a.naked != 0.0 { outcome.push_str("+naked"); }
        self.bump("leg2_missed");
        self.attempts[idx].1 = a.clone();
        let mut rec = self.finish(&mut a, &outcome, t_eval, false);
        let mk = self.check_halt(t_eval, &a.id, &tm::date_str(a.t0));
        rec.set("would_halt_gross", Val::S(mk.map(|m| m.0).unwrap_or_default()));
        self.events.push(Event::Trade(rec));
        self.attempts[idx].1 = a;
    }

    fn mark_naked(&self, p: &Position) -> f64 {
        if p.naked_qty == 0.0 { return 0.0; }
        let s = self.strs.s(p.leg1.side);
        let opp = if let Some(r) = s.strip_prefix("Yes ") { Some(format!("No {}", r)) } else if let Some(r) = s.strip_prefix("No ") { Some(format!("Yes {}", r)) } else { None };
        let qq = opp.and_then(|o| self.strs.get(&o)).and_then(|o| self.quotes.get(&(p.m, p.leg1.venue, o)));
        let val = match (qq, self.clock) {
            (Some(qq), Some(c)) if tm::secs(c - qq.2) <= self.cfg.opp_quote_max_age_s => 1.0 - qq.0,
            _ => (p.leg1.px - self.cfg.unwind_fallback_penalty).max(0.0),
        };
        p.naked_qty * (val - p.leg1.per_cost)
    }

    pub fn day_loss(&mut self, d: &str, basis: Option<&str>) -> f64 {
        let basis = basis.map(|s| s.to_string()).unwrap_or_else(|| self.cfg.daily_loss_basis.clone());
        let marks: f64 = self.positions.iter().filter(|p| p.trade_date == d).map(|p| self.mark_naked(p)).fold(0.0, |x, y| x + y);
        let dd = self.day(d).clone();
        let gross = dd.realized + marks;
        gross + if basis == "net" { dd.hedged_settled } else { 0.0 }
    }

    /// Returns the would-halt-gross marker (t, trade_id, gross) if this call set it.
    pub fn check_halt(&mut self, t: Ts, trade_id: &str, trade_date: &str) -> Option<(String, String, f64)> {
        let lim = -self.cfg.daily_loss_limit_usd;
        let dl = self.day_loss(trade_date, None);
        let mut marker = None;
        if dl <= lim && !self.day(trade_date).halted {
            let d = self.day(trade_date);
            d.halted = true;
            d.halted_at = Some((tm::fmt_ms(t), trade_id.to_string()));
            let msg = format!("daily loss limit ({}) hit on {}: {:.2} after {}", self.cfg.daily_loss_basis, trade_date, dl, trade_id);
            self.events.push(Event::Halt(msg));
        }
        if self.cfg.daily_loss_basis == "net" && self.day(trade_date).would_halt_gross.is_none() {
            let g = self.day_loss(trade_date, Some("gross"));
            if g <= lim {
                let mk = (tm::fmt_ms(t), trade_id.to_string(), round(g, 4));
                self.day(trade_date).would_halt_gross = Some(mk.clone());
                self.events.push(Event::WouldHaltGross(format!("losses-only limit WOULD have halted {} at {} after {} (gross {:.2}); not halting (net basis)", trade_date, mk.0, trade_id, g)));
                marker = Some(mk);
            }
        }
        marker
    }

    fn miss_kinds(a: &Attempt, outcome: &str) -> Vec<&'static str> {
        if outcome == "hedged" { return vec![]; }
        if outcome == "leg1_no_fill" || a.q1 == 0.0 { return vec!["leg1_miss"]; }
        let mut k = vec!["hedge_miss"];
        if a.unwind.as_ref().map_or(false, |u| u.qty != 0.0) { k.push("unwind"); }
        k
    }

    /// sim.Engine.finish (+ ExecEngine.finish extras). emit=false returns the record without queueing it.
    pub fn finish(&mut self, a: &mut Attempt, outcome: &str, t_end: Ts, emit: bool) -> Rec {
        if let Some(cd) = self.cfg.market_miss_cooldown_s {
            if cd != 0.0 && outcome != "hedged" && Self::miss_kinds(a, outcome).iter().any(|k| self.cfg.trigger(k)) {
                self.miss_until.insert(a.m, t_end + tm::from_secs_f(cd));
                self.miss_counted.remove(&a.m);
                self.in_episode.insert(a.m, false);
            }
        }
        let paper_ints = self.exs.iter().all(|e| e.is_none());
        let reg = a.regime;
        let qh = a.hedged_qty();
        let q1 = a.q1;
        let l2cost: f64 = a.fills2.iter().map(|f| f.0 * f.1).fold(0.0, |x, y| x + y);
        let l2px = if qh != 0.0 { Some(l2cost / qh) } else { None };
        let fee_tot = |alt: bool| -> (f64, f64) {
            let f1 = if q1 != 0.0 { fees::fee(a.l1.venue, q1, a.l1.px, reg, alt) } else { 0.0 };
            let f2 = a.fills2.iter().map(|f| fees::fee(a.l2.venue, f.0, f.1, reg, alt)).fold(0.0, |x, y| x + y);
            (f1, f2)
        };
        let (f1, f2) = fee_tot(false);
        let (f1a, f2a) = fee_tot(true);
        let per1 = if q1 != 0.0 { a.l1.px + f1 / q1 } else { 0.0 };
        let per1a = if q1 != 0.0 { a.l1.px + f1a / q1 } else { 0.0 };
        let exp_pnl = if qh != 0.0 { qh - (qh * per1 + l2cost + f2) } else { 0.0 };
        let exp_alt = if qh != 0.0 { qh - (qh * per1a + l2cost + f2a) } else { 0.0 };
        let uw = a.unwind.clone().unwrap_or(Unwind { qty: 0.0, px: None, src: String::new(), loss: 0.0, pnl: 0.0, ..Default::default() });
        let wag = q1 * a.l1.px + l2cost;
        let s = |i: u32| self.strs.s(i).to_string();
        let mut rec = Rec::default();
        let td = tm::date_str(a.t0);
        rec.set("trade_id", Val::S(a.id.clone()));
        rec.set("trade_date", Val::S(td.clone()));
        rec.set("t_detect", Val::S(tm::fmt_ms(a.t0)));
        rec.set("t_end", Val::S(tm::fmt_ms(t_end)));
        rec.set("match_id", Val::S(s(a.m)));
        rec.set("event", Val::S(s(a.event)));
        rec.set("settle_et", Val::S(tm::fmt_s(a.settle)));
        rec.set("bucket", Val::S(a.bucket.into()));
        rec.set("fee_regime", Val::S(reg.as_str().into()));
        rec.set("edge_seen_pct", Val::F(round(a.edge_seen * 100.0, 3)));
        rec.set("leg1_venue", Val::S(a.l1.venue.as_str().into()));
        rec.set("leg1_side", Val::S(s(a.l1.side)));
        rec.set("leg1_px_seen", Val::F(a.l1.px));
        rec.set("leg1_size_seen", if a.l1.size_int { Val::I(a.l1.size as i64) } else { Val::F(a.l1.size) });
        rec.set("leg2_venue", Val::S(a.l2.venue.as_str().into()));
        rec.set("leg2_side", Val::S(s(a.l2.side)));
        rec.set("leg2_px_seen", Val::F(a.l2.px));
        rec.set("leg2_size_seen", Val::F(a.l2.size));
        rec.set("qty_target", qv(a.qty, true));
        rec.set("outcome", Val::S(outcome.into()));
        rec.set("qty_leg1", qv(q1, paper_ints || q1.fract() == 0.0));
        rec.set("qty_hedged", qv(qh, paper_ints));
        rec.set("leg2_avg_px", match l2px { Some(p) if p != 0.0 => Val::F(round(p, 4)), _ => Val::S(String::new()) });
        rec.set("leg2_limit", a.limit2.map(Val::F).unwrap_or(Val::S(String::new())));
        rec.set("leg2_attempts", Val::I(a.attempts2 as i64));
        rec.set("unwind_qty", qv(uw.qty, true));
        rec.set("unwind_px", if uw.qty != 0.0 { uw.px.map(Val::F).unwrap_or(Val::S(String::new())) } else { Val::S(String::new()) });
        rec.set("unwind_px_source", Val::S(if uw.qty != 0.0 || a.naked != 0.0 { uw.src.clone() } else { String::new() }));
        rec.set("unwind_pnl", Val::F(uw.pnl));
        rec.set("naked_qty", qv(a.naked, true));
        rec.set("wagered", Val::F(round(wag, 4)));
        rec.set("fees_leg1", Val::F(round(f1, 4)));
        rec.set("fees_leg2", if a.fills2.is_empty() { Val::I(0) } else { Val::F(round(f2, 4)) });
        rec.set("expected_pnl", Val::F(round(exp_pnl + uw.pnl, 4)));
        rec.set("expected_pnl_alt011", if reg == Regime::Post { Val::F(round(exp_alt + uw.pnl, 4)) } else { Val::S(String::new()) });
        rec.set("would_halt_gross", Val::S(String::new()));
        let (ik, ip) = (a.ids_k.or_else(|| self.match_meta.get(&a.m).and_then(|x| x.1)), a.ids_pm.or_else(|| self.match_meta.get(&a.m).and_then(|x| x.2)));
        let (ik, ip) = if a.ids_k.is_none() && a.ids_pm.is_none() { (ik, ip) } else { (a.ids_k, a.ids_pm) };
        rec.set("kalshi_ticker", Val::S(ik.map(|i| s(i)).unwrap_or_default()));
        rec.set("pm_slug", Val::S(ip.map(|i| s(i)).unwrap_or_default()));
        // ExecEngine.finish
        if self.exs.iter().any(|e| e.is_some()) {
            if outcome == "hedged" && self.ex_mode(a.l1.venue) == Some(ExecMode::Live) {
                if let Some(e) = self.exs[a.l1.venue.idx()].as_mut() { e.close_unhedged(&a.id); }
            }
            // Gross daily loss accounting: losing hedged portions (both fully hedged and partial_hedged_unwound)
            // count toward the live loss limit using proportional **entry/hedge** cash fees ONLY (never unwind sell fees).
            if (outcome == "hedged" || outcome.starts_with("partial_hedged_unwound")) && qh > 0.0 && q1 > 0.0 && self.all_live() {
                let prop_l1_fee = (qh / q1) * a.entry_fee_charged[a.l1.venue.idx()];
                let prop_l1_cash = qh * a.l1.px + prop_l1_fee;
                let l2_cash = l2cost + a.entry_fee_charged[a.l2.venue.idx()];
                let gross_hedged_pnl = qh * 1.0 - (prop_l1_cash + l2_cash);
                if gross_hedged_pnl < -1e-9 {
                    if let Some(e) = self.exs[a.l1.venue.idx()].as_mut() { e.record_pnl(gross_hedged_pnl); }
                }
            }
            let md = |e: &Option<Box<dyn VenueExec>>| match e { None => "off", Some(e) => if e.mode() == ExecMode::Live { "live" } else { "dry" } };
            rec.set("pm_mode", Val::S(md(&self.exs[1]).into()));
            if self.exs[0].is_some() { rec.set("kalshi_mode", Val::S(md(&self.exs[0]).into())); }
            rec.set("pm_fee_charged", Val::F(round(a.fee_charged[1], 4)));
            rec.set("kalshi_fee_charged", Val::F(round(a.fee_charged[0], 4)));
            rec.set("unwind_fee_cash", Val::F(round(uw.fee_cash, 4)));
            rec.set("unwind_est_rebate", Val::F(round(uw.est_rebate, 4)));
            rec.set("unwind_confirmed_rebate", Val::F(round(uw.confirmed_rebate, 4)));
            rec.set("unwind_cash_loss", Val::F(round(uw.loss, 4)));
            rec.set("unwind_projected_loss", Val::F(round(uw.projected_loss, 4)));
            rec.set("orders", Val::S(a.orders.join(",")));
        }
        if emit { self.events.push(Event::Trade(rec.clone())); }
        if q1 != 0.0 && (qh != 0.0 || a.naked != 0.0) {
            self.positions.push(Position {
                trade_id: a.id.clone(), trade_date: td, m: a.m, event: a.event, settle: a.settle, bucket: a.bucket, regime: reg,
                hedged_qty: qh, naked_qty: a.naked, leg1: PLeg { venue: a.l1.venue, side: a.l1.side, px: a.l1.px, per_cost: per1 },
                leg2_venue: a.l2.venue, leg2_side: a.l2.side, leg2_avg_px: l2px, leg2_cost: l2cost + f2, expected_pnl_hedged: round(exp_pnl, 4),
            });
        }
        rec
    }

    fn infer_outcome(&self, m: u32, settle: Ts) -> Option<bool> {
        let mut votes: Vec<(bool, Ts)> = vec![];
        for ((qm, _v, s), (p, _z, t)) in self.quotes.iter() {
            if *qm != m || *t < settle - 15 * 60 * SEC || *t > settle + 60 * SEC { continue; }
            let ss = self.strs.s(*s);
            if ss.starts_with("Yes ") { if *p >= 0.95 { votes.push((true, *t)) } else if *p <= 0.05 { votes.push((false, *t)) } }
            else if ss.starts_with("No ") { if *p >= 0.95 { votes.push((false, *t)) } else if *p <= 0.05 { votes.push((true, *t)) } }
        }
        if votes.is_empty() { return None; }
        votes.sort_by_key(|x| x.1);
        let last = votes.last().unwrap().0;
        let n = votes.len();
        if votes[n.saturating_sub(3)..].iter().all(|v| v.0 == last) { Some(last) } else { None }
    }

    pub fn settle_due(&mut self) {
        if self.positions.is_empty() { return; }
        let clock = self.clock.unwrap();
        if !self.positions.iter().any(|p| { let buf = self.cfg.settle_buf_min(p.leg1.venue.as_str()).max(self.cfg.settle_buf_min(p.leg2_venue.as_str())); clock >= p.settle + tm::from_secs_f(buf * 60.0) }) { return; }
        let mut keep = vec![];
        let mut done: Vec<Rec> = vec![];
        let pos = std::mem::take(&mut self.positions);
        for p in pos {
            let buf = self.cfg.settle_buf_min(p.leg1.venue.as_str()).max(self.cfg.settle_buf_min(p.leg2_venue.as_str()));
            if clock < p.settle + tm::from_secs_f(buf * 60.0) { keep.push(p); continue; }
            let outcome = self.infer_outcome(p.m, p.settle);
            let (qh, qn) = (p.hedged_qty, p.naked_qty);
            let pnl = p.expected_pnl_hedged;
            let mut naked_pnl = 0.0;
            let mut status = if outcome.is_some() { "settled_hedged" } else { "settled_hedged_outcome_unknown" };
            let win1 = outcome.map(|o| { let s1 = self.strs.s(p.leg1.side); (s1.starts_with("Yes ") && o) || (s1.starts_with("No ") && !o) });
            if qn != 0.0 {
                match win1 { None => { keep.push(p); continue; } Some(w) => { naked_pnl = qn * ((if w { 1.0 } else { 0.0 }) - p.leg1.per_cost); status = "settled_naked_inferred"; } }
            }
            let (v1, v2) = (p.leg1.venue.idx(), p.leg2_venue.idx());
            match win1 {
                None => { self.bp[v1] += qh / 2.0; self.bp[v2] += qh / 2.0; }
                Some(w) => { self.bp[v1] += (qh + qn) * if w { 1.0 } else { 0.0 }; self.bp[v2] += qh * if w { 0.0 } else { 1.0 }; }
            }
            let total = pnl + naked_pnl;
            { let dd = self.day(&p.trade_date); dd.hedged_settled += pnl; if qn != 0.0 { dd.realized += naked_pnl; } }
            let mut r = Rec::default();
            r.set("would_halt_gross", Val::S(String::new()));
            r.set("trade_id", Val::S(p.trade_id.clone()));
            r.set("trade_date", Val::S(p.trade_date.clone()));
            r.set("match_id", Val::S(self.strs.s(p.m).to_string()));
            r.set("settle_et", Val::S(tm::fmt_s(p.settle)));
            r.set("bucket", Val::S(p.bucket.into()));
            r.set("inferred_outcome", Val::S(match outcome { Some(true) => "yes".into(), Some(false) => "no".into(), None => String::new() }));
            r.set("hedged_qty", Val::F(qh));
            r.set("naked_qty", Val::F(qn));
            r.set("realized_pnl", Val::F(round(total, 4)));
            r.set("status", Val::S(status.into()));
            r.set("settled_at", Val::S(tm::fmt_ms(clock)));
            done.push(r);
        }
        self.positions = keep;
        for mut r in done {
            let (tid, td) = (r.get("trade_id").unwrap().csv(), r.get("trade_date").unwrap().csv());
            let mk = self.check_halt(clock, &tid, &td);
            r.set("would_halt_gross", Val::S(mk.map(|m| m.0).unwrap_or_default()));
            self.events.push(Event::Settle(r));
        }
    }

    // ---------------------------------------------------------------- dry / live legs (executor.ExecEngine)
    fn market_of(&self, a: &Attempt, v: Venue) -> Option<String> {
        let id = match v { Venue::Kalshi => a.ids_k.or_else(|| self.match_meta.get(&a.m).and_then(|x| x.1)), Venue::Pm => a.ids_pm.or_else(|| self.match_meta.get(&a.m).and_then(|x| x.2)), _ => None };
        id.map(|i| self.strs.s(i).to_string())
    }

    fn send(&mut self, v: Venue, a: &Attempt, stage: &'static str, side: u32, price: f64, qty: f64, tif: Tif, action: Action, purpose: Purpose,
            quote_t: Option<Ts>, entry_price: Option<f64>, bbo: Option<Bbo>) -> Option<OrderRes> {
        let side_s = self.strs.s(side).to_string();
        let mk = self.market_of(a, v);
        let req = OrderReq { attempt_id: &a.id, m: a.m, market: mk.as_deref(), stage, side: &side_s, yes: yes_no_of(&side_s), price, qty, tif, action, purpose, quote_t, entry_price, bbo };
        let e = self.exs[v.idx()].as_mut()?;
        let res = e.order(&req);
        if let Some(r) = &res {
            let mut o = Rec::default();
            o.set("trade_id", Val::S(a.id.clone())); o.set("venue", Val::S(v.as_str().into())); o.set("stage", Val::S(stage.into()));
            o.set("side", Val::S(side_s.clone())); o.set("price", Val::F(price)); o.set("qty", Val::F(qty)); o.set("tif", Val::S(tif.as_str().into()));
            o.set("status", Val::S(r.status.clone())); o.set("filled", Val::F(r.filled_qty));
            self.events.push(Event::Order(o));
        }
        res
    }
    fn book_res(a: &mut Attempt, res: &Option<OrderRes>, v: Venue) {
        Self::book_res_kind(a, res, v, true);
    }
    fn book_res_kind(a: &mut Attempt, res: &Option<OrderRes>, v: Venue, is_entry_or_hedge: bool) {
        if let Some(r) = res {
            if r.status != "dry_run" {
                if let Some(id) = &r.order_id { a.orders.push(id.clone()); }
                a.fee_charged[v.idx()] = round(a.fee_charged[v.idx()] + r.fee_charged, 4);
                if is_entry_or_hedge {
                    a.entry_fee_charged[v.idx()] = round(a.entry_fee_charged[v.idx()] + r.fee_charged, 4);
                }
            }
        }
    }
    /// Single unwind accounting function: uses reported charged entry fees verbatim (explicit 0.0 stays 0.0 — never
    /// falls back to a formula), never invents rebates for Kalshi, and computes PM promo estimated rebate only on
    /// actual reported PM fees during `Regime::Promo`.
    fn unwind_accounting(v1: Venue, regime: Regime, q1: f64, entry_px: f64, entry_fee_charged: f64, sold: f64, net_proceeds_cash: f64, exit_fee_cash: f64, exit_est_rebate: f64) -> (f64, f64, f64, f64) {
        let entry_cash_fee_per = if q1 > 0.0 { entry_fee_charged / q1 } else { 0.0 };
        let (entry_rebate_per, exit_reb_used) = if v1 == Venue::Pm && regime == Regime::Promo {
            (entry_cash_fee_per * fees::PM_REBATE, exit_est_rebate)
        } else {
            (0.0, 0.0)
        };
        let entry_net_fee_per = (entry_cash_fee_per - entry_rebate_per).max(0.0);
        let entry_est_rebate = entry_rebate_per * sold;
        let cash_loss = sold * (entry_px + entry_cash_fee_per) - net_proceeds_cash;
        let proj_loss = sold * (entry_px + entry_net_fee_per) - (net_proceeds_cash + exit_reb_used);
        let total_fee_cash = exit_fee_cash + entry_cash_fee_per * sold;
        let total_est_rebate = exit_reb_used + entry_est_rebate;
        (cash_loss, proj_loss, total_fee_cash, total_est_rebate)
    }

    fn leg1_exec(&mut self, idx: usize, row: Option<&Row>, t_eval: Ts, md: ExecMode) {
        // Check both clients before dispatch, including adaptive/concurrent fallback.
        // Retire just this signal. Never halt the executor needed by existing exposures.
        for v in [Venue::Pm, Venue::Kalshi] {
            if self.exs[v.idx()].as_ref().is_some_and(|e| e.mode() == ExecMode::Live && e.entry_slots_exhausted()) {
                self.bump(if v == Venue::Pm { "skip_pm_exit_reserve" } else { "skip_kalshi_exit_reserve" });
                self.attempts[idx].1.stage = Stage::Done;
                return;
            }
        }
        if md == ExecMode::Live && self.cfg.leg_dispatch == "concurrent" && self.ex_mode(Venue::Pm) == Some(ExecMode::Live) {
            let a = &self.attempts[idx].1;
            if a.l1.venue == Venue::Kalshi && a.l2.venue == Venue::Pm && self.leg1_concurrent(idx, t_eval) { return; }
        }
        if md == ExecMode::Live && self.cfg.leg_dispatch == "pm_sequential" && self.ex_mode(Venue::Pm) == Some(ExecMode::Live) {
            let a = &self.attempts[idx].1;
            if a.l1.venue == Venue::Kalshi && a.l2.venue == Venue::Pm && self.leg1_pm_sequential(idx, t_eval) { return; }
        }
        if md == ExecMode::Live && self.cfg.leg_dispatch == "adaptive" && self.ex_mode(Venue::Pm) == Some(ExecMode::Live) {
            let (is_kp, deep_juicy) = {
                let a = &self.attempts[idx].1;
                (a.l1.venue == Venue::Kalshi && a.l2.venue == Venue::Pm,
                 a.l2.size >= a.qty * self.cfg.adaptive_pm_depth_mult - 1e-9 && a.edge_seen >= self.cfg.adaptive_min_edge - 1e-12)
            };
            if is_kp {
                if deep_juicy {
                    self.bump("adaptive_concurrent");
                    if self.leg1_concurrent(idx, t_eval) { return; }
                } else {
                    self.bump("adaptive_pm_sequential");
                    if self.leg1_pm_sequential(idx, t_eval) { return; }
                }
            }
        }
        if md == ExecMode::Live && self.cfg.leg_dispatch == "leader_lagger" && self.ex_mode(Venue::Pm) == Some(ExecMode::Live) {
            let (is_kp, pm_led, pm_deep) = {
                let a = &self.attempts[idx].1;
                // r21: price-only recency (size flickers no longer reset the Kalshi timestamp).
                let tk = self.price_since.get(&(a.m, Venue::Kalshi, a.l1.side)).copied().unwrap_or(0);
                let tp = self.price_since.get(&(a.m, Venue::Pm, a.l2.side)).copied().unwrap_or(0);
                (a.l1.venue == Venue::Kalshi && a.l2.venue == Venue::Pm,
                 tp > tk,
                 a.l2.size >= a.qty * self.cfg.leader_lagger_pm_depth_mult - 1e-9)
            };
            if is_kp {
                if pm_led && pm_deep {
                    let busy = [Venue::Pm, Venue::Kalshi].into_iter().any(|v| {
                        !self.throttle_ok(v, t_eval) || self.exs[v.idx()].as_ref()
                            .and_then(|e| e.entry_wait_ms()).is_some_and(|ms| ms > 0.0)
                    });
                    if busy {
                        self.bump_busy(t_eval);
                        self.attempts[idx].1.stage = Stage::Done;
                        return;
                    }
                    self.bump("leader_lagger_kalshi_first");
                    // Fall through to Kalshi FOK leg 1 below (faster venue hits stale Kalshi ask, then hedges on deep fresh PM book).
                } else {
                    self.bump(if pm_led { "leader_lagger_pm_thin_fallback" } else { "leader_lagger_pm_first" });
                    if self.leg1_pm_sequential(idx, t_eval) { return; }
                }
            }
        }
        let mut a = self.attempts[idx].1.clone();
        let res = self.send(a.l1.venue, &a, "leg1", a.l1.side, a.l1.px, a.qty, Tif::Fok, Action::Buy, Purpose::Entry, Some(a.t0), None, None);
        if md != ExecMode::Live {
            return self.step(idx, if res.is_some() { row } else { None }, t_eval);
        }
        self.last_order_t[a.l1.venue.idx()] = Some(t_eval);
        let v1 = a.l1.venue; Self::book_res(&mut a, &res, v1);
        match res {
            Some(r) if r.filled_qty > 0.0 => {
                a.q1 = r.filled_qty;
                a.fill1_px = r.avg_price;
                a.fill1_t = Some(t_eval);
                self.bp[a.l1.venue.idx()] -= r.cost_usd.unwrap_or_else(|| cash_needed(a.l1.venue, a.q1, a.l1.px, a.regime));
                a.stage = Stage::Leg2;
                a.due = if self.live_immediate() { t_eval } else { t_eval + tm::from_ms_f(self.cfg.latency_ms) };
                let mut chase = self.cfg.chase_s;
                if let Some(cl) = self.cfg.chase_s_live { if cl != 0.0 && self.all_live() { chase = cl; } }
                a.chase_end = Some(t_eval + tm::from_secs_f(chase));
                a.limit2 = Some(self.break_even_limit(&a));
                self.attempts[idx].1 = a;
            }
            _ => {
                a.stage = Stage::Done;
                self.bump("leg1_no_fill");
                self.finish(&mut a, "leg1_no_fill", t_eval, true);
                self.attempts[idx].1 = a;
            }
        }
    }


    /// leg_dispatch "concurrent": the Kalshi FOK leg's bytes leave, then the PM US IOC leg (same decision, break-even
    /// limit, whole cent, same size) goes out on its own warm connection before the Kalshi reply is read.
    /// Both fill = hedged. Kalshi only = the existing PM chase. PM only = the legs swap so the existing machinery chases
    /// Kalshi (IOC at the break-even limit until chase_s_live) and then unwinds PM under the unwind cap. Neither = no fill.
    /// An unclear reply (the client halted) halts both venues and nothing more is sent for this attempt.
    /// -> false only when the Kalshi client cannot split send/receive (nothing sent; the caller goes sequential).
    fn leg1_concurrent(&mut self, idx: usize, t_eval: Ts) -> bool {
        let t_start = std::time::Instant::now();
        let mut a = self.attempts[idx].1.clone();
        let (ks, ps) = (self.strs.s(a.l1.side).to_string(), self.strs.s(a.l2.side).to_string());
        let (kmk, pmk) = (self.market_of(&a, Venue::Kalshi), self.market_of(&a, Venue::Pm));
        let p2 = { let mut b = a.clone(); b.q1 = b.qty; let l = self.break_even_limit(&b); round((l * 100.0 + 1e-9).floor() / 100.0, 2) };
        let id = a.id.clone();
        let kq = OrderReq { attempt_id: &id, m: a.m, market: kmk.as_deref(), stage: "leg1", side: &ks, yes: yes_no_of(&ks), price: a.l1.px, qty: a.qty, tif: Tif::Fok,
            action: Action::Buy, purpose: Purpose::Entry, quote_t: Some(a.t0), entry_price: None, bbo: None };
        let pq = OrderReq { attempt_id: &id, m: a.m, market: pmk.as_deref(), stage: "leg2", side: &ps, yes: yes_no_of(&ps), price: p2, qty: a.qty, tif: Tif::Ioc,
            action: Action::Buy, purpose: Purpose::Entry, quote_t: Some(a.t0), entry_price: None, bbo: None };
        let pm_can_split = self.exs[1].as_ref().map_or(false, |e| e.can_begin());
        let k_can_split = self.exs[0].as_ref().map_or(false, |e| e.can_begin());
        let (k_res, p_res, p_sent, k_pending, p_pending, dispatch_order, t_pm_send_us, t_k_send_us, t_pm_rtt_ms, t_k_rtt_ms) = if pm_can_split && k_can_split && p2 > 0.0 {
            // PM-FIRST back-to-back split send: PM bytes hit the wire before Kalshi's journal/write
            let p_begun = self.exs[1].as_mut().and_then(|e| e.order_begin(&pq));
            let pm_send_us = t_start.elapsed().as_micros() as u64;
            match p_begun {
                None => return false,
                Some(Begin::Done(None)) => (None, None, false, false, false, "pm_first_abort", pm_send_us, 0, 0.0, 0.0),
                Some(Begin::Done(pr)) => {
                    let k_begun = self.exs[0].as_mut().and_then(|e| e.order_begin(&kq));
                    let k_send_us = t_start.elapsed().as_micros() as u64;
                    let (kr, kp) = match k_begun {
                        Some(Begin::Pending) => (self.exs[0].as_mut().and_then(|e| e.order_finish(&kq)), true),
                        Some(Begin::Done(r)) => (r, false),
                        None => (None, false),
                    };
                    let k_rtt = (t_start.elapsed().as_micros() as f64 - k_send_us as f64) / 1000.0;
                    (kr, pr.clone(), pr.is_some(), kp, false, "pm_first_done", pm_send_us, k_send_us, 0.0, k_rtt)
                }
                Some(Begin::Pending) => {
                    let k_begun = self.exs[0].as_mut().and_then(|e| e.order_begin(&kq));
                    let k_send_us = t_start.elapsed().as_micros() as u64;
                    let t_pm_f = std::time::Instant::now();
                    let pr = self.exs[1].as_mut().and_then(|e| e.order_finish(&pq));
                    let pm_rtt = t_pm_f.elapsed().as_secs_f64() * 1000.0;
                    let (kr, kp) = match k_begun {
                        Some(Begin::Pending) => (self.exs[0].as_mut().and_then(|e| e.order_finish(&kq)), true),
                        Some(Begin::Done(r)) => (r, false),
                        None => (None, false),
                    };
                    let k_rtt = (t_start.elapsed().as_micros() as f64 - k_send_us as f64) / 1000.0;
                    (kr, pr, true, kp, true, "pm_first", pm_send_us, k_send_us, pm_rtt, k_rtt)
                }
            }
        } else {
            // Fallback (e.g. Kalshi-only split in test fakes): Kalshi begin -> PM order -> Kalshi finish
            let begun = match self.exs[0].as_mut() { Some(e) => e.order_begin(&kq), None => return false };
            let k_send_us = t_start.elapsed().as_micros() as u64;
            let k_pending = matches!(begun, Some(Begin::Pending));
            match begun {
                None => return false,
                Some(Begin::Done(r)) => (r, None, false, false, false, "k_first_done", 0, k_send_us, 0.0, 0.0),
                Some(Begin::Pending) => {
                    let t_pm = std::time::Instant::now();
                    let pr = if p2 > 0.0 { self.exs[1].as_mut().and_then(|e| e.order(&pq)) } else { None };
                    let pm_rtt = t_pm.elapsed().as_secs_f64() * 1000.0;
                    let t_k = std::time::Instant::now();
                    let kr = self.exs[0].as_mut().and_then(|e| e.order_finish(&kq));
                    let k_rtt = t_k.elapsed().as_secs_f64() * 1000.0;
                    (kr, pr, p2 > 0.0, k_pending, false, "k_first", k_send_us, k_send_us, pm_rtt, k_rtt)
                }
            }
        };
        if let Some(tl) = self.timing_log.as_mut() {
            tl(format!("TIMING {} order={} pm_send_us={} k_send_us={} pm_rtt_ms={:.2} k_rtt_ms={:.2}", id, dispatch_order, t_pm_send_us, t_k_send_us, t_pm_rtt_ms, t_k_rtt_ms));
        }
        for (v, st, side, px, r) in [(Venue::Kalshi, "leg1", &ks, a.l1.px, &k_res), (Venue::Pm, "leg2", &ps, p2, &p_res)] {
            if let Some(r) = r {
                let mut o = Rec::default();
                o.set("trade_id", Val::S(id.clone())); o.set("venue", Val::S(v.as_str().into())); o.set("stage", Val::S(st.into()));
                o.set("side", Val::S(side.clone())); o.set("price", Val::F(px)); o.set("qty", Val::F(a.qty));
                o.set("tif", Val::S(if v == Venue::Kalshi { Tif::Fok } else { Tif::Ioc }.as_str().into()));
                o.set("status", Val::S(r.status.clone())); o.set("filled", Val::F(r.filled_qty)); o.set("dispatch", Val::S("concurrent".into()));
                self.events.push(Event::Order(o));
            }
        }
        if k_pending || matches!(k_res, Some(_)) { self.last_order_t[Venue::Kalshi.idx()] = Some(t_eval); }
        if p_sent || p_pending { self.last_order_t[Venue::Pm.idx()] = Some(t_eval); }
        Self::book_res(&mut a, &k_res, Venue::Kalshi);
        Self::book_res(&mut a, &p_res, Venue::Pm);
        let kf = k_res.as_ref().map_or(0.0, |r| r.filled_qty);
        let pf = p_res.as_ref().map_or(0.0, |r| r.filled_qty);
        let k_unclear = k_pending && k_res.is_none() && self.exs[0].as_ref().map_or(false, |e| e.halted());
        let p_unclear = (p_sent || p_pending) && p_res.is_none() && self.exs[1].as_ref().map_or(false, |e| e.halted());
        let mut chase = self.cfg.chase_s;
        if let Some(cl) = self.cfg.chase_s_live { if cl != 0.0 && self.all_live() { chase = cl; } }
        if k_unclear || p_unclear {
            for e in self.exs.iter_mut().flatten() { e.halt(&format!("concurrent dispatch: unclear {} reply on {}; nothing more is sent for it", if k_unclear { "Kalshi" } else { "PM US" }, id)); }
            self.bump("concurrent_unclear_halt");
            a.q1 = kf;
            if kf > 0.0 { a.fill1_px = k_res.as_ref().and_then(|r| r.avg_price); a.fill1_t = Some(t_eval); }
            if pf > 0.0 { a.fills2.push((pf, p_res.as_ref().and_then(|r| r.avg_price).unwrap_or(p2), t_eval)); }
            a.naked = round((kf - pf).abs(), 6);
            a.stage = Stage::Done;
            self.finish(&mut a, "unclear_halt", t_eval, true);
            self.attempts[idx].1 = a;
            return true;
        }
        if kf > 0.0 {
            a.q1 = kf; a.fill1_px = k_res.as_ref().and_then(|r| r.avg_price); a.fill1_t = Some(t_eval);
            self.bp[Venue::Kalshi.idx()] -= k_res.as_ref().and_then(|r| r.cost_usd).unwrap_or_else(|| cash_needed(Venue::Kalshi, kf, a.l1.px, a.regime));
            if pf > 0.0 {
                // the PM fill is the hedge: its own unhedged entry (opened as an entry) closes now; Kalshi's stays until hedged
                if let Some(e) = self.exs[1].as_mut() { e.close_unhedged(&id); }
                let ap = p_res.as_ref().and_then(|r| r.avg_price).unwrap_or(p2);
                a.fills2.push((pf, ap, t_eval));
                self.bp[Venue::Pm.idx()] -= p_res.as_ref().and_then(|r| r.cost_usd).unwrap_or_else(|| cash_needed(Venue::Pm, pf, ap, a.regime));
            }
            a.chase_end = Some(t_eval + tm::from_secs_f(chase));
            a.limit2 = Some(self.break_even_limit(&a));
            if a.q1 - a.hedged_qty() <= 1e-9 { self.bump("concurrent_both_filled"); self.finish(&mut a, "hedged", t_eval, true); a.stage = Stage::Done; }
            else { self.bump("concurrent_kalshi_only"); a.stage = Stage::Leg2; a.due = t_eval; }
        } else if pf > 0.0 {
            // PM only: swap legs so leg 1 = the PM fill; the chase is a Kalshi IOC hedge, the unwind sells PM
            let ap = p_res.as_ref().and_then(|r| r.avg_price).unwrap_or(p2);
            let (k_leg, mut p_leg) = (a.l1.clone(), a.l2.clone());
            p_leg.px = ap;
            a.l1 = p_leg; a.l2 = k_leg;
            a.q1 = pf; a.fill1_px = Some(ap); a.fill1_t = Some(t_eval);
            self.bp[Venue::Pm.idx()] -= p_res.as_ref().and_then(|r| r.cost_usd).unwrap_or_else(|| cash_needed(Venue::Pm, pf, ap, a.regime));
            a.chase_end = Some(t_eval + tm::from_secs_f(chase));
            a.limit2 = Some(self.break_even_limit(&a));
            self.bump("concurrent_pm_only");
            a.stage = Stage::Leg2; a.due = t_eval;
        } else {
            a.stage = Stage::Done;
            self.bump("leg1_no_fill");
            self.finish(&mut a, "leg1_no_fill", t_eval, true);
        }
        self.attempts[idx].1 = a;
        true
    }

    /// leg_dispatch "pm_sequential": send PM US IOC first and wait for the fill before sending Kalshi IOC.
    /// If PM misses, Kalshi is never sent ($0 cost, 0 unwinds). If PM fills, legs swap (leg1 = PM, leg2 = Kalshi)
    /// and Kalshi IOC is sent immediately at the break-even limit.
    fn leg1_pm_sequential(&mut self, idx: usize, t_eval: Ts) -> bool {
        // The engine clock may predate actual submission. Also consult each client's
        // monotonic throttle and persisted last order time, including prior exits.
        let busy = [Venue::Pm, Venue::Kalshi].into_iter().any(|v| {
            !self.throttle_ok(v, t_eval) || self.exs[v.idx()].as_ref()
                .and_then(|e| e.entry_wait_ms()).is_some_and(|ms| ms > 0.0)
        });
        if busy {
            self.bump_busy(t_eval);
            // Handled without dispatch. False would invoke the Kalshi-first fallback.
            self.attempts[idx].1.stage = Stage::Done;
            return true;
        }
        let mut a = self.attempts[idx].1.clone();
        let (ks, ps) = (self.strs.s(a.l1.side).to_string(), self.strs.s(a.l2.side).to_string());
        let (kmk, pmk) = (self.market_of(&a, Venue::Kalshi), self.market_of(&a, Venue::Pm));
        let be_p2 = { let mut b = a.clone(); b.q1 = b.qty; let l = self.break_even_limit(&b); round((l * 100.0 + 1e-9).floor() / 100.0, 2) };
        let p2 = match self.cfg.pm_seq_max_slip_c {
            Some(slip_c) => {
                let cap = round(((a.l2.px + slip_c.max(0.0) / 100.0) * 100.0 - 1e-9).ceil() / 100.0, 2);
                be_p2.min(cap)
            }
            None => be_p2,
        };
        if p2 <= 0.0 { return false; }
        let id = a.id.clone();
        let pq = OrderReq { attempt_id: &id, m: a.m, market: pmk.as_deref(), stage: "leg1", side: &ps, yes: yes_no_of(&ps), price: p2, qty: a.qty, tif: Tif::Ioc,
            action: Action::Buy, purpose: Purpose::Entry, quote_t: Some(a.t0), entry_price: None, bbo: None };
        if crate::fill_probe::enabled() { crate::fill_probe::pair(&id, kmk.as_deref(), yes_no_of(&ks)); }
        let t_pm = std::time::Instant::now();
        let p_res = self.exs[1].as_mut().and_then(|e| e.order(&pq));
        let pm_rtt_ms = t_pm.elapsed().as_secs_f64() * 1000.0;
        if let Some(r) = &p_res {
            let mut o = Rec::default();
            o.set("trade_id", Val::S(id.clone())); o.set("venue", Val::S(Venue::Pm.as_str().into())); o.set("stage", Val::S("leg1".into()));
            o.set("side", Val::S(ps.clone())); o.set("price", Val::F(p2)); o.set("qty", Val::F(a.qty));
            o.set("tif", Val::S(Tif::Ioc.as_str().into()));
            o.set("status", Val::S(r.status.clone())); o.set("filled", Val::F(r.filled_qty)); o.set("dispatch", Val::S("pm_sequential".into()));
            self.events.push(Event::Order(o));
        }
        self.last_order_t[Venue::Pm.idx()] = Some(t_eval);
        Self::book_res(&mut a, &p_res, Venue::Pm);
        let p_unclear = p_res.is_none() && self.exs[1].as_ref().map_or(false, |e| e.halted());
        if p_unclear {
            for e in self.exs.iter_mut().flatten() { e.halt(&format!("pm_sequential dispatch: unclear PM US reply on {}; nothing more is sent for it", id)); }
            self.bump("pm_seq_unclear_halt");
            a.stage = Stage::Done;
            self.finish(&mut a, "unclear_halt", t_eval, true);
            self.attempts[idx].1 = a;
            return true;
        }
        let pf = p_res.as_ref().map_or(0.0, |r| r.filled_qty);
        let pm_send_us = p_res.as_ref().map_or(0, |r| r.send_us);
        let pm_rtt_logged = p_res.as_ref().filter(|r| r.rtt_ms > 0.0).map_or(pm_rtt_ms, |r| r.rtt_ms);
        if pf <= 0.0 {
            if let Some(tl) = self.timing_log.as_mut() {
                tl(format!("TIMING {} order=pm_seq_miss pm_send_us={} k_send_us=0 pm_rtt_ms={:.2} k_rtt_ms=0.00", id, pm_send_us, pm_rtt_logged));
            }
            self.bump("leg1_no_fill");
            self.bump("pm_seq_miss");
            a.stage = Stage::Done;
            self.finish(&mut a, "leg1_no_fill", t_eval, true);
            self.attempts[idx].1 = a;
            return true;
        }
        // PM filled: swap legs so leg1 = PM, leg2 = Kalshi
        let ap = p_res.as_ref().and_then(|r| r.avg_price).unwrap_or(p2);
        let (k_leg, mut p_leg) = (a.l1.clone(), a.l2.clone());
        let signal_pm_px = p_leg.px;
        p_leg.px = ap;
        a.l1 = p_leg; a.l2 = k_leg;
        a.q1 = pf; a.fill1_px = Some(ap); a.fill1_t = Some(t_eval);
        self.bp[Venue::Pm.idx()] -= p_res.as_ref().and_then(|r| r.cost_usd).unwrap_or_else(|| cash_needed(Venue::Pm, pf, ap, a.regime));
        let raw_k_be = self.break_even_limit(&a);
        let prior_k_cost = a.fills2.iter().map(|f| f.0 * f.1 + max_fee_for_cap(Venue::Kalshi, f.0, f.1)).sum::<f64>();
        let (k_qty, k_lim) = match clamp_hedge_for_cap(Venue::Kalshi, pf, raw_k_be, a.l2.px, prior_k_cost, self.cfg.leg_cap_usd) {
            Some((q, p)) => (q, p),
            None => (0.0, 0.0),
        };
        let (k_res, k_sent, k_rtt_ms) = if k_qty >= 1.0 && k_lim > 0.0 {
            let kq = OrderReq { attempt_id: &id, m: a.m, market: kmk.as_deref(), stage: "leg2", side: &ks, yes: yes_no_of(&ks), price: k_lim, qty: k_qty, tif: Tif::Ioc,
                action: Action::Buy, purpose: Purpose::Hedge, quote_t: Some(a.t0), entry_price: None, bbo: None };
            let t_k = std::time::Instant::now();
            let kr = self.exs[0].as_mut().and_then(|e| e.order(&kq));
            (kr, true, t_k.elapsed().as_secs_f64() * 1000.0)
        } else {
            (None, false, 0.0)
        };
        let k_send_us = k_res.as_ref().map_or(0, |r| r.send_us);
        let k_rtt_logged = k_res.as_ref().filter(|r| r.rtt_ms > 0.0).map_or(k_rtt_ms, |r| r.rtt_ms);
        if let Some(tl) = self.timing_log.as_mut() {
            tl(format!("TIMING {} order=pm_seq_hit pm_send_us={} k_send_us={} pm_rtt_ms={:.2} k_rtt_ms={:.2}", id, pm_send_us, k_send_us, pm_rtt_logged, k_rtt_logged));
            if self.cfg.execution_diagnostics {
                tl(format!("ENTRY_FILL {} signal_px={} signal_size={} requested={} pm_limit={} filled={} avg={} k_dispatch={} k_qty={} k_limit={} k_filled={:?}",
                    id, signal_pm_px, a.l1.size, a.qty, p2, pf, ap, k_sent, k_qty, k_lim, k_res.as_ref().map(|r|r.filled_qty)));
            }
        }
        if let Some(r) = &k_res {
            let mut o = Rec::default();
            o.set("trade_id", Val::S(id.clone())); o.set("venue", Val::S(Venue::Kalshi.as_str().into())); o.set("stage", Val::S("leg2".into()));
            o.set("side", Val::S(ks.clone())); o.set("price", Val::F(k_lim)); o.set("qty", Val::F(k_qty));
            o.set("tif", Val::S(Tif::Ioc.as_str().into()));
            o.set("status", Val::S(r.status.clone())); o.set("filled", Val::F(r.filled_qty)); o.set("dispatch", Val::S("pm_sequential".into()));
            self.events.push(Event::Order(o));
        }
        if k_sent { self.last_order_t[Venue::Kalshi.idx()] = Some(t_eval); }
        Self::book_res(&mut a, &k_res, Venue::Kalshi);
        let k_unclear = k_sent && k_res.is_none() && self.exs[0].as_ref().map_or(false, |e| e.halted());
        if k_unclear {
            let k_pos = self.exs[0].as_mut().and_then(|e| e.position(kmk.as_deref()));
            if matches!(k_pos, Some(p) if p.abs() <= 1e-9) {
                let pm_side = a.l1.side;
                let out = self.live_exit(Venue::Pm, &mut a, pm_side, pf, ap, None);
                if out.0 > 0.0 {
                    if out.4 <= 1e-9 { if let Some(e) = self.exs[1].as_mut() { e.close_unhedged(&id); } }
                    let (cash_loss, proj_loss, fee_cash, est_rebate) = Self::unwind_accounting(
                        Venue::Pm, a.regime, pf, ap, a.entry_fee_charged[Venue::Pm.idx()], out.0, out.1, out.2, out.6,
                    );
                    let sell_px = round(out.3.unwrap_or(0.0), 4);
                    self.bp[Venue::Pm.idx()] += out.1;
                    let d = tm::date_str(t_eval);
                    self.day(&d).realized -= cash_loss;
                    if cash_loss > 0.0 { if let Some(e) = self.exs[1].as_mut() { e.record_pnl(-cash_loss); } }
                    a.unwind = Some(Unwind { qty: out.0, px: Some(sell_px), src: "live_exit".into(), loss: round(cash_loss.max(0.0), 4), pnl: round(-cash_loss, 4), fee_cash: round(fee_cash, 4), est_rebate: round(est_rebate, 4), confirmed_rebate: 0.0, projected_loss: round(proj_loss.max(0.0), 4) });
                    self.bump("pm_seq_unclear_unwound");
                }
                a.naked = round(out.4, 6);
            } else {
                a.naked = pf;
            }
            for e in self.exs.iter_mut().flatten() { e.halt(&format!("pm_sequential dispatch: unclear Kalshi reply on {}; nothing more is sent for it", id)); }
            self.bump("pm_seq_unclear_halt");
            a.stage = Stage::Done;
            self.finish(&mut a, "unclear_halt", t_eval, true);
            self.attempts[idx].1 = a;
            return true;
        }
        let kf = k_res.as_ref().map_or(0.0, |r| r.filled_qty);
        if kf > 0.0 {
            let k_ap = k_res.as_ref().and_then(|r| r.avg_price).unwrap_or(k_lim);
            a.fills2.push((kf, k_ap, t_eval));
            self.bp[Venue::Kalshi.idx()] -= k_res.as_ref().and_then(|r| r.cost_usd).unwrap_or_else(|| cash_needed(Venue::Kalshi, kf, k_ap, a.regime));
        }
        let mut chase = self.cfg.chase_s;
        if let Some(cl) = self.cfg.chase_s_live { if cl != 0.0 && self.all_live() { chase = cl; } }
        a.chase_end = Some(t_eval + tm::from_secs_f(chase));
        a.limit2 = Some(self.break_even_limit(&a));
        let rem_after = a.q1 - a.hedged_qty();
        if rem_after <= 1e-9 {
            if let Some(e) = self.exs[1].as_mut() { e.close_unhedged(&id); }
            self.bump("pm_seq_both_filled");
            self.finish(&mut a, "hedged", t_eval, true);
            a.stage = Stage::Done;
        } else if rem_after < exit_lot(Venue::Kalshi) - 1e-9 {
            // Sub-1.0 PM partial fill cannot be hedged on whole-contract Kalshi; unwind immediately without burning chase time.
            self.bump("pm_seq_sublot_unwind");
            a.stage = Stage::Unwind;
            a.due = t_eval;
        } else {
            self.bump("pm_seq_pm_only");
            a.stage = Stage::Leg2;
            a.due = t_eval;
        }
        self.attempts[idx].1 = a;
        true
    }

    /// When live_hedge_vs_unwind is on, allow paying up on leg 2 whenever the resulting hedged loss is at least 0.5c/contract
    /// smaller than unwinding leg 1 into its live bid (still clamped to unwind_cap_usd and leg_cap_usd).
    fn effective_hedge_limit(&mut self, a: &Attempt, rem: f64, lim2: f64, reference: &mut (Option<f64>, Option<f64>)) -> f64 {
        if !self.cfg.live_hedge_vs_unwind || rem <= 0.0 { return lim2; }
        let now = self.exs[a.l1.venue.idx()].as_ref().map(|e| e.now_wall()).unwrap_or(0.0);
        let yes = yes_no_of(self.strs.s(a.l1.side)) == Some(true);
        let live_id = match a.l1.venue {
            Venue::Kalshi => a.ids_k.or_else(|| self.match_meta.get(&a.m).and_then(|x| x.1)),
            Venue::Pm => a.ids_pm.or_else(|| self.match_meta.get(&a.m).and_then(|x| x.2)),
            _ => None,
        };
        let wb = self.bbo_live.as_mut().and_then(|f| f(&self.strs, a.l1.venue, live_id));
        let age_ms = wb.as_ref().and_then(|b| b.ts).map(|t| (now - t) * 1000.0);
        let bound = self.cfg.hedge_exit_quote_max_age_ms.map(|ms| ms.min(10_000));
        let exit_bid = retry_exit_bid(wb, yes, age_ms, bound, || {
            let opp = self.sinfo(a.l1.side).1?;
            self.quotes.get(&(a.m, a.l1.venue, opp)).map(|q| round(1.0 - q.0, 4))
        });
        *reference = (age_ms, exit_bid);
        let exit_bid = match exit_bid { Some(b) if b > 0.0 && b < 1.0 => b, _ => return lim2 };
        let entry1 = a.fill1_px.unwrap_or(a.l1.px);
        let buy_fee1 = fees::fee_per_contract_unrounded(a.l1.venue, entry1, a.regime);
        let sell_fee1 = fees::fee_per_contract_unrounded(a.l1.venue, exit_bid, a.regime);
        let uw_loss = (entry1 + buy_fee1) - (exit_bid - sell_fee1);
        if uw_loss <= 0.0 { return lim2; }
        let start_c = ((lim2 * 100.0 + 1e-9).floor() as i64).max(1);
        let prior_l2_cost: f64 = a.fills2.iter().map(|f| f.0 * f.1 + max_fee_for_cap(a.l2.venue, f.0, f.1)).sum();
        let mut best = lim2;
        for c_i in start_c..=99 {
            let cand = round(c_i as f64 / 100.0, 2);
            let h_fee2 = fees::fee_per_contract_unrounded(a.l2.venue, cand, a.regime);
            let h_loss = (entry1 + buy_fee1 + cand + h_fee2) - 1.0;
            let rem_cap_cost = rem * cand + max_fee_for_cap(a.l2.venue, rem, cand);
            if h_loss <= uw_loss - 0.005 + 1e-12
                && h_loss * rem <= self.cfg.unwind_cap_usd + 1e-9
                && prior_l2_cost + rem_cap_cost <= self.cfg.leg_cap_usd + 1e-9
                && prior_l2_cost + rem * cand <= self.cfg.leg_cap_usd + 1e-9
            {
                best = cand;
            } else {
                break;
            }
        }
        best.max(lim2)
    }

    fn leg2_exec(&mut self, idx: usize, row: Option<&Row>, t_eval: Ts, md: ExecMode) {
        let c = self.cfg.clone();
        let mut a = self.attempts[idx].1.clone();
        let v2 = a.l2.venue;
        let mut rem = a.q1 - a.hedged_qty();
        let q = row.and_then(|r| r.leg(v2, a.l2.side));
        let lim2 = a.limit2.unwrap_or(0.0);
        let ce = a.chase_end.unwrap();
        let qok = matches!(q, Some((Some(p), Some(s))) if p <= lim2 + 1e-9 && s != 0.0);
        let sendable = t_eval <= ce && self.throttle_ok(v2, t_eval) && qok;
        if md != ExecMode::Live {
            let mut row2 = row;
            if sendable {
                let (p, s) = (q.unwrap().0.unwrap(), q.unwrap().1.unwrap());
                let k = rem.min((s * c.size_haircut + 1e-9).floor());
                if k > 0.0 {
                    let res = self.send(v2, &a, "leg2", a.l2.side, p, k, Tif::Ioc, Action::Buy, Purpose::Hedge, row.map(|r| r.t), None, None);
                    if res.is_none() { row2 = None; }
                }
            }
            return self.step(idx, row2, t_eval);
        }
        let h_int = c.hedge_interval_s.unwrap_or(c.attempt_interval_s);
        if t_eval > ce { a.stage = Stage::Unwind; a.due = ce; self.attempts[idx].1 = a; return; }
        if !self.hedge_throttle_ok(v2, t_eval) { a.due = self.last_order_t[v2.idx()].unwrap() + tm::from_secs_f(h_int); self.attempts[idx].1 = a; return; }
        let mut reference = (None, None);
        let eff_lim = self.effective_hedge_limit(&a, rem, lim2, &mut reference);
        let live_q = q.or_else(|| self.quotes.get(&(a.m, v2, a.l2.side)).map(|x| (Some(x.0), Some(x.1))));
        // live_hedge_skip_moved: avoid wasting the 1/s venue budget (and starving other chases) when the live book moved past eff_lim
        if c.live_hedge_skip_moved && c.live_hedge_price == "limit" {
            let book_ok = matches!(live_q, Some((Some(p), Some(s))) if p <= eff_lim + 1e-9 && s > 0.0);
            if !book_ok {
                if let Some(early_s) = c.hedge_early_unwind_s {
                    if early_s > 0.0 {
                        if let Some(t1) = a.fill1_t {
                            if t_eval - t1 >= tm::from_secs_f(early_s) {
                                self.bump("hedge_early_unwind");
                                a.stage = Stage::Unwind;
                                a.due = t_eval;
                                self.attempts[idx].1 = a;
                                return;
                            }
                        }
                    }
                }
                self.bump("skip_hedge_book_moved");
                a.due = t_eval;
                self.attempts[idx].1 = a;
                return;
            }
        }
        let mut sendable = qok;
        let mut px2 = q.and_then(|x| x.0);
        if c.live_hedge_price == "limit" {
            sendable = true;
            let live_ask = live_q.and_then(|x| x.0);
            px2 = if eff_lim > lim2 + 1e-9 && matches!(live_ask, Some(p) if p > lim2 - 1e-9 && p <= eff_lim + 1e-9) {
                live_ask.map(|p| round(p, 2))
            } else {
                Some(round((lim2 * 100.0 + 1e-9).floor() / 100.0, 2))
            };
        }
        let lot2 = exit_lot(v2);
        let send = round((rem / lot2 + 1e-6).floor() * lot2, 2);
        if send < lot2 - 1e-9 { a.stage = Stage::Unwind; a.due = t_eval; self.attempts[idx].1 = a; return; }
        if let Some(p2) = px2 {
            let prior_l2_cost: f64 = a.fills2.iter().map(|f| f.0 * f.1 + max_fee_for_cap(v2, f.0, f.1)).sum();
            let min_ask = live_q.and_then(|x| x.0).unwrap_or(a.l2.px);
            let clamped = if v2 == Venue::Kalshi {
                clamp_hedge_for_cap(v2, send, p2, min_ask, prior_l2_cost, c.leg_cap_usd)
            } else {
                Some((send, p2))
            };
            let (send_q, send_p) = match clamped {
                Some((q, p)) if sendable && p > 0.0 => (q, p),
                _ => {
                    self.bump("skip_hedge_cap");
                    let nxt = t_eval + tm::from_secs_f(h_int);
                    if nxt > ce { a.stage = Stage::Unwind; a.due = ce; } else { a.due = nxt; }
                    self.attempts[idx].1 = a;
                    return;
                }
            };
            self.last_order_t[v2.idx()] = Some(t_eval);
            a.attempts2 += 1;
            let res = self.send(v2, &a, "leg2", a.l2.side, send_p, send_q, Tif::Ioc, Action::Buy, Purpose::Hedge, Some(row.map(|r| r.t).unwrap_or(t_eval)), None, None);
            if self.cfg.execution_diagnostics {
                if let Some(tl) = self.timing_log.as_mut() {
                    tl(format!("HEDGE_ATTEMPT {} n={} ws_age_ms={:?} exit_bid={:?} break_even={} effective={} book={:?} limit={} qty={} filled={:?} avg={:?}",
                        a.id, a.attempts2, reference.0, reference.1, lim2, eff_lim, live_q, send_p, send_q,
                        res.as_ref().map(|r| r.filled_qty), res.as_ref().and_then(|r| r.avg_price)));
                }
            }
            Self::book_res(&mut a, &res, v2);
            if let Some(r) = res { if r.filled_qty > 0.0 {
                let k = r.filled_qty;
                let ap = r.avg_price.unwrap_or(send_p);
                a.fills2.push((k, ap, t_eval));
                self.bp[v2.idx()] -= r.cost_usd.unwrap_or_else(|| cash_needed(v2, k, ap, a.regime));
                rem -= k;
            } }
        }
        if rem <= 1e-9 { self.finish(&mut a, "hedged", t_eval, true); a.stage = Stage::Done; self.attempts[idx].1 = a; return; }
        let nxt = t_eval + tm::from_secs_f(h_int);
        if nxt > ce { a.stage = Stage::Unwind; a.due = ce; } else { a.due = nxt; }
        self.attempts[idx].1 = a;
    }

    fn plan_unwind(&mut self, a: &Attempt, rem: f64, t_eval: Ts) -> (f64, &'static str, Option<Ts>, f64, f64, f64, f64) {
        let (sell_px, src, qt) = self.plan_sell_px(a, t_eval);
        let entry_px = a.fill1_px.unwrap_or(a.l1.px);
        let entry_per = entry_px + fees::fee(a.l1.venue, a.q1, entry_px, a.regime, false) / a.q1;
        let (mut k_sell, mut loss) = (0.0, 0.0);
        let mut k = rem.trunc();
        while k >= 1.0 {
            let proceeds = k * sell_px - fees::fee(a.l1.venue, k, sell_px, a.regime, false);
            let ls = k * entry_per - proceeds;
            if ls <= self.cfg.unwind_cap_usd + 1e-9 { k_sell = k; loss = ls; break; }
            k -= 1.0;
        }
        (sell_px, src, qt, entry_px, entry_per, k_sell, loss)
    }

    fn unwind_dry(&mut self, idx: usize, rem: f64, t_eval: Ts) {
        let a = self.attempts[idx].1.clone();
        let (sell_px, _src, qt, entry_px, _, k_sell, _) = self.plan_unwind(&a, rem, t_eval);
        if k_sell > 0.0 {
            let res = self.send(a.l1.venue, &a, "unwind", a.l1.side, sell_px, k_sell, Tif::Ioc, Action::Sell, Purpose::Unwind, Some(qt.unwrap_or(t_eval)), Some(entry_px), None);
            if res.is_none() { return self.unwind(idx, rem, t_eval, Some(-1.0)); }
        }
        self.unwind(idx, rem, t_eval, None)
    }

    /// executor.live_exit: IOC sells 1,2,3 ticks under the client's cached bid, 1/s, within unwind_max_s and the caps.
    fn live_exit(&mut self, v: Venue, a: &mut Attempt, side: u32, held: f64, entry_px: f64, max_loss: Option<f64>) -> (f64, f64, f64, Option<f64>, f64, usize, f64) {
        let yes = yes_no_of(self.strs.s(side)) == Some(true);
        let lot = exit_lot(v);
        let mut left = round((held / lot + 1e-6).floor() * lot, 2);
        let tick = 0.01;
        let (mut sold, mut gross, mut fees_cash, mut est_rebate) = (0.0, 0.0, 0.0, 0.0);
        let mk = self.market_of(a, v);
        let n = self.cfg.unwind_steps;
        let max_s = self.cfg.unwind_max_s;
        let gap = self.cfg.unwind_recheck_s.unwrap_or(0.5);
        let t0 = self.exs[v.idx()].as_ref().map(|e| e.now_wall()).unwrap_or(0.0);
        let (mut i, mut steps) = (0u32, 0usize);
        let mut exit_reason: &'static str = "steps_exhausted";
        let mut last_rf: Option<f64> = None;
        let mut last_px: Option<f64> = None;
        let mut no_ref = 0u32;
        let mono0 = std::time::Instant::now();
        while i < n {
            let now = self.exs[v.idx()].as_ref().map(|e| e.now_wall()).unwrap_or(0.0);
            if left < lot - 1e-9 { exit_reason = "left_below_lot"; break; }
            // r20: once a missing-bid retry has backed off with a real sleep, also honour unwind_max_s on the monotonic clock.
            if now - t0 > max_s || (no_ref > 0 && mono0.elapsed().as_secs_f64() > max_s) { exit_reason = "deadline_exceeded"; break; }
            let b = {
                let live_id = match v { Venue::Kalshi => a.ids_k.or_else(|| self.match_meta.get(&a.m).and_then(|x| x.1)), Venue::Pm => a.ids_pm.or_else(|| self.match_meta.get(&a.m).and_then(|x| x.2)), _ => None };
                // The WS price is only trusted for the first sell: after a missed sell it may be stale (the WS stalls while an
                // order POST blocks), so retries re-read the exchange order book instead.
                let ws_bbo = if steps == 0 {
                    if let Some(f) = self.bbo_live.as_mut() {
                        f(&self.strs, v, live_id).filter(|wb| wb.ts.map_or(false, |t| now - t <= 10.0))
                    } else { None }
                } else { None };
                // r20: a fresh WS top whose exit-side price is missing (e.g. no Yes bid) is not a usable reference;
                // fall back to the REST book on this step instead of aborting with missing_ref_px.
                let ws_bbo = ws_bbo.filter(|wb| if yes { wb.bid.is_some() } else { wb.ask.is_some() });
                match ws_bbo {
                    Some(wb) => wb,
                    None => match self.exs[v.idx()].as_mut().unwrap().bbo(mk.as_deref()) { Ok(b) => b, Err(_) => { exit_reason = "bbo_read_err"; break } },
                }
            };
            let rf = if yes { b.bid } else { b.ask.map(|x| round(1.0 - x, 4)) };
            let rf = match rf {
                Some(x) => x,
                None => {
                    // r20: still no exit-side bid after the REST fallback: retry on a later unwind step (bounded by
                    // unwind_steps and unwind_max_s, with the normal step backoff) instead of aborting on step 0.
                    exit_reason = "missing_ref_px";
                    no_ref += 1;
                    if i + no_ref >= n { break; }
                    let now = self.exs[v.idx()].as_ref().map(|e| e.now_wall()).unwrap_or(0.0);
                    let left_s = max_s - (now - t0).max(mono0.elapsed().as_secs_f64());
                    if left_s <= 0.0 { exit_reason = "deadline_exceeded"; break; }
                    std::thread::sleep(std::time::Duration::from_secs_f64(gap.max(0.0).min(left_s)));
                    continue;
                }
            };
            last_rf = Some(rf);
            let tick_offset = if self.cfg.unwind_start_at_bid { i } else { i + 1 };
            let px = round((rf - tick * tick_offset as f64).max(0.01), 2);
            last_px = Some(px);
            if let Some(ml) = max_loss { if (entry_px - px) * left > ml + 1e-9 { exit_reason = "max_loss_cap"; break; } }
            let res = self.send(v, a, "unwind", side, px, left, Tif::Ioc, Action::Sell, Purpose::Unwind, None, Some(entry_px), Some(b));
            Self::book_res_kind(a, &res, v, false);
            steps += 1;
            match res {
                None => {
                    let now = self.exs[v.idx()].as_ref().map(|e| e.now_wall()).unwrap_or(0.0);
                    if now - t0 + gap > max_s { exit_reason = "res_none_deadline"; break; }
                    let vh = self.exs[v.idx()].as_mut().unwrap().position(mk.as_deref()).map(|p| if yes { p } else { -p });
                    if let Some(vh) = vh { if vh >= lot - 1e-9 { left = round(left.min((vh / lot + 1e-6).floor() * lot), 2); } }
                    continue;
                }
                Some(r) => {
                    i += 1;
                    if r.filled_qty > 0.0 {
                        sold += r.filled_qty;
                        gross += r.filled_qty * r.avg_price.unwrap_or(0.0);
                        let fc = r.fee_charged;
                        let fn_est = r.fee_net_expected.unwrap_or(fc);
                        fees_cash += fc;
                        est_rebate += (fc - fn_est).max(0.0);
                        left = round(left - r.filled_qty, 4);
                    }
                }
            }
        }
        let elapsed_s = (self.exs[v.idx()].as_ref().map(|e| e.now_wall()).unwrap_or(t0) - t0).max(0.0);
        if let Some(tl) = self.timing_log.as_mut() {
            tl(format!(
                "UNWIND_EXIT {} venue={} reason={} step={}/{} sold={} left={} rf={:?} px={:?} elapsed_s={:.3}/{:.1}",
                a.id, v.as_str(), exit_reason, steps, n, round(sold, 4), round(left, 4), last_rf, last_px, elapsed_s, max_s
            ));
        }
        (round(sold, 6), round(gross - fees_cash, 6), round(fees_cash, 6), if sold != 0.0 { Some(gross / sold) } else { None }, left, steps, round(est_rebate, 6))
    }

    fn unwind_live(&mut self, idx: usize, rem: f64, t_eval: Ts) {
        let mut a = self.attempts[idx].1.clone();
        let v1 = a.l1.venue;
        let qh = a.hedged_qty();
        let lot1 = exit_lot(v1);
        let v2 = a.l2.venue;
        if qh > 1e-9 && rem - (rem / lot1 + 1e-6).floor() * lot1 > 1e-9 && self.ex_mode(v2) == Some(ExecMode::Live) && self.cfg.full_exit_on_sublot {
            return self.full_exit_live(idx, t_eval);
        }
        a.stage = Stage::Done;
        let (mut sell_px, mut src, _qt, entry_px, _entry_per, _k, _) = self.plan_unwind(&a, rem, t_eval);
        let (mut sold, side) = (0.0, a.l1.side);
        let out = self.live_exit(v1, &mut a, side, rem, entry_px, None);
        if out.0 > 0.0 && out.4 <= 1e-9 { if let Some(e) = self.exs[v1.idx()].as_mut() { e.close_unhedged(&a.id); } }
        if out.0 > 0.0 {
            sold = out.0;
            let (cash_loss, proj_loss, fee_cash, est_rebate) = Self::unwind_accounting(
                v1, a.regime, a.q1, entry_px, a.entry_fee_charged[v1.idx()], sold, out.1, out.2, out.6,
            );
            sell_px = round(out.3.unwrap_or(0.0), 4);
            src = "live_exit";
            self.bp[v1.idx()] += out.1;
            let d = tm::date_str(t_eval);
            self.day(&d).realized -= cash_loss;
            if cash_loss > 0.0 { if let Some(e) = self.exs[v1.idx()].as_mut() { e.record_pnl(-cash_loss); } }
            self.bump("unwinds");
            a.unwind = Some(Unwind {
                qty: sold,
                px: Some(sell_px),
                src: src.into(),
                loss: round(cash_loss.max(0.0), 4),
                pnl: round(-cash_loss, 4),
                fee_cash: round(fee_cash, 4),
                est_rebate: round(est_rebate, 4),
                confirmed_rebate: 0.0,
                projected_loss: round(proj_loss.max(0.0), 4),
            });
        } else {
            a.unwind = Some(Unwind { qty: 0.0, px: Some(sell_px), src: src.into(), ..Default::default() });
        }
        a.naked = if rem - sold > 1e-9 { round(rem - sold, 6) } else { 0.0 };
        if a.naked != 0.0 { self.bump("naked_held"); }
        let mut outcome = if a.hedged_qty() == 0.0 { "unwound".to_string() } else { "partial_hedged_unwound".to_string() };
        if a.naked != 0.0 { outcome.push_str("+naked"); }
        self.bump("leg2_missed");
        let mut rec = self.finish(&mut a, &outcome, t_eval, false);
        let mk = self.check_halt(t_eval, &a.id, &tm::date_str(a.t0));
        rec.set("would_halt_gross", Val::S(mk.map(|m| m.0).unwrap_or_default()));
        self.events.push(Event::Trade(rec));
        self.attempts[idx].1 = a;
    }

    /// pt128e: sell ALL of leg 1, then (only once flat) the partial hedge; both exits share one unwind cap.
    fn full_exit_live(&mut self, idx: usize, t_eval: Ts) {
        let mut a = self.attempts[idx].1.clone();
        let (v1, v2) = (a.l1.venue, a.l2.venue);
        a.stage = Stage::Done;
        let q1 = a.q1;
        let qh = a.hedged_qty();
        let l2cost: f64 = a.fills2.iter().map(|f| f.0 * f.1).fold(0.0, |x, y| x + y);
        let entry1 = a.fill1_px.unwrap_or(a.l1.px);
        let entry2 = l2cost / qh;
        let cap = self.cfg.unwind_cap_usd;
        let (s1, s2) = (a.l1.side, a.l2.side);
        let o1 = self.live_exit(v1, &mut a, s1, q1, entry1, Some(cap));
        let (loss1, proj1, fee_cash1, est_reb1) = if o1.0 != 0.0 {
            Self::unwind_accounting(v1, a.regime, q1, entry1, a.entry_fee_charged[v1.idx()], o1.0, o1.1, o1.2, o1.6)
        } else { (0.0, 0.0, 0.0, 0.0) };
        let o2 = if o1.4 <= 1e-9 { Some(self.live_exit(v2, &mut a, s2, qh, entry2, Some((cap - loss1.max(0.0)).max(0.0)))) } else { None };
        let (loss2, proj2, fee_cash2, est_reb2) = match &o2 {
            Some(o) if o.0 != 0.0 => Self::unwind_accounting(v2, a.regime, qh, entry2, a.entry_fee_charged[v2.idx()], o.0, o.1, o.2, o.6),
            _ => (0.0, 0.0, 0.0, 0.0),
        };
        let hedge_left = o2.as_ref().map(|o| o.4).unwrap_or(qh);
        self.bp[v1.idx()] += o1.1;
        if let Some(o) = &o2 { self.bp[v2.idx()] += o.1; }
        let tot = loss1 + loss2;
        let tot_proj = proj1 + proj2;
        let d = tm::date_str(t_eval);
        self.day(&d).realized -= tot;
        if loss1 > 0.0 { if let Some(e) = self.exs[v1.idx()].as_mut() { e.record_pnl(-loss1); } }
        if loss2 > 0.0 { if let Some(e) = self.exs[v2.idx()].as_mut() { e.record_pnl(-loss2); } }
        let (flat1, flat2) = (o1.4 <= 1e-9, hedge_left <= 1e-9);
        if flat1 { if let Some(e) = self.exs[v1.idx()].as_mut() { e.close_unhedged(&a.id); } }
        if flat1 && !flat2 { if let Some(e) = self.exs[v2.idx()].as_mut() { e.open_unhedged(&format!("{}-hedge", a.id), hedge_left * entry2); } }
        if o1.0 != 0.0 || o2.as_ref().map_or(false, |o| o.0 != 0.0) { self.bump("unwinds"); }
        a.unwind = Some(Unwind { qty: o1.0, px: o1.3.map(|x| round(x, 4)), src: "full_exit".into(), loss: round(tot.max(0.0), 4), pnl: round(-tot, 4), fee_cash: round(fee_cash1 + fee_cash2, 4), est_rebate: round(est_reb1 + est_reb2, 4), confirmed_rebate: 0.0, projected_loss: round(tot_proj.max(0.0), 4) });
        a.naked = if flat1 { if !flat2 { round(hedge_left, 6) } else { 0.0 } } else { round((q1 - o1.0 - qh).max(0.0), 6) };
        if a.naked != 0.0 { self.bump("naked_held"); }
        self.bump("leg2_missed");
        let outcome = format!("partial_hedged_full_exit{}", if a.naked != 0.0 || !flat1 { "+naked" } else { "" });
        a.hedge_sellback_qty = Some(o2.as_ref().map(|o| o.0).unwrap_or(0.0));
        let mut rec = self.finish(&mut a, &outcome, t_eval, false);
        if flat1 && flat2 {
            let id = a.id.clone();
            self.positions.retain(|p| p.trade_id != id);
            rec.set("expected_pnl", Val::F(round(-tot, 4)));
            if rec.get("expected_pnl_alt011") != Some(&Val::S(String::new())) { rec.set("expected_pnl_alt011", Val::F(round(-tot, 4))); }
        }
        rec.set("hedge_sellback_qty", Val::F(a.hedge_sellback_qty.unwrap_or(0.0)));
        let mk = self.check_halt(t_eval, &a.id, &tm::date_str(a.t0));
        rec.set("would_halt_gross", Val::S(mk.map(|m| m.0).unwrap_or_default()));
        self.events.push(Event::Trade(rec));
        self.attempts[idx].1 = a;
    }

    /// Drop per-match memory for markets that settled > keep_hours ago (bounded RAM).
    pub fn gc(&mut self, keep_hours: f64) -> usize {
        let clock = match self.clock { Some(c) => c, None => return 0 };
        let open: FxHashSet<u32> = self.positions.iter().map(|p| p.m).chain(self.attempts.iter().map(|x| x.0)).collect();
        let cut = clock - tm::from_secs_f(keep_hours * 3600.0);
        let dead: Vec<u32> = self.last_row.iter().filter(|(m, r)| !open.contains(m) && r.start.map_or(false, |s| s < cut)).map(|(m, _)| *m).collect();
        for m in &dead { self.last_row.remove(m); self.in_episode.remove(m); self.miss_until.remove(m); self.miss_counted.remove(m); }
        if !dead.is_empty() { let ds: FxHashSet<u32> = dead.iter().copied().collect(); self.quotes.retain(|k, _| !ds.contains(&k.0)); self.quote_since.retain(|k, _| !ds.contains(&k.0)); self.price_since.retain(|k, _| !ds.contains(&k.0)); }
        dead.len()
    }

    pub fn take_events(&mut self) -> Vec<Event> { std::mem::take(&mut self.events) }
    pub fn _unused(&self) -> i64 { MS }
}

#[cfg(test)]
mod phase1_tests {
    use super::*;

    #[test]
    fn favorable_fill_clamps_hedge_under_2_dollar_cap() {
        // Replay of trade 20261218224807723-0083: PM filled 3x @ $0.31 (better than $0.32 limit),
        // lifting Kalshi break-even ceiling to $0.67/$0.68 (where 3x + max_fee exceeds $2.00).
        let (q, px) = clamp_hedge_for_cap(Venue::Kalshi, 3.0, 0.67, 0.64, 0.0, 2.0).expect("must clamp, not refuse");
        assert_eq!(q, 3.0);
        let cost = q * px + max_fee_for_cap(Venue::Kalshi, q, px);
        assert!(cost <= 2.0 + 1e-9, "cost {} exceeded $2.00 cap", cost);
        assert!(px >= 0.64 && px <= 0.66, "unexpected clamped px {}", px);
    }

    #[test]
    fn clamp_hedge_respects_cumulative_partial_fills() {
        // Already spent $1.25 fee-inclusive on prior leg-2 partial fills -> only $0.75 remains under $2.00 cap.
        // Reachable ask is $0.50 -> must reduce qty from 3 to 1 rather than dropping price below $0.50.
        let (q, px) = clamp_hedge_for_cap(Venue::Kalshi, 3.0, 0.50, 0.50, 1.25, 2.0).expect("should reduce qty");
        let rem_cost = q * px + max_fee_for_cap(Venue::Kalshi, q, px);
        assert!(1.25 + rem_cost <= 2.0 + 1e-9, "cumulative cost {} exceeded $2.00", 1.25 + rem_cost);
        assert_eq!(q, 1.0, "expected qty reduced from 3 to 1 to fit $0.75 remaining cap");
        assert_eq!(px, 0.50);
    }

    #[test]
    fn clamp_hedge_returns_none_when_cap_exhausted() {
        assert_eq!(clamp_hedge_for_cap(Venue::Kalshi, 2.0, 0.50, 0.50, 2.0, 2.0), None);
        assert_eq!(clamp_hedge_for_cap(Venue::Kalshi, 2.0, 0.005, 0.005, 0.0, 2.0), None);
    }
}


#[cfg(test)]
mod phase1c_accounting {
    use super::*;
    #[test]
    fn explicit_zero_commission_is_zero() {
        let x=Engine::unwind_accounting(Venue::Pm,Regime::Promo,4.0,0.50,0.0,4.0,1.90,0.0,0.0);
        assert!((x.0-0.10).abs()<1e-8 && x.2.abs()<1e-8,"{x:?}");
    }
    #[test]
    fn kalshi_has_no_implied_rebate() {
        let x=Engine::unwind_accounting(Venue::Kalshi,Regime::Promo,1.0,0.50,0.02,1.0,0.45,0.0,0.0);
        assert!((x.0-x.1).abs()<1e-8 && x.3.abs()<1e-8,"{x:?}");
    }
}


fn retry_exit_bid(wb: Option<Bbo>, yes: bool, age_ms: Option<f64>, bound: Option<u32>,
                  fallback: impl FnOnce() -> Option<f64>) -> Option<f64> {
    let ok = match bound {
        Some(ms) => age_ms.is_some_and(|a| (0.0..=f64::from(ms)).contains(&a)),
        None => age_ms.is_some_and(|a| a <= 10_000.0),
    };
    let bid = wb.filter(|_| ok).and_then(|b| if yes { b.bid } else { b.ask.map(|x| round(1.0 - x, 4)) });
    if bound.is_some() { bid } else { bid.or_else(fallback) }
}

#[test]
fn v112_retry_quote_guard() {
    let book = || Some(Bbo { bid: Some(0.4), ask: Some(0.45), ts: Some(1.0) });
    for age in [None, Some(-0.1), Some(251.0), Some(f64::NAN)] {
        assert_eq!(retry_exit_bid(book(), true, age, Some(250), || panic!("cached quote")), None);
    }
    assert_eq!(retry_exit_bid(book(), false, Some(250.0), Some(250), || None), Some(0.55));
    assert_eq!(retry_exit_bid(None, true, None, Some(250), || Some(0.8)), None);
    assert_eq!(retry_exit_bid(None, true, None, None, || Some(0.8)), Some(0.8));
}


#[cfg(test)]
mod r20_live_exit_tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;

    /// Scripted venue: WS top and REST book are supplied per call; unwind sells fill fully and advance the wall by sell_s.
    struct ScriptExec {
        wall: Rc<Cell<f64>>,
        rest: Rc<RefCell<Vec<Bbo>>>,
        rest_calls: Rc<Cell<u32>>,
        sells: Rc<RefCell<Vec<(f64, f64)>>>,
        sell_s: f64,
    }
    impl VenueExec for ScriptExec {
        fn venue(&self) -> Venue { Venue::Pm }
        fn mode(&self) -> ExecMode { ExecMode::Live }
        fn halted(&self) -> bool { false }
        fn halt(&mut self, _why: &str) {}
        fn live_gate(&mut self) -> Result<(bool, String), String> { Ok((true, String::new())) }
        fn order(&mut self, q: &OrderReq) -> Option<OrderRes> {
            self.sells.borrow_mut().push((q.price, q.qty));
            self.wall.set(self.wall.get() + self.sell_s);
            Some(OrderRes { status: "filled".into(), filled_qty: q.qty, avg_price: Some(q.price), order_id: Some("s".into()), ..Default::default() })
        }
        fn bbo(&mut self, _m: Option<&str>) -> Result<Bbo, String> {
            let i = self.rest_calls.get() as usize;
            self.rest_calls.set(self.rest_calls.get() + 1);
            let r = self.rest.borrow();
            Ok(r[i.min(r.len() - 1)].clone())
        }
        fn position(&mut self, _m: Option<&str>) -> Option<f64> { None }
        fn close_unhedged(&mut self, _k: &str) {}
        fn open_unhedged(&mut self, _k: &str, _u: f64) {}
        fn record_pnl(&mut self, _u: f64) {}
        fn now_wall(&self) -> f64 { self.wall.get() }
    }

    struct Harness { e: Engine, rest_calls: Rc<Cell<u32>>, sells: Rc<RefCell<Vec<(f64, f64)>>>, logs: Rc<RefCell<Vec<String>>>, side: u32 }

    fn harness(ws: Option<Bbo>, rest: Vec<Bbo>, sell_s: f64, recheck_s: f64) -> Harness {
        let mut v = serde_json::json!({});
        v["unwind_recheck_s"] = recheck_s.into();
        let cfg = crate::config::FullCfg::from_json(&v.to_string()).unwrap();
        let mut e = Engine::new(cfg.engine.clone());
        let wall = Rc::new(Cell::new(1000.0));
        let rest_calls = Rc::new(Cell::new(0u32));
        let sells = Rc::new(RefCell::new(vec![]));
        let logs = Rc::new(RefCell::new(vec![]));
        let w = wall.clone();
        e.bbo_live = Some(Box::new(move |_s, _v, _id| ws.clone().map(|mut b| { b.ts = Some(w.get()); b })));
        let l = logs.clone();
        e.timing_log = Some(Box::new(move |s| l.borrow_mut().push(s)));
        let pm = ScriptExec { wall, rest: Rc::new(RefCell::new(rest)), rest_calls: rest_calls.clone(), sells: sells.clone(), sell_s };
        e.exs = [None, Some(Box::new(pm))];
        let side = e.strs.id("Yes BTC >= 46500");
        Harness { e, rest_calls, sells, logs, side }
    }

    fn attempt(h: &mut Harness) -> Attempt {
        Attempt {
            id: "r20-test".into(), m: 1, event: 1, settle: 0, t0: 0, regime: Regime::Promo, bucket: "normal",
            edge_seen: 0.0, cost_seen: 0.0,
            l1: ALeg { venue: Venue::Pm, side: h.side, px: 0.36, size: 3.0, size_int: false },
            l2: ALeg { venue: Venue::Kalshi, side: h.side, px: 0.61, size: 3.0, size_int: false },
            qty: 3.0, stage: Stage::Unwind, due: 0, fill1_t: None, fill1_px: Some(0.36), q1: 3.0, fills2: vec![],
            attempts2: 0, chase_end: None, limit2: None, limit1: None, ids_k: None, ids_pm: None, unwind: None, naked: 0.0,
            paid_up: false, orders: vec![], fee_charged: [0.0; 2], entry_fee_charged: [0.0; 2], hedge_sellback_qty: None,
        }
    }

    fn bbo(bid: Option<f64>, ask: Option<f64>) -> Bbo { Bbo { bid, ask, ts: Some(1000.0) } }

    #[test]
    fn r20_live_exit_ws_top_without_bid_falls_back_to_rest_bbo() {
        // Replay of trade 20261220163748775-0058: fresh WS top had no Yes bid -> r19 aborted missing_ref_px at step 0/3.
        let mut h = harness(Some(bbo(None, Some(0.40))), vec![bbo(Some(0.30), Some(0.40))], 0.0, 0.0);
        let mut a = attempt(&mut h);
        let out = h.e.live_exit(Venue::Pm, &mut a, h.side, 2.41, 0.36, None);
        assert_eq!(h.rest_calls.get(), 1, "must read the REST BBO when the fresh WS top lacks the exit-side bid");
        assert!((out.0 - 2.41).abs() < 1e-9, "sold {}", out.0);
        assert_eq!(h.sells.borrow().len(), 1);
        assert!((h.sells.borrow()[0].0 - 0.29).abs() < 1e-9, "sell 1 tick under the REST bid 0.30: {:?}", h.sells.borrow());
        assert!(h.logs.borrow()[0].contains("sold=2.41"), "{:?}", h.logs.borrow());
    }

    #[test]
    fn r20_live_exit_fresh_ws_bid_still_used_without_rest() {
        let mut h = harness(Some(bbo(Some(0.30), Some(0.40))), vec![bbo(Some(0.10), Some(0.40))], 0.0, 0.0);
        let mut a = attempt(&mut h);
        let out = h.e.live_exit(Venue::Pm, &mut a, h.side, 2.0, 0.36, None);
        assert_eq!(h.rest_calls.get(), 0);
        assert!((out.0 - 2.0).abs() < 1e-9);
    }

    #[test]
    fn r20_live_exit_retries_when_ws_and_rest_have_no_bid_then_succeeds() {
        let mut h = harness(Some(bbo(None, Some(0.40))), vec![bbo(None, Some(0.40)), bbo(None, Some(0.40)), bbo(Some(0.30), Some(0.40))], 0.0, 0.01);
        let mut a = attempt(&mut h);
        let out = h.e.live_exit(Venue::Pm, &mut a, h.side, 2.41, 0.36, None);
        assert_eq!(h.rest_calls.get(), 3, "two missing-bid steps retried, third found the bid");
        assert!((out.0 - 2.41).abs() < 1e-9, "sold {}", out.0);
    }

    #[test]
    fn r20_live_exit_stops_after_unwind_steps_when_bid_never_appears() {
        let mut h = harness(Some(bbo(None, Some(0.40))), vec![bbo(None, Some(0.40))], 0.0, 0.0);
        let n = h.e.cfg.unwind_steps;
        let mut a = attempt(&mut h);
        let out = h.e.live_exit(Venue::Pm, &mut a, h.side, 2.41, 0.36, None);
        assert_eq!(out.0, 0.0);
        assert!(h.sells.borrow().is_empty());
        assert_eq!(h.rest_calls.get(), n, "bounded by unwind_steps");
        assert!(h.logs.borrow()[0].contains("reason=missing_ref_px"), "{:?}", h.logs.borrow());
    }

    #[test]
    fn r20_live_exit_stops_at_unwind_max_s_when_bid_never_appears() {
        // each missing-bid retry backs off unwind_recheck_s (0.5 s); unwind_max_s = 1 s -> deadline ends it before unwind_steps
        let mut h = harness(None, vec![bbo(None, Some(0.40))], 0.0, 0.5);
        h.e.cfg.unwind_steps = 10;
        h.e.cfg.unwind_max_s = 1.0;
        let mut a = attempt(&mut h);
        let t = std::time::Instant::now();
        let out = h.e.live_exit(Venue::Pm, &mut a, h.side, 2.41, 0.36, None);
        assert_eq!(out.0, 0.0);
        assert!(t.elapsed().as_secs_f64() < 3.0);
        assert!(h.rest_calls.get() <= 4, "rest calls {}", h.rest_calls.get());
        let l = &h.logs.borrow()[0];
        assert!(l.contains("reason=deadline_exceeded") || l.contains("reason=missing_ref_px"), "{}", l);
    }
}
