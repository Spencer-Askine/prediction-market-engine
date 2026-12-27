//! executor.VenueExecutor for live legs: refusal vs halt handling around a live client, the per-venue market
//! dict, the stream-quote BBO for the collar, watch() (unhedged age / kill file -> halt), startup().
use super::common::*;
use super::kalshi::KalshiClient;
use super::pm::PmClient;
use crate::engine::{Action, Bbo, ExecMode, ExecOutcome, OrderReq, OrderRes, Purpose, Tif, VenueExec};
use crate::fees::Venue;
use crate::risk::{self, Act, Purp, TifK};
use serde_json::json;
use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

pub enum Client { K(Box<KalshiClient>), P(Box<PmClient>) }

enum PendingOrd { K(Box<super::kalshi::KPending>), P(Box<super::pm::PPending>) }

#[derive(Default, Debug, Clone)]
pub struct Stats { pub orders: u32, pub filled: u32, pub no_fill: u32, pub refused: u32, pub rejected: u32, pub halts: u32 }

pub struct LiveExec {
    pub client: Client, pub halted_why: Option<String>, pub stats: Stats, pub category: Option<String>,
    pub log: Box<dyn FnMut(String)>, prewarmed: HashSet<String>, pub last: Option<OrderResult>,
    pending: Option<(PendingOrd, f64, std::time::Instant)>,
    /// live Discord alerts: venue halts go to the misses channel (attached after startup, so startup refusals never post)
    pub notifier: Option<Rc<crate::notify::Notifier>>,
    /// per-attempt order timing + order ids for the trade alert (ExecEngine._rec_order / _book)
    pub alerts: Option<Rc<RefCell<crate::notify::AlertBook>>>,
}

impl LiveExec {
    pub fn new(client: Client, category: Option<String>, log: Box<dyn FnMut(String)>) -> LiveExec {
        LiveExec { client, halted_why: None, stats: Stats::default(), category, log, prewarmed: HashSet::new(), last: None, pending: None, notifier: None, alerts: None }
    }
    /// OrderReq -> the client's PlaceReq (None = refused here: halted entry, or no market id / side).
    fn place_req(&mut self, q: &OrderReq) -> Option<PlaceReq> {
        let exit = matches!(q.purpose, Purpose::Hedge | Purpose::Unwind);
        if self.halted() && !exit { return None; }
        let (yes, mk) = match (q.yes, q.market) {
            (Some(y), Some(m)) => (y, m.to_string()),
            _ => { self.stats.refused += 1; let m = format!("{} refused {}: no market id or side", self.label(), q.attempt_id); (self.log)(m); return None; }
        };
        let act = if q.action == Action::Buy { Act::Buy } else { Act::Sell };
        let tif = if q.tif == Tif::Fok { TifK::Fok } else { TifK::Ioc };
        let purp = match q.purpose { Purpose::Entry => Purp::Entry, Purpose::Hedge => Purp::Hedge, Purpose::Unwind => Purp::Unwind };
        let bbo = q.bbo.as_ref().map(|b| risk::Bbo { bid: b.bid, ask: b.ask, ts: b.ts })
            .or_else(|| q.quote_t.map(|t| { let b = crate::exec::bbo_for(act, yes, q.price, crate::tm::et_to_utc(t) as f64 / 1e6); risk::Bbo { bid: b.bid, ask: b.ask, ts: b.ts } }));
        let market = if !self.check_market() && matches!(self.client, Client::P(_)) { Some(json!({"status": "MARKET_STATUS_OPEN", "tick": 0.01, "min_qty": 1.0})) } else { None };
        Some(PlaceReq { mkt: mk, yes, price: q.price, count: q.qty, tif, act, purpose: purp, bbo, entry_price: q.entry_price, market,
            intent_id: Some(q.attempt_id.to_string()), category: self.category.clone(), idem: None })
    }
    /// The client's result -> halt / refused log / order log + typed ExecOutcome.
    #[cfg(test)]
    pub(super) fn review7_inject(&mut self, result: Result<OrderResult,CErr>) -> ExecOutcome {
        let q=OrderReq { attempt_id:"review7", m:1, market:Some("A"), stage:"maker_hedge",
            side:"No maker-hedge",yes:Some(false),price:0.17,qty:2.0,tif:Tif::Fok,
            action:Action::Buy,purpose:Purpose::Hedge,quote_t:None,entry_price:Some(0.82),bbo:None };
        self.order_done_typed(&q,result,self.wall(),std::time::Instant::now())
    }

    fn order_done_typed(&mut self, q: &OrderReq, r: Result<OrderResult, CErr>, t_call: f64, t_mono: std::time::Instant) -> ExecOutcome {
        let act = if q.action == Action::Buy { Act::Buy } else { Act::Sell };
        let t_back = self.wall();
        let mono_ms = t_mono.elapsed().as_secs_f64() * 1000.0;
        if crate::fill_probe::enabled() { crate::fill_probe::done(matches!(self.client, Client::P(_)),q,r.as_ref().ok()); }
        if let (Some(ab), Ok(res)) = (&self.alerts, &r) { record_alert(ab, q, res, t_call, t_back, self.venue_label()); }
        match r {
            Err(e) if e.halts() || (q.stage.starts_with("maker_") && matches!(e, CErr::Network(_) | CErr::Venue(_))) => { self.halt(&format!("{}: {}", e.class(), e.msg())); ExecOutcome::AmbiguousHalted }
            Err(e) => { self.stats.refused += 1; let m = format!("{} refused {} {}: {}", self.label(), q.attempt_id, q.stage, e); (self.log)(m); ExecOutcome::LocalRefused }
            Ok(res) => {
                // Separate local pre-send (incl. throttle/journal/sign) vs post-send wire RTT when client timestamps exist.
                let (throttle_plus_prep_ms, http_ms) = match (res.t_sent, res.t_reply) {
                    (Some(ts), Some(tr)) if ts >= t_call && tr >= ts => {
                        (((ts - t_call) * 1000.0).max(0.0), ((tr - ts) * 1000.0).max(0.0))
                    }
                    _ => (0.0, mono_ms),
                };
                match res.status.as_str() { "filled" | "partial" => self.stats.filled += 1, "rejected" => self.stats.rejected += 1, "no_fill" => self.stats.no_fill += 1, _ => {} }
                let m = format!("{} {} {} {} {} x{} @{:.4} -> {} filled={:?} avg={:?} fee={:?} id={:?} mono_ms={:.2} prep_ms={:.2} http_ms={:.2}",
                    self.label(), q.attempt_id, q.stage, if act == Act::Buy { "buy" } else { "sell" },
                    q.side, crate::pyfmt::pystr(q.qty), q.price, res.status, res.filled_qty, res.avg_price, res.fee_charged, res.order_id, mono_ms, throttle_plus_prep_ms, http_ms); (self.log)(m);
                let fill = res.filled_qty.unwrap_or(0.0);
                let valid = match res.status.as_str() {
                    "filled" => fill > 0.0 && (fill - q.qty).abs() <= 1e-9,
                    "partial" => fill > 0.0 && fill < q.qty,
                    "rejected" | "no_fill" => fill == 0.0,
                    _ => false,
                };
                if !valid || (q.stage.starts_with("maker_") && (res.filled_qty.is_none()
                    || (fill > 0.0 && !res.fee_charged.is_some_and(|f| f.is_finite() && f >= 0.0))))
                    || (fill > 0.0 && !res.avg_price.is_some_and(|p| p > 0.0 && p < 1.0)) {
                    self.last = Some(res);
                    self.halt("nonterminal or inconsistent execution result");
                    return ExecOutcome::AmbiguousHalted;
                }
                let out = OrderRes {
                    status: res.status.clone(),
                    filled_qty: res.filled_qty.unwrap_or(0.0),
                    avg_price: res.avg_price,
                    fee_charged: res.fee_charged.unwrap_or(0.0),
                    fee_net_expected: res.fee_net_expected,
                    rebate_rate: res.rebate_rate,
                    cost_usd: res.cost_usd,
                    order_id: res.order_id.clone(),
                    idem_key: res.idem_key.clone(),
                    // Monotonic local total elapsed; sub-stage wire/first-byte timings remain 0 until transport hooks emit Instant deltas.
                    send_us: 0,
                    rtt_ms: mono_ms,
                };
                self.last = Some(res);
                ExecOutcome::Filled(out)
            }
        }
    }
    /// The client's result -> halt / refused log / order log + OrderRes (same for sequential and concurrent).
    fn order_done(&mut self, q: &OrderReq, r: Result<OrderResult, CErr>, t_call: f64, t_mono: std::time::Instant) -> Option<OrderRes> {
        match self.order_done_typed(q, r, t_call, t_mono) {
            ExecOutcome::Filled(out) => Some(out),
            ExecOutcome::LocalRefused | ExecOutcome::AmbiguousHalted => None,
        }
    }
    fn label(&self) -> &'static str { match self.client { Client::K(_) => "KALSHI", Client::P(_) => "PMUS" } }
    /// executor.VENUE_LABEL
    fn venue_label(&self) -> &'static str { match self.client { Client::K(_) => "Kalshi", Client::P(_) => "PM US" } }
    fn wall(&self) -> f64 { match &self.client { Client::K(k) => k.clock.wall(), Client::P(p) => p.clock.wall() } }
    fn check_market(&self) -> bool { match &self.client { Client::K(k) => k.x.check_market, Client::P(p) => p.x.check_market } }
    pub fn place(&mut self, q: &PlaceReq) -> Result<OrderResult, CErr> { match &mut self.client { Client::K(k) => k.place(q), Client::P(p) => p.place(q) } }
    /// Live only: clock check + journal reconciliation (never resends) + gate. Any problem halts new entries.
    pub fn startup(&mut self) -> bool {
        // local gates first (arm file, live_enabled, kill file, date guard, ...): a closed gate stops here, before any
        // network call. An unresolved journal is the one closed gate that reconciliation below may clear.
        let (ok, why) = match &self.client { Client::K(k) => k.live_gate(None, None), Client::P(p) => p.live_gate(None, None) };
        if !ok && !why.contains("unresolved placements") { self.halt(&format!("live gate closed: {}", why)); return false; }
        let r = match &mut self.client {
            Client::K(k) => k.check_clock().and_then(|_| k.reconcile_startup()),
            Client::P(p) => p.check_clock().and_then(|_| p.reconcile_startup()),
        };
        match r {
            Err(e) => { self.halt(&format!("startup check failed: {}", e)); return false; }
            Ok((_, unresolved, still_open)) if unresolved > 0 || still_open > 0 => { self.halt(&format!("startup: {} unresolved / {} open {} order(s) in the journal", unresolved, still_open, self.label())); return false; }
            _ => {}
        }
        // A stale unhedged entry left by an earlier run (e.g. an unwound or settled leg) would re-halt at the first watch().
        // Kalshi only: cleared only when the whole Kalshi account reads flat; otherwise unchanged and watch() halts.
        if let Client::K(k) = &mut self.client {
            match k.clear_stale_unhedged_if_flat() {
                Ok((cleared, _)) if !cleared.is_empty() => { let m = format!("startup: cleared {} stale unhedged KALSHI entr{} ({}); account flat: 0 positions, 0 resting orders", cleared.len(), if cleared.len() == 1 { "y" } else { "ies" }, cleared.join(",")); (self.log)(m); }
                Ok((_, why)) => { if why != "no stale unhedged entries" { let m = format!("startup: stale unhedged KALSHI entries kept ({})", why); (self.log)(m); } }
                Err(e) => { let m = format!("startup: stale unhedged KALSHI entries kept (flat check failed: {})", e); (self.log)(m); }
            }
        }
        let (ok, why) = match &self.client { Client::K(k) => k.live_gate(None, None), Client::P(p) => p.live_gate(None, None) };
        if !ok { self.halt(&format!("live gate closed: {}", why)); return false; }
        let _ = match &mut self.client { Client::K(k) => k.warm(), Client::P(p) => p.warm() };
        true
    }
    /// pt129 prewarm (Kalshi, when presend_cache_keep): one-time reads for a newly seen market.
    pub fn prewarm_once(&mut self, m: &str) {
        if self.prewarmed.contains(m) { return; }
        self.prewarmed.insert(m.to_string());
        match &mut self.client { Client::K(k) => { if k.cfg.presend_cache_keep { k.prewarm(m); } } Client::P(_) => {} }
    }
    pub fn peer_handle(&self) -> Peer { match &self.client { Client::K(k) => Peer { st: k.state.clone(), unhedged_max_s: k.cfg.unhedged_max_s }, Client::P(p) => Peer { st: p.state.clone(), unhedged_max_s: p.cfg.unhedged_max_s } } }
    pub fn set_peers(&mut self, peers: Vec<Peer>) { match &mut self.client { Client::K(k) => k.peers = peers, Client::P(p) => p.peers = peers } }
    pub fn kill(&mut self, why: &str) -> Vec<(String, String)> { match &mut self.client { Client::K(k) => k.kill(why), Client::P(p) => p.kill(why) } }
}

/// executor.link: unhedged exposure and daily losses are shared across both venue clients.
pub fn link(a: &mut LiveExec, b: &mut LiveExec) { let (ha, hb) = (a.peer_handle(), b.peer_handle()); a.set_peers(vec![hb]); b.set_peers(vec![ha]); }

impl VenueExec for LiveExec {
    fn venue(&self) -> Venue { match self.client { Client::K(_) => Venue::Kalshi, Client::P(_) => Venue::Pm } }
    fn mode(&self) -> ExecMode { ExecMode::Live }
    fn halted(&self) -> bool { self.halted_why.is_some() }
    fn halt(&mut self, why: &str) {
        if self.halted_why.is_none() { let w: String = why.chars().take(300).collect(); self.stats.halts += 1; let m = format!("{} HALT: {}", self.label(), w); (self.log)(m);
            if let Some(n) = &self.notifier { n.halt(self.venue_label(), &w); }
            self.halted_why = Some(w); }
    }
    fn live_gate(&mut self) -> Result<(bool, String), String> {
        Ok(match &self.client { Client::K(k) => k.live_gate(None, None), Client::P(p) => p.live_gate(None, None) })
    }
    fn warm_conn(&mut self) {
        if self.halted() { return; }
        let _ = match &mut self.client { Client::K(k) => k.warm(), Client::P(p) => p.warm() };
    }
    fn entry_wait_ms(&self) -> Option<f64> { match &self.client { Client::K(k) => Some(k.entry_wait_s() * 1000.0), Client::P(p) => Some(p.entry_wait_s() * 1000.0) } }
    fn entry_slot_owner(&self) -> Option<crate::engine::SlotOwner> { match &self.client { Client::K(_) => None, Client::P(p) => p.entry_slot_owner } }
    fn max_queue_wait_ms(&self) -> Option<f64> { match &self.client { Client::K(k) => k.cfg.max_queue_wait_ms, Client::P(p) => p.cfg.max_queue_wait_ms } }
    fn theta(&self) -> f64 { match &self.client { Client::K(k) => k.cfg.theta, Client::P(p) => p.theta() } }
    fn entry_slots_exhausted(&self) -> bool {
        match &self.client {
            Client::K(k) => k.entry_slots_exhausted(),
            Client::P(p) => p.entry_slots_exhausted(),
        }
    }
    fn order(&mut self, q: &OrderReq) -> Option<OrderRes> {
        let req = self.place_req(q)?;
        self.stats.orders += 1;
        let t_call = self.wall();
        let t_mono = std::time::Instant::now();
        let r = self.place(&req);
        self.order_done(q, r, t_call, t_mono)
    }
    fn order_typed(&mut self, q: &OrderReq) -> ExecOutcome {
        let Some(req) = self.place_req(q) else { return ExecOutcome::LocalRefused; };
        self.stats.orders += 1;
        let t_call = self.wall();
        let t_mono = std::time::Instant::now();
        let r = self.place(&req);
        self.order_done_typed(q, r, t_call, t_mono)
    }
    /// leg_dispatch concurrent: all pre-checks + journal, then the order bytes leave now (Kalshi or PM US).
    fn can_begin(&self) -> bool { match &self.client { Client::K(k) => k.can_begin(), Client::P(p) => p.can_begin() } }
    fn order_begin(&mut self, q: &OrderReq) -> Option<crate::engine::Begin> {
        if !self.can_begin() { return None; }
        let req = match self.place_req(q) { Some(r) => r, None => return Some(crate::engine::Begin::Done(None)) };
        self.stats.orders += 1;
        let t_call = self.wall();
        let t_mono = std::time::Instant::now();
        match &mut self.client {
            Client::K(k) => match k.place_begin(&req, true) {
                Ok(super::kalshi::KBegun::Pending(pd)) => { self.pending = Some((PendingOrd::K(pd), t_call, t_mono)); Some(crate::engine::Begin::Pending) }
                Ok(super::kalshi::KBegun::Done(res)) => Some(crate::engine::Begin::Done(self.order_done(q, Ok(res), t_call, t_mono))),
                Err(e) => Some(crate::engine::Begin::Done(self.order_done(q, Err(e), t_call, t_mono))),
            },
            Client::P(p) => match p.place_begin(&req, true) {
                Ok(super::pm::PBegun::Pending(pd)) => { self.pending = Some((PendingOrd::P(pd), t_call, t_mono)); Some(crate::engine::Begin::Pending) }
                Ok(super::pm::PBegun::Done(res)) => Some(crate::engine::Begin::Done(self.order_done(q, Ok(res), t_call, t_mono))),
                Err(e) => Some(crate::engine::Begin::Done(self.order_done(q, Err(e), t_call, t_mono))),
            },
        }
    }
    fn order_finish(&mut self, q: &OrderReq) -> Option<OrderRes> {
        let (pd, t_call, t_mono) = self.pending.take()?;
        let r = match (&mut self.client, pd) {
            (Client::K(k), PendingOrd::K(kp)) => k.place_finish(*kp),
            (Client::P(p), PendingOrd::P(pp)) => p.place_finish(*pp),
            _ => unreachable!(),
        };
        self.order_done(q, r, t_call, t_mono)
    }
    fn is_warmed(&self, market: &str) -> bool {
        match &self.client {
            Client::P(p) => (!p.x.check_market || p.has_meta(market)) && (!p.x.check_balance || p.has_balance()),
            Client::K(k) => !k.cfg.presend_cache_keep || ((!k.x.check_market || k.has_meta(market)) && (!k.x.check_balance || k.has_balance())),
        }
    }
    fn pm_cache_put(&mut self, metas: &[(String, serde_json::Value)], bal: Option<f64>, keep: bool) {
        if let Client::P(p) = &mut self.client { p.cache_put(metas, bal, keep); }
    }
    fn k_cache_put(&mut self, metas: &[(String, serde_json::Value)], bals: &[(i64, f64)], exch: Option<serde_json::Value>) {
        if let Client::K(k) = &mut self.client { k.cache_put(metas, bals, exch); }
    }
    fn reserve_maker(&mut self, key: &str, intent: serde_json::Value) -> bool {
        if let Client::P(p) = &mut self.client { p.reserve_maker(key, intent) } else { false }
    }
    fn update_maker(&mut self, key: &str, oid: Option<&str>, done: bool) -> bool {
        if let Client::P(p) = &mut self.client { p.update_maker(key, oid, done) } else { false }
    }
    fn set_maker_defer_fsync(&mut self, on: bool) {
        if let Client::P(p) = &mut self.client { p.maker_defer_fsync = on; }
    }
    fn maker_journal_sync_path(&self) -> Option<std::path::PathBuf> {
        if let Client::P(p) = &self.client { p.maker_journal_sync_path() } else { None }
    }
    fn latch_journal_fault(&mut self, why: &str) {
        match &mut self.client { Client::P(p) => p.latch_journal_fault(why), Client::K(_) => {} }
    }
    fn combined_unhedged_usd(&self) -> f64 {
        match &self.client {
            Client::K(k) => k.combined_unhedged_usd(),
            Client::P(p) => p.combined_unhedged_usd(),
        }
    }
    fn daily_losses_usd(&self) -> f64 {
        match &self.client {
            Client::K(k) => k.daily_losses_usd(),
            Client::P(p) => p.daily_losses_usd(),
        }
    }
    fn avail_bp_usd(&self, market: Option<&str>) -> Option<f64> {
        match &self.client {
            Client::K(k) => k.avail_bp_usd(market),
            Client::P(p) => p.avail_bp_usd(),
        }
    }
    fn unhedged_cap_usd(&self) -> f64 {
        match &self.client {
            Client::K(k) => k.cfg.unhedged_cap_usd,
            Client::P(p) => p.cfg.unhedged_cap_usd,
        }
    }
    fn record_external_fill(&mut self, market: &str, yes: bool, action: Action, qty: f64, price: f64) {
        if let Client::P(p) = &mut self.client {
            let act = if action == Action::Buy { Act::Buy } else { Act::Sell };
            p.record_fill(market, yes, act, qty);
            if act == Act::Buy { p.debit_external(qty, price); }
        }
    }
    fn daily_loss_limit_usd(&self) -> f64 {
        match &self.client {
            Client::K(k) => k.cfg.daily_loss_limit_usd,
            Client::P(p) => p.cfg.daily_loss_limit_usd,
        }
    }
    fn unwind_cap_usd(&self) -> f64 {
        match &self.client {
            Client::K(k) => k.cfg.unwind_cap_usd,
            Client::P(p) => p.cfg.unwind_cap_usd,
        }
    }
    fn collar_ticks(&self) -> u32 {
        match &self.client {
            Client::K(k) => k.cfg.collar_ticks,
            Client::P(p) => p.cfg.collar_ticks,
        }
    }
    fn entry_wait_s(&self) -> f64 {
        match &self.client {
            Client::K(k) => k.entry_wait_s(),
            Client::P(p) => p.entry_wait_s(),
        }
    }

    fn bbo(&mut self, m: Option<&str>) -> Result<Bbo, String> {
        let m = m.ok_or("no market id")?;
        let b = match &mut self.client { Client::K(k) => k.bbo(m), Client::P(p) => p.bbo(m) }.map_err(|e| e.to_string())?;
        Ok(Bbo { bid: b.bid, ask: b.ask, ts: b.ts })
    }
    fn position(&mut self, m: Option<&str>) -> Option<f64> { let m = m?; match &mut self.client { Client::K(k) => k.position(m).ok(), Client::P(p) => p.position(m).ok() } }
    fn close_unhedged(&mut self, key: &str) { match &mut self.client { Client::K(k) => k.close_unhedged(key), Client::P(p) => p.close_unhedged(key) } }
    fn open_unhedged(&mut self, key: &str, usd: f64) { match &mut self.client { Client::K(k) => k.open_unhedged(key, usd), Client::P(p) => p.open_unhedged(key, usd) } }
    fn record_pnl(&mut self, usd: f64) { match &mut self.client { Client::K(k) => { k.record_pnl(usd); } Client::P(p) => { p.record_pnl(usd); } } }
    fn now_wall(&self) -> f64 { match &self.client { Client::K(k) => k.wall(), Client::P(p) => p.wall() } }
    fn watch(&mut self) {
        if self.halted() { return; }
        let (over, killed, max_s) = match &self.client { Client::K(k) => (k.overdue_unhedged(), k.killed(), k.cfg.unhedged_max_s), Client::P(p) => (p.overdue_unhedged(), p.killed(), p.cfg.unhedged_max_s) };
        if !over.is_empty() { let l = self.label(); self.halt(&format!("unhedged {} exposure older than {}s: {}", l, crate::pyfmt::pystr(max_s), over.join(","))); }
        else if killed { let l = self.label(); self.halt(&format!("{} kill file present", l)); }
    }
    fn prewarm(&mut self, m: &str) { self.prewarm_once(m); }
}

fn et_of(wall: f64) -> i64 { crate::tm::utc_to_et(crate::tm::from_secs_f(wall)) }
/// ExecEngine._rec_order (timing.order_rec: t_send = res.t_sent or t_call; _t_fill = exchange time when filled, else the
/// reply time) and ExecEngine._book (order ids of every non-dry result).
fn record_alert(ab: &Rc<RefCell<crate::notify::AlertBook>>, q: &OrderReq, res: &OrderResult, t_call: f64, t_back: f64, venue_label: &str) {
    let filled = res.filled_qty.unwrap_or(0.0);
    let t_reply = res.t_reply.unwrap_or(t_back);
    let t_fill = if filled > 0.0 { res.t_exch.as_ref().and_then(crate::notify::to_et_value).or(Some(et_of(t_reply))) } else { None };
    let mut b = ab.borrow_mut();
    let info = b.by_attempt.entry(q.attempt_id.to_string()).or_default();
    info.orders.push(crate::notify::OrderTime { stage: q.stage.to_string(), filled, avg_px: if filled > 0.0 { res.avg_price } else { None }, t_send: et_of(res.t_sent.unwrap_or(t_call)), t_fill });
    if res.status != "dry_run" { if let Some(id) = &res.order_id { if venue_label == "Kalshi" { info.kalshi_orders.push(id.clone()) } else { info.pm_orders.push(id.clone()) } } }
}
