//! Venue executors behind engine::VenueExec. Dry = every local check of the real client (gate, caps incl. max fee,
//! collars, unwind cap, daily orders, shared losses/unhedged) plus the exact signed request bytes, but nothing is sent.
//! Live sending is NOT built in this pass: a Live executor refuses every order and halts (fail closed).
use crate::config::VenueCfg;
use crate::engine::{Action, Bbo, ExecMode, OrderReq, OrderRes, Purpose, Tif, VenueExec};
use crate::fees::Venue;
use crate::orders::{self, OrderTemplate};
use crate::risk::{self, Act, Purp, RiskErr, TifK, VenueState};
use crate::sign::Signer;
use std::cell::{Cell, RefCell};
use std::rc::Rc;

/// Both venues' persisted risk state (shared: losses and unhedged exposure count across venues).
#[derive(Default)]
pub struct Shared { pub st: [VenueState; 2] }

pub struct ClientExec {
    pub venue: Venue, pub mode: ExecMode, pub cfg: VenueCfg, pub shared: Rc<RefCell<Shared>>, pub halted_why: Option<String>,
    pub clock_s: Rc<Cell<f64>>, pub et_day: Rc<RefCell<String>>, pub signer: Option<Rc<Signer>>, tpl: OrderTemplate,
    pub last_request: Vec<u8>, pub refused: u32, pub sent: u32, pub max_block_s: u32,
}

/// executor.bbo_for: a BBO at our own price/time (dry and entries; live exits pass the client's cached BBO)
pub fn bbo_for(act: Act, yes: bool, price: f64, ts: f64) -> Bbo {
    let yp = crate::pyfmt::round(if yes { price } else { 1.0 - price }, 4);
    if (act == Act::Buy && yes) || (act == Act::Sell && !yes) { Bbo { bid: None, ask: Some(yp), ts: Some(ts) } } else { Bbo { bid: Some(yp), ask: None, ts: Some(ts) } }
}

impl ClientExec {
    pub fn new(venue: Venue, mode: ExecMode, cfg: VenueCfg, shared: Rc<RefCell<Shared>>, clock_s: Rc<Cell<f64>>, et_day: Rc<RefCell<String>>, signer: Option<Rc<Signer>>) -> ClientExec {
        let tpl = if venue == Venue::Kalshi { OrderTemplate::new(orders::KALSHI_HOST, orders::KALSHI_ORDER_PATH) } else { OrderTemplate::new(orders::PM_HOST, orders::PM_ORDER_PATH) };
        ClientExec { venue, mode, cfg, shared, halted_why: None, clock_s, et_day, signer, tpl, last_request: Vec::with_capacity(1024), refused: 0, sent: 0, max_block_s: 2 }
    }
    fn vi(&self) -> usize { self.venue.idx() }
}

fn rb(b: &Option<Bbo>) -> Option<risk::Bbo> { b.as_ref().map(|b| risk::Bbo { bid: b.bid, ask: b.ask, ts: b.ts }) }

impl VenueExec for ClientExec {
    fn venue(&self) -> Venue { self.venue }
    fn mode(&self) -> ExecMode { self.mode }
    fn halted(&self) -> bool { self.halted_why.is_some() }
    fn halt(&mut self, why: &str) { if self.halted_why.is_none() { self.halted_why = Some(why.to_string()); } }
    fn live_gate(&mut self) -> Result<(bool, String), String> {
        if self.mode == ExecMode::Live { return Ok((false, "live sending is not built in this pm-rust pass".into())); }
        Ok((true, String::new()))
    }
    fn entry_wait_ms(&self) -> Option<f64> { Some(risk::slot_wait_s(&self.cfg, &self.shared.borrow().st[self.vi()], self.clock_s.get()) * 1000.0) }
    fn max_queue_wait_ms(&self) -> Option<f64> { self.cfg.max_queue_wait_ms }
    fn theta(&self) -> f64 { self.cfg.theta }
    fn order(&mut self, q: &OrderReq) -> Option<OrderRes> {
        let exits = matches!(q.purpose, Purpose::Hedge | Purpose::Unwind);
        if self.halted() && !exits { return None; }
        let (yes, mk) = match (q.yes, q.market) { (Some(y), Some(m)) => (y, m.to_string()), _ => { self.refused += 1; return None; } };
        if self.mode == ExecMode::Live { self.halt("live sending is not built in this pm-rust pass"); self.refused += 1; return None; }
        let act = if q.action == Action::Buy { Act::Buy } else { Act::Sell };
        let tif = if q.tif == Tif::Fok { TifK::Fok } else { TifK::Ioc };
        let purp = match q.purpose { Purpose::Entry => Purp::Entry, Purpose::Hedge => Purp::Hedge, Purpose::Unwind => Purp::Unwind };
        let now = self.clock_s.get();
        let bbo = q.bbo.clone().or_else(|| q.quote_t.map(|t| bbo_for(act, yes, q.price, crate::tm::et_to_utc(t) as f64 / 1e6)));
        let market = if self.venue == Venue::Kalshi { risk::Market { status: Some("active".into()), tick: Some(0.0001), ..Default::default() } }
                     else { risk::Market { status: Some("MARKET_STATUS_OPEN".into()), tick: Some(0.001), min_qty: Some(1.0), ..Default::default() } };
        let chk = if self.venue == Venue::Kalshi {
            risk::validate_kalshi(&self.cfg, &mk, yes, q.price, q.qty, tif, act, purp, rb(&bbo).as_ref(), q.entry_price, Some(&market), now)
        } else {
            risk::validate_pm(&self.cfg, &mk, yes, q.price, q.qty, tif, act, purp, rb(&bbo).as_ref(), q.entry_price, Some(&market), self.cfg.theta, now)
        };
        let chk = match chk { Ok(c) => c, Err(e) => { self.refused += 1; if e.halts() { self.halt(&format!("{:?}", e)); } return None; } };
        {
            let day = self.et_day.borrow().clone();
            let mut sh = self.shared.borrow_mut();
            let [a, b] = &mut sh.st;
            let (me, peer) = if self.venue == Venue::Kalshi { (a, b) } else { (b, a) };
            if let Err(e) = risk::risk_state_checks(&self.cfg, me, &mut [peer], &day, purp, chk.cost, now) { drop(sh); self.refused += 1; if e == RiskErr::Kill { self.halt("kill"); } return None; }
        }
        // exact request bytes (signed when a key is loaded); nothing is sent in dry mode
        let mut body = Vec::with_capacity(320);
        let cid = orders::new_cid("pmpk-");
        if self.venue == Venue::Kalshi { orders::kalshi_body(&mut body, &mk, yes, chk.p, chk.qty, tif, act, &cid, purp == Purp::Unwind, None); }
        else if orders::pm_body(&mut body, &mk, yes, chk.yes_px, chk.qty, tif, act, self.max_block_s).is_err() { self.halt("PM US FOK disabled"); return None; }
        if let Some(s) = &self.signer { self.tpl.request(&mut self.last_request, s, crate::tm::now_utc() as u64 / 1000, &body); } else { self.last_request = body; }
        self.sent += 1;
        Some(OrderRes { status: "dry_run".into(), filled_qty: 0.0, avg_price: None, fee_charged: 0.0, cost_usd: Some(crate::pyfmt::round(chk.cost, 6)), order_id: None, idem_key: cid, ..Default::default() })
    }
    fn bbo(&mut self, _m: Option<&str>) -> Result<Bbo, String> { Err("no REST BBO in this build".into()) }
    fn position(&mut self, _m: Option<&str>) -> Option<f64> { None }
    fn close_unhedged(&mut self, key: &str) { self.shared.borrow_mut().st[self.vi()].close_unhedged(key) }
    fn open_unhedged(&mut self, key: &str, usd: f64) { let now = self.clock_s.get(); self.shared.borrow_mut().st[self.vi()].open_unhedged(key, usd, now) }
    fn record_pnl(&mut self, usd: f64) { self.shared.borrow_mut().st[self.vi()].record_pnl(usd); }
    fn now_wall(&self) -> f64 { self.clock_s.get() }
}
