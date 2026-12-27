//! Venue risk limits, ported from orders/kalshi_live.py and orders/pm_client.py (_validate, _risk_state_checks,
//! unhedged/loss bookkeeping, the 1/s order slot, the live gate and the ambiguous-order rule). Pure functions over
//! explicit state so every rule has a unit test. Losses and unhedged exposure are SHARED across both venues (peers).
use crate::config::VenueCfg;
use crate::fees::{self, Venue};
use crate::pyfmt::round;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub enum RiskErr {
    Value(String),        // programming / argument error (refused)
    Collar(String),       // price collar (refused)
    Limit(String),        // cap or limit (refused)
    FokDisabled,          // Polymarket US fill-or-kill: disabled, stops PM US orders (halt)
    Gate(String),         // live gate closed (halt)
    Kill,                 // kill file (halt)
}
impl RiskErr { pub fn halts(&self) -> bool { matches!(self, RiskErr::FokDisabled | RiskErr::Gate(_) | RiskErr::Kill) } }

#[derive(Clone, Copy, Debug, PartialEq)] pub enum Act { Buy, Sell }
#[derive(Clone, Copy, Debug, PartialEq)] pub enum Purp { Entry, Hedge, Unwind }
#[derive(Clone, Copy, Debug, PartialEq)] pub enum TifK { Fok, Ioc, Gtc }

#[derive(Clone, Debug)]
pub struct Bbo { pub bid: Option<f64>, pub ask: Option<f64>, pub ts: Option<f64> }
#[derive(Clone, Debug, Default)]
pub struct Market { pub status: Option<String>, pub tick: Option<f64>, pub min_qty: Option<f64>, pub exchange_index: Option<i64> }

#[derive(Clone, Debug, PartialEq)]
pub struct Checked { pub qty: f64, pub p: f64, pub yes_px: f64, pub max_fee: f64, pub cost: f64, pub tick: f64 }

fn on_tick(v: f64, tick: f64) -> bool { let n = v / tick; (n - n.round()).abs() < 1e-6 }

pub fn collar(cfg: &VenueCfg, bbo: Option<&Bbo>, act: Act, yes: bool, yes_px: f64, tick: f64, now: f64) -> Result<(), RiskErr> {
    collar_for(cfg, bbo, act, yes, yes_px, tick, now, Purp::Entry)
}

/// r22: same BBO checks as collar, but an emergency unwind (Purp::Unwind, always an IOC sell of a held leg)
/// is not bound by the collar_ticks band: it may price more than collar_ticks through the book. Its hard
/// floor is the $1 unwind loss cap (caps, unwind_cap_usd) plus the 0.01..=0.99 price bounds checked by the
/// validators. Entries and hedges keep the strict collar_ticks band.
pub fn collar_for(cfg: &VenueCfg, bbo: Option<&Bbo>, act: Act, yes: bool, yes_px: f64, tick: f64, now: f64, purpose: Purp) -> Result<(), RiskErr> {
    match bbo {
        None => if cfg.require_bbo { return Err(RiskErr::Collar("no BBO supplied; refusing to price blind".into())); },
        Some(b) => {
            match b.ts { Some(ts) if now - ts <= cfg.max_bbo_age_s => {}, _ => return Err(RiskErr::Collar("BBO is stale or untimed".into())) }
            if purpose == Purp::Unwind { return Ok(()); } // r22: emergency unwind bounded by unwind_cap_usd, not collar_ticks
            let band = cfg.collar_ticks as f64 * tick + 1e-9;
            let lifts_ask = (act == Act::Buy && yes) || (act == Act::Sell && !yes);
            if lifts_ask {
                let ask = b.ask.ok_or_else(|| RiskErr::Collar("no YES ask to buy against".into()))?;
                if yes_px > ask + band { return Err(RiskErr::Collar(format!("YES limit {:.4} is more than {} ticks above the ask {:.4}", yes_px, cfg.collar_ticks, ask))); }
            } else {
                let bid = b.bid.ok_or_else(|| RiskErr::Collar("no YES bid to sell into".into()))?;
                if yes_px < bid - band { return Err(RiskErr::Collar(format!("YES limit {:.4} is more than {} ticks below the bid {:.4}", yes_px, cfg.collar_ticks, bid))); }
            }
        }
    }
    Ok(())
}

pub fn caps(cfg: &VenueCfg, qty: f64, p: f64, mf: f64, act: Act, purpose: Purp, entry_price: Option<f64>) -> Result<f64, RiskErr> {
    let notional = qty * p;
    let cost = if act == Act::Buy { notional + mf } else { mf };
    if cost > cfg.leg_cap_usd + 1e-9 || notional > cfg.leg_cap_usd + 1e-9 {
        return Err(RiskErr::Limit(format!("leg cost ${:.2} (incl. max fee) over the ${:.2} per-leg cap", cost.max(notional), cfg.leg_cap_usd)));
    }
    if purpose == Purp::Unwind {
        let ep = entry_price.ok_or_else(|| RiskErr::Value("unwind needs entry_price to enforce the unwind loss cap".into()))?;
        let loss = (ep - p) * qty + mf;
        if loss > cfg.unwind_cap_usd + 1e-9 { return Err(RiskErr::Limit(format!("unwind loss ${:.2} over the ${:.2} cap", loss, cfg.unwind_cap_usd))); }
    }
    Ok(cost)
}

/// kalshi_live._validate: whole contracts, FOK/IOC only, YES 0.01..0.99, tick, collar, leg cap incl. max fee (ceil cent), unwind cap.
pub fn validate_kalshi(cfg: &VenueCfg, ticker: &str, yes: bool, price: f64, count: f64, tif: TifK, act: Act, purpose: Purp,
                       bbo: Option<&Bbo>, entry_price: Option<f64>, market: Option<&Market>, now: f64) -> Result<Checked, RiskErr> {
    if ticker.is_empty() { return Err(RiskErr::Value("market ticker required".into())); }
    if tif == TifK::Gtc { return Err(RiskErr::Value("only fill_or_kill / immediate_or_cancel orders are sent".into())); }
    if purpose == Purp::Unwind && (act != Act::Sell || tif != TifK::Ioc) { return Err(RiskErr::Value("an unwind is an immediate_or_cancel sell of the leg already held".into())); }
    if act == Act::Sell && purpose != Purp::Unwind { return Err(RiskErr::Value("sells are only used to unwind".into())); }
    if count.fract() != 0.0 || count < 1.0 { return Err(RiskErr::Value(format!("whole contracts only (got {})", count))); }
    let qty = count;
    if !(0.0 < price && price < 1.0) { return Err(RiskErr::Collar(format!("price {:.4} outside (0,1)", price))); }
    let yes_px = round(if yes { price } else { 1.0 - price }, 4);
    if !(0.01 - 1e-9 <= yes_px && yes_px <= 0.99 + 1e-9) { return Err(RiskErr::Collar(format!("YES price {:.4} outside 0.01-0.99", yes_px))); }
    let mut tick = 0.01;
    if let Some(m) = market {
        if let Some(st) = &m.status { if st != "active" { return Err(RiskErr::Limit(format!("market {} is {}", ticker, st))); } }
        tick = m.tick.unwrap_or(0.01);
        if !on_tick(yes_px, tick) { return Err(RiskErr::Collar(format!("YES price {:.4} is not on the {} tick", yes_px, tick))); }
    }
    collar_for(cfg, bbo, act, yes, yes_px, tick, now, purpose)?;
    let mf = fees::kalshi_max_fee(qty, price);
    let cost = caps(cfg, qty, price, mf, act, purpose, entry_price)?;
    Ok(Checked { qty, p: price, yes_px, max_fee: mf, cost, tick })
}

/// pm_client._validate (+ this build refuses FOK locally: Polymarket US FOK is disabled).
pub fn validate_pm(cfg: &VenueCfg, slug: &str, yes: bool, price: f64, count: f64, tif: TifK, act: Act, purpose: Purp,
                   bbo: Option<&Bbo>, entry_price: Option<f64>, market: Option<&Market>, theta: f64, now: f64) -> Result<Checked, RiskErr> {
    if slug.is_empty() { return Err(RiskErr::Value("market slug required".into())); }
    if tif == TifK::Fok { return Err(RiskErr::FokDisabled); }
    if tif == TifK::Gtc { return Err(RiskErr::Value("resting GTC orders are never sent by the trader".into())); }
    if purpose == Purp::Unwind && act != Act::Sell { return Err(RiskErr::Value("an unwind must be a sell of the leg already held".into())); }
    let qty = count;
    if !(qty > 0.0) { return Err(RiskErr::Value("quantity must be positive".into())); }
    if !(0.0 < price && price < 1.0) { return Err(RiskErr::Collar(format!("price {:.4} outside (0,1)", price))); }
    let yes_px = round(if yes { price } else { 1.0 - price }, 4);
    if !(0.01 - 1e-9 <= yes_px && yes_px <= 0.99 + 1e-9) { return Err(RiskErr::Collar(format!("YES price {:.4} outside 0.01-0.99", yes_px))); }
    let tick = market.and_then(|m| m.tick).unwrap_or(0.01);
    let min_qty = market.and_then(|m| m.min_qty).unwrap_or(1.0);
    if let Some(m) = market {
        if let Some(st) = &m.status { if st != "MARKET_STATUS_OPEN" { return Err(RiskErr::Limit(format!("market {} is {}", slug, st))); } }
        if !on_tick(yes_px, tick) { return Err(RiskErr::Collar(format!("YES price {:.4} is not on the {} tick", yes_px, tick))); }
        if qty + 1e-12 < min_qty || !on_tick(qty, min_qty) { return Err(RiskErr::Limit(format!("quantity {} must be a multiple of the {} minimum", qty, min_qty))); }
    }
    collar_for(cfg, bbo, act, yes, yes_px, tick, now, purpose)?;
    let mf = fees::pm_max_fee(qty, yes_px, theta);
    let cost = caps(cfg, qty, price, mf, act, purpose, entry_price)?;
    Ok(Checked { qty, p: price, yes_px, max_fee: mf, cost, tick })
}

/// Persisted per-venue counters (the client's state.json): day roll, orders today, losses today (losses only),
/// unhedged exposure keyed by trade, last order wall time, pending journal.
#[derive(Clone, Debug, Default)]
pub struct VenueState {
    pub day: String,
    pub orders_today: u32,
    pub losses_today: f64,
    pub unhedged: BTreeMap<String, (f64, f64)>, // key -> (usd, since wall s)
    pub last_order_wall: Option<f64>,
    pub pending: BTreeMap<String, String>,       // client order id -> journaled body (sent, outcome unknown until resolved)
    pub killed: bool,
}
impl VenueState {
    pub fn roll(&mut self, et_day: &str) { if self.day != et_day { self.day = et_day.to_string(); self.orders_today = 0; self.losses_today = 0.0; } }
    pub fn open_unhedged(&mut self, k: &str, usd: f64, now: f64) { self.unhedged.insert(k.to_string(), (usd, now)); }
    pub fn close_unhedged(&mut self, k: &str) { self.unhedged.remove(k); }
    pub fn unhedged_total(&self) -> f64 { self.unhedged.values().map(|v| v.0).sum() }
    pub fn overdue(&self, max_s: f64, now: f64) -> Vec<String> { self.unhedged.iter().filter(|(_, v)| now - v.1 > max_s).map(|(k, _)| k.clone()).collect() }
    /// losses-only: gains never offset
    pub fn record_pnl(&mut self, usd: f64) -> f64 { if usd < 0.0 { self.losses_today = round(self.losses_today - usd, 6); } self.losses_today }
}

/// _risk_state_checks over this venue + its peers (shared $5 daily losses, shared $10 unhedged for <= 10 s).
pub fn risk_state_checks(cfg: &VenueCfg, me: &mut VenueState, peers: &mut [&mut VenueState], et_day: &str, purpose: Purp, cost: f64, now: f64) -> Result<(), RiskErr> {
    me.roll(et_day);
    for p in peers.iter_mut() { p.roll(et_day); }
    if me.orders_today >= cfg.max_orders_per_day { return Err(RiskErr::Limit(format!("max orders per day reached ({})", cfg.max_orders_per_day))); }
    if purpose == Purp::Entry {
        let losses = me.losses_today + peers.iter().map(|p| p.losses_today).sum::<f64>();
        if losses >= cfg.daily_loss_limit_usd - 1e-9 { return Err(RiskErr::Limit(format!("daily loss limit reached (${:.2} losses today, both venues)", losses))); }
        let mut over = me.overdue(cfg.unhedged_max_s, now);
        for p in peers.iter() { over.extend(p.overdue(cfg.unhedged_max_s, now)); }
        if !over.is_empty() { return Err(RiskErr::Limit(format!("unhedged exposure older than {}s: {}", crate::pyfmt::cfg_num(cfg.unhedged_max_s), over.join(",")))); }
        let tot = me.unhedged_total() + peers.iter().map(|p| p.unhedged_total()).sum::<f64>();
        if tot + cost > cfg.unhedged_cap_usd + 1e-9 { return Err(RiskErr::Limit(format!("unhedged exposure ${:.2} + ${:.2} over the ${:.2} cap (both venues)", tot, cost, cfg.unhedged_cap_usd))); }
    }
    Ok(())
}

/// Seconds until the 1/s order slot opens (kalshi_live.entry_wait_s). 0 = send now.
pub fn slot_wait_s(cfg: &VenueCfg, st: &VenueState, now: f64) -> f64 {
    let gap = 1.0 / cfg.orders_per_s;
    match st.last_order_wall { Some(last) if now - last >= 0.0 && now - last < gap => gap - (now - last), _ => 0.0 }
}

/// Local live gate (no network): live_enabled, arm phrase, keys, no kill file (exits allowed for exit_grace_s after a
/// manual kill), date guard, no unresolved journal entry.
pub struct GateIn<'a> { pub live: bool, pub live_enabled: bool, pub arm_text: Option<&'a str>, pub arm_phrase: &'a str, pub keys_loaded: bool,
    pub kill_age_s: Option<f64>, pub exit_purpose: bool, pub et_date: &'a str, pub unresolved: usize }
pub fn live_gate(cfg: &VenueCfg, g: &GateIn) -> Result<(), RiskErr> {
    if !g.live { return Err(RiskErr::Gate("mode is not live".into())); }
    if !g.live_enabled { return Err(RiskErr::Gate("live_enabled is false".into())); }
    if !g.arm_text.map_or(false, |t| t.contains(g.arm_phrase)) { return Err(RiskErr::Gate("arm file missing or without the arm phrase".into())); }
    if !g.keys_loaded { return Err(RiskErr::Gate("keys not loaded".into())); }
    if let Some(age) = g.kill_age_s { if !(g.exit_purpose && age <= cfg.exit_grace_s) { return Err(RiskErr::Kill); } }
    if !cfg.resume_after_live_until && g.et_date >= cfg.live_until.as_str() { return Err(RiskErr::Gate(format!("paused from {} (date guard)", cfg.live_until))); }
    if g.unresolved > 0 { return Err(RiskErr::Gate(format!("{} unresolved journal entr(ies)", g.unresolved))); }
    Ok(())
}

/// Response classification (kalshi_live._classify). Ambiguous => look up by client_order_id; NEVER resend
/// (max_same_key_resends / max_resends = 0); still unknown => write kill file and stop.
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum Outcome { Ok, FokNoFill, Dup, RateLimited, Reject, Ambiguous }
pub fn classify(status: Option<u16>, code: Option<&str>) -> Outcome {
    match status {
        None => Outcome::Ambiguous,
        Some(201) | Some(200) => Outcome::Ok,
        Some(409) if code == Some("fill_or_kill_insufficient_resting_volume") => Outcome::FokNoFill,
        Some(409) if code == Some("order_already_exists") => Outcome::Dup,
        Some(429) => Outcome::RateLimited,
        Some(408) => Outcome::Ambiguous,
        Some(s) if s >= 500 => Outcome::Ambiguous,
        _ => Outcome::Reject,
    }
}
#[derive(Debug, PartialEq)]
pub enum AfterAmbiguous { Resolved, KillAndStop }
/// lookup_found: did GET-by-client-id find the order. resends_used vs the configured max (0).
pub fn after_ambiguous(lookup_found: bool, _resends_allowed: u32) -> AfterAmbiguous {
    if lookup_found { AfterAmbiguous::Resolved } else { AfterAmbiguous::KillAndStop }
}

pub fn venue_of(v: Venue) -> &'static str { v.as_str() }
