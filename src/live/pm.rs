//! Polymarket US order client: a port of orders/pm_client.py (pt129) onto a keep-alive transport.
//! Immediate-or-cancel only. stricter: fill_or_kill is refused before any request (FOKDisabledError, halts PM US),
//! a create is never re-sent: no same-key resend after an ambiguous outcome (config max_same_key_resends is 0 too),
//! no same-key resend after ABORTED (Python waits 1 s and resends up to 3 times), no resend after 429.
//! Ambiguous -> evidence lookup (open orders, recent trades) -> adopt the order or trip the kill file and stop.
use super::clock::{et_date, et_weekday_minute, Clock};
use super::common::*;
use super::http::{Resp, Transport};
use super::pstate::{PState, Unh};
use crate::config::VenueCfg;
use crate::risk::{self, Act, Purp, TifK};
use crate::sign::Signer;
use rust_decimal::prelude::*;
use serde_json::{json, Value};
use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;

pub const API_HOST: &str = "api.polymarket.us";
pub const GATEWAY_HOST: &str = "gateway.polymarket.us";
const MIN_CACHE_S: f64 = 30.0;
/// REST BBO reads feed unwind sell prices, so they must be near-fresh (the 30 s market-metadata cache is far too stale).
const BBO_CACHE_S: f64 = 0.10;
fn ioc_http_status(r: Option<&Resp>) -> String { r.map_or("none".to_string(), |r| r.status.to_string()) }
/// r19: ambiguous-IOC proof wait (error path only), was ~3 s in r18.
const ZERO_TERMINAL_IOC: [&str; 3] = ["ORDER_STATE_EXPIRED", "ORDER_STATE_CANCELED", "ORDER_STATE_REJECTED"];
const IOC_PROOF_WAIT_S: f64 = 10.0;
/// r19: minimum spacing between GET /v1/order/{id} re-checks while waiting for proof.
const IOC_GET_RECHECK_S: f64 = 0.5;
const IOC_GET_MAX_CALLS: u32 = 24;
const TERMINAL: [&str; 5] = ["ORDER_STATE_FILLED", "ORDER_STATE_CANCELED", "ORDER_STATE_REJECTED", "ORDER_STATE_EXPIRED", "ORDER_STATE_REPLACED"];
const LATENCY_REJECT_TEXT: [&str; 2] = ["order processing max delay exceeded", "global rate limit exceeded"];
fn terminal(s: Option<&str>) -> bool { s.map_or(false, |s| TERMINAL.contains(&s)) }

#[derive(Clone, Debug)]
pub struct PExtra {
    pub preview_before_create: bool, pub check_market: bool, pub check_balance: bool, pub check_position: bool,
    pub market_cache_s: f64, pub balance_cache_s: f64, pub max_block_time_s: u32, pub keepalive_idle_s: f64,
    pub maintenance_block: bool, pub max_clock_skew_s: f64, pub settle_polls: u32, pub fill_trust_s: f64,
}
impl Default for PExtra {
    fn default() -> Self { PExtra { preview_before_create: true, check_market: true, check_balance: true, check_position: true, market_cache_s: 60.0, balance_cache_s: 30.0,
        max_block_time_s: 2, keepalive_idle_s: 20.0, maintenance_block: true, max_clock_skew_s: 5.0, settle_polls: 3, fill_trust_s: 30.0 } }
}
impl PExtra {
    pub fn from_json(v: &Value) -> PExtra {
        let mut k = PExtra::default();
        let b = |n: &str, d: bool| v.get(n).and_then(|x| x.as_bool()).unwrap_or(d);
        let f = |n: &str, d: f64| v.get(n).and_then(|x| x.as_f64()).unwrap_or(d);
        k.preview_before_create = b("preview_before_create", true); k.check_market = b("check_market", true); k.check_balance = b("check_balance", true);
        k.check_position = b("check_position", true); k.market_cache_s = f("market_cache_s", 60.0).max(MIN_CACHE_S); k.balance_cache_s = f("balance_cache_s", 30.0).max(MIN_CACHE_S);
        k.max_block_time_s = f("max_block_time_s", 2.0) as u32; k.keepalive_idle_s = f("keepalive_idle_s", 20.0); k.maintenance_block = b("maintenance_block", true);
        k.max_clock_skew_s = f("max_clock_skew_s", 5.0); k.settle_polls = f("settle_polls", 3.0) as u32; k.fill_trust_s = f("fill_trust_s", 30.0);
        k
    }
}

fn dstr(x: f64) -> Decimal { Decimal::from_str(&crate::pyfmt::pystr(x)).unwrap_or_default() }
/// Banker's rounding to $0.01 of Decimal(str(x)).
pub fn round_cents(x: f64) -> f64 { dstr(x).round_dp_with_strategy(2, RoundingStrategy::MidpointNearestEven).to_f64().unwrap_or(0.0) }
pub fn fee_exact(qty: f64, p: f64, theta: f64) -> f64 { theta * qty * p * (1.0 - p) }
pub fn max_fee(qty: f64, p: f64, theta: f64) -> f64 { round_cents(fee_exact(qty, p, theta)) }
/// fee_for_fills: each fill banker's-rounded; running total capped at the rounding of the cumulative exact fee.
pub fn fee_for_fills(fills: &[(f64, f64)], theta: f64) -> f64 {
    let mut total = Decimal::ZERO; let mut cum = 0.0;
    for &(q, px) in fills {
        if q <= 0.0 { continue; }
        let mut f = dstr(round_cents(fee_exact(q, px, theta)));
        cum += fee_exact(q, px, theta);
        let cap = dstr(round_cents(cum));
        if total + f > cap { f = (cap - total).max(Decimal::ZERO); }
        total += f;
    }
    total.to_f64().unwrap_or(0.0)
}
fn on_tick(v: f64, t: f64) -> bool { let (v, t) = (dstr(v), dstr(t)); t > Decimal::ZERO && { let q = v / t; q == q.trunc() } }
pub fn intent(act: Act, yes: bool) -> &'static str { crate::orders::pm_intent(act, yes) }
pub fn error_reasons(b: &Value) -> Vec<String> {
    b.get("details").and_then(|d| d.as_array()).map(|a| a.iter().filter_map(|d| d.get("reason").filter(|r| truthy(Some(r))).map(sval)).collect()).unwrap_or_default()
}
pub fn error_text(b: &Value) -> String {
    if b.is_object() { for k in ["message", "error", "_raw"] { if truthy(b.get(k)) { return sval(&b[k]); } } return String::new(); }
    match b { Value::Null => String::new(), x => sval(x) }
}

#[derive(Clone, Debug, Default)]
pub struct POrder { pub explicit_zero_fill: bool, pub id: Option<String>, pub slug: Option<String>, pub state: Option<String>, pub intent: Option<String>, pub qty: f64, pub cum: f64,
    pub leaves: f64, pub yes_avg: f64, pub yes_price: f64, pub commission: Option<f64> }
pub fn normalize_order(o: Option<&Value>) -> POrder {
    let e = json!({}); let o = o.filter(|x| x.is_object()).unwrap_or(&e);
    let mut it = sopt(o.get("intent")).filter(|s| !s.is_empty());
    if it.is_none() && truthy(o.get("outcomeSide")) && truthy(o.get("action")) {
        let y = o["outcomeSide"].as_str() == Some("OUTCOME_SIDE_YES");
        let b = o["action"].as_str() == Some("ORDER_ACTION_BUY");
        it = Some(intent(if b { Act::Buy } else { Act::Sell }, y).to_string());
    }
    POrder { explicit_zero_fill: match o.get("cumQuantity") {
            Some(Value::Number(n)) => n.as_f64() == Some(0.0),
            Some(Value::String(s)) => s.trim().parse::<f64>().ok() == Some(0.0),
            _ => false,
        }, id: sopt(o.get("id")), slug: sopt(o.get("marketSlug")), state: sopt(o.get("state")), intent: it, qty: fv(o.get("quantity"), 0.0),
        cum: fv(o.get("cumQuantity"), 0.0), leaves: fv(o.get("leavesQuantity"), 0.0), yes_avg: fv(o.get("avgPx"), 0.0), yes_price: fv(o.get("price"), 0.0),
        commission: if o.get("commissionNotionalTotalCollected").map_or(true, |x| x.is_null()) { None } else { Some(fv(o.get("commissionNotionalTotalCollected"), 0.0)) } }
}

/// GET /v1/market/slug/{slug} body -> the cached market metadata (shared by market_meta() and the prewarm worker).
pub fn meta_from_body(slug: &str, body: &Value) -> Value {
    let e = json!({}); let m = body.get("market").filter(|m| m.is_object()).unwrap_or(&e);
    let tick = { let t = fv(m.get("orderPriceMinTickSize"), 0.01); if t == 0.0 { 0.01 } else { t } };
    let mq = { let t = fv(m.get("minimumTradeQty"), 1.0); if t == 0.0 { 1.0 } else { t } };
    json!({"slug": m.get("slug").cloned().unwrap_or(Value::String(slug.into())), "status": m.get("status").cloned().unwrap_or(Value::Null),
           "tick": tick, "min_qty": mq, "closed": m.get("closed").cloned().unwrap_or(Value::Null), "active": m.get("active").cloned().unwrap_or(Value::Null)})
}
pub fn meta_is_open(m: &Value) -> bool {
    m.get("status").and_then(|s| s.as_str()).map_or(true, |s| s == "MARKET_STATUS_OPEN")
}
/// USD buying power from GET /v1/account/balances (shared by balances() and the prewarm worker).
pub fn bp_from_body(body: &Value) -> f64 {
    for b in body.get("balances").and_then(|x| x.as_array()).map(|a| a.as_slice()).unwrap_or(&[]) {
        let cur = if truthy(b.get("currency")) { sval(&b["currency"]) } else { "USD".into() };
        if cur == "USD" { return fv(b.get("buyingPower"), 0.0); }
    }
    0.0
}

/// place_begin() result: Done (dry / preview rejected) or the sent-or-ready order whose reply place_finish() handles.
pub enum PBegun { Done(OrderResult), Pending(Box<PPending>) }
pub struct PPending { q: PlaceReq, res: OrderResult, idem: String, body: Vec<u8>, body_str: String, t_sent: f64, sent: Option<Result<(), CErr>> }

pub struct PmClient {
    pub mode: Mode, pub cfg: VenueCfg, pub x: PExtra,
    signer: Option<Signer>, pub http: Box<dyn Transport>, pub clock: Rc<dyn Clock>,
    pub state: Rc<RefCell<PState>>, pub peers: Vec<Peer>, pub state_dir: Option<PathBuf>, pub kill_file: Option<PathBuf>,
    throttle: Throttle, exit_throttle: Throttle, read_th: Throttle,
    market_cache: HashMap<String, (f64, Value)>, balance_cache: Option<(f64, f64)>, reserved: f64,
    /// pm_prewarm: market metadata and the balance come from the prewarm worker and are kept (never re-read before a
    /// send); buys are held back from the kept balance via reserved, as Kalshi's presend_cache_keep / local_balance.
    pub cache_keep: bool,
    /// Signed net YES position cache per market slug (+qty = long YES, -qty = long NO).
    /// Pruned when flat so zero never suppresses a live REST position lookup.
    active_makers: std::collections::HashSet<String>,
    /// When true, reserve_maker() skips fsync on the event loop and the post worker fsyncs before sending.
    pub maker_defer_fsync: bool,
    held_rec: HashMap<String, (f64, f64)>,
    pub auth_halted: Option<String>, pub tripped: bool, pub clock_skew_s: Option<f64>,
    pub audit: Option<Box<dyn FnMut(&str, String)>>,
    /// r18: consult the private order-stream observer on an ambiguous IOC create (set only by the live binary).
    pub ioc_obs: bool,
    /// r21: owner of the last 1/s entry slot (Taker entry via wait_order_slot vs Maker post via reserve_maker).
    pub entry_slot_owner: Option<crate::engine::SlotOwner>,
}

/// r19 fix 4: redacted diagnostics for ONE ambiguous IOC create (error path only). Never holds bodies, headers or keys.
#[derive(Default, Debug)]
pub struct IocDiag {
    pub reply_ids: usize,
    pub paths: Vec<&'static str>,
    pub get_status: String,
    pub get_state: String,
    pub obs: String,
    pub cands: i64,
    pub waited_ms: i64,
    pub notes: Vec<&'static str>,
    pub evidence: String,
}
#[derive(Debug, PartialEq)]
enum IocGet { Proof(String), Contradicted, Inconclusive }

impl IocDiag {
    fn note(&mut self, n: &'static str) { if !self.notes.contains(&n) { self.notes.push(n); } }
    /// One concise line; every field is a fixed label, a number, a venue state enum, or the bot's own idem key.
    pub fn line(&self, idem: &str, intent: Option<&str>, kind: &str, http_status: &str, decision: &str) -> String {
        let clean = |s: &str| -> String { s.chars().filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ',' | '=')).take(64).collect() };
        let j = |v: &[&'static str]| if v.is_empty() { "none".to_string() } else { v.join("+") };
        format!("PMUS_IOC_DIAG idem={} intent={} create_kind={} http_status={} reply_order_id={} reply_ids={} evidence={} paths={} get_status={} get_state={} observer={} obs_candidates={} waited_ms={} notes={} decision={}",
            clean(idem), clean(intent.unwrap_or("-")), clean(kind), clean(http_status),
            if self.reply_ids == 1 { "yes" } else { "no" }, self.reply_ids, clean(if self.evidence.is_empty() { "-" } else { &self.evidence }),
            j(&self.paths), clean(if self.get_status.is_empty() { "not_run" } else { &self.get_status }), clean(if self.get_state.is_empty() { "-" } else { &self.get_state }),
            clean(if self.obs.is_empty() { "not_checked" } else { &self.obs }), self.cands, self.waited_ms, j(&self.notes), clean(decision))
    }
}

impl PmClient {
    pub fn new(mode: Mode, cfg: VenueCfg, x: PExtra, signer: Option<Signer>, http: Box<dyn Transport>, clock: Rc<dyn Clock>) -> Result<PmClient, CErr> {
        let mut cfg = cfg;
        cfg.orders_per_s = cfg.orders_per_s.min(1.0);
        cfg.exit_orders_per_s = cfg.exit_orders_per_s.map(|r| r.clamp(0.1, 5.0));
        cfg.max_same_key_resends = 0;
        let state_dir = cfg.state_dir.as_ref().map(PathBuf::from);
        if let Some(d) = &state_dir { std::fs::create_dir_all(d).map_err(|e| CErr::State(format!("state_dir: {}", e)))?; }
        let st = PState::load(state_dir.as_ref().map(|d| d.join("pm_us_state.json")), "PM US").map_err(CErr::State)?;
        let kill_file = cfg.kill_file.as_ref().map(PathBuf::from).or_else(|| state_dir.as_ref().map(|d| d.join("PM_US_KILL")));
        let th = Throttle::new(cfg.orders_per_s); let eth = Throttle::new(cfg.exit_orders_per_s.unwrap_or(cfg.orders_per_s)); let rth = Throttle::new(cfg.reads_per_s);
        Ok(PmClient { mode, cfg, x, signer, http, clock, state: Rc::new(RefCell::new(st)), peers: vec![], state_dir, kill_file, throttle: th, exit_throttle: eth, read_th: rth,
            market_cache: HashMap::new(), balance_cache: None, reserved: 0.0, cache_keep: false, active_makers: Default::default(), maker_defer_fsync: false, held_rec: HashMap::new(), auth_halted: None, tripped: false, clock_skew_s: None, audit: None, ioc_obs: false, entry_slot_owner: None })
    }
    fn log(&mut self, ev: &str, f: String) { if let Some(a) = self.audit.as_mut() { a(ev, f); } }
    pub fn wall(&self) -> f64 { self.clock.wall() }
    fn et_day(&self) -> String { et_date(self.wall()) }
    pub fn has_keys(&self) -> bool { self.signer.is_some() }

    pub fn killed(&self) -> bool { self.kill_file.as_ref().map_or(false, |k| k.exists()) }
    pub fn date_guard(&self) -> (bool, String) {
        if self.et_day().as_str() >= self.cfg.live_until.as_str() && (!self.cfg.post_promo_fee_confirmed || self.cfg.theta_post.is_none()) {
            return (false, format!("date guard: PM US live paused from {} until the new fee is confirmed", self.cfg.live_until));
        }
        (true, String::new())
    }
    pub fn theta(&self) -> f64 {
        if self.et_day().as_str() >= self.cfg.live_until.as_str() { if let Some(t) = self.cfg.theta_post { return t; } }
        self.cfg.theta
    }
    pub fn rebate_rate(&self) -> f64 { if self.et_day().as_str() < self.cfg.rebate_until.as_str() { self.cfg.rebate } else { 0.0 } }
    pub fn armed(&self) -> bool { armed(self.cfg.arm_file.as_deref(), self.cfg.arm_phrase.as_deref().unwrap_or("ARM POLYMARKET US LIVE")) }
    pub fn in_maintenance(&self) -> bool { let (wd, m) = et_weekday_minute(self.wall()); wd == 3 && (5 * 60 + 55..8 * 60 + 5).contains(&m) }
    pub fn kill_blocks(&self, purpose: Option<Purp>, intent_id: Option<&str>) -> bool {
        let mut sts: Vec<&Rc<RefCell<PState>>> = vec![&self.state];
        for p in &self.peers { sts.push(&p.st); }
        kill_blocks(self.kill_file.as_ref(), self.tripped, purpose, intent_id, self.wall(), self.cfg.exit_grace_s, &sts)
    }
    pub fn live_gate(&self, purpose: Option<Purp>, intent_id: Option<&str>) -> (bool, String) {
        if let Some(err) = self.state.borrow().save_faulted.as_deref() {
            return (false, format!("journal persistence failed (fail-closed): {}", err));
        }
        if self.mode != Mode::Live { return (false, "mode is dry".into()); }
        if !self.cfg.live_enabled { return (false, "config live_enabled is not true".into()); }
        if !self.armed() { return (false, "arm file missing or wrong phrase".into()); }
        if self.signer.is_none() { return (false, "no keys loaded".into()); }
        if self.state_dir.is_none() { return (false, "no state_dir (caps must persist)".into()); }
        if self.kill_blocks(purpose, intent_id) { return (false, "kill switch file present".into()); }
        if let Some(a) = &self.auth_halted { return (false, format!("auth halted: {}", a)); }
        let (ok, why) = self.date_guard();
        if !ok { return (false, why); }
        if self.x.maintenance_block && self.in_maintenance() { return (false, "Thursday maintenance window (06:00-08:00 ET)".into()); }
        if self.state.borrow().d.pending.keys().any(|k| !self.active_makers.contains(k)) { return (false, "unresolved placements in the journal; run reconcile_startup()".into()); }
        (true, String::new())
    }

    fn request(&mut self, method: &str, host: &'static str, path: &str, body: Option<&[u8]>, query: &[(&str, String)], auth: bool, idem: Option<&str>, max_429: u32, retry_5xx: bool) -> Result<Resp, CErr> {
        if auth && self.signer.is_none() { return Err(CErr::Mode("no Polymarket US keys loaded".into())); }
        let pq = if query.is_empty() { path.to_string() } else { format!("{}?{}", path, urlencode(query)) };
        let mut attempt = 0u32;
        loop {
            let mut headers: Vec<(String, String)> = if auth { self.signer.as_ref().unwrap().header_pairs((self.wall() * 1000.0) as u64, method, path) } else { vec![] };
            if let Some(k) = idem { headers.push(("Idempotency-Key".into(), k.into())); }
            let t = self.cfg.http_timeout_s;
            let observe = crate::fill_probe::enabled() && method == "POST" && path == "/v1/orders";
            if observe {crate::fill_probe::begin(true);}
            let r = self.http.call(method, host, &pq, &headers, body, t).map_err(|e| CErr::Network(format!("network error: {}", e.0)))?;
            if observe {crate::fill_probe::response(true, r.status);}
            if r.status == 429 && attempt < max_429 { self.log("rate_limited", path.to_string()); self.clock.sleep(1f64.max(2f64.powi(attempt as i32))); attempt += 1; continue; }
            if retry_5xx && r.status >= 500 && attempt < 3 { self.clock.sleep(1f64.max(2f64.powi(attempt as i32))); attempt += 1; continue; }
            if auth && (r.status == 401 || r.status == 403) {
                let mut why = format!("HTTP {}", r.status);
                let sk = r.date.as_deref().and_then(super::kalshi::http_date).map(|d| self.wall() - d);
                if let Some(s) = sk.filter(|s| s.abs() > self.x.max_clock_skew_s) { why += &format!("; local clock is off by {:.0} s (signatures must be within 30 s)", s); }
                else if r.status == 401 { why += "; check key files, clock, and that the signed path has no host or query"; }
                else { why += "; trading role, session or eligibility restriction"; }
                self.auth_halted = Some(why.clone());
                return Err(CErr::Auth(format!("Polymarket US auth failed: {}", why)));
            }
            return Ok(r);
        }
    }
    fn read(&mut self, host: &'static str, path: &str, query: &[(&str, String)], auth: bool) -> Result<Resp, CErr> {
        let mut attempt = 0;
        loop {
            let c = self.clock.clone(); self.read_th.wait(&*c);
            match self.request("GET", host, path, None, query, auth, None, 3, true) {
                Err(CErr::Network(e)) => { if attempt == 2 { return Err(CErr::Network(e)); } self.clock.sleep(1f64.max(2f64.powi(attempt))); attempt += 1; }
                other => return other,
            }
        }
    }
    pub fn check_clock(&mut self) -> Result<Option<f64>, CErr> {
        let c = self.clock.clone(); self.read_th.wait(&*c);
        let r = self.request("GET", GATEWAY_HOST, "/v1/markets", None, &[("limit", "1".into())], false, None, 3, false)?;
        self.clock_skew_s = r.date.as_deref().and_then(super::kalshi::http_date).map(|d| self.wall() - d);
        if let Some(s) = self.clock_skew_s { if s.abs() > self.x.max_clock_skew_s { return Err(CErr::Auth(format!("local clock is off by {:.0} s; fix Windows time sync before trading", s))); } }
        Ok(self.clock_skew_s)
    }
    pub fn warm(&mut self) -> Result<(), CErr> { let t = self.cfg.http_timeout_s; self.http.warm(API_HOST, t).map_err(|e| CErr::Network(e.0)) }

    pub fn market_meta(&mut self, slug: &str, force: bool) -> Result<Value, CErr> {
        if let Some(h) = self.market_cache.get(slug) { if !force && ((self.cache_keep && meta_is_open(&h.1)) || self.clock.mono() - h.0 < self.x.market_cache_s) { return Ok(h.1.clone()); } }
        let r = self.read(GATEWAY_HOST, &format!("/v1/market/slug/{}", quote(slug)), &[], false)?;
        if r.status != 200 { return Err(CErr::Limit(format!("market lookup failed for {} (HTTP {})", slug, r.status))); }
        let meta = meta_from_body(slug, &r.body);
        self.market_cache.insert(slug.to_string(), (self.clock.mono(), meta.clone()));
        Ok(meta)
    }
    /// pm_prewarm: adopt what the prewarm worker read (off the hot path). keep = never re-read these before a send.
    pub fn cache_put(&mut self, metas: &[(String, Value)], bal: Option<f64>, keep: bool) {
        let now = self.clock.mono();
        for (slug, m) in metas { if meta_is_open(m) { self.market_cache.insert(slug.clone(), (now, m.clone())); } }
        if let Some(b) = bal { self.balance_cache = Some((now, b)); self.reserved = 0.0; }
        self.cache_keep = keep;
    }
    pub fn has_meta(&self, slug: &str) -> bool { self.market_cache.get(slug).map_or(false, |(_, m)| meta_is_open(m)) }
    pub fn has_balance(&self) -> bool { self.balance_cache.is_some() }
    pub fn can_begin(&self) -> bool { self.http.can_begin() }
    /// leg_dispatch concurrent: write the PM US order POST bytes now (same auth/idempotency headers as request()).
    fn order_post_begin(&mut self, body: &[u8], idem: &str) -> Result<(), CErr> {
        if self.signer.is_none() { return Err(CErr::Mode("no Polymarket US keys loaded".into())); }
        let path = "/v1/orders";
        let mut headers = self.signer.as_ref().unwrap().header_pairs((self.wall() * 1000.0) as u64, "POST", path);
        headers.push(("Idempotency-Key".into(), idem.into()));
        let t = self.cfg.http_timeout_s;
        crate::fill_probe::begin(true);
        self.http.begin("POST", API_HOST, path, &headers, Some(body), t).map_err(|e| CErr::Network(format!("network error: {}", e.0)))
    }
    fn order_post_finish(&mut self) -> Result<Resp, CErr> {
        let r = self.http.finish().map_err(|e| CErr::Network(format!("network error: {}", e.0)))?;
        crate::fill_probe::response(true, r.status);
        if r.status == 401 || r.status == 403 {
            let mut why = format!("HTTP {}", r.status);
            let sk = r.date.as_deref().and_then(super::kalshi::http_date).map(|d| self.wall() - d);
            if let Some(s) = sk.filter(|s| s.abs() > self.x.max_clock_skew_s) { why += &format!("; local clock is off by {:.0} s (signatures must be within 30 s)", s); }
            else if r.status == 401 { why += "; check key files, clock, and that the signed path has no host or query"; }
            else { why += "; trading role, session or eligibility restriction"; }
            self.auth_halted = Some(why.clone());
            return Err(CErr::Auth(format!("Polymarket US auth failed: {}", why)));
        }
        Ok(r)
    }
    /// Optional: read the market once when a slug is first seen so the first order has nothing to fetch.
    pub fn prewarm(&mut self, slug: &str) -> bool { self.market_meta(slug, false).is_ok() }
    pub fn bbo(&mut self, slug: &str) -> Result<risk::Bbo, CErr> {
        let key = format!("\u{1}bbo:{}", slug);
        if let Some(h) = self.market_cache.get(&key) { if self.clock.mono() - h.0 < BBO_CACHE_S {
            let b = &h.1; return Ok(risk::Bbo { bid: fvo(b.get("bid")), ask: fvo(b.get("ask")), ts: fvo(b.get("ts")) }); } }
        let r = self.read(GATEWAY_HOST, &format!("/v1/markets/{}/bbo", quote(slug)), &[], false)?;
        if r.status != 200 { return Err(CErr::Venue(format!("BBO read failed for {} (HTTP {})", slug, r.status))); }
        let e = json!({}); let md = r.body.get("marketData").filter(|x| x.is_object()).unwrap_or(&e);
        let bid = if md.get("bestBid").map_or(true, |x| x.is_null()) { None } else { fvo(md.get("bestBid")) };
        let ask = if md.get("bestAsk").map_or(true, |x| x.is_null()) { None } else { fvo(md.get("bestAsk")) };
        let w = self.wall();
        self.market_cache.insert(key, (self.clock.mono(), json!({"bid": bid, "ask": ask, "ts": w})));
        Ok(risk::Bbo { bid, ask, ts: Some(w) })
    }
    pub fn balances(&mut self, force: bool) -> Result<f64, CErr> {
        if let Some(c) = self.balance_cache { if !force && (self.cache_keep || self.clock.mono() - c.0 < self.x.balance_cache_s) { return Ok(c.1); } }
        let r = self.read(API_HOST, "/v1/account/balances", &[], true)?;
        if r.status != 200 { return Err(CErr::Venue(format!("balance read failed (HTTP {})", r.status))); }
        let bp = bp_from_body(&r.body);
        self.balance_cache = Some((self.clock.mono(), bp));
        self.reserved = 0.0;
        Ok(bp)
    }
    fn recorded_net(&self, mkt: &str) -> Option<f64> {
        let v = self.held_rec.get(mkt)?;
        if self.clock.mono() - v.1 > self.x.fill_trust_s { None } else { Some(v.0) }
    }
    pub fn record_fill(&mut self, mkt: &str, yes: bool, act: Act, qty: f64) {
        if !qty.is_finite() || qty <= 0.0 { return; }
        let cur = self.recorded_net(mkt).unwrap_or(0.0);
        if act == Act::Sell && (if yes { cur } else { -cur }) + 1e-9 < qty {
            // Never mint opposite-side inventory from an unknown or stale opening balance.
            self.held_rec.remove(mkt);
            return;
        }
        let delta = if (yes && act == Act::Buy) || (!yes && act == Act::Sell) { qty } else { -qty };
        let next = crate::pyfmt::round(cur + delta, 6);
        if next.abs() <= 1e-9 {
            self.held_rec.remove(mkt);
        } else {
            self.held_rec.insert(mkt.to_string(), (next, self.clock.mono()));
        }
    }
    pub fn recorded_held(&self, mkt: &str, yes: bool) -> Option<f64> {
        let net = self.recorded_net(mkt)?;
        let side = if yes { net } else { -net };
        if side > 1e-9 { Some(crate::pyfmt::round(side, 6)) } else { None }
    }
    pub fn held_for_sell(&mut self, mkt: &str, yes: bool) -> Result<f64, CErr> {
        if let Some(r) = self.recorded_held(mkt, yes) { return Ok(r); }
        let h = self.position(mkt)?; Ok(if yes { h } else { -h })
    }
    pub fn position(&mut self, slug: &str) -> Result<f64, CErr> {
        let r = self.read(API_HOST, "/v1/portfolio/positions", &[("market", slug.into())], true)?;
        if r.status != 200 { return Err(CErr::Venue(format!("position read failed (HTTP {})", r.status))); }
        let p = r.body.get("positions").filter(|x| x.is_object()).and_then(|x| x.get(slug));
        Ok(match p { None | Some(Value::Null) => 0.0, Some(p) => if p.get("netPositionDecimal").map_or(false, |x| !x.is_null()) { fv(p.get("netPositionDecimal"), 0.0) } else { fv(p.get("netPosition"), 0.0) } })
    }
    pub fn fetch_order(&mut self, id: &str) -> Result<Option<POrder>, CErr> {
        let r = self.read(API_HOST, &format!("/v1/order/{}", quote(id)), &[], true)?;
        crate::wire_capture::pm_get_order(r.status, &r.body);
        if r.status == 404 { return Ok(None); }
        if r.status != 200 { return Err(CErr::Venue(format!("order lookup failed (HTTP {})", r.status))); }
        Ok(Some(normalize_order(r.body.get("order"))))
    }
    pub fn open_orders(&mut self, slug: &str) -> Result<Vec<POrder>, CErr> {
        let r = self.read(API_HOST, "/v1/orders/open", &[("slugs", slug.into())], true)?;
        if r.status != 200 { return Err(CErr::Venue(format!("open orders read failed (HTTP {})", r.status))); }
        Ok(r.body.get("orders").and_then(|x| x.as_array()).map(|a| a.iter().map(|o| normalize_order(Some(o))).collect()).unwrap_or_default())
    }
    /// -> [(create_time epoch or None, qty)]
    pub fn recent_trades(&mut self, slug: &str) -> Result<Vec<(Option<f64>, f64)>, CErr> {
        let r = self.read(API_HOST, "/v1/portfolio/activities", &[("marketSlug", slug.into()), ("types", "ACTIVITY_TYPE_TRADE".into()), ("limit", "20".into())], true)?;
        if r.status != 200 { return Err(CErr::Venue(format!("activities read failed (HTTP {})", r.status))); }
        let mut out = vec![];
        for a in r.body.get("activities").and_then(|x| x.as_array()).map(|a| a.as_slice()).unwrap_or(&[]) {
            let t = match a.get("trade") { Some(t) if truthy(Some(t)) => t, _ => continue };
            let q = if t.get("qtyDecimal").map_or(false, |x| !x.is_null()) { fv(t.get("qtyDecimal"), 0.0) } else { fv(t.get("qty"), 0.0) };
            out.push((parse_ts(t.get("createTime")), q));
        }
        Ok(out)
    }

    fn validate(&self, q: &PlaceReq, market: Option<&Value>) -> Result<(f64, f64, f64, f64, f64), CErr> {
        if q.mkt.is_empty() { return Err(CErr::Value("market slug required".into())); }
        if q.purpose == Purp::Unwind && q.act != Act::Sell { return Err(CErr::Value("an unwind must be a sell of the leg already held".into())); }
        let qty = q.count;
        if !(qty > 0.0) { return Err(CErr::Value("quantity must be positive".into())); }
        let p = q.price;
        if !(0.0 < p && p < 1.0) { return Err(CErr::Collar(format!("price {:.4} outside (0,1)", p))); }
        let yes_px = crate::pyfmt::round(if q.yes { p } else { 1.0 - p }, 4);
        if !(0.01 - 1e-9 <= yes_px && yes_px <= 0.99 + 1e-9) { return Err(CErr::Collar(format!("YES price {:.4} outside 0.01-0.99", yes_px))); }
        let tick = market.and_then(|m| fvo(m.get("tick"))).filter(|t| *t != 0.0).unwrap_or(0.01);
        let min_qty = market.and_then(|m| fvo(m.get("min_qty"))).filter(|t| *t != 0.0).unwrap_or(1.0);
        if let Some(m) = market {
            if let Some(s) = m.get("status").filter(|s| !s.is_null()) { if s.as_str() != Some("MARKET_STATUS_OPEN") { return Err(CErr::Limit(format!("market {} is {}", q.mkt, sval(s)))); } }
            if !on_tick(yes_px, tick) { return Err(CErr::Collar(format!("YES price {:.4} is not on the {} tick", yes_px, crate::pyfmt::pystr(tick)))); }
            if qty + 1e-12 < min_qty || !on_tick(qty, min_qty) { return Err(CErr::Limit(format!("quantity {} must be a multiple of the {} minimum", crate::pyfmt::pystr(qty), crate::pyfmt::pystr(min_qty)))); }
        }
        risk::collar_for(&self.cfg, q.bbo.as_ref(), q.act, q.yes, yes_px, tick, self.wall(), q.purpose)?;
        let mf = max_fee(qty, yes_px, self.theta());
        // pm_client.py words the per-leg cap without "(incl. max fee)" (kalshi_live.py has it)
        let cost = risk::caps(&self.cfg, qty, p, mf, q.act, q.purpose, q.entry_price).map_err(|e| match e {
            risk::RiskErr::Limit(m) => risk::RiskErr::Limit(m.replacen(" (incl. max fee)", "", 1)), o => o })?;
        Ok((qty, p, yes_px, mf, cost))
    }
    pub fn losses_today(&self) -> f64 { let d = self.et_day(); let mut s = self.state.borrow_mut(); s.roll(&d); s.d.losses_today }
    pub fn entry_slots_exhausted(&self) -> bool {
        let day = self.et_day();
        let st = self.state.borrow();
        let used = if st.d.day.as_deref() == Some(day.as_str()) { st.d.orders_today } else { 0 };
        self.cfg.entry_slots_exhausted(used)
    }
    #[cfg(test)]
    pub fn reserve_entry_order(&mut self) -> bool {
        // An unbound reservation is never a wire permit. Recovery must resolve it.
        let key = format!("slot-{}", self.wall());
        self.reserve_maker(&key, json!({"slot_only":true}))
    }

    pub fn debit_external(&mut self, qty: f64, price: f64) {
        self.reserved += qty * price;
    }

    pub fn update_maker(&mut self, key: &str, oid: Option<&str>, done: bool) -> bool {
        let mut st = self.state.borrow_mut();
        if st.save_faulted.is_some() || !self.active_makers.contains(key) { return false; }
        let Some(intent) = st.d.pending.get_mut(key) else { return false };
        if let Some(id) = oid {
            if id.is_empty() || intent["oid"].as_str().is_some_and(|old| old != id) { return false; }
            intent["oid"] = json!(id);
        }
        let removed = if done { st.d.pending.remove(key) } else { None };
        // No fsync on the shared event loop: losing a binding/retirement only makes a restart more conservative.
        if st.save_unsynced().is_err() {
            if let Some(intent) = removed { st.d.pending.insert(key.to_owned(), intent); }
            return false;
        }
        if done { self.active_makers.remove(key); }
        true
    }

    pub fn reserve_maker(&mut self, key: &str, mut intent: Value) -> bool {
        if key.is_empty() || !intent.is_object() { return false; }
        let day = self.et_day();
        let now_w = self.wall();
        let now_m = self.clock.mono();
        if let Some(l) = self.throttle.last {
            if now_m - l < self.throttle.gap {
                return false;
            }
        }
        let mut st = self.state.borrow_mut();
        if st.save_faulted.is_some() {
            return false;
        }
        if st.d.pending.contains_key(key) { return false; }
        let prev_day = st.d.day.clone();
        let prev_orders = st.d.orders_today;
        let prev_losses = st.d.losses_today;
        let prev_wall = st.d.last_order_wall;
        let prev_throttle = self.throttle.last;
        st.roll(&day);
        if st.d.last_order_wall > 0.0 && now_w - st.d.last_order_wall < self.throttle.gap {
            return false;
        }
        if st.d.orders_today >= self.cfg.max_orders_per_day || self.cfg.entry_slots_exhausted(st.d.orders_today) {
            return false;
        }
        st.d.orders_today += 1;
        st.d.last_order_wall = now_w;
        self.throttle.last = Some(now_m);
        let prev_owner = self.entry_slot_owner.replace(crate::engine::SlotOwner::Maker);
        intent["maker"] = json!(true);
        intent["t"] = json!(now_w);
        let bound = intent.get("slug").and_then(Value::as_str).is_some();
        st.d.pending.insert(key.to_owned(), intent);
        let saved = if self.maker_defer_fsync { st.save_unsynced() } else { st.save_checked() };
        if saved.is_err() {
            st.d.pending.remove(key);
            st.d.day = prev_day;
            st.d.orders_today = prev_orders;
            st.d.losses_today = prev_losses;
            st.d.last_order_wall = prev_wall;
            self.throttle.last = prev_throttle;
            self.entry_slot_owner = prev_owner;
            return false;
        }
        if bound { self.active_makers.insert(key.to_owned()); }
        true
    }
    /// Journal path the maker post worker must fsync before the wire POST (None: already durable / no journal).
    pub fn maker_journal_sync_path(&self) -> Option<std::path::PathBuf> {
        let st = self.state.borrow();
        if self.maker_defer_fsync && st.fsync { st.path.clone() } else { None }
    }
    /// Latch a journal fault reported off-loop (closes live_gate for every purpose, like a failed save).
    pub fn latch_journal_fault(&mut self, why: &str) {
        let mut st = self.state.borrow_mut();
        if st.save_faulted.is_none() { st.save_faulted = Some(why.to_owned()); }
        st.last_save_err = Some(why.to_owned());
    }
    pub fn combined_unhedged_usd(&self) -> f64 {
        self.state.borrow().unhedged_total()
            + self.peers.iter().map(|p| p.st.borrow().unhedged_total()).sum::<f64>()
    }
    pub fn daily_losses_usd(&self) -> f64 {
        let day = self.et_day();
        let mut s = self.state.borrow_mut();
        s.roll(&day);
        let mut losses = s.d.losses_today;
        drop(s);
        for p in &self.peers {
            let mut ps = p.st.borrow_mut();
            ps.roll(&day);
            losses += ps.d.losses_today;
        }
        losses
    }
    pub fn avail_bp_usd(&self) -> Option<f64> {
        if !self.x.check_balance { return None; }
        Some(self.balance_cache.map_or(0.0, |(_, bp)| (bp - self.reserved - self.cfg.bp_buffer_usd).max(0.0)))
    }
    pub(super) fn risk_state_checks(&self, purpose: Purp, cost: f64) -> Result<(), CErr> {
        let day = self.et_day(); let now = self.wall();
        let mut st = self.state.borrow_mut();
        st.roll(&day);
        if st.d.orders_today >= self.cfg.max_orders_per_day { return Err(CErr::Limit(format!("max orders per day reached ({})", self.cfg.max_orders_per_day))); }
        if purpose == Purp::Entry {
            if self.cfg.entry_slots_exhausted(st.d.orders_today) {
                return Err(CErr::Limit("daily order slots reserved for exits".into()));
            }
            let mut losses = st.d.losses_today;
            for p in &self.peers { let mut ps = p.st.borrow_mut(); ps.roll(&day); losses += ps.d.losses_today; }
            if losses >= self.cfg.daily_loss_limit_usd - 1e-9 { return Err(CErr::Limit(format!("daily loss limit reached (${:.2} losses today)", losses))); }
            let mut over = st.overdue(self.cfg.unhedged_max_s, now);
            for p in &self.peers { over.extend(p.st.borrow().overdue(p.unhedged_max_s, now)); }
            if !over.is_empty() { return Err(CErr::Limit(format!("unhedged exposure older than {}s: {}", crate::pyfmt::cfg_num(self.cfg.unhedged_max_s), over.join(",")))); }
            let tot = st.unhedged_total() + self.peers.iter().map(|p| p.st.borrow().unhedged_total()).sum::<f64>();
            if tot + cost > self.cfg.unhedged_cap_usd + 1e-9 { return Err(CErr::Limit(format!("unhedged exposure ${:.2} + ${:.2} over the ${:.2} cap", tot, cost, self.cfg.unhedged_cap_usd))); }
        }
        Ok(())
    }
    pub fn open_unhedged(&mut self, key: &str, usd: f64) { let now = self.wall(); let mut s = self.state.borrow_mut(); s.d.unhedged.insert(key.into(), Unh { usd, since: now }); s.save(); }
    pub fn close_unhedged(&mut self, key: &str) { let fast = self.cfg.fast_post_save; let mut s = self.state.borrow_mut(); s.d.unhedged.remove(key); s.save_post(fast); }
    pub fn overdue_unhedged(&self) -> Vec<String> { self.state.borrow().overdue(self.cfg.unhedged_max_s, self.wall()) }
    pub fn record_pnl(&mut self, usd: f64) -> f64 {
        let d = self.et_day(); let mut s = self.state.borrow_mut(); s.roll(&d);
        if usd < 0.0 {
            s.d.losses_today = crate::pyfmt::round(s.d.losses_today - usd, 6);
            s.d.session_dirty = true;
            s.save();
        }
        s.d.losses_today
    }
    #[cfg(any(test, feature = "mock"))]
    pub fn bench_reset_throttle(&mut self) { self.throttle.last = None; self.exit_throttle.last = None; self.state.borrow_mut().d.last_order_wall = 0.0; }
    pub fn entry_wait_s(&self) -> f64 {
        let gap = 1.0 / self.cfg.orders_per_s;
        let mut w: f64 = 0.0;
        if let Some(l) = self.throttle.last { w = w.max(gap - (self.clock.mono() - l)); }
        let last = self.state.borrow().d.last_order_wall;
        let now = self.wall();
        if 0.0 <= now - last && now - last < gap { w = w.max(gap - (now - last)); }
        w.max(0.0)
    }
    fn wait_order_slot(&mut self, purpose: Purp) {
        let c = self.clock.clone();
        if matches!(purpose, Purp::Hedge | Purp::Unwind) && self.cfg.exit_orders_per_s.is_some() {
            // r21: exits ride their own exit_throttle and no longer stamp last_order_wall, so a hedge/unwind does
            // not lock Taker entries / Maker posts (entry_wait_s) out of the 1/s entry slot for a full second.
            self.exit_throttle.wait(&*c);
            return;
        }
        self.throttle.wait(&*c);
        let gap = 1.0 / self.cfg.orders_per_s;
        let last = self.state.borrow().d.last_order_wall;
        let now = self.wall();
        if 0.0 <= now - last && now - last < gap { self.clock.sleep(gap - (now - last)); }
        let w = self.wall(); self.state.borrow_mut().d.last_order_wall = w;
        if purpose == Purp::Entry { self.entry_slot_owner = Some(crate::engine::SlotOwner::Taker); }
    }
    #[cfg(test)]
    pub(crate) fn test_wait_order_slot(&mut self, purpose: Purp) { self.wait_order_slot(purpose) }

    fn result_from(&self, base: &mut OrderResult, order: Option<&POrder>, execs: &[Value]) {
        let mut fills: Vec<(f64, f64)> = vec![]; let mut small: Vec<Value> = vec![];
        let (mut comm, mut have_comm) = (0.0, false);
        let mut snap: Option<POrder> = None;
        for e in execs {
            let t = sopt(e.get("type"));
            let q = fv(e.get("lastShares"), 0.0); let px = fv(e.get("lastPx"), 0.0);
            if matches!(t.as_deref(), Some("EXECUTION_TYPE_PARTIAL_FILL") | Some("EXECUTION_TYPE_FILL")) && q > 0.0 { fills.push((q, px)); }
            if e.get("commissionNotionalCollected").map_or(false, |x| !x.is_null()) { have_comm = true; comm += fv(e.get("commissionNotionalCollected"), 0.0); }
            if truthy(e.get("order")) { snap = Some(normalize_order(e.get("order"))); }
            small.push(json!({"type": t, "qty": q, "yes_px": px, "trade_id": e.get("tradeId").cloned().unwrap_or(Value::Null),
                              "text": e.get("text").cloned().unwrap_or(Value::Null), "reject": e.get("orderRejectReason").cloned().unwrap_or(Value::Null)}));
        }
        let o: Option<POrder> = order.cloned().or(snap);
        let mut state = o.as_ref().and_then(|o| o.state.clone());
        if state.is_none() && !small.is_empty() {
            let last = small.last().unwrap()["type"].as_str().unwrap_or("").to_string();
            state = match last.as_str() { "EXECUTION_TYPE_FILL" => Some("ORDER_STATE_FILLED"), "EXECUTION_TYPE_CANCELED" => Some("ORDER_STATE_CANCELED"),
                "EXECUTION_TYPE_EXPIRED" => Some("ORDER_STATE_EXPIRED"), "EXECUTION_TYPE_REJECTED" => Some("ORDER_STATE_REJECTED"),
                "EXECUTION_TYPE_NEW" => Some("ORDER_STATE_NEW"), "EXECUTION_TYPE_PARTIAL_FILL" => Some("ORDER_STATE_PARTIALLY_FILLED"), _ => None }.map(String::from);
        }
        let mut filled: f64 = fills.iter().map(|f| f.0).sum();
        if let Some(o) = &o { if o.cum > filled + 1e-9 {
            filled = o.cum;
            let s: f64 = fills.iter().map(|f| f.0).sum();
            if fills.is_empty() || (s - filled).abs() > 1e-9 {
                fills = vec![(filled, if o.yes_avg != 0.0 { o.yes_avg } else { base.yes_limit })];
                base.notes.push("fees estimated from order summary (avgPx), not per-fill".into());
            }
        } }
        let mut yes_avg = if filled > 0.0 { Some(fills.iter().map(|f| f.0 * f.1).sum::<f64>() / filled) } else { None };
        if let Some(o) = &o { if o.yes_avg != 0.0 && filled > 0.0 && o.cum != 0.0 && (o.cum - filled).abs() < 1e-9 { yes_avg = Some(o.yes_avg); } }
        let th = self.theta();
        let fee_exp = if fills.is_empty() { 0.0 } else { fee_for_fills(&fills, th) };
        let actual = match o.as_ref().and_then(|o| o.commission) { Some(c) => Some(c), None => if have_comm { Some(crate::pyfmt::round(comm, 2)) } else { None } };
        base.state = state.clone();
        base.filled_qty = Some(filled);
        base.yes_avg = yes_avg.map(|y| crate::pyfmt::round(y, 6));
        if let Some(y) = yes_avg { base.avg_price = Some(crate::pyfmt::round(if base.yes_no == "yes" { y } else { 1.0 - y }, 6)); }
        base.fee_expected = Some(fee_exp);
        base.fee_charged = Some(actual.unwrap_or(fee_exp));
        let mism = actual.map_or(false, |a| (a - fee_exp).abs() > 0.005);
        base.fee_mismatch = Some(mism);
        if mism { base.notes.push(format!("exchange commission {:.2} differs from formula {:.2}", actual.unwrap(), fee_exp)); }
        let rr = self.rebate_rate();
        base.rebate_rate = Some(rr);
        base.fee_net_expected = Some(crate::pyfmt::round(base.fee_charged.unwrap() * (1.0 - rr), 6));
        base.executions = small.clone();
        if let Some(ap) = base.avg_price { base.cost_usd = Some(crate::pyfmt::round(filled * ap + if base.action == "buy" { base.fee_charged.unwrap() } else { 0.0 }, 6)); }
        let st = state.as_deref();
        base.status = if filled >= base.req_qty - 1e-9 && filled > 0.0 { "filled".into() }
            else if filled > 0.0 { if terminal(st) || st.is_none() { "partial".into() } else { "partial_open".into() } }
            else if st == Some("ORDER_STATE_REJECTED") {
                let rej: Vec<String> = small.iter().filter(|x| x["type"].as_str() == Some("EXECUTION_TYPE_REJECTED"))
                    .map(|x| if truthy(x.get("reject")) { sval(&x["reject"]) } else { sopt(x.get("text")).unwrap_or_else(|| "None".into()) }).collect();
                if base.reject_reason.is_none() { base.reject_reason = Some(rej.last().cloned().unwrap_or_else(|| "rejected".into())); }
                "rejected".into()
            }
            else if matches!(st, Some("ORDER_STATE_NEW") | Some("ORDER_STATE_PENDING_NEW") | Some("ORDER_STATE_PENDING_RISK") | Some("ORDER_STATE_PARTIALLY_FILLED") | Some("ORDER_STATE_PENDING_CANCEL") | Some("ORDER_STATE_PENDING_REPLACE")) { "resting".into() }
            else { "no_fill".into() };
    }

    pub fn place(&mut self, q: &PlaceReq) -> Result<OrderResult, CErr> {
        match self.place_begin(q, false)? { PBegun::Done(r) => Ok(r), PBegun::Pending(p) => self.place_finish(*p) }
    }
    /// Everything place() does up to and including the journal write; with send_now the order bytes also leave here
    /// (leg_dispatch concurrent) and place_finish() reads the reply. A failed write is AMBIGUOUS (lookup, never resent).
    pub fn place_begin(&mut self, q: &PlaceReq, send_now: bool) -> Result<PBegun, CErr> {
        if self.kill_blocks(Some(q.purpose), q.intent_id.as_deref()) { return Err(CErr::KillSwitch("kill switch file present; no orders".into())); }
        // stricter: PM US fill-or-kill is disabled; refused before any request, and it stops PM US orders
        if q.tif == TifK::Fok { return Err(CErr::FokDisabled("PM US: FOK orders are disabled; this build never sends them".into())); }
        if q.tif == TifK::Gtc { return Err(CErr::Value("resting GTC orders are never sent by the trader".into())); }
        let live = self.mode == Mode::Live;
        let mut market = q.market.clone();
        if live {
            if let Some(err) = self.state.borrow().save_faulted.clone() {
                return Err(CErr::State(format!("journal persistence failed (fail-closed): {}", err)));
            }
            let (ok, why) = self.live_gate(Some(q.purpose), q.intent_id.as_deref());
            if !ok { return Err(CErr::LiveGate(format!("PM US live gate closed: {}", why))); }
            if market.is_none() && self.x.check_market { market = Some(self.market_meta(&q.mkt, false)?); }
        }
        let (qty, p, yes_px, mf, cost) = self.validate(q, market.as_ref())?;
        if q.act == Act::Sell && live && self.x.check_position {
            let have = self.held_for_sell(&q.mkt, q.yes)?;
            if have <= 0.0 { return Err(CErr::Limit(format!("nothing held on the {} side of {}; a sell would open the other side", yn(q.yes), q.mkt))); }
            if qty > have + 1e-9 { return Err(CErr::Limit(format!("selling {} but only {} held on {}", crate::pyfmt::pystr(qty), crate::pyfmt::pystr(have), yn(q.yes)))); }
        }
        self.risk_state_checks(q.purpose, cost)?;
        if q.act == Act::Buy && live && self.x.check_balance {
            let bp = self.balances(false)?;
            if bp - self.reserved < cost + self.cfg.bp_buffer_usd { return Err(CErr::Limit(format!("buying power ${:.2} (less ${:.2} reserved) short of ${:.2} + buffer", bp, self.reserved, cost))); }
        }
        let mut body = Vec::with_capacity(320);
        crate::orders::pm_body(&mut body, &q.mkt, q.yes, yes_px, qty, q.tif, q.act, self.x.max_block_time_s)?;
        let idem = q.idem.clone().unwrap_or_else(|| crate::orders::new_cid("pmus-"));
        let mut res = OrderResult { venue: "pm", idem_key: idem.clone(), slug: q.mkt.clone(), yes_no: yn(q.yes), action: act_s(q.act), purpose: purp_s(q.purpose),
            tif: tif_s(q.tif), req_qty: qty, limit_price: p, yes_limit: yes_px, ..Default::default() };
        if !live {
            res.status = "dry_run".into(); res.fee_expected = Some(mf); res.cost_usd = Some(crate::pyfmt::round(cost, 6));
            res.notes.push("not sent (mode=dry)".into());
            return Ok(PBegun::Done(res));
        }
        if self.x.preview_before_create {
            let bodyv: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let c = self.clock.clone(); self.read_th.wait(&*c);
            let pb = serde_json::to_vec(&json!({"request": bodyv})).unwrap_or_default();
            let pr = self.request("POST", API_HOST, "/v1/order/preview", Some(&pb), &[], true, None, 3, false)?;
            if pr.status != 200 {
                res.status = "rejected".into();
                res.reject_reason = Some(format!("preview failed: HTTP {} {}", pr.status, error_text(&pr.body).chars().take(120).collect::<String>()));
                return Ok(PBegun::Done(res));
            }
        }
        let body_str = String::from_utf8_lossy(&body).into_owned();
        {
            let w = self.wall();
            let mut st = self.state.borrow_mut();
            st.d.pending.insert(idem.clone(), json!({"slug": q.mkt, "body_raw": body_str, "t": w, "purpose": purp_s(q.purpose), "qty": qty, "yes_px": yes_px}));
            st.d.orders_today += 1;
        }
        self.wait_order_slot(q.purpose);
        let save_res = self.state.borrow_mut().save_checked();
        if let Err(e) = save_res {
            let mut st = self.state.borrow_mut();
            st.d.pending.remove(&idem);
            st.d.orders_today = st.d.orders_today.saturating_sub(1);
            return Err(CErr::State(e));
        }
        let t_sent = self.wall();
        self.log("send", format!("idem={} purpose={} body={}", idem, purp_s(q.purpose), body_str));
        let sent = if send_now { Some(self.order_post_begin(&body, &idem)) } else { None };
        Ok(PBegun::Pending(Box::new(PPending { q: q.clone(), res, idem, body, body_str, t_sent, sent })))
    }
    pub fn place_finish(&mut self, p: PPending) -> Result<OrderResult, CErr> {
        let PPending { q, mut res, idem, body, body_str, t_sent, sent } = p;
        let q = &q;
        let mut t_reply = None;
        let rr = match sent {
            None => self.request("POST", API_HOST, "/v1/orders", Some(&body), &[], true, Some(&idem), 0, false),
            Some(Err(e)) => Err(e),
            Some(Ok(())) => self.order_post_finish(),
        };
        let r = match rr {
            Ok(r) => { t_reply = Some(self.wall()); Some(r) }
            Err(CErr::Network(e)) => { self.log("ambiguous", format!("idem={} why={}", idem, e)); None }
            Err(CErr::Auth(e)) => { let mut st = self.state.borrow_mut(); st.d.pending.remove(&idem); st.save(); return Err(CErr::Auth(e)); }
            Err(e) => return Err(e),
        };
        let kind = Self::classify(r.as_ref());
        let bodyv = if kind == "ambiguous" || kind == "aborted" { serde_json::from_str(&body_str).unwrap_or(Value::Null) } else { Value::Null };
        res = self.handle_create(res, &bodyv, &idem, r.as_ref(), t_sent, q)?;
        res.t_sent = Some(t_sent); res.t_reply = t_reply;
        if res.t_exch.is_none() { res.t_exch = exch_time(r.as_ref().map(|r| &r.body)); }
        let filled = res.filled_qty.unwrap_or(0.0);
        {
            let w = self.wall();
            let mut st = self.state.borrow_mut();
            st.d.pending.remove(&idem);
            if (res.status == "resting" || res.status == "partial_open") && res.order_id.is_some() {
                st.d.open_orders.insert(res.order_id.clone().unwrap(), json!({"slug": q.mkt, "idem": idem, "t": t_sent}));
            }
            let key = q.intent_id.clone().unwrap_or_else(|| idem.clone());
            if q.purpose == Purp::Entry && filled > 0.0 { st.d.unhedged.insert(key, Unh { usd: res.cost_usd.unwrap_or(0.0), since: w }); }
            else if q.purpose != Purp::Entry && q.intent_id.is_some() && res.status == "filled" { st.d.unhedged.remove(&key); }
            st.save_post(self.cfg.fast_post_save);
        }
        if q.act == Act::Buy { if let Some(c) = res.cost_usd { if c != 0.0 { self.reserved += c; } } }
        if filled != 0.0 { self.record_fill(&q.mkt, q.yes, q.act, filled); }
        self.log("result", serde_json::to_string(&res).unwrap_or_default());
        Ok(res)
    }

    /// -> ok | reject | fok_no_fill | latency_reject | rate_limited | aborted | ambiguous
    pub fn classify(r: Option<&Resp>) -> &'static str {
        let r = match r { None => return "ambiguous", Some(r) => r };
        let reasons: Vec<String> = error_reasons(&r.body).iter().map(|x| x.to_uppercase()).collect();
        let text = error_text(&r.body).to_lowercase();
        if r.status == 200 { return "ok"; }
        if r.status == 409 && reasons.iter().any(|x| x == "FOK_NOT_FILLED") { return "fok_no_fill"; }
        if reasons.iter().any(|x| x == "ORDER_OUTCOME_UNKNOWN") { return "ambiguous"; }
        let code = r.body.get("code").map(sval);
        if (r.body.is_object() && matches!(code.as_deref(), Some("10") | Some("ABORTED"))) || text.contains("aborted") { return "aborted"; }
        if r.status == 429 { return "rate_limited"; }
        if LATENCY_REJECT_TEXT.iter().any(|t| text.contains(t)) { return "latency_reject"; }
        if r.status >= 500 { return "ambiguous"; }
        if r.status == 409 { return if text.contains("abort") { "aborted" } else { "reject" }; }
        "reject"
    }
    fn evidence(&mut self, slug: &str, body: &Value, t_sent: f64) -> (Option<POrder>, usize, bool) {
        let mut found = None;
        let mut err = false;
        let want_intent = body.get("intent").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let px = fv(body.get("price").and_then(|p| p.get("value")), 0.0);
        let qty = fv(body.get("quantity"), 0.0);
        match self.open_orders(slug) {
            Ok(os) => {
                for o in os { if o.intent.as_deref() == Some(want_intent.as_str()) && (o.yes_price - px).abs() < 1e-6 && (o.qty - qty).abs() < 1e-9 { found = Some(o); break; } }
            }
            Err(_) => { err = true; }
        }
        let mut hits = 0;
        match self.recent_trades(slug) { Ok(ts) => { for (t, _) in ts { if t.map_or(true, |t| t >= t_sent - 5.0) { hits += 1; } } } Err(_) => err = true }
        (found, hits, err)
    }
    fn handle_create(&mut self, mut res: OrderResult, body: &Value, idem: &str, r: Option<&Resp>, t_sent: f64, q: &PlaceReq) -> Result<OrderResult, CErr> {
        let kind = Self::classify(r);
        if kind == "ambiguous" || kind == "aborted" {
            if q.intent_id.as_deref().is_some_and(|id| id.starts_with("mk-") || id.starts_with("mks-")) {
                // A matching price and quantity cannot prove identity after a lost reply.
                return Err(CErr::Ambiguous("unconfirmed maker unwind, reconcile by order identity".into()));
            }
            let (o, hits, err) = self.evidence(&q.mkt, body, t_sent);
            let mut diag = IocDiag::default();
            diag.evidence = format!("open_found={},trades_seen={}{}", o.is_some(), hits, if err { ",unreadable" } else { "" });
            if o.is_none() && hits == 0 && !err {
                // r18: an IOC that landed and expired 0 filled is never in open orders and has no trade, so look for
                // positive terminal 0-fill proof (reply order id -> GET /v1/order/{id}, else the private order stream).
                if let Some((id, state)) = self.ioc_zero_fill_proof(body, r, t_sent, &mut diag) {
                    res.order_id = Some(id);
                    res.state = Some(state);
                    res.status = "no_fill".into();
                    res.filled_qty = Some(0.0); res.fee_charged = Some(0.0); res.fee_expected = Some(0.0); res.fee_net_expected = Some(0.0);
                    res.notes.push("ambiguous IOC create resolved: order confirmed terminal with 0 filled".into());
                    eprintln!("{}", diag.line(idem, q.intent_id.as_deref(), kind, &ioc_http_status(r), "cleared_zero_fill"));
                    return Ok(res);
                }
            }
            if let Some(o) = o {
                eprintln!("{}", diag.line(idem, q.intent_id.as_deref(), kind, &ioc_http_status(r), "resolved_open_orders"));
                res.order_id = o.id.clone();
                res.notes.push("ambiguous create resolved by open-orders lookup".into());
                let fresh = match &o.id { Some(id) => self.fetch_order(id)?.unwrap_or(o.clone()), None => o.clone() };
                self.result_from(&mut res, Some(&fresh), &[]);
                return Ok(res);
            }
            eprintln!("{}", diag.line(idem, q.intent_id.as_deref(), kind, &ioc_http_status(r), "halted"));
            self.trip(&format!("ambiguous create could not be resolved (idem {})", idem));
            // message text exactly as pt129 (its wording names the same-key resend even with max_same_key_resends 0); evidence to the log
            self.log("ambiguous", format!("idem={} kind={} trades_seen={}{}", idem, kind, hits, if err { " trades_unreadable" } else { "" }));
            return Err(CErr::Ambiguous("PM order outcome unknown after lookup and same-key resend. Kill switch on.".into()));
        }
        if kind == "ok" { return self.finish_ok(res, &r.unwrap().body); }
        res.status = if kind == "fok_no_fill" { "no_fill".into() } else { "rejected".into() };
        res.filled_qty = Some(0.0); res.fee_charged = Some(0.0); res.fee_expected = Some(0.0); res.fee_net_expected = Some(0.0);
        match kind {
            "fok_no_fill" => res.reject_reason = Some("FOK_NOT_FILLED".into()),
            "latency_reject" => { res.reject_reason = Some("latency_reject".into()); res.retryable = Some(true); }
            "rate_limited" => { res.reject_reason = Some("rate_limited".into()); res.retryable = Some(true); }
            _ => {
                let b = &r.unwrap().body;
                let rs = error_reasons(b);
                let t: String = error_text(b).chars().take(160).collect();
                let mut why = if let Some(x) = rs.first() { x.clone() } else { t };
                if why.is_empty() { why = format!("HTTP {}", r.unwrap().status); }
                if error_text(b).to_lowercase().contains("fok orders are disabled") { why = "FOK orders are disabled".into(); }
                res.reject_reason = Some(why); res.retryable = Some(false);
            }
        }
        Ok(res)
    }
    fn finish_ok(&mut self, mut res: OrderResult, b: &Value) -> Result<OrderResult, CErr> {
        res.order_id = sopt(b.get("id"));
        let execs: Vec<Value> = b.get("executions").and_then(|x| x.as_array()).cloned().unwrap_or_default();
        self.result_from(&mut res, None, &execs);
        if !terminal(res.state.as_deref()) || truthy(b.get("pending")) {
            if res.order_id.is_none() { return Err(CErr::Ambiguous("missing PM order identity".into())); }
            res = self.settle(res).map_err(|e| CErr::Ambiguous(format!("PM settlement unresolved: {e}")))?;
            if !terminal(res.state.as_deref()) { return Err(CErr::Ambiguous("PM order still open".into())); }
        }
        Ok(res)
    }
    /// r18/r19: positive proof that an ambiguous IOC create ended EXPIRED / CANCELED / REJECTED with exactly 0 filled.
    /// Only called from the ambiguous-reply path after the open-orders + recent-trades lookup found nothing.
    /// Returns None (caller keeps the existing fail-closed kill) unless the proof is unambiguous.
    /// r19: reply id -> GET /v1/order/{id}; if that GET fails or is not terminal, fall through to this process's own
    /// private order-stream record and wait up to IOC_PROOF_WAIT_S (error path only). A single stream candidate that is
    /// still non-terminal (NEW) is confirmed by GET /v1/order/{id}. Any fill, identity conflict, or >1 candidate fails closed.
    fn ioc_zero_fill_proof(&mut self, body: &Value, r: Option<&Resp>, t_sent: f64, d: &mut IocDiag) -> Option<(String, String)> {
        if body.get("tif").and_then(|x| x.as_str()) != Some("TIME_IN_FORCE_IMMEDIATE_OR_CANCEL") { d.note("not_ioc"); return None; }
        let slug = body.get("marketSlug").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let want_intent = body.get("intent").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let px = fv(body.get("price").and_then(|p| p.get("value")), 0.0);
        let qty = fv(body.get("quantity"), 0.0);
        if slug.is_empty() || want_intent.is_empty() || !(qty > 0.0) { d.note("bad_body"); return None; }
        // 1) the unclear reply itself carried exactly one order id: confirm it with GET /v1/order/{id}
        let mut reply_id: Option<String> = None;
        if let Some(b) = r.map(|r| &r.body) {
            let mut ids: Vec<String> = vec![];
            let mut add = |v: Option<&Value>| { if let Some(s) = v.and_then(|x| x.as_str()).filter(|s| !s.is_empty()) { if !ids.iter().any(|i| i == s) { ids.push(s.to_string()); } } };
            add(b.get("id"));
            add(b.get("order").and_then(|o| o.get("id")));
            for e in b.get("executions").and_then(|x| x.as_array()).map(|a| a.as_slice()).unwrap_or(&[]) {
                add(e.get("order").and_then(|o| o.get("id")));
            }
            d.reply_ids = ids.len();
            if ids.len() > 1 { d.note("reply_multiple_ids"); return None; }
            reply_id = ids.first().cloned();
        }
        let mut get_calls = 0u32;
        if let Some(id) = reply_id.clone() {
            match self.ioc_check_get(&id, &slug, &want_intent, px, qty, &mut get_calls, d) {
                IocGet::Proof(st) => { d.note("reply_get_terminal_zero_fill"); return Some((id, st)); }
                IocGet::Contradicted => { d.note("reply_get_contradicted"); return None; }
                // r19 fix 3: GET failed / non-terminal / inconclusive -> fall through to the private-stream observer.
                IocGet::Inconclusive => d.note("reply_get_inconclusive_fallback_stream"),
            }
        }
        // 2) private order stream record (separate observer thread). The record must be continuous since before the send.
        //    r19 fix 1: wait (error path only) up to IOC_PROOF_WAIT_S for positive proof.
        if !self.ioc_obs && reply_id.is_none() { d.note("observer_disabled"); return None; }
        if self.ioc_obs { d.paths.push("stream"); }
        let t0 = self.clock.mono();
        let mut last_get_mono = t0;
        // the reply id was just checked above; re-check it no more often than IOC_GET_RECHECK_S
        let mut checked_id: Option<String> = reply_id.clone();
        loop {
            let (started, connected) = super::pm_priv_obs::status();
            d.obs = format!("started={},connected={}", started, connected);
            let view = if self.ioc_obs { super::pm_priv_obs::view_since(t_sent - 1.0) } else { None };
            let mut cand: Option<String> = None;
            if let Some(view) = view.as_ref() {
                // candidates: non-snapshot IOC executions on this slug / intent / price / qty created around the send
                let mut cands: Vec<String> = vec![];
                let mut untimed_other = false;
                for e in &view.evs {
                    if e.snapshot || e.slug != slug { continue; }
                    if e.tif.as_deref().map_or(false, |t| t != "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL") { continue; }
                    let same = e.intent.as_deref() == Some(want_intent.as_str()) && e.price.map_or(false, |p| (p - px).abs() < 1e-6)
                        && e.qty.map_or(false, |q| (q - qty).abs() < 1e-9);
                    if !same { continue; }
                    match e.create_t {
                        Some(c) if c >= t_sent - 1.0 && c <= t_sent + 10.0 => { if !cands.contains(&e.id) { cands.push(e.id.clone()); } }
                        Some(_) => {}
                        None => { if e.rx >= t_sent - 1.0 { untimed_other = true; } }
                    }
                }
                d.cands = cands.len() as i64;
                if untimed_other { d.note("stream_untimed_candidate"); return None; }
                if cands.len() > 1 { d.note("stream_multiple_candidates"); return None; }
                cand = cands.first().cloned();
                if let (Some(rid), Some(c)) = (reply_id.as_ref(), cand.as_ref()) {
                    if rid != c { d.note("stream_candidate_differs_from_reply_id"); return None; }
                }
                if let Some(id) = cand.clone() {
                    // every execution recorded for that order id must show no fill at all
                    let mine: Vec<&super::pm_priv_obs::ObsEvt> = view.evs.iter().filter(|e| e.id == id && !e.snapshot).collect();
                    let any_fill = mine.iter().any(|e| e.cum.map_or(true, |c| c != 0.0) && !(e.cum.is_none() && e.exec_type == "EXECUTION_TYPE_NEW")
                        || e.last_shares.map_or(false, |l| l != 0.0)
                        || e.exec_type.contains("FILL")
                        || matches!(e.state.as_str(), "ORDER_STATE_FILLED" | "ORDER_STATE_PARTIALLY_FILLED"));
                    if any_fill { d.note("stream_fill_seen"); return None; }
                    let term = mine.iter().find(|e| ZERO_TERMINAL_IOC.contains(&e.state.as_str()) && e.cum == Some(0.0));
                    if let Some(t) = term { d.note("stream_terminal_zero_fill"); return Some((id, t.state.clone())); }
                }
            } else if reply_id.is_none() {
                // no trustworthy stream record and no reply id to re-check: unchanged fail-closed behaviour
                d.note("observer_unavailable");
                return None;
            }
            // r19 fix 2: a single stream candidate still non-terminal (e.g. NEW), or the reply id whose first GET was
            // inconclusive: confirm by GET /v1/order/{id}; re-check at most every IOC_GET_RECHECK_S while waiting.
            if let Some(id) = cand.clone().or_else(|| reply_id.clone()) {
                let new_id = checked_id.as_deref() != Some(id.as_str());
                let due = new_id || self.clock.mono() - last_get_mono >= IOC_GET_RECHECK_S;
                if due && get_calls < IOC_GET_MAX_CALLS {
                    checked_id = Some(id.clone());
                    last_get_mono = self.clock.mono();
                    match self.ioc_check_get(&id, &slug, &want_intent, px, qty, &mut get_calls, d) {
                        IocGet::Proof(st) => { d.note("get_terminal_zero_fill"); return Some((id, st)); }
                        IocGet::Contradicted => { d.note("get_contradicted"); return None; }
                        IocGet::Inconclusive => {}
                    }
                }
            }
            let el = self.clock.mono() - t0;
            d.waited_ms = (el * 1000.0).round() as i64;
            if el >= IOC_PROOF_WAIT_S { d.note("timeout"); return None; }
            self.clock.sleep(0.1);
        }
    }
    /// r19: GET /v1/order/{id} verdict for the ambiguous-IOC proof.
    fn ioc_check_get(&mut self, id: &str, slug: &str, want_intent: &str, px: f64, qty: f64, calls: &mut u32, d: &mut IocDiag) -> IocGet {
        *calls += 1;
        if !d.paths.contains(&"get") { d.paths.push("get"); }
        let (status, got) = self.fetch_order_diag(id);
        d.get_status = status;
        match got {
            Ok(Some(o)) => {
                d.get_state = o.state.clone().unwrap_or_else(|| "none".into());
                if o.id.as_deref() != Some(id) { return IocGet::Contradicted; }
                if o.cum != 0.0 || matches!(o.state.as_deref(), Some("ORDER_STATE_FILLED") | Some("ORDER_STATE_PARTIALLY_FILLED")) { return IocGet::Contradicted; }
                let ident = o.slug.as_deref() == Some(slug) && o.intent.as_deref() == Some(want_intent)
                    && (o.qty - qty).abs() < 1e-9 && (o.yes_price - px).abs() < 1e-6;
                if !ident { return IocGet::Contradicted; }
                match o.state.as_deref() {
                    Some(st) if ZERO_TERMINAL_IOC.contains(&st) => if o.explicit_zero_fill && o.cum == 0.0 { IocGet::Proof(st.to_string()) } else { IocGet::Inconclusive },
                    Some("ORDER_STATE_REPLACED") => IocGet::Contradicted,
                    _ => IocGet::Inconclusive,
                }
            }
            Ok(None) => { d.get_state = "not_found".into(); IocGet::Inconclusive }
            Err(_) => { d.get_state = "error".into(); IocGet::Inconclusive }
        }
    }
    /// GET /v1/order/{id} with the HTTP status kept for the r19 diagnostic ("none" = no response / network error).
    fn fetch_order_diag(&mut self, id: &str) -> (String, Result<Option<POrder>, CErr>) {
        // single attempt, no 5xx/network retries: this runs inside the bounded proof wait on the error path only
        let c = self.clock.clone(); self.read_th.wait(&*c);
        let r = match self.request("GET", API_HOST, &format!("/v1/order/{}", quote(id)), None, &[], true, None, 0, false) { Ok(r) => r, Err(e) => return ("none".into(), Err(e)) };
        crate::wire_capture::pm_get_order(r.status, &r.body);
        let st = r.status.to_string();
        if r.status == 404 { return (st, Ok(None)); }
        if r.status != 200 { return (st, Err(CErr::Venue(format!("order lookup failed (HTTP {})", r.status)))); }
        (st, Ok(Some(normalize_order(r.body.get("order")))))
    }
    fn settle(&mut self, mut res: OrderResult) -> Result<OrderResult, CErr> {
        let id = res.order_id.clone().unwrap();
        for _ in 0..self.x.settle_polls {
            let o = self.fetch_order(&id)?;
            let o = match o { None => { self.clock.sleep(1.0); continue; } Some(o) => o };
            let mut r2 = res.clone();
            self.result_from(&mut r2, Some(&o), &[]);
            if o.id.as_deref() != Some(&id) || r2.filled_qty.unwrap_or(0.0) + 1e-9 < res.filled_qty.unwrap_or(0.0) {
                return Err(CErr::Ambiguous("PM settlement identity or quantity regression".into()));
            }
            if !res.executions.is_empty() && r2.executions.is_empty() { r2.executions = res.executions.clone(); }
            res = r2;
            if terminal(o.state.as_deref()) { return Ok(res); }
            self.clock.sleep(1.0);
        }
        Err(CErr::Ambiguous("PM settlement polling ended without terminal proof".into()))
    }
    pub fn cancel(&mut self, order_id: &str, slug: &str) -> Result<String, CErr> {
        if self.mode != Mode::Live { return Ok("dry_run".into()); }
        if self.signer.is_none() { return Err(CErr::Mode("no keys loaded".into())); }
        self.wait_order_slot(Purp::Unwind);
        if let Err(e) = self.state.borrow_mut().save_checked() {
            return Err(CErr::State(e));
        }
        let b = serde_json::to_vec(&json!({"marketSlug": slug})).unwrap_or_default();
        let http = match self.request("POST", API_HOST, &format!("/v1/order/{}/cancel", quote(order_id)), Some(&b), &[], true, None, 3, true) {
            Ok(r) => Some(r.status), Err(CErr::Network(_)) => None, Err(e) => return Err(e) };
        let o = match self.fetch_order(order_id) { Ok(o) => o, Err(CErr::Auth(e)) => return Err(CErr::Auth(e)), Err(_) => None };
        let fin = o.as_ref().and_then(|o| o.state.clone());
        if terminal(fin.as_deref()) { let mut st = self.state.borrow_mut(); st.d.open_orders.remove(order_id); st.save(); }
        self.log("cancel", format!("order_id={} http={:?} state={:?}", order_id, http, fin));
        Ok(if fin.as_deref() == Some("ORDER_STATE_CANCELED") { "canceled".into() } else { fin.unwrap_or_else(|| "unknown".into()) })
    }
    pub fn trip(&mut self, reason: &str) {
        self.tripped = true;
        if let Some(k) = &self.kill_file { let _ = std::fs::write(k, format!("{} {}\n", crate::tm::fmt_us(crate::tm::from_secs_f(self.wall())), reason)); }
        self.log("kill_switch", reason.to_string());
    }
    pub fn kill(&mut self, reason: &str) -> Vec<(String, String)> {
        self.trip(reason);
        let oo: Vec<(String, Value)> = self.state.borrow().d.open_orders.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let mut out = vec![];
        for (oid, info) in oo {
            let s = info.get("slug").and_then(|x| x.as_str()).unwrap_or("").to_string();
            out.push((oid.clone(), match self.cancel(&oid, &s) { Ok(s) => s, Err(e) => format!("error: {}", e) }));
        }
        out
    }
    pub fn reconcile_startup(&mut self) -> Result<(usize, usize, usize), CErr> {
        let pend: Vec<(String, Value)> = self.state.borrow().d.pending.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let (mut resolved, mut unresolved) = (0, 0);
        for (idem, p) in pend {
            // Never resolve a pre-crash worker request from an empty trade list.
            if p["maker"] == true { unresolved += 1; continue; }
            let slug = p.get("slug").and_then(|x| x.as_str()).unwrap_or("").to_string();
            let body = p.get("body").cloned().or_else(|| p.get("body_raw").and_then(|x| x.as_str()).and_then(|s| serde_json::from_str(s).ok())).unwrap_or(Value::Null);
            let t = fv(p.get("t"), 0.0);
            let (o, hits, err) = self.evidence(&slug, &body, t);
            if let Some(o) = o {
                let Some(id) = o.id.as_ref().filter(|id| !id.is_empty()) else {
                    unresolved += 1; continue;
                };
                if err || hits > 0 || !o.explicit_zero_fill { unresolved += 1; continue; }
                let mut st = self.state.borrow_mut();
                st.d.open_orders.insert(id.clone(), json!({"slug": slug, "idem": idem, "t": t}));
                st.d.pending.remove(&idem); resolved += 1;
            } else if hits > 0 || err { unresolved += 1; }
            else { self.state.borrow_mut().d.pending.remove(&idem); resolved += 1; }
        }
        let oo: Vec<String> = self.state.borrow().d.open_orders.keys().cloned().collect();
        let mut still = 0;
        for oid in oo {
            match self.fetch_order(&oid) {
                Ok(Some(o)) => {
                    if o.id.as_deref() != Some(oid.as_str()) || !o.explicit_zero_fill {
                        unresolved += 1;
                    } else if matches!(o.state.as_deref(), Some("ORDER_STATE_CANCELED") |
                        Some("ORDER_STATE_EXPIRED") | Some("ORDER_STATE_REJECTED")) {
                        self.state.borrow_mut().d.open_orders.remove(&oid);
                        resolved += 1;
                    } else if o.state.is_some() {
                        still += 1;
                    } else {
                        unresolved += 1;
                    }
                }
                Ok(None) | Err(_) => {
                    unresolved += 1;
                }
            }
        }
        if unresolved == 0 && self.state.borrow().save_faulted.is_none() {
            self.state.borrow_mut().d.session_dirty = true;
        }
        let saved = { self.state.borrow_mut().save_checked() };
        if let Err(e) = saved { return Err(CErr::State(e)); }
        if unresolved > 0 { self.trip("startup: unresolved placements/open orders in journal"); }
        Ok((resolved, unresolved, still))
    }
}

/// pm_client.exch_time: the exchange's own time for a fill from a create-order response (first FILL execution).
pub fn exch_time(body: Option<&Value>) -> Option<Value> {
    let ex = body?.get("executions")?.as_array()?;
    for e in ex {
        if !e.is_object() || !sval(e.get("type").unwrap_or(&Value::Null)).contains("FILL") { continue; }
        for k in ["transactTime", "transact_time_ms", "createTime", "timestamp", "time", "updateTime"] {
            if let Some(v) = e.get(k).filter(|v| truthy(Some(v))) {
                if k == "transact_time_ms" { return sval(v).trim().parse::<i64>().ok().map(Value::from); }
                return Some(v.clone());
            }
        }
    }
    None
}
