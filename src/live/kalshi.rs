//! Kalshi live order client: a line-by-line port of orders/kalshi_live.py (pt129) onto a keep-alive transport.
//! Leg 1 = fill_or_kill, hedges/exits = immediate_or_cancel, whole contracts, Ed25519 (or RSA-PSS) signed REST.
//! stricter: an order POST is never re-sent after HTTP 429 (Python retries 429 up to 3 times with the same body).
//! max_resends is forced to 0: an ambiguous create is looked up by client_order_id and, if not found, the kill file
//! is tripped and AmbiguousOrderError stops the venue. Nothing ever re-sends an order.
use super::clock::{et_date, Clock};
use super::common::*;
use super::http::{Resp, Transport};
use super::pstate::{PState, Unh};
use crate::config::VenueCfg;
use crate::risk::{self, Act, Purp, TifK};
use crate::sign::Signer;
use serde_json::{json, Value};
use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;

pub const HOSTS: [&str; 2] = ["external-api.kalshi.com", "api.elections.kalshi.com"];
pub const PATH_PREFIX: &str = "/trade-api/v2";
pub const CID_PREFIX: &str = "pmpk-";
const MIN_CACHE_S: f64 = 30.0;

/// Kalshi-only settings (kalshi_live.DEFAULTS keys that VenueCfg does not carry).
#[derive(Clone, Debug)]
pub struct KExtra {
    pub check_market: bool, pub check_exchange: bool, pub check_balance: bool, pub check_position: bool,
    pub market_cache_s: f64, pub balance_cache_s: f64, pub exchange_cache_s: f64,
    pub lookup_tries: u32, pub lookup_wait_s: f64, pub keepalive_idle_s: f64, pub max_clock_skew_s: f64,
    pub subaccount: Option<i64>, pub fill_trust_s: f64,
}
impl Default for KExtra {
    fn default() -> Self { KExtra { check_market: true, check_exchange: true, check_balance: true, check_position: true, market_cache_s: 60.0,
        balance_cache_s: 30.0, exchange_cache_s: 30.0, lookup_tries: 3, lookup_wait_s: 1.0, keepalive_idle_s: 20.0, max_clock_skew_s: 5.0, subaccount: None, fill_trust_s: 30.0 } }
}
impl KExtra {
    pub fn from_json(v: &Value) -> KExtra {
        let mut k = KExtra::default();
        let b = |n: &str, d: bool| v.get(n).and_then(|x| x.as_bool()).unwrap_or(d);
        let f = |n: &str, d: f64| v.get(n).and_then(|x| x.as_f64()).unwrap_or(d);
        k.check_market = b("check_market", true); k.check_exchange = b("check_exchange", true); k.check_balance = b("check_balance", true); k.check_position = b("check_position", true);
        k.market_cache_s = f("market_cache_s", 60.0).max(MIN_CACHE_S); k.balance_cache_s = f("balance_cache_s", 30.0).max(MIN_CACHE_S); k.exchange_cache_s = f("exchange_cache_s", 30.0).max(MIN_CACHE_S);
        k.lookup_tries = f("lookup_tries", 3.0) as u32; k.lookup_wait_s = f("lookup_wait_s", 1.0); k.keepalive_idle_s = f("keepalive_idle_s", 20.0);
        k.max_clock_skew_s = f("max_clock_skew_s", 5.0); k.subaccount = v.get("subaccount").and_then(|x| x.as_i64()); k.fill_trust_s = f("fill_trust_s", 30.0);
        k
    }
}

/// normalize_order
#[derive(Clone, Debug, Default)]
pub struct KOrder { pub explicit_zero_fill: bool, pub id: Option<String>, pub cid: Option<String>, pub status: Option<String>, pub filled: f64, pub remaining: f64,
    pub yes_price: Option<f64>, pub taker_cost: Option<f64>, pub maker_cost: f64, pub fees: f64, pub fees_known: bool }
pub fn normalize_order(o: Option<&Value>) -> KOrder {
    let e = json!({}); let o = o.filter(|x| x.is_object()).unwrap_or(&e);
    let g = |k: &str| o.get(k);
    KOrder { explicit_zero_fill: match o.get("fill_count_fp") {
            Some(Value::Number(n)) => n.as_f64() == Some(0.0),
            Some(Value::String(s)) => s.trim().parse::<f64>().ok() == Some(0.0),
            _ => false,
        }, id: sopt(g("order_id")), cid: sopt(g("client_order_id")), status: sopt(g("status")), filled: fv(g("fill_count_fp"), 0.0),
        remaining: fv(g("remaining_count_fp"), 0.0), yes_price: fvo(g("yes_price_dollars")),
        taker_cost: if g("taker_fill_cost_dollars").map_or(true, |x| x.is_null()) { None } else { fvo(g("taker_fill_cost_dollars")) },
        maker_cost: fv(g("maker_fill_cost_dollars"), 0.0), fees: fv(g("taker_fees_dollars"), 0.0) + fv(g("maker_fees_dollars"), 0.0),
        fees_known: g("taker_fees_dollars").map_or(false, |x| !x.is_null()) || g("maker_fees_dollars").map_or(false, |x| !x.is_null()) }
}

pub fn fee_expected(qty: f64, p: f64) -> f64 { if qty <= 0.0 { 0.0 } else { crate::pyfmt::quant_ceil(0.07 * qty * p * (1.0 - p), 4) } }
pub fn max_fee(qty: f64, p: f64) -> f64 { if qty <= 0.0 { 0.0 } else { crate::pyfmt::quant_ceil(0.07 * qty * p * (1.0 - p), 2) } }
pub fn new_cid() -> String { crate::orders::new_cid(CID_PREFIX) }
fn on_tick(v: f64, tick: f64) -> bool { ((v / tick).round() * tick - v).abs() < 1e-7 }
pub fn tick_at(ranges: Option<&Value>, yes_px: f64) -> f64 {
    for r in ranges.and_then(|x| x.as_array()).map(|a| a.as_slice()).unwrap_or(&[]) {
        let (s, e, st) = (fvo(r.get("start")), fvo(r.get("end")), fvo(r.get("step")));
        if let (Some(s), Some(e), Some(st)) = (s, e, st) { if st != 0.0 && s - 1e-9 <= yes_px && yes_px <= e + 1e-9 { return st; } }
    }
    0.01
}
pub fn err_code(b: &Value) -> Option<String> {
    if !b.is_object() { return None; }
    if let Some(e) = b.get("error").filter(|e| e.is_object()) { if truthy(e.get("code")) { return Some(sval(&e["code"])); } }
    if truthy(b.get("code")) { Some(sval(&b["code"])) } else { None }
}
pub fn err_text(b: &Value) -> String {
    if !b.is_object() { return match b { Value::Null => String::new(), x => sval(x).chars().take(160).collect() }; }
    let e = if b.get("error").map_or(false, |e| e.is_object()) { &b["error"] } else { b };
    let s = |k: &str| if truthy(e.get(k)) { sval(&e[k]) } else { String::new() };
    format!("{} {} {}", s("code"), s("message"), s("details")).trim().chars().take(200).collect()
}

struct Validated { qty: f64, p: f64, yes_px: f64, mf: f64, cost: f64, shard: Option<i64> }

pub struct KalshiClient {
    pub mode: Mode, pub cfg: VenueCfg, pub x: KExtra, pub host: &'static str,
    signer: Option<Signer>, pub http: Box<dyn Transport>, pub clock: Rc<dyn Clock>,
    pub state: Rc<RefCell<PState>>, pub peers: Vec<Peer>, pub state_dir: Option<PathBuf>, pub kill_file: Option<PathBuf>,
    throttle: Throttle, exit_throttle: Throttle, read_th: Throttle,
    market_cache: HashMap<String, (f64, Value)>, balance_cache: HashMap<i64, (f64, f64)>, exchange_cache: Option<(f64, Value)>,
    reserved: HashMap<i64, f64>, held_rec: HashMap<(String, bool), (f64, f64)>,
    pub auth_halted: Option<String>, pub tripped: bool, pub clock_skew_s: Option<f64>,
    pub audit: Option<Box<dyn FnMut(&str, String)>>,
}

pub const DEMO_HOST: &str = "demo-api.kalshi.co";

/// place_begin() result: Done (dry / nothing to send) or the sent-or-ready order whose reply place_finish() handles.
pub enum KBegun { Done(OrderResult), Pending(Box<KPending>) }
pub struct KPending { q: PlaceReq, res: OrderResult, cid: String, body: Vec<u8>, shard: Option<i64>, t_sent: f64, sent: Option<Result<(), CErr>> }

impl KalshiClient {
    /// mode Live needs a signer; state_dir None keeps state in memory (dry). host must be one of HOSTS.
    pub fn new(mode: Mode, cfg: VenueCfg, x: KExtra, host: &'static str, signer: Option<Signer>, http: Box<dyn Transport>, clock: Rc<dyn Clock>) -> Result<KalshiClient, CErr> {
        if !HOSTS.contains(&host) { return Err(CErr::Mode(format!("Kalshi live client is pinned to {:?}; refusing {}", HOSTS, host))); }
        Self::build(mode, cfg, x, host, signer, http, clock)
    }
    /// Kalshi DEMO (demo-api.kalshi.co only), for the demo validation tool. Same code path as live; never production.
    pub fn new_demo(cfg: VenueCfg, x: KExtra, signer: Signer, http: Box<dyn Transport>, clock: Rc<dyn Clock>) -> Result<KalshiClient, CErr> {
        Self::build(Mode::Live, cfg, x, DEMO_HOST, Some(signer), http, clock)
    }
    fn build(mode: Mode, cfg: VenueCfg, x: KExtra, host: &'static str, signer: Option<Signer>, http: Box<dyn Transport>, clock: Rc<dyn Clock>) -> Result<KalshiClient, CErr> {
        if signer.is_some() && mode != Mode::Live { return Err(CErr::Mode("Kalshi keys are only loaded in live mode".into())); }
        let mut cfg = cfg;
        cfg.orders_per_s = cfg.orders_per_s.min(1.0);      // hard cap 1/s for entries
        cfg.exit_orders_per_s = cfg.exit_orders_per_s.map(|r| r.clamp(0.1, 5.0)); // hard cap 5/s for hedge/unwind exits
        cfg.max_resends = 0;                                // stricter: never resend (config already 0)
        let state_dir = cfg.state_dir.as_ref().map(PathBuf::from);
        if let Some(d) = &state_dir { std::fs::create_dir_all(d).map_err(|e| CErr::State(format!("state_dir: {}", e)))?; }
        let st = PState::load(state_dir.as_ref().map(|d| d.join("kalshi_state.json")), "Kalshi").map_err(CErr::State)?;
        let kill_file = cfg.kill_file.as_ref().map(PathBuf::from).or_else(|| state_dir.as_ref().map(|d| d.join("KALSHI_KILL")));
        let th = Throttle::new(cfg.orders_per_s); let eth = Throttle::new(cfg.exit_orders_per_s.unwrap_or(cfg.orders_per_s)); let rth = Throttle::new(cfg.reads_per_s);
        Ok(KalshiClient { mode, cfg, x, host, signer, http, clock, state: Rc::new(RefCell::new(st)), peers: vec![], state_dir, kill_file, throttle: th, exit_throttle: eth, read_th: rth,
            market_cache: HashMap::new(), balance_cache: HashMap::new(), exchange_cache: None, reserved: HashMap::new(), held_rec: HashMap::new(),
            auth_halted: None, tripped: false, clock_skew_s: None, audit: None })
    }
    fn log(&mut self, ev: &str, f: String) { if let Some(a) = self.audit.as_mut() { a(ev, f); } }
    pub fn wall(&self) -> f64 { self.clock.wall() }
    fn et_day(&self) -> String { et_date(self.wall()) }
    pub fn has_keys(&self) -> bool { self.signer.is_some() }

    // ------------------------------------------------------------ gates
    pub fn killed(&self) -> bool { self.kill_file.as_ref().map_or(false, |k| k.exists()) }
    pub fn date_guard(&self) -> (bool, String) {
        let today = self.et_day();
        if today.as_str() >= self.cfg.live_until.as_str() && !self.cfg.resume_after_live_until {
            return (false, format!("date guard: Kalshi live paused from {} (set resume_after_live_until after review)", self.cfg.live_until));
        }
        (true, String::new())
    }
    pub fn armed(&self) -> bool { armed(self.cfg.arm_file.as_deref(), self.cfg.arm_phrase.as_deref().unwrap_or("ARM KALSHI LIVE")) }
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
        if !self.state.borrow().d.pending.is_empty() { return (false, "unresolved placements in the journal; run reconcile_startup()".into()); }
        (true, String::new())
    }

    // ------------------------------------------------------------ transport
    fn request(&mut self, method: &str, rel: &str, body: Option<&[u8]>, query: &[(&str, String)], auth: bool, max_429: u32, retry_5xx: bool) -> Result<Resp, CErr> {
        if auth && self.signer.is_none() { return Err(CErr::Mode("no Kalshi keys loaded".into())); }
        let path = format!("{}{}", PATH_PREFIX, rel);
        let pq = if query.is_empty() { path.clone() } else { format!("{}?{}", path, urlencode(query)) };
        let mut attempt = 0u32;
        loop {
            let headers: Vec<(String, String)> = if auth { self.signer.as_ref().unwrap().header_pairs((self.wall() * 1000.0) as u64, method, &path) } else { vec![] };
            let t = self.cfg.http_timeout_s;
            let observe = crate::fill_probe::enabled() && method == "POST" && rel == "/portfolio/events/orders";
            if observe {crate::fill_probe::begin(false);}
            let r = self.http.call(method, self.host, &pq, &headers, body, t).map_err(|e| CErr::Network(format!("network error: {}", e.0)))?;
            if observe {crate::fill_probe::response(false, r.status);}
            if r.status == 429 && attempt < max_429 { self.clock.sleep(1f64.max(2f64.powi(attempt as i32))); attempt += 1; continue; }
            if retry_5xx && r.status >= 500 && attempt < 3 { self.clock.sleep(1f64.max(2f64.powi(attempt as i32))); attempt += 1; continue; }
            return self.auth_check(r, auth);
        }
    }
    fn auth_check(&mut self, r: Resp, auth: bool) -> Result<Resp, CErr> {
        if auth && (r.status == 401 || r.status == 403) {
            let mut why = format!("HTTP {} {}", r.status, err_code(&r.body).unwrap_or_default());
            if let Some(sk) = self.skew(&r) { if sk.abs() > self.x.max_clock_skew_s { why += &format!("; local clock is off by {:.0} s", sk); } }
            let why = why.trim().to_string();
            self.auth_halted = Some(why.clone());
            return Err(CErr::Auth(format!("Kalshi auth/permission failure: {}", why)));
        }
        Ok(r)
    }
    /// leg_dispatch concurrent: the order POST's bytes leave now (signed exactly as request() signs them); its reply is
    /// read by order_post_finish(). Same rules as the sequential POST: max_429 0, no 5xx retry, never resent.
    fn order_post_begin(&mut self, body: &[u8]) -> Result<(), CErr> {
        if self.signer.is_none() { return Err(CErr::Mode("no Kalshi keys loaded".into())); }
        let path = format!("{}{}", PATH_PREFIX, "/portfolio/events/orders");
        let headers = self.signer.as_ref().unwrap().header_pairs((self.wall() * 1000.0) as u64, "POST", &path);
        let t = self.cfg.http_timeout_s;
        crate::fill_probe::begin(false);
        self.http.begin("POST", self.host, &path, &headers, Some(body), t).map_err(|e| CErr::Network(format!("network error: {}", e.0)))
    }
    fn order_post_finish(&mut self) -> Result<Resp, CErr> {
        let r = self.http.finish().map_err(|e| CErr::Network(format!("network error: {}", e.0)))?;
        crate::fill_probe::response(false, r.status);
        self.auth_check(r, true)
    }
    pub fn can_begin(&self) -> bool { self.http.can_begin() }
    fn skew(&self, r: &Resp) -> Option<f64> { r.date.as_deref().and_then(http_date).map(|d| self.wall() - d) }
    fn read(&mut self, rel: &str, query: &[(&str, String)], auth: bool) -> Result<Resp, CErr> {
        let mut attempt = 0;
        loop {
            let c = self.clock.clone(); self.read_th.wait(&*c);
            match self.request("GET", rel, None, query, auth, 3, true) {
                Err(CErr::Network(e)) => { if attempt == 2 { return Err(CErr::Network(e)); } self.clock.sleep(1f64.max(2f64.powi(attempt))); attempt += 1; }
                other => return other,
            }
        }
    }
    pub fn check_clock(&mut self) -> Result<Option<f64>, CErr> {
        let c = self.clock.clone(); self.read_th.wait(&*c);
        let r = self.request("GET", "/exchange/status", None, &[], false, 3, false)?;
        self.clock_skew_s = self.skew(&r);
        if let Some(s) = self.clock_skew_s { if s.abs() > self.x.max_clock_skew_s { return Err(CErr::LiveGate(format!("PC clock is {:.1} s off Kalshi's; fix Windows time sync", s))); } }
        Ok(self.clock_skew_s)
    }
    /// Open the TLS connection ahead of the first order.
    pub fn warm(&mut self) -> Result<(), CErr> { let t = self.cfg.http_timeout_s; self.http.warm(self.host, t).map_err(|e| CErr::Network(e.0)) }

    // ------------------------------------------------------------ reads (live only; cached)
    pub fn exchange_ok(&mut self, shard: Option<i64>, force: bool) -> Result<(bool, String), CErr> {
        let stale = match &self.exchange_cache { None => true, Some(c) => self.clock.mono() - c.0 > self.x.exchange_cache_s && !self.cfg.presend_cache_keep };
        if force || stale {
            let r = self.read("/exchange/status", &[], false)?;
            if r.status != 200 { return Ok((false, format!("exchange status unreadable (HTTP {})", r.status))); }
            self.exchange_cache = Some((self.clock.mono(), r.body));
        }
        let b = &self.exchange_cache.as_ref().unwrap().1;
        if !truthy(b.get("exchange_active")) || !truthy(b.get("trading_active")) { if shard.map_or(true, |s| s == 0) { return Ok((false, "Kalshi exchange/trading not active".into())); } }
        if let Some(sh) = shard {
            for s in b.get("exchange_index_statuses").and_then(|x| x.as_array()).map(|a| a.as_slice()).unwrap_or(&[]) {
                if s.get("exchange_index").and_then(|x| x.as_i64()) == Some(sh) && !(truthy(s.get("exchange_active")) && truthy(s.get("trading_active"))) {
                    return Ok((false, format!("Kalshi shard {} not trading", sh)));
                }
            }
        }
        Ok((true, String::new()))
    }
    pub fn market_meta(&mut self, ticker: &str, force: bool) -> Result<Value, CErr> {
        let stale = match self.market_cache.get(ticker) {
            None => true,
            Some(c) => {
                let non_active = c.1.get("status").and_then(|s| s.as_str()).map_or(false, |s| s != "active");
                non_active || (self.clock.mono() - c.0 > self.x.market_cache_s && !self.cfg.presend_cache_keep)
            }
        };
        if force || stale {
            let r = self.read(&format!("/markets/{}", quote(ticker)), &[], false)?;
            if r.status != 200 { return Err(CErr::Limit(format!("market {} unreadable (HTTP {} {})", ticker, r.status, err_code(&r.body).unwrap_or_default()))); }
            let e = json!({}); let m = r.body.get("market").filter(|m| m.is_object()).unwrap_or(&e);
            let ranges = m.get("price_ranges").filter(|x| truthy(Some(x))).cloned().unwrap_or(json!([]));
            let meta = json!({"status": m.get("status").cloned().unwrap_or(Value::Null), "ranges": ranges,
                              "exchange_index": m.get("exchange_index").cloned().unwrap_or(Value::Null),
                              "ticker": if truthy(m.get("ticker")) { m["ticker"].clone() } else { Value::String(ticker.into()) }});
            self.market_cache.insert(ticker.to_string(), (self.clock.mono(), meta));
        }
        Ok(self.market_cache[ticker].1.clone())
    }
    pub fn bbo(&mut self, ticker: &str) -> Result<risk::Bbo, CErr> {
        let r = self.read(&format!("/markets/{}/orderbook", quote(ticker)), &[("depth", "1".into())], false)?;
        if r.status != 200 { return Err(CErr::Limit(format!("orderbook {} unreadable (HTTP {})", ticker, r.status))); }
        let e = json!({}); let ob = r.body.get("orderbook_fp").filter(|x| x.is_object()).unwrap_or(&e);
        let lv = |k: &str| -> Vec<(f64, f64)> { ob.get(k).and_then(|x| x.as_array()).map(|a| a.iter().map(|pq| (fv(pq.get(0), 0.0), fv(pq.get(1), 0.0))).collect()).unwrap_or_default() };
        let (yes, no) = (lv("yes_dollars"), lv("no_dollars"));
        let mx = |v: &Vec<(f64, f64)>| v.iter().cloned().fold(None, |a: Option<(f64, f64)>, x| match a { None => Some(x), Some(b) => Some(if x.partial_cmp(&b) == Some(std::cmp::Ordering::Greater) { x } else { b }) });
        Ok(risk::Bbo { bid: mx(&yes).map(|x| x.0), ask: mx(&no).map(|x| crate::pyfmt::round(1.0 - x.0, 4)), ts: Some(self.wall()) })
    }
    pub fn balance_usd(&mut self, shard: i64, force: bool) -> Result<f64, CErr> {
        let ttl = if self.cfg.presend_cache_keep || self.cfg.local_balance { 60.0 } else { self.x.balance_cache_s };
        let stale = match self.balance_cache.get(&shard) { None => true, Some(c) => self.clock.mono() - c.0 > ttl };
        if force || stale {
            let mut q = vec![("exchange_index", shard.to_string())];
            if let Some(s) = self.x.subaccount { q.push(("subaccount", s.to_string())); }
            let r = self.read("/portfolio/balance", &q, true)?;
            if r.status != 200 { return Err(CErr::Limit(format!("balance unreadable (HTTP {} {})", r.status, err_code(&r.body).unwrap_or_default()))); }
            let usd = if r.body.get("balance_dollars").map_or(false, |x| !x.is_null()) { fv(r.body.get("balance_dollars"), 0.0) }
                      else if r.body.get("balance").map_or(false, |x| !x.is_null()) { fv(r.body.get("balance"), 0.0) / 100.0 }
                      else { return Err(CErr::Limit("balance response has no balance field".into())); };
            self.balance_cache.insert(shard, (self.clock.mono(), usd));
            self.reserved.insert(shard, 0.0);
        }
        Ok(self.balance_cache[&shard].1)
    }
    /// pt129: one-time reads for a newly seen ticker (market, its shard's balance, exchange status).
    pub fn prewarm(&mut self, ticker: &str) -> bool {
        let m = match self.market_meta(ticker, false) { Ok(m) => m, Err(_) => return false };
        let sh = m.get("exchange_index").and_then(|x| x.as_i64());
        if let Some(s) = sh { if self.balance_usd(s, false).is_err() { return false; } }
        if self.x.check_exchange && self.exchange_ok(sh, false).is_err() { return false; }
        true
    }
    /// Adopt metadata, balances, and exchange status read by the background k-prewarm worker.
    pub fn cache_put(&mut self, metas: &[(String, Value)], bals: &[(i64, f64)], exch: Option<Value>) {
        let now = self.clock.mono();
        for (tk, m) in metas {
            if m.get("status").and_then(|s| s.as_str()).map_or(true, |s| s == "active") {
                self.market_cache.insert(tk.clone(), (now, m.clone()));
            } else {
                self.market_cache.remove(tk);
            }
        }
        for &(sh, usd) in bals { self.balance_cache.insert(sh, (now, usd)); self.reserved.insert(sh, 0.0); }
        if let Some(e) = exch { self.exchange_cache = Some((now, e)); }
    }
    pub fn has_meta(&self, ticker: &str) -> bool {
        self.market_cache.get(ticker).map_or(false, |(_, m)| {
            m.get("status").and_then(|s| s.as_str()).map_or(true, |s| s == "active")
        })
    }
    pub fn has_balance(&self) -> bool { !self.balance_cache.is_empty() }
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
    pub fn avail_bp_usd(&self, market: Option<&str>) -> Option<f64> {
        if !self.x.check_balance { return None; }
        let Some(sh) = market
            .and_then(|tk| self.market_cache.get(tk))
            .and_then(|(_, m)| m.get("exchange_index").and_then(|x| x.as_i64()))
        else {
            return Some(0.0);
        };
        let Some(&(_, bp)) = self.balance_cache.get(&sh) else {
            return Some(0.0);
        };
        let rsv = self.reserved.get(&sh).copied().unwrap_or(0.0);
        Some((bp - rsv - self.cfg.bp_buffer_usd).max(0.0))
    }
    pub fn apply_fill_to_balance(&mut self, ticker: &str, act: Act, cash: f64) {
        if !self.cfg.local_balance || cash == 0.0 { return; }
        let sh = self.market_cache.get(ticker).and_then(|c| c.1.get("exchange_index").and_then(|x| x.as_i64()));
        let sh = match sh { Some(s) => s, None => return };
        if let Some(b) = self.balance_cache.get(&sh).copied() {
            let usd = if act == Act::Buy { b.1 - cash } else { b.1 + cash };
            self.balance_cache.insert(sh, (b.0, crate::pyfmt::round(usd, 6)));
        }
    }
    pub fn entry_wait_s(&self) -> f64 {
        let gap = 1.0 / self.cfg.orders_per_s;
        let mut w: f64 = 0.0;
        if let Some(l) = self.throttle.last { w = w.max(gap - (self.clock.mono() - l)); }
        let last = self.state.borrow().d.last_order_wall;
        let now = self.wall();
        if 0.0 <= now - last && now - last < gap { w = w.max(gap - (now - last)); }
        w.max(0.0)
    }
    pub fn record_fill(&mut self, mkt: &str, yes: bool, act: Act, qty: f64) {
        if qty == 0.0 { return; }
        let cur = self.recorded_held(mkt, yes).unwrap_or(0.0);
        let cur = if act == Act::Buy { cur + qty } else { (cur - qty).max(0.0) };
        self.held_rec.insert((mkt.to_string(), yes), (crate::pyfmt::round(cur, 6), self.clock.mono()));
    }
    pub fn recorded_held(&self, mkt: &str, yes: bool) -> Option<f64> {
        let v = self.held_rec.get(&(mkt.to_string(), yes))?;
        if self.clock.mono() - v.1 > self.x.fill_trust_s { None } else { Some(v.0) }
    }
    pub fn held_for_sell(&mut self, mkt: &str, yes: bool) -> Result<f64, CErr> {
        if let Some(r) = self.recorded_held(mkt, yes) { return Ok(r); }
        let h = self.position(mkt)?;
        Ok(if yes { h } else { -h })
    }
    pub fn position(&mut self, ticker: &str) -> Result<f64, CErr> {
        let r = self.read("/portfolio/positions", &[("ticker", ticker.into()), ("count_filter", "position".into())], true)?;
        if r.status != 200 { return Err(CErr::Limit(format!("positions unreadable (HTTP {})", r.status))); }
        for m in r.body.get("market_positions").and_then(|x| x.as_array()).map(|a| a.as_slice()).unwrap_or(&[]) {
            if m.get("ticker").and_then(|x| x.as_str()) == Some(ticker) { return Ok(fv(m.get("position_fp"), 0.0)); }
        }
        Ok(0.0)
    }
    pub fn fetch_order(&mut self, id: &str) -> Result<Option<KOrder>, CErr> {
        let r = self.read(&format!("/portfolio/orders/{}", quote(id)), &[], true)?;
        if r.status == 404 { return Ok(None); }
        if r.status != 200 { return Err(CErr::Venue(format!("order read failed (HTTP {})", r.status))); }
        Ok(Some(normalize_order(r.body.get("order"))))
    }
    pub fn orders_since(&mut self, ticker: &str, min_ts: f64) -> Result<Vec<KOrder>, CErr> {
        let r = self.read("/portfolio/orders", &[("ticker", ticker.into()), ("min_ts", (min_ts as i64).to_string()), ("limit", "200".into())], true)?;
        if r.status != 200 { return Err(CErr::Venue(format!("orders read failed (HTTP {})", r.status))); }
        Ok(r.body.get("orders").and_then(|x| x.as_array()).map(|a| a.iter().map(|o| normalize_order(Some(o))).collect()).unwrap_or_default())
    }
    pub fn fills_since(&mut self, ticker: &str, min_ts: f64) -> Result<Vec<Value>, CErr> {
        let r = self.read("/portfolio/fills", &[("ticker", ticker.into()), ("min_ts", (min_ts as i64).to_string()), ("limit", "200".into())], true)?;
        if r.status != 200 { return Err(CErr::Venue(format!("fills read failed (HTTP {})", r.status))); }
        Ok(r.body.get("fills").and_then(|x| x.as_array()).cloned().unwrap_or_default())
    }

    // ------------------------------------------------------------ checks
    fn shard(&self, market: Option<&Value>, category: Option<&str>) -> Result<Option<i64>, CErr> {
        let ms = market.and_then(|m| m.get("exchange_index")).and_then(|x| x.as_i64());
        let cs = category.filter(|c| !c.is_empty()).and_then(|c| self.cfg.shard_by_category.get(&c.to_lowercase()).copied());
        if let (Some(m), Some(c)) = (ms, cs) { if m != c { return Err(CErr::Limit(format!("market is on shard {} but config maps {} to shard {}", m, category.unwrap_or(""), c))); } }
        Ok(ms.or(cs))
    }
    fn validate(&self, q: &PlaceReq, market: Option<&Value>) -> Result<Validated, CErr> {
        if q.mkt.is_empty() { return Err(CErr::Value("market ticker required".into())); }
        if q.tif == TifK::Gtc { return Err(CErr::Value("only fill_or_kill / immediate_or_cancel orders are sent".into())); }
        if q.purpose == Purp::Unwind && (q.act != Act::Sell || q.tif != TifK::Ioc) { return Err(CErr::Value("an unwind is an immediate_or_cancel sell of the leg already held".into())); }
        if q.act == Act::Sell && q.purpose != Purp::Unwind { return Err(CErr::Value("sells are only used to unwind".into())); }
        if q.count.fract() != 0.0 || q.count < 1.0 || !q.count.is_finite() { return Err(CErr::Value(format!("whole contracts only (got {})", crate::pyfmt::pystr(q.count)))); }
        let qty = q.count; let p = q.price;
        if !(0.0 < p && p < 1.0) { return Err(CErr::Collar(format!("price {:.4} outside (0,1)", p))); }
        let yes_px = crate::pyfmt::round(if q.yes { p } else { 1.0 - p }, 4);
        if !(0.01 - 1e-9 <= yes_px && yes_px <= 0.99 + 1e-9) { return Err(CErr::Collar(format!("YES price {:.4} outside 0.01-0.99", yes_px))); }
        let mut tick = 0.01;
        if let Some(m) = market {
            let st = m.get("status").filter(|s| !s.is_null());
            if let Some(s) = st { if s.as_str() != Some("active") { return Err(CErr::Limit(format!("market {} is {}", q.mkt, sval(s)))); } }
            tick = match fvo(m.get("tick")) { Some(t) if t != 0.0 => t, _ => tick_at(m.get("ranges"), yes_px) };
            if !on_tick(yes_px, tick) { return Err(CErr::Collar(format!("YES price {:.4} is not on the {} tick", yes_px, crate::pyfmt::pystr(tick)))); }
        }
        risk::collar_for(&self.cfg, q.bbo.as_ref(), q.act, q.yes, yes_px, tick, self.wall(), q.purpose)?;
        let mf = max_fee(qty, p);
        let cost = risk::caps(&self.cfg, qty, p, mf, q.act, q.purpose, q.entry_price)?;
        let shard = self.shard(market, q.category.as_deref())?;
        Ok(Validated { qty, p, yes_px, mf, cost, shard })
    }
    pub fn losses_today(&self) -> f64 { let d = self.et_day(); let mut s = self.state.borrow_mut(); s.roll(&d); s.d.losses_today }
    pub fn entry_slots_exhausted(&self) -> bool {
        let day = self.et_day();
        let st = self.state.borrow();
        let used = if st.d.day.as_deref() == Some(day.as_str()) { st.d.orders_today } else { 0 };
        self.cfg.entry_slots_exhausted(used)
    }
    pub(super) fn risk_state_checks(&self, purpose: Purp, cost: f64) -> Result<(), CErr> {
        let day = self.et_day(); let now = self.wall();
        let mut st = self.state.borrow_mut();
        st.roll(&day);
        if st.d.orders_today >= self.cfg.max_orders_per_day { return Err(CErr::Limit(format!("max Kalshi orders per day reached ({})", self.cfg.max_orders_per_day))); }
        if purpose == Purp::Entry {
            if self.cfg.entry_slots_exhausted(st.d.orders_today) {
                return Err(CErr::Limit("daily order slots reserved for exits".into()));
            }
            let mut losses = st.d.losses_today;
            for p in &self.peers { let mut ps = p.st.borrow_mut(); ps.roll(&day); losses += ps.d.losses_today; }
            if losses >= self.cfg.daily_loss_limit_usd - 1e-9 { return Err(CErr::Limit(format!("daily loss limit reached (${:.2} losses today, both venues)", losses))); }
            let mut over = st.overdue(self.cfg.unhedged_max_s, now);
            for p in &self.peers { over.extend(p.st.borrow().overdue(p.unhedged_max_s, now)); }
            if !over.is_empty() { return Err(CErr::Limit(format!("unhedged exposure older than {}s: {}", crate::pyfmt::cfg_num(self.cfg.unhedged_max_s), over.join(",")))); }
            let tot = st.unhedged_total() + self.peers.iter().map(|p| p.st.borrow().unhedged_total()).sum::<f64>();
            if tot + cost > self.cfg.unhedged_cap_usd + 1e-9 { return Err(CErr::Limit(format!("unhedged exposure ${:.2} + ${:.2} over the ${:.2} cap (both venues)", tot, cost, self.cfg.unhedged_cap_usd))); }
        }
        Ok(())
    }
    pub fn open_unhedged(&mut self, key: &str, usd: f64) { let now = self.wall(); let mut s = self.state.borrow_mut(); s.d.unhedged.insert(key.into(), Unh { usd, since: now }); s.save(); }
    pub fn close_unhedged(&mut self, key: &str) { let fast = self.cfg.fast_post_save; let mut s = self.state.borrow_mut(); if s.d.unhedged.remove(key).is_some() { s.save_post(fast); } }
    pub fn overdue_unhedged(&self) -> Vec<String> { self.state.borrow().overdue(self.cfg.unhedged_max_s, self.wall()) }
    /// Startup only. A saved unhedged entry is a trade id with no ticker, so it is cleared only when the WHOLE Kalshi
    /// account is flat: every market position 0 and no resting order (read-only GETs). Only entries already older than
    /// unhedged_max_s are touched, never while the journal has pending placements. Any read error or any position /
    /// resting order -> nothing is cleared (watch() halts exactly as before). No unhedged entries -> no request at all.
    /// -> (cleared keys, why not cleared when nothing was cleared).
    pub fn clear_stale_unhedged_if_flat(&mut self) -> Result<(Vec<String>, String), CErr> {
        let over = self.overdue_unhedged();
        if over.is_empty() { return Ok((vec![], "no stale unhedged entries".into())); }
        if !self.state.borrow().d.pending.is_empty() { return Ok((vec![], "journal has pending placements".into())); }
        let mut cursor = String::new();
        for page in 0..10 {
            let mut q: Vec<(&str, String)> = vec![("count_filter", "position".into()), ("limit", "200".into())];
            if !cursor.is_empty() { q.push(("cursor", cursor.clone())); }
            let r = self.read("/portfolio/positions", &q, true)?;
            if r.status != 200 { return Err(CErr::Venue(format!("positions unreadable (HTTP {})", r.status))); }
            for m in r.body.get("market_positions").and_then(|x| x.as_array()).map(|a| a.as_slice()).unwrap_or(&[]) {
                let p = fv(m.get("position_fp").or(m.get("position")), f64::NAN);
                if p != 0.0 { return Ok((vec![], format!("account not flat: {} position {}", m.get("ticker").and_then(|x| x.as_str()).unwrap_or("?"), p))); }
            }
            cursor = r.body.get("cursor").and_then(|x| x.as_str()).unwrap_or("").to_string();
            if cursor.is_empty() { break; }
            if page == 9 { return Ok((vec![], "positions: too many pages".into())); }
        }
        let r = self.read("/portfolio/orders", &[("status", "resting".into()), ("limit", "200".into())], true)?;
        if r.status != 200 { return Err(CErr::Venue(format!("resting orders unreadable (HTTP {})", r.status))); }
        let n = r.body.get("orders").and_then(|x| x.as_array()).map_or(usize::MAX, |a| a.len());
        if n != 0 { return Ok((vec![], format!("account not flat: {} resting order(s)", if n == usize::MAX { "unknown".to_string() } else { n.to_string() }))); }
        let mut s = self.state.borrow_mut();
        for key in &over { s.d.unhedged.remove(key); }
        s.save();
        Ok((over, String::new()))
    }
    pub fn record_pnl(&mut self, usd: f64) -> f64 {
        let d = self.et_day(); let mut s = self.state.borrow_mut(); s.roll(&d);
        if usd < 0.0 {
            s.d.losses_today = crate::pyfmt::round(s.d.losses_today - usd, 6);
            s.d.session_dirty = true;
            s.save();
        }
        s.d.losses_today
    }
    /// latency bench only: forget the last order time so the hard 1 order/s wait is not what gets timed
    #[cfg(any(test, feature = "mock"))]
    pub fn bench_reset_throttle(&mut self) { self.throttle.last = None; self.exit_throttle.last = None; self.state.borrow_mut().d.last_order_wall = 0.0; }
    fn wait_order_slot(&mut self, purpose: Purp) {
        let c = self.clock.clone();
        if matches!(purpose, Purp::Hedge | Purp::Unwind) && self.cfg.exit_orders_per_s.is_some() {
            self.exit_throttle.wait(&*c);
            let w = self.wall(); self.state.borrow_mut().d.last_order_wall = w;
            return;
        }
        self.throttle.wait(&*c);
        let gap = 1.0 / self.cfg.orders_per_s;
        let last = self.state.borrow().d.last_order_wall;
        let now = self.wall();
        if 0.0 <= now - last && now - last < gap { self.clock.sleep(gap - (now - last)); }
        let w = self.wall(); self.state.borrow_mut().d.last_order_wall = w;
    }

    // ------------------------------------------------------------ place
    pub fn place(&mut self, q: &PlaceReq) -> Result<OrderResult, CErr> {
        match self.place_begin(q, false)? { KBegun::Done(r) => Ok(r), KBegun::Pending(p) => self.place_finish(*p) }
    }
    /// Everything place() does up to and including the journal write; with send_now the order bytes also leave here
    /// (leg_dispatch concurrent) and place_finish() reads the reply. A failed write is AMBIGUOUS (lookup, never resent).
    pub fn place_begin(&mut self, q: &PlaceReq, send_now: bool) -> Result<KBegun, CErr> {
        if self.kill_blocks(Some(q.purpose), q.intent_id.as_deref()) { return Err(CErr::KillSwitch("Kalshi kill switch file present; no orders".into())); }
        let live = self.mode == Mode::Live;
        let mut market = q.market.clone();
        if live {
            if let Some(err) = self.state.borrow().save_faulted.clone() {
                return Err(CErr::State(format!("journal persistence failed (fail-closed): {}", err)));
            }
            let (ok, why) = self.live_gate(Some(q.purpose), q.intent_id.as_deref());
            if !ok { return Err(CErr::LiveGate(format!("Kalshi live gate closed: {}", why))); }
            if market.is_none() && self.x.check_market { market = Some(self.market_meta(&q.mkt, false)?); }
        }
        let v = self.validate(q, market.as_ref())?;
        if live && self.x.check_exchange { let (ok, why) = self.exchange_ok(v.shard, false)?; if !ok { return Err(CErr::Limit(why)); } }
        if q.act == Act::Sell && live && self.x.check_position {
            let have = self.held_for_sell(&q.mkt, q.yes)?;
            if have <= 0.0 || v.qty > have + 1e-9 { return Err(CErr::Limit(format!("selling {} {} but {} held on {}", v.qty as i64, yn(q.yes), crate::pyfmt::pystr(have.max(0.0)), q.mkt))); }
        }
        self.risk_state_checks(q.purpose, v.cost)?;
        if q.act == Act::Buy && live && self.x.check_balance {
            let sh = v.shard.ok_or_else(|| CErr::Limit(format!("unknown exchange shard for {}; refusing to check buying power blind", q.mkt)))?;
            let bp = self.balance_usd(sh, false)?;
            let rsv = self.reserved.get(&sh).copied().unwrap_or(0.0);
            if bp - rsv < v.cost + self.cfg.bp_buffer_usd { return Err(CErr::Limit(format!("shard {} buying power ${:.2} (less ${:.2} reserved) short of ${:.2} + buffer", sh, bp, rsv, v.cost))); }
        }
        let cid = q.idem.clone().unwrap_or_else(new_cid);
        let mut body = Vec::with_capacity(320);
        crate::orders::kalshi_body(&mut body, &q.mkt, q.yes, v.p, v.qty, q.tif, q.act, &cid, q.purpose == Purp::Unwind, self.x.subaccount);
        let mut res = OrderResult { venue: "kalshi", idem_key: cid.clone(), slug: q.mkt.clone(), yes_no: yn(q.yes), action: act_s(q.act), purpose: purp_s(q.purpose),
            tif: tif_s(q.tif), req_qty: v.qty, limit_price: v.p, yes_limit: v.yes_px, rebate_rate: Some(0.0), ..Default::default() };
        if !live {
            res.status = "dry_run".into(); res.fee_expected = Some(v.mf); res.cost_usd = Some(crate::pyfmt::round(v.cost, 6));
            res.notes.push("not sent (mode=dry)".into());
            return Ok(KBegun::Done(res));
        }
        let body_str = String::from_utf8_lossy(&body).into_owned();
        {
            let w = self.wall();
            let mut st = self.state.borrow_mut();
            st.d.pending.insert(cid.clone(), json!({"ticker": q.mkt, "body_raw": body_str, "t": w, "purpose": purp_s(q.purpose), "qty": v.qty as i64, "yes_px": v.yes_px}));
            st.d.orders_today += 1;
        }
        self.wait_order_slot(q.purpose);
        let save_res = self.state.borrow_mut().save_checked();
        if let Err(e) = save_res {
            let mut st = self.state.borrow_mut();
            st.d.pending.remove(&cid);
            st.d.orders_today = st.d.orders_today.saturating_sub(1);
            return Err(CErr::State(e));
        }                                                // durable journal on disk BEFORE the request goes out
        let t_sent = self.wall();
        self.log("send", format!("cid={} purpose={} body={}", cid, purp_s(q.purpose), body_str));
        let sent = if send_now { Some(self.order_post_begin(&body)) } else { None };
        Ok(KBegun::Pending(Box::new(KPending { q: q.clone(), res, cid, body, shard: v.shard, t_sent, sent })))
    }
    pub fn place_finish(&mut self, p: KPending) -> Result<OrderResult, CErr> {
        let KPending { q, mut res, cid, body, shard, t_sent, sent } = p;
        let q = &q;
        let mut t_reply = None;
        // stricter: max_429 = 0 for the order POST (a 429 is a refusal, never a resend)
        let rr = match sent {
            None => self.request("POST", "/portfolio/events/orders", Some(&body), &[], true, 0, false),
            Some(Err(e)) => Err(e),
            Some(Ok(())) => self.order_post_finish(),
        };
        let r = match rr {
            Ok(r) => { t_reply = Some(self.wall()); Some(r) }
            Err(CErr::Network(e)) => { self.log("ambiguous", format!("cid={} why={}", cid, e)); None }
            Err(CErr::Auth(e)) => { let mut st = self.state.borrow_mut(); st.d.pending.remove(&cid); st.save(); return Err(CErr::Auth(e)); }
            Err(e) => return Err(e),
        };
        res = self.handle_create(res, &q.mkt, &cid, r.as_ref(), t_sent)?;
        res.t_sent = Some(t_sent); res.t_reply = t_reply;
        if res.t_exch.is_none() { if let Some(ts) = r.as_ref().and_then(|r| r.body.get("ts_ms")).filter(|v| truthy(Some(v))) { res.t_exch = Some(ts.clone()); } }
        let filled = res.filled_qty.unwrap_or(0.0);
        {
            let w = self.wall();
            let mut st = self.state.borrow_mut();
            st.d.pending.remove(&cid);
            if (res.status == "resting" || res.status == "partial_open") && res.order_id.is_some() {
                st.d.open_orders.insert(res.order_id.clone().unwrap(), json!({"ticker": q.mkt, "cid": cid, "t": t_sent}));
            }
            let key = q.intent_id.clone().unwrap_or_else(|| cid.clone());
            if q.purpose == Purp::Entry && filled > 0.0 { st.d.unhedged.insert(key, Unh { usd: res.cost_usd.unwrap_or(0.0), since: w }); }
            else if q.purpose != Purp::Entry && q.intent_id.is_some() && res.status == "filled" { st.d.unhedged.remove(&key); }
            st.save_post(self.cfg.fast_post_save);
        }
        if q.act == Act::Buy { if let (Some(c), Some(sh)) = (res.cost_usd, shard) { if c != 0.0 { *self.reserved.entry(sh).or_insert(0.0) += c; } } }
        if filled != 0.0 {
            self.record_fill(&q.mkt, q.yes, q.act, filled);
            if q.act == Act::Sell { if let Some(ap) = res.avg_price { if ap != 0.0 { let cash = filled * ap - res.fee_charged.unwrap_or(0.0); self.apply_fill_to_balance(&q.mkt, Act::Sell, cash); } } }
        }
        self.log("result", serde_json::to_string(&res).unwrap_or_default());
        Ok(res)
    }

    fn classify(r: Option<&Resp>) -> (&'static str, Option<String>) {
        let r = match r { None => return ("ambiguous", Some("network".into())), Some(r) => r };
        let code = err_code(&r.body);
        if r.status == 201 { return ("ok", None); }
        if r.status == 409 && code.as_deref() == Some("fill_or_kill_insufficient_resting_volume") { return ("fok_no_fill", code); }
        if r.status == 409 && code.as_deref() == Some("order_already_exists") { return ("dup", code); }
        if r.status == 408 || r.status >= 500 { return ("ambiguous", Some(code.unwrap_or_else(|| format!("http_{}", r.status)))); }
        if r.status == 429 { return ("rate_limited", code); }
        ("reject", Some(code.unwrap_or_else(|| format!("http_{}", r.status))))
    }
    fn lookup(&mut self, ticker: &str, cid: &str, t_sent: f64) -> Option<KOrder> {
        self.lookup_checked(ticker, cid, t_sent).0
    }
    fn lookup_checked(&mut self, ticker: &str, cid: &str, t_sent: f64) -> (Option<KOrder>, bool) {
        let tries = self.x.lookup_tries.max(1);
        let mut had_err = false;
        for i in 0..tries {
            match self.orders_since(ticker, t_sent - 60.0) {
                Ok(os) => {
                    if let Some(o) = os.into_iter().find(|o| o.cid.as_deref() == Some(cid)) {
                        return (Some(o), false);
                    }
                    had_err = false;
                }
                Err(_) => {
                    had_err = true;
                }
            }
            if i + 1 < self.x.lookup_tries { self.clock.sleep(self.x.lookup_wait_s); }
        }
        (None, had_err)
    }
    fn handle_create(&mut self, mut res: OrderResult, ticker: &str, cid: &str, r: Option<&Resp>, t_sent: f64) -> Result<OrderResult, CErr> {
        if crate::wire_capture::enabled() {
            if let Some(rr) = r {
                if crate::wire_capture::is_kalshi_fok_nofill(res.tif, rr.status, &rr.body) {
                    crate::wire_capture::kalshi_fok_nofill(rr.status, &rr.body);
                }
            }
        }
        let (kind, code) = Self::classify(r);
        if kind == "ok" { return self.from_create(res, &r.unwrap().body); }
        if kind == "ambiguous" || kind == "dup" {
            if let Some(o) = self.lookup(ticker, cid, t_sent) {
                res.notes.push(format!("outcome confirmed by order lookup after {}", code.clone().unwrap_or_default()));
                res.order_id = o.id.clone();
                return self.from_order(res, &o);
            }
            // never resend: trip the kill file and stop
            let ev = match self.fills_since(ticker, t_sent - 5.0) { Ok(f) => format!("fills_since={}", f.len()), Err(e) => format!("fills_error={}", e.msg()) };
            self.trip(&format!("ambiguous Kalshi create could not be resolved (client_order_id {})", cid));
            // message text exactly as pt129 (resend is never done, so never " and resend"); the evidence goes to the log
            self.log("ambiguous", format!("cid={} {}", cid, ev));
            return Err(CErr::Ambiguous("Kalshi order outcome unknown after lookup. Kill switch on; check the Kalshi account by hand.".into()));
        }
        res.filled_qty = Some(0.0); res.fee_charged = Some(0.0); res.fee_expected = Some(0.0); res.fee_net_expected = Some(0.0);
        res.status = if kind == "fok_no_fill" { "no_fill".into() } else { "rejected".into() };
        res.reject_reason = if kind != "reject" { code } else { let t = err_text(&r.unwrap().body); if t.is_empty() { code } else { Some(t) } };
        res.retryable = Some(kind == "rate_limited");
        Ok(res)
    }
    fn yes_avg(res: &mut OrderResult, raw: Option<f64>, note: &str) -> Option<f64> {
        let raw = raw?;
        if res.yes_no == "yes" { return Some(raw); }
        let bid = (res.action == "buy") == (res.yes_no == "yes");
        let lim = res.yes_limit;
        let ok = |y: f64| if bid { y <= lim + 1e-6 } else { y >= lim - 1e-6 };
        let alt = crate::pyfmt::round(1.0 - raw, 6);
        let good: Vec<f64> = [raw, alt].into_iter().filter(|y| ok(*y)).collect();
        if good.is_empty() { res.notes.push(format!("{} {:.4} is outside our limit either way; check this fill by hand", note, raw)); return Some(raw); }
        let key = |y: f64| (y - lim).abs() - if y == raw { 1e-9 } else { 0.0 };
        let mut best = good[0];
        for &y in &good[1..] { if key(y) < key(best) { best = y; } }
        if best != raw { res.notes.push(format!("{} read as the NO-side price", note)); }
        Some(best)
    }
    fn finish(res: &mut OrderResult, filled: f64, yes_avg: Option<f64>, fee_reported: Option<f64>) {
        res.filled_qty = Some(filled);
        res.yes_avg = yes_avg.map(|y| crate::pyfmt::round(y, 6));
        let mut ya = yes_avg;
        if filled > 0.0 && ya.is_none() { ya = Some(res.yes_limit); res.yes_avg = ya; res.notes.push("no fill price reported; booked at our limit".into()); }
        if let Some(y) = ya { res.avg_price = Some(crate::pyfmt::round(if res.yes_no == "yes" { y } else { 1.0 - y }, 6)); }
        let exp = if filled > 0.0 { fee_expected(filled, res.avg_price.unwrap_or(0.0)) } else { 0.0 };
        res.fee_expected = Some(exp);
        res.fee_charged = Some(fee_reported.unwrap_or(exp));
        let mism = fee_reported.map_or(false, |f| (f - exp).abs() > 0.011);
        res.fee_mismatch = Some(mism);
        if mism { res.notes.push(format!("Kalshi fee {:.4} differs from formula {:.4}", fee_reported.unwrap(), exp)); }
        res.fee_net_expected = res.fee_charged; res.rebate_rate = Some(0.0);
        res.cost_usd = Some(match res.avg_price { Some(a) if filled > 0.0 => crate::pyfmt::round(filled * a + if res.action == "buy" { res.fee_charged.unwrap() } else { 0.0 }, 6), _ => 0.0 });
        res.status = if filled >= res.req_qty - 1e-9 && filled > 0.0 { "filled" } else if filled > 0.0 { "partial" } else { "no_fill" }.into();
    }
    pub(crate) fn from_create(&mut self, mut res: OrderResult, b: &Value) -> Result<OrderResult, CErr> {
        res.order_id = sopt(b.get("order_id"));
        let filled = fv(b.get("fill_count"), f64::NAN);
        let remaining = fv(b.get("remaining_count"), f64::NAN);
        // A fill-or-kill the venue already killed may come back without an order_id (seen live on a maker-hedge
        // FOK no-fill). That is a clean no-fill ONLY for FOK + terminal canceled/expired + zero filled; any other
        // missing-id reply with remaining > 0 (IOC, resting, partial, no status) stays Ambiguous.
        let fok_killed_without_id = res.tif == "fill_or_kill"
            && res.order_id.is_none()
            && filled == 0.0
            && matches!(b.get("status").and_then(|x| x.as_str()), Some("canceled" | "expired"));
        if !filled.is_finite() || !remaining.is_finite() || filled < 0.0 || remaining < 0.0
            || filled + remaining > res.req_qty + 1e-9 || (remaining > 0.0 && res.order_id.is_none() && !fok_killed_without_id) {
            return Err(CErr::Ambiguous("incomplete Kalshi create quantities".into()));
        }
        if fok_killed_without_id && remaining > 0.0 {
            res.notes.push("fill_or_kill killed by Kalshi with no order id (canceled, 0 filled)".into());
        }
        let raw = if b.get("average_fill_price").map_or(false, |x| !x.is_null()) { fvo(b.get("average_fill_price")) } else { None };
        let ya = Self::yes_avg(&mut res, raw, "average_fill_price");
        let mut fee = None;
        if b.get("average_fee_paid").map_or(false, |x| !x.is_null()) && filled > 0.0 {
            let per = fv(b.get("average_fee_paid"), 0.0);
            let px = match ya { Some(y) => if res.yes_no == "yes" { y } else { 1.0 - y }, None => res.limit_price };
            let exp = fee_expected(filled, px);
            let mut f = crate::pyfmt::round(per * filled, 6);
            if (per - exp).abs() < (f - exp).abs() { f = crate::pyfmt::round(per, 6); res.notes.push("average_fee_paid read as the order total".into()); }
            fee = Some(f);
        }
        Self::finish(&mut res, filled, ya, fee);
        if remaining > 1e-9 { if let Some(oid) = res.order_id.clone() {
            res.notes.push(format!("exchange left {:.2} open on an {} order; cancelling it", remaining, res.tif));
            let w = self.wall();
            self.state.borrow_mut().d.open_orders.insert(oid.clone(), json!({"ticker": res.slug, "cid": res.idem_key, "t": w}));
            let slug = res.slug.clone();
            let c = self.cancel_checked(&oid, &slug, Some(filled))
                .map_err(|e| CErr::Ambiguous(format!("unresolved Kalshi cancellation: {e}")))?;
            if c != "canceled" && res.status != "filled" { res.status = if filled > 0.0 { "partial_open".into() } else { "resting".into() }; }
        } }
        Ok(res)
    }
    fn from_order(&mut self, mut res: OrderResult, o: &KOrder) -> Result<OrderResult, CErr> {
        let filled = o.filled;
        if !matches!(o.status.as_deref(), Some("resting" | "canceled" | "executed" | "expired"))
            || o.id.as_deref().is_none_or(str::is_empty) || !filled.is_finite()
            || filled < 0.0 || (filled == 0.0 && !o.explicit_zero_fill) {
            return Err(CErr::Ambiguous("Kalshi lookup lacks authoritative status or quantity".into()));
        }
        let mut ya = None;
        if filled > 0.0 { if let Some(tc) = o.taker_cost {
            let per = (tc + o.maker_cost) / filled;
            let y = if res.yes_no == "yes" { per } else { crate::pyfmt::round(1.0 - per, 6) };
            ya = Self::yes_avg(&mut res, Some(y), "order fill cost");
        } }
        let fee = if o.fees_known { Some(o.fees) } else { None };
        Self::finish(&mut res, filled, ya, fee);
        if o.status.as_deref() == Some("resting") { if let Some(oid) = o.id.clone() {
            let w = self.wall();
            self.state.borrow_mut().d.open_orders.insert(oid.clone(), json!({"ticker": res.slug, "cid": res.idem_key, "t": w}));
            let slug = res.slug.clone();
            let c = self.cancel_checked(&oid, &slug, Some(filled))
                .map_err(|e| CErr::Ambiguous(format!("unresolved Kalshi cancellation: {e}")))?;
            if c != "canceled" && res.status != "filled" { res.status = if filled > 0.0 { "partial_open".into() } else { "resting".into() }; }
        } }
        Ok(res)
    }

    // ------------------------------------------------------------ cancel / kill
    /// -> "canceled" | final status | "unknown" | "dry_run"
    pub fn cancel(&mut self, order_id: &str, ticker: &str) -> Result<String, CErr> {
        self.cancel_checked(order_id, ticker, None)
    }
    fn cancel_checked(&mut self, order_id: &str, ticker: &str, prior: Option<f64>) -> Result<String, CErr> {
        if self.mode != Mode::Live { return Ok("dry_run".into()); }
        if self.signer.is_none() { return Err(CErr::Mode("no Kalshi keys loaded".into())); }
        self.wait_order_slot(Purp::Unwind);
        // Write-ahead of the open order is best effort: a journal fault must never block a risk-reducing cancel.
        // save_checked() latches save_faulted on failure, which closes live_gate() for new risk.
        let pre_saved = self.state.borrow_mut().save_checked();
        if let Err(e) = &pre_saved {
            self.log("journal_fault", format!("cancel {} proceeds despite journal fault: {}", order_id, e));
        }
        let http = match self.request("DELETE", &format!("/portfolio/events/orders/{}", quote(order_id)), None, &[("market_ticker", ticker.into())], true, 3, true) {
            Ok(r) => Some(r.status), Err(CErr::Network(_)) => None, Err(e) => return Err(e) };
        let o = match self.fetch_order(order_id) { Ok(o) => o, Err(CErr::Venue(_)) | Err(CErr::Network(_)) | Err(CErr::Limit(_)) => None, Err(e) => return Err(e) };
        let fin = o.as_ref().and_then(|o| o.status.clone());
        self.log("cancel", format!("order_id={} http={:?} state={:?}", order_id, http, fin));
        if let Some(expected) = prior {
            if !o.as_ref().is_some_and(|v| v.id.as_deref() == Some(order_id)
                && v.status.as_deref() == Some("canceled")
                && (v.filled - expected).abs() <= 1e-9 && (v.filled > 0.0 || v.explicit_zero_fill)) {
                return Err(CErr::Ambiguous("Kalshi cancel race or missing final quantity".into()));
            }
        }
        if matches!(fin.as_deref(), Some("canceled") | Some("executed")) {
            let saved = { let mut st = self.state.borrow_mut(); st.d.open_orders.remove(order_id); st.save_checked() };
            if let Err(e) = saved { self.log("journal_fault", format!("cancel {} journal update failed: {}", order_id, e)); }
        }
        Ok(if fin.as_deref() == Some("canceled") { "canceled".into() } else { fin.unwrap_or_else(|| "unknown".into()) })
    }
    pub fn trip(&mut self, reason: &str) {
        self.tripped = true;
        self.log("kill_switch", reason.to_string());
        if let Some(k) = &self.kill_file { let _ = std::fs::write(k, format!("{} {}\n", crate::tm::fmt_us(crate::tm::from_secs_f(self.wall())), reason)); }
    }
    pub fn kill(&mut self, reason: &str) -> Vec<(String, String)> {
        self.trip(reason);
        let oo: Vec<(String, Value)> = self.state.borrow().d.open_orders.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let mut out = vec![];
        for (oid, info) in oo {
            let t = info.get("ticker").and_then(|x| x.as_str()).unwrap_or("").to_string();
            out.push((oid.clone(), match self.cancel(&oid, &t) { Ok(s) => s, Err(e) => format!("error: {}", e) }));
        }
        out
    }
    /// Startup reconciliation (never resends). -> (resolved, unresolved, still open); trips the kill file if unresolved > 0.
    pub fn reconcile_startup(&mut self) -> Result<(usize, usize, usize), CErr> {
        let pend: Vec<(String, Value)> = self.state.borrow().d.pending.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let (mut resolved, mut unresolved) = (0, 0);
        for (cid, p) in pend {
            let tk = p.get("ticker").and_then(|x| x.as_str()).unwrap_or("").to_string();
            let t = fv(p.get("t"), 0.0);
            let (found, lookup_err) = self.lookup_checked(&tk, &cid, t);
            if let Some(o) = found {
                // A matching client ID alone does not establish a zero-fill cancellation.
                if !o.explicit_zero_fill { unresolved += 1; continue; }
                match o.status.as_deref() {
                    Some("resting") => {
                        let Some(id) = o.id.as_ref().filter(|id| !id.is_empty()) else {
                            unresolved += 1; continue;
                        };
                        self.state.borrow_mut().d.open_orders.insert(id.clone(), json!({"ticker": tk, "cid": cid, "t": t}));
                    }
                    Some("canceled") | Some("expired") => {}
                    _ => { unresolved += 1; continue; }
                }
                self.state.borrow_mut().d.pending.remove(&cid);
                resolved += 1;
                continue;
            }
            if lookup_err { unresolved += 1; continue; }
            match self.fills_since(&tk, t - 5.0) {
                Ok(f) if !f.is_empty() => unresolved += 1,
                Err(_) => unresolved += 1,
                Ok(_) => { self.state.borrow_mut().d.pending.remove(&cid); resolved += 1; }
            }
        }
        let oo: Vec<String> = self.state.borrow().d.open_orders.keys().cloned().collect();
        let mut still_open = 0;
        for oid in oo {
            match self.fetch_order(&oid) {
                Ok(Some(o)) => {
                    if o.id.as_deref() != Some(oid.as_str()) || !o.explicit_zero_fill {
                        unresolved += 1;
                    } else if o.status.as_deref() == Some("resting") {
                        still_open += 1;
                    } else if matches!(o.status.as_deref(), Some("canceled") | Some("expired")) {
                        self.state.borrow_mut().d.open_orders.remove(&oid);
                        resolved += 1;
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
        if unresolved > 0 { self.trip("startup: unresolved Kalshi placements/open orders in the journal"); }
        Ok((resolved, unresolved, still_open))
    }
}

/// RFC 7231 Date header ("Mon, 14 Dec 2026 22:00:00 GMT") -> epoch seconds.
pub fn http_date(s: &str) -> Option<f64> {
    let p: Vec<&str> = s.split_whitespace().collect();
    if p.len() < 5 { return None; }
    let mon = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"].iter().position(|m| *m == p[2])? as i64 + 1;
    let iso = format!("{}-{:02}-{:02}T{}Z", p[3], mon, p[1].parse::<i64>().ok()?, p[4]);
    crate::tm::parse_iso_utc(&iso).map(|t| t as f64 / 1e6)
}
