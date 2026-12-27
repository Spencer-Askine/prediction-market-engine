//! Shared pieces of both clients: errors (halt vs refuse, as executor.HALT_ERRORS / REFUSE_ERRORS), the order
//! result, the order request, the in-memory throttle, the kill-file rule, value parsing like Python's _f.
use super::clock::Clock;
use super::pstate::PState;
use crate::risk::{Act, Purp, TifK};
use serde::Serialize;
use serde_json::Value;
use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Mode { Dry, Live }

/// Client errors. halts() = executor HALT_ERRORS (KillSwitch, LiveGate, Auth, Ambiguous, State incl. FOK disabled);
/// everything else is a refusal of this one order (LimitError incl. Collar, ValueError, ModeError, NetworkError, PMError).
#[derive(Clone, Debug, PartialEq)]
pub enum CErr {
    KillSwitch(String), LiveGate(String), Auth(String), Ambiguous(String), State(String), FokDisabled(String),
    Limit(String), Collar(String), Value(String), Mode(String), Network(String), Venue(String),
}
impl CErr {
    pub fn halts(&self) -> bool { matches!(self, CErr::KillSwitch(_) | CErr::LiveGate(_) | CErr::Auth(_) | CErr::Ambiguous(_) | CErr::State(_) | CErr::FokDisabled(_)) }
    /// The Python exception class name (parity tests compare these).
    pub fn class(&self) -> &'static str {
        match self {
            CErr::KillSwitch(_) => "KillSwitchError", CErr::LiveGate(_) => "LiveGateError", CErr::Auth(_) => "AuthError",
            CErr::Ambiguous(_) => "AmbiguousOrderError", CErr::State(_) => "StateError", CErr::FokDisabled(_) => "FOKDisabledError",
            CErr::Limit(_) => "LimitError", CErr::Collar(_) => "CollarError", CErr::Value(_) => "ValueError",
            CErr::Mode(_) => "ModeError", CErr::Network(_) => "NetworkError", CErr::Venue(_) => "PMError",
        }
    }
    pub fn msg(&self) -> &str {
        match self { CErr::KillSwitch(s) | CErr::LiveGate(s) | CErr::Auth(s) | CErr::Ambiguous(s) | CErr::State(s) | CErr::FokDisabled(s)
            | CErr::Limit(s) | CErr::Collar(s) | CErr::Value(s) | CErr::Mode(s) | CErr::Network(s) | CErr::Venue(s) => s }
    }
}
impl std::fmt::Display for CErr { fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "{}: {}", self.class(), self.msg()) } }
impl From<crate::risk::RiskErr> for CErr {
    fn from(e: crate::risk::RiskErr) -> CErr {
        use crate::risk::RiskErr as R;
        match e { R::Value(s) => CErr::Value(s), R::Collar(s) => CErr::Collar(s), R::Limit(s) => CErr::Limit(s),
                  R::FokDisabled => CErr::FokDisabled("Polymarket US fill-or-kill is disabled".into()), R::Gate(s) => CErr::LiveGate(s), R::Kill => CErr::KillSwitch("kill switch".into()) }
    }
}

/// One order as the executor asks for it (client.place arguments).
#[derive(Clone, Debug)]
pub struct PlaceReq {
    pub mkt: String, pub yes: bool, pub price: f64, pub count: f64, pub tif: TifK, pub act: Act, pub purpose: Purp,
    pub bbo: Option<crate::risk::Bbo>, pub entry_price: Option<f64>, pub market: Option<Value>,
    pub intent_id: Option<String>, pub category: Option<String>, pub idem: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct OrderResult {
    pub venue: &'static str, pub status: String, pub order_id: Option<String>, pub idem_key: String, pub slug: String,
    pub yes_no: &'static str, pub action: &'static str, pub purpose: &'static str, pub tif: &'static str,
    pub req_qty: f64, pub limit_price: f64, pub yes_limit: f64,
    pub filled_qty: Option<f64>, pub avg_price: Option<f64>, pub yes_avg: Option<f64>,
    pub fee_charged: Option<f64>, pub fee_expected: Option<f64>, pub fee_net_expected: Option<f64>, pub fee_mismatch: Option<bool>,
    pub rebate_rate: Option<f64>, pub state: Option<String>, pub reject_reason: Option<String>, pub retryable: Option<bool>,
    pub cost_usd: Option<f64>, pub notes: Vec<String>, pub executions: Vec<Value>,
    pub t_sent: Option<f64>, pub t_reply: Option<f64>,
    /// exchange fill time as the venue sent it (Kalshi ts_ms, PM execution time); for alert timing only
    #[serde(skip)] pub t_exch: Option<Value>,
}

pub fn yn(yes: bool) -> &'static str { if yes { "yes" } else { "no" } }
pub fn act_s(a: Act) -> &'static str { if a == Act::Buy { "buy" } else { "sell" } }
pub fn purp_s(p: Purp) -> &'static str { match p { Purp::Entry => "entry", Purp::Hedge => "hedge", Purp::Unwind => "unwind" } }
pub fn tif_s(t: TifK) -> &'static str { match t { TifK::Fok => "fill_or_kill", TifK::Ioc => "immediate_or_cancel", TifK::Gtc => "good_till_canceled" } }

/// pm_client.Throttle: minimum gap between calls, in memory (monotonic clock).
pub struct Throttle { pub gap: f64, pub last: Option<f64> }
impl Throttle {
    pub fn new(per_s: f64) -> Throttle { Throttle { gap: 1.0 / per_s, last: None } }
    pub fn wait(&mut self, c: &dyn Clock) {
        let mut now = c.mono();
        if let Some(l) = self.last { if now - l < self.gap { c.sleep(self.gap - (now - l)); now = c.mono(); } }
        self.last = Some(now);
    }
}

/// Another venue client's state: unhedged exposure and daily losses are shared (executor.link).
#[derive(Clone)]
pub struct Peer { pub st: Rc<RefCell<PState>>, pub unhedged_max_s: f64 }

pub fn file_mtime(p: &Path) -> Option<f64> {
    let m = std::fs::metadata(p).ok()?.modified().ok()?;
    Some(match m.duration_since(std::time::UNIX_EPOCH) { Ok(d) => d.as_secs_f64(), Err(e) => -e.duration().as_secs_f64() })
}

/// _kill_blocks (pt123): a kill file stops every order, except a hedge/unwind of a trade that was ALREADY open when
/// a person created the kill file (empty file = manual), within -2..exit_grace_s seconds of its mtime. A kill this
/// client tripped itself never has a grace period.
pub fn kill_blocks(kill_file: Option<&PathBuf>, tripped: bool, purpose: Option<Purp>, intent_id: Option<&str>, wall: f64, grace: f64, states: &[&Rc<RefCell<PState>>]) -> bool {
    let kf = match kill_file { Some(k) if k.exists() => k, _ => return false };
    let exit = matches!(purpose, Some(Purp::Hedge) | Some(Purp::Unwind));
    let iid = match intent_id { Some(i) if exit && !tripped => i, _ => return true };
    let mt = match file_mtime(kf) { Some(m) => m, None => return true };
    let manual = match std::fs::read_to_string(kf) { Ok(s) => s.trim().is_empty(), Err(_) => return true };
    if !manual || !(-2.0 <= wall - mt && wall - mt <= grace) { return true; }
    for s in states {
        if let Some(u) = s.borrow().d.unhedged.get(iid) { if u.since <= mt + 1e-6 { return false; } }
    }
    true
}

pub fn armed(arm_file: Option<&str>, phrase: &str) -> bool {
    match arm_file { Some(p) => std::fs::read_to_string(p).map(|s| s.contains(phrase)).unwrap_or(false), None => false }
}

/// Python _f: number, numeric string or {value: ...} -> f64, else default.
pub fn fv(v: Option<&Value>, d: f64) -> f64 { fvo(v).unwrap_or(d) }
pub fn fvo(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Null => None,
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        Value::Object(o) => fvo(o.get("value")),
        _ => None,
    }
}
/// Python truthiness of a JSON value.
pub fn truthy(v: Option<&Value>) -> bool {
    match v { None | Some(Value::Null) => false, Some(Value::Bool(b)) => *b, Some(Value::Number(n)) => n.as_f64().map_or(false, |x| x != 0.0),
              Some(Value::String(s)) => !s.is_empty(), Some(Value::Array(a)) => !a.is_empty(), Some(Value::Object(o)) => !o.is_empty() }
}
/// str(x) for a JSON scalar.
pub fn sval(v: &Value) -> String {
    match v { Value::String(s) => s.clone(), Value::Null => "None".into(), Value::Bool(b) => if *b { "True".into() } else { "False".into() },
              Value::Number(n) => if let Some(i) = n.as_i64() { i.to_string() } else { crate::pyfmt::pystr(n.as_f64().unwrap_or(0.0)) }, other => other.to_string() }
}
pub fn sopt(v: Option<&Value>) -> Option<String> { match v { None | Some(Value::Null) => None, Some(x) => Some(sval(x)) } }

/// urllib.parse.urlencode(query, doseq=True) for simple scalar values.
pub fn urlencode(q: &[(&str, String)]) -> String {
    fn enc(s: &str, out: &mut String) {
        for b in s.bytes() {
            match b { b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => out.push(b as char), b' ' => out.push('+'), _ => out.push_str(&format!("%{:02X}", b)) }
        }
    }
    let mut out = String::new();
    for (i, (k, v)) in q.iter().enumerate() { if i > 0 { out.push('&'); } enc(k, &mut out); out.push('='); enc(v, &mut out); }
    out
}
/// urllib.parse.quote(s, safe="")
pub fn quote(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() { match b { b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => out.push(b as char), _ => out.push_str(&format!("%{:02X}", b)) } }
    out
}

/// Python "%.0f"-style is not needed; this formats a cap like "%.2f".
pub fn f2(x: f64) -> String { format!("{:.2}", x) }

/// ISO time (2026-12-14T12:00:00.123Z or with offset) -> epoch seconds (pm_client._parse_ts).
pub fn parse_ts(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::String(s) => crate::tm::parse_iso_utc(s).map(|t| t as f64 / 1e6),
        _ => None,
    }
}
