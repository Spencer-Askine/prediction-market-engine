//! Discord live alerts, ported from pt129 notify.py + notify_styles.py (option 2, "side by side") + run.PMLiveNotifier
//! + executor.VenueExecutor.halt. Byte-for-byte the same JSON payloads (tests/fixtures/notify-parity).
//!
//! * LIVE only. Paper and dry never build a notifier (Rust paper standing rule: paper posts nothing).
//! * Live channel: fully hedged live trades only, with a ping to the configured user (content + allowed_mentions).
//!   Misses channel (no ping): every other live outcome, venue halts, and the daily rollup. Without a misses webhook
//!   the miss goes to the live webhook, still without a ping (as Python).
//! * One post per trade id; trades older than notify_max_age_min or detected before process start (minus
//!   notify_backlog_grace_s) are never alerted (restart replays). No per-order alerts in live.
//! * Webhook URLs are read from the secrets files at runtime and never printed or logged (log lines are redacted).
//! * Never blocks trading: trade()/rollup()/halt() only build the payload and try_send it on a bounded queue; one
//!   worker thread posts with a timeout, at most one post per min_interval_s, honours Discord 429 retry_after, retries
//!   5xx / network errors a bounded number of times, then drops the message.
use regex::Regex;
use serde_json::Value;
use std::collections::HashSet;
use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

pub const GREEN: i64 = 0x2ECC71; pub const ORANGE: i64 = 0xE67E22; pub const RED: i64 = 0xE74C3C;
pub const GREY: i64 = 0x95A5A6; pub const BLUE: i64 = 0x3498DB; pub const PURPLE: i64 = 0x9B59B6;
pub const LIVE_WEBHOOK_FILE: &str = r"C:\pm-engine\pm-shadow\secrets\live-discord-webhook.txt";
pub const MISS_WEBHOOK_FILE: &str = r"C:\pm-engine\pm-shadow\secrets\miss-discord-webhook.txt";
/// Webhook hosts the poster will talk to (stricter than Python, which posts to any URL in the file).
pub const DISCORD_HOSTS: [&str; 4] = ["discord.com", "discordapp.com", "canary.discord.com", "ptb.discord.com"];
const DASH: &str = "\u{2014}";

// ------------------------------------------------------------------ ordered JSON with Python json.dumps output
#[derive(Clone, Debug, PartialEq)]
pub enum J { S(String), I(i64), B(bool), N, A(Vec<J>), O(Vec<(String, J)>) }
impl J {
    pub fn o(kv: Vec<(&str, J)>) -> J { J::O(kv.into_iter().map(|(k, v)| (k.to_string(), v)).collect()) }
    fn s(x: impl Into<String>) -> J { J::S(x.into()) }
    fn get_mut(&mut self, k: &str) -> Option<&mut J> { if let J::O(v) = self { v.iter_mut().find(|x| x.0 == k).map(|x| &mut x.1) } else { None } }
    fn push_field(&mut self, f: J) { if let Some(J::A(a)) = self.get_mut("fields") { a.push(f); } }
}
/// json.dumps(x) with the default separators and ensure_ascii=True
pub fn dumps(j: &J) -> String { let mut s = String::new(); dump(j, &mut s); s }
fn dump(j: &J, out: &mut String) {
    match j {
        J::S(s) => esc(s, out), J::I(i) => out.push_str(&i.to_string()), J::B(b) => out.push_str(if *b { "true" } else { "false" }), J::N => out.push_str("null"),
        J::A(a) => { out.push('['); for (i, x) in a.iter().enumerate() { if i > 0 { out.push_str(", "); } dump(x, out); } out.push(']'); }
        J::O(o) => { out.push('{'); for (i, (k, v)) in o.iter().enumerate() { if i > 0 { out.push_str(", "); } esc(k, out); out.push_str(": "); dump(v, out); } out.push('}'); }
    }
}
fn esc(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""), '\\' => out.push_str("\\\\"), '\n' => out.push_str("\\n"), '\r' => out.push_str("\\r"), '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"), '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
                let mut b = [0u16; 2];
                for u in c.encode_utf16(&mut b) { out.push_str(&format!("\\u{:04x}", u)); }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

// ------------------------------------------------------------------ Python formatting helpers
fn get<'a>(r: &'a Value, k: &str) -> Option<&'a Value> { r.get(k).filter(|v| !v.is_null()) }
/// notify_styles.f / notify.fnum: float(x) or d
pub fn f(v: Option<&Value>, d: f64) -> f64 {
    match v {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(d),
        Some(Value::Bool(b)) => if *b { 1.0 } else { 0.0 },
        Some(Value::String(s)) => s.trim().parse::<f64>().unwrap_or(d),
        _ => d,
    }
}
fn int(x: f64) -> i64 { x.trunc() as i64 }
/// str(x) for a JSON value as Python would print it
pub fn pys(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => "None".into(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Bool(b)) => if *b { "True".into() } else { "False".into() },
        Some(Value::Number(n)) => if let Some(i) = n.as_i64() { i.to_string() } else { crate::pyfmt::pystr(n.as_f64().unwrap_or(0.0)) },
        Some(x) => x.to_string(),
    }
}
fn truthy(v: Option<&Value>) -> bool {
    match v { None | Some(Value::Null) => false, Some(Value::Bool(b)) => *b, Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0) != 0.0, Some(Value::Array(a)) => !a.is_empty(), Some(Value::Object(o)) => !o.is_empty() }
}
fn sor(v: Option<&Value>) -> String { if truthy(v) { pys(v) } else { String::new() } }
fn take(s: &str, n: usize) -> String { s.chars().take(n).collect() }
/// "%.Nf" (exact binary value, round half even, like CPython)
pub fn pf(x: f64, n: usize) -> String {
    use rust_decimal::prelude::*;
    match Decimal::from_f64_retain(x) {
        Some(d) => { let r = d.round_dp_with_strategy(n as u32, RoundingStrategy::MidpointNearestEven); let s = format!("{:.*}", n, r); if x.is_sign_negative() && !s.starts_with('-') { format!("-{}", s) } else { s } }
        None => format!("{:.*}", n, x),
    }
}
/// "%+.Nf"
pub fn pfs(x: f64, n: usize) -> String { let s = pf(x, n); if s.starts_with('-') { s } else { format!("+{}", s) } }
fn thousands(x: f64) -> String {
    let s = pf(x, 2);
    let (neg, s) = if let Some(r) = s.strip_prefix('-') { (true, r.to_string()) } else { (false, s) };
    let (ip, fp) = s.split_once('.').unwrap_or((&s, ""));
    let mut g = String::new();
    for (i, c) in ip.chars().enumerate() { if i > 0 && (ip.len() - i) % 3 == 0 { g.push(','); } g.push(c); }
    format!("{}{}.{}", if neg { "-" } else { "" }, g, fp)
}

/// naive "YYYY-mm-dd HH:MM:SS(.ffffff)?" -> microseconds (strptime)
pub fn parse_naive(s: &str) -> Option<i64> { crate::tm::parse_ts(s) }
fn ms(a: Option<&Value>, b: Option<&Value>) -> Option<f64> {
    let (a, b) = (take(a?.as_str()?, 23), take(b?.as_str()?, 23));
    if a.len() < 21 || b.len() < 21 { return None; } // %f needs a fraction
    let da = parse_naive(&a)?; let db = parse_naive(&b)?;
    Some((db - da) as f64 / 1e6 * 1000.0)
}
fn msecs(x: Option<f64>) -> String { match x { Some(v) => format!("{} ms", v.round_ties_even() as i64), None => DASH.into() } }

const VN: [(&str, &str); 2] = [("kalshi", "Kalshi"), ("pm", "PM US")];
fn vn<'a>(v: &'a str, d: &'a str) -> &'a str { VN.iter().find(|x| x.0 == v).map(|x| x.1).unwrap_or(d) }

pub fn kalshi_url(t: &str) -> Option<String> {
    if t.is_empty() { return None; }
    let l = t.to_lowercase(); let p: Vec<&str> = l.split('-').collect();
    Some(format!("https://kalshi.com/markets/{}/{}", p[0], if p.len() > 1 { p[..2].join("-") } else { p[0].to_string() }))
}
pub fn pm_url(slug: &str) -> Option<String> {
    if slug.is_empty() { return None; }
    let mut s = slug.to_string();
    if let Some(r) = s.strip_prefix("cpc-") {
        static RE: OnceLock<Regex> = OnceLock::new();
        s = RE.get_or_init(|| Regex::new(r"-\d+(\.\d+)?$").unwrap()).replace(r, "").to_string();
    }
    Some(format!("https://polymarket.us/event/{}", s))
}
fn market_name(r: &Value) -> String {
    let mut s = sor(get(r, "leg1_side"));
    for p in ["Yes ", "No "] { if let Some(x) = s.strip_prefix(p) { s = x.to_string(); } }
    s = s.replace(">=", "\u{2265}").replace("<=", "\u{2264}");
    static RE: OnceLock<Regex> = OnceLock::new();
    s = RE.get_or_init(|| Regex::new(r"\d{4,}(\.\d+)?").unwrap()).replace_all(&s, |c: &regex::Captures| thousands(c[0].parse::<f64>().unwrap_or(0.0)).replace(".00", "")).to_string();
    if !s.is_empty() { return s; }
    let e = sor(get(r, "event")); if !e.is_empty() { return e; }
    sor(get(r, "match_id"))
}

struct Facts {
    l1: String, l2: String, px: Vec<(String, Option<f64>)>, seen: Vec<(String, f64)>, sides: Vec<(String, String)>,
    exp: f64, pct: Option<f64>, edge_seen: f64, edge_in: Option<f64>, kalshi: String, pm: String, resolve: String,
    leg1_s2f: Option<f64>, hedges: Vec<bool>, hedge_s2f: Option<f64>, name: String,
}
// Python dict semantics: {l1: .., l2: ..} -> the later key wins
fn lk<T: Clone>(v: &[(String, T)], k: &str) -> Option<T> { v.iter().rev().find(|x| x.0 == k).map(|x| x.1.clone()) }
fn facts(r: &Value, tm: &Value) -> Facts {
    let l1 = sor(get(r, "leg1_venue")); let l2 = sor(get(r, "leg2_venue"));
    let (q1, qh) = (int(f(get(r, "qty_leg1"), 0.0)), int(f(get(r, "qty_hedged"), 0.0)));
    let p1 = f(get(r, "leg1_px_seen"), 0.0); let p2_seen = f(get(r, "leg2_px_seen"), 0.0);
    let p2 = match r.get("leg2_avg_px") { None | Some(Value::Null) => None, Some(Value::String(s)) if s.is_empty() => None, v => Some(f(v, 0.0)) };
    let fees = f(get(r, "fees_leg1"), 0.0) + f(get(r, "fees_leg2"), 0.0);
    let wag = f(get(r, "wagered"), 0.0); let exp = f(get(r, "expected_pnl"), 0.0); let basis = wag + fees;
    let edge_in = if qh != 0 && p2.is_some() { let q = qh as f64; let cost = (q * p1 + q * p2.unwrap() + fees) / q; Some((1.0 - cost) / cost * 100.0) } else { None };
    let tl = |k: &str| get(tm, k);
    let leg1_s2f = if truthy(tl("leg1_t_fill")) { ms(tl("t_detect"), tl("leg1_t_fill")) } else { None };
    let hedges = tl("hedge_attempts").and_then(|h| h.as_array()).map(|a| a.iter().map(|h| truthy(get(h, "filled_qty"))).collect()).unwrap_or_default();
    let hedge_s2f = if truthy(tl("t_hedged")) { ms(tl("leg1_t_fill"), tl("t_hedged")) } else { None };
    Facts {
        sides: vec![(l1.clone(), sor(get(r, "leg1_side"))), (l2.clone(), sor(get(r, "leg2_side")))],
        px: vec![(l1.clone(), if q1 != 0 { Some(p1) } else { None }), (l2.clone(), p2)],
        seen: vec![(l1.clone(), p1), (l2.clone(), p2_seen)],
        l1, l2, exp, pct: if basis > 0.0 && (qh != 0 || q1 != 0) { Some(exp / basis * 100.0) } else { None },
        edge_seen: f(get(r, "edge_seen_pct"), 0.0), edge_in, kalshi: sor(get(r, "kalshi_ticker")), pm: sor(get(r, "pm_slug")),
        resolve: sor(get(r, "settle_et")), leg1_s2f, hedges, hedge_s2f, name: market_name(r),
    }
}
fn link(fx: &Facts, v: &str) -> String {
    let url = if v == "kalshi" { kalshi_url(&fx.kalshi) } else { pm_url(&fx.pm) };
    let mut txt = format!("{} {}", vn(v, v), lk(&fx.sides, v).unwrap_or_default());
    txt += &format!(" @ {}", match lk(&fx.px, v).flatten() { Some(p) => pf(p, 2), None => format!("{} seen", pf(lk(&fx.seen, v).unwrap_or(0.0), 2)) });
    match url { Some(u) => format!("[{}]({})", txt, u), None => txt }
}
fn resolve_txt(fx: &Facts) -> String {
    let s19 = take(&fx.resolve, 19);
    match parse_naive(&s19).filter(|_| s19.len() == 19) {
        Some(t) => {
            let days = t.div_euclid(86_400 * crate::tm::SEC);
            let wd = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][days.rem_euclid(7) as usize];
            let mo: usize = s19[5..7].parse().unwrap_or(1);
            let mn = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][mo - 1];
            let h: u32 = s19[11..13].parse().unwrap_or(0);
            let (h12, ap) = (if h % 12 == 0 { 12 } else { h % 12 }, if h < 12 { "AM" } else { "PM" });
            format!("{} {} {}, {:02}:{} {} ET", wd, mn, &s19[8..10], h12, &s19[14..16], ap).replace(" 0", " ")
        }
        None => if fx.resolve.is_empty() { DASH.into() } else { fx.resolve.clone() },
    }
}
fn gain_txt(fx: &Facts) -> String {
    match fx.pct { None => "$0.00 (nothing filled)".into(), Some(p) => format!("{}${} ({}%)", if fx.exp >= 0.0 { "+" } else { "-" }, pf(fx.exp.abs(), 3), pfs(p, 2)) }
}
fn edge_txt(fx: &Facts) -> String { format!("{}% \u{2192} {}", pf(fx.edge_seen, 2), fx.edge_in.map(|e| format!("{}%", pf(e, 2))).unwrap_or(DASH.into())) }
fn hedge_txt(fx: &Facts) -> String {
    if fx.hedges.is_empty() { return DASH.into(); }
    let n = fx.hedges.len();
    if fx.hedges.iter().any(|h| *h) { format!("{}{}", msecs(fx.hedge_s2f), if n > 1 { format!(" ({} tries)", n) } else { String::new() }) } else { format!("no fill ({} tries)", n) }
}
fn frac_qty(q: f64) -> bool { (q - q.round()).abs() >= 1e-6 }
fn outcome(r: &Value) -> (String, i64, &'static str) {
    let o = sor(get(r, "outcome"));
    // r20: title quantities keep fractional partial fills (fmt_qty) instead of truncating 0.59 -> 0 / 2.41 -> 2.
    let (qh, q1) = (f(get(r, "qty_hedged"), 0.0), f(get(r, "qty_leg1"), 0.0));
    let uq = f(get(r, "unwind_qty"), 0.0);
    let nkf = f(get(r, "naked_qty"), 0.0);
    let (mut t, mut c, e) = if o == "hedged" { ("Hedged".to_string(), GREEN, "\u{2705}") } else if o == "leg1_no_fill" { ("Leg-1 no fill".to_string(), GREY, "\u{26aa}") }
        else if o == "unclear_halt" { ("Unclear / Halted".to_string(), RED, "\u{1f6d1}") }
        else if qh > 0.0 && uq <= 0.0 && nkf > 0.0 && (frac_qty(qh) || frac_qty(nkf) || frac_qty(q1)) { (format!("Partial {} hedged", fmt_qty(qh)), ORANGE, "\u{1f7e0}") }
        else if qh > 0.0 { (format!("Partial hedge {}/{}, rest unwound", fmt_qty(qh), fmt_qty(q1)), ORANGE, "\u{1f7e0}") } else { ("Unwound".to_string(), RED, "\u{1f534}") };
    if nkf > 0.0 { t += &format!(" + {} held naked", fmt_qty(nkf)); }
    if sor(get(r, "bucket")) == "over5" { t = format!("\u{26a0}\u{fe0f} >5% edge \u{b7} {}", t); if c == GREEN { c = PURPLE; } }
    (t, c, e)
}
/// "Maker" for maker-quote outcomes, "Taker" for everything else (engine trades).
pub fn trade_style(r: &Value) -> &'static str {
    if sor(get(r, "style")) == "maker" { "Maker" } else { "Taker" }
}

fn fld(name: &str, value: &str, inline: bool) -> J { J::o(vec![("name", J::s(name)), ("value", J::s(value)), ("inline", J::B(inline))]) }

/// notify.trade_embed (= notify_styles option 2) with run.PMLiveNotifier.trade's footer and order-id fields
pub fn trade_embed(r: &Value, mode: &str, leg_text: &str) -> J {
    trade_embed_with(r, mode, leg_text, false)
}

fn fmt_qty(q: f64) -> String {
    if (q - q.round()).abs() < 1e-6 { format!("{}", q.round() as i64) } else { pf(q, 2) }
}

fn rich_leg_txt(r: &Value, fx: &Facts, leg: u8) -> String {
    let (v, side, url, qty, px, fee) = if leg == 1 {
        let q1 = f(get(r, "qty_leg1"), 0.0);
        let p1 = f(get(r, "leg1_px_seen"), 0.0);
        let fee1 = f(get(r, "fees_leg1"), 0.0);
        let u = if fx.l1 == "kalshi" { kalshi_url(&fx.kalshi) } else { pm_url(&fx.pm) };
        (fx.l1.as_str(), sor(get(r, "leg1_side")), u, q1, if q1 > 0.0 { Some(p1) } else { None }, fee1)
    } else {
        let qh = f(get(r, "qty_hedged"), 0.0);
        let p2 = match r.get("leg2_avg_px") { None | Some(Value::Null) => None, Some(Value::String(s)) if s.is_empty() => None, v => Some(f(v, 0.0)) };
        let fee2 = f(get(r, "fees_leg2"), 0.0);
        let u = if fx.l2 == "kalshi" { kalshi_url(&fx.kalshi) } else { pm_url(&fx.pm) };
        (fx.l2.as_str(), sor(get(r, "leg2_side")), u, qh, p2, fee2)
    };
    let head = {
        let txt = format!("{} {}", vn(v, v), side);
        match url { Some(u) => format!("[{}]({})", txt, u), None => txt }
    };
    let mut body = match (qty > 0.0, px) {
        (true, Some(p)) => {
            let base = qty * p;
            let tot = base + fee;
            let pm_upfront_fee = if v == "pm" { f(get(r, "pm_fee_charged"), 0.0) } else { 0.0 };
            if v == "pm" && pm_upfront_fee > fee + 0.0005 {
                let upfront_tot = base + pm_upfront_fee;
                format!("{}\n{}x @ ${} = ${} + ${} net fee \u{2192} **${}** (${} upfront)", head, fmt_qty(qty), pf(p, 2), pf(base, 2), pf(fee, 3), pf(tot, 3), pf(upfront_tot, 2))
            } else {
                format!("{}\n{}x @ ${} = ${} + ${} fee \u{2192} **${}**", head, fmt_qty(qty), pf(p, 2), pf(base, 2), pf(fee, 3), pf(tot, 3))
            }
        }
        _ => {
            let seen_p = f(get(r, if leg == 1 { "leg1_px_seen" } else { "leg2_px_seen" }), 0.0);
            format!("{}\nNo fill (seen @ ${})", head, pf(seen_p, 2))
        }
    };
    if leg == 2 {
        let uq = f(get(r, "unwind_qty"), 0.0);
        if uq > 0.0 {
            let upx = pf(f(get(r, "unwind_px"), 0.0), 2);
            let upnl = f(get(r, "unwind_pnl"), 0.0);
            body += &format!("\nUnwound {}x @ ${} (net {}${})", fmt_qty(uq), upx, if upnl >= 0.0 { "+" } else { "-" }, pf(upnl.abs(), 3));
        }
    }
    body
}

pub fn trade_embed_with(r: &Value, mode: &str, leg_text: &str, rich: bool) -> J {
    let empty = Value::Object(Default::default());
    let tm = get(r, "_timing").filter(|t| truthy(Some(t))).unwrap_or(&empty);
    let fx = facts(r, tm);
    let (t, c, e) = outcome(r);
    let style = trade_style(r);
    let title = take(&[format!("[{}] {} {}", style, e, t), take(&fx.name, 90)].join(" \u{b7} "), 256);
    let sp = || fld("\u{200b}", "\u{200b}", false);
    let mut fields = if rich {
        let f1 = f(get(r, "fees_leg1"), 0.0);
        let f2 = f(get(r, "fees_leg2"), 0.0);
        let fees = f1 + f2;
        let wag = f(get(r, "wagered"), 0.0);
        let qh = f(get(r, "qty_hedged"), 0.0);
        let exp = f(get(r, "expected_pnl"), 0.0);
        let all_in_txt = if wag > 0.0 {
            let pm_net_fee = if fx.l1 == "pm" { f1 } else if fx.l2 == "pm" { f2 } else { 0.0 };
            let pm_upfront_fee = f(get(r, "pm_fee_charged"), 0.0);
            let mut s = if pm_upfront_fee > pm_net_fee + 0.0005 {
                let all_in_upfront = wag + fees - pm_net_fee + pm_upfront_fee;
                format!("Wagered ${} + ${} net fees = **${}** (${} upfront)", pf(wag, 2), pf(fees, 3), pf(wag + fees, 3), pf(all_in_upfront, 2))
            } else {
                format!("Wagered ${} + ${} fees = **${}**", pf(wag, 2), pf(fees, 3), pf(wag + fees, 3))
            };
            if qh > 0.0 { s += &format!(" \u{2192} ${} payout", pf(qh, 2)); }
            s
        } else {
            "$0.00 (nothing filled)".into()
        };
        let profit_txt = if wag > 0.0 {
            let pct_w = exp / wag * 100.0;
            format!("{}${} ({}% of wagered)", if exp >= 0.0 { "+" } else { "-" }, pf(exp.abs(), 3), pfs(pct_w, 2))
        } else {
            "$0.00 (0.00%)".into()
        };
        let mut fs = vec![
            fld(&format!("Leg 1 \u{b7} {}", vn(&fx.l1, "")), &rich_leg_txt(r, &fx, 1), true),
            fld(&format!("Leg 2 \u{b7} {}", vn(&fx.l2, "")), &rich_leg_txt(r, &fx, 2), true), sp(),
            fld("Total Cost (All-In)", &all_in_txt, true),
            fld("Est. Profit", &profit_txt, true), sp(),
            fld("Edge seen \u{2192} entered", &edge_txt(&fx), true),
            fld("Seen \u{2192} fill", &format!("leg 1 {}\nhedge {}", msecs(fx.leg1_s2f), hedge_txt(&fx)), true),
            fld("Resolves", &resolve_txt(&fx), true),
        ];
        if let Some(spnl) = get(r, "_style_pnl").filter(|x| x.is_object()) {
            let pnl = f(get(spnl, "pnl"), 0.0);
            let n_tr = int(f(get(spnl, "trades"), 0.0));
            let since = sor(get(spnl, "since"));
            let sgn = if pnl >= 0.0 { "+" } else { "-" };
            fs.push(fld(&format!("{} PnL (since {})", style, since), &format!("{}${} ({} filled trade{})", sgn, pf(pnl.abs(), 3), n_tr, if n_tr == 1 { "" } else { "s" }), false));
        }
        if let Some(bp) = get(r, "_bot_pnl").filter(|x| x.is_object()) {
            let pnl = f(get(bp, "pnl"), 0.0);
            let since = sor(get(bp, "since"));
            let n_tr = int(f(get(bp, "trades"), 0.0));
            let wag = f(get(bp, "wagered"), 0.0);
            let sp = f(get(bp, "start_portfolio"), 0.0);
            let sgn = if pnl >= 0.0 { "+" } else { "-" };
            let val = if wag > 0.0 {
                format!("{}${} ({}% of ${} wagered \u{b7} {} filled trade{})", sgn, pf(pnl.abs(), 3), pfs(pnl / wag * 100.0, 2), pf(wag, 2), n_tr, if n_tr == 1 { "" } else { "s" })
            } else if sp > 0.0 {
                format!("{}${} ({}% of ${} \u{b7} {} filled trade{})", sgn, pf(pnl.abs(), 3), pfs(pnl / sp * 100.0, 2), pf(sp, 2), n_tr, if n_tr == 1 { "" } else { "s" })
            } else {
                format!("{}${} ({} filled trade{})", sgn, pf(pnl.abs(), 3), n_tr, if n_tr == 1 { "" } else { "s" })
            };
            fs.push(fld(&format!("Total Bot PnL (since {})", since), &val, false));
        }
        fs
    } else {
        vec![
            fld(&format!("Leg 1 \u{b7} {}", vn(&fx.l1, "")), &link(&fx, &fx.l1), true),
            fld(&format!("Leg 2 \u{b7} {}", vn(&fx.l2, "")), &link(&fx, &fx.l2), true), sp(),
            fld("Edge seen \u{2192} entered", &edge_txt(&fx), true),
            fld("Est. gain", &gain_txt(&fx), true), sp(),
            fld("Seen \u{2192} fill", &format!("leg 1 {}\nhedge {}", msecs(fx.leg1_s2f), hedge_txt(&fx)), true),
            fld("Resolves", &resolve_txt(&fx), true),
        ]
    };
    if truthy(get(r, "pm_orders")) { fields.push(fld("PM US order ids", &take(&pys(get(r, "pm_orders")), 1024), false)); }
    if truthy(get(r, "kalshi_orders")) { fields.push(fld("Kalshi order ids", &take(&pys(get(r, "kalshi_orders")), 1024), false)); }
    J::o(vec![
        ("title", J::s(title)),
        ("color", J::I(c)),
        ("fields", J::A(fields)),
        ("footer", J::o(vec![("text", J::s(format!("{} mode | trade {} | {}", mode.to_uppercase(), pys(r.get("trade_id")), leg_text)))])),
    ])
}

/// notify.rollup_embed
pub fn rollup_embed(js: &Value, mode: &str) -> J {
    let mut fs = vec![];
    for (name, key) in [("1-5% bucket", "normal_1_to_5pct"), ("Over-5% bucket", "over_5pct_bucket")] {
        let empty = Value::Object(Default::default());
        let b = get(js, key).filter(|b| truthy(Some(b))).unwrap_or(&empty);
        let g = |k: &str| match b.get(k) { None => "0".to_string(), v => pys(v) };
        let v = format!("attempts {} | filled {} | hedged {} | no fill {} | unwinds {}\nwagered ${} | expected ${} | realized ${} | pending {}",
            g("attempts"), g("trades_filled"), g("fully_hedged"), g("leg1_missed"), g("unwinds"),
            pf(f(get(b, "wagered_usd"), 0.0), 2), pfs(f(get(b, "expected_pnl_usd"), 0.0), 2), pfs(f(get(b, "realized_pnl_usd"), 0.0), 2), g("pending_settlement"));
        fs.push(J::o(vec![("name", J::s(name)), ("inline", J::B(false)), ("value", J::s(v))]));
    }
    let w = get(js, "would_halt_gross");
    let v = format!("basis {} | net ${} | losses ${} | halted {}{}", pys(js.get("daily_loss_basis")), pfs(f(get(js, "daily_net_pnl_tracked_usd"), 0.0), 2),
        pfs(f(get(js, "daily_gross_losses_tracked_usd"), 0.0), 2), pys(js.get("halted_by_daily_loss_limit")),
        if truthy(w) { format!(" | losses-only would have halted at {}", pys(w.and_then(|w| w.get("t")))) } else { String::new() });
    fs.push(J::o(vec![("name", J::s("Daily limit")), ("inline", J::B(false)), ("value", J::s(v))]));
    J::o(vec![("title", J::s(format!("{} daily rollup {}", mode.to_uppercase(), pys(js.get("date"))))), ("color", J::I(BLUE)), ("fields", J::A(fs))])
}

/// executor.VenueExecutor.halt's embed (label "Kalshi" / "PM US")
pub fn halt_embed(label: &str, mode: &str, why: &str) -> J {
    J::o(vec![("title", J::s(format!("{} {} HALTED - new entries stopped", label, mode.to_uppercase()))), ("color", J::I(RED)), ("fields", J::A(vec![
        fld("Why", &take(why, 300), false), fld("Next", &format!("Check the {} position by hand before clearing the kill file.", label), false)]))])
}

// ------------------------------------------------------------------ notifier
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Route { Live, Miss }
#[derive(Clone, Debug, Default)]
pub struct Stats { pub queued: u64, pub sent: u64, pub failed: u64, pub dropped: u64, pub skipped_old: u64, pub duplicate: u64, pub rate_limited: u64 }

/// The HTTP side of the worker (KeepAlive in production, the same KeepAlive pointed at a loopback mock in tests).
pub trait Poster: Send {
    /// (status, parsed body, Retry-After header)
    fn post(&mut self, url: &str, body: &[u8], timeout_s: f64) -> Result<(u16, Value, Option<String>), String>;
}
pub struct KeepAlivePoster(pub crate::live::http::KeepAlive);
impl KeepAlivePoster {
    pub fn new() -> KeepAlivePoster { KeepAlivePoster(crate::live::http::KeepAlive::new(DISCORD_HOSTS.to_vec(), "pmr-alerts/1.0", 60.0)) }
}
impl Default for KeepAlivePoster { fn default() -> Self { Self::new() } }
pub fn split_url(url: &str) -> Option<(&'static str, String)> {
    let rest = url.strip_prefix("https://")?;
    let (h, p) = rest.split_once('/').unwrap_or((rest, ""));
    let host = DISCORD_HOSTS.iter().copied().find(|x| x.eq_ignore_ascii_case(h))?;
    Some((host, format!("/{}", p)))
}
impl Poster for KeepAlivePoster {
    fn post(&mut self, url: &str, body: &[u8], timeout_s: f64) -> Result<(u16, Value, Option<String>), String> {
        use crate::live::http::Transport;
        let (h, p) = split_url(url).ok_or("webhook host not allowed")?;
        let r = self.0.call("POST", h, &p, &[], Some(body), timeout_s).map_err(|e| e.0)?;
        Ok((r.status, r.body, r.retry_after))
    }
}

pub struct NotifyCfg { pub backoff_s: f64, pub min_interval_s: f64, pub timeout_s: f64, pub max_retries: u32, pub max_age_min: f64, pub max_queue: usize, pub backlog_grace_s: f64, pub ping_user: String, pub rich_embed: bool }
impl NotifyCfg {
    pub fn from_json(c: &Value) -> NotifyCfg {
        NotifyCfg { backoff_s: 2.0, min_interval_s: f(get(c, "notify_min_interval_s"), 2.0), timeout_s: 5.0, max_retries: 3, max_age_min: f(get(c, "notify_max_age_min"), 15.0),
            max_queue: 500, backlog_grace_s: f(get(c, "notify_backlog_grace_s"), 10.0), ping_user: sor(get(c, "live_ping_user_id")),
            rich_embed: get(c, "notify_rich_embed").map(|v| truthy(Some(v))).unwrap_or(false) }
    }
}

pub struct Notifier {
    mode: String, ping_user: String, has_miss: bool, rich_embed: bool, tx: Mutex<Option<SyncSender<(Route, Vec<u8>)>>>, pub stats: Arc<Mutex<Stats>>,
    seen: Mutex<HashSet<String>>, pub not_before: i64, max_age_min: f64, now: Box<dyn Fn() -> i64>, leg_text: String,
    log: Box<dyn Fn(String)>, secrets: Vec<String>, worker: Mutex<Option<std::thread::JoinHandle<()>>>,
}
impl std::fmt::Debug for Notifier { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "Notifier(mode={}, webhooks hidden)", self.mode) } }

fn scrub(msg: &str, secrets: &[String]) -> String {
    let mut m = msg.to_string();
    for s in secrets { if !s.is_empty() { m = m.replace(s.as_str(), "<webhook>"); } }
    m.replace("discord.com/api/webhooks", "<webhook>")
}

impl Notifier {
    /// now: ET naive microseconds (tm::now_et in production). poster is built inside the worker thread.
    pub fn start(mode: &str, live_url: String, miss_url: Option<String>, cfg: NotifyCfg, now: Box<dyn Fn() -> i64>, log: Box<dyn Fn(String)>,
                 poster: Box<dyn FnOnce() -> Box<dyn Poster> + Send>) -> Notifier {
        let (tx, rx) = sync_channel::<(Route, Vec<u8>)>(cfg.max_queue);
        let stats = Arc::new(Mutex::new(Stats::default()));
        let secrets = vec![live_url.clone(), miss_url.clone().unwrap_or_default()];
        let (st2, iv, to, mr, bo) = (stats.clone(), cfg.min_interval_s, cfg.timeout_s, cfg.max_retries, cfg.backoff_s);
        let has_miss = miss_url.is_some();
        let worker = std::thread::Builder::new().name("discord".into()).spawn(move || {
            let mut p = poster();
            worker(rx, &mut *p, live_url, miss_url, iv, to, mr, bo, st2);
        }).ok();
        let not_before = now() - (cfg.backlog_grace_s * 1e6) as i64;
        Notifier { mode: mode.to_string(), ping_user: cfg.ping_user.trim().to_string(), has_miss, rich_embed: cfg.rich_embed, tx: Mutex::new(Some(tx)), stats, seen: Mutex::new(HashSet::new()), not_before,
            max_age_min: cfg.max_age_min, now, leg_text: "PM US leg LIVE | Kalshi leg LIVE".into(), log, secrets, worker: Mutex::new(worker) }
    }
    pub fn log(&self, m: &str) { (self.log)(format!("DISCORD {}", scrub(m, &self.secrets))); }
    pub fn has_miss_route(&self) -> bool { self.has_miss }
    /// notify.DiscordNotifier.stale
    pub fn stale(&self, r: &Value) -> bool {
        if self.max_age_min == 0.0 { return false; }
        let now = (self.now)();
        let te = sor(get(r, "t_end"));
        if !te.is_empty() { if let Some(t) = parse_naive(&take(&te, 19)) { if (now - t) as f64 / 60e6 > self.max_age_min { return true; } } }
        let t0 = { let d = sor(get(r, "t_detect")); if d.is_empty() { te } else { d } };
        if !t0.is_empty() { if let Some(t) = parse_naive(&take(&t0, 19)) { if t < self.not_before { return true; } } }
        false
    }
    fn put(&self, route: Route, payload: J) -> bool {
        let route = if route == Route::Miss && !self.has_miss { Route::Live } else { route };
        let r = match self.tx.lock().unwrap().as_ref() { Some(tx) => tx.try_send((route, dumps(&payload).into_bytes())).map_err(|e| matches!(e, TrySendError::Full(_))), None => Err(false) };
        match r {
            Ok(()) => { self.stats.lock().unwrap().queued += 1; true }
            Err(_) => { self.stats.lock().unwrap().dropped += 1; false }
        }
    }
    /// run.Outputs.trade (one alert per trade id) + PMLiveNotifier.trade / trade_payload
    pub fn trade(&self, r: &Value) -> bool {
        let tid = pys(r.get("trade_id"));
        if !self.seen.lock().unwrap().insert(tid) { self.stats.lock().unwrap().duplicate += 1; return false; }
        if self.stale(r) { self.stats.lock().unwrap().skipped_old += 1; return false; }
        let emb = trade_embed_with(r, &self.mode, &self.leg_text, self.rich_embed);
        let any_fill = f(get(r, "qty_leg1"), 0.0) > 0.0 || f(get(r, "qty_hedged"), 0.0) > 0.0;
        let to_live = if trade_style(r) == "Maker" {
            sor(get(r, "outcome")) == "hedged"
        } else {
            sor(get(r, "outcome")) == "hedged" || (self.rich_embed && any_fill)
        };
        if self.mode == "live" && !to_live {
            return self.put(Route::Miss, J::o(vec![("embeds", J::A(vec![emb])), ("allowed_mentions", J::o(vec![("parse", J::A(vec![]))]))]));
        }
        let mut p = vec![("embeds", J::A(vec![emb]))];
        let u = &self.ping_user;
        if self.mode == "live" && !u.is_empty() && u.chars().all(|c| c.is_ascii_digit()) {
            p.push(("content", J::s(format!("<@{}>", u))));
            p.push(("allowed_mentions", J::o(vec![("parse", J::A(vec![])), ("users", J::A(vec![J::s(u.clone())]))])));
        }
        self.put(Route::Live, J::o(p))
    }
    /// PMLiveNotifier.rollup (live: misses channel, no ping)
    pub fn rollup(&self, js: &Value) -> bool {
        self.put(Route::Miss, J::o(vec![("embeds", J::A(vec![rollup_embed(js, &self.mode)])), ("allowed_mentions", J::o(vec![("parse", J::A(vec![]))]))]))
    }
    /// VenueExecutor.halt -> _post(kind="halt") in live: misses channel, no ping
    pub fn halt(&self, label: &str, why: &str) -> bool {
        self.put(Route::Miss, J::o(vec![("embeds", J::A(vec![halt_embed(label, &self.mode, why)])), ("allowed_mentions", J::o(vec![("parse", J::A(vec![]))]))]))
    }
    /// bounded flush at shutdown: stop taking alerts, wait up to timeout_s for the worker to empty the queue
    pub fn drain(&self, timeout_s: f64) {
        drop(self.tx.lock().unwrap().take());
        let h = self.worker.lock().unwrap().take();
        if let Some(h) = h {
            let end = Instant::now() + Duration::from_secs_f64(timeout_s);
            while !h.is_finished() && Instant::now() < end { std::thread::sleep(Duration::from_millis(20)); }
            if h.is_finished() { let _ = h.join(); } else { self.log("drain timed out; dropping queued alerts"); }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn worker(rx: Receiver<(Route, Vec<u8>)>, p: &mut dyn Poster, live: String, miss: Option<String>, min_iv: f64, timeout_s: f64, max_retries: u32, backoff_s: f64, stats: Arc<Mutex<Stats>>) {
    let mut last: Option<Instant> = None;
    while let Ok((route, data)) = rx.recv() {
        let url = if route == Route::Miss { miss.as_deref().unwrap_or(&live) } else { &live };
        let mut ok = false;
        for attempt in 0..=max_retries {
            if let Some(l) = last { let w = min_iv - l.elapsed().as_secs_f64(); if w > 0.0 { std::thread::sleep(Duration::from_secs_f64(w)); } }
            let r = p.post(url, &data, timeout_s);
            last = Some(Instant::now());
            let backoff = (backoff_s * (attempt as f64 + 1.0)).min(5.0 * backoff_s); // Python: min(2*(attempt+1), 10)
            match r {
                Err(_) => { if attempt < max_retries { std::thread::sleep(Duration::from_secs_f64(backoff)); } continue; }
                Ok((s, _, _)) if (200..300).contains(&s) => { stats.lock().unwrap().sent += 1; ok = true; break; }
                Ok((429, body, ra_h)) => {
                    stats.lock().unwrap().rate_limited += 1;
                    let ra = body.get("retry_after").and_then(|x| x.as_f64().or_else(|| x.as_str().and_then(|s| s.parse().ok())))
                        .unwrap_or_else(|| ra_h.and_then(|h| h.trim().parse::<f64>().ok()).unwrap_or(2.0));
                    std::thread::sleep(Duration::from_secs_f64(ra.clamp(0.5, 60.0)));
                    continue;
                }
                Ok((s, _, _)) if (500..600).contains(&s) => { if attempt < max_retries { std::thread::sleep(Duration::from_secs_f64(backoff)); } continue; }
                Ok(_) => break,
            }
        }
        if !ok { stats.lock().unwrap().failed += 1; }
    }
}

/// Live only. paper / dry -> Ok(None) without touching the webhook files. Live refuses (Err) when the live webhook
/// file is missing or too short (run.check_live_webhook); a missing misses file is a warning (misses go to the live
/// webhook without a ping).
pub fn make_live_notifier(mode: &str, cfg: &Value, log: Box<dyn Fn(String)>, now: Box<dyn Fn() -> i64>,
                          poster: Box<dyn FnOnce() -> Box<dyn Poster> + Send>) -> Result<Option<Notifier>, String> {
    if mode != "live" { return Ok(None); }
    let lf = get(cfg, "live_discord_webhook_file").and_then(|x| x.as_str()).unwrap_or(LIVE_WEBHOOK_FILE).to_string();
    let base = |p: &str| p.rsplit(['\\', '/']).next().unwrap_or("").to_string();
    let live = std::fs::read_to_string(&lf).map(|s| s.trim().to_string()).unwrap_or_default();
    if std::fs::metadata(&lf).map(|m| m.len()).unwrap_or(0) <= 20 || live.is_empty() {
        return Err(format!("live alert webhook file missing or empty ({}). Live alerts never fall back to the paper channel", base(&lf)));
    }
    if split_url(&live).is_none() { return Err(format!("live alert webhook in {} is not an https Discord webhook URL", base(&lf))); }
    let mf = get(cfg, "miss_discord_webhook_file").and_then(|x| x.as_str()).unwrap_or(MISS_WEBHOOK_FILE).to_string();
    let mu = std::fs::read_to_string(&mf).map(|s| s.trim().to_string()).unwrap_or_default();
    let miss = if mu.chars().count() > 20 && split_url(&mu).is_some() { Some(mu) } else {
        log(format!("WARNING misses webhook file missing or empty ({}); live misses go to the live webhook without a ping", base(&mf)));
        None
    };
    Ok(Some(Notifier::start(mode, live, miss, NotifyCfg::from_json(cfg), now, log, poster)))
}

// ------------------------------------------------------------------ alert inputs built from the Rust engine
/// timing.et_str for an ET naive microsecond time
pub fn et_str(t: Option<i64>) -> String { t.map(crate::tm::fmt_ms).unwrap_or_default() }

/// timing.to_et for exchange times: epoch s/ms (number or digit string) or ISO-8601 -> ET naive microseconds
pub fn to_et_value(v: &Value) -> Option<i64> {
    let from_epoch = |x: f64| { let s = if x > 1e11 { x / 1000.0 } else { x }; Some(crate::tm::utc_to_et(crate::tm::from_secs_f(s))) };
    match v {
        Value::Number(n) => from_epoch(n.as_f64()?),
        Value::String(s) => {
            let s = s.trim();
            if s.is_empty() { return None; }
            if s.chars().all(|c| c.is_ascii_digit() || c == '.') { return from_epoch(s.parse().ok()?); }
            let has_tz = s.ends_with('Z') || s.get(19..).map(|r| r.contains('+') || r.contains('-')).unwrap_or(false);
            if has_tz { crate::tm::parse_iso_utc(s).map(crate::tm::utc_to_et) } else { parse_naive(&s.replace('T', " ")) }
        }
        _ => None,
    }
}

/// One live client call, as timing.order_rec keeps it for the alert.
#[derive(Clone, Debug)]
pub struct OrderTime { pub stage: String, pub filled: f64, pub avg_px: Option<f64>, pub t_send: i64, pub t_fill: Option<i64> }

#[derive(Default, Debug)]
pub struct AttemptInfo { pub kalshi_orders: Vec<String>, pub pm_orders: Vec<String>, pub orders: Vec<OrderTime> }

/// Per-attempt order timing + order ids collected by the live executors (ExecEngine._rec_order / _book).
#[derive(Default, Debug)]
pub struct AlertBook { pub by_attempt: std::collections::HashMap<String, AttemptInfo> }
impl AlertBook {
    /// The alert record: the trade rec + kalshi_orders / pm_orders (when any order was booked) + _timing.
    pub fn alert_rec(&mut self, mut rec: Value) -> Value {
        let tid = pys(rec.get("trade_id"));
        let info = self.by_attempt.remove(&tid);
        let outcome = sor(get(&rec, "outcome"));
        let t_detect = sor(get(&rec, "t_detect"));
        let mut tm = serde_json::Map::new();
        if let Some(i) = &info {
            if !i.kalshi_orders.is_empty() || !i.pm_orders.is_empty() || !i.orders.is_empty() {
                rec["pm_orders"] = Value::String(i.pm_orders.join(","));
                rec["kalshi_orders"] = Value::String(i.kalshi_orders.join(","));
            }
            if !i.orders.is_empty() {
                let l1 = i.orders.iter().filter(|o| o.stage == "leg1").last();
                let f1 = l1.and_then(|o| if o.filled > 0.0 { o.t_fill } else { None });
                let l2: Vec<&OrderTime> = i.orders.iter().filter(|o| o.stage == "leg2").collect();
                let hed = l2.iter().filter(|o| o.filled > 0.0).last();
                tm.insert("t_detect".into(), Value::String(t_detect));
                tm.insert("leg1_t_fill".into(), Value::String(et_str(f1)));
                tm.insert("hedge_attempts".into(), Value::Array(l2.iter().enumerate().map(|(n, o)| serde_json::json!({"n": n + 1, "t_send": et_str(Some(o.t_send)),
                    "filled_qty": o.filled, "px": o.avg_px.map(Value::from).unwrap_or(Value::String(String::new()))})).collect()));
                tm.insert("t_hedged".into(), Value::String(if outcome == "hedged" { et_str(hed.and_then(|o| o.t_fill)) } else { String::new() }));
            }
        }
        rec["_timing"] = Value::Object(tm);
        rec
    }
}

/// run.Outputs.summary, reduced to what the rollup embed reads (buckets, daily limit). trades: trade recs of the day;
/// settled: trade_id -> realized_pnl.
#[allow(clippy::too_many_arguments)]
pub fn rollup_js(date: &str, trades: &[Value], settled: &std::collections::HashMap<String, f64>, basis: &str, net: f64, gross: f64, halted: bool, would_halt_t: Option<String>) -> Value {
    // Python sum() starts at int 0, so it never returns -0.0; Rust float sums of empty iterators do. (+ 0.0 maps -0.0 to 0.0)
    let r2 = |x: f64, n: usize| crate::pyfmt::round(x + 0.0, n) + 0.0;
    let bucket = |rows: Vec<&Value>| {
        let fv = |r: &Value, k: &str| f(get(r, k), 0.0);
        let filled: Vec<&&Value> = rows.iter().filter(|r| fv(r, "qty_leg1") > 0.0).collect();
        let st: Vec<f64> = filled.iter().filter_map(|r| settled.get(&pys(r.get("trade_id"))).copied()).collect();
        let unw_only = filled.iter().filter(|r| !settled.contains_key(&pys(r.get("trade_id"))) && fv(r, "qty_hedged") == 0.0 && fv(r, "naked_qty") == 0.0).count();
        serde_json::json!({
            "attempts": rows.len(), "trades_filled": filled.len(),
            "fully_hedged": rows.iter().filter(|r| sor(get(r, "outcome")) == "hedged").count(),
            "leg1_missed": rows.iter().filter(|r| sor(get(r, "outcome")) == "leg1_no_fill").count(),
            "unwinds": rows.iter().filter(|r| fv(r, "unwind_qty") > 0.0).count(),
            "wagered_usd": r2(rows.iter().map(|r| fv(r, "wagered")).sum(), 2),
            "expected_pnl_usd": r2(rows.iter().map(|r| fv(r, "expected_pnl")).sum(), 4),
            "settled": st.len(), "pending_settlement": filled.len() as i64 - st.len() as i64 - unw_only as i64,
            "realized_pnl_usd": r2(st.iter().sum::<f64>() + filled.iter().map(|r| fv(r, "unwind_pnl")).sum::<f64>(), 4),
        })
    };
    let normal: Vec<&Value> = trades.iter().filter(|r| sor(get(r, "bucket")) == "normal").collect();
    let over5: Vec<&Value> = trades.iter().filter(|r| sor(get(r, "bucket")) == "over5").collect();
    serde_json::json!({"date": date, "mode": "live", "normal_1_to_5pct": bucket(normal), "over_5pct_bucket": bucket(over5),
        "daily_loss_basis": basis, "daily_net_pnl_tracked_usd": r2(net, 4), "daily_gross_losses_tracked_usd": r2(gross, 4),
        "halted_by_daily_loss_limit": halted, "would_halt_gross": would_halt_t.map(|t| serde_json::json!({"t": t})).unwrap_or(Value::Null)})
}


// ------------------------------------------------------------------ glue between the engine's events and the notifier
pub fn rec_json(r: &crate::engine::Rec) -> Value { Value::Object(r.fields.iter().map(|(k, v)| (k.to_string(), v.json())).collect()) }

/// Live alert state in pmr: trade alerts (+ timing from the live executors), the day's trades/settlements for the
/// daily rollup, and the rollup at the ET day change.
pub struct LiveAlerts {
    pub n: Rc<Notifier>, pub book: Rc<std::cell::RefCell<AlertBook>>, pub rollup_enabled: bool,
    trades: std::collections::BTreeMap<String, Vec<Value>>, settled: std::collections::HashMap<String, f64>,
    pub bot_pnl_since: String, pub bot_pnl_usd: f64, pub bot_wagered_usd: f64, pub bot_filled_trades: u64, pub bot_start_portfolio: f64, bot_seen_ids: HashSet<String>,
    /// Maker-style PnL, tracked separately from the Taker (engine) PnL in bot_pnl_usd.
    pub maker_pnl_usd: f64, pub maker_filled_trades: u64, maker_seen_ids: HashSet<String>,
}
use std::rc::Rc;
impl LiveAlerts {
    pub fn new(n: Rc<Notifier>, book: Rc<std::cell::RefCell<AlertBook>>, cfg: &Value) -> LiveAlerts {
        let explicit_start = f(get(cfg, "bot_start_portfolio_usd"), 0.0);
        let bankroll = cfg.get("bankroll").filter(|x| x.is_object())
            .map(|b| f(get(b, "kalshi"), 0.0) + f(get(b, "pm"), 0.0))
            .filter(|&x| x > 0.0);
        let bp_sum = f(get(cfg, "bp_kalshi"), 0.0) + f(get(cfg, "bp_pm"), 0.0);
        let bot_start_portfolio = if explicit_start > 0.0 {
            explicit_start
        } else {
            bankroll.unwrap_or(if bp_sum > 0.0 { bp_sum } else { 65.0 })
        };
        let bot_pnl_since = get(cfg, "bot_pnl_since_ts")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "2026-12-18".into());
        LiveAlerts {
            n, book,
            rollup_enabled: cfg.get("notify_daily_rollup").map(|v| truthy(Some(v))).unwrap_or(true),
            trades: Default::default(), settled: Default::default(),
            bot_pnl_since, bot_pnl_usd: 0.0, bot_wagered_usd: 0.0, bot_filled_trades: 0, bot_start_portfolio, bot_seen_ids: HashSet::new(),
            maker_pnl_usd: 0.0, maker_filled_trades: 0, maker_seen_ids: HashSet::new(),
        }
    }
    /// Seed cumulative bot PnL from existing live records-*.jsonl files in `dir` starting at `self.bot_pnl_since`
    /// (falling back to `since_fallback` only if `self.bot_pnl_since` is empty).
    pub fn seed_pnl_from_dir(&mut self, dir: &std::path::Path, since_fallback: &str) {
        if self.bot_pnl_since.is_empty() {
            self.bot_pnl_since = since_fallback.to_string();
        }
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        let mut paths: Vec<std::path::PathBuf> = entries
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| p.file_name().and_then(|s| s.to_str()).map_or(false, |s| s.starts_with("records-") && s.ends_with(".jsonl")))
            .collect();
        paths.sort();
        for p in paths {
            let Ok(text) = std::fs::read_to_string(&p) else { continue };
            for line in text.lines() {
                let Ok(v) = serde_json::from_str::<Value>(line) else { continue };
                if sor(get(&v, "kind")) != "trade" || sor(get(&v, "mode")) != "live" { continue; }
                let Some(rec) = v.get("rec").filter(|x| x.is_object()) else { continue };
                let key_t = { let d = sor(get(rec, "t_detect")); if d.is_empty() { sor(get(rec, "trade_date")) } else { d } };
                if key_t.as_str() < self.bot_pnl_since.as_str() { continue; }
                let tid = sor(get(rec, "trade_id"));
                if tid.is_empty() || !self.bot_seen_ids.insert(tid) { continue; }
                self.bot_pnl_usd += f(get(rec, "expected_pnl"), 0.0);
                self.bot_wagered_usd += f(get(rec, "wagered"), 0.0);
                if f(get(rec, "qty_leg1"), 0.0) > 0.0 { self.bot_filled_trades += 1; }
            }
        }
    }
    /// run.Outputs.trade / settle for the alert side. Never blocks (the notifier only queues).
    pub fn on_events(&mut self, evs: &[crate::engine::Event]) {
        for e in evs {
            match e {
                crate::engine::Event::Trade(r) => {
                    let mut rec = self.book.borrow_mut().alert_rec(rec_json(r));
                    let td = sor(get(&rec, "trade_date"));
                    let key_t = { let d = sor(get(&rec, "t_detect")); if d.is_empty() { td.clone() } else { d } };
                    let tid = sor(get(&rec, "trade_id"));
                    if key_t.as_str() >= self.bot_pnl_since.as_str() && !tid.is_empty() && self.bot_seen_ids.insert(tid) {
                        self.bot_pnl_usd += f(get(&rec, "expected_pnl"), 0.0);
                        self.bot_wagered_usd += f(get(&rec, "wagered"), 0.0);
                        if f(get(&rec, "qty_leg1"), 0.0) > 0.0 { self.bot_filled_trades += 1; }
                    }
                    rec["_style_pnl"] = serde_json::json!({
                        "since": self.bot_pnl_since,
                        "pnl": crate::pyfmt::round(self.bot_pnl_usd, 4),
                        "trades": self.bot_filled_trades,
                    });
                    rec["_bot_pnl"] = serde_json::json!({
                        "since": self.bot_pnl_since,
                        "pnl": crate::pyfmt::round(self.bot_pnl_usd + self.maker_pnl_usd, 4),
                        "wagered": crate::pyfmt::round(self.bot_wagered_usd, 2),
                        "trades": self.bot_filled_trades,
                        "start_portfolio": self.bot_start_portfolio,
                    });
                    self.trades.entry(td).or_default().push(rec.clone());
                    self.n.trade(&rec);
                }
                crate::engine::Event::Settle(r) => {
                    let j = rec_json(r);
                    self.settled.insert(pys(j.get("trade_id")), f(get(&j, "realized_pnl"), 0.0));
                }
                _ => {}
            }
        }
    }
    /// Maker live outcome -> Discord, through the same non-blocking notifier queue (try_send only).
    /// rec carries style="maker", a unique trade_id, outcome ("hedged" -> live channel + ping, anything
    /// else -> misses channel, no ping) and expected_pnl for this maker outcome.
    pub fn on_maker_outcome(&mut self, mut rec: Value) {
        let tid = sor(get(&rec, "trade_id"));
        if !tid.is_empty() && self.maker_seen_ids.insert(tid) {
            self.maker_pnl_usd += f(get(&rec, "expected_pnl"), 0.0);
            if f(get(&rec, "qty_leg1"), 0.0) > 0.0 { self.maker_filled_trades += 1; }
        }
        rec["style"] = Value::String("maker".into());
        rec["_style_pnl"] = serde_json::json!({
            "since": self.bot_pnl_since,
            "pnl": crate::pyfmt::round(self.maker_pnl_usd, 4),
            "trades": self.maker_filled_trades,
        });
        rec["_bot_pnl"] = serde_json::json!({
            "since": self.bot_pnl_since,
            "pnl": crate::pyfmt::round(self.bot_pnl_usd + self.maker_pnl_usd, 4),
            "wagered": crate::pyfmt::round(self.bot_wagered_usd, 2),
            "trades": self.bot_filled_trades + self.maker_filled_trades,
            "start_portfolio": self.bot_start_portfolio,
        });
        self.n.trade(&rec);
    }
    /// The daily rollup for a finished ET day (misses channel, no ping).
    pub fn rollover(&mut self, day: &str, eng: &mut crate::engine::Engine) -> bool {
        let trades = self.trades.remove(day).unwrap_or_default();
        if !self.rollup_enabled { return false; }
        let has = eng.daily.contains_key(day);
        let (net, gross) = if has { (eng.day_loss(day, Some("net")), eng.day_loss(day, Some("gross"))) } else { (0.0, 0.0) };
        let (halted, w) = eng.daily.get(day).map(|d| (d.halted, d.would_halt_gross.as_ref().map(|x| x.0.clone()))).unwrap_or((false, None));
        let js = rollup_js(day, &trades, &self.settled, &eng.cfg.daily_loss_basis, net, gross, halted, w);
        self.n.rollup(&js)
    }
}



#[cfg(test)]
mod r20_title_tests {
    use super::*;
    fn rec(qh: f64, q1: f64, uq: f64, nk: f64, o: &str) -> Value {
        serde_json::json!({"outcome": o, "qty_hedged": qh, "qty_leg1": q1, "unwind_qty": uq, "naked_qty": nk})
    }
    #[test]
    fn r20_fractional_partial_hedge_with_naked_is_not_unwound() {
        let (t, _, _) = outcome(&rec(0.59, 3.0, 0.0, 2.41, "unwound"));
        assert!(!t.contains("Unwound"), "{}", t);
        assert!(t.contains("0.59") && t.contains("2.41"), "{}", t);
        assert_eq!(t, "Partial 0.59 hedged + 2.41 held naked");
    }
    #[test]
    fn r20_whole_number_titles_unchanged() {
        assert_eq!(outcome(&rec(0.0, 3.0, 3.0, 0.0, "unwound")).0, "Unwound");
        assert_eq!(outcome(&rec(0.0, 3.0, 1.0, 2.0, "unwound")).0, "Unwound + 2 held naked");
        assert_eq!(outcome(&rec(2.0, 3.0, 1.0, 0.0, "unwound")).0, "Partial hedge 2/3, rest unwound");
        assert_eq!(outcome(&rec(3.0, 3.0, 0.0, 0.0, "hedged")).0, "Hedged");
        assert_eq!(outcome(&rec(0.0, 0.0, 0.0, 0.0, "leg1_no_fill")).0, "Leg-1 no fill");
    }
    #[test]
    fn r20_trade_embed_title_shows_fractions() {
        let mut r = rec(0.59, 3.0, 0.0, 2.41, "unwound");
        r["leg1_side"] = "Yes BTC >= 46500".into();
        let e = trade_embed(&r, "live", "");
        let title = format!("{:?}", e);
        assert!(title.contains("Partial 0.59 hedged + 2.41 held naked"), "{}", title);
    }
}
